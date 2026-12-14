//! What the pre-auth boundary is allowed to report, how it classifies failures,
//! and what a startup packet must look like to cross it. The regression pinned
//! here is the listener event: it may name a reason and a peer, never the
//! startup bytes or an error chain.

use std::io::Write;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

use super::super::tests::{
    bind_msg, count_rows, execute_msg, parse_msg, read_response, run, send_copy_data,
    send_copy_done, start_copy, sync_msg,
};
use super::super::{CopyLimits, serve_on_with_preauth};
use super::{
    AuthMode, MAX_STARTUP_PACKET_LEN, PreAuthLimits, RejectReason, TlsMode, TlsOffering, attach,
    log_rejection, negotiate, startup_message,
};

/// Formatted output of one capturing subscriber.
#[derive(Clone)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log buffer").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Runs one closure under a subscriber that formats exactly like production at
/// trace level, and returns what it printed.
fn capture(run: impl FnOnce()) -> String {
    let buffer = Buffer(Arc::new(Mutex::new(Vec::new())));
    let writer = {
        let buffer = buffer.clone();
        move || buffer.clone()
    };
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(writer)
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    let captured = buffer.0.lock().expect("log buffer").clone();
    String::from_utf8(captured).expect("logs are utf8")
}

#[test]
fn rejection_event_carries_only_the_reason_and_peer() {
    let peer: std::net::SocketAddr = "127.0.0.1:45999".parse().expect("peer");
    let logs = capture(|| {
        // The framing failure a startup packet produces, with the packet bytes
        // and a chained cause both carrying sentinels.
        let error = anyhow::Error::new(super::super::FramingError {
            message: "marker-startup-payload".to_owned(),
        })
        .context("marker-chained-cause");
        log_rejection(peer, RejectReason::of(&error));
    });

    assert!(logs.contains("pgwire connection rejected"), "{logs}");
    assert!(logs.contains("framing"), "{logs}");
    assert!(logs.contains("127.0.0.1:45999"), "{logs}");
    assert!(
        !logs.contains("marker"),
        "client bytes or chain leaked: {logs}"
    );
}

#[test]
fn preauth_failures_map_to_their_fixed_reason() {
    let framing = anyhow::Error::new(super::super::FramingError {
        message: "invalid pgwire frame length 3".to_owned(),
    });
    let io: anyhow::Error = std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into();
    let policy = anyhow::anyhow!("unsupported startup protocol version 123");

    assert_eq!(RejectReason::of(&framing), RejectReason::Framing);
    assert_eq!(RejectReason::of(&io), RejectReason::Io);
    assert_eq!(RejectReason::of(&policy), RejectReason::Policy);
}

/// Budget the strictness tests give the phase: long enough that none of them
/// waits on it.
const BUDGET: Duration = Duration::from_secs(5);

/// Runs one pre-auth phase on a loopback socket pair with an explicit budget and
/// TLS offering, and reports the address a client connects to plus why the phase
/// ended. The phase dropping the stream is the close a rejected client sees.
async fn serve_with(
    budget: Duration,
    tls: TlsOffering,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Receiver<Option<RejectReason>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let bind = listener.local_addr().expect("listener addr");
    let (ended_tx, ended_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (stream, peer) = listener.accept().await.expect("accept");
        let reason = negotiate(
            stream,
            AuthMode::select(bind, peer, scram_verifiers()),
            Instant::now() + budget,
            tls,
        )
        .await
        .err();
        let _ = ended_tx.send(reason);
    });
    (bind, ended_rx)
}

/// Runs one pre-auth phase with the budget the strictness tests use, on a
/// listener without a certificate.
async fn serve_within(
    budget: Duration,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Receiver<Option<RejectReason>>,
) {
    serve_with(budget, TlsOffering::plaintext()).await
}

/// Runs one pre-auth phase with the budget the strictness tests use.
async fn serve_once() -> SocketAddr {
    serve_within(BUDGET).await.0
}

/// Wraps one raw payload, version included, in its length word.
fn frame(payload: &[u8]) -> Vec<u8> {
    let mut message = ((payload.len() + 4) as u32).to_be_bytes().to_vec();
    message.extend_from_slice(payload);
    message
}

/// Reads one tag-and-payload frame, on the plaintext socket or inside TLS.
async fn read_frame<S>(stream: &mut S) -> (u8, Vec<u8>)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut tag = [0_u8; 1];
    stream.read_exact(&mut tag).await.expect("frame tag");
    let mut len = [0_u8; 4];
    stream.read_exact(&mut len).await.expect("frame length");
    let mut payload = vec![0_u8; u32::from_be_bytes(len) as usize - 4];
    stream
        .read_exact(&mut payload)
        .await
        .expect("frame payload");
    (tag[0], payload)
}

/// The fields of one ErrorResponse payload, in wire order.
fn error_fields(payload: &[u8]) -> Vec<(u8, String)> {
    let mut fields = Vec::new();
    let mut rest = payload;
    while rest.first().is_some_and(|code| *code != 0) {
        let text = &rest[1..];
        let end = text
            .iter()
            .position(|byte| *byte == 0)
            .expect("field terminator");
        fields.push((
            rest[0],
            String::from_utf8(text[..end].to_vec()).expect("utf8 field"),
        ));
        rest = &text[end + 1..];
    }
    fields
}

/// Sends one startup packet and returns the SQLSTATE and primary text of the
/// single FATAL the server answered, after checking it then closed.
async fn reject(bytes: &[u8]) -> (String, String) {
    let mut stream = TcpStream::connect(serve_once().await)
        .await
        .expect("connect");
    stream.write_all(bytes).await.expect("write packet");
    refusal(&mut stream).await
}

/// Reads the one FATAL a peer received, as its SQLSTATE and primary text, after
/// checking the server then closed the socket.
async fn refusal<S>(stream: &mut S) -> (String, String)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (tag, payload) = read_frame(stream).await;
    assert_eq!(tag, b'E', "expected one ErrorResponse");
    let fields = error_fields(&payload);
    let field = |wanted: u8| {
        fields
            .iter()
            .find(|(code, _)| *code == wanted)
            .map(|(_, text)| text.clone())
            .unwrap_or_default()
    };
    assert_eq!(field(b'S'), "FATAL", "{fields:?}");
    let mut closing = [0_u8; 1];
    let read = stream
        .read(&mut closing)
        .await
        .expect("read after the FATAL");
    assert_eq!(read, 0, "the server kept the socket open");
    (field(b'C'), field(b'M'))
}

#[tokio::test]
async fn strict_startup_requires_a_login_name() {
    let version = super::PROTOCOL_VERSION_3.to_be_bytes();
    for payload in [
        // No login name at all.
        {
            let mut payload = version.to_vec();
            payload.extend_from_slice(b"database\0opendb\0\0");
            payload
        },
        // An empty login name is no login name either.
        {
            let mut payload = version.to_vec();
            payload.extend_from_slice(b"user\0\0\0");
            payload
        },
    ] {
        let (code, message) = reject(&frame(&payload)).await;
        assert_eq!(code, "28000");
        assert_eq!(
            message,
            "no PostgreSQL user name specified in startup packet"
        );
    }
}

#[tokio::test]
async fn strict_startup_refuses_malformed_packets() {
    let version = super::PROTOCOL_VERSION_3.to_be_bytes();
    let packet = |bytes: &[u8]| {
        let mut payload = version.to_vec();
        payload.extend_from_slice(bytes);
        frame(&payload)
    };
    for bytes in [
        // A packet naming two users is ambiguous about who logs in.
        startup_message(&[("user", "alice"), ("user", "bob")]),
        // The pairs stop but the packet never ends.
        packet(b"user\0alice\0"),
        // A key without its value.
        packet(b"user\0alice\0database\0"),
        // Stray text after the final NUL.
        packet(b"user\0alice\0\0trailing"),
        // A value that is not UTF-8.
        packet(b"user\0alice\0database\0\xff\xfe\0\0"),
        // No parameter and no terminator.
        packet(b""),
    ] {
        let (code, message) = reject(&bytes).await;
        assert_eq!(code, "08P01", "{bytes:?}");
        assert_eq!(message, "invalid startup packet");
    }
}

#[tokio::test]
async fn startup_length_is_refused_before_the_payload_is_read() {
    // Only the length word: a server that allocated first would wait for the
    // rest of the packet instead of answering.
    for len in [4_u32, 7, (MAX_STARTUP_PACKET_LEN + 1) as u32, u32::MAX] {
        let (code, message) = reject(&len.to_be_bytes()).await;
        assert_eq!(code, "08P01", "length {len}");
        assert_eq!(message, "invalid startup packet length", "length {len}");
    }
}

#[tokio::test]
async fn an_ssl_probe_is_exactly_its_length_word_and_code() {
    let mut payload = super::SSL_REQUEST_CODE.to_be_bytes().to_vec();
    payload.push(0);
    let (code, message) = reject(&frame(&payload)).await;
    assert_eq!(code, "08P01");
    assert_eq!(message, "invalid startup packet length");
}

#[tokio::test]
async fn strict_startup_accepts_a_database_apart_from_the_user() {
    for parameters in [
        vec![("user", "alice"), ("database", "otherdb")],
        vec![("user", "alice"), ("database", "")],
        vec![("user", "alice")],
    ] {
        let mut stream = TcpStream::connect(serve_once().await)
            .await
            .expect("connect");
        stream
            .write_all(&startup_message(&parameters))
            .await
            .expect("write startup");
        let (tag, payload) = read_frame(&mut stream).await;
        assert_eq!(tag, b'R', "{parameters:?}");
        assert_eq!(payload, 0_i32.to_be_bytes(), "{parameters:?}");
    }
}

#[test]
fn the_shipping_budget_is_one_absolute_ten_seconds() {
    assert_eq!(
        super::PreAuthLimits::default().budget,
        Duration::from_secs(10)
    );
}

#[tokio::test]
async fn the_deadline_closes_an_incomplete_startup() {
    for partial in [None, Some(8_u32.to_be_bytes())] {
        let (addr, ended) = serve_within(Duration::from_millis(50)).await;
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        if let Some(bytes) = partial {
            // The length word and nothing after it: the phase waits mid-packet.
            stream
                .write_all(&bytes)
                .await
                .expect("write half a startup");
        }
        let mut closing = [0_u8; 1];
        let read = stream
            .read(&mut closing)
            .await
            .expect("read at the deadline");
        assert_eq!(read, 0, "the phase answered a peer that never finished");
        assert_eq!(
            ended.await.expect("phase ended"),
            Some(RejectReason::Timeout),
            "partial: {partial:?}"
        );
    }
}

#[tokio::test]
async fn an_ssl_probe_does_not_restart_the_deadline() {
    // The deadline is absolute, not one per read: a peer that buys time with a
    // probe and then stalls is closed on the same clock.
    let (addr, ended) = serve_within(Duration::from_millis(50)).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let started = Instant::now();
    stream
        .write_all(&frame(&super::SSL_REQUEST_CODE.to_be_bytes()))
        .await
        .expect("write probe");
    let mut refusal = [0_u8; 1];
    stream
        .read_exact(&mut refusal)
        .await
        .expect("read the probe refusal");
    assert_eq!(&refusal, b"N");
    let mut closing = [0_u8; 1];
    let read = stream
        .read(&mut closing)
        .await
        .expect("read at the deadline");
    assert_eq!(read, 0);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the deadline was restarted after the probe"
    );
    assert_eq!(
        ended.await.expect("phase ended"),
        Some(RejectReason::Timeout)
    );
}

#[test]
fn only_a_loopback_pair_is_trusted() {
    let loopback: SocketAddr = "127.0.0.1:5432".parse().expect("addr");
    let bound: SocketAddr = "0.0.0.0:5432".parse().expect("addr");
    let remote: SocketAddr = "10.0.0.7:5432".parse().expect("addr");
    let verifiers = scram_verifiers();

    // Test builds only: a pair that is loopback at both ends trusts, and every
    // other pair runs SCRAM against the listener's verifier file.
    assert_eq!(
        AuthMode::select(loopback, loopback, Arc::clone(&verifiers)),
        AuthMode::Trust
    );
    for (bind, peer) in [(bound, loopback), (loopback, remote), (bound, remote)] {
        assert_eq!(
            AuthMode::select(bind, peer, Arc::clone(&verifiers)),
            AuthMode::Scram(Arc::clone(&verifiers)),
            "{bind} {peer}"
        );
    }
}

/// Boots one ephemeral pgwire listener with explicit pre-auth limits. The
/// returned temp dir keeps the durable files alive for the whole test.
async fn serve_listener(limits: PreAuthLimits) -> (SocketAddr, tempfile::TempDir) {
    serve_listener_with(limits, TlsOffering::plaintext()).await
}

/// Boots one ephemeral pgwire listener with explicit pre-auth limits and TLS
/// offering, so the session regressions drive either transport.
async fn serve_listener_with(
    limits: PreAuthLimits,
    tls: TlsOffering,
) -> (SocketAddr, tempfile::TempDir) {
    use crate::database::SharedDatabase;
    use opendb_consensus::root_range::RootRange;

    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let root_range = RootRange::new(temp_dir.path());
    root_range
        .ensure_bootstrapped()
        .await
        .expect("bootstrap root range");
    let shared = Arc::new(
        SharedDatabase::open_with_root_range(Arc::clone(&root_range))
            .await
            .expect("open shared database"),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("listener addr");
    tokio::spawn(async move {
        let _ = serve_on_with_preauth(
            listener,
            shared,
            CopyLimits::default(),
            limits,
            tls,
            scram_verifiers(),
        )
        .await;
    });
    (addr, temp_dir)
}

/// Holds a pre-auth permit: the probe is answered, so the listener has accepted
/// the connection and is waiting for its startup packet.
async fn stall(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let probe = super::super::SSL_REQUEST_CODE.to_be_bytes();
    stream.write_all(&frame(&probe)).await.expect("write probe");
    let mut refusal = [0_u8; 1];
    stream
        .read_exact(&mut refusal)
        .await
        .expect("read the probe refusal");
    assert_eq!(&refusal, b"N");
    stream
}

/// Whether the peer is closed, and closed promptly rather than at the test's
/// own timeout.
async fn closed<S>(stream: &mut S) -> bool
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut byte = [0_u8; 1];
    matches!(
        tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte)).await,
        Ok(Ok(0))
    )
}

/// Whether an encrypted peer is gone without having said anything: rustls
/// reports a socket closed without a close_notify as an error rather than EOF.
async fn ended_without_data<S>(stream: &mut S) -> bool
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut byte = [0_u8; 1];
    matches!(
        tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte)).await,
        Ok(Ok(0)) | Ok(Err(_))
    )
}

/// The TLS content type of an alert record, the only record a server may put on
/// the wire before a peer completes its handshake.
const TLS_ALERT_CONTENT_TYPE: u8 = 0x15;

/// Alert level `fatal`, the only level this server sends.
const TLS_ALERT_FATAL: u8 = 2;

/// Every byte a peer received before the server closed, or `None` when the
/// socket stayed open: these tests assert a close, so a stall must not read as
/// one.
async fn received_before_close<S>(stream: &mut S) -> Option<Vec<u8>>
where
    S: AsyncRead + Unpin,
{
    let mut received = Vec::new();
    let mut buffer = [0_u8; 1024];
    loop {
        match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buffer)).await {
            // EOF, or the truncation error rustls reports for a socket that
            // vanished without a close_notify: both are the peer gone.
            Ok(Ok(0)) | Ok(Err(_)) => return Some(received),
            Ok(Ok(read)) => received.extend_from_slice(&buffer[..read]),
            Err(_elapsed) => return None,
        }
    }
}

/// Whether these bytes begin a PostgreSQL reply: every server message starts
/// with its tag, and the three a connection before a session sends are the whole
/// set a plaintext retry after `S` could pick.
fn begins_a_server_message(bytes: &[u8]) -> bool {
    matches!(bytes.first().copied(), Some(b'E' | b'R' | b'S'))
}

/// Whether what a peer received is a run of complete TLS alert records and
/// nothing else: content type, version, then a length that ends exactly at the
/// last byte, each alert carrying its level and description. Empty is accepted,
/// a peer that is only closed sends nothing at all.
fn only_tls_alerts(mut bytes: &[u8]) -> bool {
    while !bytes.is_empty() {
        let Some(header) = bytes.get(..5) else {
            return false;
        };
        // Content type, the major version every TLS 1.x record carries, then the
        // length of what follows.
        if header[0] != TLS_ALERT_CONTENT_TYPE || header[1] != 3 {
            return false;
        }
        let len = usize::from(u16::from_be_bytes([header[3], header[4]]));
        // An alert is exactly its level and its description.
        if len != 2 {
            return false;
        }
        let Some(alert) = bytes.get(5..5 + len) else {
            return false;
        };
        if alert[0] != TLS_ALERT_FATAL {
            return false;
        }
        bytes = &bytes[5 + len..];
    }
    true
}

/// Runs one full startup on a fresh connection and consumes ReadyForQuery.
async fn login(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let startup = startup_message(&[("user", "opendb"), ("database", "opendb")]);
    stream.write_all(&startup).await.expect("write startup");
    loop {
        let (tag, _payload) = read_frame(&mut stream).await;
        if tag == b'Z' {
            return stream;
        }
    }
}

#[tokio::test]
async fn a_listener_at_its_cap_closes_the_excess_socket() {
    // A budget no test run reaches: neither stalled peer can expire while the
    // third connection arrives, so the cap alone decides its fate.
    let limits = PreAuthLimits {
        budget: Duration::from_secs(60),
        cap: 2,
    };
    let (addr, _guard) = serve_listener(limits).await;
    // Both permits are held by peers that answered a probe and stopped, so the
    // listener is certainly at its cap.
    let _held = [stall(addr).await, stall(addr).await];
    let mut excess = TcpStream::connect(addr).await.expect("connect");
    assert!(
        closed(&mut excess).await,
        "the socket beyond the cap stayed open"
    );
}

#[tokio::test]
async fn a_timed_out_connection_hands_its_permit_back() {
    let limits = PreAuthLimits {
        budget: Duration::from_millis(200),
        cap: 1,
    };
    let (addr, _guard) = serve_listener(limits).await;
    // The only permit belongs to a peer that stalls until its deadline, and the
    // session below starts its startup only after that peer is gone.
    let mut stalled = stall(addr).await;
    assert!(
        closed(&mut stalled).await,
        "the stalled peer outlived its deadline"
    );
    let _session = login(addr).await;
}

#[tokio::test]
async fn a_failed_startup_hands_its_permit_back() {
    let limits = PreAuthLimits {
        budget: Duration::from_secs(5),
        cap: 1,
    };
    let (addr, _guard) = serve_listener(limits).await;
    // A packet naming two users is refused, and the only permit comes back
    // before the next peer arrives.
    let mut refused = TcpStream::connect(addr).await.expect("connect");
    let duplicate = startup_message(&[("user", "alice"), ("user", "bob")]);
    refused.write_all(&duplicate).await.expect("write startup");
    let (tag, _payload) = read_frame(&mut refused).await;
    assert_eq!(tag, b'E', "the malformed startup was not refused");
    assert!(closed(&mut refused).await);
    let _session = login(addr).await;
}

#[tokio::test]
async fn an_authenticated_session_holds_no_permit() {
    let limits = PreAuthLimits {
        budget: Duration::from_secs(5),
        cap: 1,
    };
    let (addr, _guard) = serve_listener(limits).await;
    // The first connection is a full session by the time the second one starts
    // its startup: a session still holding the only permit would close it.
    let _first = login(addr).await;
    let _second = login(addr).await;
}

/// Committed TLS fixtures: the disposable CA and the leaf a listener presents.
const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/parity/fixtures/pgwire"
);

fn fixture(name: &str) -> std::path::PathBuf {
    std::path::Path::new(FIXTURES).join(name)
}

/// The fixture pair as the offering a listener that requires TLS is given. The
/// committed key is copied into a fresh owner-only file first: a checkout does
/// not preserve its mode, and the loader reads nothing wider.
pub(crate) fn required_offering() -> (tempfile::TempDir, TlsOffering) {
    let dir = tempfile::tempdir().expect("create temp dir");
    let key = dir.path().join("server-key.pem");
    std::fs::copy(fixture("server-key.pem"), &key).expect("stage the key");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).expect("set mode");
    }
    let config = super::super::tls::load(Some(&fixture("server-cert.pem")), Some(&key))
        .unwrap_or_else(|error| panic!("{error:#}"));
    (
        dir,
        TlsOffering {
            config,
            mode: TlsMode::Require,
        },
    )
}

/// A client that trusts the committed disposable CA, so the leaf the listener
/// presents is verified instead of accepted blindly.
pub(crate) fn tls_connector() -> tokio_rustls::TlsConnector {
    use rustls_pki_types::pem::PemObject;

    let authority = std::fs::read(fixture("ca.pem")).expect("read the CA");
    let mut roots = tokio_rustls::rustls::RootCertStore::empty();
    roots
        .add(rustls_pki_types::CertificateDer::from_pem_slice(&authority).expect("decode the CA"))
        .expect("trust the CA");
    let config = tokio_rustls::rustls::ClientConfig::builder_with_provider(Arc::new(
        tokio_rustls::rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("select the TLS protocol versions")
    .with_root_certificates(roots)
    .with_no_client_auth();
    tokio_rustls::TlsConnector::from(Arc::new(config))
}

/// The name the fixture leaf carries, checked against the CA above.
pub(crate) fn server_name() -> rustls_pki_types::ServerName<'static> {
    rustls_pki_types::ServerName::try_from("localhost").expect("server name")
}

/// Completes the probe, the handshake and the startup on one connection and
/// returns the encrypted stream, ReadyForQuery already consumed.
async fn tls_login(addr: SocketAddr) -> tokio_rustls::client::TlsStream<TcpStream> {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    assert_eq!(
        probe_answer(&mut stream, super::SSL_REQUEST_CODE).await,
        b'S'
    );
    let mut tls = tls_connector()
        .connect(server_name(), stream)
        .await
        .expect("handshake");
    tls.write_all(&startup_message(&[
        ("user", "opendb"),
        ("database", "opendb"),
    ]))
    .await
    .expect("write startup");
    loop {
        let (tag, _payload) = read_frame(&mut tls).await;
        if tag == b'Z' {
            return tls;
        }
    }
}

#[tokio::test]
async fn a_refused_probe_keeps_the_socket_for_a_plaintext_startup() {
    // Without a pair the probe is answered `N`, and the peer sends its startup
    // packet on the same socket: a refusal is not a close.
    let (addr, ended) = serve_with(BUDGET, TlsOffering::plaintext()).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream
        .write_all(&frame(&super::SSL_REQUEST_CODE.to_be_bytes()))
        .await
        .expect("write probe");
    let mut answer = [0_u8; 1];
    stream
        .read_exact(&mut answer)
        .await
        .expect("read the probe answer");
    assert_eq!(&answer, b"N");
    stream
        .write_all(&startup_message(&[("user", "alice")]))
        .await
        .expect("write startup");
    let (tag, payload) = read_frame(&mut stream).await;
    assert_eq!(tag, b'R');
    assert_eq!(payload, 0_i32.to_be_bytes());
    assert_eq!(ended.await.expect("phase ended"), None);
}

#[tokio::test]
async fn a_probe_is_upgraded_when_a_pair_is_configured() {
    // `S` hands the socket to rustls: the startup packet and the
    // AuthenticationOk behind it travel on the handshake the client completed.
    let (_guard, offering) = required_offering();
    let (addr, ended) = serve_with(BUDGET, offering).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream
        .write_all(&frame(&super::SSL_REQUEST_CODE.to_be_bytes()))
        .await
        .expect("write probe");
    let mut answer = [0_u8; 1];
    stream
        .read_exact(&mut answer)
        .await
        .expect("read the probe answer");
    assert_eq!(&answer, b"S");
    let mut tls = tls_connector()
        .connect(server_name(), stream)
        .await
        .expect("handshake");
    tls.write_all(&startup_message(&[
        ("user", "alice"),
        ("database", "opendb"),
    ]))
    .await
    .expect("write startup");
    let mut tag = [0_u8; 1];
    tls.read_exact(&mut tag).await.expect("read the frame tag");
    assert_eq!(tag[0], b'R');
    // The frame length word, then the AuthenticationOk code it carries.
    let mut frame = [0_u8; 8];
    tls.read_exact(&mut frame)
        .await
        .expect("read the AuthenticationOk");
    assert_eq!(
        frame,
        [0, 0, 0, 8, 0, 0, 0, 0],
        "expected AuthenticationOk inside TLS"
    );
    assert_eq!(ended.await.expect("phase ended"), None);
}

#[tokio::test]
async fn a_required_listener_refuses_plaintext_before_auth() {
    // The database shown defaults to the login name when the packet omits it.
    for (parameters, database) in [
        (vec![("user", "alice"), ("database", "otherdb")], "otherdb"),
        (vec![("user", "alice")], "alice"),
    ] {
        let (_guard, offering) = required_offering();
        let (addr, ended) = serve_with(BUDGET, offering).await;
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream
            .write_all(&startup_message(&parameters))
            .await
            .expect("write startup");
        let (code, message) = refusal(&mut stream).await;
        assert_eq!(code, "28000", "{parameters:?}");
        assert_eq!(
            message,
            format!(
                "pgwire access rejected for user \"alice\", database \"{database}\", no encryption"
            ),
            "{parameters:?}"
        );
        assert_eq!(
            ended.await.expect("phase ended"),
            Some(RejectReason::Policy),
            "{parameters:?}"
        );
    }
}

/// One well-formed 16-byte CancelRequest: its code and the two words that name
/// the query a peer would cancel, neither of which this server ever issued.
fn cancel_request() -> Vec<u8> {
    let mut payload = super::CANCEL_REQUEST_CODE.to_be_bytes().to_vec();
    payload.extend_from_slice(&7_i32.to_be_bytes());
    payload.extend_from_slice(&11_i32.to_be_bytes());
    frame(&payload)
}

/// Sends one probe and returns the single byte the server answered with.
async fn probe_answer(stream: &mut TcpStream, code: i32) -> u8 {
    stream
        .write_all(&frame(&code.to_be_bytes()))
        .await
        .expect("write probe");
    let mut answer = [0_u8; 1];
    stream
        .read_exact(&mut answer)
        .await
        .expect("read the probe answer");
    answer[0]
}

#[tokio::test]
async fn both_probes_are_answered_n_in_either_order() {
    // GSSAPI is not implemented and no pair is configured here, so each probe is
    // refused once, on the very socket the startup packet then arrives on.
    for order in [
        [super::GSSENC_REQUEST_CODE, super::SSL_REQUEST_CODE],
        [super::SSL_REQUEST_CODE, super::GSSENC_REQUEST_CODE],
    ] {
        let (addr, ended) = serve_with(BUDGET, TlsOffering::plaintext()).await;
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        for code in order {
            assert_eq!(probe_answer(&mut stream, code).await, b'N', "{order:?}");
        }
        stream
            .write_all(&startup_message(&[("user", "alice")]))
            .await
            .expect("write startup");
        let (tag, payload) = read_frame(&mut stream).await;
        assert_eq!(tag, b'R', "{order:?}");
        assert_eq!(payload, 0_i32.to_be_bytes(), "{order:?}");
        assert_eq!(ended.await.expect("phase ended"), None, "{order:?}");
    }
}

#[tokio::test]
async fn a_second_probe_of_the_same_kind_is_refused() {
    // Each probe asks for one negotiation, so a repeat is a malformed startup
    // rather than an answer the server repeats for free.
    for code in [super::SSL_REQUEST_CODE, super::GSSENC_REQUEST_CODE] {
        let (addr, ended) = serve_with(BUDGET, TlsOffering::plaintext()).await;
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        assert_eq!(probe_answer(&mut stream, code).await, b'N', "{code}");
        stream
            .write_all(&frame(&code.to_be_bytes()))
            .await
            .expect("write a second probe");
        let (sqlstate, message) = refusal(&mut stream).await;
        assert_eq!(sqlstate, "08P01", "{code}");
        assert_eq!(message, "invalid startup packet", "{code}");
        assert_eq!(
            ended.await.expect("phase ended"),
            Some(RejectReason::Framing),
            "{code}"
        );
    }
}

#[tokio::test]
async fn a_probe_inside_tls_is_refused() {
    // Probes belong to the plaintext face: a request code inside the handshake
    // would ask for a second negotiation this stream cannot start.
    let (_guard, offering) = required_offering();
    let (addr, ended) = serve_with(BUDGET, offering).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    assert_eq!(
        probe_answer(&mut stream, super::SSL_REQUEST_CODE).await,
        b'S'
    );
    let mut tls = tls_connector()
        .connect(server_name(), stream)
        .await
        .expect("handshake");
    tls.write_all(&frame(&super::SSL_REQUEST_CODE.to_be_bytes()))
        .await
        .expect("write the second probe");
    let (sqlstate, message) = refusal(&mut tls).await;
    assert_eq!(sqlstate, "08P01");
    assert_eq!(message, "invalid startup packet");
    assert_eq!(
        ended.await.expect("phase ended"),
        Some(RejectReason::Framing)
    );
}

#[tokio::test]
async fn a_cancel_request_closes_the_socket_without_a_reply() {
    // With no query to cancel the frame only ends the connection, and a probe
    // answered before it changes nothing.
    for probe in [None, Some(super::SSL_REQUEST_CODE)] {
        let (addr, ended) = serve_with(BUDGET, TlsOffering::plaintext()).await;
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        if let Some(code) = probe {
            assert_eq!(probe_answer(&mut stream, code).await, b'N', "{probe:?}");
        }
        stream
            .write_all(&cancel_request())
            .await
            .expect("write cancel");
        assert!(closed(&mut stream).await, "{probe:?}");
        assert_eq!(
            ended.await.expect("phase ended"),
            Some(RejectReason::Cancel),
            "{probe:?}"
        );
    }
}

#[tokio::test]
async fn a_cancel_request_inside_tls_closes_the_socket_without_a_reply() {
    let (_guard, offering) = required_offering();
    let (addr, ended) = serve_with(BUDGET, offering).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    assert_eq!(
        probe_answer(&mut stream, super::SSL_REQUEST_CODE).await,
        b'S'
    );
    let mut tls = tls_connector()
        .connect(server_name(), stream)
        .await
        .expect("handshake");
    tls.write_all(&cancel_request())
        .await
        .expect("write cancel");
    assert!(
        ended_without_data(&mut tls).await,
        "the encrypted peer was not closed"
    );
    assert_eq!(
        ended.await.expect("phase ended"),
        Some(RejectReason::Cancel)
    );
}

#[tokio::test]
async fn a_cancel_request_of_any_other_length_is_a_framing_error() {
    // The length word is what makes a cancel a cancel: anything but its own
    // sixteen bytes takes the startup framing path instead.
    for extra in [4_usize, 12] {
        let mut payload = super::CANCEL_REQUEST_CODE.to_be_bytes().to_vec();
        payload.resize(4 + extra, 0);
        let (sqlstate, message) = reject(&frame(&payload)).await;
        assert_eq!(sqlstate, "08P01", "payload of {} bytes", 4 + extra);
        assert_eq!(message, "invalid startup packet length");
    }
}

#[tokio::test]
async fn a_failed_handshake_closes_without_a_plaintext_retry() {
    // After `S` the socket belongs to rustls: a client that sends a startup
    // packet instead of a ClientHello is closed, never read as plaintext. rustls
    // puts a fatal alert record on the wire before that close, so the peer sees
    // a TLS alert or a bare EOF and never a PostgreSQL frame: no `E`, `R` or `S`
    // may begin what arrives here.
    let (_guard, offering) = required_offering();
    let (addr, ended) = serve_with(BUDGET, offering).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    assert_eq!(
        probe_answer(&mut stream, super::SSL_REQUEST_CODE).await,
        b'S'
    );
    stream
        .write_all(&startup_message(&[
            ("user", "alice"),
            ("database", "opendb"),
        ]))
        .await
        .expect("write a startup instead of a handshake");
    let received = received_before_close(&mut stream)
        .await
        .expect("the server kept the socket open after a failed handshake");
    assert!(
        !begins_a_server_message(&received),
        "a PostgreSQL frame followed the failed handshake: {received:?}"
    );
    assert!(
        only_tls_alerts(&received),
        "the server answered a failed handshake outside TLS: {received:?}"
    );
    assert_eq!(ended.await.expect("phase ended"), Some(RejectReason::Tls));
}

#[tokio::test]
async fn a_stalled_handshake_expires_under_the_accept_deadline() {
    // A ClientHello that never arrives is bounded by the deadline taken at
    // accept, not by a handshake timeout of its own.
    let (_guard, offering) = required_offering();
    let (addr, ended) = serve_with(Duration::from_millis(300), offering).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let started = Instant::now();
    assert_eq!(
        probe_answer(&mut stream, super::SSL_REQUEST_CODE).await,
        b'S'
    );
    assert!(
        closed(&mut stream).await,
        "the handshake outlived the deadline"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the deadline was restarted by the handshake"
    );
    assert_eq!(
        ended.await.expect("phase ended"),
        Some(RejectReason::Timeout)
    );
}

/// The password the SCRAM fixture record is derived for, and its salt and count.
pub(crate) const SCRAM_PASSWORD: &[u8] = b"pencil";
const SCRAM_SALT: [u8; 16] = [7_u8; 16];
const SCRAM_ITERATIONS: u32 = 4096;

/// One HMAC-SHA-256 tag, as the SCRAM key derivations take it.
fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    ring::hmac::sign(&ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key), data)
        .as_ref()
        .try_into()
        .expect("an HMAC-SHA-256 tag")
}

/// The client key, stored key and server key one password derives, the way a
/// SCRAM client derives them.
fn scram_keys(password: &[u8], salt: &[u8], iterations: u32) -> ([u8; 32], [u8; 32], [u8; 32]) {
    let mut salted = [0_u8; 32];
    ring::pbkdf2::derive(
        ring::pbkdf2::PBKDF2_HMAC_SHA256,
        std::num::NonZeroU32::new(iterations).expect("iterations"),
        salt,
        password,
        &mut salted,
    );
    let client_key = hmac_sha256(&salted, b"Client Key");
    let stored_key: [u8; 32] = ring::digest::digest(&ring::digest::SHA256, &client_key)
        .as_ref()
        .try_into()
        .expect("a SHA-256 digest");
    let server_key = hmac_sha256(&salted, b"Server Key");
    (client_key, stored_key, server_key)
}

/// A verifier file listing `alice` alone, derived from `SCRAM_PASSWORD`.
pub(crate) fn scram_verifiers() -> Arc<super::super::verifiers::Verifiers> {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;

    let (_client, stored, server) = scram_keys(SCRAM_PASSWORD, &SCRAM_SALT, SCRAM_ITERATIONS);
    let document = serde_json::json!({
        "iterations": SCRAM_ITERATIONS,
        "dummy_key": STANDARD.encode([9_u8; 32]),
        "users": [{
            "user": "alice",
            "verifier": format!(
                "SCRAM-SHA-256${}:{}${}:{}",
                SCRAM_ITERATIONS,
                STANDARD.encode(SCRAM_SALT),
                STANDARD.encode(stored),
                STANDARD.encode(server),
            ),
        }],
    });
    Arc::new(
        super::super::verifiers::parse(document.to_string().as_bytes()).expect("verifier fixture"),
    )
}

/// Runs one SCRAM pre-auth phase on a loopback socket with an explicit budget.
async fn serve_scram(
    budget: Duration,
    verifiers: Arc<super::super::verifiers::Verifiers>,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Receiver<Option<RejectReason>>,
) {
    serve_scram_with(budget, verifiers, TlsOffering::plaintext()).await
}

/// Runs one SCRAM pre-auth phase over a chosen TLS offering.
async fn serve_scram_with(
    budget: Duration,
    verifiers: Arc<super::super::verifiers::Verifiers>,
    tls: TlsOffering,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Receiver<Option<RejectReason>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let bind = listener.local_addr().expect("listener addr");
    let (ended_tx, ended_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (stream, _peer) = listener.accept().await.expect("accept");
        let reason = negotiate(
            stream,
            AuthMode::Scram(verifiers),
            Instant::now() + budget,
            tls,
        )
        .await
        .err();
        let _ = ended_tx.send(reason);
    });
    (bind, ended_rx)
}

/// Wraps one SASL payload in its `p` frame.
fn sasl_frame(payload: &[u8]) -> Vec<u8> {
    let mut message = vec![b'p'];
    message.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
    message.extend_from_slice(payload);
    message
}

/// Sends one SASL frame.
async fn send_sasl<S>(stream: &mut S, payload: &[u8])
where
    S: AsyncWrite + Unpin,
{
    stream
        .write_all(&sasl_frame(payload))
        .await
        .expect("write SASL frame");
}

/// Runs one SCRAM exchange as a client with `password` and the given GS2
/// header (`n,,` or `y,,`, re-encoded as the `c=` binding), the startup packet
/// for `user` already sent. `Ok` carries the verified server-final signature;
/// `Err` carries the sqlstate and text of the one FATAL refusal, after checking
/// the server then closed.
pub(crate) async fn scram_exchange<S>(
    stream: &mut S,
    user: &str,
    password: &[u8],
    gs2_header: &[u8],
) -> Result<String, (String, String)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;

    let code = |payload: &[u8]| i32::from_be_bytes(payload[..4].try_into().expect("auth code"));
    let (tag, payload) = read_frame(stream).await;
    assert_eq!(tag, b'R');
    assert_eq!(code(&payload), 10);
    assert_eq!(&payload[4..], b"SCRAM-SHA-256\0\0");
    let bare = format!("n={user},r=testclientnonce123");
    let mut message = gs2_header.to_vec();
    message.extend_from_slice(bare.as_bytes());
    let mut initial = b"SCRAM-SHA-256\0".to_vec();
    initial.extend_from_slice(&(message.len() as i32).to_be_bytes());
    initial.extend_from_slice(&message);
    send_sasl(stream, &initial).await;
    let (tag, payload) = read_frame(stream).await;
    assert_eq!(tag, b'R');
    assert_eq!(code(&payload), 11);
    let server_first = String::from_utf8(payload[4..].to_vec()).expect("server-first utf8");
    let field = |name: &str| {
        server_first
            .split(',')
            .find_map(|part| part.strip_prefix(&format!("{name}=")))
            .expect("challenge field")
            .to_owned()
    };
    let server_nonce = field("r");
    assert!(
        server_nonce.starts_with("testclientnonce123"),
        "{server_nonce}"
    );
    let (client_key, stored_key, server_key) = scram_keys(
        password,
        &STANDARD.decode(field("s")).expect("salt"),
        field("i").parse().expect("iterations"),
    );
    let without_proof = format!("c={},r={server_nonce}", STANDARD.encode(gs2_header));
    let transcript = format!("{bare},{server_first},{without_proof}");
    let client_signature = hmac_sha256(&stored_key, transcript.as_bytes());
    let mut proof = [0_u8; 32];
    for index in 0..32 {
        proof[index] = client_key[index] ^ client_signature[index];
    }
    send_sasl(
        stream,
        format!("{without_proof},p={}", STANDARD.encode(proof)).as_bytes(),
    )
    .await;
    let (tag, payload) = read_frame(stream).await;
    if tag == b'E' {
        let fields = error_fields(&payload);
        let get = |wanted: u8| {
            fields
                .iter()
                .find(|(w, _)| *w == wanted)
                .map(|(_, text)| text.clone())
                .unwrap_or_default()
        };
        assert_eq!(get(b'S'), "FATAL", "{fields:?}");
        let mut closing = [0_u8; 1];
        assert_eq!(
            stream.read(&mut closing).await.expect("read after FATAL"),
            0
        );
        return Err((get(b'C'), get(b'M')));
    }
    assert_eq!(tag, b'R');
    assert_eq!(code(&payload), 12);
    let server_final = String::from_utf8(payload[4..].to_vec()).expect("server-final utf8");
    assert_eq!(
        server_final,
        format!(
            "v={}",
            STANDARD.encode(hmac_sha256(&server_key, transcript.as_bytes()))
        )
    );
    let (tag, payload) = read_frame(stream).await;
    assert_eq!(tag, b'R');
    assert_eq!(code(&payload), 0);
    Ok(server_final.strip_prefix("v=").expect("v=").to_owned())
}

#[tokio::test]
async fn a_scram_exchange_admits_the_listed_login() {
    let (addr, ended) = serve_scram(BUDGET, scram_verifiers()).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream
        .write_all(&startup_message(&[
            ("user", "alice"),
            ("database", "opendb"),
        ]))
        .await
        .expect("write startup");
    scram_exchange(&mut stream, "alice", SCRAM_PASSWORD, b"n,,")
        .await
        .expect("the listed login with its password");
    assert_eq!(ended.await.expect("phase ended"), None);
}

/// Lot 19 item 6: a client that supports channel binding but was not offered
/// SCRAM-SHA-256-PLUS sends GS2 `y,,` — over TLS too. The exchange helper
/// asserts the advertised mechanisms are exactly `SCRAM-SHA-256`, so this
/// pins the design behaviour for a PLUS-less server: `y,,` with its `c=`
/// re-encoding authenticates like `n,,` instead of being refused.
#[tokio::test]
async fn a_gs2_y_client_authenticates_over_tls_when_plus_is_not_advertised() {
    let (_guard, offering) = required_offering();
    let (addr, ended) = serve_scram_with(BUDGET, scram_verifiers(), offering).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    assert_eq!(
        probe_answer(&mut stream, super::SSL_REQUEST_CODE).await,
        b'S'
    );
    let mut tls = tls_connector()
        .connect(server_name(), stream)
        .await
        .expect("handshake");
    tls.write_all(&startup_message(&[
        ("user", "alice"),
        ("database", "opendb"),
    ]))
    .await
    .expect("write startup");
    scram_exchange(&mut tls, "alice", SCRAM_PASSWORD, b"y,,")
        .await
        .expect("a y,, login over TLS against a PLUS-less server");
    assert_eq!(ended.await.expect("phase ended"), None);
}

#[tokio::test]
async fn a_wrong_password_and_an_unknown_login_earn_one_credentials_fatal() {
    // Both refusals have the same shape after the challenge: the unknown login
    // was given a dummy salt, so nothing before the proof separates the cases.
    for (user, password) in [("alice", b"wrong".as_slice()), ("mallory", SCRAM_PASSWORD)] {
        let (addr, ended) = serve_scram(BUDGET, scram_verifiers()).await;
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream
            .write_all(&startup_message(&[("user", user)]))
            .await
            .expect("write startup");
        let (code, message) = scram_exchange(&mut stream, user, password, b"n,,")
            .await
            .expect_err("a refused login");
        assert_eq!(code, "28P01", "{user}");
        assert_eq!(
            message,
            format!("password authentication failed for user \"{user}\""),
            "{user}"
        );
        assert_eq!(
            ended.await.expect("phase ended"),
            Some(RejectReason::Credentials),
            "{user}"
        );
    }
}

#[tokio::test]
async fn a_query_before_authentication_is_refused_not_run() {
    // A simple-query frame where the initial response belongs is not SQL: only
    // the `p` tag is read in this phase, and anything else is refused.
    let (addr, ended) = serve_scram(BUDGET, scram_verifiers()).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream
        .write_all(&startup_message(&[("user", "alice")]))
        .await
        .expect("write startup");
    let (tag, payload) = read_frame(&mut stream).await;
    assert_eq!(tag, b'R');
    assert_eq!(
        i32::from_be_bytes(payload[..4].try_into().expect("code")),
        10
    );
    let query = b"SELECT 1\0";
    let mut frame = vec![b'Q'];
    frame.extend_from_slice(&((query.len() + 4) as u32).to_be_bytes());
    frame.extend_from_slice(query);
    stream.write_all(&frame).await.expect("write query");
    let (code, message) = refusal(&mut stream).await;
    assert_eq!(code, "08P01");
    assert_eq!(message, "invalid SCRAM response");
    assert_eq!(
        ended.await.expect("phase ended"),
        Some(RejectReason::Framing)
    );
}

#[tokio::test]
async fn a_stalled_sasl_exchange_expires_on_the_accept_deadline() {
    // The second client message never arrives: the deadline taken at accept
    // closes the socket silently, challenge already sent.
    let (addr, ended) = serve_scram(Duration::from_millis(300), scram_verifiers()).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream
        .write_all(&startup_message(&[("user", "alice")]))
        .await
        .expect("write startup");
    let (tag, _) = read_frame(&mut stream).await;
    assert_eq!(tag, b'R');
    let mut message = b"n,,n=alice,r=testclientnonce123".to_vec();
    let mut initial = b"SCRAM-SHA-256\0".to_vec();
    initial.extend_from_slice(&(message.len() as i32).to_be_bytes());
    initial.append(&mut message);
    send_sasl(&mut stream, &initial).await;
    let (tag, _) = read_frame(&mut stream).await;
    assert_eq!(tag, b'R');
    assert!(
        closed(&mut stream).await,
        "the stalled exchange outlived its deadline"
    );
    assert_eq!(
        ended.await.expect("phase ended"),
        Some(RejectReason::Timeout)
    );
}

/// A connected client-server pair on loopback, for the attachment tests: the
/// server side is handed to `attach` and the client side reads what it writes.
async fn socket_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("listener addr");
    let client = TcpStream::connect(addr).await.expect("connect");
    let (server, _peer) = listener.accept().await.expect("accept");
    (client, server)
}

#[tokio::test]
async fn attach_failure_sends_one_08006_and_no_session_ready_frames() {
    // AuthenticationOk already flushed when attachment fails: the peer reads
    // the one attachment FATAL and then the close, with no ParameterStatus or
    // ReadyForQuery in between (`refusal` reads the first frame, then EOF).
    let (mut client, mut server) = socket_pair().await;
    let opening = async { Err::<(), anyhow::Error>(anyhow::anyhow!("injected attach failure")) };
    assert!(
        attach(&mut server, Duration::from_secs(5), opening)
            .await
            .is_err()
    );
    let (code, message) = refusal(&mut client).await;
    assert_eq!(code, "08006");
    assert_eq!(message, "could not attach SQL session");
}

#[tokio::test]
async fn attach_stall_expires_to_the_same_08006() {
    let (mut client, mut server) = socket_pair().await;
    let opening = async { std::future::pending::<Result<(), anyhow::Error>>().await };
    assert!(
        attach(&mut server, Duration::from_millis(100), opening)
            .await
            .is_err()
    );
    let (code, message) = refusal(&mut client).await;
    assert_eq!(code, "08006");
    assert_eq!(message, "could not attach SQL session");
}

#[tokio::test]
async fn attach_success_writes_nothing() {
    // The session-ready batch belongs to the caller: a successful attachment
    // leaves the socket silent for it.
    let (mut client, mut server) = socket_pair().await;
    let opened = attach(&mut server, Duration::from_secs(5), async {
        Ok::<u32, anyhow::Error>(7)
    })
    .await;
    assert_eq!(opened.expect("attached"), 7);
    let mut byte = [0_u8; 1];
    assert!(
        tokio::time::timeout(Duration::from_millis(100), client.read(&mut byte))
            .await
            .is_err()
    );
}

/// COPY belongs to the session, not to the transport: the text copy
/// sub-protocol runs on the encrypted stream, CopyInResponse included.
#[tokio::test]
async fn a_simple_copy_runs_on_the_tls_stream() {
    let (_guard, offering) = required_offering();
    let (addr, _data) = serve_listener_with(PreAuthLimits::default(), offering).await;
    let mut tls = tls_login(addr).await;
    assert_eq!(
        run(
            &mut tls,
            "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"
        )
        .await
        .code(),
        None
    );

    assert_eq!(
        start_copy(&mut tls, "COPY accounts FROM STDIN")
            .await
            .expect("copy start"),
        (0, 2),
        "CopyInResponse announces text format and both table columns"
    );
    send_copy_data(&mut tls, "1\tAda\n")
        .await
        .expect("first frame");
    // A second frame proves the payload is accumulated on the encrypted stream.
    send_copy_data(&mut tls, "2\tGrace\n")
        .await
        .expect("second frame");
    send_copy_done(&mut tls).await.expect("copy done");

    let response = read_response(&mut tls).await.expect("copy result");
    assert_eq!(response.code(), None);
    assert_eq!(response.tags, vec!["COPY 2".to_string()]);
    assert_eq!(count_rows(&mut tls, "accounts").await, 2);
}

/// The extended protocol carries the same copy: Execute enters the copy
/// sub-protocol, Sync closes the pipeline inside the open transaction and the
/// commit makes the copied rows visible.
#[tokio::test]
async fn an_extended_copy_commits_with_its_transaction_over_tls() {
    let (_guard, offering) = required_offering();
    let (addr, _data) = serve_listener_with(PreAuthLimits::default(), offering).await;
    let mut tls = tls_login(addr).await;
    assert_eq!(
        run(
            &mut tls,
            "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"
        )
        .await
        .code(),
        None
    );
    let begin = run(&mut tls, "BEGIN").await;
    assert_eq!(begin.code(), None);
    assert_eq!(begin.status, b'T', "BEGIN did not open a transaction");

    let mut pipeline = parse_msg("", "COPY accounts FROM STDIN", &[]);
    pipeline.extend_from_slice(&bind_msg("", "", &[], &[], &[]));
    pipeline.extend_from_slice(&execute_msg("", 0));
    tls.write_all(&pipeline)
        .await
        .expect("parse, bind, execute");

    // ParseComplete and BindComplete precede the copy-in announcement: the
    // copy reached through Execute is served, not refused.
    let mut headers = Vec::new();
    let (format, columns) = loop {
        let (tag, payload) = read_frame(&mut tls).await;
        if tag == b'G' {
            assert!(payload.len() >= 3, "CopyInResponse truncated");
            break (payload[0], u16::from_be_bytes([payload[1], payload[2]]));
        }
        assert_ne!(
            tag,
            b'E',
            "the extended copy was refused: {:?}",
            error_fields(&payload)
        );
        headers.push(tag);
    };
    assert_eq!(headers, vec![b'1', b'2']);
    assert_eq!((format, columns), (0, 2), "text format, both columns");

    send_copy_data(&mut tls, "1\tAda\n2\tGrace\n")
        .await
        .expect("copy data");
    send_copy_done(&mut tls).await.expect("copy done");
    let (tag, payload) = read_frame(&mut tls).await;
    assert_eq!(
        tag,
        b'C',
        "expected the COPY tag: {:?}",
        error_fields(&payload)
    );
    assert_eq!(payload, "COPY 2\0".as_bytes());

    // Sync ends the pipeline, and the transaction it ran in is still open.
    tls.write_all(&sync_msg()).await.expect("sync");
    let (tag, payload) = read_frame(&mut tls).await;
    assert_eq!(tag, b'Z');
    assert_eq!(payload, vec![b'T']);

    let commit = run(&mut tls, "COMMIT").await;
    assert_eq!(commit.code(), None);
    assert_eq!(commit.status, b'I');
    assert_eq!(count_rows(&mut tls, "accounts").await, 2);
}

/// Sync is the recovery boundary on the encrypted stream too: a copy that
/// fails in an open block leaves it aborted, and the ReadyForQuery that
/// answers Sync says so instead of leaving the peer on a silent socket.
#[tokio::test]
async fn sync_recovers_an_aborted_block_after_a_failed_copy_over_tls() {
    let (_guard, offering) = required_offering();
    let (addr, _data) = serve_listener_with(PreAuthLimits::default(), offering).await;
    let mut tls = tls_login(addr).await;
    assert_eq!(
        run(
            &mut tls,
            "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"
        )
        .await
        .code(),
        None
    );
    assert_eq!(run(&mut tls, "BEGIN").await.status, b'T');

    let mut pipeline = parse_msg("", "COPY accounts FROM STDIN", &[]);
    pipeline.extend_from_slice(&bind_msg("", "", &[], &[], &[]));
    pipeline.extend_from_slice(&execute_msg("", 0));
    tls.write_all(&pipeline)
        .await
        .expect("parse, bind, execute");
    loop {
        let (tag, _payload) = read_frame(&mut tls).await;
        if tag == b'G' {
            break;
        }
        assert_ne!(tag, b'E', "the copy was refused before CopyInResponse");
    }

    // A duplicate primary key fails the whole copy: nothing of the payload is
    // written, and the block stays aborted until the client syncs.
    send_copy_data(&mut tls, "1\tAda\n1\tGrace\n")
        .await
        .expect("copy data");
    send_copy_done(&mut tls).await.expect("copy done");
    let (tag, payload) = read_frame(&mut tls).await;
    assert_eq!(tag, b'E', "expected the copy to fail");
    let sqlstate = error_fields(&payload)
        .into_iter()
        .find(|(field, _)| *field == b'C')
        .map(|(_, text)| text)
        .unwrap_or_default();
    assert_eq!(sqlstate, "23505");

    tls.write_all(&sync_msg()).await.expect("sync");
    let (tag, payload) = read_frame(&mut tls).await;
    assert_eq!(tag, b'Z', "Sync did not recover the connection");
    assert_eq!(payload, vec![b'E'], "the block must still be aborted");

    let rollback = run(&mut tls, "ROLLBACK").await;
    assert_eq!(rollback.code(), None);
    assert_eq!(rollback.status, b'I');
    assert_eq!(count_rows(&mut tls, "accounts").await, 0);
}
