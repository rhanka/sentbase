//! What the pre-auth boundary is allowed to report, how it classifies failures,
//! and what a startup packet must look like to cross it. The regression pinned
//! here is the listener event: it may name a reason and a peer, never the
//! startup bytes or an error chain.

use std::io::Write;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

use super::super::{CopyLimits, serve_on_with_preauth};
use super::{
    AuthMode, MAX_STARTUP_PACKET_LEN, PreAuthLimits, RejectReason, TlsMode, TlsOffering,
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
            AuthMode::select(bind, peer),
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

/// Reads one tag-and-payload frame.
async fn read_frame(stream: &mut TcpStream) -> (u8, Vec<u8>) {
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
async fn refusal(stream: &mut TcpStream) -> (String, String) {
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

    assert_eq!(AuthMode::select(loopback, loopback), AuthMode::Trust);
    assert_eq!(AuthMode::select(bound, loopback), AuthMode::Transitional);
    assert_eq!(AuthMode::select(loopback, remote), AuthMode::Transitional);
    assert_eq!(AuthMode::select(bound, remote), AuthMode::Transitional);
}

/// Boots one ephemeral pgwire listener with explicit pre-auth limits. The
/// returned temp dir keeps the durable files alive for the whole test.
async fn serve_listener(limits: PreAuthLimits) -> (SocketAddr, tempfile::TempDir) {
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
            TlsOffering::plaintext(),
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
async fn closed(stream: &mut TcpStream) -> bool {
    let mut byte = [0_u8; 1];
    matches!(
        tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte)).await,
        Ok(Ok(0))
    )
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
fn required_offering() -> (tempfile::TempDir, TlsOffering) {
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
fn tls_connector() -> tokio_rustls::TlsConnector {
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
fn server_name() -> rustls_pki_types::ServerName<'static> {
    rustls_pki_types::ServerName::try_from("localhost").expect("server name")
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
