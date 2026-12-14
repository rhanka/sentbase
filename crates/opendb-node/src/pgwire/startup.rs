//! Pre-authentication phase of one pgwire connection.
//!
//! The phase decides whether a peer becomes a session and ends at the
//! AuthenticationOk flush; the session attaches after it. A failure here is
//! reduced to a fixed reason on the way out, so the listener logs an outcome
//! without the bytes that caused it, their text or any error chain.
//!
//! A TLS connection is negotiated inside this phase: the peer probes on the raw
//! socket, `S` hands that socket to rustls, and the startup packet and every
//! reply after it travel encrypted on the same deadline.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls;

use super::scram::{ScramError, auth_message, parse_final, parse_initial};
use super::verifiers::Verifiers;
use super::{
    ConnectionStream, FramingError, PROTOCOL_VERSION_3, SSL_REQUEST_CODE, push_error_response_full,
    push_message, read_i32, read_len, write_and_flush, write_authentication_ok,
};

/// Largest startup packet accepted, its length word included.
const MAX_STARTUP_PACKET_LEN: usize = 10_000;
/// Largest login name accepted, in UTF-8 bytes.
const MAX_USER_LEN: usize = 63;
/// Longest identity echoed in a client message, in characters: a startup packet
/// may name a database of its own length, and the reply must not repeat it.
const MAX_DISPLAY_IDENTITY_CHARS: usize = 63;
/// GSSAPI encryption request. This server has no GSSAPI, so a plaintext probe is
/// answered `N`.
const GSSENC_REQUEST_CODE: i32 = 80877104;
/// CancelRequest. This server issues no BackendKeyData, so nothing can be
/// cancelled and a well-formed one only ends the connection.
const CANCEL_REQUEST_CODE: i32 = 80877102;
/// The only length a CancelRequest may carry, its own length word and the two
/// words behind its code included.
const CANCEL_REQUEST_LEN: u32 = 16;

/// Limits of the pre-auth phase: how long one connection has, from accept
/// through the AuthenticationOk flush, and how many may be in it at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PreAuthLimits {
    /// Absolute time from accept to the AuthenticationOk flush.
    pub(crate) budget: Duration,
    /// Concurrent connections one listener may hold before a session attaches.
    pub(crate) cap: usize,
}

impl Default for PreAuthLimits {
    fn default() -> Self {
        // One absolute 10-second deadline and 64 pre-auth permits per listener.
        // TLS and the SASL exchange reuse the deadline as those phases land
        // instead of adding their own.
        Self {
            budget: Duration::from_secs(10),
            cap: 64,
        }
    }
}

impl PreAuthLimits {
    /// The deadline a connection accepted now has to be done by.
    pub(crate) fn deadline(self) -> Instant {
        Instant::now() + self.budget
    }
}

/// Whether a listener admits a plaintext startup packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TlsMode {
    /// Either transport: a peer without TLS is admitted.
    Allow,
    /// TLS only: a plaintext startup packet is refused before authentication.
    Require,
}

impl TlsMode {
    /// The setting this policy was selected with, for the startup event.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Require => "require",
        }
    }
}

/// What a listener offers a peer that probes for TLS before its startup packet.
///
/// The pair travels as one value: a probe is answered `S` only when both the
/// certificate and its key loaded, so no listener can advertise an encryption it
/// cannot finish.
#[derive(Clone)]
pub(crate) struct TlsOffering {
    /// The pair rustls presents, when a certificate and a key are configured.
    config: Option<Arc<rustls::ServerConfig>>,
    /// Whether a plaintext startup packet is refused.
    mode: TlsMode,
}

impl TlsOffering {
    /// One listener's pair and policy, as the node loaded them before binding.
    pub(crate) fn new(config: Option<Arc<rustls::ServerConfig>>, mode: TlsMode) -> Self {
        Self { config, mode }
    }

    /// A listener without a certificate, for tests: every probe is answered `N`
    /// and a plaintext startup packet is admitted.
    #[cfg(test)]
    pub(crate) fn plaintext() -> Self {
        Self {
            config: None,
            mode: TlsMode::Allow,
        }
    }

    /// Whether a probe may be upgraded at all.
    pub(crate) fn upgrades(&self) -> bool {
        self.config.is_some()
    }

    /// Swaps the socket for a TLS stream once `S` has been flushed.
    ///
    /// The handshake belongs to the pre-auth phase, so the accept deadline bounds
    /// it and a failure closes the socket without a reply or a plaintext retry.
    async fn upgrade(&self, socket: TcpStream) -> Result<Box<dyn ConnectionStream>, RejectReason> {
        let Some(config) = self.config.as_ref() else {
            return Err(RejectReason::Tls);
        };
        let stream = TlsAcceptor::from(Arc::clone(config))
            .accept(socket)
            .await
            .map_err(|_error| RejectReason::Tls)?;
        Ok(Box::new(stream))
    }
}

/// Fixed reason a connection stopped before a session could attach. The set is
/// closed on purpose: a pre-auth event names one of these and the peer, nothing
/// else.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RejectReason {
    /// The socket, the flush or the startup reply failed.
    Io,
    /// The TLS handshake did not complete.
    Tls,
    /// Startup bytes that break the frame layout.
    Framing,
    /// A well-framed request this server does not serve.
    Policy,
    /// A well-formed proof for a login this server cannot admit.
    Credentials,
    /// The pre-auth deadline expired before the phase ended.
    Timeout,
    /// A well-formed CancelRequest ended the connection, silently.
    Cancel,
}

impl RejectReason {
    /// Classifies a pre-auth failure. Reading the chain here is what keeps it
    /// out of the listener event: only the reason survives.
    fn of(error: &anyhow::Error) -> Self {
        if error.downcast_ref::<FramingError>().is_some() {
            Self::Framing
        } else if error.downcast_ref::<std::io::Error>().is_some() {
            Self::Io
        } else {
            Self::Policy
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Io => "io",
            Self::Tls => "tls",
            Self::Framing => "framing",
            Self::Policy => "policy",
            Self::Credentials => "credentials",
            Self::Timeout => "timeout",
            Self::Cancel => "cancel",
        }
    }
}

/// How the phase answers a peer whose startup packet parsed.
///
/// A shipping binary only ever holds `Transitional`: the path it already had,
/// which admits the peer until Lot 14 requires a verifier file. `Trust` exists
/// in test builds alone, for a pair that is loopback at both ends, so the Rust
/// wire tests reach a session and no shipping binary contains the arm. `Scram`
/// carries the verifier file the exchange runs against; tests select it
/// explicitly until the Lot 14 cutover makes it the shipping mode.
#[derive(Clone)]
pub(crate) enum AuthMode {
    #[cfg(test)]
    Trust,
    Transitional,
    #[allow(dead_code)]
    Scram(Arc<Verifiers>),
}

impl std::fmt::Debug for AuthMode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(test)]
            Self::Trust => formatter.write_str("Trust"),
            Self::Transitional => formatter.write_str("Transitional"),
            Self::Scram(_) => formatter.write_str("Scram(..)"),
        }
    }
}

impl PartialEq for AuthMode {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            #[cfg(test)]
            (Self::Trust, Self::Trust) => true,
            (Self::Transitional, Self::Transitional) => true,
            (Self::Scram(left), Self::Scram(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }
}

impl Eq for AuthMode {}

impl AuthMode {
    /// Picks the mode once per accepted connection.
    pub(crate) fn select(bind: SocketAddr, peer: SocketAddr) -> Self {
        #[cfg(test)]
        if bind.ip().is_loopback() && peer.ip().is_loopback() {
            return Self::Trust;
        }
        #[cfg(not(test))]
        let _ = (bind, peer);
        Self::Transitional
    }

    /// The phase's last write. `Trust` and the transitional path send
    /// `AuthenticationOk` at once; the SCRAM arm drives the exchange and sends
    /// it only behind a proof the verifier file admits. Matching here keeps the
    /// shipping build's single reachable arm next to the send.
    async fn authenticate(
        self,
        stream: &mut dyn ConnectionStream,
        user: &str,
    ) -> Result<(), RejectReason> {
        match self {
            #[cfg(test)]
            Self::Trust => write_authentication_ok(stream)
                .await
                .map_err(|_error| RejectReason::Io),
            Self::Transitional => write_authentication_ok(stream)
                .await
                .map_err(|_error| RejectReason::Io),
            Self::Scram(verifiers) => scram_exchange(stream, user, &verifiers).await,
        }
    }
}

/// Fixed failures of a startup packet: the SQLSTATE and text the client sees,
/// and the reason the listener logs. None of them carries packet bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StartupError {
    /// A length word outside the accepted range.
    Length,
    /// Layout, encoding, a repeated login name or an unexpected protocol.
    Layout,
    /// No login name this server can look up.
    User,
}

impl StartupError {
    fn sqlstate(self) -> &'static str {
        match self {
            Self::Length | Self::Layout => "08P01",
            Self::User => "28000",
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::Length => "invalid startup packet length",
            Self::Layout => "invalid startup packet",
            Self::User => "no PostgreSQL user name specified in startup packet",
        }
    }

    fn reason(self) -> RejectReason {
        match self {
            Self::Length | Self::Layout => RejectReason::Framing,
            Self::User => RejectReason::Policy,
        }
    }
}

/// What one accepted startup packet names: the login name this server looks up,
/// and the database a refusal displays.
struct StartupIdentity {
    user: String,
    database: String,
}

/// Splits one NUL-terminated field off the front of `bytes`.
fn split_nul(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let at = bytes.iter().position(|byte| *byte == 0)?;
    Some((&bytes[..at], &bytes[at + 1..]))
}

/// Validates the length word of one startup packet before any payload buffer
/// exists, so a rejected packet costs no allocation: a packet carries its
/// protocol version at least and the startup cap at most.
fn startup_payload_len(len: u32) -> Result<usize, StartupError> {
    let len = usize::try_from(len).map_err(|_error| StartupError::Length)?;
    if !(8..=MAX_STARTUP_PACKET_LEN).contains(&len) {
        return Err(StartupError::Length);
    }
    Ok(len - 4)
}

/// Validates the payload of one protocol 3.0 startup packet: complete
/// NUL-terminated UTF-8 key/value pairs, then one final NUL, and exactly one
/// nonempty login name of at most 63 bytes. The database may be absent, empty
/// or different from the login name, and extra parameters are accepted: nothing
/// before the SQL session reads them.
///
/// The identity is only returned for a refusal: the login name is looked up in
/// the verifier file and the database names what the peer asked for when TLS is
/// required, defaulting to the login name when the packet omits it.
fn validate_startup(payload: &[u8]) -> Result<StartupIdentity, StartupError> {
    let mut rest = payload.get(4..).ok_or(StartupError::Length)?;
    let mut user: Option<&str> = None;
    let mut database: Option<&str> = None;
    loop {
        let (key, after_key) = split_nul(rest).ok_or(StartupError::Layout)?;
        if key.is_empty() {
            // One final NUL ends the packet: nothing may follow it.
            if !after_key.is_empty() {
                return Err(StartupError::Layout);
            }
            break;
        }
        let (value, after_value) = split_nul(after_key).ok_or(StartupError::Layout)?;
        let key = std::str::from_utf8(key).map_err(|_error| StartupError::Layout)?;
        let value = std::str::from_utf8(value).map_err(|_error| StartupError::Layout)?;
        if key == "user" {
            // Exactly one login name: a packet naming two is ambiguous about who
            // logs in, so it is malformed rather than last-one-wins.
            if user.is_some() {
                return Err(StartupError::Layout);
            }
            user = Some(value);
        }
        if key == "database" && database.is_none() {
            database = Some(value);
        }
        rest = after_value;
    }
    match user {
        Some(user) if !user.is_empty() && user.len() <= MAX_USER_LEN => Ok(StartupIdentity {
            user: user.to_owned(),
            database: database.unwrap_or(user).to_owned(),
        }),
        _ => Err(StartupError::User),
    }
}

/// Writes one FATAL on the applicable PostgreSQL transport and then closes the
/// connection cleanly. Best effort: a peer that already vanished still leaves
/// one.
///
/// The write half is shut down after the flush. On a plain socket that is the
/// final FIN; on the TLS face it sends the `close_notify` first, because rustls
/// reports a socket that vanished without one as a truncated record, so the peer
/// would read this reply as a broken stream instead of the close libpq expects.
/// The silent closes, a cancel or an expired deadline, keep the bare drop: they
/// carry no reply for a truncation to spoil.
async fn fatal(stream: &mut dyn ConnectionStream, sqlstate: &str, message: &str) {
    let mut buffer = Vec::new();
    if push_error_response_full(&mut buffer, "FATAL", sqlstate, message, None, None, None).is_ok() {
        let _ = write_and_flush(stream, &buffer).await;
        // Bounded by the phase deadline `negotiate` applies to this whole call.
        let _ = stream.shutdown().await;
    }
}

/// Writes the one FATAL a rejected startup earns and returns the reason the
/// listener logs.
async fn reject(stream: &mut dyn ConnectionStream, error: StartupError) -> RejectReason {
    fatal(stream, error.sqlstate(), error.message()).await;
    error.reason()
}

/// Renders one identity from a startup packet for a client message: the quote and
/// the backslash are escaped, control characters become `?`, and the value is cut
/// short so a packet cannot shape a long reply.
fn display_identity(value: &str) -> String {
    let mut shown = String::new();
    for character in value.chars().take(MAX_DISPLAY_IDENTITY_CHARS) {
        match character {
            '"' | '\\' => {
                shown.push('\\');
                shown.push(character);
            }
            character if character.is_control() => shown.push('?'),
            character => shown.push(character),
        }
    }
    shown
}

/// Writes the one FATAL a plaintext peer earns while TLS is required. It comes
/// before authentication, so a peer that refuses to encrypt never sees a
/// password challenge, and it names what it tried to open.
async fn refuse_plaintext(
    stream: &mut dyn ConnectionStream,
    identity: &StartupIdentity,
) -> RejectReason {
    let message = format!(
        "pgwire access rejected for user \"{}\", database \"{}\", no encryption",
        display_identity(&identity.user),
        display_identity(&identity.database)
    );
    fatal(stream, "28000", &message).await;
    RejectReason::Policy
}

/// Writes the one FATAL a refused SCRAM message earns and returns the reason
/// the listener logs for it.
async fn scram_fatal(stream: &mut dyn ConnectionStream, error: ScramError) -> RejectReason {
    fatal(stream, error.sqlstate(), error.message()).await;
    match error {
        ScramError::Mechanism => RejectReason::Policy,
        ScramError::Malformed | ScramError::Stage => RejectReason::Framing,
    }
}

/// Reads one SASL frame body. Only the `p` tag belongs to this phase: any other
/// tag is a frame this exchange cannot use, refused before its length is read.
/// The length word is validated before its payload is allocated, both client
/// stages under one 8 KiB cap. A vanished peer is a silent I/O close.
async fn read_sasl_payload(stream: &mut dyn ConnectionStream) -> Result<Vec<u8>, RejectReason> {
    let mut tag = [0_u8; 1];
    stream
        .read_exact(&mut tag)
        .await
        .map_err(|_error| RejectReason::Io)?;
    if tag[0] != b'p' {
        return Err(scram_fatal(stream, ScramError::Malformed).await);
    }
    let len = read_len(stream)
        .await
        .map_err(|error| RejectReason::of(&error))?;
    let payload_len = match super::scram::sasl_payload_len(len) {
        Ok(payload_len) => payload_len,
        Err(error) => return Err(scram_fatal(stream, error).await),
    };
    let mut payload = vec![0_u8; payload_len];
    stream
        .read_exact(&mut payload)
        .await
        .map_err(|_error| RejectReason::Io)?;
    Ok(payload)
}

/// Sends one Authentication message: its code word and the rest of its body.
async fn send_authentication(
    stream: &mut dyn ConnectionStream,
    code: i32,
    rest: &[u8],
) -> Result<(), RejectReason> {
    let mut payload = code.to_be_bytes().to_vec();
    payload.extend_from_slice(rest);
    let mut buffer = Vec::new();
    push_message(&mut buffer, b'R', &payload).map_err(|_error| RejectReason::Io)?;
    write_and_flush(stream, &buffer)
        .await
        .map_err(|_error| RejectReason::Io)
}

/// Drives one SCRAM-SHA-256 exchange for the startup login: offer the mechanism,
/// answer the client-first message with the challenge for that login (a dummy
/// one when the file does not list it), check the proof against the transcript
/// exactly as it crossed the connection, and only then sign the server-final
/// message and send `AuthenticationOk` in the same flush. A proof that does not
/// verify, or a login with no record, earns the one credentials FATAL; the
/// proof is checked either way, so the refusal does not name which.
async fn scram_exchange(
    stream: &mut dyn ConnectionStream,
    user: &str,
    verifiers: &Verifiers,
) -> Result<(), RejectReason> {
    send_authentication(stream, 10, b"SCRAM-SHA-256\0\0").await?;
    let initial = read_sasl_payload(stream).await?;
    let first = match parse_initial(&initial) {
        Ok(first) => first,
        Err(error) => return Err(scram_fatal(stream, error).await),
    };
    let challenge = super::scram::challenge(verifiers, user);
    let Some(server_nonce) = super::scram::server_nonce(first.nonce()) else {
        return Err(scram_fatal(stream, ScramError::Malformed).await);
    };
    let server_first = format!(
        "r={server_nonce},s={},i={}",
        STANDARD.encode(challenge.salt()),
        challenge.iterations()
    );
    send_authentication(stream, 11, server_first.as_bytes()).await?;
    let response = read_sasl_payload(stream).await?;
    let last = match parse_final(&response, first.gs2_header(), &server_nonce) {
        Ok(last) => last,
        Err(error) => return Err(scram_fatal(stream, error).await),
    };
    let transcript = auth_message(first.bare(), server_first.as_bytes(), last.without_proof());
    let admitted = super::scram::verify_proof(challenge.stored_key(), &transcript, last.proof())
        && challenge.is_present();
    if !admitted {
        let message = format!(
            "password authentication failed for user \"{}\"",
            display_identity(user)
        );
        fatal(stream, "28P01", &message).await;
        return Err(RejectReason::Credentials);
    }
    let signature = STANDARD.encode(super::scram::server_signature(
        challenge.server_key(),
        &transcript,
    ));
    let mut batch = Vec::new();
    let mut final_payload = 12_i32.to_be_bytes().to_vec();
    final_payload.extend_from_slice(format!("v={signature}").as_bytes());
    push_message(&mut batch, b'R', &final_payload).map_err(|_error| RejectReason::Io)?;
    push_message(&mut batch, b'R', &0_i32.to_be_bytes()).map_err(|_error| RejectReason::Io)?;
    write_and_flush(stream, &batch)
        .await
        .map_err(|_error| RejectReason::Io)
}

/// Seconds a session attachment may take once the AuthenticationOk flush that
/// ends the pre-auth phase has left the socket. The budget is separate from the
/// pre-auth deadline: a peer is not refused for its startup, it is closed
/// behind one fixed FATAL after authentication already succeeded.
pub(crate) const ATTACH_BUDGET: Duration = Duration::from_secs(10);
/// Seconds the attachment-failure FATAL may take to flush. Best effort: the
/// socket closes either way, so a peer that already vanished costs no wait.
const ATTACH_FATAL_BUDGET: Duration = Duration::from_secs(1);

/// Attaches one session over the stream authentication finished on, under its
/// own deadline, and writes nothing on success: the caller sends the
/// session-ready batch next. A failure or an expired deadline writes the one
/// fixed attachment FATAL, bounded, and returns the failure: no
/// ParameterStatus, ReadyForQuery or SQL follows it. The deadline is checked
/// again after the future completes, so a poll that overran it is a timeout
/// even when it then produced a session; a poll that never yields still delays
/// the FATAL until it returns.
pub(crate) async fn attach<T, E, F>(
    stream: &mut dyn ConnectionStream,
    budget: Duration,
    opening: F,
) -> anyhow::Result<T>
where
    F: Future<Output = Result<T, E>>,
    E: Into<anyhow::Error>,
{
    let deadline = Instant::now() + budget;
    let failure = match tokio::time::timeout_at(deadline, opening).await {
        Ok(Ok(value)) if Instant::now() <= deadline => return Ok(value),
        Ok(Ok(_)) | Err(_) => anyhow::anyhow!("could not attach SQL session"),
        Ok(Err(error)) => error.into(),
    };
    let _ = tokio::time::timeout(
        ATTACH_FATAL_BUDGET,
        fatal(stream, "08006", "could not attach SQL session"),
    )
    .await;
    Err(failure)
}

/// Runs the pre-auth phase: the startup probes, the startup packet, then
/// AuthenticationOk as the last write of the phase, flushed before the session
/// attaches. The phase is over by `deadline`, whatever it is waiting on,
/// including the TLS handshake a probe asks for.
pub(crate) async fn negotiate(
    stream: TcpStream,
    auth: AuthMode,
    deadline: Instant,
    tls: TlsOffering,
) -> Result<Box<dyn ConnectionStream>, RejectReason> {
    // One absolute deadline for the whole phase, taken at accept by the caller:
    // it covers every read, every reply and the AuthenticationOk flush, so a
    // peer cannot buy time by trickling probes or a partial packet.
    match tokio::time::timeout_at(deadline, admit(stream, auth, tls)).await {
        Ok(admitted) => admitted,
        // An expired deadline closes the socket without a reply: a peer too slow
        // to finish its startup is not told why, and the listener event names
        // the timeout instead of a client-visible error.
        Err(_elapsed) => Err(RejectReason::Timeout),
    }
}

/// One frame of the startup phase: the length word as the peer sent it and the
/// payload behind it, read only once that word was accepted.
struct Frame {
    len: u32,
    payload: Vec<u8>,
}

impl Frame {
    /// The request this frame carries when its code is one a peer may send in
    /// place of its startup packet.
    fn request(&self) -> Option<Probe> {
        match read_i32(&self.payload).ok()? {
            SSL_REQUEST_CODE => Some(Probe::Ssl),
            GSSENC_REQUEST_CODE => Some(Probe::Gss),
            _ => None,
        }
    }

    /// Whether this frame is a CancelRequest. Its length is checked where the
    /// request is answered, so a short one stays a framing error.
    fn cancels(&self) -> bool {
        read_i32(&self.payload).is_ok_and(|code| code == CANCEL_REQUEST_CODE)
    }
}

/// A request a peer sends in place of its startup packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Probe {
    /// SSLRequest: `S` and TLS, or `N` and a plaintext startup packet.
    Ssl,
    /// GSSENCRequest: always `N`, this server has no GSSAPI.
    Gss,
}

impl Probe {
    /// The exact length word the request must carry, its own four bytes
    /// included: a probe is its code and nothing else, so any other length is a
    /// framing error rather than a request.
    fn len(self) -> u32 {
        match self {
            Self::Ssl | Self::Gss => 8,
        }
    }
}

/// Reads one frame of the startup phase from the face currently in use, and
/// refuses a length word this phase does not accept before any payload buffer
/// exists.
async fn read_startup_frame(stream: &mut dyn ConnectionStream) -> Result<Frame, RejectReason> {
    let len = read_len(stream)
        .await
        .map_err(|error| RejectReason::of(&error))?;
    let payload_len = match startup_payload_len(len) {
        Ok(payload_len) => payload_len,
        Err(error) => return Err(reject(stream, error).await),
    };
    let mut payload = vec![0_u8; payload_len];
    stream
        .read_exact(&mut payload)
        .await
        .map_err(|_error| RejectReason::Io)?;
    Ok(Frame { len, payload })
}

/// Where the probe phase left the connection.
struct Probed {
    /// The stream every later phase reads and writes.
    stream: Box<dyn ConnectionStream>,
    /// The startup frame, already read on that stream.
    frame: Frame,
    /// Whether the peer finished a TLS handshake, so a plaintext policy does not
    /// apply to it.
    encrypted: bool,
}

/// Answers the probes a peer may send before its startup packet, and reads that
/// packet on the face the probes left.
///
/// The probe phase reads the raw socket on purpose: `S` hands that socket to
/// rustls, and a stream already adapted to the connection trait could not give
/// the ownership back. Either probe may come first and each is allowed once; `N`
/// keeps the same socket for a plaintext startup packet. A CancelRequest is
/// answered here too, on either face.
async fn probe(socket: TcpStream, tls: &TlsOffering) -> Result<Probed, RejectReason> {
    let mut socket = socket;
    // One of each: a second probe of the same kind asks for a negotiation this
    // socket already answered.
    let mut ssl_seen = false;
    let mut gss_seen = false;
    loop {
        let frame = read_startup_frame(&mut socket).await?;
        if frame.cancels() {
            return Err(cancel(&mut socket, &frame).await);
        }
        let Some(request) = frame.request() else {
            return Ok(Probed {
                stream: Box::new(socket),
                frame,
                encrypted: false,
            });
        };
        if frame.len != request.len() {
            return Err(reject(&mut socket, StartupError::Length).await);
        }
        let seen = match request {
            Probe::Ssl => std::mem::replace(&mut ssl_seen, true),
            Probe::Gss => std::mem::replace(&mut gss_seen, true),
        };
        if seen {
            return Err(reject(&mut socket, StartupError::Layout).await);
        }
        match request {
            // `S` is flushed before the socket changes hands: rustls owns every
            // byte from here and never reads ahead of the handshake.
            Probe::Ssl if tls.upgrades() => {
                write_and_flush(&mut socket, b"S")
                    .await
                    .map_err(|_error| RejectReason::Io)?;
                let mut stream = tls.upgrade(socket).await?;
                let frame = read_startup_frame(stream.as_mut()).await?;
                // Probes belong to the plaintext face: inside TLS the only frame
                // before authentication is the startup packet, and a request code
                // there asks for a second negotiation this stream cannot start.
                // A cancel still closes the socket it was given.
                if frame.cancels() {
                    return Err(cancel(stream.as_mut(), &frame).await);
                }
                if frame.request().is_some() {
                    return Err(reject(stream.as_mut(), StartupError::Layout).await);
                }
                return Ok(Probed {
                    stream,
                    frame,
                    encrypted: true,
                });
            }
            // Without a pair, TLS is unavailable and the peer is told so; it may
            // then send a plaintext startup packet on the same socket. GSSAPI is
            // not implemented here at all, so that probe is always `N`.
            Probe::Ssl | Probe::Gss => write_and_flush(&mut socket, b"N")
                .await
                .map_err(|_error| RejectReason::Io)?,
        }
    }
}

/// Answers one CancelRequest: a well-formed frame ends the connection with no
/// reply, and one of any other length takes the startup framing path. Nothing is
/// cancelled, because this server never sent a key a peer could cancel with.
async fn cancel(stream: &mut dyn ConnectionStream, frame: &Frame) -> RejectReason {
    if frame.len != CANCEL_REQUEST_LEN {
        return reject(stream, StartupError::Length).await;
    }
    RejectReason::Cancel
}

/// The phase itself, bounded by the deadline `negotiate` applies.
async fn admit(
    socket: TcpStream,
    auth: AuthMode,
    tls: TlsOffering,
) -> Result<Box<dyn ConnectionStream>, RejectReason> {
    socket
        .set_nodelay(true)
        .map_err(|_error| RejectReason::Io)?;
    let mut probed = probe(socket, &tls).await?;
    let code = read_i32(&probed.frame.payload).map_err(|error| RejectReason::of(&error))?;
    if code != PROTOCOL_VERSION_3 {
        return Err(reject(probed.stream.as_mut(), StartupError::Layout).await);
    }
    let identity = match validate_startup(&probed.frame.payload) {
        Ok(identity) => identity,
        Err(error) => return Err(reject(probed.stream.as_mut(), error).await),
    };
    // Required TLS is enforced before authentication: a plaintext peer is named
    // and refused here, so it never reaches a password challenge.
    if tls.mode == TlsMode::Require && !probed.encrypted {
        return Err(refuse_plaintext(probed.stream.as_mut(), &identity).await);
    }

    auth.authenticate(probed.stream.as_mut(), &identity.user)
        .await?;
    Ok(probed.stream)
}

/// Encodes one protocol 3.0 StartupMessage the way a client sends it: the length
/// word, the version, NUL-terminated key/value pairs and the final NUL. Test
/// builds only, so the shared fixture and the strict parser share one encoder.
#[cfg(test)]
pub(crate) fn startup_message(parameters: &[(&str, &str)]) -> Vec<u8> {
    let mut payload = PROTOCOL_VERSION_3.to_be_bytes().to_vec();
    for (key, value) in parameters {
        payload.extend_from_slice(key.as_bytes());
        payload.push(0);
        payload.extend_from_slice(value.as_bytes());
        payload.push(0);
    }
    payload.push(0);
    let mut message = ((payload.len() + 4) as i32).to_be_bytes().to_vec();
    message.extend_from_slice(&payload);
    message
}

/// Reports one rejected connection: a static reason and the peer.
pub(crate) fn log_rejection(peer: std::net::SocketAddr, reason: RejectReason) {
    tracing::debug!(%peer, reason = reason.as_str(), "pgwire connection rejected");
}

#[cfg(test)]
mod tests;
