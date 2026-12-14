//! Pre-authentication phase of one pgwire connection.
//!
//! The phase decides whether a peer becomes a session and ends at the
//! AuthenticationOk flush; the session attaches after it. A failure here is
//! reduced to a fixed reason on the way out, so the listener logs an outcome
//! without the bytes that caused it, their text or any error chain.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::time::Instant;

use super::{
    ConnectionStream, FramingError, PROTOCOL_VERSION_3, SSL_REQUEST_CODE, push_error_response_full,
    read_i32, read_len, write_and_flush, write_authentication_ok,
};

/// Largest startup packet accepted, its length word included.
const MAX_STARTUP_PACKET_LEN: usize = 10_000;
/// Largest login name accepted, in UTF-8 bytes.
const MAX_USER_LEN: usize = 63;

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

/// Fixed reason a connection stopped before a session could attach. The set is
/// closed on purpose: a pre-auth event names one of these and the peer, nothing
/// else.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RejectReason {
    /// The socket, the flush or the startup reply failed.
    Io,
    /// Startup bytes that break the frame layout.
    Framing,
    /// A well-framed request this server does not serve.
    Policy,
    /// The pre-auth deadline expired before the phase ended.
    Timeout,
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
            Self::Framing => "framing",
            Self::Policy => "policy",
            Self::Timeout => "timeout",
        }
    }
}

/// How the phase answers a peer whose startup packet parsed.
///
/// A shipping binary only ever holds `Transitional`: the path it already had,
/// which admits the peer until Lot 14 requires a verifier file. `Trust` exists
/// in test builds alone, for a pair that is loopback at both ends, so the Rust
/// wire tests reach a session and no shipping binary contains the arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AuthMode {
    #[cfg(test)]
    Trust,
    Transitional,
}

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

    /// The phase's last write. Both arms send `AuthenticationOk` today: `Trust`
    /// because a test build trusts a loopback pair, and the transitional path
    /// until Lot 10a replaces its arm with the SCRAM exchange. Matching here
    /// keeps the shipping build's single reachable arm next to the send.
    async fn authenticate(self, stream: &mut dyn ConnectionStream) -> anyhow::Result<()> {
        match self {
            #[cfg(test)]
            Self::Trust => write_authentication_ok(stream).await,
            Self::Transitional => write_authentication_ok(stream).await,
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
fn validate_startup(payload: &[u8]) -> Result<(), StartupError> {
    let mut rest = payload.get(4..).ok_or(StartupError::Length)?;
    let mut user: Option<&str> = None;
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
        rest = after_value;
    }
    match user {
        Some(user) if !user.is_empty() && user.len() <= MAX_USER_LEN => Ok(()),
        _ => Err(StartupError::User),
    }
}

/// Writes the one FATAL a rejected startup earns and returns the reason the
/// listener logs. Best effort: a peer that already vanished still leaves one.
async fn reject(stream: &mut dyn ConnectionStream, error: StartupError) -> RejectReason {
    let mut buffer = Vec::new();
    if push_error_response_full(
        &mut buffer,
        "FATAL",
        error.sqlstate(),
        error.message(),
        None,
        None,
        None,
    )
    .is_ok()
    {
        let _ = write_and_flush(stream, &buffer).await;
    }
    error.reason()
}

/// Runs the pre-auth phase: the startup probes, the startup packet, then
/// AuthenticationOk as the last write of the phase, flushed before the session
/// attaches. The phase is over by `deadline`, whatever it is waiting on.
///
/// A plain SSLRequest is answered `N` here and costs a second startup attempt;
/// the TLS upgrade that replaces this refusal belongs to the transport lot.
pub(crate) async fn negotiate(
    stream: TcpStream,
    auth: AuthMode,
    deadline: Instant,
) -> Result<Box<dyn ConnectionStream>, RejectReason> {
    // One absolute deadline for the whole phase, taken at accept by the caller:
    // it covers every read, every reply and the AuthenticationOk flush, so a
    // peer cannot buy time by trickling probes or a partial packet.
    match tokio::time::timeout_at(deadline, admit(stream, auth)).await {
        Ok(admitted) => admitted,
        // An expired deadline closes the socket without a reply: a peer too slow
        // to finish its startup is not told why, and the listener event names
        // the timeout instead of a client-visible error.
        Err(_elapsed) => Err(RejectReason::Timeout),
    }
}

/// The phase itself, bounded by the deadline `negotiate` applies.
async fn admit(
    stream: TcpStream,
    auth: AuthMode,
) -> Result<Box<dyn ConnectionStream>, RejectReason> {
    stream
        .set_nodelay(true)
        .map_err(|_error| RejectReason::Io)?;
    // Adapted once, here: the TLS upgrade later replaces the stream this phase
    // returns, so nothing below it holds a concrete socket.
    let mut stream: Box<dyn ConnectionStream> = Box::new(stream);
    loop {
        let len = read_len(&mut stream)
            .await
            .map_err(|error| RejectReason::of(&error))?;
        let payload_len = match startup_payload_len(len) {
            Ok(payload_len) => payload_len,
            Err(error) => return Err(reject(&mut stream, error).await),
        };
        let mut payload = vec![0_u8; payload_len];
        stream
            .read_exact(&mut payload)
            .await
            .map_err(|_error| RejectReason::Io)?;
        let code = read_i32(&payload).map_err(|error| RejectReason::of(&error))?;
        if code == SSL_REQUEST_CODE {
            // A probe is exactly its length word and its code, nothing else.
            if len != 8 {
                return Err(reject(&mut stream, StartupError::Length).await);
            }
            write_and_flush(&mut stream, b"N")
                .await
                .map_err(|_error| RejectReason::Io)?;
            continue;
        }
        if code != PROTOCOL_VERSION_3 {
            return Err(reject(&mut stream, StartupError::Layout).await);
        }
        if let Err(error) = validate_startup(&payload) {
            return Err(reject(&mut stream, error).await);
        }
        break;
    }

    auth.authenticate(&mut stream)
        .await
        .map_err(|_error| RejectReason::Io)?;
    Ok(stream)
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
