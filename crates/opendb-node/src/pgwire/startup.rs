//! Pre-authentication phase of one pgwire connection.
//!
//! The phase decides whether a peer becomes a session and ends at the
//! AuthenticationOk flush; the session attaches after it. A failure here is
//! reduced to a fixed reason on the way out, so the listener logs an outcome
//! without the bytes that caused it, their text or any error chain.

use tokio::net::TcpStream;

use super::{
    ConnectionStream, FramingError, PROTOCOL_VERSION_3, SSL_REQUEST_CODE, read_i32,
    read_untagged_frame, write_and_flush, write_authentication_ok,
};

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
        }
    }
}

/// Runs the pre-auth phase: the startup probes, then AuthenticationOk as the
/// last write of the phase, flushed before the session attaches.
///
/// A plain SSLRequest is answered `N` here and costs a second startup attempt;
/// the TLS upgrade that replaces this refusal belongs to the transport lot.
pub(crate) async fn negotiate(
    stream: TcpStream,
) -> Result<Box<dyn ConnectionStream>, RejectReason> {
    stream
        .set_nodelay(true)
        .map_err(|_error| RejectReason::Io)?;
    // Adapted once, here: the TLS upgrade later replaces the stream this phase
    // returns, so nothing below it holds a concrete socket.
    let mut stream: Box<dyn ConnectionStream> = Box::new(stream);
    loop {
        let startup = read_untagged_frame(&mut stream)
            .await
            .map_err(|error| RejectReason::of(&error))?;
        let code = read_i32(&startup).map_err(|error| RejectReason::of(&error))?;
        if code == SSL_REQUEST_CODE {
            write_and_flush(&mut stream, b"N")
                .await
                .map_err(|_error| RejectReason::Io)?;
            continue;
        }
        if code != PROTOCOL_VERSION_3 {
            return Err(RejectReason::Policy);
        }
        break;
    }

    write_authentication_ok(&mut stream)
        .await
        .map_err(|_error| RejectReason::Io)?;
    Ok(stream)
}

/// Reports one rejected connection: a static reason and the peer.
pub(crate) fn log_rejection(peer: std::net::SocketAddr, reason: RejectReason) {
    tracing::debug!(%peer, reason = reason.as_str(), "pgwire connection rejected");
}

#[cfg(test)]
mod tests;
