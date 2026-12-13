//! What the pre-auth boundary is allowed to report, and how it classifies
//! failures. The regression pinned here is the listener event: it may name a
//! reason and a peer, never the startup bytes or an error chain.

use std::io::Write;
use std::sync::{Arc, Mutex};

use super::{RejectReason, log_rejection};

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
