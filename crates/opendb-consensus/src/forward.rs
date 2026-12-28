//! Dedicated forward ingress and follower client (design §3.7, §3.10;
//! ODB-RAFT-11i spec §6.2, §8.1–§8.3, §9, §11.2, §12.1).
//!
//! In all builds, [`TlsForwardServer`] and [`forward_unit_tls`] carry
//! follower write forwarding over mutually authenticated TLS 1.3 with ALPN
//! `opendb-forward/1` (`PeerChannel::Forward`). The server accepts TLS only
//! (plaintext connections are closed before `Hello`), binds `Hello.node_id`
//! and `origin_node_id` to the verified certificate identity (Rule T-4),
//! checks `peer_fleet_enforced()`, leadership, and effective membership at
//! `Hello` and again before dispatch, checks per-stream expiry and material
//! generation (Rule T-10, §12.1), anchors remote budgets at `t_h` immediately
//! before writing `HelloAck`, and detects monotonic clock suspends through
//! the final enqueue poll.
//!
//! In a shipping build, a forwarded unit with a foreign `origin_node_id`
//! releases its slot, runs no handler, and closes the connection with no
//! outcome frame (§6.2). The plaintext claim-trusting fixture authenticator
//! ([`ForwardServer`], [`forward_unit`], [`forward_unit_until`]) remains
//! strictly behind the `test-forward-auth` feature gate.
//!
//! Wire framing is a fixed 13-byte header (version, body length, `S`/`D`
//! budget milliseconds) followed by one JSON body. Header length and
//! budgets are checked before the body is allocated, and every stage
//! (handshake, framing, decode, execution, response write) carries its
//! own bound so a stalled or saturating forward cannot starve raft
//! replication, which uses a separate ingress.

#[cfg(feature = "test-forward-auth")]
use crate::not_leader_retry::clamp_remote_budgets;
use crate::not_leader_retry::{
    ClockRateBound, ForwardBudgetsAnchor, MonotonicClock, SuspendGuard, SystemMonotonicClock,
    compute_forwarded_remaining_budgets,
};
use crate::peer_tls::{
    DialOptions, PeerChannel, PeerExchangeBudget, PeerFirstByteClass, PeerTlsRuntime, StreamAuth,
    TlsStreamAuth, classify_peer_first_byte, peek_first_byte_bounded,
};
use opendb_common::{OpenDbError, OpenDbResult};
#[cfg(feature = "test-forward-auth")]
use std::collections::HashSet;
use std::{
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
#[cfg(feature = "test-forward-auth")]
use tokio::net::TcpStream;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    sync::Semaphore,
    time::Instant,
};

pub const FORWARD_FRAME_VERSION: u8 = 1;
// Keep Hello readable by v1 peers so version mismatch is definite before SQL
// is sent. A missing capability identifies the legacy unit protocol.
pub const FORWARD_UNIT_VERSION: u8 = 2;
const FRAME_HEADER_LEN: usize = 13;
const MAX_PENDING_HANDSHAKES: usize = 32;
const MAX_HELLO_LEN: usize = 128;
const MAX_DECODERS: usize = 4;
/// Complete forward request cap (design §3.5/§3.7).
pub const MAX_FORWARD_REQUEST_LEN: usize = 4 * 1024 * 1024;
/// Complete forward response cap (design §3.5).
pub const MAX_FORWARD_RESPONSE_LEN: usize = 4 * 1024 * 1024;
/// Pending handshake bound handled per connection task; the accept loop
/// also caps concurrent slots before Hello (design §3.10).
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
const FRAME_READ_TIMEOUT: Duration = Duration::from_secs(5);
const RESPONSE_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// Forward slots admitted before Hello completes (design §3.10).
pub const MAX_FORWARD_SLOTS: usize = 16;
/// Maximum statements in one forwarded unit (design §3.5).
pub const MAX_FORWARD_STATEMENTS: usize = 128;

pub use crate::write_unit::{ForwardOutcome, ForwardResult, ForwardStatement, UnitMode, WriteUnit};

/// Handler input after authentication, origin verification and budget
/// clamping at the leader.
#[derive(Clone, Debug)]
pub struct ForwardEnvelope {
    pub origin_node_id: u64,
    pub clock_micros: i64,
    pub mode: UnitMode,
    pub statements: Vec<ForwardStatement>,
    pub expect: Option<Vec<ForwardResult>>,
    pub implicit: bool,
    pub submission_deadline: Instant,
    pub outcome_deadline: Instant,
}

/// Extended handler input carried on the production TLS forwarding path
/// (ODB-RAFT-11i, spec §11.2 / §12.1), adding the injectable monotonic clock,
/// suspend guard, anchored cutoffs, and immutable TLS stream auth record.
///
/// Clock domains (P2-2):
/// - `submission_cutoff` and `outcome_cutoff` are authoritative cutoffs in
///   `clock`'s monotonic domain, computed once from [`ForwardBudgetsAnchor`].
/// - `envelope.submission_deadline` and `envelope.outcome_deadline` are
///   Tokio `Instant` projections derived from that **same** single anchor
///   immediately before handler dispatch (never computed separately).
#[derive(Clone)]
pub struct TlsForwardEnvelope {
    pub envelope: ForwardEnvelope,
    pub clock: Arc<dyn MonotonicClock>,
    pub suspend_guard: SuspendGuard,
    pub submission_cutoff: Duration,
    pub outcome_cutoff: Duration,
    pub stream_auth: TlsStreamAuth,
}

pub type ForwardHandlerFuture = Pin<Box<dyn Future<Output = ForwardOutcome> + Send>>;
/// The node handler executes the unit locally (design §3.7); consensus
/// owns only framing and authentication-facing plumbing.
pub type ForwardHandler = Arc<dyn Fn(ForwardEnvelope) -> ForwardHandlerFuture + Send + Sync>;
/// Production TLS handler carrying clock/suspend/stream-auth context.
pub type TlsForwardHandler = Arc<dyn Fn(TlsForwardEnvelope) -> ForwardHandlerFuture + Send + Sync>;

/// Authorization predicate consulted at `Hello` and again immediately before
/// dispatch on the production TLS forward ingress (§6.2, §11.2).
pub trait ForwardAuthGate: Send + Sync {
    /// True iff `peer_fleet_enforced()` holds on this node (§10.4).
    fn peer_fleet_enforced(&self) -> bool;

    /// True iff this node currently believes it is the Raft leader (§6.2).
    fn is_leader(&self) -> bool;

    /// True iff `node_id` is in the leader's effective membership (§6.2).
    fn is_effective_member(&self, node_id: u64) -> bool;
}

/// Optional deterministic test hook invoked between `HelloAck` and dispatch
/// on [`TlsForwardServer`] (no sleeps).
#[cfg(test)]
pub type BetweenHelloAndDispatchHook =
    Arc<dyn Fn(u64) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ClientMessage {
    Hello {
        node_id: u64,
        #[serde(default)]
        unit_version: Option<u8>,
    },
    Unit {
        request_id: u64,
        origin_node_id: u64,
        unit: WriteUnit,
    },
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ServerMessage {
    HelloAck {
        node_id: u64,
        #[serde(default)]
        unit_version: Option<u8>,
    },
    IncompatibleVersion {
        unit_version: u8,
    },
    Outcome {
        request_id: u64,
        outcome: ForwardOutcome,
    },
}

#[derive(Debug)]
struct FrameHeader {
    submission_ms: u32,
    deadline_ms: u32,
}

async fn write_frame<S: AsyncWrite + Unpin>(
    stream: &mut S,
    submission_ms: u32,
    deadline_ms: u32,
    payload: &[u8],
    cap: usize,
) -> OpenDbResult<()> {
    if payload.len() > cap {
        return Err(OpenDbError::InvalidInput(format!(
            "forward frame payload {} exceeds cap {cap}",
            payload.len()
        )));
    }
    let body_len = u32::try_from(payload.len())
        .map_err(|_| OpenDbError::InvalidInput("forward frame payload too large".to_owned()))?;
    let mut header = [0; FRAME_HEADER_LEN];
    header[0] = FORWARD_FRAME_VERSION;
    header[1..5].copy_from_slice(&body_len.to_be_bytes());
    header[5..9].copy_from_slice(&submission_ms.to_be_bytes());
    header[9..].copy_from_slice(&deadline_ms.to_be_bytes());
    stream
        .write_all(&header)
        .await
        .map_err(|err| OpenDbError::Storage(format!("write forward frame header: {err}")))?;
    stream
        .write_all(payload)
        .await
        .map_err(|err| OpenDbError::Storage(format!("write forward frame: {err}")))?;
    stream
        .flush()
        .await
        .map_err(|err| OpenDbError::Storage(format!("flush forward frame: {err}")))
}

async fn read_frame<S: AsyncRead + Unpin>(
    stream: &mut S,
    cap: usize,
    timeout: Duration,
) -> OpenDbResult<(FrameHeader, Vec<u8>)> {
    read_frame_until(stream, cap, Instant::now() + timeout, |_| Ok(None)).await
}

async fn read_frame_until<S: AsyncRead + Unpin>(
    stream: &mut S,
    cap: usize,
    stage_deadline: Instant,
    submission: impl FnOnce(&FrameHeader) -> OpenDbResult<Option<Instant>>,
) -> OpenDbResult<(FrameHeader, Vec<u8>)> {
    let timeout_error = || OpenDbError::Busy("forward frame deadline expired".to_owned());
    let mut bytes = [0_u8; FRAME_HEADER_LEN];
    tokio::time::timeout_at(stage_deadline, stream.read_exact(&mut bytes))
        .await
        .map_err(|_| timeout_error())?
        .map_err(|err| OpenDbError::Storage(format!("read forward frame header: {err}")))?;
    if bytes[0] != FORWARD_FRAME_VERSION {
        return Err(OpenDbError::InvalidInput(
            "unsupported forward frame version".to_owned(),
        ));
    }
    let body_len = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
    if body_len > cap {
        return Err(OpenDbError::InvalidInput(format!(
            "forward frame body length {body_len} exceeds cap {cap}"
        )));
    }
    let header = FrameHeader {
        submission_ms: u32::from_be_bytes(bytes[5..9].try_into().unwrap()),
        deadline_ms: u32::from_be_bytes(bytes[9..13].try_into().unwrap()),
    };
    let deadline = submission(&header)?.map_or(stage_deadline, |remote| stage_deadline.min(remote));
    if Instant::now() >= deadline {
        return Err(timeout_error());
    }
    let mut body = vec![0; body_len];
    tokio::time::timeout_at(deadline, stream.read_exact(&mut body))
        .await
        .map_err(|_| timeout_error())?
        .map_err(|err| OpenDbError::Storage(format!("read forward frame body: {err}")))?;
    Ok((header, body))
}

#[cfg(feature = "test-forward-auth")]
fn remote_deadlines(
    header: &FrameHeader,
    hello: Instant,
    max: Duration,
) -> OpenDbResult<(Instant, Instant)> {
    if header.submission_ms == 0 || header.submission_ms > header.deadline_ms {
        return Err(OpenDbError::InvalidInput(
            "invalid forward frame budgets".to_owned(),
        ));
    }
    let (submission, outcome) = clamp_remote_budgets(
        Duration::from_millis(u64::from(header.submission_ms)),
        Duration::from_millis(u64::from(header.deadline_ms)),
        max,
    );
    Ok((hello + submission, hello + outcome))
}

/// Projects a single [`ForwardBudgetsAnchor`] (in `clock`'s monotonic domain)
/// onto Tokio `Instant` deadlines relative to `now_inst`.
///
/// This is the sole bridge between the anchor clock and Tokio timeouts on the
/// production TLS forward server, avoiding divergent dual deadline computations.
fn project_anchor_to_instants(
    anchor: ForwardBudgetsAnchor,
    clock_now: Duration,
    now_inst: Instant,
) -> (Instant, Instant) {
    let rem_sub = anchor.submission_deadline.saturating_sub(clock_now);
    let rem_out = anchor.outcome_deadline.saturating_sub(clock_now);
    (now_inst + rem_sub, now_inst + rem_out)
}

fn rejected(sqlstate: &str, message: &str) -> ForwardOutcome {
    ForwardOutcome::Rejected {
        sqlstate: sqlstate.to_owned(),
        message: message.to_owned(),
        hint: None,
        statement_index: None,
        pre_dispatch: true,
    }
}

async fn write_json<S: AsyncWrite + Unpin>(
    stream: &mut S,
    message: &ServerMessage,
    deadline: Instant,
) -> OpenDbResult<()> {
    opendb_storage::wal::bounded_json_len(message, MAX_FORWARD_RESPONSE_LEN)?;
    let payload = serde_json::to_vec(message)
        .map_err(|err| OpenDbError::Storage(format!("encode forward message: {err}")))?;
    tokio::time::timeout_at(
        deadline.min(Instant::now() + RESPONSE_WRITE_TIMEOUT),
        write_frame(stream, 0, 0, &payload, MAX_FORWARD_RESPONSE_LEN),
    )
    .await
    .map_err(|_| OpenDbError::Storage("write forward response timed out".to_owned()))?
}

impl ClientMessage {
    fn deserialize_unit(body: &[u8]) -> Option<(u64, u64, WriteUnit)> {
        match serde_json::from_slice::<ClientMessage>(body) {
            Ok(ClientMessage::Unit {
                request_id,
                origin_node_id,
                unit,
            }) => Some((request_id, origin_node_id, unit)),
            _ => None,
        }
    }
}

fn incompatible_version(peer_version: u8) -> ForwardClientError {
    ForwardClientError::IncompatibleVersion(format!(
        "forward unit protocol version {FORWARD_UNIT_VERSION} is incompatible with peer version {peer_version}"
    ))
}

/// Why a forward attempt did not produce the leader's outcome.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ForwardClientError {
    /// Nothing was sent that could have been received as a unit (connect,
    /// TLS auth, Hello, budget scaling, suspend before write, or leader-identity
    /// failure): definite, may re-enter leader resolution within `R` (design §3.7).
    NotSent(String),
    /// The peer uses a different SQL unit protocol. No unit was sent.
    IncompatibleVersion(String),
    /// The unit write (including its flush) started or the reply was lost:
    /// a Commit unit maps to 08007, a DryRun transport failure is definite (§3.7, §9).
    AfterSend(String),
}

/// Enablement design §3.5 `/status` `forwarding` block, present only in
/// Raft mode. Counters carry no peer-supplied text; `outcomeUnknown` is
/// the main safety signal and must stay at zero in steady state.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ForwardingStatus {
    pub enabled: bool,
    pub ingress_listening: bool,
    pub last_error: Option<String>,
    pub origin: ForwardOriginCounters,
    pub leader: ForwardLeaderCounters,
}

/// Origin-role counters (this node forwarding writes to the leader),
/// accumulated by the node database and snapshotted here.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ForwardOriginCounters {
    pub attempted: u64,
    pub committed: u64,
    pub rejected: u64,
    pub not_sent: u64,
    pub outcome_unknown: u64,
}

/// Leader-role counters (this node's TLS forward ingress).
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ForwardLeaderCounters {
    pub served: u64,
    pub rejected_not_enforced: u64,
    pub rejected_not_leader: u64,
    pub rejected_not_member: u64,
    pub rejected_suspend: u64,
    pub rejected_deadline: u64,
    pub slots_in_use: u64,
    pub slots_refused: u64,
}

/// Atomic leader counters owned by [`TlsForwardServer`]; the node
/// registers a clone so `/status` can snapshot them after spawn.
#[derive(Debug, Default)]
pub struct TlsForwardCounters {
    served: AtomicU64,
    rejected_not_enforced: AtomicU64,
    rejected_not_leader: AtomicU64,
    rejected_not_member: AtomicU64,
    rejected_suspend: AtomicU64,
    rejected_deadline: AtomicU64,
    slots_refused: AtomicU64,
}

impl TlsForwardCounters {
    fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::SeqCst);
    }

    pub fn snapshot(&self, slots_in_use: u64) -> ForwardLeaderCounters {
        ForwardLeaderCounters {
            served: self.served.load(Ordering::SeqCst),
            rejected_not_enforced: self.rejected_not_enforced.load(Ordering::SeqCst),
            rejected_not_leader: self.rejected_not_leader.load(Ordering::SeqCst),
            rejected_not_member: self.rejected_not_member.load(Ordering::SeqCst),
            rejected_suspend: self.rejected_suspend.load(Ordering::SeqCst),
            rejected_deadline: self.rejected_deadline.load(Ordering::SeqCst),
            slots_in_use,
            slots_refused: self.slots_refused.load(Ordering::SeqCst),
        }
    }
}

/// Production TLS-only forward ingress (ODB-RAFT-11i, spec §6.2, §8.1–§8.2,
/// §11.2, §12.1). Uses its own socket and admission pools, separate from Raft
/// replication.
#[derive(Clone)]
pub struct TlsForwardServer {
    node_id: u64,
    peer_tls: Arc<PeerTlsRuntime>,
    auth_gate: Arc<dyn ForwardAuthGate>,
    handler: TlsForwardHandler,
    max_write_deadline: Duration,
    clock: Arc<dyn MonotonicClock>,
    slots: Arc<Semaphore>,
    counters: Arc<TlsForwardCounters>,
    handshakes: Arc<Semaphore>,
    decoders: Arc<Semaphore>,
    #[cfg(test)]
    between_hello_and_dispatch: Option<BetweenHelloAndDispatchHook>,
}

impl TlsForwardServer {
    pub fn new(
        node_id: u64,
        peer_tls: Arc<PeerTlsRuntime>,
        auth_gate: Arc<dyn ForwardAuthGate>,
        handler: TlsForwardHandler,
        max_write_deadline: Duration,
    ) -> Self {
        Self::with_clock(
            node_id,
            peer_tls,
            auth_gate,
            handler,
            max_write_deadline,
            Arc::new(SystemMonotonicClock::new()),
        )
    }

    pub fn with_clock(
        node_id: u64,
        peer_tls: Arc<PeerTlsRuntime>,
        auth_gate: Arc<dyn ForwardAuthGate>,
        handler: TlsForwardHandler,
        max_write_deadline: Duration,
        clock: Arc<dyn MonotonicClock>,
    ) -> Self {
        Self {
            node_id,
            peer_tls,
            auth_gate,
            handler,
            max_write_deadline,
            clock,
            slots: Arc::new(Semaphore::new(MAX_FORWARD_SLOTS)),
            counters: Arc::new(TlsForwardCounters::default()),
            handshakes: Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES)),
            decoders: Arc::new(Semaphore::new(MAX_DECODERS)),
            #[cfg(test)]
            between_hello_and_dispatch: None,
        }
    }

    #[cfg(test)]
    pub fn with_between_hello_hook(mut self, hook: BetweenHelloAndDispatchHook) -> Self {
        self.between_hello_and_dispatch = Some(hook);
        self
    }

    /// Leader counters for the §3.5 `/status` block (enablement §2.7 item 6).
    pub fn counters(&self) -> Arc<TlsForwardCounters> {
        Arc::clone(&self.counters)
    }

    /// Forward slot semaphore, used to derive `slotsInUse` for `/status`.
    pub fn slots_semaphore(&self) -> Arc<Semaphore> {
        Arc::clone(&self.slots)
    }

    pub fn slots_in_use(&self) -> u64 {
        MAX_FORWARD_SLOTS.saturating_sub(self.slots.available_permits()) as u64
    }

    pub fn leader_counters_snapshot(&self) -> ForwardLeaderCounters {
        self.counters.snapshot(self.slots_in_use())
    }

    /// Convenience wrapper adapting a plain [`ForwardHandler`] to [`TlsForwardServer`].
    pub fn with_forward_handler(
        node_id: u64,
        peer_tls: Arc<PeerTlsRuntime>,
        auth_gate: Arc<dyn ForwardAuthGate>,
        handler: ForwardHandler,
        max_write_deadline: Duration,
    ) -> Self {
        let adapted: TlsForwardHandler = Arc::new(move |env: TlsForwardEnvelope| {
            let h = Arc::clone(&handler);
            Box::pin(async move { h(env.envelope).await })
        });
        Self::new(node_id, peer_tls, auth_gate, adapted, max_write_deadline)
    }

    pub async fn serve(self: Arc<Self>, addr: SocketAddr) -> OpenDbResult<()> {
        let listener = TcpListener::bind(addr).await.map_err(|err| {
            OpenDbError::Storage(format!("bind TLS forward listener on {addr}: {err}"))
        })?;
        self.serve_on(listener).await
    }

    pub async fn serve_on(self: Arc<Self>, listener: TcpListener) -> OpenDbResult<()> {
        loop {
            let (stream, _) = listener
                .accept()
                .await
                .map_err(|err| OpenDbError::Storage(format!("accept forward connection: {err}")))?;
            let Ok(handshake) = Arc::clone(&self.handshakes).try_acquire_owned() else {
                continue;
            };
            let server = Arc::clone(&self);
            tokio::spawn(async move {
                let _ = server.handle_connection(stream, handshake).await;
            });
        }
    }

    async fn handle_connection(
        &self,
        stream: tokio::net::TcpStream,
        handshake: tokio::sync::OwnedSemaphorePermit,
    ) -> OpenDbResult<()> {
        let _ = stream.set_nodelay(true);
        if crate::not_leader_retry::validate_forwarding_platform().is_err() {
            return Ok(());
        }
        let hs_deadline = Instant::now() + HANDSHAKE_TIMEOUT;

        // TLS-only ingress (§8.2, §11.2): peek the first byte and close anything
        // that is not a TLS ClientHello (0x16).
        let first = peek_first_byte_bounded(&stream, hs_deadline)
            .await
            .map_err(|err| OpenDbError::Storage(format!("peek forward first byte: {err}")))?;
        if classify_peer_first_byte(first) != PeerFirstByteClass::TlsHandshake {
            self.peer_tls.record_plaintext_rejected();
            return Ok(());
        }

        let mut tls_stream = self
            .peer_tls
            .accept_tls(stream, PeerChannel::Forward, hs_deadline)
            .await
            .map_err(|err| OpenDbError::Storage(format!("forward TLS accept: {err}")))?;
        let tls_auth = match tls_stream.auth() {
            StreamAuth::Tls(auth) => auth.clone(),
            StreamAuth::Plaintext => {
                self.peer_tls.record_plaintext_rejected();
                return Ok(());
            }
        };
        let peer_id = tls_auth.peer.node_id;

        if self
            .peer_tls
            .authorize_stream_admission(tls_stream.auth())
            .is_err()
        {
            return Ok(());
        }

        let (_, hello_body) = read_frame(
            &mut tls_stream,
            MAX_HELLO_LEN,
            hs_deadline.saturating_duration_since(Instant::now()),
        )
        .await?;
        let (hello_node_id, unit_version) =
            match serde_json::from_slice::<ClientMessage>(&hello_body) {
                Ok(ClientMessage::Hello {
                    node_id,
                    unit_version,
                }) => (node_id, unit_version),
                _ => return Ok(()),
            };
        // Rule T-4: Hello.node_id must equal the authenticated certificate node ID.
        if hello_node_id != peer_id {
            self.peer_tls.record_t4_mismatch();
            return Ok(());
        }
        // §6.2 & §11.2: only an effective member on a fleet-enforced leader gets a slot.
        if !self.auth_gate.peer_fleet_enforced() {
            TlsForwardCounters::inc(&self.counters.rejected_not_enforced);
            return Ok(());
        }
        if !self.auth_gate.is_leader() {
            TlsForwardCounters::inc(&self.counters.rejected_not_leader);
            return Ok(());
        }
        if !self.auth_gate.is_effective_member(peer_id) {
            TlsForwardCounters::inc(&self.counters.rejected_not_member);
            return Ok(());
        }
        if unit_version != Some(FORWARD_UNIT_VERSION) {
            return write_json(
                &mut tls_stream,
                &ServerMessage::IncompatibleVersion {
                    unit_version: FORWARD_UNIT_VERSION,
                },
                Instant::now() + HANDSHAKE_TIMEOUT,
            )
            .await;
        }
        let Ok(slot) = Arc::clone(&self.slots).try_acquire_owned() else {
            TlsForwardCounters::inc(&self.counters.slots_refused);
            return Ok(());
        };
        drop(handshake);

        // Anchor t_h and suspend epoch immediately before writing HelloAck (§11.2).
        // On Linux, SystemMonotonicClock compares CLOCK_BOOTTIME and
        // CLOCK_MONOTONIC via libc::clock_gettime (OQ-11, 2026-12-21).
        let hello_anchor = self.clock.now();
        let suspend_guard = SuspendGuard::capture(&*self.clock);
        let hello_instant = Instant::now();
        let ack = serde_json::to_vec(&ServerMessage::HelloAck {
            node_id: self.node_id,
            unit_version: Some(FORWARD_UNIT_VERSION),
        })
        .map_err(|err| OpenDbError::Storage(format!("encode forward hello ack: {err}")))?;
        tokio::time::timeout_at(
            hello_instant + HANDSHAKE_TIMEOUT,
            write_frame(&mut tls_stream, 0, 0, &ack, MAX_HELLO_LEN),
        )
        .await
        .map_err(|_| OpenDbError::Busy("forward Hello deadline expired".to_owned()))??;

        let mut anchored: Option<(ForwardBudgetsAnchor, Instant, Instant)> = None;
        let (_header, body) = read_frame_until(
            &mut tls_stream,
            MAX_FORWARD_REQUEST_LEN,
            hello_instant + FRAME_READ_TIMEOUT,
            |header| {
                let anchor = ForwardBudgetsAnchor::from_wire_budgets(
                    header.submission_ms,
                    header.deadline_ms,
                    hello_anchor,
                    suspend_guard,
                    self.max_write_deadline,
                )
                .ok_or_else(|| {
                    OpenDbError::InvalidInput("invalid forward frame budgets".to_owned())
                })?;
                let (sub_inst, out_inst) =
                    project_anchor_to_instants(anchor, self.clock.now(), Instant::now());
                anchored = Some((anchor, sub_inst, out_inst));
                Ok(Some(sub_inst))
            },
        )
        .await?;

        #[cfg(test)]
        if let Some(hook) = self.between_hello_and_dispatch.as_ref() {
            hook(peer_id).await;
        }

        let Some((anchor, _, _)) = anchored else {
            return Ok(());
        };
        // Re-project Tokio Instant deadlines from the single ForwardBudgetsAnchor
        // after frame read (and any test hook) so both domains stay unified.
        let (submission_deadline, outcome_deadline) =
            project_anchor_to_instants(anchor, self.clock.now(), Instant::now());
        let decoder = tokio::time::timeout_at(
            submission_deadline,
            Arc::clone(&self.decoders).acquire_owned(),
        )
        .await
        .map_err(|_| OpenDbError::Busy("forward decoder deadline expired".to_owned()))?
        .map_err(|_| OpenDbError::Busy("forward decoder stopped".to_owned()))?;
        let decode = tokio::task::spawn_blocking(move || {
            let _decoder = decoder;
            ClientMessage::deserialize_unit(&body)
        });
        let decoded = tokio::time::timeout_at(submission_deadline, decode)
            .await
            .map_err(|_| OpenDbError::Busy("forward decode deadline expired".to_owned()))?
            .map_err(|error| OpenDbError::Storage(format!("forward decode worker: {error}")))?;
        let Some((request_id, origin_node_id, unit)) = decoded else {
            return Ok(());
        };

        // Rule T-4: foreign origin after slot acquisition (§6.2):
        // - shipping build: release slot, run no handler, close with NO outcome frame.
        // - fixture build: keep 57P03 reply.
        if origin_node_id != peer_id {
            self.peer_tls.record_t4_mismatch();
            drop(slot);
            if cfg!(feature = "test-forward-auth") {
                return write_json(
                    &mut tls_stream,
                    &ServerMessage::Outcome {
                        request_id,
                        outcome: rejected(
                            "57P03",
                            "forward origin does not match authenticated peer",
                        ),
                    },
                    outcome_deadline,
                )
                .await;
            }
            return Ok(());
        }

        // §12.1: re-check per-stream generation and earliest notAfter before dispatch.
        if self
            .peer_tls
            .authorize_stream_admission(&StreamAuth::Tls(tls_auth.clone()))
            .is_err()
        {
            drop(slot);
            return Ok(());
        }

        // §6.2 & §11.2: re-check fleet enforcement, leadership, membership, suspend,
        // and submission cutoff immediately before dispatch (OQ-11 Linux suspend
        // detection via CLOCK_BOOTTIME - CLOCK_MONOTONIC).
        let outcome = if !self.auth_gate.peer_fleet_enforced() {
            TlsForwardCounters::inc(&self.counters.rejected_not_enforced);
            rejected("57P03", "peer fleet is not enforced")
        } else if !self.auth_gate.is_leader() {
            TlsForwardCounters::inc(&self.counters.rejected_not_leader);
            rejected("57P03", "not leader")
        } else if !self.auth_gate.is_effective_member(peer_id) {
            TlsForwardCounters::inc(&self.counters.rejected_not_member);
            rejected("57P03", "forward peer is not an effective member")
        } else if let Err(reason) = anchor.check_before_handoff(&*self.clock) {
            if reason.contains("suspend") {
                TlsForwardCounters::inc(&self.counters.rejected_suspend);
            } else {
                TlsForwardCounters::inc(&self.counters.rejected_deadline);
            }
            rejected("57P03", reason)
        } else if unit.statements.len() > MAX_FORWARD_STATEMENTS {
            rejected("54000", "forward unit exceeds the statement limit")
        } else {
            TlsForwardCounters::inc(&self.counters.served);
            (self.handler)(TlsForwardEnvelope {
                envelope: ForwardEnvelope {
                    origin_node_id,
                    clock_micros: unit.clock_micros,
                    mode: unit.mode,
                    statements: unit.statements,
                    expect: unit.expect,
                    implicit: unit.implicit,
                    submission_deadline,
                    outcome_deadline,
                },
                clock: Arc::clone(&self.clock),
                suspend_guard: anchor.suspend_guard,
                submission_cutoff: anchor.submission_deadline,
                outcome_cutoff: anchor.outcome_deadline,
                stream_auth: tls_auth,
            })
            .await
        };
        write_json(
            &mut tls_stream,
            &ServerMessage::Outcome {
                request_id,
                outcome,
            },
            outcome_deadline,
        )
        .await
    }
}

/// Forward one unit over mutually authenticated TLS 1.3 (`opendb-forward/1`)
/// using the system monotonic clock and the OQ-11 rate bound `r = 0.999`.
#[allow(clippy::too_many_arguments)]
pub async fn forward_unit_tls(
    peer_tls: &PeerTlsRuntime,
    addr: &str,
    self_node_id: u64,
    expected_leader_id: u64,
    unit: &WriteUnit,
    submission: Duration,
    deadline: Duration,
    request_id: u64,
) -> Result<ForwardOutcome, ForwardClientError> {
    if let Err(reason) = crate::not_leader_retry::validate_forwarding_platform() {
        return Err(ForwardClientError::NotSent(reason.to_owned()));
    }
    let clock = SystemMonotonicClock::new();
    let now = clock.now();
    forward_unit_tls_with_clock(
        peer_tls,
        addr,
        self_node_id,
        expected_leader_id,
        unit,
        now + submission,
        now + deadline,
        request_id,
        &clock,
        ClockRateBound::FORWARD_RATE_BOUND,
    )
    .await
}

/// Forward one unit over mutually authenticated TLS 1.3 (`opendb-forward/1`)
/// with an injectable monotonic clock and conservative rate bound `r` (§11.2).
#[allow(clippy::too_many_arguments)]
pub async fn forward_unit_tls_with_clock(
    peer_tls: &PeerTlsRuntime,
    addr: &str,
    self_node_id: u64,
    expected_leader_id: u64,
    unit: &WriteUnit,
    submission_cutoff: Duration,
    outcome_cutoff: Duration,
    request_id: u64,
    clock: &dyn MonotonicClock,
    rate_bound: ClockRateBound,
) -> Result<ForwardOutcome, ForwardClientError> {
    // On Linux, SystemMonotonicClock compares CLOCK_BOOTTIME and
    // CLOCK_MONOTONIC via libc::clock_gettime (OQ-11, 2026-12-21).
    let suspend_guard = SuspendGuard::capture(clock);
    if !peer_tls.peer_fleet_enforced() {
        return Err(ForwardClientError::NotSent(
            "peer fleet is not enforced".to_owned(),
        ));
    }
    let now_clk = clock.now();
    let rem_sub = submission_cutoff.saturating_sub(now_clk);
    let rem_out = outcome_cutoff.saturating_sub(now_clk);
    if rem_sub.is_zero() || rem_out.is_zero() {
        return Err(ForwardClientError::NotSent(
            "forward submission deadline expired before dial".to_owned(),
        ));
    }
    let entry_instant = Instant::now();
    let submission_instant = entry_instant + rem_sub;
    let outcome_instant = entry_instant + rem_out;
    let budget = PeerExchangeBudget::from_entry(entry_instant, rem_sub, 0);
    let mut stream = peer_tls
        .dial_peer(
            expected_leader_id,
            addr,
            PeerChannel::Forward,
            budget,
            DialOptions::forward(),
        )
        .await
        .map_err(|err| ForwardClientError::NotSent(format!("forward TLS dial failed: {err}")))?;
    match stream.auth() {
        StreamAuth::Tls(auth) if auth.peer.node_id == expected_leader_id => {}
        StreamAuth::Tls(auth) => {
            return Err(ForwardClientError::NotSent(format!(
                "forward TLS peer {} is not the intended leader {expected_leader_id}",
                auth.peer.node_id
            )));
        }
        StreamAuth::Plaintext => {
            return Err(ForwardClientError::NotSent(
                "forward TLS dial produced plaintext stream".to_owned(),
            ));
        }
    }
    if let Err(err) = peer_tls.authorize_stream_admission(stream.auth()) {
        return Err(ForwardClientError::NotSent(format!(
            "forward TLS stream admission refused: {err}"
        )));
    }
    if suspend_guard.has_suspended(clock) {
        return Err(ForwardClientError::NotSent(
            "monotonic clock suspend detected before hello".to_owned(),
        ));
    }
    forward_unit_on_stream_with_clock(
        &mut stream,
        Some(peer_tls),
        self_node_id,
        expected_leader_id,
        unit,
        submission_cutoff,
        outcome_cutoff,
        submission_instant,
        outcome_instant,
        request_id,
        clock,
        suspend_guard,
        rate_bound,
    )
    .await
}

/// Executes the `Hello` / `Unit` / `Outcome` exchange on an already-established
/// stream, enforcing flush-counted-as-write semantics (§9) and post-`HelloAck`
/// clock scaling (§11.2). Exposed to crate tests for deterministic fault
/// injection on flush failure after `write_all`.
#[allow(clippy::too_many_arguments)]
async fn forward_unit_on_stream_with_clock<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    peer_tls: Option<&PeerTlsRuntime>,
    self_node_id: u64,
    expected_leader_id: u64,
    unit: &WriteUnit,
    submission_cutoff: Duration,
    outcome_cutoff: Duration,
    submission_instant: Instant,
    outcome_instant: Instant,
    request_id: u64,
    clock: &dyn MonotonicClock,
    suspend_guard: SuspendGuard,
    rate_bound: ClockRateBound,
) -> Result<ForwardOutcome, ForwardClientError> {
    let hello = serde_json::to_vec(&ClientMessage::Hello {
        node_id: self_node_id,
        unit_version: Some(FORWARD_UNIT_VERSION),
    })
    .map_err(|err| ForwardClientError::NotSent(format!("encode forward hello: {err}")))?;
    tokio::time::timeout_at(
        submission_instant,
        write_frame(stream, 0, 0, &hello, MAX_FORWARD_REQUEST_LEN),
    )
    .await
    .map_err(|_| ForwardClientError::NotSent("forward hello timed out".to_owned()))?
    .map_err(|err| ForwardClientError::NotSent(format!("forward hello failed: {err}")))?;

    let (_, ack_body) = tokio::time::timeout_at(
        submission_instant,
        read_frame(
            stream,
            MAX_FORWARD_RESPONSE_LEN,
            submission_instant.saturating_duration_since(Instant::now()),
        ),
    )
    .await
    .map_err(|_| ForwardClientError::NotSent("forward hello ack timed out".to_owned()))?
    .map_err(|err| ForwardClientError::NotSent(format!("forward hello ack failed: {err}")))?;
    let ack_leader = match serde_json::from_slice::<ServerMessage>(&ack_body) {
        Ok(ServerMessage::HelloAck {
            node_id,
            unit_version,
        }) if unit_version == Some(FORWARD_UNIT_VERSION) => node_id,
        Ok(ServerMessage::HelloAck { unit_version, .. }) => {
            return Err(incompatible_version(unit_version.unwrap_or(1)));
        }
        Ok(ServerMessage::IncompatibleVersion { unit_version }) => {
            return Err(incompatible_version(unit_version));
        }
        _ => {
            return Err(ForwardClientError::NotSent(
                "unexpected forward hello ack".to_owned(),
            ));
        }
    };
    if ack_leader != expected_leader_id {
        return Err(ForwardClientError::NotSent(format!(
            "forward hello leader {ack_leader} is not the intended leader {expected_leader_id}"
        )));
    }
    if let Some(rt) = peer_tls
        && !rt.peer_fleet_enforced()
    {
        return Err(ForwardClientError::NotSent(
            "peer fleet ceased to be enforced before unit write".to_owned(),
        ));
    }
    if suspend_guard.has_suspended(clock) {
        return Err(ForwardClientError::NotSent(
            "monotonic clock suspend detected after hello ack".to_owned(),
        ));
    }

    let request = ClientMessage::Unit {
        request_id,
        origin_node_id: self_node_id,
        unit: unit.clone(),
    };
    opendb_storage::wal::bounded_json_len(&request, MAX_FORWARD_REQUEST_LEN)
        .map_err(|error| ForwardClientError::NotSent(error.to_string()))?;
    let message = serde_json::to_vec(&request)
        .map_err(|err| ForwardClientError::NotSent(format!("encode forward unit: {err}")))?;

    // §11.2: measure both remaining budgets AFTER receiving HelloAck, scale
    // once by r rounding down, and reject a zero result.
    let now_after_ack = clock.now();
    let rem_sub = submission_cutoff.saturating_sub(now_after_ack);
    let rem_out = outcome_cutoff.saturating_sub(now_after_ack);
    let Some((submission_ms, deadline_ms)) =
        compute_forwarded_remaining_budgets(rem_sub, rem_out, rate_bound)
    else {
        return Err(ForwardClientError::NotSent(
            "forward remaining budget scaled to zero after hello ack".to_owned(),
        ));
    };
    if suspend_guard.has_suspended(clock) {
        return Err(ForwardClientError::NotSent(
            "monotonic clock suspend detected before unit write".to_owned(),
        ));
    }

    // §9: once the unit write (including its flush) starts, ANY error or
    // timeout maps to `AfterSend`.
    tokio::time::timeout_at(
        submission_instant,
        write_frame(
            stream,
            submission_ms,
            deadline_ms,
            &message,
            MAX_FORWARD_REQUEST_LEN,
        ),
    )
    .await
    .map_err(|_| ForwardClientError::AfterSend("forward unit write timed out".to_owned()))?
    .map_err(|err| ForwardClientError::AfterSend(format!("forward unit write failed: {err}")))?;

    let (_, body) = tokio::time::timeout_at(
        outcome_instant,
        read_frame(
            stream,
            MAX_FORWARD_RESPONSE_LEN,
            outcome_instant.saturating_duration_since(Instant::now()),
        ),
    )
    .await
    .map_err(|_| ForwardClientError::AfterSend("forward response timed out".to_owned()))?
    .map_err(|err| ForwardClientError::AfterSend(format!("forward response read failed: {err}")))?;
    match serde_json::from_slice::<ServerMessage>(&body) {
        Ok(ServerMessage::Outcome {
            request_id: reply_id,
            outcome,
        }) if reply_id == request_id => Ok(outcome),
        Ok(ServerMessage::Outcome { .. }) => Err(ForwardClientError::AfterSend(
            "forward response request id mismatch".to_owned(),
        )),
        _ => Err(ForwardClientError::AfterSend(
            "unexpected forward response".to_owned(),
        )),
    }
}

/// Fixture-authenticated plaintext forward ingress (design §3.7/§3.10).
/// Compiled ONLY in `test-forward-auth` fixture builds.
#[cfg(feature = "test-forward-auth")]
#[derive(Clone)]
pub struct ForwardServer {
    node_id: u64,
    members: Arc<HashSet<u64>>,
    handler: ForwardHandler,
    max_write_deadline: Duration,
    slots: Arc<Semaphore>,
    handshakes: Arc<Semaphore>,
    decoders: Arc<Semaphore>,
}

#[cfg(feature = "test-forward-auth")]
impl ForwardServer {
    pub fn new(
        node_id: u64,
        members: HashSet<u64>,
        handler: ForwardHandler,
        max_write_deadline: Duration,
    ) -> Self {
        Self {
            node_id,
            members: Arc::new(members),
            handler,
            max_write_deadline,
            slots: Arc::new(Semaphore::new(MAX_FORWARD_SLOTS)),
            handshakes: Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES)),
            decoders: Arc::new(Semaphore::new(MAX_DECODERS)),
        }
    }

    pub async fn serve(self: Arc<Self>, addr: SocketAddr) -> OpenDbResult<()> {
        let listener = TcpListener::bind(addr).await.map_err(|err| {
            OpenDbError::Storage(format!("bind forward listener on {addr}: {err}"))
        })?;
        self.serve_on(listener).await
    }

    pub async fn serve_on(self: Arc<Self>, listener: TcpListener) -> OpenDbResult<()> {
        loop {
            let (stream, _) = listener
                .accept()
                .await
                .map_err(|err| OpenDbError::Storage(format!("accept forward connection: {err}")))?;
            let Ok(handshake) = Arc::clone(&self.handshakes).try_acquire_owned() else {
                continue;
            };
            let server = Arc::clone(&self);
            tokio::spawn(async move {
                let _ = server.handle_connection(stream, handshake).await;
            });
        }
    }

    async fn handle_connection(
        &self,
        mut stream: TcpStream,
        handshake: tokio::sync::OwnedSemaphorePermit,
    ) -> OpenDbResult<()> {
        let _ = stream.set_nodelay(true);
        let (_, hello_body) = read_frame(&mut stream, MAX_HELLO_LEN, HANDSHAKE_TIMEOUT).await?;
        let (hello_node_id, unit_version) =
            match serde_json::from_slice::<ClientMessage>(&hello_body) {
                Ok(ClientMessage::Hello {
                    node_id,
                    unit_version,
                }) if self.members.contains(&node_id) => (node_id, unit_version),
                _ => return Ok(()),
            };
        if unit_version != Some(FORWARD_UNIT_VERSION) {
            return write_json(
                &mut stream,
                &ServerMessage::IncompatibleVersion {
                    unit_version: FORWARD_UNIT_VERSION,
                },
                Instant::now() + HANDSHAKE_TIMEOUT,
            )
            .await;
        }
        let Ok(_slot) = Arc::clone(&self.slots).try_acquire_owned() else {
            return Ok(());
        };
        drop(handshake);
        let ack = serde_json::to_vec(&ServerMessage::HelloAck {
            node_id: self.node_id,
            unit_version: Some(FORWARD_UNIT_VERSION),
        })
        .map_err(|err| OpenDbError::Storage(format!("encode forward hello ack: {err}")))?;
        // The shared fixture clock has a unit rate ratio.
        let hello = Instant::now();
        tokio::time::timeout_at(
            hello + HANDSHAKE_TIMEOUT,
            write_frame(&mut stream, 0, 0, &ack, MAX_HELLO_LEN),
        )
        .await
        .map_err(|_| OpenDbError::Busy("forward Hello deadline expired".to_owned()))??;
        let (header, body) = read_frame_until(
            &mut stream,
            MAX_FORWARD_REQUEST_LEN,
            hello + FRAME_READ_TIMEOUT,
            |header| {
                remote_deadlines(header, hello, self.max_write_deadline)
                    .map(|(submission, _)| Some(submission))
            },
        )
        .await?;
        let (submission_deadline, outcome_deadline) =
            remote_deadlines(&header, hello, self.max_write_deadline)?;
        let decoder = tokio::time::timeout_at(
            submission_deadline,
            Arc::clone(&self.decoders).acquire_owned(),
        )
        .await
        .map_err(|_| OpenDbError::Busy("forward decoder deadline expired".to_owned()))?
        .map_err(|_| OpenDbError::Busy("forward decoder stopped".to_owned()))?;
        let decode = tokio::task::spawn_blocking(move || {
            let _decoder = decoder;
            ClientMessage::deserialize_unit(&body)
        });
        let decoded = tokio::time::timeout_at(submission_deadline, decode)
            .await
            .map_err(|_| OpenDbError::Busy("forward decode deadline expired".to_owned()))?
            .map_err(|error| OpenDbError::Storage(format!("forward decode worker: {error}")))?;
        let Some((request_id, origin_node_id, unit)) = decoded else {
            return Ok(());
        };
        let outcome = if origin_node_id != hello_node_id {
            rejected("57P03", "forward origin does not match authenticated peer")
        } else if unit.statements.len() > MAX_FORWARD_STATEMENTS {
            rejected("54000", "forward unit exceeds the statement limit")
        } else if Instant::now() >= submission_deadline {
            rejected("57P03", "forward submission deadline expired")
        } else {
            (self.handler)(ForwardEnvelope {
                origin_node_id,
                clock_micros: unit.clock_micros,
                mode: unit.mode,
                statements: unit.statements,
                expect: unit.expect,
                implicit: unit.implicit,
                submission_deadline,
                outcome_deadline,
            })
            .await
        };
        write_json(
            &mut stream,
            &ServerMessage::Outcome {
                request_id,
                outcome,
            },
            outcome_deadline,
        )
        .await
    }
}

/// Forward one unit to the leader at `addr` over plaintext (fixture builds only).
#[cfg(feature = "test-forward-auth")]
pub async fn forward_unit(
    addr: &str,
    self_node_id: u64,
    expected_leader_id: u64,
    unit: &WriteUnit,
    submission: Duration,
    deadline: Duration,
    request_id: u64,
) -> Result<ForwardOutcome, ForwardClientError> {
    let now = Instant::now();
    forward_unit_until(
        addr,
        self_node_id,
        expected_leader_id,
        unit,
        now + submission,
        now + deadline,
        request_id,
    )
    .await
}

#[cfg(feature = "test-forward-auth")]
pub async fn forward_unit_until(
    addr: &str,
    self_node_id: u64,
    expected_leader_id: u64,
    unit: &WriteUnit,
    submission: Instant,
    deadline: Instant,
    request_id: u64,
) -> Result<ForwardOutcome, ForwardClientError> {
    let mut stream = tokio::time::timeout_at(submission, TcpStream::connect(addr))
        .await
        .map_err(|_| ForwardClientError::NotSent("forward connect timed out".to_owned()))?
        .map_err(|err| ForwardClientError::NotSent(format!("forward connect failed: {err}")))?;
    let _ = stream.set_nodelay(true);

    let clock = SystemMonotonicClock::new();
    let now_clk = clock.now();
    let now_inst = Instant::now();
    let submission_cutoff = now_clk + submission.saturating_duration_since(now_inst);
    let outcome_cutoff = now_clk + deadline.saturating_duration_since(now_inst);
    let suspend_guard = SuspendGuard::capture(&clock);
    forward_unit_on_stream_with_clock(
        &mut stream,
        None,
        self_node_id,
        expected_leader_id,
        unit,
        submission_cutoff,
        outcome_cutoff,
        submission,
        deadline,
        request_id,
        &clock,
        suspend_guard,
        ClockRateBound::UNIT,
    )
    .await
}

#[cfg(all(test, feature = "test-forward-auth"))]
mod tests {
    use super::*;
    use std::collections::HashSet as TestHashSet;

    fn echo_handler() -> ForwardHandler {
        Arc::new(|envelope: ForwardEnvelope| {
            Box::pin(async move {
                assert_eq!(envelope.origin_node_id, 7);
                assert!(envelope.submission_deadline <= envelope.outcome_deadline);
                ForwardOutcome::Completed {
                    results: envelope
                        .statements
                        .iter()
                        .map(|statement| match statement {
                            ForwardStatement::Sql(sql) => {
                                ForwardResult::Command { tag: sql.clone() }
                            }
                            ForwardStatement::Copy(_) => panic!("expected a SQL statement"),
                        })
                        .collect(),
                    catalog: Default::default(),
                }
            })
        })
    }

    async fn start_server(members: TestHashSet<u64>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let server = Arc::new(ForwardServer::new(
            3,
            members,
            echo_handler(),
            Duration::from_secs(10),
        ));
        tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        addr
    }

    fn unit() -> WriteUnit {
        WriteUnit {
            clock_micros: 42,
            statements: vec![ForwardStatement::Sql("INSERT INTO t VALUES (1)".to_owned())],
            mode: UnitMode::Commit,
            expect: None,
            implicit: false,
        }
    }

    #[tokio::test]
    async fn round_4_new_follower_rejects_legacy_leader_before_sending_unit() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let legacy = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (_, hello) = read_frame(&mut stream, MAX_HELLO_LEN, HANDSHAKE_TIMEOUT)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&hello).unwrap()["node_id"],
                7
            );
            let ack = br#"{"kind":"hello_ack","node_id":3}"#;
            write_frame(&mut stream, 0, 0, ack, MAX_HELLO_LEN)
                .await
                .unwrap();
            if let Ok((_, body)) =
                read_frame(&mut stream, MAX_FORWARD_REQUEST_LEN, HANDSHAKE_TIMEOUT).await
            {
                let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
                // The #90 decoder ignores implicit and attempts explicit replay.
                assert_eq!(body["unit"]["statements"][0], "CREATE TABLE t (id INT)");
                write_json(
                    &mut stream,
                    &ServerMessage::Outcome {
                        request_id: 1,
                        outcome: rejected(
                            "0A000",
                            "statement is not allowed in transaction replay",
                        ),
                    },
                    Instant::now() + HANDSHAKE_TIMEOUT,
                )
                .await
                .unwrap();
                return true;
            }
            false
        });
        let mut unit = unit();
        unit.statements = vec![ForwardStatement::Sql("CREATE TABLE t (id INT)".to_owned())];
        unit.implicit = true;
        let result = forward_unit(
            &addr.to_string(),
            7,
            3,
            &unit,
            HANDSHAKE_TIMEOUT,
            HANDSHAKE_TIMEOUT,
            1,
        )
        .await;
        assert!(
            !legacy.await.unwrap(),
            "legacy leader received an implicit unit: {result:?}"
        );
        let error = result.expect_err("legacy HelloAck cannot authorize the new unit protocol");
        assert!(
            format!("{error:?}").contains("protocol version"),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn round_4_new_leader_rejects_legacy_follower_during_hello() {
        let addr = start_server([3, 7].into_iter().collect()).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        write_frame(
            &mut stream,
            0,
            0,
            br#"{"kind":"hello","node_id":7}"#,
            MAX_HELLO_LEN,
        )
        .await
        .unwrap();
        let (_, reply) = read_frame(&mut stream, MAX_HELLO_LEN, HANDSHAKE_TIMEOUT)
            .await
            .unwrap();
        let reply: serde_json::Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(reply["kind"], "incompatible_version", "{reply}");
        assert!(
            read_frame(&mut stream, MAX_HELLO_LEN, HANDSHAKE_TIMEOUT)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn forward_round_trip_returns_the_leader_outcome() {
        let addr = start_server([3, 7].into_iter().collect()).await;
        let outcome = forward_unit(
            &addr.to_string(),
            7,
            3,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(2),
            99,
        )
        .await
        .expect("forward succeeds");
        assert_eq!(
            outcome,
            ForwardOutcome::Completed {
                results: vec![ForwardResult::Command {
                    tag: "INSERT INTO t VALUES (1)".to_owned(),
                }],
                catalog: Default::default(),
            }
        );
    }

    #[tokio::test]
    async fn forward_rejects_wrong_intended_leader_before_sending_sql() {
        let addr = start_server([3, 7].into_iter().collect()).await;
        let error = forward_unit(
            &addr.to_string(),
            7,
            99,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(2),
            1,
        )
        .await
        .expect_err("hello leader mismatch is definite");
        assert!(matches!(error, ForwardClientError::NotSent(_)), "{error:?}");
    }

    #[tokio::test]
    async fn forward_rejects_non_member_hello() {
        let addr = start_server([3, 7].into_iter().collect()).await;
        let error = forward_unit(
            &addr.to_string(),
            42,
            3,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(2),
            1,
        )
        .await
        .expect_err("non-member hello closes the connection");
        assert!(matches!(error, ForwardClientError::NotSent(_)), "{error:?}");
    }

    #[tokio::test]
    async fn forward_rejects_origin_mismatch_before_dispatch() {
        let addr = start_server([3, 7].into_iter().collect()).await;
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        let hello = serde_json::to_vec(&ClientMessage::Hello {
            node_id: 7,
            unit_version: Some(FORWARD_UNIT_VERSION),
        })
        .expect("hello");
        write_frame(&mut stream, 0, 0, &hello, MAX_FORWARD_REQUEST_LEN)
            .await
            .expect("write hello");
        let (_, ack) = read_frame(
            &mut stream,
            MAX_FORWARD_RESPONSE_LEN,
            Duration::from_secs(2),
        )
        .await
        .expect("read ack");
        assert!(matches!(
            serde_json::from_slice::<ServerMessage>(&ack),
            Ok(ServerMessage::HelloAck {
                node_id: 3,
                unit_version: Some(FORWARD_UNIT_VERSION)
            })
        ));

        let forged = serde_json::to_vec(&ClientMessage::Unit {
            request_id: 5,
            origin_node_id: 8,
            unit: unit(),
        })
        .expect("forged unit");
        write_frame(&mut stream, 1000, 1000, &forged, MAX_FORWARD_REQUEST_LEN)
            .await
            .expect("write forged unit");
        let (_, body) = read_frame(
            &mut stream,
            MAX_FORWARD_RESPONSE_LEN,
            Duration::from_secs(2),
        )
        .await
        .expect("read rejection");
        match serde_json::from_slice::<ServerMessage>(&body) {
            Ok(ServerMessage::Outcome {
                request_id: 5,
                outcome:
                    ForwardOutcome::Rejected {
                        sqlstate,
                        statement_index: None,
                        ..
                    },
            }) => assert_eq!(sqlstate, "57P03"),
            other => panic!("unexpected forged-origin reply: {other:?}"),
        }
    }
}

/// Deterministic real-TLS 1.3 (`opendb-forward/1`) transport tests for
/// ODB-RAFT-11i (spec §6.2, §8.1–§8.3, §9, §11.2, §12.1, §14).
/// Runs in ALL builds (including shipping release builds without
/// `test-forward-auth`), using gates and `Notify` pauses — zero sleeps.
#[cfg(test)]
mod tls_transport_tests {
    use super::*;
    use crate::peer_tls::test_x509::{
        AdjustableTimeProvider, load_fixture_keypair, make_ca_cert, make_leaf_cert,
    };
    use crate::peer_tls::{
        DirSyncFailure, LatchWriteCrashPoint, PeerEnforcedLatchFile, PeerFleetState,
        PeerMemberAddress, PeerTlsEnforceMode, RawLocalMaterial, canonical_membership_record,
        generate_enforcement_epoch, write_peer_enforced_latch_durable, write_peer_identity_durable,
    };
    use rustls_pki_types::UnixTime;
    use std::collections::HashSet as TestHashSet;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use tokio::net::TcpStream;
    use tokio::sync::Notify;

    const T0: i64 = 1_769_904_000;
    const DAY: i64 = 86_400;
    const CLUSTER: &str = "forward-11i";

    struct TestClock {
        now_nanos: AtomicU64,
        suspend_epoch: AtomicU64,
    }

    impl TestClock {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                now_nanos: AtomicU64::new(0),
                suspend_epoch: AtomicU64::new(0),
            })
        }

        fn trigger_suspend(&self) {
            self.now_nanos.fetch_add(1_000_000, Ordering::SeqCst);
            self.suspend_epoch.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl MonotonicClock for TestClock {
        fn now(&self) -> Duration {
            Duration::from_nanos(self.now_nanos.load(Ordering::SeqCst))
        }

        fn suspend_epoch(&self) -> u64 {
            self.suspend_epoch.load(Ordering::SeqCst)
        }
    }

    struct DynamicGate {
        fleet_enforced: AtomicBool,
        is_leader: AtomicBool,
        members: Mutex<TestHashSet<u64>>,
    }

    impl DynamicGate {
        fn new(members: &[u64]) -> Arc<Self> {
            Arc::new(Self {
                fleet_enforced: AtomicBool::new(true),
                is_leader: AtomicBool::new(true),
                members: Mutex::new(members.iter().copied().collect()),
            })
        }

        fn remove_member(&self, id: u64) {
            self.members.lock().unwrap().remove(&id);
        }
    }

    impl ForwardAuthGate for DynamicGate {
        fn peer_fleet_enforced(&self) -> bool {
            self.fleet_enforced.load(Ordering::SeqCst)
        }

        fn is_leader(&self) -> bool {
            self.is_leader.load(Ordering::SeqCst)
        }

        fn is_effective_member(&self, node_id: u64) -> bool {
            self.members.lock().unwrap().contains(&node_id)
        }
    }

    fn make_raw_material(
        cluster: &str,
        node_id: u64,
        ca_key_name: (&str, &str),
        leaf_key_name: (&str, &str),
        leaf_not_after: i64,
    ) -> RawLocalMaterial {
        let ca_key = load_fixture_keypair(ca_key_name.0, ca_key_name.1);
        let leaf_key = load_fixture_keypair(leaf_key_name.0, leaf_key_name.1);
        let ca_cert = make_ca_cert(cluster, 1, T0 - DAY, T0 + 365 * DAY, &ca_key);
        let san = format!("opendb://{cluster}/node/{node_id}");
        let leaf = make_leaf_cert(
            &format!("node-{node_id}"),
            &san,
            node_id + 10,
            T0 - DAY,
            leaf_not_after,
            &leaf_key,
            cluster,
            &ca_key,
        );
        RawLocalMaterial::validate_with_signing_key(
            vec![leaf],
            leaf_key.signing_key.clone(),
            vec![ca_cert],
            cluster,
            node_id,
            None,
            UnixTime::since_unix_epoch(Duration::from_secs(T0 as u64)),
        )
        .expect("valid test raw material")
    }

    fn build_strict_runtime(
        cluster: &str,
        node_id: u64,
        leaf_not_after: i64,
        time_provider: Arc<AdjustableTimeProvider>,
        members: &[u64],
    ) -> (tempfile::TempDir, Arc<PeerTlsRuntime>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let ca_pair = ("node-1.pem", "node-1-key.pem");
        let leaf_pair = if node_id == 0 {
            ("node-1.pem", "node-1-key.pem")
        } else {
            ("node-2.pem", "node-2-key.pem")
        };
        let raw = make_raw_material(cluster, node_id, ca_pair, leaf_pair, leaf_not_after);
        let now = UnixTime::since_unix_epoch(Duration::from_secs(T0 as u64));
        let rt = PeerTlsRuntime::strict_with_raw_material_and_time_provider(
            node_id,
            cluster,
            None,
            raw,
            PeerTlsEnforceMode::Immediate,
            None,
            Some(dir.path().to_path_buf()),
            time_provider,
            now,
        )
        .expect("strict runtime");
        let mem = canonical_membership_record(
            "1:0:1".to_owned(),
            vec![members.to_vec()],
            Vec::new(),
            members
                .iter()
                .map(|&id| PeerMemberAddress {
                    node_id: id,
                    address: format!("127.0.0.1:{}", 17000 + id),
                })
                .collect(),
        );
        let epoch = generate_enforcement_epoch();
        write_peer_identity_durable(dir.path(), cluster, node_id).expect("identity");
        let latch = PeerEnforcedLatchFile {
            enforced: true,
            cluster: cluster.to_owned(),
            node_id,
            enforcement_epoch: epoch,
            enforced_at_unix_ms: T0 * 1000,
            fleet: PeerFleetState::Confirmed {
                membership: mem.clone(),
            },
        };
        write_peer_enforced_latch_durable(
            dir.path(),
            &latch,
            LatchWriteCrashPoint::None,
            DirSyncFailure::None,
        )
        .expect("latch");
        rt.initialize_from_durable_latch(&latch)
            .expect("init latch");
        rt.observe_membership(Some(mem.clone()), Some(mem));
        assert!(rt.peer_auth_enforced());
        assert!(rt.peer_fleet_enforced());
        (dir, rt)
    }

    fn unit() -> WriteUnit {
        WriteUnit {
            clock_micros: 42,
            statements: vec![ForwardStatement::Sql("INSERT INTO t VALUES (1)".to_owned())],
            mode: UnitMode::Commit,
            expect: None,
            implicit: false,
        }
    }

    fn counting_echo_handler(hits: Arc<AtomicUsize>) -> TlsForwardHandler {
        Arc::new(move |env: TlsForwardEnvelope| {
            let hits = Arc::clone(&hits);
            Box::pin(async move {
                hits.fetch_add(1, Ordering::SeqCst);
                assert_eq!(env.stream_auth.peer.node_id, env.envelope.origin_node_id);
                assert_eq!(env.stream_auth.channel, PeerChannel::Forward);
                ForwardOutcome::Completed {
                    results: env
                        .envelope
                        .statements
                        .iter()
                        .map(|s| match s {
                            ForwardStatement::Sql(sql) => {
                                ForwardResult::Command { tag: sql.clone() }
                            }
                            ForwardStatement::Copy(_) => panic!("unexpected copy"),
                        })
                        .collect(),
                    catalog: Default::default(),
                }
            })
        })
    }

    async fn spawn_tls_server(
        rt: Arc<PeerTlsRuntime>,
        gate: Arc<DynamicGate>,
        clock: Arc<dyn MonotonicClock>,
        hits: Arc<AtomicUsize>,
        hook: Option<BetweenHelloAndDispatchHook>,
    ) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let mut server = TlsForwardServer::with_clock(
            0,
            rt,
            gate,
            counting_echo_handler(hits),
            Duration::from_secs(10),
            clock,
        );
        if let Some(h) = hook {
            server = server.with_between_hello_hook(h);
        }
        let server = Arc::new(server);
        tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        addr
    }

    async fn dial_raw_tls_forward(
        client_rt: &PeerTlsRuntime,
        leader_id: u64,
        addr: SocketAddr,
    ) -> crate::peer_tls::PeerStream {
        let budget = PeerExchangeBudget::from_entry(Instant::now(), Duration::from_secs(5), 0);
        client_rt
            .dial_peer(
                leader_id,
                &addr.to_string(),
                PeerChannel::Forward,
                budget,
                DialOptions::forward(),
            )
            .await
            .expect("TLS forward dial")
    }

    #[tokio::test]
    async fn tls_forward_round_trip_succeeds() {
        let tp = AdjustableTimeProvider::new(T0);
        let (_d0, rt0) = build_strict_runtime(CLUSTER, 0, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let (_d1, rt1) = build_strict_runtime(CLUSTER, 1, T0 + 30 * DAY, tp, &[0, 1]);
        let gate = DynamicGate::new(&[0, 1]);
        let clock: Arc<dyn MonotonicClock> = TestClock::new();
        let hits = Arc::new(AtomicUsize::new(0));
        let addr = spawn_tls_server(rt0, gate, clock, Arc::clone(&hits), None).await;

        let outcome = forward_unit_tls(
            &rt1,
            &addr.to_string(),
            1,
            0,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(5),
            7,
        )
        .await
        .expect("TLS forward round-trip");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(matches!(outcome, ForwardOutcome::Completed { .. }));
    }

    #[tokio::test]
    async fn tls_forward_refuses_plaintext_before_hello() {
        let tp = AdjustableTimeProvider::new(T0);
        let (_d0, rt0) = build_strict_runtime(CLUSTER, 0, T0 + 30 * DAY, tp, &[0, 1]);
        let gate = DynamicGate::new(&[0, 1]);
        let clock: Arc<dyn MonotonicClock> = TestClock::new();
        let hits = Arc::new(AtomicUsize::new(0));
        let addr = spawn_tls_server(Arc::clone(&rt0), gate, clock, Arc::clone(&hits), None).await;

        let mut plain = TcpStream::connect(addr).await.expect("connect");
        let hello = serde_json::to_vec(&ClientMessage::Hello {
            node_id: 1,
            unit_version: Some(FORWARD_UNIT_VERSION),
        })
        .unwrap();
        write_frame(&mut plain, 0, 0, &hello, MAX_HELLO_LEN)
            .await
            .unwrap();
        let res = read_frame(&mut plain, MAX_HELLO_LEN, Duration::from_secs(2)).await;
        assert!(res.is_err(), "plaintext must be closed on TLS ingress");
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        assert!(rt0.stats().plaintext_rejected >= 1);
    }

    #[tokio::test]
    async fn tls_forward_rejects_wrong_alpn_and_wrong_cluster() {
        let tp = AdjustableTimeProvider::new(T0);
        let (_d0, rt0) = build_strict_runtime(CLUSTER, 0, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let (_d1, rt1) = build_strict_runtime(CLUSTER, 1, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let (_d_other, rt_other) =
            build_strict_runtime("other-cluster", 1, T0 + 30 * DAY, tp, &[0, 1]);
        let gate = DynamicGate::new(&[0, 1]);
        let clock: Arc<dyn MonotonicClock> = TestClock::new();
        let hits = Arc::new(AtomicUsize::new(0));
        let addr = spawn_tls_server(rt0, gate, clock, Arc::clone(&hits), None).await;

        // Wrong ALPN (opendb-peer/1 instead of opendb-forward/1).
        let budget = PeerExchangeBudget::from_entry(Instant::now(), Duration::from_secs(2), 0);
        let err = rt1
            .dial_peer(
                0,
                &addr.to_string(),
                PeerChannel::Peer,
                budget,
                DialOptions::forward(),
            )
            .await
            .expect_err("wrong ALPN refused");
        assert!(err.is_persistent(), "{err:?}");

        // Wrong cluster cert (T-3).
        let err = forward_unit_tls(
            &rt_other,
            &addr.to_string(),
            1,
            0,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(4),
            1,
        )
        .await
        .expect_err("wrong cluster refused");
        assert!(matches!(err, ForwardClientError::NotSent(_)), "{err:?}");
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tls_forward_rejects_hello_naming_another_node() {
        let tp = AdjustableTimeProvider::new(T0);
        let (_d0, rt0) = build_strict_runtime(CLUSTER, 0, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let (_d1, rt1) = build_strict_runtime(CLUSTER, 1, T0 + 30 * DAY, tp, &[0, 1]);
        let gate = DynamicGate::new(&[0, 1]);
        let clock: Arc<dyn MonotonicClock> = TestClock::new();
        let hits = Arc::new(AtomicUsize::new(0));
        let addr = spawn_tls_server(Arc::clone(&rt0), gate, clock, Arc::clone(&hits), None).await;

        let mut stream = dial_raw_tls_forward(&rt1, 0, addr).await;
        let forged_hello = serde_json::to_vec(&ClientMessage::Hello {
            node_id: 99,
            unit_version: Some(FORWARD_UNIT_VERSION),
        })
        .unwrap();
        write_frame(&mut stream, 0, 0, &forged_hello, MAX_HELLO_LEN)
            .await
            .unwrap();
        assert!(
            read_frame(&mut stream, MAX_HELLO_LEN, Duration::from_secs(2))
                .await
                .is_err()
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        assert!(rt0.stats().t4_mismatches >= 1);
    }

    #[tokio::test]
    async fn tls_forward_rejects_non_member_at_hello() {
        let tp = AdjustableTimeProvider::new(T0);
        let (_d0, rt0) = build_strict_runtime(CLUSTER, 0, T0 + 30 * DAY, tp.clone(), &[0, 2]);
        let (_d1, rt1) = build_strict_runtime(CLUSTER, 1, T0 + 30 * DAY, tp, &[0, 1]);
        // Node 1 has a valid same-cluster cert, but is NOT in leader's effective membership [0, 2].
        let gate = DynamicGate::new(&[0, 2]);
        let clock: Arc<dyn MonotonicClock> = TestClock::new();
        let hits = Arc::new(AtomicUsize::new(0));
        let addr = spawn_tls_server(rt0, gate, clock, Arc::clone(&hits), None).await;

        let err = forward_unit_tls(
            &rt1,
            &addr.to_string(),
            1,
            0,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(4),
            1,
        )
        .await
        .expect_err("non-member refused at Hello");
        assert!(matches!(err, ForwardClientError::NotSent(_)), "{err:?}");
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tls_forward_foreign_origin_follows_shipping_and_fixture_contract() {
        let tp = AdjustableTimeProvider::new(T0);
        let (_d0, rt0) = build_strict_runtime(CLUSTER, 0, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let (_d1, rt1) = build_strict_runtime(CLUSTER, 1, T0 + 30 * DAY, tp, &[0, 1]);
        let gate = DynamicGate::new(&[0, 1]);
        let clock: Arc<dyn MonotonicClock> = TestClock::new();
        let hits = Arc::new(AtomicUsize::new(0));
        let addr = spawn_tls_server(Arc::clone(&rt0), gate, clock, Arc::clone(&hits), None).await;

        let mut stream = dial_raw_tls_forward(&rt1, 0, addr).await;
        let hello = serde_json::to_vec(&ClientMessage::Hello {
            node_id: 1,
            unit_version: Some(FORWARD_UNIT_VERSION),
        })
        .unwrap();
        write_frame(&mut stream, 0, 0, &hello, MAX_HELLO_LEN)
            .await
            .unwrap();
        let (_, ack) = read_frame(&mut stream, MAX_HELLO_LEN, Duration::from_secs(2))
            .await
            .unwrap();
        assert!(matches!(
            serde_json::from_slice::<ServerMessage>(&ack),
            Ok(ServerMessage::HelloAck { node_id: 0, .. })
        ));

        let forged = serde_json::to_vec(&ClientMessage::Unit {
            request_id: 55,
            origin_node_id: 9,
            unit: unit(),
        })
        .unwrap();
        write_frame(&mut stream, 1000, 2000, &forged, MAX_FORWARD_REQUEST_LEN)
            .await
            .unwrap();

        let reply = read_frame(
            &mut stream,
            MAX_FORWARD_RESPONSE_LEN,
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        assert!(rt0.stats().t4_mismatches >= 1);
        if cfg!(feature = "test-forward-auth") {
            let (_, body) = reply.expect("fixture build replies 57P03");
            assert!(matches!(
                serde_json::from_slice::<ServerMessage>(&body),
                Ok(ServerMessage::Outcome {
                    request_id: 55,
                    outcome: ForwardOutcome::Rejected { ref sqlstate, .. }
                }) if sqlstate == "57P03"
            ));
        } else {
            assert!(
                reply.is_err(),
                "shipping build must close with NO outcome frame on foreign origin: {reply:?}"
            );
        }
    }

    async fn run_between_hello_and_dispatch_case(
        mutate: impl FnOnce(&DynamicGate, &TestClock) + Send + 'static,
    ) -> ForwardOutcome {
        let tp = AdjustableTimeProvider::new(T0);
        let (_d0, rt0) = build_strict_runtime(CLUSTER, 0, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let (_d1, rt1) = build_strict_runtime(CLUSTER, 1, T0 + 30 * DAY, tp, &[0, 1]);
        let gate = DynamicGate::new(&[0, 1]);
        let clock = TestClock::new();
        let hits = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let proceed = Arc::new(Notify::new());
        let hook_entered = Arc::clone(&entered);
        let hook_proceed = Arc::clone(&proceed);
        let hook: BetweenHelloAndDispatchHook = Arc::new(move |_| {
            let e = Arc::clone(&hook_entered);
            let p = Arc::clone(&hook_proceed);
            Box::pin(async move {
                e.notify_one();
                p.notified().await;
            })
        });
        let clock_dyn: Arc<dyn MonotonicClock> = Arc::clone(&clock) as Arc<dyn MonotonicClock>;
        let addr = spawn_tls_server(
            rt0,
            Arc::clone(&gate),
            clock_dyn,
            Arc::clone(&hits),
            Some(hook),
        )
        .await;

        let cli_rt = Arc::clone(&rt1);
        let client_task = tokio::spawn(async move {
            forward_unit_tls(
                &cli_rt,
                &addr.to_string(),
                1,
                0,
                &unit(),
                Duration::from_secs(2),
                Duration::from_secs(5),
                12,
            )
            .await
        });
        entered.notified().await;
        mutate(&gate, &clock);
        proceed.notify_one();
        let outcome = client_task.await.unwrap().expect("definite 57P03 outcome");
        assert_eq!(hits.load(Ordering::SeqCst), 0, "handler must not execute");
        outcome
    }

    #[tokio::test]
    async fn tls_forward_rechecks_member_removed_leadership_fleet_and_suspend_before_dispatch() {
        let out = run_between_hello_and_dispatch_case(|gate, _| gate.remove_member(1)).await;
        assert!(
            matches!(out, ForwardOutcome::Rejected { ref sqlstate, .. } if sqlstate == "57P03")
        );

        let out = run_between_hello_and_dispatch_case(|gate, _| {
            gate.is_leader.store(false, Ordering::SeqCst);
        })
        .await;
        assert!(
            matches!(out, ForwardOutcome::Rejected { ref sqlstate, .. } if sqlstate == "57P03")
        );

        let out = run_between_hello_and_dispatch_case(|gate, _| {
            gate.fleet_enforced.store(false, Ordering::SeqCst);
        })
        .await;
        assert!(
            matches!(out, ForwardOutcome::Rejected { ref sqlstate, .. } if sqlstate == "57P03")
        );

        let out = run_between_hello_and_dispatch_case(|_, clock| {
            clock.trigger_suspend();
        })
        .await;
        assert!(
            matches!(out, ForwardOutcome::Rejected { ref sqlstate, .. } if sqlstate == "57P03")
        );
    }

    #[tokio::test]
    async fn tls_forward_version_mismatch_is_incompatible_0a000() {
        let tp = AdjustableTimeProvider::new(T0);
        let (_d0, rt0) = build_strict_runtime(CLUSTER, 0, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let (_d1, rt1) = build_strict_runtime(CLUSTER, 1, T0 + 30 * DAY, tp, &[0, 1]);
        let gate = DynamicGate::new(&[0, 1]);
        let clock: Arc<dyn MonotonicClock> = TestClock::new();
        let hits = Arc::new(AtomicUsize::new(0));
        let addr = spawn_tls_server(rt0, gate, clock, Arc::clone(&hits), None).await;

        let mut stream = dial_raw_tls_forward(&rt1, 0, addr).await;
        write_frame(
            &mut stream,
            0,
            0,
            br#"{"kind":"hello","node_id":1}"#,
            MAX_HELLO_LEN,
        )
        .await
        .unwrap();
        let (_, reply) = read_frame(&mut stream, MAX_HELLO_LEN, Duration::from_secs(2))
            .await
            .unwrap();
        assert!(matches!(
            serde_json::from_slice::<ServerMessage>(&reply),
            Ok(ServerMessage::IncompatibleVersion { unit_version: 2 })
        ));
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tls_forward_returns_not_sent_before_write_and_counts_flush_as_after_send() {
        // 1. Pre-write NotSent: wrong intended leader, unconfirmed fleet.
        let tp = AdjustableTimeProvider::new(T0);
        let (_d0, rt0) = build_strict_runtime(CLUSTER, 0, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let (_d1, rt1) = build_strict_runtime(CLUSTER, 1, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let gate = DynamicGate::new(&[0, 1]);
        let clock: Arc<dyn MonotonicClock> = TestClock::new();
        let hits = Arc::new(AtomicUsize::new(0));
        let addr = spawn_tls_server(
            rt0,
            gate,
            Arc::clone(&clock) as Arc<dyn MonotonicClock>,
            hits,
            None,
        )
        .await;

        // Wrong expected leader ID -> NotSent (T-3).
        let err = forward_unit_tls(
            &rt1,
            &addr.to_string(),
            1,
            99,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(4),
            1,
        )
        .await
        .expect_err("wrong leader ID");
        assert!(matches!(err, ForwardClientError::NotSent(_)), "{err:?}");

        // Fleet not enforced -> NotSent.
        rt1.observe_membership(None, None);
        let err = forward_unit_tls(
            &rt1,
            &addr.to_string(),
            1,
            0,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(4),
            2,
        )
        .await
        .expect_err("fleet not enforced");
        assert!(matches!(err, ForwardClientError::NotSent(_)), "{err:?}");

        // 2. Flush failure after header+body write_all MUST map to AfterSend (§9).
        struct FlushFailAfterUnit {
            ack_buf: Vec<u8>,
            ack_pos: usize,
            writes_seen: usize,
        }
        impl AsyncRead for FlushFailAfterUnit {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                let rem = &self.ack_buf[self.ack_pos..];
                let n = rem.len().min(buf.remaining());
                buf.put_slice(&rem[..n]);
                self.ack_pos += n;
                std::task::Poll::Ready(Ok(()))
            }
        }
        impl AsyncWrite for FlushFailAfterUnit {
            fn poll_write(
                mut self: Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                self.writes_seen += 1;
                std::task::Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                // Hello flush (write_count <= 2) succeeds; Unit flush fails!
                if self.writes_seen > 2 {
                    std::task::Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "injected flush failure on unit frame",
                    )))
                } else {
                    std::task::Poll::Ready(Ok(()))
                }
            }
            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
        }

        let ack_payload = serde_json::to_vec(&ServerMessage::HelloAck {
            node_id: 0,
            unit_version: Some(FORWARD_UNIT_VERSION),
        })
        .unwrap();
        let mut ack_buf = Vec::with_capacity(FRAME_HEADER_LEN + ack_payload.len());
        ack_buf.push(FORWARD_FRAME_VERSION);
        ack_buf.extend_from_slice(&(ack_payload.len() as u32).to_be_bytes());
        ack_buf.extend_from_slice(&0_u32.to_be_bytes());
        ack_buf.extend_from_slice(&0_u32.to_be_bytes());
        ack_buf.extend_from_slice(&ack_payload);

        let mut mock = FlushFailAfterUnit {
            ack_buf,
            ack_pos: 0,
            writes_seen: 0,
        };
        let guard = SuspendGuard::capture(&*clock);
        let now_inst = Instant::now();
        let err = forward_unit_on_stream_with_clock(
            &mut mock,
            None,
            1,
            0,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(4),
            now_inst + Duration::from_secs(2),
            now_inst + Duration::from_secs(4),
            42,
            &*clock,
            guard,
            ClockRateBound::UNIT,
        )
        .await
        .expect_err("flush failure must return AfterSend");
        assert!(
            matches!(err, ForwardClientError::AfterSend(_)),
            "expected AfterSend on unit flush failure, got {err:?}"
        );
    }

    #[tokio::test]
    async fn tls_forward_refuses_expired_stream_and_response_id_mismatch() {
        let tp = AdjustableTimeProvider::new(T0);
        let (_d0, rt0) = build_strict_runtime(CLUSTER, 0, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let (_d1, rt1) = build_strict_runtime(CLUSTER, 1, T0 + 30 * DAY, tp.clone(), &[0, 1]);
        let gate = DynamicGate::new(&[0, 1]);
        let clock: Arc<dyn MonotonicClock> = TestClock::new();
        let hits = Arc::new(AtomicUsize::new(0));
        let tp_hook = tp.clone();
        let hook: BetweenHelloAndDispatchHook = Arc::new(move |_| {
            let tp_hook = tp_hook.clone();
            Box::pin(async move {
                // Advance verifier clock past leaf notAfter (T0 + 30 days) before dispatch (§12.1).
                tp_hook.set_secs(T0 + 31 * DAY);
            })
        });
        let addr = spawn_tls_server(rt0, gate, clock, Arc::clone(&hits), Some(hook)).await;

        let err = forward_unit_tls(
            &rt1,
            &addr.to_string(),
            1,
            0,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(4),
            7,
        )
        .await
        .expect_err("expired stream closed before dispatch");
        assert!(matches!(err, ForwardClientError::AfterSend(_)), "{err:?}");
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        // Response request_id mismatch must map to AfterSend (T-4).
        let clock2 = TestClock::new();
        struct WrongRequestIdStream {
            buf: Vec<u8>,
            pos: usize,
        }
        impl AsyncRead for WrongRequestIdStream {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                let rem = &self.buf[self.pos..];
                let n = rem.len().min(buf.remaining());
                buf.put_slice(&rem[..n]);
                self.pos += n;
                std::task::Poll::Ready(Ok(()))
            }
        }
        impl AsyncWrite for WrongRequestIdStream {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                std::task::Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
        }
        let push_msg = |buf: &mut Vec<u8>, payload: &[u8]| {
            buf.push(FORWARD_FRAME_VERSION);
            buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            buf.extend_from_slice(&0_u32.to_be_bytes());
            buf.extend_from_slice(&0_u32.to_be_bytes());
            buf.extend_from_slice(payload);
        };
        let mut buf = Vec::new();
        push_msg(
            &mut buf,
            &serde_json::to_vec(&ServerMessage::HelloAck {
                node_id: 0,
                unit_version: Some(FORWARD_UNIT_VERSION),
            })
            .unwrap(),
        );
        push_msg(
            &mut buf,
            &serde_json::to_vec(&ServerMessage::Outcome {
                request_id: 999,
                outcome: rejected("57P03", "wrong id"),
            })
            .unwrap(),
        );
        let mut stream = WrongRequestIdStream { buf, pos: 0 };
        let guard = SuspendGuard::capture(&*clock2);
        let now_inst = Instant::now();
        let err = forward_unit_on_stream_with_clock(
            &mut stream,
            None,
            1,
            0,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(4),
            now_inst + Duration::from_secs(2),
            now_inst + Duration::from_secs(4),
            7,
            &*clock2,
            guard,
            ClockRateBound::UNIT,
        )
        .await
        .expect_err("mismatched reply request_id");
        assert!(matches!(err, ForwardClientError::AfterSend(_)), "{err:?}");
    }
}
