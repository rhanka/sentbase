use crate::root_range::{
    OpenDbRaftNodeId, RootRange, RootRangeCommand, SemanticAppendSnapshot, SemanticReplay,
};
mod retained_log;
mod snapshot;
use futures::{Stream, StreamExt};
use opendb_common::{OpenDbError, OpenDbResult};
use openraft::async_runtime::WatchReceiver as _;
use openraft::error::{
    ClientWriteError, Fatal, LinearizableReadError, NetworkError, RPCError, RaftError,
    StreamingError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, ReadPolicy, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{
    EntryResponder, IOFlushed, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
};
use openraft::type_config::alias::{
    EntryOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
#[cfg(any(test, feature = "test-forward-auth"))]
use openraft::vote::RaftLeaderIdExt as _;
use openraft::{BasicNode, Config, EntryPayload, LogState, Raft, SnapshotPolicy, StoredMembership};
use openraft_legacy::network_v1::{
    AppendEntriesResponse, InstallSnapshotError, InstallSnapshotRequest, InstallSnapshotResponse,
};
use retained_log::RetainedLog;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::future::Future;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
#[cfg(any(test, feature = "test-forward-auth"))]
use std::sync::atomic::AtomicU8;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use tokio::fs;
use tokio::io::{
    AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt, AsyncWrite, AsyncWriteExt, ReadBuf,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedMutexGuard, watch};
use tokio::time::Instant;

const MAX_RAFT_RPC_FRAME_LEN: usize = 16 * 1024 * 1024;
const MAX_RAFT_COMMAND_LEN: usize = 15 * 1024 * 1024;
/// Binary snapshot connection prologue and frame framing (design §§8.1, 10.1):
/// a legal JSON RPC frame has 4-byte BE length <= 16 MiB (`0x0100_0000`), so
/// its first byte is `0x00` or `0x01` and `first_byte == b'S'` (`0x53`) is an
/// unambiguous dispatch. Each binary frame is 4-byte BE length + 1-byte kind
/// (`H` header JSON, `C` chunk with 8-byte BE offset + raw bytes, `A` ack
/// JSON), leaving `MAX_RAFT_RPC_FRAME_LEN - 13` max bytes per chunk payload.
const BINARY_SNAPSHOT_MAGIC: u8 = b'S';
const BINARY_SNAPSHOT_PROTOCOL_VERSION: u8 = 1;
const BINARY_SNAPSHOT_KIND_HEADER: u8 = b'H';
const BINARY_SNAPSHOT_KIND_CHUNK: u8 = b'C';
const BINARY_SNAPSHOT_KIND_ACK: u8 = b'A';
const BINARY_SNAPSHOT_ENVELOPE_LEN: usize = 13;
const MAX_BINARY_SNAPSHOT_CHUNK_LEN: usize = MAX_RAFT_RPC_FRAME_LEN - BINARY_SNAPSHOT_ENVELOPE_LEN;
pub const DEFAULT_SNAPSHOT_LOG_THRESHOLD: u64 = 5_000;
pub const DEFAULT_SNAPSHOT_BYTE_THRESHOLD: u64 = 256 * 1024 * 1024;
pub const DEFAULT_SNAPSHOT_CHUNK_BYTES: usize = 1024 * 1024;
pub const DEFAULT_SNAPSHOT_MAX_BYTES: u64 = 0;
pub const DEFAULT_SNAPSHOT_KEEP_LOGS: u64 = 1_000;
pub const DEFAULT_SNAPSHOT_TRANSFER_TIMEOUT_SECS: u64 = 300;
pub const DEFAULT_SNAPSHOT_MIN_FREE_BYTES: u64 = 1024 * 1024 * 1024;
pub const MAX_SNAPSHOT_CHUNK_BYTES: usize = MAX_BINARY_SNAPSHOT_CHUNK_LEN;

/// §10.3 perf counters (09f-2): env-gated (`OPENDB_PERF_TIMING=1`)
/// span timers following the `PerfCounter` pattern, dumped through the
/// existing perf dump. No new metrics dependency.
static PERF_SNAPSHOT_BUILD: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.snapshot.build");
static PERF_SNAPSHOT_ENCODE: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.snapshot.encode");
static PERF_SNAPSHOT_INSTALL_DECODE: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.snapshot.install_decode");
static PERF_SNAPSHOT_TRANSFER_SEND: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.snapshot.transfer_send");
static PERF_SNAPSHOT_TRANSFER_RECEIVE: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.snapshot.transfer_receive");
static PERF_SNAPSHOT_PURGE: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.snapshot.purge");
static PERF_SNAPSHOT_WAL_ROTATE: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.snapshot.wal_rotate");
#[cfg(test)]
const DEFAULT_SNAPSHOT_TRANSFER_TIMEOUT_MS: u64 = DEFAULT_SNAPSHOT_TRANSFER_TIMEOUT_SECS * 1_000;
/// Maximum concurrent `AppendEntries` RPC tasks permitted to wait on
/// `append_entries_install_gate` while a snapshot install holds the
/// pre-core write lock (Rule S-6: bound tasks and boxed RPC payloads).
/// Excess arrivals drop/err early so the sender retries cleanly without
/// piling up tasks or returning a synthetic `Conflict`.
const MAX_APPEND_ENTRIES_INSTALL_GATE_WAITERS: usize = 32;
/// Maximum time a single `AppendEntries` RPC waits on
/// `append_entries_install_gate` before closing its connection early.
const DEFAULT_APPEND_ENTRIES_GATE_WAIT_TIMEOUT_MS: u64 = 2_000;
/// Maximum time `validate_and_install_staged_snapshot` may hold
/// `append_entries_install_gate` across post-acquisition pre-checks
/// (`with_raft_state`, `store.state` lock) before submitting to openraft.
const DEFAULT_INSTALL_GATE_HOLD_TIMEOUT_MS: u64 = 5_000;
const MIN_SNAPSHOT_FILE_LEN: u64 = 16 + 12;
const SNAPSHOT_CAPABILITY_RECEIVE_VERSION: u16 = 1;
const MAX_SNAPSHOT_CAPABILITY_FRAME_LEN: usize = 64 * 1024;
const SNAPSHOT_CLUSTER_VERSION_FILE: &str = "snapshot-cluster-version.json";
const MAX_SNAPSHOT_CLUSTER_LATCH_BYTES: u64 = 1024 * 1024;

static NEXT_SNAPSHOT_TRANSFER_SEQ: AtomicU64 = AtomicU64::new(1);

/// Snapshot capability gates (design §§9.2, 10.1, Rule S-7):
/// - `snapshots_permitted`: allows receiver, `install_snapshot`, and
///   binary snapshot dispatch. When false (shipping default until
///   ODB-RAFT-11 / lot 09f config), the peer listener keeps the exact
///   pre-lot JSON `InstallSnapshot` refusal and serves no binary
///   dispatch; startup still loads any already-selected v3 snapshot.
/// - `snapshot_build_enabled`: implies `snapshots_permitted`; drives
///   local builds (`try_create_snapshot_builder(false)`), watchdog,
///   and `full_snapshot` sending. `RaftLogStorage::purge` NEVER reads
///   either predicate (§7.2, Rule S-8).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotGates {
    pub snapshots_permitted: bool,
    pub snapshot_build_enabled: bool,
}

impl SnapshotGates {
    #[allow(dead_code)]
    pub(crate) const fn disabled() -> Self {
        Self {
            snapshots_permitted: false,
            snapshot_build_enabled: false,
        }
    }

    #[allow(dead_code)]
    pub(crate) const fn install_only() -> Self {
        Self {
            snapshots_permitted: true,
            snapshot_build_enabled: false,
        }
    }

    #[allow(dead_code)]
    pub(crate) const fn enabled() -> Self {
        Self {
            snapshots_permitted: true,
            snapshot_build_enabled: true,
        }
    }

    /// Build-time default until lot 09f threads `SnapshotConfig` from
    /// `NodeConfig` + `validate_snapshot_gates()` (design §10.1):
    /// - Shipping builds stay `disabled()` (no binary dispatch, verbatim
    ///   pre-lot JSON refusal).
    /// - Fixture/test builds rest in `install_only()` (permitted, builds
    ///   off) rather than enabling build-and-send without opt-in; suites
    ///   that need local builds opt into `SnapshotGates::enabled()`
    ///   explicitly.
    const fn default_for_build() -> Self {
        #[cfg(any(test, feature = "test-forward-auth"))]
        {
            Self::install_only()
        }
        #[cfg(not(any(test, feature = "test-forward-auth")))]
        {
            Self::disabled()
        }
    }
}

/// Validated snapshot runtime configuration threaded from `NodeConfig`
/// into consensus (design §10.1, lot 09f-1). Consensus never reads the
/// process environment directly.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotConfig {
    pub snapshots_permitted: bool,
    /// D-9 operator arm (`OPENDB_RAFT_SNAPSHOTS=on` on top of
    /// `snapshots_permitted`). In 09f-1 this arms capability finalization
    /// and latching while `SnapshotPolicy` stays `Never`, the byte
    /// threshold stays `0`, and ordinary builds/sends stay inactive until
    /// 09f-2 (ODB-RAFT-17 R-3).
    pub build_configured: bool,
    pub log_threshold: u64,
    pub byte_threshold: u64,
    pub chunk_bytes: usize,
    pub max_bytes: u64,
    pub keep_logs: u64,
    pub transfer_timeout_secs: u64,
    pub min_free_bytes: u64,
    pub binary_version: String,
}

impl SnapshotConfig {
    /// Library/test default used by the three-argument
    /// `RootRange::new_raft_backed` constructor (design §10.1): uses the
    /// §10.1 knob defaults, crate version, and
    /// `SnapshotGates::default_for_build()` (`disabled()` in shipping builds,
    /// `install_only()` in test / `test-forward-auth` fixture builds).
    pub fn default_for_build() -> Self {
        let gates = SnapshotGates::default_for_build();
        Self {
            snapshots_permitted: gates.snapshots_permitted,
            build_configured: gates.snapshots_permitted && gates.snapshot_build_enabled,
            log_threshold: DEFAULT_SNAPSHOT_LOG_THRESHOLD,
            byte_threshold: DEFAULT_SNAPSHOT_BYTE_THRESHOLD,
            chunk_bytes: DEFAULT_SNAPSHOT_CHUNK_BYTES,
            max_bytes: DEFAULT_SNAPSHOT_MAX_BYTES,
            keep_logs: DEFAULT_SNAPSHOT_KEEP_LOGS,
            transfer_timeout_secs: DEFAULT_SNAPSHOT_TRANSFER_TIMEOUT_SECS,
            min_free_bytes: DEFAULT_SNAPSHOT_MIN_FREE_BYTES,
            binary_version: env!("CARGO_PKG_VERSION").to_owned(),
        }
    }

    pub fn validate(&self) -> OpenDbResult<()> {
        if self.build_configured && !self.snapshots_permitted {
            return Err(OpenDbError::InvalidInput(
                "snapshot build arm requires snapshots_permitted to be enabled".to_owned(),
            ));
        }
        if self.log_threshold == 0 {
            return Err(OpenDbError::InvalidInput(
                "OPENDB_RAFT_SNAPSHOT_LOG_THRESHOLD must be >= 1".to_owned(),
            ));
        }
        if self.chunk_bytes == 0 || self.chunk_bytes > MAX_SNAPSHOT_CHUNK_BYTES {
            return Err(OpenDbError::InvalidInput(format!(
                "OPENDB_RAFT_SNAPSHOT_CHUNK_BYTES must be between 1 and {MAX_SNAPSHOT_CHUNK_BYTES}, got {}",
                self.chunk_bytes
            )));
        }
        if self.transfer_timeout_secs == 0 {
            return Err(OpenDbError::InvalidInput(
                "OPENDB_RAFT_SNAPSHOT_TRANSFER_TIMEOUT_SECS must be >= 1".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Monotonic clock abstraction for the D-9 capability prober (design §12
/// 09f-1: injectable monotonic clock for expiry, retry and re-addition tests
/// without wall-clock sleeps).
trait ProberClock: Send + Sync + Debug {
    fn now(&self) -> std::time::Duration;
}

#[derive(Debug)]
struct SystemMonotonicClock {
    origin: std::time::Instant,
}

impl SystemMonotonicClock {
    fn new() -> Self {
        Self {
            origin: std::time::Instant::now(),
        }
    }
}

impl ProberClock for SystemMonotonicClock {
    fn now(&self) -> std::time::Duration {
        self.origin.elapsed()
    }
}

#[cfg(test)]
#[allow(dead_code)]
#[derive(Clone, Debug)]
struct ManualProberClock {
    now_ms: Arc<AtomicU64>,
}

#[cfg(test)]
#[allow(dead_code)]
impl ManualProberClock {
    fn new(initial_ms: u64) -> Self {
        Self {
            now_ms: Arc::new(AtomicU64::new(initial_ms)),
        }
    }

    fn advance(&self, delta: std::time::Duration) {
        let ms = u64::try_from(delta.as_millis()).unwrap_or(u64::MAX);
        self.now_ms.fetch_add(ms, Ordering::SeqCst);
    }
}

#[cfg(test)]
impl ProberClock for ManualProberClock {
    fn now(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.now_ms.load(Ordering::SeqCst))
    }
}

/// Timing parameters for the D-9 capability prober (design §§9.2, 12).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SnapshotProberConfig {
    probe_interval: std::time::Duration,
    confirmed_probe_interval: std::time::Duration,
    freshness_window: std::time::Duration,
    probe_timeout: std::time::Duration,
    unknown_backoff_base: std::time::Duration,
    unknown_backoff_max: std::time::Duration,
}

impl Default for SnapshotProberConfig {
    fn default() -> Self {
        let freshness_window = std::time::Duration::from_secs(30);
        Self {
            probe_interval: std::time::Duration::from_millis(250),
            confirmed_probe_interval: freshness_window / 4,
            freshness_window,
            probe_timeout: std::time::Duration::from_secs(2),
            unknown_backoff_base: std::time::Duration::from_millis(250),
            unknown_backoff_max: std::time::Duration::from_secs(5),
        }
    }
}

impl SnapshotProberConfig {
    fn effective_confirmed_interval(&self) -> std::time::Duration {
        let quarter_fresh = self.freshness_window / 4;
        let target = if quarter_fresh.is_zero() {
            self.confirmed_probe_interval
        } else {
            self.confirmed_probe_interval.min(quarter_fresh)
        };
        let floor = self
            .probe_interval
            .min(quarter_fresh.max(std::time::Duration::from_millis(1)));
        target.max(floor)
    }

    fn backoff_for_streak(&self, streak: u32) -> std::time::Duration {
        let shift = streak.saturating_sub(1).min(10);
        self.unknown_backoff_base
            .saturating_mul(1_u32 << shift)
            .min(self.unknown_backoff_max)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PeerLastReply {
    receive_version: u16,
    binary_version: String,
    observed_at: std::time::Duration,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PeerMembershipReply {
    membership_log_id: RootRangeLogId,
    receive_version: u16,
    observed_at: std::time::Duration,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct PeerProbeRecord {
    last_reply: Option<PeerLastReply>,
    current_membership_reply: Option<PeerMembershipReply>,
    consecutive_unknowns: u32,
    consecutive_zeros: u32,
    next_probe_at: std::time::Duration,
}

/// Structured §10.3 `snapshotCluster.peers[]` entry exposed for status
/// One peer entry in the §10.3 `snapshotCluster.peers` list: the last
/// observed capability reply versions and age, plus the derived state
/// (`confirmed` / `not-capable` / `unknown` / `incapable-flagged`).
/// `receive_version`, `binary_version` and `observed_age_ms` are `None`
/// only when this process has never received a valid reply from the peer.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotClusterPeerStatus {
    pub node_id: OpenDbRaftNodeId,
    pub receive_version: Option<u16>,
    pub binary_version: Option<String>,
    pub state: &'static str,
    pub observed_age_ms: Option<u64>,
}

/// Structured §10.3 `snapshotCluster` view: the D-9 finalization and
/// §10.1 build-admission state for `/status` and test accessors.
/// `build_inactive_reason` is `null` when active; otherwise the first
/// applicable reason in §10.3 order. `latch_error` holds the latest
/// latch write error string until the next durable rewrite, independently
/// of `snapshot.lastError`.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotClusterStatus {
    pub receive_version: u16,
    pub binary_version: String,
    pub finalized: bool,
    pub confirmed_voters: Vec<OpenDbRaftNodeId>,
    #[serde(skip_serializing)]
    pub build_eligible: bool,
    pub build_active: bool,
    pub build_inactive_reason: Option<&'static str>,
    pub latch_error: Option<String>,
    pub peers: Vec<SnapshotClusterPeerStatus>,
}

/// Active per-peer snapshot transfer progress (design §10.3 `/status`
/// `snapshot.sendingTo` / `snapshot.receivingFrom`).
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotTransferProgress {
    pub peer_id: OpenDbRaftNodeId,
    pub bytes_done: u64,
    pub bytes_total: u64,
}

/// §10.3 `/status` `snapshot` block (09f-2): the local build, rotation
/// and transfer state for one node. Emitted beside the separate
/// `snapshotCluster` block (`SnapshotClusterStatus`). `last_log_id` and
/// `purged_log_id` are formatted `"<term>:<node>:<index>"` strings;
/// `bytes` is the selected generation file size.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotStatus {
    pub last_log_id: Option<String>,
    pub generation_index: Option<u64>,
    pub bytes: u64,
    pub built_duration_ms: Option<u64>,
    pub last_error: Option<String>,
    pub build_failures: u64,
    pub purged_log_id: Option<String>,
    pub retained_log_entries: u64,
    pub wal_suffix_bytes: u64,
    pub rotation_failures: u64,
    pub rotation_last_error: Option<String>,
    pub transfer_bytes_sent: u64,
    pub transfer_bytes_received: u64,
    pub sending_to: Vec<SnapshotTransferProgress>,
    pub receiving_from: Option<SnapshotTransferProgress>,
}

fn format_snapshot_log_id(id: RootRangeLogId) -> String {
    format!(
        "{}:{}:{}",
        id.leader_id.term, id.leader_id.node_id, id.index
    )
}

#[derive(Clone, Debug, Default)]
struct ActiveTransferTelemetry {
    sending_to: BTreeMap<OpenDbRaftNodeId, (u64, u64)>,
    receiving_from: Option<SnapshotTransferProgress>,
}

struct OutgoingTransferGuard {
    policy: Arc<SnapshotRuntimePolicy>,
    peer_id: OpenDbRaftNodeId,
    generation_index: u64,
    last_log_id: String,
    bytes_done: u64,
    bytes_total: u64,
    started: Instant,
    finished: bool,
}

impl OutgoingTransferGuard {
    fn start(
        policy: Arc<SnapshotRuntimePolicy>,
        peer_id: OpenDbRaftNodeId,
        last_log_id: RootRangeLogId,
        bytes_total: u64,
        transfer_id: &str,
    ) -> Self {
        let formatted_id = format_snapshot_log_id(last_log_id);
        {
            let mut active = policy.lock_active_transfers();
            active.sending_to.insert(peer_id, (0, bytes_total));
        }
        tracing::info!(
            peer_id,
            generation_index = last_log_id.index,
            last_log_id = %formatted_id,
            bytes_total,
            transfer_id,
            "raft.snapshot transfer send start"
        );
        Self {
            policy,
            peer_id,
            generation_index: last_log_id.index,
            last_log_id: formatted_id,
            bytes_done: 0,
            bytes_total,
            started: Instant::now(),
            finished: false,
        }
    }

    fn update(&mut self, bytes_done: u64) {
        self.bytes_done = bytes_done;
        let mut active = self.policy.lock_active_transfers();
        active
            .sending_to
            .insert(self.peer_id, (bytes_done, self.bytes_total));
    }

    fn finish(mut self, bytes_sent: u64) {
        self.bytes_done = bytes_sent;
        self.finished = true;
        tracing::info!(
            peer_id = self.peer_id,
            generation_index = self.generation_index,
            last_log_id = %self.last_log_id,
            bytes_sent,
            bytes_total = self.bytes_total,
            elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "raft.snapshot transfer send done"
        );
    }
}

impl Drop for OutgoingTransferGuard {
    fn drop(&mut self) {
        {
            let mut active = self.policy.lock_active_transfers();
            active.sending_to.remove(&self.peer_id);
        }
        if !self.finished {
            tracing::warn!(
                peer_id = self.peer_id,
                generation_index = self.generation_index,
                last_log_id = %self.last_log_id,
                bytes_sent = self.bytes_done,
                bytes_total = self.bytes_total,
                elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "raft.snapshot transfer send aborted"
            );
        }
    }
}

struct IncomingTransferGuard {
    policy: Arc<SnapshotRuntimePolicy>,
    peer_id: OpenDbRaftNodeId,
    generation_index: u64,
    last_log_id: String,
    bytes_done: u64,
    bytes_total: u64,
    started: Instant,
    finished: bool,
}

impl IncomingTransferGuard {
    fn start(
        policy: Arc<SnapshotRuntimePolicy>,
        peer_id: OpenDbRaftNodeId,
        last_log_id: RootRangeLogId,
        bytes_total: u64,
        transfer_id: &str,
    ) -> Self {
        let formatted_id = format_snapshot_log_id(last_log_id);
        {
            let mut active = policy.lock_active_transfers();
            active.receiving_from = Some(SnapshotTransferProgress {
                peer_id,
                bytes_done: 0,
                bytes_total,
            });
        }
        tracing::info!(
            peer_id,
            generation_index = last_log_id.index,
            last_log_id = %formatted_id,
            bytes_total,
            transfer_id,
            "raft.snapshot transfer receive start"
        );
        Self {
            policy,
            peer_id,
            generation_index: last_log_id.index,
            last_log_id: formatted_id,
            bytes_done: 0,
            bytes_total,
            started: Instant::now(),
            finished: false,
        }
    }

    fn update(&mut self, bytes_done: u64) {
        self.bytes_done = bytes_done;
        let mut active = self.policy.lock_active_transfers();
        active.receiving_from = Some(SnapshotTransferProgress {
            peer_id: self.peer_id,
            bytes_done,
            bytes_total: self.bytes_total,
        });
    }

    fn finish(mut self, bytes_received: u64) {
        self.bytes_done = bytes_received;
        self.finished = true;
        tracing::info!(
            peer_id = self.peer_id,
            generation_index = self.generation_index,
            last_log_id = %self.last_log_id,
            bytes_received,
            bytes_total = self.bytes_total,
            elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "raft.snapshot transfer receive done"
        );
    }
}

impl Drop for IncomingTransferGuard {
    fn drop(&mut self) {
        {
            let mut active = self.policy.lock_active_transfers();
            active.receiving_from = None;
        }
        if !self.finished {
            tracing::warn!(
                peer_id = self.peer_id,
                generation_index = self.generation_index,
                last_log_id = %self.last_log_id,
                bytes_received = self.bytes_done,
                bytes_total = self.bytes_total,
                elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "raft.snapshot transfer receive aborted"
            );
        }
    }
}

#[derive(Clone, Debug, Default)]
struct SnapshotClusterPolicyState {
    latch: Option<SnapshotClusterVersionLatch>,
    applied_membership_id: Option<RootRangeLogId>,
    effective_membership_log_id: Option<RootRangeLogId>,
    effective_voters: BTreeSet<OpenDbRaftNodeId>,
    prev_observed_membership: Option<(RootRangeLogId, BTreeSet<OpenDbRaftNodeId>)>,
    update_pending: bool,
    pending_revocations: BTreeSet<OpenDbRaftNodeId>,
    latch_error: Option<String>,
    /// Consecutive latch write failures since the last durable rewrite
    /// (ODB-RAFT-18, 09f-1 r2 review P2-N1): drives the exponential backoff
    /// on a persistent latch write fault so a doomed disk does not spin
    /// write/fsync/failure attempts at the probe interval.
    consecutive_latch_failures: u32,
    d3_incapable_voters: BTreeSet<OpenDbRaftNodeId>,
    peer_probes: BTreeMap<OpenDbRaftNodeId, PeerProbeRecord>,
    build_eligible: bool,
}

impl SnapshotClusterPolicyState {
    fn snapshot_finalized(&self) -> bool {
        let Some(latch) = &self.latch else {
            return false;
        };
        if !latch.finalized || self.effective_voters.is_empty() || self.update_pending {
            return false;
        }
        if Some(latch.membership_log_id) != self.effective_membership_log_id {
            return false;
        }
        self.effective_voters
            .iter()
            .all(|v| latch.confirmed_voters.contains(v) && !latch.revoked_voters.contains(v))
    }

    fn snapshot_build_suppressed(&self) -> bool {
        self.effective_voters
            .iter()
            .any(|v| self.d3_incapable_voters.contains(v))
    }

    fn recompute_build_eligible(&mut self, permitted: bool, build_configured: bool) {
        let previous = self.build_eligible;
        self.build_eligible = permitted
            && build_configured
            && self.snapshot_finalized()
            && self.latch_error.is_none()
            && !self.snapshot_build_suppressed();
        // §10.3 tracing (09f-2): structured events on the
        // finalize/suppress/resume transitions of the §10.1 predicate,
        // the field-diagnosis surface for "why did builds stop/start".
        if self.build_eligible != previous {
            if self.build_eligible {
                tracing::info!(
                    confirmed_voters = ?self.latch.as_ref().map(|l| l.confirmed_voters.clone()),
                    "raft.snapshot cluster build eligible (finalize/resume)"
                );
            } else {
                tracing::info!(
                    reason = ?self.build_inactive_reason(permitted, build_configured, self.applied_membership_id),
                    latch_error = ?self.latch_error,
                    "raft.snapshot cluster build ineligible (suppress/pause)"
                );
            }
        }
    }

    fn prune_removed_peer_probes(&mut self) {
        if self.effective_voters.is_empty() {
            return;
        }
        self.peer_probes.retain(|id, _| {
            self.effective_voters.contains(id)
                || self
                    .latch
                    .as_ref()
                    .is_some_and(|l| l.confirmed_voters.contains(id))
        });
    }

    fn effective_snapshot_build_enabled(
        &self,
        permitted: bool,
        build_configured: bool,
        applied_membership_id: Option<RootRangeLogId>,
    ) -> bool {
        let eligible = permitted
            && build_configured
            && self.snapshot_finalized()
            && self.latch_error.is_none()
            && !self.snapshot_build_suppressed();
        eligible
            && self
                .latch
                .as_ref()
                .is_some_and(|l| Some(l.membership_log_id) == applied_membership_id)
    }

    fn build_inactive_reason(
        &self,
        permitted: bool,
        build_configured: bool,
        applied_membership_id: Option<RootRangeLogId>,
    ) -> Option<&'static str> {
        if !permitted {
            return Some("gate-not-permitted");
        }
        if !build_configured {
            return Some("build-switch-off");
        }
        let Some(latch) = &self.latch else {
            return Some("awaiting-voter-confirmation");
        };
        if !self.snapshot_finalized()
            || self.latch_error.is_some()
            || Some(latch.membership_log_id) != applied_membership_id
        {
            return Some("membership-unconfirmed");
        }
        if self.snapshot_build_suppressed() {
            return Some("incapable-voter-detected");
        }
        None
    }
}

/// Shared runtime snapshot policy threaded into the harness, store,
/// and TCP network client so gate flips and transfer knobs stay
/// consistent across sender, receiver, and state machine.
#[derive(Debug)]
struct SnapshotRuntimePolicy {
    snapshots_permitted: AtomicBool,
    /// D-9 operator arm (`OPENDB_RAFT_SNAPSHOTS=on` with permission).
    build_configured: AtomicBool,
    /// Test/fixture-only legacy build override (09f-2): set by
    /// `set_gates()`/`new()` when tests enable builds directly, bypassing
    /// the prober finalization flow. `snapshot_build_enabled()` returns
    /// `override || <§10.1 effective predicate>`. Production never calls
    /// `set_gates()` (test/fixture-gated), so the override stays `false`
    /// and the full predicate governs Case 3, `full_snapshot` and
    /// `has_watchdog_pending()` there. Existing pre-09f-2 tests that arm
    /// builds through `SnapshotGates::enabled()` keep working because the
    /// prober's `observe_effective_membership` would otherwise invalidate
    /// the synthetic test-finalized latch against the real membership.
    #[cfg(any(test, feature = "test-forward-auth"))]
    fixture_build_override: AtomicBool,
    /// One-shot fixture build override granted by `trigger_snapshot_fixture()`
    /// so a single manual build can run without mutating the persistent
    /// `SnapshotGates`; consumed atomically on `try_create_snapshot_builder(false)`
    /// Case-3 preflight and cleared by any explicit `set_gates()` call.
    #[cfg(any(test, feature = "test-forward-auth"))]
    fixture_one_shot_build_permit: AtomicBool,
    chunk_bytes: AtomicUsize,
    max_bytes: AtomicU64,
    transfer_timeout_ms: AtomicU64,
    log_threshold: AtomicU64,
    byte_threshold: AtomicU64,
    min_free_bytes: AtomicU64,
    binary_version: String,
    durable_latch_finalized: AtomicBool,
    /// One short synchronous lock serializing D-9 predicate reads,
    /// latch publication, `applied_membership_id` mirroring, and
    /// immediate D-3 / revocation invalidation (design §10.1).
    /// Lock ordering: ALWAYS acquire `store.state.0` before this lock;
    /// NEVER hold this lock across `.await`, network probes, or latch I/O.
    cluster: std::sync::Mutex<SnapshotClusterPolicyState>,
    transfer_bytes_sent: AtomicU64,
    transfer_bytes_received: AtomicU64,
    active_transfers: std::sync::Mutex<ActiveTransferTelemetry>,
}

impl SnapshotRuntimePolicy {
    #[cfg(test)]
    fn new(gates: SnapshotGates) -> Self {
        let build = gates.snapshots_permitted && gates.snapshot_build_enabled;
        let policy = Self {
            snapshots_permitted: AtomicBool::new(gates.snapshots_permitted),
            build_configured: AtomicBool::new(build),
            #[cfg(any(test, feature = "test-forward-auth"))]
            fixture_build_override: AtomicBool::new(build),
            #[cfg(any(test, feature = "test-forward-auth"))]
            fixture_one_shot_build_permit: AtomicBool::new(false),
            chunk_bytes: AtomicUsize::new(DEFAULT_SNAPSHOT_CHUNK_BYTES),
            max_bytes: AtomicU64::new(DEFAULT_SNAPSHOT_MAX_BYTES),
            transfer_timeout_ms: AtomicU64::new(DEFAULT_SNAPSHOT_TRANSFER_TIMEOUT_MS),
            log_threshold: AtomicU64::new(DEFAULT_SNAPSHOT_LOG_THRESHOLD),
            byte_threshold: AtomicU64::new(DEFAULT_SNAPSHOT_BYTE_THRESHOLD),
            min_free_bytes: AtomicU64::new(DEFAULT_SNAPSHOT_MIN_FREE_BYTES),
            binary_version: env!("CARGO_PKG_VERSION").to_owned(),
            durable_latch_finalized: AtomicBool::new(build),
            cluster: std::sync::Mutex::new(SnapshotClusterPolicyState::default()),
            transfer_bytes_sent: AtomicU64::new(0),
            transfer_bytes_received: AtomicU64::new(0),
            active_transfers: std::sync::Mutex::new(ActiveTransferTelemetry::default()),
        };
        if build {
            let mut st = policy.lock_cluster();
            policy.set_test_finalized_cluster_state(&mut st);
            st.recompute_build_eligible(gates.snapshots_permitted, build);
        }
        policy
    }

    fn from_config(config: &SnapshotConfig) -> Self {
        Self {
            snapshots_permitted: AtomicBool::new(config.snapshots_permitted),
            build_configured: AtomicBool::new(
                config.snapshots_permitted && config.build_configured,
            ),
            #[cfg(any(test, feature = "test-forward-auth"))]
            fixture_build_override: AtomicBool::new(false),
            #[cfg(any(test, feature = "test-forward-auth"))]
            fixture_one_shot_build_permit: AtomicBool::new(false),
            chunk_bytes: AtomicUsize::new(
                config.chunk_bytes.clamp(1, MAX_BINARY_SNAPSHOT_CHUNK_LEN),
            ),
            max_bytes: AtomicU64::new(config.max_bytes),
            transfer_timeout_ms: AtomicU64::new(
                config.transfer_timeout_secs.saturating_mul(1_000).max(1),
            ),
            log_threshold: AtomicU64::new(config.log_threshold),
            byte_threshold: AtomicU64::new(config.byte_threshold),
            min_free_bytes: AtomicU64::new(config.min_free_bytes),
            binary_version: config.binary_version.clone(),
            durable_latch_finalized: AtomicBool::new(false),
            cluster: std::sync::Mutex::new(SnapshotClusterPolicyState::default()),
            transfer_bytes_sent: AtomicU64::new(0),
            transfer_bytes_received: AtomicU64::new(0),
            active_transfers: std::sync::Mutex::new(ActiveTransferTelemetry::default()),
        }
    }

    fn lock_cluster(&self) -> std::sync::MutexGuard<'_, SnapshotClusterPolicyState> {
        match self.cluster.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn lock_active_transfers(&self) -> std::sync::MutexGuard<'_, ActiveTransferTelemetry> {
        match self.active_transfers.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn active_transfer_snapshot(
        &self,
    ) -> (
        Vec<SnapshotTransferProgress>,
        Option<SnapshotTransferProgress>,
    ) {
        let active = self.lock_active_transfers();
        let sending_to = active
            .sending_to
            .iter()
            .map(
                |(&peer_id, &(bytes_done, bytes_total))| SnapshotTransferProgress {
                    peer_id,
                    bytes_done,
                    bytes_total,
                },
            )
            .collect();
        (sending_to, active.receiving_from.clone())
    }

    fn initialize_from_startup(
        &self,
        loaded_latch: Option<SnapshotClusterVersionLatch>,
        applied_membership_id: Option<RootRangeLogId>,
    ) {
        let permitted = self.snapshots_permitted();
        let configured = self.snapshot_build_configured();
        let finalized = loaded_latch.as_ref().is_some_and(|l| l.finalized);
        self.durable_latch_finalized
            .store(finalized, Ordering::SeqCst);
        let mut st = self.lock_cluster();
        st.latch = loaded_latch;
        st.applied_membership_id = applied_membership_id;
        st.recompute_build_eligible(permitted, configured);
    }

    fn set_applied_membership_id(&self, applied_membership_id: Option<RootRangeLogId>) {
        let mut st = self.lock_cluster();
        st.applied_membership_id = applied_membership_id;
    }

    fn local_capability_response(&self) -> SnapshotCapabilityResponse {
        SnapshotCapabilityResponse {
            snapshot_receive_version: if self.snapshots_permitted() {
                SNAPSHOT_CAPABILITY_RECEIVE_VERSION
            } else {
                0
            },
            binary_version: self.binary_version.clone(),
            finalized: self.durable_latch_finalized.load(Ordering::SeqCst),
            build_active: self.snapshot_build_enabled(),
        }
    }

    fn snapshots_permitted(&self) -> bool {
        self.snapshots_permitted.load(Ordering::SeqCst)
    }

    fn snapshot_build_configured(&self) -> bool {
        self.snapshots_permitted() && self.build_configured.load(Ordering::SeqCst)
    }

    fn snapshot_build_enabled(&self) -> bool {
        // 09f-2 (spec §10.1): the final AND. The full effective predicate
        // — configured && finalized && !suppressed && latchError none
        // (build_eligible) AND the latch membership log ID matching the
        // applied membership ID. Lock ordering: callers hold the store
        // mutex first (Case 3, has_watchdog_pending) or no lock at all
        // (full_snapshot, local_capability_response); this lock is never
        // held across .await, so the short std::sync::Mutex read is safe.
        //
        // Test/fixture builds may set `fixture_build_override` through
        // `set_gates()`/`new()` to arm builds directly without the prober
        // finalization flow (pre-09f-2 test pattern); production never
        // sets it, so the §10.1 predicate governs there.
        let permitted = self.snapshots_permitted();
        if !permitted {
            return false;
        }
        #[cfg(any(test, feature = "test-forward-auth"))]
        if self.fixture_build_override.load(Ordering::SeqCst) {
            return true;
        }
        let configured = self.snapshot_build_configured();
        let st = self.lock_cluster();
        st.effective_snapshot_build_enabled(permitted, configured, st.applied_membership_id)
    }

    /// Case 3 direct membership check (design §§6.3, 10.1): compares the
    /// latch membership log ID directly against `*state.last_membership.log_id()`
    /// read under the store mutex rather than the mirrored field.
    fn snapshot_build_enabled_for_applied_membership(
        &self,
        applied_membership_id: Option<RootRangeLogId>,
    ) -> bool {
        let permitted = self.snapshots_permitted();
        if !permitted {
            return false;
        }
        #[cfg(any(test, feature = "test-forward-auth"))]
        if self.fixture_build_override.load(Ordering::SeqCst) {
            return true;
        }
        let configured = self.snapshot_build_configured();
        let st = self.lock_cluster();
        st.effective_snapshot_build_enabled(permitted, configured, applied_membership_id)
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    #[allow(dead_code)]
    fn build_eligible(&self) -> bool {
        self.lock_cluster().build_eligible
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    #[allow(dead_code)]
    fn latch_error(&self) -> Option<String> {
        self.lock_cluster().latch_error.clone()
    }

    #[cfg(test)]
    #[allow(dead_code)]
    fn effective_snapshot_build_enabled(&self) -> bool {
        let permitted = self.snapshots_permitted();
        let configured = self.snapshot_build_configured();
        let st = self.lock_cluster();
        st.effective_snapshot_build_enabled(permitted, configured, st.applied_membership_id)
    }

    #[cfg(test)]
    #[allow(dead_code)]
    fn durable_latch(&self) -> Option<SnapshotClusterVersionLatch> {
        self.lock_cluster().latch.clone()
    }

    /// Classify a peer JSON RPC response for D-3 suppression (design §9.2,
    /// DEV-4): marks `peer_id` snapshot-incapable for the process lifetime
    /// ONLY on the receiver's explicit JSON `InstallSnapshot` `Fatal` refusal
    /// carrying `"disabled in milestone 1"`. EOF, connection errors, probe
    /// non-responses, explicit capability `0`, and the sender's local
    /// `StreamingError::Unreachable` MUST NEVER set this flag.
    fn record_peer_install_snapshot_response(
        &self,
        peer_id: OpenDbRaftNodeId,
        response: &RootRangeRaftRpcResponse,
    ) -> bool {
        if let RootRangeRaftRpcResponse::InstallSnapshot(Err(RaftError::Fatal(fatal))) = response
            && fatal.to_string().contains("disabled in milestone 1")
        {
            self.mark_peer_incapable_d3(peer_id);
            return true;
        }
        false
    }

    fn mark_peer_incapable_d3(&self, peer_id: OpenDbRaftNodeId) {
        let permitted = self.snapshots_permitted();
        let configured = self.snapshot_build_configured();
        let mut st = self.lock_cluster();
        st.d3_incapable_voters.insert(peer_id);
        st.recompute_build_eligible(permitted, configured);
    }

    /// §10.3 `snapshotCluster` status view. `now` and `freshness_window`
    /// come from the prober clock so tests can inject a manual clock;
    /// production callers pass the system monotonic clock and the
    /// configured freshness window.
    fn snapshot_cluster_status(
        &self,
        self_id: OpenDbRaftNodeId,
        now: std::time::Duration,
        freshness_window: std::time::Duration,
    ) -> SnapshotClusterStatus {
        let permitted = self.snapshots_permitted();
        let configured = self.snapshot_build_configured();
        let st = self.lock_cluster();
        let finalized = st.latch.as_ref().is_some_and(|l| l.finalized);
        let confirmed_voters = match &st.latch {
            Some(latch)
                if !st.effective_voters.is_empty()
                    && Some(latch.membership_log_id) == st.effective_membership_log_id =>
            {
                st.effective_voters
                    .iter()
                    .copied()
                    .filter(|v| {
                        latch.confirmed_voters.contains(v)
                            && !latch.revoked_voters.contains(v)
                            && !st.pending_revocations.contains(v)
                    })
                    .collect()
            }
            _ => Vec::new(),
        };
        let peers = st
            .effective_voters
            .iter()
            .copied()
            .filter(|v| *v != self_id)
            .map(|node_id| {
                let rec = st.peer_probes.get(&node_id);
                let (receive_version, binary_version, observed_age_ms) =
                    match rec.and_then(|r| r.last_reply.as_ref()) {
                        Some(reply) => (
                            Some(reply.receive_version),
                            Some(reply.binary_version.clone()),
                            Some(
                                u64::try_from(now.saturating_sub(reply.observed_at).as_millis())
                                    .unwrap_or(u64::MAX),
                            ),
                        ),
                        None => (None, None, None),
                    };
                let state = if st.d3_incapable_voters.contains(&node_id) {
                    "incapable-flagged"
                } else if let Some(cur_id) = st.effective_membership_log_id
                    && let Some(reply) = rec.and_then(|r| r.current_membership_reply.as_ref())
                    && reply.membership_log_id == cur_id
                    && now.saturating_sub(reply.observed_at) < freshness_window
                {
                    if reply.receive_version == SNAPSHOT_CAPABILITY_RECEIVE_VERSION {
                        "confirmed"
                    } else if reply.receive_version == 0 {
                        "not-capable"
                    } else {
                        "unknown"
                    }
                } else {
                    "unknown"
                };
                SnapshotClusterPeerStatus {
                    node_id,
                    receive_version,
                    binary_version,
                    state,
                    observed_age_ms,
                }
            })
            .collect();
        SnapshotClusterStatus {
            receive_version: if permitted {
                SNAPSHOT_CAPABILITY_RECEIVE_VERSION
            } else {
                0
            },
            binary_version: self.binary_version.clone(),
            finalized,
            confirmed_voters,
            build_eligible: st.build_eligible,
            build_active: st.effective_snapshot_build_enabled(
                permitted,
                configured,
                st.applied_membership_id,
            ),
            build_inactive_reason: st.build_inactive_reason(
                permitted,
                configured,
                st.applied_membership_id,
            ),
            latch_error: st.latch_error.clone(),
            peers,
        }
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    fn gates(&self) -> SnapshotGates {
        let snapshots_permitted = self.snapshots_permitted();
        SnapshotGates {
            snapshots_permitted,
            snapshot_build_enabled: self.snapshot_build_enabled(),
        }
    }

    /// 09f-2 test helper: when `set_gates()`/`new()` enable builds directly
    /// (the pre-09f-2 test pattern), set up a minimal self-finalized cluster
    /// state so the §10.1 effective predicate passes — a single voter (node
    /// 0) confirmed by a finalized latch whose membership log ID matches the
    /// applied membership ID. Tests that exercise the real prober/finalization
    /// flow overwrite this state through `observe_effective_membership` and
    /// the latch commit path.
    #[cfg(any(test, feature = "test-forward-auth"))]
    fn set_test_finalized_cluster_state(&self, st: &mut SnapshotClusterPolicyState) {
        let log_id = RootRangeLogId::new(
            openraft::type_config::alias::LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 0),
            1,
        );
        st.effective_voters = BTreeSet::from([0]);
        st.effective_membership_log_id = Some(log_id);
        st.applied_membership_id = Some(log_id);
        st.latch = Some(SnapshotClusterVersionLatch {
            finalized: true,
            receive_version: SNAPSHOT_CAPABILITY_RECEIVE_VERSION,
            membership_log_id: log_id,
            confirmed_voters: BTreeSet::from([0]),
            revoked_voters: BTreeSet::new(),
        });
        st.update_pending = false;
        st.latch_error = None;
        st.d3_incapable_voters.clear();
        st.pending_revocations.clear();
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    fn set_gates(&self, gates: SnapshotGates) {
        let build = gates.snapshots_permitted && gates.snapshot_build_enabled;
        self.snapshots_permitted
            .store(gates.snapshots_permitted, Ordering::SeqCst);
        self.build_configured.store(build, Ordering::SeqCst);
        self.fixture_build_override.store(build, Ordering::SeqCst);
        self.fixture_one_shot_build_permit
            .store(false, Ordering::SeqCst);
        let mut st = self.lock_cluster();
        if build {
            self.set_test_finalized_cluster_state(&mut st);
        }
        st.recompute_build_eligible(gates.snapshots_permitted, build);
    }

    /// Update `(snapshots_permitted, build_configured)` for 09f-1 tests while
    /// keeping the 09e `snapshot_build_enabled` gate boolean `false` (R-3).
    #[cfg(any(test, feature = "test-forward-auth"))]
    #[allow(dead_code)]
    fn set_snapshot_build_configured(&self, snapshots_permitted: bool, build_configured: bool) {
        let armed = snapshots_permitted && build_configured;
        self.snapshots_permitted
            .store(snapshots_permitted, Ordering::SeqCst);
        self.build_configured.store(armed, Ordering::SeqCst);
        self.fixture_build_override.store(false, Ordering::SeqCst);
        let mut st = self.lock_cluster();
        st.recompute_build_eligible(snapshots_permitted, armed);
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    fn grant_fixture_one_shot_build_permit(&self) {
        self.fixture_one_shot_build_permit
            .store(true, Ordering::SeqCst);
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    fn clear_fixture_one_shot_build_permit(&self) {
        self.fixture_one_shot_build_permit
            .store(false, Ordering::SeqCst);
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    fn has_fixture_one_shot_build_permit(&self) -> bool {
        self.fixture_one_shot_build_permit.load(Ordering::SeqCst)
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    fn take_fixture_one_shot_build_permit(&self) -> bool {
        self.fixture_one_shot_build_permit
            .swap(false, Ordering::SeqCst)
    }

    fn chunk_bytes(&self) -> usize {
        self.chunk_bytes
            .load(Ordering::SeqCst)
            .clamp(1, MAX_BINARY_SNAPSHOT_CHUNK_LEN)
    }

    fn max_bytes(&self) -> u64 {
        self.max_bytes.load(Ordering::SeqCst)
    }

    fn transfer_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.transfer_timeout_ms.load(Ordering::SeqCst).max(1))
    }

    fn log_threshold(&self) -> u64 {
        self.log_threshold.load(Ordering::SeqCst)
    }

    fn byte_threshold(&self) -> u64 {
        self.byte_threshold.load(Ordering::SeqCst)
    }

    fn min_free_bytes(&self) -> u64 {
        self.min_free_bytes.load(Ordering::SeqCst)
    }
}

/// Single active incoming snapshot transfer held in the harness (not
/// inside the store mutex, so chunk staging never blocks apply;
/// design §8.2).
#[derive(Debug)]
struct ActiveSnapshotTransfer {
    transfer_id: String,
    vote: RootRangeVote,
    staging_path: PathBuf,
    file: Option<fs::File>,
    next_offset: u64,
    total_len: u64,
    deadline: Instant,
    installing: bool,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BinarySnapshotHeader {
    transfer_id: String,
    vote: RootRangeVote,
    meta: RootRangeSnapshotMeta,
    total_len: u64,
    file_crc32: u32,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BinarySnapshotAck {
    vote: RootRangeVote,
    /// True only on the final ack sent after `raft.install_full_snapshot`
    /// returns (design §§2.5, 8.1). Intermediate chunk acks and higher-vote
    /// refusals carry `false`.
    installed: bool,
}
/// Design §3.4: state format v2 adds `applied_wal_len` (`W`) and the
/// rejection map keyed by full log ID. Format v1 documents still load and
/// migrate at startup (R1 derives `W`, R3 persists v2). Format v3 (design
/// §7.1) adds the durable snapshot selection (`current_snapshot` plus
/// `snapshot_base`); it is written lazily, only once a snapshot is first
/// selected, so an unselected store keeps writing v2 and stays readable by
/// the pre-snapshot binary (design §9.2). The ODS1 header pin keeps using
/// `RAFT_STORE_VERSION` (2): the snapshot codec's supported store version
/// does not move with the document version.
const RAFT_STORE_VERSION: u16 = 2;
const RAFT_STORE_VERSION_V1: u16 = 1;
const RAFT_STORE_VERSION_V3: u16 = 3;
const RAFT_STORE_FILE: &str = "raft-state.json";

type LeaderCheckError = RaftError<RootRangeTypeConfig, LinearizableReadError<RootRangeTypeConfig>>;
type RootRangeEntry = EntryOf<RootRangeTypeConfig>;
pub type RootRangeLogId =
    openraft::LogId<openraft::impls::leader_id_adv::LeaderId<u64, OpenDbRaftNodeId>>;
pub(crate) type RootRangeCommittedLeaderId =
    openraft::type_config::alias::CommittedLeaderIdOf<RootRangeTypeConfig>;
type RootRangeSnapshotMeta = SnapshotMetaOf<RootRangeTypeConfig>;
type RootRangeVote = VoteOf<RootRangeTypeConfig>;

// `RootRangeTypeConfig` relies on the `declare_raft_types!` defaults, which openraft 0.10 keeps
// serialization-compatible with 0.9 for the default types: `LeaderId` is still
// `leader_id_adv::LeaderId` (same `single-term-leader`-off semantics as 0.9), and `Entry` is
// `<CommittedLeaderId, EntryPayload<D, Membership>>`. `SnapshotData` moved from the type
// config to the state machine, the builder and the network, where it is the
// `SnapshotFile` RAII wrapper (design section 5.3; openraft requires the network
// handle to equal the state-machine handle). Lot 09b builds local snapshot
// generations only, in a background task (section 6.3): nothing is selected
// durably, purged, installed or transferred, and `SnapshotPolicy` stays `Never`.
openraft::declare_raft_types!(
    pub(crate) RootRangeTypeConfig:
        D = RootRangeCommand,
        R = RootRangeResponse,
        NodeId = OpenDbRaftNodeId,
        Node = BasicNode,
        AsyncRuntime = openraft::TokioRuntime,
);

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) enum RootRangeResponse {
    Applied,
    /// Committed no-op (design §3.2): the entry applied but its group was
    /// deterministically rejected at S2; the client answer is XX000.
    Rejected(String),
    Noop,
}

/// The published applied prefix (design sections 3.4, 7.1, 7.3):
/// `records` stays the absolute applied count `A`, `wal_len` stays
/// the active-file length, and `(wal_generation, wal_len)` is the
/// watermark pair every equality-comparing consumer must use — a
/// bare length aliases across rotation. `base_log_id` /
/// `base_records` name the rotated-out `wal_base`; generation `0`
/// is the never-published invalid sentinel of a fresh store.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PublishedPrefix {
    pub last_applied: Option<RootRangeLogId>,
    pub records: u64,
    pub wal_len: u64,
    pub wal_generation: u64,
    pub base_log_id: Option<RootRangeLogId>,
    pub base_records: u64,
}

/// The selected snapshot as a WAL-load base (design section 7.3):
/// its decoded replay, its absolute applied count `A_s`, and the
/// record count already rotated out of the active WAL.
pub(crate) struct SelectedSnapshotWalBase {
    pub replay: SemanticReplay,
    pub snapshot_count: u64,
    pub wal_base_count: u64,
    pub wal_base_log_id: Option<RootRangeLogId>,
}

pub(crate) struct RaftWriteFence {
    pub leader: RootRangeCommittedLeaderId,
    pub base: RootRangeLogId,
    pub submission: Instant,
    pub outcome: Instant,
}

pub(crate) struct RootRangeRaftHarness {
    node_id: OpenDbRaftNodeId,
    raft: Raft<RootRangeTypeConfig, RootRangeRaftStateMachine>,
    members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
    store: RootRangeRaftStore,
    policy: Arc<SnapshotRuntimePolicy>,
    /// Single active incoming transfer slot (design §8.2): lives on the
    /// harness outside the store mutex so chunk staging never blocks apply.
    snapshot_receiver: Arc<tokio::sync::Mutex<Option<ActiveSnapshotTransfer>>>,
    /// Serializes peer `AppendEntries` forwarding against the snapshot
    /// receiver's `with_raft_state` + `install_full_snapshot` window so
    /// concurrent `AppendEntries` cannot advance `local_committed()`
    /// between precondition-2 validation and openraft core execution.
    append_entries_install_gate: Arc<tokio::sync::RwLock<()>>,
    /// Bounds concurrent `AppendEntries` tasks waiting on
    /// `append_entries_install_gate` while the exclusive write guard is held.
    append_entries_gate_waiters: Arc<tokio::sync::Semaphore>,
    /// Upper bound on how long one `AppendEntries` RPC waits behind
    /// `append_entries_install_gate` before dropping/erring early.
    append_entries_gate_wait_timeout_ms: Arc<AtomicU64>,
    /// Upper bound on post-acquisition pre-submit work while holding
    /// `append_entries_install_gate`.
    install_gate_hold_timeout_ms: Arc<AtomicU64>,
    /// Monotonically bumped whenever `install_full_snapshot` runs under
    /// `append_entries_install_gate`; `AppendEntries` RPCs that waited
    /// across an install close their connection instead of forwarding
    /// stale pre-install entries into `RaftCore` (leader retries cleanly
    /// without receiving a `Conflict`).
    snapshot_install_epoch: Arc<AtomicU64>,
    #[cfg(test)]
    install_pre_core_pause: Arc<tokio::sync::Mutex<()>>,
    #[cfg(test)]
    install_pre_core_entered: Arc<Notify>,
    #[cfg(test)]
    append_entries_gate_overflow_drops: Arc<AtomicU64>,
    #[cfg(test)]
    append_entries_gate_timeout_drops: Arc<AtomicU64>,
    published: watch::Receiver<PublishedPrefix>,
    /// Section 6.3 B6 completion forwarder: owned by the harness, signalled
    /// and joined by `shutdown()` so no task outlives the harness.
    snapshot_forwarder_handle: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    snapshot_forwarder_shutdown: Arc<AtomicBool>,
    snapshot_forwarder_notify: Arc<Notify>,
    /// Design §9.2 D-9 capability prober: owned by the harness, signalled
    /// and joined by `shutdown()` so no task outlives the harness.
    snapshot_prober_handle: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    snapshot_prober_shutdown: Arc<AtomicBool>,
    snapshot_prober_notify: Arc<Notify>,
    /// Prober clock and config, available in all builds for the §10.3
    /// `/status` `snapshotCluster` peer age computation (09f-2).
    prober_clock: Arc<dyn ProberClock>,
    prober_config: SnapshotProberConfig,
    #[cfg(test)]
    #[allow(dead_code)]
    snapshot_latch_write_lock: Arc<tokio::sync::Mutex<()>>,
    #[cfg(test)]
    #[allow(dead_code)]
    latch_test_crash_point: Arc<AtomicU8>,
}

impl RootRangeRaftHarness {
    #[allow(dead_code)]
    pub(crate) async fn new(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
        members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
    ) -> OpenDbResult<Self> {
        Self::new_with_snapshot_config(
            node_id,
            data_dir,
            members,
            SnapshotConfig::default_for_build(),
        )
        .await
    }

    pub(crate) async fn new_with_snapshot_config(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
        members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
        snapshot_config: SnapshotConfig,
    ) -> OpenDbResult<Self> {
        snapshot_config.validate()?;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&snapshot_config));
        Self::new_with_policy_and_config(node_id, data_dir, members, policy, &snapshot_config).await
    }

    #[cfg(test)]
    pub(crate) async fn new_with_snapshot_gates(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
        members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
        gates: SnapshotGates,
    ) -> OpenDbResult<Self> {
        let snapshot_config = SnapshotConfig::default_for_build();
        let policy = Arc::new(SnapshotRuntimePolicy::new(gates));
        Self::new_with_policy_and_config(node_id, data_dir, members, policy, &snapshot_config).await
    }

    async fn new_with_policy_and_config(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
        members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
        policy: Arc<SnapshotRuntimePolicy>,
        snapshot_config: &SnapshotConfig,
    ) -> OpenDbResult<Self> {
        Self::new_with_policy_config_and_prober(
            node_id,
            data_dir,
            members,
            policy,
            snapshot_config,
            Arc::new(SystemMonotonicClock::new()),
            SnapshotProberConfig::default(),
        )
        .await
    }

    #[cfg(test)]
    async fn new_with_snapshot_config_and_prober(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
        members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
        snapshot_config: SnapshotConfig,
        prober_clock: Arc<dyn ProberClock>,
        prober_config: SnapshotProberConfig,
    ) -> OpenDbResult<Self> {
        snapshot_config.validate()?;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&snapshot_config));
        Self::new_with_policy_config_and_prober(
            node_id,
            data_dir,
            members,
            policy,
            &snapshot_config,
            prober_clock,
            prober_config,
        )
        .await
    }

    async fn new_with_policy_config_and_prober(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
        members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
        policy: Arc<SnapshotRuntimePolicy>,
        snapshot_config: &SnapshotConfig,
        prober_clock: Arc<dyn ProberClock>,
        prober_config: SnapshotProberConfig,
    ) -> OpenDbResult<Self> {
        let data_dir = data_dir.as_ref();
        let bootstrap_replica_node_ids = members.keys().copied().collect::<Vec<_>>();
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            data_dir,
            crate::root_range::RootRangeAuthority::Standalone,
            bootstrap_replica_node_ids,
        );
        let mut store =
            RootRangeRaftStore::open_with_policy(root_range.clone(), data_dir, Arc::clone(&policy))
                .await?;
        store.builder_node_id = node_id;
        let published = store.state.0.lock().await.published.subscribe();
        let harness_store = store.clone();
        let (log_store, state_machine) = (RootRangeRaftLogStore::new(store.clone()), store);
        let config = Arc::new(root_range_raft_config(snapshot_config)?);
        let raft = Raft::new(
            node_id,
            config,
            TcpRaftNetworkFactory {
                policy: Arc::clone(&policy),
            },
            log_store,
            state_machine,
        )
        .await
        .map_err(|err| OpenDbError::Storage(format!("start root range raft: {err}")))?;

        // Section 6.3 B6: the store cannot hold the `Raft` handle (the state
        // machine type is part of it), so the harness owns one forwarder
        // task, spawned right after `Raft::new`, looping on the store
        // predicates until openraft takes a completed snapshot.
        let snapshot_forwarder_shutdown = Arc::new(AtomicBool::new(false));
        let snapshot_forwarder_notify = Arc::new(Notify::new());
        let snapshot_forwarder_handle = tokio::spawn(snapshot_forwarder_loop(
            raft.clone(),
            harness_store.clone(),
            snapshot_forwarder_shutdown.clone(),
            snapshot_forwarder_notify.clone(),
        ));

        // Design §9.2 D-9 capability prober: spawned beside the B6 forwarder,
        // unlinks any stray latch temp file once after startup validation
        // (ODB-RAFT-17 R-2), probes effective voters while permitted, and
        // reconciles the monotonic `snapshot-cluster-version.json` latch.
        let snapshot_dir = data_dir.join("root-range");
        let snapshot_prober_shutdown = Arc::new(AtomicBool::new(false));
        let snapshot_prober_notify = Arc::new(Notify::new());
        let snapshot_latch_write_lock = Arc::new(tokio::sync::Mutex::new(()));
        #[cfg(test)]
        let latch_test_crash_point = Arc::new(AtomicU8::new(LATCH_CRASH_NONE));
        let snapshot_prober_handle =
            tokio::spawn(snapshot_capability_prober_loop(SnapshotProberTaskArgs {
                self_id: node_id,
                raft: raft.clone(),
                store: harness_store.clone(),
                policy: Arc::clone(&policy),
                snapshot_dir,
                latch_write_lock: Arc::clone(&snapshot_latch_write_lock),
                clock: Arc::clone(&prober_clock),
                config: prober_config,
                shutdown_flag: Arc::clone(&snapshot_prober_shutdown),
                notify: Arc::clone(&snapshot_prober_notify),
                #[cfg(test)]
                crash_point: Arc::clone(&latch_test_crash_point),
            }));

        Ok(Self {
            node_id,
            raft,
            members,
            store: harness_store,
            policy,
            snapshot_receiver: Arc::new(tokio::sync::Mutex::new(None)),
            append_entries_install_gate: Arc::new(tokio::sync::RwLock::new(())),
            append_entries_gate_waiters: Arc::new(tokio::sync::Semaphore::new(
                MAX_APPEND_ENTRIES_INSTALL_GATE_WAITERS,
            )),
            append_entries_gate_wait_timeout_ms: Arc::new(AtomicU64::new(
                DEFAULT_APPEND_ENTRIES_GATE_WAIT_TIMEOUT_MS,
            )),
            install_gate_hold_timeout_ms: Arc::new(AtomicU64::new(
                DEFAULT_INSTALL_GATE_HOLD_TIMEOUT_MS,
            )),
            snapshot_install_epoch: Arc::new(AtomicU64::new(0)),
            #[cfg(test)]
            install_pre_core_pause: Arc::new(tokio::sync::Mutex::new(())),
            #[cfg(test)]
            install_pre_core_entered: Arc::new(Notify::new()),
            #[cfg(test)]
            append_entries_gate_overflow_drops: Arc::new(AtomicU64::new(0)),
            #[cfg(test)]
            append_entries_gate_timeout_drops: Arc::new(AtomicU64::new(0)),
            published,
            snapshot_forwarder_handle: std::sync::Mutex::new(Some(snapshot_forwarder_handle)),
            snapshot_forwarder_shutdown,
            snapshot_forwarder_notify,
            snapshot_prober_handle: std::sync::Mutex::new(Some(snapshot_prober_handle)),
            snapshot_prober_shutdown,
            snapshot_prober_notify,
            prober_clock,
            prober_config,
            #[cfg(test)]
            snapshot_latch_write_lock,
            #[cfg(test)]
            latch_test_crash_point,
        })
    }

    #[cfg(test)]
    pub(crate) async fn new_single_node(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
    ) -> OpenDbResult<Self> {
        let mut members = BTreeMap::new();
        members.insert(
            node_id,
            BasicNode::new(format!("in-process-root-range-{node_id}")),
        );

        Self::new(node_id, data_dir, members).await
    }

    pub(crate) async fn initialize_cluster(&self) -> OpenDbResult<()> {
        if self.raft.is_initialized().await.map_err(|err| {
            OpenDbError::Storage(format!("read root range raft init state: {err}"))
        })? {
            return Ok(());
        }

        self.raft
            .initialize(self.members.clone())
            .await
            .map_err(|err| OpenDbError::Storage(format!("initialize root range raft: {err}")))
    }

    #[cfg(test)]
    pub(crate) async fn initialize_single_node(&self) -> OpenDbResult<()> {
        self.initialize_cluster().await
    }

    #[cfg(test)]
    pub(crate) async fn submit(
        &self,
        command: RootRangeCommand,
    ) -> OpenDbResult<RootRangeResponse> {
        let response = self
            .raft
            .client_write(command)
            .await
            .map_err(map_client_write_error)?;
        Ok(response.data)
    }

    /// Current committed leader `(T,L)` when this node runs as leader
    /// (design §3.1 step 1); otherwise the definite `NotLeader` error.
    pub(crate) fn as_leader_id(&self) -> OpenDbResult<RootRangeCommittedLeaderId> {
        match self.raft.as_leader() {
            Ok(leader) => Ok(leader.to_committed_leader_id()),
            Err(forward) => Err(OpenDbError::NotLeader {
                leader_id: forward.leader_id,
                leader_addr: forward.leader_node.as_ref().map(|node| node.addr.clone()),
            }),
        }
    }

    pub(crate) fn published_prefix(&self) -> PublishedPrefix {
        *self.published.borrow()
    }

    pub(crate) async fn sample_store_fence(&self) -> (Option<RootRangeLogId>, PublishedPrefix) {
        let state = self.store.state.0.lock().await;
        (state.last_log_id(), self.published_prefix())
    }

    pub(crate) async fn applied_semantic_snapshot(
        &self,
    ) -> OpenDbResult<Arc<SemanticAppendSnapshot>> {
        let state = self.store.state.0.lock().await;
        let prefix = self.published_prefix();
        state
            .root_range
            .cached_applied_projection((prefix.wal_generation, prefix.wal_len))
            .await
    }

    /// The selected snapshot's replay plus the watermark bookkeeping
    /// `RootRange`'s WAL load needs (design section 7.3): decode the
    /// selected generation (header cross-checked against the
    /// selection and the configured bootstrap set, as at startup)
    /// without holding the store mutex across the decode.
    pub(crate) async fn selected_snapshot_base_replay(
        &self,
    ) -> OpenDbResult<Option<SelectedSnapshotWalBase>> {
        let (meta, base, wal_base_count, wal_base_log_id, state_path, bootstrap) = {
            let state = self.store.state.0.lock().await;
            let (Some(meta), Some(base)) = (&state.current_snapshot, &state.snapshot_base) else {
                return Ok(None);
            };
            (
                meta.clone(),
                base.clone(),
                state
                    .wal_base
                    .as_ref()
                    .map(|wal_base| wal_base.applied_normal_count)
                    .unwrap_or(0),
                state.wal_base.as_ref().map(|wal_base| wal_base.log_id),
                state.state_path.clone(),
                state.root_range.bootstrap_replica_node_ids.clone(),
            )
        };
        let snapshot_count = base.applied_normal_count;
        let decoded = tokio::task::spawn_blocking(move || {
            decode_selected_snapshot(&state_path, &meta, &base, &bootstrap)
        })
        .await
        .map_err(|error| {
            OpenDbError::Storage(format!("decode selected snapshot task: {error}"))
        })??;
        Ok(Some(SelectedSnapshotWalBase {
            replay: decoded.replay,
            snapshot_count,
            wal_base_count,
            wal_base_log_id,
        }))
    }

    pub(crate) async fn wait_for_store_change(&self) {
        let mut published = self.published.clone();
        published.borrow_and_update();
        let mut metrics = self.raft.metrics();
        use openraft::async_runtime::WatchReceiver;
        metrics.borrow_and_update();
        tokio::select! {
            _ = published.changed() => {},
            _ = metrics.changed() => {},
        }
    }

    pub(crate) async fn wait_for_applied(
        &self,
        floor: RootRangeLogId,
        deadline: Instant,
    ) -> OpenDbResult<()> {
        let mut published = self.published.clone();
        tokio::time::timeout_at(deadline, async {
            loop {
                let applied = published.borrow_and_update().last_applied;
                if floor_index_reached(applied, floor) {
                    let state = self.store.state.0.lock().await;
                    // Re-check under the lock, on the index only:
                    // publication and the log can have moved between
                    // the wait and the lock, and full-ID order must
                    // never substitute for the index (design section
                    // 8.5 — after a leader change `last_applied >=
                    // floor` can hold while the index is still short).
                    if !floor_index_reached(state.last_applied, floor) {
                        drop(state);
                        if published.changed().await.is_err() {
                            return Err(OpenDbError::Busy(
                                "Raft publication is unavailable".to_owned(),
                            ));
                        }
                        continue;
                    }
                    return check_session_floor(&state, floor).map_err(OpenDbError::Storage);
                }
                if published.changed().await.is_err() {
                    return Err(OpenDbError::Busy(
                        "Raft publication is unavailable".to_owned(),
                    ));
                }
            }
        })
        .await
        .map_err(|_| OpenDbError::Busy("local apply did not reach the session floor".to_owned()))?
    }

    /// A pending send is cancellable before enqueue. Once the send succeeds, spawn
    /// the observer before yielding again so the request can be cancelled safely.
    pub(crate) async fn submit_expect(
        &self,
        command: RootRangeCommand,
        fence: RaftWriteFence,
        reservation_timeout: std::time::Duration,
        guard: OwnedMutexGuard<()>,
        degraded: Arc<std::sync::atomic::AtomicBool>,
    ) -> OpenDbResult<(RootRangeResponse, RootRangeLogId)> {
        use openraft::raft::WriteOption;
        use std::sync::atomic::Ordering;

        let enqueue = self.raft.client_write_many(
            [command],
            WriteOption::expect_leader(fence.leader).with_last_log_id(fence.base),
        );
        tokio::pin!(enqueue);
        let expired = || OpenDbError::Busy("proposal deadline expired before enqueue".to_owned());
        let send = std::future::poll_fn(|cx| {
            if Instant::now() >= fence.submission {
                return std::task::Poll::Ready(Err(expired()));
            }
            enqueue.as_mut().poll(cx).map(|result| {
                result.map_err(|err| {
                    OpenDbError::Busy(format!("Raft queue closed before enqueue: {err}"))
                })
            })
        });
        let mut stream = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(fence.submission) => return Err(expired()),
            result = send => result?,
        };
        let expiry = Instant::now() + reservation_timeout;
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut guard = Some(guard);
            let item = tokio::select! {
                item = stream.next() => item,
                _ = tokio::time::sleep_until(expiry) => {
                    degraded.store(true, Ordering::SeqCst);
                    drop(guard.take());
                    stream.next().await
                }
            };
            let result = match item {
                Some(Ok(Ok(response))) => Ok((response.response, response.log_id)),
                Some(Ok(Err(ClientWriteError::ForwardToLeader(forward)))) => {
                    Err(OpenDbError::NotLeader {
                        leader_id: forward.leader_id,
                        leader_addr: forward.leader_node.as_ref().map(|node| node.addr.clone()),
                    })
                }
                Some(Ok(Err(ClientWriteError::PreconditionFailed(_)))) => {
                    Err(OpenDbError::Busy("stale proposal base".to_owned()))
                }
                Some(Ok(Err(error))) => Err(OpenDbError::OutcomeUnknown(error.to_string())),
                Some(Err(error)) => Err(OpenDbError::OutcomeUnknown(error.to_string())),
                None => Err(OpenDbError::OutcomeUnknown(
                    "Raft write stream ended without a definitive result".to_owned(),
                )),
            };
            degraded.store(
                matches!(result, Err(OpenDbError::OutcomeUnknown(_))),
                Ordering::SeqCst,
            );
            drop(guard);
            let _ = sender.send(result);
        });
        match tokio::time::timeout_at(fence.outcome, receiver).await {
            Ok(Ok(result)) => result,
            _ => Err(OpenDbError::OutcomeUnknown(
                "Raft write has no definitive result by the client deadline".to_owned(),
            )),
        }
    }

    pub(crate) async fn confirm_read_index(
        &self,
        expected_leader: &RootRangeCommittedLeaderId,
        base: Option<&RootRangeLogId>,
        deadline: Instant,
    ) -> OpenDbResult<()> {
        tokio::time::timeout_at(deadline, async {
            let linearizer = self
                .raft
                .get_read_linearizer(ReadPolicy::ReadIndex)
                .await
                .map_err(|err| {
                    if let Some(forward) = err.forward_to_leader() {
                        OpenDbError::NotLeader {
                            leader_id: forward.leader_id,
                            leader_addr: forward.leader_node.as_ref().map(|node| node.addr.clone()),
                        }
                    } else {
                        OpenDbError::Busy(format!("read index barrier unavailable: {err}"))
                    }
                })?;
            if &linearizer.noop_log_id().leader_id != expected_leader {
                return Err(OpenDbError::Busy(
                    "read index barrier leader mismatch".to_owned(),
                ));
            }
            if Some(linearizer.read_log_id().log_id()) != base {
                return Err(OpenDbError::Busy("stale proposal base".to_owned()));
            }
            linearizer
                .try_await_ready(&self.raft, None)
                .await
                .map_err(|err| OpenDbError::Busy(format!("read index barrier failed: {err}")))?
                .map_err(|err| OpenDbError::Busy(format!("read index barrier not ready: {err}")))?;
            Ok(())
        })
        .await
        .map_err(|_| OpenDbError::Busy("read index barrier deadline expired".to_owned()))?
    }

    pub(crate) async fn is_leader(&self, node_id: OpenDbRaftNodeId) -> bool {
        self.raft.current_leader().await == Some(node_id)
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn pause_apply(&self) -> OwnedMutexGuard<()> {
        self.store.apply_gate.clone().lock_owned().await
    }

    #[cfg(feature = "test-forward-auth")]
    pub(crate) async fn lock_store(&self) -> FixtureStoreLockGuard {
        FixtureStoreLockGuard(self.store.state.0.clone().lock_owned().await)
    }

    #[cfg(feature = "test-forward-auth")]
    pub(crate) async fn elect_fixture(&self) -> OpenDbResult<()> {
        self.raft
            .trigger()
            .elect(false)
            .await
            .map_err(|error| OpenDbError::Storage(format!("request fixture election: {error}")))
    }

    /// Manual snapshot trigger (design section 6.1 trigger 3): legal under
    /// `SnapshotPolicy::Never`, and the only way builds start in lot 09b.
    /// Submission only queues the request with RaftCore; completion is
    /// observed through the store generation registry.
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn trigger_snapshot(&self) -> OpenDbResult<()> {
        self.raft
            .trigger()
            .snapshot()
            .await
            .map_err(|error| OpenDbError::Storage(format!("request root range snapshot: {error}")))
    }

    #[cfg(test)]
    pub(crate) async fn step_down_fixture(&self) {
        self.raft.runtime_config().elect(false);
        let base = self.published_prefix().last_applied.unwrap();
        self.raft
            .append_entries(AppendEntriesRequest {
                vote: RootRangeVote::new_committed(99, 1),
                prev_log_id: Some(base),
                entries: Vec::new(),
                leader_commit: Some(base),
            })
            .await
            .expect("deliver higher-term heartbeat")
            .expect("accept higher-term heartbeat");
        self.wait_for_leader(1, std::time::Duration::from_secs(10))
            .await
            .expect("old leader steps down");
    }

    /// Multi-cycle tests need a new selection even if a redundant
    /// forwarder trigger from the last cycle is still in flight. RaftCore
    /// can silently drop a manual request while its build flag is set.
    /// Keep the single-shot fixture for tests of the forwarder itself.
    #[cfg(test)]
    pub(crate) async fn trigger_snapshot_until(&self, expected: RootRangeLogId) {
        let deadline = Instant::now() + std::time::Duration::from_secs(15);
        loop {
            self.trigger_snapshot().await.expect("trigger snapshot");
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            let state = self.store.state.0.lock().await;
            if state
                .current_snapshot
                .as_ref()
                .is_some_and(|meta| meta.last_log_id == Some(expected))
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "snapshot {expected} not selected"
            );
        }
    }

    /// Hold the single snapshot-build slot so the next builder parks
    /// before encoding, mirroring `pause_apply` for the apply lane.
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn pause_snapshot_build(&self) -> OwnedMutexGuard<()> {
        self.store
            .snapshot_build_parked
            .store(false, Ordering::SeqCst);
        self.store.snapshot_build_gate.clone().lock_owned().await
    }

    /// Cap the next background builds' staged bytes (design section 12,
    /// failure test (a)): a nonzero limit below the encoded size fails
    /// the encode mid-stream, after the staging file was created, the
    /// way `ENOSPC` would. `0` restores the unlimited production budget.
    #[cfg(any(test, feature = "test-forward-auth"))]
    /// Arm the test-only purge persist failure (design section 12
    /// lot 09d): the next P2 persist fails before its rename (mode
    /// 1) or reports a post-rename directory-sync failure (mode 2).
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) fn set_purge_test_persist_fail_mode(&self, mode: u8) {
        self.store
            .purge_test_persist_fail_mode
            .store(mode, Ordering::SeqCst);
    }

    /// Arm the test-only W4 closing-persist failure: mode 1 fails
    /// before the rename, mode 2 after it. Either side must set
    /// `apply_failed` (design section 7.3 W4).
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) fn set_rotation_test_persist_fail_mode(&self, mode: u8) {
        self.store
            .rotation_test_persist_fail_mode
            .store(mode, Ordering::SeqCst);
    }

    /// Arm the test-only W2 verify mismatch: the next rotation
    /// fails verification of its staging copy before the rename.
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) fn set_rotation_test_fail_verify(&self) {
        self.store
            .rotation_test_fail_verify
            .store(true, Ordering::SeqCst);
    }

    /// Queue a manual purge through openraft (design section 7.2):
    /// `upto` is the log index to purge through. Completion is
    /// observed through the store purge point / metrics.
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn trigger_purge_log(&self, upto: u64) -> OpenDbResult<()> {
        self.raft
            .trigger()
            .purge_log(upto)
            .await
            .map_err(|error| OpenDbError::Storage(format!("request root range purge: {error}")))
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    /// The persisted purge point, for test polling of manual purges
    /// (lot 09d): completion of a queued `purge_log` trigger is
    /// otherwise unobservable through the published prefix.
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn purged_log_id_fixture(&self) -> Option<RootRangeLogId> {
        self.store.state.0.lock().await.last_purged_log_id
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) fn set_snapshot_gates(&self, gates: SnapshotGates) {
        self.policy.set_gates(gates);
        self.snapshot_prober_notify.notify_waiters();
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    #[allow(dead_code)]
    pub(crate) fn set_snapshot_build_configured(
        &self,
        snapshots_permitted: bool,
        build_configured: bool,
    ) {
        self.policy
            .set_snapshot_build_configured(snapshots_permitted, build_configured);
        self.snapshot_prober_notify.notify_waiters();
        self.store.watchdog_notify.notify_waiters();
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    #[allow(dead_code)]
    pub(crate) fn snapshot_build_eligible(&self) -> bool {
        self.policy.build_eligible()
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    #[allow(dead_code)]
    pub(crate) fn snapshot_latch_error(&self) -> Option<String> {
        self.policy.latch_error()
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    #[allow(dead_code)]
    pub(crate) fn snapshot_cluster_status(&self) -> SnapshotClusterStatus {
        self.policy.snapshot_cluster_status(
            self.node_id,
            self.prober_clock.now(),
            self.prober_config.freshness_window,
        )
    }

    /// §10.3 `/status` snapshot blocks (09f-2): the local build/rotation
    /// state (`snapshot`) and the D-9 cluster view (`snapshotCluster`).
    /// §10.3 `/status` snapshot blocks (09f-2): returns the local
    /// build/rotation state (`snapshot`) and the D-9 cluster view
    /// (`snapshotCluster`) as a pair. Public so `opendb-node` can wire
    /// them into the HTTP `/status` response; the prober clock and
    /// freshness window come from the harness configuration.
    pub async fn snapshot_status(&self) -> (SnapshotStatus, SnapshotClusterStatus) {
        let cluster = self.policy.snapshot_cluster_status(
            self.node_id,
            self.prober_clock.now(),
            self.prober_config.freshness_window,
        );
        let state = self.store.state.0.lock().await;
        let selected = state.current_snapshot.as_ref();
        let selected_index = state.current_snapshot_index;
        let generation_bytes = selected_index
            .and_then(|index| state.snapshot_generations.get(&index))
            .map(|generation| generation.bytes)
            .unwrap_or(0);
        let selected_wal_abs = state
            .snapshot_base
            .as_ref()
            .map(|b| b.wal_abs_offset)
            .unwrap_or(0);
        let wal_unrotated = selected_wal_abs.saturating_sub(state.wal_base_abs_offset());
        let wal_suffix_bytes = state
            .applied_wal_len
            .unwrap_or(0)
            .saturating_sub(wal_unrotated);
        let retained_log_entries = state.logs.len() as u64;
        let last_log_id = selected
            .and_then(|m| m.last_log_id)
            .map(format_snapshot_log_id);
        let purged_log_id = state.last_purged_log_id.map(format_snapshot_log_id);
        let built_duration_ms = state.last_built_duration_ms;
        let snapshot_last_error = state.snapshot_last_error.clone();
        let snapshot_build_failures = state.snapshot_build_failures;
        let rotation_failures = state.rotation_failures;
        let rotation_last_error = state.rotation_last_error.clone();
        drop(state);
        let (sending_to, receiving_from) = self.policy.active_transfer_snapshot();
        let status = SnapshotStatus {
            last_log_id,
            generation_index: selected_index,
            bytes: generation_bytes,
            built_duration_ms,
            last_error: snapshot_last_error,
            build_failures: snapshot_build_failures,
            purged_log_id,
            retained_log_entries,
            wal_suffix_bytes,
            rotation_failures,
            rotation_last_error,
            transfer_bytes_sent: self.policy.transfer_bytes_sent.load(Ordering::SeqCst),
            transfer_bytes_received: self.policy.transfer_bytes_received.load(Ordering::SeqCst),
            sending_to,
            receiving_from,
        };
        (status, cluster)
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) fn snapshot_gates(&self) -> SnapshotGates {
        self.policy.gates()
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn trigger_snapshot_fixture_one_shot(&self) -> OpenDbResult<()> {
        let granted = !self.policy.snapshot_build_enabled();
        if granted {
            self.policy.grant_fixture_one_shot_build_permit();
        }
        let result = self.trigger_snapshot().await;
        if result.is_err() && granted {
            self.policy.clear_fixture_one_shot_build_permit();
        }
        result
    }

    #[cfg(test)]
    pub(crate) fn snapshot_build_enabled(&self) -> bool {
        self.policy.snapshot_build_enabled()
    }

    #[cfg(test)]
    pub(crate) fn set_snapshot_chunk_bytes(&self, chunk_bytes: usize) {
        self.policy.chunk_bytes.store(
            chunk_bytes.clamp(1, MAX_BINARY_SNAPSHOT_CHUNK_LEN),
            Ordering::SeqCst,
        );
    }

    #[cfg(test)]
    pub(crate) fn set_snapshot_max_bytes(&self, max_bytes: u64) {
        self.policy.max_bytes.store(max_bytes, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn set_snapshot_min_free_bytes(&self, min_free_bytes: u64) {
        self.policy
            .min_free_bytes
            .store(min_free_bytes, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn set_snapshot_transfer_timeout(&self, timeout: std::time::Duration) {
        let ms = u64::try_from(timeout.as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        self.policy.transfer_timeout_ms.store(ms, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn snapshot_transfer_bytes_sent(&self) -> u64 {
        self.policy.transfer_bytes_sent.load(Ordering::SeqCst)
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) fn snapshot_transfer_bytes_received(&self) -> u64 {
        self.policy.transfer_bytes_received.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn set_install_test_crash_stage(&self, stage: u8) {
        self.store
            .install_test_crash_stage
            .store(stage, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn set_install_test_persist_fail_mode(&self, mode: u8) {
        self.store
            .install_test_persist_fail_mode
            .store(mode, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn install_snapshot_call_count(&self) -> u64 {
        self.store.install_snapshot_calls.load(Ordering::SeqCst)
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) fn set_snapshot_build_max_bytes(&self, limit: u64) {
        self.store
            .snapshot_test_max_bytes
            .store(limit, Ordering::SeqCst);
    }

    /// Wait until a builder has reached the parked-on-the-build-gate
    /// state, so tests can submit concurrently with certainty about
    /// which applied prefix the builder pinned.
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn wait_snapshot_build_parked(
        &self,
        timeout: std::time::Duration,
    ) -> OpenDbResult<()> {
        let deadline = Instant::now() + timeout;
        while !self.store.snapshot_build_parked.load(Ordering::SeqCst) {
            if Instant::now() >= deadline {
                return Err(OpenDbError::Busy(
                    "snapshot builder did not park on the build gate".to_owned(),
                ));
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Ok(())
    }

    pub(crate) async fn ensure_linearizable_leader(&self) -> Result<(), Box<LeaderCheckError>> {
        // 0.9's `ensure_linearizable()` was the ReadIndex protocol: confirm leadership with a
        // quorum before serving the read. `ReadPolicy::ReadIndex` keeps that guarantee; the new
        // `LeaseRead` policy would weaken it to a local lease check.
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map(|_| ())
            .map_err(Box::new)
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_leader(
        &self,
        node_id: OpenDbRaftNodeId,
        timeout: std::time::Duration,
    ) -> OpenDbResult<()> {
        self.raft
            .wait(Some(timeout))
            .current_leader(node_id, "root range leader")
            .await
            .map_err(|err| OpenDbError::Storage(format!("wait for root range leader: {err}")))
            .map(|_| ())
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_any_leader(
        &self,
        timeout: std::time::Duration,
    ) -> OpenDbResult<OpenDbRaftNodeId> {
        let metrics = self
            .raft
            .wait(Some(timeout))
            .metrics(
                |metrics| metrics.current_leader.is_some(),
                "root range any leader",
            )
            .await
            .map_err(|err| OpenDbError::Storage(format!("wait for root range leader: {err}")))?;
        metrics
            .current_leader
            .ok_or_else(|| OpenDbError::Storage("root range leader missing".to_string()))
    }

    pub(crate) async fn serve_peer_rpc(self: Arc<Self>, addr: SocketAddr) -> OpenDbResult<()> {
        let listener = TcpListener::bind(addr).await.map_err(|err| {
            OpenDbError::Storage(format!(
                "bind root range raft RPC listener on {addr}: {err}"
            ))
        })?;

        self.serve_peer_rpc_with_listener(listener).await
    }

    #[cfg(test)]
    pub(crate) async fn pause_before_install_full_snapshot(
        &self,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.install_pre_core_pause).lock_owned().await
    }

    #[cfg(test)]
    pub(crate) async fn pause_during_install_snapshot(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.store.install_sm_pause).lock_owned().await
    }

    #[cfg(test)]
    pub(crate) fn set_append_entries_gate_wait_timeout(&self, timeout: std::time::Duration) {
        let ms = u64::try_from(timeout.as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        self.append_entries_gate_wait_timeout_ms
            .store(ms, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn set_install_gate_hold_timeout(&self, timeout: std::time::Duration) {
        let ms = u64::try_from(timeout.as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        self.install_gate_hold_timeout_ms
            .store(ms, Ordering::SeqCst);
    }

    pub(crate) async fn serve_peer_rpc_with_listener(
        self: Arc<Self>,
        listener: TcpListener,
    ) -> OpenDbResult<()> {
        loop {
            let (stream, _) = listener.accept().await.map_err(|err| {
                OpenDbError::Storage(format!("accept root range raft RPC connection: {err}"))
            })?;
            let node = Arc::clone(&self);
            tokio::spawn(async move {
                let _ = node.handle_peer_rpc(stream).await;
            });
        }
    }

    async fn handle_peer_rpc(&self, mut stream: TcpStream) -> OpenDbResult<()> {
        // Binary snapshot prologue dispatch (design §8.1): a legal JSON
        // frame has 4-byte BE length <= 16 MiB (`0x0100_0000`), so its
        // first byte is `0x00` or `0x01`. Equality with `b'S'` (`0x53`)
        // is an unambiguous dispatch to the binary snapshot protocol.
        let mut first = [0_u8; 1];
        stream.read_exact(&mut first).await.map_err(|err| {
            OpenDbError::Storage(format!("read root range raft RPC prologue: {err}"))
        })?;
        if first[0] == BINARY_SNAPSHOT_MAGIC {
            if !self.policy.snapshots_permitted() {
                // Gated-off mode (§§9.2, 10.1): do not serve binary
                // snapshot dispatch; close immediately as an old binary
                // reading a huge frame length does.
                return Err(OpenDbError::Storage(
                    "root range raft binary snapshot dispatch is disabled".to_owned(),
                ));
            }
            let mut version = [0_u8; 1];
            stream.read_exact(&mut version).await.map_err(|err| {
                OpenDbError::Storage(format!("read binary snapshot protocol version: {err}"))
            })?;
            if version[0] != BINARY_SNAPSHOT_PROTOCOL_VERSION {
                return Err(OpenDbError::Storage(format!(
                    "unsupported binary snapshot protocol version {}",
                    version[0]
                )));
            }
            return self.handle_binary_snapshot_stream(&mut stream).await;
        }
        match read_json_frame_after_first_byte::<RootRangeRaftRpcRequest>(&mut stream, first[0])
            .await?
        {
            RootRangeRaftRpcRequest::AppendEntries(rpc) => {
                // Hold a shared read guard across `raft.append_entries` so no
                // peer AppendEntries can enter `tx_api` and advance
                // `local_committed()` while the binary snapshot receiver is
                // validating precondition 2 and submitting
                // `install_full_snapshot`. When contended, bound both the
                // number of concurrent waiters and each waiter's wait time so
                // delayed AppendEntries tasks cannot accumulate unboundedly
                // (Rule S-6): overflow or timeout closes the connection early
                // so the leader retries cleanly without receiving a Conflict.
                // If a snapshot install actually ran while this RPC waited,
                // close the connection as well instead of forwarding stale
                // pre-install entries.
                let epoch_before = self.snapshot_install_epoch.load(Ordering::SeqCst);
                let _append_gate = match self.append_entries_install_gate.try_read() {
                    Ok(guard) => guard,
                    Err(_) => {
                        let Ok(_wait_permit) = self.append_entries_gate_waiters.try_acquire()
                        else {
                            #[cfg(test)]
                            self.append_entries_gate_overflow_drops
                                .fetch_add(1, Ordering::SeqCst);
                            return Err(OpenDbError::Storage(
                                "too many AppendEntries RPCs waiting on snapshot install gate"
                                    .to_owned(),
                            ));
                        };
                        let wait_timeout = std::time::Duration::from_millis(
                            self.append_entries_gate_wait_timeout_ms
                                .load(Ordering::SeqCst)
                                .max(1),
                        );
                        match tokio::time::timeout(
                            wait_timeout,
                            self.append_entries_install_gate.read(),
                        )
                        .await
                        {
                            Ok(guard) => guard,
                            Err(_) => {
                                #[cfg(test)]
                                self.append_entries_gate_timeout_drops
                                    .fetch_add(1, Ordering::SeqCst);
                                return Err(OpenDbError::Storage(
                                    "timed out waiting on snapshot install gate".to_owned(),
                                ));
                            }
                        }
                    }
                };
                if self.snapshot_install_epoch.load(Ordering::SeqCst) != epoch_before {
                    return Err(OpenDbError::Storage(
                        "snapshot install superseded delayed AppendEntries RPC".to_owned(),
                    ));
                }
                // 0.10 answers with an `AppendResult` that carries the accepted log id and a
                // conflict hint. The RPC frame keeps the 0.9 `AppendEntriesResponse` layout, which
                // `openraft-legacy` preserves, so convert here and convert back on the leader.
                let response = self
                    .raft
                    .append_entries(*rpc)
                    .await
                    .map(AppendEntriesResponse::from);
                drop(_append_gate);
                write_json_frame(
                    &mut stream,
                    &RootRangeRaftRpcResponse::AppendEntries(response),
                )
                .await
            }
            RootRangeRaftRpcRequest::InstallSnapshot(rpc) => {
                // Observe the leader vote using an empty append with no commit index.
                // Sending a dummy install through the state machine can stop the core
                // when storage refuses installation, preventing it from serving requests.
                let observed = self
                    .raft
                    .append_entries(AppendEntriesRequest {
                        vote: rpc.vote,
                        prev_log_id: None,
                        entries: Vec::new(),
                        leader_commit: None,
                    })
                    .await;
                let response = match observed {
                    Ok(Err(openraft::raft::AppendError::HigherVote(vote))) => {
                        Ok(InstallSnapshotResponse { vote })
                    }
                    // Gated-off builds keep the exact pre-lot JSON refusal verbatim
                    // (§§9.2, 10.1); permitted builds require the D-2 binary framing
                    // and refuse legacy JSON chunks without using the pre-lot
                    // "disabled in milestone 1" trigger string.
                    _ => {
                        let reason = if self.policy.snapshots_permitted() {
                            "root range raft snapshots require binary snapshot framing"
                        } else {
                            "root range raft snapshots are disabled in milestone 1"
                        };
                        let err = openraft::StorageError::write_snapshot(
                            None,
                            <RootRangeTypeConfig as openraft::type_config::TypeConfigExt>::err_from_string(
                                reason,
                            ),
                        );
                        Err(RaftError::Fatal(Fatal::from(err)))
                    }
                };
                write_json_frame(
                    &mut stream,
                    &RootRangeRaftRpcResponse::InstallSnapshot(response),
                )
                .await
            }
            RootRangeRaftRpcRequest::Vote(rpc) => {
                let response = self.raft.vote(*rpc).await;
                write_json_frame(&mut stream, &RootRangeRaftRpcResponse::Vote(response)).await
            }
            RootRangeRaftRpcRequest::SnapshotCapability(_rpc) => {
                // Read-only capability advertisement (design §9.2): no vote
                // observation, no store lock, no RaftCore call; answered in
                // every build including gated-off shipping builds (`0` when
                // unpermitted, `1` when permitted).
                let response = self.policy.local_capability_response();
                write_json_frame(
                    &mut stream,
                    &RootRangeRaftRpcResponse::SnapshotCapability(response),
                )
                .await
            }
        }
    }

    /// Binary snapshot receiver state machine (design §8.2, Rule S-8):
    /// observes the vote before creating any staging file, caps
    /// concurrent incoming transfers at one slot outside the store
    /// mutex, enforces strict ordered offsets and size caps while
    /// streaming to `snapshot-<index>.odsn.tmp`, and runs FULL
    /// validation — `sync_all`, total length, file CRC, complete strict
    /// ODS1 decode, header/`meta` agreement, configured bootstrap-set
    /// equality, and both `install_full_snapshot` panic preconditions
    /// via `with_raft_state` — BEFORE ever calling
    /// `raft.install_full_snapshot`. Any peer-caused rejection drops
    /// staging and closes the connection with the node alive and
    /// `RaftCore` untouched.
    async fn handle_binary_snapshot_stream(&self, stream: &mut TcpStream) -> OpenDbResult<()> {
        let _receive_span =
            opendb_common::perf_timing::Span::start(&PERF_SNAPSHOT_TRANSFER_RECEIVE);
        let transfer_timeout = self.policy.transfer_timeout();
        let deadline = Instant::now() + transfer_timeout;
        let max_bytes = self.policy.max_bytes();

        let (kind, payload) = tokio::time::timeout_at(
            deadline,
            read_binary_snapshot_frame(stream, MAX_RAFT_RPC_FRAME_LEN - 4),
        )
        .await
        .map_err(|_| OpenDbError::Storage("snapshot header frame timed out".to_owned()))??;
        if kind != BINARY_SNAPSHOT_KIND_HEADER {
            return Err(OpenDbError::Storage(format!(
                "expected binary snapshot header frame 'H', got 0x{kind:02x}"
            )));
        }
        let header: BinarySnapshotHeader = serde_json::from_slice(&payload)
            .map_err(|err| OpenDbError::Storage(format!("decode binary snapshot header: {err}")))?;
        if header.transfer_id.is_empty() {
            return Err(OpenDbError::Storage(
                "binary snapshot header transfer_id must not be empty".to_owned(),
            ));
        }
        let Some(snap_log_id) = header.meta.last_log_id else {
            return Err(OpenDbError::Storage(
                "binary snapshot header meta is missing last_log_id".to_owned(),
            ));
        };
        if header.total_len < MIN_SNAPSHOT_FILE_LEN {
            return Err(OpenDbError::Storage(format!(
                "binary snapshot total_len {} is smaller than minimum ODS1 framing",
                header.total_len
            )));
        }
        if max_bytes > 0 && header.total_len > max_bytes {
            return Err(OpenDbError::Storage(format!(
                "binary snapshot total_len {} exceeds max_bytes cap {max_bytes}",
                header.total_len
            )));
        }
        // Pre-check openraft's `following_handler` debug assertions
        // before observing or installing: a leader vote must be
        // committed and cannot come from this node itself.
        if !header.vote.committed {
            return Err(OpenDbError::Storage(
                "binary snapshot header carries an uncommitted vote".to_owned(),
            ));
        }
        if header.vote.leader_id.node_id == self.node_id {
            return Err(OpenDbError::Storage(
                "binary snapshot header names this node as the installing leader".to_owned(),
            ));
        }

        // Observe the vote BEFORE staging any file (design §8.2): a
        // stale leader receives our higher vote immediately and no
        // staging file is created.
        let observed = self
            .raft
            .append_entries(AppendEntriesRequest {
                vote: header.vote,
                prev_log_id: None,
                entries: Vec::new(),
                leader_commit: None,
            })
            .await;
        match observed {
            Ok(Err(openraft::raft::AppendError::HigherVote(higher_vote))) => {
                let ack = BinarySnapshotAck {
                    vote: higher_vote,
                    installed: false,
                };
                let _ = write_binary_snapshot_ack(stream, &ack).await;
                return Ok(());
            }
            Ok(Ok(_)) | Ok(Err(_)) => {}
            Err(err) => {
                return Err(OpenDbError::Storage(format!(
                    "snapshot vote observation failed: {err}"
                )));
            }
        }

        // Derive the staging path strictly from `meta.last_log_id.index`,
        // never from the peer-supplied `transfer_id` string (§8.2).
        let (snapshot_dir, configured_bootstrap) = {
            let state = self.store.state.0.lock().await;
            (
                containing_dir(&state.state_path),
                state.root_range.bootstrap_replica_node_ids.clone(),
            )
        };
        // §10.1 MIN_FREE_BYTES enforcement on receive: measure available
        // free space on the data-dir filesystem before creating any staging
        // file and refuse non-fatally when available space is below the
        // floor (or when staging this snapshot would drop free space below
        // the floor).
        let min_free_bytes = self.policy.min_free_bytes();
        if min_free_bytes > 0 {
            let free_bytes = match available_disk_bytes_for_dir(&snapshot_dir) {
                Ok(bytes) => bytes,
                Err(err) => {
                    let message = format!(
                        "snapshot receive refused: measure free space on {}: {err}",
                        snapshot_dir.display()
                    );
                    tracing::warn!(%message);
                    self.store.state.0.lock().await.snapshot_last_error = Some(message.clone());
                    return Err(OpenDbError::Storage(message));
                }
            };
            let required_free = min_free_bytes.saturating_add(header.total_len);
            if free_bytes < required_free {
                let message = format!(
                    "snapshot receive refused: available free space {free_bytes} bytes is below required {required_free} bytes (MIN_FREE_BYTES={min_free_bytes}, snapshot_len={})",
                    header.total_len
                );
                tracing::warn!(
                    free_bytes,
                    min_free_bytes,
                    snapshot_len = header.total_len,
                    "{message}"
                );
                self.store.state.0.lock().await.snapshot_last_error = Some(message.clone());
                return Err(OpenDbError::Storage(message));
            }
        }
        let staging_path =
            temp_state_path(&snapshot_generation_path(&snapshot_dir, snap_log_id.index));
        fs::create_dir_all(&snapshot_dir).await.map_err(|err| {
            OpenDbError::Storage(format!(
                "create snapshot staging dir {}: {err}",
                snapshot_dir.display()
            ))
        })?;

        // Acquire the single active receiver slot (outside the store
        // mutex). A new transfer at offset 0 abandons an older
        // non-installing transfer unless the existing one carries a
        // strictly higher vote.
        {
            let mut slot = self.snapshot_receiver.lock().await;
            if let Some(existing) = slot.as_ref() {
                if existing.installing {
                    return Err(OpenDbError::Storage(
                        "another snapshot install is already committing".to_owned(),
                    ));
                }
                if existing.vote > header.vote && Instant::now() <= existing.deadline {
                    let higher_vote = existing.vote;
                    drop(slot);
                    let _ = write_binary_snapshot_ack(
                        stream,
                        &BinarySnapshotAck {
                            vote: higher_vote,
                            installed: false,
                        },
                    )
                    .await;
                    return Ok(());
                }
            }
            if let Some(mut previous) = slot.take() {
                drop(previous.file.take());
                let _ = fs::remove_file(&previous.staging_path).await;
            }
            let file = fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&staging_path)
                .await
                .map_err(|err| {
                    OpenDbError::Storage(format!(
                        "create snapshot staging {}: {err}",
                        staging_path.display()
                    ))
                })?;
            *slot = Some(ActiveSnapshotTransfer {
                transfer_id: header.transfer_id.clone(),
                vote: header.vote,
                staging_path: staging_path.clone(),
                file: Some(file),
                next_offset: 0,
                total_len: header.total_len,
                deadline,
                installing: false,
            });
        }

        let mut incoming_guard = IncomingTransferGuard::start(
            Arc::clone(&self.policy),
            header.vote.leader_id.node_id,
            snap_log_id,
            header.total_len,
            &header.transfer_id,
        );

        // Send header acceptance ack (not yet installed).
        if let Err(err) = write_binary_snapshot_ack(
            stream,
            &BinarySnapshotAck {
                vote: header.vote,
                installed: false,
            },
        )
        .await
        {
            self.abandon_receiver_transfer(&header.transfer_id).await;
            return Err(err);
        }

        // Receive chunks strictly in order (`offset == next_offset`)
        // until `next_offset == total_len`.
        let completed_file = loop {
            let frame = tokio::time::timeout_at(
                deadline,
                read_binary_snapshot_frame(stream, MAX_RAFT_RPC_FRAME_LEN - 4),
            )
            .await;
            let (kind, payload) = match frame {
                Ok(Ok(frame)) => frame,
                Ok(Err(err)) => {
                    self.abandon_receiver_transfer(&header.transfer_id).await;
                    return Err(err);
                }
                Err(_) => {
                    self.abandon_receiver_transfer(&header.transfer_id).await;
                    return Err(OpenDbError::Storage(
                        "snapshot chunk transfer timed out".to_owned(),
                    ));
                }
            };
            if kind != BINARY_SNAPSHOT_KIND_CHUNK || payload.len() <= 8 {
                self.abandon_receiver_transfer(&header.transfer_id).await;
                return Err(OpenDbError::Storage(format!(
                    "expected non-empty binary snapshot chunk frame 'C', got kind=0x{kind:02x} len={}",
                    payload.len()
                )));
            }
            let offset = u64::from_be_bytes(payload[..8].try_into().expect("8-byte offset"));
            let data = &payload[8..];

            let done_file = {
                let mut slot = self.snapshot_receiver.lock().await;
                let Some(active) = slot.as_mut() else {
                    return Err(OpenDbError::Storage(
                        "active snapshot transfer was abandoned".to_owned(),
                    ));
                };
                if active.transfer_id != header.transfer_id || active.installing {
                    return Err(OpenDbError::Storage(
                        "active snapshot transfer was superseded".to_owned(),
                    ));
                }
                if Instant::now() > active.deadline {
                    let mut stale = slot.take().expect("active slot present");
                    drop(stale.file.take());
                    let _ = fs::remove_file(&stale.staging_path).await;
                    return Err(OpenDbError::Storage(
                        "active snapshot transfer expired".to_owned(),
                    ));
                }
                let next_offset = offset.checked_add(data.len() as u64);
                let valid = offset == active.next_offset
                    && next_offset.is_some_and(|end| {
                        end <= active.total_len && (max_bytes == 0 || end <= max_bytes)
                    });
                if !valid {
                    let expected_offset = active.next_offset;
                    let expected_total = active.total_len;
                    let mut bad = slot.take().expect("active slot present");
                    drop(bad.file.take());
                    let _ = fs::remove_file(&bad.staging_path).await;
                    return Err(OpenDbError::Storage(format!(
                        "snapshot chunk offset/length mismatch: offset={offset}, len={}, expected_offset={expected_offset}, total_len={expected_total}",
                        data.len()
                    )));
                }
                let file = active.file.as_mut().expect("staging file open");
                if let Err(err) = file.write_all(data).await {
                    let mut failed = slot.take().expect("active slot present");
                    drop(failed.file.take());
                    let _ = fs::remove_file(&failed.staging_path).await;
                    return Err(OpenDbError::Storage(format!(
                        "write snapshot staging chunk: {err}"
                    )));
                }
                active.next_offset = next_offset.expect("checked above");
                incoming_guard.update(active.next_offset);
                self.policy
                    .transfer_bytes_received
                    .fetch_add(data.len() as u64, Ordering::SeqCst);
                if active.next_offset == active.total_len {
                    active.installing = true;
                    Some(active.file.take().expect("staging file open"))
                } else {
                    None
                }
            };

            if let Some(file) = done_file {
                break file;
            }
            if let Err(err) = write_binary_snapshot_ack(
                stream,
                &BinarySnapshotAck {
                    vote: header.vote,
                    installed: false,
                },
            )
            .await
            {
                self.abandon_receiver_transfer(&header.transfer_id).await;
                return Err(err);
            }
        };

        // `done` reached: flush, `sync_all`, full pre-validation BEFORE
        // calling `raft.install_full_snapshot` (design §8.2, Rule S-8).
        let install_result = self
            .validate_and_install_staged_snapshot(
                stream,
                header.clone(),
                snap_log_id,
                staging_path,
                completed_file,
                configured_bootstrap,
                deadline,
            )
            .await;
        self.clear_receiver_transfer(&header.transfer_id).await;
        if install_result.is_ok() {
            incoming_guard.finish(header.total_len);
        }
        install_result
    }

    #[allow(clippy::too_many_arguments)]
    async fn validate_and_install_staged_snapshot(
        &self,
        stream: &mut TcpStream,
        header: BinarySnapshotHeader,
        snap_log_id: RootRangeLogId,
        staging_path: PathBuf,
        mut file: fs::File,
        configured_bootstrap: Vec<OpenDbRaftNodeId>,
        deadline: Instant,
    ) -> OpenDbResult<()> {
        let cleanup_staging = |path: PathBuf| async move {
            let _ = fs::remove_file(path).await;
        };
        if let Err(err) = async {
            file.flush().await?;
            file.sync_all().await?;
            file.seek(std::io::SeekFrom::Start(0)).await?;
            Ok::<_, std::io::Error>(())
        }
        .await
        {
            drop(file);
            cleanup_staging(staging_path).await;
            return Err(OpenDbError::Storage(format!("sync staged snapshot: {err}")));
        }

        // Full strict decode + header/meta/bootstrap cross-check on a
        // blocking task before calling openraft (design §8.2). The
        // decoded replay is discarded here and re-decoded in I1.
        let check_path = staging_path.clone();
        let expected_meta = header.meta.clone();
        let expected_total_len = header.total_len;
        let expected_crc = header.file_crc32;
        let validation = tokio::task::spawn_blocking(move || -> OpenDbResult<()> {
            use std::io::{Read as _, Seek as _, SeekFrom};
            let mut std_file = std::fs::File::open(&check_path).map_err(|err| {
                OpenDbError::Storage(format!(
                    "reopen staged snapshot {}: {err}",
                    check_path.display()
                ))
            })?;
            let actual_len = std_file.seek(SeekFrom::End(0)).map_err(|err| {
                OpenDbError::Storage(format!("stat staged snapshot length: {err}"))
            })?;
            if actual_len != expected_total_len {
                return Err(OpenDbError::Storage(format!(
                    "staged snapshot length {actual_len} disagrees with header total_len {expected_total_len}"
                )));
            }
            std_file.seek(SeekFrom::End(-4)).map_err(|err| {
                OpenDbError::Storage(format!("seek staged snapshot crc trailer: {err}"))
            })?;
            let mut crc_bytes = [0_u8; 4];
            std_file.read_exact(&mut crc_bytes).map_err(|err| {
                OpenDbError::Storage(format!("read staged snapshot crc trailer: {err}"))
            })?;
            let trailer_crc = u32::from_le_bytes(crc_bytes);
            if trailer_crc != expected_crc {
                return Err(OpenDbError::Storage(format!(
                    "staged snapshot file CRC 0x{trailer_crc:08x} disagrees with header CRC 0x{expected_crc:08x}"
                )));
            }
            std_file.seek(SeekFrom::Start(0)).map_err(|err| {
                OpenDbError::Storage(format!("rewind staged snapshot for decode: {err}"))
            })?;
            let decoded = snapshot::decode(std_file)
                .map_err(|err| OpenDbError::Storage(format!("staged snapshot decode failed: {err}")))?;
            if expected_meta.last_log_id != Some(decoded.header.last_log_id) {
                return Err(OpenDbError::Storage(format!(
                    "staged snapshot header last_log_id {} disagrees with transfer meta {:?}",
                    decoded.header.last_log_id, expected_meta.last_log_id
                )));
            }
            if decoded.header.last_membership != expected_meta.last_membership {
                return Err(OpenDbError::Storage(
                    "staged snapshot header last_membership disagrees with transfer meta".to_owned(),
                ));
            }
            if decoded.header.bootstrap_replica_node_ids != configured_bootstrap {
                return Err(OpenDbError::Storage(format!(
                    "staged snapshot bootstrap_replica_node_ids {:?} differ from configured {configured_bootstrap:?}",
                    decoded.header.bootstrap_replica_node_ids
                )));
            }
            if decoded.replay.count as u64 != decoded.header.applied_normal_count {
                return Err(OpenDbError::Storage(
                    "staged snapshot applied_normal_count disagrees with decoded replay".to_owned(),
                ));
            }
            Ok(())
        })
        .await;
        match validation {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                drop(file);
                cleanup_staging(staging_path).await;
                return Err(err);
            }
            Err(join_err) => {
                drop(file);
                cleanup_staging(staging_path).await;
                return Err(OpenDbError::Storage(format!(
                    "staged snapshot validation task failed: {join_err}"
                )));
            }
        }

        // Acquire the exclusive gate against peer `AppendEntries`
        // forwarding BEFORE reading `local_committed()` via
        // `with_raft_state`, and transfer ownership of the write guard
        // into `SnapshotFile` (`InstallGateRelease`) so it is released on
        // the first line of `RaftStateMachine::install_snapshot` (or on
        // drop if openraft skips SM install) — right after `RaftCore` has
        // executed `FollowingHandler::install_full_snapshot` and passed
        // both panic preconditions, and BEFORE the long SM I1-I4 decode
        // and disk I/O runs. Any `AppendEntries` started earlier has
        // already completed inside `RaftCore` (so its commit update is
        // visible to `with_raft_state`), and any arriving during the
        // pre-core window waits until `InstallGateRelease` bumps
        // `snapshot_install_epoch` and drops the guard.
        let install_gate = match tokio::time::timeout_at(
            deadline,
            Arc::clone(&self.append_entries_install_gate).write_owned(),
        )
        .await
        {
            Ok(guard) => guard,
            Err(_) => {
                drop(file);
                cleanup_staging(staging_path).await;
                return Err(OpenDbError::Storage(
                    "timed out waiting to serialize snapshot install against AppendEntries"
                        .to_owned(),
                ));
            }
        };

        // Pause automatic follower elections as soon as the exclusive
        // `append_entries_install_gate` is acquired (ODB-RAFT-16 item 1):
        // heartbeats are blocked on the gate across post-acquisition
        // pre-checks as well as during SM install, so pausing only at
        // `install_full_snapshot` would leave pre-checks exposed to a
        // disruptive election timeout. Every early return drops
        // `install_gate` before `election_pause` restores `elect(true)`.
        let election_pause = InstallElectionPause::enter(&self.raft);

        // Bound all post-acquisition pre-submit work under `install_gate`
        // so a stalled `RaftCore` or store mutex cannot hold the exclusive
        // gate indefinitely.
        let hold_timeout = std::time::Duration::from_millis(
            self.install_gate_hold_timeout_ms
                .load(Ordering::SeqCst)
                .max(1),
        );
        let gate_deadline = deadline.min(Instant::now() + hold_timeout);

        // Check both `install_full_snapshot` panic preconditions via
        // `raft.with_raft_state` (design §§2.5, 8.2) so a hostile or
        // divergent peer can never panic or stop `RaftCore`.
        let (local_committed, local_vote, is_leading) = match tokio::time::timeout_at(
            gate_deadline,
            self.raft.with_raft_state(move |st| {
                (
                    st.local_committed().cloned(),
                    *st.vote_ref(),
                    st.server_state == openraft::ServerState::Leader,
                )
            }),
        )
        .await
        {
            Ok(Ok(tuple)) => tuple,
            Ok(Err(err)) => {
                drop(install_gate);
                drop(file);
                cleanup_staging(staging_path).await;
                return Err(OpenDbError::Storage(format!(
                    "inspect raft state before install_full_snapshot: {err}"
                )));
            }
            Err(_) => {
                drop(install_gate);
                drop(file);
                cleanup_staging(staging_path).await;
                return Err(OpenDbError::Storage(
                    "timed out inspecting raft state while holding snapshot install gate"
                        .to_owned(),
                ));
            }
        };
        if local_vote > header.vote {
            drop(install_gate);
            drop(file);
            cleanup_staging(staging_path).await;
            let _ = write_binary_snapshot_ack(
                stream,
                &BinarySnapshotAck {
                    vote: local_vote,
                    installed: false,
                },
            )
            .await;
            return Ok(());
        }
        if is_leading {
            drop(install_gate);
            drop(file);
            cleanup_staging(staging_path).await;
            return Err(OpenDbError::Storage(
                "refusing snapshot install while this node is actively leading".to_owned(),
            ));
        }
        // Panic precondition 1 (`following_handler/mod.rs:306`):
        // snapshot leader ID must not be beyond the installing vote's
        // committed leader ID.
        if snap_log_id.leader_id > header.vote.leader_id {
            drop(install_gate);
            drop(file);
            cleanup_staging(staging_path).await;
            return Err(OpenDbError::Storage(format!(
                "refusing snapshot whose last_log_id {snap_log_id} is beyond installing vote {}",
                header.vote
            )));
        }
        // Panic precondition 2 (`following_handler/mod.rs:319`):
        // when the snapshot is ahead of `local_committed`, its index
        // must be strictly greater than `local_committed.index`.
        if let Some(committed) = local_committed
            && snap_log_id > committed
            && snap_log_id.index <= committed.index
        {
            drop(install_gate);
            drop(file);
            cleanup_staging(staging_path).await;
            return Err(OpenDbError::Storage(format!(
                "refusing snapshot {snap_log_id} ahead of local committed {committed} without a greater index"
            )));
        }
        // Do not hand a staged snapshot into openraft if local storage
        // is already frozen for recovery (bounded by `gate_deadline`).
        let apply_failed = match tokio::time::timeout_at(gate_deadline, self.store.state.0.lock())
            .await
        {
            Ok(state) => state.apply_failed,
            Err(_) => {
                drop(install_gate);
                drop(file);
                cleanup_staging(staging_path).await;
                return Err(OpenDbError::Storage(
                    "timed out locking store state while holding snapshot install gate".to_owned(),
                ));
            }
        };
        if apply_failed {
            drop(install_gate);
            drop(file);
            cleanup_staging(staging_path).await;
            return Err(OpenDbError::Storage(
                "refusing snapshot install while store requires recovery".to_owned(),
            ));
        }
        // Capture the policy gate decision ONCE immediately before calling
        // openraft: a mid-transfer gate flip refuses connection-side here,
        // and once admitted (`install_permitted == true`), the handle carries
        // that decision into `RaftStateMachine::install_snapshot` so a gate
        // flip between this check and SM execution can never surface an `Err`
        // (Fatal::StorageError) to openraft (Rule S-8).
        let install_permitted = self.policy.snapshots_permitted();
        if !install_permitted {
            drop(install_gate);
            drop(file);
            cleanup_staging(staging_path).await;
            return Err(OpenDbError::Storage(
                "refusing snapshot install after snapshots_permitted gate was disabled mid-transfer"
                    .to_owned(),
            ));
        }

        #[cfg(test)]
        {
            self.install_pre_core_entered.notify_waiters();
            let _pause = self.install_pre_core_pause.lock().await;
        }

        let staging_cleanup = staging_path.clone();
        let install_res = self
            .raft
            .install_full_snapshot(
                header.vote,
                openraft::storage::Snapshot {
                    meta: header.meta,
                    snapshot: SnapshotFile {
                        file,
                        loan: None,
                        staging_path: Some(staging_path),
                        install_permitted,
                        install_gate: Some(InstallGateRelease::new(
                            install_gate,
                            Arc::clone(&self.snapshot_install_epoch),
                        )),
                    },
                },
            )
            .await;
        // Refresh the follower's leader lease before restoring automatic
        // elections: openraft's `runtime_config().elect(true)` wakes RaftCore
        // immediately and campaigns if `vote.expires_at(election_timeout)`
        // elapsed while the SM install ran. One empty vote-observation
        // AppendEntries touches `vote` for the installing leader (or returns
        // a harmless `HigherVote` if a newer leader took over).
        if let Ok(ref resp) = install_res
            && resp.vote <= header.vote
        {
            let _ = self
                .raft
                .append_entries(AppendEntriesRequest {
                    vote: header.vote,
                    prev_log_id: None,
                    entries: Vec::new(),
                    leader_commit: None,
                })
                .await;
        }
        election_pause.restore();
        // Remove staging if `install_full_snapshot` skipped calling
        // `install_snapshot` (e.g. UNVERIFIED-4 `L_s <= local_committed`)
        // or returned before I2 renamed it; `NotFound` is expected after
        // a normal I2 rename.
        let _ = fs::remove_file(&staging_cleanup).await;

        match install_res {
            Ok(resp) => {
                let installed = resp.vote <= header.vote;
                write_binary_snapshot_ack(
                    stream,
                    &BinarySnapshotAck {
                        vote: resp.vote,
                        installed,
                    },
                )
                .await
            }
            Err(err) => {
                // Fatal from `install_full_snapshot` after full
                // pre-validation means local persistence failed: mark
                // `apply_failed` exactly like today's apply posture
                // (design §8.2) and abort without sending an ack.
                self.store.state.0.lock().await.apply_failed = true;
                Err(OpenDbError::Storage(format!(
                    "install_full_snapshot failed after validation: {err}"
                )))
            }
        }
    }

    async fn abandon_receiver_transfer(&self, transfer_id: &str) {
        let mut slot = self.snapshot_receiver.lock().await;
        if let Some(active) = slot.as_ref()
            && active.transfer_id == transfer_id
            && !active.installing
        {
            let mut abandoned = slot.take().expect("active slot present");
            drop(abandoned.file.take());
            let _ = fs::remove_file(&abandoned.staging_path).await;
        }
    }

    async fn clear_receiver_transfer(&self, transfer_id: &str) {
        let mut slot = self.snapshot_receiver.lock().await;
        if let Some(active) = slot.as_ref()
            && active.transfer_id == transfer_id
        {
            let mut finished = slot.take().expect("active slot present");
            drop(finished.file.take());
            let _ = fs::remove_file(&finished.staging_path).await;
        }
    }

    pub(crate) async fn shutdown(&self) -> OpenDbResult<()> {
        // Section 6.3 B6 / section 12 item 1: signal the forwarder and
        // await its join handle so no task outlives the harness. The
        // flag is checked every loop pass (the forwarder also wakes on
        // the notify and on its short backoff), and stopping `Raft`
        // first turns any in-flight trigger into `Fatal::Stopped`,
        // which ends the loop. A populated-but-undrained completed
        // slot therefore cannot hang shutdown.
        self.snapshot_forwarder_shutdown
            .store(true, Ordering::SeqCst);
        self.snapshot_forwarder_notify.notify_waiters();
        self.snapshot_prober_shutdown.store(true, Ordering::SeqCst);
        self.snapshot_prober_notify.notify_waiters();
        let raft_shutdown = self
            .raft
            .shutdown()
            .await
            .map_err(|err| OpenDbError::Storage(format!("shutdown root range raft: {err}")));
        let handle = match self.snapshot_forwarder_handle.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            let _ = handle.await;
        }
        let prober_handle = match self.snapshot_prober_handle.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(prober_handle) = prober_handle {
            let _ = prober_handle.await;
        }
        raft_shutdown
    }
}

#[cfg(test)]
fn map_client_write_error(
    err: RaftError<RootRangeTypeConfig, ClientWriteError<RootRangeTypeConfig>>,
) -> OpenDbError {
    if let Some(forward) = err.forward_to_leader() {
        return OpenDbError::NotLeader {
            leader_id: forward.leader_id,
            leader_addr: forward.leader_node.as_ref().map(|node| node.addr.clone()),
        };
    }

    OpenDbError::Storage(format!("root range raft client_write failed: {err}"))
}

fn root_range_raft_config(snapshot_config: &SnapshotConfig) -> OpenDbResult<Config> {
    // Design §12 (09f-2): the operator arm (`build_configured`) arms
    // `SnapshotPolicy::LogsSinceLast(log_threshold)`; without it the policy
    // stays `Never`. Build admission still gates spawning through the
    // §10.1 effective predicate at Case 3 — openraft's policy trigger only
    // reaches `try_create_snapshot_builder(false)`, which defers while
    // inactive (§6.3 Case 3).
    let snapshot_policy = if snapshot_config.snapshots_permitted && snapshot_config.build_configured
    {
        SnapshotPolicy::LogsSinceLast(snapshot_config.log_threshold)
    } else {
        SnapshotPolicy::Never
    };
    Config {
        cluster_name: "opendb-root-range".to_string(),
        snapshot_policy,
        snapshot_max_chunk_size: snapshot_config.chunk_bytes as u64,
        max_in_snapshot_log_to_keep: snapshot_config.keep_logs,
        ..Config::default()
    }
    .validate()
    .map_err(|err| OpenDbError::Storage(format!("invalid root range raft config: {err}")))
}

fn response_for_entry(entry: &RootRangeEntry) -> RootRangeResponse {
    match &entry.payload {
        EntryPayload::Normal(_) => RootRangeResponse::Applied,
        EntryPayload::Blank | EntryPayload::Membership(_) => RootRangeResponse::Noop,
    }
}

#[cfg(feature = "test-forward-auth")]
pub struct FixtureStoreLockGuard(#[allow(dead_code)] OwnedMutexGuard<RootRangeRaftStoreState>);

#[derive(Clone, Debug)]
struct SharedRaftLogStore(Arc<tokio::sync::Mutex<RootRangeRaftStoreState>>);

impl SharedRaftLogStore {
    fn new(state: RootRangeRaftStoreState) -> Self {
        Self(Arc::new(tokio::sync::Mutex::new(state)))
    }
}

/// RAII loan on one lent generation (design section 5.3): holds an
/// `Arc` to the generation's loan counter so `Drop` decrements it
/// without awaiting the store mutex. Unlinking never happens in
/// `Drop`; a retired generation whose count reaches zero becomes
/// unlink-eligible at the next selection sweep under the store mutex.
#[derive(Debug)]
struct SnapshotLoan {
    counter: Arc<AtomicUsize>,
}

impl SnapshotLoan {
    fn release(counter: &AtomicUsize) {
        loop {
            let current = counter.load(Ordering::SeqCst);
            if current == 0 {
                return;
            }
            if counter
                .compare_exchange_weak(current, current - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }
}

impl Drop for SnapshotLoan {
    fn drop(&mut self) {
        Self::release(&self.counter);
    }
}

/// Transfers exclusive ownership of `append_entries_install_gate` into
/// `SnapshotFile` so the write lock is held ONLY across the pre-core
/// `with_raft_state` -> `FollowingHandler::install_full_snapshot` TOCTOU
/// window and released immediately on entry to
/// `RaftStateMachine::install_snapshot` (before I1-I4 decode/fsync).
/// `Drop` guarantees the epoch bump and guard release even when openraft
/// skips `install_snapshot` (UNVERIFIED-4 `L_s <= local_committed`,
/// higher-vote rejection, or shutdown).
struct InstallGateRelease {
    guard: Option<tokio::sync::OwnedRwLockWriteGuard<()>>,
    epoch: Arc<AtomicU64>,
}

impl InstallGateRelease {
    fn new(guard: tokio::sync::OwnedRwLockWriteGuard<()>, epoch: Arc<AtomicU64>) -> Self {
        Self {
            guard: Some(guard),
            epoch,
        }
    }

    fn release(&mut self) {
        if let Some(guard) = self.guard.take() {
            self.epoch.fetch_add(1, Ordering::SeqCst);
            drop(guard);
        }
    }
}

impl Drop for InstallGateRelease {
    fn drop(&mut self) {
        self.release();
    }
}

/// Temporarily pauses follower self-elections while `install_full_snapshot`
/// runs, restoring the prior `is_elect_enabled()` state on exit.
///
/// Trade-off vs etcd's documented large-snapshot behaviour:
/// etcd documents that applying a large snapshot blocks Raft message
/// handling past the election timeout and advises operators to raise
/// `--election-timeout` or rely on Pre-Vote so the installing follower
/// does not disrupt the active leader. In `openraft 0.10.2`,
/// `enable_pre_vote` defaults to `false` (`config.rs:85`) and
/// `FollowingHandler::install_full_snapshot` enqueues
/// `Command::PurgeLog { upto }` gated on `Condition::Snapshot { log_id }`
/// at the head of `EngineOutput::commands` (`command.rs:439`,
/// `engine_output.rs:95`). Even after releasing `append_entries_install_gate`
/// upon SM entry, openraft postpones the `Command::Respond` of any heartbeat
/// arriving mid-install behind that `PurgeLog`, and `HeartbeatWorker` keeps
/// at most one heartbeat in flight until its reply arrives
/// (`heartbeat/worker.rs:32`, `heartbeat_send.rs:83-88`). Consequently an
/// install slower than `leader_lease + election_timeout` (~450-600 ms under
/// default 50 ms / 150-300 ms timers) would still expire the follower's
/// election timer and trigger a disruptive term-bumping election. Pausing
/// `runtime_config().elect(false)` solely on the installing follower for
/// the duration of `install_full_snapshot` avoids inflating cluster-wide
/// failover timeouts while keeping the voter able to grant votes to a
/// legitimate higher-term candidate if the leader actually fails mid-install
/// (`runtime_config_handle.rs:102-104`).
struct InstallElectionPause<'a> {
    raft: &'a Raft<RootRangeTypeConfig, RootRangeRaftStateMachine>,
    restore_elect: bool,
}

impl<'a> InstallElectionPause<'a> {
    fn enter(raft: &'a Raft<RootRangeTypeConfig, RootRangeRaftStateMachine>) -> Self {
        let was_enabled = raft.runtime_config().is_elect_enabled();
        if was_enabled {
            raft.runtime_config().elect(false);
        }
        Self {
            raft,
            restore_elect: was_enabled,
        }
    }

    fn restore(mut self) {
        if self.restore_elect {
            self.restore_elect = false;
            self.raft.runtime_config().elect(true);
        }
    }
}

impl Drop for InstallElectionPause<'_> {
    fn drop(&mut self) {
        if self.restore_elect {
            self.restore_elect = false;
            self.raft.runtime_config().elect(true);
        }
    }
}

/// The `SnapshotData` handle on all three sites (design section 5.3):
/// forwards `AsyncRead + AsyncWrite + AsyncSeek + Unpin` to the inner
/// file, positioned at offset 0 when lent for reading. `loan` is
/// `Some` for a lent generation and `None` for receiver staging
/// (lot 09e). Every lend path opens the file while holding the store
/// mutex with the loan already incremented (see
/// `SnapshotGeneration::lend`), so unlink can never race an open.
struct SnapshotFile {
    file: fs::File,
    loan: Option<SnapshotLoan>,
    /// Present only for receiver-staged snapshots handed into
    /// `install_full_snapshot` (design §§5.3, 8.2/8.3 I2); `None` for
    /// lent local generations.
    staging_path: Option<PathBuf>,
    /// Gate admission captured once by the receiver right before calling
    /// `raft.install_full_snapshot`: once admitted, `install_snapshot`
    /// never returns `Err` for a later runtime gate flip (Rule S-8).
    install_permitted: bool,
    /// Exclusive pre-core `AppendEntries` gate transferred from the
    /// receiver and released immediately on `install_snapshot` entry
    /// (or on drop if openraft skips SM install).
    install_gate: Option<InstallGateRelease>,
}

impl SnapshotFile {
    #[cfg(test)]
    fn from_file(file: fs::File) -> Self {
        Self {
            file,
            loan: None,
            staging_path: None,
            install_permitted: false,
            install_gate: None,
        }
    }

    #[cfg(test)]
    fn from_staging(file: fs::File, staging_path: PathBuf) -> Self {
        Self {
            file,
            loan: None,
            staging_path: Some(staging_path),
            install_permitted: false,
            install_gate: None,
        }
    }
}

impl Debug for SnapshotFile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SnapshotFile")
            .field("file", &self.file)
            .field("loaned", &self.loan.is_some())
            .field("staged", &self.staging_path.is_some())
            .field("install_permitted", &self.install_permitted)
            .field("install_gate_held", &self.install_gate.is_some())
            .finish()
    }
}

impl AsyncRead for SnapshotFile {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().file).poll_read(context, buffer)
    }
}

impl AsyncWrite for SnapshotFile {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().file).poll_write(context, buffer)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().file).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().file).poll_shutdown(context)
    }
}

impl AsyncSeek for SnapshotFile {
    fn start_seek(self: Pin<&mut Self>, position: std::io::SeekFrom) -> std::io::Result<()> {
        Pin::new(&mut self.get_mut().file).start_seek(position)
    }

    fn poll_complete(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<u64>> {
        Pin::new(&mut self.get_mut().file).poll_complete(context)
    }
}

/// One locally built snapshot generation (design section 5.3). The
/// registry is in-memory only in lot 09b. `loans` is the shared
/// drop-decremented counter every lent `SnapshotFile` releases;
/// a superseded generation stays registered (and its file on disk)
/// until its loans drain and a selection sweep reaps it.
#[derive(Clone, Debug)]
struct SnapshotGeneration {
    meta: RootRangeSnapshotMeta,
    path: PathBuf,
    loans: Arc<AtomicUsize>,
    /// Encoded file size in bytes, captured at registration (B5 or
    /// install I2) for the §10.3 `/status` `snapshot.bytes` field.
    bytes: u64,
}

impl SnapshotGeneration {
    fn loan_count(&self) -> usize {
        self.loans.load(Ordering::SeqCst)
    }

    /// Lend this generation for reading. The caller must hold the
    /// store mutex: the loan is incremented first, the `std::fs::File`
    /// is opened while still under the lock, and an open failure rolls
    /// the increment back before the error propagates. No path opens
    /// by path after releasing the mutex, so a concurrent selection
    /// change can never unlink the target first (the r1 `ENOENT`
    /// race) — and a failure here is a genuine storage failure
    /// (Rule S-8), never a lifecycle artifact.
    fn lend(&self) -> Result<SnapshotFile, std::io::Error> {
        self.loans.fetch_add(1, Ordering::SeqCst);
        let opened = std::fs::File::open(&self.path).map_err(|error| {
            SnapshotLoan::release(&self.loans);
            storage_io_error(format!(
                "open snapshot generation {}: {error}",
                self.path.display()
            ))
        })?;
        Ok(SnapshotFile {
            file: fs::File::from_std(opened),
            loan: Some(SnapshotLoan {
                counter: Arc::clone(&self.loans),
            }),
            staging_path: None,
            install_permitted: false,
            install_gate: None,
        })
    }
}

/// A finished background build waiting for openraft to take it
/// (design section 6.3 case 1): only the meta and the generation
/// index cross over; the file itself is lent under the store mutex
/// at handoff time.
#[derive(Clone, Debug)]
struct CompletedSnapshot {
    meta: RootRangeSnapshotMeta,
    generation_index: u64,
}

#[derive(Clone, Debug)]
struct RootRangeRaftStore {
    state: SharedRaftLogStore,
    /// Shared runtime snapshot gates and transfer knobs (design §§9.2, 10.1).
    policy: Arc<SnapshotRuntimePolicy>,
    /// Diagnostics-only builder identity stamped into snapshot headers;
    /// the harness sets its own node id after open.
    builder_node_id: u64,
    /// Fired under the store mutex when the completed slot is taken
    /// (design section 6.3 B6); the harness forwarder waits on it.
    completed_drained: Arc<Notify>,
    /// Fired when a background build populates the completed slot (B5),
    /// so the idle forwarder wakes immediately instead of polling rapidly.
    completed_ready: Arc<Notify>,
    /// Fired when the byte-watchdog flag is set or cleared (section
    /// 6.3 B6); the forwarder waits on it alongside the predicate loop.
    watchdog_notify: Arc<Notify>,
    /// Counts Case-3 deferrals caused by inactive build admission (design
    /// §6.3 / ODB-RAFT-17 R-5), so callers and tests observe deferral
    /// directly without polling or overwriting `snapshot_last_error`.
    snapshot_build_inactive_deferrals: Arc<AtomicU64>,
    /// Wakes the D-9 capability prober when `apply()` or `install_snapshot()`
    /// updates `last_membership` (ODB-RAFT-17 R-1).
    membership_applied_notify: Arc<Notify>,
    /// Test parking gate only (section 12 rework item 3): the
    /// background task may hold it in test builds so tests can park a
    /// build before encoding. It is not the production build slot —
    /// that is the `snapshot_build_running` flag under the store
    /// mutex — and production builds compile neither field.
    #[cfg(any(test, feature = "test-forward-auth"))]
    snapshot_build_gate: Arc<tokio::sync::Mutex<()>>,
    #[cfg(any(test, feature = "test-forward-auth"))]
    snapshot_build_parked: Arc<AtomicBool>,
    /// Test-only staged-size cap for the background encode (section
    /// 12 failure test (a)); `0` is unlimited. Production builds have
    /// no cap until the section 10 config lands in lot 09f.
    #[cfg(any(test, feature = "test-forward-auth"))]
    snapshot_test_max_bytes: Arc<AtomicU64>,
    /// Test-only B5 persist failure injection (design section 12 lot
    /// 09c acceptance): `0` disables, `1` fails the selection persist
    /// before the rename, `2` reports a directory-sync failure after
    /// the rename committed. Consumed (reset to `0`) by the first B5
    /// persist that observes it.
    #[cfg(any(test, feature = "test-forward-auth"))]
    snapshot_test_persist_fail_mode: Arc<AtomicU8>,
    /// Test-only purge persist failure injection (design section 12
    /// lot 09d): `0` disables, `1` fails the P2 persist before the
    /// rename, `2` reports a directory-sync failure after the rename
    /// committed. Consumed by the first purge persist that sees it.
    #[cfg(any(test, feature = "test-forward-auth"))]
    purge_test_persist_fail_mode: Arc<AtomicU8>,
    /// Test-only rotation persist failure injection: `1` fails the
    /// W4 closing persist before its rename, `2` reports a
    /// directory-sync failure after it. Either side must set
    /// `apply_failed` (design section 7.3 W4).
    #[cfg(any(test, feature = "test-forward-auth"))]
    rotation_test_persist_fail_mode: Arc<AtomicU8>,
    /// Test-only W2 verify-mismatch injection: the next rotation
    /// treats its staging-copy verification as failed before the
    /// WAL rename (the F-9 forced pre-rename failure cell).
    #[cfg(any(test, feature = "test-forward-auth"))]
    rotation_test_fail_verify: Arc<AtomicBool>,
    /// Test-only install crash-point injection (design §8.3, §12 09e):
    /// `0` none, `1` abort right after I2 (generation durable, state untouched),
    /// `2` abort right after I4.1 (intent durable, old WAL intact),
    /// `3` abort right after I4.2 (empty WAL renamed, closing persist missing).
    #[cfg(any(test, feature = "test-forward-auth"))]
    install_test_crash_stage: Arc<AtomicU8>,
    /// Test-only I4.3 closing-persist failure injection: `1` fails
    /// before rename, `2` reports post-rename dir-sync failure. Either
    /// side must set `apply_failed` (design §8.3 I4.3).
    #[cfg(any(test, feature = "test-forward-auth"))]
    install_test_persist_fail_mode: Arc<AtomicU8>,
    /// Test-only counter of `RaftStateMachine::install_snapshot` calls
    /// (pins UNVERIFIED-4 against the real openraft core).
    #[cfg(any(test, feature = "test-forward-auth"))]
    install_snapshot_calls: Arc<AtomicU64>,
    #[cfg(test)]
    install_sm_pause: Arc<tokio::sync::Mutex<()>>,
    #[cfg(test)]
    install_sm_entered: Arc<Notify>,
    #[cfg(any(test, feature = "test-forward-auth"))]
    apply_gate: Arc<tokio::sync::Mutex<()>>,
    /// Event-driven notification fired when the capability prober updates
    /// peer probe results or commits a latch update.
    prober_state_notify: Arc<Notify>,
    #[cfg(test)]
    try_create_snapshot_builder_calls: Arc<AtomicU64>,
    #[cfg(test)]
    snapshot_build_spawns: Arc<AtomicU64>,
}

// openraft 0.10 removed `RaftStorage` and its `Adaptor`: an application implements the log
// storage and the state machine separately and hands both to `Raft::new()`. The root range keeps
// its single persisted state (`raft-state.json`) behind one mutex, and the two adapters below read
// and write the same `RootRangeRaftStoreState`. Nothing about what is stored, or in which order,
// changes; only which trait each method is reached through.
#[derive(Clone, Debug)]
struct RootRangeRaftLogStore {
    store: RootRangeRaftStore,
}

impl RootRangeRaftLogStore {
    fn new(store: RootRangeRaftStore) -> Self {
        Self { store }
    }
}

type RootRangeRaftStateMachine = RootRangeRaftStore;

#[derive(Debug)]
struct RootRangeRaftStoreState {
    root_range: Arc<RootRange>,
    state_path: PathBuf,
    logs: RetainedLog,
    vote: Option<RootRangeVote>,
    committed: Option<RootRangeLogId>,
    last_applied: Option<RootRangeLogId>,
    last_membership: StoredMembershipOf<RootRangeTypeConfig>,
    /// Last `(previous_membership_log_id, new_membership_log_id)` transition
    /// recorded by `RaftStateMachine::apply()` (design §9.2, ODB-RAFT-17 R-1).
    /// Cleared on restart (`load`) and on `install_snapshot`.
    last_applied_membership_transition: Option<(Option<RootRangeLogId>, RootRangeLogId)>,
    /// Persisted selection record (design §7.1): `Some` only in a v3
    /// document, together with `snapshot_base`. The builder's B5 step is
    /// the only writer (lot 09c); startup validates the pair before any
    /// mutation (Rule S-3).
    current_snapshot: Option<RootRangeSnapshotMeta>,
    /// v3 selection base duplicating the snapshot header (design §7.1).
    /// `Some` exactly when `current_snapshot` is `Some`.
    snapshot_base: Option<SnapshotBase>,
    /// What has actually been rotated out of `commit.wal` (design
    /// section 7.1): `Some` only after the first successful WAL
    /// rotation (lot 09d) or snapshot install (lot 09e). Kept
    /// separate from `snapshot_base` so successive snapshots compose:
    /// after rotating at `L_1` and selecting `L_2`, the unrotated
    /// middle is `snapshot_base.wal_abs_offset - wal_base.wal_abs_offset`.
    wal_base: Option<WalBase>,
    /// Document version `persist()` writes: 2 until a snapshot is first
    /// selected (lazy v3, design §9.2), then 3. A store loaded from a v3
    /// document keeps writing v3.
    store_version: u16,
    /// WAL generation watermark (design §7.1): loads as 1 before any
    /// rotation and is written in every v3 document. Incremented on
    /// every WAL replacement (rotation's final persist here, install
    /// in lot 09e, R0' adoption at startup); generation 0 is never
    /// published.
    wal_generation: u64,
    /// In-memory generation registry (lot 09b only): generations by
    /// covered log index, the current pointer, and build failures.
    snapshot_generations: BTreeMap<u64, SnapshotGeneration>,
    current_snapshot_index: Option<u64>,
    last_built_duration_ms: Option<u64>,
    snapshot_build_failures: u64,
    snapshot_last_error: Option<String>,
    /// WAL rotation alarm (design section 7.2 P3 / F-9): pre-rename
    /// rotation failures are counted here and never returned from
    /// `purge()`; the `/status` surfacing lands with lot 09f
    /// observability, the store fields are the alarm state meanwhile.
    rotation_failures: u64,
    rotation_last_error: Option<String>,
    /// Store-owned single build slot (design sections 6.1, 6.3): true
    /// from the case-3 spawn until the background task completes,
    /// fails, or loses the supersede race. Guarded by this mutex so
    /// `try_create_snapshot_builder(false)` never awaits a build mutex.
    snapshot_build_running: bool,
    /// Finished background build not yet taken by openraft (section
    /// 6.3 case 1). Populated only by background builds, with the
    /// build flag cleared in the same lock hold.
    completed_snapshot: Option<CompletedSnapshot>,
    /// Coalesced byte-watchdog request (section 6.1). Lot 09b keeps
    /// Coalesced byte-watchdog request (design §6.1). Set edge-triggered in
    /// `apply()` when retained-log + WAL-suffix bytes since the armed level
    /// cross the configured threshold; consumed on Case-3 spawn, on an
    /// active preflight failure, or when B5's selection covers the request.
    /// Case 3 preserves the flag while builds are inactive (§6.3, §9.2).
    watchdog_pending: bool,
    /// Application byte-watchdog threshold in bytes (design §6.1, §10):
    /// `0` disables byte requests only. Armed from `SnapshotConfig` in
    /// 09f-2 when the operator arm is on.
    snapshot_byte_threshold: u64,
    /// Watchdog armed level in bytes since the last selection (design
    /// §6.1): initially one threshold past `L_s`; after a background build
    /// failure, re-armed one threshold past the failure-point byte count so
    /// a doomed encode is not respawned by every subsequent `apply()`.
    /// `0` means "armed at the selection point" (no failure re-arm active).
    watchdog_armed_level: u64,
    /// Arm-fired marker for `watchdog_armed_level` (design §§6.1, 6.3):
    /// set once when the armed level crosses or when a build spawns so
    /// subsequent `apply()` calls during an encode do not re-set
    /// `watchdog_pending` on every entry. Cleared on failure re-arm (once
    /// `watchdog_armed_level` advances one threshold past the failure
    /// point), on B5 settle when bytes since the new `L_s` are below the
    /// threshold, on install, or when `already_covered` consumes a request.
    watchdog_arm_fired: bool,
    /// Log-count activation request (design §9.2 Activation, 09f-2): set on
    /// each false→true transition of `snapshot_build_enabled()` when
    /// `next(last_applied) >= next(selected.last_log_id) + N`; consumed on
    /// Case-3 spawn or when B5's selection still leaves fewer than `N`
    /// entries. Survives a dropped trigger while `BuildSnapshotDone(None)`
    /// is queued; B6 retries until the store consumes it.
    activation_pending: bool,
    /// Apply-lag recheck flag (design §9.2 Activation): set on a
    /// false→true activation edge when only the committed prefix meets
    /// `next(committed) >= next(selected) + N` while `last_applied` still
    /// lags; `apply()` rechecks on publish until apply catches up.
    activation_recheck_on_publish: bool,
    /// Entry-count threshold `N` from `SnapshotPolicy::LogsSinceLast(N)`
    /// (design §10.1), mirrored into the store for the §9.2 activation
    /// check. `0` when the policy is `Never`.
    snapshot_log_threshold: u64,
    last_purged_log_id: Option<RootRangeLogId>,
    applied_normal_count: usize,
    /// Published WAL byte boundary `W` (design §3.4 S5). `None` only
    /// before the first tuple is published on a brand-new store.
    applied_wal_len: Option<u64>,
    /// Deterministic apply rejections keyed by full log ID (§3.4 S2/S4).
    rejections: BTreeMap<String, String>,
    published: watch::Sender<PublishedPrefix>,
    apply_failed: bool,
}

/// v3 selection base (design §7.1): duplicates the selected snapshot's
/// header on purpose, so startup can cross-check header against selection
/// before decoding any section. `wal_abs_offset` is the *absolute* WAL
/// boundary at `L_s` (design §6.2; with no rotation yet it coincides with
/// the file-relative length). Node-local accounting only: never
/// transferred with the snapshot file.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotBase {
    generation_index: u64,
    applied_normal_count: u64,
    wal_abs_offset: u64,
    tail_tx_id: Option<u64>,
    tail_ts: Option<u64>,
    last_split: Option<u64>,
    last_merge: Option<u64>,
    next_table_generation: u64,
    bootstrap_replica_node_ids: Vec<OpenDbRaftNodeId>,
}

/// v3 rotated-out WAL base (design §7.1): what has actually been rotated
/// out of `commit.wal`, written by rotation's final persist (W4) and
/// validated against the selection at startup before any mutation.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WalBase {
    log_id: RootRangeLogId,
    applied_normal_count: u64,
    wal_abs_offset: u64,
}

/// v3 rotation intent record (design §7.1, steps W3-W4): persisted
/// before the WAL rename and resolved in memory at startup (R0').
/// `new_wal_base` is required: W3 always writes the base to adopt on
/// the renamed-WAL arm.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PendingWalRotation {
    from_wal_len: u64,
    suffix_len: u64,
    new_wal_base: WalBase,
}

/// v3 snapshot-install intent record (design §7.1, step I4; lot 09e).
/// Lot 09c never writes a non-null value and startup refuses one, so the
/// field is format-complete without implementing install.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PendingSnapshotInstall {
    meta: RootRangeSnapshotMeta,
    snapshot_base: SnapshotBase,
    old_wal_len: u64,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct PersistedRootRangeRaftStoreState<Logs = BTreeMap<u64, RootRangeEntry>> {
    version: u16,
    logs: Logs,
    vote: Option<RootRangeVote>,
    committed: Option<RootRangeLogId>,
    last_applied: Option<RootRangeLogId>,
    last_membership: StoredMembershipOf<RootRangeTypeConfig>,
    current_snapshot: Option<RootRangeSnapshotMeta>,
    last_purged_log_id: Option<RootRangeLogId>,
    applied_normal_count: usize,
    /// v2 only; absent in v1 documents (migration derives it, R1).
    /// Format v2 requires the field present and non-null.
    #[serde(default)]
    applied_wal_len: Option<u64>,
    /// v2 only; absent (empty) in v1 documents.
    #[serde(default)]
    rejections: Option<BTreeMap<String, String>>,
    /// v3 only; absent in v1/v2 documents. `skip_serializing_if` keeps a
    /// v2 document's key set byte-identical (lazy v3 writing, §9.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_base: Option<SnapshotBase>,
    /// v3 only; absent until the first WAL rotation (lot 09d), then
    /// always present in v3 documents thereafter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wal_base: Option<WalBase>,
    /// v3 only; written only when `version == 3` so v2 documents stay
    /// byte-identical (lazy v3 writing, §9.2; §7.1 wal_generation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wal_generation: Option<u64>,
    /// v3 only; null outside an in-flight WAL rotation (lot 09d).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_wal_rotation: Option<PendingWalRotation>,
    /// v3 only; null outside an in-flight snapshot install (lot 09e).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_snapshot_install: Option<PendingSnapshotInstall>,
}

impl<Logs> PersistedRootRangeRaftStoreState<Logs> {
    fn with_logs<NewLogs>(self, logs: NewLogs) -> PersistedRootRangeRaftStoreState<NewLogs> {
        PersistedRootRangeRaftStoreState {
            version: self.version,
            logs,
            vote: self.vote,
            committed: self.committed,
            last_applied: self.last_applied,
            last_membership: self.last_membership,
            current_snapshot: self.current_snapshot,
            last_purged_log_id: self.last_purged_log_id,
            applied_normal_count: self.applied_normal_count,
            applied_wal_len: self.applied_wal_len,
            rejections: self.rejections,
            snapshot_base: self.snapshot_base,
            wal_base: self.wal_base,
            wal_generation: self.wal_generation,
            pending_wal_rotation: self.pending_wal_rotation,
            pending_snapshot_install: self.pending_snapshot_install,
        }
    }
}

impl RootRangeRaftStore {
    #[cfg(test)]
    async fn open(root_range: Arc<RootRange>, data_dir: &Path) -> OpenDbResult<Self> {
        Self::open_with_policy(
            root_range,
            data_dir,
            Arc::new(SnapshotRuntimePolicy::new(
                SnapshotGates::default_for_build(),
            )),
        )
        .await
    }

    async fn open_with_policy(
        root_range: Arc<RootRange>,
        data_dir: &Path,
        policy: Arc<SnapshotRuntimePolicy>,
    ) -> OpenDbResult<Self> {
        let snapshot_dir = data_dir.join("root-range");
        // Design §§8.6, 9.2 (D-9): validate `snapshot-cluster-version.json`
        // at the very top of `open_with_policy`, BEFORE
        // `RootRangeRaftStoreState::load`, even when snapshots are gated off.
        // Any unreadable or invalid latch aborts startup before WAL
        // truncation, state migration/writes, intent resolution, orphan
        // reclamation, publication, rotation or serving. Only absence means
        // unfinalized.
        let loaded_latch = load_and_validate_snapshot_cluster_latch(&snapshot_dir).await?;
        let state =
            RootRangeRaftStoreState::load(root_range, snapshot_dir.join(RAFT_STORE_FILE)).await?;
        // R3' (design §8.6): only after the selected state validated and
        // published in `load` may startup reclaim snapshot orphans —
        // staging files from interrupted builds (B2/B3 residue) and
        // unselected generations (crash between B4 and B5). A failed
        // validation returns before this point and leaves files untouched.
        let selected_snapshot_index = state.current_snapshot_index;
        reclaim_snapshot_orphans(&snapshot_dir, selected_snapshot_index).await?;
        policy.initialize_from_startup(loaded_latch, *state.last_membership.log_id());
        let store = Self {
            state: SharedRaftLogStore::new(state),
            policy,
            builder_node_id: 0,
            completed_drained: Arc::new(Notify::new()),
            completed_ready: Arc::new(Notify::new()),
            watchdog_notify: Arc::new(Notify::new()),
            snapshot_build_inactive_deferrals: Arc::new(AtomicU64::new(0)),
            membership_applied_notify: Arc::new(Notify::new()),
            #[cfg(any(test, feature = "test-forward-auth"))]
            snapshot_build_gate: Arc::new(tokio::sync::Mutex::new(())),
            #[cfg(any(test, feature = "test-forward-auth"))]
            snapshot_build_parked: Arc::new(AtomicBool::new(false)),
            #[cfg(any(test, feature = "test-forward-auth"))]
            snapshot_test_max_bytes: Arc::new(AtomicU64::new(0)),
            #[cfg(any(test, feature = "test-forward-auth"))]
            snapshot_test_persist_fail_mode: Arc::new(AtomicU8::new(0)),
            #[cfg(any(test, feature = "test-forward-auth"))]
            purge_test_persist_fail_mode: Arc::new(AtomicU8::new(0)),
            #[cfg(any(test, feature = "test-forward-auth"))]
            rotation_test_persist_fail_mode: Arc::new(AtomicU8::new(0)),
            #[cfg(any(test, feature = "test-forward-auth"))]
            rotation_test_fail_verify: Arc::new(AtomicBool::new(false)),
            #[cfg(any(test, feature = "test-forward-auth"))]
            install_test_crash_stage: Arc::new(AtomicU8::new(0)),
            #[cfg(any(test, feature = "test-forward-auth"))]
            install_test_persist_fail_mode: Arc::new(AtomicU8::new(0)),
            #[cfg(any(test, feature = "test-forward-auth"))]
            install_snapshot_calls: Arc::new(AtomicU64::new(0)),
            #[cfg(test)]
            install_sm_pause: Arc::new(tokio::sync::Mutex::new(())),
            #[cfg(test)]
            install_sm_entered: Arc::new(Notify::new()),
            #[cfg(any(test, feature = "test-forward-auth"))]
            apply_gate: Arc::new(tokio::sync::Mutex::new(())),
            prober_state_notify: Arc::new(Notify::new()),
            #[cfg(test)]
            try_create_snapshot_builder_calls: Arc::new(AtomicU64::new(0)),
            #[cfg(test)]
            snapshot_build_spawns: Arc::new(AtomicU64::new(0)),
        };
        // 09f-2 (design §6.1, §9.2, §10.1): arm the byte watchdog and the
        // log-count activation threshold from the operator-armed
        // `SnapshotConfig`. The byte threshold is armed only when the
        // operator arm is on (`build_configured`); `0` disables byte
        // requests only. The armed level starts at one threshold past the
        // current selection (reconstructed from retained bytes on startup
        // per §9.2 Activation). The log threshold mirrors
        // `SnapshotPolicy::LogsSinceLast(N)` for the §9.2 activation check.
        {
            let mut state = store.state.0.lock().await;
            let armed = store.policy.snapshot_build_configured();
            state.snapshot_byte_threshold = if armed {
                store.policy.byte_threshold()
            } else {
                0
            };
            state.snapshot_log_threshold = if armed {
                store.policy.log_threshold()
            } else {
                0
            };
            // Reconstruct the byte flag from retained bytes on startup
            // (§9.2 Activation): if the bytes since the current selection
            // already reach the armed level, the watchdog request is due.
            if state.snapshot_byte_threshold > 0 {
                let bytes_since = state.snapshot_bytes_since_selected();
                state.watchdog_armed_level = state.snapshot_byte_threshold;
                let crossed = bytes_since >= state.watchdog_armed_level;
                state.watchdog_pending = crossed;
                state.watchdog_arm_fired = crossed;
            }
            // Reconstruct the log-count activation request on startup
            // (§9.2 Activation): set `activation_pending` if
            // `next(last_applied) >= next(selected.last_log_id) + N`.
            if state.snapshot_log_threshold > 0 {
                let n = state.snapshot_log_threshold;
                let next_last_applied = state.last_applied.map(|id| id.index + 1).unwrap_or(0);
                let next_committed = state.committed.map(|id| id.index + 1).unwrap_or(0);
                let next_selected = state
                    .current_snapshot
                    .as_ref()
                    .and_then(|m| m.last_log_id)
                    .map(|id| id.index + 1)
                    .unwrap_or(0);
                let target_next = next_selected.saturating_add(n);
                if next_last_applied >= target_next {
                    state.activation_pending = true;
                } else if next_committed >= target_next {
                    state.activation_recheck_on_publish = true;
                }
            }
        }
        // R3' (design section 8.6): after the single durable persist,
        // attempt any due rotation as normal maintenance. The
        // outcome never fails startup: a pre-rename failure only
        // alarms, leaving the validated state exactly as recovered.
        {
            let mut state = store.state.0.lock().await;
            let _ = attempt_wal_rotation(&store, &mut state).await;
        }
        Ok(store)
    }
}

impl RootRangeRaftStore {
    /// Completed-slot predicate for the section 6.3 B6 forwarder loop.
    async fn has_completed_snapshot(&self) -> bool {
        self.state.0.lock().await.completed_snapshot.is_some()
    }

    /// Actionable-watchdog predicate for the section 6.3 B6 forwarder
    /// loop (design §6.3 B6, §9.2 Activation): requires
    /// `snapshot_build_enabled()` (the §10.1 effective predicate) and
    /// either a pending log-count activation request or an actionable
    /// byte-watchdog flag. The loop idles on both requests while builds
    /// are inactive.
    async fn has_watchdog_pending(&self) -> bool {
        if !self.policy.snapshot_build_enabled() {
            return false;
        }
        let state = self.state.0.lock().await;
        if state.snapshot_build_running {
            return false;
        }
        state.activation_pending || state.watchdog_pending_actionable()
    }

    /// §9.2 Activation (09f-2): sync the store-cached watchdog thresholds
    /// from the policy. The policy can change at runtime in
    /// test/fixture builds (`set_snapshot_gates`,
    /// `set_snapshot_build_configured`); production sets it once at
    /// startup. Called by the B6 forwarder on every pass so a runtime
    /// arm/disarm is reflected in the store state within one backoff
    /// cycle. When the byte threshold arms from 0, the armed level
    /// starts at one threshold past the current selection (design
    /// §6.1); a disarm clears only the corresponding pending flags so
    /// `byte_threshold == 0` never drops a log-count activation request.
    async fn sync_watchdog_thresholds(&self) {
        let armed = self.policy.snapshot_build_configured();
        let byte_threshold = if armed {
            self.policy.byte_threshold()
        } else {
            0
        };
        let log_threshold = if armed {
            self.policy.log_threshold()
        } else {
            0
        };
        let mut state = self.state.0.lock().await;
        if state.snapshot_byte_threshold == byte_threshold
            && state.snapshot_log_threshold == log_threshold
        {
            return;
        }
        let byte_changed = state.snapshot_byte_threshold != byte_threshold;
        state.snapshot_byte_threshold = byte_threshold;
        state.snapshot_log_threshold = log_threshold;
        if byte_threshold == 0 {
            state.watchdog_pending = false;
            state.watchdog_armed_level = 0;
            state.watchdog_arm_fired = false;
        } else if byte_changed {
            // Fresh arm or threshold update: arm at one threshold past
            // the current selection (design §6.1). `reconstruct_activation_pending`
            // below sets the pending flag if bytes already cross it.
            state.watchdog_armed_level = byte_threshold;
            state.watchdog_arm_fired = false;
        }
        if log_threshold == 0 {
            state.activation_pending = false;
            state.activation_recheck_on_publish = false;
        }
        drop(state);
        if byte_threshold > 0 || log_threshold > 0 {
            self.reconstruct_activation_pending().await;
        }
    }

    /// §9.2 Activation (09f-2): on a false→true transition of
    /// `snapshot_build_enabled()`, reconstruct the pending work under
    /// the store mutex — the byte flag from retained bytes and the
    /// log-count `activation_pending` request (or mark apply-lag recheck
    /// if only the committed prefix qualifies) — then wake the watchdog
    /// Notify so the B6 forwarder re-issues the trigger. Called by the
    /// forwarder loop on each detected edge; also mirrors the startup
    /// reconstruction in `open_with_policy`.
    async fn reconstruct_activation_pending(&self) {
        let mut state = self.state.0.lock().await;
        if state.snapshot_byte_threshold > 0 && !state.watchdog_pending && !state.watchdog_arm_fired
        {
            let armed = if state.watchdog_armed_level > 0 {
                state.watchdog_armed_level
            } else {
                state.snapshot_byte_threshold
            };
            if state.snapshot_bytes_since_selected() >= armed {
                state.watchdog_arm_fired = true;
                state.watchdog_pending = true;
            }
        }
        if state.snapshot_log_threshold > 0 && !state.activation_pending {
            let n = state.snapshot_log_threshold;
            let next_last_applied = state.last_applied.map(|id| id.index + 1).unwrap_or(0);
            let next_committed = state.committed.map(|id| id.index + 1).unwrap_or(0);
            let next_selected = state
                .current_snapshot
                .as_ref()
                .and_then(|m| m.last_log_id)
                .map(|id| id.index + 1)
                .unwrap_or(0);
            let target_next = next_selected.saturating_add(n);
            if next_last_applied >= target_next {
                state.activation_pending = true;
                state.activation_recheck_on_publish = false;
            } else if next_committed >= target_next {
                state.activation_recheck_on_publish = true;
            }
        }
        let woke = state.watchdog_pending || state.activation_pending;
        drop(state);
        if woke {
            self.watchdog_notify.notify_waiters();
        }
    }

    fn snapshot_test_max_bytes_value(&self) -> u64 {
        #[cfg(any(test, feature = "test-forward-auth"))]
        {
            self.snapshot_test_max_bytes.load(Ordering::SeqCst)
        }
        #[cfg(not(any(test, feature = "test-forward-auth")))]
        {
            0
        }
    }

    fn effective_snapshot_max_bytes(&self) -> u64 {
        let policy_max = self.policy.max_bytes();
        let test_max = self.snapshot_test_max_bytes_value();
        match (policy_max, test_max) {
            (0, t) => t,
            (p, 0) => p,
            (p, t) => p.min(t),
        }
    }

    /// Consume the test-only B5 persist failure injection (see the
    /// `snapshot_test_persist_fail_mode` field): `0` none, `1` fail
    /// before the rename, `2` fail after the rename committed.
    fn snapshot_test_persist_failure_mode_take(&self) -> u8 {
        #[cfg(any(test, feature = "test-forward-auth"))]
        {
            self.snapshot_test_persist_fail_mode
                .swap(0, Ordering::SeqCst)
        }
        #[cfg(not(any(test, feature = "test-forward-auth")))]
        {
            0
        }
    }

    /// Consume the test-only purge persist failure injection (see
    /// the `purge_test_persist_fail_mode` field).
    fn purge_test_persist_failure_mode_take(&self) -> u8 {
        #[cfg(any(test, feature = "test-forward-auth"))]
        {
            self.purge_test_persist_fail_mode.swap(0, Ordering::SeqCst)
        }
        #[cfg(not(any(test, feature = "test-forward-auth")))]
        {
            0
        }
    }

    /// Consume the test-only rotation persist failure injection.
    fn rotation_test_persist_failure_mode_take(&self) -> u8 {
        #[cfg(any(test, feature = "test-forward-auth"))]
        {
            self.rotation_test_persist_fail_mode
                .swap(0, Ordering::SeqCst)
        }
        #[cfg(not(any(test, feature = "test-forward-auth")))]
        {
            0
        }
    }

    /// Consume the test-only W2 verify-mismatch injection.
    fn rotation_test_fail_verify_take(&self) -> bool {
        #[cfg(any(test, feature = "test-forward-auth"))]
        {
            self.rotation_test_fail_verify.swap(false, Ordering::SeqCst)
        }
        #[cfg(not(any(test, feature = "test-forward-auth")))]
        {
            false
        }
    }

    /// Consume the test-only install crash-point injection (`1` after I2,
    /// `2` after I4.1, `3` after I4.2).
    fn install_test_crash_stage_take(&self) -> u8 {
        #[cfg(any(test, feature = "test-forward-auth"))]
        {
            self.install_test_crash_stage.swap(0, Ordering::SeqCst)
        }
        #[cfg(not(any(test, feature = "test-forward-auth")))]
        {
            0
        }
    }

    /// Consume the test-only I4.3 closing-persist failure injection
    /// (`1` pre-rename, `2` post-rename).
    fn install_test_persist_failure_mode_take(&self) -> u8 {
        #[cfg(any(test, feature = "test-forward-auth"))]
        {
            self.install_test_persist_fail_mode
                .swap(0, Ordering::SeqCst)
        }
        #[cfg(not(any(test, feature = "test-forward-auth")))]
        {
            0
        }
    }

    /// Record one snapshot build failure (design §6.1, §6.3 failure
    /// handling): every build-path error routes through here — the
    /// failure counter, `lastError`, the build-slot release, and the
    /// watchdog failure re-arm (one threshold past the failure-point
    /// byte count, so a doomed encode is retried as the log keeps
    /// growing instead of being respawned by every subsequent
    /// `apply()`). Openraft is never notified from this path.
    async fn record_snapshot_build_failure(&self, message: String) {
        let mut state = self.state.0.lock().await;
        state.snapshot_build_failures += 1;
        state.snapshot_last_error = Some(message);
        state.snapshot_build_running = false;
        // §6.1/§6.3 failure re-arm: clear pending flags and move the
        // watchdog's armed level one threshold past the failure-point
        // byte count, clearing `watchdog_arm_fired` so the flag stays
        // clear until the next armed crossing (no ENOSPC retry storm).
        state.watchdog_pending = false;
        state.activation_pending = false;
        state.activation_recheck_on_publish = false;
        if state.snapshot_byte_threshold > 0 {
            let failure_point_bytes = state.snapshot_bytes_since_selected();
            state.watchdog_armed_level =
                failure_point_bytes.saturating_add(state.snapshot_byte_threshold);
            state.watchdog_arm_fired = false;
        }
        drop(state);
        self.watchdog_notify.notify_waiters();
    }

    /// Lend the currently selected in-memory generation, if any.
    /// The open happens under the store mutex with the loan already
    /// incremented (see `SnapshotGeneration::lend`), so the returned
    /// handle can never race a selection-change unlink.
    async fn lend_current_snapshot(
        &self,
    ) -> Result<Option<(RootRangeSnapshotMeta, SnapshotFile)>, std::io::Error> {
        let state = self.state.0.lock().await;
        let Some(index) = state.current_snapshot_index else {
            return Ok(None);
        };
        let Some(generation) = state.snapshot_generations.get(&index) else {
            return Ok(None);
        };
        let file = generation.lend()?;
        Ok(Some((generation.meta.clone(), file)))
    }
}

/// Selection sweep (design sections 5.3, 6.3 B6): under the store
/// mutex, drop every retired generation whose loans have drained
/// from the registry and collect its path for unlink. The selected
/// generation is never reaped, and a generation with `loans > 0`
/// stays registered — never unlinked — until a later sweep finds it
/// drained. Callers unlink the collected paths after releasing the
/// mutex; no new lend can target them (they left the registry), and
/// existing handles are only dropped once drained, so the design
/// does not rely on POSIX unlink-of-open-file semantics.
fn reap_retired_generations(state: &mut RootRangeRaftStoreState) -> Vec<PathBuf> {
    let current = state.current_snapshot_index;
    let retired: Vec<u64> = state
        .snapshot_generations
        .iter()
        .filter(|(index, generation)| Some(**index) != current && generation.loan_count() == 0)
        .map(|(index, _)| *index)
        .collect();
    retired
        .into_iter()
        .map(|index| {
            state
                .snapshot_generations
                .remove(&index)
                .expect("reaped generation was just enumerated")
                .path
        })
        .collect()
}

async fn unlink_retired_generations(paths: Vec<PathBuf>) {
    for path in paths {
        let _ = fs::remove_file(path).await;
    }
}

impl RootRangeRaftStoreState {
    async fn load(root_range: Arc<RootRange>, state_path: PathBuf) -> OpenDbResult<Self> {
        let state_file = state_path.clone();
        let persisted = tokio::task::spawn_blocking(move || {
            let file = match std::fs::File::open(&state_file) {
                Ok(file) => file,
                Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
                Err(error) => {
                    return Err(storage_file_error(
                        &state_file,
                        "open retained state",
                        error,
                    ));
                }
            };
            RetainedLog::load(file)
                .map(Some)
                .map_err(|error| storage_file_error(&state_file, "decode retained state", error))
        })
        .await
        .map_err(|error| storage_file_error(&state_path, "read retained state task", error))??;

        match persisted {
            Some(persisted) => Self::from_persisted(root_range, state_path, persisted).await,
            None => {
                let existing_bytes = root_range.wal.byte_len().await?;
                if existing_bytes != 0 {
                    return Err(OpenDbError::Storage(format!(
                        "root range WAL has {existing_bytes} bytes but raft state {} is missing",
                        state_path.display()
                    )));
                }
                Ok(Self::new_empty(root_range, state_path))
            }
        }
    }

    async fn from_persisted(
        root_range: Arc<RootRange>,
        state_path: PathBuf,
        persisted: PersistedRootRangeRaftStoreState<RetainedLog>,
    ) -> OpenDbResult<Self> {
        if persisted.version != RAFT_STORE_VERSION
            && persisted.version != RAFT_STORE_VERSION_V1
            && persisted.version != RAFT_STORE_VERSION_V3
        {
            return Err(OpenDbError::Storage(format!(
                "unsupported root range raft state version {}, expected {} or {}",
                persisted.version, RAFT_STORE_VERSION, RAFT_STORE_VERSION_V3
            )));
        }
        let persisted_version = persisted.version;
        // Design §3.4 R1: validate the retained prefix, then R2 discard
        // the suffix, then R3 publish/migrate — all before serving.
        let recovery_root = Arc::clone(&root_range);
        let recovery_path = state_path.clone();
        let (recovery, mut persisted) = tokio::task::spawn_blocking(move || {
            let verified =
                validate_persisted_state_matches_wal(&recovery_root, &recovery_path, &persisted)?;
            Ok::<_, OpenDbError>((verified, persisted))
        })
        .await
        .map_err(|error| {
            storage_file_error(&state_path, "validate retained state task", error)
        })??;
        // R2': discard exactly the unverified suffix past the
        // verified candidate length (suffix-relative, design
        // section 8.6); intent/prefix bytes inside it are never
        // truncated away — only rotation removes them.
        root_range
            .wal
            .truncate_and_sync(recovery.verified_wal_len)
            .await?;
        let RecoveryOutcome {
            verified_wal_len,
            replay,
            wal_base: resolved_wal_base,
            wal_generation: resolved_generation,
            intent_resolved,
            adopted_install,
        } = recovery;

        let (
            last_applied,
            last_membership,
            current_snapshot,
            snapshot_base,
            last_purged_log_id,
            applied_normal_count,
            rejections,
            store_version,
        ) = if let Some(adopted) = adopted_install {
            persisted.logs.drop_prefix(adopted.last_applied.index);
            (
                Some(adopted.last_applied),
                adopted.meta.last_membership.clone(),
                Some(adopted.meta),
                Some(adopted.snapshot_base),
                Some(adopted.last_purged_log_id),
                adopted.applied_normal_count,
                BTreeMap::new(),
                RAFT_STORE_VERSION_V3,
            )
        } else {
            (
                persisted.last_applied,
                persisted.last_membership,
                persisted.current_snapshot,
                persisted.snapshot_base,
                persisted.last_purged_log_id,
                persisted.applied_normal_count,
                persisted.rejections.unwrap_or_default(),
                if persisted_version == RAFT_STORE_VERSION_V3 {
                    RAFT_STORE_VERSION_V3
                } else {
                    RAFT_STORE_VERSION
                },
            )
        };

        let mut state = Self {
            root_range,
            state_path,
            logs: persisted.logs,
            vote: persisted.vote,
            committed: persisted.committed,
            last_applied,
            last_membership,
            last_applied_membership_transition: None,
            current_snapshot,
            snapshot_base,
            wal_base: resolved_wal_base,
            store_version,
            wal_generation: resolved_generation,
            snapshot_generations: BTreeMap::new(),
            current_snapshot_index: None,
            last_built_duration_ms: None,
            snapshot_build_failures: 0,
            snapshot_last_error: None,
            rotation_failures: 0,
            rotation_last_error: None,
            snapshot_build_running: false,
            completed_snapshot: None,
            watchdog_pending: false,
            snapshot_byte_threshold: 0,
            watchdog_armed_level: 0,
            watchdog_arm_fired: false,
            activation_pending: false,
            activation_recheck_on_publish: false,
            snapshot_log_threshold: 0,
            last_purged_log_id,
            applied_normal_count,
            applied_wal_len: Some(verified_wal_len),
            rejections,
            published: watch::Sender::new(PublishedPrefix::default()),
            apply_failed: false,
        };
        // R1'(a) already validated the selected generation against the
        // selection above; restore it as the in-memory current generation
        // so `get_current_snapshot` lends it without a rebuild (design
        // §5.3, Rule S-3: the state file selected it, never the filename).
        if let (Some(meta), Some(base)) = (&state.current_snapshot, &state.snapshot_base) {
            let index = base.generation_index;
            let generation_path =
                snapshot_generation_path(&containing_dir(&state.state_path), index);
            let generation_bytes = fs::metadata(&generation_path)
                .await
                .map(|m| m.len())
                .unwrap_or(0);
            state.snapshot_generations.insert(
                index,
                SnapshotGeneration {
                    meta: meta.clone(),
                    path: generation_path,
                    loans: Arc::new(AtomicUsize::new(0)),
                    bytes: generation_bytes,
                },
            );
            state.current_snapshot_index = Some(index);
        }
        if persisted_version == RAFT_STORE_VERSION_V1 || intent_resolved {
            // R3': the single durable persist for v1 migration and
            // for R0' intent resolution (resolved selection/wal_base,
            // bumped generation only on the renamed-WAL arm, intent
            // cleared), before publishing.
            state.persist().await.map_err(|err| {
                OpenDbError::Storage(format!("persist migrated root range raft state: {err}"))
            })?;
        } else {
            let file = fs::File::open(&state.state_path)
                .await
                .map_err(|err| storage_file_error(&state.state_path, "open retained state", err))?;
            file.sync_all()
                .await
                .map_err(|err| storage_file_error(&state.state_path, "sync retained state", err))?;
            sync_directory(&state.state_path, containing_dir(&state.state_path)).await?;
        }
        let wal_generation = state.wal_generation;
        state
            .root_range
            .install_recovered_projection(replay, wal_generation, verified_wal_len)
            .await;
        state.publish();
        Ok(state)
    }

    fn new_empty(root_range: Arc<RootRange>, state_path: PathBuf) -> Self {
        Self {
            root_range,
            state_path,
            logs: RetainedLog::default(),
            vote: None,
            committed: None,
            last_applied: None,
            last_membership: StoredMembership::default(),
            last_applied_membership_transition: None,
            current_snapshot: None,
            snapshot_base: None,
            wal_base: None,
            store_version: RAFT_STORE_VERSION,
            wal_generation: 1,
            snapshot_generations: BTreeMap::new(),
            current_snapshot_index: None,
            last_built_duration_ms: None,
            snapshot_build_failures: 0,
            snapshot_last_error: None,
            rotation_failures: 0,
            rotation_last_error: None,
            snapshot_build_running: false,
            completed_snapshot: None,
            watchdog_pending: false,
            snapshot_byte_threshold: 0,
            watchdog_armed_level: 0,
            watchdog_arm_fired: false,
            activation_pending: false,
            activation_recheck_on_publish: false,
            snapshot_log_threshold: 0,
            last_purged_log_id: None,
            applied_normal_count: 0,
            applied_wal_len: Some(0),
            rejections: BTreeMap::new(),
            published: watch::Sender::new(PublishedPrefix::default()),
            apply_failed: false,
        }
    }

    fn publish(&self) {
        self.published.send_replace(PublishedPrefix {
            last_applied: self.last_applied,
            records: self.applied_normal_count as u64,
            wal_len: self.applied_wal_len.expect("verified WAL boundary"),
            wal_generation: self.wal_generation,
            base_log_id: self.wal_base.as_ref().map(|wal_base| wal_base.log_id),
            base_records: self
                .wal_base
                .as_ref()
                .map(|wal_base| wal_base.applied_normal_count)
                .unwrap_or(0),
        });
    }

    /// Absolute WAL offset where the active file starts (design
    /// section 7.1): `wal_base.wal_abs_offset`, or 0 before the
    /// first rotation. The absolute applied position is this plus
    /// the file-relative `applied_wal_len`.
    fn wal_base_abs_offset(&self) -> u64 {
        self.wal_base
            .as_ref()
            .map(|wal_base| wal_base.wal_abs_offset)
            .unwrap_or(0)
    }

    /// The document `persist()` would write for the current in-memory
    /// fields. B5 builds its candidate selection document from this and
    /// overrides the selection fields, so the candidate and a normal
    /// persist can never disagree on the shared shape. Lazy v3 writing
    /// (design §9.2): the version is v3 only once a snapshot is selected
    /// (or the loaded document already was v3), and `wal_generation` is
    /// projected to `None` while the document is v2 so its key set stays
    /// byte-identical to a pre-snapshot binary's.
    fn persisted_document(&self) -> PersistedRootRangeRaftStoreState<RetainedLog> {
        self.persisted_document_with(
            self.logs.clone(),
            self.rejections.clone(),
            self.last_purged_log_id,
        )
    }

    /// Candidate-document builder for purge (design section 7.2 P2):
    /// the current document with the retained log, rejection map and
    /// purge point overridden, so a candidate-first persist never
    /// mutates in-memory state before the write succeeds.
    fn persisted_document_with(
        &self,
        logs: RetainedLog,
        rejections: BTreeMap<String, String>,
        last_purged_log_id: Option<RootRangeLogId>,
    ) -> PersistedRootRangeRaftStoreState<RetainedLog> {
        let version = if self.snapshot_base.is_some() {
            RAFT_STORE_VERSION_V3
        } else {
            self.store_version
        };
        PersistedRootRangeRaftStoreState {
            version,
            logs,
            vote: self.vote,
            committed: self.committed,
            last_applied: self.last_applied,
            last_membership: self.last_membership.clone(),
            current_snapshot: self.current_snapshot.clone(),
            last_purged_log_id,
            applied_normal_count: self.applied_normal_count,
            applied_wal_len: self.applied_wal_len,
            rejections: Some(rejections),
            snapshot_base: self.snapshot_base.clone(),
            wal_base: self.wal_base.clone(),
            wal_generation: if version == RAFT_STORE_VERSION_V3 {
                Some(self.wal_generation)
            } else {
                None
            },
            pending_wal_rotation: None,
            pending_snapshot_install: None,
        }
    }

    async fn persist(&mut self) -> Result<(), std::io::Error> {
        if self.apply_failed {
            return Err(storage_io_error(
                "Raft apply failed and the store requires recovery",
            ));
        }
        let persisted = self.persisted_document();

        // openraft 0.10 storage methods return an `io::Error` and add the error subject and verb
        // themselves, so the message here names the state file only.
        self.logs = write_state_file_atomic(&self.state_path, move |file| {
            RetainedLog::write_state(file, persisted)
        })
        .await
        .map_err(storage_io_error)?;
        Ok(())
    }

    fn last_log_id(&self) -> Option<RootRangeLogId> {
        self.logs.last_id().or(self.last_purged_log_id)
    }

    /// Actionable watchdog work (design §6.1, §6.3 B6): the flag is
    /// set and the byte threshold is nonzero. The §10.1 effective
    /// predicate (`snapshot_build_enabled()`) is checked by the caller
    /// (`has_watchdog_pending()`), not here, so the flag survives
    /// inactive Case-3 deferrals (§6.3 Case 3 preserves it).
    fn watchdog_pending_actionable(&self) -> bool {
        self.watchdog_pending && self.snapshot_byte_threshold > 0
    }

    /// Record one rotation alarm (design section 7.2 P3 / F-9):
    /// pre-rename failures count here and never reach `purge()`'s
    /// caller; post-intent failures additionally freeze the store
    /// at the call site.
    fn record_rotation_failure(&mut self, message: String) {
        self.rotation_failures += 1;
        self.rotation_last_error = Some(message);
    }

    /// Bytes since the snapshot pinned at `wal_abs_at_snapshot`:
    /// retained-log bytes plus the WAL suffix (`applied_wal_len - wal_unrotated`,
    /// design §§6.1, 7.1). Uses `wal_unrotated = wal_abs_at_snapshot - wal_base_abs_offset`
    /// so WAL suffix accounting stays accurate after WAL rotation resets
    /// `applied_wal_len` to file-relative offsets.
    fn snapshot_bytes_since(&self, wal_abs_at_snapshot: u64) -> u64 {
        let wal_unrotated = wal_abs_at_snapshot.saturating_sub(self.wal_base_abs_offset());
        let wal_suffix = self
            .applied_wal_len
            .unwrap_or(0)
            .saturating_sub(wal_unrotated);
        let covered_index = self
            .current_snapshot
            .as_ref()
            .and_then(|m| m.last_log_id)
            .map(|id| id.index)
            .unwrap_or(0);
        let retained_bytes = self.logs.bytes_after(covered_index);
        wal_suffix.saturating_add(retained_bytes)
    }

    fn snapshot_bytes_since_selected(&self) -> u64 {
        let selected_wal_abs = self
            .snapshot_base
            .as_ref()
            .map(|b| b.wal_abs_offset)
            .unwrap_or(0);
        self.snapshot_bytes_since(selected_wal_abs)
    }

    fn already_applied(&self, log_id: RootRangeLogId) -> bool {
        self.last_applied
            .map(|last_applied| last_applied >= log_id)
            .unwrap_or(false)
    }

    /// Design §3.4 S1–S5 for one normal entry. S2 validates purely
    /// against the prefix at `A`; S3 appends and syncs the WAL group;
    /// S4 persists `last_applied`, the new `A,W` and any rejection in one
    /// metadata replacement; S5 publishes the snapshot, then the caller
    /// releases the apply response.
    async fn apply_normal_entry(
        &mut self,
        entry: &RootRangeEntry,
        command: &RootRangeCommand,
    ) -> Result<RootRangeResponse, std::io::Error> {
        // Pin by the store's own watermark pair, never by a local
        // WAL-length reload: after rotation the active file is a
        // suffix, and only the cached applied view describes `A`.
        let wal_watermark = (self.wal_generation, self.applied_wal_len.unwrap_or(0));
        let mut snapshot = (*self
            .root_range
            .cached_applied_projection(wal_watermark)
            .await
            .map_err(apply_io_error)?)
        .clone();
        let prefix_len = snapshot.replay().count;
        if prefix_len != self.applied_normal_count {
            return Err(apply_io_error(OpenDbError::Storage(format!(
                "root range WAL snapshot has {prefix_len} records but raft expected applied normal offset {}",
                self.applied_normal_count
            ))));
        }

        match group_disposition(&self.root_range, snapshot.replay(), command) {
            Err(reason) => {
                // S2 rejected: committed no-op; A,W unchanged (S3/S4).
                self.rejections
                    .insert(log_id_key(&entry.log_id), reason.clone());
                self.last_applied = Some(entry.log_id);
                self.persist().await?;
                Ok(RootRangeResponse::Rejected(reason))
            }
            Ok(projected) => {
                if let Some(projected) = projected {
                    snapshot.replace_replay(projected);
                } else {
                    for record in &command.records {
                        self.root_range
                            .apply_record_to_semantic_snapshot(&mut snapshot, record)
                            .map_err(apply_io_error)?;
                    }
                }
                // S3: append at W and sync the whole group frame.
                let wal_len = if command.records.is_empty() {
                    self.root_range
                        .wal
                        .byte_len()
                        .await
                        .map_err(apply_io_error)?
                } else {
                    // A legacy entry carries no `base_records`, so it was
                    // committed while one record took one v1 frame; replaying
                    // it keeps that encoding and its `u32` payload bound, so a
                    // record above the 16 MiB v2 group cap still applies.
                    let appended = if command.base_records.is_none() {
                        self.root_range
                            .wal_writer
                            .append_legacy_many_with_len(command.records.clone())
                            .await
                    } else {
                        self.root_range
                            .wal_writer
                            .append_many_with_len(command.records.clone())
                            .await
                    };
                    appended.map_err(apply_io_error)?
                };
                // S4: metadata (last_applied, A, W) in one replacement.
                self.applied_normal_count += command.records.len();
                self.applied_wal_len = Some(wal_len);
                self.last_applied = Some(entry.log_id);
                self.persist().await?;
                // S5: publish the complete tuple, then answer.
                self.root_range
                    .commit_semantic_append_snapshot(snapshot, wal_len)
                    .await;
                Ok(RootRangeResponse::Applied)
            }
        }
    }
}

/// Returns `true` iff every header field pinned by `SnapshotBase` and
/// startup R1'(a) selection verification agrees between an existing
/// on-disk generation file and the received snapshot. Diagnostic-only
/// fields (`builder_node_id`, `built_at_log_index`) may differ across
/// legitimate encodings of the same committed prefix.
fn snapshot_headers_match_selection(
    existing: &snapshot::SnapshotHeader,
    received: &snapshot::SnapshotHeader,
) -> bool {
    existing.last_log_id == received.last_log_id
        && existing.last_membership == received.last_membership
        && existing.applied_normal_count == received.applied_normal_count
        && existing.tail_tx_id == received.tail_tx_id
        && existing.tail_ts == received.tail_ts
        && existing.last_split == received.last_split
        && existing.last_merge == received.last_merge
        && existing.next_table_generation == received.next_table_generation
        && existing.bootstrap_replica_node_ids == received.bootstrap_replica_node_ids
}

fn storage_io_error(message: impl ToString) -> std::io::Error {
    std::io::Error::other(message.to_string())
}

fn apply_io_error(err: OpenDbError) -> std::io::Error {
    storage_io_error(err)
}

/// Whether the published applied prefix has reached a session
/// floor's index (design section 8.5): the comparison is on the
/// index, never on full-ID order — `LogId` derives `(leader_id,
/// index)` lexicographic order, so `last_applied >= floor` can
/// hold after a leader change while `last_applied.index` is still
/// below the floor, and entering the floor branches then would
/// report a hole instead of waiting.
fn floor_index_reached(last_applied: Option<RootRangeLogId>, floor: RootRangeLogId) -> bool {
    last_applied.is_some_and(|applied| applied.index >= floor.index)
}

/// The four-branch session-floor check (design section 8.5, Rule
/// S-5), run under one hold of the store mutex after the published
/// wait and the index re-check:
/// 1. the entry is retained — full-ID equality, exactly as before;
/// 2. the floor is exactly at the purge boundary — full-ID equality
///    with `last_purged_log_id`;
/// 3. the floor is inside the purged prefix — committed-leader
///    order (`floor.leader_id <= last_purged.leader_id`), justified
///    by Raft log matching for floors observed on an ancestor log;
/// 4. otherwise the suffix has a hole where the floor should be —
///    a store bug, reported loudly.
fn check_session_floor(
    state: &RootRangeRaftStoreState,
    floor: RootRangeLogId,
) -> Result<(), String> {
    if let Some(retained) = state.logs.id(floor.index) {
        return if retained == floor {
            Ok(())
        } else {
            Err("session floor differs from retained Raft log".to_owned())
        };
    }
    match state.last_purged_log_id {
        Some(purged) if floor.index == purged.index => {
            if floor == purged {
                Ok(())
            } else {
                Err(
                    "session floor differs from the purged Raft log at the purge boundary"
                        .to_owned(),
                )
            }
        }
        Some(purged) if floor.index < purged.index => {
            if floor.leader_id <= purged.leader_id {
                Ok(())
            } else {
                Err("session floor is ahead of the purged Raft log in leader order".to_owned())
            }
        }
        _ => Err("session floor falls in a hole in the retained Raft log".to_owned()),
    }
}

/// Rejection-map key for a full log ID (design §3.4 S4). The rendered
/// full log ID (term, leader node, index) is stable for a given binary.
fn log_id_key(log_id: &RootRangeLogId) -> String {
    format!("{log_id:?}")
}

#[cfg(test)]
thread_local! {
    // Count only the synchronous validation pass on this test's thread.
    static DISPOSITION_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Design §3.4 S2 disposition of one normal command against the applied
/// prefix `prefix` (whose length is `A`): wrong `base_records` or invalid
/// records deterministically reject. Legacy entries (`base_records`
/// absent) retain their historical disposition as applied.
fn group_disposition(
    root_range: &RootRange,
    prefix: &SemanticReplay,
    command: &RootRangeCommand,
) -> Result<Option<SemanticReplay>, String> {
    #[cfg(test)]
    DISPOSITION_CALLS.set(DISPOSITION_CALLS.get() + 1);
    if let Some(base) = command.base_records
        && base != prefix.count as u64
    {
        return Err(format!(
            "base_records mismatch: command base {base} but applied prefix is {} records",
            prefix.count
        ));
    }
    if command.base_records.is_none() {
        return Ok(None);
    }
    opendb_storage::wal::validate_group_frame_size(&command.records)
        .map_err(|error| error.to_string())?;
    root_range
        .validate_records_against_projection(prefix, &command.records)
        .map(Some)
        .map_err(|error| error.to_string())
}

/// Snapshot state adopted in memory by R0'(a) when `commit.wal` has
/// length 0 under a durable `pending_snapshot_install` intent (design
/// §§8.3 I4, 8.6 R0'(a)). Applied to disk only at R3', after R1'(a)
/// validates and decodes the snapshot file.
struct AdoptedInstall {
    meta: RootRangeSnapshotMeta,
    snapshot_base: SnapshotBase,
    last_applied: RootRangeLogId,
    last_purged_log_id: RootRangeLogId,
    applied_normal_count: usize,
}

/// The resolved startup candidate (design section 8.6 R0'-R3'): the
/// verified file-relative WAL length, the recovered replay, and the
/// `wal_base` / generation / adopted install R0' resolved in memory.
/// The caller performs the single R3' persist when an intent was
/// resolved (or the document migrates from v1); nothing here mutates
/// storage.
struct RecoveryOutcome {
    verified_wal_len: u64,
    replay: SemanticReplay,
    wal_base: Option<WalBase>,
    wal_generation: u64,
    intent_resolved: bool,
    adopted_install: Option<AdoptedInstall>,
}

/// Design §3.4 R1, extended by R0'-R3' (design §8.6): R0' resolves a
/// pending snapshot install (a) or pending WAL rotation (b) in memory
/// by physical WAL length without mutating disk; R1'(a) decodes the
/// selected snapshot; segment (b) validates the unrotated middle —
/// (b1) genesis disposition recomputation while a genesis replay still
/// exists (`wal_base` absent and no purge marker), otherwise (b2)
/// strict-stream count/tail/CRC checks with no disposition
/// recomputation — and segment (c) streams the retained suffix through
/// exact `last_applied` against the snapshot replay (with the (b1)
/// rebuild-agreement checks), matching the persisted rejection map over
/// the suffix only. Any mismatch fails before the caller mutates
/// storage (R2'/R3').
fn validate_persisted_state_matches_wal(
    root_range: &RootRange,
    state_path: &Path,
    persisted: &PersistedRootRangeRaftStoreState<RetainedLog>,
) -> OpenDbResult<RecoveryOutcome> {
    let corrupt = |detail: String| {
        OpenDbError::Storage(format!(
            "root range raft state {} {detail}",
            state_path.display()
        ))
    };
    // `wal_generation` (design §7.1): generation 0 is the reserved
    // invalid watermark in any version; a v3 document must carry
    // Some(generation >= 1); rotation/install only ever write v3, so a
    // v1/v2 document carrying any generation other than 1 (which
    // the lazy-v3 discipline never produces) is rejected as in 09c.
    if persisted.wal_generation == Some(0) {
        return Err(corrupt(
            "has wal_generation 0; generation 0 is never published".to_owned(),
        ));
    }
    if persisted.version == RAFT_STORE_VERSION_V3 && persisted.wal_generation.is_none() {
        return Err(corrupt(
            "format v3 is missing wal_generation; every v3 document carries Some(generation >= 1)"
                .to_owned(),
        ));
    }
    if persisted.version != RAFT_STORE_VERSION_V3
        && matches!(persisted.wal_generation, Some(generation) if generation != 1)
    {
        return Err(corrupt(format!(
            "format v{} has wal_generation {:?}; only generation 1 is written without rotation",
            persisted.version, persisted.wal_generation
        )));
    }
    let persisted_generation = persisted.wal_generation.unwrap_or(1);

    // R0' (design §8.6): intents resolve in memory only — nothing is
    // persisted, truncated or unlinked here, so a crash before R3'
    // re-resolves the same durable intent from the same WAL length.
    // Both intents set at once is corruption and fails before mutation.
    if persisted.pending_wal_rotation.is_some() && persisted.pending_snapshot_install.is_some() {
        return Err(corrupt(
            "has both a pending WAL rotation and a pending snapshot install; at most one intent may be set"
                .to_owned(),
        ));
    }

    // Selection shape (design §7.1): `current_snapshot` and `snapshot_base`
    // come as a pair, and only in a v3 document. Exactly one half set, or
    // any selection marker in a v1/v2 document, fails before mutation.
    let persisted_selected = match (&persisted.current_snapshot, &persisted.snapshot_base) {
        (Some(meta), Some(base)) => {
            if persisted.version != RAFT_STORE_VERSION_V3 {
                return Err(corrupt(format!(
                    "version {} carries a snapshot selection; selection requires format v{}",
                    persisted.version, RAFT_STORE_VERSION_V3
                )));
            }
            Some((meta, base))
        }
        (None, None) => None,
        _ => {
            return Err(corrupt(format!(
                "format v{} has a mismatched snapshot selection (current_snapshot and snapshot_base must be set together)",
                persisted.version
            )));
        }
    };
    let persisted_selected_base = persisted_selected.map(|(_, base)| base);
    let persisted_selected_log_id = persisted_selected.and_then(|(meta, _)| meta.last_log_id);

    // Purge/selection and wal_base/selection invariants on the persisted
    // document (design §7.1), checked before mutation.
    if let Some(purged) = persisted.last_purged_log_id {
        match persisted_selected_log_id {
            Some(ls) if purged <= ls => {}
            _ => {
                return Err(corrupt(format!(
                    "has purge marker {purged:?} ahead of its snapshot selection {persisted_selected_log_id:?}"
                )));
            }
        }
    }
    if let Some(wal_base) = &persisted.wal_base {
        match (persisted_selected_log_id, persisted_selected_base) {
            (Some(ls), Some(base))
                if wal_base.log_id <= ls
                    && wal_base.applied_normal_count <= base.applied_normal_count
                    && wal_base.wal_abs_offset <= base.wal_abs_offset => {}
            _ => {
                return Err(corrupt(format!(
                    "has wal_base {:?} ahead of its snapshot selection {persisted_selected_log_id:?}",
                    wal_base.log_id
                )));
            }
        }
    }

    // R0'(a) and R0'(b): resolve the active intent in memory only.
    let mut resolved_wal_base = persisted.wal_base.clone();
    let mut resolved_generation = persisted_generation;
    let mut candidate_bound: Option<u64> = None;
    let mut intent_resolved = false;
    let mut adopted_install: Option<AdoptedInstall> = None;

    if let Some(intent) = &persisted.pending_snapshot_install {
        intent_resolved = true;
        if persisted.version != RAFT_STORE_VERSION_V3 {
            return Err(corrupt(
                "pending snapshot install requires format v3".to_owned(),
            ));
        }
        let Some(intent_ls) = intent.meta.last_log_id else {
            return Err(corrupt(
                "pending snapshot install meta is missing last_log_id".to_owned(),
            ));
        };
        if intent.snapshot_base.generation_index != intent_ls.index {
            return Err(corrupt(format!(
                "pending snapshot install generation_index {} disagrees with last_log_id {}",
                intent.snapshot_base.generation_index, intent_ls
            )));
        }
        if intent.snapshot_base.wal_abs_offset != 0 {
            return Err(corrupt(format!(
                "pending snapshot install snapshot_base.wal_abs_offset {} must be 0",
                intent.snapshot_base.wal_abs_offset
            )));
        }
        if persisted.applied_wal_len != Some(intent.old_wal_len) {
            return Err(corrupt(format!(
                "pending snapshot install old_wal_len {} disagrees with persisted applied_wal_len {:?}",
                intent.old_wal_len, persisted.applied_wal_len
            )));
        }
        let physical = root_range.wal.physical_len()?;
        // Test `old_wal_len` FIRST (§§8.3 I4, 8.6 R0'(a)) so a hand-built
        // `old_wal_len == 0` intent resolves to the old state without
        // losing anything and lets the leader resend.
        if physical == intent.old_wal_len {
            candidate_bound = Some(intent.old_wal_len);
        } else if physical == 0 && intent.old_wal_len > 0 {
            let applied_normal_count = usize::try_from(intent.snapshot_base.applied_normal_count)
                .map_err(|_| {
                corrupt(
                    "pending snapshot install applied_normal_count does not fit in memory"
                        .to_owned(),
                )
            })?;
            resolved_generation = persisted_generation.checked_add(1).ok_or_else(|| {
                corrupt("wal_generation overflow adopting a pending snapshot install".to_owned())
            })?;
            resolved_wal_base = Some(WalBase {
                log_id: intent_ls,
                applied_normal_count: intent.snapshot_base.applied_normal_count,
                wal_abs_offset: 0,
            });
            candidate_bound = Some(0);
            let last_purged_log_id = persisted
                .last_purged_log_id
                .map_or(intent_ls, |purged| purged.max(intent_ls));
            adopted_install = Some(AdoptedInstall {
                meta: intent.meta.clone(),
                snapshot_base: intent.snapshot_base.clone(),
                last_applied: intent_ls,
                last_purged_log_id,
                applied_normal_count,
            });
        } else {
            return Err(corrupt(format!(
                "pending snapshot install cannot resolve: WAL length {physical} is neither old_wal_len {} nor 0",
                intent.old_wal_len
            )));
        }
    } else if let Some(intent) = &persisted.pending_wal_rotation {
        intent_resolved = true;
        let (RAFT_STORE_VERSION_V3, Some(ls), Some(base)) = (
            persisted.version,
            persisted_selected_log_id,
            persisted_selected_base,
        ) else {
            return Err(corrupt(
                "pending WAL rotation requires a selected snapshot in format v3".to_owned(),
            ));
        };
        if intent.new_wal_base.log_id != ls
            || intent.new_wal_base.applied_normal_count != base.applied_normal_count
            || intent.new_wal_base.wal_abs_offset != base.wal_abs_offset
        {
            return Err(corrupt(
                "pending WAL rotation new_wal_base disagrees with the selected snapshot base"
                    .to_owned(),
            ));
        }
        let old_abs = persisted
            .wal_base
            .as_ref()
            .map(|wal_base| wal_base.wal_abs_offset)
            .unwrap_or(0);
        let rotated_span = base
            .wal_abs_offset
            .checked_sub(old_abs)
            .ok_or_else(|| corrupt("pending WAL rotation base precedes wal_base".to_owned()))?;
        if intent.suffix_len.checked_add(rotated_span) != Some(intent.from_wal_len) {
            return Err(corrupt(format!(
                "pending WAL rotation lengths are inconsistent: suffix {} + rotated span {rotated_span} != from_wal_len {}",
                intent.suffix_len, intent.from_wal_len
            )));
        }

        if persisted.applied_wal_len != Some(intent.from_wal_len) {
            return Err(corrupt(format!(
                "pending WAL rotation from_wal_len {} disagrees with persisted applied_wal_len {:?}",
                intent.from_wal_len, persisted.applied_wal_len
            )));
        }
        let physical = root_range.wal.physical_len()?;
        if physical == intent.from_wal_len {
            // Never renamed: keep the old WAL and wal_base candidate.
            candidate_bound = Some(intent.from_wal_len);
        } else if physical == intent.suffix_len {
            // Renamed but the final persist is missing (or was
            // reported failed): adopt the intent's base exactly.
            resolved_generation = persisted_generation.checked_add(1).ok_or_else(|| {
                corrupt("wal_generation overflow adopting a rotated WAL".to_owned())
            })?;
            resolved_wal_base = Some(intent.new_wal_base.clone());
            candidate_bound = Some(intent.suffix_len);
        } else {
            return Err(corrupt(format!(
                "pending WAL rotation cannot resolve: WAL length {physical} is neither from_wal_len {} nor suffix_len {}",
                intent.from_wal_len, intent.suffix_len
            )));
        }
    }

    let selected = match &adopted_install {
        Some(adopted) => Some((&adopted.meta, &adopted.snapshot_base)),
        None => persisted_selected,
    };
    let selected_base = selected.map(|(_, base)| base);
    let eff_last_applied = adopted_install
        .as_ref()
        .map(|adopted| Some(adopted.last_applied))
        .unwrap_or(persisted.last_applied);
    let eff_last_purged = adopted_install
        .as_ref()
        .map(|adopted| Some(adopted.last_purged_log_id))
        .unwrap_or(persisted.last_purged_log_id);
    let eff_applied_normal_count = adopted_install
        .as_ref()
        .map(|adopted| adopted.applied_normal_count)
        .unwrap_or(persisted.applied_normal_count);

    let wal_unrotated = match (selected_base, &resolved_wal_base) {
        (Some(base), Some(wal_base)) => base
            .wal_abs_offset
            .checked_sub(wal_base.wal_abs_offset)
            .ok_or_else(|| corrupt("wal_base is ahead of the selected snapshot".to_owned()))?,
        (Some(base), None) => base.wal_abs_offset,
        (None, Some(_)) => {
            return Err(corrupt(
                "has wal_base without a selected snapshot".to_owned(),
            ));
        }
        (None, None) => 0,
    };
    let wal_base_count = resolved_wal_base
        .as_ref()
        .map(|wal_base| wal_base.applied_normal_count)
        .unwrap_or(0);
    // (b1) is only available while the retained log still covers
    // genesis through `L_s`; every other selected shape is (b2).
    let strict_stream_mode =
        selected.is_some() && (resolved_wal_base.is_some() || eff_last_purged.is_some());

    let empty_rejections = BTreeMap::new();
    let (bound, rejections) = if persisted.version == RAFT_STORE_VERSION_V1 {
        (None, None)
    } else {
        let rejections = persisted.rejections.as_ref().ok_or_else(|| {
            OpenDbError::Storage(format!(
                "root range raft state {} format v{} is missing rejections",
                state_path.display(),
                persisted.version
            ))
        })?;
        let bound = persisted.applied_wal_len.ok_or_else(|| {
            OpenDbError::Storage(format!(
                "root range raft state {} format v{} is missing applied_wal_len",
                state_path.display(),
                persisted.version
            ))
        })?;
        let eff_rejections = if adopted_install.is_some() {
            &empty_rejections
        } else {
            rejections
        };
        (Some(bound), Some(eff_rejections))
    };

    // The R0' candidate bound supersedes the persisted one only on
    // the renamed-WAL arm (where it equals `suffix_len`); invariant:
    // the unrotated middle fits inside the candidate file length.
    let bound = candidate_bound.or(bound);
    if let Some(bound_value) = bound
        && wal_unrotated > bound_value
    {
        return Err(corrupt(format!(
            "wal_unrotated {wal_unrotated} from snapshot wal_abs_offset {:?} exceeds candidate applied_wal_len {bound_value}",
            selected_base.map(|base| base.wal_abs_offset)
        )));
    }

    // R1'(a): verify + cross-check + decode the selected generation.
    let decoded = match selected {
        Some((meta, base)) => Some(decode_selected_snapshot(
            state_path,
            meta,
            base,
            &root_range.bootstrap_replica_node_ids,
        )?),
        None => None,
    };
    let snapshot_index = decoded
        .as_ref()
        .map(|decoded| decoded.header.last_log_id.index);

    // R1'(b2): strict-stream the unrotated middle — frame headers
    // and CRCs, strict record decode, strictly increasing ids, the
    // exact record count to `L_s`, and the snapshot tail as the
    // final record. No disposition recomputation and no verifier
    // offset cross-check run over this span (design section 8.6).
    if strict_stream_mode {
        let base = selected_base.expect("(b2) only with a selected snapshot");
        let decoded_snapshot = decoded.as_ref().expect("(b2) decoded the selection");
        let expected_records = base
            .applied_normal_count
            .checked_sub(wal_base_count)
            .ok_or_else(|| corrupt("wal_base count exceeds snapshot count".to_owned()))?;
        let summary = root_range.wal.strict_stream_summary(0, wal_unrotated)?;
        if summary.records != expected_records {
            return Err(corrupt(format!(
                "unrotated WAL middle holds {} records but the selected snapshot expects {expected_records} between wal_base and its log id",
                summary.records
            )));
        }
        if wal_unrotated > 0 {
            let snapshot_tail = match (
                decoded_snapshot.header.tail_tx_id,
                decoded_snapshot.header.tail_ts,
            ) {
                (Some(tx_id), Some(ts)) => Some((tx_id, ts)),
                (None, None) => None,
                _ => {
                    return Err(corrupt(
                        "selected snapshot has inconsistent tail fields".to_owned(),
                    ));
                }
            };
            if summary.last != snapshot_tail {
                return Err(corrupt(format!(
                    "unrotated WAL middle ends at {:?} but the selected snapshot tail is {snapshot_tail:?}",
                    summary.last
                )));
            }
        }
    }
    let mut wal = if strict_stream_mode {
        root_range
            .wal
            .retained_verifier_from(bound, wal_unrotated)?
    } else {
        root_range.wal.retained_verifier(bound)?
    };
    let mut prefix = SemanticReplay::default();
    // R1'(b1)/(c): the rebuild prefix stays the transitional ground truth;
    // the recovered replay additionally threads the decoded snapshot
    // through the suffix after `L_s`.
    let mut suffix_prefix = decoded.as_ref().map(|decoded| decoded.replay.clone());
    let mut snapshot_boundary_checked = decoded.is_none() || strict_stream_mode;
    let mut suffix_matched_rejections = 0usize;
    let wrong_rejections = || {
        OpenDbError::Storage(format!(
            "root range raft state {} rejection map does not match recomputed dispositions",
            state_path.display()
        ))
    };
    if let Some(last_applied) = eff_last_applied
        && adopted_install.is_none()
    {
        let mut last = None;
        // Contiguity runs from the first retained index (design
        // section 8.6 (c)): after the purge point when purged, from
        // genesis otherwise — never from `L_s.index + 1`, which
        // would refuse every KEEP_LOGS restart.
        let expected_start = eff_last_purged.map(|purged| purged.index + 1).unwrap_or(0);
        if let Some(first_retained) = persisted.logs.first_index()
            && first_retained != expected_start
        {
            return Err(OpenDbError::Storage(format!(
                "root range raft state {} retained log starts at missing index {first_retained}; expected first retained index {expected_start}",
                state_path.display()
            )));
        }
        for (expected_index, (index, entry)) in
            (expected_start..).zip(persisted.logs.read_range(..=last_applied.index))
        {
            let entry = entry
                .map_err(|error| storage_file_error(state_path, "decode retained entry", error))?;
            if index != expected_index || entry.log_id.index != index {
                return Err(OpenDbError::Storage(format!(
                    "root range raft state {} retained log is missing index {expected_index}",
                    state_path.display(),
                )));
            }
            last = Some(entry.log_id);
            // Both (b1) and (b2) require the full boundary ID even for
            // blank and membership entries, which have no disposition.
            if let Some(snapshot) = &decoded
                && index == snapshot.header.last_log_id.index
                && entry.log_id != snapshot.header.last_log_id
            {
                return Err(corrupt(format!(
                    "retained entry {index} has log id {} but the selected snapshot covers {}",
                    entry.log_id, snapshot.header.last_log_id
                )));
            }
            if let EntryPayload::Normal(command) = &entry.payload {
                if strict_stream_mode {
                    // B5 pruned covered rejection keys. Only the suffix
                    // can be replayed against the selected snapshot.
                    if index > snapshot_index.expect("(b2) has a selected snapshot") {
                        let suffix = suffix_prefix
                            .as_mut()
                            .expect("suffix prefix exists with a snapshot");
                        match group_disposition(root_range, suffix, command) {
                            Ok(projected) => {
                                if command.records.len()
                                    > persisted.applied_normal_count.saturating_sub(suffix.count)
                                {
                                    return Err(OpenDbError::Storage(
                                        "verify WAL prefix: retained group exceeds applied record count"
                                            .into(),
                                    ));
                                }
                                let mut legacy_records = None;
                                wal.verify_group(&command.records, || {
                                    if legacy_records.is_none() {
                                        legacy_records =
                                            Some(persisted.logs.legacy_records(index)?);
                                    }
                                    legacy_records.as_mut().unwrap().next_record()
                                })?;
                                if let Some(projected) = projected {
                                    *suffix = projected;
                                } else {
                                    for record in &command.records {
                                        root_range.validate_apply_record(record)?;
                                        root_range.apply_record_to_projection(suffix, record)?;
                                    }
                                }
                            }
                            Err(reason) => {
                                if let Some(rejections) = rejections {
                                    if rejections.get(&log_id_key(&entry.log_id)) != Some(&reason) {
                                        return Err(wrong_rejections());
                                    }
                                    suffix_matched_rejections += 1;
                                }
                            }
                        }
                    }
                } else {
                    // Entries at or below `L_s` belong to the snapshotted
                    // prefix; entries after it are the suffix R1'(c) threads
                    // through the decoded snapshot.
                    let in_snapshot_prefix = snapshot_index.is_some_and(|ls| index <= ls);
                    let in_snapshot_suffix = snapshot_index.is_some_and(|ls| index > ls);
                    let suffix_mismatch = |detail: String| {
                        OpenDbError::Storage(format!(
                            "root range raft state {} snapshot suffix disposition mismatch at index {index}: {detail}",
                            state_path.display()
                        ))
                    };
                    match group_disposition(root_range, &prefix, command) {
                        Ok(projected) => {
                            if command.records.len()
                                > persisted.applied_normal_count.saturating_sub(prefix.count)
                            {
                                return Err(OpenDbError::Storage(
                                "verify WAL prefix: retained group exceeds applied record count"
                                    .into(),
                            ));
                            }
                            let mut legacy_records = None;
                            wal.verify_group(&command.records, || {
                                if legacy_records.is_none() {
                                    legacy_records = Some(persisted.logs.legacy_records(index)?);
                                }
                                legacy_records.as_mut().unwrap().next_record()
                            })?;
                            if in_snapshot_suffix {
                                // R1'(c), prefix-`Ok` arm: the snapshot+suffix
                                // prefix must accept the entry the same way.
                                // A suffix `Err` (or a divergent `Ok` shape)
                                // is a startup failure, never swallowed.
                                let suffix = suffix_prefix
                                    .as_mut()
                                    .expect("suffix prefix exists with a snapshot");
                                match group_disposition(root_range, suffix, command) {
                                    Ok(Some(suffix_projected)) if projected.is_some() => {
                                        prefix = projected.expect("prefix arm checked Some");
                                        *suffix = suffix_projected;
                                    }
                                    Ok(None) if projected.is_none() => {
                                        for record in &command.records {
                                            root_range.validate_apply_record(record)?;
                                            root_range
                                                .apply_record_to_projection(&mut prefix, record)?;
                                        }
                                        for record in &command.records {
                                            root_range.validate_apply_record(record)?;
                                            root_range
                                                .apply_record_to_projection(suffix, record)?;
                                        }
                                    }
                                    Ok(_) => {
                                        return Err(suffix_mismatch(
                                            "retained-prefix and snapshot-prefix dispositions \
                                         differ in shape"
                                                .into(),
                                        ));
                                    }
                                    Err(reason) => {
                                        return Err(suffix_mismatch(format!(
                                            "retained prefix applies the entry but the selected \
                                         snapshot rejects it: {reason}"
                                        )));
                                    }
                                }
                            } else if let Some(projected) = projected {
                                prefix = projected;
                            } else {
                                for record in &command.records {
                                    root_range.validate_apply_record(record)?;
                                    root_range.apply_record_to_projection(&mut prefix, record)?;
                                }
                            }
                        }
                        Err(reason) => {
                            if in_snapshot_suffix {
                                // R1'(c), prefix-`Err` arm: the suffix must
                                // reject with the identical reason; that
                                // rejection is what the persisted-map match
                                // counts. Suffix `Ok` or a different reason
                                // fails startup.
                                let suffix = suffix_prefix
                                    .as_mut()
                                    .expect("suffix prefix exists with a snapshot");
                                match group_disposition(root_range, suffix, command) {
                                    Err(suffix_reason) if suffix_reason == reason => {
                                        if let Some(rejections) = rejections {
                                            if rejections.get(&log_id_key(&entry.log_id))
                                                != Some(&reason)
                                            {
                                                return Err(wrong_rejections());
                                            }
                                            suffix_matched_rejections += 1;
                                        }
                                    }
                                    Err(suffix_reason) => {
                                        return Err(suffix_mismatch(format!(
                                            "retained prefix rejects the entry with {reason:?} \
                                         but the selected snapshot rejects it with \
                                         {suffix_reason:?}"
                                        )));
                                    }
                                    Ok(_) => {
                                        return Err(suffix_mismatch(format!(
                                            "retained prefix rejects the entry ({reason}) but \
                                         the selected snapshot accepts it"
                                        )));
                                    }
                                }
                            } else if in_snapshot_prefix {
                                // R1'(b1): B5 pruned every rejection key at or
                                // below `L_s` in the same persist that selected
                                // the snapshot, so neither look the map up nor
                                // count here. The final suffix-only equality
                                // rejects any stale unpruned key (§8.6).
                            } else if let Some(rejections) = rejections {
                                if rejections.get(&log_id_key(&entry.log_id)) != Some(&reason) {
                                    return Err(wrong_rejections());
                                }
                                suffix_matched_rejections += 1;
                            }
                        }
                    }
                }
            }
            // R1'(b1) transitional cross-check: at `L_s` the full-WAL
            // rebuild prefix must match the snapshot `(A, tail)`, and the
            // verifier's offset must equal the persisted absolute WAL
            // boundary. A snapshot built from a different prefix than the
            // retained log and WAL actually hold fails here, before any
            // mutation.
            if !strict_stream_mode
                && let Some(decoded_snapshot) = &decoded
                && index == decoded_snapshot.header.last_log_id.index
            {
                let snapshot_tail = match (
                    decoded_snapshot.header.tail_tx_id,
                    decoded_snapshot.header.tail_ts,
                ) {
                    (Some(tx_id), Some(ts)) => Some((tx_id, ts)),
                    (None, None) => None,
                    _ => {
                        return Err(OpenDbError::Storage(format!(
                            "selected snapshot generation {} has inconsistent tail fields",
                            snapshot_generation_path(
                                &containing_dir(state_path),
                                decoded_snapshot.header.last_log_id.index
                            )
                            .display()
                        )));
                    }
                };
                let rebuilt_tail = prefix.tail().map(|(tx_id, ts)| (tx_id.0, ts.0));
                if prefix.count as u64 != decoded_snapshot.header.applied_normal_count
                    || rebuilt_tail != snapshot_tail
                {
                    return Err(OpenDbError::Storage(format!(
                        "root range raft state {} selected snapshot at {} describes {} records with tail {snapshot_tail:?} but the retained log rebuilds {} records with tail {rebuilt_tail:?} at that prefix",
                        state_path.display(),
                        decoded_snapshot.header.last_log_id,
                        decoded_snapshot.header.applied_normal_count,
                        prefix.count
                    )));
                }
                let boundary = selected_base
                    .expect("boundary check only with a snapshot")
                    .wal_abs_offset;
                if wal.offset() != boundary {
                    return Err(OpenDbError::Storage(format!(
                        "root range raft state {} snapshot boundary offset mismatch at index {index}: verified WAL offset {} does not equal persisted wal_abs_offset {boundary}",
                        state_path.display(),
                        wal.offset()
                    )));
                }
                snapshot_boundary_checked = true;
            }
        }
        // A fully purged retained range (purge point == last_applied)
        // legitimately streams zero entries in (b2): the applied
        // prefix is covered by the snapshot + strict stream, and
        // contiguity has nothing left to contradict.
        if last.is_none() && strict_stream_mode && eff_last_purged == Some(last_applied) {
            last = Some(last_applied);
        }
        if last != Some(last_applied) {
            return Err(OpenDbError::Storage(format!(
                "root range raft state {} retained log does not reach exact last_applied {last_applied}",
                state_path.display(),
            )));
        }
    }
    if strict_stream_mode {
        // (b2) reach check: the applied prefix must cover `L_s`
        // (the strict-stream middle already proved the WAL side;
        // the retained suffix proved the log side through
        // `last_applied` above).
        let ls_index = snapshot_index.expect("(b2) has a selected snapshot");
        match eff_last_applied {
            Some(last_applied) if last_applied.index >= ls_index => {}
            other => {
                return Err(corrupt(format!(
                    "retained log does not reach selected snapshot index {ls_index} (last_applied {other:?})"
                )));
            }
        }
    }
    if !snapshot_boundary_checked {
        // The retained log never reached the selected snapshot's `L_s`
        // (or nothing is applied yet): the selection is ahead of the log.
        let decoded_snapshot = decoded.expect("boundary unchecked only with a snapshot");
        return Err(OpenDbError::Storage(format!(
            "root range raft state {} retained log does not reach selected snapshot {}",
            state_path.display(),
            decoded_snapshot.header.last_log_id
        )));
    }
    let recovered = match suffix_prefix {
        Some(suffix) => {
            if suffix.count != eff_applied_normal_count {
                return Err(OpenDbError::Storage(format!(
                    "root range raft state {} reports {} applied normal records but snapshot plus retained suffix contains {}",
                    state_path.display(),
                    eff_applied_normal_count,
                    suffix.count
                )));
            }
            suffix
        }
        None => {
            if prefix.count != eff_applied_normal_count {
                return Err(OpenDbError::Storage(format!(
                    "root range raft state {} reports {} applied normal records but retained log contains {}",
                    state_path.display(),
                    eff_applied_normal_count,
                    prefix.count
                )));
            }
            prefix
        }
    };

    // Suffix key set only (design §8.6): B5 pruned keys at or below
    // `L_s`, so equality against the suffix matches also rejects any
    // stale unpruned key. Without a snapshot every entry is suffix.
    if rejections.is_some_and(|rejections| rejections.len() != suffix_matched_rejections) {
        return Err(wrong_rejections());
    }
    Ok(RecoveryOutcome {
        verified_wal_len: wal.finish()?,
        replay: recovered,
        wal_base: resolved_wal_base,
        wal_generation: resolved_generation,
        intent_resolved,
        adopted_install,
    })
}

/// R1'(a) (design §8.6): open the selected generation, verify its header
/// and trailer cheaply, cross-check the header against the persisted
/// selection (`current_snapshot` + `snapshot_base`, design §7.1) and
/// against this node's configured bootstrap set before decoding any
/// section, then stream-decode the whole file. Every failure leaves
/// storage untouched.
fn decode_selected_snapshot(
    state_path: &Path,
    meta: &RootRangeSnapshotMeta,
    base: &SnapshotBase,
    configured_bootstrap_replica_node_ids: &[OpenDbRaftNodeId],
) -> OpenDbResult<snapshot::DecodedSnapshot> {
    let generation_path =
        snapshot_generation_path(&containing_dir(state_path), base.generation_index);
    let file = std::fs::File::open(&generation_path).map_err(|error| {
        storage_file_error(&generation_path, "open selected snapshot generation", error)
    })?;
    let header = snapshot::verify(file.try_clone().map_err(|error| {
        storage_file_error(
            &generation_path,
            "clone selected snapshot generation",
            error,
        )
    })?)
    .map_err(|error| {
        storage_file_error(
            &generation_path,
            "verify selected snapshot generation",
            error,
        )
    })?;
    let mismatch = |field: &str| {
        OpenDbError::Storage(format!(
            "root range raft state {} selected snapshot header disagrees with selection on {field}",
            state_path.display()
        ))
    };
    if meta.last_log_id != Some(header.last_log_id) {
        return Err(mismatch("last_log_id"));
    }
    if header.last_membership != meta.last_membership {
        return Err(mismatch("last_membership"));
    }
    if header.applied_normal_count != base.applied_normal_count {
        return Err(mismatch("applied_normal_count"));
    }
    if header.tail_tx_id != base.tail_tx_id || header.tail_ts != base.tail_ts {
        return Err(mismatch("tail"));
    }
    if header.last_split != base.last_split {
        return Err(mismatch("last_split"));
    }
    if header.last_merge != base.last_merge {
        return Err(mismatch("last_merge"));
    }
    if header.next_table_generation != base.next_table_generation {
        return Err(mismatch("next_table_generation"));
    }
    if header.bootstrap_replica_node_ids != base.bootstrap_replica_node_ids {
        return Err(mismatch("bootstrap_replica_node_ids"));
    }
    if header.bootstrap_replica_node_ids != configured_bootstrap_replica_node_ids {
        return Err(OpenDbError::Storage(format!(
            "root range raft state {} selected snapshot bootstrap_replica_node_ids {:?} differ from configured root range bootstrap_replica_node_ids {configured_bootstrap_replica_node_ids:?}",
            state_path.display(),
            header.bootstrap_replica_node_ids
        )));
    }
    if base.generation_index != header.last_log_id.index {
        return Err(mismatch("generation_index"));
    }
    snapshot::decode(file).map_err(|error| {
        storage_file_error(
            &generation_path,
            "decode selected snapshot generation",
            error,
        )
    })
}

/// Outcome of one WAL rotation attempt (design sections 7.2 P3,
/// 7.3): pre-rename failures only alarm (the purge that triggered
/// the attempt has already succeeded), while a failure at or after
/// the W3 intent is durable freezes the store for recovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RotationOutcome {
    Rotated,
    NotDue,
    FailedBeforeRename,
    FailedAfterIntent,
}

/// One WAL rotation attempt W1-W4 (design section 7.3), run under
/// the store mutex the caller holds. Due whenever a snapshot is
/// selected and `wal_unrotated > 0`, independent of how far purge
/// has advanced — never gated on the purge argument (section 7.2
/// P3). The result is never returned from `purge()`; callers ignore
/// it beyond the alarm / `apply_failed` state recorded here.
async fn attempt_wal_rotation(
    store: &RootRangeRaftStore,
    state: &mut RootRangeRaftStoreState,
) -> RotationOutcome {
    let _rotate_span = opendb_common::perf_timing::Span::start(&PERF_SNAPSHOT_WAL_ROTATE);
    let rotation_started = Instant::now();
    let Some(snapshot_base) = state.snapshot_base.clone() else {
        return RotationOutcome::NotDue;
    };
    let Some(selected) = state
        .current_snapshot
        .as_ref()
        .and_then(|meta| meta.last_log_id)
    else {
        return RotationOutcome::NotDue;
    };
    if state.apply_failed {
        return RotationOutcome::FailedBeforeRename;
    }
    let wal_unrotated = match snapshot_base
        .wal_abs_offset
        .checked_sub(state.wal_base_abs_offset())
    {
        Some(unrotated) => unrotated,
        None => {
            state.record_rotation_failure(
                "wal_base is ahead of the selected snapshot; rotation refused".to_owned(),
            );
            return RotationOutcome::FailedBeforeRename;
        }
    };
    if wal_unrotated == 0 {
        return RotationOutcome::NotDue;
    }
    let applied_wal_len = state
        .applied_wal_len
        .expect("verified WAL boundary exists once a snapshot is selected");
    if wal_unrotated > applied_wal_len {
        state.record_rotation_failure(format!(
            "wal_unrotated {wal_unrotated} exceeds applied WAL length {applied_wal_len}; rotation refused"
        ));
        return RotationOutcome::FailedBeforeRename;
    }
    // W1: a fenced WAL is never overwritten by rotation.
    let wal = state.root_range.wal.clone();
    let fenced = wal.failure().is_some() || wal.recovery_fence_present().await.unwrap_or(true);
    if fenced {
        state.record_rotation_failure(
            "WAL is fenced (failure recorded or recovery fence present); rotation deferred"
                .to_owned(),
        );
        return RotationOutcome::FailedBeforeRename;
    }
    let new_wal_base = WalBase {
        log_id: selected,
        applied_normal_count: snapshot_base.applied_normal_count,
        wal_abs_offset: snapshot_base.wal_abs_offset,
    };
    let suffix_len = applied_wal_len - wal_unrotated;
    let dir = containing_dir(&state.state_path);
    let tmp_path = dir.join("commit.wal.rotate.tmp");

    // W2: copy the suffix to staging and verify it against the
    // retained suffix entries after `L_s` before anything is
    // replaced. Any mismatch aborts with the old WAL authoritative.
    if let Err(error) = wal
        .copy_suffix_to(wal_unrotated, suffix_len, &tmp_path)
        .await
    {
        state.record_rotation_failure(format!("W2 suffix copy failed: {error}"));
        let _ = fs::remove_file(&tmp_path).await;
        return RotationOutcome::FailedBeforeRename;
    }
    if store.rotation_test_fail_verify_take() {
        state.record_rotation_failure(
            "W2 staging verification mismatch (injected); rotation aborted before rename"
                .to_owned(),
        );
        let _ = fs::remove_file(&tmp_path).await;
        return RotationOutcome::FailedBeforeRename;
    }
    let suffix_groups: Vec<(u64, Vec<opendb_storage::commit_stream::CommitRecord>)> = {
        let mut groups = Vec::new();
        if let Some(last_applied) = state.last_applied
            && last_applied.index > selected.index
        {
            let retained_suffix: Vec<(u64, Result<RootRangeEntry, std::io::Error>)> = state
                .logs
                .read_range((
                    std::ops::Bound::Excluded(selected.index),
                    std::ops::Bound::Included(last_applied.index),
                ))
                .collect();
            for (index, entry) in retained_suffix {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(error) => {
                        state.record_rotation_failure(format!(
                            "W2 decode retained entry {index} failed: {error}"
                        ));
                        let _ = fs::remove_file(&tmp_path).await;
                        return RotationOutcome::FailedBeforeRename;
                    }
                };
                if let EntryPayload::Normal(command) = &entry.payload {
                    groups.push((index, command.records.clone()));
                }
            }
        }
        groups
    };
    let verify_logs = state.logs.clone();
    let verify_tmp = tmp_path.clone();
    let verified = tokio::task::spawn_blocking(move || {
        let mut verifier =
            opendb_storage::wal::RetainedWalVerifier::at_path(&verify_tmp, Some(suffix_len), 0)?;
        for (index, records) in &suffix_groups {
            let mut legacy_records = None;
            verifier.verify_group(records, || {
                if legacy_records.is_none() {
                    legacy_records = Some(verify_logs.legacy_records(*index)?);
                }
                let (len, reader) = legacy_records
                    .as_mut()
                    .expect("legacy cursor just set")
                    .next_record()?;
                Ok((len, reader))
            })?;
        }
        verifier.finish()
    })
    .await;
    let verify_ok = match verified {
        Ok(Ok(len)) => len == suffix_len,
        Ok(Err(error)) => {
            state.record_rotation_failure(format!("W2 staging verification failed: {error}"));
            false
        }
        Err(error) => {
            state.record_rotation_failure(format!("W2 verification task failed: {error}"));
            false
        }
    };
    if !verify_ok {
        let _ = fs::remove_file(&tmp_path).await;
        return RotationOutcome::FailedBeforeRename;
    }

    // W3: persist the rotation intent (candidate-first, as in B5).
    // The intent carries the base to adopt so recovery never has to
    // recompute it. A provably pre-rename failure leaves the old WAL
    // authoritative and only alarms; an ambiguous post-rename
    // failure freezes the store, exactly as B5 does, because the
    // durable intent plus later appends would strand R0' between
    // the two lengths it can resolve.
    let mut intent_candidate = state.persisted_document();
    intent_candidate.pending_wal_rotation = Some(PendingWalRotation {
        from_wal_len: applied_wal_len,
        suffix_len,
        new_wal_base: new_wal_base.clone(),
    });
    let written = write_state_file_atomic_classified(&state.state_path.clone(), move |file| {
        RetainedLog::write_state(file, intent_candidate)
    })
    .await;
    match written {
        Ok(new_logs) => {
            state.logs = new_logs;
            tracing::info!(
                generation_index = selected.index,
                last_log_id = %format_snapshot_log_id(selected),
                from_wal_len = applied_wal_len,
                suffix_len,
                elapsed_ms = u64::try_from(rotation_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "raft.snapshot W3 rotation intent persisted"
            );
        }
        Err(failure) if failure.renamed => {
            state.apply_failed = true;
            state.record_rotation_failure(format!(
                "W3 intent persist failed after its rename; store frozen for recovery: {}",
                failure.error
            ));
            let _ = fs::remove_file(&tmp_path).await;
            return RotationOutcome::FailedAfterIntent;
        }
        Err(failure) => {
            state.record_rotation_failure(format!(
                "W3 intent persist failed before rename; rotation deferred: {}",
                failure.error
            ));
            let _ = fs::remove_file(&tmp_path).await;
            return RotationOutcome::FailedBeforeRename;
        }
    }

    // W4: rename the verified staging copy over the active WAL,
    // then persist the final state. Any failure of the closing
    // persist — before or after its own rename — sets
    // `apply_failed` immediately (design section 7.3): the WAL has
    // already been replaced and the durable document still carries
    // the intent, so letting apply continue would append past
    // `suffix_len` and leave R0' a length it cannot resolve.
    if let Err(error) = wal.install_rotated_tmp(&tmp_path, suffix_len).await {
        state.apply_failed = true;
        state.record_rotation_failure(format!(
            "W4 WAL rename/install failed; store frozen for recovery: {error}"
        ));
        return RotationOutcome::FailedAfterIntent;
    }
    let new_generation = state.wal_generation + 1;
    let mut final_candidate = state.persisted_document();
    final_candidate.applied_wal_len = Some(suffix_len);
    final_candidate.wal_base = Some(new_wal_base.clone());
    final_candidate.wal_generation = Some(new_generation);
    final_candidate.pending_wal_rotation = None;
    let fail_mode = store.rotation_test_persist_failure_mode_take();
    let written = if fail_mode == 1 {
        Err(AtomicWriteError {
            error: OpenDbError::Storage(
                "injected pre-rename rotation closing persist failure".to_owned(),
            ),
            renamed: false,
        })
    } else {
        let written = write_state_file_atomic_classified(&state.state_path.clone(), move |file| {
            RetainedLog::write_state(file, final_candidate)
        })
        .await;
        inject_persist_failure_mode(written, fail_mode, "rotation closing persist")
    };
    let new_logs = match written {
        Ok(new_logs) => new_logs,
        Err(failure) => {
            state.apply_failed = true;
            state.record_rotation_failure(format!(
                "W4 closing persist failed (renamed={}); store frozen for recovery: {}",
                failure.renamed, failure.error
            ));
            return RotationOutcome::FailedAfterIntent;
        }
    };

    // Publish the adopted base under the new watermark in the same
    // critical section (Rule S-4): memory, cache and the published
    // tuple move together, after durability.
    state.logs = new_logs;
    state.wal_base = Some(new_wal_base);
    state.wal_generation = new_generation;
    state.applied_wal_len = Some(suffix_len);
    match state
        .root_range
        .cached_applied_projection((new_generation - 1, applied_wal_len))
        .await
    {
        Ok(cached) => {
            let mut snapshot = (*cached).clone();
            snapshot.set_wal_generation(new_generation);
            state
                .root_range
                .commit_semantic_append_snapshot(snapshot, suffix_len)
                .await;
        }
        Err(error) => {
            state.apply_failed = true;
            state.record_rotation_failure(format!(
                "W4 applied view missing under the old watermark; store frozen for recovery: {error}"
            ));
            return RotationOutcome::FailedAfterIntent;
        }
    }
    state.publish();
    tracing::info!(
        generation_index = selected.index,
        last_log_id = %format_snapshot_log_id(selected),
        from_wal_len = applied_wal_len,
        suffix_len,
        wal_generation = new_generation,
        elapsed_ms = u64::try_from(rotation_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "raft.snapshot W4 WAL rotated"
    );
    RotationOutcome::Rotated
}

impl RaftLogReader<RootRangeTypeConfig> for SharedRaftLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + openraft::OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<RootRangeEntry>, std::io::Error> {
        let range = (range.start_bound().cloned(), range.end_bound().cloned());
        let logs = self.0.lock().await.logs.clone();
        tokio::task::spawn_blocking(move || {
            logs.read_range(range).map(|(_, entry)| entry).collect()
        })
        .await
        .map_err(storage_io_error)?
    }

    // openraft 0.10 moved `read_vote()` from the log storage to the log reader: openraft reads the
    // vote through the reader that `get_log_reader()` returns.
    async fn read_vote(&mut self) -> Result<Option<RootRangeVote>, std::io::Error> {
        Ok(self.0.lock().await.vote)
    }
}

impl RaftLogReader<RootRangeTypeConfig> for RootRangeRaftLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + openraft::OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<RootRangeEntry>, std::io::Error> {
        let mut reader = self.store.state.clone();
        reader.try_get_log_entries(range).await
    }

    async fn read_vote(&mut self) -> Result<Option<RootRangeVote>, std::io::Error> {
        let mut reader = self.store.state.clone();
        reader.read_vote().await
    }
}

impl RaftLogStorage<RootRangeTypeConfig> for RootRangeRaftLogStore {
    type LogReader = SharedRaftLogStore;

    async fn get_log_state(&mut self) -> Result<LogState<RootRangeTypeConfig>, std::io::Error> {
        let state = self.store.state.0.lock().await;
        Ok(LogState {
            last_purged_log_id: state.last_purged_log_id,
            last_log_id: state.last_log_id(),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.store.state.clone()
    }

    async fn save_vote(&mut self, vote: &RootRangeVote) -> Result<(), std::io::Error> {
        let mut state = self.store.state.0.lock().await;
        state.vote = Some(*vote);
        state.persist().await
    }

    async fn save_committed(
        &mut self,
        committed: Option<RootRangeLogId>,
    ) -> Result<(), std::io::Error> {
        let mut state = self.store.state.0.lock().await;
        state.committed = committed;
        state.persist().await
    }

    async fn read_committed(&mut self) -> Result<Option<RootRangeLogId>, std::io::Error> {
        Ok(self.store.state.0.lock().await.committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<RootRangeTypeConfig>,
    ) -> Result<(), std::io::Error>
    where
        I: IntoIterator<Item = RootRangeEntry> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        let result = async {
            let mut state = self.store.state.0.lock().await;
            for entry in entries {
                state.logs.insert(entry.log_id.index, entry);
            }
            state.persist().await
        }
        .await;

        // The entries are readable once the state is written; the callback reports the flush to
        // openraft, as the 0.9 `append_to_log` did by returning.
        match &result {
            Ok(()) => callback.io_completed(Ok(())),
            Err(err) => callback.io_completed(Err(storage_io_error(err))),
        }
        result
    }

    // `delete_conflict_logs_since(log_id)` removed the logs from `log_id.index` on; 0.10's
    // `truncate_after(last_log_id)` keeps the logs up to and including `last_log_id`.
    async fn truncate_after(
        &mut self,
        last_log_id: Option<RootRangeLogId>,
    ) -> Result<(), std::io::Error> {
        let mut state = self.store.state.0.lock().await;
        state.logs.retain(|index| match last_log_id {
            Some(last_log_id) => index <= last_log_id.index,
            None => false,
        });
        state.persist().await
    }

    /// Prefix purge P1-P3 (design section 7.2): the only refusal
    /// left is P1's coverage invariant against the durable
    /// selection; there is deliberately no configuration gate of
    /// any kind here (Rule S-8) — purge executes whenever a
    /// selection covers its argument, including the purge openraft
    /// queues immediately after an install on a builds-off node.
    /// WAL rotation is attempted after P2 and its result is never
    /// returned from here (P3).
    async fn purge(&mut self, log_id: RootRangeLogId) -> Result<(), std::io::Error> {
        let _purge_span = opendb_common::perf_timing::Span::start(&PERF_SNAPSHOT_PURGE);
        let purge_started = Instant::now();
        let mut state = self.store.state.0.lock().await;
        if state.apply_failed {
            return Err(storage_io_error(
                "Raft apply failed and the store requires recovery",
            ));
        }
        // P1: the durable selection (and the applied prefix) must
        // cover the argument, or this is a contract violation.
        // `Err` without mutating anything; unreachable when
        // openraft's own guarantees hold.
        let selected = state
            .current_snapshot
            .as_ref()
            .and_then(|meta| meta.last_log_id);
        let covered = selected.is_some_and(|ls| log_id <= ls)
            && state
                .last_applied
                .is_some_and(|last_applied| log_id <= last_applied);
        if !covered {
            let message = format!(
                "purge {log_id} exceeds the durable snapshot selection {selected:?} or the applied prefix {:?}; refusing without mutation",
                state.last_applied
            );
            state.snapshot_last_error = Some(message.clone());
            return Err(storage_io_error(message));
        }

        // P2: candidate-first persist of the prefix drop. Replaying
        // an already-covered purge is a no-op here (rotation below
        // still retries, which is the point of the retry).
        let already_purged = state
            .last_purged_log_id
            .is_some_and(|purged| purged >= log_id);
        if !already_purged {
            let mut candidate_logs = state.logs.clone();
            let dropped = candidate_logs.drop_prefix(log_id.index);
            let mut candidate_rejections = state.rejections.clone();
            for dropped_id in &dropped {
                candidate_rejections.remove(&log_id_key(dropped_id));
            }
            let new_purged = Some(match state.last_purged_log_id {
                Some(purged) if purged >= log_id => purged,
                _ => log_id,
            });
            let candidate = state.persisted_document_with(
                candidate_logs,
                candidate_rejections.clone(),
                new_purged,
            );
            let fail_mode = self.store.purge_test_persist_failure_mode_take();
            if fail_mode == 1 {
                return Err(storage_io_error(
                    "injected pre-rename purge persist failure",
                ));
            }
            let written =
                write_state_file_atomic_classified(&state.state_path.clone(), move |file| {
                    RetainedLog::write_state(file, candidate)
                })
                .await;
            let written = inject_persist_failure_mode(written, fail_mode, "purge persist");
            match written {
                Ok(new_logs) => {
                    state.logs = new_logs;
                    state.rejections = candidate_rejections;
                    state.last_purged_log_id = new_purged;
                    tracing::info!(
                        generation_index = log_id.index,
                        last_log_id = %format_snapshot_log_id(log_id),
                        dropped_entries = dropped.len(),
                        retained_entries = state.logs.len(),
                        elapsed_ms = u64::try_from(purge_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                        "raft.snapshot P2 log prefix purged"
                    );
                }
                Err(failure) if failure.renamed => {
                    // Ambiguous: disk may already hold the purged
                    // document. Freeze for recovery (F-10) rather
                    // than guess, as in B5.
                    state.apply_failed = true;
                    return Err(storage_io_error(format!(
                        "persist purge through {log_id}: {}",
                        failure.error
                    )));
                }
                Err(failure) => {
                    return Err(storage_io_error(format!(
                        "persist purge through {log_id}: {}",
                        failure.error
                    )));
                }
            }
        }

        // P3: rotation is a separate, decoupled maintenance step,
        // attempted after P2 (and retried here on a replayed purge)
        // and never returned from `purge()`.
        let _ = attempt_wal_rotation(&self.store, &mut state).await;
        Ok(())
    }
}

impl RaftStateMachine<RootRangeTypeConfig> for RootRangeRaftStore {
    type SnapshotData = SnapshotFile;
    type SnapshotBuilder = RootRangeRaftSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<RootRangeLogId>,
            StoredMembershipOf<RootRangeTypeConfig>,
        ),
        std::io::Error,
    > {
        let state = self.state.0.lock().await;
        Ok((state.last_applied, state.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), std::io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<RootRangeTypeConfig>, std::io::Error>>
            + Unpin
            + openraft::OptionalSend,
    {
        #[cfg(any(test, feature = "test-forward-auth"))]
        let _apply = self.apply_gate.lock().await;
        let mut state = self.state.0.lock().await;
        if state.apply_failed {
            return Err(storage_io_error(
                "Raft apply failed and the store requires recovery",
            ));
        }
        let result = async {
            while let Some(entry_responder) = entries.next().await {
                let (entry, responder) = entry_responder?;
                let response = if state.already_applied(entry.log_id) {
                    // S1: verify the redelivery matches the retained entry,
                    // then rebuild the response from its persisted disposition.
                    match state.logs.read(entry.log_id.index)? {
                        Some(retained)
                            if retained.log_id == entry.log_id
                                && retained.payload == entry.payload => {}
                        _ => {
                            return Err(storage_io_error(format!(
                                "redelivered raft entry {} differs from retained log",
                                entry.log_id
                            )));
                        }
                    }
                    match state.rejections.get(&log_id_key(&entry.log_id)) {
                        Some(reason) => RootRangeResponse::Rejected(reason.clone()),
                        None => response_for_entry(&entry),
                    }
                } else {
                    match &entry.payload {
                        EntryPayload::Blank => {
                            state.last_applied = Some(entry.log_id);
                            state.persist().await?;
                            RootRangeResponse::Noop
                        }
                        EntryPayload::Membership(membership) => {
                            let prev_membership_id = *state.last_membership.log_id();
                            state.last_membership =
                                StoredMembership::new(Some(entry.log_id), membership.clone());
                            state.last_applied = Some(entry.log_id);
                            state.persist().await?;
                            state.last_applied_membership_transition =
                                Some((prev_membership_id, entry.log_id));
                            self.policy.set_applied_membership_id(Some(entry.log_id));
                            self.membership_applied_notify.notify_waiters();
                            if self.policy.snapshot_build_enabled() {
                                self.watchdog_notify.notify_waiters();
                            }
                            RootRangeResponse::Noop
                        }
                        EntryPayload::Normal(command) => {
                            state.apply_normal_entry(&entry, command).await?
                        }
                    }
                };

                state.publish();

                // §6.1 byte watchdog (09f-2): edge-triggered check inside
                // `apply()` after publish, never inside the proposal lane.
                // A positive threshold signals once on crossing the armed
                // level (`watchdog_arm_fired` prevents refiring on every
                // following apply while a build runs); the flag is coalesced
                // under the store mutex and the B6 forwarder performs the
                // trigger. The store never clears the flag here — Case 3
                // spawn, active preflight failure, B5's selection, or
                // install consume it (§6.3).
                if state.snapshot_byte_threshold > 0 && !state.watchdog_arm_fired {
                    let armed = if state.watchdog_armed_level > 0 {
                        state.watchdog_armed_level
                    } else {
                        state.snapshot_byte_threshold
                    };
                    if state.snapshot_bytes_since_selected() >= armed {
                        state.watchdog_arm_fired = true;
                        state.watchdog_pending = true;
                        self.watchdog_notify.notify_waiters();
                    }
                }
                // §9.2 Activation apply-lag recheck on publish: if an
                // activation edge saw only the committed prefix qualifying
                // while apply lagged, trigger once apply reaches `next(L_s) + N`.
                if state.activation_recheck_on_publish
                    && state.snapshot_log_threshold > 0
                    && !state.activation_pending
                {
                    let n = state.snapshot_log_threshold;
                    let next_last_applied = state.last_applied.map(|id| id.index + 1).unwrap_or(0);
                    let next_selected = state
                        .current_snapshot
                        .as_ref()
                        .and_then(|m| m.last_log_id)
                        .map(|id| id.index + 1)
                        .unwrap_or(0);
                    if next_last_applied >= next_selected.saturating_add(n) {
                        state.activation_pending = true;
                        state.activation_recheck_on_publish = false;
                        self.watchdog_notify.notify_waiters();
                    }
                }

                // 0.10 answers the client through the responder paired with its entry instead of
                // returning a `Vec` of responses; a follower's entries carry no responder.
                if let Some(responder) = responder {
                    responder.send(response);
                }
            }

            Ok(())
        }
        .await;
        state.apply_failed = result.is_err();
        result
    }

    /// Design section 6.2 (B1): take the store mutex only long enough to
    /// read `(last_applied, last_membership, A)` and pin the matching
    /// applied view through the same cache path readers use. The builder
    /// then owns the pinned `Arc` and encodes without the mutex, so apply
    /// keeps running against its own working snapshot (Rule S-4).
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let pin = {
            let state = self.state.0.lock().await;
            pin_applied_snapshot(&state).await
        };
        match pin {
            Ok(pin) => {
                let job = SnapshotBuildJob::from_pin(
                    &pin,
                    self.builder_node_id,
                    self.effective_snapshot_max_bytes(),
                );
                RootRangeRaftSnapshotBuilder::Synchronous(SynchronousSnapshotBuilder {
                    store: self.clone(),
                    job: Some(job),
                    pin_error: None,
                })
            }
            Err(error) => RootRangeRaftSnapshotBuilder::Synchronous(SynchronousSnapshotBuilder {
                store: self.clone(),
                job: None,
                pin_error: Some(error.to_string()),
            }),
        }
    }

    /// Design section 6.3: the only runtime entry (`force = false`)
    /// never blocks the state-machine worker on build work and never
    /// surfaces a build error to openraft (Rule S-8 — any `Err` from
    /// `build_snapshot()` would be `Fatal::StorageError`). Case 1
    /// hands out a finished background build as a `PrebuiltBuilder`
    /// whose `build_snapshot()` does no I/O; case 2 defers while a
    /// build runs; case 3 preflights, pins (B1), spawns the
    /// background B2-B5 task and returns `None`. The `force = true`
    /// startup path is section 6.4 (`force_snapshot_builder`).
    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self::SnapshotBuilder> {
        #[cfg(test)]
        self.try_create_snapshot_builder_calls
            .fetch_add(1, Ordering::SeqCst);
        if force {
            return Some(force_snapshot_builder(self).await);
        }

        let mut state = self.state.0.lock().await;

        // Case 1: completed slot populated. Take it (firing the
        // `completed_drained` signal the B6 forwarder waits on), lend
        // the generation under the lock (section 5.3), and hand out
        // the prebuilt builder. `watchdog_pending` is left untouched:
        // consuming a completed snapshot is not consuming a watchdog
        // request, and the flag must survive a trigger the engine
        // drops while its building flag is still set (section 6.3).
        if let Some(completed) = state.completed_snapshot.take() {
            self.completed_drained.notify_waiters();
            let lent = match state.snapshot_generations.get(&completed.generation_index) {
                Some(generation) => generation.lend(),
                None => Err(storage_io_error(format!(
                    "completed snapshot generation {} is not registered",
                    completed.generation_index
                ))),
            };
            return match lent {
                Ok(file) => Some(RootRangeRaftSnapshotBuilder::Prebuilt(PrebuiltBuilder {
                    meta: completed.meta,
                    file: Some(file),
                })),
                Err(error) => {
                    // The slot is taken; the lend cannot fail by
                    // lifecycle (open-under-lock), so this is a
                    // genuine storage failure. Count it and defer —
                    // `None` is the only channel this entry point has,
                    // and openraft must never see a build `Err`.
                    state.snapshot_build_failures += 1;
                    state.snapshot_last_error = Some(error.to_string());
                    None
                }
            };
        }

        // Case 2: a background build is already running. Defer; its
        // completion re-triggers openraft through the forwarder.
        if state.snapshot_build_running {
            return None;
        }

        // Case 3 preflight (design §6.3, §§9.2/10.1): builds require
        // `snapshot_build_enabled()` — comparing the latch membership log
        // ID directly against `*state.last_membership.log_id()` under the
        // store mutex — or a single one-shot fixture trigger permit in
        // test/fixture builds. Peek the one-shot permit here and spend it
        // ONLY when committing to spawn below so Case-3 preflight refusals
        // never consume it (ODB-RAFT-16 item 4).
        let ordinary_allowed = self
            .policy
            .snapshot_build_enabled_for_applied_membership(*state.last_membership.log_id());
        let has_one_shot_permit = {
            #[cfg(any(test, feature = "test-forward-auth"))]
            {
                self.policy.has_fixture_one_shot_build_permit()
            }
            #[cfg(not(any(test, feature = "test-forward-auth")))]
            {
                false
            }
        };
        if !ordinary_allowed && !has_one_shot_permit {
            // Design §6.3 Case 3 / §9.2: inactive deferral leaves
            // `snapshot_last_error` unchanged (ODB-RAFT-17 R-5) and
            // PRESERVES `watchdog_pending`, `activation_pending` and the
            // existing byte threshold — B6 ignores these requests while
            // inactive and retries them on re-activation. (09f-1 cleared
            // `watchdog_pending` here; harmless at threshold 0/policy
            // Never, ODB-RAFT-17 R-6; 09f-2 arms the threshold so the
            // flag must survive.)
            self.snapshot_build_inactive_deferrals
                .fetch_add(1, Ordering::SeqCst);
            drop(state);
            return None;
        }
        if state.apply_failed {
            // F-10 lockout: `persist()` refuses every write once the
            // store is frozen for recovery, and a spawned build would
            // reach B5's direct candidate write of `raft-state.json`
            // on a later trigger. Refuse before spawning, consume the
            // pending requests so the forwarder cannot spin, and
            // leave any completed slot (case 1, above) untouched —
            // handing it out writes nothing.
            state.snapshot_last_error =
                Some("Raft apply failed and the store requires recovery".to_owned());
            state.watchdog_pending = false;
            state.activation_pending = false;
            state.activation_recheck_on_publish = false;
            drop(state);
            self.watchdog_notify.notify_waiters();
            return None;
        }
        let Some(last_applied) = state.last_applied else {
            state.snapshot_last_error = Some("no applied log entry to snapshot".to_owned());
            state.watchdog_pending = false;
            state.activation_pending = false;
            state.activation_recheck_on_publish = false;
            drop(state);
            self.watchdog_notify.notify_waiters();
            return None;
        };
        let already_covered = state
            .current_snapshot_index
            .and_then(|index| state.snapshot_generations.get(&index))
            .and_then(|generation| generation.meta.last_log_id)
            .is_some_and(|covered| covered >= last_applied);
        if already_covered {
            // B1 skip: the selected generation already answers
            // `get_current_snapshot()` for this exact prefix. Consume
            // any stale pending requests and wake waiters so the
            // forwarder cannot spin on an already-covered prefix.
            state.watchdog_pending = false;
            state.activation_pending = false;
            state.activation_recheck_on_publish = false;
            state.watchdog_armed_level = state.snapshot_byte_threshold;
            state.watchdog_arm_fired = false;
            drop(state);
            self.watchdog_notify.notify_waiters();
            return None;
        }

        // §10.1 / §6.3 MIN_FREE_BYTES enforcement (UNVERIFIED-6 resolved
        // via POSIX `libc::statvfs`, BR09f-EX2): measure actual available
        // free space on the data-dir filesystem and refuse non-fatally when
        // available space is below the configured floor. On refusal, record
        // `snapshot_last_error` and `snapshot_build_failures`, consume both
        // pending requests with the §6.1 failure re-arm, and return `None`.
        let min_free_bytes = self.policy.min_free_bytes();
        if min_free_bytes > 0 {
            let snapshot_dir = containing_dir(&state.state_path);
            let refusal = match available_disk_bytes_for_dir(&snapshot_dir) {
                Ok(free_bytes) if free_bytes < min_free_bytes => Some(format!(
                    "snapshot build refused: available free space {free_bytes} bytes is below MIN_FREE_BYTES floor {min_free_bytes}"
                )),
                Ok(_) => None,
                Err(err) => Some(format!(
                    "snapshot build refused: measure free space on {}: {err}",
                    snapshot_dir.display()
                )),
            };
            if let Some(message) = refusal {
                tracing::warn!("{message}");
                state.snapshot_build_failures += 1;
                state.snapshot_last_error = Some(message);
                state.watchdog_pending = false;
                state.activation_pending = false;
                state.activation_recheck_on_publish = false;
                if state.snapshot_byte_threshold > 0 {
                    let failure_point_bytes = state.snapshot_bytes_since_selected();
                    state.watchdog_armed_level =
                        failure_point_bytes.saturating_add(state.snapshot_byte_threshold);
                    state.watchdog_arm_fired = false;
                }
                drop(state);
                self.watchdog_notify.notify_waiters();
                return None;
            }
        }

        // B1: pin under the store mutex (section 6.2). The guard is
        // held across the cache lookup, as in the r1 builder.
        let job = match pin_applied_snapshot(&state).await {
            Ok(pin) => SnapshotBuildJob::from_pin(
                &pin,
                self.builder_node_id,
                self.effective_snapshot_max_bytes(),
            ),
            Err(error) => {
                state.snapshot_build_failures += 1;
                state.snapshot_last_error = Some(error.to_string());
                state.watchdog_pending = false;
                state.activation_pending = false;
                state.activation_recheck_on_publish = false;
                if state.snapshot_byte_threshold > 0 {
                    let failure_point_bytes = state.snapshot_bytes_since_selected();
                    state.watchdog_armed_level =
                        failure_point_bytes.saturating_add(state.snapshot_byte_threshold);
                    state.watchdog_arm_fired = false;
                }
                drop(state);
                self.watchdog_notify.notify_waiters();
                return None;
            }
        };

        // Only a spawn may spend the one-shot fixture permit (design §6.3,
        // ODB-RAFT-16 item 4). Re-check atomically in case `set_gates`
        // cleared it concurrently.
        if !ordinary_allowed {
            #[cfg(any(test, feature = "test-forward-auth"))]
            let consumed = self.policy.take_fixture_one_shot_build_permit();
            #[cfg(not(any(test, feature = "test-forward-auth")))]
            let consumed = false;
            if !consumed {
                state.watchdog_pending = false;
                state.activation_pending = false;
                state.activation_recheck_on_publish = false;
                drop(state);
                self.watchdog_notify.notify_waiters();
                return None;
            }
        }

        // Spawn consumed any pending request (design §6.3 case 3) and marks
        // the current armed level fired so subsequent `apply()` calls during
        // the encode do not re-set `watchdog_pending` on every entry.
        state.snapshot_build_running = true;
        state.watchdog_pending = false;
        state.activation_pending = false;
        state.activation_recheck_on_publish = false;
        state.watchdog_arm_fired = true;
        #[cfg(test)]
        self.snapshot_build_spawns.fetch_add(1, Ordering::SeqCst);
        drop(state);
        self.watchdog_notify.notify_waiters();

        tokio::spawn(run_background_snapshot_build(self.clone(), job));
        None
    }

    /// State-machine snapshot install I1-I5 (design §8.3, Rule S-4/S-8):
    /// - I1 (no store mutex): full strict ODS1 decode + header/meta/bootstrap
    ///   cross-check (defense in depth; receiver already ran all peer checks
    ///   in §8.2 before `install_full_snapshot`).
    /// - I2: make the received generation durable as `snapshot-<index>.odsn`
    ///   using the keep/overwrite rule (keep only a selected or actively lent
    ///   same-index file whose verified header matches `meta.last_log_id` as
    ///   a full ID; overwrite any unselected residue, unreadable file, or
    ///   different-term same-index file).
    /// - I3/I4: under the store mutex, check idempotent retry / non-regression
    ///   and unfenced WAL, then replace `commit.wal` under install's dedicated
    ///   `pending_snapshot_install` intent (skipping I4.1-I4.2 on the empty-WAL
    ///   shortcut when `old_wal_len == 0`). Any failure of I4.3's closing
    ///   persist — before or after its own rename — sets `apply_failed = true`.
    ///   On success, atomically swap state, clear the completed slot (firing
    ///   `completed_drained`), retire the prior generation, install the new
    ///   applied view under `(wal_generation, 0)`, and publish.
    /// - I5: return `Ok(())` only after I4's persist and publish.
    async fn install_snapshot(
        &mut self,
        meta: &RootRangeSnapshotMeta,
        mut snapshot: Self::SnapshotData,
    ) -> Result<(), std::io::Error> {
        // Release the pre-core AppendEntries gate immediately upon SM entry:
        // `RaftCore` has already run `FollowingHandler::install_full_snapshot`
        // (including both panic assertions) and advanced `local_committed()`
        // before dispatching `Command::InstallFullSnapshot` here, so holding
        // the gate across I1-I4 decode and disk I/O would only starve peer
        // RPCs and heartbeats.
        if let Some(mut gate) = snapshot.install_gate.take() {
            gate.release();
        }
        // Receiver-admitted installs carry `install_permitted = true` captured
        // once before `install_full_snapshot` so a concurrent runtime gate flip
        // between admission and SM execution never returns `Err` to openraft
        // (Rule S-8). Direct callers without that admission token still honor
        // the live gate as defense-in-depth.
        if !snapshot.install_permitted && !self.policy.snapshots_permitted() {
            return Err(snapshots_disabled_error());
        }
        #[cfg(any(test, feature = "test-forward-auth"))]
        self.install_snapshot_calls.fetch_add(1, Ordering::SeqCst);
        #[cfg(test)]
        {
            self.install_sm_entered.notify_waiters();
            let _sm_pause = self.install_sm_pause.lock().await;
        }

        let install_started = Instant::now();
        let last_log_id = meta
            .last_log_id
            .ok_or_else(|| storage_io_error("install snapshot meta has no last_log_id"))?;
        let index = last_log_id.index;

        let (state_path, configured_bootstrap) = {
            let state = self.state.0.lock().await;
            (
                state.state_path.clone(),
                state.root_range.bootstrap_replica_node_ids.clone(),
            )
        };
        let dir = containing_dir(&state_path);
        let generation_path = snapshot_generation_path(&dir, index);

        // I1: decode off to the side without holding the store mutex.
        let _decode_span = opendb_common::perf_timing::Span::start(&PERF_SNAPSHOT_INSTALL_DECODE);
        let SnapshotFile {
            file,
            loan: _loan,
            staging_path,
            install_permitted: _,
            install_gate: _,
        } = snapshot;
        let expected_meta = meta.clone();
        let dir_for_i1 = dir.clone();
        let generation_for_i1 = generation_path.clone();
        let std_file = file.into_std().await;
        let (decoded, staging_path) = tokio::task::spawn_blocking(
            move || -> Result<(snapshot::DecodedSnapshot, PathBuf), std::io::Error> {
                use std::io::{Seek as _, SeekFrom};
                let mut std_file = std_file;
                std_file.seek(SeekFrom::Start(0))?;
                let decoded = snapshot::decode(&mut std_file).map_err(std::io::Error::from)?;
                if expected_meta.last_log_id != Some(decoded.header.last_log_id) {
                    return Err(storage_io_error(format!(
                        "install snapshot header last_log_id {} disagrees with meta {:?}",
                        decoded.header.last_log_id, expected_meta.last_log_id
                    )));
                }
                if decoded.header.last_membership != expected_meta.last_membership {
                    return Err(storage_io_error(
                        "install snapshot header last_membership disagrees with meta",
                    ));
                }
                if decoded.header.bootstrap_replica_node_ids != configured_bootstrap {
                    return Err(storage_io_error(format!(
                        "install snapshot bootstrap_replica_node_ids {:?} differ from configured {configured_bootstrap:?}",
                        decoded.header.bootstrap_replica_node_ids
                    )));
                }
                if decoded.replay.count as u64 != decoded.header.applied_normal_count {
                    return Err(storage_io_error(
                        "install snapshot applied_normal_count disagrees with decoded replay",
                    ));
                }
                let staging_path = match staging_path {
                    Some(path) => path,
                    None => {
                        // Direct caller without a receiver staging file: copy
                        // the verified stream into a synced staging file so I2
                        // can rename it atomically.
                        std::fs::create_dir_all(&dir_for_i1)?;
                        let temp = temp_state_path(&generation_for_i1);
                        let mut out = std::fs::OpenOptions::new()
                            .create(true)
                            .truncate(true)
                            .write(true)
                            .open(&temp)?;
                        std_file.seek(SeekFrom::Start(0))?;
                        std::io::copy(&mut std_file, &mut out)?;
                        out.sync_all()?;
                        temp
                    }
                };
                Ok((decoded, staging_path))
            },
        )
        .await
        .map_err(|err| storage_io_error(format!("install snapshot I1 decode task failed: {err}")))??;

        let crash_stage = self.install_test_crash_stage_take();
        let retired;
        let drained_slot;
        let cleared_watchdog;
        {
            let mut state = self.state.0.lock().await;
            if state.apply_failed {
                let _ = fs::remove_file(&staging_path).await;
                return Err(storage_io_error(
                    "Raft apply failed and the store requires recovery",
                ));
            }
            // Non-regression / idempotent retry (design §8.3): refuse
            // `L_s <= last_applied` with a success-shaped no-op only
            // when `L_s == last_applied` as a full log ID, error otherwise.
            if let Some(last_applied) = state.last_applied {
                if last_applied == last_log_id {
                    let _ = fs::remove_file(&staging_path).await;
                    return Ok(());
                }
                if last_applied > last_log_id || last_applied.index >= last_log_id.index {
                    let _ = fs::remove_file(&staging_path).await;
                    return Err(storage_io_error(format!(
                        "install snapshot {last_log_id} would not advance past last_applied {last_applied}"
                    )));
                }
            }

            // I2: keep an existing same-index file ONLY if it is already
            // the selected generation or holds active loans (`loans > 0`)
            // AND its verified header `last_log_id` equals `meta.last_log_id`
            // as a full ID; overwrite every other residue.
            let is_selected = state
                .current_snapshot
                .as_ref()
                .and_then(|current| current.last_log_id)
                == Some(last_log_id)
                && state.current_snapshot_index == Some(index);
            let is_lent = state
                .snapshot_generations
                .get(&index)
                .is_some_and(|generation| generation.loan_count() > 0);
            let mut kept_existing_file = false;
            if (is_selected || is_lent) && generation_path.exists() {
                let verify_path = generation_path.clone();
                let verified_existing = tokio::task::spawn_blocking(move || {
                    let file = std::fs::File::open(&verify_path)?;
                    snapshot::verify(file).map_err(std::io::Error::from)
                })
                .await;
                if let Ok(Ok(existing_header)) = verified_existing
                    && snapshot_headers_match_selection(&existing_header, &decoded.header)
                {
                    kept_existing_file = true;
                }
            }
            if kept_existing_file {
                let _ = fs::remove_file(&staging_path).await;
            } else {
                fs::create_dir_all(&dir).await.map_err(|err| {
                    storage_io_error(format!(
                        "create snapshot directory {}: {err}",
                        dir.display()
                    ))
                })?;
                if let Err(err) = fs::rename(&staging_path, &generation_path).await {
                    let _ = fs::remove_file(&staging_path).await;
                    return Err(storage_io_error(format!(
                        "install snapshot I2 rename {} to {}: {err}",
                        staging_path.display(),
                        generation_path.display()
                    )));
                }
                sync_directory(&generation_path, dir.clone())
                    .await
                    .map_err(apply_io_error)?;
            }
            tracing::info!(
                generation_index = index,
                last_log_id = %format_snapshot_log_id(last_log_id),
                kept_existing = kept_existing_file,
                elapsed_ms = u64::try_from(install_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "raft.snapshot I2 generation durable"
            );
            if crash_stage == 1 {
                return Err(storage_io_error(
                    "injected crash after install_snapshot I2 (generation durable, state untouched)",
                ));
            }

            // I3: require the WAL unfenced and prepare the replacement
            // state without mutating in-memory state yet.
            let wal = state.root_range.wal.clone();
            let fenced =
                wal.failure().is_some() || wal.recovery_fence_present().await.unwrap_or(true);
            if fenced {
                return Err(storage_io_error(
                    "WAL is fenced (failure recorded or recovery fence present); install refused",
                ));
            }

            let new_snapshot_base = SnapshotBase {
                generation_index: index,
                applied_normal_count: decoded.header.applied_normal_count,
                wal_abs_offset: 0,
                tail_tx_id: decoded.header.tail_tx_id,
                tail_ts: decoded.header.tail_ts,
                last_split: decoded.header.last_split,
                last_merge: decoded.header.last_merge,
                next_table_generation: decoded.header.next_table_generation,
                bootstrap_replica_node_ids: decoded.header.bootstrap_replica_node_ids.clone(),
            };
            let new_wal_base = WalBase {
                log_id: last_log_id,
                applied_normal_count: decoded.header.applied_normal_count,
                wal_abs_offset: 0,
            };
            let mut new_logs = state.logs.clone();
            new_logs.drop_prefix(index);
            let new_last_purged = Some(match state.last_purged_log_id {
                Some(purged) if purged >= last_log_id => purged,
                _ => last_log_id,
            });
            let new_generation = state.wal_generation + 1;

            // I4: WAL replacement under `pending_snapshot_install`.
            // Empty-WAL shortcut (§8.3 I4): when `old_wal_len == 0`
            // (truncating any unapplied tail if present so physical
            // length is 0), skip I4.1-I4.2 completely — never write
            // an intent with `old_wal_len == 0`.
            let old_wal_len = state.applied_wal_len.unwrap_or(0);
            let physical_wal_len = wal.physical_len().map_err(apply_io_error)?;
            if old_wal_len == 0
                && physical_wal_len > 0
                && let Err(err) = wal.truncate_and_sync(0).await
            {
                state.apply_failed = true;
                return Err(apply_io_error(err));
            }
            if old_wal_len > 0 {
                // I4.1: persist `pending_snapshot_install` while keeping
                // the old applied/selection/WAL state intact.
                let mut intent_candidate = state.persisted_document();
                intent_candidate.version = RAFT_STORE_VERSION_V3;
                intent_candidate.wal_generation = Some(state.wal_generation);
                intent_candidate.pending_snapshot_install = Some(PendingSnapshotInstall {
                    meta: meta.clone(),
                    snapshot_base: new_snapshot_base.clone(),
                    old_wal_len,
                });
                let written =
                    write_state_file_atomic_classified(&state.state_path.clone(), move |file| {
                        RetainedLog::write_state(file, intent_candidate)
                    })
                    .await;
                match written {
                    Ok(updated_logs) => {
                        state.logs = updated_logs;
                        tracing::info!(
                            generation_index = index,
                            last_log_id = %format_snapshot_log_id(last_log_id),
                            old_wal_len,
                            elapsed_ms = u64::try_from(install_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                            "raft.snapshot I4.1 install intent persisted"
                        );
                    }
                    Err(failure) if failure.renamed => {
                        state.apply_failed = true;
                        return Err(storage_io_error(format!(
                            "I4.1 pending_snapshot_install persist failed after rename: {}",
                            failure.error
                        )));
                    }
                    Err(failure) => {
                        return Err(storage_io_error(format!(
                            "I4.1 pending_snapshot_install persist failed before rename: {}",
                            failure.error
                        )));
                    }
                }
                if crash_stage == 2 {
                    state.apply_failed = true;
                    return Err(storage_io_error(
                        "injected crash after install_snapshot I4.1 (intent durable, old WAL intact)",
                    ));
                }

                // I4.2: stage an empty WAL (`commit.wal.rotate.tmp`, 0 bytes),
                // `sync_all` it, rename over `commit.wal`, sync file + dir,
                // and reset the `Wal` durable-length cache to 0.
                let tmp_wal = dir.join("commit.wal.rotate.tmp");
                let staged = async {
                    let empty = fs::OpenOptions::new()
                        .create(true)
                        .truncate(true)
                        .write(true)
                        .open(&tmp_wal)
                        .await?;
                    empty.sync_all().await?;
                    drop(empty);
                    Ok::<_, std::io::Error>(())
                }
                .await;
                if let Err(err) = staged {
                    let _ = fs::remove_file(&tmp_wal).await;
                    state.apply_failed = true;
                    return Err(storage_io_error(format!(
                        "I4.2 stage empty WAL failed: {err}"
                    )));
                }
                if let Err(err) = wal.install_rotated_tmp(&tmp_wal, 0).await {
                    state.apply_failed = true;
                    return Err(storage_io_error(format!(
                        "I4.2 rename empty WAL failed: {err}"
                    )));
                }
                if crash_stage == 3 {
                    state.apply_failed = true;
                    return Err(storage_io_error(
                        "injected crash after install_snapshot I4.2 (empty WAL renamed, closing persist missing)",
                    ));
                }
            }

            // I4.3: persist the final replacement state. ANY failure —
            // before or after its own rename — sets `apply_failed = true`
            // immediately (design §8.3 I4.3).
            let mut final_candidate =
                state.persisted_document_with(new_logs, BTreeMap::new(), new_last_purged);
            final_candidate.version = RAFT_STORE_VERSION_V3;
            final_candidate.last_applied = Some(last_log_id);
            final_candidate.last_membership = meta.last_membership.clone();
            final_candidate.current_snapshot = Some(meta.clone());
            final_candidate.snapshot_base = Some(new_snapshot_base.clone());
            final_candidate.wal_base = Some(new_wal_base.clone());
            final_candidate.applied_normal_count = decoded.replay.count;
            final_candidate.applied_wal_len = Some(0);
            final_candidate.wal_generation = Some(new_generation);
            final_candidate.pending_wal_rotation = None;
            final_candidate.pending_snapshot_install = None;

            let fail_mode = self.install_test_persist_failure_mode_take();
            let written = if fail_mode == 1 {
                Err(AtomicWriteError {
                    error: OpenDbError::Storage(
                        "injected pre-rename install closing persist failure".to_owned(),
                    ),
                    renamed: false,
                })
            } else {
                let written =
                    write_state_file_atomic_classified(&state.state_path.clone(), move |file| {
                        RetainedLog::write_state(file, final_candidate)
                    })
                    .await;
                inject_persist_failure_mode(written, fail_mode, "install closing persist")
            };
            let persisted_logs = match written {
                Ok(logs) => logs,
                Err(failure) => {
                    state.apply_failed = true;
                    return Err(storage_io_error(format!(
                        "I4.3 closing persist failed (renamed={}): {}",
                        failure.renamed, failure.error
                    )));
                }
            };

            // Atomic in-memory swap + publish (Rule S-4, I3/I4.3):
            // clear any populated completed slot, retire prior
            // generations (keeping lent ones readable), install the
            // decoded replay under `(new_generation, 0)`, and publish.
            state.logs = persisted_logs;
            state.last_applied = Some(last_log_id);
            state.last_membership = meta.last_membership.clone();
            // Design §§9.2, 10.1: snapshot install clears the apply()
            // membership-transition pair and mirrors only the applied
            // membership log ID (never reads latch or capability state).
            state.last_applied_membership_transition = None;
            self.policy
                .set_applied_membership_id(*state.last_membership.log_id());
            state.current_snapshot = Some(meta.clone());
            state.snapshot_base = Some(new_snapshot_base);
            state.wal_base = Some(new_wal_base);
            state.store_version = RAFT_STORE_VERSION_V3;
            state.wal_generation = new_generation;
            state.last_purged_log_id = new_last_purged;
            state.applied_normal_count = decoded.replay.count;
            state.applied_wal_len = Some(0);
            state.rejections.clear();
            let generation_bytes = if kept_existing_file
                && let Some(existing) = state.snapshot_generations.get_mut(&index)
            {
                existing.meta = meta.clone();
                existing.bytes
            } else {
                let generation_bytes = fs::metadata(&generation_path)
                    .await
                    .map(|m| m.len())
                    .unwrap_or(0);
                state.snapshot_generations.insert(
                    index,
                    SnapshotGeneration {
                        meta: meta.clone(),
                        path: generation_path,
                        loans: Arc::new(AtomicUsize::new(0)),
                        bytes: generation_bytes,
                    },
                );
                generation_bytes
            };
            state.current_snapshot_index = Some(index);
            state.last_built_duration_ms = None;
            retired = reap_retired_generations(&mut state);
            drained_slot = state.completed_snapshot.take().is_some();
            cleared_watchdog = state.watchdog_pending || state.activation_pending;
            state.watchdog_pending = false;
            state.activation_pending = false;
            state.activation_recheck_on_publish = false;
            state.watchdog_armed_level = state.snapshot_byte_threshold;
            state.watchdog_arm_fired = false;
            state
                .root_range
                .install_recovered_projection(decoded.replay, new_generation, 0)
                .await;
            state.publish();
            tracing::info!(
                generation_index = index,
                last_log_id = %format_snapshot_log_id(last_log_id),
                bytes = generation_bytes,
                wal_generation = new_generation,
                elapsed_ms = u64::try_from(install_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "raft.snapshot I4 install committed"
            );
        }
        unlink_retired_generations(retired).await;
        if drained_slot {
            self.completed_drained.notify_waiters();
        }
        if cleared_watchdog {
            self.watchdog_notify.notify_waiters();
        }
        self.membership_applied_notify.notify_waiters();
        // I5: return success only after I4's persist and publish.
        Ok(())
    }

    /// Return the current generation (design section 5.3): the in-process
    /// build when one ran, otherwise the generation startup restored from
    /// the persisted selection. `None` only when nothing is selected.
    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<RootRangeTypeConfig, Self::SnapshotData>>, std::io::Error> {
        // Open under the store mutex with the loan held (section 5.3,
        // F-12): the lent handle can never race an unlink, so this
        // cannot fail with a lifecycle `ENOENT`. An open failure here
        // is a genuine storage failure and propagates (Rule S-8).
        match self.lend_current_snapshot().await? {
            Some((meta, file)) => Ok(Some(openraft::storage::Snapshot {
                meta,
                snapshot: file,
            })),
            None => Ok(None),
        }
    }
}

/// The pinned applied view for one build (design section 6.2, B1):
/// `(last_applied, membership, A)` plus the matching
/// `Arc<SemanticAppendSnapshot>`, taken under the store mutex through
/// the same cache path readers use. The build then owns the pinned
/// `Arc` and encodes without the mutex, so apply keeps running
/// against its own working snapshot (Rule S-4).
#[derive(Debug)]
struct PinnedSnapshot {
    meta: RootRangeSnapshotMeta,
    snapshot: Arc<SemanticAppendSnapshot>,
    bootstrap_replica_node_ids: Vec<OpenDbRaftNodeId>,
    /// Absolute WAL boundary at the pin (`wal_abs_s`, design §6.2). With
    /// no WAL rotation yet (`wal_base` absent, lot 09d) the absolute
    /// boundary is the file-relative applied length.
    wal_abs_offset: u64,
    snapshot_dir: PathBuf,
}

async fn pin_applied_snapshot(
    state: &RootRangeRaftStoreState,
) -> Result<PinnedSnapshot, std::io::Error> {
    let last_applied = state
        .last_applied
        .ok_or_else(|| storage_io_error("no applied log entry to snapshot"))?;
    let wal_len = state.applied_wal_len.unwrap_or(0);
    let snapshot = state
        .root_range
        .cached_applied_projection((state.wal_generation, wal_len))
        .await
        .map_err(apply_io_error)?;
    if snapshot.replay().count != state.applied_normal_count {
        return Err(storage_io_error(format!(
            "pinned snapshot has {} records but the store applied {}",
            snapshot.replay().count,
            state.applied_normal_count
        )));
    }
    Ok(PinnedSnapshot {
        meta: RootRangeSnapshotMeta {
            last_log_id: Some(last_applied),
            last_membership: state.last_membership.clone(),
        },
        snapshot,
        bootstrap_replica_node_ids: state.root_range.bootstrap_replica_node_ids.clone(),
        // Absolute boundary (design section 6.2): the file-relative
        // applied length plus whatever rotation already removed.
        wal_abs_offset: state.wal_base_abs_offset() + wal_len,
        snapshot_dir: containing_dir(&state.state_path),
    })
}

/// Everything one build (background B2-B5 or the synchronous section
/// 6.4 fallback) needs beyond the store: the pin and its paths.
#[derive(Clone, Debug)]
struct SnapshotBuildJob {
    meta: RootRangeSnapshotMeta,
    pinned: Arc<SemanticAppendSnapshot>,
    bootstrap_replica_node_ids: Vec<OpenDbRaftNodeId>,
    builder_node_id: u64,
    snapshot_dir: PathBuf,
    staging_path: PathBuf,
    generation_path: PathBuf,
    /// Absolute WAL boundary at the pin (`wal_abs_s`, design §6.2),
    /// persisted as `snapshot_base.wal_abs_offset` at B5.
    wal_abs_offset: u64,
    max_bytes: u64,
}

impl SnapshotBuildJob {
    fn from_pin(pin: &PinnedSnapshot, builder_node_id: u64, max_bytes: u64) -> Self {
        let last_log_id = pin
            .meta
            .last_log_id
            .expect("a pin always carries the applied log id it pinned");
        let generation_path = snapshot_generation_path(&pin.snapshot_dir, last_log_id.index);
        Self {
            meta: pin.meta.clone(),
            pinned: Arc::clone(&pin.snapshot),
            bootstrap_replica_node_ids: pin.bootstrap_replica_node_ids.clone(),
            builder_node_id,
            snapshot_dir: pin.snapshot_dir.clone(),
            staging_path: temp_state_path(&generation_path),
            generation_path,
            wal_abs_offset: pin.wal_abs_offset,
            max_bytes,
        }
    }
}

enum SnapshotBuildOutcome {
    /// `Some` only for the synchronous section 6.4 caller, which
    /// needs a lent handle to hand to openraft; background builds
    /// (`register_completed`) publish the completed slot instead and
    /// lend again at handoff (case 1), so they carry `None`.
    Selected(Option<SnapshotFile>),
    Superseded,
}

/// Run one build's B2-B5 (design section 6.3): encode to staging on a
/// blocking task (B2), sync + self-verify (B3), rename + directory
/// sync (B4), then the durable selection (B5: supersede check,
/// candidate-first persist, publish only on success). With
/// `register_completed` set (background builds), the completed slot
/// is populated and the build slot cleared in the same lock hold as
/// the selection; the synchronous section 6.4 fallback registers the
/// generation only. Every failure returns `Err` to the caller, never
/// to openraft: the background runner counts and discards it, the
/// synchronous builder surfaces it to the startup caller.
async fn build_snapshot_generation(
    store: &RootRangeRaftStore,
    job: &SnapshotBuildJob,
    register_completed: bool,
) -> Result<SnapshotBuildOutcome, std::io::Error> {
    let _encode_span = opendb_common::perf_timing::Span::start(&PERF_SNAPSHOT_ENCODE);
    let build_started = Instant::now();
    let last_log_id = job
        .meta
        .last_log_id
        .ok_or_else(|| storage_io_error("pinned snapshot has no last log id"))?;
    let index = last_log_id.index;

    // B2/B3 on a blocking task: encode to staging under the staged-size
    // cap, sync, then self-verify header/trailer and cross-check the
    // header against the pin.
    let expected_tables = job
        .pinned
        .replay()
        .projection()
        .tables_in_name_order()
        .count() as u64;
    let expected_rows: u64 = job
        .pinned
        .replay()
        .projection()
        .tables_in_name_order()
        .map(|(_, table)| table.rows.len() as u64)
        .sum();
    let expected_records = job.pinned.replay().count as u64;
    let source_meta = job.meta.clone();
    let bootstrap = job.bootstrap_replica_node_ids.clone();
    let builder_node_id = job.builder_node_id;
    let max_bytes = job.max_bytes;
    let staging_for_task = job.staging_path.clone();
    let pinned_for_task = Arc::clone(&job.pinned);
    let verified = tokio::task::spawn_blocking(
        move || -> Result<snapshot::SnapshotHeader, snapshot::SnapshotError> {
            use std::io::Write as _;
            let file = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&staging_for_task)?;
            let mut writer = snapshot::CappedWriter::new(file, max_bytes);
            {
                let replay = pinned_for_task.replay();
                snapshot::encode(
                    &snapshot::SnapshotSource {
                        last_log_id,
                        last_membership: source_meta.last_membership.clone(),
                        bootstrap_replica_node_ids: &bootstrap,
                        builder_node_id,
                        replay,
                    },
                    &mut writer,
                )?;
            }
            writer.flush()?;
            writer.into_inner().sync_all()?;
            let file = std::fs::File::open(&staging_for_task)?;
            snapshot::verify(file)
        },
    )
    .await;
    let header = match verified {
        Ok(Ok(header)) => header,
        Ok(Err(error)) => {
            let _ = fs::remove_file(&job.staging_path).await;
            return Err(std::io::Error::from(error));
        }
        Err(join_error) => {
            let _ = fs::remove_file(&job.staging_path).await;
            return Err(storage_io_error(format!(
                "snapshot encode task failed: {join_error}"
            )));
        }
    };
    if Some(header.last_log_id) != job.meta.last_log_id
        || header.last_membership != job.meta.last_membership
        || header.applied_normal_count != expected_records
        || header.table_count != expected_tables
        || header.row_count != expected_rows
    {
        let _ = fs::remove_file(&job.staging_path).await;
        return Err(storage_io_error(
            "snapshot self-verify header disagrees with the pinned applied view",
        ));
    }

    // B4: rename staging into the generation file, sync the parent
    // directory. The generation is durable but not yet selected.
    if let Err(error) = fs::rename(&job.staging_path, &job.generation_path).await {
        let _ = fs::remove_file(&job.staging_path).await;
        return Err(storage_io_error(format!(
            "rename snapshot staging {} to {}: {error}",
            job.staging_path.display(),
            job.generation_path.display()
        )));
    }
    if let Err(error) = sync_directory(&job.generation_path, job.snapshot_dir.clone()).await {
        return Err(storage_io_error(error.to_string()));
    }
    let durable_bytes = fs::metadata(&job.generation_path)
        .await
        .map(|m| m.len())
        .unwrap_or(0);
    tracing::info!(
        generation_index = index,
        last_log_id = %format_snapshot_log_id(last_log_id),
        bytes = durable_bytes,
        elapsed_ms = u64::try_from(build_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "raft.snapshot B4 generation durable"
    );

    // B5 (design §6.3): supersede check against the persisted
    // selection, candidate-first persist, then publish in memory under
    // the same lock hold — so a concurrent
    // `try_create_snapshot_builder(false)` can never observe the build
    // slot clear without the completed slot populated, and memory never
    // gets ahead of the durable selection.
    let base = SnapshotBase {
        generation_index: index,
        applied_normal_count: header.applied_normal_count,
        wal_abs_offset: job.wal_abs_offset,
        tail_tx_id: header.tail_tx_id,
        tail_ts: header.tail_ts,
        last_split: header.last_split,
        last_merge: header.last_merge,
        next_table_generation: header.next_table_generation,
        bootstrap_replica_node_ids: header.bootstrap_replica_node_ids.clone(),
    };
    let lent;
    let retired;
    let watchdog_fired;
    {
        let mut state = store.state.0.lock().await;
        // F-10 lockout before anything else under the lock: `persist()`
        // refuses every write once `apply_failed` froze the store for
        // recovery, but B5 writes its candidate through
        // `write_state_file_atomic_classified` directly, bypassing that
        // refusal. An in-flight build racing an `apply()` persist
        // failure (or a build after an ambiguous post-rename B5
        // failure) must therefore stop here, before the candidate is
        // built, leaving `raft-state.json` untouched; the generation
        // file renamed at B4 stays an unselected orphan for the next
        // startup to reclaim. The background runner records the
        // failure and clears the slot again; an explicit clear here
        // keeps the slot release valid for every caller.
        if state.apply_failed {
            if register_completed {
                state.snapshot_build_running = false;
            }
            state.snapshot_last_error =
                Some("Raft apply failed and the store requires recovery".to_owned());
            return Err(storage_io_error(
                "Raft apply failed and the store requires recovery",
            ));
        }
        // B5 step 1, supersede check: the persisted selection must still
        // be strictly behind `L_s` (and nothing covering `L_s` purged),
        // or this slow encode lost the race to a newer selection.
        let selected_last_log_id = state
            .current_snapshot
            .as_ref()
            .and_then(|meta| meta.last_log_id);
        let superseded = !(state
            .last_applied
            .is_some_and(|last_applied| last_applied >= last_log_id)
            && selected_last_log_id.is_none_or(|current| current < last_log_id)
            && state
                .last_purged_log_id
                .is_none_or(|purged| purged < last_log_id));
        if superseded {
            let selected_path = state
                .current_snapshot_index
                .and_then(|current| state.snapshot_generations.get(&current))
                .map(|generation| generation.path.clone());
            let wake_pending = if register_completed {
                state.snapshot_build_running = false;
                state.watchdog_pending || state.activation_pending
            } else {
                false
            };
            drop(state);
            if wake_pending {
                store.watchdog_notify.notify_waiters();
            }
            // Unless the new file *is* the selected generation's path
            // (same index; B4's rename already swapped in an equivalent
            // encoding of the same prefix), unlink the loser silently.
            if selected_path.as_deref() != Some(job.generation_path.as_path()) {
                let _ = fs::remove_file(&job.generation_path).await;
            }
            return Ok(SnapshotBuildOutcome::Superseded);
        }

        // B5 step 2, candidate document: the v3 selection plus the
        // rejection map pruned to indices `> L_s.index` (exact
        // `log_id_key` removal over the retained entries, design
        // §7.2), built without mutating the in-memory selection first.
        let mut pruned_rejections = state.rejections.clone();
        for (_entry_index, entry) in state.logs.read_range(..=index) {
            let entry = entry.map_err(|error| {
                storage_io_error(format!(
                    "decode retained entry while pruning snapshot rejections: {error}"
                ))
            })?;
            pruned_rejections.remove(&log_id_key(&entry.log_id));
        }
        let mut candidate = state.persisted_document();
        candidate.version = RAFT_STORE_VERSION_V3;
        candidate.current_snapshot = Some(job.meta.clone());
        candidate.snapshot_base = Some(base.clone());
        candidate.wal_generation = Some(state.wal_generation);
        candidate.rejections = Some(pruned_rejections.clone());

        // Test-only failure injection (section 12 acceptance): mode 1
        // fails provably before the rename, mode 2 reports the
        // directory sync after the rename as failed.
        let _persist_fail_mode = store.snapshot_test_persist_failure_mode_take();
        #[cfg(any(test, feature = "test-forward-auth"))]
        if _persist_fail_mode == 1 {
            return Err(storage_io_error(
                "injected pre-rename snapshot selection persist failure",
            ));
        }
        let written = write_state_file_atomic_classified(&state.state_path.clone(), move |file| {
            RetainedLog::write_state(file, candidate)
        })
        .await;
        #[cfg(any(test, feature = "test-forward-auth"))]
        let written = if _persist_fail_mode == 2 {
            match written {
                Ok(_) => Err(AtomicWriteError {
                    error: OpenDbError::Storage(
                        "injected directory-sync failure after snapshot selection rename"
                            .to_owned(),
                    ),
                    renamed: true,
                }),
                Err(failure) => Err(failure),
            }
        } else {
            written
        };
        let new_logs = match written {
            Ok(new_logs) => new_logs,
            Err(failure) if failure.renamed => {
                // Ambiguous: the rename already committed, so disk may
                // hold the new selection while memory does not. Freeze
                // the store for recovery (F-10) rather than guess;
                // openraft is never notified (background task).
                state.apply_failed = true;
                return Err(storage_io_error(format!(
                    "persist snapshot selection for {last_log_id}: {}",
                    failure.error
                )));
            }
            Err(failure) => {
                // Provably pre-rename: memory and disk both keep the old
                // selection; the generation file is an unselected orphan
                // a later startup reclaims. The runner counts the build
                // failure and clears the build slot.
                return Err(storage_io_error(format!(
                    "persist snapshot selection for {last_log_id}: {}",
                    failure.error
                )));
            }
        };

        // B5 step 3: publish the durable selection in memory under the
        // same lock hold — registration, completed slot, watchdog
        // assignment — then sweep retired generations.
        state.logs = new_logs;
        state.current_snapshot = Some(job.meta.clone());
        state.snapshot_base = Some(base);
        state.store_version = RAFT_STORE_VERSION_V3;
        state.rejections = pruned_rejections;
        let generation_bytes = durable_bytes;
        let built_duration_ms =
            u64::try_from(build_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        state.snapshot_generations.insert(
            index,
            SnapshotGeneration {
                meta: job.meta.clone(),
                path: job.generation_path.clone(),
                loans: Arc::new(AtomicUsize::new(0)),
                bytes: generation_bytes,
            },
        );
        state.current_snapshot_index = Some(index);
        state.last_built_duration_ms = Some(built_duration_ms);
        tracing::info!(
            generation_index = index,
            last_log_id = %format_snapshot_log_id(last_log_id),
            bytes = generation_bytes,
            elapsed_ms = built_duration_ms,
            "raft.snapshot B5 generation selected"
        );
        if register_completed {
            state.completed_snapshot = Some(CompletedSnapshot {
                meta: job.meta.clone(),
                generation_index: index,
            });
            state.snapshot_build_running = false;
        }
        // Watchdog settle (design §6.3 B5 step 3, §6.1): re-arm one
        // threshold past the new `L_s` and *assign*, never a conditional
        // clear — a full threshold accrued during the encode sets the
        // flag and marks the new arm fired for an immediate next build
        // (r4 review P2-1). Also settle the §9.2 log-count activation
        // request: keep it only if the new selection still leaves `N`
        // entries.
        let watchdog_threshold = state.snapshot_byte_threshold;
        state.watchdog_armed_level = watchdog_threshold;
        let crossed = watchdog_threshold > 0
            && state.snapshot_bytes_since(job.wal_abs_offset) >= watchdog_threshold;
        state.watchdog_pending = crossed;
        state.watchdog_arm_fired = crossed;
        watchdog_fired = crossed;
        // §9.2 Activation: at B5 keep a pending log request only if the
        // new selection still leaves `N` entries.
        if state.snapshot_log_threshold > 0 {
            let n = state.snapshot_log_threshold;
            let next_last_applied = state.last_applied.map(|id| id.index + 1).unwrap_or(0);
            let next_selected = job.meta.last_log_id.map(|id| id.index + 1).unwrap_or(0);
            if next_last_applied < next_selected.saturating_add(n) {
                state.activation_pending = false;
            }
            state.activation_recheck_on_publish = false;
        } else {
            state.activation_pending = false;
            state.activation_recheck_on_publish = false;
        }
        retired = reap_retired_generations(&mut state);
        // Lend for the synchronous caller only, under the same lock
        // hold. A background build has already published the
        // completed slot above, which lends again at handoff
        // (case 1); opening a handle here too would be dropped at
        // once, and a failure of that redundant open would be
        // miscounted as a build failure after a durable selection.
        lent = if register_completed {
            None
        } else {
            let generation = state
                .snapshot_generations
                .get(&index)
                .expect("generation was just registered");
            Some(generation.lend())
        };
        // P3 (design section 7.2): attempt any due WAL rotation
        // right after the B5 selection, still under this lock hold
        // (rotation runs under the store mutex by design, section
        // 7.3) so no observer can see the new selection with the
        // rotation still in flight from this build. The outcome is
        // maintenance state (alarm / apply_failed), never a build
        // result — a pre-rename failure leaves the selection and
        // the full WAL authoritative and the next purge or startup
        // retries.
        let _ = attempt_wal_rotation(store, &mut state).await;
    }
    unlink_retired_generations(retired).await;
    if register_completed {
        store.completed_ready.notify_waiters();
    }
    if watchdog_fired {
        store.watchdog_notify.notify_waiters();
    }
    match lent {
        None => Ok(SnapshotBuildOutcome::Selected(None)),
        Some(Ok(file)) => Ok(SnapshotBuildOutcome::Selected(Some(file))),
        Some(Err(error)) => Err(error),
    }
}

/// The store-owned background build (design section 6.3): parks on
/// the test gate when compiled in, runs B2-B5, and on any failure
/// deletes staging, counts the failure and clears the build slot.
/// Openraft hears nothing either way — success reaches it only when
/// the forwarder's trigger takes the completed slot (case 1).
async fn run_background_snapshot_build(store: RootRangeRaftStore, job: SnapshotBuildJob) {
    let _build_span = opendb_common::perf_timing::Span::start(&PERF_SNAPSHOT_BUILD);
    let build_started = std::time::Instant::now();
    let generation_index = job.meta.last_log_id.map(|id| id.index).unwrap_or(0);
    tracing::debug!(
        generation_index,
        last_log_id = %job.meta.last_log_id.map(format_snapshot_log_id).unwrap_or_default(),
        "raft.snapshot build start (B2-B5)"
    );
    #[cfg(any(test, feature = "test-forward-auth"))]
    {
        store.snapshot_build_parked.store(true, Ordering::SeqCst);
        let _build_slot = store.snapshot_build_gate.clone().lock_owned().await;
        store.snapshot_build_parked.store(false, Ordering::SeqCst);
    }
    if let Err(error) = build_snapshot_generation(&store, &job, true).await {
        let _ = fs::remove_file(&job.staging_path).await;
        tracing::warn!(
            generation_index,
            elapsed_ms = build_started.elapsed().as_millis() as u64,
            %error,
            "raft.snapshot build failed (F-1)"
        );
        store
            .record_snapshot_build_failure(format!(
                "background snapshot build for {} failed: {error}",
                job.generation_path.display()
            ))
            .await;
    } else {
        tracing::debug!(
            generation_index,
            elapsed_ms = build_started.elapsed().as_millis() as u64,
            "raft.snapshot build done (B5 selected)"
        );
    }
}

/// The startup `force = true` path (design section 6.4): must always
/// return `Some` (openraft's `get_initial_state` unwrapps it). A
/// populated completed slot or a selected generation already covering
/// the purge point lends a `PrebuiltBuilder`; otherwise the recovered
/// applied view is pinned and a synchronous builder returned, whose
/// `build_snapshot()` error aborts startup — the one place a build
/// error may be fatal, before any core is running to protect.
async fn force_snapshot_builder(store: &RootRangeRaftStore) -> RootRangeRaftSnapshotBuilder {
    {
        let mut state = store.state.0.lock().await;
        if let Some(completed) = state.completed_snapshot.take() {
            store.completed_drained.notify_waiters();
            let lent = match state.snapshot_generations.get(&completed.generation_index) {
                Some(generation) => generation.lend(),
                None => Err(storage_io_error(format!(
                    "completed snapshot generation {} is not registered",
                    completed.generation_index
                ))),
            };
            match lent {
                Ok(file) => {
                    return RootRangeRaftSnapshotBuilder::Prebuilt(PrebuiltBuilder {
                        meta: completed.meta,
                        file: Some(file),
                    });
                }
                Err(error) => {
                    state.snapshot_build_failures += 1;
                    state.snapshot_last_error = Some(error.to_string());
                }
            }
        }
        let purged = state.last_purged_log_id;
        let selected = state
            .current_snapshot_index
            .and_then(|index| state.snapshot_generations.get(&index));
        if let Some(generation) = selected {
            let covers = match (generation.meta.last_log_id, purged) {
                (Some(current), Some(purged)) => current >= purged,
                (Some(_), None) => true,
                _ => false,
            };
            if covers {
                let meta = generation.meta.clone();
                match generation.lend() {
                    Ok(file) => {
                        return RootRangeRaftSnapshotBuilder::Prebuilt(PrebuiltBuilder {
                            meta,
                            file: Some(file),
                        });
                    }
                    Err(error) => {
                        state.snapshot_build_failures += 1;
                        state.snapshot_last_error = Some(error.to_string());
                    }
                }
            }
        }
    }
    let mut store_clone = store.clone();
    store_clone.get_snapshot_builder().await
}

/// A builder whose snapshot is already durable and lent (design
/// section 6.3 case 1). `build_snapshot()` performs no I/O at all:
/// it moves the pre-opened handle (fresh, at offset 0) into the
/// `Snapshot` and returns `Ok`, so the section 2.5 fatal path is
/// unreachable from a build.
#[derive(Debug)]
struct PrebuiltBuilder {
    meta: RootRangeSnapshotMeta,
    file: Option<SnapshotFile>,
}

/// The synchronous builder behind the deprecated
/// `get_snapshot_builder` entry and the section 6.4 startup force
/// path: pins at creation, encodes at `build_snapshot()`. Its errors
/// surface only to the startup caller, never at runtime.
#[derive(Debug)]
struct SynchronousSnapshotBuilder {
    store: RootRangeRaftStore,
    job: Option<SnapshotBuildJob>,
    pin_error: Option<String>,
}

impl SynchronousSnapshotBuilder {
    async fn build(
        &mut self,
    ) -> Result<SnapshotOf<RootRangeTypeConfig, SnapshotFile>, std::io::Error> {
        let Some(job) = self.job.clone() else {
            let message = self
                .pin_error
                .clone()
                .unwrap_or_else(|| "no pinned applied view to snapshot".to_owned());
            self.store
                .record_snapshot_build_failure(message.clone())
                .await;
            return Err(storage_io_error(message));
        };
        match build_snapshot_generation(&self.store, &job, false).await {
            Ok(SnapshotBuildOutcome::Selected(Some(file))) => Ok(openraft::storage::Snapshot {
                meta: job.meta.clone(),
                snapshot: file,
            }),
            Ok(SnapshotBuildOutcome::Selected(None)) => {
                // Unreachable for this caller (`register_completed`
                // is false, so B5 always lends), but a missing handle
                // must surface as an error, never a fabricated snapshot.
                let message = "synchronous snapshot build selected no generation file".to_owned();
                self.store
                    .record_snapshot_build_failure(message.clone())
                    .await;
                Err(storage_io_error(message))
            }
            Ok(SnapshotBuildOutcome::Superseded) => {
                match self.store.lend_current_snapshot().await {
                    Ok(Some((meta, file))) => Ok(openraft::storage::Snapshot {
                        meta,
                        snapshot: file,
                    }),
                    Ok(None) => {
                        let message =
                            "snapshot build was superseded and no generation is current".to_owned();
                        self.store
                            .record_snapshot_build_failure(message.clone())
                            .await;
                        Err(storage_io_error(message))
                    }
                    Err(error) => {
                        self.store
                            .record_snapshot_build_failure(error.to_string())
                            .await;
                        Err(error)
                    }
                }
            }
            Err(error) => {
                self.store
                    .record_snapshot_build_failure(error.to_string())
                    .await;
                Err(error)
            }
        }
    }
}

#[derive(Debug)]
enum RootRangeRaftSnapshotBuilder {
    Prebuilt(PrebuiltBuilder),
    Synchronous(SynchronousSnapshotBuilder),
}

impl RaftSnapshotBuilder<RootRangeTypeConfig> for RootRangeRaftSnapshotBuilder {
    type SnapshotData = SnapshotFile;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<RootRangeTypeConfig, Self::SnapshotData>, std::io::Error> {
        match self {
            Self::Prebuilt(builder) => {
                let file = builder.file.take().ok_or_else(|| {
                    storage_io_error("prebuilt snapshot builder was already consumed")
                })?;
                Ok(openraft::storage::Snapshot {
                    meta: builder.meta.clone(),
                    snapshot: file,
                })
            }
            Self::Synchronous(builder) => builder.build().await,
        }
    }
}

fn snapshot_forwarder_backoff(pending: bool, consecutive_fatal_errors: u32) -> std::time::Duration {
    if consecutive_fatal_errors > 0 {
        let shift = (consecutive_fatal_errors - 1).min(4);
        let ms = 50u64.saturating_mul(1u64 << shift).min(1000);
        std::time::Duration::from_millis(ms)
    } else if pending {
        std::time::Duration::from_millis(2)
    } else {
        std::time::Duration::from_millis(250)
    }
}

/// The section 6.3 B6 completion forwarder: loops on the store
/// predicates, not on one-shot wakeups, because a single trigger can
/// be dropped by the engine while its building flag is still set
/// (the lost-trigger race under `SnapshotPolicy::Never` would stall
/// until a manual trigger). Each pass re-issues
/// `raft.trigger().snapshot()` while either predicate holds — the
/// completed slot first on every pass — then waits for the
/// `completed_ready` / `completed_drained` signals, the watchdog
/// `Notify`, shutdown, or a backoff (short while actively draining a
/// trigger, exponential on non-`Stopped` `Fatal` so it never spins,
/// longer while idle). The forwarder never clears either predicate
/// itself; the store consumes them (case 1 take, case 3 spawn /
/// preflight, B5 assign, install clear). Exits on `Fatal::Stopped` or
/// harness shutdown.
async fn snapshot_forwarder_loop(
    raft: Raft<RootRangeTypeConfig, RootRangeRaftStateMachine>,
    store: RootRangeRaftStore,
    shutdown_flag: Arc<AtomicBool>,
    shutdown_notify: Arc<Notify>,
) {
    let mut consecutive_fatal_errors: u32 = 0;
    // §9.2 Activation (09f-2): track the previous effective-predicate
    // value to detect false→true transitions (initial activation on
    // restart, resumption after a membership pause or D-3 clearance).
    let mut last_build_enabled = store.policy.snapshot_build_enabled();
    loop {
        if shutdown_flag.load(Ordering::SeqCst) {
            return;
        }
        // §9.2 Activation (09f-2): sync the store-cached watchdog
        // thresholds from the policy on every pass so a runtime
        // arm/disarm (test/fixture gate setters) is reflected within
        // one backoff cycle.
        store.sync_watchdog_thresholds().await;
        // §9.2 Activation: on each false→true transition of
        // `snapshot_build_enabled()`, check pending work under the store
        // mutex — reconstruct the byte flag from retained bytes and set
        // `activation_pending` if the log-count threshold is due — then
        // wake the watchdog Notify so this loop re-issues the trigger.
        let build_enabled = store.policy.snapshot_build_enabled();
        if build_enabled && !last_build_enabled {
            store.reconstruct_activation_pending().await;
        }
        last_build_enabled = build_enabled;
        // Register wakeups before checking predicates so no transition
        // between the check and the select can be missed while idle.
        let ready = store.completed_ready.notified();
        let drained = store.completed_drained.notified();
        let watchdog = store.watchdog_notify.notified();
        let shutdown = shutdown_notify.notified();
        tokio::pin!(ready, drained, watchdog, shutdown);
        ready.as_mut().enable();
        drained.as_mut().enable();
        watchdog.as_mut().enable();
        shutdown.as_mut().enable();

        let pending = store.has_completed_snapshot().await || store.has_watchdog_pending().await;
        if pending && !shutdown_flag.load(Ordering::SeqCst) {
            match raft.trigger().snapshot().await {
                Ok(()) => consecutive_fatal_errors = 0,
                Err(Fatal::Stopped) => return,
                Err(_) => {
                    consecutive_fatal_errors = consecutive_fatal_errors.saturating_add(1);
                }
            }
        } else {
            consecutive_fatal_errors = 0;
        }
        if shutdown_flag.load(Ordering::SeqCst) {
            return;
        }
        let backoff = snapshot_forwarder_backoff(pending, consecutive_fatal_errors);
        if consecutive_fatal_errors > 0 {
            // On a non-Stopped Fatal, always honor the full backoff
            // (interruptible only by shutdown) so notifications cannot
            // collapse it back into a tight spin.
            tokio::select! {
                _ = shutdown => return,
                _ = tokio::time::sleep(backoff) => {},
            }
        } else {
            tokio::select! {
                _ = ready => {},
                _ = drained => {},
                _ = watchdog => {},
                _ = shutdown => return,
                _ = tokio::time::sleep(backoff) => {},
            }
        }
    }
}

/// Measure available free bytes on the filesystem containing `path`
/// (design §10.1 `OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES`, BR09f-EX2).
#[cfg(unix)]
#[allow(clippy::unnecessary_cast)]
fn available_disk_bytes(path: &Path) -> Result<u64, std::io::Error> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "data directory path contains a NUL byte",
        )
    })?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let block_size = if stat.f_frsize > 0 {
        stat.f_frsize as u64
    } else {
        stat.f_bsize as u64
    };
    Ok((stat.f_bavail as u64).saturating_mul(block_size))
}

#[cfg(not(unix))]
fn available_disk_bytes(_path: &Path) -> Result<u64, std::io::Error> {
    Ok(u64::MAX)
}

fn available_disk_bytes_for_dir(dir: &Path) -> Result<u64, std::io::Error> {
    let mut probe = dir;
    while !probe.exists() {
        match probe.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => probe = parent,
            _ => break,
        }
    }
    available_disk_bytes(probe)
}

/// Generation file name (design section 5.1): the covered log index for
/// operator visibility only; nothing ever selects by name (Rule S-3).
fn snapshot_generation_path(dir: &Path, index: u64) -> PathBuf {
    dir.join(format!("snapshot-{index:020}.odsn"))
}

/// Parse a snapshot filename's generation index strictly (design §8.6
/// R3'): `snapshot-` + exactly 20 ASCII digits + the given suffix, the
/// shape `snapshot_generation_path` produces. Anything else — a stray
/// `snapshot-+5.odsn`, say — is not a snapshot file name and is never
/// treated as a generation.
fn snapshot_filename_index(name: &str, suffix: &str) -> Option<u64> {
    let digits = name.strip_prefix("snapshot-")?.strip_suffix(suffix)?;
    if digits.len() == 20 && digits.bytes().all(|byte| byte.is_ascii_digit()) {
        digits.parse().ok()
    } else {
        None
    }
}

/// R3' orphan reclamation (design §8.6): remove `.odsn.tmp` staging files
/// and generation files that are not the selected generation. Only files
/// matching the exact snapshot/staging name shapes in the root-range
/// directory are touched; the selected generation is never reclaimed
/// here. Runs at open, after validation and publish (see
/// `RootRangeRaftStore::open`), so loans are necessarily zero.
async fn reclaim_snapshot_orphans(dir: &Path, selected_index: Option<u64>) -> OpenDbResult<()> {
    let mut entries = match fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(storage_file_error(
                dir,
                "read snapshot directory for orphan reclamation",
                error,
            ));
        }
    };
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|error| storage_file_error(dir, "read snapshot directory entry", error))?
    {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let orphan = if name == "commit.wal.rotate.tmp" {
            // Rotation staging residue (design sections 7.3, 8.6
            // R0'): a crash in W2, or the never-renamed arm of a
            // resolved intent, leaves only this file behind.
            true
        } else if snapshot_filename_index(&name, ".odsn.tmp").is_some() {
            true
        } else if let Some(index) = snapshot_filename_index(&name, ".odsn") {
            Some(index) != selected_index
        } else {
            // Deliberately ignores `snapshot-cluster-version.json` and
            // `snapshot-cluster-version.json.tmp` (design §9.2, ODB-RAFT-17 R-2).
            false
        };
        if orphan {
            let path = entry.path();
            // A file that vanished between listing and removal has
            // already reached the reclaimed state; only genuine
            // removal failures fail the reclaim.
            match fs::remove_file(&path).await {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(storage_file_error(&path, "remove snapshot orphan", error));
                }
            }
        }
    }
    Ok(())
}

fn snapshots_disabled_error() -> std::io::Error {
    storage_io_error("root range raft snapshots are disabled in milestone 1")
}

#[derive(Clone, Debug)]
struct TcpRaftNetworkFactory {
    policy: Arc<SnapshotRuntimePolicy>,
}

impl RaftNetworkFactory<RootRangeTypeConfig> for TcpRaftNetworkFactory {
    type Network = TcpRaftNetwork;

    async fn new_client(&mut self, target: OpenDbRaftNodeId, node: &BasicNode) -> Self::Network {
        TcpRaftNetwork {
            target,
            node: node.clone(),
            policy: Arc::clone(&self.policy),
        }
    }
}

#[derive(Clone, Debug)]
struct TcpRaftNetwork {
    target: OpenDbRaftNodeId,
    node: BasicNode,
    policy: Arc<SnapshotRuntimePolicy>,
}

impl TcpRaftNetwork {
    async fn call(
        &self,
        request: RootRangeRaftRpcRequest,
    ) -> Result<RootRangeRaftRpcResponse, RPCError<RootRangeTypeConfig>> {
        let mut stream = TcpStream::connect(&self.node.addr)
            .await
            .map_err(|err| self.network_error(err))?;
        write_json_frame(&mut stream, &request)
            .await
            .map_err(|err| self.network_error(std::io::Error::other(err.to_string())))?;
        let response: RootRangeRaftRpcResponse = read_json_frame(&mut stream)
            .await
            .map_err(|err| self.network_error(std::io::Error::other(err.to_string())))?;
        // Design §9.2 D-3 runtime classifier: inspect decoded JSON responses
        // only after a full response frame was received from the peer. Connect
        // errors, EOF, decode failures, and non-Fatal replies never reach this
        // line or return false without setting D-3.
        self.policy
            .record_peer_install_snapshot_response(self.target, &response);
        Ok(response)
    }

    fn network_error<E>(&self, err: E) -> RPCError<RootRangeTypeConfig>
    where
        E: std::error::Error + 'static,
    {
        RPCError::Network(NetworkError::new(&err))
    }

    fn unexpected_response(&self, message: &str) -> RPCError<RootRangeTypeConfig> {
        let err = std::io::Error::other(format!(
            "root range raft peer {} at {} returned {message}",
            self.target, self.node.addr
        ));
        RPCError::Network(NetworkError::new(&err))
    }

    // 0.10 removed `RPCError::PayloadTooLarge` and its automatic shrink. An oversized append must
    // be fixed by the leader: send the longest entry prefix that fits the 16 MiB frame and
    // acknowledge its last log id, so the follower progresses on the first attempt. Only a
    // single entry that exceeds the frame is unreplicable and stays Unreachable.
    // 0.10 fixes the network error type to `RPCError<C>`, whose API-error slot is `Infallible`, so
    // a `RaftError` a peer reports can no longer travel inside `RPCError::RemoteError`. Report it as
    // a network error that keeps the peer's own message, the shape the 0.9 snapshot path already
    // used to flatten a remote error.
    fn remote_error(
        &self,
        rpc: &str,
        err: RaftError<RootRangeTypeConfig>,
    ) -> RPCError<RootRangeTypeConfig> {
        let err = std::io::Error::other(format!(
            "root range raft peer {} at {} failed {rpc}: {err}",
            self.target, self.node.addr
        ));
        RPCError::Network(NetworkError::new(&err))
    }

    fn append_payload_too_large(&self, payload_len: usize) -> RPCError<RootRangeTypeConfig> {
        // Only for a single entry that alone exceeds the frame; multi-entry batches are
        // truncated to a fitting prefix instead of returning here.
        let message = format!(
            "root range raft append_entries payload to {} at {} is too large: {} bytes",
            self.target, self.node.addr, payload_len
        );
        RPCError::Unreachable(Unreachable::from_string(message))
    }
}

impl RaftNetworkV2<RootRangeTypeConfig> for TcpRaftNetwork {
    // Openraft requires the network handle to equal the state-machine
    // handle (design section 5.3: all three sites are `SnapshotFile`).
    // Lot 09b changes no transfer behaviour: `full_snapshot` below
    // still refuses locally (transfer is lot 09e).
    type SnapshotData = SnapshotFile;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<RootRangeTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<RootRangeTypeConfig>, RPCError<RootRangeTypeConfig>> {
        let prev_log_id = rpc.prev_log_id;
        // Build the frame first and measure it; the batch is only truncated (re-boxed) when it
        // does not fit. The sub-frame hot path therefore moves the request instead of cloning
        // every entry payload just to measure a copy.
        let mut request = RootRangeRaftRpcRequest::AppendEntries(Box::new(rpc));
        let full_len = encoded_json_len(&request).map_err(|err| self.network_error(err))?;

        if full_len > MAX_RAFT_RPC_FRAME_LEN {
            let RootRangeRaftRpcRequest::AppendEntries(rpc) = &mut request else {
                unreachable!("append_entries builds an AppendEntries frame");
            };
            if rpc.entries.is_empty() {
                return Err(self.append_payload_too_large(full_len));
            }
            // If even a single entry does not fit, the batch is unreplicable.
            let single = RootRangeRaftRpcRequest::AppendEntries(Box::new(AppendEntriesRequest {
                vote: rpc.vote,
                prev_log_id: rpc.prev_log_id,
                entries: vec![rpc.entries[0].clone()],
                leader_commit: rpc.leader_commit,
            }));
            let single_len = encoded_json_len(&single).map_err(|err| self.network_error(err))?;
            if single_len > MAX_RAFT_RPC_FRAME_LEN {
                return Err(self.append_payload_too_large(single_len));
            }
            // Binary search the longest fitting prefix.
            let mut lo = 1usize;
            let mut hi = rpc.entries.len() + 1;
            let mut best = 1usize;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let truncated =
                    RootRangeRaftRpcRequest::AppendEntries(Box::new(AppendEntriesRequest {
                        vote: rpc.vote,
                        prev_log_id: rpc.prev_log_id,
                        entries: rpc.entries.iter().take(mid).cloned().collect(),
                        leader_commit: rpc.leader_commit,
                    }));
                let len = encoded_json_len(&truncated).map_err(|err| self.network_error(err))?;
                if len <= MAX_RAFT_RPC_FRAME_LEN {
                    best = mid;
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            rpc.entries.truncate(best);
        }

        let RootRangeRaftRpcRequest::AppendEntries(rpc) = &request else {
            unreachable!("append_entries builds an AppendEntries frame");
        };
        let last_log_id = rpc.last_log_id();

        match self.call(request).await? {
            // The frame carries the 0.9 `AppendEntriesResponse` layout; convert it back with the
            // log ids of the request that was sent (prefix last when truncated).
            RootRangeRaftRpcResponse::AppendEntries(Ok(response)) => {
                // `into_append_result` unwraps `prev_log_id` on Conflict; a peer that replies
                // Conflict to a heartbeat at the start of the log (prev None) would panic.
                // Map that protocol-invalid pair to a network error instead.
                if prev_log_id.is_none() && response.is_conflict() {
                    let err = std::io::Error::other(format!(
                        "root range raft peer {} at {} returned Conflict for empty prev_log_id",
                        self.target, self.node.addr
                    ));
                    return Err(RPCError::Network(NetworkError::new(&err)));
                }
                Ok(response.into_append_result(prev_log_id, last_log_id))
            }
            RootRangeRaftRpcResponse::AppendEntries(Err(err)) => {
                Err(self.remote_error("append_entries", err))
            }
            _ => Err(self.unexpected_response("unexpected append_entries response")),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: RootRangeVote,
        mut snapshot: SnapshotOf<RootRangeTypeConfig, Self::SnapshotData>,
        cancel: impl std::future::Future<Output = openraft::error::ReplicationClosed>
        + openraft::OptionalSend
        + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<RootRangeTypeConfig>, StreamingError<RootRangeTypeConfig>> {
        let _send_span = opendb_common::perf_timing::Span::start(&PERF_SNAPSHOT_TRANSFER_SEND);
        // Gate check (design §§9.2, 10.1): when local build-and-send is
        // off (or snapshots are not permitted), refuse locally with
        // `StreamingError::Unreachable` so replication backs off
        // without stopping `RaftCore`.
        if !self.policy.snapshot_build_enabled() {
            let message = format!(
                "root range raft peer {} at {} cannot receive snapshots: snapshots are disabled in milestone 1, vote {vote}",
                self.target, self.node.addr
            );
            return Err(StreamingError::Unreachable(Unreachable::from_string(
                message,
            )));
        }

        let Some(last_log_id) = snapshot.meta.last_log_id else {
            return Err(StreamingError::Unreachable(Unreachable::from_string(
                format!(
                    "root range raft snapshot to {} at {} has no last_log_id",
                    self.target, self.node.addr
                ),
            )));
        };

        // Measure the local snapshot file and read its trailer CRC32
        // once, then rewind to offset 0 before streaming chunks.
        let total_len = snapshot
            .snapshot
            .seek(std::io::SeekFrom::End(0))
            .await
            .map_err(|err| {
                StreamingError::Unreachable(Unreachable::from_string(format!(
                    "seek snapshot end for peer {}: {err}",
                    self.target
                )))
            })?;
        if total_len < MIN_SNAPSHOT_FILE_LEN {
            return Err(StreamingError::Unreachable(Unreachable::from_string(
                format!(
                    "snapshot file for peer {} is shorter than ODS1 framing ({total_len} bytes)",
                    self.target
                ),
            )));
        }
        snapshot
            .snapshot
            .seek(std::io::SeekFrom::Start(total_len - 4))
            .await
            .map_err(|err| {
                StreamingError::Unreachable(Unreachable::from_string(format!(
                    "seek snapshot trailer crc for peer {}: {err}",
                    self.target
                )))
            })?;
        let mut crc_bytes = [0_u8; 4];
        snapshot
            .snapshot
            .read_exact(&mut crc_bytes)
            .await
            .map_err(|err| {
                StreamingError::Unreachable(Unreachable::from_string(format!(
                    "read snapshot trailer crc for peer {}: {err}",
                    self.target
                )))
            })?;
        let file_crc32 = u32::from_le_bytes(crc_bytes);
        snapshot
            .snapshot
            .seek(std::io::SeekFrom::Start(0))
            .await
            .map_err(|err| {
                StreamingError::Unreachable(Unreachable::from_string(format!(
                    "rewind snapshot file for peer {}: {err}",
                    self.target
                )))
            })?;

        let step_ttl = option.soft_ttl();
        if step_ttl.is_zero() {
            return Err(StreamingError::Unreachable(Unreachable::from_string(
                format!(
                    "snapshot transfer to {} at {} has zero soft_ttl",
                    self.target, self.node.addr
                ),
            )));
        }
        let overall_deadline = Instant::now() + self.policy.transfer_timeout();
        let chunk_size = self
            .policy
            .chunk_bytes()
            .min(option.snapshot_chunk_size().unwrap_or(usize::MAX))
            .clamp(1, MAX_BINARY_SNAPSHOT_CHUNK_LEN);

        let transfer_seq = NEXT_SNAPSHOT_TRANSFER_SEQ.fetch_add(1, Ordering::Relaxed);
        let transfer_id = format!("tx-{transfer_seq}-{}-{}", self.target, last_log_id.index);
        let mut outgoing_guard = OutgoingTransferGuard::start(
            Arc::clone(&self.policy),
            self.target,
            last_log_id,
            total_len,
            &transfer_id,
        );

        tokio::pin!(cancel);

        // Helper: run one step bounded by both `cancel` and the step/overall deadline.
        macro_rules! run_bounded {
            ($fut:expr, $label:expr) => {{
                let step_deadline = (Instant::now() + step_ttl).min(overall_deadline);
                tokio::select! {
                    biased;
                    closed = &mut cancel => return Err(StreamingError::Closed(closed)),
                    res = tokio::time::timeout_at(step_deadline, $fut) => match res {
                        Ok(Ok(val)) => val,
                        Ok(Err(err)) => {
                            return Err(StreamingError::Unreachable(Unreachable::from_string(
                                format!(
                                    "snapshot transfer ({}) to {} at {} failed: {err}",
                                    $label, self.target, self.node.addr
                                ),
                            )));
                        }
                        Err(_) => {
                            return Err(StreamingError::Unreachable(Unreachable::from_string(
                                format!(
                                    "snapshot transfer ({}) to {} at {} timed out",
                                    $label, self.target, self.node.addr
                                ),
                            )));
                        }
                    },
                }
            }};
        }

        // Fresh TCP connection per call (stateless; dropped on any error or cancel).
        let mut stream = run_bounded!(TcpStream::connect(&self.node.addr), "connect");
        let header = BinarySnapshotHeader {
            transfer_id: transfer_id.clone(),
            vote,
            meta: snapshot.meta.clone(),
            total_len,
            file_crc32,
        };
        let header_payload = serde_json::to_vec(&header).map_err(|err| {
            StreamingError::Unreachable(Unreachable::from_string(format!(
                "encode binary snapshot header: {err}"
            )))
        })?;
        run_bounded!(
            async {
                stream
                    .write_all(&[BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION])
                    .await
                    .map_err(|err| OpenDbError::Storage(err.to_string()))?;
                write_binary_snapshot_frame(
                    &mut stream,
                    BINARY_SNAPSHOT_KIND_HEADER,
                    &header_payload,
                )
                .await?;
                stream
                    .flush()
                    .await
                    .map_err(|err| OpenDbError::Storage(err.to_string()))
            },
            "send header"
        );

        let header_step_deadline = (Instant::now() + step_ttl).min(overall_deadline);
        let header_ack = tokio::select! {
            biased;
            closed = &mut cancel => return Err(StreamingError::Closed(closed)),
            res = tokio::time::timeout_at(header_step_deadline, read_binary_snapshot_ack(&mut stream)) => match res {
                Ok(Ok(ack)) => ack,
                Ok(Err(err)) => {
                    // A pre-lot or gated-off peer rejects the binary `S` prologue
                    // by closing the connection (EOF). EOF alone MUST NEVER set
                    // D-3 (§9.2); issue a bounded legacy JSON `InstallSnapshot`
                    // via `self.call()` so only an explicit receiver JSON `Fatal`
                    // carrying `"disabled in milestone 1"` can set D-3, while EOF,
                    // connect error, timeout, higher vote, or `"require binary
                    // snapshot framing"` leave D-3 unset.
                    //
                    // ODB-RAFT-18 (09f-1 r2 review P2-N3): the fallback probe
                    // runs ONLY on a peer close (EOF / connection reset). Any
                    // other header-ack I/O error — a capable peer that reset
                    // mid-frame, a corrupt frame, a decode failure — returns
                    // `Unreachable` directly without sending the extra legacy
                    // `InstallSnapshot` that carries the leader vote.
                    if !snapshot_header_ack_error_is_peer_close(&err) {
                        return Err(StreamingError::Unreachable(Unreachable::from_string(
                            format!(
                                "snapshot transfer (read header ack) to {} at {} failed: {err}",
                                self.target, self.node.addr
                            ),
                        )));
                    }
                    drop(stream);
                    let legacy_req = RootRangeRaftRpcRequest::InstallSnapshot(Box::new(
                        InstallSnapshotRequest {
                            vote,
                            meta: openraft_legacy::network_v1::SnapshotMeta {
                                last_log_id: snapshot.meta.last_log_id,
                                last_membership: snapshot.meta.last_membership.clone(),
                                snapshot_id: transfer_id,
                            },
                            offset: 0,
                            data: Vec::new(),
                            done: true,
                        },
                    ));
                    let probe_deadline = (Instant::now() + step_ttl).min(overall_deadline);
                    tokio::select! {
                        biased;
                        closed = &mut cancel => return Err(StreamingError::Closed(closed)),
                        probe_res = tokio::time::timeout_at(probe_deadline, self.call(legacy_req)) => {
                            if let Ok(Ok(RootRangeRaftRpcResponse::InstallSnapshot(Ok(resp)))) = probe_res
                                && resp.vote > vote
                            {
                                return Ok(SnapshotResponse { vote: resp.vote });
                            }
                        }
                    }
                    return Err(StreamingError::Unreachable(Unreachable::from_string(
                        format!(
                            "snapshot transfer (read header ack) to {} at {} failed: {err}",
                            self.target, self.node.addr
                        ),
                    )));
                }
                Err(_) => {
                    return Err(StreamingError::Unreachable(Unreachable::from_string(
                        format!(
                            "snapshot transfer (read header ack) to {} at {} timed out",
                            self.target, self.node.addr
                        ),
                    )));
                }
            },
        };
        if header_ack.vote > vote {
            return Ok(SnapshotResponse {
                vote: header_ack.vote,
            });
        }
        if header_ack.installed {
            return Err(StreamingError::Unreachable(Unreachable::from_string(
                format!(
                    "peer {} at {} claimed installed before any chunk was sent",
                    self.target, self.node.addr
                ),
            )));
        }

        // Fixed single chunk buffer (Rule S-6); stop-and-wait per chunk.
        let mut chunk_buf = vec![0_u8; chunk_size];
        let mut offset: u64 = 0;
        while offset < total_len {
            let remaining = total_len - offset;
            let to_read = usize::try_from(remaining.min(chunk_size as u64)).expect("fits usize");
            snapshot
                .snapshot
                .read_exact(&mut chunk_buf[..to_read])
                .await
                .map_err(|err| {
                    StreamingError::Unreachable(Unreachable::from_string(format!(
                        "read snapshot chunk at offset {offset} for peer {}: {err}",
                        self.target
                    )))
                })?;

            run_bounded!(
                async {
                    write_binary_snapshot_chunk(&mut stream, offset, &chunk_buf[..to_read]).await?;
                    stream
                        .flush()
                        .await
                        .map_err(|err| OpenDbError::Storage(err.to_string()))
                },
                "send chunk"
            );
            self.policy
                .transfer_bytes_sent
                .fetch_add(to_read as u64, Ordering::SeqCst);

            let ack = run_bounded!(read_binary_snapshot_ack(&mut stream), "read chunk ack");
            if ack.vote > vote {
                return Ok(SnapshotResponse { vote: ack.vote });
            }
            offset += to_read as u64;
            outgoing_guard.update(offset);
            if offset < total_len {
                if ack.installed {
                    return Err(StreamingError::Unreachable(Unreachable::from_string(
                        format!(
                            "peer {} at {} claimed installed before final chunk",
                            self.target, self.node.addr
                        ),
                    )));
                }
            } else if ack.installed {
                // Only the final `installed: true` ack — sent after
                // `install_full_snapshot` returned on the target —
                // reports success to openraft (design §§2.5, 8.1).
                outgoing_guard.finish(offset);
                return Ok(SnapshotResponse { vote: ack.vote });
            } else {
                return Err(StreamingError::Unreachable(Unreachable::from_string(
                    format!(
                        "peer {} at {} acked final chunk without confirming install",
                        self.target, self.node.addr
                    ),
                )));
            }
        }

        Err(StreamingError::Unreachable(Unreachable::from_string(
            format!(
                "snapshot transfer to {} at {} ended without final ack",
                self.target, self.node.addr
            ),
        )))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<RootRangeTypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<RootRangeTypeConfig>, RPCError<RootRangeTypeConfig>> {
        match self
            .call(RootRangeRaftRpcRequest::Vote(Box::new(rpc)))
            .await?
        {
            RootRangeRaftRpcResponse::Vote(Ok(response)) => Ok(response),
            RootRangeRaftRpcResponse::Vote(Err(err)) => Err(self.remote_error("vote", err)),
            _ => Err(self.unexpected_response("unexpected vote response")),
        }
    }

    async fn transfer_leader(
        &mut self,
        _req: TransferLeaderRequest<RootRangeTypeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<RootRangeTypeConfig>, RPCError<RootRangeTypeConfig>> {
        // 0.9 had no leadership-transfer RPC; keep that: report the target unreachable so the
        // cluster falls back to an ordinary election, exactly as the default 0.10 impl does.
        Err(RPCError::Unreachable(Unreachable::from_string(format!(
            "root range raft peer {} at {} does not implement leadership transfer",
            self.target, self.node.addr
        ))))
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotCapabilityRequest {}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotCapabilityResponse {
    snapshot_receive_version: u16,
    binary_version: String,
    finalized: bool,
    build_active: bool,
}

// The RPC frames keep the 0.9 layout. `openraft-legacy` preserves the 0.9 serde encoding of its
// moved message types, so a 0.9 peer can still exchange append-entries and chunked snapshot RPCs
// with this node while the crate runs on 0.10.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "method", content = "payload")]
enum RootRangeRaftRpcRequest {
    AppendEntries(Box<AppendEntriesRequest<RootRangeTypeConfig>>),
    InstallSnapshot(Box<InstallSnapshotRequest<RootRangeTypeConfig>>),
    Vote(Box<VoteRequest<RootRangeTypeConfig>>),
    SnapshotCapability(SnapshotCapabilityRequest),
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "method", content = "payload")]
enum RootRangeRaftRpcResponse {
    AppendEntries(
        Result<AppendEntriesResponse<RootRangeTypeConfig>, RaftError<RootRangeTypeConfig>>,
    ),
    InstallSnapshot(
        Result<
            InstallSnapshotResponse<RootRangeTypeConfig>,
            RaftError<RootRangeTypeConfig, InstallSnapshotError>,
        >,
    ),
    Vote(Result<VoteResponse<RootRangeTypeConfig>, RaftError<RootRangeTypeConfig>>),
    SnapshotCapability(SnapshotCapabilityResponse),
}

/// Durable monotonic finalization latch stored at
/// `<data_dir>/root-range/snapshot-cluster-version.json` (design §9.2, D-9).
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub(crate) struct SnapshotClusterVersionLatch {
    pub finalized: bool,
    pub receive_version: u16,
    pub membership_log_id: RootRangeLogId,
    pub confirmed_voters: BTreeSet<OpenDbRaftNodeId>,
    pub revoked_voters: BTreeSet<OpenDbRaftNodeId>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSnapshotClusterVersionLatch {
    finalized: bool,
    receive_version: u16,
    membership_log_id: RootRangeLogId,
    confirmed_voters: Vec<OpenDbRaftNodeId>,
    revoked_voters: Vec<OpenDbRaftNodeId>,
}

impl SnapshotClusterVersionLatch {
    fn from_raw(raw: RawSnapshotClusterVersionLatch) -> OpenDbResult<Self> {
        if !raw.finalized {
            return Err(OpenDbError::Storage(
                "invalid snapshot-cluster-version.json: finalized must be true".to_owned(),
            ));
        }
        if raw.receive_version != SNAPSHOT_CAPABILITY_RECEIVE_VERSION {
            return Err(OpenDbError::Storage(format!(
                "invalid snapshot-cluster-version.json: unsupported receive_version {}",
                raw.receive_version
            )));
        }
        let mut confirmed_voters = BTreeSet::new();
        for id in raw.confirmed_voters {
            if !confirmed_voters.insert(id) {
                return Err(OpenDbError::Storage(format!(
                    "invalid snapshot-cluster-version.json: duplicate voter id {id} in confirmed_voters"
                )));
            }
        }
        if confirmed_voters.is_empty() {
            return Err(OpenDbError::Storage(
                "invalid snapshot-cluster-version.json: confirmed_voters must not be empty"
                    .to_owned(),
            ));
        }
        let mut revoked_voters = BTreeSet::new();
        for id in raw.revoked_voters {
            if !revoked_voters.insert(id) {
                return Err(OpenDbError::Storage(format!(
                    "invalid snapshot-cluster-version.json: duplicate voter id {id} in revoked_voters"
                )));
            }
            if !confirmed_voters.contains(&id) {
                return Err(OpenDbError::Storage(format!(
                    "invalid snapshot-cluster-version.json: revoked voter id {id} is not in confirmed_voters"
                )));
            }
        }
        Ok(Self {
            finalized: true,
            receive_version: raw.receive_version,
            membership_log_id: raw.membership_log_id,
            confirmed_voters,
            revoked_voters,
        })
    }
}

fn snapshot_cluster_latch_path(snapshot_dir: &Path) -> PathBuf {
    snapshot_dir.join(SNAPSHOT_CLUSTER_VERSION_FILE)
}

/// Strictly load and validate `snapshot-cluster-version.json` at the top of
/// `open_with_policy` before `RootRangeRaftStoreState::load` (design §§8.6,
/// 9.2). Only `ErrorKind::NotFound` means unfinalized; any unreadable,
/// oversized, malformed, or invariant-violating file aborts startup before
/// any disk mutation.
async fn load_and_validate_snapshot_cluster_latch(
    snapshot_dir: &Path,
) -> OpenDbResult<Option<SnapshotClusterVersionLatch>> {
    let path = snapshot_cluster_latch_path(snapshot_dir);
    tokio::task::spawn_blocking(move || {
        use std::io::Read as _;
        let mut file = match std::fs::File::open(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => {
                return Err(storage_file_error(
                    &path,
                    "open snapshot cluster version latch",
                    err,
                ));
            }
        };
        let meta = file.metadata().map_err(|err| {
            storage_file_error(&path, "stat snapshot cluster version latch", err)
        })?;
        if !meta.is_file() {
            return Err(OpenDbError::Storage(format!(
                "invalid snapshot-cluster-version.json at {}: not a regular file",
                path.display()
            )));
        }
        if meta.len() > MAX_SNAPSHOT_CLUSTER_LATCH_BYTES {
            return Err(OpenDbError::Storage(format!(
                "invalid snapshot-cluster-version.json at {}: size {} exceeds cap {MAX_SNAPSHOT_CLUSTER_LATCH_BYTES}",
                path.display(),
                meta.len()
            )));
        }
        let mut bytes = Vec::with_capacity(meta.len() as usize);
        file.read_to_end(&mut bytes).map_err(|err| {
            storage_file_error(&path, "read snapshot cluster version latch", err)
        })?;
        let raw: RawSnapshotClusterVersionLatch =
            serde_json::from_slice(&bytes).map_err(|err| {
                OpenDbError::Storage(format!(
                    "decode snapshot-cluster-version.json at {}: {err}",
                    path.display()
                ))
            })?;
        SnapshotClusterVersionLatch::from_raw(raw).map(Some)
    })
    .await
    .map_err(|err| {
        OpenDbError::Storage(format!(
            "validate snapshot-cluster-version.json task failed: {err}"
        ))
    })?
}

/// Test-only crash injection points for the latch crash matrix L1-L3
/// (design §12): `0` = normal, `1` = L1a after temp write before file sync,
/// `2` = L1b after file sync before rename, `3` = L2 after rename before
/// directory sync, `4` = L3 after directory sync before in-memory publication.
#[allow(dead_code)]
const LATCH_CRASH_NONE: u8 = 0;
#[cfg(test)]
const LATCH_CRASH_L1_BEFORE_SYNC: u8 = 1;
#[cfg(test)]
const LATCH_CRASH_L1_AFTER_SYNC: u8 = 2;
#[cfg(test)]
const LATCH_CRASH_L2_BEFORE_DIR_SYNC: u8 = 3;
#[cfg(test)]
const LATCH_CRASH_L3_BEFORE_PUBLISH: u8 = 4;

#[derive(Debug)]
#[allow(dead_code)]
struct LatchPersistError {
    error: OpenDbError,
    renamed: bool,
    dir_synced: bool,
}

/// Atomically persist `snapshot-cluster-version.json` via
/// `snapshot-cluster-version.json.tmp`, `sync_all`, rename, and directory
/// sync (design §9.2).
#[allow(dead_code)]
async fn persist_snapshot_cluster_latch(
    snapshot_dir: &Path,
    latch: &SnapshotClusterVersionLatch,
    crash_point: u8,
) -> Result<(), LatchPersistError> {
    if !latch.finalized
        || latch.receive_version != SNAPSHOT_CAPABILITY_RECEIVE_VERSION
        || latch.confirmed_voters.is_empty()
        || !latch.revoked_voters.is_subset(&latch.confirmed_voters)
    {
        return Err(LatchPersistError {
            error: OpenDbError::Storage(
                "refusing to persist invalid snapshot-cluster-version.json".to_owned(),
            ),
            renamed: false,
            dir_synced: false,
        });
    }
    let latch_path = snapshot_cluster_latch_path(snapshot_dir);
    let temp_path = temp_state_path(&latch_path);
    let parent = containing_dir(&latch_path);
    let payload = serde_json::to_vec(latch).map_err(|err| LatchPersistError {
        error: OpenDbError::Storage(format!("encode snapshot-cluster-version.json: {err}")),
        renamed: false,
        dir_synced: false,
    })?;

    fs::create_dir_all(&parent)
        .await
        .map_err(|err| LatchPersistError {
            error: storage_file_error(&parent, "create latch parent directory", err),
            renamed: false,
            dir_synced: false,
        })?;

    let temp_for_write = temp_path.clone();
    let write_res = tokio::task::spawn_blocking(move || {
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temp_for_write)
            .map_err(|err| storage_file_error(&temp_for_write, "open latch temp file", err))?;
        file.write_all(&payload)
            .map_err(|err| storage_file_error(&temp_for_write, "write latch temp file", err))?;
        file.flush()
            .map_err(|err| storage_file_error(&temp_for_write, "flush latch temp file", err))?;
        if crash_point == 1 {
            return Err(OpenDbError::Storage(
                "injected latch crash L1 (after temp write, before file sync)".to_owned(),
            ));
        }
        file.sync_all()
            .map_err(|err| storage_file_error(&temp_for_write, "sync latch temp file", err))?;
        if crash_point == 2 {
            return Err(OpenDbError::Storage(
                "injected latch crash L1 (after temp file sync, before rename)".to_owned(),
            ));
        }
        Ok::<_, OpenDbError>(())
    })
    .await;
    match write_res {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            return Err(LatchPersistError {
                error,
                renamed: false,
                dir_synced: false,
            });
        }
        Err(err) => {
            return Err(LatchPersistError {
                error: storage_file_error(&temp_path, "latch temp write task failed", err),
                renamed: false,
                dir_synced: false,
            });
        }
    }

    fs::rename(&temp_path, &latch_path)
        .await
        .map_err(|err| LatchPersistError {
            error: OpenDbError::Storage(format!(
                "rename latch temp {} -> {}: {err}",
                temp_path.display(),
                latch_path.display()
            )),
            renamed: false,
            dir_synced: false,
        })?;
    if crash_point == 3 {
        return Err(LatchPersistError {
            error: OpenDbError::Storage(
                "injected latch crash L2 (after rename, before directory sync)".to_owned(),
            ),
            renamed: true,
            dir_synced: false,
        });
    }

    sync_directory(&latch_path, parent)
        .await
        .map_err(|error| LatchPersistError {
            error,
            renamed: true,
            dir_synced: false,
        })?;
    if crash_point == 4 {
        return Err(LatchPersistError {
            error: OpenDbError::Storage(
                "injected latch crash L3 (after directory sync, before publish)".to_owned(),
            ),
            renamed: true,
            dir_synced: true,
        });
    }
    Ok(())
}

/// Best-effort one-time removal of a stray `snapshot-cluster-version.json.tmp`
/// invoked by the prober after startup validation succeeds (ODB-RAFT-17 R-2).
async fn unlink_stray_latch_temp_file(snapshot_dir: &Path) {
    let temp_path = temp_state_path(&snapshot_cluster_latch_path(snapshot_dir));
    match fs::remove_file(&temp_path).await {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(_) => {}
    }
}

struct SnapshotProberTaskArgs {
    self_id: OpenDbRaftNodeId,
    raft: Raft<RootRangeTypeConfig, RootRangeRaftStateMachine>,
    store: RootRangeRaftStore,
    policy: Arc<SnapshotRuntimePolicy>,
    snapshot_dir: PathBuf,
    latch_write_lock: Arc<tokio::sync::Mutex<()>>,
    clock: Arc<dyn ProberClock>,
    config: SnapshotProberConfig,
    shutdown_flag: Arc<AtomicBool>,
    notify: Arc<Notify>,
    #[cfg(test)]
    crash_point: Arc<AtomicU8>,
}

enum CarryoverCheck {
    /// Prober directly observed `latch_id -> curr_id`, but `apply()` has not
    /// reached `curr_id` yet; keep waiting and retry (ODB-RAFT-17 R-1).
    PendingApply,
    /// Resolved continuously-confirmed voters (empty when ancestry cannot be
    /// verified as a single `apply()` step).
    Resolved(BTreeSet<OpenDbRaftNodeId>),
}

/// Probe one remote voter's read-only `SnapshotCapability` endpoint over a
/// fresh TCP connection bounded by `timeout` and `MAX_SNAPSHOT_CAPABILITY_FRAME_LEN`
/// (design §9.2). Any failure (connect, timeout, EOF, decode, unknown fields,
/// oversized frame, wrong variant) returns `Err`, which the prober records as
/// `unknown` with backoff and NEVER as a D-3 refusal.
async fn probe_peer_snapshot_capability(
    addr: &str,
    timeout: std::time::Duration,
) -> OpenDbResult<SnapshotCapabilityResponse> {
    tokio::time::timeout(timeout, async {
        let mut stream = TcpStream::connect(addr).await.map_err(|err| {
            OpenDbError::Storage(format!("connect snapshot capability peer {addr}: {err}"))
        })?;
        write_json_frame(
            &mut stream,
            &RootRangeRaftRpcRequest::SnapshotCapability(SnapshotCapabilityRequest {}),
        )
        .await?;
        stream.flush().await.map_err(|err| {
            OpenDbError::Storage(format!(
                "flush snapshot capability request to {addr}: {err}"
            ))
        })?;
        match read_json_frame_bounded::<RootRangeRaftRpcResponse>(
            &mut stream,
            MAX_SNAPSHOT_CAPABILITY_FRAME_LEN,
        )
        .await?
        {
            RootRangeRaftRpcResponse::SnapshotCapability(resp) => Ok(resp),
            other => Err(OpenDbError::Storage(format!(
                "unexpected response to SnapshotCapability from {addr}: {other:?}"
            ))),
        }
    })
    .await
    .map_err(|_| OpenDbError::Storage(format!("snapshot capability probe to {addr} timed out")))?
}

/// Observe one effective membership snapshot into `policy.cluster` (design §9.2):
/// tracks `prev_observed_membership` across distinct non-empty configurations,
/// invalidates membership-scoped probe replies on change, and updates
/// `build_eligible` under the short policy lock.
fn observe_effective_membership(
    policy: &SnapshotRuntimePolicy,
    membership: &StoredMembershipOf<RootRangeTypeConfig>,
    now: std::time::Duration,
) -> (
    Option<RootRangeLogId>,
    BTreeSet<OpenDbRaftNodeId>,
    BTreeMap<OpenDbRaftNodeId, String>,
) {
    let eff_log_id = *membership.log_id();
    let eff_voters: BTreeSet<OpenDbRaftNodeId> = membership.voter_ids().collect();
    let eff_addrs: BTreeMap<OpenDbRaftNodeId, String> = membership
        .nodes()
        .map(|(id, node)| (*id, node.addr.clone()))
        .collect();

    let permitted = policy.snapshots_permitted();
    let configured = policy.snapshot_build_configured();
    let mut st = policy.lock_cluster();
    let changed = st.effective_membership_log_id != eff_log_id || st.effective_voters != eff_voters;
    if changed {
        if let Some(new_id) = eff_log_id
            && !eff_voters.is_empty()
        {
            if let Some(old_id) = st.effective_membership_log_id
                && !st.effective_voters.is_empty()
                && old_id != new_id
            {
                st.prev_observed_membership = Some((old_id, st.effective_voters.clone()));
            }
            for rec in st.peer_probes.values_mut() {
                rec.current_membership_reply = None;
                rec.consecutive_zeros = 0;
                rec.next_probe_at = now;
            }
        } else {
            for rec in st.peer_probes.values_mut() {
                rec.current_membership_reply = None;
                rec.consecutive_zeros = 0;
            }
        }
        st.effective_membership_log_id = eff_log_id;
        st.effective_voters = eff_voters.clone();
        st.pending_revocations.clear();
        if let Some(latch) = &st.latch {
            st.update_pending =
                !eff_voters.is_empty() && Some(latch.membership_log_id) != eff_log_id;
        }
        st.prune_removed_peer_probes();
    }
    st.recompute_build_eligible(permitted, configured);
    (eff_log_id, eff_voters, eff_addrs)
}

/// Record one peer probe outcome (bound to `probed_membership_id`) under the
/// short policy lock. Late replies for a superseded membership are ignored for
/// confirmation/revocation while retaining `last_reply` for diagnostics.
fn record_peer_capability_probe_outcome(
    policy: &SnapshotRuntimePolicy,
    peer_id: OpenDbRaftNodeId,
    probed_membership_id: RootRangeLogId,
    outcome: Result<SnapshotCapabilityResponse, ()>,
    now: std::time::Duration,
    config: &SnapshotProberConfig,
) {
    let permitted = policy.snapshots_permitted();
    let configured = policy.snapshot_build_configured();
    let mut st = policy.lock_cluster();
    match outcome {
        Ok(resp) => {
            let matching_membership = st.effective_membership_log_id == Some(probed_membership_id)
                && st.effective_voters.contains(&peer_id);
            let tracked_peer = st.effective_voters.contains(&peer_id)
                || st
                    .latch
                    .as_ref()
                    .is_some_and(|l| l.confirmed_voters.contains(&peer_id));
            if !tracked_peer {
                st.recompute_build_eligible(permitted, configured);
                return;
            }
            let revoke_now = matching_membership
                && resp.snapshot_receive_version == 0
                && st.latch.as_ref().is_some_and(|l| {
                    l.membership_log_id == probed_membership_id
                        && l.confirmed_voters.contains(&peer_id)
                        && !l.revoked_voters.contains(&peer_id)
                });
            let rec = st.peer_probes.entry(peer_id).or_default();
            rec.consecutive_unknowns = 0;
            let next_interval = if matching_membership
                && resp.snapshot_receive_version == SNAPSHOT_CAPABILITY_RECEIVE_VERSION
            {
                rec.consecutive_zeros = 0;
                config.effective_confirmed_interval()
            } else if resp.snapshot_receive_version == 0 {
                rec.consecutive_zeros = rec.consecutive_zeros.saturating_add(1);
                config.backoff_for_streak(rec.consecutive_zeros)
            } else {
                rec.consecutive_zeros = 0;
                config.probe_interval
            };
            rec.next_probe_at = now.saturating_add(next_interval);
            rec.last_reply = Some(PeerLastReply {
                receive_version: resp.snapshot_receive_version,
                binary_version: resp.binary_version,
                observed_at: now,
            });
            // Ignore late replies whose bound membership log ID no longer
            // matches the active effective membership or where the peer is
            // no longer an effective voter (design §9.2).
            if matching_membership {
                rec.current_membership_reply = Some(PeerMembershipReply {
                    membership_log_id: probed_membership_id,
                    receive_version: resp.snapshot_receive_version,
                    observed_at: now,
                });
            }
            // Immediate invalidation on explicit `0` from a confirmed voter
            // (design §§9.2, 10.1): block builds/sends right away before
            // the durable revocation rewrite completes.
            if revoke_now {
                st.pending_revocations.insert(peer_id);
                st.update_pending = true;
            }
        }
        Err(()) => {
            let tracked_peer = st.effective_voters.contains(&peer_id)
                || st
                    .latch
                    .as_ref()
                    .is_some_and(|l| l.confirmed_voters.contains(&peer_id));
            if !tracked_peer {
                st.recompute_build_eligible(permitted, configured);
                return;
            }
            let rec = st.peer_probes.entry(peer_id).or_default();
            rec.consecutive_zeros = 0;
            rec.consecutive_unknowns = rec.consecutive_unknowns.saturating_add(1);
            let backoff = config.backoff_for_streak(rec.consecutive_unknowns);
            rec.next_probe_at = now.saturating_add(backoff);
        }
    }
    st.recompute_build_eligible(permitted, configured);
}

/// Evaluate whether `snapshot-cluster-version.json` must be created or
/// rewritten for `(curr_id, V)` given `(applied_id, applied_pair)` read under
/// the store mutex (design §§9.2, 10.1, ODB-RAFT-17 R-1).
fn plan_snapshot_cluster_latch_update(
    policy: &SnapshotRuntimePolicy,
    self_id: OpenDbRaftNodeId,
    curr_id: RootRangeLogId,
    applied_id: Option<RootRangeLogId>,
    applied_pair: Option<(Option<RootRangeLogId>, RootRangeLogId)>,
    now: std::time::Duration,
    freshness_window: std::time::Duration,
) -> Option<SnapshotClusterVersionLatch> {
    let permitted = policy.snapshots_permitted();
    let configured = policy.snapshot_build_configured();
    if !permitted {
        return None;
    }

    let mut st = policy.lock_cluster();
    if st.effective_membership_log_id != Some(curr_id) || st.effective_voters.is_empty() {
        st.recompute_build_eligible(permitted, configured);
        return None;
    }
    let voters = st.effective_voters.clone();

    let mut freshly_confirmed = BTreeSet::new();
    let mut explicit_zeros = BTreeSet::new();
    for &voter in &voters {
        if voter == self_id {
            // Self confirms locally via `snapshots_permitted()` ONLY when
            // self is in `V` (never when self is a learner or removed).
            if permitted {
                freshly_confirmed.insert(voter);
            } else {
                explicit_zeros.insert(voter);
            }
            continue;
        }
        if let Some(reply) = st
            .peer_probes
            .get(&voter)
            .and_then(|rec| rec.current_membership_reply.as_ref())
            && reply.membership_log_id == curr_id
            && now.saturating_sub(reply.observed_at) < freshness_window
        {
            if reply.receive_version == SNAPSHOT_CAPABILITY_RECEIVE_VERSION {
                freshly_confirmed.insert(voter);
            } else if reply.receive_version == 0 {
                explicit_zeros.insert(voter);
            }
        }
    }

    let desired = match &st.latch {
        None => {
            // Initial latch requires operator arm (`build_configured`),
            // permission, non-empty `V`, and a fresh explicit `1` from EVERY
            // voter in `V`.
            if configured && freshly_confirmed == voters && explicit_zeros.is_empty() {
                st.update_pending = true;
                Some(SnapshotClusterVersionLatch {
                    finalized: true,
                    receive_version: SNAPSHOT_CAPABILITY_RECEIVE_VERSION,
                    membership_log_id: curr_id,
                    confirmed_voters: voters,
                    revoked_voters: BTreeSet::new(),
                })
            } else {
                st.update_pending = false;
                None
            }
        }
        Some(cur) if cur.membership_log_id == curr_id => {
            // Same membership: retain confirmed/revoked sets across silence
            // and expiry; fresh `1` adds or clears revocation; fresh `0` on
            // a confirmed voter adds to `revoked_voters`.
            let mut new_confirmed: BTreeSet<OpenDbRaftNodeId> = cur
                .confirmed_voters
                .intersection(&voters)
                .copied()
                .collect();
            new_confirmed.extend(freshly_confirmed.iter().copied());
            let mut new_revoked: BTreeSet<OpenDbRaftNodeId> = cur
                .revoked_voters
                .intersection(&new_confirmed)
                .copied()
                .filter(|v| !freshly_confirmed.contains(v))
                .collect();
            // Preserve unpersisted pending revocations across reply expiry
            // until durably persisted or explicitly cleared by a fresh `1`
            // (design §§9.2, 10.1, 12).
            for &p in &st.pending_revocations {
                if new_confirmed.contains(&p) && !freshly_confirmed.contains(&p) {
                    new_revoked.insert(p);
                }
            }
            for &z in &explicit_zeros {
                if new_confirmed.contains(&z) {
                    new_revoked.insert(z);
                }
            }
            if !new_confirmed.is_empty()
                && (new_confirmed != cur.confirmed_voters
                    || new_revoked != cur.revoked_voters
                    || st.latch_error.is_some())
            {
                st.pending_revocations = new_revoked
                    .difference(&cur.revoked_voters)
                    .copied()
                    .collect();
                st.update_pending = true;
                Some(SnapshotClusterVersionLatch {
                    finalized: true,
                    receive_version: SNAPSHOT_CAPABILITY_RECEIVE_VERSION,
                    membership_log_id: curr_id,
                    confirmed_voters: new_confirmed,
                    revoked_voters: new_revoked,
                })
            } else {
                st.pending_revocations.clear();
                st.update_pending = false;
                None
            }
        }
        Some(cur) => {
            // Membership changed (`cur.membership_log_id != curr_id`):
            // evaluate R-1 `apply()` pair continuity only when
            // `applied_id == Some(curr_id)` (no pair yet means retry).
            let carryover = match &st.prev_observed_membership {
                Some((prev_id, prev_voters)) if *prev_id == cur.membership_log_id => {
                    if applied_id != Some(curr_id) {
                        CarryoverCheck::PendingApply
                    } else if applied_pair == Some((Some(*prev_id), curr_id)) {
                        let carried = voters
                            .iter()
                            .copied()
                            .filter(|v| {
                                prev_voters.contains(v)
                                    && cur.confirmed_voters.contains(v)
                                    && !cur.revoked_voters.contains(v)
                            })
                            .collect();
                        CarryoverCheck::Resolved(carried)
                    } else {
                        CarryoverCheck::Resolved(BTreeSet::new())
                    }
                }
                _ => CarryoverCheck::Resolved(BTreeSet::new()),
            };

            match carryover {
                CarryoverCheck::PendingApply => {
                    st.update_pending = true;
                    if freshly_confirmed == voters && explicit_zeros.is_empty() {
                        Some(SnapshotClusterVersionLatch {
                            finalized: true,
                            receive_version: SNAPSHOT_CAPABILITY_RECEIVE_VERSION,
                            membership_log_id: curr_id,
                            confirmed_voters: voters,
                            revoked_voters: BTreeSet::new(),
                        })
                    } else {
                        None
                    }
                }
                CarryoverCheck::Resolved(continuously_confirmed) => {
                    let mut next_confirmed = continuously_confirmed;
                    next_confirmed.extend(freshly_confirmed.iter().copied());
                    let next_revoked: BTreeSet<OpenDbRaftNodeId> = next_confirmed
                        .intersection(&explicit_zeros)
                        .copied()
                        .collect();
                    st.update_pending = true;
                    if next_confirmed.is_empty() {
                        // Design §9.2: if no confirmed IDs survive, keep the
                        // old record inactive on disk until a non-empty
                        // replacement is possible.
                        None
                    } else {
                        Some(SnapshotClusterVersionLatch {
                            finalized: true,
                            receive_version: SNAPSHOT_CAPABILITY_RECEIVE_VERSION,
                            membership_log_id: curr_id,
                            confirmed_voters: next_confirmed,
                            revoked_voters: next_revoked,
                        })
                    }
                }
            }
        }
    };
    st.recompute_build_eligible(permitted, configured);
    desired
}

/// Persist a planned latch update off-lock and publish eligibility only after
/// directory sync and a membership recheck (design §§9.2, 10.1).
async fn commit_snapshot_cluster_latch_update(
    policy: &SnapshotRuntimePolicy,
    snapshot_dir: &Path,
    latch_write_lock: &tokio::sync::Mutex<()>,
    candidate: SnapshotClusterVersionLatch,
    current_membership_log_id: impl Fn() -> Option<RootRangeLogId>,
    crash_point: u8,
) {
    let _write_guard = latch_write_lock.lock().await;
    // Recheck membership right before writing (design §9.2).
    if current_membership_log_id() != Some(candidate.membership_log_id) {
        let permitted = policy.snapshots_permitted();
        let configured = policy.snapshot_build_configured();
        let mut st = policy.lock_cluster();
        st.update_pending = true;
        st.recompute_build_eligible(permitted, configured);
        return;
    }
    match persist_snapshot_cluster_latch(snapshot_dir, &candidate, crash_point).await {
        Ok(()) => {
            let still_matching = current_membership_log_id() == Some(candidate.membership_log_id);
            let permitted = policy.snapshots_permitted();
            let configured = policy.snapshot_build_configured();
            policy.durable_latch_finalized.store(true, Ordering::SeqCst);
            let mut st = policy.lock_cluster();
            let had_latch_error = st.latch_error.is_some();
            st.latch = Some(candidate.clone());
            st.latch_error = None;
            st.consecutive_latch_failures = 0;
            st.pending_revocations.clear();
            st.update_pending = !still_matching
                || st.effective_membership_log_id != st.latch.as_ref().map(|l| l.membership_log_id);
            st.prune_removed_peer_probes();
            st.recompute_build_eligible(permitted, configured);
            drop(st);
            // ODB-RAFT-18 (09f-1 r2 review P2-N1): `latchError` is a distinct
            // operator signal — log the durable finalize and the clearing of a
            // previous latch write fault (§10.3 tracing events for finalize and
            // resume).
            if had_latch_error {
                tracing::info!(
                    membership_log_id = ?candidate.membership_log_id,
                    confirmed_voters = ?candidate.confirmed_voters,
                    "snapshot cluster latch write recovered: latchError cleared"
                );
            }
            tracing::info!(
                membership_log_id = ?candidate.membership_log_id,
                confirmed_voters = ?candidate.confirmed_voters,
                revoked_voters = ?candidate.revoked_voters,
                "snapshot cluster finalized: latch persisted"
            );
        }
        Err(failure) => {
            let permitted = policy.snapshots_permitted();
            let configured = policy.snapshot_build_configured();
            let mut st = policy.lock_cluster();
            st.consecutive_latch_failures = st.consecutive_latch_failures.saturating_add(1);
            let failures = st.consecutive_latch_failures;
            st.latch_error = Some(failure.error.to_string());
            st.update_pending = true;
            st.recompute_build_eligible(permitted, configured);
            drop(st);
            // ODB-RAFT-18 (09f-1 r2 review P2-N1): a persistent latch write
            // fault is an operator signal of its own, distinct from
            // `snapshot.lastError`; log every failure with the streak so the
            // backoff is visible in the field-diagnosis surface.
            tracing::warn!(
                error = %failure.error,
                consecutive_failures = failures,
                membership_log_id = ?candidate.membership_log_id,
                "snapshot cluster latch write failed: builds stay paused (latchError)"
            );
        }
    }
}

/// Run one full prober reconciliation pass against `effective_membership`
/// (network probes + R-1 store-mutex check + serialized latch write).
#[allow(clippy::too_many_arguments)]
async fn reconcile_snapshot_cluster_pass(
    self_id: OpenDbRaftNodeId,
    store: &RootRangeRaftStore,
    policy: &SnapshotRuntimePolicy,
    snapshot_dir: &Path,
    latch_write_lock: &tokio::sync::Mutex<()>,
    clock: &dyn ProberClock,
    config: &SnapshotProberConfig,
    effective_membership: &StoredMembershipOf<RootRangeTypeConfig>,
    current_membership_log_id: impl Fn() -> Option<RootRangeLogId>,
    crash_point: u8,
) {
    let now = clock.now();
    let (eff_log_id, eff_voters, eff_addrs) =
        observe_effective_membership(policy, effective_membership, now);

    let Some(curr_id) = eff_log_id else {
        return;
    };
    if eff_voters.is_empty() || !policy.snapshots_permitted() {
        return;
    }

    // Collect due remote voters under the short policy lock, then release it
    // before performing any network I/O (design §§9.2, 10.1).
    let due_peers: Vec<(OpenDbRaftNodeId, String)> = {
        let st = policy.lock_cluster();
        eff_voters
            .iter()
            .copied()
            .filter(|id| *id != self_id)
            .filter_map(|id| {
                let due = st
                    .peer_probes
                    .get(&id)
                    .is_none_or(|rec| rec.next_probe_at <= now);
                if due {
                    eff_addrs.get(&id).cloned().map(|addr| (id, addr))
                } else {
                    None
                }
            })
            .collect()
    };

    if !due_peers.is_empty() {
        let probe_timeout = config.probe_timeout;
        let futs = due_peers.into_iter().map(|(peer_id, addr)| async move {
            let outcome = probe_peer_snapshot_capability(&addr, probe_timeout)
                .await
                .map_err(|_| ());
            (peer_id, outcome)
        });
        let results = futures::future::join_all(futs).await;
        let now_after = clock.now();
        for (peer_id, outcome) in results {
            record_peer_capability_probe_outcome(
                policy, peer_id, curr_id, outcome, now_after, config,
            );
        }
        store.prober_state_notify.notify_waiters();
    }

    // Read `(applied_id, applied_pair)` under the store mutex ONLY when a
    // membership transition needs R-1 pair continuity (latch log ID differs
    // from `curr_id` and `prev_observed_membership` matches the latch).
    // Steady-state passes never contend with `apply()` on the store mutex
    // (design §10.1 locking order, ODB-RAFT-17 R-1).
    let needs_store_membership_pair = {
        let st = policy.lock_cluster();
        st.latch.as_ref().is_some_and(|cur| {
            cur.membership_log_id != curr_id
                && st
                    .prev_observed_membership
                    .as_ref()
                    .is_some_and(|(prev_id, _)| *prev_id == cur.membership_log_id)
        })
    };
    let (applied_id, applied_pair) = if needs_store_membership_pair {
        let state = store.state.0.lock().await;
        (
            *state.last_membership.log_id(),
            state.last_applied_membership_transition,
        )
    } else {
        (None, None)
    };
    let now_plan = clock.now();
    if let Some(candidate) = plan_snapshot_cluster_latch_update(
        policy,
        self_id,
        curr_id,
        applied_id,
        applied_pair,
        now_plan,
        config.freshness_window,
    ) {
        commit_snapshot_cluster_latch_update(
            policy,
            snapshot_dir,
            latch_write_lock,
            candidate,
            current_membership_log_id,
            crash_point,
        )
        .await;
        store.prober_state_notify.notify_waiters();
        if policy.snapshot_build_enabled() {
            store.watchdog_notify.notify_waiters();
        }
    }
}

/// Compute how long `snapshot_capability_prober_loop` should wait before the
/// next scheduled reconciliation pass (sleeping until the earliest due remote
/// probe in steady state, or `probe_interval` when an update/retry is pending).
fn next_prober_sleep_duration(
    self_id: OpenDbRaftNodeId,
    policy: &SnapshotRuntimePolicy,
    now: std::time::Duration,
    config: &SnapshotProberConfig,
) -> std::time::Duration {
    if !policy.snapshots_permitted() {
        return std::time::Duration::from_secs(1);
    }
    let st = policy.lock_cluster();
    if st.effective_voters.is_empty() || st.effective_membership_log_id.is_none() {
        return config.probe_interval;
    }
    if st.update_pending || st.latch_error.is_some() {
        // ODB-RAFT-18 (09f-1 r2 review P2-N1): back off exponentially on a
        // persistent latch write fault instead of retrying at the probe
        // interval (~4 write/fsync/failure attempts per second). The streak
        // uses the same unknown-peer backoff curve, capped at
        // `unknown_backoff_max`; a successful durable rewrite resets it.
        if st.latch_error.is_some() && st.consecutive_latch_failures > 0 {
            return config.backoff_for_streak(st.consecutive_latch_failures);
        }
        return config.probe_interval;
    }
    let min_floor = config
        .probe_interval
        .min(std::time::Duration::from_millis(10))
        .max(std::time::Duration::from_millis(1));
    let mut earliest: Option<std::time::Duration> = None;
    for &voter in &st.effective_voters {
        if voter == self_id {
            continue;
        }
        let remaining = st
            .peer_probes
            .get(&voter)
            .map_or(std::time::Duration::ZERO, |rec| {
                rec.next_probe_at.saturating_sub(now)
            });
        earliest = Some(earliest.map_or(remaining, |cur| cur.min(remaining)));
    }
    match earliest {
        Some(wait) => wait.max(min_floor),
        None => config.effective_confirmed_interval().max(min_floor),
    }
}

/// Background D-9 capability prober task owned by `RootRangeRaftHarness`
/// (design §9.2). Unlinks any stray `snapshot-cluster-version.json.tmp` once
/// after startup validation (ODB-RAFT-17 R-2), then reacts to membership
/// watch changes, `apply()` membership updates, policy flips, and probe timers
/// until `shutdown()` signals it.
async fn snapshot_capability_prober_loop(args: SnapshotProberTaskArgs) {
    // ODB-RAFT-17 R-2: unlink any stray latch temp file once after startup
    // validation has succeeded.
    unlink_stray_latch_temp_file(&args.snapshot_dir).await;

    let mut metrics_rx = args.raft.metrics();
    loop {
        if args.shutdown_flag.load(Ordering::SeqCst) {
            return;
        }
        let notify = args.notify.notified();
        let applied = args.store.membership_applied_notify.notified();
        tokio::pin!(notify, applied);
        notify.as_mut().enable();
        applied.as_mut().enable();

        let effective_membership = metrics_rx.borrow_watched().membership_config.clone();
        #[cfg(test)]
        let crash_point = args.crash_point.load(Ordering::SeqCst);
        #[cfg(not(test))]
        let crash_point = LATCH_CRASH_NONE;

        reconcile_snapshot_cluster_pass(
            args.self_id,
            &args.store,
            &args.policy,
            &args.snapshot_dir,
            &args.latch_write_lock,
            args.clock.as_ref(),
            &args.config,
            effective_membership.as_ref(),
            || {
                *args
                    .raft
                    .metrics()
                    .borrow_watched()
                    .membership_config
                    .log_id()
            },
            crash_point,
        )
        .await;

        if args.shutdown_flag.load(Ordering::SeqCst) {
            return;
        }
        let sleep_dur =
            next_prober_sleep_duration(args.self_id, &args.policy, args.clock.now(), &args.config);
        let deadline = tokio::time::Instant::now() + sleep_dur;
        loop {
            if args.shutdown_flag.load(Ordering::SeqCst) {
                return;
            }
            tokio::select! {
                _ = &mut notify => break,
                _ = &mut applied => break,
                res = metrics_rx.changed() => {
                    if res.is_err() {
                        return;
                    }
                    let current = metrics_rx.borrow_watched().membership_config.clone();
                    if !Arc::ptr_eq(&current, &effective_membership)
                        && current != effective_membership
                    {
                        break;
                    }
                    // Unchanged membership (heartbeats, log/commit index ticks):
                    // remain asleep until the next scheduled probe or real change.
                }
                _ = tokio::time::sleep_until(deadline) => break,
            }
        }
    }
}

pub(crate) fn validate_proposal_size(command: &RootRangeCommand) -> OpenDbResult<()> {
    use opendb_storage::wal::{bounded_json_len, validate_group_frame_size};
    use openraft::vote::RaftLeaderIdExt;

    let command_len = bounded_json_len(command, MAX_RAFT_COMMAND_LEN)?;
    // Construct the actual wire envelope with maximum-width IDs. Replace
    // its small placeholder command length with the measured real length.
    let placeholder = RootRangeCommand::group(Vec::new(), Some(0));
    let placeholder_len = bounded_json_len(&placeholder, MAX_RAFT_COMMAND_LEN)?;
    let max_log_id = RootRangeLogId::new(
        openraft::type_config::alias::LeaderIdOf::<RootRangeTypeConfig>::new_committed(
            u64::MAX,
            u64::MAX,
        ),
        u64::MAX,
    );
    let single = RootRangeRaftRpcRequest::AppendEntries(Box::new(AppendEntriesRequest {
        vote: RootRangeVote::new_committed(u64::MAX, u64::MAX),
        prev_log_id: Some(max_log_id),
        leader_commit: Some(max_log_id),
        entries: vec![RootRangeEntry {
            log_id: max_log_id,
            payload: EntryPayload::Normal(placeholder),
        }],
    }));
    bounded_json_len(
        &single,
        MAX_RAFT_RPC_FRAME_LEN - command_len + placeholder_len,
    )?;
    validate_group_frame_size(&command.records)
}

async fn read_json_frame<T>(stream: &mut TcpStream) -> OpenDbResult<T>
where
    T: serde::de::DeserializeOwned,
{
    read_json_frame_bounded(stream, MAX_RAFT_RPC_FRAME_LEN).await
}

async fn read_json_frame_bounded<T>(stream: &mut TcpStream, max_len: usize) -> OpenDbResult<T>
where
    T: serde::de::DeserializeOwned,
{
    let mut first = [0_u8; 1];
    stream.read_exact(&mut first).await.map_err(|err| {
        OpenDbError::Storage(format!("read root range raft RPC frame length: {err}"))
    })?;
    read_json_frame_after_first_byte_bounded(stream, first[0], max_len).await
}

async fn read_json_frame_after_first_byte<T>(
    stream: &mut TcpStream,
    first_byte: u8,
) -> OpenDbResult<T>
where
    T: serde::de::DeserializeOwned,
{
    read_json_frame_after_first_byte_bounded(stream, first_byte, MAX_RAFT_RPC_FRAME_LEN).await
}

async fn read_json_frame_after_first_byte_bounded<T>(
    stream: &mut TcpStream,
    first_byte: u8,
    max_len: usize,
) -> OpenDbResult<T>
where
    T: serde::de::DeserializeOwned,
{
    let mut rest = [0_u8; 3];
    stream.read_exact(&mut rest).await.map_err(|err| {
        OpenDbError::Storage(format!("read root range raft RPC frame length: {err}"))
    })?;
    let len = u32::from_be_bytes([first_byte, rest[0], rest[1], rest[2]]);
    let len = usize::try_from(len).map_err(|err| {
        OpenDbError::Storage(format!("root range raft RPC frame length overflow: {err}"))
    })?;
    if len > max_len {
        return Err(OpenDbError::Storage(format!(
            "root range raft RPC frame too large: {len}"
        )));
    }

    let mut payload = vec![0_u8; len];
    stream
        .read_exact(&mut payload)
        .await
        .map_err(|err| OpenDbError::Storage(format!("read root range raft RPC frame: {err}")))?;
    serde_json::from_slice(&payload)
        .map_err(|err| OpenDbError::Storage(format!("decode root range raft RPC frame: {err}")))
}

async fn read_binary_snapshot_frame(
    stream: &mut TcpStream,
    max_body_len: usize,
) -> OpenDbResult<(u8, Vec<u8>)> {
    let mut len_bytes = [0_u8; 4];
    stream
        .read_exact(&mut len_bytes)
        .await
        .map_err(|err| classify_snapshot_read_error("read binary snapshot frame length", err))?;
    let len = usize::try_from(u32::from_be_bytes(len_bytes)).map_err(|err| {
        OpenDbError::Storage(format!("binary snapshot frame length overflow: {err}"))
    })?;
    if len < 1 || len > max_body_len {
        return Err(OpenDbError::Storage(format!(
            "binary snapshot frame length {len} outside 1..={max_body_len}"
        )));
    }
    let mut kind = [0_u8; 1];
    stream
        .read_exact(&mut kind)
        .await
        .map_err(|err| classify_snapshot_read_error("read binary snapshot frame kind", err))?;
    let mut payload = vec![0_u8; len - 1];
    stream
        .read_exact(&mut payload)
        .await
        .map_err(|err| classify_snapshot_read_error("read binary snapshot frame payload", err))?;
    Ok((kind[0], payload))
}

/// Classify a binary snapshot frame read I/O error (ODB-RAFT-18, 09f-1 r2
/// review P2-N3): the `full_snapshot` fallback JSON probe runs ONLY when the
/// peer closed the connection (EOF) or reset it — the signature of a pre-lot
/// or gated-off binary that does not understand the `S` prologue. Any other
/// header-ack I/O error (a capable peer that reset mid-frame, a corrupt
/// frame, a decode failure) must NOT trigger the extra legacy
/// `InstallSnapshot` probe: it carries the leader vote to a peer that may
/// legitimately refuse it, and §9.2 permits the D-3 flag to be set only by
/// the receiver's explicit JSON `Fatal` refusal, never by send-side I/O
/// noise. The error string keeps the original message; the classification is
/// carried in a dedicated prefix so the caller can match it without parsing
/// free text.
fn classify_snapshot_read_error(context: &str, err: std::io::Error) -> OpenDbError {
    let peer_closed = matches!(
        err.kind(),
        std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
    );
    if peer_closed {
        OpenDbError::Storage(format!("snapshot-peer-closed: {context}: {err}"))
    } else {
        OpenDbError::Storage(format!("{context}: {err}"))
    }
}

/// True when a `full_snapshot` header-ack failure is the peer closing or
/// resetting the connection (EOF / connection reset) — the only case where
/// the bounded legacy JSON `InstallSnapshot` fallback probe may run
/// (ODB-RAFT-18 / 09f-1 r2 review P2-N3; design §9.2).
fn snapshot_header_ack_error_is_peer_close(err: &OpenDbError) -> bool {
    matches!(err, OpenDbError::Storage(message) if message.starts_with("snapshot-peer-closed:"))
}

async fn write_binary_snapshot_frame(
    stream: &mut TcpStream,
    kind: u8,
    payload: &[u8],
) -> OpenDbResult<()> {
    let body_len = payload
        .len()
        .checked_add(1)
        .ok_or_else(|| OpenDbError::Storage("binary snapshot frame length overflow".to_owned()))?;
    if body_len > MAX_RAFT_RPC_FRAME_LEN - 4 {
        return Err(OpenDbError::Storage(format!(
            "binary snapshot frame too large: {body_len}"
        )));
    }
    let len = u32::try_from(body_len)
        .map_err(|err| OpenDbError::Storage(format!("binary snapshot frame length: {err}")))?;
    stream.write_all(&len.to_be_bytes()).await.map_err(|err| {
        OpenDbError::Storage(format!("write binary snapshot frame length: {err}"))
    })?;
    stream
        .write_all(&[kind])
        .await
        .map_err(|err| OpenDbError::Storage(format!("write binary snapshot frame kind: {err}")))?;
    stream
        .write_all(payload)
        .await
        .map_err(|err| OpenDbError::Storage(format!("write binary snapshot frame payload: {err}")))
}

async fn write_binary_snapshot_chunk(
    stream: &mut TcpStream,
    offset: u64,
    data: &[u8],
) -> OpenDbResult<()> {
    if data.is_empty() || data.len() > MAX_BINARY_SNAPSHOT_CHUNK_LEN {
        return Err(OpenDbError::Storage(format!(
            "binary snapshot chunk size {} outside 1..={MAX_BINARY_SNAPSHOT_CHUNK_LEN}",
            data.len()
        )));
    }
    let body_len = u32::try_from(1 + 8 + data.len())
        .map_err(|err| OpenDbError::Storage(format!("binary snapshot chunk length: {err}")))?;
    stream
        .write_all(&body_len.to_be_bytes())
        .await
        .map_err(|err| {
            OpenDbError::Storage(format!("write binary snapshot chunk length: {err}"))
        })?;
    stream
        .write_all(&[BINARY_SNAPSHOT_KIND_CHUNK])
        .await
        .map_err(|err| OpenDbError::Storage(format!("write binary snapshot chunk kind: {err}")))?;
    stream
        .write_all(&offset.to_be_bytes())
        .await
        .map_err(|err| {
            OpenDbError::Storage(format!("write binary snapshot chunk offset: {err}"))
        })?;
    stream
        .write_all(data)
        .await
        .map_err(|err| OpenDbError::Storage(format!("write binary snapshot chunk data: {err}")))
}

async fn write_binary_snapshot_ack(
    stream: &mut TcpStream,
    ack: &BinarySnapshotAck,
) -> OpenDbResult<()> {
    let payload = serde_json::to_vec(ack)
        .map_err(|err| OpenDbError::Storage(format!("encode binary snapshot ack: {err}")))?;
    write_binary_snapshot_frame(stream, BINARY_SNAPSHOT_KIND_ACK, &payload).await?;
    stream
        .flush()
        .await
        .map_err(|err| OpenDbError::Storage(format!("flush binary snapshot ack: {err}")))
}

async fn read_binary_snapshot_ack(stream: &mut TcpStream) -> OpenDbResult<BinarySnapshotAck> {
    let (kind, payload) = read_binary_snapshot_frame(stream, MAX_RAFT_RPC_FRAME_LEN - 4).await?;
    if kind != BINARY_SNAPSHOT_KIND_ACK {
        return Err(OpenDbError::Storage(format!(
            "expected binary snapshot ack frame 'A', got 0x{kind:02x}"
        )));
    }
    serde_json::from_slice(&payload)
        .map_err(|err| OpenDbError::Storage(format!("decode binary snapshot ack: {err}")))
}

async fn write_json_frame<T>(stream: &mut TcpStream, value: &T) -> OpenDbResult<()>
where
    T: serde::Serialize,
{
    let payload = serde_json::to_vec(value)
        .map_err(|err| OpenDbError::Storage(format!("encode root range raft RPC frame: {err}")))?;
    if payload.len() > MAX_RAFT_RPC_FRAME_LEN {
        return Err(OpenDbError::Storage(format!(
            "root range raft RPC frame too large: {}",
            payload.len()
        )));
    }
    let len = u32::try_from(payload.len()).map_err(|err| {
        OpenDbError::Storage(format!("root range raft RPC frame length overflow: {err}"))
    })?;
    stream.write_all(&len.to_be_bytes()).await.map_err(|err| {
        OpenDbError::Storage(format!("write root range raft RPC frame length: {err}"))
    })?;
    stream
        .write_all(&payload)
        .await
        .map_err(|err| OpenDbError::Storage(format!("write root range raft RPC frame: {err}")))
}

fn encoded_json_len<T>(value: &T) -> Result<usize, std::io::Error>
where
    T: serde::Serialize,
{
    serde_json::to_vec(value)
        .map(|payload| payload.len())
        .map_err(|err| std::io::Error::other(format!("encode root range raft RPC frame: {err}")))
}

#[cfg(test)]
async fn write_json_file_atomic<T>(path: &Path, value: T) -> OpenDbResult<()>
where
    T: serde::Serialize + Send + 'static,
{
    write_state_file_atomic(path, move |file| {
        use std::io::Write;
        let mut writer = std::io::BufWriter::new(file.as_ref());
        serde_json::to_writer(&mut writer, &value)?;
        writer.flush()
    })
    .await
}

/// A failed atomic state write, classified by whether the rename inside
/// it already committed (design §6.3 B5 step 2): after the rename the
/// outcome is ambiguous to the caller — the new document may already be
/// the durable one — while a pre-rename failure provably left the old
/// document in place.
struct AtomicWriteError {
    error: OpenDbError,
    renamed: bool,
}

/// Test-only classified-persist failure injection (design section
/// 12 lot 09d): mode 2 rewrites a successful write as a post-rename
/// directory-sync failure, the ambiguity both purge (P2) and
/// rotation (W4) must survive by freezing the store. Mode 1 is
/// handled by callers before the write (provably pre-rename).
fn inject_persist_failure_mode<T>(
    written: Result<T, AtomicWriteError>,
    mode: u8,
    label: &str,
) -> Result<T, AtomicWriteError> {
    if mode == 2
        && let Ok(_value) = written
    {
        return Err(AtomicWriteError {
            error: OpenDbError::Storage(format!(
                "injected directory-sync failure after {label} rename"
            )),
            renamed: true,
        });
    }
    written
}

async fn write_state_file_atomic<T: Send + 'static>(
    path: &Path,
    write: impl FnOnce(Arc<std::fs::File>) -> std::io::Result<T> + Send + 'static,
) -> OpenDbResult<T> {
    write_state_file_atomic_classified(path, write)
        .await
        .map_err(|failure| failure.error)
}

async fn write_state_file_atomic_classified<T: Send + 'static>(
    path: &Path,
    write: impl FnOnce(Arc<std::fs::File>) -> std::io::Result<T> + Send + 'static,
) -> Result<T, AtomicWriteError> {
    let parent = containing_dir(path);
    fs::create_dir_all(&parent)
        .await
        .map_err(|err| AtomicWriteError {
            error: OpenDbError::Storage(format!(
                "create root range raft state directory {}: {err}",
                parent.display()
            )),
            renamed: false,
        })?;

    let temp_path = temp_state_path(path);
    let temp_file = temp_path.clone();
    let written = tokio::task::spawn_blocking(move || {
        let file = Arc::new(
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&temp_file)
                .map_err(|err| storage_file_error(&temp_file, "open temp state file", err))?,
        );
        let written = write(Arc::clone(&file))
            .map_err(|err| storage_file_error(&temp_file, "write temp state file", err))?;
        file.sync_all()
            .map_err(|err| storage_file_error(&temp_file, "sync temp state file", err))?;
        Ok::<_, OpenDbError>(written)
    })
    .await;
    let written = match written {
        Ok(Ok(written)) => written,
        Ok(Err(error)) => {
            return Err(AtomicWriteError {
                error,
                renamed: false,
            });
        }
        Err(error) => {
            return Err(AtomicWriteError {
                error: storage_file_error(&temp_path, "write temp state task", error),
                renamed: false,
            });
        }
    };

    fs::rename(&temp_path, path)
        .await
        .map_err(|err| AtomicWriteError {
            error: OpenDbError::Storage(format!(
                "replace root range raft state {} with {}: {err}",
                path.display(),
                temp_path.display()
            )),
            renamed: false,
        })?;
    // The rename committed: a directory-sync failure from here is
    // ambiguous (the new document is in place), which B5 must surface
    // as such instead of guessing.
    sync_directory(path, parent)
        .await
        .map_err(|error| AtomicWriteError {
            error,
            renamed: true,
        })?;
    Ok(written)
}

fn temp_state_path(path: &Path) -> PathBuf {
    let mut temp_path = path.as_os_str().to_owned();
    temp_path.push(".tmp");
    PathBuf::from(temp_path)
}

fn containing_dir(path: &Path) -> PathBuf {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

async fn sync_directory(path: &Path, dir: PathBuf) -> OpenDbResult<()> {
    let path = path.to_path_buf();
    let task_path = path.clone();
    tokio::task::spawn_blocking(move || {
        std::fs::File::open(&dir)
            .and_then(|file| file.sync_all())
            .map_err(|err| {
                OpenDbError::Storage(format!(
                    "sync root range raft state directory {} for {}: {err}",
                    dir.display(),
                    task_path.display()
                ))
            })
    })
    .await
    .map_err(|err| {
        OpenDbError::Storage(format!(
            "sync root range raft state directory task for {}: {err}",
            path.display()
        ))
    })?
}

fn storage_file_error(path: &Path, operation: &str, err: impl std::fmt::Display) -> OpenDbError {
    OpenDbError::Storage(format!(
        "{operation} for root range raft state {}: {err}",
        path.display()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::root_range::RootRangeAuthority;
    use opendb_common::{LogicalTimestamp, RangeId, TransactionId};
    use opendb_storage::commit_stream::{
        ColumnDefinition, ColumnType, CommitRecord, DefaultExpr, Mutation, Value,
    };
    use opendb_storage::wal::MAX_WAL_FRAME_LEN;
    use openraft::async_runtime::WatchReceiver;
    use openraft::raft::{AppendError, AppendResult};
    use openraft::type_config::alias::LeaderIdOf;
    use openraft::vote::RaftLeaderIdExt;

    #[tokio::test]
    async fn round7_rejects_multiple_retained_payload_variants_before_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let root = RootRange::new(dir.path());
        let record = CommitRecord::root_bootstrap(vec![0]);
        root.wal.append_with_len(&record).await.unwrap();
        let leader = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let id = serde_json::to_string(&RootRangeLogId::new(leader, 0)).unwrap();
        let membership =
            serde_json::to_string(&StoredMembershipOf::<RootRangeTypeConfig>::default()).unwrap();
        let record = serde_json::to_string(&record).unwrap();
        let state = format!(
            r#"{{"version":1,"applied_normal_count":1,"committed":{id},"last_applied":{id},"last_membership":{membership},"logs":{{"0":{{"log_id":{id},"payload":{{"Normal":{{"record":{record}}},"Membership":{membership}}}}}}}}}"#
        );
        let wal_path = dir.path().join("root-range/commit.wal");
        let state_path = wal_path.with_file_name(RAFT_STORE_FILE);
        fs::write(&state_path, &state).await.unwrap();
        let mut wal = fs::read(&wal_path).await.unwrap();
        wal.extend_from_slice(b"unpublished suffix");
        fs::write(&wal_path, &wal).await.unwrap();

        assert!(RootRangeRaftStore::open(root, dir.path()).await.is_err());
        assert_eq!(fs::read(&wal_path).await.unwrap(), wal);
        assert_eq!(fs::read_to_string(&state_path).await.unwrap(), state);
    }

    #[tokio::test]
    async fn round6_recovers_main_wal_after_legacy_state_reserialization() {
        // Generated by Wal::append on historical main (5996ad6), before ColumnDefinition
        // had a nullable field. The original WAL stays on disk during state reserialization.
        let wal = include_bytes!("raft/fixtures/main-5996ad6-v1.wal");
        assert!(
            !wal.windows(b"nullable".len())
                .any(|part| part == b"nullable")
        );
        assert_historical_wal_migrates(wal, |record| {
            let table = serde_json::to_string(record).unwrap();
            assert!(table.contains(r#""nullable":true"#));
            table
        })
        .await;
    }

    #[tokio::test]
    async fn round6_recovers_main_wal_with_an_exact_legacy_decimal() {
        // Wal::append on historical main (a7add38) wrote JSONB decimals outside the f64 range.
        let wal = include_bytes!("raft/fixtures/main-a7add38-v1.wal");
        let bootstrap_len = u32::from_le_bytes(wal[8..12].try_into().unwrap()) as usize;
        let table = std::str::from_utf8(&wal[bootstrap_len + 2 * 16..]).unwrap();
        assert!(table.contains(r#""Json":1e"#));
        assert_historical_wal_migrates(wal, |_| table.to_owned()).await;
    }

    async fn assert_historical_wal_migrates(
        wal: &[u8],
        encode_retained_table: impl FnOnce(&CommitRecord) -> String,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let root = RootRange::new(dir.path());
        let wal_path = dir.path().join("root-range/commit.wal");
        fs::create_dir_all(wal_path.parent().unwrap())
            .await
            .unwrap();
        fs::write(&wal_path, wal).await.unwrap();
        let records = root.wal.read_all().await.unwrap();
        let leader = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let first = serde_json::to_string(&RootRangeLogId::new(leader, 0)).unwrap();
        let last = serde_json::to_string(&RootRangeLogId::new(leader, 1)).unwrap();
        let membership =
            serde_json::to_string(&StoredMembershipOf::<RootRangeTypeConfig>::default()).unwrap();
        let bootstrap = serde_json::to_string(&records[0]).unwrap();
        let table = encode_retained_table(&records[1]);
        let state = format!(
            r#"{{"version":1,"applied_normal_count":2,"committed":{last},"last_applied":{last},"last_membership":{membership},"logs":{{"0":{{"log_id":{first},"payload":{{"Normal":{{"record":{bootstrap}}}}}}},"1":{{"log_id":{last},"payload":{{"Normal":{{"record":{table}}}}}}}}}}}"#
        );
        let state_path = wal_path.with_file_name(RAFT_STORE_FILE);
        fs::write(&state_path, state).await.unwrap();

        #[derive(serde::Deserialize)]
        struct MigratedMetadata {
            version: u16,
            applied_wal_len: u64,
        }
        for _ in 0..2 {
            let root = RootRange::new(dir.path());
            RootRangeRaftStore::open(root.clone(), dir.path())
                .await
                .unwrap();
            let migrated: MigratedMetadata =
                serde_json::from_slice(&fs::read(&state_path).await.unwrap()).unwrap();
            assert_eq!(migrated.version, RAFT_STORE_VERSION);
            assert_eq!(migrated.applied_wal_len, wal.len() as u64);
            assert_eq!(root.replay().await.unwrap(), records);
            assert_eq!(fs::read(&wal_path).await.unwrap(), wal);
        }
    }

    #[tokio::test]
    async fn round5_recovers_large_v1_wal_and_migrates_raft_state() {
        let leader = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let log_id = serde_json::to_string(&RootRangeLogId::new(leader, 1)).unwrap();
        let membership =
            serde_json::to_string(&StoredMembershipOf::<RootRangeTypeConfig>::default()).unwrap();
        let bootstrap = CommitRecord::root_bootstrap(vec![0]);
        let initial = serde_json::to_string(&RootRangeEntry {
            log_id: RootRangeLogId::new(leader, 0),
            payload: EntryPayload::Normal(RootRangeCommand::single(bootstrap.clone())),
        })
        .unwrap();
        for (bytes, crc, single) in [
            (300 * 1024, 0x46b8_41a5u32, true),
            (300 * 1024, 0x46b8_41a5, false),
            (MAX_RAFT_RPC_FRAME_LEN, 0x00a8_d992, true),
        ] {
            let raw = r#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"CreateTable":{"table":"items","columns":[{"name":"id","data_type":"Int64","primary_key":true},{"name":"payload","data_type":"Text","primary_key":false,"default":{"Const":{"Text":"PAYLOAD"}}}]}}]}"#
                .replace("PAYLOAD", &"x".repeat(bytes));
            let command = if single {
                format!(r#"{{"record":{raw}}}"#)
            } else {
                format!(r#"{{"records":[{raw}]}}"#)
            };
            let dir = tempfile::tempdir().unwrap();
            let range = RootRange::new(dir.path());
            let path = dir.path().join("root-range").join(RAFT_STORE_FILE);
            let start = range.wal.append_with_len(&bootstrap).await.unwrap();
            let mut frame = b"ODW1\x01\0\0\0".to_vec();
            frame.extend_from_slice(&(raw.len() as u32).to_le_bytes());
            // Fixture CRC-32 over the version, reserved bytes, length and payload.
            frame.extend_from_slice(&crc.to_le_bytes());
            frame.extend_from_slice(raw.as_bytes());
            let end = start + frame.len() as u64;
            let mut wal_file = fs::OpenOptions::new()
                .append(true)
                .open(dir.path().join("root-range/commit.wal"))
                .await
                .unwrap();
            use tokio::io::AsyncWriteExt;
            wal_file.write_all(&frame).await.unwrap();
            wal_file.sync_all().await.unwrap();
            let state = format!(
                r#"{{"version":1,"applied_normal_count":2,"committed":{log_id},"last_applied":{log_id},"last_membership":{membership},"logs":{{"0":{initial},"1":{{"log_id":{log_id},"payload":{{"Normal":{command}}}}}}}}}"#
            );
            fs::write(&path, state).await.unwrap();

            for _ in 0..2 {
                let range = RootRange::new(dir.path());
                RootRangeRaftStore::open(range, dir.path()).await.unwrap();
                let migrated: serde_json::Value =
                    serde_json::from_slice(&fs::read(&path).await.unwrap()).unwrap();
                assert_eq!(migrated["version"], RAFT_STORE_VERSION);
                assert_eq!(migrated["applied_wal_len"], end);
            }
        }
    }

    #[tokio::test]
    async fn round10_reapplies_oversized_committed_legacy_suffix_after_restart() {
        // Design §3.4 S3: a legacy normal entry carries no `base_records`, so the
        // version that committed it framed one record per v1 WAL frame and never
        // capped the frame at 16 MiB. Crash window: committed by Raft, not applied.
        let temp = tempfile::tempdir().unwrap();
        let range = RootRange::new(temp.path());
        let wal_path = temp.path().join("root-range/commit.wal");
        let state_path = temp.path().join("root-range").join(RAFT_STORE_FILE);
        let bootstrap = CommitRecord::root_bootstrap(vec![0]);
        let bootstrap_len = range.wal.append_with_len(&bootstrap).await.unwrap();
        let oversized = CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::CreateTable {
                table: "big".to_owned(),
                columns: vec![
                    ColumnDefinition::primary_key("id", ColumnType::Int64),
                    ColumnDefinition {
                        default: Some(DefaultExpr::Const(Value::Text(
                            "x".repeat(MAX_WAL_FRAME_LEN + 1024 * 1024),
                        ))),
                        ..ColumnDefinition::new("payload", ColumnType::Text)
                    },
                ],
            }],
        );
        let record = serde_json::to_string(&oversized).unwrap();
        assert!(
            record.len() > MAX_WAL_FRAME_LEN,
            "fixture record must exceed the v2 group cap"
        );
        let leader = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let first = RootRangeLogId::new(leader, 0);
        let last = RootRangeLogId::new(leader, 1);
        let first_id = serde_json::to_string(&first).unwrap();
        let last_id = serde_json::to_string(&last).unwrap();
        let membership =
            serde_json::to_string(&StoredMembershipOf::<RootRangeTypeConfig>::default()).unwrap();
        let bootstrap = serde_json::to_string(&bootstrap).unwrap();
        let state = format!(
            r#"{{"version":2,"applied_normal_count":1,"committed":{last_id},"last_applied":{first_id},"last_membership":{membership},"applied_wal_len":{bootstrap_len},"rejections":{{}},"logs":{{"0":{{"log_id":{first_id},"payload":{{"Normal":{{"record":{bootstrap}}}}}}},"1":{{"log_id":{last_id},"payload":{{"Normal":{{"record":{record}}}}}}}}}}}"#
        );
        fs::write(&state_path, state).await.unwrap();

        let mut store = RootRangeRaftStore::open(range.clone(), temp.path())
            .await
            .expect("recover the applied prefix");
        // R3: after restart, OpenRaft replays the committed suffix through the
        // state machine instead of a second WAL apply on the old version.
        let entry = RootRangeEntry {
            log_id: last,
            payload: EntryPayload::Normal(RootRangeCommand::single(oversized)),
        };
        store
            .apply(futures::stream::iter([Ok((entry, None))]))
            .await
            .expect("replay a committed but unapplied oversized legacy entry");

        let applied: serde_json::Value =
            serde_json::from_slice(&fs::read(&state_path).await.unwrap()).unwrap();
        let applied_wal_len = applied["applied_wal_len"].as_u64().unwrap();
        assert_eq!(applied["applied_normal_count"], 2);
        assert_eq!(applied["last_applied"], serde_json::json!(last));
        assert!(
            applied_wal_len > MAX_WAL_FRAME_LEN as u64,
            "replayed legacy frames keep the v1 encoding, got {applied_wal_len} bytes"
        );
        assert_eq!(
            fs::metadata(&wal_path).await.unwrap().len(),
            applied_wal_len
        );
        // The oversized frame stays inside the verified prefix across a restart.
        RootRangeRaftStore::open(range.clone(), temp.path())
            .await
            .expect("strict verification accepts the replayed v1 frame");
        assert_eq!(range.replay().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn round_2_recovery_rejects_an_oversized_retained_entry_before_mutation() {
        let tmp = tempfile::tempdir().unwrap();
        let root = RootRange::new(tmp.path());
        let path = tmp.path().join("root-range").join(RAFT_STORE_FILE);
        let mut state = RootRangeRaftStoreState::new_empty(root.clone(), path.clone());
        state.persist().await.unwrap();
        let mut json: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).await.unwrap()).unwrap();
        json["logs"]["0"] = serde_json::to_value(RootRangeEntry {
            log_id: RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1), 0),
            payload: EntryPayload::Blank,
        })
        .unwrap();
        json["logs"]["0"]["padding"] =
            serde_json::Value::String("x".repeat(MAX_RAFT_RPC_FRAME_LEN));
        fs::write(&path, serde_json::to_vec(&json).unwrap())
            .await
            .unwrap();
        let before = fs::read(&path).await.unwrap();
        let error = RootRangeRaftStore::open(root, tmp.path())
            .await
            .expect_err("oversized entry");
        assert!(
            error.to_string().contains("exceeds decoding bound"),
            "{error}"
        );
        assert_eq!(fs::read(&path).await.unwrap(), before);
    }

    #[tokio::test]
    async fn recovery_requires_initial_entry_exact_applied_id_and_v2_rejections() {
        let temp = tempfile::tempdir().unwrap();
        let range = RootRange::new(temp.path());
        let first = RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1), 0);
        let last = RootRangeLogId::new(first.leader_id, 1);
        let wrong = RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(2, 1), 1);
        let path = temp.path().join("root-range").join(RAFT_STORE_FILE);
        let mut state = RootRangeRaftStoreState::new_empty(range.clone(), path.clone());
        state.last_applied = Some(last);
        state.logs.insert(
            1,
            RootRangeEntry {
                log_id: last,
                payload: EntryPayload::Blank,
            },
        );
        state.persist().await.unwrap();
        let missing_initial = RootRangeRaftStore::open(range.clone(), temp.path()).await;

        state.logs.insert(
            0,
            RootRangeEntry {
                log_id: first,
                payload: EntryPayload::Blank,
            },
        );
        state.last_applied = Some(wrong);
        state.persist().await.unwrap();
        let wrong_applied = RootRangeRaftStore::open(range.clone(), temp.path()).await;

        state.last_applied = Some(last);
        state.persist().await.unwrap();
        let mut json: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).await.unwrap()).unwrap();
        json.as_object_mut().unwrap().remove("rejections");
        write_json_file_atomic(&path, json).await.unwrap();
        let missing_rejections = RootRangeRaftStore::open(range, temp.path()).await;
        assert!(
            missing_initial.is_err(),
            "accepted incomplete retained history"
        );
        assert!(
            wrong_applied.is_err(),
            "accepted a different full applied ID"
        );
        assert!(
            missing_rejections.is_err(),
            "accepted v2 without its rejection map"
        );
    }

    #[tokio::test]
    async fn raft_store_open_rejects_state_ahead_of_wal() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            temp_dir.path(),
            RootRangeAuthority::Standalone,
            vec![0],
        );
        let log_id = RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1), 1);
        let state_path = temp_dir.path().join("root-range").join(RAFT_STORE_FILE);
        let persisted = PersistedRootRangeRaftStoreState {
            version: RAFT_STORE_VERSION,
            logs: BTreeMap::from([
                (
                    0,
                    RootRangeEntry {
                        log_id: RootRangeLogId::new(log_id.leader_id, 0),
                        payload: EntryPayload::Blank,
                    },
                ),
                (
                    1,
                    RootRangeEntry {
                        log_id,
                        payload: EntryPayload::Normal(RootRangeCommand::single(
                            CommitRecord::root_bootstrap(vec![0]),
                        )),
                    },
                ),
            ]),
            vote: None,
            committed: Some(log_id),
            last_applied: Some(log_id),
            last_membership: StoredMembership::default(),
            current_snapshot: None,
            last_purged_log_id: None,
            applied_normal_count: 1,
            applied_wal_len: Some(0),
            rejections: Some(BTreeMap::new()),
            snapshot_base: None,
            wal_base: None,
            wal_generation: None,
            pending_wal_rotation: None,
            pending_snapshot_install: None,
        };
        write_json_file_atomic(&state_path, persisted)
            .await
            .expect("write raft state");

        let error = RootRangeRaftStore::open(root_range, temp_dir.path())
            .await
            .expect_err("reject raft state ahead of WAL");

        assert!(
            error.to_string().contains("verify WAL prefix"),
            "unexpected error: {error}"
        );
    }

    // The RPC frames keep the 0.9 layouts: the follower answers with a legacy
    // `AppendEntriesResponse` and the leader converts it back with the log ids of the request it
    // sent. Pin that arrow, since 0.10 changed both ends of it.
    #[test]
    fn append_entries_frame_round_trip_keeps_the_0_9_response_meaning() {
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let prev = Some(RootRangeLogId::new(leader_id, 3));
        let last = Some(RootRangeLogId::new(leader_id, 5));

        let success: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::Success.into_append_result(prev, last);
        assert_eq!(Ok(last), success);

        let conflict: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::Conflict.into_append_result(prev, last);
        assert!(
            matches!(conflict, Err(openraft::raft::AppendError::Conflict { log_id, hint: None }) if Some(log_id) == prev),
            "unexpected append result: {conflict:?}"
        );
    }

    // A `RaftError` a peer reports cannot travel inside `RPCError::RemoteError` on 0.10, whose API
    // slot is `Infallible`; the network layer flattens it into a network error that keeps the peer
    // message. Pin that the message survives.
    #[test]
    fn remote_error_flattens_into_a_network_error_that_names_the_peer() {
        let network = TcpRaftNetwork {
            target: 3,
            node: BasicNode::new("127.0.0.1:9"),
            policy: Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::enabled())),
        };
        let peer_error = RaftError::<RootRangeTypeConfig>::Fatal(openraft::error::Fatal::Panicked);

        let flat = network.remote_error("vote", peer_error);
        let message = flat.to_string();

        assert!(
            message.contains("peer 3 at 127.0.0.1:9"),
            "unexpected: {message}"
        );
        assert!(message.contains("failed vote"), "unexpected: {message}");
    }

    // A node upgraded from 0.9 must read the `raft-state.json` it already wrote. Pin the on-disk
    // key set and the nested vote / log-id / membership shapes, which 0.10 keeps byte-identical.
    #[test]
    fn persisted_state_keeps_the_version_2_document_shape() {
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(7, 2);
        let log_id = RootRangeLogId::new(leader_id, 4);
        let persisted = PersistedRootRangeRaftStoreState {
            version: RAFT_STORE_VERSION,
            logs: BTreeMap::from([(
                4,
                RootRangeEntry {
                    log_id,
                    payload: EntryPayload::Blank,
                },
            )]),
            vote: Some(RootRangeVote::new(7, 2)),
            committed: Some(log_id),
            last_applied: Some(log_id),
            last_membership: StoredMembership::default(),
            current_snapshot: None,
            last_purged_log_id: None,
            applied_normal_count: 0,
            applied_wal_len: Some(0),
            rejections: Some(BTreeMap::new()),
            snapshot_base: None,
            wal_base: None,
            wal_generation: None,
            pending_wal_rotation: None,
            pending_snapshot_install: None,
        };

        let value = serde_json::to_value(&persisted).expect("encode raft state");
        let object = value.as_object().expect("raft state is a JSON object");

        let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            vec![
                "applied_normal_count",
                "applied_wal_len",
                "committed",
                "current_snapshot",
                "last_applied",
                "last_membership",
                "last_purged_log_id",
                "logs",
                "rejections",
                "version",
                "vote",
            ],
            keys,
            "raft-state.json document keys changed"
        );

        assert_eq!(2, value["version"], "RAFT_STORE_VERSION must stay 2");
        assert_eq!(0, value["applied_wal_len"]);
        assert!(value["rejections"].is_object());
        assert_eq!(7, value["vote"]["leader_id"]["term"]);
        assert_eq!(2, value["vote"]["leader_id"]["node_id"]);
        assert_eq!(4, value["logs"]["4"]["log_id"]["index"]);
        assert_eq!(7, value["logs"]["4"]["log_id"]["leader_id"]["term"]);
        assert_eq!("Blank", value["logs"]["4"]["payload"]);
        assert!(value["last_membership"]["log_id"].is_null());
        assert!(value["last_membership"]["membership"]["nodes"].is_object());

        let decoded: PersistedRootRangeRaftStoreState =
            serde_json::from_value(value).expect("decode raft state");
        assert_eq!(Some(log_id), decoded.committed);
        assert_eq!(RAFT_STORE_VERSION, decoded.version);
    }

    // HigherVote, PartialSuccess, follower-side From and serde coverage for the 0.9 frame.
    #[test]
    fn append_entries_frame_covers_higher_vote_and_partial_success() {
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let prev = Some(RootRangeLogId::new(leader_id, 3));
        let last = Some(RootRangeLogId::new(leader_id, 5));
        let partial = Some(RootRangeLogId::new(leader_id, 4));
        let higher = RootRangeVote::new(2, 1);

        let partial_res: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::PartialSuccess(partial).into_append_result(prev, last);
        assert_eq!(Ok(partial), partial_res);

        // Partial success with None acknowledges nothing (heartbeat prefix).
        let partial_none: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::PartialSuccess(None).into_append_result(prev, last);
        assert_eq!(Ok(None), partial_none);

        let higher_res: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::HigherVote(higher).into_append_result(prev, last);
        assert!(
            matches!(higher_res, Err(AppendError::HigherVote(v)) if v == higher),
            "unexpected: {higher_res:?}"
        );
    }

    #[test]
    fn append_entries_follower_side_from_append_result_preserves_meaning() {
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let log_id = RootRangeLogId::new(leader_id, 7);
        let vote = RootRangeVote::new(3, 2);

        let success: AppendEntriesResponse<RootRangeTypeConfig> =
            AppendEntriesResponse::from(Ok(Some(log_id)) as AppendResult<RootRangeTypeConfig>);
        assert_eq!(AppendEntriesResponse::Success, success);

        let ok_none: AppendEntriesResponse<RootRangeTypeConfig> =
            AppendEntriesResponse::from(Ok(None) as AppendResult<RootRangeTypeConfig>);
        assert_eq!(AppendEntriesResponse::Success, ok_none);

        let conflict: AppendEntriesResponse<RootRangeTypeConfig> =
            AppendEntriesResponse::from(Err(AppendError::Conflict { log_id, hint: None })
                as AppendResult<RootRangeTypeConfig>);
        assert_eq!(AppendEntriesResponse::Conflict, conflict);

        let higher: AppendEntriesResponse<RootRangeTypeConfig> = AppendEntriesResponse::from(Err(
            AppendError::HigherVote(vote),
        )
            as AppendResult<RootRangeTypeConfig>);
        assert_eq!(AppendEntriesResponse::HigherVote(vote), higher);
    }

    #[test]
    fn append_entries_response_serde_frame_round_trip() {
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let log_id = RootRangeLogId::new(leader_id, 9);
        let vote = RootRangeVote::new(5, 2);

        let cases = [
            AppendEntriesResponse::<RootRangeTypeConfig>::Success,
            AppendEntriesResponse::<RootRangeTypeConfig>::PartialSuccess(Some(log_id)),
            AppendEntriesResponse::<RootRangeTypeConfig>::PartialSuccess(None),
            AppendEntriesResponse::<RootRangeTypeConfig>::Conflict,
            AppendEntriesResponse::<RootRangeTypeConfig>::HigherVote(vote),
        ];
        for case in cases {
            let encoded = serde_json::to_string(&case).expect("encode response");
            let decoded: AppendEntriesResponse<RootRangeTypeConfig> =
                serde_json::from_str(&encoded).expect("decode response");
            assert_eq!(case, decoded, "serde round trip lost variant: {encoded}");
        }
    }

    #[test]
    fn append_entries_prev_none_conversion_edges() {
        // Heartbeat at the start of the log acknowledges nothing.
        let success: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::Success.into_append_result(None, None);
        assert_eq!(Ok(None), success);

        // Heartbeat after log 5 acknowledges log 5.
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let log5 = RootRangeLogId::new(leader_id, 5);
        let hb: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::Success.into_append_result(Some(log5), Some(log5));
        assert_eq!(Ok(Some(log5)), hb);

        // Follower-side conversions of heartbeat results.
        let from_ok: AppendEntriesResponse<RootRangeTypeConfig> =
            AppendEntriesResponse::from(Ok(None) as AppendResult<RootRangeTypeConfig>);
        assert_eq!(AppendEntriesResponse::Success, from_ok);
    }

    // The legacy `into_append_result` unwraps `prev_log_id` on Conflict; the leader must not
    // reach it with prev None. Exercise the call-site guard via a mock peer that replies Conflict.
    #[tokio::test]
    async fn conflict_with_none_prev_maps_to_network_error() {
        // Mock peer that always answers Conflict.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            // Drain the request frame.
            let _ = read_json_frame::<RootRangeRaftRpcRequest>(&mut stream).await;
            let resp = RootRangeRaftRpcResponse::AppendEntries(Ok(AppendEntriesResponse::Conflict));
            let _ = write_json_frame(&mut stream, &resp).await;
        });

        let network = TcpRaftNetwork {
            target: 99,
            node: BasicNode::new(addr.to_string()),
            policy: Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::enabled())),
        };
        let mut client = network.clone();
        let rpc = AppendEntriesRequest {
            vote: RootRangeVote::new_committed(1, 1),
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        };
        let err = client
            .append_entries(rpc, RPCOption::new(std::time::Duration::from_secs(5)))
            .await
            .expect_err("expect network error, not panic");
        assert!(
            matches!(err, RPCError::Network(_)),
            "expected Network variant, got {err:?}"
        );
        assert!(
            err.to_string().contains("peer 99"),
            "network error should name the peer: {err}"
        );
        assert!(
            err.to_string().contains("empty prev_log_id"),
            "network error should explain the conflict: {err}"
        );
    }

    // Stronger remote-error assertions: Network variant and survival of the peer error text.
    #[test]
    fn remote_error_asserts_network_variant_and_peer_text() {
        let network = TcpRaftNetwork {
            target: 7,
            node: BasicNode::new("127.0.0.1:1234"),
            policy: Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::enabled())),
        };
        let peer_error = RaftError::<RootRangeTypeConfig>::Fatal(openraft::error::Fatal::Panicked);
        let flat = network.remote_error("append_entries", peer_error);
        match &flat {
            RPCError::Network(inner) => {
                let msg = inner.to_string();
                assert!(msg.contains("peer 7 at 127.0.0.1:1234"), "{msg}");
                assert!(msg.contains("failed append_entries"), "{msg}");
                // The peer's own error text must survive the flattening.
                assert!(msg.contains("panicked") || msg.contains("Fatal"), "{msg}");
            }
            other => panic!("expected RPCError::Network, got {other:?}"),
        }
    }

    // Golden raft-state.json written by openraft 0.9 itself, not by hand: a temporary test built
    // this state with the 0.9 types on `origin/main` and `serde_json::to_string_pretty` wrote the
    // file, committed verbatim in `src/fixtures/`. A node upgraded to 0.10 must read it unchanged.
    #[test]
    fn persisted_state_decodes_0_9_golden_with_normal_and_membership() {
        let golden = include_str!("fixtures/raft-state-0.9.json");

        let decoded: PersistedRootRangeRaftStoreState =
            serde_json::from_str(golden).expect("decode 0.9 golden");
        assert_eq!(1, decoded.version);
        assert_eq!(2, decoded.logs.len());
        assert!(matches!(
            decoded.logs.get(&5).expect("log 5").payload,
            EntryPayload::Normal(_)
        ));
        assert!(matches!(
            decoded.logs.get(&6).expect("log 6").payload,
            EntryPayload::Membership(_)
        ));
        // Populated membership: configs and leader node_id survive.
        let lm = decoded.last_membership.membership();
        assert_eq!(1, lm.get_joint_config().len());
        assert!(lm.get_joint_config()[0].contains(&1));
        assert!(lm.get_joint_config()[0].contains(&2));
        assert!(lm.get_joint_config()[0].contains(&3));
        let lm_log = decoded.last_membership.log_id();
        assert!(lm_log.is_some());
        let id = (*lm_log).unwrap();
        assert_eq!(2, id.leader_id.term);
        assert_eq!(3, id.leader_id.node_id);
        assert_eq!(6, id.index);
        // Vote term also survives. 0.9 serialized it uncommitted, as dumped.
        let vote = decoded.vote.expect("vote");
        assert_eq!(2, vote.leader_id.term);
        assert_eq!(3, vote.leader_id.node_id);
        assert!(!vote.committed, "the 0.9 dump records an uncommitted vote");
    }

    // Golden v3 document (design §7.1): same log/membership shapes as the
    // 0.9 golden above, plus the durable selection pair and
    // `"wal_generation": 1`. No `wal_base` or `pending_snapshot_install`
    // key exists until those lots write one. Both the plain serde decode
    // and the streaming `RetainedLog::load` path must read it.
    #[test]
    fn persisted_state_decodes_v3_golden_with_selection() {
        let golden = include_str!("raft/fixtures/raft-state-v3.json");
        let decoded: PersistedRootRangeRaftStoreState =
            serde_json::from_str(golden).expect("decode v3 golden");
        assert_eq!(RAFT_STORE_VERSION_V3, decoded.version);
        assert_eq!(1, decoded.applied_normal_count);
        assert_eq!(Some(900), decoded.applied_wal_len);
        assert_eq!(Some(1), decoded.wal_generation);
        assert!(decoded.wal_base.is_none());
        assert!(decoded.pending_snapshot_install.is_none());
        let meta = decoded.current_snapshot.expect("v3 golden selection");
        assert_eq!(6, meta.last_log_id.expect("selection log id").index);
        assert_eq!(
            6,
            meta.last_membership
                .log_id()
                .expect("membership log id")
                .index
        );
        let base = decoded.snapshot_base.expect("v3 golden base");
        assert_eq!(6, base.generation_index);
        assert_eq!(1, base.applied_normal_count);
        assert_eq!(900, base.wal_abs_offset);
        assert_eq!(Some(42), base.tail_tx_id);
        assert_eq!(Some(100), base.tail_ts);
        assert_eq!(None, base.last_split);
        assert_eq!(None, base.last_merge);
        assert_eq!(1, base.next_table_generation);
        assert_eq!(vec![1, 2, 3], base.bootstrap_replica_node_ids);
        assert!(decoded.pending_wal_rotation.is_none());
        assert!(decoded.last_purged_log_id.is_none());

        let file = std::fs::File::open(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/raft/fixtures/raft-state-v3.json"
        ))
        .expect("open v3 golden");
        let loaded = RetainedLog::load(file).expect("load v3 golden through retained log");
        assert_eq!(RAFT_STORE_VERSION_V3, loaded.version);
        assert_eq!(base, loaded.snapshot_base.expect("loaded selection base"));
        assert_eq!(6, loaded.logs.last_id().expect("golden last log id").index);
    }

    fn test_command_with_actor_len(len: usize, tx: u64) -> RootRangeCommand {
        let actor = "x".repeat(len);
        RootRangeCommand {
            records: vec![CommitRecord::new_for_range(
                RangeId(1),
                TransactionId(tx),
                LogicalTimestamp(tx),
                actor,
                vec![],
            )],
            base_records: None,
        }
    }

    fn test_entry_with_actor(log_id: RootRangeLogId, len: usize, tx: u64) -> RootRangeEntry {
        RootRangeEntry {
            log_id,
            payload: EntryPayload::Normal(test_command_with_actor_len(len, tx)),
        }
    }

    // P1: an oversized multi-entry batch is truncated to the longest fitting prefix, so the
    // follower still progresses; a single oversized entry is unreplicable.
    #[tokio::test]
    async fn oversized_batch_truncates_to_fitting_prefix() {
        // Many medium entries that together exceed the frame but individually fit.
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let prev = Some(RootRangeLogId::new(leader_id, 0));
        let vote = RootRangeVote::new_committed(1, 1);
        let n = 300;
        let per_len = 60_000u64;
        let mut entries = Vec::with_capacity(n);
        for i in 1..=n as u64 {
            entries.push(test_entry_with_actor(
                RootRangeLogId::new(leader_id, i),
                per_len as usize,
                i,
            ));
        }
        let full_rpc = AppendEntriesRequest {
            vote,
            prev_log_id: prev,
            entries: entries.clone(),
            leader_commit: prev,
        };
        let full_req = RootRangeRaftRpcRequest::AppendEntries(Box::new(full_rpc.clone()));
        let full_len = encoded_json_len(&full_req).expect("encode");
        assert!(
            full_len > MAX_RAFT_RPC_FRAME_LEN,
            "full batch should exceed frame: {full_len}"
        );
        // Single entry fits.
        let single = RootRangeRaftRpcRequest::AppendEntries(Box::new(AppendEntriesRequest {
            vote,
            prev_log_id: full_rpc.prev_log_id,
            entries: vec![entries[0].clone()],
            leader_commit: full_rpc.leader_commit,
        }));
        let single_len = encoded_json_len(&single).expect("encode");
        assert!(
            single_len <= MAX_RAFT_RPC_FRAME_LEN,
            "single should fit: {single_len}"
        );

        // Mock peer that captures the request the leader actually sends and replies Success.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<Vec<RootRangeEntry>>();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let req: RootRangeRaftRpcRequest =
                read_json_frame(&mut stream).await.expect("read req");
            let sent_entries = match req {
                RootRangeRaftRpcRequest::AppendEntries(boxed) => boxed.entries,
                _ => panic!("wrong rpc"),
            };
            let _ = tx.send(sent_entries);
            let resp = RootRangeRaftRpcResponse::AppendEntries(Ok(AppendEntriesResponse::Success));
            let _ = write_json_frame(&mut stream, &resp).await;
        });

        let network = TcpRaftNetwork {
            target: 5,
            node: BasicNode::new(addr.to_string()),
            policy: Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::enabled())),
        };
        let mut client = network.clone();
        let result = client
            .append_entries(full_rpc, RPCOption::new(std::time::Duration::from_secs(5)))
            .await
            .expect("truncated prefix should be acked, not Unreachable");
        let sent = rx.await.expect("sent entries");
        assert!(
            sent.len() < n,
            "should have truncated: sent {} of {n}",
            sent.len()
        );
        assert!(!sent.is_empty(), "at least one entry should fit");
        // The prefix must be contiguous from the head of the batch, in order: a sender that
        // dropped, reordered or skipped entries would advance the follower past a hole.
        let sent_log_ids: Vec<RootRangeLogId> = sent.iter().map(|entry| entry.log_id).collect();
        let expected_log_ids: Vec<RootRangeLogId> = entries[..sent.len()]
            .iter()
            .map(|entry| entry.log_id)
            .collect();
        assert_eq!(
            sent_log_ids, expected_log_ids,
            "sent entries are not the leading prefix of the batch"
        );
        for (sent_entry, batch_entry) in sent.iter().zip(entries.iter()) {
            assert!(
                format!("{:?}", sent_entry.payload) == format!("{:?}", batch_entry.payload),
                "entry {} carries another payload than the batch entry",
                sent_entry.log_id.index
            );
        }
        // The ack must be the truncated prefix last, not the full last.
        let prefix_last = sent.last().expect("prefix last").log_id;
        assert_eq!(Ok(Some(prefix_last)), result);

        // Truncated frame must fit.
        let truncated_len = |count: usize| {
            let req = RootRangeRaftRpcRequest::AppendEntries(Box::new(AppendEntriesRequest {
                vote,
                prev_log_id: prev,
                entries: entries[..count].to_vec(),
                leader_commit: prev,
            }));
            encoded_json_len(&req).expect("encode prefix")
        };
        let trunc_len = truncated_len(sent.len());
        assert!(
            trunc_len <= MAX_RAFT_RPC_FRAME_LEN,
            "truncated should fit: {trunc_len}"
        );
        // Maximality: one more entry would have fit, so a sender that stopped at any shorter
        // prefix would be under-filling the frame and costing round trips.
        let next_len = truncated_len(sent.len() + 1);
        assert!(
            next_len > MAX_RAFT_RPC_FRAME_LEN,
            "prefix {} of {n} is not maximal: the next entry would still fit ({next_len} <= {MAX_RAFT_RPC_FRAME_LEN})",
            sent.len()
        );
    }

    #[tokio::test]
    async fn single_oversized_entry_is_unreachable() {
        // One entry whose alone encoding exceeds the frame: no prefix fits.
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let vote = RootRangeVote::new_committed(1, 1);
        let big_len = 17 * 1024 * 1024usize;
        let entry = test_entry_with_actor(RootRangeLogId::new(leader_id, 1), big_len, 1);
        let rpc = AppendEntriesRequest {
            vote,
            prev_log_id: None,
            entries: vec![entry.clone()],
            leader_commit: None,
        };
        let req = RootRangeRaftRpcRequest::AppendEntries(Box::new(rpc.clone()));
        let len = encoded_json_len(&req).expect("encode");
        assert!(
            len > MAX_RAFT_RPC_FRAME_LEN,
            "single big should exceed: {len}"
        );

        let network = TcpRaftNetwork {
            target: 7,
            node: BasicNode::new("127.0.0.1:9"),
            policy: Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::enabled())),
        };
        let mut client = network.clone();
        let err = client
            .append_entries(rpc, RPCOption::new(std::time::Duration::from_secs(5)))
            .await
            .expect_err("single oversized should be Unreachable");
        assert!(
            matches!(err, RPCError::Unreachable(_)),
            "expected Unreachable, got {err:?}"
        );
        assert!(
            err.to_string().contains("too large"),
            "error should mention too large: {err}"
        );
    }

    #[tokio::test]
    async fn full_snapshot_returns_unreachable_not_storage_error() {
        let network = TcpRaftNetwork {
            target: 4,
            node: BasicNode::new("127.0.0.1:9"),
            policy: Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::disabled())),
        };
        let mut client = network.clone();
        let vote = RootRangeVote::new_committed(1, 1);
        let dummy = openraft::storage::Snapshot {
            meta: openraft::storage::SnapshotMeta {
                last_log_id: None,
                last_membership: StoredMembership::default(),
            },
            snapshot: SnapshotFile::from_file(
                fs::File::open("/dev/null")
                    .await
                    .expect("open dummy snapshot"),
            ),
        };
        let err = client
            .full_snapshot(
                vote,
                dummy,
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .expect_err("full_snapshot should refuse");
        match &err {
            StreamingError::Unreachable(inner) => {
                assert!(inner.to_string().contains("snapshots are disabled"));
            }
            other => panic!("expected Unreachable, got {other:?}"),
        }
    }

    // The follower answers the 0.9 chunked snapshot RPC through its real peer-RPC listener
    // (`serve_peer_rpc` -> `handle_peer_rpc`), not through a re-implemented handler: the test
    // connects to the port the harness bound and reads the frame it wrote back.
    // The listener is bound here so the port is known before the serve loop starts, then handed
    // to the production serve path unchanged (no close/re-bind window).
    async fn serve_follower_on_free_port(follower: Arc<RootRangeRaftHarness>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind follower");
        let addr = listener.local_addr().expect("follower addr");
        tokio::spawn(async move {
            let _ = follower.serve_peer_rpc_with_listener(listener).await;
        });
        addr
    }

    async fn send_snapshot_rpc(addr: SocketAddr, vote: RootRangeVote) -> RootRangeRaftRpcResponse {
        let meta = openraft_legacy::network_v1::SnapshotMeta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
            snapshot_id: format!("test-{vote}"),
        };
        send_snapshot_request(addr, vote, meta).await
    }

    async fn send_snapshot_request(
        addr: SocketAddr,
        vote: RootRangeVote,
        meta: openraft_legacy::network_v1::SnapshotMeta<RootRangeTypeConfig>,
    ) -> RootRangeRaftRpcResponse {
        let req = RootRangeRaftRpcRequest::InstallSnapshot(Box::new(InstallSnapshotRequest {
            vote,
            meta,
            offset: 0,
            data: b"chunk".to_vec(),
            done: true,
        }));

        let mut stream = TcpStream::connect(addr).await.expect("connect");
        write_json_frame(&mut stream, &req).await.expect("write");
        read_json_frame(&mut stream).await.expect("read resp")
    }

    #[test]
    fn install_snapshot_surfaces_vote_and_backs_off() {
        // The follower's handler answers the chunk and then drops the connection without waiting
        // for the sender, so this case runs on its own runtime: a handler that a regression leaves
        // talking to an absent peer must not hold the whole suite's runtime open. The runtime is
        // torn down here with a bound either way, and the body is driven to completion under its
        // own deadline so a hung handler fails this case instead of stalling it.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build a runtime for the snapshot case");
        runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                let temp_dir = tempfile::tempdir().expect("create temp dir");
                let follower = RootRangeRaftHarness::new_single_node(2, temp_dir.path())
                    .await
                    .expect("create follower");
                let follower = Arc::new(follower);
                follower.raft.runtime_config().elect(false);
                follower.initialize_single_node().await.expect("init");
                let retained_before = follower.store.state.0.lock().await.logs.read(0).unwrap();
                assert!(retained_before.is_some(), "initial membership is retained");
                let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;

                // A higher-term leader's chunked snapshot RPC reaches the real handler: the follower
                // adopts that vote and refuses the chunk with a Fatal the sender backs off on.
                let leader_vote = RootRangeVote::new_committed(9, 1);
                let seen = send_snapshot_rpc(addr, leader_vote).await;

                // On a permitted node, legacy JSON InstallSnapshot still adopts the
                // leader vote and refuses with a Fatal (requiring binary framing,
                // without emitting the pre-lot "disabled in milestone 1" D-3 trigger).
                let refusal = match seen {
                    RootRangeRaftRpcResponse::InstallSnapshot(Err(refusal)) => refusal,
                    other => panic!("expected the follower's refusal, got {other:?}"),
                };
                assert!(
                    matches!(refusal, RaftError::Fatal(_)),
                    "the chunk is refused with a Fatal the sender backs off on: {refusal:?}"
                );
                assert!(
                    refusal.to_string().contains("binary snapshot framing"),
                    "permitted node refuses legacy JSON without the pre-lot string: {refusal:?}"
                );

                // The follower's vote advanced to the leader vote.
                let metrics = follower.raft.metrics().borrow_watched().clone();
                assert_eq!(
                    leader_vote, metrics.vote,
                    "follower should have adopted the leader vote, got {}",
                    metrics.vote
                );
                assert_eq!(
                    retained_before,
                    follower.store.state.0.lock().await.logs.read(0).unwrap()
                );

                // Binary snapshot path: a higher-term leader sending a corrupt/unknown
                // snapshot still advances the follower's vote and backs off with
                // `StreamingError::Unreachable` (never stopping the core).
                let corrupt_path = temp_dir.path().join("corrupt-send.odsn");
                let mut corrupt_bytes = vec![0xAB; 64];
                let trailing_crc = 0x1234_5678_u32;
                corrupt_bytes[60..64].copy_from_slice(&trailing_crc.to_le_bytes());
                std::fs::write(&corrupt_path, &corrupt_bytes).expect("write corrupt file");
                let binary_leader_vote = RootRangeVote::new_committed(12, 1);
                let mut client = TcpRaftNetwork {
                    target: 2,
                    node: BasicNode::new(addr.to_string()),
                    policy: Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::enabled())),
                };
                let corrupt_snapshot = openraft::storage::Snapshot {
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(RootRangeLogId::new(
                            LeaderIdOf::<RootRangeTypeConfig>::new_committed(12, 1),
                            5,
                        )),
                        last_membership: StoredMembership::default(),
                    },
                    snapshot: SnapshotFile::from_file(
                        fs::File::open(&corrupt_path).await.expect("open corrupt"),
                    ),
                };
                let err = client
                    .full_snapshot(
                        binary_leader_vote,
                        corrupt_snapshot,
                        futures::future::pending(),
                        RPCOption::new(std::time::Duration::from_secs(5)),
                    )
                    .await
                    .expect_err("corrupt binary snapshot must be rejected");
                assert!(
                    matches!(err, StreamingError::Unreachable(_)),
                    "sender must back off with Unreachable: {err:?}"
                );
                let metrics = follower.raft.metrics().borrow_watched().clone();
                assert_eq!(
                    binary_leader_vote, metrics.vote,
                    "follower adopted the binary snapshot leader vote"
                );
                assert_eq!(
                    retained_before,
                    follower.store.state.0.lock().await.logs.read(0).unwrap()
                );

                // A stale leader on the binary path receives the follower's higher vote
                // immediately without creating any staging file.
                let stale_vote = RootRangeVote::new_committed(5, 3);
                let stale_snapshot = openraft::storage::Snapshot {
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(RootRangeLogId::new(
                            LeaderIdOf::<RootRangeTypeConfig>::new_committed(5, 3),
                            5,
                        )),
                        last_membership: StoredMembership::default(),
                    },
                    snapshot: SnapshotFile::from_file(
                        fs::File::open(&corrupt_path).await.expect("open corrupt"),
                    ),
                };
                let resp = client
                    .full_snapshot(
                        stale_vote,
                        stale_snapshot,
                        futures::future::pending(),
                        RPCOption::new(std::time::Duration::from_secs(5)),
                    )
                    .await
                    .expect("stale binary leader must receive higher vote");
                assert_eq!(resp.vote, binary_leader_vote);
                let staging = temp_state_path(&snapshot_generation_path(
                    &temp_dir.path().join("root-range"),
                    5,
                ));
                assert!(
                    !staging.exists(),
                    "stale binary leader must not leave a staging file"
                );

                follower.shutdown().await.expect("shutdown");
            })
            .await
            .expect("the snapshot case must finish within its deadline");
        });

        runtime.shutdown_timeout(std::time::Duration::from_secs(5));
    }

    #[tokio::test]
    async fn gated_off_install_snapshot_keeps_pre_lot_json_refusal_and_blocks_binary() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let follower = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_gates(
                2,
                temp_dir.path(),
                BTreeMap::from([(2, BasicNode::new("in-process-root-range-2"))]),
                SnapshotGates::disabled(),
            )
            .await
            .expect("create gated-off follower"),
        );
        follower.raft.runtime_config().elect(false);
        follower.initialize_single_node().await.expect("init");
        let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;

        // Gated-off JSON InstallSnapshot keeps the exact pre-lot refusal verbatim (§9.2).
        let leader_vote = RootRangeVote::new_committed(9, 1);
        let seen = send_snapshot_rpc(addr, leader_vote).await;
        let refusal = match seen {
            RootRangeRaftRpcResponse::InstallSnapshot(Err(refusal)) => refusal,
            other => panic!("expected pre-lot Fatal refusal, got {other:?}"),
        };
        assert!(matches!(refusal, RaftError::Fatal(_)));
        assert!(
            refusal
                .to_string()
                .contains("root range raft snapshots are disabled in milestone 1"),
            "gated-off JSON refusal must stay verbatim: {refusal}"
        );
        assert_eq!(
            follower.raft.metrics().borrow_watched().vote,
            leader_vote,
            "gated-off follower still observes leader vote"
        );

        // Stale leader still receives the higher vote on JSON InstallSnapshot.
        let stale_reply = send_snapshot_rpc(addr, RootRangeVote::new_committed(4, 3)).await;
        match stale_reply {
            RootRangeRaftRpcResponse::InstallSnapshot(Ok(resp)) => {
                assert_eq!(resp.vote, leader_vote);
            }
            other => panic!("expected higher vote reply, got {other:?}"),
        }

        // Gated-off listener does not serve binary `S` snapshot connections.
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream
            .write_all(&[BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION])
            .await
            .expect("write binary prologue");
        let mut buf = [0_u8; 16];
        let read_res =
            tokio::time::timeout(std::time::Duration::from_secs(2), stream.read(&mut buf))
                .await
                .expect("gated-off listener must close promptly");
        match read_res {
            Ok(0) | Err(_) => {}
            Ok(n) => {
                panic!("gated-off listener must not answer binary snapshot prologue, got {n} bytes")
            }
        }

        follower.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn install_snapshot_replies_with_the_higher_vote_to_a_stale_leader() {
        // Same real handler, opposite branch: a deposed lower-term leader must learn the
        // follower's higher vote in the reply, so it cannot read the refusal as a mere
        // unreachable peer and keep leading on a stale term.
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let follower = RootRangeRaftHarness::new_single_node(2, temp_dir.path())
            .await
            .expect("create follower");
        let follower = Arc::new(follower);
        follower.raft.runtime_config().elect(false);
        follower.initialize_single_node().await.expect("init");
        let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;

        // A higher-term snapshot leader first moves the follower's vote up.
        let current_vote = RootRangeVote::new_committed(9, 1);
        let _ = send_snapshot_rpc(addr, current_vote).await;

        // Then a stale leader in a lower term tries the same RPC.
        let stale_vote = RootRangeVote::new_committed(4, 3);
        let response = send_snapshot_rpc(addr, stale_vote).await;

        match response {
            RootRangeRaftRpcResponse::InstallSnapshot(Ok(response)) => {
                assert_eq!(
                    current_vote, response.vote,
                    "stale leader must receive the follower's higher vote"
                );
            }
            other => panic!("expected an Ok reply carrying the higher vote, got {other:?}"),
        }

        // The stale vote did not move the follower backwards.
        let metrics = follower.raft.metrics().borrow_watched().clone();
        assert_eq!(
            current_vote, metrics.vote,
            "follower should keep its higher vote, got {}",
            metrics.vote
        );

        follower.shutdown().await.expect("shutdown");
    }

    fn snapshot_create_record(tx: u64, ts: u64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx),
            LogicalTimestamp(ts),
            vec![Mutation::CreateTable {
                table: "snapshot_events".to_string(),
                columns: vec![ColumnDefinition::primary_key("id", ColumnType::Int64)],
            }],
        )
    }

    fn snapshot_insert_record(tx: u64, ts: u64, id: i64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx),
            LogicalTimestamp(ts),
            vec![Mutation::InsertRow {
                table: "snapshot_events".to_string(),
                key: id.to_string(),
                values: vec![opendb_storage::commit_stream::ColumnValue {
                    column: "id".to_string(),
                    value: Value::Int64(id),
                }],
            }],
        )
    }

    /// Create the `snapshot_large` table with a `payload` Text column for
    /// the byte-watchdog tests that need a single entry above the byte
    /// threshold (design §6.1: one 15 MiB entry crosses a 1 MiB threshold).
    fn snapshot_create_large_table_record(tx: u64, ts: u64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx),
            LogicalTimestamp(ts),
            vec![Mutation::CreateTable {
                table: "snapshot_large".to_string(),
                columns: vec![
                    ColumnDefinition::primary_key("id", ColumnType::Int64),
                    ColumnDefinition::new("payload", ColumnType::Text),
                ],
            }],
        )
    }

    fn snapshot_insert_large_record(tx: u64, ts: u64, id: i64, payload: &str) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx),
            LogicalTimestamp(ts),
            vec![Mutation::InsertRow {
                table: "snapshot_large".to_string(),
                key: id.to_string(),
                values: vec![
                    opendb_storage::commit_stream::ColumnValue {
                        column: "id".to_string(),
                        value: Value::Int64(id),
                    },
                    opendb_storage::commit_stream::ColumnValue {
                        column: "payload".to_string(),
                        value: Value::Text(payload.to_string()),
                    },
                ],
            }],
        )
    }

    async fn start_single_node_snapshot_harness(dir: &Path) -> RootRangeRaftHarness {
        let harness = RootRangeRaftHarness::new_single_node(0, dir)
            .await
            .expect("start single-node snapshot harness");
        harness.set_snapshot_gates(SnapshotGates::enabled());
        harness
            .initialize_single_node()
            .await
            .expect("initialize single-node snapshot harness");
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("single node elects itself");
        harness
    }

    async fn submit_snapshot_record(harness: &RootRangeRaftHarness, record: CommitRecord) {
        let response = harness
            .submit(RootRangeCommand {
                records: vec![record],
                base_records: None,
            })
            .await
            .expect("submit snapshot test record");
        assert_eq!(response, RootRangeResponse::Applied);
    }

    async fn wait_for_snapshot_generation(
        harness: &RootRangeRaftHarness,
        expected: RootRangeLogId,
    ) -> (RootRangeSnapshotMeta, PathBuf) {
        let deadline = Instant::now() + std::time::Duration::from_secs(15);
        loop {
            {
                let state = harness.store.state.0.lock().await;
                if let Some(generation) = state
                    .current_snapshot_index
                    .and_then(|index| state.snapshot_generations.get(&index))
                    && generation.meta.last_log_id == Some(expected)
                {
                    return (generation.meta.clone(), generation.path.clone());
                }
            }
            assert!(
                Instant::now() < deadline,
                "snapshot generation for {expected} was not registered"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    async fn wait_for_snapshot_build_failures(harness: &RootRangeRaftHarness, at_least: u64) {
        let deadline = Instant::now() + std::time::Duration::from_secs(15);
        loop {
            if harness.store.state.0.lock().await.snapshot_build_failures >= at_least {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "snapshot build failure was not recorded"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    fn current_snapshot_metric(harness: &RootRangeRaftHarness) -> Option<RootRangeLogId> {
        harness.raft.metrics().borrow_and_update().snapshot
    }

    /// Wait until openraft itself has taken a completed snapshot
    /// (`RaftMetrics::snapshot`, design section 6.3 case 1 + B6):
    /// proves the forwarder delivered the prebuilt handoff, which a
    /// registered generation alone does not.
    async fn wait_for_snapshot_metric(harness: &RootRangeRaftHarness, expected: RootRangeLogId) {
        harness
            .raft
            .wait(Some(std::time::Duration::from_secs(15)))
            .metrics(
                |metrics| metrics.snapshot == Some(expected),
                "root range snapshot metric",
            )
            .await
            .expect("snapshot metric reaches the applied log id");
    }

    fn decode_snapshot_generation(path: &Path) -> snapshot::DecodedSnapshot {
        snapshot::decode(std::fs::File::open(path).expect("open snapshot generation"))
            .expect("decode snapshot generation")
    }

    fn assert_snapshot_replay_eq(actual: &SemanticReplay, expected: &SemanticReplay) {
        assert_eq!(actual.projection(), expected.projection());
        assert_eq!(
            actual.range_catalog_arc().as_ref(),
            expected.range_catalog_arc().as_ref()
        );
        assert_eq!(
            actual.archive_manifest_arc().as_ref(),
            expected.archive_manifest_arc().as_ref()
        );
        assert_eq!(actual.count, expected.count);
        assert_eq!(actual.tail(), expected.tail());
    }

    fn persisted_snapshot_selection(
        dir: &Path,
    ) -> (Option<RootRangeSnapshotMeta>, Option<RootRangeLogId>) {
        let file = std::fs::File::open(dir.join("root-range").join(RAFT_STORE_FILE))
            .expect("open persisted raft state");
        let persisted = RetainedLog::load(file).expect("decode persisted raft state");
        (persisted.current_snapshot, persisted.last_purged_log_id)
    }

    fn persisted_store_version(dir: &Path) -> u16 {
        let file = std::fs::File::open(dir.join("root-range").join(RAFT_STORE_FILE))
            .expect("open persisted raft state");
        RetainedLog::load(file)
            .expect("decode persisted raft state")
            .version
    }

    fn persisted_snapshot_base(dir: &Path) -> Option<SnapshotBase> {
        let file = std::fs::File::open(dir.join("root-range").join(RAFT_STORE_FILE))
            .expect("open persisted raft state");
        RetainedLog::load(file)
            .expect("decode persisted raft state")
            .snapshot_base
    }

    /// Build and durably select a snapshot on a fresh single-node store,
    /// shut the harness down, and return the on-disk paths plus the
    /// covered log ID: `(state_path, wal_path, generation_path, applied)`.
    async fn selected_snapshot_store(dir: &Path) -> (PathBuf, PathBuf, PathBuf, RootRangeLogId) {
        let harness = start_single_node_snapshot_harness(dir).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied before snapshot");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (_, generation_path) = wait_for_snapshot_generation(&harness, applied).await;
        harness.shutdown().await.expect("shutdown selected store");
        let root = dir.join("root-range");
        (
            root.join(RAFT_STORE_FILE),
            root.join("commit.wal"),
            generation_path,
            applied,
        )
    }

    /// Like `selected_snapshot_store`, but the post-selection
    /// rotation is forced to fail verification (F-9 cell), leaving
    /// the transitional (b1) shape: selected snapshot, full WAL, no
    /// `wal_base`, generation 1. The boundary/divergence tests
    /// exercise R1'(b1) rebuild-agreement checks that only exist in
    /// that shape (design section 8.6); post-rotation (b2) relies
    /// on the snapshot file's own CRCs by design.
    async fn selected_snapshot_store_unrotated(
        dir: &Path,
    ) -> (PathBuf, PathBuf, PathBuf, RootRangeLogId) {
        let harness = start_single_node_snapshot_harness(dir).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied before snapshot");
        harness.set_rotation_test_fail_verify();
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (_, generation_path) = wait_for_snapshot_generation(&harness, applied).await;
        harness
            .shutdown()
            .await
            .expect("shutdown unrotated selected store");
        let root = dir.join("root-range");
        (
            root.join(RAFT_STORE_FILE),
            root.join("commit.wal"),
            generation_path,
            applied,
        )
    }

    /// Append bytes past the verified WAL boundary `W`, the residue a
    /// failed startup must never truncate away (round7 style).
    async fn append_unpublished_suffix(wal_path: &Path) {
        let mut wal = fs::read(wal_path).await.expect("read wal");
        wal.extend_from_slice(b"unpublished suffix");
        fs::write(wal_path, &wal).await.expect("append suffix");
    }

    #[tokio::test]
    async fn single_node_snapshot_build_decodes_to_the_applied_state() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;

        let pinned = harness
            .applied_semantic_snapshot()
            .await
            .expect("pin applied state before snapshot");
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before snapshot");

        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (meta, path) = wait_for_snapshot_generation(&harness, applied).await;
        // The background build also reaches openraft itself (case 1
        // prebuilt handoff via the B6 forwarder) with no second
        // manual trigger.
        wait_for_snapshot_metric(&harness, applied).await;

        assert_eq!(meta.last_log_id, Some(applied));
        assert!(path.exists(), "generation file exists: {}", path.display());
        assert!(
            !temp_state_path(&path).exists(),
            "staging file was renamed into the generation"
        );
        let decoded = decode_snapshot_generation(&path);
        assert_eq!(decoded.header.last_log_id, applied);
        assert_eq!(
            decoded.header.applied_normal_count,
            pinned.replay().count as u64
        );
        assert_snapshot_replay_eq(&decoded.replay, pinned.replay());

        // `get_current_snapshot` lends the same generation at offset 0.
        let mut fetched = harness
            .raft
            .get_snapshot()
            .await
            .expect("get current snapshot")
            .expect("in-process generation is current");
        assert_eq!(fetched.meta, meta);
        let mut bytes = Vec::new();
        fetched
            .snapshot
            .read_to_end(&mut bytes)
            .await
            .expect("read lent snapshot generation");
        assert_eq!(bytes, std::fs::read(&path).expect("read generation file"));
        // The wrapper forwards seeks too (design section 5.3).
        use tokio::io::AsyncSeekExt as _;
        fetched
            .snapshot
            .seek(std::io::SeekFrom::Start(0))
            .await
            .expect("seek lent snapshot generation to the start");
        let mut head = [0u8; 4];
        fetched
            .snapshot
            .read_exact(&mut head)
            .await
            .expect("re-read lent snapshot generation head");
        assert_eq!(&head, b"ODS1");

        // B5 made the selection durable: the persisted record names this
        // generation and the document is v3; the purge marker stays null
        // (still no purge in lot 09c).
        let (persisted_snapshot, purged) = persisted_snapshot_selection(dir.path());
        assert_eq!(persisted_snapshot, Some(meta));
        assert_eq!(purged, None);
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION_V3);

        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn apply_continues_during_snapshot_build_and_snapshot_pins_prefix() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;

        let pinned_before = harness
            .applied_semantic_snapshot()
            .await
            .expect("pin applied state before concurrent submit");
        let applied_before = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before concurrent submit");

        // Park the builder on the build gate: the pin is already taken,
        // the encode has not started, and apply must keep flowing.
        let build_guard = harness.pause_snapshot_build().await;
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        harness
            .wait_snapshot_build_parked(std::time::Duration::from_secs(10))
            .await
            .expect("builder parks on the build gate");

        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            harness.submit(RootRangeCommand {
                records: vec![snapshot_insert_record(16, 20, 2)],
                base_records: None,
            }),
        )
        .await
        .expect("apply completes while the build is parked")
        .expect("submit during build");
        assert_eq!(response, RootRangeResponse::Applied);
        let applied_during = harness
            .published_prefix()
            .last_applied
            .expect("applied log id during build");
        assert!(
            applied_during.index > applied_before.index,
            "apply advanced past the pinned prefix during the build"
        );

        drop(build_guard);
        let (_, path) = wait_for_snapshot_generation(&harness, applied_before).await;
        let decoded = decode_snapshot_generation(&path);
        assert_eq!(
            decoded.header.last_log_id, applied_before,
            "snapshot describes the pinned prefix, not the concurrent apply"
        );
        assert_eq!(decoded.header.row_count, 1);
        assert_snapshot_replay_eq(&decoded.replay, pinned_before.replay());
        wait_for_snapshot_metric(&harness, applied_before).await;

        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn restart_with_selected_snapshot_recovers_pre_restart_state() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let bootstrap = CommitRecord::root_bootstrap(vec![0]);
        let create = snapshot_create_record(14, 18);
        let insert = snapshot_insert_record(15, 19, 1);
        let expected_replay = [bootstrap.clone(), create.clone(), insert.clone()];

        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, bootstrap).await;
        submit_snapshot_record(&harness, create).await;
        submit_snapshot_record(&harness, insert).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before snapshot");
        let pinned_before = harness
            .applied_semantic_snapshot()
            .await
            .expect("pin applied state before snapshot");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (meta, path) = wait_for_snapshot_generation(&harness, applied).await;
        assert!(path.exists(), "generation file exists before restart");
        harness.shutdown().await.expect("shutdown before restart");

        // Interrupted-build residue and a stale unselected generation next
        // to the selected one; R3' reclaims both after validation. A stray
        // mis-shaped snapshot name is never parsed as a generation and
        // must survive untouched.
        let staging = temp_state_path(&path);
        std::fs::write(&staging, b"orphan").expect("plant staging orphan");
        let stale = snapshot_generation_path(&dir.path().join("root-range"), applied.index + 100);
        std::fs::write(&stale, b"stale").expect("plant unselected generation");
        let stray = dir.path().join("root-range").join("snapshot-+5.odsn");
        std::fs::write(&stray, b"stray").expect("plant mis-shaped snapshot name");

        let reopened = start_single_node_snapshot_harness(dir.path()).await;
        assert!(!staging.exists(), "staging orphan reclaimed on open");
        assert!(!stale.exists(), "unselected generation reclaimed on open");
        assert!(stray.exists(), "mis-shaped snapshot name is left alone");
        assert!(path.exists(), "selected generation survives restart");
        {
            let state = reopened.store.state.0.lock().await;
            assert_eq!(state.current_snapshot_index, Some(applied.index));
            assert_eq!(state.current_snapshot, Some(meta.clone()));
            assert!(state.snapshot_base.is_some());
        }
        let (persisted_snapshot, purged) = persisted_snapshot_selection(dir.path());
        assert_eq!(persisted_snapshot, Some(meta.clone()));
        assert_eq!(purged, None);

        // The restored registry lends the selected generation unchanged.
        let fetched = reopened
            .raft
            .get_snapshot()
            .await
            .expect("get current snapshot after restart")
            .expect("registry restored from selection");
        assert_eq!(fetched.meta, meta);

        // R1'/R2' recovery (selected snapshot, still-full WAL) equals the
        // pre-restart state, asserted on the recovered applied snapshot
        // itself rather than on a WAL replay.
        let recovered = reopened
            .applied_semantic_snapshot()
            .await
            .expect("recovered applied snapshot");
        assert_snapshot_replay_eq(recovered.replay(), pinned_before.replay());
        // The post-selection rotation (lot 09d) already replaced the
        // WAL with the suffix after `L_s` — empty here, the snapshot
        // sits at the tail — so a standalone replay of the file can
        // only return that suffix, never the full history.
        assert_eq!(
            RootRange::new(dir.path())
                .replay()
                .await
                .expect("replay after restart"),
            expected_replay[3..]
        );
        submit_snapshot_record(&reopened, snapshot_insert_record(16, 20, 2)).await;

        reopened.shutdown().await.expect("shutdown after restart");
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn build_failure_unwritable_directory_leaves_apply_green() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        let applied_before = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before failing build");

        let snapshot_dir = dir.path().join("root-range");
        let original = std::fs::metadata(&snapshot_dir)
            .expect("snapshot dir metadata")
            .permissions();
        std::fs::set_permissions(&snapshot_dir, std::fs::Permissions::from_mode(0o555))
            .expect("make snapshot dir unwritable");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build into unwritable dir");
        wait_for_snapshot_build_failures(&harness, 1).await;
        std::fs::set_permissions(&snapshot_dir, original).expect("restore snapshot dir");

        // F-1 / section 12 rework item 3: without the r1 probe, the
        // unwritable directory now fails the background B2 staging
        // create. The failure is counted, openraft hears nothing
        // (no snapshot metric, no core Fatal — openraft would turn a
        // builder io error into one), nothing is registered, no
        // staging is left behind, and apply stays green.
        assert_eq!(current_snapshot_metric(&harness), None);
        {
            let state = harness.store.state.0.lock().await;
            assert!(state.current_snapshot_index.is_none());
            assert!(state.snapshot_generations.is_empty());
        }
        assert!(!snapshot_generation_path(&snapshot_dir, applied_before.index).exists());
        assert!(
            !temp_state_path(&snapshot_generation_path(
                &snapshot_dir,
                applied_before.index
            ))
            .exists()
        );
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;

        // The next trigger retries from the then-current applied state.
        let applied_after = harness
            .published_prefix()
            .last_applied
            .expect("applied log id after retry submit");
        harness
            .trigger_snapshot()
            .await
            .expect("retry snapshot build");
        let (_, path) = wait_for_snapshot_generation(&harness, applied_after).await;
        wait_for_snapshot_metric(&harness, applied_after).await;
        let decoded = decode_snapshot_generation(&path);
        assert_eq!(decoded.header.last_log_id, applied_after);
        assert_eq!(decoded.header.row_count, 1);

        harness.shutdown().await.expect("shutdown");
    }
    /// Design section 12 failure test (a) + Rule S-8/F-1: a failure
    /// injected *after* staging creation (the staged-size cap fires
    /// mid-encode, the way `ENOSPC` would) never reaches openraft —
    /// apply stays green, the failure is counted, no snapshot metric
    /// appears, and the next trigger succeeds.
    #[tokio::test]
    async fn mid_encode_cap_failure_leaves_apply_green_and_next_trigger_succeeds() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        let applied_before = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before capped build");

        harness.set_snapshot_build_max_bytes(128);
        harness
            .trigger_snapshot()
            .await
            .expect("trigger capped snapshot build");
        wait_for_snapshot_build_failures(&harness, 1).await;
        harness.set_snapshot_build_max_bytes(0);

        // Openraft heard nothing: no metric, no core Fatal (a dead
        // core would fail the next submit), nothing registered, and
        // the staging file was deleted by the failure path.
        assert_eq!(current_snapshot_metric(&harness), None);
        {
            let state = harness.store.state.0.lock().await;
            assert!(state.current_snapshot_index.is_none());
            assert!(state.snapshot_generations.is_empty());
            assert!(state.snapshot_last_error.is_some());
        }
        let snapshot_dir = dir.path().join("root-range");
        assert!(!snapshot_generation_path(&snapshot_dir, applied_before.index).exists());
        assert!(
            !temp_state_path(&snapshot_generation_path(
                &snapshot_dir,
                applied_before.index
            ))
            .exists(),
            "failed build deletes its staging file"
        );

        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied_after = harness
            .published_prefix()
            .last_applied
            .expect("applied log id after failing build");

        harness
            .trigger_snapshot()
            .await
            .expect("retry snapshot build after cap failure");
        let (_, path) = wait_for_snapshot_generation(&harness, applied_after).await;
        wait_for_snapshot_metric(&harness, applied_after).await;
        let decoded = decode_snapshot_generation(&path);
        assert_eq!(decoded.header.last_log_id, applied_after);
        assert_eq!(decoded.header.row_count, 1);

        harness.shutdown().await.expect("shutdown");
    }

    /// Design section 12 failure test (b) + section 5.3: a generation
    /// lent through `get_current_snapshot()` is never unlinked while
    /// its loan is held, even after a newer build retires it; once
    /// the handle drops, the next selection sweep unlinks it.
    #[tokio::test]
    async fn held_snapshot_loan_keeps_retired_generation_until_next_sweep() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied1 = harness
            .published_prefix()
            .last_applied
            .expect("applied log id for first generation");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger first snapshot build");
        let (meta1, path1) = wait_for_snapshot_generation(&harness, applied1).await;
        wait_for_snapshot_metric(&harness, applied1).await;

        let mut held = harness
            .raft
            .get_snapshot()
            .await
            .expect("get held snapshot")
            .expect("first generation is current");
        assert_eq!(held.meta, meta1);
        let mut held_bytes = Vec::new();
        held.snapshot
            .read_to_end(&mut held_bytes)
            .await
            .expect("read held snapshot");
        assert!(!held_bytes.is_empty());
        {
            let state = harness.store.state.0.lock().await;
            let generation = state
                .snapshot_generations
                .get(&applied1.index)
                .expect("first generation registered");
            assert!(generation.loan_count() >= 1, "held handle counts as a loan");
        }

        submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
        let applied2 = harness
            .published_prefix()
            .last_applied
            .expect("applied log id for second generation");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger second snapshot build");
        let (_, path2) = wait_for_snapshot_generation(&harness, applied2).await;
        wait_for_snapshot_metric(&harness, applied2).await;
        assert!(
            path1.exists(),
            "retired generation file stays while its loan is held"
        );
        {
            let state = harness.store.state.0.lock().await;
            assert!(
                state.snapshot_generations.contains_key(&applied1.index),
                "retired generation stays registered while lent"
            );
        }

        drop(held);
        {
            let state = harness.store.state.0.lock().await;
            let generation = state
                .snapshot_generations
                .get(&applied1.index)
                .expect("retired generation still registered before the sweep");
            assert_eq!(generation.loan_count(), 0, "drop releases the loan");
        }

        submit_snapshot_record(&harness, snapshot_insert_record(17, 21, 3)).await;
        let applied3 = harness
            .published_prefix()
            .last_applied
            .expect("applied log id for third generation");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger third snapshot build");
        wait_for_snapshot_generation(&harness, applied3).await;
        wait_for_snapshot_metric(&harness, applied3).await;
        // The metric can advance (case 1 takes the completed slot
        // inside B5) just before the background task finishes the
        // B6 retire unlink; poll briefly for the sweep to land.
        let sweep_deadline = Instant::now() + std::time::Duration::from_secs(5);
        while (path1.exists() || path2.exists()) && Instant::now() < sweep_deadline {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            !path1.exists(),
            "drained retired generation is unlinked at the next selection sweep"
        );
        assert!(
            !path2.exists(),
            "unheld retired generation is unlinked at the same sweep"
        );

        harness.shutdown().await.expect("shutdown");
    }

    /// Design section 12 failure test (c) + rework item 3: builds
    /// racing `get_current_snapshot()` in a loop never yield `ENOENT`
    /// — every lend opens under the store mutex with its loan held —
    /// and the final lend never fails.
    #[tokio::test]
    async fn builds_racing_get_current_snapshot_never_lose_the_lend() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let first_applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id for racing builds");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger first snapshot build");
        wait_for_snapshot_generation(&harness, first_applied).await;
        wait_for_snapshot_metric(&harness, first_applied).await;

        for i in 0..16u64 {
            submit_snapshot_record(
                &harness,
                snapshot_insert_record(20 + i, 200 + i, (i as i64) + 2),
            )
            .await;
            let applied = harness
                .published_prefix()
                .last_applied
                .expect("applied log id in racing build loop");
            harness
                .trigger_snapshot()
                .await
                .expect("trigger racing snapshot build");

            // Lent while the background build may be registering and
            // sweeping the previous generation: must always succeed
            // and verify, never `ENOENT`.
            let mut fetched = harness
                .raft
                .get_snapshot()
                .await
                .expect("racing get_snapshot must not fail")
                .expect("a generation is always lent");
            let covered = fetched
                .meta
                .last_log_id
                .expect("lent meta carries its last log id");
            assert!(
                covered.index >= first_applied.index && covered.index <= applied.index,
                "lent generation {covered} is within the built range"
            );
            let mut bytes = Vec::new();
            fetched
                .snapshot
                .read_to_end(&mut bytes)
                .await
                .expect("racing lent snapshot is readable");
            snapshot::verify(std::io::Cursor::new(bytes)).expect("racing lent snapshot verifies");

            wait_for_snapshot_metric(&harness, applied).await;
        }

        harness.shutdown().await.expect("shutdown");
    }

    /// Design section 12 failure test (d), first half: a second
    /// trigger while a build runs defers (case 2, `None`), and the
    /// completion still reaches openraft through the looping
    /// forwarder with no further manual trigger.
    #[tokio::test]
    async fn double_trigger_while_building_reaches_openraft_via_forwarder() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before double trigger");

        let build_guard = harness.pause_snapshot_build().await;
        harness
            .trigger_snapshot()
            .await
            .expect("first trigger spawns the background build");
        harness
            .wait_snapshot_build_parked(std::time::Duration::from_secs(10))
            .await
            .expect("background build parks on the test gate");
        harness
            .trigger_snapshot()
            .await
            .expect("second trigger while building queues and defers");

        drop(build_guard);
        wait_for_snapshot_metric(&harness, applied).await;

        harness.shutdown().await.expect("shutdown");
    }

    /// Design section 12 failure test (d), fast-build race: 50
    /// immediate trigger/complete cycles under
    /// `SnapshotPolicy::Never` — where a swallowed trigger can never
    /// re-arm — all reach `RaftMetrics::snapshot` through the
    /// predicate-looping forwarder, each from its single manual
    /// trigger.
    #[tokio::test]
    async fn fast_trigger_cycles_all_reach_snapshot_metric() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;

        for i in 0..50u64 {
            submit_snapshot_record(
                &harness,
                snapshot_insert_record(100 + i, 2000 + i, (i as i64) + 1),
            )
            .await;
            let applied = harness
                .published_prefix()
                .last_applied
                .expect("applied log id in fast cycle loop");
            harness
                .trigger_snapshot()
                .await
                .expect("trigger fast cycle build");
            wait_for_snapshot_metric(&harness, applied).await;
        }

        harness.shutdown().await.expect("shutdown");
    }

    /// Design section 12 failure test (d), last half: shutdown with
    /// a populated-but-undrained completed slot terminates the
    /// forwarder (signalled and joined) without hanging.
    #[tokio::test]
    async fn shutdown_with_undrained_completed_slot_terminates_forwarder() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before undrained shutdown");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (meta, _) = wait_for_snapshot_generation(&harness, applied).await;
        wait_for_snapshot_metric(&harness, applied).await;

        // A completed slot openraft has not taken: the forwarder is
        // looping on it, and shutdown must still terminate promptly.
        {
            let mut state = harness.store.state.0.lock().await;
            state.completed_snapshot = Some(CompletedSnapshot {
                meta,
                generation_index: applied.index,
            });
        }
        tokio::time::timeout(std::time::Duration::from_secs(10), harness.shutdown())
            .await
            .expect("shutdown with undrained slot does not hang")
            .expect("shutdown");
        assert!(
            harness
                .snapshot_forwarder_handle
                .lock()
                .expect("forwarder handle lock")
                .is_none(),
            "forwarder handle was taken and joined by shutdown"
        );
    }

    /// Section 5.3 / rework item 3 hygiene: a lend whose open fails
    /// (the generation file vanished outside the protocol — a genuine
    /// storage failure, not a lifecycle race) rolls its loan
    /// increment back instead of leaking the count.
    #[tokio::test]
    async fn lend_failure_rolls_back_the_loan_count() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before lend failure");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (_, path) = wait_for_snapshot_generation(&harness, applied).await;

        std::fs::remove_file(&path).expect("remove generation file outside the protocol");
        let mut state_machine = harness.store.clone();
        let error = state_machine
            .get_current_snapshot()
            .await
            .expect_err("lend of a missing generation must fail");
        assert!(
            error.to_string().contains("open snapshot generation"),
            "lend error names the failed open: {error}"
        );
        {
            let state = harness.store.state.0.lock().await;
            let generation = state
                .snapshot_generations
                .get(&applied.index)
                .expect("generation still registered");
            assert_eq!(
                generation.loan_count(),
                0,
                "failed lend rolls its loan back"
            );
        }

        harness.shutdown().await.expect("shutdown");
    }

    fn snapshot_create_record_for(tx: u64, ts: u64, table: &str) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx),
            LogicalTimestamp(ts),
            vec![Mutation::CreateTable {
                table: table.to_string(),
                columns: vec![ColumnDefinition::primary_key("id", ColumnType::Int64)],
            }],
        )
    }

    fn snapshot_insert_record_for(tx: u64, ts: u64, table: &str, id: i64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx),
            LogicalTimestamp(ts),
            vec![Mutation::InsertRow {
                table: table.to_string(),
                key: id.to_string(),
                values: vec![opendb_storage::commit_stream::ColumnValue {
                    column: "id".to_string(),
                    value: Value::Int64(id),
                }],
            }],
        )
    }

    async fn submit_snapshot_command(
        harness: &RootRangeRaftHarness,
        record: CommitRecord,
        base_records: Option<u64>,
    ) -> RootRangeResponse {
        harness
            .submit(RootRangeCommand {
                records: vec![record],
                base_records,
            })
            .await
            .expect("submit snapshot command")
    }

    /// Submit a command with a wrong `base_records`: a committed no-op
    /// rejection whose log ID and reason the caller can later look for
    /// in the persisted rejection map.
    async fn submit_snapshot_rejected(
        harness: &RootRangeRaftHarness,
        record: CommitRecord,
    ) -> (RootRangeLogId, String) {
        let response = submit_snapshot_command(harness, record, Some(99)).await;
        let reason = match response {
            RootRangeResponse::Rejected(reason) => reason,
            other => panic!("expected rejection, got {other:?}"),
        };
        assert!(
            reason.contains("base_records"),
            "unexpected rejection: {reason}"
        );
        let rejected = harness
            .published_prefix()
            .last_applied
            .expect("rejected entry applied as no-op");
        (rejected, reason)
    }

    async fn read_state_document(state_path: &Path) -> serde_json::Value {
        serde_json::from_slice(&fs::read(state_path).await.expect("read state document"))
            .expect("parse state document")
    }

    async fn write_state_document(state_path: &Path, document: &serde_json::Value) {
        fs::write(
            state_path,
            serde_json::to_vec(document).expect("encode state document"),
        )
        .await
        .expect("write state document");
    }

    /// Open the store expecting failure and assert nothing on disk moved:
    /// WAL and state byte-identical, generation file not reclaimed
    /// (the `round7_*` fail-before-mutation posture).
    async fn assert_open_fails_before_mutation(
        dir: &Path,
        state_path: &Path,
        wal_path: &Path,
        generation_path: &Path,
        needle: &str,
    ) {
        let wal_before = fs::read(wal_path).await.expect("read wal before open");
        let state_before = fs::read(state_path).await.expect("read state before open");
        let error = RootRangeRaftStore::open(RootRange::new(dir), dir)
            .await
            .expect_err("startup must fail");
        assert!(
            error.to_string().contains(needle),
            "expected {needle:?} in startup error: {error}"
        );
        assert_eq!(
            fs::read(wal_path).await.expect("read wal after open"),
            wal_before,
            "WAL mutated by failed startup"
        );
        assert_eq!(
            fs::read(state_path).await.expect("read state after open"),
            state_before,
            "state mutated by failed startup"
        );
        assert!(
            generation_path.exists(),
            "generation reclaimed after failed validation"
        );
    }

    /// Build a snapshot in a second store from the given records and
    /// return its generation file, for crafting a divergent snapshot
    /// over another store's selection.
    async fn divergent_snapshot_generation(dir: &Path, records: Vec<CommitRecord>) -> PathBuf {
        let harness = start_single_node_snapshot_harness(dir).await;
        for record in records {
            submit_snapshot_record(&harness, record).await;
        }
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("divergent store applied");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger divergent snapshot");
        let (_, path) = wait_for_snapshot_generation(&harness, applied).await;
        harness.shutdown().await.expect("shutdown divergent store");
        path
    }

    /// Replace the selected generation with a divergent one covering the
    /// same `L_s`, syncing the persisted `snapshot_base` to the new
    /// header (`wal_abs_offset` stays the original store's boundary).
    async fn install_divergent_generation(
        state_path: &Path,
        generation_path: &Path,
        divergent_path: &Path,
        expected_ls: RootRangeLogId,
    ) {
        let header = snapshot::verify(
            std::fs::File::open(divergent_path).expect("open divergent generation"),
        )
        .expect("verify divergent generation");
        assert_eq!(
            header.last_log_id, expected_ls,
            "divergent snapshot must cover the same L_s"
        );
        let membership = serde_json::to_value(&header.last_membership).expect("encode membership");
        let bootstrap =
            serde_json::to_value(&header.bootstrap_replica_node_ids).expect("encode bootstrap ids");
        fs::write(
            generation_path,
            fs::read(divergent_path)
                .await
                .expect("read divergent generation"),
        )
        .await
        .expect("install divergent generation");
        let mut document = read_state_document(state_path).await;
        {
            let base = &mut document["snapshot_base"];
            base["applied_normal_count"] = serde_json::json!(header.applied_normal_count);
            base["tail_tx_id"] =
                serde_json::to_value(header.tail_tx_id).expect("encode tail tx id");
            base["tail_ts"] = serde_json::to_value(header.tail_ts).expect("encode tail ts");
            base["last_split"] =
                serde_json::to_value(header.last_split).expect("encode last split");
            base["last_merge"] =
                serde_json::to_value(header.last_merge).expect("encode last merge");
            base["next_table_generation"] = serde_json::json!(header.next_table_generation);
            base["bootstrap_replica_node_ids"] = bootstrap;
        }
        document["current_snapshot"]["last_membership"] = membership;
        write_state_document(state_path, &document).await;
    }

    #[tokio::test]
    async fn crash_between_b4_and_b5_recovers_old_state_and_reclaims_orphan() {
        // Generation durable (B4) but selection never persisted (crash
        // before B5): startup keeps the pre-snapshot v2 state, recovers
        // from the full WAL, and reclaims the unselected generation (R3').
        let dir = tempfile::tempdir().expect("create temp dir");
        let bootstrap = CommitRecord::root_bootstrap(vec![0]);
        let create = snapshot_create_record(14, 18);
        let insert = snapshot_insert_record(15, 19, 1);
        let expected_replay = [bootstrap.clone(), create.clone(), insert.clone()];

        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, bootstrap).await;
        submit_snapshot_record(&harness, create).await;
        submit_snapshot_record(&harness, insert).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before snapshot");
        // A real crash between B4 and B5 precedes any rotation
        // (rotation runs after the B5 selection, lot 09d): force
        // the post-selection rotation to fail so the WAL and the
        // document keep their pre-selection shape for the rewind.
        harness.set_rotation_test_fail_verify();
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (_, path) = wait_for_snapshot_generation(&harness, applied).await;
        harness.shutdown().await.expect("shutdown before rewind");

        // Rewind the document to its pre-B5 shape: v2, no selection.
        let state_path = dir.path().join("root-range").join(RAFT_STORE_FILE);
        let mut document = read_state_document(&state_path).await;
        document["version"] = serde_json::json!(RAFT_STORE_VERSION);
        document["current_snapshot"] = serde_json::Value::Null;
        let object = document.as_object_mut().expect("state object");
        object.remove("snapshot_base");
        object.remove("wal_generation");
        write_state_document(&state_path, &document).await;

        let store = RootRangeRaftStore::open(RootRange::new(dir.path()), dir.path())
            .await
            .expect("recover pre-selection state");
        assert!(
            !path.exists(),
            "unselected generation reclaimed after validation"
        );
        {
            let state = store.state.0.lock().await;
            assert!(state.current_snapshot.is_none());
            assert!(state.snapshot_base.is_none());
            assert_eq!(state.current_snapshot_index, None);
        }
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION);
        assert_eq!(
            RootRange::new(dir.path())
                .replay()
                .await
                .expect("replay after B4/B5 crash"),
            expected_replay
        );
    }

    #[tokio::test]
    async fn lazy_v3_store_stays_v2_until_first_selection() {
        // Design §9.2: documents stay v2 until the first snapshot
        // selection, so a binary rollback during phase 1 still works.
        // No v3-only key (snapshot_base, wal_base, wal_generation, either
        // intent) may appear in a v2 document.
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;

        // Normal persists (append, apply) never flip the document.
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION);
        assert_eq!(persisted_snapshot_base(dir.path()), None);
        let state_path = dir.path().join("root-range").join(RAFT_STORE_FILE);
        let document = read_state_document(&state_path).await;
        assert!(document["current_snapshot"].is_null());
        let object = document.as_object().expect("state object");
        for key in [
            "snapshot_base",
            "wal_base",
            "wal_generation",
            "pending_wal_rotation",
            "pending_snapshot_install",
        ] {
            assert!(object.get(key).is_none(), "v2 document carries {key}");
        }

        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied before snapshot");
        let wal_len = harness.published_prefix().wal_len;
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        wait_for_snapshot_generation(&harness, applied).await;

        // B5 is the first v3 write; the post-selection rotation
        // attempt (lot 09d) then adopts the base and bumps the
        // generation to 2 in its closing persist.
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION_V3);
        let base = persisted_snapshot_base(dir.path()).expect("selection base after B5");
        assert_eq!(base.generation_index, applied.index);
        assert_eq!(base.applied_normal_count, 3);
        assert_eq!(base.wal_abs_offset, wal_len);
        assert_eq!(base.tail_tx_id, Some(15));
        assert_eq!(base.tail_ts, Some(19));
        let document = read_state_document(&state_path).await;
        assert_eq!(document["wal_generation"], serde_json::json!(2));
        let wal_base = document["wal_base"].clone();
        assert_eq!(wal_base["applied_normal_count"], serde_json::json!(3));
        assert_eq!(wal_base["wal_abs_offset"], serde_json::json!(wal_len));
        assert_eq!(
            wal_base["log_id"], document["current_snapshot"]["last_log_id"],
            "rotation adopted exactly the selected snapshot base"
        );
        let object = document.as_object().expect("state object");
        assert!(
            object.get("pending_snapshot_install").is_none(),
            "no install in lot 09c"
        );

        // Later normal persists keep writing v3.
        submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION_V3);

        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn v3_missing_snapshot_base_fails_before_mutation() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let (state_path, wal_path, generation_path, _applied) =
            selected_snapshot_store(dir.path()).await;
        let mut document = read_state_document(&state_path).await;
        document
            .as_object_mut()
            .expect("state object")
            .remove("snapshot_base");
        write_state_document(&state_path, &document).await;
        append_unpublished_suffix(&wal_path).await;

        assert_open_fails_before_mutation(
            dir.path(),
            &state_path,
            &wal_path,
            &generation_path,
            "snapshot_base",
        )
        .await;
    }

    #[tokio::test]
    async fn snapshot_header_selection_mismatch_fails_before_mutation() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let (state_path, wal_path, generation_path, _applied) =
            selected_snapshot_store(dir.path()).await;
        let mut document = read_state_document(&state_path).await;
        document["snapshot_base"]["applied_normal_count"] = serde_json::json!(99);
        write_state_document(&state_path, &document).await;
        append_unpublished_suffix(&wal_path).await;

        assert_open_fails_before_mutation(
            dir.path(),
            &state_path,
            &wal_path,
            &generation_path,
            "applied_normal_count",
        )
        .await;
    }

    #[tokio::test]
    async fn selected_snapshot_generation_missing_fails_before_mutation() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let (state_path, wal_path, generation_path, _applied) =
            selected_snapshot_store(dir.path()).await;
        fs::remove_file(&generation_path)
            .await
            .expect("remove selected generation");
        append_unpublished_suffix(&wal_path).await;

        // The generation is gone by construction, so the helper's
        // still-exists assertion does not apply here; compare the two
        // files that must stay byte-identical inline.
        let wal_before = fs::read(&wal_path).await.expect("read wal before open");
        let state_before = fs::read(&state_path).await.expect("read state before open");
        let error = RootRangeRaftStore::open(RootRange::new(dir.path()), dir.path())
            .await
            .expect_err("missing selected generation must fail");
        assert!(
            error
                .to_string()
                .contains("open selected snapshot generation"),
            "{error}"
        );
        assert_eq!(
            fs::read(&wal_path).await.expect("read wal after open"),
            wal_before
        );
        assert_eq!(
            fs::read(&state_path).await.expect("read state after open"),
            state_before
        );
    }

    #[tokio::test]
    async fn wrong_cluster_snapshot_header_fails_before_mutation() {
        // The header bootstrap set matches the persisted selection but
        // not this node's configured set: a data directory seeded from
        // a different cluster must be refused (R1'(a)).
        let dir = tempfile::tempdir().expect("create temp dir");
        let (state_path, wal_path, generation_path, _applied) =
            selected_snapshot_store(dir.path()).await;
        let decoded = decode_snapshot_generation(&generation_path);
        let mut bytes = Vec::new();
        snapshot::encode(
            &snapshot::SnapshotSource {
                last_log_id: decoded.header.last_log_id,
                last_membership: decoded.header.last_membership.clone(),
                bootstrap_replica_node_ids: &[7, 8],
                builder_node_id: decoded.header.builder_node_id,
                replay: &decoded.replay,
            },
            &mut bytes,
        )
        .expect("encode wrong-cluster snapshot");
        fs::write(&generation_path, &bytes)
            .await
            .expect("install wrong-cluster generation");
        let mut document = read_state_document(&state_path).await;
        document["snapshot_base"]["bootstrap_replica_node_ids"] = serde_json::json!([7, 8]);
        write_state_document(&state_path, &document).await;
        append_unpublished_suffix(&wal_path).await;

        assert_open_fails_before_mutation(
            dir.path(),
            &state_path,
            &wal_path,
            &generation_path,
            "bootstrap_replica_node_ids",
        )
        .await;
    }

    #[tokio::test]
    async fn snapshot_boundary_mismatch_fails_before_mutation() {
        let dir = tempfile::tempdir().expect("create temp dir");
        // The (b1) boundary checks under test only exist while the
        // WAL is still full; force the post-selection rotation to
        // fail so the store stays in the transitional shape.
        let (state_path, wal_path, generation_path, applied) =
            selected_snapshot_store_unrotated(dir.path()).await;
        let pristine = read_state_document(&state_path).await;
        let original_generation = fs::read(&generation_path)
            .await
            .expect("read original generation");

        // (A, tail) mismatch at L_s: a divergent snapshot whose tail
        // disagrees with the WAL rebuild at the boundary, with the
        // persisted base synced to the divergent header.
        let divergent_dir = tempfile::tempdir().expect("create divergent temp dir");
        let divergent_path = divergent_snapshot_generation(
            divergent_dir.path(),
            vec![
                CommitRecord::root_bootstrap(vec![0]),
                snapshot_create_record(14, 18),
                snapshot_insert_record(15, 99, 1),
            ],
        )
        .await;
        install_divergent_generation(&state_path, &generation_path, &divergent_path, applied).await;
        append_unpublished_suffix(&wal_path).await;
        assert_open_fails_before_mutation(
            dir.path(),
            &state_path,
            &wal_path,
            &generation_path,
            "tail",
        )
        .await;

        // Boundary-offset mismatch: the persisted absolute boundary no
        // longer equals the verifier offset at L_s. Restore the original
        // generation and document first so only the boundary is wrong.
        fs::write(&generation_path, &original_generation)
            .await
            .expect("restore original generation");
        let mut document = pristine.clone();
        let boundary = document["snapshot_base"]["wal_abs_offset"]
            .as_u64()
            .expect("persisted wal_abs_offset");
        document["snapshot_base"]["wal_abs_offset"] = serde_json::json!(boundary + 1);
        write_state_document(&state_path, &document).await;
        assert_open_fails_before_mutation(
            dir.path(),
            &state_path,
            &wal_path,
            &generation_path,
            "wal_abs_offset",
        )
        .await;
    }

    #[tokio::test]
    async fn malformed_selection_documents_fail_before_mutation() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let (state_path, wal_path, generation_path, _applied) =
            selected_snapshot_store(dir.path()).await;
        let pristine = read_state_document(&state_path).await;
        let ls_json = pristine["current_snapshot"]["last_log_id"].clone();

        // The old WAL length matches exactly. Without the v3 selection
        // check R0' would clear this intent and R3' would rewrite the file.
        let other = tempfile::tempdir().unwrap();
        let (path, wal, generation, _) = selected_snapshot_store_unrotated(other.path()).await;
        let mut intent = read_state_document(&path).await;
        let len = fs::metadata(&wal).await.unwrap().len();
        assert_eq!(intent["applied_wal_len"], len);
        intent["pending_wal_rotation"] = serde_json::json!({
            "from_wal_len": len,
            "suffix_len": 0,
            "new_wal_base": {
                "log_id": intent["current_snapshot"]["last_log_id"],
                "applied_normal_count": intent["snapshot_base"]["applied_normal_count"],
                "wal_abs_offset": len,
            },
        });
        let mut missing = intent.clone();
        missing["current_snapshot"] = serde_json::Value::Null;
        missing.as_object_mut().unwrap().remove("snapshot_base");
        for version in [RAFT_STORE_VERSION_V3, RAFT_STORE_VERSION] {
            missing["version"] = serde_json::json!(version);
            if version == RAFT_STORE_VERSION {
                missing.as_object_mut().unwrap().remove("wal_generation");
            }
            write_state_document(&path, &missing).await;
            assert_open_fails_before_mutation(
                other.path(),
                &path,
                &wal,
                &generation,
                "pending WAL rotation requires a selected snapshot",
            )
            .await;
        }
        for renamed in [false, true] {
            if renamed {
                fs::write(&wal, []).await.unwrap();
            }
            let mut wrong = intent.clone();
            wrong["pending_wal_rotation"]["new_wal_base"]["applied_normal_count"] =
                serde_json::json!(99);
            write_state_document(&path, &wrong).await;
            assert_open_fails_before_mutation(
                other.path(),
                &path,
                &wal,
                &generation,
                "new_wal_base disagrees",
            )
            .await;
            let mut wrong = intent.clone();
            wrong["pending_wal_rotation"]["suffix_len"] = serde_json::json!(1);
            if renamed {
                fs::write(&wal, [0]).await.unwrap();
            }
            write_state_document(&path, &wrong).await;
            assert_open_fails_before_mutation(
                other.path(),
                &path,
                &wal,
                &generation,
                "rotation lengths are inconsistent",
            )
            .await;
        }

        let mut cases: Vec<(&str, serde_json::Value)> = Vec::new();
        let mut document = pristine.clone();
        document["wal_generation"] = serde_json::json!(0);
        cases.push(("wal_generation", document));
        // Generation 2 in a v3 document is legitimate after a
        // rotation (the pristine document itself carries it); a
        // v2 document carrying it is not: rotation writes v3 only.
        let mut document = pristine.clone();
        document["version"] = serde_json::json!(RAFT_STORE_VERSION);
        cases.push(("wal_generation", document));
        let mut document = pristine.clone();
        document
            .as_object_mut()
            .expect("state object")
            .remove("wal_generation");
        cases.push(("wal_generation", document));
        let mut document = pristine.clone();
        document["version"] = serde_json::json!(RAFT_STORE_VERSION);
        document["wal_generation"] = serde_json::json!(1);
        cases.push(("snapshot selection", document));
        // `wal_generation: 0` in a v2 document: generation 0 is the
        // reserved invalid watermark in any version, checked before
        // the selection-shape rules a v2 document would also trip.
        let mut document = pristine.clone();
        document["version"] = serde_json::json!(RAFT_STORE_VERSION);
        document["wal_generation"] = serde_json::json!(0);
        cases.push(("wal_generation 0", document));
        let mut document = pristine.clone();
        document["current_snapshot"] = serde_json::Value::Null;
        cases.push(("mismatched snapshot selection", document));
        let mut document = pristine.clone();
        document["pending_wal_rotation"] = serde_json::json!({
            "from_wal_len": 1,
            "suffix_len": 1,
            "new_wal_base": {
                "log_id": ls_json,
                "applied_normal_count": 0,
                "wal_abs_offset": 0,
            },
        });
        cases.push(("pending WAL rotation", document));
        let mut document = pristine.clone();
        document["pending_snapshot_install"] = serde_json::json!({
            "meta": pristine["current_snapshot"],
            "snapshot_base": pristine["snapshot_base"],
            "old_wal_len": 1,
        });
        cases.push(("pending snapshot install", document));
        // Both intents at once: a distinct refusal from either intent
        // alone, and the shape a torn rotation/install sequence must
        // never be mistaken for.
        let mut document = pristine.clone();
        document["pending_wal_rotation"] = serde_json::json!({
            "from_wal_len": 1,
            "suffix_len": 1,
            "new_wal_base": {
                "log_id": ls_json.clone(),
                "applied_normal_count": 0,
                "wal_abs_offset": 0,
            },
        });
        document["pending_snapshot_install"] = serde_json::json!({
            "meta": pristine["current_snapshot"],
            "snapshot_base": pristine["snapshot_base"],
            "old_wal_len": 1,
        });
        cases.push(("both a pending WAL rotation", document));
        // A wal_base ahead of the selected snapshot (count beyond
        // `A_s`) is the still-invalid shape; a consistent wal_base
        // is the normal post-rotation document and opens cleanly.
        let mut document = pristine.clone();
        document["wal_base"] = serde_json::json!({
            "log_id": pristine["current_snapshot"]["last_log_id"],
            "applied_normal_count": 99,
            "wal_abs_offset": 0,
        });
        cases.push(("wal_base", document));
        // A purge marker exactly at `L_s` is legitimate after a
        // purge (lot 09d); ahead of the selection it is corruption.
        let mut document = pristine.clone();
        let mut ahead = pristine["current_snapshot"]["last_log_id"].clone();
        let covered_index = pristine["snapshot_base"]["generation_index"]
            .as_u64()
            .expect("generation index");
        ahead["index"] = serde_json::json!(covered_index + 1);
        document["last_purged_log_id"] = ahead;
        cases.push(("purge marker", document));

        append_unpublished_suffix(&wal_path).await;
        for (needle, document) in cases {
            write_state_document(&state_path, &document).await;
            assert_open_fails_before_mutation(
                dir.path(),
                &state_path,
                &wal_path,
                &generation_path,
                needle,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn rejected_entry_inside_snapshot_prefix_restarts_cleanly() {
        // R1'(b1) regression pair, clean side: a rejection inside the
        // snapshotted prefix had its key pruned at B5, so startup must
        // not look it up (requiring it would refuse every restart that
        // ever rejected an entry in the prefix).
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let (rejected_id, _reason) =
            submit_snapshot_rejected(&harness, snapshot_insert_record(16, 20, 2)).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id after rejection");
        assert_eq!(applied, rejected_id);
        let pinned_before = harness
            .applied_semantic_snapshot()
            .await
            .expect("pin applied state before snapshot");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        wait_for_snapshot_generation(&harness, applied).await;
        harness.shutdown().await.expect("shutdown before restart");

        let state_path = dir.path().join("root-range").join(RAFT_STORE_FILE);
        let persisted =
            RetainedLog::load(std::fs::File::open(&state_path).expect("open persisted raft state"))
                .expect("decode persisted raft state");
        assert_eq!(
            persisted.rejections,
            Some(BTreeMap::new()),
            "B5 pruned the in-prefix rejection key"
        );

        let reopened = start_single_node_snapshot_harness(dir.path()).await;
        {
            let state = reopened.store.state.0.lock().await;
            assert_eq!(state.current_snapshot_index, Some(applied.index));
        }
        let recovered = reopened
            .applied_semantic_snapshot()
            .await
            .expect("recovered applied snapshot");
        assert_snapshot_replay_eq(recovered.replay(), pinned_before.replay());
        reopened.shutdown().await.expect("shutdown after restart");
    }

    #[tokio::test]
    async fn unpruned_rejection_key_in_prefix_fails_before_mutation() {
        // R1'(b1) regression pair, failing side: a hand-restored key at
        // or below L_s makes the suffix-only rejection count disagree.
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let (rejected_id, reason) =
            submit_snapshot_rejected(&harness, snapshot_insert_record(16, 20, 2)).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id after rejection");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (_, generation_path) = wait_for_snapshot_generation(&harness, applied).await;
        harness.shutdown().await.expect("shutdown before tamper");

        let root = dir.path().join("root-range");
        let state_path = root.join(RAFT_STORE_FILE);
        let wal_path = root.join("commit.wal");
        let mut document = read_state_document(&state_path).await;
        document["rejections"][log_id_key(&rejected_id)] = serde_json::json!(reason);
        write_state_document(&state_path, &document).await;
        append_unpublished_suffix(&wal_path).await;

        assert_open_fails_before_mutation(
            dir.path(),
            &state_path,
            &wal_path,
            &generation_path,
            "rejection map",
        )
        .await;
    }

    #[tokio::test]
    async fn snapshot_with_applied_and_rejected_suffix_recovers() {
        // Snapshot at L_s, then applied and rejected suffix entries
        // before restart: R1'(c) threads both kinds through the decoded
        // snapshot, and the recovered applied snapshot (not a WAL
        // replay) equals the pre-restart state.
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before snapshot");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        wait_for_snapshot_generation(&harness, applied).await;

        // A = 3 records at L_s.
        let response =
            submit_snapshot_command(&harness, snapshot_insert_record(16, 20, 2), Some(3)).await;
        assert_eq!(response, RootRangeResponse::Applied);
        let (_rejected_id, _reason) =
            submit_snapshot_rejected(&harness, snapshot_insert_record(17, 21, 3)).await;
        let response =
            submit_snapshot_command(&harness, snapshot_insert_record(18, 22, 3), Some(4)).await;
        assert_eq!(response, RootRangeResponse::Applied);
        let pinned_before = harness
            .applied_semantic_snapshot()
            .await
            .expect("pin applied state before restart");
        harness.shutdown().await.expect("shutdown before restart");

        let reopened = start_single_node_snapshot_harness(dir.path()).await;
        {
            let state = reopened.store.state.0.lock().await;
            assert_eq!(state.current_snapshot_index, Some(applied.index));
            assert_eq!(state.applied_normal_count, 5);
            assert_eq!(state.rejections.len(), 1, "suffix rejection survives");
        }
        let recovered = reopened
            .applied_semantic_snapshot()
            .await
            .expect("recovered applied snapshot");
        assert_snapshot_replay_eq(recovered.replay(), pinned_before.replay());
        reopened.shutdown().await.expect("shutdown after restart");
    }

    /// A store whose selected snapshot was swapped for a divergent one
    /// (same `L_s`, same `(A, tail)`, different contents), followed by
    /// one committed suffix entry; returns the on-disk paths and `L_s`.
    async fn suffix_divergence_store(
        dir: &Path,
        divergent_records: Vec<CommitRecord>,
        suffix: RootRangeCommand,
    ) -> (PathBuf, PathBuf, PathBuf, RootRangeLogId) {
        let harness = start_single_node_snapshot_harness(dir).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before snapshot");
        // Keep the transitional (b1) shape: the rebuild-vs-snapshot
        // agreement checks under test only exist while a genesis
        // replay survives (design section 8.6); post-rotation (b2)
        // treats the snapshot as authoritative by design.
        harness.set_rotation_test_fail_verify();
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        wait_for_snapshot_generation(&harness, applied).await;
        harness.submit(suffix).await.expect("suffix entry commits");
        harness
            .shutdown()
            .await
            .expect("shutdown before divergence");

        let divergent_path =
            divergent_snapshot_generation(&dir.join("divergent"), divergent_records).await;
        let root = dir.join("root-range");
        let state_path = root.join(RAFT_STORE_FILE);
        let wal_path = root.join("commit.wal");
        let generation_path = snapshot_generation_path(&root, applied.index);
        install_divergent_generation(&state_path, &generation_path, &divergent_path, applied).await;
        append_unpublished_suffix(&wal_path).await;
        (state_path, wal_path, generation_path, applied)
    }

    #[tokio::test]
    async fn snapshot_suffix_disposition_divergence_fails_before_mutation() {
        // Both prefix arms (design §8.6 R1'(c)): a diverged snapshot
        // must fail startup instead of starting cleanly. Case 1: the
        // rebuild applies the suffix entry, the snapshot rejects it.
        // Case 2: the rebuild rejects, the snapshot accepts. Case 3:
        // both reject with different reasons.
        let divergent_pk2 = vec![
            CommitRecord::root_bootstrap(vec![0]),
            snapshot_create_record(14, 18),
            snapshot_insert_record(15, 19, 2),
        ];
        let dir = tempfile::tempdir().expect("create temp dir");
        let (state_path, wal_path, generation_path, applied) = suffix_divergence_store(
            dir.path(),
            divergent_pk2.clone(),
            RootRangeCommand {
                records: vec![snapshot_insert_record(16, 20, 2)],
                base_records: Some(3),
            },
        )
        .await;
        assert_open_fails_before_mutation(
            dir.path(),
            &state_path,
            &wal_path,
            &generation_path,
            &format!(
                "snapshot suffix disposition mismatch at index {}",
                applied.index + 1
            ),
        )
        .await;

        let dir = tempfile::tempdir().expect("create temp dir");
        let (state_path, wal_path, generation_path, applied) = suffix_divergence_store(
            dir.path(),
            divergent_pk2.clone(),
            RootRangeCommand {
                records: vec![snapshot_insert_record(16, 20, 1)],
                base_records: Some(3),
            },
        )
        .await;
        assert_open_fails_before_mutation(
            dir.path(),
            &state_path,
            &wal_path,
            &generation_path,
            &format!(
                "snapshot suffix disposition mismatch at index {}",
                applied.index + 1
            ),
        )
        .await;

        let dir = tempfile::tempdir().expect("create temp dir");
        let divergent_other_table = vec![
            CommitRecord::root_bootstrap(vec![0]),
            snapshot_create_record_for(14, 18, "other_events"),
            snapshot_insert_record_for(15, 19, "other_events", 1),
        ];
        let (state_path, wal_path, generation_path, applied) = suffix_divergence_store(
            dir.path(),
            divergent_other_table,
            RootRangeCommand {
                records: vec![snapshot_insert_record(16, 20, 1)],
                base_records: Some(3),
            },
        )
        .await;
        assert_open_fails_before_mutation(
            dir.path(),
            &state_path,
            &wal_path,
            &generation_path,
            &format!(
                "snapshot suffix disposition mismatch at index {}",
                applied.index + 1
            ),
        )
        .await;
    }

    #[tokio::test]
    async fn pre_rename_selection_persist_failure_leaves_old_selection_and_apply_green() {
        // Injected pre-rename failure at B5: memory and disk keep the
        // old (absent) selection, the failure is counted, and apply
        // stays green — the next trigger builds and selects normally.
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;

        harness
            .store
            .snapshot_test_persist_fail_mode
            .store(1, Ordering::SeqCst);
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        wait_for_snapshot_build_failures(&harness, 1).await;
        {
            let state = harness.store.state.0.lock().await;
            assert!(state.current_snapshot.is_none());
            assert!(state.snapshot_base.is_none());
            assert_eq!(state.store_version, RAFT_STORE_VERSION);
            assert_eq!(state.current_snapshot_index, None);
            assert!(!state.apply_failed);
        }
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION);
        assert_eq!(persisted_snapshot_selection(dir.path()), (None, None));

        submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION);
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied after failed selection");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build again");
        wait_for_snapshot_generation(&harness, applied).await;
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION_V3);

        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn post_rename_selection_persist_failure_sets_apply_failed() {
        // Injected post-rename failure at B5: the rename already
        // committed the new selection to disk, so the store must freeze
        // for recovery (`apply_failed`) rather than guess, and memory
        // keeps the old selection.
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;

        harness
            .store
            .snapshot_test_persist_fail_mode
            .store(2, Ordering::SeqCst);
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let deadline = Instant::now() + std::time::Duration::from_secs(15);
        loop {
            if harness.store.state.0.lock().await.apply_failed {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "apply_failed was not set after post-rename failure"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        {
            let state = harness.store.state.0.lock().await;
            assert!(state.current_snapshot.is_none());
            assert!(state.snapshot_base.is_none());
            assert_eq!(state.current_snapshot_index, None);
        }
        // The rename committed: disk already holds the v3 selection.
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION_V3);
        assert!(persisted_snapshot_selection(dir.path()).0.is_some());

        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn trigger_after_apply_failure_leaves_state_file_byte_identical() {
        // F-10 lockout (review r2 P1): once `apply_failed` froze the
        // store, neither an in-flight build reaching B5 nor a later
        // trigger may write `raft-state.json` — B5's candidate write
        // bypasses `persist()`'s own refusal, so both gates check the
        // flag explicitly. Phase 1 parks a build, trips the failure
        // while it is in flight, and lets B5 refuse it; phase 2 trips
        // a fresh trigger, which `try_create_snapshot_builder(false)`
        // must refuse before spawning (consuming the watchdog flag so
        // the forwarder cannot spin on it).
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let state_path = dir.path().join("root-range").join(RAFT_STORE_FILE);
        let before = fs::read(&state_path).await.expect("read raft state");

        // Phase 1: an in-flight build races the apply failure.
        let build_guard = harness.pause_snapshot_build().await;
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        harness
            .wait_snapshot_build_parked(std::time::Duration::from_secs(10))
            .await
            .expect("background build parks on the test gate");
        harness.store.state.0.lock().await.apply_failed = true;
        drop(build_guard);
        wait_for_snapshot_build_failures(&harness, 1).await;
        {
            let state = harness.store.state.0.lock().await;
            assert!(state.apply_failed);
            assert!(!state.snapshot_build_running, "build slot cleared");
            assert!(state.current_snapshot.is_none());
            assert!(state.snapshot_base.is_none());
            assert!(
                state
                    .snapshot_last_error
                    .as_deref()
                    .expect("B5 refusal recorded")
                    .contains("requires recovery")
            );
        }
        assert_eq!(
            fs::read(&state_path).await.expect("re-read raft state"),
            before,
            "in-flight B5 refusal left raft-state.json byte-identical"
        );

        // Phase 2: a later trigger is refused before spawning.
        harness.store.state.0.lock().await.watchdog_pending = true;
        harness
            .trigger_snapshot()
            .await
            .expect("trigger after apply failure");
        let deadline = Instant::now() + std::time::Duration::from_secs(15);
        loop {
            {
                let state = harness.store.state.0.lock().await;
                if state.snapshot_last_error.as_deref()
                    == Some("Raft apply failed and the store requires recovery")
                {
                    assert!(!state.watchdog_pending, "watchdog request consumed");
                    assert!(!state.snapshot_build_running, "no build spawned");
                    assert_eq!(
                        state.snapshot_build_failures, 1,
                        "pre-spawn refusal is not a counted build failure"
                    );
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "trigger after apply failure was not refused before spawning"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            fs::read(&state_path).await.expect("re-read raft state"),
            before,
            "post-failure trigger left raft-state.json byte-identical"
        );

        harness.shutdown().await.expect("shutdown");
    }

    // ---- Lot 09d: purge, WAL rotation, floor semantics ----

    fn crafted_log_id(term: u64, node: u64, index: u64) -> RootRangeLogId {
        RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(term, node),
            index,
        )
    }

    async fn poll_store_state(
        harness: &RootRangeRaftHarness,
        what: &str,
        mut check: impl FnMut(&RootRangeRaftStoreState) -> bool,
    ) {
        let deadline = Instant::now() + std::time::Duration::from_secs(20);
        loop {
            if check(&harness.store.state.0.lock().await as &RootRangeRaftStoreState) {
                return;
            }
            assert!(Instant::now() < deadline, "{what} was not reached");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    fn persisted_wal_base(dir: &Path) -> Option<WalBase> {
        let file = std::fs::File::open(dir.join("root-range").join(RAFT_STORE_FILE))
            .expect("open persisted raft state");
        RetainedLog::load(file)
            .expect("decode persisted raft state")
            .wal_base
    }

    fn direct_log_store(harness: &RootRangeRaftHarness) -> RootRangeRaftLogStore {
        RootRangeRaftLogStore::new(harness.store.clone())
    }

    /// Trigger the manual purge until the store's purge point reaches
    /// `index` (the engine may need its snapshot meta first, so the
    /// trigger is re-queued while polling).
    async fn trigger_purge_until(harness: &RootRangeRaftHarness, index: u64) {
        let deadline = Instant::now() + std::time::Duration::from_secs(20);
        loop {
            harness
                .trigger_purge_log(index)
                .await
                .expect("trigger purge");
            if harness
                .store
                .state
                .0
                .lock()
                .await
                .last_purged_log_id
                .is_some_and(|purged| purged.index == index)
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "purge to {index} was not reached"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    }

    #[tokio::test]
    async fn purge_and_rotation_restart_recovers_and_bounds_retained_log() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied = harness.published_prefix().last_applied.expect("applied");
        harness.trigger_snapshot().await.expect("trigger snapshot");
        wait_for_snapshot_generation(&harness, applied).await;
        wait_for_snapshot_metric(&harness, applied).await;
        poll_store_state(&harness, "post-selection rotation", |state| {
            state
                .wal_base
                .as_ref()
                .is_some_and(|wal_base| wal_base.log_id == applied)
                && state.wal_generation == 2
        })
        .await;
        // Rotation at the tail leaves an empty suffix file.
        assert_eq!(
            fs::metadata(dir.path().join("root-range/commit.wal"))
                .await
                .expect("wal metadata")
                .len(),
            0
        );
        submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
        let suffix_applied = harness.published_prefix().last_applied.expect("applied");
        let pinned_before = harness
            .applied_semantic_snapshot()
            .await
            .expect("applied snapshot before restart");

        trigger_purge_until(&harness, applied.index).await;
        {
            let state = harness.store.state.0.lock().await;
            assert_eq!(state.last_purged_log_id, Some(applied));
            assert_eq!(
                state.logs.first_index(),
                Some(applied.index + 1),
                "purge dropped exactly the covered prefix"
            );
        }
        let state_len = fs::metadata(dir.path().join("root-range/raft-state.json"))
            .await
            .expect("state metadata")
            .len();
        assert!(
            state_len < 16_384,
            "purged state stays bounded: {state_len}"
        );

        harness
            .raft
            .wait(Some(std::time::Duration::from_secs(10)))
            .metrics(|metrics| metrics.purged == Some(applied), "purged metric")
            .await
            .expect("openraft observes the purge");
        harness.shutdown().await.expect("shutdown");

        let reopened = start_single_node_snapshot_harness(dir.path()).await;
        let recovered = reopened
            .applied_semantic_snapshot()
            .await
            .expect("recovered applied snapshot");
        assert_snapshot_replay_eq(recovered.replay(), pinned_before.replay());
        assert_eq!(
            reopened.published_prefix().last_applied,
            Some(suffix_applied)
        );
        assert_eq!(reopened.published_prefix().records, 4);
        assert_eq!(
            persisted_wal_base(dir.path()).map(|wal_base| wal_base.log_id),
            Some(applied)
        );
        submit_snapshot_record(&reopened, snapshot_insert_record(17, 21, 3)).await;
        reopened.shutdown().await.expect("shutdown reopened");
    }

    #[tokio::test]
    async fn purge_beyond_selection_is_refused_without_mutation() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        let applied = harness.published_prefix().last_applied.expect("applied");
        let state_path = dir.path().join("root-range/raft-state.json");
        let wal_path = dir.path().join("root-range/commit.wal");
        let state_before = fs::read(&state_path).await.expect("read state");
        let wal_before = fs::read(&wal_path).await.expect("read wal");

        // No snapshot selection covers this purge argument (P1).
        let error = direct_log_store(&harness)
            .purge(applied)
            .await
            .expect_err("purge without a covering selection must refuse");
        assert!(
            error
                .to_string()
                .contains("exceeds the durable snapshot selection"),
            "{error}"
        );
        assert_eq!(
            fs::read(&state_path).await.expect("read state"),
            state_before
        );
        assert_eq!(fs::read(&wal_path).await.expect("read wal"), wal_before);
        {
            let state = harness.store.state.0.lock().await;
            assert_eq!(state.last_purged_log_id, None);
            assert!(state.logs.id(applied.index).is_some());
            assert!(!state.apply_failed);
        }
        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn purged_but_unrotated_restart_recovers_through_strict_stream() {
        for retain_rejection in [true, false] {
            check_unrotated_restart(retain_rejection).await;
        }
    }

    async fn check_unrotated_restart(retain_rejection: bool) {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let insert = harness.published_prefix().last_applied.unwrap();
        let (rejected, _) =
            submit_snapshot_rejected(&harness, snapshot_insert_record(16, 20, 2)).await;
        // A new leader's initial blank becomes L_s. Purge to L_s - 1
        // or one earlier so the rejected command itself survives B5.
        harness.shutdown().await.unwrap();
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        poll_store_state(&harness, "leader blank", |state| {
            state
                .last_applied
                .is_some_and(|id| id.index > rejected.index)
        })
        .await;
        let purge_to = if retain_rejection { insert } else { rejected };
        let applied = harness.published_prefix().last_applied.expect("applied");
        assert_eq!(applied.index, rejected.index + 1);
        {
            let state = harness.store.state.0.lock().await;
            assert!(state.rejections.contains_key(&log_id_key(&rejected)));
            assert!(matches!(
                state.logs.read(applied.index).unwrap().unwrap().payload,
                EntryPayload::Blank
            ));
        }
        // Force both the post-B5 rotation and the post-purge rotation
        // to fail before the rename: purge succeeds, wal_base stays
        // absent (the F-9 cell).
        harness.set_rotation_test_fail_verify();
        harness.trigger_snapshot().await.expect("trigger snapshot");
        let (_, generation) = wait_for_snapshot_generation(&harness, applied).await;
        harness.set_rotation_test_fail_verify();
        direct_log_store(&harness)
            .purge(purge_to)
            .await
            .expect("purge succeeds although rotation fails");
        {
            let state = harness.store.state.0.lock().await;
            assert_eq!(state.last_purged_log_id, Some(purge_to));
            assert_eq!(state.logs.id(rejected.index).is_some(), retain_rejection);
            assert!(!state.rejections.contains_key(&log_id_key(&rejected)));
            assert!(state.wal_base.is_none(), "rotation never renamed");
            assert_eq!(state.wal_generation, 1);
            assert!(
                state.rotation_failures >= 2,
                "both rotation attempts alarmed: {:?}",
                state.rotation_last_error
            );
            assert!(!state.apply_failed);
        }
        // Apply stays green after the failed rotation (F-9): the
        // full WAL is still authoritative and appends continue.
        submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
        let pinned_before = harness
            .applied_semantic_snapshot()
            .await
            .expect("applied snapshot before restart");
        harness.shutdown().await.expect("shutdown");
        assert!(persisted_wal_base(dir.path()).is_none());

        // Keep a real suffix so the exact last_applied check cannot
        // mask a skipped full-ID check on the retained blank.
        let state_path = dir.path().join("root-range").join(RAFT_STORE_FILE);
        let wal_path = dir.path().join("root-range/commit.wal");
        let pristine = read_state_document(&state_path).await;
        let mut wrong = pristine.clone();
        wrong["logs"][applied.index.to_string()]["log_id"] =
            serde_json::json!(crafted_log_id(99, 9, applied.index));
        write_state_document(&state_path, &wrong).await;
        assert_open_fails_before_mutation(
            dir.path(),
            &state_path,
            &wal_path,
            &generation,
            "but the selected snapshot covers",
        )
        .await;
        write_state_document(&state_path, &pristine).await;
        let persisted = RetainedLog::load(std::fs::File::open(&state_path).unwrap()).unwrap();
        DISPOSITION_CALLS.set(0);
        validate_persisted_state_matches_wal(&RootRange::new(dir.path()), &state_path, &persisted)
            .expect("strict stream with pruned rejection");
        assert_eq!(DISPOSITION_CALLS.get(), 1, "only the applied suffix");

        // Fence the WAL so the startup rotation attempt also defers;
        // recovery itself must succeed through R1'(b2) with wal_base
        // still absent.
        let fence = dir.path().join("root-range/commit.wal.recovery-required");
        fs::write(&fence, b"1").await.expect("write fence");
        let reopened = start_single_node_snapshot_harness(dir.path()).await;
        assert!(persisted_wal_base(dir.path()).is_none());
        let recovered = reopened
            .applied_semantic_snapshot()
            .await
            .expect("recovered applied snapshot");
        assert_snapshot_replay_eq(recovered.replay(), pinned_before.replay());
        assert_eq!(recovered.replay().count, 4);
        fs::remove_file(&fence).await.expect("remove fence");

        // A replayed purge retries rotation (P3) and now succeeds.
        direct_log_store(&reopened)
            .purge(purge_to)
            .await
            .expect("replayed purge rotates");
        assert_eq!(
            persisted_wal_base(dir.path()).map(|wal_base| wal_base.log_id),
            Some(applied)
        );
        submit_snapshot_record(&reopened, snapshot_insert_record(17, 21, 3)).await;
        reopened.shutdown().await.expect("shutdown reopened");
    }

    #[tokio::test]
    async fn successive_snapshot_recovers_without_retired_generation_file() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let first = harness.published_prefix().last_applied.expect("applied");
        harness.trigger_snapshot().await.expect("trigger snapshot");
        let (_, first_generation) = wait_for_snapshot_generation(&harness, first).await;
        // Let openraft take the handed-off generation before the next
        // trigger: a trigger while its build flag is set is dropped.
        wait_for_snapshot_metric(&harness, first).await;
        poll_store_state(&harness, "rotation at first snapshot", |state| {
            state
                .wal_base
                .as_ref()
                .is_some_and(|base| base.log_id == first)
        })
        .await;
        submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
        // Second selection with rotation forced to fail afterwards:
        // wal_base stays at L1 while the selection moves to L2.
        harness.set_rotation_test_fail_verify();
        let applied = harness.published_prefix().last_applied.expect("applied");
        harness.trigger_snapshot_until(applied).await;
        let (_, second_generation) = wait_for_snapshot_generation(&harness, applied).await;
        harness.set_rotation_test_fail_verify();
        direct_log_store(&harness)
            .purge(applied)
            .await
            .expect("purge to second snapshot");
        {
            let state = harness.store.state.0.lock().await;
            assert_eq!(state.wal_base.as_ref().map(|base| base.log_id), Some(first));
            assert_eq!(state.last_purged_log_id, Some(applied));
        }
        let pinned_before = harness
            .applied_semantic_snapshot()
            .await
            .expect("applied snapshot before restart");
        harness.shutdown().await.expect("shutdown");
        // The retired generation file is gone before the crash: the
        // strict-stream middle is counted against wal_base (L1), so
        // recovery must not need L1's file (design section 8.6).
        if first_generation.exists() {
            fs::remove_file(&first_generation)
                .await
                .expect("remove retired generation");
        }
        assert!(!first_generation.exists());
        assert!(second_generation.exists());

        let fence = dir.path().join("root-range/commit.wal.recovery-required");
        fs::write(&fence, b"1").await.expect("write fence");
        let reopened = start_single_node_snapshot_harness(dir.path()).await;
        let recovered = reopened
            .applied_semantic_snapshot()
            .await
            .expect("recovered applied snapshot");
        assert_snapshot_replay_eq(recovered.replay(), pinned_before.replay());
        assert_eq!(
            persisted_wal_base(dir.path()).map(|base| base.log_id),
            Some(first),
            "startup rotation deferred by the fence"
        );
        fs::remove_file(&fence).await.expect("remove fence");
        direct_log_store(&reopened)
            .purge(applied)
            .await
            .expect("replayed purge rotates to second snapshot");
        poll_store_state(&reopened, "rotation to second snapshot", |state| {
            state
                .wal_base
                .as_ref()
                .is_some_and(|base| base.log_id == applied)
                && state.wal_generation == 3
        })
        .await;
        reopened.shutdown().await.expect("shutdown reopened");
    }

    #[tokio::test]
    async fn rotation_is_decoupled_from_the_purge_argument_keep_logs_window() {
        // Regression cell for the r1 bug: rotation used to be gated
        // on `purge_log_id == L_s`, so with the default
        // `max_in_snapshot_log_to_keep = 1000` openraft's purge point
        // (`L_s - 1000`) never equalled `L_s` and rotation never ran.
        assert_eq!(
            root_range_raft_config(&SnapshotConfig::default_for_build())
                .expect("root range raft config")
                .max_in_snapshot_log_to_keep,
            1000,
            "the default KEEP_LOGS window stays 1000"
        );
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied = harness.published_prefix().last_applied.expect("applied");
        harness.set_rotation_test_fail_verify();
        harness.trigger_snapshot().await.expect("trigger snapshot");
        wait_for_snapshot_generation(&harness, applied).await;
        // Purge well below `L_s` (the KEEP_LOGS-shaped argument):
        // rotation must still adopt the full snapshot base.
        let purge_arg = harness
            .store
            .state
            .0
            .lock()
            .await
            .logs
            .id(applied.index - 1)
            .expect("retained entry below the snapshot");
        direct_log_store(&harness)
            .purge(purge_arg)
            .await
            .expect("purge below the snapshot");
        {
            let state = harness.store.state.0.lock().await;
            assert_eq!(state.last_purged_log_id, Some(purge_arg));
            assert_eq!(
                state.wal_base.as_ref().map(|base| base.log_id),
                Some(applied),
                "rotation adopted L_s although purge stopped below it"
            );
            assert_eq!(state.wal_generation, 2);
        }
        assert_eq!(
            fs::metadata(dir.path().join("root-range/commit.wal"))
                .await
                .expect("wal metadata")
                .len(),
            0,
            "the whole snapshot prefix rotated out despite the short purge"
        );
        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn w4_closing_persist_failure_freezes_and_restarts_into_suffix() {
        for mode in [1_u8, 2_u8] {
            let dir = tempfile::tempdir().expect("create temp dir");
            let harness = start_single_node_snapshot_harness(dir.path()).await;
            submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
            submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
            let applied = harness.published_prefix().last_applied.expect("applied");
            // Defer rotation to P3 so W4 must preserve a nonempty suffix.
            let boundary = harness.published_prefix().wal_len;
            harness.set_rotation_test_fail_verify();
            harness.trigger_snapshot().await.expect("trigger snapshot");
            wait_for_snapshot_generation(&harness, applied).await;
            submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
            let prefix = harness.published_prefix();
            let suffix_len = prefix.wal_len - boundary;
            assert!(suffix_len > 0);
            let pinned_before = harness
                .applied_semantic_snapshot()
                .await
                .expect("applied snapshot before purge");
            harness.set_rotation_test_persist_fail_mode(mode);
            direct_log_store(&harness).purge(applied).await.unwrap();
            poll_store_state(&harness, "apply_failed after W4 failure", |state| {
                state.apply_failed
            })
            .await;
            // The WAL was already replaced; the durable document is
            // either still the intent (mode 1) or already final
            // (mode 2) — both restart into exactly `suffix_len`.
            let document =
                read_state_document(&dir.path().join("root-range/raft-state.json")).await;
            if mode == 1 {
                assert!(
                    document["pending_wal_rotation"].is_object(),
                    "mode 1: intent still durable"
                );
                assert!(document.get("wal_base").is_none(), "mode 1: no base yet");
            } else {
                assert!(
                    document.get("pending_wal_rotation").is_none(),
                    "mode 2: final document landed"
                );
                assert!(document["wal_base"].is_object(), "mode 2: base adopted");
            }
            let wal_path = dir.path().join("root-range/commit.wal");
            let suffix = fs::read(&wal_path).await.unwrap();
            assert_eq!(suffix.len() as u64, suffix_len);
            let last = prefix.last_applied.unwrap();
            let entry = RootRangeEntry {
                log_id: RootRangeLogId::new(last.leader_id, last.index + 1),
                payload: EntryPayload::Normal(RootRangeCommand {
                    records: vec![snapshot_insert_record(17, 21, 3)],
                    base_records: Some(prefix.records),
                }),
            };
            let stream = futures::stream::iter([Ok::<_, std::io::Error>((entry, None))]);
            let error = harness.store.clone().apply(stream).await.unwrap_err();
            assert!(error.to_string().contains("requires recovery"), "{error}");
            assert_eq!(fs::read(&wal_path).await.unwrap(), suffix, "mode {mode}");
            harness.shutdown().await.expect("shutdown frozen harness");

            let reopened = start_single_node_snapshot_harness(dir.path()).await;
            {
                let state = reopened.store.state.0.lock().await;
                assert!(
                    !state.apply_failed,
                    "mode {mode}: restart clears the freeze"
                );
                assert_eq!(state.applied_wal_len, Some(suffix_len));
                assert_eq!(fs::read(&wal_path).await.unwrap(), suffix);
                assert_eq!(state.wal_generation, 2);
                assert_eq!(
                    state.wal_base.as_ref().map(|base| base.log_id),
                    Some(applied)
                );
            }
            let recovered = reopened
                .applied_semantic_snapshot()
                .await
                .expect("recovered applied snapshot");
            assert_snapshot_replay_eq(recovered.replay(), pinned_before.replay());
            submit_snapshot_record(&reopened, snapshot_insert_record(17, 21, 3)).await;
            reopened.shutdown().await.expect("shutdown reopened");
        }
    }

    #[tokio::test]
    async fn rotation_intent_crash_cells_resolve_by_wal_length() {
        // W3 crash (intent durable, WAL never renamed): the old
        // wal_base candidate wins and the intent clears at R3'.
        {
            let dir = tempfile::tempdir().expect("create temp dir");
            let (state_path, wal_path, _generation, applied) =
                selected_snapshot_store_unrotated(dir.path()).await;
            let wal_len = fs::metadata(&wal_path).await.expect("wal metadata").len();
            assert!(wal_len > 0);
            let mut document = read_state_document(&state_path).await;
            document["pending_wal_rotation"] = serde_json::json!({
                "from_wal_len": wal_len,
                "suffix_len": 0,
                "new_wal_base": {
                    "log_id": document["current_snapshot"]["last_log_id"],
                    "applied_normal_count": 3,
                    "wal_abs_offset": wal_len,
                },
            });
            write_state_document(&state_path, &document).await;
            let tmp = dir.path().join("root-range/commit.wal.rotate.tmp");
            fs::write(&tmp, b"stale staging").await.expect("plant tmp");
            let fence = dir.path().join("root-range/commit.wal.recovery-required");
            fs::write(&fence, b"1").await.expect("write fence");
            let root = RootRange::new(dir.path());
            let store = RootRangeRaftStore::open(root, dir.path())
                .await
                .expect("W3 crash cell recovers on the old WAL");
            {
                let state = store.state.0.lock().await;
                assert!(state.wal_base.is_none(), "old candidate kept");
                assert_eq!(state.wal_generation, 1);
                assert_eq!(state.applied_wal_len, Some(wal_len));
                assert_eq!(state.applied_normal_count, 3);
            }
            assert!(!tmp.exists(), "staging orphan reclaimed after R3'");
            let document = read_state_document(&state_path).await;
            assert!(
                document.get("pending_wal_rotation").is_none(),
                "R3' cleared the intent durably"
            );
            assert_eq!(document["applied_normal_count"], serde_json::json!(3));
            let _ = applied;
            drop(store);
            fs::remove_file(&fence).await.expect("remove fence");
        }
        // W4 crash (intent durable, WAL already renamed): adopt the
        // intent's base at the bumped generation, into suffix_len.
        {
            let dir = tempfile::tempdir().expect("create temp dir");
            let (state_path, wal_path, _generation, applied) =
                selected_snapshot_store_unrotated(dir.path()).await;
            let wal_len = fs::metadata(&wal_path).await.expect("wal metadata").len();
            let mut document = read_state_document(&state_path).await;
            document["pending_wal_rotation"] = serde_json::json!({
                "from_wal_len": wal_len,
                "suffix_len": 0,
                "new_wal_base": {
                    "log_id": document["current_snapshot"]["last_log_id"],
                    "applied_normal_count": 3,
                    "wal_abs_offset": wal_len,
                },
            });
            write_state_document(&state_path, &document).await;
            fs::write(&wal_path, b"")
                .await
                .expect("replace wal with suffix");
            let root = RootRange::new(dir.path());
            let store = RootRangeRaftStore::open(root, dir.path())
                .await
                .expect("W4 crash cell recovers into the suffix");
            {
                let state = store.state.0.lock().await;
                assert_eq!(
                    state.wal_base.as_ref().map(|base| base.log_id),
                    Some(applied)
                );
                assert_eq!(state.wal_generation, 2);
                assert_eq!(state.applied_wal_len, Some(0));
                assert_eq!(state.applied_normal_count, 3);
            }
            let document = read_state_document(&state_path).await;
            assert!(document.get("pending_wal_rotation").is_none());
            assert_eq!(document["wal_generation"], serde_json::json!(2));
            assert_eq!(document["applied_wal_len"], serde_json::json!(0));
        }
        // Double crash during recovery: an unresolvable WAL length
        // fails before mutation twice (in-memory-only R0'), then the
        // corrected suffix resolves cleanly.
        {
            let dir = tempfile::tempdir().expect("create temp dir");
            let (state_path, wal_path, _generation, applied) =
                selected_snapshot_store_unrotated(dir.path()).await;
            let wal_len = fs::metadata(&wal_path).await.expect("wal metadata").len();
            let mut document = read_state_document(&state_path).await;
            document["pending_wal_rotation"] = serde_json::json!({
                "from_wal_len": wal_len,
                "suffix_len": 0,
                "new_wal_base": {
                    "log_id": document["current_snapshot"]["last_log_id"],
                    "applied_normal_count": 3,
                    "wal_abs_offset": wal_len,
                },
            });
            write_state_document(&state_path, &document).await;
            fs::write(&wal_path, b"neither length")
                .await
                .expect("corrupt wal length");
            for _ in 0..2 {
                assert_open_fails_before_mutation(
                    dir.path(),
                    &state_path,
                    &wal_path,
                    &_generation,
                    "pending WAL rotation",
                )
                .await;
            }
            fs::write(&wal_path, b"").await.expect("restore suffix wal");
            let root = RootRange::new(dir.path());
            let store = RootRangeRaftStore::open(root, dir.path())
                .await
                .expect("corrected suffix resolves");
            let state = store.state.0.lock().await;
            assert_eq!(
                state.wal_base.as_ref().map(|base| base.log_id),
                Some(applied)
            );
            assert_eq!(state.wal_generation, 2);
        }
    }

    #[tokio::test]
    async fn purge_persist_failure_modes_freeze_only_when_ambiguous() {
        // Mode 1 (pre-rename): Err, nothing durable changed, no freeze.
        {
            let dir = tempfile::tempdir().expect("create temp dir");
            let harness = start_single_node_snapshot_harness(dir.path()).await;
            submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
            submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
            let applied = harness.published_prefix().last_applied.expect("applied");
            harness.trigger_snapshot().await.expect("trigger snapshot");
            wait_for_snapshot_generation(&harness, applied).await;
            let state_path = dir.path().join("root-range/raft-state.json");
            let before = fs::read(&state_path).await.expect("read state");
            harness.set_purge_test_persist_fail_mode(1);
            let error = direct_log_store(&harness)
                .purge(applied)
                .await
                .expect_err("pre-rename purge failure returns Err");
            assert!(error.to_string().contains("pre-rename"), "{error}");
            assert_eq!(fs::read(&state_path).await.expect("read state"), before);
            {
                let state = harness.store.state.0.lock().await;
                assert_eq!(state.last_purged_log_id, None);
                assert!(state.logs.id(applied.index).is_some());
                assert!(!state.apply_failed);
            }
            submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
            harness.shutdown().await.expect("shutdown");
        }
        // Mode 2 (post-rename ambiguity): Err + freeze, and the
        // purged document is what restart recovery must accept.
        {
            let dir = tempfile::tempdir().expect("create temp dir");
            let harness = start_single_node_snapshot_harness(dir.path()).await;
            submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
            submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
            let applied = harness.published_prefix().last_applied.expect("applied");
            harness.trigger_snapshot().await.expect("trigger snapshot");
            wait_for_snapshot_generation(&harness, applied).await;
            harness.set_purge_test_persist_fail_mode(2);
            direct_log_store(&harness)
                .purge(applied)
                .await
                .expect_err("ambiguous purge failure returns Err");
            {
                let state = harness.store.state.0.lock().await;
                assert!(state.apply_failed, "ambiguous purge freezes the store");
            }
            let document =
                read_state_document(&dir.path().join("root-range/raft-state.json")).await;
            assert_eq!(
                document["last_purged_log_id"],
                serde_json::to_value(applied).expect("serialize log id"),
                "the purged document landed despite the reported failure"
            );
            harness.shutdown().await.expect("shutdown frozen harness");
            let reopened = start_single_node_snapshot_harness(dir.path()).await;
            let state = reopened.store.state.0.lock().await;
            assert!(!state.apply_failed);
            assert_eq!(state.last_purged_log_id, Some(applied));
            assert_eq!(state.applied_normal_count, 3);
            drop(state);
            submit_snapshot_record(&reopened, snapshot_insert_record(16, 20, 2)).await;
            reopened.shutdown().await.expect("shutdown reopened");
        }
    }

    fn floor_state(
        dir: &Path,
        retained: &[RootRangeLogId],
        purged: Option<RootRangeLogId>,
    ) -> RootRangeRaftStoreState {
        let root = RootRange::new(dir);
        let mut state =
            RootRangeRaftStoreState::new_empty(root, dir.join("root-range").join(RAFT_STORE_FILE));
        for log_id in retained {
            state.logs.insert(
                log_id.index,
                RootRangeEntry {
                    log_id: *log_id,
                    payload: EntryPayload::Blank,
                },
            );
        }
        state.last_purged_log_id = purged;
        state
    }

    #[tokio::test]
    async fn session_floor_four_branches_and_leader_change_reach() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let dir = dir.path();
        let purged = crafted_log_id(1, 0, 10);
        let state = floor_state(
            dir,
            &[crafted_log_id(1, 0, 11), crafted_log_id(1, 0, 12)],
            Some(purged),
        );
        // Branch 1: retained, exact match / divergent full ID.
        assert!(check_session_floor(&state, crafted_log_id(1, 0, 11)).is_ok());
        assert_eq!(
            check_session_floor(&state, crafted_log_id(1, 9, 11)).unwrap_err(),
            "session floor differs from retained Raft log"
        );
        // Branch 2: exactly at the purge boundary.
        assert!(check_session_floor(&state, purged).is_ok());
        assert!(
            check_session_floor(&state, crafted_log_id(2, 0, 10))
                .unwrap_err()
                .contains("purge boundary")
        );
        // Branch 3: inside the purged prefix, committed-leader order.
        assert!(check_session_floor(&state, crafted_log_id(1, 0, 4)).is_ok());
        assert!(check_session_floor(&state, crafted_log_id(0, 7, 4)).is_ok());
        assert!(
            check_session_floor(&state, crafted_log_id(2, 0, 4))
                .unwrap_err()
                .contains("leader order")
        );
        // Branch 4: holes — beyond the purge point with nothing
        // retained, and with no purge marker at all.
        assert!(
            check_session_floor(&state, crafted_log_id(1, 0, 13))
                .unwrap_err()
                .contains("hole")
        );
        let unpurged = floor_state(dir, &[crafted_log_id(1, 0, 0)], None);
        assert!(
            check_session_floor(&unpurged, crafted_log_id(1, 0, 5))
                .unwrap_err()
                .contains("hole")
        );
        // Leader-change reach: full-ID order says the new leader's
        // index-9 entry is past the old leader's index-10 floor, but
        // the floor gate compares indexes only and must not enter
        // the branches yet (design section 8.5).
        let last_applied = crafted_log_id(3, 0, 9);
        let floor = crafted_log_id(2, 0, 10);
        assert!(
            last_applied >= floor,
            "full-ID order reaches across leaders"
        );
        assert!(
            !floor_index_reached(Some(last_applied), floor),
            "index order does not reach the floor"
        );
        assert!(floor_index_reached(Some(crafted_log_id(3, 0, 10)), floor));
        assert!(!floor_index_reached(None, floor));
    }

    #[tokio::test]
    async fn session_floors_resolve_across_purge_point() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        let bootstrap_id = harness
            .published_prefix()
            .last_applied
            .expect("bootstrap applied");
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let boundary = harness.published_prefix().last_applied.expect("applied");
        harness.trigger_snapshot().await.expect("trigger snapshot");
        wait_for_snapshot_generation(&harness, boundary).await;
        submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
        let suffix_id = harness.published_prefix().last_applied.expect("applied");
        direct_log_store(&harness)
            .purge(boundary)
            .await
            .expect("purge to snapshot");
        let deadline = || Instant::now() + std::time::Duration::from_secs(5);
        // Branch 2 (boundary) and branch 3 (inside purged prefix).
        harness
            .wait_for_applied(boundary, deadline())
            .await
            .expect("boundary floor");
        harness
            .wait_for_applied(bootstrap_id, deadline())
            .await
            .expect("purged-prefix floor");
        // Branch 1 (retained suffix).
        harness
            .wait_for_applied(suffix_id, deadline())
            .await
            .expect("retained floor");
        // Divergent floors at reached indexes fail loudly.
        let error = harness
            .wait_for_applied(crafted_log_id(99, 9, suffix_id.index), deadline())
            .await
            .expect_err("divergent retained floor");
        assert!(matches!(error, OpenDbError::Storage(_)), "{error}");
        let error = harness
            .wait_for_applied(crafted_log_id(9, 9, boundary.index), deadline())
            .await
            .expect_err("divergent boundary floor");
        assert!(error.to_string().contains("purge boundary"), "{error}");
        // A future floor waits and times out Busy, never a hole error.
        let future = RootRangeLogId::new(boundary.leader_id, suffix_id.index + 5);
        let error = harness
            .wait_for_applied(
                future,
                Instant::now() + std::time::Duration::from_millis(300),
            )
            .await
            .expect_err("future floor times out");
        assert!(matches!(error, OpenDbError::Busy(_)), "{error}");
        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn s1_redelivery_rebuilds_responses_across_purge_point() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        // A rejection below the coming snapshot: B5 (then P2) prunes
        // its key, which is safe only because openraft never
        // redelivers entries at or below last_applied (section 4.1).
        let (pruned_rejection, _) =
            submit_snapshot_rejected(&harness, snapshot_insert_record(16, 20, 1)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(17, 21, 2)).await;
        let covered = harness.published_prefix().last_applied.expect("applied");
        harness.trigger_snapshot().await.expect("trigger snapshot");
        wait_for_snapshot_generation(&harness, covered).await;
        {
            let state = harness.store.state.0.lock().await;
            assert!(
                !state
                    .rejections
                    .contains_key(&log_id_key(&pruned_rejection)),
                "B5 pruned the covered rejection"
            );
            assert!(covered.index > pruned_rejection.index);
        }
        // A rejection and an applied entry in the retained suffix.
        let (suffix_rejection, reason) =
            submit_snapshot_rejected(&harness, snapshot_insert_record(18, 22, 2)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(19, 23, 3)).await;
        let suffix_applied = harness.published_prefix().last_applied.expect("applied");
        direct_log_store(&harness)
            .purge(covered)
            .await
            .expect("purge to snapshot");
        let (rejected_entry, applied_entry) = {
            let state = harness.store.state.0.lock().await;
            assert_eq!(
                state.rejections.get(&log_id_key(&suffix_rejection)),
                Some(&reason),
                "suffix rejection survives purge pruning"
            );
            assert!(state.logs.id(pruned_rejection.index).is_none());
            (
                state
                    .logs
                    .read(suffix_rejection.index)
                    .expect("read rejected entry")
                    .expect("rejected entry retained"),
                state
                    .logs
                    .read(suffix_applied.index)
                    .expect("read applied entry")
                    .expect("applied entry retained"),
            )
        };
        let wal_before = harness.published_prefix();
        let mut store = harness.store.clone();
        for entry in [applied_entry, rejected_entry] {
            let stream = futures::stream::iter(vec![Ok::<_, std::io::Error>((entry, None))]);
            store
                .apply(stream)
                .await
                .expect("S1 redelivery rebuilds the response across the purge point");
        }
        assert_eq!(
            harness.published_prefix().last_applied,
            wal_before.last_applied
        );
        assert_eq!(harness.published_prefix().wal_len, wal_before.wal_len);
        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn try_get_log_entries_returns_only_the_retained_suffix() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        let first_id = harness.published_prefix().last_applied.expect("applied");
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let covered = harness.published_prefix().last_applied.expect("applied");
        harness.trigger_snapshot().await.expect("trigger snapshot");
        wait_for_snapshot_generation(&harness, covered).await;
        submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
        let last_id = harness.published_prefix().last_applied.expect("applied");
        direct_log_store(&harness)
            .purge(covered)
            .await
            .expect("purge to snapshot");
        let mut reader = harness.store.state.clone();
        let ids_of = |entries: Vec<RootRangeEntry>| {
            entries
                .into_iter()
                .map(|entry| entry.log_id)
                .collect::<Vec<_>>()
        };
        // Straddling the purge point: only the retained suffix, no
        // fabricated prefix entries.
        let straddling = reader
            .try_get_log_entries((
                std::ops::Bound::Included(first_id.index),
                std::ops::Bound::Included(last_id.index),
            ))
            .await
            .expect("read across purge point");
        assert_eq!(ids_of(straddling), vec![last_id]);
        // Entirely inside the purged prefix: empty, still no fabrication.
        let purged_only = reader
            .try_get_log_entries((
                std::ops::Bound::Included(first_id.index),
                std::ops::Bound::Included(covered.index),
            ))
            .await
            .expect("read purged range");
        assert!(purged_only.is_empty());
        // The retained suffix reads back exactly.
        let suffix = reader
            .try_get_log_entries((
                std::ops::Bound::Included(last_id.index),
                std::ops::Bound::Unbounded,
            ))
            .await
            .expect("read retained suffix");
        assert_eq!(ids_of(suffix), vec![last_id]);
        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn repeated_snapshot_purge_rotate_cycles_stay_bounded() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        for cycle in 0..10_u64 {
            submit_snapshot_record(
                &harness,
                snapshot_insert_record(100 + cycle, 200 + cycle, (cycle + 1) as i64),
            )
            .await;
            let applied = harness.published_prefix().last_applied.expect("applied");
            harness.trigger_snapshot_until(applied).await;
            // Let openraft take the handed-off generation before the next
            // trigger: a trigger while its build flag is set is dropped.
            wait_for_snapshot_metric(&harness, applied).await;
            direct_log_store(&harness)
                .purge(applied)
                .await
                .expect("purge cycle");
            let wal_len = fs::metadata(dir.path().join("root-range/commit.wal"))
                .await
                .expect("wal metadata")
                .len();
            let state_len = fs::metadata(dir.path().join("root-range/raft-state.json"))
                .await
                .expect("state metadata")
                .len();
            assert!(wal_len < 8192, "cycle {cycle}: wal bounded at {wal_len}");
            assert!(
                state_len < 65_536,
                "cycle {cycle}: raft state bounded at {state_len}"
            );
            assert_eq!(harness.published_prefix().records, 3 + cycle);
        }
        let pinned_before = harness
            .applied_semantic_snapshot()
            .await
            .expect("applied snapshot after cycles");
        assert_eq!(pinned_before.replay().count, 12);
        assert_eq!(
            pinned_before.replay().tail(),
            Some((TransactionId(109), LogicalTimestamp(209)))
        );
        harness.shutdown().await.expect("shutdown");
        let reopened = start_single_node_snapshot_harness(dir.path()).await;
        let recovered = reopened
            .applied_semantic_snapshot()
            .await
            .expect("recovered applied snapshot");
        assert_snapshot_replay_eq(recovered.replay(), pinned_before.replay());
        reopened.shutdown().await.expect("shutdown reopened");
    }

    // -------------------------------------------------------------------------
    // Lot 09b P2 regressions & Lot 09e Transfer and Install (multi-node) tests
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn case3_already_covered_clears_watchdog_pending_and_wakes_notify() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        let ls = harness.published_prefix().last_applied.expect("applied");
        harness.trigger_snapshot_until(ls).await;
        // Wait for the forwarder to drain the completed slot so Case 3 runs.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while harness.store.has_completed_snapshot().await {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("completed slot drained");

        {
            let mut state = harness.store.state.0.lock().await;
            state.watchdog_pending = true;
        }
        let notified = harness.store.watchdog_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let mut sm = harness.store.clone();
        assert!(
            sm.try_create_snapshot_builder(false).await.is_none(),
            "already-covered prefix returns None"
        );
        assert!(
            !harness.store.state.0.lock().await.watchdog_pending,
            "already_covered preflight must clear watchdog_pending"
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), notified)
            .await
            .expect("already_covered preflight must wake watchdog_notify");
        harness.shutdown().await.expect("shutdown");
    }

    #[test]
    fn snapshot_forwarder_backoff_grows_on_fatal_and_polls_less_while_idle() {
        assert_eq!(
            snapshot_forwarder_backoff(true, 0),
            std::time::Duration::from_millis(2)
        );
        assert!(
            snapshot_forwarder_backoff(false, 0) >= std::time::Duration::from_millis(200),
            "idle forwarder must poll less frequently than 25ms"
        );
        let b1 = snapshot_forwarder_backoff(true, 1);
        let b2 = snapshot_forwarder_backoff(true, 2);
        let b3 = snapshot_forwarder_backoff(true, 3);
        let b4 = snapshot_forwarder_backoff(true, 4);
        let b5 = snapshot_forwarder_backoff(true, 5);
        assert!(b1 >= std::time::Duration::from_millis(50));
        assert!(b2 > b1 && b3 > b2 && b4 > b3 && b5 >= b4);
        assert!(b5 <= std::time::Duration::from_secs(1));
    }

    struct ThreeNodeCluster {
        _dir: tempfile::TempDir,
        node_dirs: [PathBuf; 3],
        members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
        addrs: [SocketAddr; 3],
        nodes: [Option<Arc<RootRangeRaftHarness>>; 3],
        servers: [Option<tokio::task::JoinHandle<()>>; 3],
    }

    impl ThreeNodeCluster {
        async fn start_with_gates(gates: [SnapshotGates; 3], chunk_bytes: usize) -> Self {
            let dir = tempfile::tempdir().expect("create cluster tempdir");
            let mut listeners = Vec::new();
            for _ in 0..3 {
                listeners.push(
                    TcpListener::bind("127.0.0.1:0")
                        .await
                        .expect("bind peer listener"),
                );
            }
            let addrs: [SocketAddr; 3] = [
                listeners[0].local_addr().unwrap(),
                listeners[1].local_addr().unwrap(),
                listeners[2].local_addr().unwrap(),
            ];
            let members: BTreeMap<OpenDbRaftNodeId, BasicNode> = addrs
                .iter()
                .enumerate()
                .map(|(id, addr)| (id as u64, BasicNode::new(addr.to_string())))
                .collect();
            let node_dirs: [PathBuf; 3] = [
                dir.path().join("node-0"),
                dir.path().join("node-1"),
                dir.path().join("node-2"),
            ];
            let mut nodes: [Option<Arc<RootRangeRaftHarness>>; 3] = [None, None, None];
            let mut servers: [Option<tokio::task::JoinHandle<()>>; 3] = [None, None, None];
            for (id, listener) in listeners.into_iter().enumerate() {
                let harness = Arc::new(
                    RootRangeRaftHarness::new_with_snapshot_gates(
                        id as u64,
                        &node_dirs[id],
                        members.clone(),
                        gates[id],
                    )
                    .await
                    .expect("start cluster node"),
                );
                harness.set_snapshot_chunk_bytes(chunk_bytes);
                if id != 0 {
                    // Keep node 0 as the sole campaigning node so parallel test
                    // CPU load cannot cause spurious follower elections mid-transfer.
                    harness.raft.runtime_config().elect(false);
                }
                let serve_node = Arc::clone(&harness);
                servers[id] = Some(tokio::spawn(async move {
                    let _ = serve_node.serve_peer_rpc_with_listener(listener).await;
                }));
                nodes[id] = Some(harness);
            }
            nodes[0]
                .as_ref()
                .unwrap()
                .initialize_cluster()
                .await
                .expect("initialize 3-node cluster");
            Self {
                _dir: dir,
                node_dirs,
                members,
                addrs,
                nodes,
                servers,
            }
        }

        fn node(&self, id: usize) -> Arc<RootRangeRaftHarness> {
            Arc::clone(self.nodes[id].as_ref().expect("node running"))
        }

        async fn wait_for_leader(&self) -> usize {
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                loop {
                    for (id, slot) in self.nodes.iter().enumerate() {
                        if let Some(node) = slot
                            && node.as_leader_id().is_ok()
                        {
                            return id;
                        }
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("3-node cluster elects a leader")
        }

        async fn submit_record(&self, record: CommitRecord) {
            // Under parallel test CPU load, OpenRaft 0.10.2 can momentarily
            // reject `client_write` with `ForwardReason::LeaseExpired`
            // (`NotLeader { leader_id: None, .. }`) before appending anything
            // if a heartbeat was briefly delayed. Retry until the leader lease
            // refreshes.
            let deadline = Instant::now() + std::time::Duration::from_secs(15);
            loop {
                let leader_id = self.wait_for_leader().await;
                let leader = self.node(leader_id);
                match leader
                    .submit(RootRangeCommand {
                        records: vec![record.clone()],
                        base_records: None,
                    })
                    .await
                {
                    Ok(response) => {
                        assert_eq!(response, RootRangeResponse::Applied);
                        return;
                    }
                    Err(OpenDbError::NotLeader { .. }) if Instant::now() < deadline => {
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                    Err(err) => panic!("submit cluster snapshot test record: {err}"),
                }
            }
        }

        async fn stop_node(&mut self, id: usize) {
            if let Some(handle) = self.servers[id].take() {
                handle.abort();
                let _ = handle.await;
            }
            if let Some(node) = self.nodes[id].take() {
                let _ = node.shutdown().await;
            }
        }

        async fn restart_node_unserved(
            &mut self,
            id: usize,
            gates: SnapshotGates,
            chunk_bytes: usize,
        ) -> TcpListener {
            let listener = TcpListener::bind(self.addrs[id])
                .await
                .expect("rebind follower peer listener");
            let harness = Arc::new(
                RootRangeRaftHarness::new_with_snapshot_gates(
                    id as u64,
                    &self.node_dirs[id],
                    self.members.clone(),
                    gates,
                )
                .await
                .expect("restart cluster node"),
            );
            harness.set_snapshot_chunk_bytes(chunk_bytes);
            if id != 0 {
                harness.raft.runtime_config().elect(false);
            }
            self.nodes[id] = Some(harness);
            listener
        }

        fn start_node_server(&mut self, id: usize, listener: TcpListener) {
            let serve_node = self.node(id);
            self.servers[id] = Some(tokio::spawn(async move {
                let _ = serve_node.serve_peer_rpc_with_listener(listener).await;
            }));
        }

        async fn restart_node(&mut self, id: usize, gates: SnapshotGates, chunk_bytes: usize) {
            let listener = self.restart_node_unserved(id, gates, chunk_bytes).await;
            self.start_node_server(id, listener);
        }

        async fn shutdown_all(&mut self) {
            for id in 0..3 {
                self.stop_node(id).await;
            }
        }
    }

    async fn wait_for_applied_index(node: &RootRangeRaftHarness, target_index: u64) {
        let mut rx = node.published.clone();
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                if rx
                    .borrow_and_update()
                    .last_applied
                    .is_some_and(|id| id.index >= target_index)
                {
                    return;
                }
                if rx.changed().await.is_err() {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "node {} did not reach applied index {target_index} (at {:?})",
                node.node_id,
                node.published_prefix().last_applied
            )
        });
    }

    async fn wait_for_purge_point(node: &RootRangeRaftHarness, expected: RootRangeLogId) {
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                if node
                    .purged_log_id_fixture()
                    .await
                    .is_some_and(|purged| purged >= expected)
                {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("purge point did not advance");
    }

    /// Helper: build a valid ODS1 snapshot file on disk from a given replay +
    /// header inputs, returning its raw bytes and trailer CRC32.
    fn encode_test_snapshot_bytes(
        last_log_id: RootRangeLogId,
        last_membership: StoredMembershipOf<RootRangeTypeConfig>,
        bootstrap_replica_node_ids: &[OpenDbRaftNodeId],
        builder_node_id: u64,
        replay: &SemanticReplay,
    ) -> (Vec<u8>, u32) {
        let mut bytes = Vec::new();
        snapshot::encode(
            &snapshot::SnapshotSource {
                last_log_id,
                last_membership,
                bootstrap_replica_node_ids,
                builder_node_id,
                replay,
            },
            &mut bytes,
        )
        .expect("encode test snapshot");
        let crc = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
        (bytes, crc)
    }

    /// Helper: send a raw binary snapshot transfer over TCP and return the
    /// final `BinarySnapshotAck` (or error if the receiver closed/rejected).
    async fn send_raw_binary_snapshot(
        addr: SocketAddr,
        header: BinarySnapshotHeader,
        bytes: &[u8],
        chunk_size: usize,
    ) -> OpenDbResult<BinarySnapshotAck> {
        let mut stream = TcpStream::connect(addr)
            .await
            .map_err(|err| OpenDbError::Storage(err.to_string()))?;
        stream
            .write_all(&[BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION])
            .await
            .map_err(|err| OpenDbError::Storage(err.to_string()))?;
        let header_payload = serde_json::to_vec(&header).unwrap();
        write_binary_snapshot_frame(&mut stream, BINARY_SNAPSHOT_KIND_HEADER, &header_payload)
            .await?;
        stream
            .flush()
            .await
            .map_err(|err| OpenDbError::Storage(err.to_string()))?;
        let ack = read_binary_snapshot_ack(&mut stream).await?;
        if ack.vote > header.vote {
            return Ok(ack);
        }
        let mut offset = 0usize;
        let mut last_ack = ack;
        while offset < bytes.len() {
            let end = (offset + chunk_size).min(bytes.len());
            write_binary_snapshot_chunk(&mut stream, offset as u64, &bytes[offset..end]).await?;
            stream
                .flush()
                .await
                .map_err(|err| OpenDbError::Storage(err.to_string()))?;
            last_ack = read_binary_snapshot_ack(&mut stream).await?;
            offset = end;
        }
        Ok(last_ack)
    }

    #[tokio::test]
    async fn three_node_partitioned_follower_catches_up_by_snapshot_and_resumes_suffix() {
        let mut cluster =
            ThreeNodeCluster::start_with_gates([SnapshotGates::enabled(); 3], 256).await;
        let leader_id = cluster.wait_for_leader().await;
        let follower_id = (leader_id + 1) % 3;
        let leader = cluster.node(leader_id);

        // Initial schema + row replicated to all 3 nodes.
        cluster
            .submit_record(CommitRecord::root_bootstrap(vec![0, 1, 2]))
            .await;
        cluster.submit_record(snapshot_create_record(1, 10)).await;
        cluster
            .submit_record(snapshot_insert_record(2, 11, 1))
            .await;
        let synced_index = leader.published_prefix().last_applied.unwrap().index;
        wait_for_applied_index(&cluster.node(follower_id), synced_index).await;

        // Partition follower by stopping it, then advance the remaining quorum
        // past a snapshot and purge point, plus suffix records after L_s.
        cluster.stop_node(follower_id).await;
        let mut floor_inside_snapshot = None;
        for row_id in 2..=6i64 {
            cluster
                .submit_record(snapshot_insert_record(
                    1 + row_id as u64,
                    10 + row_id as u64,
                    row_id,
                ))
                .await;
            if row_id == 4 {
                floor_inside_snapshot = leader.published_prefix().last_applied;
            }
        }
        let floor_inside_snapshot = floor_inside_snapshot.expect("recorded floor inside snapshot");
        let ls = leader.published_prefix().last_applied.expect("L_s");
        leader.trigger_snapshot_until(ls).await;
        trigger_purge_until(&leader, ls.index).await;

        // Write suffix entries after L_s so both snapshot + suffix resume are proven.
        cluster
            .submit_record(snapshot_insert_record(20, 30, 7))
            .await;
        cluster
            .submit_record(snapshot_insert_record(21, 31, 8))
            .await;
        let post_suffix_index = leader.published_prefix().last_applied.unwrap().index;

        // Restart follower (heal partition); pin an old read BEFORE install
        // completes (Rule S-4) and wait for the session floor covered by the
        // snapshot (§8.5(a)).
        cluster
            .restart_node(follower_id, SnapshotGates::enabled(), 256)
            .await;
        let follower = cluster.node(follower_id);
        let pinned_pre_install = follower
            .applied_semantic_snapshot()
            .await
            .expect("pin pre-install view");
        let pre_install_count = pinned_pre_install.replay().count;

        let floor_wait = follower.wait_for_applied(
            floor_inside_snapshot,
            Instant::now() + std::time::Duration::from_secs(15),
        );
        floor_wait
            .await
            .expect("session floor covered by installed snapshot must release");
        wait_for_applied_index(&follower, post_suffix_index).await;

        assert!(
            follower.snapshot_transfer_bytes_received() > 0,
            "follower must have received binary snapshot bytes"
        );
        assert!(
            leader.snapshot_transfer_bytes_sent() > 0,
            "leader must have sent binary snapshot bytes"
        );
        // Rule S-4: the pinned old Arc still observes its pre-install snapshot.
        assert_eq!(pinned_pre_install.replay().count, pre_install_count);

        // Final SQL state matches leader exactly.
        let leader_view = leader.applied_semantic_snapshot().await.unwrap();
        let follower_view = follower.applied_semantic_snapshot().await.unwrap();
        assert_snapshot_replay_eq(follower_view.replay(), leader_view.replay());

        // Suffix replication resumes seamlessly after install.
        cluster
            .submit_record(snapshot_insert_record(22, 32, 9))
            .await;
        let current_leader = cluster.node(cluster.wait_for_leader().await);
        let final_index = current_leader
            .published_prefix()
            .last_applied
            .unwrap()
            .index;
        wait_for_applied_index(&follower, final_index).await;
        assert_snapshot_replay_eq(
            follower.applied_semantic_snapshot().await.unwrap().replay(),
            current_leader
                .applied_semantic_snapshot()
                .await
                .unwrap()
                .replay(),
        );

        cluster.shutdown_all().await;
    }

    #[tokio::test]
    async fn builds_off_follower_installs_snapshot_and_survives_queued_purge() {
        // Rule S-7 second mode + r3 purge fix (§§2.5, 7.2, 9.2, 10.1):
        // follower runs with `snapshots_permitted = true, snapshot_build_enabled = false`.
        // Local builds stay disabled, yet after installing a snapshot from the
        // leader, openraft's unconditionally queued `purge(L_s)` MUST succeed
        // and the node must keep applying suffix writes.
        let mut cluster = ThreeNodeCluster::start_with_gates(
            [
                SnapshotGates::enabled(),
                SnapshotGates::enabled(),
                SnapshotGates::install_only(),
            ],
            256,
        )
        .await;
        let leader_id = cluster.wait_for_leader().await;
        assert_eq!(leader_id, 0);
        let leader = cluster.node(leader_id);
        let follower = cluster.node(2);

        cluster
            .submit_record(CommitRecord::root_bootstrap(vec![0, 1, 2]))
            .await;
        cluster.submit_record(snapshot_create_record(1, 10)).await;
        cluster
            .submit_record(snapshot_insert_record(2, 11, 1))
            .await;
        wait_for_applied_index(
            &follower,
            leader.published_prefix().last_applied.unwrap().index,
        )
        .await;

        // Prove local builds are suppressed when `snapshot_build_enabled == false`.
        follower.trigger_snapshot().await.expect("trigger ignored");
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        assert!(
            follower
                .store
                .state
                .0
                .lock()
                .await
                .current_snapshot
                .is_none(),
            "builds-off node must not build local snapshots"
        );

        // Partition node 2 past leader's snapshot + purge point.
        cluster.stop_node(2).await;
        for row_id in 2..=5i64 {
            cluster
                .submit_record(snapshot_insert_record(
                    1 + row_id as u64,
                    10 + row_id as u64,
                    row_id,
                ))
                .await;
        }
        let ls = leader.published_prefix().last_applied.expect("L_s");
        leader.trigger_snapshot_until(ls).await;
        trigger_purge_until(&leader, ls.index).await;

        // Heal node 2 STILL in `install_only()` (builds off) mode.
        cluster
            .restart_node(2, SnapshotGates::install_only(), 256)
            .await;
        let follower = cluster.node(2);
        wait_for_applied_index(&follower, ls.index).await;
        // Openraft's queued `purge(L_s)` must succeed on the builds-off node!
        wait_for_purge_point(&follower, ls).await;
        assert!(
            !follower.store.state.0.lock().await.apply_failed,
            "builds-off node must stay healthy after install-driven purge"
        );

        // Node 2 continues applying new suffix writes cleanly.
        cluster
            .submit_record(snapshot_insert_record(30, 40, 10))
            .await;
        let after_install = leader.published_prefix().last_applied.unwrap().index;
        wait_for_applied_index(&follower, after_install).await;
        assert_snapshot_replay_eq(
            follower.applied_semantic_snapshot().await.unwrap().replay(),
            leader.applied_semantic_snapshot().await.unwrap().replay(),
        );

        cluster.shutdown_all().await;
    }

    #[tokio::test]
    async fn install_crash_matrix_mid_transfer_i2_i4_1_i4_2_and_hand_built_zero_old_wal() {
        // Build a reference snapshot at L_s on a leader node to reuse across
        // each isolated crash cell on a follower.
        let leader_dir = tempfile::tempdir().expect("leader tempdir");
        let leader = start_single_node_snapshot_harness(leader_dir.path()).await;
        submit_snapshot_record(&leader, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&leader, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(2, 11, 1)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(3, 12, 2)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(4, 13, 3)).await;
        let ls = leader.published_prefix().last_applied.expect("L_s");
        let ls_membership = leader.store.state.0.lock().await.last_membership.clone();
        let ls_replay = leader
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let (snap_bytes, snap_crc) =
            encode_test_snapshot_bytes(ls, ls_membership.clone(), &[0], 0, &ls_replay);
        let snap_meta = RootRangeSnapshotMeta {
            last_log_id: Some(ls),
            last_membership: ls_membership,
        };
        leader.shutdown().await.expect("shutdown leader");

        // Helper: prepare a fresh follower with 2 applied records (WAL non-empty,
        // `last_applied.index < ls.index`) and return its tempdir + pre-install replay.
        let setup_follower = || async {
            let dir = tempfile::tempdir().expect("follower tempdir");
            let follower = start_single_node_snapshot_harness(dir.path()).await;
            submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
            let pre_replay = follower
                .applied_semantic_snapshot()
                .await
                .unwrap()
                .replay()
                .clone();
            let pre_last = follower.published_prefix().last_applied.unwrap();
            let pre_wal_len = follower.published_prefix().wal_len;
            assert!(pre_wal_len > 0);
            assert!(pre_last.index < ls.index);
            (dir, follower, pre_replay, pre_last, pre_wal_len)
        };

        let make_staging_file = |dir: &Path| {
            let staging =
                temp_state_path(&snapshot_generation_path(&dir.join("root-range"), ls.index));
            std::fs::write(&staging, &snap_bytes).expect("write staging");
            staging
        };

        // Cell 1: kill mid-transfer (partial chunks + orphan .odsn.tmp) -> restart
        // reclaims staging orphan and preserves old state cleanly.
        {
            let (dir, follower, pre_replay, pre_last, _) = setup_follower().await;
            follower.raft.runtime_config().elect(false);
            let follower = Arc::new(follower);
            let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream
                .write_all(&[BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION])
                .await
                .unwrap();
            let header = BinarySnapshotHeader {
                transfer_id: "mid-kill-1".to_owned(),
                vote: RootRangeVote::new_committed(9, 1),
                meta: snap_meta.clone(),
                total_len: snap_bytes.len() as u64,
                file_crc32: snap_crc,
            };
            write_binary_snapshot_frame(
                &mut stream,
                BINARY_SNAPSHOT_KIND_HEADER,
                &serde_json::to_vec(&header).unwrap(),
            )
            .await
            .unwrap();
            stream.flush().await.unwrap();
            let _ = read_binary_snapshot_ack(&mut stream).await.unwrap();
            // Send first half only, then drop connection abruptly.
            let half = snap_bytes.len() / 2;
            write_binary_snapshot_chunk(&mut stream, 0, &snap_bytes[..half])
                .await
                .unwrap();
            stream.flush().await.unwrap();
            let _ = read_binary_snapshot_ack(&mut stream).await.unwrap();
            drop(stream);
            // Also plant an orphan `.odsn.tmp` as if the receiver process had died
            // before its EOF cleanup ran.
            let orphan_tmp = make_staging_file(dir.path());
            follower.shutdown().await.unwrap();

            let reopened = RootRangeRaftHarness::new_single_node(0, dir.path())
                .await
                .expect("reopen follower");
            assert!(
                !orphan_tmp.exists(),
                "R3' must reclaim mid-transfer .odsn.tmp"
            );
            assert_eq!(reopened.published_prefix().last_applied, Some(pre_last));
            assert_snapshot_replay_eq(
                reopened.applied_semantic_snapshot().await.unwrap().replay(),
                &pre_replay,
            );
            reopened.shutdown().await.unwrap();
        }

        // Cell 2: crash right after I2 (generation durable, raft-state untouched).
        {
            let (dir, follower, pre_replay, pre_last, _) = setup_follower().await;
            follower.set_install_test_crash_stage(1);
            let staging = make_staging_file(dir.path());
            let mut sm = follower.store.clone();
            let err = sm
                .install_snapshot(
                    &snap_meta,
                    SnapshotFile::from_staging(fs::File::open(&staging).await.unwrap(), staging),
                )
                .await
                .expect_err("injected crash after I2");
            assert!(err.to_string().contains("I2"));
            let gen_path = snapshot_generation_path(&dir.path().join("root-range"), ls.index);
            assert!(gen_path.exists(), "I2 made the generation durable");
            follower.shutdown().await.unwrap();

            let reopened = RootRangeRaftHarness::new_single_node(0, dir.path())
                .await
                .expect("reopen follower");
            assert!(
                !gen_path.exists(),
                "R3' must reclaim unselected generation from I2 crash"
            );
            assert_eq!(reopened.published_prefix().last_applied, Some(pre_last));
            assert_snapshot_replay_eq(
                reopened.applied_semantic_snapshot().await.unwrap().replay(),
                &pre_replay,
            );
            reopened.shutdown().await.unwrap();
        }

        // Cell 3: crash right after I4.1 (pending_snapshot_install persisted, old WAL intact).
        {
            let (dir, follower, pre_replay, pre_last, pre_wal_len) = setup_follower().await;
            follower.set_install_test_crash_stage(2);
            let staging = make_staging_file(dir.path());
            let mut sm = follower.store.clone();
            let err = sm
                .install_snapshot(
                    &snap_meta,
                    SnapshotFile::from_staging(fs::File::open(&staging).await.unwrap(), staging),
                )
                .await
                .expect_err("injected crash after I4.1");
            assert!(err.to_string().contains("I4.1"));
            let raw: serde_json::Value = serde_json::from_slice(
                &std::fs::read(dir.path().join("root-range").join(RAFT_STORE_FILE)).unwrap(),
            )
            .unwrap();
            assert!(raw.get("pending_snapshot_install").is_some());
            assert_eq!(
                std::fs::metadata(dir.path().join("root-range").join("commit.wal"))
                    .unwrap()
                    .len(),
                pre_wal_len
            );
            follower.shutdown().await.unwrap();

            let reopened = RootRangeRaftHarness::new_single_node(0, dir.path())
                .await
                .expect("reopen follower");
            assert_eq!(reopened.published_prefix().last_applied, Some(pre_last));
            assert_eq!(
                reopened.published_prefix().wal_generation,
                1,
                "R0'(a) old_wal_len arm must not bump wal_generation"
            );
            assert_snapshot_replay_eq(
                reopened.applied_semantic_snapshot().await.unwrap().replay(),
                &pre_replay,
            );
            let after: serde_json::Value = serde_json::from_slice(
                &std::fs::read(dir.path().join("root-range").join(RAFT_STORE_FILE)).unwrap(),
            )
            .unwrap();
            assert!(after.get("pending_snapshot_install").is_none());
            reopened.shutdown().await.unwrap();
        }

        // Cell 4: crash right after I4.2 (empty WAL renamed, closing persist missing).
        // Also verifies fail-before-mutation if the snapshot file is corrupt, then
        // verifies full adoption once the snapshot file is intact.
        {
            let (dir, follower, _pre_replay, _pre_last, _) = setup_follower().await;
            follower.set_install_test_crash_stage(3);
            let staging = make_staging_file(dir.path());
            let mut sm = follower.store.clone();
            let err = sm
                .install_snapshot(
                    &snap_meta,
                    SnapshotFile::from_staging(fs::File::open(&staging).await.unwrap(), staging),
                )
                .await
                .expect_err("injected crash after I4.2");
            assert!(err.to_string().contains("I4.2"));
            let state_file = dir.path().join("root-range").join(RAFT_STORE_FILE);
            let wal_file = dir.path().join("root-range").join("commit.wal");
            let gen_path = snapshot_generation_path(&dir.path().join("root-range"), ls.index);
            assert_eq!(std::fs::metadata(&wal_file).unwrap().len(), 0);
            follower.shutdown().await.unwrap();

            // Corrupt snapshot file before restart: R0'(a) must NOT persist
            // before R1'(a) validates, leaving state + WAL byte-identical.
            let saved_state_bytes = std::fs::read(&state_file).unwrap();
            let saved_gen_bytes = std::fs::read(&gen_path).unwrap();
            let mut corrupted = saved_gen_bytes.clone();
            let last_idx = corrupted.len() - 1;
            corrupted[last_idx] ^= 0xFF;
            std::fs::write(&gen_path, &corrupted).unwrap();
            assert!(
                RootRangeRaftStore::open(RootRange::new(dir.path()), dir.path())
                    .await
                    .is_err(),
                "corrupt snapshot under pending_snapshot_install must fail startup"
            );
            assert_eq!(
                std::fs::read(&state_file).unwrap(),
                saved_state_bytes,
                "R0'(a) must not mutate raft-state.json before R1'(a) validates"
            );
            assert_eq!(std::fs::metadata(&wal_file).unwrap().len(), 0);

            // Restore valid snapshot file -> R0'(a) adopts the install cleanly.
            std::fs::write(&gen_path, &saved_gen_bytes).unwrap();
            let reopened = RootRangeRaftHarness::new_single_node(0, dir.path())
                .await
                .expect("reopen follower");
            assert_eq!(reopened.published_prefix().last_applied, Some(ls));
            assert_eq!(reopened.published_prefix().wal_len, 0);
            assert_eq!(reopened.published_prefix().wal_generation, 2);
            assert_eq!(reopened.purged_log_id_fixture().await, Some(ls));
            assert_snapshot_replay_eq(
                reopened.applied_semantic_snapshot().await.unwrap().replay(),
                &ls_replay,
            );
            let after: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&state_file).unwrap()).unwrap();
            assert!(after.get("pending_snapshot_install").is_none());
            reopened.shutdown().await.unwrap();
        }

        // Cell 5: hand-built `pending_snapshot_install` with `old_wal_len == 0`
        // resolves via the `old_wal_len` arm (old state preserved, §8.6 R0'(a)).
        {
            let dir = tempfile::tempdir().expect("zero-old-wal tempdir");
            let follower = start_single_node_snapshot_harness(dir.path()).await;
            // Fresh initialized node has only membership (index 0) and leader
            // blank (index 1) entries (no normal records, W == 0). Wait for
            // index 1 so reopen cannot advance `last_applied` past `pre_last`
            // by applying the already-committed blank entry.
            wait_for_applied_index(&follower, 1).await;
            let state_file = dir.path().join("root-range").join(RAFT_STORE_FILE);
            follower.shutdown().await.unwrap();
            let pre_last = follower.published_prefix().last_applied.unwrap();
            assert_eq!(follower.published_prefix().wal_len, 0);

            let mut doc: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&state_file).unwrap()).unwrap();
            doc["version"] = serde_json::json!(3);
            doc["wal_generation"] = serde_json::json!(1);
            doc["pending_snapshot_install"] = serde_json::json!({
                "meta": snap_meta,
                "snapshot_base": {
                    "generation_index": ls.index,
                    "applied_normal_count": ls_replay.count as u64,
                    "wal_abs_offset": 0,
                    "tail_tx_id": ls_replay.tail().map(|(t, _)| t.0),
                    "tail_ts": ls_replay.tail().map(|(_, ts)| ts.0),
                    "last_split": ls_replay.last_split(),
                    "last_merge": ls_replay.last_merge(),
                    "next_table_generation": ls_replay.projection().last_table_generation(),
                    "bootstrap_replica_node_ids": [0],
                },
                "old_wal_len": 0,
            });
            std::fs::write(&state_file, serde_json::to_vec(&doc).unwrap()).unwrap();

            let reopened = RootRangeRaftHarness::new_single_node(0, dir.path())
                .await
                .expect("reopen follower");
            assert_eq!(reopened.published_prefix().last_applied, Some(pre_last));
            assert_eq!(reopened.published_prefix().wal_generation, 1);
            reopened.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn install_clears_completed_slot_and_retires_prior_generation_preserving_held_loan() {
        // Build L_2 snapshot bytes from a separate leader.
        let leader_dir = tempfile::tempdir().expect("leader tempdir");
        let leader = start_single_node_snapshot_harness(leader_dir.path()).await;
        submit_snapshot_record(&leader, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&leader, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(2, 11, 1)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(3, 12, 2)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(4, 13, 3)).await;
        let l2 = leader.published_prefix().last_applied.unwrap();
        let l2_membership = leader.store.state.0.lock().await.last_membership.clone();
        let l2_replay = leader
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let (l2_bytes, _) =
            encode_test_snapshot_bytes(l2, l2_membership.clone(), &[0], 0, &l2_replay);
        let l2_meta = RootRangeSnapshotMeta {
            last_log_id: Some(l2),
            last_membership: l2_membership,
        };
        leader.shutdown().await.unwrap();

        // Follower builds local snapshot L_1, holds a loan via `get_current_snapshot`,
        // and also has a populated `completed_snapshot` slot.
        let dir = tempfile::tempdir().expect("follower tempdir");
        let follower = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
        let l1 = follower.published_prefix().last_applied.unwrap();
        follower.trigger_snapshot_until(l1).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while follower.store.has_completed_snapshot().await {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("initial completed slot drained");

        let mut sm = follower.store.clone();
        let mut held_loan = sm
            .get_current_snapshot()
            .await
            .expect("get_current_snapshot")
            .expect("L_1 selected");
        let l1_path = snapshot_generation_path(&dir.path().join("root-range"), l1.index);
        assert!(l1_path.exists());

        // Populate a stale completed_snapshot slot and arm a drained waiter.
        {
            let mut state = follower.store.state.0.lock().await;
            state.completed_snapshot = Some(CompletedSnapshot {
                meta: held_loan.meta.clone(),
                generation_index: l1.index,
            });
        }
        let drained = follower.store.completed_drained.notified();
        tokio::pin!(drained);
        drained.as_mut().enable();

        let staging = temp_state_path(&snapshot_generation_path(
            &dir.path().join("root-range"),
            l2.index,
        ));
        std::fs::write(&staging, &l2_bytes).unwrap();
        sm.install_snapshot(
            &l2_meta,
            SnapshotFile::from_staging(fs::File::open(&staging).await.unwrap(), staging),
        )
        .await
        .expect("install L_2");

        // Completed slot cleared and forwarder notified.
        assert!(
            follower
                .store
                .state
                .0
                .lock()
                .await
                .completed_snapshot
                .is_none(),
            "install must clear any populated completed_snapshot slot"
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), drained)
            .await
            .expect("install must fire completed_drained");

        // Prior generation L_1 stays on disk and readable through the held loan!
        assert!(
            l1_path.exists(),
            "retired prior generation must not be unlinked while a loan is held"
        );
        let mut buf = Vec::new();
        held_loan
            .snapshot
            .read_to_end(&mut buf)
            .await
            .expect("held loan remains readable after install");
        assert!(buf.starts_with(b"ODS1"));

        // Drop the loan; the next selection sweep unlinks the retired file.
        drop(held_loan);
        let retired = {
            let mut state = follower.store.state.0.lock().await;
            reap_retired_generations(&mut state)
        };
        assert_eq!(retired, vec![l1_path.clone()]);
        unlink_retired_generations(retired).await;
        assert!(!l1_path.exists(), "drained prior generation unlinked");

        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn install_i2_overwrites_same_index_different_term_residue_and_keeps_lent_same_id() {
        let leader_dir = tempfile::tempdir().expect("leader tempdir");
        let leader = start_single_node_snapshot_harness(leader_dir.path()).await;
        submit_snapshot_record(&leader, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&leader, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(2, 11, 1)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(3, 12, 2)).await;
        let ls = leader.published_prefix().last_applied.unwrap();
        let ls_membership = leader.store.state.0.lock().await.last_membership.clone();
        let ls_replay = leader
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        leader.shutdown().await.unwrap();

        let ls_term2 = RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(ls.leader_id.term + 5, 0),
            ls.index,
        );
        let (term2_bytes_builder_1, _) =
            encode_test_snapshot_bytes(ls_term2, ls_membership.clone(), &[0], 1, &ls_replay);
        let (term2_bytes_builder_777, _) =
            encode_test_snapshot_bytes(ls_term2, ls_membership.clone(), &[0], 777, &ls_replay);
        assert_ne!(term2_bytes_builder_1, term2_bytes_builder_777);

        let ls_term1 = RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(ls.leader_id.term, 0),
            ls.index,
        );
        let (term1_residue_bytes, _) =
            encode_test_snapshot_bytes(ls_term1, ls_membership.clone(), &[0], 99, &ls_replay);

        let term2_meta = RootRangeSnapshotMeta {
            last_log_id: Some(ls_term2),
            last_membership: ls_membership.clone(),
        };

        // Subcase A: same-index different-term residue on disk MUST be overwritten.
        {
            let dir = tempfile::tempdir().expect("overwrite tempdir");
            let follower = start_single_node_snapshot_harness(dir.path()).await;
            submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
            let gen_path = snapshot_generation_path(&dir.path().join("root-range"), ls.index);
            std::fs::write(&gen_path, &term1_residue_bytes).unwrap();

            let staging = temp_state_path(&gen_path);
            std::fs::write(&staging, &term2_bytes_builder_1).unwrap();
            {
                let mut state = follower.store.state.0.lock().await;
                state.vote = Some(RootRangeVote::new_committed(ls_term2.leader_id.term, 0));
            }
            let mut sm = follower.store.clone();
            sm.install_snapshot(
                &term2_meta,
                SnapshotFile::from_staging(fs::File::open(&staging).await.unwrap(), staging),
            )
            .await
            .expect("install overwrites different-term residue");
            assert_eq!(
                std::fs::read(&gen_path).unwrap(),
                term2_bytes_builder_1,
                "same-index different-term residue must be overwritten with verified term-2 bytes"
            );
            follower.shutdown().await.unwrap();

            // Restart must succeed against the overwritten term-2 file.
            let reopened = RootRangeRaftHarness::new_single_node(0, dir.path())
                .await
                .expect("reopen follower");
            assert_eq!(reopened.published_prefix().last_applied, Some(ls_term2));
            reopened.shutdown().await.unwrap();
        }

        // Subcase B: actively lent (`loans > 0`) same-full-ID file on disk MUST be kept.
        {
            let dir = tempfile::tempdir().expect("keep lent tempdir");
            let follower = start_single_node_snapshot_harness(dir.path()).await;
            submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
            let gen_path = snapshot_generation_path(&dir.path().join("root-range"), ls.index);
            std::fs::write(&gen_path, &term2_bytes_builder_777).unwrap();

            // Register the same-full-ID file with an active loan.
            let _held_loan = {
                let mut state = follower.store.state.0.lock().await;
                let generation = SnapshotGeneration {
                    meta: term2_meta.clone(),
                    path: gen_path.clone(),
                    loans: Arc::new(AtomicUsize::new(0)),
                    bytes: term2_bytes_builder_777.len() as u64,
                };
                let loan = generation.lend().expect("lend existing same-ID file");
                state.snapshot_generations.insert(ls.index, generation);
                loan
            };

            let staging = temp_state_path(&gen_path);
            std::fs::write(&staging, &term2_bytes_builder_1).unwrap();
            {
                let mut state = follower.store.state.0.lock().await;
                state.vote = Some(RootRangeVote::new_committed(ls_term2.leader_id.term, 0));
            }
            let mut sm = follower.store.clone();
            sm.install_snapshot(
                &term2_meta,
                SnapshotFile::from_staging(
                    fs::File::open(&staging).await.unwrap(),
                    staging.clone(),
                ),
            )
            .await
            .expect("install keeps lent same-ID file");
            assert!(
                !staging.exists(),
                "duplicate staging file must be deleted when keeping lent file"
            );
            assert_eq!(
                std::fs::read(&gen_path).unwrap(),
                term2_bytes_builder_777,
                "lent same-full-ID generation file must be kept untouched"
            );
            follower.shutdown().await.unwrap();
        }

        // Subcase C (P2-3): an actively lent file whose `last_log_id`
        // matches `term2_meta` but whose selection-pinned header fields
        // (`applied_normal_count`, `tail_tx_id`/`tail_ts`) disagree with
        // the received snapshot MUST be overwritten so startup R1'(a)
        // header-vs-base pinning succeeds on restart.
        {
            let mismatch_dir = tempfile::tempdir().expect("mismatch replay tempdir");
            let mismatch_leader = start_single_node_snapshot_harness(mismatch_dir.path()).await;
            submit_snapshot_record(&mismatch_leader, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&mismatch_leader, snapshot_create_record(1, 10)).await;
            let shorter_replay = mismatch_leader
                .applied_semantic_snapshot()
                .await
                .unwrap()
                .replay()
                .clone();
            mismatch_leader.shutdown().await.unwrap();
            assert_ne!(shorter_replay.count, ls_replay.count);

            let (term2_mismatched_bytes, _) = encode_test_snapshot_bytes(
                ls_term2,
                ls_membership.clone(),
                &[0],
                555,
                &shorter_replay,
            );

            let dir = tempfile::tempdir().expect("overwrite lent mismatch tempdir");
            let follower = start_single_node_snapshot_harness(dir.path()).await;
            submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
            let gen_path = snapshot_generation_path(&dir.path().join("root-range"), ls.index);
            std::fs::write(&gen_path, &term2_mismatched_bytes).unwrap();

            let _held_loan = {
                let mut state = follower.store.state.0.lock().await;
                let generation = SnapshotGeneration {
                    meta: term2_meta.clone(),
                    path: gen_path.clone(),
                    loans: Arc::new(AtomicUsize::new(0)),
                    bytes: term2_mismatched_bytes.len() as u64,
                };
                let loan = generation
                    .lend()
                    .expect("lend existing same-ID mismatched file");
                state.snapshot_generations.insert(ls.index, generation);
                loan
            };

            let staging = temp_state_path(&gen_path);
            std::fs::write(&staging, &term2_bytes_builder_1).unwrap();
            {
                let mut state = follower.store.state.0.lock().await;
                state.vote = Some(RootRangeVote::new_committed(ls_term2.leader_id.term, 0));
            }
            let mut sm = follower.store.clone();
            sm.install_snapshot(
                &term2_meta,
                SnapshotFile::from_staging(fs::File::open(&staging).await.unwrap(), staging),
            )
            .await
            .expect("install overwrites lent file whose selection fields disagree");
            assert_eq!(
                std::fs::read(&gen_path).unwrap(),
                term2_bytes_builder_1,
                "lent file with disagreeing SnapshotBase fields must be overwritten"
            );
            follower.shutdown().await.unwrap();

            let reopened = RootRangeRaftHarness::new_single_node(0, dir.path())
                .await
                .expect("reopen after overwriting lent mismatch must pass R1'(a)");
            assert_eq!(reopened.published_prefix().last_applied, Some(ls_term2));
            reopened.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn install_onto_empty_wal_takes_i4_shortcut_without_persisting_intent() {
        let leader_dir = tempfile::tempdir().expect("leader tempdir");
        let leader = start_single_node_snapshot_harness(leader_dir.path()).await;
        submit_snapshot_record(&leader, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&leader, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(2, 11, 1)).await;
        let ls = leader.published_prefix().last_applied.unwrap();
        let ls_membership = leader.store.state.0.lock().await.last_membership.clone();
        let ls_replay = leader
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let (snap_bytes, _) =
            encode_test_snapshot_bytes(ls, ls_membership.clone(), &[0], 0, &ls_replay);
        let snap_meta = RootRangeSnapshotMeta {
            last_log_id: Some(ls),
            last_membership: ls_membership,
        };
        leader.shutdown().await.unwrap();

        // Brand-new empty follower (commit.wal absent / 0 bytes, applied_wal_len == 0).
        let dir = tempfile::tempdir().expect("empty follower tempdir");
        let follower = RootRangeRaftHarness::new_single_node(0, dir.path())
            .await
            .expect("empty follower");
        assert_eq!(follower.published_prefix().wal_len, 0);
        // Arm crash stage 2 (fires ONLY if I4.1 persists an intent): the shortcut
        // must bypass I4.1 and I4.2 completely, so install succeeds!
        follower.set_install_test_crash_stage(2);

        let root_dir = dir.path().join("root-range");
        std::fs::create_dir_all(&root_dir).unwrap();
        let staging = temp_state_path(&snapshot_generation_path(&root_dir, ls.index));
        std::fs::write(&staging, &snap_bytes).unwrap();
        let mut sm = follower.store.clone();
        sm.install_snapshot(
            &snap_meta,
            SnapshotFile::from_staging(fs::File::open(&staging).await.unwrap(), staging),
        )
        .await
        .expect("empty-WAL install must take I4 shortcut without entering I4.1");

        assert_eq!(follower.published_prefix().last_applied, Some(ls));
        assert_eq!(follower.published_prefix().wal_generation, 2);
        assert_eq!(follower.published_prefix().wal_len, 0);
        assert_snapshot_replay_eq(
            follower.applied_semantic_snapshot().await.unwrap().replay(),
            &ls_replay,
        );
        let raw: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root_dir.join(RAFT_STORE_FILE)).unwrap())
                .unwrap();
        assert!(raw.get("pending_snapshot_install").is_none());
        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn install_onto_empty_wal_truncate_failure_sets_apply_failed() {
        let leader_dir = tempfile::tempdir().expect("leader tempdir");
        let leader = start_single_node_snapshot_harness(leader_dir.path()).await;
        submit_snapshot_record(&leader, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&leader, snapshot_create_record(1, 10)).await;
        let ls = leader.published_prefix().last_applied.unwrap();
        let ls_membership = leader.store.state.0.lock().await.last_membership.clone();
        let ls_replay = leader
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let (snap_bytes, _) =
            encode_test_snapshot_bytes(ls, ls_membership.clone(), &[0], 0, &ls_replay);
        let snap_meta = RootRangeSnapshotMeta {
            last_log_id: Some(ls),
            last_membership: ls_membership,
        };
        leader.shutdown().await.unwrap();

        // Brand-new empty follower (`applied_wal_len == 0`): plant a directory
        // at `commit.wal` so `physical_len() > 0` enters the empty-WAL shortcut
        // truncate arm and `truncate_and_sync(0)` fails with EISDIR.
        let dir = tempfile::tempdir().expect("empty wal truncate fail tempdir");
        let follower = RootRangeRaftHarness::new_single_node(0, dir.path())
            .await
            .expect("empty follower");
        let root_dir = dir.path().join("root-range");
        std::fs::create_dir_all(&root_dir).unwrap();
        let wal_path = root_dir.join("commit.wal");
        if wal_path.exists() {
            std::fs::remove_file(&wal_path).unwrap();
        }
        std::fs::create_dir(&wal_path).unwrap();
        std::fs::write(wal_path.join("sentinel"), b"x").unwrap();
        assert!(std::fs::metadata(&wal_path).unwrap().len() > 0);

        let staging = temp_state_path(&snapshot_generation_path(&root_dir, ls.index));
        std::fs::write(&staging, &snap_bytes).unwrap();
        let mut sm = follower.store.clone();
        let err = sm
            .install_snapshot(
                &snap_meta,
                SnapshotFile::from_staging(fs::File::open(&staging).await.unwrap(), staging),
            )
            .await
            .expect_err("empty-WAL truncate failure must return Err");
        assert!(
            err.to_string().contains("truncate") || err.to_string().contains("directory"),
            "unexpected truncate error: {err}"
        );
        assert!(
            follower.store.state.0.lock().await.apply_failed,
            "empty-WAL shortcut truncate failure must set apply_failed = true"
        );
        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn install_i4_step3_persist_failure_sets_apply_failed_on_either_side_of_rename() {
        let leader_dir = tempfile::tempdir().expect("leader tempdir");
        let leader = start_single_node_snapshot_harness(leader_dir.path()).await;
        submit_snapshot_record(&leader, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&leader, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(2, 11, 1)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(3, 12, 2)).await;
        let ls = leader.published_prefix().last_applied.unwrap();
        let ls_membership = leader.store.state.0.lock().await.last_membership.clone();
        let ls_replay = leader
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let (snap_bytes, _) =
            encode_test_snapshot_bytes(ls, ls_membership.clone(), &[0], 0, &ls_replay);
        let snap_meta = RootRangeSnapshotMeta {
            last_log_id: Some(ls),
            last_membership: ls_membership,
        };
        leader.shutdown().await.unwrap();

        for mode in [1u8, 2u8] {
            let dir = tempfile::tempdir().expect("i4.3 fail tempdir");
            let follower = start_single_node_snapshot_harness(dir.path()).await;
            submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
            follower.set_install_test_persist_fail_mode(mode);

            let staging = temp_state_path(&snapshot_generation_path(
                &dir.path().join("root-range"),
                ls.index,
            ));
            std::fs::write(&staging, &snap_bytes).unwrap();
            let mut sm = follower.store.clone();
            let err = sm
                .install_snapshot(
                    &snap_meta,
                    SnapshotFile::from_staging(fs::File::open(&staging).await.unwrap(), staging),
                )
                .await
                .expect_err("injected I4.3 persist failure");
            assert!(
                err.to_string().contains("I4.3 closing persist failed"),
                "mode {mode}: unexpected error {err}"
            );
            assert!(
                follower.store.state.0.lock().await.apply_failed,
                "mode {mode}: ANY I4.3 closing persist failure must set apply_failed"
            );
            // Subsequent apply refuses without appending to the replaced empty WAL.
            let next_entry = RootRangeEntry {
                log_id: RootRangeLogId::new(
                    LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 0),
                    ls.index + 1,
                ),
                payload: EntryPayload::Blank,
            };
            assert!(
                sm.apply(futures::stream::iter([Ok((next_entry, None))]))
                    .await
                    .is_err(),
                "mode {mode}: apply must stay blocked once apply_failed is set"
            );
            let wal_file = dir.path().join("root-range").join("commit.wal");
            assert_eq!(
                std::fs::metadata(&wal_file).unwrap().len(),
                0,
                "mode {mode}: no bytes may be appended to WAL after I4.3 failure"
            );
            follower.shutdown().await.unwrap();

            // Restart recovers cleanly to L_s (via R0'(a) for mode 1, directly for mode 2).
            let reopened = RootRangeRaftHarness::new_single_node(0, dir.path())
                .await
                .expect("reopen follower");
            assert_eq!(reopened.published_prefix().last_applied, Some(ls));
            assert_eq!(reopened.published_prefix().wal_len, 0);
            assert_snapshot_replay_eq(
                reopened.applied_semantic_snapshot().await.unwrap().replay(),
                &ls_replay,
            );
            reopened.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn background_build_racing_higher_install_loses_at_b5_supersede() {
        // Prepare L_2 snapshot bytes from a leader.
        let leader_dir = tempfile::tempdir().expect("leader tempdir");
        let leader = start_single_node_snapshot_harness(leader_dir.path()).await;
        submit_snapshot_record(&leader, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&leader, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(2, 11, 1)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(3, 12, 2)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(4, 13, 3)).await;
        let l2 = leader.published_prefix().last_applied.unwrap();
        let l2_membership = leader.store.state.0.lock().await.last_membership.clone();
        let l2_replay = leader
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let (l2_bytes, _) =
            encode_test_snapshot_bytes(l2, l2_membership.clone(), &[0], 0, &l2_replay);
        let l2_meta = RootRangeSnapshotMeta {
            last_log_id: Some(l2),
            last_membership: l2_membership,
        };
        leader.shutdown().await.unwrap();

        let dir = tempfile::tempdir().expect("race tempdir");
        let follower = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
        let l1 = follower.published_prefix().last_applied.unwrap();

        // Park a background build at L_1 before B2-B5.
        let build_gate = follower.pause_snapshot_build().await;
        follower.trigger_snapshot().await.unwrap();
        follower
            .wait_snapshot_build_parked(std::time::Duration::from_secs(5))
            .await
            .expect("build parked at L_1");

        // Install the higher L_2 snapshot while L_1 build is parked.
        let staging = temp_state_path(&snapshot_generation_path(
            &dir.path().join("root-range"),
            l2.index,
        ));
        std::fs::write(&staging, &l2_bytes).unwrap();
        let mut sm = follower.store.clone();
        sm.install_snapshot(
            &l2_meta,
            SnapshotFile::from_staging(fs::File::open(&staging).await.unwrap(), staging),
        )
        .await
        .expect("install L_2 while L_1 build is parked");

        // Release the parked build: it runs B2-B4 and must abort silently at B5.
        drop(build_gate);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while follower.store.state.0.lock().await.snapshot_build_running {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("superseded build exits");

        let state = follower.store.state.0.lock().await;
        assert_eq!(
            state.current_snapshot.as_ref().and_then(|m| m.last_log_id),
            Some(l2),
            "superseded build must never regress selection from L_2 back to L_1"
        );
        assert_eq!(
            state.snapshot_build_failures, 0,
            "superseded build aborts silently without counting a build failure"
        );
        assert!(
            state.completed_snapshot.is_none(),
            "superseded build must not populate completed_snapshot"
        );
        drop(state);

        let l1_path = snapshot_generation_path(&dir.path().join("root-range"), l1.index);
        assert!(
            !l1_path.exists(),
            "superseded L_1 generation file must be unlinked"
        );
        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn binary_receiver_refuses_hostile_snapshots_without_stopping_core() {
        // Prepare a follower (node 2) in a 3-node bootstrap cluster [0, 1, 2]
        // and a valid base snapshot from that cluster plus hostile variants.
        let dir = tempfile::tempdir().expect("hostile tempdir");
        let members = BTreeMap::from([
            (0, BasicNode::new("127.0.0.1:1")),
            (1, BasicNode::new("127.0.0.1:2")),
            (2, BasicNode::new("127.0.0.1:3")),
        ]);
        let follower = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_gates(
                2,
                dir.path(),
                members.clone(),
                SnapshotGates::enabled(),
            )
            .await
            .expect("create follower"),
        );
        follower.raft.runtime_config().elect(false);
        // Initialize as single-voter locally just to get committed logs at index 0..=2,
        // or use a single-node harness [2] so we can commit & verify apply stays green!
        follower.shutdown().await.unwrap();

        let dir = tempfile::tempdir().expect("hostile single tempdir");
        let follower = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
        submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&follower, snapshot_insert_record(2, 11, 1)).await;
        let committed_now = follower.published_prefix().last_applied.unwrap();
        let valid_membership = follower.store.state.0.lock().await.last_membership.clone();
        let valid_replay = follower
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
        // Disable elections while delivering hostile peer snapshot RPCs so
        // the follower does not self-elect past `vote_term10_peer1` between
        // test cases (which would reject later cases by stale vote before
        // exercising the receiver pre-validation checks).
        follower.raft.runtime_config().elect(false);

        let future_index = committed_now.index + 5;
        let vote_term10_peer1 = RootRangeVote::new_committed(10, 1);
        let valid_future_id = RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
            future_index,
        );
        let (valid_bytes, valid_crc) = encode_test_snapshot_bytes(
            valid_future_id,
            valid_membership.clone(),
            &[0],
            1,
            &valid_replay,
        );

        // 1. Wrong-cluster bootstrap_replica_node_ids ([9, 10] instead of [0]).
        let (wrong_cluster_bytes, wrong_cluster_crc) = encode_test_snapshot_bytes(
            valid_future_id,
            valid_membership.clone(),
            &[9, 10],
            1,
            &valid_replay,
        );
        assert!(
            send_raw_binary_snapshot(
                addr,
                BinarySnapshotHeader {
                    transfer_id: "hostile-wrong-cluster".to_owned(),
                    vote: vote_term10_peer1,
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(valid_future_id),
                        last_membership: valid_membership.clone(),
                    },
                    total_len: wrong_cluster_bytes.len() as u64,
                    file_crc32: wrong_cluster_crc,
                },
                &wrong_cluster_bytes,
                256,
            )
            .await
            .is_err(),
            "wrong-cluster header must be refused"
        );

        // 2. Header/meta disagreement (header says future_index, meta says future_index + 1).
        let wrong_meta_id = RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
            future_index + 1,
        );
        assert!(
            send_raw_binary_snapshot(
                addr,
                BinarySnapshotHeader {
                    transfer_id: "hostile-meta-mismatch".to_owned(),
                    vote: vote_term10_peer1,
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(wrong_meta_id),
                        last_membership: valid_membership.clone(),
                    },
                    total_len: valid_bytes.len() as u64,
                    file_crc32: valid_crc,
                },
                &valid_bytes,
                256,
            )
            .await
            .is_err(),
            "header/meta disagreement must be refused"
        );

        // 3. Panic precondition 1: snap_last_log_id.leader_id (term 20) > vote.leader_id (term 10).
        let panic1_id = RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(20, 1),
            future_index,
        );
        let (panic1_bytes, panic1_crc) =
            encode_test_snapshot_bytes(panic1_id, valid_membership.clone(), &[0], 1, &valid_replay);
        assert!(
            send_raw_binary_snapshot(
                addr,
                BinarySnapshotHeader {
                    transfer_id: "hostile-panic1".to_owned(),
                    vote: vote_term10_peer1,
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(panic1_id),
                        last_membership: valid_membership.clone(),
                    },
                    total_len: panic1_bytes.len() as u64,
                    file_crc32: panic1_crc,
                },
                &panic1_bytes,
                256,
            )
            .await
            .is_err(),
            "panic precondition 1 (snapshot leader beyond vote) must be refused before install_full_snapshot"
        );

        // 4. Panic precondition 2: snap_last_log_id > local_committed (term 10 > term 1)
        //    with index <= local_committed.index!
        let panic2_id = RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
            committed_now.index,
        );
        let (panic2_bytes, panic2_crc) =
            encode_test_snapshot_bytes(panic2_id, valid_membership.clone(), &[0], 1, &valid_replay);
        assert!(
            send_raw_binary_snapshot(
                addr,
                BinarySnapshotHeader {
                    transfer_id: "hostile-panic2".to_owned(),
                    vote: vote_term10_peer1,
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(panic2_id),
                        last_membership: valid_membership.clone(),
                    },
                    total_len: panic2_bytes.len() as u64,
                    file_crc32: panic2_crc,
                },
                &panic2_bytes,
                256,
            )
            .await
            .is_err(),
            "panic precondition 2 (higher term at non-greater index) must be refused before install_full_snapshot"
        );

        // 5. Uncommitted vote and self-leader vote refused before install_full_snapshot.
        assert!(
            send_raw_binary_snapshot(
                addr,
                BinarySnapshotHeader {
                    transfer_id: "hostile-uncommitted-vote".to_owned(),
                    vote: RootRangeVote::new(15, 1),
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(valid_future_id),
                        last_membership: valid_membership.clone(),
                    },
                    total_len: valid_bytes.len() as u64,
                    file_crc32: valid_crc,
                },
                &valid_bytes,
                256,
            )
            .await
            .is_err(),
            "uncommitted vote must be refused"
        );
        assert!(
            send_raw_binary_snapshot(
                addr,
                BinarySnapshotHeader {
                    transfer_id: "hostile-self-leader".to_owned(),
                    vote: RootRangeVote::new_committed(15, 0),
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(valid_future_id),
                        last_membership: valid_membership.clone(),
                    },
                    total_len: valid_bytes.len() as u64,
                    file_crc32: valid_crc,
                },
                &valid_bytes,
                256,
            )
            .await
            .is_err(),
            "self-leader vote must be refused"
        );

        // 6. Corrupt payload passing outer binary framing (total_len + file_crc32
        //    match, but bytes fail ODS1 decode) refused cleanly.
        let mut bad_ods = valid_bytes.clone();
        bad_ods[2] ^= 0xFF; // break ODS1 magic while declaring its own trailing bytes as CRC
        let bad_ods_crc = u32::from_le_bytes(bad_ods[bad_ods.len() - 4..].try_into().unwrap());
        assert!(
            send_raw_binary_snapshot(
                addr,
                BinarySnapshotHeader {
                    transfer_id: "hostile-corrupt-ods".to_owned(),
                    vote: vote_term10_peer1,
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(valid_future_id),
                        last_membership: valid_membership.clone(),
                    },
                    total_len: bad_ods.len() as u64,
                    file_crc32: bad_ods_crc,
                },
                &bad_ods,
                256,
            )
            .await
            .is_err(),
            "corrupt ODS1 payload must be refused in receiver"
        );

        // 7. Max-bytes cap enforcement on receiver.
        follower.set_snapshot_max_bytes(10);
        assert!(
            send_raw_binary_snapshot(
                addr,
                BinarySnapshotHeader {
                    transfer_id: "hostile-oversized".to_owned(),
                    vote: vote_term10_peer1,
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(valid_future_id),
                        last_membership: valid_membership.clone(),
                    },
                    total_len: valid_bytes.len() as u64,
                    file_crc32: valid_crc,
                },
                &valid_bytes,
                256,
            )
            .await
            .is_err(),
            "oversized snapshot must be refused"
        );
        follower.set_snapshot_max_bytes(0);

        // 8. Out-of-order chunk offset refused and staging cleaned up.
        {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream
                .write_all(&[BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION])
                .await
                .unwrap();
            let hdr = BinarySnapshotHeader {
                transfer_id: "hostile-bad-offset".to_owned(),
                vote: vote_term10_peer1,
                meta: RootRangeSnapshotMeta {
                    last_log_id: Some(valid_future_id),
                    last_membership: valid_membership.clone(),
                },
                total_len: valid_bytes.len() as u64,
                file_crc32: valid_crc,
            };
            write_binary_snapshot_frame(
                &mut stream,
                BINARY_SNAPSHOT_KIND_HEADER,
                &serde_json::to_vec(&hdr).unwrap(),
            )
            .await
            .unwrap();
            stream.flush().await.unwrap();
            let _ = read_binary_snapshot_ack(&mut stream).await.unwrap();
            write_binary_snapshot_chunk(&mut stream, 5, &valid_bytes[5..20])
                .await
                .unwrap();
            stream.flush().await.unwrap();
            assert!(
                read_binary_snapshot_ack(&mut stream).await.is_err(),
                "out-of-order chunk offset must be refused"
            );
        }

        // Rule S-8 proof: after EVERY hostile input, RaftCore is alive,
        // `install_snapshot` was NEVER invoked, no staging file remains, and
        // the node re-elects and applies new writes cleanly!
        assert_eq!(follower.install_snapshot_call_count(), 0);
        assert!(!follower.store.state.0.lock().await.apply_failed);
        assert!(
            follower
                .raft
                .with_raft_state(|st| st.local_committed().cloned())
                .await
                .is_ok(),
            "RaftCore must remain alive after hostile snapshot inputs"
        );
        let staging = temp_state_path(&snapshot_generation_path(
            &dir.path().join("root-range"),
            future_index,
        ));
        assert!(!staging.exists(), "no hostile staging file may remain");
        follower.raft.runtime_config().elect(true);
        follower
            .raft
            .trigger()
            .elect(false)
            .await
            .expect("trigger re-election");
        follower
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("node stays healthy and leads again");
        submit_snapshot_record(&follower, snapshot_insert_record(3, 12, 2)).await;
        assert_eq!(follower.published_prefix().records, 4);
        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn full_snapshot_cancel_mid_send_drops_connection_and_no_stale_ack_succeeds() {
        let dir = tempfile::tempdir().expect("cancel tempdir");
        let leader = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&leader, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&leader, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&leader, snapshot_insert_record(2, 11, 1)).await;
        let ls = leader.published_prefix().last_applied.unwrap();
        let ls_membership = leader.store.state.0.lock().await.last_membership.clone();
        let ls_replay = leader
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let (snap_bytes, _) =
            encode_test_snapshot_bytes(ls, ls_membership.clone(), &[0], 0, &ls_replay);
        let snap_path = dir.path().join("send.odsn");
        std::fs::write(&snap_path, &snap_bytes).unwrap();
        let meta = RootRangeSnapshotMeta {
            last_log_id: Some(ls),
            last_membership: ls_membership,
        };
        leader.shutdown().await.unwrap();

        // Mock peer listener: accepts 1st connection, acks header + 1st chunk
        // then pauses so cancel fires mid-send; accepts 2nd connection and
        // verifies fresh transfer_id + confirms `installed: true` only on final chunk.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (chunk1_tx, chunk1_rx) = tokio::sync::oneshot::channel::<String>();
        let (second_id_tx, second_id_rx) = tokio::sync::oneshot::channel::<String>();
        let server = tokio::spawn(async move {
            // Connection 1: ack header + chunk 0, then stall until peer drops.
            let (mut s1, _) = listener.accept().await.unwrap();
            let mut prologue = [0u8; 2];
            s1.read_exact(&mut prologue).await.unwrap();
            assert_eq!(
                prologue,
                [BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION]
            );
            let (k, p) = read_binary_snapshot_frame(&mut s1, MAX_RAFT_RPC_FRAME_LEN)
                .await
                .unwrap();
            assert_eq!(k, BINARY_SNAPSHOT_KIND_HEADER);
            let h1: BinarySnapshotHeader = serde_json::from_slice(&p).unwrap();
            write_binary_snapshot_ack(
                &mut s1,
                &BinarySnapshotAck {
                    vote: h1.vote,
                    installed: false,
                },
            )
            .await
            .unwrap();
            let (k, _) = read_binary_snapshot_frame(&mut s1, MAX_RAFT_RPC_FRAME_LEN)
                .await
                .unwrap();
            assert_eq!(k, BINARY_SNAPSHOT_KIND_CHUNK);
            let _ = chunk1_tx.send(h1.transfer_id);
            // Stall until sender cancels and closes s1.
            let mut eof = [0u8; 1];
            let _ = s1.read(&mut eof).await;

            // Connection 2: receive full snapshot, send `installed: false` on intermediate
            // chunks and `installed: true` on the final chunk.
            let (mut s2, _) = listener.accept().await.unwrap();
            s2.read_exact(&mut prologue).await.unwrap();
            let (k, p) = read_binary_snapshot_frame(&mut s2, MAX_RAFT_RPC_FRAME_LEN)
                .await
                .unwrap();
            assert_eq!(k, BINARY_SNAPSHOT_KIND_HEADER);
            let h2: BinarySnapshotHeader = serde_json::from_slice(&p).unwrap();
            let _ = second_id_tx.send(h2.transfer_id.clone());
            write_binary_snapshot_ack(
                &mut s2,
                &BinarySnapshotAck {
                    vote: h2.vote,
                    installed: false,
                },
            )
            .await
            .unwrap();
            let mut received = 0u64;
            while received < h2.total_len {
                let (k, payload) = read_binary_snapshot_frame(&mut s2, MAX_RAFT_RPC_FRAME_LEN)
                    .await
                    .unwrap();
                assert_eq!(k, BINARY_SNAPSHOT_KIND_CHUNK);
                received += (payload.len() - 8) as u64;
                let done = received == h2.total_len;
                write_binary_snapshot_ack(
                    &mut s2,
                    &BinarySnapshotAck {
                        vote: h2.vote,
                        installed: done,
                    },
                )
                .await
                .unwrap();
            }

            // Connection 3: receiver lies with `installed: false` on final chunk ->
            // sender MUST NOT treat it as success.
            let (mut s3, _) = listener.accept().await.unwrap();
            s3.read_exact(&mut prologue).await.unwrap();
            let (_, p) = read_binary_snapshot_frame(&mut s3, MAX_RAFT_RPC_FRAME_LEN)
                .await
                .unwrap();
            let h3: BinarySnapshotHeader = serde_json::from_slice(&p).unwrap();
            write_binary_snapshot_ack(
                &mut s3,
                &BinarySnapshotAck {
                    vote: h3.vote,
                    installed: false,
                },
            )
            .await
            .unwrap();
            let mut received = 0u64;
            while received < h3.total_len {
                let (_, payload) = read_binary_snapshot_frame(&mut s3, MAX_RAFT_RPC_FRAME_LEN)
                    .await
                    .unwrap();
                received += (payload.len() - 8) as u64;
                write_binary_snapshot_ack(
                    &mut s3,
                    &BinarySnapshotAck {
                        vote: h3.vote,
                        installed: false,
                    },
                )
                .await
                .unwrap();
            }
        });

        let policy = Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::enabled()));
        policy.chunk_bytes.store(64, Ordering::SeqCst);
        let mut client = TcpRaftNetwork {
            target: 2,
            node: BasicNode::new(addr.to_string()),
            policy,
        };
        let vote = RootRangeVote::new_committed(3, 0);

        // Call 1: cancel mid-send after chunk 1 arrives.
        let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
        let send1 = client.full_snapshot(
            vote,
            openraft::storage::Snapshot {
                meta: meta.clone(),
                snapshot: SnapshotFile::from_file(fs::File::open(&snap_path).await.unwrap()),
            },
            async move {
                let _ = cancel_rx.await;
                openraft::error::ReplicationClosed::new("leadership changed mid-send")
            },
            RPCOption::new(std::time::Duration::from_secs(5)),
        );
        let (res1, first_id) = tokio::join!(send1, async move {
            let id = chunk1_rx.await.expect("chunk 1 received");
            let _ = cancel_tx.send(());
            id
        });
        assert!(
            matches!(res1, Err(StreamingError::Closed(_))),
            "cancelled send must return Closed, got {res1:?}"
        );

        // Call 2: retry on same client opens fresh connection with distinct transfer_id.
        let res2 = client
            .full_snapshot(
                vote,
                openraft::storage::Snapshot {
                    meta: meta.clone(),
                    snapshot: SnapshotFile::from_file(fs::File::open(&snap_path).await.unwrap()),
                },
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .expect("retry succeeds on final installed=true ack");
        assert_eq!(res2.vote, vote);
        let second_id = second_id_rx.await.unwrap();
        assert_ne!(
            first_id, second_id,
            "retry must generate a fresh transfer_id"
        );

        // Call 3: final ack with `installed: false` must fail (never Ok).
        let res3 = client
            .full_snapshot(
                vote,
                openraft::storage::Snapshot {
                    meta,
                    snapshot: SnapshotFile::from_file(fs::File::open(&snap_path).await.unwrap()),
                },
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .expect_err("staged-only final ack must not report success");
        assert!(matches!(res3, StreamingError::Unreachable(_)));

        server.await.unwrap();
    }

    #[tokio::test]
    async fn unverified_4_already_committed_snapshot_skips_install_snapshot() {
        // Pin UNVERIFIED-4 (spec §§8.3, 12 09e) against the real openraft 0.10.2
        // `Raft` core: delivering a valid snapshot whose `L_s <= local_committed`
        // returns Ok through `install_full_snapshot` WITHOUT invoking
        // `RaftStateMachine::install_snapshot`, keeping local state untouched.
        let dir = tempfile::tempdir().expect("unverified4 tempdir");
        let node = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
        submit_snapshot_record(&node, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&node, snapshot_create_record(1, 10)).await;
        let earlier_id = node.published_prefix().last_applied.unwrap();
        let earlier_membership = node.store.state.0.lock().await.last_membership.clone();
        let earlier_replay = node
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        // Advance local committed past `earlier_id`.
        submit_snapshot_record(&node, snapshot_insert_record(2, 11, 1)).await;
        let latest_id = node.published_prefix().last_applied.unwrap();
        assert!(latest_id > earlier_id);

        let (snap_bytes, snap_crc) = encode_test_snapshot_bytes(
            earlier_id,
            earlier_membership.clone(),
            &[0],
            1,
            &earlier_replay,
        );
        node.raft.runtime_config().elect(false);
        let addr = serve_follower_on_free_port(Arc::clone(&node)).await;
        let leader_vote = RootRangeVote::new_committed(earlier_id.leader_id.term + 1, 1);
        let ack = send_raw_binary_snapshot(
            addr,
            BinarySnapshotHeader {
                transfer_id: "unverified-4".to_owned(),
                vote: leader_vote,
                meta: RootRangeSnapshotMeta {
                    last_log_id: Some(earlier_id),
                    last_membership: earlier_membership,
                },
                total_len: snap_bytes.len() as u64,
                file_crc32: snap_crc,
            },
            &snap_bytes,
            256,
        )
        .await
        .expect("already-covered snapshot completes cleanly");
        assert!(ack.installed);
        assert_eq!(
            node.install_snapshot_call_count(),
            0,
            "openraft must skip RaftStateMachine::install_snapshot when L_s <= local_committed"
        );
        assert_eq!(node.published_prefix().last_applied, Some(latest_id));
        let staging = temp_state_path(&snapshot_generation_path(
            &dir.path().join("root-range"),
            earlier_id.index,
        ));
        assert!(
            !staging.exists(),
            "staging file cleaned up even when openraft skips install_snapshot"
        );
        node.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn receiver_idle_timeout_abandons_staging_and_gate_toggle_applies() {
        let dir = tempfile::tempdir().expect("timeout tempdir");
        let follower = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
        follower.raft.runtime_config().elect(false);
        follower.set_snapshot_transfer_timeout(std::time::Duration::from_millis(300));
        let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(&[BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION])
            .await
            .unwrap();
        let meta = RootRangeSnapshotMeta {
            last_log_id: Some(RootRangeLogId::new(
                LeaderIdOf::<RootRangeTypeConfig>::new_committed(5, 1),
                10,
            )),
            last_membership: StoredMembership::default(),
        };
        let hdr = BinarySnapshotHeader {
            transfer_id: "idle-timeout-1".to_owned(),
            vote: RootRangeVote::new_committed(5, 1),
            meta,
            total_len: 128,
            file_crc32: 0,
        };
        write_binary_snapshot_frame(
            &mut stream,
            BINARY_SNAPSHOT_KIND_HEADER,
            &serde_json::to_vec(&hdr).unwrap(),
        )
        .await
        .unwrap();
        stream.flush().await.unwrap();
        let _ = read_binary_snapshot_ack(&mut stream).await.unwrap();
        let staging = temp_state_path(&snapshot_generation_path(
            &dir.path().join("root-range"),
            10,
        ));
        assert!(staging.exists(), "staging file created after header ack");

        // Stay idle past the configured transfer timeout: receiver must abandon
        // and unlink staging without waiting for the peer to close TCP.
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while staging.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("idle transfer timeout must delete staging file");
        drop(stream);

        // Runtime gate toggle to disabled restores the exact pre-lot JSON refusal.
        follower.set_snapshot_gates(SnapshotGates::disabled());
        let reply = send_snapshot_rpc(addr, RootRangeVote::new_committed(8, 1)).await;
        match reply {
            RootRangeRaftRpcResponse::InstallSnapshot(Err(err)) => {
                assert!(
                    err.to_string()
                        .contains("root range raft snapshots are disabled in milestone 1"),
                    "unexpected gated refusal: {err}"
                );
            }
            other => panic!("expected pre-lot Fatal refusal after gate disable, got {other:?}"),
        }

        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn binary_receiver_serializes_append_entries_flood_during_install_without_panicking_core()
    {
        let dir = tempfile::tempdir().expect("p1-1 race tempdir");
        let follower = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
        submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&follower, snapshot_insert_record(2, 11, 1)).await;
        let committed_now = follower.published_prefix().last_applied.unwrap();
        let valid_membership = follower.store.state.0.lock().await.last_membership.clone();
        let valid_replay = follower
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
        follower.raft.runtime_config().elect(false);

        let vote_term10_peer1 = RootRangeVote::new_committed(10, 1);
        let snap_index = committed_now.index + 2;
        let snap_log_id = RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
            snap_index,
        );
        let (snap_bytes, snap_crc) = encode_test_snapshot_bytes(
            snap_log_id,
            valid_membership.clone(),
            &[0],
            1,
            &valid_replay,
        );

        // Hold the exact TOCTOU window between `with_raft_state`
        // precondition-2 validation and `raft.install_full_snapshot`.
        let pre_core_pause = follower.pause_before_install_full_snapshot().await;
        let entered = follower.install_pre_core_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();

        let snap_header = BinarySnapshotHeader {
            transfer_id: "p1-1-race-install".to_owned(),
            vote: vote_term10_peer1,
            meta: RootRangeSnapshotMeta {
                last_log_id: Some(snap_log_id),
                last_membership: valid_membership,
            },
            total_len: snap_bytes.len() as u64,
            file_crc32: snap_crc,
        };
        let install_task = tokio::spawn(async move {
            send_raw_binary_snapshot(addr, snap_header, &snap_bytes, 256).await
        });

        tokio::time::timeout(std::time::Duration::from_secs(10), entered)
            .await
            .expect("receiver reached post-with_raft_state / pre-install_full_snapshot window");

        // Flood concurrent crafted AppendEntries carrying the installing vote,
        // matching `prev_log_id`, entries under an older leader (term 5 < 10)
        // past `snap_index`, and `leader_commit` at `snap_index + 1`. Without
        // serialization against the installing window, any one of these would
        // advance `local_committed()` to `(5, 1, snap_index + 1)` and cause
        // openraft's precondition-2 assert to panic `RaftCore`.
        let older_leader = LeaderIdOf::<RootRangeTypeConfig>::new_committed(5, 1);
        let crafted_commit = RootRangeLogId::new(older_leader, snap_index + 1);
        let crafted_entries = vec![
            RootRangeEntry {
                log_id: RootRangeLogId::new(older_leader, committed_now.index + 1),
                payload: EntryPayload::Blank,
            },
            RootRangeEntry {
                log_id: RootRangeLogId::new(older_leader, committed_now.index + 2),
                payload: EntryPayload::Blank,
            },
            RootRangeEntry {
                log_id: crafted_commit,
                payload: EntryPayload::Blank,
            },
        ];
        let mut flood_tasks = Vec::new();
        for _ in 0..16 {
            let rpc = AppendEntriesRequest {
                vote: vote_term10_peer1,
                prev_log_id: Some(committed_now),
                entries: crafted_entries.clone(),
                leader_commit: Some(crafted_commit),
            };
            flood_tasks.push(tokio::spawn(async move {
                let mut stream = TcpStream::connect(addr).await.expect("connect append");
                write_json_frame(
                    &mut stream,
                    &RootRangeRaftRpcRequest::AppendEntries(Box::new(rpc)),
                )
                .await
                .expect("write append");
                read_json_frame::<RootRangeRaftRpcResponse>(&mut stream).await
            }));
        }

        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        assert!(
            flood_tasks.iter().all(|task| !task.is_finished()),
            "AppendEntries flood must wait behind the installing window (never forward early or return synthetic Conflict)"
        );
        let committed_during_flood = follower
            .raft
            .with_raft_state(|st| st.local_committed().cloned())
            .await
            .expect("core alive while holding install window");
        assert_eq!(
            committed_during_flood,
            Some(committed_now),
            "flooded AppendEntries must not advance local_committed during the installing window"
        );

        // Release the install window: `install_full_snapshot` must succeed
        // cleanly and `RaftCore` must stay alive after the flood drains.
        drop(pre_core_pause);
        let ack = tokio::time::timeout(std::time::Duration::from_secs(10), install_task)
            .await
            .expect("install completes")
            .expect("install task joined")
            .expect("binary snapshot install succeeds");
        assert!(ack.installed, "final ack must report installed=true");
        assert_eq!(
            follower.published_prefix().last_applied,
            Some(snap_log_id),
            "snapshot must be installed at snap_log_id"
        );

        for task in flood_tasks {
            let reply = tokio::time::timeout(std::time::Duration::from_secs(10), task)
                .await
                .expect("delayed AppendEntries unblocks after install")
                .expect("append task joined");
            assert!(
                reply.is_err(),
                "stale AppendEntries delayed across an install must close cleanly rather than forward or answer Conflict, got {reply:?}"
            );
        }
        assert!(
            !follower.store.state.0.lock().await.apply_failed,
            "core must remain healthy with apply_failed == false"
        );

        // Prove `RaftCore` is still alive and serves fresh writes.
        follower.raft.runtime_config().elect(true);
        follower
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("follower re-elects after surviving AppendEntries flood during install");
        submit_snapshot_record(&follower, snapshot_insert_record(3, 12, 2)).await;
        assert!(
            follower
                .published_prefix()
                .last_applied
                .is_some_and(|id| id.index > snap_log_id.index),
            "fresh write must apply cleanly after install"
        );
        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn binary_receiver_mid_transfer_gate_disable_refuses_without_stopping_core() {
        let dir = tempfile::tempdir().expect("p2-4 gate flip tempdir");
        let follower = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
        submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&follower, snapshot_insert_record(2, 11, 1)).await;
        let committed_now = follower.published_prefix().last_applied.unwrap();
        let valid_membership = follower.store.state.0.lock().await.last_membership.clone();
        let valid_replay = follower
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
        follower.raft.runtime_config().elect(false);

        let snap_index = committed_now.index + 3;
        let snap_log_id = RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
            snap_index,
        );
        let (snap_bytes, snap_crc) = encode_test_snapshot_bytes(
            snap_log_id,
            valid_membership.clone(),
            &[0],
            1,
            &valid_replay,
        );

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(&[BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION])
            .await
            .unwrap();
        let hdr = BinarySnapshotHeader {
            transfer_id: "p2-4-mid-transfer-flip".to_owned(),
            vote: RootRangeVote::new_committed(10, 1),
            meta: RootRangeSnapshotMeta {
                last_log_id: Some(snap_log_id),
                last_membership: valid_membership,
            },
            total_len: snap_bytes.len() as u64,
            file_crc32: snap_crc,
        };
        write_binary_snapshot_frame(
            &mut stream,
            BINARY_SNAPSHOT_KIND_HEADER,
            &serde_json::to_vec(&hdr).unwrap(),
        )
        .await
        .unwrap();
        stream.flush().await.unwrap();
        let hdr_ack = read_binary_snapshot_ack(&mut stream).await.unwrap();
        assert!(!hdr_ack.installed);

        let staging = temp_state_path(&snapshot_generation_path(
            &dir.path().join("root-range"),
            snap_index,
        ));
        assert!(staging.exists(), "staging file created after header ack");

        // Flip `snapshots_permitted` off mid-transfer before chunks finish.
        follower.set_snapshot_gates(SnapshotGates::disabled());

        let mut offset = 0usize;
        let mut final_ack = None;
        while offset < snap_bytes.len() {
            let end = (offset + 256).min(snap_bytes.len());
            let mut payload = Vec::with_capacity(8 + (end - offset));
            payload.extend_from_slice(&(offset as u64).to_be_bytes());
            payload.extend_from_slice(&snap_bytes[offset..end]);
            write_binary_snapshot_frame(&mut stream, BINARY_SNAPSHOT_KIND_CHUNK, &payload)
                .await
                .unwrap();
            stream.flush().await.unwrap();
            offset = end;
            let ack = read_binary_snapshot_ack(&mut stream).await;
            if offset == snap_bytes.len() {
                final_ack = Some(ack);
            } else {
                assert!(!ack.expect("intermediate chunk ack").installed);
            }
        }
        assert!(
            final_ack.expect("final ack attempted").is_err(),
            "mid-transfer gate disable must refuse connection-side without sending installed ack"
        );
        drop(stream);

        // Wait briefly for receiver cleanup to finish clearing the slot.
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while staging.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("staging file removed after mid-transfer gate refusal");
        assert_eq!(
            follower.install_snapshot_call_count(),
            0,
            "install_snapshot must never be called after mid-transfer gate disable"
        );
        assert!(
            !follower.store.state.0.lock().await.apply_failed,
            "mid-transfer policy refusal must not mark apply_failed"
        );

        // Core must stay alive and keep applying writes.
        follower.raft.runtime_config().elect(true);
        follower
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("core stays alive after mid-transfer gate disable");
        submit_snapshot_record(&follower, snapshot_insert_record(3, 12, 2)).await;
        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn binary_receiver_gate_flip_after_recheck_before_sm_install_never_stops_core() {
        let dir = tempfile::tempdir().expect("p2-3 residual gate flip tempdir");
        let follower = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
        submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&follower, snapshot_insert_record(2, 11, 1)).await;
        let committed_now = follower.published_prefix().last_applied.unwrap();
        let valid_membership = follower.store.state.0.lock().await.last_membership.clone();
        let valid_replay = follower
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
        follower.raft.runtime_config().elect(false);

        let snap_index = committed_now.index + 3;
        let snap_log_id = RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
            snap_index,
        );
        let (snap_bytes, snap_crc) = encode_test_snapshot_bytes(
            snap_log_id,
            valid_membership.clone(),
            &[0],
            1,
            &valid_replay,
        );

        // Hold the exact window AFTER the receiver's `snapshots_permitted()`
        // admission check and BEFORE `raft.install_full_snapshot` / SM
        // `install_snapshot` runs.
        let pre_core_pause = follower.pause_before_install_full_snapshot().await;
        let entered = follower.install_pre_core_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();

        let snap_header = BinarySnapshotHeader {
            transfer_id: "p2-3-post-recheck-gate-flip".to_owned(),
            vote: RootRangeVote::new_committed(10, 1),
            meta: RootRangeSnapshotMeta {
                last_log_id: Some(snap_log_id),
                last_membership: valid_membership,
            },
            total_len: snap_bytes.len() as u64,
            file_crc32: snap_crc,
        };
        let install_task = tokio::spawn(async move {
            send_raw_binary_snapshot(addr, snap_header, &snap_bytes, 256).await
        });

        tokio::time::timeout(std::time::Duration::from_secs(10), entered)
            .await
            .expect("receiver reached post-recheck / pre-SM window");

        // Flip `snapshots_permitted` off AFTER admission and BEFORE SM
        // `install_snapshot` executes: Rule S-8 forbids returning Err to
        // openraft for this gate flip.
        follower.set_snapshot_gates(SnapshotGates::disabled());
        drop(pre_core_pause);

        let ack = tokio::time::timeout(std::time::Duration::from_secs(10), install_task)
            .await
            .expect("admitted install finishes")
            .expect("install task joined")
            .expect("admitted install succeeds despite post-recheck gate flip");
        assert!(ack.installed, "final ack must report installed=true");
        assert_eq!(follower.install_snapshot_call_count(), 1);
        assert_eq!(follower.published_prefix().last_applied, Some(snap_log_id));
        assert!(
            !follower.store.state.0.lock().await.apply_failed,
            "post-recheck gate flip must never mark apply_failed or stop RaftCore"
        );

        // A subsequent binary transfer now sees the disabled gate at prologue.
        let mut rejected_stream = TcpStream::connect(addr).await.unwrap();
        rejected_stream
            .write_all(&[BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION])
            .await
            .unwrap();
        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            rejected_stream.read(&mut buf),
        )
        .await
        .expect("disabled binary prologue closes promptly")
        .unwrap_or(0);
        assert_eq!(
            n, 0,
            "subsequent binary snapshot connection must close when gate is disabled"
        );

        // Core must stay alive and apply fresh writes.
        follower.raft.runtime_config().elect(true);
        follower
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("core stays alive after post-recheck gate flip");
        submit_snapshot_record(&follower, snapshot_insert_record(3, 12, 2)).await;
        assert!(
            follower
                .published_prefix()
                .last_applied
                .is_some_and(|id| id.index > snap_log_id.index),
            "fresh write must apply cleanly after post-recheck gate flip"
        );
        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn large_snapshot_sm_install_releases_gate_and_keeps_election_stable() {
        let mut cluster = ThreeNodeCluster::start_with_gates(
            [
                SnapshotGates::enabled(),
                SnapshotGates::install_only(),
                SnapshotGates::install_only(),
            ],
            512,
        )
        .await;
        let leader_id = cluster.wait_for_leader().await;
        assert_eq!(leader_id, 0);

        cluster
            .submit_record(CommitRecord::root_bootstrap(vec![0, 1, 2]))
            .await;
        cluster.submit_record(snapshot_create_record(1, 10)).await;
        cluster
            .submit_record(snapshot_insert_record(2, 11, 1))
            .await;
        let leader = cluster.node(0);
        let initial_idx = leader.published_prefix().last_applied.unwrap().index;
        wait_for_applied_index(&cluster.node(1), initial_idx).await;
        wait_for_applied_index(&cluster.node(2), initial_idx).await;

        // Stop follower 2, advance the quorum, snapshot and purge so follower 2
        // must catch up via binary snapshot install upon restart.
        cluster.stop_node(2).await;
        for row in 2..=6_i64 {
            cluster
                .submit_record(snapshot_insert_record(row as u64 + 1, 10 + row as u64, row))
                .await;
        }
        let snap_log_id = leader.published_prefix().last_applied.unwrap();
        leader.trigger_snapshot_until(snap_log_id).await;
        trigger_purge_until(&leader, snap_log_id.index).await;

        // Restart follower 2 WITHOUT spawning its peer server yet, arm both
        // the pre-core and SM install pauses and enable automatic elections
        // BEFORE serving peer RPCs (ODB-RAFT-16 items 1 & 3), then spawn the
        // peer server so no install can race ahead of the pause guards.
        let listener2 = cluster
            .restart_node_unserved(2, SnapshotGates::install_only(), 512)
            .await;
        let follower1 = cluster.node(1);
        let follower2 = cluster.node(2);
        let pre_core_pause = follower2.pause_before_install_full_snapshot().await;
        let sm_pause = follower2.pause_during_install_snapshot().await;
        let pre_core_entered = follower2.install_pre_core_entered.notified();
        let sm_entered = follower2.store.install_sm_entered.notified();
        tokio::pin!(pre_core_entered, sm_entered);
        pre_core_entered.as_mut().enable();
        sm_entered.as_mut().enable();

        // Enable automatic elections on all voters (default 50ms heartbeat /
        // 150-300ms election timeout / 300ms lease) before serving so the
        // election pause engages at install gate acquisition.
        follower1.raft.runtime_config().elect(true);
        follower2.raft.runtime_config().elect(true);
        let term_before = leader.raft.metrics().borrow_watched().current_term;
        assert_eq!(
            leader.raft.metrics().borrow_watched().current_leader,
            Some(0)
        );

        cluster.start_node_server(2, listener2);

        tokio::time::timeout(std::time::Duration::from_secs(15), pre_core_entered)
            .await
            .expect("follower 2 reached pre-core install window");
        assert!(
            !follower2.raft.runtime_config().is_elect_enabled(),
            "election pause must already be active at gate acquisition before install_full_snapshot"
        );

        // Release pre-core pause so `install_full_snapshot` submits to RaftCore
        // and enters `RaftStateMachine::install_snapshot`, where it parks on
        // `sm_pause`.
        drop(pre_core_pause);
        tokio::time::timeout(std::time::Duration::from_secs(10), sm_entered)
            .await
            .expect("follower 2 entered SM install_snapshot");

        // 1. `append_entries_install_gate` MUST already be released during SM
        //    install so peer AppendEntries / heartbeats never block on our gate.
        assert!(
            follower2.append_entries_install_gate.try_read().is_ok(),
            "append_entries_install_gate must be released on SM install entry, not held through I1-I4"
        );

        // 2. Simulate a large snapshot taking 900ms (> 600ms max election
        //    deadline): follower 2 must not trigger a disruptive election or
        //    bump the cluster term.
        tokio::time::sleep(std::time::Duration::from_millis(900)).await;
        assert_eq!(
            leader.raft.metrics().borrow_watched().current_term,
            term_before,
            "leader term must remain stable while follower executes a slow SM install"
        );
        assert_eq!(
            leader.raft.metrics().borrow_watched().current_leader,
            Some(0),
            "leader 0 must remain leader throughout follower's slow SM install"
        );
        assert_eq!(
            follower2.raft.metrics().borrow_watched().current_term,
            term_before,
            "installing follower must not bump its term during a slow SM install"
        );
        assert_eq!(
            follower2.raft.metrics().borrow_watched().state,
            openraft::ServerState::Follower,
            "installing follower must stay a Follower during a slow SM install"
        );

        // 3. Let SM install finish; verify `elect` is restored, post-install
        //    lease refresh prevents an immediate election spike, and fresh
        //    writes replicate cleanly.
        drop(sm_pause);
        wait_for_applied_index(&follower2, snap_log_id.index).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !follower2.raft.runtime_config().is_elect_enabled() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("automatic elections restored on follower 2 after install completes");

        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            leader.raft.metrics().borrow_watched().current_term,
            term_before,
            "cluster term must stay stable after install completes and elections re-enable"
        );
        assert_eq!(
            follower2.raft.metrics().borrow_watched().current_term,
            term_before,
            "follower 2 term must stay stable after elections re-enable"
        );
        assert_eq!(
            leader.raft.metrics().borrow_watched().current_leader,
            Some(0),
            "leader 0 must remain leader after follower 2 install completes"
        );

        cluster
            .submit_record(snapshot_insert_record(8, 20, 7))
            .await;
        let final_idx = leader.published_prefix().last_applied.unwrap().index;
        wait_for_applied_index(&follower2, final_idx).await;
        cluster.shutdown_all().await;
    }

    #[tokio::test]
    async fn append_entries_install_gate_bounds_waiters_and_post_acquisition_hold() {
        // Phase A: waiter count cap — excess AppendEntries arriving while the
        // install gate is held drop/err immediately instead of piling up tasks.
        {
            let dir = tempfile::tempdir().expect("p2-2 waiter cap tempdir");
            let follower = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
            submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
            submit_snapshot_record(&follower, snapshot_insert_record(2, 11, 1)).await;
            let committed_now = follower.published_prefix().last_applied.unwrap();
            let valid_membership = follower.store.state.0.lock().await.last_membership.clone();
            let valid_replay = follower
                .applied_semantic_snapshot()
                .await
                .unwrap()
                .replay()
                .clone();
            let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
            follower.raft.runtime_config().elect(false);
            // Set a waiter timeout much longer than the Phase A check window so
            // queued waiters cannot time out and be miscounted as overflow drops
            // (ODB-RAFT-16 item 2).
            follower.set_append_entries_gate_wait_timeout(std::time::Duration::from_secs(30));

            let snap_index = committed_now.index + 2;
            let snap_log_id = RootRangeLogId::new(
                LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
                snap_index,
            );
            let (snap_bytes, snap_crc) = encode_test_snapshot_bytes(
                snap_log_id,
                valid_membership.clone(),
                &[0],
                1,
                &valid_replay,
            );

            let pre_core_pause = follower.pause_before_install_full_snapshot().await;
            let entered = follower.install_pre_core_entered.notified();
            tokio::pin!(entered);
            entered.as_mut().enable();

            let hdr = BinarySnapshotHeader {
                transfer_id: "p2-2-waiter-cap".to_owned(),
                vote: RootRangeVote::new_committed(10, 1),
                meta: RootRangeSnapshotMeta {
                    last_log_id: Some(snap_log_id),
                    last_membership: valid_membership,
                },
                total_len: snap_bytes.len() as u64,
                file_crc32: snap_crc,
            };
            let install_task =
                tokio::spawn(
                    async move { send_raw_binary_snapshot(addr, hdr, &snap_bytes, 256).await },
                );
            tokio::time::timeout(std::time::Duration::from_secs(10), entered)
                .await
                .expect("receiver holding install gate");

            let excess = 12usize;
            let total = MAX_APPEND_ENTRIES_INSTALL_GATE_WAITERS + excess;
            let mut handles = Vec::with_capacity(total);
            for _ in 0..total {
                let rpc = AppendEntriesRequest {
                    vote: RootRangeVote::new_committed(10, 1),
                    prev_log_id: Some(committed_now),
                    entries: Vec::new(),
                    leader_commit: None,
                };
                handles.push(tokio::spawn(async move {
                    let mut stream = TcpStream::connect(addr).await.expect("connect append");
                    write_json_frame(
                        &mut stream,
                        &RootRangeRaftRpcRequest::AppendEntries(Box::new(rpc)),
                    )
                    .await
                    .expect("write append");
                    read_json_frame::<RootRangeRaftRpcResponse>(&mut stream).await
                }));
            }

            // Excess tasks must overflow and close while `pre_core_pause` is STILL
            // held, with zero waiter timeouts (ODB-RAFT-16 item 2).
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let overflowed = follower
                        .append_entries_gate_overflow_drops
                        .load(Ordering::SeqCst);
                    let finished = handles.iter().filter(|h| h.is_finished()).count();
                    if overflowed >= excess as u64 && finished >= excess {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("excess AppendEntries tasks dropped early while install gate held");
            assert_eq!(
                follower
                    .append_entries_gate_overflow_drops
                    .load(Ordering::SeqCst),
                excess as u64,
                "exactly the excess AppendEntries tasks must drop via overflow"
            );
            assert_eq!(
                follower
                    .append_entries_gate_timeout_drops
                    .load(Ordering::SeqCst),
                0,
                "Phase A must never count timeout drops as overflow"
            );
            assert_eq!(
                handles.iter().filter(|h| h.is_finished()).count(),
                excess,
                "the queued waiters must remain parked until install finishes"
            );
            assert_eq!(
                follower.append_entries_gate_waiters.available_permits(),
                0,
                "at most MAX_APPEND_ENTRIES_INSTALL_GATE_WAITERS may wait on the gate"
            );

            drop(pre_core_pause);
            let ack = tokio::time::timeout(std::time::Duration::from_secs(10), install_task)
                .await
                .expect("install finishes")
                .expect("install join")
                .expect("install succeeds");
            assert!(ack.installed);

            for h in handles {
                let res = tokio::time::timeout(std::time::Duration::from_secs(10), h)
                    .await
                    .expect("append task finishes")
                    .expect("append join");
                assert!(
                    res.is_err(),
                    "dropped or superseded AppendEntries must close cleanly, got {res:?}"
                );
            }
            assert_eq!(
                follower.append_entries_gate_waiters.available_permits(),
                MAX_APPEND_ENTRIES_INSTALL_GATE_WAITERS,
                "all waiter permits must be returned after drain"
            );
            follower.shutdown().await.unwrap();
        }

        // Phase B: waiter timeout — a waiting AppendEntries drops early after
        // `append_entries_gate_wait_timeout` instead of hanging indefinitely.
        {
            let dir = tempfile::tempdir().expect("p2-2 waiter timeout tempdir");
            let follower = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
            submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
            let committed_now = follower.published_prefix().last_applied.unwrap();
            let valid_membership = follower.store.state.0.lock().await.last_membership.clone();
            let valid_replay = follower
                .applied_semantic_snapshot()
                .await
                .unwrap()
                .replay()
                .clone();
            follower.set_append_entries_gate_wait_timeout(std::time::Duration::from_millis(80));
            let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
            follower.raft.runtime_config().elect(false);

            let snap_log_id = RootRangeLogId::new(
                LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
                committed_now.index + 2,
            );
            let (snap_bytes, snap_crc) = encode_test_snapshot_bytes(
                snap_log_id,
                valid_membership.clone(),
                &[0],
                1,
                &valid_replay,
            );

            let pre_core_pause = follower.pause_before_install_full_snapshot().await;
            let entered = follower.install_pre_core_entered.notified();
            tokio::pin!(entered);
            entered.as_mut().enable();

            let hdr = BinarySnapshotHeader {
                transfer_id: "p2-2-waiter-timeout".to_owned(),
                vote: RootRangeVote::new_committed(10, 1),
                meta: RootRangeSnapshotMeta {
                    last_log_id: Some(snap_log_id),
                    last_membership: valid_membership,
                },
                total_len: snap_bytes.len() as u64,
                file_crc32: snap_crc,
            };
            let install_task =
                tokio::spawn(
                    async move { send_raw_binary_snapshot(addr, hdr, &snap_bytes, 256).await },
                );
            tokio::time::timeout(std::time::Duration::from_secs(10), entered)
                .await
                .expect("receiver holding install gate");

            let rpc = AppendEntriesRequest {
                vote: RootRangeVote::new_committed(10, 1),
                prev_log_id: Some(committed_now),
                entries: Vec::new(),
                leader_commit: None,
            };
            let mut stream = TcpStream::connect(addr).await.unwrap();
            write_json_frame(
                &mut stream,
                &RootRangeRaftRpcRequest::AppendEntries(Box::new(rpc)),
            )
            .await
            .unwrap();
            let reply = tokio::time::timeout(
                std::time::Duration::from_millis(800),
                read_json_frame::<RootRangeRaftRpcResponse>(&mut stream),
            )
            .await
            .expect("waiting AppendEntries must time out promptly while gate is still held");
            assert!(
                reply.is_err(),
                "timed-out AppendEntries must close connection cleanly, got {reply:?}"
            );
            assert_eq!(
                follower
                    .append_entries_gate_timeout_drops
                    .load(Ordering::SeqCst),
                1,
                "Phase B drop must be counted as a waiter timeout"
            );
            assert_eq!(
                follower
                    .append_entries_gate_overflow_drops
                    .load(Ordering::SeqCst),
                0,
                "Phase B single waiter must not trigger overflow"
            );
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while follower.append_entries_gate_waiters.available_permits()
                    != MAX_APPEND_ENTRIES_INSTALL_GATE_WAITERS
                {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("timed-out waiter releases its semaphore permit");

            drop(pre_core_pause);
            let ack = tokio::time::timeout(std::time::Duration::from_secs(10), install_task)
                .await
                .expect("install completes")
                .expect("install join")
                .expect("install succeeds");
            assert!(ack.installed);
            follower.shutdown().await.unwrap();
        }

        // Phase C: post-acquisition hold bound — holding `store.state` past
        // `install_gate_hold_timeout` aborts the receiver pre-check cleanly,
        // releases `append_entries_install_gate`, removes staging, and leaves
        // RaftCore alive.
        {
            let dir = tempfile::tempdir().expect("p2-2 hold bound tempdir");
            let follower = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
            submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
            let committed_now = follower.published_prefix().last_applied.unwrap();
            let valid_membership = follower.store.state.0.lock().await.last_membership.clone();
            let valid_replay = follower
                .applied_semantic_snapshot()
                .await
                .unwrap()
                .replay()
                .clone();
            follower.set_install_gate_hold_timeout(std::time::Duration::from_millis(120));
            let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
            follower.raft.runtime_config().elect(false);

            let snap_index = committed_now.index + 2;
            let snap_log_id = RootRangeLogId::new(
                LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
                snap_index,
            );
            let (snap_bytes, snap_crc) = encode_test_snapshot_bytes(
                snap_log_id,
                valid_membership.clone(),
                &[0],
                1,
                &valid_replay,
            );

            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream
                .write_all(&[BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION])
                .await
                .unwrap();
            let hdr = BinarySnapshotHeader {
                transfer_id: "p2-2-hold-bound".to_owned(),
                vote: RootRangeVote::new_committed(10, 1),
                meta: RootRangeSnapshotMeta {
                    last_log_id: Some(snap_log_id),
                    last_membership: valid_membership,
                },
                total_len: snap_bytes.len() as u64,
                file_crc32: snap_crc,
            };
            write_binary_snapshot_frame(
                &mut stream,
                BINARY_SNAPSHOT_KIND_HEADER,
                &serde_json::to_vec(&hdr).unwrap(),
            )
            .await
            .unwrap();
            stream.flush().await.unwrap();
            let hdr_ack = read_binary_snapshot_ack(&mut stream).await.unwrap();
            assert!(!hdr_ack.installed);

            // Lock `store.state` AFTER header acceptance so `validate_and_install_staged_snapshot`
            // blocks on the post-acquisition `apply_failed` check and hits `install_gate_hold_timeout`.
            let store_lock = follower.store.state.0.lock().await;
            let mut payload = Vec::with_capacity(8 + snap_bytes.len());
            payload.extend_from_slice(&0_u64.to_be_bytes());
            payload.extend_from_slice(&snap_bytes);
            write_binary_snapshot_frame(&mut stream, BINARY_SNAPSHOT_KIND_CHUNK, &payload)
                .await
                .unwrap();
            stream.flush().await.unwrap();

            let final_ack = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                read_binary_snapshot_ack(&mut stream),
            )
            .await
            .expect("post-acquisition hold timeout aborts transfer promptly");
            assert!(
                final_ack.is_err(),
                "timed-out post-acquisition hold must close connection cleanly, got {final_ack:?}"
            );
            drop(store_lock);

            // Gate released, staging cleaned up, and RaftCore still healthy.
            assert!(
                follower.append_entries_install_gate.try_read().is_ok(),
                "append_entries_install_gate must be released after post-acquisition timeout"
            );
            let staging = temp_state_path(&snapshot_generation_path(
                &dir.path().join("root-range"),
                snap_index,
            ));
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                while staging.exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("staging file cleaned up after hold timeout");
            assert_eq!(follower.install_snapshot_call_count(), 0);
            assert!(!follower.store.state.0.lock().await.apply_failed);
            follower.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn fixture_default_snapshot_gates_rest_in_install_only() {
        assert_eq!(
            SnapshotGates::default_for_build(),
            SnapshotGates::install_only(),
            "fixture/test builds must default to install_only (builds off) until 09f wires NodeConfig"
        );
        let dir = tempfile::tempdir().expect("default gates tempdir");
        let harness = RootRangeRaftHarness::new_single_node(0, dir.path())
            .await
            .expect("default single-node harness");
        assert!(harness.policy.snapshots_permitted());
        assert!(!harness.snapshot_build_enabled());
        harness.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn trigger_snapshot_fixture_one_shot_preserves_install_only_and_disabled_gates() {
        let dir = tempfile::tempdir().expect("p2-4 fixture gate restore tempdir");
        let harness = RootRangeRaftHarness::new_single_node(0, dir.path())
            .await
            .expect("default single-node harness");
        harness.initialize_cluster().await.unwrap();
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .unwrap();
        assert_eq!(harness.snapshot_gates(), SnapshotGates::install_only());

        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(1, 10)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(2, 11, 1)).await;
        let first_covered = harness.published_prefix().last_applied.unwrap();

        // Trigger a one-shot fixture build while resting in `install_only()`:
        // the build completes, yet persistent gates stay `install_only()`.
        harness
            .trigger_snapshot_fixture_one_shot()
            .await
            .expect("one-shot fixture trigger succeeds");
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if harness
                    .store
                    .state
                    .0
                    .lock()
                    .await
                    .current_snapshot
                    .as_ref()
                    .and_then(|meta| meta.last_log_id)
                    == Some(first_covered)
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("one-shot fixture build completes and selects snapshot");
        assert_eq!(
            harness.snapshot_gates(),
            SnapshotGates::install_only(),
            "trigger_snapshot_fixture must preserve install_only gates"
        );

        // A subsequent plain trigger without the fixture one-shot must still
        // be refused because `snapshot_build_enabled` remained false. Per
        // ODB-RAFT-17 R-5 / design §6.3, inactive Case 3 deferral leaves
        // `snapshot_last_error` unchanged and is observed directly via the
        // deferral counter rather than polling `lastError`.
        submit_snapshot_record(&harness, snapshot_insert_record(3, 12, 2)).await;
        harness.store.state.0.lock().await.snapshot_last_error =
            Some("prior F-1 build error".to_owned());
        let deferrals_before = harness
            .store
            .snapshot_build_inactive_deferrals
            .load(Ordering::SeqCst);
        harness.trigger_snapshot().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if harness
                    .store
                    .snapshot_build_inactive_deferrals
                    .load(Ordering::SeqCst)
                    > deferrals_before
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("subsequent plain trigger must remain blocked after one-shot fixture trigger");
        assert_eq!(
            harness
                .store
                .state
                .0
                .lock()
                .await
                .snapshot_last_error
                .as_deref(),
            Some("prior F-1 build error"),
            "inactive Case 3 deferral must leave snapshot_last_error unchanged (R-5)"
        );
        assert_eq!(
            harness
                .store
                .state
                .0
                .lock()
                .await
                .current_snapshot
                .as_ref()
                .and_then(|meta| meta.last_log_id),
            Some(first_covered),
            "no second snapshot built while snapshot_build_enabled is false"
        );

        // Same guarantee when starting from `SnapshotGates::disabled()`:
        // neither `snapshots_permitted` nor `snapshot_build_enabled` leaks on.
        harness.set_snapshot_gates(SnapshotGates::disabled());
        let second_covered = harness.published_prefix().last_applied.unwrap();
        harness
            .trigger_snapshot_fixture_one_shot()
            .await
            .expect("one-shot fixture trigger from disabled gates");
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if harness
                    .store
                    .state
                    .0
                    .lock()
                    .await
                    .current_snapshot
                    .as_ref()
                    .and_then(|meta| meta.last_log_id)
                    == Some(second_covered)
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("one-shot build completes from disabled gates");
        assert_eq!(
            harness.snapshot_gates(),
            SnapshotGates::disabled(),
            "trigger_snapshot_fixture must preserve disabled gates without leaking snapshots_permitted"
        );

        harness.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn install_election_pause_starts_at_gate_acquisition_and_restores_on_error() {
        // Phase A: election pause engages right at `append_entries_install_gate`
        // acquisition (before `install_full_snapshot`), preventing term bumps
        // across a slow pre-core check window, and restores on completion.
        {
            let dir = tempfile::tempdir().expect("raft16 election pause phase A tempdir");
            let follower = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
            submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&follower, snapshot_create_record(1, 10)).await;
            submit_snapshot_record(&follower, snapshot_insert_record(2, 11, 1)).await;
            let committed_now = follower.published_prefix().last_applied.unwrap();
            let valid_membership = follower.store.state.0.lock().await.last_membership.clone();
            let valid_replay = follower
                .applied_semantic_snapshot()
                .await
                .unwrap()
                .replay()
                .clone();
            let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
            // Pause elections only while chunks stream and pre-validation runs;
            // hold a shared read guard on `append_entries_install_gate` until
            // the receiver queues at `write_owned()`, then enable `elect(true)`
            // right before releasing the read guard so gate acquisition itself
            // is deterministically responsible for pausing elections even under
            // heavy parallel test load.
            follower.raft.runtime_config().elect(false);

            let snap_log_id = RootRangeLogId::new(
                LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
                committed_now.index + 2,
            );
            let (snap_bytes, snap_crc) = encode_test_snapshot_bytes(
                snap_log_id,
                valid_membership.clone(),
                &[0],
                1,
                &valid_replay,
            );

            let hold_gate_read = follower.append_entries_install_gate.read().await;
            let pre_core_pause = follower.pause_before_install_full_snapshot().await;
            let entered = follower.install_pre_core_entered.notified();
            tokio::pin!(entered);
            entered.as_mut().enable();

            let hdr = BinarySnapshotHeader {
                transfer_id: "raft16-election-pause-at-gate".to_owned(),
                vote: RootRangeVote::new_committed(10, 1),
                meta: RootRangeSnapshotMeta {
                    last_log_id: Some(snap_log_id),
                    last_membership: valid_membership,
                },
                total_len: snap_bytes.len() as u64,
                file_crc32: snap_crc,
            };
            let chunk_size = snap_bytes.len();
            let install_task = tokio::spawn(async move {
                send_raw_binary_snapshot(addr, hdr, &snap_bytes, chunk_size).await
            });
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while follower.append_entries_install_gate.try_read().is_ok() {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("receiver queued on append_entries_install_gate write lock");
            follower.raft.runtime_config().elect(true);
            drop(hold_gate_read);

            tokio::time::timeout(std::time::Duration::from_secs(10), entered)
                .await
                .expect("receiver reached pre-core pause after acquiring install gate");

            assert!(
                !follower.raft.runtime_config().is_elect_enabled(),
                "InstallElectionPause must be active immediately after gate acquisition"
            );
            // Hold pre-core pause past openraft's default lease + election timeout (~600ms).
            tokio::time::sleep(std::time::Duration::from_millis(700)).await;
            let metrics = follower.raft.metrics().borrow_watched().clone();
            assert_eq!(
                metrics.current_term, 10,
                "follower must not start a term-bumping election while holding install gate"
            );
            assert_eq!(metrics.state, openraft::ServerState::Follower);

            drop(pre_core_pause);
            let ack = tokio::time::timeout(std::time::Duration::from_secs(10), install_task)
                .await
                .expect("install completes")
                .expect("install join")
                .expect("install succeeds");
            assert!(ack.installed);
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while !follower.raft.runtime_config().is_elect_enabled() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("election pause restored after install completion");
            follower.shutdown().await.unwrap();
        }

        // Phase B: an early refusal after gate acquisition (e.g. panic
        // precondition 1) releases the gate and restores `elect(true)`.
        {
            let dir = tempfile::tempdir().expect("raft16 election pause phase B tempdir");
            let follower = Arc::new(start_single_node_snapshot_harness(dir.path()).await);
            submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
            let committed_now = follower.published_prefix().last_applied.unwrap();
            let valid_membership = follower.store.state.0.lock().await.last_membership.clone();
            let valid_replay = follower
                .applied_semantic_snapshot()
                .await
                .unwrap()
                .replay()
                .clone();
            let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
            assert!(follower.raft.runtime_config().is_elect_enabled());

            // Snapshot leader term (20) > installing vote term (10): fails
            // precondition 1 after acquiring `install_gate` and entering
            // `InstallElectionPause`.
            let snap_log_id = RootRangeLogId::new(
                LeaderIdOf::<RootRangeTypeConfig>::new_committed(20, 1),
                committed_now.index + 2,
            );
            let (snap_bytes, snap_crc) = encode_test_snapshot_bytes(
                snap_log_id,
                valid_membership.clone(),
                &[0],
                1,
                &valid_replay,
            );
            let hdr = BinarySnapshotHeader {
                transfer_id: "raft16-election-pause-early-err".to_owned(),
                vote: RootRangeVote::new_committed(10, 1),
                meta: RootRangeSnapshotMeta {
                    last_log_id: Some(snap_log_id),
                    last_membership: valid_membership,
                },
                total_len: snap_bytes.len() as u64,
                file_crc32: snap_crc,
            };
            let result = send_raw_binary_snapshot(addr, hdr, &snap_bytes, 256).await;
            assert!(
                result.is_err(),
                "precondition-1 violation must be refused, got {result:?}"
            );
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                while !follower.raft.runtime_config().is_elect_enabled()
                    || follower.append_entries_install_gate.try_read().is_err()
                {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("gate released and election pause restored on early refusal");
            follower.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn one_shot_fixture_permit_preserved_across_case3_preflight_refusals() {
        let dir = tempfile::tempdir().expect("raft16 one-shot permit tempdir");
        let harness = RootRangeRaftHarness::new_single_node(0, dir.path())
            .await
            .expect("single-node harness in install_only");
        assert_eq!(harness.snapshot_gates(), SnapshotGates::install_only());

        // 1. Refusal: `last_applied == None` (before initialize / any entry).
        harness
            .trigger_snapshot_fixture_one_shot()
            .await
            .expect("queue one-shot trigger before any applied entry");
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if harness
                    .store
                    .state
                    .0
                    .lock()
                    .await
                    .snapshot_last_error
                    .as_deref()
                    == Some("no applied log entry to snapshot")
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Case 3 hit no-applied-entry refusal");
        assert!(
            harness.policy.has_fixture_one_shot_build_permit(),
            "no-applied-entry Case 3 refusal must preserve the one-shot permit"
        );

        // Now initialize and submit entries; a plain trigger spends the
        // preserved permit and builds the snapshot.
        harness.initialize_cluster().await.unwrap();
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .unwrap();
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(1, 10)).await;
        let first_covered = harness.published_prefix().last_applied.unwrap();
        harness.trigger_snapshot().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let state_ready = {
                    let state = harness.store.state.0.lock().await;
                    state
                        .current_snapshot
                        .as_ref()
                        .and_then(|meta| meta.last_log_id)
                        == Some(first_covered)
                        && state.completed_snapshot.is_none()
                };
                let metrics_ready =
                    harness.raft.metrics().borrow_watched().snapshot == Some(first_covered);
                if state_ready && metrics_ready {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("preserved one-shot permit spawns snapshot once applied entry exists");
        assert!(
            !harness.policy.has_fixture_one_shot_build_permit(),
            "successful spawn must consume the one-shot permit"
        );

        // 2. Refusal: `already_covered` (no new entries since first snapshot).
        harness.store.state.0.lock().await.watchdog_pending = true;
        harness
            .trigger_snapshot_fixture_one_shot()
            .await
            .expect("queue one-shot trigger while already covered");
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if !harness.store.state.0.lock().await.watchdog_pending {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Case 3 hit already_covered refusal");
        assert!(
            harness.policy.has_fixture_one_shot_build_permit(),
            "already_covered Case 3 refusal must preserve the one-shot permit"
        );

        // 3. Refusal: `apply_failed == true`.
        submit_snapshot_record(&harness, snapshot_insert_record(2, 11, 1)).await;
        harness.store.state.0.lock().await.apply_failed = true;
        harness.trigger_snapshot().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if harness
                    .store
                    .state
                    .0
                    .lock()
                    .await
                    .snapshot_last_error
                    .as_deref()
                    == Some("Raft apply failed and the store requires recovery")
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Case 3 hit apply_failed refusal");
        assert!(
            harness.policy.has_fixture_one_shot_build_permit(),
            "apply_failed Case 3 refusal must preserve the one-shot permit"
        );

        // Clear `apply_failed` and prove the preserved permit still works.
        harness.store.state.0.lock().await.apply_failed = false;
        let second_covered = harness.published_prefix().last_applied.unwrap();
        harness.trigger_snapshot().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if harness
                    .store
                    .state
                    .0
                    .lock()
                    .await
                    .current_snapshot
                    .as_ref()
                    .and_then(|meta| meta.last_log_id)
                    == Some(second_covered)
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("preserved one-shot permit spawns snapshot after apply_failed clears");
        assert!(
            !harness.policy.has_fixture_one_shot_build_permit(),
            "permit consumed on actual spawn"
        );

        harness.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn snapshot_capability_rpc_round_trip_unknown_fields_and_oversized_refusal() {
        // 1. Permitted node answers receive_version = 1; gated node answers 0
        //    (and keeps gated JSON InstallSnapshot refusal + closed binary prologue).
        let dir = tempfile::tempdir().expect("capability rpc tempdir");
        let node = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_gates(
                0,
                dir.path(),
                BTreeMap::from([(0, BasicNode::new("127.0.0.1:0"))]),
                SnapshotGates::install_only(),
            )
            .await
            .expect("start capability rpc node"),
        );
        let addr = serve_follower_on_free_port(Arc::clone(&node)).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        write_json_frame(
            &mut stream,
            &RootRangeRaftRpcRequest::SnapshotCapability(SnapshotCapabilityRequest {}),
        )
        .await
        .unwrap();
        let reply: RootRangeRaftRpcResponse =
            read_json_frame_bounded(&mut stream, MAX_SNAPSHOT_CAPABILITY_FRAME_LEN)
                .await
                .expect("permitted capability reply");
        match reply {
            RootRangeRaftRpcResponse::SnapshotCapability(cap) => {
                assert_eq!(cap.snapshot_receive_version, 1);
                assert_eq!(cap.binary_version, env!("CARGO_PKG_VERSION"));
                assert!(!cap.finalized);
                assert!(!cap.build_active);
            }
            other => panic!("expected SnapshotCapability response, got {other:?}"),
        }

        // Switch to gated-off (`disabled()`) — responder still answers
        // `SnapshotCapability` with `snapshot_receive_version = 0`.
        node.set_snapshot_gates(SnapshotGates::disabled());
        let mut gated_stream = TcpStream::connect(addr).await.unwrap();
        write_json_frame(
            &mut gated_stream,
            &RootRangeRaftRpcRequest::SnapshotCapability(SnapshotCapabilityRequest {}),
        )
        .await
        .unwrap();
        let gated_reply: RootRangeRaftRpcResponse =
            read_json_frame_bounded(&mut gated_stream, MAX_SNAPSHOT_CAPABILITY_FRAME_LEN)
                .await
                .expect("gated capability reply");
        match gated_reply {
            RootRangeRaftRpcResponse::SnapshotCapability(cap) => {
                assert_eq!(cap.snapshot_receive_version, 0);
                assert!(!cap.finalized);
                assert!(!cap.build_active);
            }
            other => panic!("expected SnapshotCapability response, got {other:?}"),
        }

        // 2. Reject unknown fields in both request and response structs.
        let bad_req = br#"{"method":"SnapshotCapability","payload":{"extra":true}}"#;
        assert!(serde_json::from_slice::<RootRangeRaftRpcRequest>(bad_req).is_err());
        let bad_resp = br#"{"method":"SnapshotCapability","payload":{"snapshot_receive_version":1,"binary_version":"0.1.0","finalized":false,"build_active":false,"extra":1}}"#;
        assert!(serde_json::from_slice::<RootRangeRaftRpcResponse>(bad_resp).is_err());

        // Sending an unknown-field request over TCP closes cleanly without response.
        let mut bad_req_stream = TcpStream::connect(addr).await.unwrap();
        let bad_len = u32::try_from(bad_req.len()).unwrap().to_be_bytes();
        bad_req_stream.write_all(&bad_len).await.unwrap();
        bad_req_stream.write_all(bad_req).await.unwrap();
        assert!(
            read_json_frame_bounded::<RootRangeRaftRpcResponse>(
                &mut bad_req_stream,
                MAX_SNAPSHOT_CAPABILITY_FRAME_LEN
            )
            .await
            .is_err()
        );

        // 3. Refuse oversized frames BEFORE allocation (both server-side >16MiB
        //    and client-side >64KiB capability cap).
        let mut oversized_req = TcpStream::connect(addr).await.unwrap();
        let huge_len = (MAX_RAFT_RPC_FRAME_LEN as u32 + 1).to_be_bytes();
        oversized_req.write_all(&huge_len).await.unwrap();
        let mut probe_eof = [0u8; 1];
        let n = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            oversized_req.read(&mut probe_eof),
        )
        .await
        .expect("server rejects oversized frame promptly")
        .unwrap_or(0);
        assert_eq!(n, 0, "oversized frame header must close before allocation");

        // Client-side capability frame cap refuses >64KiB before reading body.
        let cap_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cap_addr = cap_listener.local_addr().unwrap();
        let fake_peer = tokio::spawn(async move {
            let (mut sock, _) = cap_listener.accept().await.unwrap();
            let oversized_resp_len = (MAX_SNAPSHOT_CAPABILITY_FRAME_LEN as u32 + 1).to_be_bytes();
            let _ = sock.write_all(&oversized_resp_len).await;
        });
        let mut client_stream = TcpStream::connect(cap_addr).await.unwrap();
        let err = read_json_frame_bounded::<RootRangeRaftRpcResponse>(
            &mut client_stream,
            MAX_SNAPSHOT_CAPABILITY_FRAME_LEN,
        )
        .await
        .expect_err("oversized capability response must be rejected before allocation");
        assert!(
            err.to_string().contains("too large"),
            "unexpected error: {err}"
        );
        let _ = fake_peer.await;

        node.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn corrupt_latch_aborts_startup_before_store_load_with_byte_identical_files() {
        // Seed a real store with a committed snapshot, a truncatable WAL tail,
        // and a reclaimable orphan file, then verify EVERY corrupt/invalid latch
        // shape fails `open_with_policy` BEFORE `RootRangeRaftStoreState::load`
        // (even with snapshots gated off) and leaves every file byte-identical.
        let dir = tempfile::tempdir().expect("corrupt latch matrix tempdir");
        {
            let harness = start_single_node_snapshot_harness(dir.path()).await;
            submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&harness, snapshot_create_record(1, 10)).await;
            let applied = harness.published_prefix().last_applied.unwrap();
            harness.set_rotation_test_fail_verify();
            harness.trigger_snapshot_until(applied).await;
            harness.shutdown().await.unwrap();
        }
        let snapshot_dir = dir.path().join("root-range");
        let wal_path = snapshot_dir.join("commit.wal");
        let state_path = snapshot_dir.join(RAFT_STORE_FILE);
        let orphan_path = snapshot_dir.join("snapshot-00000000000000000999.odsn.tmp");
        let rotate_tmp_path = snapshot_dir.join("commit.wal.rotate.tmp");
        // Append a truncatable WAL tail that `load` (R2') would truncate if reached.
        {
            use std::io::Write as _;
            let mut wal_file = std::fs::OpenOptions::new()
                .append(true)
                .open(&wal_path)
                .unwrap();
            wal_file.write_all(b"UNCOMMITTED_TAIL_BYTES").unwrap();
            wal_file.sync_all().unwrap();
        }
        std::fs::write(&orphan_path, b"reclaimable orphan staging").unwrap();
        std::fs::write(&rotate_tmp_path, b"reclaimable rotate tmp").unwrap();

        let state_bytes_before = std::fs::read(&state_path).unwrap();
        let wal_bytes_before = std::fs::read(&wal_path).unwrap();
        let orphan_bytes_before = std::fs::read(&orphan_path).unwrap();
        let rotate_bytes_before = std::fs::read(&rotate_tmp_path).unwrap();
        let snap_files_before: BTreeMap<String, Vec<u8>> = std::fs::read_dir(&snapshot_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".odsn"))
            .map(|e| {
                (
                    e.file_name().to_string_lossy().into_owned(),
                    std::fs::read(e.path()).unwrap(),
                )
            })
            .collect();
        assert!(!snap_files_before.is_empty());

        let latch_path = snapshot_cluster_latch_path(&snapshot_dir);
        let valid_log_id =
            RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 0), 1);
        let log_id_json = serde_json::to_string(&valid_log_id).unwrap();

        let invalid_cases: Vec<(&str, String)> = vec![
            ("malformed json", "{not json".to_owned()),
            (
                "unknown field",
                format!(
                    r#"{{"finalized":true,"receive_version":1,"membership_log_id":{log_id_json},"confirmed_voters":[0],"revoked_voters":[],"extra":1}}"#
                ),
            ),
            (
                "finalized false",
                format!(
                    r#"{{"finalized":false,"receive_version":1,"membership_log_id":{log_id_json},"confirmed_voters":[0],"revoked_voters":[]}}"#
                ),
            ),
            (
                "wrong receive_version 0",
                format!(
                    r#"{{"finalized":true,"receive_version":0,"membership_log_id":{log_id_json},"confirmed_voters":[0],"revoked_voters":[]}}"#
                ),
            ),
            (
                "wrong receive_version 2",
                format!(
                    r#"{{"finalized":true,"receive_version":2,"membership_log_id":{log_id_json},"confirmed_voters":[0],"revoked_voters":[]}}"#
                ),
            ),
            (
                "empty confirmed_voters",
                format!(
                    r#"{{"finalized":true,"receive_version":1,"membership_log_id":{log_id_json},"confirmed_voters":[],"revoked_voters":[]}}"#
                ),
            ),
            (
                "duplicate confirmed_voters",
                format!(
                    r#"{{"finalized":true,"receive_version":1,"membership_log_id":{log_id_json},"confirmed_voters":[0,0],"revoked_voters":[]}}"#
                ),
            ),
            (
                "revoked not subset of confirmed",
                format!(
                    r#"{{"finalized":true,"receive_version":1,"membership_log_id":{log_id_json},"confirmed_voters":[0],"revoked_voters":[1]}}"#
                ),
            ),
            (
                "missing membership_log_id",
                r#"{"finalized":true,"receive_version":1,"confirmed_voters":[0],"revoked_voters":[]}"#
                    .to_owned(),
            ),
            (
                "null membership_log_id",
                r#"{"finalized":true,"receive_version":1,"membership_log_id":null,"confirmed_voters":[0],"revoked_voters":[]}"#
                    .to_owned(),
            ),
        ];

        for (label, body) in &invalid_cases {
            std::fs::write(&latch_path, body).unwrap();
            let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
                dir.path(),
                crate::root_range::RootRangeAuthority::Standalone,
                vec![0],
            );
            // Validate even with snapshots gated OFF (`SnapshotGates::disabled()`).
            let res = RootRangeRaftStore::open_with_policy(
                root_range,
                dir.path(),
                Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::disabled())),
            )
            .await;
            assert!(
                res.is_err(),
                "corrupt latch case {label:?} must abort startup"
            );
            assert_eq!(
                std::fs::read(&state_path).unwrap(),
                state_bytes_before,
                "{label}: raft-state.json must stay byte-identical"
            );
            assert_eq!(
                std::fs::read(&wal_path).unwrap(),
                wal_bytes_before,
                "{label}: commit.wal (including tail) must stay byte-identical"
            );
            assert_eq!(
                std::fs::read(&orphan_path).unwrap(),
                orphan_bytes_before,
                "{label}: snapshot orphan must not be reclaimed"
            );
            assert_eq!(
                std::fs::read(&rotate_tmp_path).unwrap(),
                rotate_bytes_before,
                "{label}: rotate tmp must not be reclaimed"
            );
            for (name, bytes) in &snap_files_before {
                assert_eq!(
                    std::fs::read(snapshot_dir.join(name)).unwrap(),
                    *bytes,
                    "{label}: snapshot file {name} must stay byte-identical"
                );
            }
        }

        // Unreadable / non-file latch (directory in place of latch file) also aborts before load.
        std::fs::remove_file(&latch_path).unwrap();
        std::fs::create_dir(&latch_path).unwrap();
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            dir.path(),
            crate::root_range::RootRangeAuthority::Standalone,
            vec![0],
        );
        assert!(
            RootRangeRaftStore::open_with_policy(
                root_range,
                dir.path(),
                Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::disabled())),
            )
            .await
            .is_err(),
            "directory at latch path must abort startup"
        );
        assert_eq!(std::fs::read(&wal_path).unwrap(), wal_bytes_before);
        std::fs::remove_dir(&latch_path).unwrap();

        // Absence means unfinalized: startup now succeeds and ignores a stray
        // `snapshot-cluster-version.json.tmp` file (reclaiming only snapshot/rotate orphans).
        let stray_temp = temp_state_path(&latch_path);
        std::fs::write(&stray_temp, b"partial-corrupt-temp").unwrap();
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            dir.path(),
            crate::root_range::RootRangeAuthority::Standalone,
            vec![0],
        );
        let policy = Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::disabled()));
        let _store =
            RootRangeRaftStore::open_with_policy(root_range, dir.path(), Arc::clone(&policy))
                .await
                .expect("absent latch succeeds even with corrupt .tmp present");
        assert!(!policy.durable_latch_finalized.load(Ordering::SeqCst));
        assert!(
            stray_temp.exists(),
            "startup and reclaim_snapshot_orphans must ignore snapshot-cluster-version.json.tmp"
        );
        assert!(
            !orphan_path.exists(),
            "snapshot orphan reclaimed after load"
        );
        assert!(!rotate_tmp_path.exists(), "rotate tmp reclaimed after load");

        // Also seed a real `pending_wal_rotation` intent in `raft-state.json`
        // (spec §12 D-9 acceptance: "Seed a truncatable WAL tail, a migration
        // or pending intent and reclaimable orphans") and assert a corrupt
        // latch aborts BEFORE `load` resolves the intent, leaving
        // `raft-state.json` and `commit.wal` byte-identical.
        let intent_dir = tempfile::tempdir().expect("corrupt latch intent tempdir");
        {
            let harness = start_single_node_snapshot_harness(intent_dir.path()).await;
            submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
            submit_snapshot_record(&harness, snapshot_create_record(1, 10)).await;
            let applied = harness.published_prefix().last_applied.unwrap();
            harness.set_rotation_test_fail_verify();
            harness.trigger_snapshot_until(applied).await;
            harness.shutdown().await.unwrap();
        }
        let intent_snap_dir = intent_dir.path().join("root-range");
        let intent_state_path = intent_snap_dir.join(RAFT_STORE_FILE);
        let intent_wal_path = intent_snap_dir.join("commit.wal");
        let mut doc: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&intent_state_path).unwrap()).unwrap();
        let applied_wal_len = doc["applied_wal_len"].as_u64().unwrap();
        let snap_log_id = doc["current_snapshot"]["last_log_id"].clone();
        let snap_count = doc["snapshot_base"]["applied_normal_count"]
            .as_u64()
            .unwrap();
        let snap_abs = doc["snapshot_base"]["wal_abs_offset"].as_u64().unwrap();
        doc["pending_wal_rotation"] = serde_json::json!({
            "from_wal_len": applied_wal_len,
            "suffix_len": applied_wal_len - snap_abs,
            "new_wal_base": {
                "log_id": snap_log_id,
                "applied_normal_count": snap_count,
                "wal_abs_offset": snap_abs,
            }
        });
        std::fs::write(&intent_state_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
        let intent_state_before = std::fs::read(&intent_state_path).unwrap();
        let intent_wal_before = std::fs::read(&intent_wal_path).unwrap();

        let intent_latch_path = snapshot_cluster_latch_path(&intent_snap_dir);
        std::fs::write(&intent_latch_path, "{corrupt-intent-latch").unwrap();
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            intent_dir.path(),
            crate::root_range::RootRangeAuthority::Standalone,
            vec![0],
        );
        assert!(
            RootRangeRaftStore::open_with_policy(
                root_range,
                intent_dir.path(),
                Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::disabled())),
            )
            .await
            .is_err(),
            "corrupt latch must abort startup before pending_wal_rotation resolution"
        );
        assert_eq!(
            std::fs::read(&intent_state_path).unwrap(),
            intent_state_before,
            "pending_wal_rotation intent in raft-state.json must stay byte-identical"
        );
        assert_eq!(
            std::fs::read(&intent_wal_path).unwrap(),
            intent_wal_before,
            "commit.wal must stay byte-identical when corrupt latch aborts before intent resolution"
        );
        // Removing the corrupt latch lets `open_with_policy` resolve the intent cleanly.
        std::fs::remove_file(&intent_latch_path).unwrap();
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            intent_dir.path(),
            crate::root_range::RootRangeAuthority::Standalone,
            vec![0],
        );
        let _resolved = RootRangeRaftStore::open_with_policy(
            root_range,
            intent_dir.path(),
            Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::disabled())),
        )
        .await
        .expect("removing corrupt latch resolves seeded pending_wal_rotation cleanly");
        let after_doc: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&intent_state_path).unwrap()).unwrap();
        assert!(
            after_doc.get("pending_wal_rotation").is_none(),
            "startup load actually resolved and persisted the cleared pending_wal_rotation intent"
        );
    }

    #[tokio::test]
    async fn snapshot_cluster_latch_crash_matrix_l1_to_l3_first_write_and_replacement() {
        let m1 = RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 0), 1);
        let m2 = RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 0), 2);
        let latch_v1 = SnapshotClusterVersionLatch {
            finalized: true,
            receive_version: 1,
            membership_log_id: m1,
            confirmed_voters: BTreeSet::from([0, 1, 2]),
            revoked_voters: BTreeSet::new(),
        };
        let latch_v2 = SnapshotClusterVersionLatch {
            finalized: true,
            receive_version: 1,
            membership_log_id: m2,
            confirmed_voters: BTreeSet::from([0, 1, 2]),
            revoked_voters: BTreeSet::from([2]),
        };

        // --- First write (old = absent) ---
        for crash_point in [
            LATCH_CRASH_L1_BEFORE_SYNC,
            LATCH_CRASH_L1_AFTER_SYNC,
            LATCH_CRASH_L2_BEFORE_DIR_SYNC,
            LATCH_CRASH_L3_BEFORE_PUBLISH,
        ] {
            let dir = tempfile::tempdir().expect("latch crash first write dir");
            let snap_dir = dir.path().join("root-range");
            let err = persist_snapshot_cluster_latch(&snap_dir, &latch_v1, crash_point)
                .await
                .expect_err("injected crash must return Err");
            let recovered = load_and_validate_snapshot_cluster_latch(&snap_dir)
                .await
                .expect("recovery after crash must yield complete record or absent");
            match crash_point {
                LATCH_CRASH_L1_BEFORE_SYNC | LATCH_CRASH_L1_AFTER_SYNC => {
                    assert!(!err.renamed);
                    assert_eq!(recovered, None, "L1 first write recovers old (absent)");
                    assert!(
                        temp_state_path(&snapshot_cluster_latch_path(&snap_dir)).exists(),
                        "L1 leaves temp file ignored by startup"
                    );
                }
                LATCH_CRASH_L2_BEFORE_DIR_SYNC => {
                    assert!(err.renamed && !err.dir_synced);
                    assert!(
                        recovered.is_none() || recovered.as_ref() == Some(&latch_v1),
                        "L2 first write recovers old or new"
                    );
                }
                LATCH_CRASH_L3_BEFORE_PUBLISH => {
                    assert!(err.renamed && err.dir_synced);
                    assert_eq!(
                        recovered.as_ref(),
                        Some(&latch_v1),
                        "L3 first write recovers new"
                    );
                }
                _ => unreachable!(),
            }
        }

        // --- Replacement write (old = latch_v1, new = latch_v2) ---
        for crash_point in [
            LATCH_CRASH_L1_BEFORE_SYNC,
            LATCH_CRASH_L1_AFTER_SYNC,
            LATCH_CRASH_L2_BEFORE_DIR_SYNC,
            LATCH_CRASH_L3_BEFORE_PUBLISH,
        ] {
            let dir = tempfile::tempdir().expect("latch crash replacement dir");
            let snap_dir = dir.path().join("root-range");
            persist_snapshot_cluster_latch(&snap_dir, &latch_v1, LATCH_CRASH_NONE)
                .await
                .expect("seed v1 latch");
            let err = persist_snapshot_cluster_latch(&snap_dir, &latch_v2, crash_point)
                .await
                .expect_err("injected crash must return Err");
            let recovered = load_and_validate_snapshot_cluster_latch(&snap_dir)
                .await
                .expect("recovery after replacement crash must yield complete record");
            match crash_point {
                LATCH_CRASH_L1_BEFORE_SYNC | LATCH_CRASH_L1_AFTER_SYNC => {
                    assert!(!err.renamed);
                    assert_eq!(
                        recovered.as_ref(),
                        Some(&latch_v1),
                        "L1 replacement recovers old"
                    );
                    assert!(temp_state_path(&snapshot_cluster_latch_path(&snap_dir)).exists());
                    // Next successful rewrite truncates, reuses and removes temp by rename.
                    persist_snapshot_cluster_latch(&snap_dir, &latch_v2, LATCH_CRASH_NONE)
                        .await
                        .expect("retry succeeds");
                    assert!(!temp_state_path(&snapshot_cluster_latch_path(&snap_dir)).exists());
                    assert_eq!(
                        load_and_validate_snapshot_cluster_latch(&snap_dir)
                            .await
                            .unwrap()
                            .as_ref(),
                        Some(&latch_v2)
                    );
                }
                LATCH_CRASH_L2_BEFORE_DIR_SYNC => {
                    assert!(err.renamed && !err.dir_synced);
                    assert!(
                        recovered.as_ref() == Some(&latch_v1)
                            || recovered.as_ref() == Some(&latch_v2),
                        "L2 replacement recovers old or new"
                    );
                }
                LATCH_CRASH_L3_BEFORE_PUBLISH => {
                    assert!(err.renamed && err.dir_synced);
                    assert_eq!(
                        recovered.as_ref(),
                        Some(&latch_v2),
                        "L3 replacement recovers new"
                    );
                }
                _ => unreachable!(),
            }
        }
    }

    fn test_stored_membership(
        log_id: Option<RootRangeLogId>,
        voters: &[OpenDbRaftNodeId],
        learners: &[OpenDbRaftNodeId],
        addrs: &[(OpenDbRaftNodeId, &str)],
    ) -> StoredMembershipOf<RootRangeTypeConfig> {
        let voter_set: BTreeSet<OpenDbRaftNodeId> = voters.iter().copied().collect();
        let mut nodes: BTreeMap<OpenDbRaftNodeId, BasicNode> = BTreeMap::new();
        for &id in voters.iter().chain(learners.iter()) {
            let addr = addrs
                .iter()
                .find(|(nid, _)| *nid == id)
                .map(|(_, a)| (*a).to_owned())
                .unwrap_or_else(|| format!("127.0.0.1:{}", 17000 + id));
            nodes.insert(id, BasicNode::new(addr));
        }
        let membership =
            openraft::Membership::new(vec![voter_set], nodes).expect("valid test membership");
        StoredMembership::new(log_id, membership)
    }

    fn test_log_id(term: u64, node: u64, index: u64) -> RootRangeLogId {
        RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(term, node),
            index,
        )
    }

    #[tokio::test]
    async fn prober_unknown_handling_backoff_and_stray_temp_cleanup() {
        // 1. Spawn three mock peer listeners covering EOF, decode-close (garbage),
        //    and timeout (silent stall). All three must map to `unknown` with
        //    exponential backoff and NEVER set D-3.
        let eof_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let eof_addr = eof_listener.local_addr().unwrap().to_string();
        let eof_task = tokio::spawn(async move {
            while let Ok((stream, _)) = eof_listener.accept().await {
                drop(stream);
            }
        });

        let decode_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let decode_addr = decode_listener.local_addr().unwrap().to_string();
        let decode_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = decode_listener.accept().await {
                let garbage = b"not-valid-json";
                let len = u32::try_from(garbage.len()).unwrap().to_be_bytes();
                let _ = stream.write_all(&len).await;
                let _ = stream.write_all(garbage).await;
                drop(stream);
            }
        });

        let timeout_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let timeout_addr = timeout_listener.local_addr().unwrap().to_string();
        let timeout_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = timeout_listener.accept().await {
                held.push(stream);
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            }
        });

        let dir = tempfile::tempdir().expect("prober unknown tempdir");
        let snap_dir = dir.path().join("root-range");
        std::fs::create_dir_all(&snap_dir).unwrap();
        let stray_temp = temp_state_path(&snapshot_cluster_latch_path(&snap_dir));
        std::fs::write(&stray_temp, b"stray-l1-temp").unwrap();

        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            dir.path(),
            crate::root_range::RootRangeAuthority::Standalone,
            vec![0, 1, 2, 3],
        );
        let store =
            RootRangeRaftStore::open_with_policy(root_range, dir.path(), Arc::clone(&policy))
                .await
                .expect("open store ignores stray temp");
        assert!(
            stray_temp.exists(),
            "open_with_policy must ignore snapshot-cluster-version.json.tmp"
        );

        let clock = ManualProberClock::new(1_000);
        let prober_cfg = SnapshotProberConfig {
            probe_interval: std::time::Duration::from_millis(500),
            freshness_window: std::time::Duration::from_secs(30),
            probe_timeout: std::time::Duration::from_millis(120),
            unknown_backoff_base: std::time::Duration::from_millis(250),
            unknown_backoff_max: std::time::Duration::from_secs(2),
            ..SnapshotProberConfig::default()
        };
        let m1 = test_log_id(1, 0, 1);
        let membership = test_stored_membership(
            Some(m1),
            &[0, 1, 2, 3],
            &[],
            &[
                (1, eof_addr.as_str()),
                (2, decode_addr.as_str()),
                (3, timeout_addr.as_str()),
            ],
        );
        let write_lock = tokio::sync::Mutex::new(());

        // Pass 1: all three unknown peers fail and receive base backoff (250ms).
        reconcile_snapshot_cluster_pass(
            0,
            &store,
            &policy,
            &snap_dir,
            &write_lock,
            &clock,
            &prober_cfg,
            &membership,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        let status = policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert!(!status.finalized);
        assert!(!status.build_eligible);
        assert_eq!(
            status.build_inactive_reason,
            Some("awaiting-voter-confirmation")
        );
        assert_eq!(status.peers.len(), 3);
        for peer in &status.peers {
            assert_eq!(peer.state, "unknown");
            assert_eq!(peer.receive_version, None);
            assert_eq!(peer.binary_version, None);
            assert_eq!(peer.observed_age_ms, None);
        }
        {
            let st = policy.lock_cluster();
            assert!(
                st.d3_incapable_voters.is_empty(),
                "unknown probes must never set D-3"
            );
            for pid in [1_u64, 2, 3] {
                let rec = st.peer_probes.get(&pid).expect("probe record created");
                assert_eq!(rec.consecutive_unknowns, 1);
                assert_eq!(rec.next_probe_at, std::time::Duration::from_millis(1_250));
            }
        }

        // Advance less than backoff (100ms): no re-probe occurs yet.
        clock.advance(std::time::Duration::from_millis(100));
        reconcile_snapshot_cluster_pass(
            0,
            &store,
            &policy,
            &snap_dir,
            &write_lock,
            &clock,
            &prober_cfg,
            &membership,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert_eq!(
            policy.lock_cluster().peer_probes[&1].consecutive_unknowns,
            1,
            "backoff must prevent spamming before next_probe_at"
        );

        // Advance past backoff (200ms -> t=1300ms): second failure doubles backoff to 500ms.
        clock.advance(std::time::Duration::from_millis(200));
        reconcile_snapshot_cluster_pass(
            0,
            &store,
            &policy,
            &snap_dir,
            &write_lock,
            &clock,
            &prober_cfg,
            &membership,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        {
            let st = policy.lock_cluster();
            assert_eq!(st.peer_probes[&1].consecutive_unknowns, 2);
            assert_eq!(
                st.peer_probes[&1].next_probe_at,
                std::time::Duration::from_millis(1_800)
            );
        }

        // 2. R-2: real harness prober unlinks stray `snapshot-cluster-version.json.tmp`
        //    once after startup validation succeeds.
        let dir2 = tempfile::tempdir().expect("r2 stray temp harness dir");
        let snap_dir2 = dir2.path().join("root-range");
        std::fs::create_dir_all(&snap_dir2).unwrap();
        let stray_temp2 = temp_state_path(&snapshot_cluster_latch_path(&snap_dir2));
        std::fs::write(&stray_temp2, b"stray-l1-temp-for-prober").unwrap();
        let harness = RootRangeRaftHarness::new_with_snapshot_config(
            0,
            dir2.path(),
            BTreeMap::from([(0, BasicNode::new("127.0.0.1:0"))]),
            cfg,
        )
        .await
        .expect("harness starts with stray latch temp present");
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while stray_temp2.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("prober must unlink stray latch temp file once after startup validation (R-2)");
        harness.shutdown().await.unwrap();

        eof_task.abort();
        decode_task.abort();
        timeout_task.abort();
    }

    #[tokio::test]
    async fn prober_no_vacuous_finalization_on_empty_voter_set_and_self_only_finalization() {
        // Case A: no latch + empty voter set -> never latches, awaiting-voter-confirmation.
        let dir = tempfile::tempdir().expect("empty voter set tempdir");
        let snap_dir = dir.path().join("root-range");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            dir.path(),
            crate::root_range::RootRangeAuthority::Standalone,
            vec![0],
        );
        let store =
            RootRangeRaftStore::open_with_policy(root_range, dir.path(), Arc::clone(&policy))
                .await
                .unwrap();
        let clock = ManualProberClock::new(100);
        let prober_cfg = SnapshotProberConfig::default();
        let write_lock = tokio::sync::Mutex::new(());
        let empty_membership = StoredMembershipOf::<RootRangeTypeConfig>::default();

        reconcile_snapshot_cluster_pass(
            0,
            &store,
            &policy,
            &snap_dir,
            &write_lock,
            &clock,
            &prober_cfg,
            &empty_membership,
            || None,
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(!snapshot_cluster_latch_path(&snap_dir).exists());
        let st_empty = policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert!(!st_empty.finalized);
        assert!(!st_empty.build_eligible);
        assert_eq!(
            st_empty.build_inactive_reason,
            Some("awaiting-voter-confirmation")
        );
        assert!(st_empty.peers.is_empty());
        assert!(st_empty.confirmed_voters.is_empty());

        // Case B: empty voter set WITH a log_id (still empty V) -> also never finalizes!
        let m_empty = test_log_id(1, 0, 1);
        let empty_voters_with_id = test_stored_membership(Some(m_empty), &[], &[0], &[]);
        reconcile_snapshot_cluster_pass(
            0,
            &store,
            &policy,
            &snap_dir,
            &write_lock,
            &clock,
            &prober_cfg,
            &empty_voters_with_id,
            || Some(m_empty),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(!snapshot_cluster_latch_path(&snap_dir).exists());
        assert!(!policy.build_eligible());

        // Case C: real `{self}` membership arrives -> self-confirms with NO network probe.
        let m_self = test_log_id(1, 0, 2);
        let self_only = test_stored_membership(Some(m_self), &[0], &[], &[]);
        policy.set_applied_membership_id(Some(m_self));
        reconcile_snapshot_cluster_pass(
            0,
            &store,
            &policy,
            &snap_dir,
            &write_lock,
            &clock,
            &prober_cfg,
            &self_only,
            || Some(m_self),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(snapshot_cluster_latch_path(&snap_dir).exists());
        let st_self = policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert!(st_self.finalized);
        assert!(st_self.build_eligible);
        assert!(st_self.build_active);
        assert_eq!(st_self.build_inactive_reason, None);
        assert!(st_self.peers.is_empty());
        assert_eq!(st_self.confirmed_voters, vec![0]);

        // Case D: existing latch + empty voter set -> preserves latch file on disk,
        // reports `membership-unconfirmed`, empty arrays, and `build_eligible == false`.
        let latch_bytes_before = std::fs::read(snapshot_cluster_latch_path(&snap_dir)).unwrap();
        reconcile_snapshot_cluster_pass(
            0,
            &store,
            &policy,
            &snap_dir,
            &write_lock,
            &clock,
            &prober_cfg,
            &empty_membership,
            || None,
            LATCH_CRASH_NONE,
        )
        .await;
        assert_eq!(
            std::fs::read(snapshot_cluster_latch_path(&snap_dir)).unwrap(),
            latch_bytes_before,
            "empty voter set must preserve existing latch file untouched"
        );
        let st_latched_empty =
            policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert!(st_latched_empty.finalized);
        assert!(!st_latched_empty.build_eligible);
        assert_eq!(
            st_latched_empty.build_inactive_reason,
            Some("membership-unconfirmed")
        );
        assert!(st_latched_empty.peers.is_empty());
        assert!(st_latched_empty.confirmed_voters.is_empty());
    }

    #[tokio::test]
    async fn prober_learner_self_and_removed_self_excluded_from_confirmation() {
        let dir = tempfile::tempdir().expect("learner-self tempdir");
        let snap_dir = dir.path().join("root-range");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            dir.path(),
            crate::root_range::RootRangeAuthority::Standalone,
            vec![1, 2],
        );
        let store =
            RootRangeRaftStore::open_with_policy(root_range, dir.path(), Arc::clone(&policy))
                .await
                .unwrap();
        let clock = ManualProberClock::new(100);
        let prober_cfg = SnapshotProberConfig::default();
        let write_lock = tokio::sync::Mutex::new(());

        // Self is node 9 (a learner; voters are {1, 2}).
        let m1 = test_log_id(1, 1, 1);
        let learner_membership = test_stored_membership(Some(m1), &[1, 2], &[9], &[]);
        observe_effective_membership(&policy, &learner_membership, clock.now());
        policy.set_applied_membership_id(Some(m1));

        // Only voter 1 confirms; voter 2 unconfirmed -> must NOT finalize and
        // self (9) must NEVER appear in confirmed_voters or peers.
        record_peer_capability_probe_outcome(
            &policy,
            1,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        assert!(
            plan_snapshot_cluster_latch_update(
                &policy,
                9,
                m1,
                Some(m1),
                None,
                clock.now(),
                prober_cfg.freshness_window,
            )
            .is_none(),
            "learner-self must block when voter 2 is unconfirmed"
        );

        // Voter 2 also confirms -> latch contains ONLY {1, 2}, NOT learner 9.
        record_peer_capability_probe_outcome(
            &policy,
            2,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        let planned = plan_snapshot_cluster_latch_update(
            &policy,
            9,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("all real voters confirmed");
        assert_eq!(planned.confirmed_voters, BTreeSet::from([1, 2]));
        assert!(!planned.confirmed_voters.contains(&9));
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            planned,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        let status = policy.snapshot_cluster_status(9, clock.now(), prober_cfg.freshness_window);
        assert_eq!(status.confirmed_voters, vec![1, 2]);
        assert_eq!(
            status.peers.iter().map(|p| p.node_id).collect::<Vec<_>>(),
            vec![1, 2],
            "peers must list only effective voters (excluding learner self)"
        );

        // Removed self (node 9 not even in `nodes` at m2; voters {1, 2}):
        // self is still excluded and must not self-confirm.
        let m2 = test_log_id(1, 1, 2);
        let removed_self_membership = test_stored_membership(Some(m2), &[1, 2], &[], &[]);
        observe_effective_membership(&policy, &removed_self_membership, clock.now());
        {
            let mut st = store.state.0.lock().await;
            st.last_membership = removed_self_membership.clone();
            st.last_applied_membership_transition = Some((Some(m1), m2));
        }
        policy.set_applied_membership_id(Some(m2));
        let planned2 = plan_snapshot_cluster_latch_update(
            &policy,
            9,
            m2,
            Some(m2),
            Some((Some(m1), m2)),
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("continuing voters 1,2 carry forward while removed self is excluded");
        assert_eq!(planned2.confirmed_voters, BTreeSet::from([1, 2]));
        assert!(!planned2.confirmed_voters.contains(&9));
    }

    #[tokio::test]
    async fn prober_r1_apply_pair_continuity_coalesced_watch_and_restart_gap() {
        let dir = tempfile::tempdir().expect("r1 continuity tempdir");
        let snap_dir = dir.path().join("root-range");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        let clock = ManualProberClock::new(1_000);
        let prober_cfg = SnapshotProberConfig::default();
        let write_lock = tokio::sync::Mutex::new(());

        // Start finalized at m1 = {0, 1, 2} (self = 0).
        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1, 2], &[], &[]);
        observe_effective_membership(&policy, &mem1, clock.now());
        policy.set_applied_membership_id(Some(m1));
        for peer in [1_u64, 2] {
            record_peer_capability_probe_outcome(
                &policy,
                peer,
                m1,
                Ok(SnapshotCapabilityResponse {
                    snapshot_receive_version: 1,
                    binary_version: "0.1.0".to_owned(),
                    finalized: false,
                    build_active: false,
                }),
                clock.now(),
                &prober_cfg,
            );
        }
        let latch1 = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("initial latch m1");
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch1,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(policy.build_eligible());

        // 1. R-1: Single-step transition m1 ({0,1,2}) -> m2 ({0,1,2,3}) where
        //    voter 1 and 2 are silent, voter 3 replies `1`, and `apply()` has
        //    NOT applied m2 yet (`applied_id == Some(m1)`).
        //    Under R-1, the prober MUST retry (return None without wiping
        //    carryover) until `applied_id == Some(m2)`.
        let m2 = test_log_id(1, 0, 2);
        let mem2 = test_stored_membership(Some(m2), &[0, 1, 2, 3], &[], &[]);
        observe_effective_membership(&policy, &mem2, clock.now());
        assert!(!policy.build_eligible());
        record_peer_capability_probe_outcome(
            &policy,
            3,
            m2,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        // Apply has NOT reached m2 yet -> retry (no latch rewrite yet!).
        assert!(
            plan_snapshot_cluster_latch_update(
                &policy,
                0,
                m2,
                Some(m1),
                None,
                clock.now(),
                prober_cfg.freshness_window,
            )
            .is_none(),
            "R-1: when applied_membership_id != successor, must retry without discarding carryover"
        );
        assert_eq!(policy.durable_latch().unwrap().membership_log_id, m1);

        // Now `apply()` applies m2 and records `(Some(m1), m2)`: silent
        // continuing voters 1 and 2 carry forward, and new voter 3 is fresh `1`!
        policy.set_applied_membership_id(Some(m2));
        let latch2 = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m2,
            Some(m2),
            Some((Some(m1), m2)),
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("verified single-step transition carries forward silent continuing voters");
        assert_eq!(latch2.membership_log_id, m2);
        assert_eq!(latch2.confirmed_voters, BTreeSet::from([0, 1, 2, 3]));
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch2,
            || Some(m2),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(policy.build_eligible());

        // 2. Coalesced watch `{0,1,2,3}(m2) -> {0,1,2}(m3) -> {0,1,2,3}(m4)`
        //    where watch only observes m2 -> m4 while `apply()` recorded
        //    `(Some(m3), m4)` (NOT `(Some(m2), m4)`): NO carryover is allowed;
        //    EVERY current voter must provide a fresh `1`!
        let m3 = test_log_id(1, 0, 3);
        let m4 = test_log_id(1, 0, 4);
        let mem4 = test_stored_membership(Some(m4), &[0, 1, 2, 3], &[], &[]);
        observe_effective_membership(&policy, &mem4, clock.now());
        policy.set_applied_membership_id(Some(m4));
        let latch4_partial = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m4,
            Some(m4),
            Some((Some(m3), m4)),
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("self (0) alone survives as freshly confirmed");
        assert_eq!(
            latch4_partial.confirmed_voters,
            BTreeSet::from([0]),
            "coalesced watch gap must not carry forward voters 1, 2, or 3"
        );
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch4_partial,
            || Some(m4),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(
            !policy.build_eligible(),
            "must stay paused until every voter freshly confirms m4"
        );

        // 3. Same gap across restart (new policy loaded from disk latch at m4,
        //    then observes m5 with `applied_pair == None` and `prev_observed == None`):
        //    requires fresh `1` from every current voter!
        let loaded = load_and_validate_snapshot_cluster_latch(&snap_dir)
            .await
            .unwrap();
        let restarted = SnapshotRuntimePolicy::from_config(&cfg);
        let m5 = test_log_id(1, 0, 5);
        restarted.initialize_from_startup(loaded, Some(m5));
        let mem5 = test_stored_membership(Some(m5), &[0, 1, 2, 3], &[], &[]);
        observe_effective_membership(&restarted, &mem5, clock.now());
        let latch5_partial = plan_snapshot_cluster_latch_update(
            &restarted,
            0,
            m5,
            Some(m5),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("only local self confirms without fresh remote probes after restart gap");
        assert_eq!(latch5_partial.confirmed_voters, BTreeSet::from([0]));
        assert!(!restarted.build_eligible());
    }

    #[tokio::test]
    async fn prober_removal_pruning_id_reuse_late_replies_and_injectable_clock() {
        let dir = tempfile::tempdir().expect("removal reuse tempdir");
        let snap_dir = dir.path().join("root-range");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        let clock = ManualProberClock::new(10_000);
        let prober_cfg = SnapshotProberConfig {
            freshness_window: std::time::Duration::from_secs(30),
            ..SnapshotProberConfig::default()
        };
        let write_lock = tokio::sync::Mutex::new(());

        // Finalize {0, 1, 2} at m1.
        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1, 2], &[], &[]);
        observe_effective_membership(&policy, &mem1, clock.now());
        policy.set_applied_membership_id(Some(m1));
        for peer in [1_u64, 2] {
            record_peer_capability_probe_outcome(
                &policy,
                peer,
                m1,
                Ok(SnapshotCapabilityResponse {
                    snapshot_receive_version: 1,
                    binary_version: "0.1.0".to_owned(),
                    finalized: false,
                    build_active: false,
                }),
                clock.now(),
                &prober_cfg,
            );
        }
        let latch1 = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .unwrap();
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch1,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(policy.build_eligible());

        // Remove voter 2 at m2 = {0, 1} (single verified step within freshness window).
        clock.advance(std::time::Duration::from_secs(1));
        let m2 = test_log_id(1, 0, 2);
        let mem2 = test_stored_membership(Some(m2), &[0, 1], &[], &[]);
        observe_effective_membership(&policy, &mem2, clock.now());
        policy.set_applied_membership_id(Some(m2));
        let latch2 = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m2,
            Some(m2),
            Some((Some(m1), m2)),
            clock.now(),
            prober_cfg.freshness_window,
        )
        .unwrap();
        assert_eq!(
            latch2.confirmed_voters,
            BTreeSet::from([0, 1]),
            "removed voter 2 must be pruned from confirmed_voters"
        );
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch2,
            || Some(m2),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(policy.build_eligible());
        assert!(
            !policy.lock_cluster().peer_probes.contains_key(&2),
            "removed voter 2 must be pruned from peer_probes once absent from membership and latch"
        );

        // Re-add ID 2 at m3 = {0, 1, 2} STILL within the 30s freshness window!
        clock.advance(std::time::Duration::from_secs(1));
        let m3 = test_log_id(1, 0, 3);
        let mem3 = test_stored_membership(Some(m3), &[0, 1, 2], &[], &[]);
        observe_effective_membership(&policy, &mem3, clock.now());
        policy.set_applied_membership_id(Some(m3));

        // A late reply from voter 2 bound to old membership m1 MUST be ignored.
        record_peer_capability_probe_outcome(
            &policy,
            2,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        let latch3_before_2 = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m3,
            Some(m3),
            Some((Some(m2), m3)),
            clock.now(),
            prober_cfg.freshness_window,
        )
        .unwrap();
        assert_eq!(
            latch3_before_2.confirmed_voters,
            BTreeSet::from([0, 1]),
            "re-added ID 2 must not be confirmed by prior history or late m1 reply"
        );
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch3_before_2,
            || Some(m3),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(!policy.build_eligible());
        let st_waiting =
            policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert_eq!(
            st_waiting.build_inactive_reason,
            Some("membership-unconfirmed")
        );
        // Peer 2 shows `unknown` with retained last versions/age (not confirmed!).
        let peer2 = st_waiting.peers.iter().find(|p| p.node_id == 2).unwrap();
        assert_eq!(peer2.state, "unknown");
        assert_eq!(peer2.receive_version, Some(1));
        assert_eq!(peer2.binary_version.as_deref(), Some("0.1.0"));

        // Fresh `1` bound to m3 confirms re-added ID 2 and resumes eligibility.
        record_peer_capability_probe_outcome(
            &policy,
            2,
            m3,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        let latch3_full = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m3,
            Some(m3),
            Some((Some(m2), m3)),
            clock.now(),
            prober_cfg.freshness_window,
        )
        .unwrap();
        assert_eq!(latch3_full.confirmed_voters, BTreeSet::from([0, 1, 2]));
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch3_full,
            || Some(m3),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(policy.build_eligible());

        // Advance injectable monotonic clock past freshness window (35s > 30s)
        // with NO wall-clock sleep: peer 2 transitions to `unknown`, keeps last
        // versions and exact increasing `observedAgeMs`, while confirmed status
        // on disk stays intact (`build_eligible` stays true on probe expiry alone!).
        clock.advance(std::time::Duration::from_secs(35));
        let st_expired =
            policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert!(st_expired.build_eligible);
        assert_eq!(st_expired.confirmed_voters, vec![0, 1, 2]);
        let peer2_exp = st_expired.peers.iter().find(|p| p.node_id == 2).unwrap();
        assert_eq!(peer2_exp.state, "unknown");
        assert_eq!(peer2_exp.receive_version, Some(1));
        assert_eq!(peer2_exp.binary_version.as_deref(), Some("0.1.0"));
        // ODB-RAFT-18: bounded assertion, not an exact equality — the age must
        // be at least the injected 35 s advance and within a small scheduling
        // slack, so a loaded CI runner cannot flake this test.
        let age_ms = peer2_exp
            .observed_age_ms
            .expect("expired peer keeps its age");
        assert!(
            (35_000..=40_000).contains(&age_ms),
            "observed_age_ms {age_ms} must be bounded near the injected 35 s advance"
        );
    }

    #[tokio::test]
    async fn prober_fresh_capability_zero_revocation_persistence_latch_error_and_probe_loss() {
        let dir = tempfile::tempdir().expect("capability zero tempdir");
        let snap_dir = dir.path().join("root-range");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        let clock = ManualProberClock::new(5_000);
        let prober_cfg = SnapshotProberConfig {
            freshness_window: std::time::Duration::from_secs(30),
            ..SnapshotProberConfig::default()
        };
        let write_lock = tokio::sync::Mutex::new(());

        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1], &[], &[]);
        observe_effective_membership(&policy, &mem1, clock.now());
        policy.set_applied_membership_id(Some(m1));
        record_peer_capability_probe_outcome(
            &policy,
            1,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        let latch1 = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .unwrap();
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch1,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(policy.build_eligible());

        // 1. Probe loss alone (unknown) on confirmed voter 1 leaves builds eligible.
        record_peer_capability_probe_outcome(&policy, 1, m1, Err(()), clock.now(), &prober_cfg);
        assert!(policy.build_eligible());

        // 2. Explicit `0` from confirmed voter 1 blocks builds IMMEDIATELY even
        //    before the revocation write succeeds, and excludes 1 from confirmedVoters.
        clock.advance(std::time::Duration::from_secs(2));
        record_peer_capability_probe_outcome(
            &policy,
            1,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 0,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        assert!(
            !policy.build_eligible(),
            "explicit 0 must pause build_eligible immediately"
        );
        let st_pending =
            policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert_eq!(
            st_pending.confirmed_voters,
            vec![0],
            "pending revocation must be excluded from confirmedVoters"
        );
        assert_eq!(st_pending.peers[0].state, "not-capable");

        // 3. Inject latch rewrite failure: sets `latchError`, keeps paused.
        let revoke_plan = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("revocation rewrite planned");
        assert_eq!(revoke_plan.revoked_voters, BTreeSet::from([1]));
        assert!(revoke_plan.finalized, "no rewrite clears finalized");
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            revoke_plan.clone(),
            || Some(m1),
            LATCH_CRASH_L1_BEFORE_SYNC,
        )
        .await;
        assert!(policy.latch_error().is_some());
        assert!(!policy.build_eligible());

        // Retry succeeds: clears `latchError`, persists `revoked_voters: [1]`.
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            revoke_plan,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert_eq!(policy.latch_error(), None);
        assert!(!policy.build_eligible());

        // 4. Advance clock past freshness window: revocation persists through expiry!
        clock.advance(std::time::Duration::from_secs(60));
        let st_exp = policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert!(!st_exp.build_eligible);
        assert_eq!(st_exp.peers[0].state, "unknown");
        assert_eq!(st_exp.peers[0].receive_version, Some(0));
        assert_eq!(st_exp.confirmed_voters, vec![0]);

        // 5. Restart from disk: revocation persists across restart!
        let loaded = load_and_validate_snapshot_cluster_latch(&snap_dir)
            .await
            .unwrap()
            .expect("revoked latch persisted");
        assert_eq!(loaded.revoked_voters, BTreeSet::from([1]));
        let restarted = SnapshotRuntimePolicy::from_config(&cfg);
        restarted.initialize_from_startup(Some(loaded), Some(m1));
        observe_effective_membership(&restarted, &mem1, clock.now());
        assert!(!restarted.build_eligible());

        // 6. Fresh `1` from voter 1 restores it by clearing revocation.
        record_peer_capability_probe_outcome(
            &restarted,
            1,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        let restore_plan = plan_snapshot_cluster_latch_update(
            &restarted,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("fresh 1 clears revocation");
        assert!(restore_plan.revoked_voters.is_empty());
        commit_snapshot_cluster_latch_update(
            &restarted,
            &snap_dir,
            &write_lock,
            restore_plan,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(restarted.build_eligible());
        assert!(restarted.effective_snapshot_build_enabled());
    }

    #[tokio::test]
    async fn prober_failed_revocation_write_stays_paused_across_zero_expiry() {
        let dir = tempfile::tempdir().expect("revocation expiry tempdir");
        let snap_dir = dir.path().join("root-range");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        let clock = ManualProberClock::new(10_000);
        let prober_cfg = SnapshotProberConfig {
            freshness_window: std::time::Duration::from_secs(30),
            ..SnapshotProberConfig::default()
        };
        let write_lock = tokio::sync::Mutex::new(());

        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1], &[], &[]);
        observe_effective_membership(&policy, &mem1, clock.now());
        policy.set_applied_membership_id(Some(m1));
        record_peer_capability_probe_outcome(
            &policy,
            1,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        let latch1 = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .unwrap();
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch1,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(policy.build_eligible());

        // Explicit `0` from voter 1 followed by a failed revocation rewrite.
        clock.advance(std::time::Duration::from_secs(1));
        record_peer_capability_probe_outcome(
            &policy,
            1,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 0,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        let revoke_plan = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("revocation rewrite planned");
        assert_eq!(revoke_plan.revoked_voters, BTreeSet::from([1]));
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            revoke_plan,
            || Some(m1),
            LATCH_CRASH_L1_BEFORE_SYNC,
        )
        .await;
        assert!(policy.latch_error().is_some());
        assert!(!policy.build_eligible());
        assert!(!policy.effective_snapshot_build_enabled());

        // Advance manual clock past the 30s freshness window so voter 1's `0`
        // reply expires while the disk failure is still unresolved.
        clock.advance(std::time::Duration::from_secs(60));
        let retry_plan = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("expired 0 reply must NOT drop unpersisted revocation or lift pause");
        assert_eq!(retry_plan.revoked_voters, BTreeSet::from([1]));
        assert!(policy.latch_error().is_some());
        assert!(
            !policy.build_eligible(),
            "build_eligible must remain false while latchError/pending revocation is unresolved"
        );
        assert!(!policy.effective_snapshot_build_enabled());
        let st = policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert_eq!(st.confirmed_voters, vec![0]);
        assert_eq!(st.build_inactive_reason, Some("membership-unconfirmed"));
        assert_eq!(st.peers[0].state, "unknown");

        // Retry finally succeeds: clears `latchError` and durably persists revocation.
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            retry_plan,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert_eq!(policy.latch_error(), None);
        assert!(!policy.build_eligible());
        let on_disk = load_and_validate_snapshot_cluster_latch(&snap_dir)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(on_disk.revoked_voters, BTreeSet::from([1]));

        // Even if a subsequent latch write error leaves `update_pending = false`,
        // `latch_error.is_some()` itself keeps builds ineligible until a durable
        // rewrite clears it.
        record_peer_capability_probe_outcome(
            &policy,
            1,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        let restore_plan = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .unwrap();
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            restore_plan,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(policy.build_eligible());
        {
            let mut st = policy.lock_cluster();
            st.latch_error = Some("injected latch write failure".to_owned());
            st.recompute_build_eligible(true, true);
        }
        assert!(!policy.build_eligible());
        assert!(!policy.effective_snapshot_build_enabled());
        // Planning with `latch_error.is_some()` schedules a rewrite even when
        // confirmed/revoked sets match disk so recovery can clear `latchError`.
        let recovery_plan = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .expect("latchError must schedule a durable rewrite to clear itself");
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            recovery_plan,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert_eq!(policy.latch_error(), None);
        assert!(policy.build_eligible());
    }

    #[tokio::test]
    async fn prober_steady_state_and_zero_backoff_skips_store_lock_and_prunes_removed_peers() {
        let dir = tempfile::tempdir().expect("prober backoff tempdir");
        let snap_dir = dir.path().join("root-range");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            dir.path(),
            crate::root_range::RootRangeAuthority::Standalone,
            vec![0, 1, 2],
        );
        let store =
            RootRangeRaftStore::open_with_policy(root_range, dir.path(), Arc::clone(&policy))
                .await
                .unwrap();
        let clock = ManualProberClock::new(10_000);
        let prober_cfg = SnapshotProberConfig::default();
        let write_lock = tokio::sync::Mutex::new(());

        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1, 2], &[], &[]);
        observe_effective_membership(&policy, &mem1, clock.now());
        policy.set_applied_membership_id(Some(m1));

        // Confirmed fresh `1` replies schedule the next probe at
        // `confirmed_probe_interval` (`freshness_window / 4` = 7.5s), not 250ms.
        for peer in [1_u64, 2] {
            record_peer_capability_probe_outcome(
                &policy,
                peer,
                m1,
                Ok(SnapshotCapabilityResponse {
                    snapshot_receive_version: 1,
                    binary_version: "0.1.0".to_owned(),
                    finalized: false,
                    build_active: false,
                }),
                clock.now(),
                &prober_cfg,
            );
        }
        let latch1 = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m1,
            Some(m1),
            None,
            clock.now(),
            prober_cfg.freshness_window,
        )
        .unwrap();
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch1,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert!(policy.build_eligible());
        let expected_next = clock
            .now()
            .saturating_add(prober_cfg.effective_confirmed_interval());
        assert_eq!(
            prober_cfg.effective_confirmed_interval(),
            std::time::Duration::from_millis(7_500)
        );
        {
            let st = policy.lock_cluster();
            assert_eq!(st.peer_probes.get(&1).unwrap().next_probe_at, expected_next);
            assert_eq!(st.peer_probes.get(&2).unwrap().next_probe_at, expected_next);
        }
        assert_eq!(
            next_prober_sleep_duration(0, &policy, clock.now(), &prober_cfg),
            std::time::Duration::from_millis(7_500)
        );

        // Steady-state `reconcile_snapshot_cluster_pass` MUST NOT acquire
        // `store.state.0.lock()` (holding the store mutex proves it does not
        // contend with `apply()` when membership matches the latch).
        {
            let _held_store_mutex = store.state.0.lock().await;
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                reconcile_snapshot_cluster_pass(
                    0,
                    &store,
                    &policy,
                    &snap_dir,
                    &write_lock,
                    &clock,
                    &prober_cfg,
                    &mem1,
                    || Some(m1),
                    LATCH_CRASH_NONE,
                ),
            )
            .await
            .expect("steady-state pass must not acquire store mutex");
        }

        // Repeated capability `0` replies back off exponentially up to
        // `unknown_backoff_max` instead of hammering every 250ms forever.
        let mut expected_backoffs = [250_u64, 500, 1_000, 2_000, 4_000, 5_000, 5_000];
        for ms in &mut expected_backoffs {
            let t = clock.now();
            record_peer_capability_probe_outcome(
                &policy,
                2,
                m1,
                Ok(SnapshotCapabilityResponse {
                    snapshot_receive_version: 0,
                    binary_version: "0.1.0".to_owned(),
                    finalized: false,
                    build_active: false,
                }),
                t,
                &prober_cfg,
            );
            assert_eq!(
                policy
                    .lock_cluster()
                    .peer_probes
                    .get(&2)
                    .unwrap()
                    .next_probe_at,
                t.saturating_add(std::time::Duration::from_millis(*ms)),
                "capability 0 reply must back off by {ms}ms"
            );
            clock.advance(std::time::Duration::from_millis(*ms));
        }

        // Removing peer 2 from membership and updating the latch prunes peer 2
        // from `peer_probes` while retaining active voter 1.
        let m2 = test_log_id(1, 0, 2);
        let mem2 = test_stored_membership(Some(m2), &[0, 1], &[], &[]);
        observe_effective_membership(&policy, &mem2, clock.now());
        policy.set_applied_membership_id(Some(m2));
        let latch2 = plan_snapshot_cluster_latch_update(
            &policy,
            0,
            m2,
            Some(m2),
            Some((Some(m1), m2)),
            clock.now(),
            prober_cfg.freshness_window,
        )
        .unwrap();
        commit_snapshot_cluster_latch_update(
            &policy,
            &snap_dir,
            &write_lock,
            latch2,
            || Some(m2),
            LATCH_CRASH_NONE,
        )
        .await;
        {
            let st = policy.lock_cluster();
            assert!(!st.peer_probes.contains_key(&2));
            assert!(st.peer_probes.contains_key(&1));
        }
    }

    #[tokio::test]
    async fn three_node_mixed_cluster_blocks_until_third_voter_advertises_one_then_activates_09f2()
    {
        // Real 3-node cluster on real TCP peer listeners:
        // - Nodes 0 and 1: permitted + armed (`build_configured = true`) via SnapshotConfig
        // - Node 2: gated off (`snapshots_permitted = false, build_configured = false`),
        //   answering `SnapshotCapability` with `0`.
        let dir = tempfile::tempdir().expect("3-node mixed cluster tempdir");
        let mut listeners = Vec::with_capacity(3);
        let mut addrs = Vec::with_capacity(3);
        for _ in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(listener.local_addr().unwrap());
            listeners.push(listener);
        }
        let members: BTreeMap<OpenDbRaftNodeId, BasicNode> = (0..3)
            .map(|id| (id as u64, BasicNode::new(addrs[id].to_string())))
            .collect();
        let node_dirs: Vec<PathBuf> = (0..3).map(|id| dir.path().join(format!("n{id}"))).collect();

        let mut armed_cfg = SnapshotConfig::default_for_build();
        armed_cfg.snapshots_permitted = true;
        armed_cfg.build_configured = true;
        let mut gated_cfg = SnapshotConfig::default_for_build();
        gated_cfg.snapshots_permitted = false;
        gated_cfg.build_configured = false;

        let mut nodes = Vec::with_capacity(3);
        let mut servers = Vec::with_capacity(3);
        for (id, listener) in listeners.into_iter().enumerate() {
            let cfg = if id < 2 {
                armed_cfg.clone()
            } else {
                gated_cfg.clone()
            };
            let harness = Arc::new(
                RootRangeRaftHarness::new_with_snapshot_config(
                    id as u64,
                    &node_dirs[id],
                    members.clone(),
                    cfg,
                )
                .await
                .expect("start mixed cluster node"),
            );
            if id != 0 {
                harness.raft.runtime_config().elect(false);
            }
            let serve_node = Arc::clone(&harness);
            servers.push(tokio::spawn(async move {
                let _ = serve_node.serve_peer_rpc_with_listener(listener).await;
            }));
            nodes.push(harness);
        }
        nodes[0].initialize_cluster().await.unwrap();
        nodes[0]
            .wait_for_leader(0, std::time::Duration::from_secs(30))
            .await
            .unwrap();

        // Submit records (retrying transient NotLeader/LeaseExpired as in
        // ThreeNodeCluster::submit_record) and verify healthy apply &
        // replication across all 3 nodes.
        for record in [
            CommitRecord::root_bootstrap(vec![0, 1, 2]),
            snapshot_create_record(1, 10),
            snapshot_insert_record(2, 11, 1),
        ] {
            let deadline = Instant::now() + std::time::Duration::from_secs(30);
            loop {
                match nodes[0]
                    .submit(RootRangeCommand {
                        records: vec![record.clone()],
                        base_records: None,
                    })
                    .await
                {
                    Ok(response) => {
                        assert_eq!(response, RootRangeResponse::Applied);
                        break;
                    }
                    Err(OpenDbError::NotLeader { .. }) if Instant::now() < deadline => {
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                    Err(err) => panic!("submit mixed-cluster test record: {err}"),
                }
            }
        }
        let idx = nodes[0].published_prefix().last_applied.unwrap().index;
        wait_for_applied_index(&nodes[1], idx).await;
        wait_for_applied_index(&nodes[2], idx).await;

        // Wait (event-driven on `prober_state_notify`, with a generous
        // bounded timeout for loaded CI hosts) until nodes 0 and 1 observe
        // node 2 advertising `0` (`not-capable`).
        for n in &nodes[0..2] {
            n.snapshot_prober_notify.notify_waiters();
        }
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let n0 = nodes[0].store.prober_state_notify.notified();
                let n1 = nodes[1].store.prober_state_notify.notified();
                tokio::pin!(n0, n1);
                n0.as_mut().enable();
                n1.as_mut().enable();

                let s0 = nodes[0].snapshot_cluster_status();
                let s1 = nodes[1].snapshot_cluster_status();
                let p0_2 = s0.peers.iter().find(|p| p.node_id == 2);
                let p1_2 = s1.peers.iter().find(|p| p.node_id == 2);
                if p0_2.is_some_and(|p| p.state == "not-capable" && p.receive_version == Some(0))
                    && p1_2
                        .is_some_and(|p| p.state == "not-capable" && p.receive_version == Some(0))
                {
                    break;
                }
                tokio::select! {
                    _ = n0 => {}
                    _ = n1 => {}
                    _ = tokio::time::sleep(std::time::Duration::from_millis(200)) => {}
                }
            }
        })
        .await
        .expect("armed voters observe gated voter 2 advertising 0");

        for id in 0..2 {
            let st = nodes[id].snapshot_cluster_status();
            assert!(
                !st.finalized,
                "node {id} must not finalize while node 2 is 0"
            );
            assert!(!st.build_eligible);
            assert_eq!(
                st.build_inactive_reason,
                Some("awaiting-voter-confirmation")
            );
            assert!(
                !snapshot_cluster_latch_path(&node_dirs[id].join("root-range")).exists(),
                "node {id} must not write latch file while node 2 advertises 0"
            );
            assert!(
                nodes[id]
                    .store
                    .state
                    .0
                    .lock()
                    .await
                    .current_snapshot
                    .is_none()
            );
            assert!(nodes[id].purged_log_id_fixture().await.is_none());
        }

        // Now make node 2 capable and armed. All 3 voters must latch, and
        // 09f-2 activates the final §10.1 AND: once every voter is
        // confirmed and the latch membership matches the applied
        // membership, `snapshot_build_enabled()` becomes true and the
        // forwarder syncs `snapshot_byte_threshold > 0` on all 3 nodes.
        nodes[2].set_snapshot_build_configured(true, true);
        for n in &nodes {
            n.snapshot_prober_notify.notify_waiters();
            n.store.watchdog_notify.notify_waiters();
        }
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let p0 = nodes[0].store.prober_state_notify.notified();
                let p1 = nodes[1].store.prober_state_notify.notified();
                let p2 = nodes[2].store.prober_state_notify.notified();
                let w2 = nodes[2].store.watchdog_notify.notified();
                tokio::pin!(p0, p1, p2, w2);
                p0.as_mut().enable();
                p1.as_mut().enable();
                p2.as_mut().enable();
                w2.as_mut().enable();

                let mut all_ready = true;
                for n in &nodes {
                    if !n.snapshot_build_enabled()
                        || n.store.state.0.lock().await.snapshot_byte_threshold == 0
                    {
                        all_ready = false;
                        break;
                    }
                }
                if all_ready {
                    break;
                }
                tokio::select! {
                    _ = p0 => {}
                    _ = p1 => {}
                    _ = p2 => {}
                    _ = w2 => {}
                    _ = tokio::time::sleep(std::time::Duration::from_millis(200)) => {}
                }
            }
        })
        .await
        .expect("all 3 voters latch and activate once node 2 advertises 1");

        // Verify durable latch on disk + 09f-2 invariant: the final AND
        // is active — `snapshot_build_enabled()` reflects the §10.1
        // effective predicate (true once latched and applied), and the
        // byte threshold is armed from the operator-armed config.
        for id in 0..3 {
            let latch = load_and_validate_snapshot_cluster_latch(&node_dirs[id].join("root-range"))
                .await
                .expect("valid latch on disk")
                .expect("latch written");
            assert_eq!(latch.confirmed_voters, BTreeSet::from([0, 1, 2]));
            assert!(latch.revoked_voters.is_empty());
            assert!(nodes[id].snapshot_build_eligible());
            assert!(nodes[id].policy.effective_snapshot_build_enabled());
            // 09f-2: the final AND is active — builds are enabled once
            // the cluster is finalized and the applied membership
            // matches the latch.
            assert!(
                nodes[id].snapshot_build_enabled(),
                "09f-2 must activate ordinary builds once every voter latches"
            );
            // 09f-2: the byte watchdog is armed from the operator-armed
            // SnapshotConfig (default_for_build uses the §10.1 default
            // 256 MiB threshold, nonzero).
            assert!(
                nodes[id].store.state.0.lock().await.snapshot_byte_threshold > 0,
                "09f-2 must arm the byte watchdog threshold from config"
            );
            assert_eq!(nodes[id].snapshot_transfer_bytes_sent(), 0);
        }

        for srv in servers {
            srv.abort();
            let _ = srv.await;
        }
        for node in nodes {
            node.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn d3_suppression_classifier_positive_and_four_negatives() {
        let dir = tempfile::tempdir().expect("d3 classifier tempdir");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        let clock = ManualProberClock::new(1_000);
        let prober_cfg = SnapshotProberConfig::default();

        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1], &[], &[]);
        observe_effective_membership(&policy, &mem1, clock.now());
        policy.set_applied_membership_id(Some(m1));
        {
            let mut st = policy.lock_cluster();
            st.latch = Some(SnapshotClusterVersionLatch {
                finalized: true,
                receive_version: 1,
                membership_log_id: m1,
                confirmed_voters: BTreeSet::from([0, 1]),
                revoked_voters: BTreeSet::new(),
            });
            st.recompute_build_eligible(true, true);
        }
        assert!(policy.build_eligible());

        // Negative 1: EOF / network failure (probe Err) NEVER sets D-3.
        record_peer_capability_probe_outcome(&policy, 1, m1, Err(()), clock.now(), &prober_cfg);
        assert!(policy.lock_cluster().d3_incapable_voters.is_empty());

        // Negative 2: explicit capability `0` NEVER sets D-3.
        record_peer_capability_probe_outcome(
            &policy,
            1,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 0,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        assert!(policy.lock_cluster().d3_incapable_voters.is_empty());

        // Negative 3: permitted-node JSON refusal ("require binary snapshot framing")
        // and non-InstallSnapshot responses NEVER set D-3.
        let binary_req_err = openraft::StorageError::write_snapshot(
            None,
            <RootRangeTypeConfig as openraft::type_config::TypeConfigExt>::err_from_string(
                "root range raft snapshots require binary snapshot framing",
            ),
        );
        assert!(!policy.record_peer_install_snapshot_response(
            1,
            &RootRangeRaftRpcResponse::InstallSnapshot(Err(RaftError::Fatal(Fatal::from(
                binary_req_err
            )))),
        ));
        assert!(policy.lock_cluster().d3_incapable_voters.is_empty());

        // Negative 4: invoke the REAL `TcpRaftNetwork::full_snapshot` path while
        // `snapshot_build_enabled()` is false; verify it produces the sender's
        // local `StreamingError::Unreachable` carrying `"disabled in milestone 1"`
        // and leaves D-3 unset.
        let dummy_snap_path = dir.path().join("dummy.odsn");
        std::fs::write(&dummy_snap_path, vec![0_u8; 64]).unwrap();
        let mut client = TcpRaftNetwork {
            target: 1,
            node: BasicNode::new("127.0.0.1:1"),
            policy: Arc::clone(&policy),
        };
        assert!(!policy.snapshot_build_enabled());
        let local_err = client
            .full_snapshot(
                RootRangeVote::new_committed(1, 0),
                openraft::storage::Snapshot {
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(m1),
                        last_membership: mem1.clone(),
                    },
                    snapshot: SnapshotFile::from_file(
                        fs::File::open(&dummy_snap_path).await.unwrap(),
                    ),
                },
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(2)),
            )
            .await
            .expect_err("disabled sender must refuse locally with Unreachable");
        assert!(
            matches!(local_err, StreamingError::Unreachable(_)),
            "expected local Unreachable, got {local_err:?}"
        );
        assert!(
            local_err.to_string().contains("disabled in milestone 1"),
            "local refusal must still carry pre-lot wording: {local_err}"
        );
        assert!(policy.lock_cluster().d3_incapable_voters.is_empty());

        // Restore fresh `1` and clear pending revocation so we test D-3 directly.
        {
            let mut st = policy.lock_cluster();
            st.pending_revocations.clear();
            st.update_pending = false;
            st.recompute_build_eligible(true, true);
        }
        assert!(policy.build_eligible());

        // Positive: receiver's explicit JSON `InstallSnapshot` `Fatal` carrying
        // "disabled in milestone 1" sets D-3 immediately for process lifetime!
        let pre_lot_err = openraft::StorageError::write_snapshot(
            None,
            <RootRangeTypeConfig as openraft::type_config::TypeConfigExt>::err_from_string(
                "root range raft snapshots are disabled in milestone 1",
            ),
        );
        assert!(policy.record_peer_install_snapshot_response(
            1,
            &RootRangeRaftRpcResponse::InstallSnapshot(Err(RaftError::Fatal(Fatal::from(
                pre_lot_err
            )))),
        ));
        assert!(!policy.build_eligible());
        let st_d3 = policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert_eq!(
            st_d3.build_inactive_reason,
            Some("incapable-voter-detected")
        );
        assert_eq!(st_d3.peers[0].state, "incapable-flagged");

        // Fresh capability `1` cannot clear process-lifetime D-3 flag.
        record_peer_capability_probe_outcome(
            &policy,
            1,
            m1,
            Ok(SnapshotCapabilityResponse {
                snapshot_receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: false,
                build_active: false,
            }),
            clock.now(),
            &prober_cfg,
        );
        assert!(!policy.build_eligible());
        let st_d3_after =
            policy.snapshot_cluster_status(0, clock.now(), prober_cfg.freshness_window);
        assert_eq!(st_d3_after.peers[0].state, "incapable-flagged");
    }

    #[tokio::test]
    async fn d3_suppression_real_listener_explicit_json_fatal_sets_flag() {
        let dir = tempfile::tempdir().expect("d3 real listener positive tempdir");
        // Real gated-off peer listener (node 1) answering JSON `InstallSnapshot`
        // with the exact pre-lot `Fatal` ("disabled in milestone 1") and closing
        // binary `S` prologues.
        let follower_dir = dir.path().join("follower");
        let follower = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_gates(
                1,
                &follower_dir,
                BTreeMap::from([(1, BasicNode::new("in-process-root-range-1"))]),
                SnapshotGates::disabled(),
            )
            .await
            .expect("create gated-off follower"),
        );
        follower.raft.runtime_config().elect(false);
        follower
            .initialize_single_node()
            .await
            .expect("init follower");
        let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;

        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1], &[], &[]);
        let make_finalized_policy = |send_enabled: bool| {
            let mut cfg = SnapshotConfig::default_for_build();
            cfg.snapshots_permitted = true;
            cfg.build_configured = true;
            let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
            if send_enabled {
                policy.set_gates(SnapshotGates::enabled());
            }
            observe_effective_membership(&policy, &mem1, std::time::Duration::from_secs(1));
            policy.set_applied_membership_id(Some(m1));
            {
                let mut st = policy.lock_cluster();
                st.latch = Some(SnapshotClusterVersionLatch {
                    finalized: true,
                    receive_version: 1,
                    membership_log_id: m1,
                    confirmed_voters: BTreeSet::from([0, 1]),
                    revoked_voters: BTreeSet::new(),
                });
                st.recompute_build_eligible(true, true);
            }
            assert!(policy.build_eligible());
            policy
        };

        // Path 1: production `TcpRaftNetwork::call(InstallSnapshot)` against
        // the real gated-off listener sets D-3 immediately.
        let policy_call = make_finalized_policy(false);
        let client_call = TcpRaftNetwork {
            target: 1,
            node: BasicNode::new(addr.to_string()),
            policy: Arc::clone(&policy_call),
        };
        let req = RootRangeRaftRpcRequest::InstallSnapshot(Box::new(InstallSnapshotRequest {
            vote: RootRangeVote::new_committed(5, 0),
            meta: openraft_legacy::network_v1::SnapshotMeta {
                last_log_id: Some(m1),
                last_membership: mem1.clone(),
                snapshot_id: "d3-real-call".to_owned(),
            },
            offset: 0,
            data: Vec::new(),
            done: true,
        }));
        let resp = client_call
            .call(req)
            .await
            .expect("gated-off listener answers JSON Fatal");
        assert!(matches!(
            resp,
            RootRangeRaftRpcResponse::InstallSnapshot(Err(RaftError::Fatal(_)))
        ));
        assert!(
            policy_call.lock_cluster().d3_incapable_voters.contains(&1),
            "explicit receiver JSON Fatal must set D-3 via TcpRaftNetwork::call"
        );
        assert!(!policy_call.build_eligible());
        let st = policy_call.snapshot_cluster_status(
            0,
            std::time::Duration::from_secs(2),
            std::time::Duration::from_secs(30),
        );
        assert_eq!(st.build_inactive_reason, Some("incapable-voter-detected"));
        assert_eq!(st.peers[0].state, "incapable-flagged");

        // Path 2: production `TcpRaftNetwork::full_snapshot` against the same
        // real gated-off listener (binary prologue rejected -> JSON check
        // receives explicit `Fatal("disabled in milestone 1")`) sets D-3 and
        // returns `StreamingError::Unreachable`.
        let snap_path = dir.path().join("valid-len.odsn");
        std::fs::write(&snap_path, vec![0_u8; 64]).unwrap();
        let policy_send = make_finalized_policy(true);
        let mut client_send = TcpRaftNetwork {
            target: 1,
            node: BasicNode::new(addr.to_string()),
            policy: Arc::clone(&policy_send),
        };
        let err = client_send
            .full_snapshot(
                RootRangeVote::new_committed(6, 0),
                openraft::storage::Snapshot {
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(m1),
                        last_membership: mem1,
                    },
                    snapshot: SnapshotFile::from_file(fs::File::open(&snap_path).await.unwrap()),
                },
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .expect_err("gated-off peer must cause Unreachable backoff");
        assert!(matches!(err, StreamingError::Unreachable(_)));
        assert!(
            policy_send.lock_cluster().d3_incapable_voters.contains(&1),
            "full_snapshot against gated-off peer must set D-3 on explicit JSON Fatal"
        );
        assert!(!policy_send.build_eligible());

        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn d3_suppression_real_listener_negatives_never_set_flag() {
        let dir = tempfile::tempdir().expect("d3 real listener negatives tempdir");
        let snap_path = dir.path().join("valid-len.odsn");
        std::fs::write(&snap_path, vec![0_u8; 64]).unwrap();

        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1], &[], &[]);
        let prober_cfg = SnapshotProberConfig::default();
        let now = std::time::Duration::from_secs(5);

        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        observe_effective_membership(&policy, &mem1, now);
        policy.set_applied_membership_id(Some(m1));
        {
            let mut st = policy.lock_cluster();
            st.latch = Some(SnapshotClusterVersionLatch {
                finalized: true,
                receive_version: 1,
                membership_log_id: m1,
                confirmed_voters: BTreeSet::from([0, 1]),
                revoked_voters: BTreeSet::new(),
            });
            st.recompute_build_eligible(true, true);
        }
        assert!(policy.build_eligible());

        // Negative 1 (EOF): real listener accepts and closes immediately on
        // both `TcpRaftNetwork::call(InstallSnapshot)` and `full_snapshot`.
        let eof_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let eof_addr = eof_listener.local_addr().unwrap();
        let eof_srv = tokio::spawn(async move {
            for _ in 0..3 {
                let Ok((stream, _)) = eof_listener.accept().await else {
                    break;
                };
                drop(stream);
            }
        });
        policy.set_gates(SnapshotGates::enabled());
        let mut eof_client = TcpRaftNetwork {
            target: 1,
            node: BasicNode::new(eof_addr.to_string()),
            policy: Arc::clone(&policy),
        };
        let legacy_req =
            RootRangeRaftRpcRequest::InstallSnapshot(Box::new(InstallSnapshotRequest {
                vote: RootRangeVote::new_committed(3, 0),
                meta: openraft_legacy::network_v1::SnapshotMeta {
                    last_log_id: Some(m1),
                    last_membership: mem1.clone(),
                    snapshot_id: "neg-eof".to_owned(),
                },
                offset: 0,
                data: Vec::new(),
                done: true,
            }));
        assert!(eof_client.call(legacy_req).await.is_err());
        let eof_send_err = eof_client
            .full_snapshot(
                RootRangeVote::new_committed(3, 0),
                openraft::storage::Snapshot {
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(m1),
                        last_membership: mem1.clone(),
                    },
                    snapshot: SnapshotFile::from_file(fs::File::open(&snap_path).await.unwrap()),
                },
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(2)),
            )
            .await
            .expect_err("EOF listener must fail with Unreachable");
        assert!(matches!(eof_send_err, StreamingError::Unreachable(_)));
        eof_srv.abort();
        let _ = eof_srv.await;
        assert!(
            policy.lock_cluster().d3_incapable_voters.is_empty(),
            "EOF must never set D-3"
        );

        // Negative 2 (connect error): closed port refuses TCP connect on both
        // `call` and `full_snapshot`.
        let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_listener.local_addr().unwrap();
        drop(dead_listener);
        let mut dead_client = TcpRaftNetwork {
            target: 1,
            node: BasicNode::new(dead_addr.to_string()),
            policy: Arc::clone(&policy),
        };
        let dead_req = RootRangeRaftRpcRequest::InstallSnapshot(Box::new(InstallSnapshotRequest {
            vote: RootRangeVote::new_committed(3, 0),
            meta: openraft_legacy::network_v1::SnapshotMeta {
                last_log_id: Some(m1),
                last_membership: mem1.clone(),
                snapshot_id: "neg-connect".to_owned(),
            },
            offset: 0,
            data: Vec::new(),
            done: true,
        }));
        assert!(dead_client.call(dead_req).await.is_err());
        let dead_send_err = dead_client
            .full_snapshot(
                RootRangeVote::new_committed(3, 0),
                openraft::storage::Snapshot {
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(m1),
                        last_membership: mem1.clone(),
                    },
                    snapshot: SnapshotFile::from_file(fs::File::open(&snap_path).await.unwrap()),
                },
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(2)),
            )
            .await
            .expect_err("connect error must fail with Unreachable");
        assert!(matches!(dead_send_err, StreamingError::Unreachable(_)));
        assert!(
            policy.lock_cluster().d3_incapable_voters.is_empty(),
            "connect error must never set D-3"
        );

        // Negative 3 (capability 0 over real listener): gated-off follower
        // probed via `probe_peer_snapshot_capability` answers `0` -> no D-3.
        let gated_dir = dir.path().join("gated");
        let gated_follower = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_gates(
                1,
                &gated_dir,
                BTreeMap::from([(1, BasicNode::new("in-process-root-range-1"))]),
                SnapshotGates::disabled(),
            )
            .await
            .unwrap(),
        );
        gated_follower.raft.runtime_config().elect(false);
        gated_follower.initialize_single_node().await.unwrap();
        let gated_addr = serve_follower_on_free_port(Arc::clone(&gated_follower)).await;
        let cap0 = probe_peer_snapshot_capability(
            &gated_addr.to_string(),
            std::time::Duration::from_secs(2),
        )
        .await
        .expect("gated follower answers SnapshotCapability");
        assert_eq!(cap0.snapshot_receive_version, 0);
        record_peer_capability_probe_outcome(&policy, 1, m1, Ok(cap0), now, &prober_cfg);
        assert!(
            policy.lock_cluster().d3_incapable_voters.is_empty(),
            "capability 0 reply must never set D-3"
        );
        gated_follower.shutdown().await.unwrap();

        // Negative 4 (probe-unknown reply over real listener): listener writes
        // invalid frame / closes -> `probe_peer_snapshot_capability` returns Err.
        let bad_probe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bad_probe_addr = bad_probe_listener.local_addr().unwrap();
        let bad_probe_srv = tokio::spawn(async move {
            if let Ok((mut s, _)) = bad_probe_listener.accept().await {
                let _ = s.write_all(&[0, 0, 0, 3, b'b', b'a', b'd']).await;
            }
        });
        let probe_res = probe_peer_snapshot_capability(
            &bad_probe_addr.to_string(),
            std::time::Duration::from_secs(2),
        )
        .await
        .map_err(|_| ());
        assert!(probe_res.is_err());
        record_peer_capability_probe_outcome(&policy, 1, m1, probe_res, now, &prober_cfg);
        let _ = bad_probe_srv.await;
        assert!(
            policy.lock_cluster().d3_incapable_voters.is_empty(),
            "probe-unknown reply must never set D-3"
        );

        // Negative 5 (permitted-node JSON refusal `"require binary snapshot framing"`
        // over real listener): must NEVER set D-3.
        let permitted_dir = dir.path().join("permitted");
        let permitted_follower = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_gates(
                1,
                &permitted_dir,
                BTreeMap::from([(1, BasicNode::new("in-process-root-range-1"))]),
                SnapshotGates::install_only(),
            )
            .await
            .unwrap(),
        );
        permitted_follower.raft.runtime_config().elect(false);
        permitted_follower.initialize_single_node().await.unwrap();
        let permitted_addr = serve_follower_on_free_port(Arc::clone(&permitted_follower)).await;
        let permitted_client = TcpRaftNetwork {
            target: 1,
            node: BasicNode::new(permitted_addr.to_string()),
            policy: Arc::clone(&policy),
        };
        let permitted_req =
            RootRangeRaftRpcRequest::InstallSnapshot(Box::new(InstallSnapshotRequest {
                vote: RootRangeVote::new_committed(4, 0),
                meta: openraft_legacy::network_v1::SnapshotMeta {
                    last_log_id: Some(m1),
                    last_membership: mem1.clone(),
                    snapshot_id: "neg-permitted-json".to_owned(),
                },
                offset: 0,
                data: Vec::new(),
                done: true,
            }));
        let permitted_resp = permitted_client.call(permitted_req).await.unwrap();
        assert!(matches!(
            permitted_resp,
            RootRangeRaftRpcResponse::InstallSnapshot(Err(RaftError::Fatal(_)))
        ));
        assert!(
            policy.lock_cluster().d3_incapable_voters.is_empty(),
            "permitted-node JSON refusal must never set D-3"
        );
        permitted_follower.shutdown().await.unwrap();

        // Negative 6 (sender's local `StreamingError::Unreachable` carrying
        // `"disabled in milestone 1"`): disable `snapshot_build_enabled` and
        // call `TcpRaftNetwork::full_snapshot` directly.
        policy.set_gates(SnapshotGates::install_only());
        assert!(!policy.snapshot_build_enabled());
        let mut local_client = TcpRaftNetwork {
            target: 1,
            node: BasicNode::new(dead_addr.to_string()),
            policy: Arc::clone(&policy),
        };
        let local_err = local_client
            .full_snapshot(
                RootRangeVote::new_committed(5, 0),
                openraft::storage::Snapshot {
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(m1),
                        last_membership: mem1,
                    },
                    snapshot: SnapshotFile::from_file(fs::File::open(&snap_path).await.unwrap()),
                },
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(2)),
            )
            .await
            .expect_err("local gate-off must return Unreachable");
        assert!(matches!(local_err, StreamingError::Unreachable(_)));
        assert!(local_err.to_string().contains("disabled in milestone 1"));
        assert!(
            policy.lock_cluster().d3_incapable_voters.is_empty(),
            "sender local Unreachable must never set D-3"
        );
    }

    /// ODB-RAFT-18 (09f-1 r2 review P2-N5 gap 1): a legitimate higher-vote
    /// refusal answered through the production `full_snapshot` path must
    /// leave D-3 empty — the sender steps down (`Ok(SnapshotResponse {
    /// vote })`), it does not flag the peer snapshot-incapable.
    #[tokio::test]
    async fn d3_full_snapshot_higher_vote_refusal_never_sets_flag() {
        let dir = tempfile::tempdir().expect("d3 higher-vote tempdir");
        let snap_path = dir.path().join("valid-len.odsn");
        std::fs::write(&snap_path, vec![0_u8; 64]).unwrap();

        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1], &[], &[]);

        // A real follower (node 2) whose vote is HIGHER than the sender's: the
        // binary receiver answers the header ack with the higher vote, and
        // `full_snapshot` must return `Ok(SnapshotResponse { vote })` so the
        // leader steps down — with D-3 untouched.
        let follower_dir = dir.path().join("higher-vote-follower");
        let follower = Arc::new(
            RootRangeRaftHarness::new_single_node(2, &follower_dir)
                .await
                .unwrap(),
        );
        follower.raft.runtime_config().elect(false);
        follower.initialize_single_node().await.unwrap();
        let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;
        // Raise the follower's openraft vote above the sender's through a
        // real JSON InstallSnapshot RPC (the same mechanism the existing
        // higher-vote tests use): the receiver observes the vote via
        // `raft.append_entries`, which only RaftCore's in-memory vote
        // answers — writing `state.vote` in the store directly would not.
        // The vote names node 1 as leader (not the follower itself, node 2).
        let higher_vote = RootRangeVote::new_committed(9, 1);
        let _ = send_snapshot_rpc(addr, higher_vote).await;
        let metrics = follower.raft.metrics().borrow_watched().clone();
        assert_eq!(
            higher_vote, metrics.vote,
            "follower must have adopted the higher vote before the binary probe"
        );

        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        policy.set_gates(SnapshotGates::enabled());
        observe_effective_membership(&policy, &mem1, std::time::Duration::from_secs(1));
        policy.set_applied_membership_id(Some(m1));
        {
            let mut st = policy.lock_cluster();
            st.latch = Some(SnapshotClusterVersionLatch {
                finalized: true,
                receive_version: 1,
                membership_log_id: m1,
                confirmed_voters: BTreeSet::from([0, 1]),
                revoked_voters: BTreeSet::new(),
            });
            st.recompute_build_eligible(true, true);
        }
        assert!(policy.build_eligible());

        let mut client = TcpRaftNetwork {
            target: 2,
            node: BasicNode::new(addr.to_string()),
            policy: Arc::clone(&policy),
        };
        let response = client
            .full_snapshot(
                RootRangeVote::new_committed(3, 0),
                openraft::storage::Snapshot {
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(m1),
                        last_membership: mem1.clone(),
                    },
                    snapshot: SnapshotFile::from_file(fs::File::open(&snap_path).await.unwrap()),
                },
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .expect("higher-vote refusal is a step-down Ok, not an error");
        assert!(
            response.vote > RootRangeVote::new_committed(3, 0),
            "full_snapshot must surface the higher vote so the leader steps down"
        );
        assert!(
            policy.lock_cluster().d3_incapable_voters.is_empty(),
            "a higher-vote refusal through full_snapshot must never set D-3"
        );
        assert!(
            policy.build_eligible(),
            "a higher-vote refusal must not suppress builds"
        );
        follower.shutdown().await.unwrap();
    }

    /// ODB-RAFT-18 (09f-1 r2 review P2-N5 gap 2): a permitted peer answered
    /// through the `full_snapshot` fallback path (binary prologue rejected
    /// with EOF -> bounded legacy JSON probe -> `"require binary snapshot
    /// framing"` Fatal) must leave D-3 empty.
    #[tokio::test]
    async fn d3_full_snapshot_fallback_permitted_peer_never_sets_flag() {
        let dir = tempfile::tempdir().expect("d3 fallback permitted tempdir");
        let snap_path = dir.path().join("valid-len.odsn");
        std::fs::write(&snap_path, vec![0_u8; 64]).unwrap();

        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1], &[], &[]);

        // A real listener that speaks ONLY the legacy JSON protocol: it
        // closes the binary `S` connection (EOF on the header ack) and
        // answers the fallback JSON `InstallSnapshot` with the permitted-node
        // `"require binary snapshot framing"` Fatal — which must NOT set D-3.
        let json_only_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let json_only_addr = json_only_listener.local_addr().unwrap();
        let json_only_srv = tokio::spawn(async move {
            // First connection: the binary `S` prologue — read it, then close
            // (EOF), the pre-lot/gated-off signature.
            if let Ok((mut s, _)) = json_only_listener.accept().await {
                let mut buf = [0_u8; 64];
                let _ = s.read(&mut buf).await;
                drop(s);
            }
            // Second connection: the fallback legacy JSON probe — answer with
            // the permitted-node refusal.
            if let Ok((mut s, _)) = json_only_listener.accept().await {
                let request: RootRangeRaftRpcRequest = read_json_frame(&mut s).await.unwrap();
                let RootRangeRaftRpcRequest::InstallSnapshot(req) = request else {
                    panic!("fallback probe must be a legacy InstallSnapshot");
                };
                let response = RootRangeRaftRpcResponse::InstallSnapshot(Err(
                    RaftError::Fatal(Fatal::from(openraft::StorageError::write_snapshot(
                        None,
                        <RootRangeTypeConfig as openraft::type_config::TypeConfigExt>::err_from_string(
                            "root range raft snapshots require binary snapshot framing",
                        ),
                    ))),
                ));
                let _ = req;
                write_json_frame(&mut s, &response).await.unwrap();
            }
        });

        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        policy.set_gates(SnapshotGates::enabled());
        observe_effective_membership(&policy, &mem1, std::time::Duration::from_secs(1));
        policy.set_applied_membership_id(Some(m1));
        {
            let mut st = policy.lock_cluster();
            st.latch = Some(SnapshotClusterVersionLatch {
                finalized: true,
                receive_version: 1,
                membership_log_id: m1,
                confirmed_voters: BTreeSet::from([0, 1]),
                revoked_voters: BTreeSet::new(),
            });
            st.recompute_build_eligible(true, true);
        }
        assert!(policy.build_eligible());

        let mut client = TcpRaftNetwork {
            target: 1,
            node: BasicNode::new(json_only_addr.to_string()),
            policy: Arc::clone(&policy),
        };
        let err = client
            .full_snapshot(
                RootRangeVote::new_committed(3, 0),
                openraft::storage::Snapshot {
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(m1),
                        last_membership: mem1.clone(),
                    },
                    snapshot: SnapshotFile::from_file(fs::File::open(&snap_path).await.unwrap()),
                },
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .expect_err("permitted JSON-only peer must fail with Unreachable");
        assert!(matches!(err, StreamingError::Unreachable(_)));
        let _ = json_only_srv.await;
        assert!(
            policy.lock_cluster().d3_incapable_voters.is_empty(),
            "the permitted-peer fallback refusal must never set D-3"
        );
        assert!(
            policy.build_eligible(),
            "the permitted-peer fallback must not suppress builds"
        );
    }

    #[test]
    fn effective_predicate_unit_matrix_and_reason_precedence() {
        let m1 = test_log_id(1, 0, 1);
        let m2 = test_log_id(1, 0, 2);

        let full_latch = SnapshotClusterVersionLatch {
            finalized: true,
            receive_version: 1,
            membership_log_id: m1,
            confirmed_voters: BTreeSet::from([0, 1, 2]),
            revoked_voters: BTreeSet::new(),
        };

        // 1. Not permitted -> gate-not-permitted (highest precedence).
        let mut st = SnapshotClusterPolicyState {
            latch: Some(full_latch.clone()),
            applied_membership_id: Some(m1),
            effective_membership_log_id: Some(m1),
            effective_voters: BTreeSet::from([0, 1, 2]),
            ..SnapshotClusterPolicyState::default()
        };
        assert!(!st.effective_snapshot_build_enabled(false, false, Some(m1)));
        assert_eq!(
            st.build_inactive_reason(false, false, Some(m1)),
            Some("gate-not-permitted")
        );

        // 2. Permitted but build switch off -> build-switch-off.
        assert!(!st.effective_snapshot_build_enabled(true, false, Some(m1)));
        assert_eq!(
            st.build_inactive_reason(true, false, Some(m1)),
            Some("build-switch-off")
        );

        // 3. Permitted + configured, no latch -> awaiting-voter-confirmation.
        let no_latch = SnapshotClusterPolicyState {
            latch: None,
            applied_membership_id: Some(m1),
            effective_membership_log_id: Some(m1),
            effective_voters: BTreeSet::from([0, 1, 2]),
            ..SnapshotClusterPolicyState::default()
        };
        assert!(!no_latch.snapshot_finalized());
        assert!(!no_latch.effective_snapshot_build_enabled(true, true, Some(m1)));
        assert_eq!(
            no_latch.build_inactive_reason(true, true, Some(m1)),
            Some("awaiting-voter-confirmation")
        );

        // 4. Latched, empty V -> membership-unconfirmed.
        let mut empty_v = st.clone();
        empty_v.effective_voters.clear();
        assert!(!empty_v.snapshot_finalized());
        assert_eq!(
            empty_v.build_inactive_reason(true, true, Some(m1)),
            Some("membership-unconfirmed")
        );

        // 5. Latched, effective membership log_id mismatch -> membership-unconfirmed.
        let mut eff_mismatch = st.clone();
        eff_mismatch.effective_membership_log_id = Some(m2);
        assert!(!eff_mismatch.snapshot_finalized());
        assert_eq!(
            eff_mismatch.build_inactive_reason(true, true, Some(m1)),
            Some("membership-unconfirmed")
        );

        // 6. Latched, update_pending -> membership-unconfirmed.
        let mut pending = st.clone();
        pending.update_pending = true;
        assert!(!pending.snapshot_finalized());
        assert_eq!(
            pending.build_inactive_reason(true, true, Some(m1)),
            Some("membership-unconfirmed")
        );

        // 6b. Latched, latch_error set -> ineligible and membership-unconfirmed.
        let mut latch_err = st.clone();
        latch_err.latch_error = Some("disk full".to_owned());
        latch_err.recompute_build_eligible(true, true);
        assert!(!latch_err.build_eligible);
        assert!(!latch_err.effective_snapshot_build_enabled(true, true, Some(m1)));
        assert_eq!(
            latch_err.build_inactive_reason(true, true, Some(m1)),
            Some("membership-unconfirmed")
        );

        // 7. Latched, voter missing from C (or revoked) -> membership-unconfirmed.
        let mut revoked = st.clone();
        revoked.latch.as_mut().unwrap().revoked_voters.insert(2);
        assert!(!revoked.snapshot_finalized());
        assert_eq!(
            revoked.build_inactive_reason(true, true, Some(m1)),
            Some("membership-unconfirmed")
        );

        // 8. Latched & finalized, applied_membership_id mismatch -> membership-unconfirmed
        //    (even though `build_eligible` is true!).
        st.recompute_build_eligible(true, true);
        assert!(st.build_eligible);
        assert!(!st.effective_snapshot_build_enabled(true, true, Some(m2)));
        assert_eq!(
            st.build_inactive_reason(true, true, Some(m2)),
            Some("membership-unconfirmed")
        );

        // 9. Latched & finalized & applied matches, D-3 voter flagged -> incapable-voter-detected.
        let mut d3 = st.clone();
        d3.d3_incapable_voters.insert(1);
        d3.recompute_build_eligible(true, true);
        assert!(!d3.build_eligible);
        assert!(!d3.effective_snapshot_build_enabled(true, true, Some(m1)));
        assert_eq!(
            d3.build_inactive_reason(true, true, Some(m1)),
            Some("incapable-voter-detected")
        );

        // 10. All preconditions satisfied -> active, reason None!
        assert!(st.snapshot_finalized());
        assert!(st.build_eligible);
        assert!(st.effective_snapshot_build_enabled(true, true, Some(m1)));
        assert_eq!(st.build_inactive_reason(true, true, Some(m1)), None);
    }

    #[test]
    fn negative_space_purge_and_install_snapshot_read_no_latch_or_capability_state() {
        // Grep-proven negative space (design §§7.2, 9.2, 12 09f-1):
        // neither `purge()` nor `install_snapshot()` may read any latch,
        // capability, finalization, `build_eligible`, or D-3 state.
        let src = include_str!("raft.rs");

        fn extract_fn_body<'a>(src: &'a str, signature: &str) -> &'a str {
            let start = src
                .find(signature)
                .unwrap_or_else(|| panic!("missing function {signature}"));
            let after_sig = &src[start..];
            let open = after_sig.find('{').expect("opening brace");
            let mut depth = 0usize;
            for (idx, ch) in after_sig[open..].char_indices() {
                match ch {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            return &after_sig[open..=open + idx];
                        }
                    }
                    _ => {}
                }
            }
            panic!("unterminated function body for {signature}");
        }

        let purge_body = extract_fn_body(src, "async fn purge(&mut self, log_id: RootRangeLogId)");
        let install_body = extract_fn_body(src, "async fn install_snapshot(");

        let forbidden_in_both = [
            "snapshot_finalized",
            "build_eligible",
            "snapshot_build_enabled",
            "snapshot_build_configured",
            "snapshot_build_suppressed",
            "d3_incapable",
            "durable_latch",
            "snapshot_cluster_latch",
            "load_and_validate_snapshot_cluster_latch",
            "SnapshotCapability",
            "peer_probes",
            "update_pending",
            "lock_cluster",
            ".cluster",
            "latch_error",
            "record_peer_install_snapshot_response",
        ];
        for needle in forbidden_in_both {
            assert!(
                !purge_body.contains(needle),
                "purge() must not reference {needle}"
            );
            assert!(
                !install_body.contains(needle),
                "install_snapshot() must not reference {needle}"
            );
        }
        // `purge()` additionally must not consult `policy` at all (§7.2, Rule S-8).
        assert!(
            !purge_body.contains(".policy"),
            "purge() must never consult SnapshotRuntimePolicy"
        );
        // Every `.policy` method call in `install_snapshot()` must be on the
        // explicit allowlist (DEV-3 non-admitted `snapshots_permitted` guard
        // and §10.1 write-only `set_applied_membership_id` mirror publish) so
        // no helper indirection can read latch or capability state.
        let allowed_install_policy_methods = ["snapshots_permitted", "set_applied_membership_id"];
        let mut cursor = install_body;
        let mut seen_install_policy_calls = Vec::new();
        while let Some(idx) = cursor.find(".policy") {
            let after_policy = &cursor[idx + ".policy".len()..];
            let trimmed = after_policy.trim_start();
            assert!(
                trimmed.starts_with('.'),
                "unexpected `.policy` usage in install_snapshot(): {trimmed:.40}"
            );
            let method_part = trimmed[1..].trim_start();
            let method: String = method_part
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                .collect();
            assert!(
                allowed_install_policy_methods.contains(&method.as_str()),
                "install_snapshot() called disallowed policy method `{method}`; allowed: {allowed_install_policy_methods:?}"
            );
            seen_install_policy_calls.push(method);
            cursor = after_policy;
        }
        assert!(
            seen_install_policy_calls
                .iter()
                .any(|m| m == "set_applied_membership_id"),
            "install_snapshot() must publish applied_membership_id"
        );
    }

    #[tokio::test]
    async fn real_raft_apply_records_membership_transition_pair_and_load_and_install_clear_it() {
        // Part 1: drive two REAL membership entries through openraft `apply()`
        // (genesis initialization + `add_learner`), asserting the recorded pair
        // and `applied_membership_id` mirror under the store mutex.
        let dir = tempfile::tempdir().expect("real raft pair recorder tempdir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        let m0 = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(id) = *harness.store.state.0.lock().await.last_membership.log_id() {
                    return id;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("genesis membership applied");
        {
            let state = harness.store.state.0.lock().await;
            assert_eq!(
                state.last_applied_membership_transition,
                Some((None, m0)),
                "genesis apply() must record (None, m0)"
            );
        }
        assert_eq!(
            harness.policy.lock_cluster().applied_membership_id,
            Some(m0)
        );

        // Commit and apply a real second membership entry via openraft.
        harness
            .raft
            .add_learner(1, BasicNode::new("127.0.0.1:1"), false)
            .await
            .expect("add_learner commits a real membership entry on single-node quorum");
        let m1 = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let id = *harness.store.state.0.lock().await.last_membership.log_id();
                if let Some(id) = id
                    && id != m0
                {
                    return id;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("second real membership entry applied");
        {
            let state = harness.store.state.0.lock().await;
            assert_eq!(
                state.last_applied_membership_transition,
                Some((Some(m0), m1)),
                "second apply() must record (Some(m0), m1)"
            );
        }
        assert_eq!(
            harness.policy.lock_cluster().applied_membership_id,
            Some(m1)
        );
        harness.shutdown().await.unwrap();

        // Part 2: restart (`RootRangeRaftStore::open_with_policy` / `load`)
        // MUST clear `last_applied_membership_transition` to `None` while
        // mirroring `applied_membership_id = Some(m1)`.
        let reopened_policy = Arc::new(SnapshotRuntimePolicy::new(SnapshotGates::install_only()));
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            dir.path(),
            crate::root_range::RootRangeAuthority::Standalone,
            vec![0],
        );
        let reopened = RootRangeRaftStore::open_with_policy(
            root_range,
            dir.path(),
            Arc::clone(&reopened_policy),
        )
        .await
        .expect("reopen store");
        {
            let state = reopened.state.0.lock().await;
            assert_eq!(*state.last_membership.log_id(), Some(m1));
            assert_eq!(
                state.last_applied_membership_transition, None,
                "restart load() must clear last_applied_membership_transition"
            );
        }
        assert_eq!(
            reopened_policy.lock_cluster().applied_membership_id,
            Some(m1)
        );
        drop(reopened);

        // Part 3: real `install_full_snapshot` -> `RaftStateMachine::install_snapshot`
        // MUST clear a populated `last_applied_membership_transition` to `None`
        // and mirror the installed snapshot's membership log ID.
        let follower_dir = tempfile::tempdir().expect("install clear pair tempdir");
        let follower = start_single_node_snapshot_harness(follower_dir.path()).await;
        submit_snapshot_record(&follower, CommitRecord::root_bootstrap(vec![0])).await;
        let fm0 = follower
            .store
            .state
            .0
            .lock()
            .await
            .last_membership
            .log_id()
            .unwrap();
        follower
            .raft
            .add_learner(1, BasicNode::new("127.0.0.1:1"), false)
            .await
            .unwrap();
        let fm1 = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let id = *follower.store.state.0.lock().await.last_membership.log_id();
                if let Some(id) = id
                    && id != fm0
                {
                    return id;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("follower applied second membership entry");
        assert_eq!(
            follower
                .store
                .state
                .0
                .lock()
                .await
                .last_applied_membership_transition,
            Some((Some(fm0), fm1)),
            "precondition: real apply() populated transition pair before install"
        );

        let replay = follower
            .applied_semantic_snapshot()
            .await
            .unwrap()
            .replay()
            .clone();
        let current_applied = follower.published_prefix().last_applied.unwrap();
        let snap_log_id = RootRangeLogId::new(
            LeaderIdOf::<RootRangeTypeConfig>::new_committed(10, 1),
            current_applied.index + 5,
        );
        let snap_membership = test_stored_membership(
            Some(snap_log_id),
            &[0],
            &[],
            &[(0, "in-process-root-range-0")],
        );
        let (snap_bytes, _) =
            encode_test_snapshot_bytes(snap_log_id, snap_membership.clone(), &[0], 0, &replay);
        let snap_path = follower_dir.path().join("install-clear-pair.odsn");
        std::fs::write(&snap_path, &snap_bytes).unwrap();
        follower.raft.runtime_config().elect(false);
        follower
            .raft
            .install_full_snapshot(
                RootRangeVote::new_committed(10, 1),
                openraft::storage::Snapshot {
                    meta: RootRangeSnapshotMeta {
                        last_log_id: Some(snap_log_id),
                        last_membership: snap_membership,
                    },
                    snapshot: SnapshotFile::from_file(fs::File::open(&snap_path).await.unwrap()),
                },
            )
            .await
            .expect("real install_full_snapshot succeeds");
        {
            let state = follower.store.state.0.lock().await;
            assert_eq!(
                state.last_applied_membership_transition, None,
                "install_snapshot() must clear last_applied_membership_transition"
            );
            assert_eq!(*state.last_membership.log_id(), Some(snap_log_id));
        }
        assert_eq!(
            follower.policy.lock_cluster().applied_membership_id,
            Some(snap_log_id)
        );
        follower.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn prober_loop_expiry_and_latch_retry_with_injected_clock() {
        // Wire `ManualProberClock` and a fast `SnapshotProberConfig` directly
        // into `RootRangeRaftHarness` so latch write retry and freshness expiry
        // are exercised inside the real spawned `snapshot_capability_prober_loop`
        // with zero wall-clock expiry sleeps.
        let dir = tempfile::tempdir().expect("injected prober loop tempdir");
        let listener0 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr0 = listener0.local_addr().unwrap();
        let addr1 = listener1.local_addr().unwrap();
        let members = BTreeMap::from([
            (0_u64, BasicNode::new(addr0.to_string())),
            (1_u64, BasicNode::new(addr1.to_string())),
        ]);

        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;

        let clock = Arc::new(ManualProberClock::new(10_000));
        let prober_cfg = SnapshotProberConfig {
            probe_interval: std::time::Duration::from_millis(20),
            confirmed_probe_interval: std::time::Duration::from_secs(7),
            freshness_window: std::time::Duration::from_secs(30),
            probe_timeout: std::time::Duration::from_secs(2),
            unknown_backoff_base: std::time::Duration::from_millis(20),
            unknown_backoff_max: std::time::Duration::from_millis(100),
        };

        let node0 = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_config_and_prober(
                0,
                dir.path().join("n0"),
                members.clone(),
                cfg.clone(),
                Arc::clone(&clock) as Arc<dyn ProberClock>,
                prober_cfg,
            )
            .await
            .expect("start node0 with injected clock"),
        );
        let node1 = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_config(1, dir.path().join("n1"), members, cfg)
                .await
                .expect("start node1"),
        );
        node1.raft.runtime_config().elect(false);
        // Arm persistent L1 latch failure on node0 BEFORE initializing so the
        // real background prober loop hits the failure path and sets `latchError`.
        node0
            .latch_test_crash_point
            .store(LATCH_CRASH_L1_BEFORE_SYNC, Ordering::SeqCst);

        let srv0 = {
            let n = Arc::clone(&node0);
            tokio::spawn(async move {
                let _ = n.serve_peer_rpc_with_listener(listener0).await;
            })
        };
        let srv1 = {
            let n = Arc::clone(&node1);
            tokio::spawn(async move {
                let _ = n.serve_peer_rpc_with_listener(listener1).await;
            })
        };

        node0.initialize_cluster().await.unwrap();
        node0
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .unwrap();

        // Real prober loop probes node1, attempts initial latch write, hits
        // injected L1 failure, sets `latchError`, and stays ineligible.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if node0.snapshot_latch_error().is_some() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("real prober loop records latchError on failed latch write");
        assert!(!node0.snapshot_build_eligible());

        // Clear the injected failure: the real prober loop retries on its
        // own timer, persists the latch, clears `latchError`, and becomes eligible.
        node0
            .latch_test_crash_point
            .store(LATCH_CRASH_NONE, Ordering::SeqCst);
        node0.snapshot_prober_notify.notify_waiters();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if node0.snapshot_build_eligible() && node0.snapshot_latch_error().is_none() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("real prober loop retries latch write and becomes eligible");

        // Stop node1's peer server so subsequent probes fail, then advance the
        // injected monotonic clock past the 30s freshness window with NO sleep.
        srv1.abort();
        let _ = srv1.await;
        clock.advance(std::time::Duration::from_secs(35));
        node0.snapshot_prober_notify.notify_waiters();

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let st = node0.snapshot_cluster_status();
                if st
                    .peers
                    .iter()
                    .find(|p| p.node_id == 1)
                    .is_some_and(|p| p.state == "unknown")
                {
                    assert!(
                        st.build_eligible,
                        "probe expiry alone must keep confirmed latch eligible"
                    );
                    let peer1 = st.peers.iter().find(|p| p.node_id == 1).unwrap();
                    assert_eq!(peer1.receive_version, Some(1));
                    // ODB-RAFT-18: bounded assertion, not an exact equality —
                    // the injected clock advanced 35 s and the real loop may
                    // observe it a few ms late under load.
                    let age_ms = peer1.observed_age_ms.expect("expired peer keeps its age");
                    assert!(
                        (35_000..=45_000).contains(&age_ms),
                        "observed_age_ms {age_ms} must be bounded near the injected 35 s advance"
                    );
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("injected clock expiry observed inside real prober loop");

        srv0.abort();
        let _ = srv0.await;
        node0.shutdown().await.unwrap();
        node1.shutdown().await.unwrap();
    }

    // ===== 09f-2 acceptance tests (spec §12) =====

    /// [09f-2] §12 Acceptance: with test `on` + master `on` and
    /// threshold 10, a single-node run self-finalizes (self-confirmation
    /// only, latch file written) and produces periodic snapshots and
    /// bounded files without manual triggers.
    #[tokio::test]
    async fn single_node_self_finalizes_and_builds_periodic_snapshots_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 periodic tempdir");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        cfg.log_threshold = 10;
        let harness = RootRangeRaftHarness::new_with_snapshot_config(
            0,
            dir.path(),
            BTreeMap::from([(0, BasicNode::new("in-process-root-range-0"))]),
            cfg,
        )
        .await
        .expect("start single-node armed harness");
        harness.initialize_single_node().await.expect("init");
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("single node elects itself");

        // The prober self-confirms and writes the latch without any
        // manual trigger.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if harness.snapshot_build_eligible() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("single node self-finalizes");
        assert!(
            snapshot_cluster_latch_path(&dir.path().join("root-range")).exists(),
            "latch file written on self-finalization"
        );

        // Submit records past the log threshold; periodic builds must
        // start automatically through LogsSinceLast + the B6 forwarder.
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        for i in 0..25u64 {
            submit_snapshot_record(
                &harness,
                snapshot_insert_record(100 + i, 2000 + i, i as i64),
            )
            .await;
        }

        // At least one periodic snapshot must have been selected without
        // any manual trigger_snapshot() call.
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                let state = harness.store.state.0.lock().await;
                if state.current_snapshot_index.is_some() {
                    break;
                }
                drop(state);
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("periodic snapshot selected without manual trigger");

        // Files stay bounded: the generation count does not grow
        // without bound under further writes.
        let generations_after_first = {
            let state = harness.store.state.0.lock().await;
            state.snapshot_generations.len()
        };
        for i in 25..50u64 {
            submit_snapshot_record(
                &harness,
                snapshot_insert_record(100 + i, 2000 + i, i as i64),
            )
            .await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        let generations_after_more = {
            let state = harness.store.state.0.lock().await;
            state.snapshot_generations.len()
        };
        assert!(
            generations_after_more <= generations_after_first + 2,
            "generation files stay bounded: {generations_after_first} -> {generations_after_more}"
        );

        harness.shutdown().await.expect("shutdown");
    }

    /// [09f-2] §12 Acceptance watchdog: fires once on one large entry
    /// when the byte threshold is below it (proves count-only policy was
    /// insufficient), does not refire on every following apply while the
    /// build runs, and does not busy-poll `try_create_snapshot_builder`.
    #[tokio::test]
    async fn watchdog_fires_once_on_large_entry_and_does_not_refire_while_building_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 watchdog tempdir");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        // Byte threshold below a single large entry; log threshold high
        // enough that count-only policy would not fire.
        cfg.byte_threshold = 1024 * 1024; // 1 MiB
        cfg.log_threshold = 100_000;
        let harness = RootRangeRaftHarness::new_with_snapshot_config(
            0,
            dir.path(),
            BTreeMap::from([(0, BasicNode::new("in-process-root-range-0"))]),
            cfg,
        )
        .await
        .expect("start watchdog harness");
        harness.initialize_single_node().await.expect("init");
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(15))
            .await
            .expect("leader");
        // Exercise the real §10.1 self-finalized predicate (no fixture override).
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                if harness.snapshot_build_enabled() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("single node self-finalizes");

        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_create_large_table_record(15, 19)).await;

        // Park the build gate so the first build cannot complete; this
        // proves the watchdog does not refire while a build runs.
        let build_gate = harness.pause_snapshot_build().await;

        // Submit one large record (> 1 MiB encoded, below the 15 MiB cap).
        let large_value = "x".repeat(2 * 1024 * 1024);
        submit_snapshot_record(
            &harness,
            snapshot_insert_large_record(200, 3000, 1, &large_value),
        )
        .await;

        harness
            .wait_snapshot_build_parked(std::time::Duration::from_secs(15))
            .await
            .expect("watchdog crossing spawns a build that parks on the gate");
        assert_eq!(
            harness.store.snapshot_build_spawns.load(Ordering::SeqCst),
            1,
            "exactly one build spawned on crossing"
        );

        // Submit more records while the build is parked; the arm-fired
        // marker must prevent `apply()` from re-setting `watchdog_pending`
        // and must prevent the B6 forwarder from polling `trigger()`.
        for i in 0..5u64 {
            submit_snapshot_record(
                &harness,
                snapshot_insert_record(300 + i, 4000 + i, i as i64),
            )
            .await;
        }
        {
            let state = harness.store.state.0.lock().await;
            assert!(state.snapshot_build_running, "build still parked");
            assert!(
                !state.watchdog_pending,
                "subsequent apply() calls during an encode must NOT re-set watchdog_pending"
            );
            assert!(
                state.watchdog_arm_fired,
                "arm-fired marker stays set during encode"
            );
        }
        assert!(
            !harness.store.has_watchdog_pending().await,
            "has_watchdog_pending() must be false while parked"
        );
        let calls_before = harness
            .store
            .try_create_snapshot_builder_calls
            .load(Ordering::SeqCst);
        let failures_before = harness.store.state.0.lock().await.snapshot_build_failures;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let calls_after = harness
            .store
            .try_create_snapshot_builder_calls
            .load(Ordering::SeqCst);
        let failures_after = harness.store.state.0.lock().await.snapshot_build_failures;
        assert_eq!(
            calls_before, calls_after,
            "forwarder must NOT busy-poll try_create_snapshot_builder while build runs"
        );
        assert_eq!(failures_before, failures_after);
        assert_eq!(
            harness.store.snapshot_build_spawns.load(Ordering::SeqCst),
            1
        );

        drop(build_gate);
        harness.shutdown().await.expect("shutdown");
    }

    /// [09f-2] §12 Acceptance watchdog: after an injected build failure
    /// (including with writes landing during the doomed encode), no
    /// immediate respawn storm occurs, `watchdog_pending` stays clear,
    /// and the watchdog refires ONLY after another threshold of growth
    /// past the failure point.
    #[tokio::test]
    async fn watchdog_refires_only_after_another_threshold_following_failure_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 watchdog re-arm tempdir");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        cfg.byte_threshold = 512 * 1024; // 512 KiB
        cfg.log_threshold = 100_000;
        let harness = RootRangeRaftHarness::new_with_snapshot_config(
            0,
            dir.path(),
            BTreeMap::from([(0, BasicNode::new("in-process-root-range-0"))]),
            cfg.clone(),
        )
        .await
        .expect("start watchdog re-arm harness");
        harness.initialize_single_node().await.expect("init");
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(15))
            .await
            .expect("leader");
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                if harness.snapshot_build_enabled() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("single node self-finalizes");

        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_create_large_table_record(15, 19)).await;

        // Park the first build, apply entries DURING the encode (the
        // exact condition that caused the P1-1 retry storm), then fail
        // the encode at B5.
        let build_gate = harness.pause_snapshot_build().await;
        let large_value = "y".repeat(600 * 1024);
        submit_snapshot_record(
            &harness,
            snapshot_insert_large_record(200, 3000, 1, &large_value),
        )
        .await;
        harness
            .wait_snapshot_build_parked(std::time::Duration::from_secs(15))
            .await
            .expect("doomed build parked");
        for i in 0..3u64 {
            submit_snapshot_record(
                &harness,
                snapshot_insert_record(250 + i, 3500 + i, i as i64),
            )
            .await;
        }
        assert!(
            !harness.store.state.0.lock().await.watchdog_pending,
            "writes during encode must not re-set watchdog_pending"
        );
        let failure_point_bytes = harness
            .store
            .state
            .0
            .lock()
            .await
            .snapshot_bytes_since_selected();
        harness
            .store
            .snapshot_test_persist_fail_mode
            .store(1, Ordering::SeqCst);
        drop(build_gate);

        // Build fails once, clears pending, and re-arms at exactly
        // `failure_point_bytes + byte_threshold`.
        wait_for_snapshot_build_failures(&harness, 1).await;
        let spawns_after_fail = harness.store.snapshot_build_spawns.load(Ordering::SeqCst);
        assert_eq!(spawns_after_fail, 1, "no respawn storm after failure");
        let armed_level = {
            let state = harness.store.state.0.lock().await;
            assert!(!state.watchdog_pending, "flag stays clear after failure");
            assert!(
                !state.watchdog_arm_fired,
                "arm-fired cleared for next crossing"
            );
            assert!(
                !state.snapshot_build_running,
                "no second build spawned immediately"
            );
            state.watchdog_armed_level
        };
        assert_eq!(
            armed_level,
            failure_point_bytes.saturating_add(cfg.byte_threshold),
            "watchdog re-armed at exactly failure_point + byte_threshold"
        );

        // Small appends below the re-armed level must NOT refire.
        for i in 0..3u64 {
            submit_snapshot_record(
                &harness,
                snapshot_insert_record(300 + i, 4000 + i, 10 + i as i64),
            )
            .await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(
            harness.store.state.0.lock().await.snapshot_build_failures,
            1
        );
        assert_eq!(
            harness.store.snapshot_build_spawns.load(Ordering::SeqCst),
            1,
            "no refire below the exact re-armed level"
        );
        assert!(!harness.store.state.0.lock().await.watchdog_pending);

        // Now cross the exact re-armed level with another threshold of growth
        // (> 512 KiB) and assert the watchdog DOES refire and selects a snapshot.
        let second_large = "z".repeat(600 * 1024);
        submit_snapshot_record(
            &harness,
            snapshot_insert_large_record(400, 5000, 2, &second_large),
        )
        .await;
        let target_applied = harness.published_prefix().last_applied.unwrap();
        wait_for_snapshot_generation(&harness, target_applied).await;
        assert_eq!(
            harness.store.snapshot_build_spawns.load(Ordering::SeqCst),
            2,
            "watchdog refired once after crossing failure_point + byte_threshold"
        );

        harness.shutdown().await.expect("shutdown");
    }

    /// [09f-2] §12 Acceptance: a watchdog crossing that lands while a
    /// completed slot is draining (building flag still set, or a
    /// `BuildSnapshotDone(None)` still queued) still spawns the next
    /// build without another threshold of growth or a manual trigger
    /// (the r4 single-shot-drain regression).
    #[tokio::test]
    async fn watchdog_crossing_during_completed_slot_drain_spawns_next_build_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 drain tempdir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;

        // Arm a small byte threshold at the POLICY level so
        // `sync_watchdog_thresholds()` propagates it into the store
        // state on every forwarder pass (setting the store field
        // directly would be clobbered by the 256 MiB policy default).
        harness.policy.byte_threshold.store(1, Ordering::SeqCst);
        // 1 byte: every append crosses. Wait one forwarder pass for the
        // sync to land in the store state.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if harness.store.state.0.lock().await.snapshot_byte_threshold == 1 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("byte threshold synced into store state");

        // First build completes and populates the completed slot.
        let applied = harness.published_prefix().last_applied.unwrap();
        harness
            .trigger_snapshot()
            .await
            .expect("trigger first build");
        wait_for_snapshot_generation(&harness, applied).await;

        // Populate the completed slot manually to simulate the drain
        // window, then cross the watchdog again with one more append.
        // The forwarder must spawn the next build without a manual
        // trigger (the r4 single-shot-drain regression).
        {
            let mut state = harness.store.state.0.lock().await;
            let index = state.current_snapshot_index.unwrap();
            let meta = state.current_snapshot.clone().unwrap();
            state.completed_snapshot = Some(CompletedSnapshot {
                meta,
                generation_index: index,
            });
            state.watchdog_pending = true;
        }
        harness.store.watchdog_notify.notify_waiters();

        // Submit one more record; the forwarder should drain the
        // completed slot AND spawn the next build from the watchdog
        // request without a manual trigger.
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let new_applied = harness.published_prefix().last_applied.unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                let state = harness.store.state.0.lock().await;
                if state
                    .current_snapshot_index
                    .is_some_and(|idx| idx >= new_applied.index)
                {
                    break;
                }
                drop(state);
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("next build spawned from the preserved watchdog request");

        harness.shutdown().await.expect("shutdown");
    }

    /// [09f-2] §12 Acceptance: a crossing already covered by an in-flight
    /// build's B5 selection spawns no redundant immediate rebuild, and a
    /// full threshold accrued during that encode does.
    #[tokio::test]
    async fn watchdog_crossing_covered_by_inflight_b5_spawns_no_redundant_rebuild_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 B5-cover tempdir");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        cfg.byte_threshold = 200 * 1024; // 200 KiB
        cfg.log_threshold = 100_000;
        let harness = RootRangeRaftHarness::new_with_snapshot_config(
            0,
            dir.path(),
            BTreeMap::from([(0, BasicNode::new("in-process-root-range-0"))]),
            cfg,
        )
        .await
        .expect("start B5-cover harness");
        harness.initialize_single_node().await.expect("init");
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(15))
            .await
            .expect("leader");
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                if harness.snapshot_build_enabled() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("single node self-finalizes");

        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_create_large_table_record(15, 19)).await;

        // Half A: crossing already covered by the in-flight build's B5
        // selection spawns NO redundant immediate rebuild.
        let build_gate_a = harness.pause_snapshot_build().await;
        let payload_a = "a".repeat(250 * 1024);
        submit_snapshot_record(
            &harness,
            snapshot_insert_large_record(100, 1000, 1, &payload_a),
        )
        .await;
        let pin_a = harness.published_prefix().last_applied.unwrap();
        harness
            .wait_snapshot_build_parked(std::time::Duration::from_secs(15))
            .await
            .expect("build A parked");
        // Small append far below 200 KiB while build A is parked.
        submit_snapshot_record(&harness, snapshot_insert_record(101, 1001, 1)).await;
        drop(build_gate_a);
        wait_for_snapshot_generation(&harness, pin_a).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        {
            let state = harness.store.state.0.lock().await;
            assert!(
                !state.watchdog_pending,
                "covered crossing must clear watchdog_pending at B5"
            );
            assert!(
                !state.watchdog_arm_fired,
                "arm-fired resets when bytes since new L_s are below threshold"
            );
        }
        assert_eq!(
            harness.store.snapshot_build_spawns.load(Ordering::SeqCst),
            1,
            "no redundant immediate rebuild for a crossing already covered by B5"
        );

        // Half B: a full threshold accrued DURING the encode spawns
        // exactly one immediate follow-up rebuild at B5.
        let build_gate_b = harness.pause_snapshot_build().await;
        let payload_b1 = "b".repeat(250 * 1024);
        submit_snapshot_record(
            &harness,
            snapshot_insert_large_record(200, 2000, 2, &payload_b1),
        )
        .await;
        let pin_b = harness.published_prefix().last_applied.unwrap();
        harness
            .wait_snapshot_build_parked(std::time::Duration::from_secs(15))
            .await
            .expect("build B parked");
        // Accrue a full threshold (> 200 KiB) during build B's encode.
        let payload_b2 = "c".repeat(250 * 1024);
        submit_snapshot_record(
            &harness,
            snapshot_insert_large_record(201, 2001, 3, &payload_b2),
        )
        .await;
        let post_encode_applied = harness.published_prefix().last_applied.unwrap();
        assert!(post_encode_applied.index > pin_b.index);

        drop(build_gate_b);
        wait_for_snapshot_generation(&harness, post_encode_applied).await;
        assert_eq!(
            harness.store.snapshot_build_spawns.load(Ordering::SeqCst),
            3,
            "build B plus exactly one follow-up build for the post-encode accrual"
        );

        harness.shutdown().await.expect("shutdown");
    }

    /// [09f-2] §12 Admission: in the three-node mixed cluster, make the
    /// last voter capable and armed by rolling restart (separately from
    /// the gate-setter path); require every voter to latch and due builds
    /// to start automatically.
    #[tokio::test]
    async fn three_node_mixed_cluster_rolling_restart_activates_builds_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 rolling restart tempdir");
        let mut listeners = Vec::with_capacity(3);
        let mut addrs = Vec::with_capacity(3);
        for _ in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(listener.local_addr().unwrap());
            listeners.push(listener);
        }
        let members: BTreeMap<OpenDbRaftNodeId, BasicNode> = (0..3)
            .map(|id| (id as u64, BasicNode::new(addrs[id].to_string())))
            .collect();
        let node_dirs: Vec<PathBuf> = (0..3).map(|id| dir.path().join(format!("n{id}"))).collect();

        let mut armed_cfg = SnapshotConfig::default_for_build();
        armed_cfg.snapshots_permitted = true;
        armed_cfg.build_configured = true;
        armed_cfg.log_threshold = 5;
        let mut gated_cfg = SnapshotConfig::default_for_build();
        gated_cfg.snapshots_permitted = false;
        gated_cfg.build_configured = false;

        // Phase 1: nodes 0,1 armed; node 2 gated off.
        let mut nodes = Vec::with_capacity(3);
        let mut servers = Vec::with_capacity(3);
        for (id, listener) in listeners.into_iter().enumerate() {
            let cfg = if id < 2 {
                armed_cfg.clone()
            } else {
                gated_cfg.clone()
            };
            let harness = Arc::new(
                RootRangeRaftHarness::new_with_snapshot_config(
                    id as u64,
                    &node_dirs[id],
                    members.clone(),
                    cfg,
                )
                .await
                .expect("start node"),
            );
            if id != 0 {
                harness.raft.runtime_config().elect(false);
            }
            let serve_node = Arc::clone(&harness);
            servers.push(tokio::spawn(async move {
                let _ = serve_node.serve_peer_rpc_with_listener(listener).await;
            }));
            nodes.push(harness);
        }
        nodes[0].initialize_cluster().await.unwrap();
        nodes[0]
            .wait_for_leader(0, std::time::Duration::from_secs(15))
            .await
            .unwrap();

        // Submit records (retrying transient NotLeader as in
        // ThreeNodeCluster::submit_record); no builds while node 2 is gated.
        for record in [
            CommitRecord::root_bootstrap(vec![0, 1, 2]),
            snapshot_create_record(1, 10),
        ] {
            let deadline = Instant::now() + std::time::Duration::from_secs(15);
            loop {
                match nodes[0]
                    .submit(RootRangeCommand {
                        records: vec![record.clone()],
                        base_records: None,
                    })
                    .await
                {
                    Ok(response) => {
                        assert_eq!(response, RootRangeResponse::Applied);
                        break;
                    }
                    Err(OpenDbError::NotLeader { .. }) if Instant::now() < deadline => {
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                    Err(err) => panic!("submit rolling-restart test record: {err}"),
                }
            }
        }
        for i in 0..10u64 {
            let record = snapshot_insert_record(100 + i, 2000 + i, i as i64);
            let deadline = Instant::now() + std::time::Duration::from_secs(15);
            loop {
                match nodes[0]
                    .submit(RootRangeCommand {
                        records: vec![record.clone()],
                        base_records: None,
                    })
                    .await
                {
                    Ok(response) => {
                        assert_eq!(response, RootRangeResponse::Applied);
                        break;
                    }
                    Err(OpenDbError::NotLeader { .. }) if Instant::now() < deadline => {
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                    Err(err) => panic!("submit rolling-restart insert: {err}"),
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        for node in &nodes {
            assert!(
                node.store
                    .state
                    .0
                    .lock()
                    .await
                    .current_snapshot_index
                    .is_none(),
                "no build while the third voter is gated"
            );
        }

        // Phase 2: rolling restart — shut down node 2, restart it armed.
        servers[2].abort();
        let _ = servers.remove(2).await;
        nodes[2].shutdown().await.unwrap();
        let listener2 = TcpListener::bind(addrs[2]).await.unwrap();
        let node2 = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_config(
                2,
                &node_dirs[2],
                members.clone(),
                armed_cfg.clone(),
            )
            .await
            .expect("restart node 2 armed"),
        );
        node2.raft.runtime_config().elect(false);
        let serve2 = Arc::clone(&node2);
        servers.push(tokio::spawn(async move {
            let _ = serve2.serve_peer_rpc_with_listener(listener2).await;
        }));
        nodes[2] = node2;

        // All three voters must now latch and builds must start
        // automatically (log threshold 5 already exceeded).
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                if nodes.iter().all(|n| n.snapshot_build_eligible()) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("all 3 voters latch after rolling restart");

        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                if nodes[0]
                    .store
                    .state
                    .0
                    .lock()
                    .await
                    .current_snapshot_index
                    .is_some()
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("due builds start automatically after activation");

        for srv in servers {
            srv.abort();
            let _ = srv.await;
        }
        for node in nodes {
            node.shutdown().await.unwrap();
        }
    }

    /// [09f-2] §12 Admission: kill the leader and check that its
    /// successor uses its own latch (builds from its own finalized
    /// state, not the dead leader's).
    #[tokio::test]
    async fn new_leader_builds_from_its_own_latch_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 own-latch tempdir");
        let mut listeners = Vec::with_capacity(3);
        let mut addrs = Vec::with_capacity(3);
        for _ in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(listener.local_addr().unwrap());
            listeners.push(listener);
        }
        let members: BTreeMap<OpenDbRaftNodeId, BasicNode> = (0..3)
            .map(|id| (id as u64, BasicNode::new(addrs[id].to_string())))
            .collect();
        let node_dirs: Vec<PathBuf> = (0..3).map(|id| dir.path().join(format!("n{id}"))).collect();

        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        cfg.log_threshold = 10;

        let mut nodes = Vec::with_capacity(3);
        let mut servers = Vec::with_capacity(3);
        for (id, listener) in listeners.into_iter().enumerate() {
            let harness = Arc::new(
                RootRangeRaftHarness::new_with_snapshot_config(
                    id as u64,
                    &node_dirs[id],
                    members.clone(),
                    cfg.clone(),
                )
                .await
                .expect("start node"),
            );
            if id != 0 {
                harness.raft.runtime_config().elect(false);
            }
            let serve_node = Arc::clone(&harness);
            servers.push(tokio::spawn(async move {
                let _ = serve_node.serve_peer_rpc_with_listener(listener).await;
            }));
            nodes.push(harness);
        }
        nodes[0].initialize_cluster().await.unwrap();
        nodes[0]
            .wait_for_leader(0, std::time::Duration::from_secs(15))
            .await
            .unwrap();

        // Wait for all nodes to self-finalize.
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                if nodes.iter().all(|n| n.snapshot_build_eligible()) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("all nodes finalize");

        submit_snapshot_record(&nodes[0], CommitRecord::root_bootstrap(vec![0, 1, 2])).await;
        submit_snapshot_record(&nodes[0], snapshot_create_record(14, 18)).await;
        let pre_kill_idx = nodes[0].published_prefix().last_applied.unwrap().index;
        wait_for_applied_index(&nodes[1], pre_kill_idx).await;
        wait_for_applied_index(&nodes[2], pre_kill_idx).await;
        // Verify neither potential successor has selected a snapshot yet
        // (below `log_threshold = 5`), so the post-failover build is
        // genuinely produced by the new leader from its own latch.
        for id in [1usize, 2] {
            assert!(
                nodes[id]
                    .store
                    .state
                    .0
                    .lock()
                    .await
                    .current_snapshot_index
                    .is_none(),
                "successor candidate {id} must have no snapshot before failover"
            );
        }

        // Kill the leader (node 0); a successor must be elected and
        // build from its own latch once new writes cross `log_threshold`.
        servers[0].abort();
        let _ = servers.remove(0).await;
        nodes[0].shutdown().await.unwrap();
        nodes[1].raft.runtime_config().elect(true);
        nodes[2].raft.runtime_config().elect(true);

        let new_leader = {
            let deadline = Instant::now() + std::time::Duration::from_secs(30);
            loop {
                let m1 = nodes[1].raft.metrics().borrow_watched().current_leader;
                let m2 = nodes[2].raft.metrics().borrow_watched().current_leader;
                if m1.is_some() && m1 == m2 && m1 != Some(0) {
                    break m1.unwrap();
                }
                assert!(Instant::now() < deadline, "no new leader elected");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        };
        let leader_node = &nodes[new_leader as usize];
        assert!(
            leader_node.snapshot_build_enabled(),
            "successor uses its own latch"
        );
        assert!(
            leader_node
                .store
                .state
                .0
                .lock()
                .await
                .current_snapshot_index
                .is_none(),
            "successor still has no snapshot before post-failover writes"
        );

        // Submit enough writes on the new leader to cross `log_threshold = 10`.
        for i in 0..10u64 {
            let record = snapshot_insert_record(100 + i, 2000 + i, i as i64);
            let deadline = Instant::now() + std::time::Duration::from_secs(30);
            loop {
                match leader_node
                    .submit(RootRangeCommand {
                        records: vec![record.clone()],
                        base_records: None,
                    })
                    .await
                {
                    Ok(response) => {
                        assert_eq!(response, RootRangeResponse::Applied);
                        break;
                    }
                    Err(OpenDbError::NotLeader { .. }) if Instant::now() < deadline => {
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                    Err(err) => panic!("submit post-failover record: {err}"),
                }
            }
        }

        // The new leader builds a fresh snapshot beyond `pre_kill_idx`
        // from its own finalized latch.
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                if leader_node
                    .store
                    .state
                    .0
                    .lock()
                    .await
                    .current_snapshot_index
                    .is_some_and(|idx| idx > pre_kill_idx)
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("new leader builds a fresh snapshot from its own latch");

        for srv in servers {
            srv.abort();
            let _ = srv.await;
        }
        for node in nodes.into_iter().skip(1) {
            node.shutdown().await.unwrap();
        }
    }

    /// [09f-2] §12 Admission: delete one stopped voter's latch file and
    /// require re-finalization before it builds.
    #[tokio::test]
    async fn voter_restarted_without_latch_re_derives_finalization_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 re-derive tempdir");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        cfg.log_threshold = 10;

        // Phase 1: single node finalizes and writes its latch.
        let harness = RootRangeRaftHarness::new_with_snapshot_config(
            0,
            dir.path(),
            BTreeMap::from([(0, BasicNode::new("in-process-root-range-0"))]),
            cfg.clone(),
        )
        .await
        .expect("start node");
        harness.initialize_single_node().await.expect("init");
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("leader");
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if harness.snapshot_build_eligible() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("node finalizes");
        let latch_path = snapshot_cluster_latch_path(&dir.path().join("root-range"));
        assert!(latch_path.exists(), "latch written");
        harness.shutdown().await.expect("shutdown");

        // Phase 2: delete the latch file and restart. The node must
        // re-derive finalization through the prober before its first
        // build.
        std::fs::remove_file(&latch_path).expect("delete latch");
        let harness2 = RootRangeRaftHarness::new_with_snapshot_config(
            0,
            dir.path(),
            BTreeMap::from([(0, BasicNode::new("in-process-root-range-0"))]),
            cfg,
        )
        .await
        .expect("restart node");
        // Before the prober re-finalizes, builds must be inactive.
        assert!(
            !harness2.snapshot_build_eligible(),
            "builds inactive before re-finalization"
        );
        harness2.initialize_single_node().await.expect("init");
        harness2
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("leader");

        // The prober re-derives finalization (self-confirmation).
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if harness2.snapshot_build_eligible() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("node re-derives finalization before its first build");
        assert!(latch_path.exists(), "latch re-written");

        harness2.shutdown().await.expect("shutdown");
    }

    /// [09f-2] §12 Suppression: inject an explicit JSON refusal after
    /// finalization; require no new spawns or sends while scheduled
    /// purge succeeds and the leader stays alive.
    #[tokio::test]
    async fn live_suppression_on_explicit_refusal_after_finalization_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 live suppression tempdir");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let harness = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_config(
                0,
                dir.path(),
                BTreeMap::from([(0, BasicNode::new("in-process-root-range-0"))]),
                cfg,
            )
            .await
            .expect("start node"),
        );
        harness.initialize_single_node().await.expect("init");
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("leader");
        // Wait for the FULL §10.1 effective predicate (not just the
        // policy-level build_eligible flag): build_inactive_reason
        // checks the applied-membership match before the D-3 suppression
        // reason, so the membership must be fully applied first.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if harness.snapshot_build_enabled() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("node finalizes and the effective predicate activates");

        // Inject the D-3 flag directly (simulating an explicit JSON
        // refusal from a peer carrying "disabled in milestone 1").
        // In a single-node cluster the only effective voter is self (0),
        // so the flag lands on voter 0 — the suppression predicate
        // (`effective_voters.any(d3_incapable_voters.contains)`) and the
        // `incapable-voter-detected` reason are the same code path the
        // real-listener D-3 tests exercise with a remote peer.
        harness.policy.mark_peer_incapable_d3(0);

        // Builds must now be suppressed.
        assert!(
            !harness.snapshot_build_eligible(),
            "builds suppressed after D-3 flag"
        );
        let status = harness.snapshot_cluster_status();
        assert_eq!(
            status.build_inactive_reason,
            Some("incapable-voter-detected"),
            "suppression reason reported"
        );

        // The leader stays alive and purge still succeeds (purge reads
        // no finalization or capability state, §9.2).
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        let _applied = harness.published_prefix().last_applied.unwrap();
        assert_eq!(
            harness.raft.metrics().borrow_watched().current_leader,
            Some(0),
            "leader stays alive under suppression"
        );

        harness.shutdown().await.expect("shutdown");
    }

    /// [09f-2] §12 Status: golden `/status` JSON for both snapshot
    /// blocks — field names, null handling, and the distinct
    /// `latchError` field.
    #[tokio::test]
    async fn status_snapshot_blocks_golden_json_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 golden status tempdir");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let harness = RootRangeRaftHarness::new_with_snapshot_config(
            0,
            dir.path(),
            BTreeMap::from([(0, BasicNode::new("in-process-root-range-0"))]),
            cfg,
        )
        .await
        .expect("start node");
        harness.initialize_single_node().await.expect("init");
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("leader");
        // Wait for the FULL §10.1 effective predicate (build_active),
        // not just the policy-level build_eligible flag: build_active
        // additionally requires the latch membership log ID to match the
        // applied membership ID, which lands when the membership entry
        // is applied after initialize.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if harness.snapshot_build_enabled() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("node finalizes and the effective predicate activates");

        let (snapshot, cluster) = harness.snapshot_status().await;

        // Golden JSON shape for the `snapshot` block.
        let snapshot_json = serde_json::to_value(&snapshot).expect("serialize snapshot");
        assert!(
            snapshot_json.get("lastLogId").is_some(),
            "snapshot.lastLogId present"
        );
        assert!(
            snapshot_json.get("generationIndex").is_some(),
            "snapshot.generationIndex present"
        );
        assert!(
            snapshot_json.get("bytes").is_some(),
            "snapshot.bytes present"
        );
        assert!(
            snapshot_json.get("builtDurationMs").is_some(),
            "snapshot.builtDurationMs present"
        );
        assert!(
            snapshot_json.get("lastError").is_some(),
            "snapshot.lastError present"
        );
        assert!(
            snapshot_json.get("purgedLogId").is_some(),
            "snapshot.purgedLogId present"
        );
        assert!(
            snapshot_json.get("retainedLogEntries").is_some(),
            "snapshot.retainedLogEntries present"
        );
        assert!(
            snapshot_json.get("walSuffixBytes").is_some(),
            "snapshot.walSuffixBytes present"
        );

        // Golden JSON shape for the `snapshotCluster` block.
        let cluster_json = serde_json::to_value(&cluster).expect("serialize cluster");
        assert_eq!(
            cluster_json["receiveVersion"],
            serde_json::json!(SNAPSHOT_CAPABILITY_RECEIVE_VERSION)
        );
        assert!(cluster_json["binaryVersion"].is_string());
        assert_eq!(cluster_json["finalized"], serde_json::json!(true));
        assert!(
            cluster_json["confirmedVoters"].is_array(),
            "confirmedVoters is an array"
        );
        assert_eq!(cluster_json["buildActive"], serde_json::json!(true));
        assert!(
            cluster_json["buildInactiveReason"].is_null(),
            "buildInactiveReason null when active"
        );
        assert!(
            cluster_json["latchError"].is_null(),
            "latchError null initially — distinct from snapshot.lastError"
        );
        assert!(
            cluster_json["peers"].is_array(),
            "peers is an array (empty for self-only)"
        );
        assert_eq!(
            cluster_json["peers"],
            serde_json::json!([]),
            "self-only cluster reports peers: []"
        );

        harness.shutdown().await.expect("shutdown");
    }

    /// [P1-2] `OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES` build preflight:
    /// refuses non-fatally when available free space on the data volume is
    /// below the floor (recording `lastError`, incrementing failures,
    /// consuming pending requests with failure re-arm, leaving apply green),
    /// and DOES NOT refuse a large database whose WAL exceeds `min_free_bytes`
    /// when the filesystem has plenty of free space.
    #[tokio::test]
    async fn min_free_bytes_refuses_build_non_fatally_and_allows_large_db_when_disk_has_space_09f2()
    {
        let dir = tempfile::tempdir().expect("09f-2 min_free build tempdir");
        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        cfg.byte_threshold = 128 * 1024; // 128 KiB
        cfg.log_threshold = 100_000;
        cfg.min_free_bytes = u64::MAX; // guaranteed above real `statvfs` free space
        let harness = RootRangeRaftHarness::new_with_snapshot_config(
            0,
            dir.path(),
            BTreeMap::from([(0, BasicNode::new("in-process-root-range-0"))]),
            cfg,
        )
        .await
        .expect("start min_free build harness");
        harness.initialize_single_node().await.expect("init");
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(15))
            .await
            .expect("leader");
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                if harness.snapshot_build_enabled() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("self-finalizes");

        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_create_large_table_record(15, 19)).await;

        let large = "m".repeat(256 * 1024);
        submit_snapshot_record(&harness, snapshot_insert_large_record(100, 1000, 1, &large)).await;

        wait_for_snapshot_build_failures(&harness, 1).await;
        {
            let state = harness.store.state.0.lock().await;
            assert!(
                state.current_snapshot_index.is_none(),
                "build refused when free space < MIN_FREE_BYTES"
            );
            assert!(
                state
                    .snapshot_last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("MIN_FREE_BYTES")),
                "lastError records MIN_FREE_BYTES refusal: {:?}",
                state.snapshot_last_error
            );
            assert!(!state.watchdog_pending, "pending consumed on refusal");
            assert!(
                !state.watchdog_arm_fired,
                "arm-fired cleared on failure re-arm"
            );
            assert!(!state.apply_failed, "refusal is non-fatal");
        }
        // Apply stays green and no respawn storm occurs on small writes.
        submit_snapshot_record(&harness, snapshot_insert_record(101, 1001, 2)).await;
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert_eq!(
            harness.store.state.0.lock().await.snapshot_build_failures,
            1
        );

        // Now set `min_free_bytes` to 4 KiB — far smaller than the > 256 KiB
        // WAL/database — and prove the large database builds cleanly when
        // real free space exceeds the floor (proving the check is NOT inverted).
        harness.set_snapshot_min_free_bytes(4096);
        let large2 = "n".repeat(256 * 1024);
        submit_snapshot_record(
            &harness,
            snapshot_insert_large_record(200, 2000, 3, &large2),
        )
        .await;
        let applied = harness.published_prefix().last_applied.unwrap();
        wait_for_snapshot_generation(&harness, applied).await;

        harness.shutdown().await.expect("shutdown");
    }

    /// [P1-2] `OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES` receive preflight:
    /// refuses non-fatally before staging when available free space is
    /// below the floor, keeping `RaftCore` alive, and succeeds once the
    /// floor is satisfied.
    #[tokio::test]
    async fn min_free_bytes_refuses_receive_non_fatally_when_disk_below_floor_09f2() {
        let dir = tempfile::tempdir().expect("09f-2 min_free receive tempdir");
        let leader_dir = dir.path().join("leader");
        let follower_dir = dir.path().join("follower");

        let leader = start_single_node_snapshot_harness(&leader_dir).await;
        submit_snapshot_record(&leader, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&leader, snapshot_create_record(14, 18)).await;
        let snap_applied = leader.published_prefix().last_applied.unwrap();
        leader.trigger_snapshot().await.expect("trigger snapshot");
        wait_for_snapshot_generation(&leader, snap_applied).await;
        let snap = leader
            .store
            .clone()
            .get_current_snapshot()
            .await
            .expect("get snapshot")
            .expect("snapshot present");

        let mut follower_cfg = SnapshotConfig::default_for_build();
        follower_cfg.snapshots_permitted = true;
        follower_cfg.build_configured = false;
        follower_cfg.min_free_bytes = u64::MAX; // guaranteed above real free space
        let follower = Arc::new(
            RootRangeRaftHarness::new_with_snapshot_config(
                1,
                &follower_dir,
                BTreeMap::from([(0, BasicNode::new("127.0.0.1:1"))]),
                follower_cfg,
            )
            .await
            .expect("start follower"),
        );
        follower.raft.runtime_config().elect(false);
        let follower_addr = serve_follower_on_free_port(Arc::clone(&follower)).await;

        let mut net = TcpRaftNetwork {
            target: 1,
            node: BasicNode::new(follower_addr.to_string()),
            policy: Arc::clone(&leader.policy),
        };
        let err = net
            .full_snapshot(
                RootRangeVote::new_committed(1, 0),
                snap,
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .expect_err("receive must refuse when free space < MIN_FREE_BYTES");
        assert!(matches!(err, StreamingError::Unreachable(_)));
        {
            let state = follower.store.state.0.lock().await;
            assert!(state.current_snapshot_index.is_none());
            assert!(!state.apply_failed, "receive refusal is non-fatal");
            assert!(
                state.snapshot_last_error.as_deref().is_some_and(|e| e
                    .contains("snapshot receive refused")
                    && e.contains("MIN_FREE_BYTES")),
                "follower lastError records receive MIN_FREE_BYTES refusal: {:?}",
                state.snapshot_last_error
            );
        }
        // No staging `.odsn.tmp` file left behind on refusal.
        let staging_path = temp_state_path(&snapshot_generation_path(
            &follower_dir.join("root-range"),
            snap_applied.index,
        ));
        assert!(!staging_path.exists(), "no staging file created on refusal");

        // Lower follower floor to 4 KiB: receive must now succeed cleanly.
        follower.set_snapshot_min_free_bytes(4096);
        let snap2 = leader
            .store
            .clone()
            .get_current_snapshot()
            .await
            .expect("get snapshot 2")
            .expect("snapshot present 2");
        let resp = net
            .full_snapshot(
                RootRangeVote::new_committed(1, 0),
                snap2,
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(10)),
            )
            .await
            .expect("receive succeeds when disk free space >= MIN_FREE_BYTES");
        assert_eq!(resp.vote, RootRangeVote::new_committed(1, 0));
        assert_eq!(
            follower.store.state.0.lock().await.current_snapshot_index,
            Some(snap_applied.index)
        );

        follower.shutdown().await.expect("shutdown follower");
        leader.shutdown().await.expect("shutdown leader");
    }

    /// [P1-6 / ODB-RAFT-18] Consecutive latch write failures drive
    /// exponential backoff in `next_prober_sleep_duration` (capped at
    /// `unknown_backoff_max`) and reset to the steady-state interval after
    /// a durable write succeeds.
    #[tokio::test]
    async fn latch_write_failure_triggers_exponential_backoff_and_resets_on_recovery_odb_raft_18() {
        let dir = tempfile::tempdir().expect("odb-raft-18 latch backoff tempdir");
        let blocked_path = dir.path().join("not-a-directory");
        std::fs::write(&blocked_path, b"blocker").expect("create blocking file");
        let good_dir = dir.path().join("root-range");
        std::fs::create_dir_all(&good_dir).expect("create good dir");

        let mut cfg = SnapshotConfig::default_for_build();
        cfg.snapshots_permitted = true;
        cfg.build_configured = true;
        let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
        let clock = ManualProberClock::new(1_000);
        let prober_cfg = SnapshotProberConfig {
            probe_interval: std::time::Duration::from_millis(50),
            confirmed_probe_interval: std::time::Duration::from_secs(5),
            freshness_window: std::time::Duration::from_secs(20),
            probe_timeout: std::time::Duration::from_secs(2),
            unknown_backoff_base: std::time::Duration::from_millis(100),
            unknown_backoff_max: std::time::Duration::from_millis(800),
        };
        let write_lock = tokio::sync::Mutex::new(());

        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0], &[], &[]);
        observe_effective_membership(&policy, &mem1, clock.now());
        policy.set_applied_membership_id(Some(m1));

        let candidate = SnapshotClusterVersionLatch {
            finalized: true,
            receive_version: SNAPSHOT_CAPABILITY_RECEIVE_VERSION,
            membership_log_id: m1,
            confirmed_voters: BTreeSet::from([0]),
            revoked_voters: BTreeSet::new(),
        };

        let expected_ms = [100_u64, 200, 400, 800, 800];
        for (i, &want_ms) in expected_ms.iter().enumerate() {
            commit_snapshot_cluster_latch_update(
                &policy,
                &blocked_path,
                &write_lock,
                candidate.clone(),
                || Some(m1),
                LATCH_CRASH_NONE,
            )
            .await;
            assert!(policy.latch_error().is_some());
            assert_eq!(
                policy.lock_cluster().consecutive_latch_failures,
                (i + 1) as u32
            );
            assert_eq!(
                next_prober_sleep_duration(0, &policy, clock.now(), &prober_cfg),
                std::time::Duration::from_millis(want_ms),
                "backoff mismatch after failure {}",
                i + 1
            );
        }

        // Durable write succeeds: clears latchError, resets streak to 0,
        // and returns to steady-state confirmed interval (no backoff).
        commit_snapshot_cluster_latch_update(
            &policy,
            &good_dir,
            &write_lock,
            candidate,
            || Some(m1),
            LATCH_CRASH_NONE,
        )
        .await;
        assert_eq!(policy.latch_error(), None);
        assert_eq!(policy.lock_cluster().consecutive_latch_failures, 0);
        assert_eq!(
            next_prober_sleep_duration(0, &policy, clock.now(), &prober_cfg),
            prober_cfg.effective_confirmed_interval()
        );
    }

    /// [P1-6 / ODB-RAFT-18] A non-EOF header-ack error (garbage/corrupt
    /// ack frame or invalid frame length) returns `Unreachable` directly
    /// WITHOUT issuing a second connection for the legacy `InstallSnapshot`
    /// fallback probe and WITHOUT setting D-3.
    #[tokio::test]
    async fn d3_full_snapshot_non_eof_header_ack_error_skips_legacy_fallback_probe_odb_raft_18() {
        let dir = tempfile::tempdir().expect("odb-raft-18 non-eof ack tempdir");
        let dummy_snap_path = dir.path().join("dummy.odsn");
        std::fs::write(&dummy_snap_path, vec![0_u8; 64]).expect("write dummy snapshot");

        let m1 = test_log_id(1, 0, 1);
        let mem1 = test_stored_membership(Some(m1), &[0, 1], &[], &[]);

        for (label, bad_reply) in [
            (
                "corrupt_ack_frame",
                vec![0, 0, 0, 5, b'X', b'b', b'a', b'd', b'!'],
            ),
            ("zero_length_frame", vec![0, 0, 0, 0]),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let conn_count = Arc::new(AtomicUsize::new(0));
            let conn_count_srv = Arc::clone(&conn_count);
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    conn_count_srv.fetch_add(1, Ordering::SeqCst);
                    let mut prologue = [0_u8; 2];
                    if stream.read_exact(&mut prologue).await.is_ok()
                        && prologue == [BINARY_SNAPSHOT_MAGIC, BINARY_SNAPSHOT_PROTOCOL_VERSION]
                    {
                        let _ = read_binary_snapshot_frame(&mut stream, MAX_RAFT_RPC_FRAME_LEN - 4)
                            .await;
                        let _ = stream.write_all(&bad_reply).await;
                        let _ = stream.flush().await;
                        // Keep the socket open briefly so the client reads the
                        // corrupt frame rather than racing an EOF.
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                }
            });

            let mut cfg = SnapshotConfig::default_for_build();
            cfg.snapshots_permitted = true;
            cfg.build_configured = true;
            let policy = Arc::new(SnapshotRuntimePolicy::from_config(&cfg));
            observe_effective_membership(&policy, &mem1, std::time::Duration::from_secs(1));
            policy.set_applied_membership_id(Some(m1));
            {
                let mut st = policy.lock_cluster();
                st.latch = Some(SnapshotClusterVersionLatch {
                    finalized: true,
                    receive_version: SNAPSHOT_CAPABILITY_RECEIVE_VERSION,
                    membership_log_id: m1,
                    confirmed_voters: BTreeSet::from([0, 1]),
                    revoked_voters: BTreeSet::new(),
                });
                st.update_pending = false;
                st.recompute_build_eligible(true, true);
            }
            let mut net = TcpRaftNetwork {
                target: 1,
                node: BasicNode::new(addr.to_string()),
                policy: Arc::clone(&policy),
            };
            let err = net
                .full_snapshot(
                    RootRangeVote::new_committed(1, 0),
                    openraft::storage::Snapshot {
                        meta: RootRangeSnapshotMeta {
                            last_log_id: Some(m1),
                            last_membership: mem1.clone(),
                        },
                        snapshot: SnapshotFile::from_file(
                            fs::File::open(&dummy_snap_path).await.unwrap(),
                        ),
                    },
                    futures::future::pending(),
                    RPCOption::new(std::time::Duration::from_secs(2)),
                )
                .await
                .expect_err("non-EOF header-ack error must fail with Unreachable");
            assert!(
                matches!(err, StreamingError::Unreachable(_)),
                "{label}: expected Unreachable, got {err:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert_eq!(
                conn_count.load(Ordering::SeqCst),
                1,
                "{label}: non-EOF header-ack error must NOT open a second connection for legacy fallback probe"
            );
            assert!(
                policy.lock_cluster().d3_incapable_voters.is_empty(),
                "{label}: non-EOF header-ack error must never set D-3"
            );
            srv.abort();
            let _ = srv.await;
        }
    }

    /// [P2-7] `RetainedLog::bytes_after` tracks cached encoded lengths
    /// accurately across `insert`, overwrite, `retain`, `drop_prefix`, and
    /// `write_state` without re-serializing pending entries.
    #[test]
    fn retained_log_bytes_after_tracks_insert_overwrite_retain_and_drop_prefix() {
        let mut logs = RetainedLog::default();
        assert_eq!(logs.bytes_after(0), 0);

        let e1 = RootRangeEntry {
            log_id: test_log_id(1, 0, 1),
            payload: EntryPayload::Blank,
        };
        let e2 = RootRangeEntry {
            log_id: test_log_id(1, 0, 2),
            payload: EntryPayload::Normal(RootRangeCommand::single(snapshot_insert_record(
                10, 100, 1,
            ))),
        };
        let e3 = RootRangeEntry {
            log_id: test_log_id(1, 0, 3),
            payload: EntryPayload::Normal(RootRangeCommand::single(snapshot_insert_record(
                11, 101, 2,
            ))),
        };
        let len1 = serde_json::to_vec(&e1).unwrap().len() as u64;
        let len2 = serde_json::to_vec(&e2).unwrap().len() as u64;
        let len3 = serde_json::to_vec(&e3).unwrap().len() as u64;

        logs.insert(1, e1.clone());
        logs.insert(2, e2.clone());
        logs.insert(3, e3.clone());
        assert_eq!(logs.bytes_after(0), len1 + len2 + len3);
        assert_eq!(logs.bytes_after(1), len2 + len3);
        assert_eq!(logs.bytes_after(2), len3);
        assert_eq!(logs.bytes_after(3), 0);

        // Overwrite entry 2 with a Blank entry: cached total updates.
        let e2_new = RootRangeEntry {
            log_id: test_log_id(2, 0, 2),
            payload: EntryPayload::Blank,
        };
        let len2_new = serde_json::to_vec(&e2_new).unwrap().len() as u64;
        logs.insert(2, e2_new);
        assert_eq!(logs.bytes_after(0), len1 + len2_new + len3);
        assert_eq!(logs.bytes_after(1), len2_new + len3);

        // drop_prefix through 1: cached total drops len1.
        let dropped = logs.drop_prefix(1);
        assert_eq!(dropped.len(), 1);
        assert_eq!(logs.bytes_after(0), len2_new + len3);
        assert_eq!(logs.bytes_after(1), len2_new + len3);

        // retain <= 2: cached total drops len3.
        logs.retain(|idx| idx <= 2);
        assert_eq!(logs.bytes_after(0), len2_new);
        assert_eq!(logs.bytes_after(2), 0);
    }
}
