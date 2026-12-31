use crate::peer_tls::PeerTlsRuntime;
pub use crate::raft::ForwardSubmissionGuard;
pub use crate::raft::{
    DEFAULT_SNAPSHOT_BYTE_THRESHOLD, DEFAULT_SNAPSHOT_CHUNK_BYTES, DEFAULT_SNAPSHOT_KEEP_LOGS,
    DEFAULT_SNAPSHOT_LOG_THRESHOLD, DEFAULT_SNAPSHOT_MAX_BYTES, DEFAULT_SNAPSHOT_MIN_FREE_BYTES,
    DEFAULT_SNAPSHOT_TRANSFER_TIMEOUT_SECS, MAX_SNAPSHOT_CHUNK_BYTES, RootRangeLogId,
    SnapshotClusterPeerStatus, SnapshotClusterStatus, SnapshotConfig, SnapshotStatus,
    SnapshotTransferProgress,
};
use crate::raft::{
    BarrierTermDecision, RaftWriteFence, RootRangeCommittedLeaderId, RootRangeRaftHarness,
    RootRangeResponse, evaluate_barrier_term,
};
use opendb_common::perf_timing::PerfCounter;
use opendb_common::{LogicalTimestamp, OpenDbError, OpenDbResult, RangeId, TransactionId};

static RR_APPLY_COMMITTED: PerfCounter = PerfCounter::new("root_range.apply_committed");
static RR_SEMANTIC_APPEND_LOCK_ACQUIRE: PerfCounter =
    PerfCounter::new("root_range.semantic_append_lock.acquire");
static RR_VALIDATE_SEMANTIC: PerfCounter = PerfCounter::new("root_range.validate_semantic_append");
static RR_COMMIT_SEMANTIC_SNAPSHOT: PerfCounter =
    PerfCounter::new("root_range.commit_semantic_append_snapshot");
use opendb_storage::{
    archive_manifest::ArchiveManifest,
    commit_stream::{CommitRecord, Mutation},
    range_catalog::RangeCatalog,
    row_projection::RowProjection,
    wal::Wal,
    wal_writer::{WalCommitDelay, WalWriter},
};
use openraft::BasicNode;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::time::Instant;

// Milestone 1 keeps the public consensus boundary here. OpenRaft integration
// must stay behind RootRange so SQL, storage, pgwire, and Kubernetes code do
// not depend directly on OpenRaft types.
pub type OpenDbRaftNodeId = u64;

/// One proposed raft entry (design §3.2/§3.3): a group of commit records
/// prepared on the leader against the pinned base `base_records` (the
/// applied-record count `A` at preparation). New entries carry
/// `base_records: Some(A)`; legacy entries decode an absent field as
/// `None` and keep their historical disposition as applied.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct RootRangeCommand {
    pub records: Vec<CommitRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_records: Option<u64>,
}

impl RootRangeCommand {
    pub fn single(record: CommitRecord) -> Self {
        Self {
            records: vec![record],
            base_records: None,
        }
    }

    pub fn group(records: Vec<CommitRecord>, base_records: Option<u64>) -> Self {
        Self {
            records,
            base_records,
        }
    }

    /// Legacy single-record accessor used by older call sites/tests.
    pub fn record(&self) -> Option<&CommitRecord> {
        self.records.first()
    }
}

impl<'de> serde::Deserialize<'de> for RootRangeCommand {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // Decode the map directly (no untagged buffering): the current
        // shape is `records` with an optional `base_records`, the legacy
        // shape is a single `record`. Both shapes together, duplicate
        // fields and unknown fields are rejected.
        struct CommandVisitor;
        impl<'de> serde::de::Visitor<'de> for CommandVisitor {
            type Value = RootRangeCommand;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a root range command")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<RootRangeCommand, A::Error> {
                use serde::de::Error as _;
                let mut records: Option<Vec<CommitRecord>> = None;
                let mut record: Option<CommitRecord> = None;
                let mut base_records: Option<Option<u64>> = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "records" => {
                            if records.is_some() {
                                return Err(A::Error::duplicate_field("records"));
                            }
                            records = Some(map.next_value()?);
                        }
                        "record" => {
                            if record.is_some() {
                                return Err(A::Error::duplicate_field("record"));
                            }
                            record = Some(map.next_value()?);
                        }
                        "base_records" => {
                            if base_records.is_some() {
                                return Err(A::Error::duplicate_field("base_records"));
                            }
                            base_records = Some(map.next_value()?);
                        }
                        other => {
                            return Err(A::Error::unknown_field(
                                other,
                                &["records", "record", "base_records"],
                            ));
                        }
                    }
                }
                match (records, record) {
                    (Some(records), None) => Ok(RootRangeCommand {
                        records,
                        base_records: base_records.flatten(),
                    }),
                    (None, Some(record)) => {
                        if base_records.is_some() {
                            return Err(A::Error::custom(
                                "legacy root range command must not carry base_records",
                            ));
                        }
                        Ok(RootRangeCommand::single(record))
                    }
                    (Some(_), Some(_)) => Err(A::Error::custom(
                        "root range command has both record and records",
                    )),
                    (None, None) => Err(A::Error::missing_field("records")),
                }
            }
        }
        deserializer.deserialize_map(CommandVisitor)
    }
}

// openraft 0.10 requires `Display` on the application data type (it summaries log entries in
// traces). The rendering names the transaction and the range only; the mutations stay out of it.
impl fmt::Display for RootRangeCommand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (tx_id, ts, range_id) = self
            .records
            .first()
            .map(|record| (record.tx_id.0, record.ts.0, record.range_id))
            .unwrap_or((0, 0, RangeId::ROOT));
        let mutations: usize = self
            .records
            .iter()
            .map(|record| record.mutations.len())
            .sum();
        write!(
            formatter,
            "RootRangeCommand(tx={}, ts={}, range={:?}, mutations={}, records={})",
            tx_id,
            ts,
            range_id,
            mutations,
            self.records.len()
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootRangeAuthority {
    Standalone,
    Leader {
        node_id: OpenDbRaftNodeId,
    },
    Follower {
        leader_id: Option<OpenDbRaftNodeId>,
        leader_addr: Option<String>,
    },
}

impl RootRangeAuthority {
    pub fn leader(node_id: OpenDbRaftNodeId) -> Self {
        Self::Leader { node_id }
    }

    pub fn follower(leader_id: OpenDbRaftNodeId, leader_addr: Option<String>) -> Self {
        Self::Follower {
            leader_id: Some(leader_id),
            leader_addr,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootRangePeer {
    pub node_id: OpenDbRaftNodeId,
    pub addr: String,
}

#[derive(Clone)]
enum RootRangeProposalPath {
    Local(RootRangeAuthority),
    OpenRaft(Arc<RootRangeRaftHarness>),
}

impl fmt::Debug for RootRangeProposalPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(authority) => formatter.debug_tuple("Local").field(authority).finish(),
            Self::OpenRaft(_) => formatter.write_str("OpenRaft(..)"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct RootRange {
    range_id: RangeId,
    pub(crate) wal: Wal,
    /// Phase E.1 (2026-05-23) — every WAL append now funnels through a
    /// writer task. The semantic lock serializes validation, persistence
    /// and snapshot publication for local operations.
    pub(crate) wal_writer: WalWriter,
    proposal_path: RootRangeProposalPath,
    semantic_append_lock: Arc<Mutex<()>>,
    pub(crate) semantic_append_cache: Arc<Mutex<SemanticAppendCache>>,
    /// Design §3.1/§3.8 single submission lane for leader proposals:
    /// one active reservation, bounded FIFO waiters, degraded flag set
    /// when an enqueued proposal's outcome stays unresolved.
    proposal_lane: Arc<ProposalLane>,
    /// Configured write deadline in milliseconds (design §3.8 `D`).
    write_deadline_ms: Arc<AtomicU64>,
    pub(crate) bootstrap_replica_node_ids: Vec<OpenDbRaftNodeId>,
    #[cfg(test)]
    semantic_validation_rebuild_count: Arc<AtomicUsize>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SemanticAppendCache {
    snapshot: Option<Arc<SemanticAppendSnapshot>>,
}

#[derive(Clone, Debug, Default)]
pub struct SemanticAppendSnapshot {
    wal_len: u64,
    /// WAL generation half of the watermark pair (design section 7.1):
    /// `(wal_generation, wal_len)` is the only safe equality key for a
    /// WAL boundary, because a bare length aliases across rotation
    /// (the file shrinks, then regrows through the same length with
    /// different bytes) and across install. Generation `0` is the
    /// reserved invalid value and is never published; standalone mode
    /// never rotates, so its generation stays `1`.
    wal_generation: u64,
    replay: SemanticReplay,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SemanticReplay {
    projection: RowProjection,
    range_catalog: Arc<RangeCatalog>,
    archive_manifest: Arc<ArchiveManifest>,
    pub(crate) count: usize,
    tail: Option<(
        opendb_common::TransactionId,
        opendb_common::LogicalTimestamp,
    )>,
    last_split: Option<u64>,
    last_merge: Option<u64>,
}

impl SemanticAppendSnapshot {
    /// The SQL-visible applied view plus its WAL watermark pair
    /// `(wal_generation, wal_len)` in place of the bare length
    /// (design sections 7.3, 8.5): equality-comparing consumers must
    /// key on the pair, byte-accounting consumers take `.1`.
    pub fn sql_state(&self) -> (&RowProjection, Arc<RangeCatalog>, u64, (u64, u64)) {
        (
            &self.replay.projection,
            Arc::clone(&self.replay.range_catalog),
            self.replay.tail.map_or(0, |(tx_id, _)| tx_id.0),
            self.wal_watermark(),
        )
    }

    pub(crate) fn wal_watermark(&self) -> (u64, u64) {
        (self.wal_generation, self.wal_len)
    }

    pub(crate) fn set_wal_generation(&mut self, wal_generation: u64) {
        self.wal_generation = wal_generation;
    }

    /// The empty applied view at a watermark with zero WAL bytes:
    /// the brand-new store's pin before anything is applied.
    pub(crate) fn empty(wal_generation: u64) -> Self {
        Self {
            wal_len: 0,
            wal_generation,
            replay: SemanticReplay::default(),
        }
    }

    pub(crate) fn replay(&self) -> &SemanticReplay {
        &self.replay
    }

    pub(crate) fn replace_replay(&mut self, replay: SemanticReplay) {
        self.replay = replay;
    }

    pub fn range_catalog(&self) -> &RangeCatalog {
        &self.replay.range_catalog
    }

    pub fn last_applied_ids(&self) -> Option<(u64, u64)> {
        self.replay.tail.map(|(tx_id, ts)| (tx_id.0, ts.0))
    }

    pub fn last_range_changes(&self) -> (Option<u64>, Option<u64>) {
        (self.replay.last_split, self.replay.last_merge)
    }
}

/// Result of [`RootRange::classify_startup_11f`] combined with the
/// durable writes it applied: whether the node may bind, and the latch
/// record that now governs enforcement when one exists (ODB-RAFT-11f).
#[derive(Clone, Debug)]
pub struct StartupBinding11f {
    /// The §10.6 directory class observed before any mutation.
    pub dir_class: crate::peer_tls::StartupDirClass,
    /// The decision that was applied.
    pub decision: crate::peer_tls::StartupDecision11f,
    /// `true` when the node bound (or may bind) as an enforcing node with
    /// a durable latch; `false` when it stays unbound (phase 2) or the
    /// mode claims no enforcement.
    pub bound_enforcing: bool,
    /// `true` when the fresh/immediate path required a durable latch
    /// before bind and one is now durable on disk.
    pub durable_latch: bool,
    /// The latch record on disk after the applied writes, when present.
    pub latch: Option<crate::peer_tls::PeerEnforcedLatchFile>,
}

impl RootRange {
    pub fn new(data_dir: impl AsRef<Path>) -> Arc<Self> {
        Self::new_with_authority(data_dir, RootRangeAuthority::Standalone)
    }

    pub fn new_with_authority(
        data_dir: impl AsRef<Path>,
        authority: RootRangeAuthority,
    ) -> Arc<Self> {
        Self::new_with_commit_delay(data_dir, authority, WalCommitDelay::default())
    }

    pub fn new_with_commit_delay(
        data_dir: impl AsRef<Path>,
        authority: RootRangeAuthority,
        commit_delay: WalCommitDelay,
    ) -> Arc<Self> {
        Self::new_local(data_dir, authority, vec![0], commit_delay)
    }

    pub(crate) fn new_with_authority_and_bootstrap_replicas(
        data_dir: impl AsRef<Path>,
        authority: RootRangeAuthority,
        bootstrap_replica_node_ids: Vec<OpenDbRaftNodeId>,
    ) -> Arc<Self> {
        Self::new_local(
            data_dir,
            authority,
            bootstrap_replica_node_ids,
            WalCommitDelay::default(),
        )
    }

    fn new_local(
        data_dir: impl AsRef<Path>,
        authority: RootRangeAuthority,
        mut bootstrap_replica_node_ids: Vec<OpenDbRaftNodeId>,
        commit_delay: WalCommitDelay,
    ) -> Arc<Self> {
        bootstrap_replica_node_ids.sort_unstable();
        bootstrap_replica_node_ids.dedup();
        let wal = Wal::new(data_dir.as_ref().join("root-range").join("commit.wal"));
        let wal_writer = WalWriter::spawn_with_commit_delay(wal.clone(), commit_delay);
        Arc::new(Self {
            range_id: RangeId::ROOT,
            wal,
            wal_writer,
            proposal_path: RootRangeProposalPath::Local(authority),
            semantic_append_lock: Arc::new(Mutex::new(())),
            semantic_append_cache: Arc::new(Mutex::new(SemanticAppendCache::default())),
            proposal_lane: Arc::new(ProposalLane::new()),
            write_deadline_ms: Arc::new(AtomicU64::new(DEFAULT_WRITE_DEADLINE_MS)),
            bootstrap_replica_node_ids,
            #[cfg(test)]
            semantic_validation_rebuild_count: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub async fn new_raft_backed(
        data_dir: impl AsRef<Path>,
        node_id: OpenDbRaftNodeId,
        peers: Vec<RootRangePeer>,
    ) -> OpenDbResult<(Arc<Self>, RootRangePeerServer)> {
        Self::new_raft_backed_with_commit_delay(
            data_dir,
            node_id,
            peers,
            WalCommitDelay::default(),
            SnapshotConfig::default_for_build(),
        )
        .await
    }

    pub async fn new_raft_backed_with_commit_delay(
        data_dir: impl AsRef<Path>,
        node_id: OpenDbRaftNodeId,
        peers: Vec<RootRangePeer>,
        commit_delay: WalCommitDelay,
        snapshot_config: SnapshotConfig,
    ) -> OpenDbResult<(Arc<Self>, RootRangePeerServer)> {
        Self::new_raft_backed_with_peer_tls(
            data_dir,
            node_id,
            peers,
            commit_delay,
            snapshot_config,
            PeerTlsRuntime::off(node_id),
        )
        .await
    }

    pub async fn new_raft_backed_with_peer_tls(
        data_dir: impl AsRef<Path>,
        node_id: OpenDbRaftNodeId,
        peers: Vec<RootRangePeer>,
        commit_delay: WalCommitDelay,
        snapshot_config: SnapshotConfig,
        peer_tls: Arc<PeerTlsRuntime>,
    ) -> OpenDbResult<(Arc<Self>, RootRangePeerServer)> {
        Self::open_raft_backed(
            data_dir,
            node_id,
            peers,
            commit_delay,
            snapshot_config,
            false,
            peer_tls,
        )
        .await
    }

    /// Open a Raft-backed root range in explicit join mode (design §8.4,
    /// lot 09g): `existing_peers` names the existing cluster's genesis /
    /// bootstrap peers (self is not required and is never inserted into
    /// `bootstrap_replica_node_ids`), and `initialize_cluster()` must not
    /// be called.
    pub async fn new_raft_backed_join(
        data_dir: impl AsRef<Path>,
        node_id: OpenDbRaftNodeId,
        existing_peers: Vec<RootRangePeer>,
    ) -> OpenDbResult<(Arc<Self>, RootRangePeerServer)> {
        Self::new_raft_backed_join_with_commit_delay(
            data_dir,
            node_id,
            existing_peers,
            WalCommitDelay::default(),
            SnapshotConfig::default_for_build(),
        )
        .await
    }

    pub async fn new_raft_backed_join_with_commit_delay(
        data_dir: impl AsRef<Path>,
        node_id: OpenDbRaftNodeId,
        existing_peers: Vec<RootRangePeer>,
        commit_delay: WalCommitDelay,
        snapshot_config: SnapshotConfig,
    ) -> OpenDbResult<(Arc<Self>, RootRangePeerServer)> {
        Self::new_raft_backed_join_with_peer_tls(
            data_dir,
            node_id,
            existing_peers,
            commit_delay,
            snapshot_config,
            PeerTlsRuntime::off(node_id),
        )
        .await
    }

    pub async fn new_raft_backed_join_with_peer_tls(
        data_dir: impl AsRef<Path>,
        node_id: OpenDbRaftNodeId,
        existing_peers: Vec<RootRangePeer>,
        commit_delay: WalCommitDelay,
        snapshot_config: SnapshotConfig,
        peer_tls: Arc<PeerTlsRuntime>,
    ) -> OpenDbResult<(Arc<Self>, RootRangePeerServer)> {
        Self::open_raft_backed(
            data_dir,
            node_id,
            existing_peers,
            commit_delay,
            snapshot_config,
            true,
            peer_tls,
        )
        .await
    }

    async fn open_raft_backed(
        data_dir: impl AsRef<Path>,
        node_id: OpenDbRaftNodeId,
        peers: Vec<RootRangePeer>,
        commit_delay: WalCommitDelay,
        snapshot_config: SnapshotConfig,
        join_mode: bool,
        peer_tls: Arc<PeerTlsRuntime>,
    ) -> OpenDbResult<(Arc<Self>, RootRangePeerServer)> {
        if commit_delay != WalCommitDelay::default() {
            return Err(OpenDbError::InvalidInput(
                "OPENDB_WAL_COMMIT_DELAY_MICROS must be 0 in OpenRaft mode".to_string(),
            ));
        }
        snapshot_config.validate()?;
        let members = peers
            .into_iter()
            .map(|peer| (peer.node_id, BasicNode::new(peer.addr)))
            .collect::<BTreeMap<_, _>>();
        if members.is_empty() {
            return Err(OpenDbError::InvalidInput(
                "root range OpenRaft requires at least one initial peer".to_string(),
            ));
        }
        if !join_mode && !members.contains_key(&node_id) {
            return Err(OpenDbError::InvalidInput(format!(
                "root range OpenRaft node id {node_id} is missing from initial peers"
            )));
        }
        // In join mode `bootstrap_replica_node_ids` is the existing cluster's
        // genesis set verbatim (never substitute or insert self, design §8.4).
        let bootstrap_replica_node_ids = members.keys().copied().collect::<Vec<_>>();
        let raft = Arc::new(if join_mode {
            RootRangeRaftHarness::new_join_with_snapshot_config_and_peer_tls(
                node_id,
                data_dir.as_ref(),
                members,
                snapshot_config,
                peer_tls,
            )
            .await?
        } else {
            RootRangeRaftHarness::new_with_snapshot_config_and_peer_tls(
                node_id,
                data_dir.as_ref(),
                members,
                snapshot_config,
                peer_tls,
            )
            .await?
        });
        let wal = Wal::new(data_dir.as_ref().join("root-range").join("commit.wal"));
        let wal_writer = WalWriter::spawn(wal.clone());
        let root_range = Arc::new(Self {
            range_id: RangeId::ROOT,
            wal,
            wal_writer,
            proposal_path: RootRangeProposalPath::OpenRaft(Arc::clone(&raft)),
            semantic_append_lock: Arc::new(Mutex::new(())),
            semantic_append_cache: Arc::new(Mutex::new(SemanticAppendCache::default())),
            proposal_lane: Arc::new(ProposalLane::new()),
            write_deadline_ms: Arc::new(AtomicU64::new(DEFAULT_WRITE_DEADLINE_MS)),
            bootstrap_replica_node_ids,
            #[cfg(test)]
            semantic_validation_rebuild_count: Arc::new(AtomicUsize::new(0)),
        });

        Ok((root_range, RootRangePeerServer { raft }))
    }

    // -----------------------------------------------------------------------
    // ODB-RAFT-11f internal harness: §10.6 classification + durable latch
    // applied before bind. `strict` startup itself stays refused at the node
    // level until lot 11g; this harness is the internal driver the 11f
    // acceptance tests exercise.
    // -----------------------------------------------------------------------

    /// Classifies `<data_dir>` per §10.6 (all rows and columns, including
    /// `strict`) and applies the decision durably, in order: identity first
    /// (first writer, before anything else is written), then the latch
    /// (temp, `sync_all`, rename, directory sync). A visible latch whose
    /// directory sync did not complete has its durability re-established
    /// (directory fsync only) before the node binds or publishes (§10.3
    /// "Durability").
    ///
    /// Fresh and `immediate` paths never bind without a durable latch: when
    /// `bind_requires_durable_latch` is set and the latch write failed or was
    /// interrupted before the directory sync, this returns an error and the
    /// caller must not bind (§10.3: "Stays unbound; retries or fails
    /// startup; never runs permissive").
    ///
    /// `crash_point` injects a simulated crash into the latch write (lot 11f
    /// crash-boundary acceptance); `None` runs the write to completion.
    /// `identity_crash_point` injects a simulated crash into the identity
    /// write (review r1 P1-2: on the fresh path the identity write is the
    /// first writer and performs the directory creation, so the
    /// directory-creation boundary lives there).
    /// `dir_sync_failure` injects a failing directory sync into the latch
    /// write (review r1 P1-2) so the harness can prove the "if durability
    /// cannot be established" path keeps a fresh/immediate node unbound.
    ///
    /// A latch write that was interrupted after the install (entry visible,
    /// directory sync not completed) is NOT re-established inline: this
    /// returns the "stays unbound" error, and a separate restart invocation
    /// must honor the visible latch and re-establish its durability before
    /// bind (review r1 P1-2: crash and restart are separate invocations,
    /// exactly as a real power loss separates them).
    /// Performs no mutation on refusal: classification errors return before
    /// any write.
    #[allow(clippy::too_many_arguments)]
    pub fn classify_startup_11f(
        data_dir: &Path,
        mode: crate::peer_tls::PeerTlsMode,
        enforce: crate::peer_tls::PeerTlsEnforceMode,
        expected_node_id: u64,
        expected_cluster: Option<&str>,
        now_unix_ms: i64,
        crash_point: crate::peer_tls::LatchWriteCrashPoint,
        identity_crash_point: crate::peer_tls::IdentityWriteCrashPoint,
        dir_sync_failure: crate::peer_tls::DirSyncFailure,
    ) -> Result<StartupBinding11f, String> {
        use crate::peer_tls::{
            DirSyncFailure, PeerTlsMode, StartupDecision11f, cleanup_stale_peer_temp_files,
            evaluate_startup_classification, read_and_validate_latch_file,
            reestablish_latch_durability, write_peer_enforced_latch_durable,
            write_peer_identity_durable_with_crash,
        };

        // §10.6: classify before any mutation; refusal mutates nothing.
        let classification = evaluate_startup_classification(
            data_dir,
            mode,
            enforce,
            expected_node_id,
            expected_cluster,
            now_unix_ms,
        )?;
        let cluster = expected_cluster
            .or_else(|| {
                classification
                    .latch_to_write
                    .as_ref()
                    .map(|l| l.cluster.as_str())
            })
            .map(str::to_owned);

        // Stale temp files of the identity or latch are removed only after
        // classification succeeded (§10.6).
        cleanup_stale_peer_temp_files(data_dir);

        let mut latch_on_disk: Option<crate::peer_tls::PeerEnforcedLatchFile> = None;
        let mut durable_latch = false;

        // Applies a latch write outcome shared by the fresh/immediate and
        // latch-only arms (review r1 P2-5: the two arms carried identical
        // recovery blocks). A visible entry whose directory sync did not
        // complete is reported as not durable: the caller must not bind, and
        // a separate restart invocation re-establishes durability (§10.3
        // "Durability"; review r1 P1-2).
        let apply_latch_write = |latch: &crate::peer_tls::PeerEnforcedLatchFile,
                                 outcome: Result<
            std::path::PathBuf,
            crate::peer_tls::LatchWriteOutcome,
        >,
                                 bind_requires_durable_latch: bool,
                                 latch_on_disk: &mut Option<
            crate::peer_tls::PeerEnforcedLatchFile,
        >,
                                 durable_latch: &mut bool|
         -> Result<(), String> {
            match outcome {
                Ok(_) => {
                    *latch_on_disk = Some(read_and_validate_latch_file(
                        data_dir,
                        &latch.cluster,
                        expected_node_id,
                    )?);
                    *durable_latch = true;
                    Ok(())
                }
                Err(outcome) => {
                    if bind_requires_durable_latch {
                        // Fresh/immediate never bind without a durable
                        // latch: fail startup, never run permissive —
                        // including when the entry is visible but the
                        // directory sync failed or was interrupted
                        // (§10.3 "If durability cannot be established").
                        return Err(format!(
                            "latch write did not become durable (crashed at {:?}: {}); fresh and immediate startup stays unbound — fix the disk and retry, the node never runs permissive",
                            outcome.crashed_at,
                            outcome.error.unwrap_or_default()
                        ));
                    }
                    Ok(())
                }
            }
        };

        match &classification.decision {
            StartupDecision11f::Proceed => {}
            StartupDecision11f::WriteIdentity | StartupDecision11f::AdoptLegacyIdentity => {
                let cluster = cluster.as_deref().ok_or_else(|| {
                    "OPENDB_CLUSTER_NAME is required to write peer-identity.json".to_owned()
                })?;
                write_peer_identity_durable_with_crash(
                    data_dir,
                    cluster,
                    expected_node_id,
                    identity_crash_point,
                    DirSyncFailure::None,
                )?;
            }
            StartupDecision11f::WriteIdentityThenLatch
            | StartupDecision11f::AdoptLegacyIdentityThenLatch => {
                let cluster = cluster.as_deref().ok_or_else(|| {
                    "OPENDB_CLUSTER_NAME is required to write peer-identity.json".to_owned()
                })?;
                // Identity first: installed durably by its first writer
                // before anything else is written (§10.6). The durable
                // writer itself refuses to overwrite an existing identity,
                // so the pre-check is redundant (review r1 P2-5).
                write_peer_identity_durable_with_crash(
                    data_dir,
                    cluster,
                    expected_node_id,
                    identity_crash_point,
                    DirSyncFailure::None,
                )?;
                let latch = classification.latch_to_write.clone().ok_or_else(|| {
                    "internal error: latch decision without a latch record".to_owned()
                })?;
                let outcome = write_peer_enforced_latch_durable(
                    data_dir,
                    &latch,
                    crash_point,
                    dir_sync_failure,
                );
                apply_latch_write(
                    &latch,
                    outcome,
                    classification.bind_requires_durable_latch,
                    &mut latch_on_disk,
                    &mut durable_latch,
                )?;
            }
            StartupDecision11f::WriteLatch | StartupDecision11f::WriteLatchImmediate => {
                let latch = classification.latch_to_write.clone().ok_or_else(|| {
                    "internal error: latch decision without a latch record".to_owned()
                })?;
                let outcome = write_peer_enforced_latch_durable(
                    data_dir,
                    &latch,
                    crash_point,
                    dir_sync_failure,
                );
                apply_latch_write(
                    &latch,
                    outcome,
                    classification.bind_requires_durable_latch,
                    &mut latch_on_disk,
                    &mut durable_latch,
                )?;
            }
            StartupDecision11f::ProceedPhase2Unlatched => {
                // Phase 2: no latch yet; the node proceeds unbound and
                // unlatched until the live cutover of lot 11g confirms.
            }
            StartupDecision11f::ProceedEnforcing(latch) => {
                // A visible valid latch is honored; its durability is
                // re-established (directory sync) before the node binds or
                // publishes (§10.3 "Durability").
                let cluster = latch.cluster.clone();
                latch_on_disk = Some(reestablish_latch_durability(
                    data_dir,
                    &cluster,
                    expected_node_id,
                )?);
                durable_latch = true;
            }
        }

        // Fresh and immediate never bind without a durable latch.
        if classification.bind_requires_durable_latch && !durable_latch {
            return Err(
                "refusing to bind: strict fresh/immediate startup requires a durable enforcement latch and none is durable on disk"
                    .to_owned(),
            );
        }

        let bound_enforcing = matches!(
            classification.decision,
            StartupDecision11f::ProceedEnforcing(_)
        ) || (mode == PeerTlsMode::Strict && durable_latch);

        Ok(StartupBinding11f {
            dir_class: classification.dir_class,
            decision: classification.decision,
            bound_enforcing,
            durable_latch,
            latch: latch_on_disk,
        })
    }

    /// Adds a non-voting learner to the root-range Raft group (design §8.4,
    /// lot 09g). Exposed behind the same consensus boundary as
    /// `initialize_cluster()`.
    pub async fn add_learner(
        &self,
        node_id: OpenDbRaftNodeId,
        addr: impl Into<String>,
        blocking: bool,
    ) -> OpenDbResult<()> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => {
                raft.add_learner(node_id, addr.into(), blocking).await
            }
            RootRangeProposalPath::Local(_) => Err(OpenDbError::InvalidInput(
                "add_learner requires OpenRaft mode".to_owned(),
            )),
        }
    }

    /// Change the voting membership of the root-range Raft group (design
    /// §§8.4, 9.2, lot 09g). Enforces fresh `SnapshotCapability` `1` for
    /// promotion candidates before submitting `change_membership`.
    pub async fn change_membership(
        &self,
        voters: impl IntoIterator<Item = OpenDbRaftNodeId>,
        retain: bool,
    ) -> OpenDbResult<()> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => {
                raft.change_membership(voters.into_iter().collect::<BTreeSet<_>>(), retain)
                    .await
            }
            RootRangeProposalPath::Local(_) => Err(OpenDbError::InvalidInput(
                "change_membership requires OpenRaft mode".to_owned(),
            )),
        }
    }

    pub fn is_raft_backed(&self) -> bool {
        matches!(self.proposal_path, RootRangeProposalPath::OpenRaft(_))
    }

    /// §10.3 `/status` snapshot blocks (09f-2): the local build/rotation
    /// state and the D-9 cluster view. Returns `None` when not
    /// raft-backed (standalone mode has no raft snapshot state).
    pub async fn snapshot_status(
        &self,
    ) -> Option<(
        crate::raft::SnapshotStatus,
        crate::raft::SnapshotClusterStatus,
    )> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => Some(raft.snapshot_status().await),
            RootRangeProposalPath::Local(_) => None,
        }
    }

    /// §13 `/status` `raft` block (ODB-RAFT-11e). Returns `None` in standalone mode.
    pub async fn raft_status(&self) -> Option<crate::peer_tls::RaftStatus> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => Some(raft.raft_status().await),
            RootRangeProposalPath::Local(_) => None,
        }
    }

    /// §13 `/status` `peerTls` block (ODB-RAFT-11e). Returns `None` in standalone mode.
    pub async fn peer_tls_status(&self) -> Option<crate::peer_tls::PeerTlsStatus> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => Some(raft.peer_tls_status().await),
            RootRangeProposalPath::Local(_) => None,
        }
    }

    /// §10.4 `peer_fleet_enforced()` predicate (ODB-RAFT-11g). Returns `false` in standalone mode.
    pub fn peer_fleet_enforced(&self) -> bool {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => raft.peer_fleet_enforced(),
            RootRangeProposalPath::Local(_) => false,
        }
    }

    /// Returns the node's [`PeerTlsRuntime`] in OpenRaft mode, or `None` in standalone mode.
    pub fn peer_tls(&self) -> Option<Arc<PeerTlsRuntime>> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => Some(Arc::clone(raft.peer_tls())),
            RootRangeProposalPath::Local(_) => None,
        }
    }

    /// True iff this node currently holds Raft leadership according to OpenRaft.
    pub fn is_current_leader_sync(&self) -> bool {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => raft.is_current_leader_sync(),
            RootRangeProposalPath::Local(_) => false,
        }
    }

    /// True iff `node_id` is present in the current effective membership (§6.2).
    pub fn is_effective_member(&self, node_id: OpenDbRaftNodeId) -> bool {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => raft.is_effective_member(node_id),
            RootRangeProposalPath::Local(_) => false,
        }
    }

    /// Returns the advertised Raft peer address for `node_id` in the current
    /// effective membership, if known (§11.2).
    pub fn effective_member_addr(&self, node_id: OpenDbRaftNodeId) -> Option<String> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => raft.effective_member_addr(node_id),
            RootRangeProposalPath::Local(_) => None,
        }
    }

    /// Returns a [`crate::forward::ForwardAuthGate`] backed by this node's live
    /// OpenRaft metrics and `PeerTlsRuntime` (§6.2, §11.2).
    pub fn forward_auth_gate(&self) -> Option<Arc<dyn crate::forward::ForwardAuthGate>> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => Some(Arc::new(RootRangeForwardAuthGate {
                raft: Arc::clone(raft),
            })),
            RootRangeProposalPath::Local(_) => None,
        }
    }

    pub fn check_proposal_leader(&self) -> OpenDbResult<()> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => raft.as_leader_id().map(|_| ()),
            RootRangeProposalPath::Local(_) => self.local_bootstrap_authority(),
        }
    }

    pub async fn wait_for_applied(
        &self,
        floor: RootRangeLogId,
        deadline: Instant,
    ) -> OpenDbResult<()> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => raft.wait_for_applied(floor, deadline).await,
            RootRangeProposalPath::Local(_) => Ok(()),
        }
    }

    pub fn range_id(&self) -> RangeId {
        self.range_id
    }

    /// The first record in the validated Raft prefix is the root descriptor.
    /// The cumulative count also covers records retained in a snapshot.
    pub fn raft_bootstrap_pending(&self) -> bool {
        matches!(&self.proposal_path, RootRangeProposalPath::OpenRaft(raft)
            if raft.published_prefix().records == 0)
    }

    pub async fn ensure_bootstrapped(&self) -> OpenDbResult<()> {
        self.check_wal_health()?;
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => {
                if raft.published_prefix().records != 0 {
                    return Ok(());
                }
                let proposal = self.begin_proposal(self.write_deadline()).await?;
                if proposal.base_records() == 0 {
                    proposal
                        .submit_fenced(
                            vec![self.expected_bootstrap_record()],
                            self.write_deadline(),
                        )
                        .await?
                        .into_applied()?;
                }
                Ok(())
            }
            RootRangeProposalPath::Local(_) => {
                let guard = self.lock_semantic_append().await;
                let records = self.wal.read_all().await?;
                let expected = self.expected_bootstrap_record();
                match records.first() {
                    None => {
                        self.local_bootstrap_authority()?;
                        self.apply_locked(guard, vec![expected]).await.map(|_| ())
                    }
                    Some(_) => self.validate_bootstrap_records(&records),
                }
            }
        }
    }

    fn local_bootstrap_authority(&self) -> OpenDbResult<()> {
        match &self.proposal_path {
            RootRangeProposalPath::Local(
                RootRangeAuthority::Standalone | RootRangeAuthority::Leader { .. },
            ) => Ok(()),
            RootRangeProposalPath::Local(RootRangeAuthority::Follower {
                leader_id,
                leader_addr,
            }) => Err(OpenDbError::NotLeader {
                leader_id: *leader_id,
                leader_addr: leader_addr.clone(),
            }),
            RootRangeProposalPath::OpenRaft(_) => Ok(()),
        }
    }

    pub async fn ensure_client_query_leader(&self) -> OpenDbResult<()> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(_) => Err(OpenDbError::NotLeader {
                leader_id: None,
                leader_addr: None,
            }),
            RootRangeProposalPath::Local(authority) => match authority {
                RootRangeAuthority::Standalone | RootRangeAuthority::Leader { .. } => Ok(()),
                RootRangeAuthority::Follower {
                    leader_id,
                    leader_addr,
                } => Err(OpenDbError::NotLeader {
                    leader_id: *leader_id,
                    leader_addr: leader_addr.clone(),
                }),
            },
        }
    }

    /// Applies a root-range record that has already been committed.
    ///
    /// Milestone 1 only wires this apply-side path. Callers must not use it as
    /// a proposal path; use `submit` for the reserved OpenRaft-facing API.
    /// Apply one committed record locally. Returns the new WAL byte length
    /// so the caller can update its read-refresh skip cache without a
    /// follow-up `fs::metadata` syscall (Phase B.1 of the perf roadmap).
    pub async fn apply_committed(&self, record: &CommitRecord) -> OpenDbResult<u64> {
        self.apply_committed_batch(std::slice::from_ref(record))
            .await
    }

    /// Compatibility wrapper for existing plan-era callers.
    ///
    /// This still performs apply-side validation and persistence only. It does
    /// not submit a proposal to consensus.
    pub async fn append_committed(&self, record: &CommitRecord) -> OpenDbResult<()> {
        self.apply_committed(record).await.map(|_| ())
    }

    /// Atomically apply N committed records with a single WAL fsync and a
    /// single semantic snapshot commit. Used by `submit_batch` on the local
    /// (standalone / leader) path so multi-row INSERTs durably commit as a
    /// group rather than one fsync per row. Returns the new WAL byte length.
    pub async fn apply_committed_batch(&self, records: &[CommitRecord]) -> OpenDbResult<u64> {
        self.check_wal_health()?;
        if self.is_raft_backed() {
            return Err(OpenDbError::InvalidInput(
                "Raft-backed WAL is owned by the state machine".to_owned(),
            ));
        }
        if records.is_empty() {
            return self.wal_writer.append_many_with_len(Vec::new()).await;
        }
        let _outer_span = opendb_common::perf_timing::Span::start(&RR_APPLY_COMMITTED);
        let guard = self.lock_semantic_append().await;
        self.apply_locked(guard, records.to_vec()).await
    }

    pub(crate) async fn lock_semantic_append(&self) -> OwnedMutexGuard<()> {
        let _span = opendb_common::perf_timing::Span::start(&RR_SEMANTIC_APPEND_LOCK_ACQUIRE);
        Arc::clone(&self.semantic_append_lock).lock_owned().await
    }

    async fn apply_locked(
        &self,
        guard: OwnedMutexGuard<()>,
        records: Vec<CommitRecord>,
    ) -> OpenDbResult<u64> {
        for record in &records {
            self.validate_apply_record(record)?;
        }
        let mut snapshot = self.semantic_snapshot_for_append().await?;
        {
            let _validate_span = opendb_common::perf_timing::Span::start(&RR_VALIDATE_SEMANTIC);
            for record in &records {
                self.apply_record_to_semantic_snapshot(&mut snapshot, record)?;
            }
        }
        // From enqueue through publication, a task owns the lock even if
        // the caller stops waiting for the result.
        let root_range = self.clone();
        tokio::spawn(async move {
            let _guard = guard;
            let wal_len = root_range.wal_writer.append_many_with_len(records).await?;
            let _commit_span =
                opendb_common::perf_timing::Span::start(&RR_COMMIT_SEMANTIC_SNAPSHOT);
            root_range
                .commit_semantic_append_snapshot(snapshot, wal_len)
                .await;
            Ok(wal_len)
        })
        .await
        .map_err(|error| OpenDbError::Storage(format!("root range apply task: {error}")))?
    }

    /// Submits a root-range command through the consensus boundary.
    ///
    /// Raft-backed ranges propose through OpenRaft `client_write`. Local
    /// standalone/leader modes are kept for single-process tests and bootstrap
    /// milestones; followers reject before touching the local WAL.
    /// Submit one command. Returns the new WAL byte length after the
    /// record durably lands (Phase B.1: lets the caller skip a follow-up
    /// `wal_byte_len()` round-trip). On the OpenRaft path the returned
    /// length is read from the local WAL after the apply settles.
    pub async fn submit(&self, command: RootRangeCommand) -> OpenDbResult<u64> {
        self.check_wal_health()?;
        for record in &command.records {
            self.validate_apply_record(record)?;
        }
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(_) => {
                let proposal = self.begin_proposal(self.write_deadline()).await?;
                if command
                    .base_records
                    .is_some_and(|base| base != proposal.base_records())
                {
                    return Err(OpenDbError::Busy("stale proposal base".to_owned()));
                }
                let response = proposal
                    .submit_fenced(command.records, self.write_deadline())
                    .await?;
                Ok(response.into_applied()?.wal_len)
            }
            RootRangeProposalPath::Local(authority) => match authority {
                RootRangeAuthority::Standalone | RootRangeAuthority::Leader { .. } => {
                    self.apply_committed_batch(&command.records).await
                }
                RootRangeAuthority::Follower {
                    leader_id,
                    leader_addr,
                } => Err(OpenDbError::NotLeader {
                    leader_id: *leader_id,
                    leader_addr: leader_addr.clone(),
                }),
            },
        }
    }

    /// Submit N commands as a group. On the local (standalone / leader) path
    /// this dispatches to `apply_committed_batch`, durably committing all
    /// records with one fsync. The OpenRaft path falls back to per-record
    /// `submit` because the current raft client API takes one command at a
    /// time; callers that care about raft can iterate themselves.
    pub async fn submit_batch(&self, commands: Vec<RootRangeCommand>) -> OpenDbResult<u64> {
        if commands.is_empty() {
            return self.wal_byte_len().await;
        }
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(_) => {
                let mut last_len = 0u64;
                for command in commands {
                    last_len = self.submit(command).await?;
                }
                Ok(last_len)
            }
            RootRangeProposalPath::Local(authority) => match authority {
                RootRangeAuthority::Standalone | RootRangeAuthority::Leader { .. } => {
                    let records: Vec<CommitRecord> = commands
                        .into_iter()
                        .flat_map(|command| command.records)
                        .collect();
                    self.apply_committed_batch(&records).await
                }
                RootRangeAuthority::Follower {
                    leader_id,
                    leader_addr,
                } => Err(OpenDbError::NotLeader {
                    leader_id: *leader_id,
                    leader_addr: leader_addr.clone(),
                }),
            },
        }
    }

    pub async fn replay(&self) -> OpenDbResult<Vec<CommitRecord>> {
        Ok(self.replay_with_wal_len().await?.0)
    }

    /// Records in the active WAL file within the published boundary
    /// — the full history in standalone mode and before the first
    /// rotation, the suffix after `wal_base` afterwards (design
    /// section 7.3) — plus the watermark pair `(wal_generation,
    /// wal_len)` instead of a bare length. Callers that need the
    /// applied state must use `pin_semantic_snapshot`, not rebuild
    /// from these records alone once a snapshot is selected.
    pub async fn replay_with_wal_len(&self) -> OpenDbResult<(Vec<CommitRecord>, (u64, u64))> {
        let (records, snapshot) = self.load_semantic_snapshot_from_wal().await?;
        Ok((records, snapshot.wal_watermark()))
    }

    /// The published WAL watermark pair beside `wal_byte_len`
    /// (design section 8.5): every equality-comparing caller takes
    /// this pair; byte-accounting callers keep the bare length.
    pub async fn wal_watermark(&self) -> OpenDbResult<(u64, u64)> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => {
                let prefix = raft.published_prefix();
                Ok((prefix.wal_generation, prefix.wal_len))
            }
            RootRangeProposalPath::Local(_) => Ok((1, self.wal.byte_len().await?)),
        }
    }

    async fn load_semantic_snapshot_from_wal(
        &self,
    ) -> OpenDbResult<(Vec<CommitRecord>, SemanticAppendSnapshot)> {
        if let RootRangeProposalPath::OpenRaft(raft) = &self.proposal_path {
            return self.load_semantic_snapshot_from_raft_wal(raft).await;
        }
        let (records, wal_len) = self.wal.read_all_with_len().await?;
        for (index, record) in records.iter().enumerate() {
            self.validate_replayed_record(index, record)?;
        }
        self.validate_replay_sequence(&records)?;
        let projection = RowProjection::rebuild(&records).map_err(|error| {
            OpenDbError::Storage(format!(
                "root range WAL failed semantic replay validation: {error}"
            ))
        })?;
        let range_catalog = RangeCatalog::rebuild(&records).map_err(|error| {
            OpenDbError::Storage(format!(
                "root range WAL failed range catalog replay validation: {error}"
            ))
        })?;
        let archive_manifest = ArchiveManifest::rebuild(&records).map_err(|error| {
            OpenDbError::Storage(format!(
                "root range WAL failed archive manifest replay validation: {error}"
            ))
        })?;
        validate_record_routes(&records)?;
        let mut replay = SemanticReplay {
            count: records.len(),
            tail: records.last().map(|record| (record.tx_id, record.ts)),
            projection,
            range_catalog: Arc::new(range_catalog),
            archive_manifest: Arc::new(archive_manifest),
            last_split: None,
            last_merge: None,
        };
        for record in &records {
            replay.record_range_change(record);
        }
        Ok((
            records,
            SemanticAppendSnapshot {
                wal_len,
                // Standalone mode never rotates or installs (design
                // section 8.5), so its generation stays 1.
                wal_generation: 1,
                replay,
            },
        ))
    }

    /// Raft-mode WAL load (design section 7.3): start from the
    /// selected snapshot's replay (or empty when no snapshot is
    /// selected) and apply the post-snapshot suffix records through
    /// `apply_record_to_projection`, whose strictly-increasing tail
    /// check replaces the bootstrap-first check for suffixes. The
    /// returned records are exactly the active file's records within
    /// the published boundary — the suffix after `wal_base` once
    /// rotation has run, the full history before it.
    async fn load_semantic_snapshot_from_raft_wal(
        &self,
        raft: &RootRangeRaftHarness,
    ) -> OpenDbResult<(Vec<CommitRecord>, SemanticAppendSnapshot)> {
        let (prefix, records, base) = loop {
            let prefix = raft.published_prefix();
            #[cfg(test)]
            tests::after_sample().await;
            let records = self.wal.read_strict_prefix(prefix.wal_len).await;
            // Sample the selection under the store lock even on a short
            // read. W4 may have renamed the WAL but not yet published its
            // generation. Discard both results if the file changed.
            let base = raft.selected_snapshot_base_replay().await;
            let current = raft.published_prefix();
            if current.wal_generation != prefix.wal_generation
                || current.base_records != prefix.base_records
                || current.base_log_id != prefix.base_log_id
            {
                continue;
            }
            let base = base?;
            // B5 can also advance the selection beyond this read while
            // rotation is deferred. Ordinary appends leave the prefix valid.
            if current.records > prefix.records
                && base
                    .as_ref()
                    .is_some_and(|b| b.snapshot_count > prefix.records)
            {
                continue;
            }
            break (prefix, records?, base);
        };
        for (index, record) in records.iter().enumerate() {
            self.validate_replayed_record(index, record)?;
        }
        let Some(base) = base else {
            // No snapshot selected: the WAL is still the full history
            // (nothing can have been purged or rotated), so the
            // genesis rebuild with its bootstrap check applies.
            self.validate_replay_sequence(&records)?;
            let projection = RowProjection::rebuild(&records).map_err(|error| {
                OpenDbError::Storage(format!(
                    "root range WAL failed semantic replay validation: {error}"
                ))
            })?;
            let range_catalog = RangeCatalog::rebuild(&records).map_err(|error| {
                OpenDbError::Storage(format!(
                    "root range WAL failed range catalog replay validation: {error}"
                ))
            })?;
            let archive_manifest = ArchiveManifest::rebuild(&records).map_err(|error| {
                OpenDbError::Storage(format!(
                    "root range WAL failed archive manifest replay validation: {error}"
                ))
            })?;
            validate_record_routes(&records)?;
            let mut replay = SemanticReplay {
                count: records.len(),
                tail: records.last().map(|record| (record.tx_id, record.ts)),
                projection,
                range_catalog: Arc::new(range_catalog),
                archive_manifest: Arc::new(archive_manifest),
                last_split: None,
                last_merge: None,
            };
            for record in &records {
                replay.record_range_change(record);
            }
            if replay.count as u64 != prefix.records {
                return Err(OpenDbError::Storage(format!(
                    "root range WAL holds {} records but the published prefix is {}",
                    replay.count, prefix.records
                )));
            }
            return Ok((
                records,
                SemanticAppendSnapshot {
                    wal_len: prefix.wal_len,
                    wal_generation: prefix.wal_generation,
                    replay,
                },
            ));
        };
        // Records in the active file up to and including `L_s`: the
        // file starts at `wal_base`, so the snapshot boundary sits
        // `A_s - wal_base_count` records into it.
        let in_file_to_snapshot = base
            .snapshot_count
            .checked_sub(base.wal_base_count)
            .ok_or_else(|| {
                OpenDbError::Storage("selected snapshot count precedes wal_base count".to_owned())
            })? as usize;
        if prefix.base_records != base.wal_base_count || prefix.base_log_id != base.wal_base_log_id
        {
            return Err(OpenDbError::Storage(format!(
                "published wal_base ({:?}, {}) differs from the store wal_base ({:?}, {})",
                prefix.base_log_id, prefix.base_records, base.wal_base_log_id, base.wal_base_count
            )));
        }
        if records.len() < in_file_to_snapshot
            || base.wal_base_count + records.len() as u64 != prefix.records
        {
            return Err(OpenDbError::Storage(format!(
                "root range WAL holds {} records from wal_base {} but the published prefix is {} records with snapshot at {}",
                records.len(),
                base.wal_base_count,
                prefix.records,
                base.snapshot_count
            )));
        }
        let mut replay = base.replay;
        for record in &records[in_file_to_snapshot..] {
            self.apply_record_to_projection(&mut replay, record)
                .map_err(|error| {
                    OpenDbError::Storage(format!(
                        "root range WAL suffix failed semantic replay validation: {error}"
                    ))
                })?;
        }
        if replay.count as u64 != prefix.records {
            return Err(OpenDbError::Storage(format!(
                "snapshot plus WAL suffix holds {} records but the published prefix is {}",
                replay.count, prefix.records
            )));
        }
        Ok((
            records,
            SemanticAppendSnapshot {
                wal_len: prefix.wal_len,
                wal_generation: prefix.wal_generation,
                replay,
            },
        ))
    }

    pub async fn wal_byte_len(&self) -> OpenDbResult<u64> {
        match &self.proposal_path {
            RootRangeProposalPath::OpenRaft(raft) => Ok(raft.published_prefix().wal_len),
            RootRangeProposalPath::Local(_) => self.wal.byte_len().await,
        }
    }

    pub fn wal_is_healthy(&self) -> bool {
        self.wal.failure().is_none()
    }

    pub(crate) fn check_wal_health(&self) -> OpenDbResult<()> {
        self.wal.failure().cloned().map_or(Ok(()), Err)
    }

    #[cfg(test)]
    fn reset_semantic_validation_rebuild_count(&self) {
        self.semantic_validation_rebuild_count
            .store(0, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn semantic_validation_rebuild_count(&self) -> usize {
        self.semantic_validation_rebuild_count
            .load(Ordering::SeqCst)
    }

    pub(crate) fn validate_apply_record(&self, record: &CommitRecord) -> OpenDbResult<()> {
        if record.version != CommitRecord::VERSION {
            return Err(OpenDbError::InvalidInput(format!(
                "root range requires commit record version {}, got {}",
                CommitRecord::VERSION,
                record.version
            )));
        }
        Ok(())
    }

    pub(crate) async fn semantic_snapshot_for_append(
        &self,
    ) -> OpenDbResult<SemanticAppendSnapshot> {
        Ok((*self.pin_semantic_snapshot().await?).clone())
    }

    pub async fn pin_semantic_snapshot(&self) -> OpenDbResult<Arc<SemanticAppendSnapshot>> {
        self.check_wal_health()?;
        if let RootRangeProposalPath::OpenRaft(raft) = &self.proposal_path {
            return raft.applied_semantic_snapshot().await;
        }
        let wal_len = self.wal_byte_len().await?;
        {
            let cache = self.semantic_append_cache.lock().await;
            if let Some(snapshot) = &cache.snapshot
                && snapshot.wal_watermark() == (1, wal_len)
            {
                return Ok(snapshot.clone());
            }
        }

        let (_, snapshot) = self.load_semantic_snapshot_from_wal().await?;
        let snapshot = Arc::new(snapshot);
        #[cfg(test)]
        self.semantic_validation_rebuild_count
            .fetch_add(1, Ordering::SeqCst);
        let mut cache = self.semantic_append_cache.lock().await;
        if cache
            .snapshot
            .as_ref()
            .is_none_or(|current| current.wal_watermark() <= snapshot.wal_watermark())
        {
            cache.snapshot = Some(Arc::clone(&snapshot));
        }
        Ok(snapshot)
    }

    pub(crate) async fn commit_semantic_append_snapshot(
        &self,
        mut snapshot: SemanticAppendSnapshot,
        wal_len: u64,
    ) {
        snapshot.wal_len = wal_len;
        let mut cache = self.semantic_append_cache.lock().await;
        cache.snapshot = Some(Arc::new(snapshot));
    }

    pub(crate) async fn install_recovered_projection(
        &self,
        replay: SemanticReplay,
        wal_generation: u64,
        wal_len: u64,
    ) {
        self.commit_semantic_append_snapshot(
            SemanticAppendSnapshot {
                wal_len,
                wal_generation,
                replay,
            },
            wal_len,
        )
        .await;
    }

    /// The cached applied projection for exactly this watermark pair
    /// (design sections 7.3, 8.5): the pair, never the bare length,
    /// is the cache key, so a regrown file at an old length under a
    /// new generation can never alias a stale view. The invalid pair
    /// `(0, 0)` yields the empty default snapshot.
    pub(crate) async fn cached_applied_projection(
        &self,
        wal_watermark: (u64, u64),
    ) -> OpenDbResult<Arc<SemanticAppendSnapshot>> {
        let cache = self.semantic_append_cache.lock().await;
        match &cache.snapshot {
            Some(snapshot) if snapshot.wal_watermark() == wal_watermark => Ok(Arc::clone(snapshot)),
            // No view cached yet and nothing applied: the empty
            // prefix at the requested generation (a real published
            // `(generation, 0)` boundary of a fresh store).
            None if wal_watermark.1 == 0 => {
                Ok(Arc::new(SemanticAppendSnapshot::empty(wal_watermark.0)))
            }
            _ => Err(OpenDbError::Storage(
                "published WAL boundary differs from semantic projection".into(),
            )),
        }
    }

    /// Validate against the projected prefix without retaining or replaying
    /// historical records. A rejected group leaves the prefix untouched.
    pub(crate) fn validate_records_against_projection(
        &self,
        prefix: &SemanticReplay,
        group: &[CommitRecord],
    ) -> OpenDbResult<SemanticReplay> {
        let mut replay = prefix.clone();
        for record in group {
            self.validate_apply_record(record)?;
            self.apply_record_to_projection(&mut replay, record)?;
        }
        Ok(replay)
    }

    /// Validate and apply one record against an already-fetched semantic
    /// snapshot, mutating it in place. Factored out so the batch path
    /// (`apply_committed_batch`) can thread one snapshot
    /// through N records without re-fetching the cache per record.
    pub(crate) fn apply_record_to_semantic_snapshot(
        &self,
        snapshot: &mut SemanticAppendSnapshot,
        record: &CommitRecord,
    ) -> OpenDbResult<()> {
        self.apply_record_to_projection(&mut snapshot.replay, record)
    }

    pub(crate) fn apply_record_to_projection(
        &self,
        replay: &mut SemanticReplay,
        record: &CommitRecord,
    ) -> OpenDbResult<()> {
        validate_metadata_record_range(record).map_err(sequence_validation_error_for_append)?;
        if replay.count == 0 && !record.is_root_bootstrap() {
            return Err(OpenDbError::InvalidInput(
                "root descriptor bootstrap must be committed before user records".to_string(),
            ));
        }
        self.validate_next_replay_record(replay, record)
            .map_err(sequence_validation_error_for_append)?;
        replay.projection.apply(record)?;
        if record.mutations.iter().any(|mutation| {
            matches!(
                mutation,
                Mutation::PutRangeDescriptor { .. }
                    | Mutation::SplitRange { .. }
                    | Mutation::MergeRanges { .. }
            )
        }) {
            Arc::make_mut(&mut replay.range_catalog).apply(record)?;
        }
        if record.mutations.iter().any(|mutation| {
            matches!(
                mutation,
                Mutation::PutArchiveObjectPointer { .. }
                    | Mutation::PutRecoveryArtifactPointer { .. }
            )
        }) {
            Arc::make_mut(&mut replay.archive_manifest).apply(record)?;
        }
        validate_record_route_with_catalog(&replay.range_catalog, record)
            .map_err(sequence_validation_error_for_append)?;
        replay.count += 1;
        replay.tail = Some((record.tx_id, record.ts));
        replay.record_range_change(record);
        Ok(())
    }

    fn validate_replayed_record(&self, index: usize, record: &CommitRecord) -> OpenDbResult<()> {
        if record.version != CommitRecord::VERSION {
            return Err(OpenDbError::Storage(format!(
                "root range WAL record {index} has commit version {}, expected {}",
                record.version,
                CommitRecord::VERSION
            )));
        }
        Ok(())
    }

    fn expected_bootstrap_record(&self) -> CommitRecord {
        CommitRecord::root_bootstrap(self.bootstrap_replica_node_ids.clone())
    }

    fn validate_bootstrap_records(&self, records: &[CommitRecord]) -> OpenDbResult<()> {
        match records.first() {
            Some(first) if first == &self.expected_bootstrap_record() => {
                self.validate_replay_sequence(records)
            }
            Some(first) if first.is_root_bootstrap() => Err(OpenDbError::Storage(format!(
                "root descriptor bootstrap does not match expected replicas {:?}: got {:?}",
                self.bootstrap_replica_node_ids, first
            ))),
            Some(_) => Err(OpenDbError::Storage(
                "root descriptor bootstrap is missing from the first WAL record".to_string(),
            )),
            None => Ok(()),
        }
    }

    fn validate_replay_sequence(&self, records: &[CommitRecord]) -> OpenDbResult<()> {
        let Some(first) = records.first() else {
            return Ok(());
        };
        let expected = self.expected_bootstrap_record();
        if first != &expected {
            if first.is_root_bootstrap() {
                return Err(OpenDbError::Storage(format!(
                    "root descriptor bootstrap does not match expected replicas {:?}: got {:?}",
                    self.bootstrap_replica_node_ids, first
                )));
            }
            return Err(OpenDbError::Storage(
                "root descriptor bootstrap is missing from the first WAL record".to_string(),
            ));
        }

        let mut previous_tx_id = first.tx_id;
        let mut previous_ts = first.ts;
        for (index, record) in records.iter().enumerate().skip(1) {
            if record.is_root_bootstrap() || record.tx_id == opendb_common::TransactionId(0) {
                return Err(OpenDbError::Storage(format!(
                    "root range record {index} repeats root descriptor bootstrap tx_id"
                )));
            }
            if record.ts == opendb_common::LogicalTimestamp(0) {
                return Err(OpenDbError::Storage(format!(
                    "root range record {index} repeats root descriptor bootstrap timestamp"
                )));
            }
            if record.mutations.is_empty() {
                return Err(OpenDbError::Storage(format!(
                    "root range record {index} must contain at least one mutation"
                )));
            }
            if record.actor.trim().is_empty() || record.actor != record.actor.trim() {
                return Err(OpenDbError::Storage(format!(
                    "root range record {index} actor must not be empty or padded"
                )));
            }
            if record.tx_id <= previous_tx_id {
                return Err(OpenDbError::Storage(format!(
                    "root range record {index} must have strictly increasing tx_id"
                )));
            }
            if record.ts <= previous_ts {
                return Err(OpenDbError::Storage(format!(
                    "root range record {index} must have strictly increasing ts"
                )));
            }
            previous_tx_id = record.tx_id;
            previous_ts = record.ts;
        }

        Ok(())
    }

    fn validate_next_replay_record(
        &self,
        replay: &SemanticReplay,
        record: &CommitRecord,
    ) -> OpenDbResult<()> {
        let index = replay.count;
        if index == 0 {
            return self.validate_replay_sequence(std::slice::from_ref(record));
        }

        if record.is_root_bootstrap() || record.tx_id == opendb_common::TransactionId(0) {
            return Err(OpenDbError::Storage(format!(
                "root range record {index} repeats root descriptor bootstrap tx_id"
            )));
        }
        if record.ts == opendb_common::LogicalTimestamp(0) {
            return Err(OpenDbError::Storage(format!(
                "root range record {index} repeats root descriptor bootstrap timestamp"
            )));
        }
        if record.mutations.is_empty() {
            return Err(OpenDbError::Storage(format!(
                "root range record {index} must contain at least one mutation"
            )));
        }
        if record.actor.trim().is_empty() || record.actor != record.actor.trim() {
            return Err(OpenDbError::Storage(format!(
                "root range record {index} actor must not be empty or padded"
            )));
        }

        let (previous_tx_id, previous_ts) = replay
            .tail
            .expect("non-empty records have a previous record");
        if record.tx_id <= previous_tx_id {
            return Err(OpenDbError::Storage(format!(
                "root range record {index} must have strictly increasing tx_id"
            )));
        }
        if record.ts <= previous_ts {
            return Err(OpenDbError::Storage(format!(
                "root range record {index} must have strictly increasing ts"
            )));
        }

        Ok(())
    }
}

// Snapshot-parts accessors below are used by the 09a codec, which is
// itself unreachable until lot 09b; keep them from tripping dead-code.
#[allow(dead_code)]
impl SemanticReplay {
    /// Assemble a replay from decoded snapshot parts (ODB-RAFT-09a,
    /// exception BR09a-EX1): the snapshot decoder produces exactly these
    /// fields and nothing publishes until validation has passed.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_snapshot_parts(
        projection: RowProjection,
        range_catalog: Arc<RangeCatalog>,
        archive_manifest: Arc<ArchiveManifest>,
        count: usize,
        tail: Option<(TransactionId, LogicalTimestamp)>,
        last_split: Option<u64>,
        last_merge: Option<u64>,
    ) -> Self {
        Self {
            projection,
            range_catalog,
            archive_manifest,
            count,
            tail,
            last_split,
            last_merge,
        }
    }

    /// Decoded-state read accessors for the snapshot codec (BR09a-EX1).
    pub(crate) fn projection(&self) -> &RowProjection {
        &self.projection
    }

    pub(crate) fn range_catalog_arc(&self) -> &Arc<RangeCatalog> {
        &self.range_catalog
    }

    pub(crate) fn archive_manifest_arc(&self) -> &Arc<ArchiveManifest> {
        &self.archive_manifest
    }

    pub(crate) fn tail(&self) -> Option<(TransactionId, LogicalTimestamp)> {
        self.tail
    }

    pub(crate) fn last_split(&self) -> Option<u64> {
        self.last_split
    }

    pub(crate) fn last_merge(&self) -> Option<u64> {
        self.last_merge
    }

    fn record_range_change(&mut self, record: &CommitRecord) {
        for mutation in &record.mutations {
            match mutation {
                Mutation::SplitRange { .. } => self.last_split = Some(record.tx_id.0),
                Mutation::MergeRanges { .. } => self.last_merge = Some(record.tx_id.0),
                _ => {}
            }
        }
    }
}

/// Default configured write deadline `D` (design §3.8).
pub const DEFAULT_WRITE_DEADLINE_MS: u64 = 10_000;
/// Maximum FIFO waiters on the proposal lane beyond the active
/// reservation (design §3.8); excess definite-rejects Busy (57P03).
pub const MAX_PROPOSAL_WAITERS: usize = 16;
/// Hard post-expiry observer grace ceiling (amendment §3.8 verdict):
/// after reservation expiry, wait at most this long for a definitive
/// stream result before dropping the stream and exiting the task while
/// keeping the lane degraded.
pub const MAX_POST_EXPIRY_OBSERVER_GRACE: std::time::Duration = std::time::Duration::from_secs(2);
/// Alert/escalation bounds for a degraded proposal lane that has not
/// reopened (amendment §3.8 verdict). Exceeding the timeout logs an
/// escalation for supervised §3.4 restart only; no automatic stepdown
/// is performed.
pub const MIN_DEGRADED_RECOVERY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
pub const DEFAULT_DEGRADED_RECOVERY_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(20);
pub const MAX_DEGRADED_RECOVERY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Captured fence context for a degraded proposal lane epoch (amendment §3.8).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct DegradedContext {
    pub epoch: u64,
    pub fence_leader: RootRangeCommittedLeaderId,
    pub base_index: u64,
    pub tx_id_range: Option<(u64, u64)>,
    pub degraded_at: Instant,
}

#[derive(Debug, Default)]
struct DegradedLaneState {
    next_epoch: u64,
    degraded: Option<DegradedContext>,
    retired_epoch: u64,
    escalated_epoch: Option<u64>,
}

fn format_full_log_id(id: Option<RootRangeLogId>) -> String {
    match id {
        Some(id) => format!(
            "{}:{}:{}",
            id.leader_id.term, id.leader_id.node_id, id.index
        ),
        None => "none".to_owned(),
    }
}

fn format_tx_id_range(range: Option<(u64, u64)>) -> String {
    match range {
        Some((first, last)) => format!("{first}..={last}"),
        None => "none".to_owned(),
    }
}

#[derive(Debug)]
pub(crate) struct ProposalLane {
    active: Arc<Mutex<()>>,
    waiters: AtomicUsize,
    state: std::sync::Mutex<DegradedLaneState>,
    observer_grace_ms: AtomicU64,
    degraded_recovery_timeout_ms: AtomicU64,
    active_observers: AtomicUsize,
    degraded_transitions: AtomicU64,
    reopened_transitions: AtomicU64,
    grace_expiries: AtomicU64,
    escalation_alerts: AtomicU64,
}

impl ProposalLane {
    pub(crate) fn new() -> Self {
        Self {
            active: Arc::new(Mutex::new(())),
            waiters: AtomicUsize::new(0),
            state: std::sync::Mutex::new(DegradedLaneState::default()),
            observer_grace_ms: AtomicU64::new(MAX_POST_EXPIRY_OBSERVER_GRACE.as_millis() as u64),
            degraded_recovery_timeout_ms: AtomicU64::new(
                DEFAULT_DEGRADED_RECOVERY_TIMEOUT.as_millis() as u64,
            ),
            active_observers: AtomicUsize::new(0),
            degraded_transitions: AtomicU64::new(0),
            reopened_transitions: AtomicU64::new(0),
            grace_expiries: AtomicU64::new(0),
            escalation_alerts: AtomicU64::new(0),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, DegradedLaneState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn allocate_epoch(&self) -> u64 {
        let mut state = self.lock_state();
        state.next_epoch = state.next_epoch.checked_add(1).expect("lane epoch overflow");
        state.next_epoch
    }

    pub(crate) fn is_degraded(&self) -> bool {
        self.lock_state().degraded.is_some()
    }

    pub(crate) fn degraded_context(&self) -> Option<DegradedContext> {
        self.lock_state().degraded
    }

    pub(crate) fn post_expiry_observer_grace(&self) -> std::time::Duration {
        let ms = self.observer_grace_ms.load(Ordering::SeqCst);
        std::time::Duration::from_millis(ms).min(MAX_POST_EXPIRY_OBSERVER_GRACE)
    }

    pub(crate) fn degraded_recovery_timeout(&self) -> std::time::Duration {
        let ms = self.degraded_recovery_timeout_ms.load(Ordering::SeqCst);
        std::time::Duration::from_millis(ms)
            .clamp(MIN_DEGRADED_RECOVERY_TIMEOUT, MAX_DEGRADED_RECOVERY_TIMEOUT)
    }

    /// Marks the lane degraded for `ctx` only if its epoch is still active
    /// (not already retired and not superseded by a newer allocated epoch).
    /// Returns `true` if `ctx.epoch` owns the degraded state on return.
    pub(crate) fn mark_degraded(&self, ctx: DegradedContext, reason: &'static str) -> bool {
        let newly_degraded = {
            let mut state = self.lock_state();
            if ctx.epoch == 0
                || ctx.epoch <= state.retired_epoch
                || ctx.epoch < state.next_epoch
            {
                return false;
            }
            if let Some(current) = state.degraded {
                return current.epoch == ctx.epoch;
            }
            state.degraded = Some(ctx);
            state.escalated_epoch = None;
            true
        };
        if newly_degraded {
            self.degraded_transitions.fetch_add(1, Ordering::SeqCst);
            tracing::warn!(
                epoch = ctx.epoch,
                t_enq = ctx.fence_leader.term,
                fence_leader_node = ctx.fence_leader.node_id,
                i_base = ctx.base_index,
                tx_id_range = %format_tx_id_range(ctx.tx_id_range),
                reason,
                "proposal lane degraded"
            );
        }
        true
    }

    /// Clears the degraded state iff `epoch` matches the currently active
    /// degraded epoch. Emits a transition log with `(epoch, T_enq, I_base,
    /// applied_full_id, disposition)` when transitioning degraded -> reopened.
    pub(crate) fn clear_if_epoch(
        &self,
        epoch: u64,
        applied_full_id: Option<RootRangeLogId>,
        disposition: &str,
        branch: &str,
    ) -> bool {
        let cleared = {
            let mut state = self.lock_state();
            let Some(current) = state.degraded else {
                return false;
            };
            if current.epoch != epoch {
                return false;
            }
            state.degraded = None;
            state.retired_epoch = state.retired_epoch.max(epoch);
            if state.escalated_epoch == Some(epoch) {
                state.escalated_epoch = None;
            }
            current
        };
        self.reopened_transitions.fetch_add(1, Ordering::SeqCst);
        tracing::info!(
            epoch = cleared.epoch,
            t_enq = cleared.fence_leader.term,
            i_base = cleared.base_index,
            applied_full_id = %format_full_log_id(applied_full_id),
            disposition,
            branch,
            tx_id_range = %format_tx_id_range(cleared.tx_id_range),
            degraded_ms = cleared.degraded_at.elapsed().as_millis() as u64,
            "proposal lane reopened"
        );
        true
    }

    /// Retires an epoch that finished definitively without degrading, without
    /// modifying any active degraded context.
    pub(crate) fn retire_epoch_if_not_degraded(&self, epoch: u64) {
        let mut state = self.lock_state();
        if state.degraded.is_some_and(|d| d.epoch == epoch) {
            return;
        }
        if epoch > state.retired_epoch && epoch <= state.next_epoch {
            state.retired_epoch = epoch;
        }
    }

    pub(crate) fn record_grace_expiry(&self, ctx: DegradedContext, grace: std::time::Duration) {
        self.grace_expiries.fetch_add(1, Ordering::SeqCst);
        tracing::warn!(
            epoch = ctx.epoch,
            t_enq = ctx.fence_leader.term,
            i_base = ctx.base_index,
            tx_id_range = %format_tx_id_range(ctx.tx_id_range),
            grace_ms = grace.as_millis() as u64,
            "proposal lane observer grace expired; dropping stream while keeping lane degraded"
        );
    }

    /// Logs an escalation alert once per degraded epoch after
    /// `degraded_recovery_timeout` elapses. No stepdown is performed.
    pub(crate) fn record_escalation_if_needed(&self, epoch: u64) -> bool {
        let timeout = self.degraded_recovery_timeout();
        let ctx = {
            let mut state = self.lock_state();
            let Some(current) = state.degraded else {
                return false;
            };
            if current.epoch != epoch || state.escalated_epoch == Some(epoch) {
                return false;
            }
            if current.degraded_at.elapsed() < timeout {
                return false;
            }
            state.escalated_epoch = Some(epoch);
            current
        };
        self.escalation_alerts.fetch_add(1, Ordering::SeqCst);
        tracing::error!(
            epoch = ctx.epoch,
            t_enq = ctx.fence_leader.term,
            i_base = ctx.base_index,
            tx_id_range = %format_tx_id_range(ctx.tx_id_range),
            elapsed_ms = ctx.degraded_at.elapsed().as_millis() as u64,
            timeout_ms = timeout.as_millis() as u64,
            action = "escalate_supervised_restart_3_4",
            "proposal lane remained degraded past recovery timeout; supervised restart required"
        );
        true
    }

    pub(crate) fn register_observer(self: &Arc<Self>) -> ProposalObserverGuard {
        self.active_observers.fetch_add(1, Ordering::SeqCst);
        ProposalObserverGuard {
            lane: Arc::clone(self),
        }
    }

    #[cfg(test)]
    pub(crate) fn active_observer_count(&self) -> usize {
        self.active_observers.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn set_observer_grace_for_test(&self, grace: std::time::Duration) {
        self.observer_grace_ms.store(
            grace.min(MAX_POST_EXPIRY_OBSERVER_GRACE).as_millis() as u64,
            Ordering::SeqCst,
        );
    }

    #[cfg(test)]
    pub(crate) fn reopened_transition_count(&self) -> u64 {
        self.reopened_transitions.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn grace_expiry_count(&self) -> u64 {
        self.grace_expiries.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn degraded_transition_count(&self) -> u64 {
        self.degraded_transitions.load(Ordering::SeqCst)
    }
}

pub(crate) struct ProposalObserverGuard {
    lane: Arc<ProposalLane>,
}

impl Drop for ProposalObserverGuard {
    fn drop(&mut self) {
        self.lane.active_observers.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Outcome of `Proposal::commit` (design §3.2): `Applied` carries the
/// stamped ID range; `Rejected` is a committed no-op.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaderCommitOutcome {
    pub log_id: Option<RootRangeLogId>,
    pub applied: bool,
    pub rejected_reason: Option<String>,
    pub first_tx_id: Option<u64>,
    pub last_tx_id: Option<u64>,
    pub record_count: u64,
    pub wal_len: u64,
}

impl LeaderCommitOutcome {
    pub fn into_applied(self) -> OpenDbResult<Self> {
        if self.applied {
            Ok(self)
        } else {
            Err(OpenDbError::Storage(
                self.rejected_reason
                    .unwrap_or_else(|| "committed no-op".to_owned()),
            ))
        }
    }
}

struct ProposalWaiter<'a>(&'a AtomicUsize);

impl Drop for ProposalWaiter<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct RootRangeForwardAuthGate {
    raft: Arc<RootRangeRaftHarness>,
}

impl crate::forward::ForwardAuthGate for RootRangeForwardAuthGate {
    fn peer_fleet_enforced(&self) -> bool {
        self.raft.peer_fleet_enforced()
    }

    fn is_leader(&self) -> bool {
        self.raft.is_current_leader_sync()
    }

    fn is_effective_member(&self, node_id: u64) -> bool {
        self.raft.is_effective_member(node_id)
    }
}

/// A reserved leader proposal (design §3.1): the lane reservation plus
/// the immutable applied snapshot pinned at base `B` (full last log ID),
/// its record count and WAL boundary. Execution happens on a private
/// checkpoint built from that projection; `commit` stamps IDs from
/// the pinned tail and submits under the Rule P fence.
#[derive(Debug)]
pub struct Proposal {
    root_range: Arc<RootRange>,
    _guard: tokio::sync::OwnedMutexGuard<()>,
    snapshot: Arc<SemanticAppendSnapshot>,
    snapshot_wal_len: u64,
    submission_deadline: Instant,
    expected_leader: Option<RootRangeCommittedLeaderId>,
    expected_last_log_id: Option<RootRangeLogId>,
    submission_guard: Option<ForwardSubmissionGuard>,
}

/// Stamp a prepared group with IDs from the pinned tail (design §3.3):
/// `tx_id = tail.tx_id + 1 + i`, `ts = max(tail.ts, tail.tx_id) + 1 + i`,
/// with both upper endpoints checked before any record is stamped.
/// Overflow discards the group with a fenced 22003.
fn stamp_group_ids(
    tail: (u64, u64),
    records: Vec<CommitRecord>,
) -> OpenDbResult<Vec<CommitRecord>> {
    let (tail_tx, tail_ts) = tail;
    let count = u64::try_from(records.len()).map_err(|_| {
        OpenDbError::NumericValueOutOfRange("tx_id allocation overflow: group too large".to_owned())
    })?;
    tail_tx.checked_add(count).ok_or_else(|| {
        OpenDbError::NumericValueOutOfRange(format!(
            "tx_id allocation overflow at tail {tail_tx} + {count}"
        ))
    })?;
    let base_ts = tail_ts.max(tail_tx);
    base_ts.checked_add(count).ok_or_else(|| {
        OpenDbError::NumericValueOutOfRange(format!(
            "timestamp allocation overflow at tail {base_ts} + {count}"
        ))
    })?;
    let mut stamped = Vec::with_capacity(records.len());
    for (offset, record) in records.into_iter().enumerate() {
        let offset = offset as u64;
        let tx_id = tail_tx.checked_add(1 + offset).ok_or_else(|| {
            OpenDbError::NumericValueOutOfRange(format!(
                "tx_id allocation overflow at tail {tail_tx} + 1 + {offset}"
            ))
        })?;
        let ts = base_ts.checked_add(1 + offset).ok_or_else(|| {
            OpenDbError::NumericValueOutOfRange(format!(
                "timestamp allocation overflow at tail {base_ts} + 1 + {offset}"
            ))
        })?;
        stamped.push(CommitRecord {
            tx_id: opendb_common::TransactionId(tx_id),
            ts: opendb_common::LogicalTimestamp(ts),
            ..record
        });
    }
    Ok(stamped)
}

impl RootRange {
    /// Configured write deadline `D` for proposal timeouts.
    pub fn write_deadline(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.write_deadline_ms.load(Ordering::SeqCst))
    }

    pub fn set_write_deadline(&self, deadline: std::time::Duration) {
        self.write_deadline_ms
            .store(deadline.as_millis() as u64, Ordering::SeqCst);
    }

    /// Known leader for a static local follower, if any (design §3.6
    /// session forwarding from a statically configured follower).
    pub fn follower_leader_hint(&self) -> Option<(u64, Option<String>)> {
        match &self.proposal_path {
            RootRangeProposalPath::Local(RootRangeAuthority::Follower {
                leader_id: Some(id),
                leader_addr,
            }) => Some((*id, leader_addr.clone())),
            _ => None,
        }
    }

    /// Whether the proposal lane is degraded by an unresolved enqueued
    /// proposal (design §3.8); new reservations definite-reject Busy.
    pub fn proposal_lane_degraded(&self) -> bool {
        self.proposal_lane.is_degraded()
    }

    #[cfg(test)]
    pub(crate) fn proposal_lane_for_test(&self) -> Arc<ProposalLane> {
        Arc::clone(&self.proposal_lane)
    }

    /// Stateless barrier re-evaluation (amendment §3.8 verdict §1 & §4).
    /// Never acquires `lane.active`; clears `degraded` only by matching epoch
    /// once local `last_applied` satisfies both the term/index/leader predicate
    /// and full-ID verification against the retained/purged store.
    async fn is_degraded_after_reconcile(&self) -> bool {
        let Some(ctx) = self.proposal_lane.degraded_context() else {
            return false;
        };
        if let RootRangeProposalPath::OpenRaft(raft) = &self.proposal_path {
            let published = raft.published_prefix();
            if evaluate_barrier_term(ctx.fence_leader, ctx.base_index, published.last_applied)
                != BarrierTermDecision::Wait
                && let Some((applied, disposition, decision)) =
                    raft.verify_barrier_and_attribute(&ctx).await
            {
                self.proposal_lane.clear_if_epoch(
                    ctx.epoch,
                    Some(applied),
                    disposition,
                    decision.as_str(),
                );
                return self.proposal_lane.is_degraded();
            }
        }
        self.proposal_lane.record_escalation_if_needed(ctx.epoch);
        self.proposal_lane.is_degraded()
    }

    /// Reserve the submission lane and pin the leader snapshot at base
    /// `B` (design §3.1 steps 1–2). The reservation expires at `budget`
    /// (the preparation deadline `S`); excess waiters reject Busy.
    pub async fn begin_proposal(&self, budget: std::time::Duration) -> OpenDbResult<Proposal> {
        self.begin_proposal_until(Instant::now() + budget).await
    }

    pub async fn begin_proposal_until(&self, deadline: Instant) -> OpenDbResult<Proposal> {
        self.local_bootstrap_authority()?;
        let lane = &self.proposal_lane;
        if self.is_degraded_after_reconcile().await {
            return Err(OpenDbError::Busy("proposal lane degraded".to_owned()));
        }
        let prior_waiters = lane.waiters.fetch_add(1, Ordering::SeqCst);
        let waiting = ProposalWaiter(&lane.waiters);
        if prior_waiters >= MAX_PROPOSAL_WAITERS {
            return Err(OpenDbError::Busy("proposal lane waiter limit".to_owned()));
        }
        let prepare = async {
            let guard = Arc::clone(&lane.active).lock_owned().await;
            drop(waiting);
            if self.is_degraded_after_reconcile().await {
                return Err(OpenDbError::Busy("proposal lane degraded".to_owned()));
            }
            let (snapshot, expected_leader, expected_last_log_id) = match &self.proposal_path {
                RootRangeProposalPath::Local(_) => {
                    (self.pin_semantic_snapshot().await?, None, None)
                }
                RootRangeProposalPath::OpenRaft(raft) => loop {
                    let changed = raft.wait_for_store_change();
                    tokio::pin!(changed);
                    // Watch registration precedes the sample to avoid losing apply or leadership changes.
                    let already_changed = futures::poll!(&mut changed).is_ready();
                    let leader = raft.as_leader_id()?;
                    let (last_log_id, prefix) = raft.sample_store_fence().await;
                    if let Some(base) = last_log_id
                        && Some(base) == prefix.last_applied
                        && base.leader_id == leader
                        && raft.as_leader_id()? == leader
                    {
                        #[cfg(test)]
                        tests::after_sample().await;
                        let snapshot = self.pin_semantic_snapshot().await?;
                        if snapshot.wal_watermark() != (prefix.wal_generation, prefix.wal_len) {
                            // A rotation (plus appends) landed between
                            // the sample and the pin: loop instead of
                            // erroring (design section 8.5). The hard
                            // record-count error below fires only for
                            // equal pairs, which is real corruption.
                            continue;
                        }
                        if snapshot.replay.count as u64 != prefix.records {
                            return Err(OpenDbError::Storage(
                                "published WAL record count differs from prefix".to_owned(),
                            ));
                        }
                        break (snapshot, Some(leader), Some(base));
                    }
                    if !already_changed {
                        changed.await;
                    }
                },
            };
            Ok(Proposal {
                root_range: Arc::new(self.clone()),
                _guard: guard,
                snapshot_wal_len: snapshot.wal_len,
                snapshot,
                submission_deadline: deadline,
                expected_leader,
                expected_last_log_id,
                submission_guard: None,
            })
        };
        tokio::time::timeout_at(deadline, prepare)
            .await
            .map_err(|_| OpenDbError::Busy("proposal preparation expired".to_owned()))?
    }
}

impl Proposal {
    /// The pinned applied prefix (immutable snapshot at base `A`).
    pub fn range_catalog(&self) -> &RangeCatalog {
        self.snapshot.range_catalog()
    }

    pub fn shared_snapshot(&self) -> Arc<SemanticAppendSnapshot> {
        Arc::clone(&self.snapshot)
    }

    pub fn base_records(&self) -> u64 {
        self.snapshot.replay.count as u64
    }

    /// Attaches a clock/suspend/fleet guard checked on every poll through
    /// the final enqueue handoff poll (ODB-RAFT-11i, spec §11.2 / §14).
    pub fn with_submission_guard(mut self, guard: ForwardSubmissionGuard) -> Self {
        self.submission_guard = Some(guard);
        self
    }

    pub fn snapshot_wal_len(&self) -> u64 {
        self.snapshot_wal_len
    }

    /// Rule N fence (design §3.2): confirm the pinned snapshot with a
    /// fresh same-leader ReadIndex barrier. Local paths are authoritative.
    pub async fn confirm_read_index(&self, timeout: std::time::Duration) -> OpenDbResult<()> {
        match &self.root_range.proposal_path {
            RootRangeProposalPath::Local(_) => Ok(()),
            RootRangeProposalPath::OpenRaft(raft) => {
                let leader = self.expected_leader.ok_or_else(|| {
                    OpenDbError::Storage("proposal missing leader fence".to_owned())
                })?;
                let deadline = self.submission_deadline.min(Instant::now() + timeout);
                raft.confirm_read_index(&leader, self.expected_last_log_id.as_ref(), deadline)
                    .await
            }
        }
    }

    pub async fn commit(self, records: Vec<CommitRecord>) -> OpenDbResult<LeaderCommitOutcome> {
        let timeout = self.root_range.write_deadline();
        self.commit_until(records, Instant::now() + timeout).await
    }

    pub async fn commit_until(
        self,
        records: Vec<CommitRecord>,
        outcome_deadline: Instant,
    ) -> OpenDbResult<LeaderCommitOutcome> {
        if records.is_empty() {
            self.confirm_read_index(self.root_range.write_deadline())
                .await?;
            return Ok(LeaderCommitOutcome {
                log_id: None,
                applied: false,
                rejected_reason: None,
                first_tx_id: None,
                last_tx_id: None,
                record_count: 0,
                wal_len: self.snapshot_wal_len,
            });
        }
        let stamped =
            match stamp_group_ids(self.snapshot.last_applied_ids().unwrap_or((0, 0)), records) {
                Ok(stamped) => stamped,
                Err(error) => {
                    self.confirm_read_index(self.root_range.write_deadline())
                        .await?;
                    return Err(error);
                }
            };
        self.submit_fenced_until(stamped, outcome_deadline).await
    }

    async fn submit_fenced(
        self,
        records: Vec<CommitRecord>,
        timeout: std::time::Duration,
    ) -> OpenDbResult<LeaderCommitOutcome> {
        self.submit_fenced_until(records, Instant::now() + timeout)
            .await
    }

    async fn submit_fenced_until(
        self,
        records: Vec<CommitRecord>,
        outcome_deadline: Instant,
    ) -> OpenDbResult<LeaderCommitOutcome> {
        let mut outcome = LeaderCommitOutcome {
            log_id: None,
            applied: true,
            rejected_reason: None,
            first_tx_id: records.first().map(|record| record.tx_id.0),
            last_tx_id: records.last().map(|record| record.tx_id.0),
            record_count: records.len() as u64,
            wal_len: self.snapshot_wal_len,
        };
        match &self.root_range.proposal_path {
            RootRangeProposalPath::Local(_) => {
                outcome.wal_len = self.root_range.apply_committed_batch(&records).await?;
            }
            RootRangeProposalPath::OpenRaft(raft) => {
                let leader = self.expected_leader.expect("reserved Raft leader");
                let base = self.expected_last_log_id.expect("reserved applied log ID");
                let command = RootRangeCommand::group(records, Some(self.base_records()));
                let validated = crate::raft::validate_proposal_size(&command).and_then(|()| {
                    self.root_range.validate_records_against_projection(
                        self.snapshot.replay(),
                        &command.records,
                    )
                });
                if let Err(error) = validated {
                    self.confirm_read_index(self.root_range.write_deadline())
                        .await?;
                    return Err(error);
                }
                let tx_id_range = match (outcome.first_tx_id, outcome.last_tx_id) {
                    (Some(first), Some(last)) => Some((first, last)),
                    _ => None,
                };
                let lane = Arc::clone(&self.root_range.proposal_lane);
                let lane_epoch = lane.allocate_epoch();
                let (response, id) = raft
                    .submit_expect(
                        command,
                        RaftWriteFence {
                            leader,
                            base,
                            submission: self.submission_deadline,
                            outcome: outcome_deadline,
                            clock_guard: self.submission_guard,
                        },
                        self.root_range.write_deadline(),
                        self._guard,
                        lane,
                        lane_epoch,
                        tx_id_range,
                    )
                    .await?;
                if response == RootRangeResponse::Applied {
                    outcome.log_id = Some(id);
                    outcome.wal_len = raft.published_prefix().wal_len;
                } else {
                    outcome.applied = false;
                    outcome.record_count = 0;
                    outcome.first_tx_id = None;
                    outcome.last_tx_id = None;
                    if let RootRangeResponse::Rejected(reason) = response {
                        outcome.rejected_reason = Some(reason);
                    }
                }
            }
        }
        Ok(outcome)
    }
}

fn validate_record_routes(records: &[CommitRecord]) -> OpenDbResult<()> {
    let mut catalog = RangeCatalog::default();
    for record in records {
        validate_metadata_record_range(record)?;
        catalog.apply(record)?;
        validate_record_route_with_catalog(&catalog, record)?;
    }
    Ok(())
}

fn validate_record_route_with_catalog(
    catalog: &RangeCatalog,
    record: &CommitRecord,
) -> OpenDbResult<()> {
    for mutation in &record.mutations {
        if let Mutation::InsertRow { table, key, .. } = mutation {
            let route_key = format!("{table}/{key}");
            let expected = catalog
                .route_key(&route_key)
                .map(|descriptor| descriptor.range_id)
                .ok_or_else(|| {
                    OpenDbError::Storage(format!("no range route for key {route_key}"))
                })?;
            if record.range_id != expected {
                return Err(OpenDbError::Storage(format!(
                    "row route key {route_key} expected range {:?}, got {:?}",
                    expected, record.range_id
                )));
            }
        }
    }
    Ok(())
}

fn validate_metadata_record_range(record: &CommitRecord) -> OpenDbResult<()> {
    let has_metadata = record.mutations.iter().any(|mutation| {
        matches!(
            mutation,
            Mutation::CreateTable { .. }
                | Mutation::PutRangeDescriptor { .. }
                | Mutation::SplitRange { .. }
                | Mutation::MergeRanges { .. }
                | Mutation::PutArchiveObjectPointer { .. }
                | Mutation::PutRecoveryArtifactPointer { .. }
        )
    });
    let has_row = record
        .mutations
        .iter()
        .any(|mutation| matches!(mutation, Mutation::InsertRow { .. }));
    if has_metadata && has_row {
        return Err(OpenDbError::Storage(
            "commit record must not mix metadata and row mutations".to_string(),
        ));
    }
    if has_metadata && record.range_id != opendb_common::RangeId::ROOT {
        return Err(OpenDbError::Storage(format!(
            "metadata mutation must use root range, got {:?}",
            record.range_id
        )));
    }
    Ok(())
}

fn sequence_validation_error_for_append(error: OpenDbError) -> OpenDbError {
    match error {
        OpenDbError::Storage(message) => OpenDbError::InvalidInput(message),
        error => error,
    }
}

#[cfg(feature = "test-forward-auth")]
pub use crate::raft::FixtureStoreLockGuard;

#[derive(Clone)]
pub struct RootRangePeerServer {
    raft: Arc<RootRangeRaftHarness>,
}

impl fmt::Debug for RootRangePeerServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RootRangePeerServer(..)")
    }
}

impl RootRangePeerServer {
    #[cfg(test)]
    pub(crate) fn raft_harness(&self) -> Arc<RootRangeRaftHarness> {
        Arc::clone(&self.raft)
    }

    #[cfg(test)]
    pub(crate) async fn pause_apply_for_test(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.raft.pause_apply().await
    }
    #[cfg(feature = "test-forward-auth")]
    pub async fn serve_fixture_on(&self, listener: tokio::net::TcpListener) -> OpenDbResult<()> {
        self.raft
            .clone()
            .serve_peer_rpc_with_listener(listener)
            .await
    }

    #[cfg(feature = "test-forward-auth")]
    pub async fn elect_fixture(&self) -> OpenDbResult<()> {
        self.raft.elect_fixture().await
    }

    /// Queue a manual snapshot build (lot 09b test surface, gated like
    /// `elect_fixture`). Submission only queues the request; the build
    /// runs under `SnapshotPolicy::Never` exactly like a manual trigger.
    /// When local builds are disabled, grants a single one-shot build
    /// permit consumed by `try_create_snapshot_builder(false)` without
    /// mutating the persistent `SnapshotGates` (so `install_only()` or
    /// `disabled()` gates remain intact after the trigger; removed in
    /// lot 09f once `NodeConfig` threads `SnapshotConfig`).
    #[cfg(feature = "test-forward-auth")]
    pub async fn trigger_snapshot_fixture(&self) -> OpenDbResult<()> {
        self.raft.trigger_snapshot_fixture_one_shot().await
    }

    /// Inspect `(snapshots_permitted, snapshot_build_enabled)` on this
    /// peer server (test observability for fixture gate preservation).
    #[cfg(feature = "test-forward-auth")]
    pub fn snapshot_gates_fixture(&self) -> (bool, bool) {
        let gates = self.raft.snapshot_gates();
        (gates.snapshots_permitted, gates.snapshot_build_enabled)
    }

    /// Inspect `build_eligible` from the D-9 effective predicate (09f-1
    /// ODB-RAFT-17 R-3 test accessor).
    #[cfg(feature = "test-forward-auth")]
    pub fn snapshot_build_eligible_fixture(&self) -> bool {
        self.raft.snapshot_build_eligible()
    }

    /// Inspect `snapshotCluster.latchError` (09f-1 ODB-RAFT-17 R-3 test
    /// accessor).
    #[cfg(feature = "test-forward-auth")]
    pub fn snapshot_latch_error_fixture(&self) -> Option<String> {
        self.raft.snapshot_latch_error()
    }

    /// Queue a manual purge through openraft (lot 09d test surface):
    /// `upto` is the log index to purge through; completion is
    /// observed through the published watermark / purge point.
    #[cfg(feature = "test-forward-auth")]
    pub async fn trigger_purge_log_fixture(&self, upto: u64) -> OpenDbResult<()> {
        self.raft.trigger_purge_log(upto).await
    }

    /// The persisted purge point (lot 09d test surface), for polling
    /// completion of a queued manual purge.
    #[cfg(feature = "test-forward-auth")]
    pub async fn purged_log_id_fixture(&self) -> Option<crate::raft::RootRangeLogId> {
        self.raft.purged_log_id_fixture().await
    }

    /// Configure snapshot capability gates on this peer server for
    /// multi-node fixture tests (lot 09e, design §§9.2/10.1).
    #[cfg(feature = "test-forward-auth")]
    pub fn set_snapshot_gates_fixture(
        &self,
        snapshots_permitted: bool,
        snapshot_build_enabled: bool,
    ) {
        self.raft.set_snapshot_gates(crate::raft::SnapshotGates {
            snapshots_permitted,
            snapshot_build_enabled,
        });
    }

    /// Total binary snapshot payload bytes received by this peer server
    /// (lot 09e test observability).
    #[cfg(feature = "test-forward-auth")]
    pub fn snapshot_transfer_bytes_received_fixture(&self) -> u64 {
        self.raft.snapshot_transfer_bytes_received()
    }

    #[cfg(feature = "test-forward-auth")]
    pub async fn pause_fixture_apply(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.raft.pause_apply().await
    }

    /// Hold the test build gate so the next background snapshot build
    /// parks before encoding (lot 09b rework fixture surface, gated
    /// like `pause_fixture_apply`): apply keeps flowing against the
    /// pinned prefix while a build is parked.
    #[cfg(feature = "test-forward-auth")]
    pub async fn pause_snapshot_build_fixture(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.raft.pause_snapshot_build().await
    }

    /// Wait until a background build has parked on the test build
    /// gate, so fixture tests can submit concurrently with certainty
    /// about which applied prefix the build pinned.
    #[cfg(feature = "test-forward-auth")]
    pub async fn wait_snapshot_build_parked_fixture(
        &self,
        timeout: std::time::Duration,
    ) -> OpenDbResult<()> {
        self.raft.wait_snapshot_build_parked(timeout).await
    }

    #[cfg(feature = "test-forward-auth")]
    pub async fn lock_fixture_store(&self) -> crate::raft::FixtureStoreLockGuard {
        self.raft.lock_store().await
    }

    pub async fn initialize_cluster(&self) -> OpenDbResult<()> {
        self.raft.initialize_cluster().await
    }

    pub async fn add_learner(
        &self,
        node_id: OpenDbRaftNodeId,
        addr: impl Into<String>,
        blocking: bool,
    ) -> OpenDbResult<()> {
        self.raft.add_learner(node_id, addr.into(), blocking).await
    }

    pub async fn change_membership(
        &self,
        voters: impl IntoIterator<Item = OpenDbRaftNodeId>,
        retain: bool,
    ) -> OpenDbResult<()> {
        self.raft
            .change_membership(voters.into_iter().collect::<BTreeSet<_>>(), retain)
            .await
    }

    pub async fn serve(&self, addr: SocketAddr) -> OpenDbResult<()> {
        Arc::clone(&self.raft).serve_peer_rpc(addr).await
    }

    /// Sets the configured advertised address stamped into outbound
    /// `PeerHello` payloads (D-22, rev1 point 2; BR11k2-EX5): distinct
    /// from the bind address passed to `serve`, never a bootstrap peer
    /// entry. The precedence logic lives in the raft harness.
    pub fn set_advertised_addr(&self, addr: String) {
        self.raft.set_configured_advertise_addr(addr);
    }

    pub async fn is_leader(&self, node_id: OpenDbRaftNodeId) -> bool {
        self.raft.is_leader(node_id).await
    }

    pub async fn ensure_leader(&self) -> OpenDbResult<()> {
        self.raft.ensure_linearizable_leader().await.map_err(|err| {
            if let Some(forward) = err.forward_to_leader() {
                OpenDbError::NotLeader {
                    leader_id: forward.leader_id,
                    leader_addr: forward.leader_node.as_ref().map(|node| node.addr.clone()),
                }
            } else {
                OpenDbError::Storage(format!("root range leadership check failed: {err}"))
            }
        })
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_leader(
        &self,
        node_id: OpenDbRaftNodeId,
        timeout: std::time::Duration,
    ) -> OpenDbResult<()> {
        self.raft.wait_for_leader(node_id, timeout).await
    }

    #[cfg(test)]
    async fn wait_for_any_leader(
        &self,
        timeout: std::time::Duration,
    ) -> OpenDbResult<OpenDbRaftNodeId> {
        self.raft.wait_for_any_leader(timeout).await
    }

    pub async fn shutdown(&self) -> OpenDbResult<()> {
        self.raft.shutdown().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendb_common::{LogicalTimestamp, OpenDbError, TransactionId};
    use opendb_storage::archive_manifest::{
        ArchiveBackendKind, ArchiveObjectPointer, CompressionKind, RecoveryArtifactKind,
        RecoveryArtifactPointer,
    };
    use opendb_storage::commit_stream::{
        ColumnDefinition, ColumnType, ColumnValue, Mutation, RangeSplit, Value,
    };
    use opendb_storage::range_catalog::RangeDescriptor;
    use opendb_storage::wal::Wal;
    use std::time::Duration;

    #[test]
    fn open_db_raft_node_id_satisfies_openraft_adapter_bounds() {
        fn assert_bounds<T: Default + std::fmt::Display>() {}

        assert_bounds::<OpenDbRaftNodeId>();
    }

    #[tokio::test]
    async fn root_range_replays_committed_records_after_restart() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let record = CommitRecord::new(
            TransactionId(7),
            LogicalTimestamp(11),
            vec![Mutation::CreateTable {
                table: "accounts".to_string(),
                columns: account_columns(),
            }],
        );

        let root_range = RootRange::new(temp_dir.path());
        assert_eq!(root_range.range_id(), RangeId::ROOT);
        bootstrap(&root_range).await;
        root_range
            .apply_committed(&record)
            .await
            .expect("append committed record");

        let restarted_root_range = RootRange::new(temp_dir.path());
        assert_eq!(
            restarted_root_range
                .replay()
                .await
                .expect("replay committed records"),
            with_bootstrap(&restarted_root_range, vec![record])
        );
    }

    #[tokio::test]
    async fn root_range_bootstraps_root_descriptor_once() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());

        root_range.ensure_bootstrapped().await.expect("bootstrap");
        root_range
            .ensure_bootstrapped()
            .await
            .expect("idempotent bootstrap");

        assert_eq!(
            root_range.replay().await.expect("replay"),
            vec![CommitRecord::root_bootstrap(vec![0])]
        );
    }

    #[tokio::test]
    async fn cancelled_apply_keeps_semantic_lock_until_snapshot_publication() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let temp = tempfile::tempdir().expect("data directory");
        let root_range = RootRange::new_with_commit_delay(
            temp.path(),
            RootRangeAuthority::Standalone,
            "1000".parse().expect("maximum delay"),
        );
        bootstrap(&root_range).await;
        let record = CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::CreateTable {
                table: "accounts".to_owned(),
                columns: account_columns(),
            }],
        );
        let mut caller = Box::pin(root_range.apply_committed(&record));
        assert!(matches!(
            caller
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Pending
        ));
        drop(caller);
        assert!(root_range.semantic_append_lock.try_lock().is_err());

        let conflicting = CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            record.mutations.clone(),
        );
        let error = root_range
            .apply_committed_batch(&[conflicting])
            .await
            .expect_err("conflicting apply observes the first commit");
        assert!(error.to_string().contains("table already exists"));
        assert_eq!(
            root_range.replay().await.expect("valid durable stream"),
            with_bootstrap(&root_range, vec![record])
        );
    }

    #[tokio::test]
    async fn openraft_rejects_a_nonzero_wal_commit_delay_before_startup() {
        let temp = tempfile::tempdir().expect("data directory");
        let result = RootRange::new_raft_backed_with_commit_delay(
            temp.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_string(),
            }],
            "1".parse().expect("nonzero delay"),
            SnapshotConfig::default_for_build(),
        )
        .await;
        assert!(matches!(result, Err(OpenDbError::InvalidInput(message))
            if message == "OPENDB_WAL_COMMIT_DELAY_MICROS must be 0 in OpenRaft mode"));
        assert!(!temp.path().join("root-range").exists());
    }

    #[tokio::test]
    async fn openraft_constructors_thread_snapshot_config_and_reject_invalid_knobs() {
        // Invalid SnapshotConfig fails before touching the data directory.
        let temp_bad = tempfile::tempdir().expect("invalid snapshot config dir");
        let mut bad_cfg = SnapshotConfig::default_for_build();
        bad_cfg.chunk_bytes = 0;
        let err = RootRange::new_raft_backed_with_commit_delay(
            temp_bad.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_string(),
            }],
            WalCommitDelay::default(),
            bad_cfg,
        )
        .await
        .expect_err("zero chunk_bytes must be rejected");
        assert!(matches!(err, OpenDbError::InvalidInput(_)));
        assert!(!temp_bad.path().join("root-range").exists());

        // Three-argument constructor uses default_for_build (install_only in test builds).
        let temp_default = tempfile::tempdir().expect("default constructor dir");
        let (_root, server) = RootRange::new_raft_backed(
            temp_default.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_string(),
            }],
        )
        .await
        .expect("three-arg constructor succeeds");
        assert_eq!(
            server.raft.snapshot_gates(),
            crate::raft::SnapshotGates::install_only()
        );
        server.raft.shutdown().await.unwrap();

        // Explicit armed SnapshotConfig still keeps ordinary builds disabled in 09f-1.
        let temp_armed = tempfile::tempdir().expect("armed constructor dir");
        let mut armed_cfg = SnapshotConfig::default_for_build();
        armed_cfg.snapshots_permitted = true;
        armed_cfg.build_armed = true;
        let (_root2, server2) = RootRange::new_raft_backed_with_commit_delay(
            temp_armed.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_string(),
            }],
            WalCommitDelay::default(),
            armed_cfg,
        )
        .await
        .expect("armed constructor succeeds");
        assert_eq!(
            server2.raft.snapshot_gates(),
            crate::raft::SnapshotGates::install_only()
        );
        server2.raft.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn user_record_before_bootstrap_is_rejected() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let record = CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::CreateTable {
                table: "accounts".to_string(),
                columns: account_columns(),
            }],
        );

        let error = root_range
            .apply_committed(&record)
            .await
            .expect_err("reject missing bootstrap");

        assert!(
            error.to_string().contains("root descriptor bootstrap"),
            "unexpected error: {error}"
        );
        assert_eq!(root_range.replay().await.expect("replay"), Vec::new());
    }

    #[tokio::test]
    async fn openraft_root_range_requires_peer_server_for_client_query_leadership() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let (root_range, peer_server) = RootRange::new_raft_backed(
            temp_dir.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_string(),
            }],
        )
        .await
        .expect("reopen raft-backed root range");

        let result = root_range.ensure_client_query_leader().await;

        assert!(matches!(
            result,
            Err(OpenDbError::NotLeader {
                leader_id: None,
                leader_addr: None,
            })
        ));
        peer_server.shutdown().await.expect("shutdown raft");
    }

    #[tokio::test]
    async fn replay_rejects_non_monotonic_user_tx_id() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        wal.append(&CommitRecord::root_bootstrap(vec![0]))
            .await
            .expect("append bootstrap");
        wal.append(&CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            vec![Mutation::CreateTable {
                table: "accounts".to_string(),
                columns: account_columns(),
            }],
        ))
        .await
        .expect("append first user record");
        wal.append(&CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(3),
            vec![Mutation::CreateTable {
                table: "orders".to_string(),
                columns: id_columns(),
            }],
        ))
        .await
        .expect("append forged duplicate tx");

        let error = RootRange::new(temp_dir.path())
            .replay()
            .await
            .expect_err("reject duplicate tx");

        assert!(
            error.to_string().contains("strictly increasing tx_id"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn root_range_replays_range_descriptor_metadata_after_restart() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let record = CommitRecord::new(
            TransactionId(8),
            LogicalTimestamp(12),
            vec![Mutation::PutRangeDescriptor {
                descriptor: RangeDescriptor {
                    range_id: RangeId(2),
                    parent_range_id: Some(RangeId::ROOT),
                    key_start: Some("accounts/".to_string()),
                    key_end: Some("orders/".to_string()),
                    replica_node_ids: vec![0],
                },
            }],
        );

        let root_range = RootRange::new(temp_dir.path());
        bootstrap(&root_range).await;
        root_range
            .apply_committed(&record)
            .await
            .expect("append range descriptor record");

        let restarted_root_range = RootRange::new(temp_dir.path());
        assert_eq!(
            restarted_root_range
                .replay()
                .await
                .expect("replay range catalog metadata"),
            with_bootstrap(&restarted_root_range, vec![record])
        );
    }

    #[tokio::test]
    async fn root_range_replays_archive_object_pointer_after_restart() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let record = CommitRecord::new(
            TransactionId(9),
            LogicalTimestamp(13),
            vec![Mutation::PutArchiveObjectPointer {
                pointer: archive_object_pointer(),
            }],
        );

        let root_range = RootRange::new(temp_dir.path());
        bootstrap(&root_range).await;
        root_range
            .apply_committed(&record)
            .await
            .expect("append archive object pointer record");

        let restarted_root_range = RootRange::new(temp_dir.path());
        assert_eq!(
            restarted_root_range
                .replay()
                .await
                .expect("replay archive manifest metadata"),
            with_bootstrap(&restarted_root_range, vec![record])
        );
    }

    #[tokio::test]
    async fn root_range_replays_recovery_artifact_after_restart() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let record = CommitRecord::new(
            TransactionId(10),
            LogicalTimestamp(14),
            vec![Mutation::PutRecoveryArtifactPointer {
                artifact: recovery_artifact_pointer(),
            }],
        );

        let root_range = RootRange::new(temp_dir.path());
        bootstrap(&root_range).await;
        root_range
            .apply_committed(&record)
            .await
            .expect("append recovery artifact record");

        let restarted_root_range = RootRange::new(temp_dir.path());
        assert_eq!(
            restarted_root_range
                .replay()
                .await
                .expect("replay recovery artifact metadata"),
            with_bootstrap(&restarted_root_range, vec![record])
        );
    }

    #[tokio::test]
    async fn apply_committed_rejects_non_root_records_without_persisting() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let mut forged_record = CommitRecord::new(
            TransactionId(8),
            LogicalTimestamp(12),
            vec![Mutation::CreateTable {
                table: "orders".to_string(),
                columns: id_columns(),
            }],
        );
        forged_record.range_id = RangeId(98);

        let result = root_range.apply_committed(&forged_record).await;

        assert!(matches!(
            result,
            Err(OpenDbError::InvalidInput(message))
                if message.contains("root range") && message.contains("98")
        ));
        assert_eq!(
            root_range
                .replay()
                .await
                .expect("replay after rejected apply"),
            Vec::new()
        );
    }

    #[tokio::test]
    async fn append_committed_rejects_non_root_records_without_persisting() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let mut forged_record = CommitRecord::new(
            TransactionId(8),
            LogicalTimestamp(12),
            vec![Mutation::CreateTable {
                table: "orders".to_string(),
                columns: id_columns(),
            }],
        );
        forged_record.range_id = RangeId(99);

        let result = root_range.append_committed(&forged_record).await;

        assert!(matches!(
            result,
            Err(OpenDbError::InvalidInput(message))
                if message.contains("root range") && message.contains("99")
        ));
        assert_eq!(
            root_range
                .replay()
                .await
                .expect("replay after rejected append"),
            Vec::new()
        );
    }

    #[tokio::test]
    async fn apply_committed_rejects_range_descriptor_with_missing_parent_without_persisting() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        bootstrap(&root_range).await;
        let record = CommitRecord::new(
            TransactionId(9),
            LogicalTimestamp(13),
            vec![Mutation::PutRangeDescriptor {
                descriptor: RangeDescriptor {
                    range_id: RangeId(2),
                    parent_range_id: Some(RangeId(404)),
                    key_start: Some("accounts/".to_string()),
                    key_end: Some("orders/".to_string()),
                    replica_node_ids: vec![0, 1, 2],
                },
            }],
        );

        let result = root_range.apply_committed(&record).await;

        assert!(matches!(
            result,
            Err(OpenDbError::InvalidInput(message)) if message.contains("missing parent range")
        ));
        assert_eq!(
            root_range
                .replay()
                .await
                .expect("replay after rejected range descriptor"),
            vec![root_range.expected_bootstrap_record()]
        );
    }

    #[tokio::test]
    async fn apply_committed_rejects_invalid_archive_pointer_without_persisting() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        bootstrap(&root_range).await;
        let record = CommitRecord::new(
            TransactionId(10),
            LogicalTimestamp(14),
            vec![Mutation::PutArchiveObjectPointer {
                pointer: ArchiveObjectPointer {
                    backend: ArchiveBackendKind::S3Compatible,
                    bucket: "opendb-archives".to_string(),
                    key: "root-range/00000004.wal".to_string(),
                    content_sha256: "not-a-sha".to_string(),
                },
            }],
        );

        let result = root_range.apply_committed(&record).await;

        assert!(matches!(
            result,
            Err(OpenDbError::InvalidInput(message)) if message.contains("content_sha256")
        ));
        assert_eq!(
            root_range
                .replay()
                .await
                .expect("replay after rejected archive pointer"),
            vec![root_range.expected_bootstrap_record()]
        );
    }

    #[tokio::test]
    async fn apply_committed_rejects_invalid_recovery_artifact_without_persisting() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        bootstrap(&root_range).await;
        let record = CommitRecord::new(
            TransactionId(10),
            LogicalTimestamp(14),
            vec![Mutation::PutRecoveryArtifactPointer {
                artifact: RecoveryArtifactPointer {
                    record_count: 0,
                    ..recovery_artifact_pointer()
                },
            }],
        );

        let result = root_range.apply_committed(&record).await;

        assert!(matches!(
            result,
            Err(OpenDbError::InvalidInput(message)) if message.contains("record_count")
        ));
        assert_eq!(
            root_range
                .replay()
                .await
                .expect("replay after rejected recovery artifact"),
            vec![root_range.expected_bootstrap_record()]
        );
    }

    #[tokio::test]
    async fn replay_rejects_invalid_recovery_artifact_in_wal() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        wal.append(&CommitRecord::root_bootstrap(vec![0]))
            .await
            .expect("append bootstrap");
        wal.append(&CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::PutRecoveryArtifactPointer {
                artifact: RecoveryArtifactPointer {
                    record_count: 0,
                    ..recovery_artifact_pointer()
                },
            }],
        ))
        .await
        .expect("append forged recovery artifact");

        let error = RootRange::new(temp_dir.path())
            .replay()
            .await
            .expect_err("reject invalid recovery artifact");

        assert!(
            error
                .to_string()
                .contains("root range WAL failed archive manifest replay validation"),
            "unexpected error: {error}"
        );
        assert!(
            error.to_string().contains("record_count"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn concurrent_apply_committed_serializes_validation_with_wal_append() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        bootstrap(&root_range).await;
        let first = CommitRecord::new(
            TransactionId(10),
            LogicalTimestamp(14),
            vec![Mutation::CreateTable {
                table: "events".to_string(),
                columns: id_columns(),
            }],
        );
        let second = CommitRecord::new(
            TransactionId(11),
            LogicalTimestamp(15),
            vec![Mutation::CreateTable {
                table: "events".to_string(),
                columns: id_columns(),
            }],
        );
        let left = root_range.clone();
        let right = root_range.clone();

        let (left_result, right_result) =
            tokio::join!(left.apply_committed(&first), right.apply_committed(&second));

        let results = [&left_result, &right_result];
        assert_eq!(
            results.iter().filter(|result| result.is_ok()).count(),
            1,
            "exactly one duplicate table create should commit"
        );
        assert!(
            results.iter().any(|result| matches!(
                result,
                Err(OpenDbError::InvalidInput(message)) if message.contains("table already exists")
            )),
            "one concurrent duplicate table create should be rejected"
        );
        let records = root_range
            .replay()
            .await
            .expect("replay after concurrent apply");
        assert_eq!(records.len(), 2);
        assert!(
            records == with_bootstrap(&root_range, vec![first])
                || records == with_bootstrap(&root_range, vec![second]),
            "unexpected committed record: {records:?}"
        );
    }

    #[tokio::test]
    async fn apply_committed_reuses_semantic_validation_for_consecutive_appends() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        bootstrap(&root_range).await;
        root_range.reset_semantic_validation_rebuild_count();

        root_range
            .apply_committed(&CommitRecord::new(
                TransactionId(10),
                LogicalTimestamp(14),
                vec![Mutation::CreateTable {
                    table: "events".to_string(),
                    columns: id_columns(),
                }],
            ))
            .await
            .expect("append first record");
        root_range
            .apply_committed(&CommitRecord::new(
                TransactionId(11),
                LogicalTimestamp(15),
                vec![Mutation::CreateTable {
                    table: "orders".to_string(),
                    columns: id_columns(),
                }],
            ))
            .await
            .expect("append second record");

        assert!(
            root_range.semantic_validation_rebuild_count() <= 1,
            "consecutive appends should reuse semantic validation state; rebuilt {} times",
            root_range.semantic_validation_rebuild_count()
        );
    }

    #[tokio::test]
    async fn apply_committed_refreshes_semantic_validation_after_external_append() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        bootstrap(&root_range).await;
        root_range
            .apply_committed(&CommitRecord::new(
                TransactionId(10),
                LogicalTimestamp(14),
                vec![Mutation::CreateTable {
                    table: "events".to_string(),
                    columns: id_columns(),
                }],
            ))
            .await
            .expect("warm semantic validation cache");
        root_range.reset_semantic_validation_rebuild_count();

        let external_root_range = RootRange::new(temp_dir.path());
        external_root_range
            .apply_committed(&CommitRecord::new(
                TransactionId(11),
                LogicalTimestamp(15),
                vec![Mutation::CreateTable {
                    table: "orders".to_string(),
                    columns: id_columns(),
                }],
            ))
            .await
            .expect("append through another root range instance");
        root_range
            .apply_committed(&CommitRecord::new(
                TransactionId(12),
                LogicalTimestamp(16),
                vec![Mutation::CreateTable {
                    table: "audit_log".to_string(),
                    columns: id_columns(),
                }],
            ))
            .await
            .expect("append after external WAL change");

        assert_eq!(
            root_range.semantic_validation_rebuild_count(),
            1,
            "external WAL changes must force one semantic validation refresh"
        );
    }

    #[tokio::test]
    async fn replay_accepts_known_routed_non_root_row_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        wal.append(&CommitRecord::root_bootstrap(vec![0]))
            .await
            .expect("append bootstrap");
        wal.append(&CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::CreateTable {
                table: "accounts".to_owned(),
                columns: account_columns(),
            }],
        ))
        .await
        .expect("append create");
        wal.append(&CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            vec![Mutation::SplitRange {
                split: RangeSplit {
                    source_range_id: RangeId::ROOT,
                    split_key: "orders/".to_owned(),
                    left: RangeDescriptor {
                        range_id: RangeId(2),
                        parent_range_id: Some(RangeId::ROOT),
                        key_start: None,
                        key_end: Some("orders/".to_owned()),
                        replica_node_ids: vec![0],
                    },
                    right: RangeDescriptor {
                        range_id: RangeId(3),
                        parent_range_id: Some(RangeId::ROOT),
                        key_start: Some("orders/".to_owned()),
                        key_end: None,
                        replica_node_ids: vec![0],
                    },
                },
            }],
        ))
        .await
        .expect("append split");
        wal.append(&CommitRecord::new_for_range(
            RangeId(2),
            TransactionId(3),
            LogicalTimestamp(3),
            CommitRecord::BOOTSTRAP_ACTOR,
            vec![Mutation::InsertRow {
                table: "accounts".to_owned(),
                key: "1".to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(1),
                    },
                    ColumnValue {
                        column: "name".to_owned(),
                        value: Value::Text("Ada".to_owned()),
                    },
                ],
            }],
        ))
        .await
        .expect("append routed insert");

        let records = RootRange::new(temp_dir.path())
            .replay()
            .await
            .expect("replay routed WAL");

        assert_eq!(records.last().expect("last").range_id, RangeId(2));
    }

    #[tokio::test]
    async fn replay_rejects_unknown_non_root_row_range() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        wal.append(&CommitRecord::root_bootstrap(vec![0]))
            .await
            .expect("append bootstrap");
        wal.append(&CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::CreateTable {
                table: "accounts".to_owned(),
                columns: vec![ColumnDefinition::primary_key("id", ColumnType::Int64)],
            }],
        ))
        .await
        .expect("append create");
        wal.append(&CommitRecord::new_for_range(
            RangeId(404),
            TransactionId(2),
            LogicalTimestamp(2),
            CommitRecord::BOOTSTRAP_ACTOR,
            vec![Mutation::InsertRow {
                table: "accounts".to_owned(),
                key: "1".to_owned(),
                values: vec![ColumnValue {
                    column: "id".to_owned(),
                    value: Value::Int64(1),
                }],
            }],
        ))
        .await
        .expect("append forged insert");

        let error = RootRange::new(temp_dir.path())
            .replay()
            .await
            .expect_err("reject unknown range");

        assert!(error.to_string().contains("range"));
    }

    #[tokio::test]
    async fn submit_rejects_non_root_commands_before_proposal_path() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let mut forged_record = CommitRecord::new(
            TransactionId(10),
            LogicalTimestamp(14),
            vec![Mutation::CreateTable {
                table: "ledger".to_string(),
                columns: id_columns(),
            }],
        );
        forged_record.range_id = RangeId(101);

        let result = root_range
            .submit(RootRangeCommand {
                records: vec![forged_record],
                base_records: None,
            })
            .await;

        assert!(matches!(
            result,
            Err(OpenDbError::InvalidInput(message))
                if message.contains("root range") && message.contains("101")
        ));
    }

    #[tokio::test]
    async fn submit_rejects_invalid_schema_before_wal_append() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let invalid_record = CommitRecord::new(
            TransactionId(10),
            LogicalTimestamp(14),
            vec![Mutation::CreateTable {
                table: "ledger".to_string(),
                columns: vec![ColumnDefinition::new("id", ColumnType::Int64)],
            }],
        );

        let result = root_range
            .submit(RootRangeCommand {
                records: vec![invalid_record],
                base_records: None,
            })
            .await;

        assert!(matches!(result, Err(OpenDbError::InvalidInput(_))));
        assert!(
            !temp_dir
                .path()
                .join("root-range")
                .join("commit.wal")
                .exists(),
            "invalid root-range command must not create a WAL"
        );
    }

    #[tokio::test]
    async fn submit_rejects_unsupported_commit_version_before_wal_append() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let mut invalid_record = CommitRecord::new(
            TransactionId(10),
            LogicalTimestamp(14),
            vec![Mutation::CreateTable {
                table: "ledger".to_string(),
                columns: id_columns(),
            }],
        );
        invalid_record.version = CommitRecord::VERSION + 1;

        let result = root_range
            .submit(RootRangeCommand {
                records: vec![invalid_record],
                base_records: None,
            })
            .await;

        assert!(matches!(result, Err(OpenDbError::InvalidInput(_))));
        assert!(
            !temp_dir
                .path()
                .join("root-range")
                .join("commit.wal")
                .exists(),
            "unsupported commit version must not create a WAL"
        );
    }

    #[tokio::test]
    async fn leader_submit_persists_root_commands_through_consensus_boundary() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range =
            RootRange::new_with_authority(temp_dir.path(), RootRangeAuthority::leader(0));
        bootstrap(&root_range).await;
        let record = CommitRecord::new(
            TransactionId(11),
            LogicalTimestamp(15),
            vec![Mutation::CreateTable {
                table: "audit_log".to_string(),
                columns: id_columns(),
            }],
        );

        root_range
            .submit(RootRangeCommand {
                records: vec![record.clone()],
                base_records: None,
            })
            .await
            .expect("leader submit");

        assert_eq!(
            root_range
                .replay()
                .await
                .expect("replay leader-submitted command"),
            with_bootstrap(&root_range, vec![record])
        );
    }

    #[tokio::test]
    async fn standalone_submit_persists_root_commands_through_consensus_boundary() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        bootstrap(&root_range).await;
        let record = CommitRecord::new(
            TransactionId(12),
            LogicalTimestamp(16),
            vec![Mutation::CreateTable {
                table: "events".to_string(),
                columns: id_columns(),
            }],
        );

        root_range
            .submit(RootRangeCommand {
                records: vec![record.clone()],
                base_records: None,
            })
            .await
            .expect("submit root command");

        assert_eq!(
            root_range.replay().await.expect("replay submitted command"),
            with_bootstrap(&root_range, vec![record])
        );
    }

    #[tokio::test]
    async fn follower_submit_rejects_root_commands_without_persisting() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new_with_authority(
            temp_dir.path(),
            RootRangeAuthority::follower(0, Some("opendb-0.opendb-peer:7000".to_string())),
        );
        let record = CommitRecord::new(
            TransactionId(13),
            LogicalTimestamp(17),
            vec![Mutation::CreateTable {
                table: "events".to_string(),
                columns: id_columns(),
            }],
        );

        let result = root_range.submit(RootRangeCommand::single(record)).await;

        assert!(matches!(
            result,
            Err(OpenDbError::NotLeader {
                leader_id: Some(0),
                leader_addr: Some(addr),
            }) if addr == "opendb-0.opendb-peer:7000"
        ));
        assert_eq!(
            root_range
                .replay()
                .await
                .expect("replay after rejected follower submit"),
            Vec::new()
        );
    }

    #[tokio::test]
    async fn openraft_single_node_client_write_applies_root_range_command_to_wal() {
        use crate::raft::{RootRangeRaftHarness, RootRangeResponse};

        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let harness = RootRangeRaftHarness::new_single_node(0, temp_dir.path())
            .await
            .expect("start single-node root range raft");
        harness
            .initialize_single_node()
            .await
            .expect("initialize single-node root range raft");
        harness
            .wait_for_leader(0, Duration::from_secs(3))
            .await
            .expect("single node elects itself");
        let bootstrap_record = CommitRecord::root_bootstrap(vec![0]);
        harness
            .submit(RootRangeCommand {
                records: vec![bootstrap_record.clone()],
                base_records: None,
            })
            .await
            .expect("client_write root bootstrap");

        let record = CommitRecord::new(
            TransactionId(14),
            LogicalTimestamp(18),
            vec![Mutation::CreateTable {
                table: "raft_events".to_string(),
                columns: id_columns(),
            }],
        );

        let response = harness
            .submit(RootRangeCommand {
                records: vec![record.clone()],
                base_records: None,
            })
            .await
            .expect("client_write root range command");

        assert_eq!(response, RootRangeResponse::Applied);
        assert_eq!(
            RootRange::new(temp_dir.path())
                .replay()
                .await
                .expect("replay root-range WAL after client_write"),
            vec![bootstrap_record, record]
        );

        harness
            .shutdown()
            .await
            .expect("shutdown single-node root range raft");
    }

    #[tokio::test]
    async fn raft_backed_root_range_submit_uses_openraft_client_write() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let (root_range, peer_server) = RootRange::new_raft_backed(
            temp_dir.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_string(),
            }],
        )
        .await
        .expect("create raft-backed root range");
        peer_server
            .initialize_cluster()
            .await
            .expect("initialize single-node root range raft");
        peer_server
            .wait_for_leader(0, Duration::from_secs(3))
            .await
            .expect("single-node root range leader");
        bootstrap(&root_range).await;

        let record = CommitRecord::new(
            TransactionId(15),
            LogicalTimestamp(19),
            vec![Mutation::CreateTable {
                table: "facade_events".to_string(),
                columns: id_columns(),
            }],
        );

        root_range
            .submit(RootRangeCommand {
                records: vec![record.clone()],
                base_records: None,
            })
            .await
            .expect("submit through raft-backed root range");

        assert_eq!(
            root_range
                .replay()
                .await
                .expect("replay root-range WAL after raft-backed submit"),
            with_bootstrap(&root_range, vec![record])
        );

        peer_server
            .shutdown()
            .await
            .expect("shutdown raft-backed root range");
    }

    #[tokio::test]
    async fn raft_backed_concurrent_submit_serializes_validation_before_proposal() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let (root_range, peer_server) = RootRange::new_raft_backed(
            temp_dir.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_string(),
            }],
        )
        .await
        .expect("create raft-backed root range");
        peer_server
            .initialize_cluster()
            .await
            .expect("initialize single-node root range raft");
        peer_server
            .wait_for_leader(0, Duration::from_secs(3))
            .await
            .expect("single-node root range leader");
        bootstrap(&root_range).await;

        let first = CommitRecord::new(
            TransactionId(18),
            LogicalTimestamp(22),
            vec![Mutation::CreateTable {
                table: "serialized_events".to_string(),
                columns: id_columns(),
            }],
        );
        let second = CommitRecord::new(
            TransactionId(19),
            LogicalTimestamp(23),
            vec![Mutation::CreateTable {
                table: "serialized_events".to_string(),
                columns: id_columns(),
            }],
        );
        let left = root_range.clone();
        let right = root_range.clone();

        let (left_result, right_result) = tokio::join!(
            left.submit(RootRangeCommand {
                records: vec![first.clone()],
                base_records: None
            }),
            right.submit(RootRangeCommand {
                records: vec![second.clone()],
                base_records: None
            })
        );

        let results = [&left_result, &right_result];
        assert_eq!(
            results.iter().filter(|result| result.is_ok()).count(),
            1,
            "exactly one duplicate table create should commit through OpenRaft"
        );
        assert!(
            results.iter().any(|result| matches!(
                result,
                Err(OpenDbError::InvalidInput(message)) if message.contains("table already exists")
            )),
            "one concurrent duplicate table create should be rejected before proposal"
        );
        let records = root_range
            .replay()
            .await
            .expect("replay after concurrent raft submit");
        assert_eq!(records.len(), 2);
        assert!(
            records == with_bootstrap(&root_range, vec![first])
                || records == with_bootstrap(&root_range, vec![second]),
            "unexpected committed record: {records:?}"
        );

        peer_server
            .shutdown()
            .await
            .expect("shutdown raft-backed root range");
    }

    #[tokio::test]
    async fn raft_backed_root_range_recovers_raft_state_after_restart() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let peer = RootRangePeer {
            node_id: 0,
            addr: "127.0.0.1:0".to_string(),
        };
        let (root_range, peer_server) =
            RootRange::new_raft_backed(temp_dir.path(), 0, vec![peer.clone()])
                .await
                .expect("create raft-backed root range");
        peer_server
            .initialize_cluster()
            .await
            .expect("initialize single-node root range raft");
        peer_server
            .wait_for_leader(0, Duration::from_secs(3))
            .await
            .expect("single-node root range leader");
        bootstrap(&root_range).await;

        let first_record = CommitRecord::new(
            TransactionId(16),
            LogicalTimestamp(20),
            vec![Mutation::CreateTable {
                table: "restart_events".to_string(),
                columns: id_columns(),
            }],
        );
        root_range
            .submit(RootRangeCommand {
                records: vec![first_record.clone()],
                base_records: None,
            })
            .await
            .expect("submit first root range command");
        peer_server
            .shutdown()
            .await
            .expect("shutdown first raft instance");

        let (restarted_root_range, restarted_peer_server) =
            RootRange::new_raft_backed(temp_dir.path(), 0, vec![peer])
                .await
                .expect("restart raft-backed root range");
        restarted_root_range
            .ensure_bootstrapped()
            .await
            .expect("restarted bootstrap is idempotent");
        restarted_peer_server
            .wait_for_leader(0, Duration::from_secs(3))
            .await
            .expect("restarted single-node root range leader without reinitialize");

        let second_record = CommitRecord::new(
            TransactionId(17),
            LogicalTimestamp(21),
            vec![Mutation::InsertRow {
                table: "restart_events".to_string(),
                key: "1".to_string(),
                values: vec![opendb_storage::commit_stream::ColumnValue {
                    column: "id".to_string(),
                    value: opendb_storage::commit_stream::Value::Int64(1),
                }],
            }],
        );
        restarted_root_range
            .submit(RootRangeCommand {
                records: vec![second_record.clone()],
                base_records: None,
            })
            .await
            .expect("submit second root range command after restart");

        assert_eq!(
            restarted_root_range
                .replay()
                .await
                .expect("replay root-range WAL after raft restart"),
            with_bootstrap(&restarted_root_range, vec![first_record, second_record])
        );

        restarted_peer_server
            .shutdown()
            .await
            .expect("shutdown restarted raft instance");
    }

    #[test]
    fn stamp_group_ids_checks_tx_and_ts_endpoints() {
        // Design §3.3/§4 ID overflow: last fitting range stamps, tx-only
        // and ts-only overflows fail fenced before enqueue.
        let one = vec![CommitRecord::new(
            TransactionId(u64::MAX - 1),
            LogicalTimestamp(u64::MAX - 1),
            vec![Mutation::CreateTable {
                table: "t".to_string(),
                columns: id_columns(),
            }],
        )];
        let tail = (u64::MAX - 1, u64::MAX - 1);
        let stamped = stamp_group_ids(tail, one.clone()).expect("last fitting id stamps");
        assert_eq!(stamped[0].tx_id.0, u64::MAX);
        assert_eq!(stamped[0].ts.0, u64::MAX);
        assert!(matches!(
            stamp_group_ids(tail, vec![one[0].clone(), one[0].clone()]),
            Err(OpenDbError::NumericValueOutOfRange(_))
        ));

        assert!(matches!(
            stamp_group_ids((5, u64::MAX), one),
            Err(OpenDbError::NumericValueOutOfRange(_))
        ));
    }

    #[tokio::test]
    async fn raft_readers_ignore_wal_before_metadata_publication() {
        let temp = tempfile::tempdir().unwrap();
        let (range, peer) = RootRange::new_raft_backed(
            temp.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_owned(),
            }],
        )
        .await
        .unwrap();
        range
            .wal
            .append(&range.expected_bootstrap_record())
            .await
            .unwrap();
        assert_eq!(
            range.replay_with_wal_len().await.unwrap(),
            (vec![], (0, 0)),
            "an unpublished Raft prefix reads as the invalid (0, 0) watermark"
        );
        assert_eq!(range.wal_byte_len().await.unwrap(), 0);
        peer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_proposal_waiters_return_their_slots() {
        let temp = tempfile::tempdir().unwrap();
        let range = RootRange::new(temp.path());
        let active = range.begin_proposal(Duration::from_secs(1)).await.unwrap();
        for _ in 0..MAX_PROPOSAL_WAITERS {
            let waiting = range.begin_proposal(Duration::from_secs(1));
            tokio::pin!(waiting);
            assert!(futures::poll!(&mut waiting).is_pending());
        }
        drop(active);
        range.begin_proposal(Duration::from_secs(1)).await.unwrap();
    }

    #[tokio::test]
    async fn queued_write_degrades_the_lane_when_apply_remains_unresolved() {
        let directory = tempfile::tempdir().unwrap();
        let (range, peer) = RootRange::new_raft_backed(
            directory.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_owned(),
            }],
        )
        .await
        .unwrap();
        peer.initialize_cluster().await.unwrap();
        peer.wait_for_leader(0, Duration::from_secs(3))
            .await
            .unwrap();
        bootstrap(&range).await;
        range.set_write_deadline(Duration::from_millis(200));

        let proposal = range.begin_proposal(Duration::from_secs(1)).await.unwrap();
        let apply = peer.raft.pause_apply().await;
        let record = CommitRecord::new(
            TransactionId(0),
            LogicalTimestamp(0),
            vec![Mutation::CreateTable {
                table: "pending".to_owned(),
                columns: id_columns(),
            }],
        );
        let outcome = proposal
            .commit_until(vec![record], Instant::now() + Duration::from_millis(100))
            .await;
        assert!(
            matches!(outcome, Err(OpenDbError::OutcomeUnknown(_))),
            "{outcome:?}"
        );
        assert_eq!(range.replay().await.unwrap().len(), 1);
        tokio::time::timeout(Duration::from_secs(2), async {
            while !range.proposal_lane_degraded() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(matches!(
            range.begin_proposal(Duration::from_secs(1)).await,
            Err(OpenDbError::Busy(_))
        ));
        drop(apply);
        tokio::time::timeout(Duration::from_secs(2), async {
            while range.proposal_lane_degraded() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(range.replay().await.unwrap().len(), 2);
        peer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn preparation_waits_for_an_unapplied_log_entry() {
        let directory = tempfile::tempdir().unwrap();
        let (range, peer) = RootRange::new_raft_backed(
            directory.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_owned(),
            }],
        )
        .await
        .unwrap();
        peer.initialize_cluster().await.unwrap();
        peer.wait_for_leader(0, Duration::from_secs(3))
            .await
            .unwrap();
        bootstrap(&range).await;
        let apply = peer.raft.pause_apply().await;
        let applied = peer.raft.published_prefix().last_applied;
        let submitter = peer.raft.clone();
        let write = tokio::spawn(async move {
            submitter
                .submit(RootRangeCommand::group(vec![], Some(1)))
                .await
                .unwrap()
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while peer.raft.sample_store_fence().await.0 == applied {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(matches!(
            range.begin_proposal(Duration::from_millis(30)).await,
            Err(OpenDbError::Busy(_))
        ));
        drop(apply);
        assert_eq!(write.await.unwrap(), RootRangeResponse::Applied);
        assert_eq!(
            range
                .begin_proposal(Duration::from_secs(2))
                .await
                .unwrap()
                .base_records(),
            1
        );
        peer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn proposals_stamp_ids_and_reject_oversize_or_stale_base() {
        // Design §3.1/§3.2: commit stamps from the pinned tail under
        // Rule P; a proposal whose base moved is a definite Busy.
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let peer = RootRangePeer {
            node_id: 0,
            addr: "127.0.0.1:0".to_string(),
        };
        let (root_range, peer_server) = RootRange::new_raft_backed(temp_dir.path(), 0, vec![peer])
            .await
            .expect("create raft-backed root range");
        peer_server
            .initialize_cluster()
            .await
            .expect("initialize single-node root range raft");
        peer_server
            .wait_for_leader(0, Duration::from_secs(3))
            .await
            .expect("single-node root range leader");
        bootstrap(&root_range).await;

        let proposal = root_range
            .begin_proposal(Duration::from_secs(2))
            .await
            .expect("begin proposal");
        assert_eq!(proposal.base_records(), 1);
        proposal
            .confirm_read_index(Duration::from_secs(2))
            .await
            .expect("rule n fence on leader");
        let prepared = CommitRecord::new(
            TransactionId(999),
            LogicalTimestamp(999),
            vec![Mutation::CreateTable {
                table: "ledger".to_string(),
                columns: id_columns(),
            }],
        );
        let outcome = proposal
            .commit(vec![prepared])
            .await
            .expect("commit proposal");
        assert!(outcome.applied);
        assert_eq!(outcome.first_tx_id, Some(1));
        assert_eq!(outcome.record_count, 1);

        let before = peer_server.raft.sample_store_fence().await.0;
        let mut oversized = CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            vec![Mutation::CreateTable {
                table: "oversized".to_owned(),
                columns: id_columns(),
            }],
        );
        oversized.actor = "x".repeat(15 * 1024 * 1024);
        let error = root_range
            .submit(RootRangeCommand::single(oversized))
            .await
            .expect_err("oversized command must be rejected by the submission lane");
        assert!(matches!(error, OpenDbError::Sql(ref text) if text.starts_with("54000:")));
        assert_eq!(peer_server.raft.sample_store_fence().await.0, before);

        // A proposal pinned before a foreign append is stale at Rule P.
        let stale = root_range
            .begin_proposal(Duration::from_secs(2))
            .await
            .expect("begin second proposal");
        peer_server
            .raft
            .submit(RootRangeCommand {
                records: vec![CommitRecord::new(
                    TransactionId(2),
                    LogicalTimestamp(2),
                    vec![Mutation::CreateTable {
                        table: "foreign".to_string(),
                        columns: id_columns(),
                    }],
                )],
                base_records: None,
            })
            .await
            .expect("foreign append advances the log");
        let stale_err = stale
            .commit(vec![CommitRecord::new(
                TransactionId(3),
                LogicalTimestamp(3),
                vec![Mutation::CreateTable {
                    table: "shadow".to_string(),
                    columns: id_columns(),
                }],
            )])
            .await
            .expect_err("stale base must definite-reject");
        assert!(
            matches!(&stale_err, OpenDbError::Busy(message) if message.contains("stale")),
            "unexpected stale error: {stale_err}"
        );
        let replayed = root_range.replay().await.expect("replay");
        assert_eq!(replayed.len(), 3, "bootstrap + ledger + foreign only");
        peer_server.shutdown().await.expect("shutdown raft");
    }

    #[tokio::test]
    async fn raft_apply_rejects_bad_base_and_recovers_rejected_after_restart() {
        // Design §3.4 S2/R1 + §4 Dispositions: a command with a wrong
        // base_records is a committed no-op (Rejected, no WAL group),
        // its disposition survives restart, and later valid groups apply.
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let peer = RootRangePeer {
            node_id: 0,
            addr: "127.0.0.1:0".to_string(),
        };
        let (root_range, peer_server) =
            RootRange::new_raft_backed(temp_dir.path(), 0, vec![peer.clone()])
                .await
                .expect("create raft-backed root range");
        peer_server
            .initialize_cluster()
            .await
            .expect("initialize single-node root range raft");
        peer_server
            .wait_for_leader(0, Duration::from_secs(3))
            .await
            .expect("single-node root range leader");
        bootstrap(&root_range).await;

        let good = CommitRecord::new(
            TransactionId(16),
            LogicalTimestamp(20),
            vec![Mutation::CreateTable {
                table: "ledger".to_string(),
                columns: id_columns(),
            }],
        );
        // A = bootstrap only (1 record) at preparation.
        root_range
            .submit(RootRangeCommand {
                records: vec![good.clone()],
                base_records: Some(1),
            })
            .await
            .expect("submit good group at base 1");

        let bad_base = CommitRecord::new(
            TransactionId(17),
            LogicalTimestamp(21),
            vec![Mutation::CreateTable {
                table: "shadow".to_string(),
                columns: id_columns(),
            }],
        );
        let rejected = peer_server
            .raft
            .submit(RootRangeCommand {
                records: vec![bad_base],
                base_records: Some(99),
            })
            .await
            .expect("Raft commits the invalid command as a no-op");
        assert!(
            matches!(rejected, RootRangeResponse::Rejected(ref reason) if reason.contains("base_records")),
            "unexpected rejection response: {rejected:?}"
        );
        assert_eq!(
            root_range.replay().await.expect("replay after rejection"),
            with_bootstrap(&root_range, vec![good.clone()])
        );

        peer_server.shutdown().await.expect("shutdown raft");

        // Restart: R1 recomputes the rejection and matches the persisted
        // map; startup succeeds and the WAL still holds only the good group.
        let (restarted, restarted_peer) =
            RootRange::new_raft_backed(temp_dir.path(), 0, vec![peer])
                .await
                .expect("restart raft-backed root range");
        restarted_peer
            .wait_for_leader(0, Duration::from_secs(3))
            .await
            .expect("restarted leader");
        assert_eq!(
            restarted.replay().await.expect("replay after restart"),
            with_bootstrap(&restarted, vec![good.clone()])
        );

        // A following valid group at the recovered base applies cleanly.
        let second = CommitRecord::new(
            TransactionId(17),
            LogicalTimestamp(21),
            vec![Mutation::CreateTable {
                table: "shadow".to_string(),
                columns: id_columns(),
            }],
        );
        restarted
            .submit(RootRangeCommand {
                records: vec![second.clone()],
                base_records: Some(2),
            })
            .await
            .expect("submit valid group after restart");
        assert_eq!(
            restarted.replay().await.expect("final replay"),
            with_bootstrap(&restarted, vec![good, second])
        );
        restarted_peer
            .shutdown()
            .await
            .expect("shutdown restarted raft");
    }

    #[tokio::test]
    async fn raft_backed_root_range_replicates_writes_over_peer_rpc() {
        let addr_0 = reserve_loopback_addr();
        let addr_1 = reserve_loopback_addr();
        let temp_dir_0 = tempfile::tempdir().expect("create node 0 temp dir");
        let temp_dir_1 = tempfile::tempdir().expect("create node 1 temp dir");
        let peers = vec![
            RootRangePeer {
                node_id: 0,
                addr: addr_0.to_string(),
            },
            RootRangePeer {
                node_id: 1,
                addr: addr_1.to_string(),
            },
        ];
        let (root_range_0, peer_server_0) =
            RootRange::new_raft_backed(temp_dir_0.path(), 0, peers.clone())
                .await
                .expect("create node 0 raft-backed root range");
        let (root_range_1, peer_server_1) = RootRange::new_raft_backed(temp_dir_1.path(), 1, peers)
            .await
            .expect("create node 1 raft-backed root range");
        let serve_0 = tokio::spawn({
            let peer_server = peer_server_0.clone();
            async move { peer_server.serve(addr_0).await }
        });
        let serve_1 = tokio::spawn({
            let peer_server = peer_server_1.clone();
            async move { peer_server.serve(addr_1).await }
        });
        peer_server_0
            .initialize_cluster()
            .await
            .expect("initialize node 0 root range raft");
        peer_server_1
            .initialize_cluster()
            .await
            .expect("initialize node 1 root range raft");
        let leader_id = peer_server_0
            .wait_for_any_leader(Duration::from_secs(5))
            .await
            .expect("elect a root range leader");
        let writer = if leader_id == 0 {
            &root_range_0
        } else {
            &root_range_1
        };
        bootstrap(writer).await;

        let record = CommitRecord::new(
            TransactionId(18),
            LogicalTimestamp(22),
            vec![Mutation::CreateTable {
                table: "replicated_events".to_string(),
                columns: id_columns(),
            }],
        );
        writer
            .submit(RootRangeCommand {
                records: vec![record.clone()],
                base_records: None,
            })
            .await
            .expect("submit through elected root range leader");

        wait_for_replayed_records(
            &root_range_0,
            with_bootstrap(&root_range_0, vec![record.clone()]),
        )
        .await;
        wait_for_replayed_records(&root_range_1, with_bootstrap(&root_range_1, vec![record])).await;

        serve_0.abort();
        serve_1.abort();
        peer_server_0
            .shutdown()
            .await
            .expect("shutdown node 0 raft");
        peer_server_1
            .shutdown()
            .await
            .expect("shutdown node 1 raft");
    }

    async fn bootstrap(root_range: &RootRange) {
        root_range
            .ensure_bootstrapped()
            .await
            .expect("bootstrap root range");
    }

    fn with_bootstrap(root_range: &RootRange, records: Vec<CommitRecord>) -> Vec<CommitRecord> {
        let mut expected = vec![root_range.expected_bootstrap_record()];
        expected.extend(records);
        expected
    }

    fn reserve_loopback_addr() -> std::net::SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve loopback port");
        let addr = listener.local_addr().expect("read reserved loopback addr");
        drop(listener);
        addr
    }

    fn id_columns() -> Vec<ColumnDefinition> {
        vec![ColumnDefinition::primary_key("id", ColumnType::Int64)]
    }

    fn account_columns() -> Vec<ColumnDefinition> {
        vec![
            ColumnDefinition::primary_key("id", ColumnType::Int64),
            ColumnDefinition::new("name", ColumnType::Text),
        ]
    }

    fn archive_object_pointer() -> ArchiveObjectPointer {
        ArchiveObjectPointer {
            backend: ArchiveBackendKind::S3Compatible,
            bucket: "opendb-archives".to_string(),
            key: "root-range/00000004.wal".to_string(),
            content_sha256: "2222222222222222222222222222222222222222222222222222222222222222"
                .to_string(),
        }
    }

    fn recovery_artifact_pointer() -> RecoveryArtifactPointer {
        RecoveryArtifactPointer {
            artifact_kind: RecoveryArtifactKind::WalSegment,
            range_id: RangeId::ROOT,
            object: ArchiveObjectPointer {
                key: "root-range/00000005.wal".to_string(),
                ..archive_object_pointer()
            },
            format_version: 1,
            tx_id_start: TransactionId(0),
            tx_id_end: TransactionId(10),
            ts_start: LogicalTimestamp(0),
            ts_end: LogicalTimestamp(10),
            record_count: 11,
            byte_len: 4096,
            compression: CompressionKind::None,
        }
    }

    async fn wait_for_replayed_records(root_range: &RootRange, expected: Vec<CommitRecord>) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if root_range.replay().await.expect("replay root range WAL") == expected {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for replicated root range WAL"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // Inject a single interleaving in the calling task. A retry sees
    // an empty slot and other tests cannot consume this task's hook.
    tokio::task_local! {
        static AFTER_SAMPLE: std::cell::Cell<Option<futures::future::BoxFuture<'static, ()>>>;
    }

    pub(super) async fn after_sample() {
        if let Ok(Some(action)) = AFTER_SAMPLE.try_with(std::cell::Cell::take) {
            action.await;
        }
    }

    async fn rotation_node(directory: &Path) -> (Arc<RootRange>, RootRangePeerServer) {
        let (range, peer) = RootRange::new_raft_backed(
            directory,
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_owned(),
            }],
        )
        .await
        .unwrap();
        peer.initialize_cluster().await.unwrap();
        peer.wait_for_leader(0, Duration::from_secs(10))
            .await
            .unwrap();
        range.set_write_deadline(Duration::from_secs(30));
        bootstrap(&range).await;
        (range, peer)
    }

    async fn rotate_and_purge(peer: &RootRangePeerServer) {
        peer.raft
            .set_snapshot_gates(crate::raft::SnapshotGates::enabled());
        let prefix = peer.raft.published_prefix();
        let covered = prefix.last_applied.unwrap();
        peer.raft.trigger_snapshot_until(covered).await;
        assert_eq!(
            peer.raft.published_prefix().wal_generation,
            prefix.wal_generation + 1
        );
        peer.raft.trigger_purge_log(covered.index).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if peer.raft.purged_log_id_fixture().await == Some(covered) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "manual purge was not reached"
            );
            peer.raft.trigger_purge_log(covered.index).await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn fence_create(table: &str, id: u64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(id),
            LogicalTimestamp(id),
            vec![Mutation::CreateTable {
                table: table.to_owned(),
                columns: id_columns(),
            }],
        )
    }

    #[tokio::test]
    async fn replay_retries_across_rotation_and_regrowth() {
        let directory = tempfile::tempdir().unwrap();
        let (range, peer) = rotation_node(directory.path()).await;
        // A short read and a successful read with the wrong generation
        // must both restart from a fresh prefix.
        for regrow in [false, true] {
            let before = peer.raft.published_prefix();
            assert!(before.wal_len > 0);
            let gate = peer.clone();
            let action: futures::future::BoxFuture<'static, ()> = Box::pin(async move {
                rotate_and_purge(&gate).await;
                if regrow {
                    gate.raft
                        .submit(RootRangeCommand::single(fence_create("other", 2)))
                        .await
                        .unwrap();
                }
            });
            let (suffix, watermark) = AFTER_SAMPLE
                .scope(
                    std::cell::Cell::new(Some(action)),
                    range.replay_with_wal_len(),
                )
                .await
                .unwrap();
            assert_eq!(watermark.0, before.wal_generation + 1);
            if regrow {
                assert_eq!(watermark.1, before.wal_len);
                assert_eq!(suffix, vec![fence_create("other", 2)]);
            } else {
                assert_eq!(watermark.1, 0);
                assert!(suffix.is_empty());
                peer.raft
                    .submit(RootRangeCommand::single(fence_create("first", 1)))
                    .await
                    .unwrap();
            }
        }
        peer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn proposal_retries_across_rotation_with_aliased_wal_length() {
        let directory = tempfile::tempdir().unwrap();
        let (range, peer) = rotation_node(directory.path()).await;
        rotate_and_purge(&peer).await;
        let write = |name: &str, id| RootRangeCommand::single(fence_create(name, id));
        peer.raft.submit(write("first", 1)).await.unwrap();
        let old = peer.raft.published_prefix();
        let gate = peer.clone();
        let action: futures::future::BoxFuture<'static, ()> = Box::pin(async move {
            rotate_and_purge(&gate).await;
            gate.raft.submit(write("other", 2)).await.unwrap();
        });
        let proposal = AFTER_SAMPLE
            .scope(
                std::cell::Cell::new(Some(action)),
                range.begin_proposal(Duration::from_secs(30)),
            )
            .await
            .expect("the new generation must be sampled before comparing counts");
        let new = peer.raft.published_prefix();
        assert_eq!(old.wal_len, new.wal_len);
        assert_eq!(new.wal_generation, old.wal_generation + 1);
        assert_eq!(proposal.base_records(), old.records + 1);
        assert_eq!(proposal.expected_last_log_id, new.last_applied);
        assert_eq!(
            proposal.snapshot.wal_watermark(),
            (new.wal_generation, new.wal_len)
        );
        drop(proposal);
        peer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn proposal_rejects_foreign_entry_after_purge_and_rotation() {
        let directory = tempfile::tempdir().unwrap();
        let (range, peer) = rotation_node(directory.path()).await;
        let proposal = range.begin_proposal(Duration::from_secs(30)).await.unwrap();
        rotate_and_purge(&peer).await;
        let foreign = fence_create("foreign", 1);
        peer.raft
            .submit(RootRangeCommand::single(foreign.clone()))
            .await
            .unwrap();
        let before = peer.raft.sample_store_fence().await.0;
        let result = proposal.commit(vec![fence_create("shadow", 2)]).await;
        assert!(matches!(result, Err(OpenDbError::Busy(ref msg)) if msg.contains("stale")));
        assert_eq!(peer.raft.sample_store_fence().await.0, before);
        assert_eq!(range.replay().await.unwrap(), vec![foreign]);
        peer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn proposal_rejects_step_down_after_purge_and_rotation() {
        let directory = tempfile::tempdir().unwrap();
        let (range, peer) = rotation_node(directory.path()).await;
        let proposal = range.begin_proposal(Duration::from_secs(30)).await.unwrap();
        rotate_and_purge(&peer).await;
        let before = peer.raft.sample_store_fence().await.0;
        peer.raft.step_down_fixture().await;
        let result = proposal.commit(vec![fence_create("shadow", 1)]).await;
        assert!(
            matches!(result, Err(OpenDbError::NotLeader { .. })),
            "{result:?}"
        );
        assert_eq!(peer.raft.sample_store_fence().await.0, before);
        assert!(range.replay().await.unwrap().is_empty());
        peer.shutdown().await.unwrap();
    }

    /// Lot 09d fence re-run (design section 8.5): a proposal prepared
    /// before a purge + WAL rotation must still commit afterwards —
    /// its pinned snapshot Arc keeps the base valid and no stale
    /// bare-length comparison may fire. A proposal begun after the
    /// rotation samples the new watermark pair.
    #[tokio::test]
    async fn proposal_commits_across_purge_and_rotation_between_prepare_and_enqueue() {
        let directory = tempfile::tempdir().unwrap();
        let (range, peer) = rotation_node(directory.path()).await;
        let create = fence_create("rotation_fence", 1);
        range
            .begin_proposal(Duration::from_secs(3))
            .await
            .unwrap()
            .commit(vec![create])
            .await
            .unwrap();

        // Prepare a proposal, then inject snapshot + purge +
        // rotation between prepare and enqueue.
        let proposal = range.begin_proposal(Duration::from_secs(30)).await.unwrap();
        rotate_and_purge(&peer).await;

        let insert = CommitRecord::new(
            TransactionId(0),
            LogicalTimestamp(0),
            vec![Mutation::InsertRow {
                table: "rotation_fence".to_owned(),
                key: "1".to_owned(),
                values: vec![ColumnValue {
                    column: "id".to_owned(),
                    value: Value::Int64(1),
                }],
            }],
        );
        let outcome = proposal.commit(vec![insert]).await.unwrap();
        assert!(
            matches!(outcome, LeaderCommitOutcome { applied: true, .. }),
            "proposal held across rotation commits: {outcome:?}"
        );

        // A fresh proposal samples the rotated watermark pair and
        // commits against the suffix WAL.
        let proposal = range.begin_proposal(Duration::from_secs(3)).await.unwrap();
        assert_eq!(proposal.snapshot.wal_watermark().0, 2);
        let insert = CommitRecord::new(
            TransactionId(0),
            LogicalTimestamp(0),
            vec![Mutation::InsertRow {
                table: "rotation_fence".to_owned(),
                key: "2".to_owned(),
                values: vec![ColumnValue {
                    column: "id".to_owned(),
                    value: Value::Int64(2),
                }],
            }],
        );
        let outcome = proposal.commit(vec![insert]).await.unwrap();
        assert!(matches!(outcome, LeaderCommitOutcome { applied: true, .. }));
        let snapshot = range.pin_semantic_snapshot().await.unwrap();
        assert_eq!(
            snapshot.replay().count,
            4,
            "bootstrap + create + two inserts"
        );
        peer.shutdown().await.unwrap();
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn trigger_snapshot_fixture_preserves_default_install_only_gates() {
        let dir = tempfile::tempdir().unwrap();
        let (range, peer) = rotation_node(dir.path()).await;
        assert_eq!(peer.snapshot_gates_fixture(), (true, false));

        let proposal = range.begin_proposal(Duration::from_secs(3)).await.unwrap();
        let outcome = proposal
            .commit(vec![fence_create("fixture_gate_t", 1)])
            .await
            .unwrap();
        assert!(matches!(outcome, LeaderCommitOutcome { applied: true, .. }));

        peer.trigger_snapshot_fixture().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if range.wal_watermark().await.unwrap().0 >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("trigger_snapshot_fixture builds and rotates WAL to generation 2");
        assert_eq!(
            peer.snapshot_gates_fixture(),
            (true, false),
            "trigger_snapshot_fixture must not permanently enable snapshot builds"
        );

        let proposal = range.begin_proposal(Duration::from_secs(3)).await.unwrap();
        let outcome = proposal
            .commit(vec![fence_create("fixture_gate_t2", 2)])
            .await
            .unwrap();
        assert!(matches!(outcome, LeaderCommitOutcome { applied: true, .. }));
        let gen_before = range.wal_watermark().await.unwrap().0;
        peer.raft.trigger_snapshot().await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            range.wal_watermark().await.unwrap().0,
            gen_before,
            "subsequent raw trigger_snapshot must stay blocked while builds are off"
        );
        peer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn root_range_join_constructor_and_membership_wrappers_respect_boundaries() {
        // Standalone RootRange refuses add_learner and change_membership.
        let standalone_dir = tempfile::tempdir().unwrap();
        let standalone = RootRange::new(standalone_dir.path());
        assert!(
            standalone
                .add_learner(1, "127.0.0.1:7001", false)
                .await
                .is_err()
        );
        assert!(standalone.change_membership([0, 1], false).await.is_err());

        // Join mode requires non-empty existing peers and does NOT require self
        // in peers; `bootstrap_replica_node_ids` equals the existing set verbatim.
        let empty_dir = tempfile::tempdir().unwrap();
        assert!(
            RootRange::new_raft_backed_join(empty_dir.path(), 3, Vec::new())
                .await
                .is_err()
        );

        let join_dir = tempfile::tempdir().unwrap();
        let existing_peers = vec![
            RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:1".to_owned(),
            },
            RootRangePeer {
                node_id: 1,
                addr: "127.0.0.1:2".to_owned(),
            },
            RootRangePeer {
                node_id: 2,
                addr: "127.0.0.1:3".to_owned(),
            },
        ];
        let (join_range, join_peer) =
            RootRange::new_raft_backed_join(join_dir.path(), 3, existing_peers)
                .await
                .expect("join mode opens without self in peers");
        assert_eq!(join_range.bootstrap_replica_node_ids, vec![0, 1, 2]);
        assert!(
            join_peer.initialize_cluster().await.is_err(),
            "join mode refuses initialize_cluster()"
        );
        assert!(
            join_peer.ensure_leader().await.is_err(),
            "unjoined node refuses linearizable reads"
        );
        join_peer.shutdown().await.unwrap();
    }
}

// ---------------------------------------------------------------------------
// ODB-RAFT-11f acceptance tests: §10.6 matrix, crash boundaries, no-mutation
// on refusal, durable-latch binding.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod peer_tls_11f_tests {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};

    use crate::peer_tls::{
        DirSyncFailure, DurabilityStep, IdentityWriteCrashPoint, LatchWriteCrashPoint,
        MAX_PEER_ENFORCED_FILE_LEN, MAX_PEER_IDENTITY_FILE_LEN, PEER_ENFORCED_FILENAME,
        PEER_IDENTITY_FILENAME, PeerEnforcedLatchFile, PeerFleetState, PeerMemberAddress,
        PeerMembershipRecord, PeerTlsEnforceMode, PeerTlsMode, ROOT_RANGE_SUBDIR,
        StartupDecision11f, StartupDirClass, clear_durability_steps, data_dir_parent_to_sync,
        durability_steps, evaluate_startup_classification, generate_enforcement_epoch,
        read_and_validate_latch_file, reestablish_latch_durability, validate_latch_record,
        write_peer_enforced_latch_durable, write_peer_identity_durable,
        write_peer_identity_durable_with_crash,
    };
    use crate::root_range::RootRange;

    const CLUSTER: &str = "prod-cluster";
    const NODE_ID: u64 = 0;
    const NOW_MS: i64 = 1_769_904_000_000;

    /// Snapshot of a directory tree: relative path -> (is_dir, is_symlink, size,
    /// contents). Used to prove "no mutation on refusal" by comparing before
    /// and after (review r1 P1-5).
    ///
    /// Uses `symlink_metadata` (never follows symlinks, so a
    /// symlink-to-regular replacement with equal bytes is detected),
    /// propagates every read error (no `unwrap_or_default` — a silently
    /// dropped read would hide a mutation), and fails on a missing root so
    /// a missing directory cannot be confused with an empty created one.
    #[derive(Debug, PartialEq, Eq)]
    struct TreeSnapshot(BTreeMap<String, (bool, bool, u64, Vec<u8>)>);

    fn snapshot_tree(root: &Path) -> Result<TreeSnapshot, String> {
        // A missing root is an error, not an empty snapshot: the caller must
        // know the directory was never created.
        std::fs::symlink_metadata(root)
            .map_err(|err| format!("snapshot root {} is missing: {err}", root.display()))?;
        let mut map = BTreeMap::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let entries = std::fs::read_dir(&dir)
                .map_err(|err| format!("snapshot read_dir {}: {err}", dir.display()))?;
            for entry in entries {
                let entry =
                    entry.map_err(|err| format!("snapshot entry in {}: {err}", dir.display()))?;
                let path = entry.path();
                let rel = path
                    .strip_prefix(root)
                    .map(|p| p.to_string_lossy().into_owned())
                    .map_err(|err| format!("snapshot strip_prefix {}: {err}", path.display()))?;
                // symlink_metadata: never follows symlinks (review r1 P1-5).
                let meta = std::fs::symlink_metadata(&path)
                    .map_err(|err| format!("snapshot metadata {}: {err}", path.display()))?;
                let ft = meta.file_type();
                if ft.is_symlink() {
                    let target = std::fs::read_link(&path)
                        .map_err(|err| format!("snapshot read_link {}: {err}", path.display()))?;
                    map.insert(
                        rel,
                        (
                            false,
                            true,
                            meta.len(),
                            target.to_string_lossy().as_bytes().to_vec(),
                        ),
                    );
                } else if ft.is_dir() {
                    map.insert(rel, (true, false, 0, Vec::new()));
                    stack.push(path);
                } else {
                    // Propagate read errors: a dropped read would hide a mutation.
                    let contents = std::fs::read(&path)
                        .map_err(|err| format!("snapshot read {}: {err}", path.display()))?;
                    map.insert(rel, (false, false, meta.len(), contents));
                }
            }
        }
        Ok(TreeSnapshot(map))
    }

    fn latch_path(data_dir: &Path) -> PathBuf {
        data_dir
            .join(ROOT_RANGE_SUBDIR)
            .join(PEER_ENFORCED_FILENAME)
    }

    fn identity_path(data_dir: &Path) -> PathBuf {
        data_dir
            .join(ROOT_RANGE_SUBDIR)
            .join(PEER_IDENTITY_FILENAME)
    }

    fn write_identity(data_dir: &Path, cluster: &str, node_id: u64) {
        let rr = data_dir.join(ROOT_RANGE_SUBDIR);
        std::fs::create_dir_all(&rr).expect("create root-range");
        let json = serde_json::to_vec(&crate::peer_tls::PeerIdentityFile {
            cluster: cluster.to_owned(),
            node_id,
        })
        .expect("serialize identity");
        std::fs::write(rr.join(PEER_IDENTITY_FILENAME), json).expect("write identity");
    }

    fn write_raft_state(data_dir: &Path) {
        let rr = data_dir.join(ROOT_RANGE_SUBDIR);
        std::fs::create_dir_all(&rr).expect("create root-range");
        std::fs::write(rr.join("raft-state.json"), b"{}").expect("write raft state");
    }

    fn sample_latch(cluster: &str, node_id: u64) -> PeerEnforcedLatchFile {
        PeerEnforcedLatchFile {
            enforced: true,
            cluster: cluster.to_owned(),
            node_id,
            enforcement_epoch: generate_enforcement_epoch(),
            enforced_at_unix_ms: NOW_MS,
            fleet: PeerFleetState::Unconfirmed {},
        }
    }

    fn write_latch(data_dir: &Path, latch: &PeerEnforcedLatchFile) {
        let rr = data_dir.join(ROOT_RANGE_SUBDIR);
        std::fs::create_dir_all(&rr).expect("create root-range");
        let json = serde_json::to_vec_pretty(latch).expect("serialize latch");
        std::fs::write(rr.join(PEER_ENFORCED_FILENAME), json).expect("write latch");
    }

    fn classify(
        data_dir: &Path,
        mode: PeerTlsMode,
        enforce: PeerTlsEnforceMode,
    ) -> Result<crate::peer_tls::StartupClassification11f, String> {
        evaluate_startup_classification(data_dir, mode, enforce, NODE_ID, Some(CLUSTER), NOW_MS)
    }

    // -- §10.6 matrix: every row x every column ------------------------------

    /// §7 / review r1 P1-3: `expected_cluster` presence and DNS-1123 validity
    /// are refused inside the evaluator, before any `Ok` row, so the caller
    /// never reaches a mutation (temp-file cleanup, identity/latch write).
    #[test]
    fn expected_cluster_validated_before_any_ok_row() {
        let tmp = tempfile::tempdir().expect("tempdir");

        // Missing cluster: refused in permissive and strict on rows that
        // would otherwise return Ok (Empty, RaftStateOnly, identity rows).
        let empty = tmp.path().join("missing-empty");
        for mode in [PeerTlsMode::Permissive, PeerTlsMode::Strict] {
            let err = evaluate_startup_classification(
                &empty,
                mode,
                PeerTlsEnforceMode::Confirmed,
                NODE_ID,
                None,
                NOW_MS,
            )
            .expect_err("missing cluster refused");
            assert!(
                err.contains("OPENDB_CLUSTER_NAME is required"),
                "error names the missing setting in {mode}: {err}"
            );
        }
        // `off` does not require the cluster (§10.6: "must match if set").
        let c = evaluate_startup_classification(
            &empty,
            PeerTlsMode::Off,
            PeerTlsEnforceMode::Confirmed,
            NODE_ID,
            None,
            NOW_MS,
        )
        .expect("off proceeds without a cluster");
        assert_eq!(c.decision, StartupDecision11f::Proceed);

        let raft_only = tmp.path().join("missing-raft");
        write_raft_state(&raft_only);
        for mode in [PeerTlsMode::Permissive, PeerTlsMode::Strict] {
            for enforce in [PeerTlsEnforceMode::Confirmed, PeerTlsEnforceMode::Immediate] {
                assert!(
                    evaluate_startup_classification(
                        &raft_only, mode, enforce, NODE_ID, None, NOW_MS,
                    )
                    .is_err(),
                    "missing cluster refused in {mode}/{enforce} on RaftStateOnly"
                );
            }
        }

        let id_only = tmp.path().join("missing-id");
        write_identity(&id_only, CLUSTER, NODE_ID);
        for mode in [PeerTlsMode::Permissive, PeerTlsMode::Strict] {
            assert!(
                evaluate_startup_classification(
                    &id_only,
                    mode,
                    PeerTlsEnforceMode::Confirmed,
                    NODE_ID,
                    None,
                    NOW_MS,
                )
                .is_err(),
                "missing cluster refused in {mode} on IdentityOnly"
            );
        }

        // Invalid DNS-1123 cluster: refused before any Ok row.
        for bad in [
            "Invalid_Cluster",
            "-leading-dash",
            "trailing-dash-",
            "a..b",
            "",
        ] {
            let dir = tmp.path().join(format!("bad-{}", bad.len()));
            let err = evaluate_startup_classification(
                &dir,
                PeerTlsMode::Permissive,
                PeerTlsEnforceMode::Confirmed,
                NODE_ID,
                Some(bad),
                NOW_MS,
            )
            .expect_err("invalid cluster refused");
            assert!(
                err.contains("DNS-1123"),
                "error names the DNS-1123 rule for {bad:?}: {err}"
            );
            let err = evaluate_startup_classification(
                &dir,
                PeerTlsMode::Strict,
                PeerTlsEnforceMode::Confirmed,
                NODE_ID,
                Some(bad),
                NOW_MS,
            )
            .expect_err("invalid cluster refused in strict");
            assert!(
                err.contains("DNS-1123"),
                "strict names DNS-1123 for {bad:?}: {err}"
            );
        }

        // The refusal happens before any mutation: a directory with a stale
        // temp file keeps it when the cluster is missing (the harness must
        // not reach cleanup_stale_peer_temp_files).
        let dir = tmp.path().join("no-mutation");
        let rr = dir.join(ROOT_RANGE_SUBDIR);
        std::fs::create_dir_all(&rr).expect("create root-range");
        std::fs::write(rr.join("peer-identity.json.tmp"), b"stale").expect("stale temp");
        let before = snapshot_tree(&dir).expect("snapshot before");
        assert!(
            RootRange::classify_startup_11f(
                &dir,
                PeerTlsMode::Permissive,
                PeerTlsEnforceMode::Confirmed,
                NODE_ID,
                None,
                NOW_MS,
                LatchWriteCrashPoint::None,
                IdentityWriteCrashPoint::None,
                DirSyncFailure::None,
            )
            .is_err(),
            "harness refuses a missing cluster"
        );
        assert_eq!(
            before,
            snapshot_tree(&dir).expect("snapshot after"),
            "missing-cluster refusal mutates nothing (no temp-file cleanup)"
        );
        assert!(
            rr.join("peer-identity.json.tmp").exists(),
            "stale temp file kept on the refusal path"
        );
    }

    #[test]
    fn section_10_6_row_empty_all_columns() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("empty");

        // off: as today (proceed, nothing written).
        let c = classify(&dir, PeerTlsMode::Off, PeerTlsEnforceMode::Confirmed).expect("off");
        assert_eq!(c.dir_class, StartupDirClass::Empty);
        assert_eq!(c.decision, StartupDecision11f::Proceed);
        assert!(!c.bind_requires_durable_latch);

        // permissive: write identity durably, proceed.
        let c = classify(&dir, PeerTlsMode::Permissive, PeerTlsEnforceMode::Confirmed)
            .expect("permissive");
        assert_eq!(c.decision, StartupDecision11f::WriteIdentity);
        assert!(c.latch_to_write.is_none());

        // strict: write identity, then the latch (fresh path); unbound until durable.
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed).expect("strict");
        assert_eq!(c.decision, StartupDecision11f::WriteIdentityThenLatch);
        assert!(c.bind_requires_durable_latch);
        let latch = c.latch_to_write.expect("latch record");
        assert!(latch.enforced);
        assert_eq!(latch.cluster, CLUSTER);
        assert_eq!(latch.node_id, NODE_ID);
        assert_eq!(latch.fleet, PeerFleetState::Unconfirmed {});
        assert!(!latch.enforcement_epoch.is_empty());
    }

    #[test]
    fn section_10_6_row_identity_only_all_columns() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("id-only");
        write_identity(&dir, CLUSTER, NODE_ID);

        // off: start; identity kept (and checked).
        let c = classify(&dir, PeerTlsMode::Off, PeerTlsEnforceMode::Confirmed).expect("off");
        assert_eq!(c.decision, StartupDecision11f::Proceed);

        // permissive: proceed.
        let c = classify(&dir, PeerTlsMode::Permissive, PeerTlsEnforceMode::Confirmed)
            .expect("permissive");
        assert_eq!(c.decision, StartupDecision11f::Proceed);

        // strict: as fresh — write the latch; unbound until durable.
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed).expect("strict");
        assert_eq!(c.decision, StartupDecision11f::WriteLatch);
        assert!(c.bind_requires_durable_latch);
        assert!(c.latch_to_write.is_some());

        // "Checked": node ID must match; cluster must match if set.
        assert!(
            evaluate_startup_classification(
                &dir,
                PeerTlsMode::Off,
                PeerTlsEnforceMode::Confirmed,
                99,
                Some(CLUSTER),
                NOW_MS
            )
            .is_err(),
            "node_id mismatch refused in off"
        );
        assert!(
            evaluate_startup_classification(
                &dir,
                PeerTlsMode::Off,
                PeerTlsEnforceMode::Confirmed,
                NODE_ID,
                Some("other-cluster"),
                NOW_MS
            )
            .is_err(),
            "cluster mismatch refused in off when set"
        );
    }

    #[test]
    fn section_10_6_row_identity_and_latch_no_raft_state_all_columns() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("id-latch");
        write_identity(&dir, CLUSTER, NODE_ID);
        write_latch(&dir, &sample_latch(CLUSTER, NODE_ID));

        // off: refuse.
        assert!(classify(&dir, PeerTlsMode::Off, PeerTlsEnforceMode::Confirmed).is_err());
        // permissive: refuse.
        assert!(classify(&dir, PeerTlsMode::Permissive, PeerTlsEnforceMode::Confirmed).is_err());
        // strict: proceed as an enforcing empty node.
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed).expect("strict");
        assert!(
            matches!(c.decision, StartupDecision11f::ProceedEnforcing(_)),
            "strict proceeds as enforcing empty node"
        );
        assert!(c.bind_requires_durable_latch);
    }

    #[test]
    fn section_10_6_row_raft_state_no_identity_no_latch_all_columns() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("raft-only");
        write_raft_state(&dir);

        // off: as today; nothing written.
        let c = classify(&dir, PeerTlsMode::Off, PeerTlsEnforceMode::Confirmed).expect("off");
        assert_eq!(c.decision, StartupDecision11f::Proceed);
        assert!(!identity_path(&dir).exists(), "off writes nothing");

        // permissive: legacy adoption — write identity from settings, proceed.
        let c = classify(&dir, PeerTlsMode::Permissive, PeerTlsEnforceMode::Confirmed)
            .expect("permissive");
        assert_eq!(c.decision, StartupDecision11f::AdoptLegacyIdentity);

        // strict (confirmed): refuse.
        assert!(
            classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed).is_err(),
            "strict refuses a legacy directory without immediate"
        );
        // strict + immediate (coordinated start): adopts and latches.
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Immediate)
            .expect("strict immediate");
        assert_eq!(c.decision, StartupDecision11f::AdoptLegacyIdentityThenLatch);
        assert!(c.bind_requires_durable_latch);
        assert!(c.latch_to_write.is_some());
    }

    #[test]
    fn section_10_6_row_raft_state_and_identity_all_columns() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("raft-id");
        write_identity(&dir, CLUSTER, NODE_ID);
        write_raft_state(&dir);

        // off: start; identity kept and checked.
        let c = classify(&dir, PeerTlsMode::Off, PeerTlsEnforceMode::Confirmed).expect("off");
        assert_eq!(c.decision, StartupDecision11f::Proceed);

        // permissive: proceed.
        let c = classify(&dir, PeerTlsMode::Permissive, PeerTlsEnforceMode::Confirmed)
            .expect("permissive");
        assert_eq!(c.decision, StartupDecision11f::Proceed);

        // strict (confirmed): phase 2 — proceed unlatched, no bind requirement.
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed).expect("strict");
        assert_eq!(c.decision, StartupDecision11f::ProceedPhase2Unlatched);
        assert!(!c.bind_requires_durable_latch);
        assert!(c.latch_to_write.is_none());

        // strict + immediate: write the latch now.
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Immediate)
            .expect("strict immediate");
        assert_eq!(c.decision, StartupDecision11f::WriteLatchImmediate);
        assert!(c.bind_requires_durable_latch);
        assert!(c.latch_to_write.is_some());
    }

    #[test]
    fn section_10_6_row_raft_state_identity_and_latch_all_columns() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("raft-id-latch");
        write_identity(&dir, CLUSTER, NODE_ID);
        write_raft_state(&dir);
        write_latch(&dir, &sample_latch(CLUSTER, NODE_ID));

        // off: refuse.
        assert!(classify(&dir, PeerTlsMode::Off, PeerTlsEnforceMode::Confirmed).is_err());
        // permissive: refuse.
        assert!(classify(&dir, PeerTlsMode::Permissive, PeerTlsEnforceMode::Confirmed).is_err());
        // strict: enforcing.
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed).expect("strict");
        assert!(
            matches!(c.decision, StartupDecision11f::ProceedEnforcing(_)),
            "strict is enforcing"
        );
        assert!(
            c.bind_requires_durable_latch,
            "enforcing startup binds only on a durable latch (review r1 P2-4)"
        );
    }

    #[test]
    fn section_10_6_row_last_refusals_all_columns() {
        let tmp = tempfile::tempdir().expect("tempdir");

        // Latch without identity: refuse in all columns.
        let latch_only = tmp.path().join("latch-only");
        let rr = latch_only.join(ROOT_RANGE_SUBDIR);
        std::fs::create_dir_all(&rr).expect("create root-range");
        std::fs::write(
            rr.join(PEER_ENFORCED_FILENAME),
            serde_json::to_vec_pretty(&sample_latch(CLUSTER, NODE_ID)).expect("serialize"),
        )
        .expect("write latch");
        for mode in [
            PeerTlsMode::Off,
            PeerTlsMode::Permissive,
            PeerTlsMode::Strict,
        ] {
            assert!(
                classify(&latch_only, mode, PeerTlsEnforceMode::Confirmed).is_err(),
                "latch without identity refused in {mode}"
            );
        }

        // Identity that fails strict decoding: refuse in all columns.
        let bad_id = tmp.path().join("bad-id");
        let rr = bad_id.join(ROOT_RANGE_SUBDIR);
        std::fs::create_dir_all(&rr).expect("create root-range");
        std::fs::write(
            rr.join(PEER_IDENTITY_FILENAME),
            br#"{"cluster":"prod-cluster","node_id":0,"extra":1}"#,
        )
        .expect("write bad identity");
        for mode in [
            PeerTlsMode::Off,
            PeerTlsMode::Permissive,
            PeerTlsMode::Strict,
        ] {
            assert!(
                classify(&bad_id, mode, PeerTlsEnforceMode::Confirmed).is_err(),
                "malformed identity refused in {mode}"
            );
        }

        // Oversized identity: refuse.
        std::fs::write(rr.join(PEER_IDENTITY_FILENAME), vec![b'x'; 5000]).expect("oversized");
        for mode in [
            PeerTlsMode::Off,
            PeerTlsMode::Permissive,
            PeerTlsMode::Strict,
        ] {
            assert!(
                classify(&bad_id, mode, PeerTlsEnforceMode::Confirmed).is_err(),
                "oversized identity refused in {mode}"
            );
        }

        // Identity that is not a regular file (directory): refuse.
        let dir_id = tmp.path().join("dir-id");
        let rr = dir_id.join(ROOT_RANGE_SUBDIR);
        std::fs::create_dir_all(rr.join(PEER_IDENTITY_FILENAME)).expect("identity as directory");
        for mode in [
            PeerTlsMode::Off,
            PeerTlsMode::Permissive,
            PeerTlsMode::Strict,
        ] {
            assert!(
                classify(&dir_id, mode, PeerTlsEnforceMode::Confirmed).is_err(),
                "non-regular identity refused in {mode}"
            );
        }

        // Latch that fails strict decoding: refuse in all columns.
        let bad_latch = tmp.path().join("bad-latch");
        write_identity(&bad_latch, CLUSTER, NODE_ID);
        let rr = bad_latch.join(ROOT_RANGE_SUBDIR);
        std::fs::write(rr.join(PEER_ENFORCED_FILENAME), b"not json").expect("write bad latch");
        for mode in [
            PeerTlsMode::Off,
            PeerTlsMode::Permissive,
            PeerTlsMode::Strict,
        ] {
            assert!(
                classify(&bad_latch, mode, PeerTlsEnforceMode::Confirmed).is_err(),
                "malformed latch refused in {mode}"
            );
        }

        // Latch naming another cluster: refuse in all columns.
        let foreign = tmp.path().join("foreign-latch");
        write_identity(&foreign, CLUSTER, NODE_ID);
        write_latch(&foreign, &sample_latch("other-cluster", NODE_ID));
        for mode in [
            PeerTlsMode::Off,
            PeerTlsMode::Permissive,
            PeerTlsMode::Strict,
        ] {
            assert!(
                classify(&foreign, mode, PeerTlsEnforceMode::Confirmed).is_err(),
                "latch naming another cluster refused in {mode}"
            );
        }

        // Latch naming another node: refuse in all columns.
        let foreign_node = tmp.path().join("foreign-node-latch");
        write_identity(&foreign_node, CLUSTER, NODE_ID);
        write_latch(&foreign_node, &sample_latch(CLUSTER, 99));
        for mode in [
            PeerTlsMode::Off,
            PeerTlsMode::Permissive,
            PeerTlsMode::Strict,
        ] {
            assert!(
                classify(&foreign_node, mode, PeerTlsEnforceMode::Confirmed).is_err(),
                "latch naming another node refused in {mode}"
            );
        }

        // Identity naming another cluster/node: refuse in all columns.
        let foreign_id = tmp.path().join("foreign-id");
        write_identity(&foreign_id, "other-cluster", NODE_ID);
        for mode in [
            PeerTlsMode::Off,
            PeerTlsMode::Permissive,
            PeerTlsMode::Strict,
        ] {
            assert!(
                classify(&foreign_id, mode, PeerTlsEnforceMode::Confirmed).is_err(),
                "identity naming another cluster refused in {mode}"
            );
        }
    }

    // -- No mutation on refusal ------------------------------------------------

    #[test]
    fn refusal_mutates_nothing_tree_compared_before_and_after() {
        let tmp = tempfile::tempdir().expect("tempdir");

        // Build a directory that must be refused in every mode: latch without
        // identity, plus a stale temp file and Raft state to make the tree
        // non-trivial.
        let dir = tmp.path().join("refused");
        let rr = dir.join(ROOT_RANGE_SUBDIR);
        std::fs::create_dir_all(&rr).expect("create root-range");
        std::fs::write(rr.join("raft-state.json"), b"{}").expect("raft state");
        std::fs::write(
            rr.join(PEER_ENFORCED_FILENAME),
            serde_json::to_vec_pretty(&sample_latch(CLUSTER, NODE_ID)).expect("serialize"),
        )
        .expect("write latch");
        std::fs::write(rr.join("peer-identity.json.tmp"), b"stale").expect("stale temp");
        std::fs::write(rr.join("peer-tls-enforced.json.tmp"), b"stale").expect("stale temp");

        let before = snapshot_tree(&dir).expect("snapshot before");
        for mode in [
            PeerTlsMode::Off,
            PeerTlsMode::Permissive,
            PeerTlsMode::Strict,
        ] {
            for enforce in [PeerTlsEnforceMode::Confirmed, PeerTlsEnforceMode::Immediate] {
                assert!(
                    classify(&dir, mode, enforce).is_err(),
                    "refused in {mode}/{enforce}"
                );
                let after = snapshot_tree(&dir).expect("snapshot after");
                assert_eq!(
                    before, after,
                    "refusal in {mode}/{enforce} must not mutate the directory tree"
                );
            }
        }

        // Also via the internal harness: refusal mutates nothing.
        let before = snapshot_tree(&dir).expect("snapshot before");
        assert!(
            RootRange::classify_startup_11f(
                &dir,
                PeerTlsMode::Strict,
                PeerTlsEnforceMode::Confirmed,
                NODE_ID,
                Some(CLUSTER),
                NOW_MS,
                LatchWriteCrashPoint::None,
                IdentityWriteCrashPoint::None,
                DirSyncFailure::None,
            )
            .is_err()
        );
        assert_eq!(
            before,
            snapshot_tree(&dir).expect("snapshot after"),
            "harness refusal must not mutate the directory tree"
        );

        // A malformed-identity directory refused in strict+immediate too.
        let bad = tmp.path().join("bad");
        let rr = bad.join(ROOT_RANGE_SUBDIR);
        std::fs::create_dir_all(&rr).expect("create root-range");
        std::fs::write(rr.join(PEER_IDENTITY_FILENAME), b"garbage").expect("bad identity");
        std::fs::write(rr.join("raft-state.json"), b"{}").expect("raft state");
        let before = snapshot_tree(&bad).expect("snapshot before");
        for mode in [
            PeerTlsMode::Off,
            PeerTlsMode::Permissive,
            PeerTlsMode::Strict,
        ] {
            for enforce in [PeerTlsEnforceMode::Confirmed, PeerTlsEnforceMode::Immediate] {
                assert!(classify(&bad, mode, enforce).is_err());
                assert_eq!(
                    before,
                    snapshot_tree(&bad).expect("snapshot after"),
                    "no mutation on refusal"
                );
            }
        }
    }

    /// Review r1 P1-5: no-mutation coverage for EVERY refusal row of §10.6,
    /// each driven through `RootRange::classify_startup_11f` (the real
    /// startup harness, not just the pure evaluator), with the tree
    /// snapshotted before and after via the hardened `snapshot_tree`
    /// (symlink_metadata, error-propagating, missing-root-distinct).
    #[test]
    fn every_refusal_row_mutates_nothing_through_the_harness() {
        let tmp = tempfile::tempdir().expect("tempdir");

        // Helper: assert the harness refuses and the tree is untouched.
        let assert_refusal_preserves_tree = |dir: &Path, label: &str| {
            let before = snapshot_tree(dir).expect("snapshot before");
            for mode in [
                PeerTlsMode::Off,
                PeerTlsMode::Permissive,
                PeerTlsMode::Strict,
            ] {
                for enforce in [PeerTlsEnforceMode::Confirmed, PeerTlsEnforceMode::Immediate] {
                    let result = RootRange::classify_startup_11f(
                        dir,
                        mode,
                        enforce,
                        NODE_ID,
                        Some(CLUSTER),
                        NOW_MS,
                        LatchWriteCrashPoint::None,
                        IdentityWriteCrashPoint::None,
                        DirSyncFailure::None,
                    );
                    assert!(
                        result.is_err(),
                        "{label}: refused in {mode}/{enforce} through the harness"
                    );
                    let after = snapshot_tree(dir).expect("snapshot after");
                    assert_eq!(
                        before, after,
                        "{label}: refusal in {mode}/{enforce} mutated the tree"
                    );
                }
            }
        };

        // Row 3 (identity and latch, no Raft state): off/permissive refuse.
        // Strict proceeds, so only off/permissive are refusal columns here;
        // the harness call for strict would mutate (none — it proceeds
        // enforcing without writing), so we test off/permissive explicitly.
        {
            let dir = tmp.path().join("row3");
            write_identity(&dir, CLUSTER, NODE_ID);
            write_latch(&dir, &sample_latch(CLUSTER, NODE_ID));
            let before = snapshot_tree(&dir).expect("snapshot before");
            for mode in [PeerTlsMode::Off, PeerTlsMode::Permissive] {
                for enforce in [PeerTlsEnforceMode::Confirmed, PeerTlsEnforceMode::Immediate] {
                    assert!(
                        RootRange::classify_startup_11f(
                            &dir,
                            mode,
                            enforce,
                            NODE_ID,
                            Some(CLUSTER),
                            NOW_MS,
                            LatchWriteCrashPoint::None,
                            IdentityWriteCrashPoint::None,
                            DirSyncFailure::None,
                        )
                        .is_err(),
                        "row 3 refused in {mode}/{enforce}"
                    );
                    assert_eq!(
                        before,
                        snapshot_tree(&dir).expect("snapshot after"),
                        "row 3 refusal in {mode}/{enforce} mutated the tree"
                    );
                }
            }
        }

        // Row 4 (Raft state, no identity, no latch): strict/confirmed refuses.
        {
            let dir = tmp.path().join("row4");
            write_raft_state(&dir);
            let before = snapshot_tree(&dir).expect("snapshot before");
            assert!(
                RootRange::classify_startup_11f(
                    &dir,
                    PeerTlsMode::Strict,
                    PeerTlsEnforceMode::Confirmed,
                    NODE_ID,
                    Some(CLUSTER),
                    NOW_MS,
                    LatchWriteCrashPoint::None,
                    IdentityWriteCrashPoint::None,
                    DirSyncFailure::None,
                )
                .is_err(),
                "row 4 strict/confirmed refused"
            );
            assert_eq!(
                before,
                snapshot_tree(&dir).expect("snapshot after"),
                "row 4 strict/confirmed refusal mutated the tree"
            );
        }

        // Row 6 (Raft state, identity and latch): off/permissive refuse.
        {
            let dir = tmp.path().join("row6");
            write_identity(&dir, CLUSTER, NODE_ID);
            write_raft_state(&dir);
            write_latch(&dir, &sample_latch(CLUSTER, NODE_ID));
            let before = snapshot_tree(&dir).expect("snapshot before");
            for mode in [PeerTlsMode::Off, PeerTlsMode::Permissive] {
                for enforce in [PeerTlsEnforceMode::Confirmed, PeerTlsEnforceMode::Immediate] {
                    assert!(
                        RootRange::classify_startup_11f(
                            &dir,
                            mode,
                            enforce,
                            NODE_ID,
                            Some(CLUSTER),
                            NOW_MS,
                            LatchWriteCrashPoint::None,
                            IdentityWriteCrashPoint::None,
                            DirSyncFailure::None,
                        )
                        .is_err(),
                        "row 6 refused in {mode}/{enforce}"
                    );
                    assert_eq!(
                        before,
                        snapshot_tree(&dir).expect("snapshot after"),
                        "row 6 refusal in {mode}/{enforce} mutated the tree"
                    );
                }
            }
        }

        // Row 7 variants — every one refused in ALL columns:
        // latch without identity.
        {
            let dir = tmp.path().join("row7-latch-only");
            let rr = dir.join(ROOT_RANGE_SUBDIR);
            std::fs::create_dir_all(&rr).expect("create root-range");
            write_latch(&dir, &sample_latch(CLUSTER, NODE_ID));
            assert_refusal_preserves_tree(&dir, "row7 latch-without-identity");
        }

        // Identity failing strict decoding.
        {
            let dir = tmp.path().join("row7-bad-identity");
            let rr = dir.join(ROOT_RANGE_SUBDIR);
            std::fs::create_dir_all(&rr).expect("create root-range");
            std::fs::write(
                rr.join(PEER_IDENTITY_FILENAME),
                br#"{"cluster":"prod-cluster","node_id":0,"extra":1}"#,
            )
            .expect("write bad identity");
            assert_refusal_preserves_tree(&dir, "row7 malformed-identity");
        }

        // Latch failing strict decoding.
        {
            let dir = tmp.path().join("row7-bad-latch");
            write_identity(&dir, CLUSTER, NODE_ID);
            let rr = dir.join(ROOT_RANGE_SUBDIR);
            std::fs::write(rr.join(PEER_ENFORCED_FILENAME), b"not json").expect("bad latch");
            assert_refusal_preserves_tree(&dir, "row7 malformed-latch");
        }

        // Oversized identity.
        {
            let dir = tmp.path().join("row7-oversized-identity");
            let rr = dir.join(ROOT_RANGE_SUBDIR);
            std::fs::create_dir_all(&rr).expect("create root-range");
            std::fs::write(rr.join(PEER_IDENTITY_FILENAME), vec![b'x'; 5000])
                .expect("oversized identity");
            assert_refusal_preserves_tree(&dir, "row7 oversized-identity");
        }

        // Oversized latch.
        {
            let dir = tmp.path().join("row7-oversized-latch");
            write_identity(&dir, CLUSTER, NODE_ID);
            let rr = dir.join(ROOT_RANGE_SUBDIR);
            std::fs::write(rr.join(PEER_ENFORCED_FILENAME), vec![b'x'; 5000])
                .expect("oversized latch");
            assert_refusal_preserves_tree(&dir, "row7 oversized-latch");
        }

        // Non-regular identity (directory).
        {
            let dir = tmp.path().join("row7-nonregular-identity");
            let rr = dir.join(ROOT_RANGE_SUBDIR);
            std::fs::create_dir_all(rr.join(PEER_IDENTITY_FILENAME))
                .expect("identity as directory");
            assert_refusal_preserves_tree(&dir, "row7 non-regular-identity");
        }

        // Non-regular latch (directory).
        {
            let dir = tmp.path().join("row7-nonregular-latch");
            write_identity(&dir, CLUSTER, NODE_ID);
            let rr = dir.join(ROOT_RANGE_SUBDIR);
            std::fs::create_dir_all(rr.join(PEER_ENFORCED_FILENAME)).expect("latch as directory");
            assert_refusal_preserves_tree(&dir, "row7 non-regular-latch");
        }

        // Symlink identity (Unix only).
        #[cfg(unix)]
        {
            let dir = tmp.path().join("row7-symlink-identity");
            let rr = dir.join(ROOT_RANGE_SUBDIR);
            std::fs::create_dir_all(&rr).expect("create root-range");
            let target = tmp.path().join("elsewhere-identity.json");
            std::fs::write(&target, br#"{"cluster":"prod-cluster","node_id":0}"#)
                .expect("write target");
            std::os::unix::fs::symlink(&target, rr.join(PEER_IDENTITY_FILENAME))
                .expect("symlink identity");
            assert_refusal_preserves_tree(&dir, "row7 symlink-identity");
        }

        // Symlink latch (Unix only).
        #[cfg(unix)]
        {
            let dir = tmp.path().join("row7-symlink-latch");
            write_identity(&dir, CLUSTER, NODE_ID);
            let rr = dir.join(ROOT_RANGE_SUBDIR);
            let target = tmp.path().join("elsewhere-latch.json");
            std::fs::write(
                &target,
                serde_json::to_vec_pretty(&sample_latch(CLUSTER, NODE_ID)).expect("serialize"),
            )
            .expect("write target");
            std::os::unix::fs::symlink(&target, rr.join(PEER_ENFORCED_FILENAME))
                .expect("symlink latch");
            assert_refusal_preserves_tree(&dir, "row7 symlink-latch");
        }

        // Identity naming another cluster.
        {
            let dir = tmp.path().join("row7-foreign-cluster-identity");
            write_identity(&dir, "other-cluster", NODE_ID);
            assert_refusal_preserves_tree(&dir, "row7 foreign-cluster-identity");
        }

        // Identity naming another node.
        {
            let dir = tmp.path().join("row7-foreign-node-identity");
            write_identity(&dir, CLUSTER, 99);
            assert_refusal_preserves_tree(&dir, "row7 foreign-node-identity");
        }

        // Latch naming another cluster.
        {
            let dir = tmp.path().join("row7-foreign-cluster-latch");
            write_identity(&dir, CLUSTER, NODE_ID);
            write_latch(&dir, &sample_latch("other-cluster", NODE_ID));
            assert_refusal_preserves_tree(&dir, "row7 foreign-cluster-latch");
        }

        // Latch naming another node.
        {
            let dir = tmp.path().join("row7-foreign-node-latch");
            write_identity(&dir, CLUSTER, NODE_ID);
            write_latch(&dir, &sample_latch(CLUSTER, 99));
            assert_refusal_preserves_tree(&dir, "row7 foreign-node-latch");
        }

        // Latch with enforced=false.
        {
            let dir = tmp.path().join("row7-enforced-false-latch");
            write_identity(&dir, CLUSTER, NODE_ID);
            let mut latch = sample_latch(CLUSTER, NODE_ID);
            latch.enforced = false;
            write_latch(&dir, &latch);
            assert_refusal_preserves_tree(&dir, "row7 enforced-false-latch");
        }

        // Latch with a bad enforcement_epoch.
        {
            let dir = tmp.path().join("row7-bad-epoch-latch");
            write_identity(&dir, CLUSTER, NODE_ID);
            let mut latch = sample_latch(CLUSTER, NODE_ID);
            latch.enforcement_epoch = "NOT-HEX!".to_owned();
            write_latch(&dir, &latch);
            assert_refusal_preserves_tree(&dir, "row7 bad-epoch-latch");
        }

        // snapshot_tree itself: a missing root is an error, not an empty
        // snapshot (review r1 P1-5: distinguish missing from empty).
        let missing = tmp.path().join("does-not-exist");
        assert!(
            snapshot_tree(&missing).is_err(),
            "snapshot_tree fails on a missing root"
        );
        let empty = tmp.path().join("empty-root");
        std::fs::create_dir_all(&empty).expect("create empty root");
        let snap = snapshot_tree(&empty).expect("snapshot empty root");
        assert!(
            snap.0.is_empty(),
            "snapshot_tree of an empty root is an empty map, distinct from a missing root"
        );
    }

    // -- Crash boundaries: both disk images at every boundary ------------------
    //
    // Review r1 P1-2: the harness drives the durable writers themselves at
    // every boundary (directory creation, temp create/write/sync, install,
    // directory syncs), asserts the exact durability-step sequence each write
    // performed (so removing a step makes the test fail), and treats crash
    // and restart as SEPARATE invocations of `classify_startup_11f`, exactly
    // as a power loss separates them.

    /// Every crash boundary of the latch write, starting from an empty
    /// directory: the write is interrupted, then restart classification must
    /// handle the exact disk image left behind. Both images at `AfterRename`
    /// (entry present, entry absent) are exercised through separate restart
    /// invocations.
    #[test]
    fn latch_write_crash_boundaries_classify_correctly_on_restart() {
        let boundaries = [
            LatchWriteCrashPoint::AfterDirCreate,
            LatchWriteCrashPoint::AfterTempCreate,
            LatchWriteCrashPoint::AfterTempWrite,
            LatchWriteCrashPoint::AfterTempSync,
            LatchWriteCrashPoint::AfterRename,
            LatchWriteCrashPoint::AfterDirSync,
        ];

        for boundary in boundaries {
            let tmp = tempfile::tempdir().expect("tempdir");
            let dir = tmp.path().join("crash");
            let latch = sample_latch(CLUSTER, NODE_ID);

            clear_durability_steps();
            let outcome =
                write_peer_enforced_latch_durable(&dir, &latch, boundary, DirSyncFailure::None)
                    .expect_err("crash");
            let steps = durability_steps();
            let entry_present = latch_path(&dir).exists();
            assert_eq!(
                outcome.entry_present, entry_present,
                "outcome.entry_present matches disk at {boundary:?}"
            );

            match boundary {
                // Directory-creation boundary: root-range created, no sync
                // yet; no latch entry. The step log proves the create ran and
                // that NO directory sync followed (removing the create or
                // adding an early sync changes the log and fails here).
                LatchWriteCrashPoint::AfterDirCreate => {
                    assert!(!entry_present, "no latch entry at {boundary:?}");
                    assert!(!outcome.durable);
                    assert_eq!(
                        steps,
                        vec![DurabilityStep::CreatedRootRange],
                        "only the directory creation ran before the crash at {boundary:?}"
                    );
                    // Restart (separate invocation): the unsynced root-range
                    // may or may not have survived; classification handles
                    // both. Here it survived, so the directory is Empty and
                    // the strict fresh path writes identity then latch.
                    let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed)
                        .expect("restart classifies");
                    assert_eq!(c.dir_class, StartupDirClass::Empty);
                    assert_eq!(c.decision, StartupDecision11f::WriteIdentityThenLatch);
                }
                // Pre-install boundaries: entry absent, temp file may remain.
                LatchWriteCrashPoint::AfterTempCreate
                | LatchWriteCrashPoint::AfterTempWrite
                | LatchWriteCrashPoint::AfterTempSync => {
                    assert!(!entry_present, "no latch entry at {boundary:?}");
                    assert!(!outcome.durable);
                    let expected_steps = match boundary {
                        LatchWriteCrashPoint::AfterTempCreate => {
                            vec![DurabilityStep::CreatedRootRange]
                        }
                        LatchWriteCrashPoint::AfterTempWrite => {
                            vec![DurabilityStep::CreatedRootRange]
                        }
                        _ => vec![
                            DurabilityStep::CreatedRootRange,
                            DurabilityStep::SyncedTempFile,
                        ],
                    };
                    assert_eq!(
                        steps, expected_steps,
                        "step log at {boundary:?} proves exactly the steps up to the crash ran"
                    );
                    // Restart classification: identity absent + latch absent
                    // (temp files ignored) => Empty class; strict fresh path
                    // writes identity then latch again.
                    let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed)
                        .expect("restart classifies");
                    assert_eq!(c.dir_class, StartupDirClass::Empty);
                    assert_eq!(c.decision, StartupDecision11f::WriteIdentityThenLatch);
                    // The stale temp file does not confuse classification. AfterTempCreate
                    // leaves an empty temp file; the later boundaries leave a
                    // written (and possibly synced) one.
                    assert!(
                        dir.join(ROOT_RANGE_SUBDIR)
                            .join("peer-tls-enforced.json.tmp")
                            .exists(),
                        "temp file left behind at {boundary:?} exactly as a power loss would"
                    );
                }
                // AfterRename: entry present but NOT durable (directory sync
                // did not complete). BOTH power-loss images are exercised,
                // each through a separate restart invocation.
                LatchWriteCrashPoint::AfterRename => {
                    assert!(entry_present, "latch entry visible after rename");
                    assert!(!outcome.durable, "not yet durable after rename");
                    assert_eq!(
                        steps,
                        vec![
                            DurabilityStep::CreatedRootRange,
                            DurabilityStep::SyncedTempFile,
                            DurabilityStep::InstalledEntry,
                        ],
                        "step log at AfterRename stops right after the install: no directory sync ran"
                    );

                    // Image 1 (entry present): with the identity restored
                    // (the fresh path writes it before the latch), a separate
                    // restart invocation honors the visible valid latch and
                    // re-establishes its durability before bind.
                    write_identity(&dir, CLUSTER, NODE_ID);
                    clear_durability_steps();
                    let binding = RootRange::classify_startup_11f(
                        &dir,
                        PeerTlsMode::Strict,
                        PeerTlsEnforceMode::Confirmed,
                        NODE_ID,
                        Some(CLUSTER),
                        NOW_MS,
                        LatchWriteCrashPoint::None,
                        IdentityWriteCrashPoint::None,
                        DirSyncFailure::None,
                    )
                    .expect("visible valid latch honored on restart");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                    assert!(
                        durability_steps().contains(&DurabilityStep::SyncedRootRange),
                        "restart re-established durability with a directory sync"
                    );

                    // Image 2 (entry absent): the power loss lost the
                    // unsynced entry. Simulate it by removing the latch
                    // file, then a separate restart invocation must classify
                    // the remaining image correctly (identity only => the
                    // strict row writes the latch again) and never bind
                    // without a durable latch.
                    let tmp2 = tempfile::tempdir().expect("tempdir");
                    let dir2 = tmp2.path().join("crash-absent");
                    clear_durability_steps();
                    let outcome2 = write_peer_enforced_latch_durable(
                        &dir2,
                        &latch,
                        LatchWriteCrashPoint::AfterRename,
                        DirSyncFailure::None,
                    )
                    .expect_err("crash");
                    assert!(outcome2.entry_present);
                    write_identity(&dir2, CLUSTER, NODE_ID);
                    // Power loss loses the unsynced directory entry.
                    std::fs::remove_file(latch_path(&dir2)).expect("remove unsynced latch");
                    assert!(!latch_path(&dir2).exists());
                    let c = classify(&dir2, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed)
                        .expect("entry-absent image classifies");
                    assert!(
                        matches!(c.dir_class, StartupDirClass::IdentityOnly(_)),
                        "entry-absent image at AfterRename classifies as IdentityOnly"
                    );
                    assert_eq!(c.decision, StartupDecision11f::WriteLatch);
                    // Separate restart invocation: rewrites the latch and
                    // binds only once it is durable.
                    let binding = RootRange::classify_startup_11f(
                        &dir2,
                        PeerTlsMode::Strict,
                        PeerTlsEnforceMode::Confirmed,
                        NODE_ID,
                        Some(CLUSTER),
                        NOW_MS,
                        LatchWriteCrashPoint::None,
                        IdentityWriteCrashPoint::None,
                        DirSyncFailure::None,
                    )
                    .expect("restart rewrites the latch");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                    assert!(latch_path(&dir2).exists());
                }
                // AfterDirSync: entry present AND durable; the crash happened
                // before publish, so nothing was published but the latch is
                // honored on restart.
                LatchWriteCrashPoint::AfterDirSync => {
                    assert!(entry_present);
                    assert!(outcome.durable, "durable after directory sync");
                    assert_eq!(
                        steps,
                        vec![
                            DurabilityStep::CreatedRootRange,
                            DurabilityStep::SyncedTempFile,
                            DurabilityStep::InstalledEntry,
                            DurabilityStep::SyncedRootRange,
                            DurabilityStep::SyncedDataDir,
                            DurabilityStep::SyncedParentDir,
                        ],
                        "step log at AfterDirSync proves every durability step ran"
                    );
                    write_identity(&dir, CLUSTER, NODE_ID);
                    let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed)
                        .expect("restart classifies");
                    assert!(matches!(
                        c.decision,
                        StartupDecision11f::ProceedEnforcing(_)
                    ));
                    let read_back =
                        read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).expect("read latch");
                    assert_eq!(read_back.enforcement_epoch, latch.enforcement_epoch);
                }
                LatchWriteCrashPoint::None => unreachable!("not a crash boundary"),
            }
        }
    }

    /// Both disk images (entry present, entry absent) at every boundary of
    /// the latch write, driven through the internal harness on a fresh
    /// strict start: the crash invocation must never bind without a durable
    /// latch, and the SEPARATE restart invocation must handle the exact
    /// image left behind (review r1 P1-2).
    #[test]
    fn fresh_strict_never_binds_without_durable_latch_at_any_boundary() {
        // (latch crash point, identity crash point). On the fresh path the
        // identity write is the first writer and performs the directory
        // creation, so the directory-creation boundary is injected there
        // (review r1 P1-2).
        let boundaries: [(LatchWriteCrashPoint, IdentityWriteCrashPoint); 7] = [
            (
                LatchWriteCrashPoint::None,
                IdentityWriteCrashPoint::AfterDirCreate,
            ),
            (
                LatchWriteCrashPoint::AfterTempCreate,
                IdentityWriteCrashPoint::None,
            ),
            (
                LatchWriteCrashPoint::AfterTempWrite,
                IdentityWriteCrashPoint::None,
            ),
            (
                LatchWriteCrashPoint::AfterTempSync,
                IdentityWriteCrashPoint::None,
            ),
            (
                LatchWriteCrashPoint::AfterRename,
                IdentityWriteCrashPoint::None,
            ),
            (
                LatchWriteCrashPoint::AfterDirSync,
                IdentityWriteCrashPoint::None,
            ),
            (LatchWriteCrashPoint::None, IdentityWriteCrashPoint::None),
        ];

        for (boundary, identity_boundary) in boundaries {
            let tmp = tempfile::tempdir().expect("tempdir");
            let dir = tmp.path().join("fresh");

            // Crash invocation.
            let result = RootRange::classify_startup_11f(
                &dir,
                PeerTlsMode::Strict,
                PeerTlsEnforceMode::Confirmed,
                NODE_ID,
                Some(CLUSTER),
                NOW_MS,
                boundary,
                identity_boundary,
                DirSyncFailure::None,
            );

            match boundary {
                // Pre-install crashes leave no latch entry: the fresh path
                // must fail startup (stay unbound), never run permissive.
                LatchWriteCrashPoint::AfterTempCreate
                | LatchWriteCrashPoint::AfterTempWrite
                | LatchWriteCrashPoint::AfterTempSync => {
                    let err = result.expect_err("fresh start must not bind without durable latch");
                    assert!(
                        err.contains("stays unbound") || err.contains("durable"),
                        "error names the durability failure at {boundary:?}: {err}"
                    );
                    assert!(
                        !latch_path(&dir).exists(),
                        "no latch entry on disk at {boundary:?}"
                    );
                    // Separate restart invocation: classifies the image left
                    // behind and never binds without a durable latch.
                    let restart = RootRange::classify_startup_11f(
                        &dir,
                        PeerTlsMode::Strict,
                        PeerTlsEnforceMode::Confirmed,
                        NODE_ID,
                        Some(CLUSTER),
                        NOW_MS,
                        LatchWriteCrashPoint::None,
                        IdentityWriteCrashPoint::None,
                        DirSyncFailure::None,
                    );
                    // The identity WAS written durably first (first writer,
                    // before anything else): restart classifies as
                    // IdentityOnly and the strict row writes the latch,
                    // binding only once durable.
                    assert!(identity_path(&dir).exists());
                    let binding = restart.expect("restart writes the latch durably");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                }
                // Directory-creation boundary, injected into the identity
                // write (the first writer on the fresh path): the crash
                // happens before the identity exists, so the fresh path
                // fails before any latch write.
                LatchWriteCrashPoint::None
                    if identity_boundary == IdentityWriteCrashPoint::AfterDirCreate =>
                {
                    let err = result.expect_err("crash at directory creation stays unbound");
                    assert!(
                        err.contains("injected crash"),
                        "error names the injected crash: {err}"
                    );
                    assert!(!identity_path(&dir).exists());
                    assert!(!latch_path(&dir).exists());
                    // Separate restart invocation: the directory is still
                    // Empty (root-range may exist, unsynced) and the restart
                    // runs the whole fresh path, binding only once the latch
                    // is durable.
                    let binding = RootRange::classify_startup_11f(
                        &dir,
                        PeerTlsMode::Strict,
                        PeerTlsEnforceMode::Confirmed,
                        NODE_ID,
                        Some(CLUSTER),
                        NOW_MS,
                        LatchWriteCrashPoint::None,
                        IdentityWriteCrashPoint::None,
                        DirSyncFailure::None,
                    )
                    .expect("restart runs the fresh path");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                }
                // AfterRename: the entry is visible but NOT durable. The
                // crash invocation must NOT bind and must NOT re-establish
                // inline (review r1 P1-2); the separate restart invocation
                // honors the visible latch and re-establishes durability.
                LatchWriteCrashPoint::AfterRename => {
                    let err = result.expect_err("crash invocation stays unbound at AfterRename");
                    assert!(
                        err.contains("stays unbound") || err.contains("durable"),
                        "error names the durability failure: {err}"
                    );
                    assert!(latch_path(&dir).exists(), "entry visible after rename");
                    assert!(identity_path(&dir).exists());
                    // Separate restart invocation: ProceedEnforcing honors
                    // the visible latch and re-establishes durability.
                    clear_durability_steps();
                    let binding = RootRange::classify_startup_11f(
                        &dir,
                        PeerTlsMode::Strict,
                        PeerTlsEnforceMode::Confirmed,
                        NODE_ID,
                        Some(CLUSTER),
                        NOW_MS,
                        LatchWriteCrashPoint::None,
                        IdentityWriteCrashPoint::None,
                        DirSyncFailure::None,
                    )
                    .expect("separate restart honors the visible latch");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                    let steps = durability_steps();
                    assert!(
                        steps.contains(&DurabilityStep::SyncedRootRange)
                            && steps.contains(&DurabilityStep::SyncedDataDir),
                        "restart re-established durability before bind: {steps:?}"
                    );
                }
                // AfterDirSync: the latch is durable but the crash happened
                // before publish, so the crash invocation stays unbound; the
                // SEPARATE restart invocation honors the durable latch and
                // binds. None: no crash, binds directly.
                LatchWriteCrashPoint::AfterDirSync => {
                    let err = result.expect_err("crash before publish stays unbound");
                    assert!(
                        err.contains("stays unbound") || err.contains("durable"),
                        "error names the durability failure: {err}"
                    );
                    assert!(latch_path(&dir).exists());
                    let binding = RootRange::classify_startup_11f(
                        &dir,
                        PeerTlsMode::Strict,
                        PeerTlsEnforceMode::Confirmed,
                        NODE_ID,
                        Some(CLUSTER),
                        NOW_MS,
                        LatchWriteCrashPoint::None,
                        IdentityWriteCrashPoint::None,
                        DirSyncFailure::None,
                    )
                    .expect("separate restart honors the durable latch");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                }
                LatchWriteCrashPoint::None => {
                    let binding = result.expect("durable latch binds");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                    assert!(latch_path(&dir).exists());
                    let read_back =
                        read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).expect("read latch");
                    assert!(read_back.enforced);
                }
                // The directory-creation boundary is injected into the
                // identity write on this path (see the boundary table), never
                // into the latch write.
                LatchWriteCrashPoint::AfterDirCreate => {
                    unreachable!("directory-creation boundary is injected into the identity write")
                }
            }
        }
    }

    /// `immediate` never binds without a durable latch: legacy directory
    /// (Raft state, no identity, no latch) under strict+immediate at every
    /// crash boundary of the adopt-and-latch write, with crash and restart
    /// as separate invocations.
    #[test]
    fn immediate_never_binds_without_durable_latch_at_any_boundary() {
        // (latch crash point, identity crash point). The legacy directory
        // already contains root-range (raft state), so the
        // directory-creation boundary does not exist on this path; it is
        // covered on the fresh path and in the direct-writer tests.
        let boundaries: [(LatchWriteCrashPoint, IdentityWriteCrashPoint); 6] = [
            (
                LatchWriteCrashPoint::AfterTempCreate,
                IdentityWriteCrashPoint::None,
            ),
            (
                LatchWriteCrashPoint::AfterTempWrite,
                IdentityWriteCrashPoint::None,
            ),
            (
                LatchWriteCrashPoint::AfterTempSync,
                IdentityWriteCrashPoint::None,
            ),
            (
                LatchWriteCrashPoint::AfterRename,
                IdentityWriteCrashPoint::None,
            ),
            (
                LatchWriteCrashPoint::AfterDirSync,
                IdentityWriteCrashPoint::None,
            ),
            (LatchWriteCrashPoint::None, IdentityWriteCrashPoint::None),
        ];

        for (boundary, identity_boundary) in boundaries {
            let tmp = tempfile::tempdir().expect("tempdir");
            let dir = tmp.path().join("immediate");
            write_raft_state(&dir);

            let result = RootRange::classify_startup_11f(
                &dir,
                PeerTlsMode::Strict,
                PeerTlsEnforceMode::Immediate,
                NODE_ID,
                Some(CLUSTER),
                NOW_MS,
                boundary,
                identity_boundary,
                DirSyncFailure::None,
            );

            match boundary {
                LatchWriteCrashPoint::AfterTempCreate
                | LatchWriteCrashPoint::AfterTempWrite
                | LatchWriteCrashPoint::AfterTempSync => {
                    let err = result.expect_err("immediate must not bind without durable latch");
                    assert!(
                        err.contains("stays unbound") || err.contains("durable"),
                        "error names the durability failure at {boundary:?}: {err}"
                    );
                    assert!(!latch_path(&dir).exists());
                    // Separate restart invocation on the image left behind.
                    // Identity was adopted durably first; restart classifies
                    // as RaftStateAndIdentity => immediate writes the latch.
                    assert!(identity_path(&dir).exists());
                    let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Immediate)
                        .expect("restart classifies");
                    assert!(matches!(
                        c.dir_class,
                        StartupDirClass::RaftStateAndIdentity(_)
                    ));
                    assert_eq!(c.decision, StartupDecision11f::WriteLatchImmediate);
                    let binding = RootRange::classify_startup_11f(
                        &dir,
                        PeerTlsMode::Strict,
                        PeerTlsEnforceMode::Immediate,
                        NODE_ID,
                        Some(CLUSTER),
                        NOW_MS,
                        LatchWriteCrashPoint::None,
                        IdentityWriteCrashPoint::None,
                        DirSyncFailure::None,
                    )
                    .expect("restart writes the latch durably");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                }
                // AfterRename: crash invocation stays unbound; the separate
                // restart honors the visible latch.
                LatchWriteCrashPoint::AfterRename => {
                    let err = result.expect_err("crash invocation stays unbound at AfterRename");
                    assert!(
                        err.contains("stays unbound") || err.contains("durable"),
                        "error names the durability failure: {err}"
                    );
                    let binding = RootRange::classify_startup_11f(
                        &dir,
                        PeerTlsMode::Strict,
                        PeerTlsEnforceMode::Immediate,
                        NODE_ID,
                        Some(CLUSTER),
                        NOW_MS,
                        LatchWriteCrashPoint::None,
                        IdentityWriteCrashPoint::None,
                        DirSyncFailure::None,
                    )
                    .expect("separate restart honors the visible latch");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                }
                // AfterDirSync: durable but crashed before publish; the
                // crash invocation stays unbound, the separate restart binds.
                LatchWriteCrashPoint::AfterDirSync => {
                    let err = result.expect_err("crash before publish stays unbound");
                    assert!(
                        err.contains("stays unbound") || err.contains("durable"),
                        "error names the durability failure: {err}"
                    );
                    let binding = RootRange::classify_startup_11f(
                        &dir,
                        PeerTlsMode::Strict,
                        PeerTlsEnforceMode::Immediate,
                        NODE_ID,
                        Some(CLUSTER),
                        NOW_MS,
                        LatchWriteCrashPoint::None,
                        IdentityWriteCrashPoint::None,
                        DirSyncFailure::None,
                    )
                    .expect("separate restart honors the durable latch");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                }
                LatchWriteCrashPoint::None => {
                    let binding = result.expect("durable latch binds");
                    assert!(binding.durable_latch);
                    assert!(binding.bound_enforcing);
                    assert!(latch_path(&dir).exists());
                    assert!(identity_path(&dir).exists());
                }
                // The directory-creation boundary is injected into the
                // identity write on this path (see the boundary table), never
                // into the latch write.
                LatchWriteCrashPoint::AfterDirCreate => {
                    unreachable!("directory-creation boundary is injected into the identity write")
                }
            }
        }
    }

    /// Review r1 P1-2: a FAILED directory sync after a visible install must
    /// keep the node unbound (§10.3 "If durability cannot be established":
    /// "Stays unbound; retries or fails startup; never runs permissive").
    /// The root-range and data_dir sync failures are injected into the latch
    /// write on the fresh strict path; the parent sync failure is injected
    /// into the identity write (the first writer creates `data_dir` there).
    #[test]
    fn failed_directory_sync_keeps_fresh_node_unbound() {
        for failure in [
            DirSyncFailure::FailRootRangeSync,
            DirSyncFailure::FailDataDirSync,
        ] {
            let tmp = tempfile::tempdir().expect("tempdir");
            let dir = tmp.path().join("sync-failure");

            let result = RootRange::classify_startup_11f(
                &dir,
                PeerTlsMode::Strict,
                PeerTlsEnforceMode::Confirmed,
                NODE_ID,
                Some(CLUSTER),
                NOW_MS,
                LatchWriteCrashPoint::None,
                IdentityWriteCrashPoint::None,
                failure,
            );
            let err = result.expect_err("failed directory sync keeps the node unbound");
            assert!(
                err.contains("stays unbound") || err.contains("durable"),
                "error names the durability failure at {failure:?}: {err}"
            );
            // The entry may be visible (the install completed) but it is not
            // durable; the node did not bind.
            assert!(
                latch_path(&dir).exists(),
                "install completed before the sync failure at {failure:?}"
            );

            // Separate restart invocation with no injection: the visible
            // valid latch is honored and its durability re-established
            // before bind (§10.3 "Durability").
            let binding = RootRange::classify_startup_11f(
                &dir,
                PeerTlsMode::Strict,
                PeerTlsEnforceMode::Confirmed,
                NODE_ID,
                Some(CLUSTER),
                NOW_MS,
                LatchWriteCrashPoint::None,
                IdentityWriteCrashPoint::None,
                DirSyncFailure::None,
            )
            .expect("restart re-establishes durability of the visible latch");
            assert!(binding.durable_latch);
            assert!(binding.bound_enforcing);
        }

        // Parent-sync failure injected into the identity write (the first
        // writer on the fresh path creates data_dir, so the parent sync
        // belongs to it): the write fails after the install.
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("sync-failure-parent");
        let result = write_peer_identity_durable_with_crash(
            &dir,
            CLUSTER,
            NODE_ID,
            IdentityWriteCrashPoint::None,
            DirSyncFailure::FailParentSync,
        );
        let err = result.expect_err("failed parent sync fails the identity write");
        assert!(
            err.contains("injected failure"),
            "error names the injected failure: {err}"
        );
        // The identity entry is visible but the write failed: a separate
        // restart classification honors the visible identity.
        assert!(identity_path(&dir).exists());
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed)
            .expect("restart classifies the visible identity");
        assert!(matches!(c.dir_class, StartupDirClass::IdentityOnly(_)));
        assert_eq!(c.decision, StartupDecision11f::WriteLatch);
    }

    // -- Identity write and directory creation boundaries -----------------------

    /// Both disk images at every boundary of the identity write and of
    /// directory creation, driven by crash injection INSIDE
    /// `write_peer_identity_durable` itself (review r1 P1-2: not hand-built
    /// files), so removing a durability step of the identity write makes the
    /// corresponding boundary fail. Each crash is followed by a separate
    /// restart classification of the exact image left behind.
    #[test]
    fn identity_write_and_directory_creation_boundaries_classify_on_restart() {
        // Boundary AfterDirCreate: root-range created, nothing synced, no
        // identity. The step log proves only the create ran.
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("d0");
        clear_durability_steps();
        let err = write_peer_identity_durable_with_crash(
            &dir,
            CLUSTER,
            NODE_ID,
            IdentityWriteCrashPoint::AfterDirCreate,
            DirSyncFailure::None,
        )
        .expect_err("crash at AfterDirCreate");
        assert!(err.contains("injected crash"));
        assert_eq!(
            durability_steps(),
            vec![DurabilityStep::CreatedRootRange],
            "only the directory creation ran before the crash"
        );
        assert!(!identity_path(&dir).exists());
        // Restart: root-range exists but is empty => Empty class; the strict
        // fresh path writes identity then latch.
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed)
            .expect("restart classifies");
        assert_eq!(c.dir_class, StartupDirClass::Empty);
        assert_eq!(c.decision, StartupDecision11f::WriteIdentityThenLatch);

        // Boundaries AfterTempCreate / AfterTempWrite / AfterTempSync: temp
        // file left behind, no identity entry.
        for (boundary, expected_steps) in [
            (
                IdentityWriteCrashPoint::AfterTempCreate,
                vec![DurabilityStep::CreatedRootRange],
            ),
            (
                IdentityWriteCrashPoint::AfterTempWrite,
                vec![DurabilityStep::CreatedRootRange],
            ),
            (
                IdentityWriteCrashPoint::AfterTempSync,
                vec![
                    DurabilityStep::CreatedRootRange,
                    DurabilityStep::SyncedTempFile,
                ],
            ),
        ] {
            let dir = tmp.path().join(format!("{boundary:?}"));
            clear_durability_steps();
            write_peer_identity_durable_with_crash(
                &dir,
                CLUSTER,
                NODE_ID,
                boundary,
                DirSyncFailure::None,
            )
            .expect_err("crash");
            assert_eq!(
                durability_steps(),
                expected_steps,
                "step log at {boundary:?} proves exactly the steps up to the crash ran"
            );
            assert!(
                !identity_path(&dir).exists(),
                "no identity entry at {boundary:?}"
            );
            assert!(
                dir.join(ROOT_RANGE_SUBDIR)
                    .join("peer-identity.json.tmp")
                    .exists(),
                "temp file left behind at {boundary:?} exactly as a power loss would"
            );
            // Restart: stale temp ignored => Empty class.
            let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed)
                .expect("restart classifies");
            assert_eq!(
                c.dir_class,
                StartupDirClass::Empty,
                "stale identity temp ignored by classification at {boundary:?}"
            );
            assert_eq!(c.decision, StartupDecision11f::WriteIdentityThenLatch);
        }

        // Boundary AfterInstall: identity entry visible but NOT durable (no
        // directory sync ran). The step log proves the install ran and no
        // sync followed.
        let dir = tmp.path().join("after-install");
        clear_durability_steps();
        write_peer_identity_durable_with_crash(
            &dir,
            CLUSTER,
            NODE_ID,
            IdentityWriteCrashPoint::AfterInstall,
            DirSyncFailure::None,
        )
        .expect_err("crash at AfterInstall");
        assert_eq!(
            durability_steps(),
            vec![
                DurabilityStep::CreatedRootRange,
                DurabilityStep::SyncedTempFile,
                DurabilityStep::InstalledEntry,
            ],
            "step log at AfterInstall stops right after the install"
        );
        assert!(identity_path(&dir).exists(), "identity entry visible");
        // Restart: the visible identity is kept and checked; strict writes
        // the latch (IdentityOnly row).
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed)
            .expect("restart classifies");
        assert!(matches!(c.dir_class, StartupDirClass::IdentityOnly(_)));
        assert_eq!(c.decision, StartupDecision11f::WriteLatch);

        // Boundary AfterRootRangeSync: root-range synced, data_dir sync not
        // yet run.
        let dir = tmp.path().join("after-rr-sync");
        clear_durability_steps();
        write_peer_identity_durable_with_crash(
            &dir,
            CLUSTER,
            NODE_ID,
            IdentityWriteCrashPoint::AfterRootRangeSync,
            DirSyncFailure::None,
        )
        .expect_err("crash at AfterRootRangeSync");
        assert_eq!(
            durability_steps(),
            vec![
                DurabilityStep::CreatedRootRange,
                DurabilityStep::SyncedTempFile,
                DurabilityStep::InstalledEntry,
                DurabilityStep::SyncedRootRange,
            ],
            "step log at AfterRootRangeSync stops before the data_dir sync"
        );
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed)
            .expect("restart classifies");
        assert!(matches!(c.dir_class, StartupDirClass::IdentityOnly(_)));
        assert_eq!(c.decision, StartupDecision11f::WriteLatch);

        // No injection: the full step sequence ran, including the
        // unconditional data_dir sync and the parent sync (data_dir was
        // created by the writer). Removing any of these syncs changes the
        // log and fails this assertion (review r1 P1-1/P1-2).
        let dir = tmp.path().join("full");
        clear_durability_steps();
        write_peer_identity_durable(&dir, CLUSTER, NODE_ID).expect("durable identity");
        assert_eq!(
            durability_steps(),
            vec![
                DurabilityStep::CreatedRootRange,
                DurabilityStep::SyncedTempFile,
                DurabilityStep::InstalledEntry,
                DurabilityStep::SyncedRootRange,
                DurabilityStep::SyncedDataDir,
                DurabilityStep::SyncedParentDir,
            ],
            "full identity write performs every durability step, data_dir synced unconditionally"
        );
        // The harness applies the latch write on top.
        let binding = RootRange::classify_startup_11f(
            &dir,
            PeerTlsMode::Strict,
            PeerTlsEnforceMode::Confirmed,
            NODE_ID,
            Some(CLUSTER),
            NOW_MS,
            LatchWriteCrashPoint::None,
            IdentityWriteCrashPoint::None,
            DirSyncFailure::None,
        )
        .expect("harness applies latch on identity-only dir");
        assert!(binding.durable_latch);
        assert!(binding.bound_enforcing);
        assert!(latch_path(&dir).exists());
        // Restart again: now identity + latch, no raft state => enforcing
        // empty node in strict, refused in off/permissive.
        let c = classify(&dir, PeerTlsMode::Strict, PeerTlsEnforceMode::Confirmed)
            .expect("restart classifies");
        assert!(matches!(
            c.decision,
            StartupDecision11f::ProceedEnforcing(_)
        ));
        assert!(classify(&dir, PeerTlsMode::Off, PeerTlsEnforceMode::Confirmed).is_err());
        assert!(classify(&dir, PeerTlsMode::Permissive, PeerTlsEnforceMode::Confirmed).is_err());
    }

    /// Review r1 P1-1 regression test: a previous attempt crashed after
    /// `create_dir_all` and before the directory sync; on restart
    /// `root-range` already exists, and only the UNCONDITIONAL `data_dir`
    /// sync re-establishes the durability of the `root-range` entry. The
    /// step log proves the sync ran even though the directory was not
    /// created by this call.
    ///
    /// Review r2 P1-1 extends the same property to `data_dir.parent()`: a
    /// previous attempt may have crashed after `create_dir_all` created
    /// `data_dir` and before syncing the parent, leaving the `data_dir`
    /// entry unsynced; on restart `data_dir.exists()` is true, so only an
    /// unconditional parent sync re-establishes it. Also covered:
    /// `reestablish_latch_durability` performs the parent sync too, and a
    /// single-component relative `data_dir` (whose `Path::parent()` is the
    /// empty path, unopenable) is skipped without failing.
    #[test]
    fn restart_after_dir_create_crash_still_syncs_data_dir() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("restart");

        // First attempt: crash right after create_dir_all (identity write).
        write_peer_identity_durable_with_crash(
            &dir,
            CLUSTER,
            NODE_ID,
            IdentityWriteCrashPoint::AfterDirCreate,
            DirSyncFailure::None,
        )
        .expect_err("crash after create_dir_all");
        assert!(dir.join(ROOT_RANGE_SUBDIR).exists());

        // Restart: root-range already exists, so `created_root_range` is
        // false; the data_dir sync must still run unconditionally.
        clear_durability_steps();
        write_peer_identity_durable(&dir, CLUSTER, NODE_ID).expect("restart writes identity");
        let steps = durability_steps();
        assert!(
            !steps.contains(&DurabilityStep::CreatedRootRange),
            "root-range already existed on restart"
        );
        assert!(
            steps.contains(&DurabilityStep::SyncedDataDir),
            "data_dir synced unconditionally on restart (P1-1): {steps:?}"
        );
        assert!(
            steps.contains(&DurabilityStep::SyncedRootRange),
            "root-range synced on restart: {steps:?}"
        );
        assert!(
            steps.contains(&DurabilityStep::SyncedParentDir),
            "data_dir.parent() synced unconditionally on restart (review r2 P1-1): {steps:?}"
        );

        // Same for the latch writer: pre-create root-range (simulating the
        // crashed first attempt), then write the latch; data_dir and its
        // parent must be synced even though this call created nothing.
        let dir2 = tmp.path().join("restart-latch");
        std::fs::create_dir_all(dir2.join(ROOT_RANGE_SUBDIR)).expect("pre-existing root-range");
        write_identity(&dir2, CLUSTER, NODE_ID);
        clear_durability_steps();
        write_peer_enforced_latch_durable(
            &dir2,
            &sample_latch(CLUSTER, NODE_ID),
            LatchWriteCrashPoint::None,
            DirSyncFailure::None,
        )
        .expect("latch write on pre-existing root-range");
        let steps = durability_steps();
        assert!(
            steps.contains(&DurabilityStep::SyncedDataDir),
            "latch writer syncs data_dir unconditionally (P1-1): {steps:?}"
        );
        assert!(
            steps.contains(&DurabilityStep::SyncedParentDir),
            "latch writer syncs data_dir.parent() unconditionally (review r2 P1-1): {steps:?}"
        );

        // `reestablish_latch_durability` performs the same parent sync
        // (review r2 P1-1: it previously omitted it entirely).
        clear_durability_steps();
        reestablish_latch_durability(&dir2, CLUSTER, NODE_ID)
            .expect("re-establish latch durability");
        let steps = durability_steps();
        assert!(
            steps.contains(&DurabilityStep::SyncedRootRange)
                && steps.contains(&DurabilityStep::SyncedDataDir)
                && steps.contains(&DurabilityStep::SyncedParentDir),
            "reestablish syncs root-range, data_dir and its parent: {steps:?}"
        );

        // Single-component relative data_dir: `Path::parent()` returns the
        // empty path, which `File::open` cannot open; the parent sync must
        // be skipped without failing (review r2 P1-1). The writers are driven
        // through a relative path built from the tempdir's own file name,
        // resolved against the process cwd — the tempdir lives under the
        // system temp root, so the relative form is `<tmp-file-name>` only
        // when cwd is that root; instead the empty-parent guard is exercised
        // directly through the same selection the writers use.
        assert_eq!(
            data_dir_parent_to_sync(Path::new("data")),
            None,
            "single-component relative data_dir has no syncable parent"
        );
        assert_eq!(
            data_dir_parent_to_sync(Path::new("a/b")),
            Some(Path::new("a")),
            "multi-component relative data_dir syncs its parent"
        );
        assert_eq!(
            data_dir_parent_to_sync(Path::new("/abs/data")),
            Some(Path::new("/abs")),
            "absolute data_dir syncs its parent"
        );
        assert_eq!(
            data_dir_parent_to_sync(Path::new("/")),
            None,
            "root data_dir has no parent to sync"
        );
    }

    // -- Latch file strict decoding ---------------------------------------------

    #[test]
    fn latch_file_strict_decoding_refusals() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("latch-decode");
        write_identity(&dir, CLUSTER, NODE_ID);
        let rr = dir.join(ROOT_RANGE_SUBDIR);
        let path = rr.join(PEER_ENFORCED_FILENAME);

        // enforced=false refused.
        let mut latch = sample_latch(CLUSTER, NODE_ID);
        latch.enforced = false;
        std::fs::write(&path, serde_json::to_vec_pretty(&latch).expect("serialize"))
            .expect("write");
        assert!(read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err());

        // Unknown field refused (deny_unknown_fields).
        std::fs::write(
            &path,
            br#"{"enforced":true,"cluster":"prod-cluster","node_id":0,"enforcement_epoch":"abc","enforced_at_unix_ms":1,"fleet":{"state":"unconfirmed"},"extra":1}"#,
        )
        .expect("write");
        assert!(read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err());

        // Invalid cluster name in the record refused.
        let mut latch = sample_latch(CLUSTER, NODE_ID);
        latch.cluster = "Invalid_Cluster".to_owned();
        std::fs::write(&path, serde_json::to_vec_pretty(&latch).expect("serialize"))
            .expect("write");
        assert!(read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err());

        // Empty epoch refused.
        let mut latch = sample_latch(CLUSTER, NODE_ID);
        latch.enforcement_epoch = String::new();
        std::fs::write(&path, serde_json::to_vec_pretty(&latch).expect("serialize"))
            .expect("write");
        assert!(read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err());

        // Oversized latch refused.
        std::fs::write(&path, vec![b'x'; 5000]).expect("write");
        assert!(read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err());

        // Latch as a directory (not a regular file) refused.
        std::fs::remove_file(&path).expect("remove");
        std::fs::create_dir_all(&path).expect("latch as dir");
        assert!(read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err());

        // A valid latch round-trips.
        std::fs::remove_dir_all(&path).expect("remove dir");
        let latch = sample_latch(CLUSTER, NODE_ID);
        std::fs::write(&path, serde_json::to_vec_pretty(&latch).expect("serialize"))
            .expect("write");
        let read_back = read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).expect("valid latch");
        assert_eq!(read_back, latch);
    }

    /// Review r1 P1-4: unknown fields inside `fleet` (and inside the
    /// `confirmed`/`suspended` variants and the membership record) are
    /// refused by strict decoding, not silently ignored.
    #[test]
    fn fleet_state_denies_unknown_fields() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("fleet-decode");
        write_identity(&dir, CLUSTER, NODE_ID);
        let rr = dir.join(ROOT_RANGE_SUBDIR);
        let path = rr.join(PEER_ENFORCED_FILENAME);
        let head = r#"{"enforced":true,"cluster":"prod-cluster","node_id":0,"enforcement_epoch":"abc","enforced_at_unix_ms":1,"fleet":"#;

        // Unknown field inside the `unconfirmed` variant.
        std::fs::write(
            &path,
            format!("{head}{{\"state\":\"unconfirmed\",\"extra\":123}}}}").as_bytes(),
        )
        .expect("write");
        assert!(
            read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err(),
            "unknown field inside unconfirmed refused"
        );

        // Unknown field inside the `confirmed` variant.
        std::fs::write(
            &path,
            format!(
                "{head}{{\"state\":\"confirmed\",\"membership\":{{\"log_id\":\"1:0:1\",\"voter_sets\":[[0]],\"learners\":[],\"addresses\":[{{\"node_id\":0,\"address\":\"n0:7000\"}}]}},\"extra\":1}}}}"
            )
            .as_bytes(),
        )
        .expect("write");
        assert!(
            read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err(),
            "unknown field inside confirmed refused"
        );

        // Unknown field inside the membership record.
        std::fs::write(
            &path,
            format!(
                "{head}{{\"state\":\"confirmed\",\"membership\":{{\"log_id\":\"1:0:1\",\"voter_sets\":[[0]],\"learners\":[],\"addresses\":[{{\"node_id\":0,\"address\":\"n0:7000\"}}],\"extra\":1}}}}}}"
            )
            .as_bytes(),
        )
        .expect("write");
        assert!(
            read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err(),
            "unknown field inside the membership record refused"
        );

        // Unknown field inside the `suspended` variant.
        std::fs::write(
            &path,
            format!(
                "{head}{{\"state\":\"suspended\",\"regression_id\":\"r1\",\"by\":0,\"since_unix_ms\":1,\"extra\":1}}}}"
            )
            .as_bytes(),
        )
        .expect("write");
        assert!(
            read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err(),
            "unknown field inside suspended refused"
        );

        // A valid `confirmed` record with the full §10.4 membership decodes.
        std::fs::write(
            &path,
            format!(
                "{head}{{\"state\":\"confirmed\",\"membership\":{{\"log_id\":\"1:0:1\",\"voter_sets\":[[0,1],[1,2]],\"learners\":[3],\"addresses\":[{{\"node_id\":0,\"address\":\"n0:7000\"}},{{\"node_id\":1,\"address\":\"n1:7000\"}},{{\"node_id\":2,\"address\":\"n2:7000\"}},{{\"node_id\":3,\"address\":\"n3:7000\"}}]}}}}}}"
            )
            .as_bytes(),
        )
        .expect("write");
        let read_back = read_and_validate_latch_file(&dir, CLUSTER, NODE_ID)
            .expect("valid confirmed fleet decodes");
        match read_back.fleet {
            PeerFleetState::Confirmed { membership } => {
                assert_eq!(membership.log_id, "1:0:1");
                assert_eq!(membership.voter_sets, vec![vec![0, 1], vec![1, 2]]);
                assert_eq!(membership.learners, vec![3]);
                assert_eq!(membership.addresses.len(), 4);
                assert_eq!(membership.addresses[0].node_id, 0);
                assert_eq!(membership.addresses[0].address, "n0:7000");
            }
            other => panic!("expected confirmed fleet, got {other:?}"),
        }

        // A valid `suspended` record decodes.
        std::fs::write(
            &path,
            format!(
                "{head}{{\"state\":\"suspended\",\"regression_id\":\"r1\",\"by\":0,\"since_unix_ms\":1}}}}"
            )
            .as_bytes(),
        )
        .expect("write");
        let read_back = read_and_validate_latch_file(&dir, CLUSTER, NODE_ID)
            .expect("valid suspended fleet decodes");
        assert!(matches!(read_back.fleet, PeerFleetState::Suspended { .. }));

        // Review r1 P2-3: empty confirmed membership / suspended regression_id
        // refused by record validation.
        std::fs::write(
            &path,
            format!(
                "{head}{{\"state\":\"confirmed\",\"membership\":{{\"log_id\":\"\",\"voter_sets\":[],\"learners\":[],\"addresses\":[]}}}}}}"
            )
            .as_bytes(),
        )
        .expect("write");
        assert!(
            read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err(),
            "empty confirmed membership refused"
        );
        std::fs::write(
            &path,
            format!("{head}{{\"state\":\"suspended\",\"regression_id\":\"\",\"by\":0,\"since_unix_ms\":1}}}}")
                .as_bytes(),
        )
        .expect("write");
        assert!(
            read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err(),
            "empty suspended regression_id refused"
        );
    }

    // -- Review r2 P1-A: latch file size cap -----------------------------------

    /// Review r2 P1-A: the latch file has its own size cap
    /// (`MAX_PEER_ENFORCED_FILE_LEN`, 256 KiB) sized for a full §10.4 joint
    /// membership with Kubernetes FQDN addresses — not the 4 KiB identity
    /// limit. Boundary tests: a payload at the cap is accepted on read and
    /// on write, one byte over is refused on both, and a full joint
    /// membership with realistic FQDN addresses that exceeds 4 KiB round-trips.
    #[test]
    fn latch_file_size_cap_boundaries() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("latch-size-cap");
        write_identity(&dir, CLUSTER, NODE_ID);
        let rr = dir.join(ROOT_RANGE_SUBDIR);
        let path = rr.join(PEER_ENFORCED_FILENAME);

        // A full joint membership with Kubernetes FQDN addresses: two voter
        // sets of 25 (overlapping, as a joint configuration is) plus 25
        // learners — 75 members, each with a ~55-char FQDN address. This
        // pretty-prints well over the old 4 KiB identity limit.
        let fqdn = |i: u64| format!("node-{i}.peer-tls.prod-cluster.svc.cluster.local:7000");
        let voters_old: Vec<u64> = (0..25).collect();
        let voters_new: Vec<u64> = (10..35).collect();
        let learners: Vec<u64> = (35..60).collect();
        let mut all_members: Vec<u64> = Vec::new();
        all_members.extend(voters_old.iter());
        all_members.extend(voters_new.iter());
        all_members.extend(learners.iter());
        all_members.sort_unstable();
        all_members.dedup();
        let membership = PeerMembershipRecord {
            log_id: "3:7:42".to_owned(),
            voter_sets: vec![voters_old, voters_new],
            learners,
            addresses: all_members
                .iter()
                .map(|id| PeerMemberAddress {
                    node_id: *id,
                    address: fqdn(*id),
                })
                .collect(),
        };
        let latch = PeerEnforcedLatchFile {
            enforced: true,
            cluster: CLUSTER.to_owned(),
            node_id: NODE_ID,
            enforcement_epoch: generate_enforcement_epoch(),
            enforced_at_unix_ms: NOW_MS,
            fleet: PeerFleetState::Confirmed { membership },
        };
        let payload = serde_json::to_vec_pretty(&latch).expect("serialize");
        assert!(
            payload.len() > MAX_PEER_IDENTITY_FILE_LEN,
            "joint FQDN membership exceeds the 4 KiB identity limit ({} bytes), the defect P1-A fixes",
            payload.len()
        );
        assert!(
            payload.len() <= MAX_PEER_ENFORCED_FILE_LEN,
            "joint FQDN membership fits the latch cap ({} bytes)",
            payload.len()
        );

        // Write path: the durable writer accepts it and it reads back.
        let dir2 = tmp.path().join("latch-size-cap-write");
        write_peer_enforced_latch_durable(
            &dir2,
            &latch,
            LatchWriteCrashPoint::None,
            DirSyncFailure::None,
        )
        .expect("full joint FQDN membership writes within the latch cap");
        let read_back = read_and_validate_latch_file(&dir2, CLUSTER, NODE_ID)
            .expect("full joint FQDN membership reads back");
        assert_eq!(read_back, latch);

        // Read path: a latch file exactly at the cap is accepted (it decodes
        // as JSON with trailing whitespace padding), one byte over is refused.
        let mut at_cap =
            serde_json::to_vec_pretty(&sample_latch(CLUSTER, NODE_ID)).expect("serialize");
        at_cap.resize(MAX_PEER_ENFORCED_FILE_LEN, b' ');
        std::fs::write(&path, &at_cap).expect("write at-cap latch");
        assert!(
            read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_ok(),
            "latch exactly at MAX_PEER_ENFORCED_FILE_LEN is accepted on read"
        );
        let mut over_cap = at_cap.clone();
        over_cap.push(b' ');
        std::fs::write(&path, &over_cap).expect("write over-cap latch");
        let err = read_and_validate_latch_file(&dir, CLUSTER, NODE_ID)
            .expect_err("latch one byte over the cap is refused on read");
        assert!(
            err.contains("exceeds"),
            "refusal names the size limit: {err}"
        );

        // Write path: a payload one byte over the cap is refused BEFORE
        // anything is written (no temp file, no latch entry, no directory
        // created beyond what the identity write left).
        let dir3 = tmp.path().join("latch-size-cap-over");
        let mut huge_membership_addresses = Vec::new();
        // Build a Confirmed latch whose serialization exceeds the cap: pad
        // with many members until over.
        let mut id: u64 = 0;
        loop {
            huge_membership_addresses.push(PeerMemberAddress {
                node_id: id,
                address: fqdn(id),
            });
            id += 1;
            let candidate = PeerEnforcedLatchFile {
                enforced: true,
                cluster: CLUSTER.to_owned(),
                node_id: NODE_ID,
                enforcement_epoch: generate_enforcement_epoch(),
                enforced_at_unix_ms: NOW_MS,
                fleet: PeerFleetState::Confirmed {
                    membership: PeerMembershipRecord {
                        log_id: "1:0:1".to_owned(),
                        voter_sets: vec![(0..id).collect()],
                        learners: Vec::new(),
                        addresses: huge_membership_addresses.clone(),
                    },
                },
            };
            if serde_json::to_vec_pretty(&candidate)
                .expect("serialize")
                .len()
                > MAX_PEER_ENFORCED_FILE_LEN
            {
                let outcome = write_peer_enforced_latch_durable(
                    &dir3,
                    &candidate,
                    LatchWriteCrashPoint::None,
                    DirSyncFailure::None,
                )
                .expect_err("oversized payload refused before writing");
                let outcome_err = outcome.error.unwrap_or_default();
                assert!(
                    outcome_err.contains("over the"),
                    "refusal names the size limit: {outcome_err}"
                );
                assert!(
                    !latch_path(&dir3).exists(),
                    "no latch entry written for an oversized payload"
                );
                assert!(
                    !dir3
                        .join(ROOT_RANGE_SUBDIR)
                        .join("peer-tls-enforced.json.tmp")
                        .exists(),
                    "no temp file left for an oversized payload"
                );
                break;
            }
            assert!(id < 100_000, "test construction must terminate");
        }
    }

    // -- Review r2 P1-B: §10.4 whole-record membership invariants ---------------

    /// Builds a valid `confirmed` latch around `membership` for the negative
    /// invariant tests (review r2 P1-B).
    fn confirmed_latch(membership: PeerMembershipRecord) -> PeerEnforcedLatchFile {
        PeerEnforcedLatchFile {
            enforced: true,
            cluster: CLUSTER.to_owned(),
            node_id: NODE_ID,
            enforcement_epoch: generate_enforcement_epoch(),
            enforced_at_unix_ms: NOW_MS,
            fleet: PeerFleetState::Confirmed { membership },
        }
    }

    /// A minimal valid membership containing NODE_ID (0): one voter set
    /// [0, 1], no learners, addresses for both.
    fn valid_membership() -> PeerMembershipRecord {
        PeerMembershipRecord {
            log_id: "1:0:1".to_owned(),
            voter_sets: vec![vec![0, 1]],
            learners: vec![],
            addresses: vec![
                PeerMemberAddress {
                    node_id: 0,
                    address: "n0:7000".to_owned(),
                },
                PeerMemberAddress {
                    node_id: 1,
                    address: "n1:7000".to_owned(),
                },
            ],
        }
    }

    /// Review r2 P1-B: each §10.4 whole-record invariant of a `confirmed`
    /// membership has a negative test — the record is refused on read, and
    /// the durable writer refuses to persist it.
    #[test]
    fn confirmed_membership_invariant_refusals() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("membership-invariants");
        write_identity(&dir, CLUSTER, NODE_ID);
        let rr = dir.join(ROOT_RANGE_SUBDIR);
        let path = rr.join(PEER_ENFORCED_FILENAME);

        // Sanity: the valid membership passes validation and round-trips.
        let valid = confirmed_latch(valid_membership());
        validate_latch_record(&valid).expect("valid membership passes");
        std::fs::write(&path, serde_json::to_vec_pretty(&valid).expect("serialize"))
            .expect("write");
        assert!(read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_ok());

        let case = |name: &str, membership: PeerMembershipRecord| {
            let latch = confirmed_latch(membership);
            let err = validate_latch_record(&latch)
                .expect_err(&format!("{name} refused by validate_latch_record"));
            assert!(
                err.contains(PEER_ENFORCED_FILENAME),
                "{name}: refusal names the file: {err}"
            );
            std::fs::write(&path, serde_json::to_vec_pretty(&latch).expect("serialize"))
                .expect("write");
            assert!(
                read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err(),
                "{name} refused on read"
            );
            write_peer_enforced_latch_durable(
                &tmp.path().join(format!("inv-{name}")),
                &latch,
                LatchWriteCrashPoint::None,
                DirSyncFailure::None,
            )
            .expect_err(&format!("{name} refused by the durable writer"));
            assert!(
                !latch_path(&tmp.path().join(format!("inv-{name}"))).exists(),
                "{name}: nothing written"
            );
        };

        // 1. Non-canonical log_id (not "<term>:<node>:<index>" with u64 parts).
        let mut m = valid_membership();
        m.log_id = "not-a-log-id".to_owned();
        case("bad-log-id", m);
        let mut m = valid_membership();
        m.log_id = "1:0".to_owned();
        case("two-part-log-id", m);
        let mut m = valid_membership();
        m.log_id = "1:0:1:2".to_owned();
        case("four-part-log-id", m);
        let mut m = valid_membership();
        m.log_id = "01:0:1".to_owned();
        case("leading-zero-log-id", m);
        let mut m = valid_membership();
        m.log_id = "1:0:-1".to_owned();
        case("negative-log-id", m);
        let mut m = valid_membership();
        m.log_id = "18446744073709551616:0:1".to_owned(); // u64::MAX + 1
        case("overflow-log-id", m);

        // 2a. Empty addresses (no address entries at all).
        let mut m = valid_membership();
        m.addresses = vec![];
        case("empty-addresses", m);
        // 2b. A voter missing from addresses.
        let mut m = valid_membership();
        m.addresses.retain(|e| e.node_id != 1);
        case("voter-missing-address", m);
        // 2c. A learner missing from addresses.
        let mut m = valid_membership();
        m.learners = vec![2];
        case("learner-missing-address", m);
        // 2d. An empty address string.
        let mut m = valid_membership();
        m.addresses[0].address = String::new();
        case("empty-address-string", m);
        // 2e. An orphan address (node neither voter nor learner).
        let mut m = valid_membership();
        m.addresses.push(PeerMemberAddress {
            node_id: 9,
            address: "n9:7000".to_owned(),
        });
        case("orphan-address", m);

        // 3a. Duplicate node_id within a voter set.
        let mut m = valid_membership();
        m.voter_sets = vec![vec![0, 1, 1]];
        case("duplicate-in-voter-set", m);
        // 3b. Duplicate node_id in learners.
        let mut m = valid_membership();
        m.learners = vec![2, 2];
        m.addresses.push(PeerMemberAddress {
            node_id: 2,
            address: "n2:7000".to_owned(),
        });
        case("duplicate-learner", m);
        // 3c. Duplicate node_id in addresses.
        let mut m = valid_membership();
        m.addresses.push(PeerMemberAddress {
            node_id: 1,
            address: "n1b:7000".to_owned(),
        });
        case("duplicate-address", m);
        // 3d. A node that is both voter and learner.
        let mut m = valid_membership();
        m.learners = vec![1];
        case("voter-and-learner", m);

        // 4a. Unsorted voter sets.
        let mut m = valid_membership();
        m.voter_sets = vec![vec![1, 0]];
        case("unsorted-voter-set", m);
        // 4b. Unsorted voter set list.
        let mut m = valid_membership();
        m.voter_sets = vec![vec![0, 1], vec![0, 2]];
        m.voter_sets.reverse();
        m.addresses.push(PeerMemberAddress {
            node_id: 2,
            address: "n2:7000".to_owned(),
        });
        case("unsorted-voter-sets", m);
        // 4c. Unsorted learners.
        let mut m = valid_membership();
        m.learners = vec![3, 2];
        m.addresses.push(PeerMemberAddress {
            node_id: 2,
            address: "n2:7000".to_owned(),
        });
        m.addresses.push(PeerMemberAddress {
            node_id: 3,
            address: "n3:7000".to_owned(),
        });
        case("unsorted-learners", m);
        // 4d. Unsorted addresses.
        let mut m = valid_membership();
        m.addresses.reverse();
        case("unsorted-addresses", m);

        // 5. The membership does not contain this node (NODE_ID = 0).
        let mut m = valid_membership();
        m.voter_sets = vec![vec![1, 2]];
        m.addresses = vec![
            PeerMemberAddress {
                node_id: 1,
                address: "n1:7000".to_owned(),
            },
            PeerMemberAddress {
                node_id: 2,
                address: "n2:7000".to_owned(),
            },
        ];
        case("membership-without-self", m);

        // A joint configuration (a node in several voter sets) is VALID —
        // it is what §10.4 requires the record to carry.
        let mut m = valid_membership();
        m.voter_sets = vec![vec![0, 1], vec![1, 2]];
        m.addresses.push(PeerMemberAddress {
            node_id: 2,
            address: "n2:7000".to_owned(),
        });
        let joint = confirmed_latch(m);
        validate_latch_record(&joint).expect("joint configuration is valid");
    }

    /// Review r2 P1-B: an unknown field inside a `PeerMemberAddress` element
    /// is refused by strict decoding (`deny_unknown_fields`).
    #[test]
    fn peer_member_address_denies_unknown_fields() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("member-address-decode");
        write_identity(&dir, CLUSTER, NODE_ID);
        let rr = dir.join(ROOT_RANGE_SUBDIR);
        let path = rr.join(PEER_ENFORCED_FILENAME);
        let head = r#"{"enforced":true,"cluster":"prod-cluster","node_id":0,"enforcement_epoch":"abc","enforced_at_unix_ms":1,"fleet":"#;

        std::fs::write(
            &path,
            format!(
                "{head}{{\"state\":\"confirmed\",\"membership\":{{\"log_id\":\"1:0:1\",\"voter_sets\":[[0]],\"learners\":[],\"addresses\":[{{\"node_id\":0,\"address\":\"n0:7000\",\"extra\":1}}]}}}}}}"
            )
            .as_bytes(),
        )
        .expect("write");
        assert!(
            read_and_validate_latch_file(&dir, CLUSTER, NODE_ID).is_err(),
            "unknown field inside a PeerMemberAddress refused"
        );
    }

    #[test]
    fn latch_write_refuses_to_overwrite_existing_latch() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("overwrite");
        let latch = sample_latch(CLUSTER, NODE_ID);
        write_peer_enforced_latch_durable(
            &dir,
            &latch,
            LatchWriteCrashPoint::None,
            DirSyncFailure::None,
        )
        .expect("first write");
        let before = snapshot_tree(&dir).expect("snapshot before");
        let outcome = write_peer_enforced_latch_durable(
            &dir,
            &sample_latch(CLUSTER, NODE_ID),
            LatchWriteCrashPoint::None,
            DirSyncFailure::None,
        )
        .expect_err("second write refused");
        assert!(outcome.entry_present);
        assert_eq!(
            before,
            snapshot_tree(&dir).expect("snapshot after"),
            "refused overwrite must not mutate the tree"
        );
    }

    #[test]
    fn enforce_mode_parse_and_display() {
        assert_eq!(
            PeerTlsEnforceMode::parse("confirmed").expect("parse"),
            PeerTlsEnforceMode::Confirmed
        );
        assert_eq!(
            PeerTlsEnforceMode::parse("immediate").expect("parse"),
            PeerTlsEnforceMode::Immediate
        );
        assert!(PeerTlsEnforceMode::parse("yes").is_err());
        assert_eq!(PeerTlsEnforceMode::Confirmed.as_str(), "confirmed");
        assert_eq!(PeerTlsEnforceMode::Immediate.as_str(), "immediate");
        assert_eq!(PeerTlsEnforceMode::Immediate.to_string(), "immediate");
    }

    #[test]
    fn generate_enforcement_epoch_is_random_hex() {
        let a = generate_enforcement_epoch();
        let b = generate_enforcement_epoch();
        assert_eq!(a.len(), 64, "32 random bytes = 64 hex chars = 256 bits");
        assert!(
            a.bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
        assert_ne!(a, b, "epochs are random per enforcement history");
    }
}
