use crate::pgwire::CopyLimits;
use opendb_common::{OpenDbError, OpenDbResult, RangeId};
use opendb_consensus::commit_worker::CommitWorker;
use opendb_consensus::root_range::{
    RootRange, RootRangeCommand, RootRangeLogId, RootRangePeerServer,
};
use opendb_consensus::write_unit::{
    ForwardCatalog, ForwardCopy, ForwardOutcome, ForwardResult, ForwardTable, UnitMode,
};
use opendb_sql::{
    ast::{CopyBinding, QueryResult, Statement},
    execution_budget::ExecutionBudget,
    executor::{CopyCommitGuard, PreparedQuery, RouteIntent, SqlEngine, merge_insert_results},
};
use opendb_storage::{
    commit_stream::{ColumnType, CommitRecord, Mutation, RangeMerge, RangeSplit},
    range_catalog::{RangeCatalog, RangeDescriptor},
    row_projection::WriteKey,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::sync::{Notify, OwnedMutexGuard, Semaphore};
use tokio::time::Instant;

const MAX_REPLAY_BYTES: usize = 3 * 1024 * 1024;
const MAX_REPLAY_STATEMENTS: usize = 128;
const ROOT_BOOTSTRAP_PENDING: &str = "root range bootstrap is pending. Retry the write.";

#[derive(Clone, Copy)]
pub(crate) struct UnitDeadlines {
    started: Instant,
    pub(crate) submission: Instant,
    pub(crate) outcome: Instant,
    retry: std::time::Duration,
}

impl UnitDeadlines {
    fn discovery(&self) -> Instant {
        self.started + self.retry
    }
}

#[derive(Clone, Debug)]
enum UnitStatement {
    // Constructed by the fixture forward entry and by `execute_sql`.
    #[allow(dead_code)]
    Sql(String),
    Copy(ForwardCopy),
    Parsed(Box<Statement>),
}

#[derive(Clone, Debug)]
struct LeaderUnit {
    clock_micros: i64,
    statements: Vec<UnitStatement>,
    expect: Option<Vec<ForwardResult>>,
    mode: UnitMode,
    implicit: bool,
    limit_results: bool,
}

struct CancelExecution(ExecutionBudget);

impl Drop for CancelExecution {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct PreparedUnit {
    records: Vec<CommitRecord>,
    results: Vec<ForwardResult>,
    catalog: ForwardCatalog,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProposedRangeSplit {
    pub source_range_id: RangeId,
    pub split_key: String,
    pub left_range_id: Option<RangeId>,
    pub right_range_id: Option<RangeId>,
    pub left_replica_node_ids: Option<Vec<u64>>,
    pub right_replica_node_ids: Option<Vec<u64>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RangeSplitProposalResult {
    pub left_range_id: RangeId,
    pub right_range_id: RangeId,
    pub tx_id: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProposedRangeMerge {
    pub source_range_ids: Vec<RangeId>,
    pub merged_range_id: Option<RangeId>,
    pub replica_node_ids: Option<Vec<u64>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RangeMergeProposalResult {
    pub merged_range_id: RangeId,
    pub tx_id: u64,
}

/// Durable state shared by every session attached to the same node: the root
/// range (WAL + consensus), the Phase E.2 commit worker and the optional raft
/// peer server. Cheap to clone — every clone drives the same storage.
#[derive(Clone, Debug)]
pub struct SharedDatabase {
    root_range: Arc<RootRange>,
    /// Standalone WAL writer and its session reservation state.
    commit_worker: Option<CommitWorker>,
    write_sequencer: Arc<tokio::sync::Mutex<()>>,
    reservations: Arc<KeyReservations>,
    peer_server: Option<Arc<RootRangePeerServer>>,
    /// Forwarding budgets and test-fixture peer map (design §3.7–§3.10).
    /// Shared through an `Arc` so every session clone observes the same
    /// deadlines once `main` configures them at startup.
    forward_config: Arc<ForwardRuntimeConfig>,
    query_worker: Arc<Semaphore>,
    /// Test-only switch that makes the next durable append land a record the
    /// SQL projection cannot rebuild. Lets the tests drive the post-durability
    /// failure path (a record that reached the WAL but cannot be replayed into
    /// a session's engine) without a fault-injection layer in storage.
    #[cfg(test)]
    fail_next_projection: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Debug)]
#[allow(dead_code)]
pub struct ForwardRuntimeConfig {
    write_deadline_ms: std::sync::atomic::AtomicU64,
    not_leader_retry_ms: std::sync::atomic::AtomicU64,
    test_enabled: std::sync::atomic::AtomicBool,
    tls_enabled: std::sync::atomic::AtomicBool,
    self_node_id: std::sync::atomic::AtomicU64,
    forward_port: std::sync::atomic::AtomicU16,
    peers: Mutex<BTreeMap<u64, String>>,
    // Origin-role counters for the §3.5 `/status` forwarding block.
    origin_attempted: std::sync::atomic::AtomicU64,
    origin_committed: std::sync::atomic::AtomicU64,
    origin_rejected: std::sync::atomic::AtomicU64,
    origin_not_sent: std::sync::atomic::AtomicU64,
    origin_outcome_unknown: std::sync::atomic::AtomicU64,
    // Leader-role snapshot source, registered by `main` when the TLS
    // ingress is built (enablement design §2.7 items 2 and 6).
    tls_counters: Mutex<Option<Arc<opendb_consensus::forward::TlsForwardCounters>>>,
    tls_slots: Mutex<Option<Arc<Semaphore>>>,
}

impl Default for ForwardRuntimeConfig {
    fn default() -> Self {
        Self {
            write_deadline_ms: std::sync::atomic::AtomicU64::new(
                opendb_consensus::not_leader_retry::DEFAULT_WRITE_DEADLINE_MS,
            ),
            not_leader_retry_ms: std::sync::atomic::AtomicU64::new(
                opendb_consensus::not_leader_retry::DEFAULT_NOT_LEADER_RETRY_MS,
            ),
            test_enabled: std::sync::atomic::AtomicBool::new(false),
            tls_enabled: std::sync::atomic::AtomicBool::new(false),
            self_node_id: std::sync::atomic::AtomicU64::new(u64::MAX),
            forward_port: std::sync::atomic::AtomicU16::new(7400),
            peers: Mutex::new(BTreeMap::new()),
            origin_attempted: std::sync::atomic::AtomicU64::new(0),
            origin_committed: std::sync::atomic::AtomicU64::new(0),
            origin_rejected: std::sync::atomic::AtomicU64::new(0),
            origin_not_sent: std::sync::atomic::AtomicU64::new(0),
            origin_outcome_unknown: std::sync::atomic::AtomicU64::new(0),
            tls_counters: Mutex::new(None),
            tls_slots: Mutex::new(None),
        }
    }
}

#[derive(Debug, Default)]
struct KeyReservations {
    state: Mutex<ReservationState>,
    released: Notify,
}

#[derive(Debug, Default)]
struct ReservationState {
    next_owner: u64,
    keys: BTreeMap<WriteKey, u64>,
    waiting: BTreeMap<u64, u64>,
}

#[derive(Debug)]
struct ReservationOwner {
    reservations: Arc<KeyReservations>,
    id: u64,
}

impl ReservationOwner {
    fn new(reservations: Arc<KeyReservations>) -> Self {
        let id = {
            let mut state = reservations.state.lock().expect("reservation state");
            state.next_owner += 1;
            state.next_owner
        };
        Self { reservations, id }
    }

    fn reserve(
        &self,
        keys: Vec<WriteKey>,
        acquired: &mut Vec<WriteKey>,
    ) -> OpenDbResult<Option<ReservationWait<'_>>> {
        let mut state = self.reservations.state.lock().expect("reservation state");
        if let Some(blocker) = keys
            .iter()
            .filter_map(|key| state.keys.get(key))
            .copied()
            .find(|owner| *owner != self.id)
        {
            let mut next = Some(blocker);
            while let Some(owner) = next {
                if owner == self.id {
                    return Err(OpenDbError::Sql("40P01: deadlock detected".to_owned()));
                }
                next = state.waiting.get(&owner).copied();
            }
            state.waiting.insert(self.id, blocker);
            return Ok(Some(ReservationWait(self)));
        }
        for key in keys {
            if let std::collections::btree_map::Entry::Vacant(entry) = state.keys.entry(key) {
                acquired.push(entry.key().clone());
                entry.insert(self.id);
            }
        }
        Ok(None)
    }
}

impl Drop for ReservationOwner {
    fn drop(&mut self) {
        let mut state = self.reservations.state.lock().expect("reservation state");
        let held_keys = state.keys.len();
        state.keys.retain(|_, owner| *owner != self.id);
        state.waiting.retain(|_, blocker| *blocker != self.id);
        if state.keys.len() != held_keys {
            self.reservations.released.notify_waiters();
        }
    }
}

/// Reservations made during staging are visible only under the write sequencer.
struct StatementReservations<'a> {
    owner: &'a ReservationOwner,
    acquired: Vec<WriteKey>,
    wait: Option<ReservationWait<'a>>,
}

impl StatementReservations<'_> {
    fn reserve(&mut self, keys: Vec<WriteKey>) -> OpenDbResult<()> {
        self.wait = self.owner.reserve(keys, &mut self.acquired)?;
        if self.wait.is_some() {
            return Err(OpenDbError::Sql("waiting for key reservation".to_owned()));
        }
        Ok(())
    }

    fn keep(&mut self, write_keys: &[WriteKey]) {
        self.acquired
            .retain(|key| write_keys.binary_search(key).is_err());
    }
}

impl Drop for StatementReservations<'_> {
    fn drop(&mut self) {
        let mut state = self
            .owner
            .reservations
            .state
            .lock()
            .expect("reservation state");
        for key in &self.acquired {
            state.keys.remove(key);
        }
    }
}

struct ReservationWait<'a>(&'a ReservationOwner);

impl Drop for ReservationWait<'_> {
    fn drop(&mut self) {
        self.0
            .reservations
            .state
            .lock()
            .expect("reservation state")
            .waiting
            .remove(&self.0.id);
    }
}

#[derive(Debug)]
pub struct Database {
    shared: SharedDatabase,
    engine: SqlEngine,
    range_catalog: Arc<RangeCatalog>,
    /// Watermark pair (wal_generation, wal_len) of the stream
    /// engine describes (design sections 7.1, 8.5): the pair, never
    /// the bare length, decides whether a refresh can be skipped, so
    /// a WAL regrown through an old length after rotation still
    /// rebuilds. (0, 0) is the invalid value.
    last_replayed_wal: (u64, u64),
    /// Guard of the COPY the last write belonged to, taken by the caller that
    /// owns the commit (autocommit here, `Session` for a transaction).
    last_copy_guard: Option<CopyCommitGuard>,
    #[cfg(test)]
    refresh_engine_from_wal_replay_count: usize,
}

/// The three fields that describe one consistent view of the durable commit
/// stream. They are only ever captured and restored together.
#[derive(Debug)]
struct OpenerSnapshot {
    engine: SqlEngine,
    range_catalog: Arc<RangeCatalog>,
    wal: (u64, u64),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatabaseRecoveryStatus {
    pub root_descriptor_known: bool,
    pub wal_replay_completed: bool,
    pub last_replayed_tx_id: Option<u64>,
    pub last_replayed_ts: Option<u64>,
    pub archive_metadata_replayed: bool,
    pub range_catalog: RangeCatalogStatusSnapshot,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RangeCatalogStatusSnapshot {
    pub active_range_count: usize,
    pub last_split_tx_id: Option<u64>,
    pub last_merge_tx_id: Option<u64>,
}

impl SharedDatabase {
    /// Opens the durable state once per node. Session-scoped `Database`
    /// instances then reuse it through `Database::attach`.
    pub async fn open_with_root_range(root_range: Arc<RootRange>) -> OpenDbResult<Self> {
        Self::open(root_range, None).await
    }

    pub async fn open_with_root_range_peer_server(
        root_range: Arc<RootRange>,
        peer_server: Arc<RootRangePeerServer>,
    ) -> OpenDbResult<Self> {
        Self::open(root_range, Some(peer_server)).await
    }

    async fn open(
        root_range: Arc<RootRange>,
        peer_server: Option<Arc<RootRangePeerServer>>,
    ) -> OpenDbResult<Self> {
        match root_range.ensure_bootstrapped().await {
            Ok(()) => {}
            Err(OpenDbError::NotLeader { .. }) => {}
            Err(error) => return Err(error),
        }
        let commit_worker =
            (!root_range.is_raft_backed()).then(|| CommitWorker::spawn(Arc::clone(&root_range)));
        Ok(Self {
            root_range,
            commit_worker,
            write_sequencer: Arc::new(tokio::sync::Mutex::new(())),
            reservations: Arc::new(KeyReservations::default()),
            peer_server,
            forward_config: Arc::new(ForwardRuntimeConfig::default()),
            query_worker: Arc::new(Semaphore::new(1)),
            #[cfg(test)]
            fail_next_projection: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }

    pub fn root_range(&self) -> &Arc<RootRange> {
        &self.root_range
    }

    /// Applies the configured write deadline `D` to this node and to the
    /// consensus proposal lane (design §3.8).
    pub fn configure_write_deadline(&self, write_deadline_ms: u64) {
        self.forward_config
            .write_deadline_ms
            .store(write_deadline_ms, std::sync::atomic::Ordering::SeqCst);
        self.root_range
            .set_write_deadline(std::time::Duration::from_millis(write_deadline_ms));
    }

    pub fn configure_not_leader_retry(&self, not_leader_retry_ms: u64) {
        self.forward_config
            .not_leader_retry_ms
            .store(not_leader_retry_ms, std::sync::atomic::Ordering::SeqCst);
    }

    /// Enables test-fixture forwarding (design §3.10): only ever called
    /// from `main` behind the `test-forward-auth` feature gate.
    #[allow(dead_code)]
    pub fn configure_test_forwarding(&self, self_node_id: u64, peers: BTreeMap<u64, String>) {
        self.forward_config
            .test_enabled
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.forward_config
            .self_node_id
            .store(self_node_id, std::sync::atomic::Ordering::SeqCst);
        *self
            .forward_config
            .peers
            .lock()
            .expect("forward peer map lock poisoned") = peers;
    }

    #[allow(dead_code)]
    pub fn test_forwarding_enabled(&self) -> bool {
        self.forward_config
            .test_enabled
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Enables production TLS forwarding (ODB-RAFT-11i, spec §11.2;
    /// enablement design §2.7 item 2). Called from `main` when
    /// `OPENDB_FORWARD_WRITES=on` passed the startup gate, together with
    /// the TLS ingress. Explicit entries take precedence over current
    /// effective membership addresses combined with `forward_port`.
    #[allow(dead_code)]
    pub fn configure_tls_forwarding(
        &self,
        self_node_id: u64,
        forward_port: u16,
        explicit_peers: BTreeMap<u64, String>,
    ) {
        self.forward_config
            .tls_enabled
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.forward_config
            .self_node_id
            .store(self_node_id, std::sync::atomic::Ordering::SeqCst);
        self.forward_config
            .forward_port
            .store(forward_port, std::sync::atomic::Ordering::SeqCst);
        *self
            .forward_config
            .peers
            .lock()
            .expect("forward peer map lock poisoned") = explicit_peers;
    }

    pub fn tls_forwarding_enabled(&self) -> bool {
        self.forward_config
            .tls_enabled
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Registers the leader counters of the TLS forward ingress built by
    /// `main`, so `/status` can snapshot them (§3.5).
    pub fn register_tls_forward_counters(
        &self,
        counters: Arc<opendb_consensus::forward::TlsForwardCounters>,
        slots: Arc<Semaphore>,
    ) {
        *self
            .forward_config
            .tls_counters
            .lock()
            .expect("forward counters lock poisoned") = Some(counters);
        *self
            .forward_config
            .tls_slots
            .lock()
            .expect("forward slots lock poisoned") = Some(slots);
    }

    /// §3.5 `/status` `forwarding` block. Present only in Raft mode;
    /// `ingress_listening`/`last_error` come from `main`, which owns the
    /// ingress task (enablement design §2.7 items 3 and 6).
    pub fn forwarding_status(
        &self,
        ingress_listening: bool,
        last_error: Option<String>,
    ) -> Option<opendb_consensus::forward::ForwardingStatus> {
        if !self.root_range.is_raft_backed() {
            return None;
        }
        let counters = self
            .forward_config
            .tls_counters
            .lock()
            .expect("forward counters lock poisoned")
            .clone();
        let slots = self
            .forward_config
            .tls_slots
            .lock()
            .expect("forward slots lock poisoned")
            .clone();
        let leader = match (counters, slots) {
            (Some(counters), Some(slots)) => counters.snapshot(
                (opendb_consensus::forward::MAX_FORWARD_SLOTS
                    .saturating_sub(slots.available_permits())) as u64,
            ),
            _ => opendb_consensus::forward::ForwardLeaderCounters::default(),
        };
        let load = |counter: &std::sync::atomic::AtomicU64| {
            counter.load(std::sync::atomic::Ordering::SeqCst)
        };
        Some(opendb_consensus::forward::ForwardingStatus {
            enabled: self.tls_forwarding_enabled() || self.test_forwarding_enabled(),
            ingress_listening,
            last_error,
            origin: opendb_consensus::forward::ForwardOriginCounters {
                attempted: load(&self.forward_config.origin_attempted),
                committed: load(&self.forward_config.origin_committed),
                rejected: load(&self.forward_config.origin_rejected),
                not_sent: load(&self.forward_config.origin_not_sent),
                outcome_unknown: load(&self.forward_config.origin_outcome_unknown),
            },
            leader,
        })
    }

    fn inc_origin(&self, counter: &std::sync::atomic::AtomicU64) {
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Classifies one returned forward outcome into the origin counters.
    /// `Completed` (a fenced dry-run/read result) increments only
    /// `attempted`: nothing was committed.
    fn record_forward_outcome(&self, outcome: &ForwardOutcome) {
        match outcome {
            ForwardOutcome::Committed { .. } => {
                self.inc_origin(&self.forward_config.origin_committed)
            }
            ForwardOutcome::Rejected { .. } => {
                self.inc_origin(&self.forward_config.origin_rejected)
            }
            ForwardOutcome::Unknown { .. } => {
                self.inc_origin(&self.forward_config.origin_outcome_unknown)
            }
            ForwardOutcome::Completed { .. } => {}
        }
    }

    /// The originating-node `(D, S, R)` budgets for one statement
    /// (design §3.8) from the configured millisecond values.
    pub fn write_budgets(&self) -> opendb_consensus::not_leader_retry::WriteBudgets {
        opendb_consensus::not_leader_retry::write_budgets(
            self.forward_config
                .write_deadline_ms
                .load(std::sync::atomic::Ordering::SeqCst),
            self.forward_config
                .not_leader_retry_ms
                .load(std::sync::atomic::Ordering::SeqCst),
        )
    }

    fn unit_deadlines(&self, started: Instant) -> UnitDeadlines {
        let budgets = self.write_budgets();
        UnitDeadlines {
            started,
            submission: started + budgets.submission,
            outcome: started + budgets.deadline,
            retry: budgets.discovery,
        }
    }

    pub fn not_leader_retry_ms(&self) -> u64 {
        self.forward_config
            .not_leader_retry_ms
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Forward one unit to the leader named by `leader_id` through the
    /// configured fixture peer map (design §3.7). Definite `NotSent`
    /// failures never sent SQL and may re-enter leader resolution
    /// within `R`; `AfterSend` failures follow the mode table in §3.7.
    #[cfg(feature = "test-forward-auth")]
    async fn forward_to_leader(
        &self,
        leader_id: u64,
        unit: &opendb_consensus::forward::WriteUnit,
        request_id: u64,
        deadlines: UnitDeadlines,
    ) -> Result<ForwardOutcome, opendb_consensus::forward::ForwardClientError> {
        use opendb_consensus::forward::ForwardClientError;
        let addr = {
            let peers = self
                .forward_config
                .peers
                .lock()
                .expect("forward peer map lock poisoned");
            peers.get(&leader_id).cloned()
        }
        .ok_or_else(|| {
            ForwardClientError::NotSent(format!(
                "no forward peer configured for leader {leader_id}"
            ))
        })?;
        let self_node_id = self
            .forward_config
            .self_node_id
            .load(std::sync::atomic::Ordering::SeqCst);
        opendb_consensus::forward::forward_unit_until(
            &addr,
            self_node_id,
            leader_id,
            unit,
            deadlines.submission,
            deadlines.outcome,
            request_id,
        )
        .await
    }

    /// Forward one unit over mutually authenticated TLS 1.3 (`opendb-forward/1`)
    /// to the leader named by `leader_id` (ODB-RAFT-11i, spec §11.2).
    /// Addresses come from the explicit `OPENDB_FORWARD_PEERS` map when present,
    /// otherwise from the current effective membership address plus `forward_port`.
    async fn forward_to_leader_tls(
        &self,
        leader_id: u64,
        unit: &opendb_consensus::forward::WriteUnit,
        request_id: u64,
        deadlines: UnitDeadlines,
    ) -> Result<ForwardOutcome, opendb_consensus::forward::ForwardClientError> {
        use opendb_consensus::forward::ForwardClientError;
        let Some(peer_tls) = self.root_range.peer_tls() else {
            return Err(ForwardClientError::NotSent(
                "peer TLS runtime unavailable for forwarding".to_owned(),
            ));
        };
        if !self.root_range.peer_fleet_enforced() {
            return Err(ForwardClientError::NotSent(
                "peer fleet is not enforced".to_owned(),
            ));
        }
        let membership_addr = self.root_range.effective_member_addr(leader_id);
        let forward_port = self
            .forward_config
            .forward_port
            .load(std::sync::atomic::Ordering::SeqCst);
        let explicit = self
            .forward_config
            .peers
            .lock()
            .expect("forward peer map lock poisoned")
            .clone();
        let addr = crate::config::resolve_forward_peer_addr(
            leader_id,
            membership_addr.as_deref(),
            forward_port,
            &explicit,
        )
        .ok_or_else(|| {
            ForwardClientError::NotSent(format!(
                "no forward peer address available for leader {leader_id}"
            ))
        })?;
        let self_node_id = self
            .forward_config
            .self_node_id
            .load(std::sync::atomic::Ordering::SeqCst);
        let now = Instant::now();
        let submission = deadlines.submission.saturating_duration_since(now);
        let deadline = deadlines.outcome.saturating_duration_since(now);
        opendb_consensus::forward::forward_unit_tls(
            &peer_tls,
            &addr,
            self_node_id,
            leader_id,
            unit,
            submission,
            deadline,
            request_id,
        )
        .await
    }

    /// Executes a unit received over the production TLS forward ingress
    /// (ODB-RAFT-11i, spec §11.2, §12.1), re-checking `peer_fleet_enforced()`,
    /// stream admission, and monotonic clock suspend before execution and
    /// through the final enqueue poll.
    ///
    /// Called from the TLS forward ingress built in `main` when
    /// `OPENDB_FORWARD_WRITES=on` passed the startup gate (enablement
    /// design §2.7 item 2); also exercised directly by the in-process
    /// TLS forwarding tests.
    #[allow(dead_code)]
    pub async fn execute_tls_forward_unit(
        &self,
        envelope: opendb_consensus::forward::TlsForwardEnvelope,
    ) -> ForwardOutcome {
        if !self.root_range.peer_fleet_enforced() {
            return self.rejected_pre_dispatch("57P03", "peer fleet is not enforced");
        }
        if let Some(peer_tls) = self.root_range.peer_tls()
            && peer_tls
                .authorize_stream_admission(&opendb_consensus::peer_tls::StreamAuth::Tls(
                    envelope.stream_auth.clone(),
                ))
                .is_err()
        {
            return self.rejected_pre_dispatch("57P03", "forward TLS stream admission refused");
        }
        // On Linux, SystemMonotonicClock detects host suspend via
        // CLOCK_BOOTTIME - CLOCK_MONOTONIC (OQ-11, 2026-12-21).
        if envelope.suspend_guard.has_suspended(&*envelope.clock) {
            return self.rejected_pre_dispatch("57P03", "monotonic clock suspend detected");
        }
        let now_clk = envelope.clock.now();
        if now_clk >= envelope.submission_cutoff {
            return self.rejected_pre_dispatch("57P03", "forward submission deadline expired");
        }
        let now_inst = Instant::now();
        let guard = opendb_consensus::root_range::ForwardSubmissionGuard {
            clock: Arc::clone(&envelope.clock),
            suspend_guard: envelope.suspend_guard,
            submission_cutoff: envelope.submission_cutoff,
            require_fleet_enforced: true,
        };
        let unit = LeaderUnit {
            clock_micros: envelope.envelope.clock_micros,
            statements: envelope
                .envelope
                .statements
                .into_iter()
                .map(|statement| match statement {
                    opendb_consensus::write_unit::ForwardStatement::Sql(sql) => {
                        UnitStatement::Sql(sql)
                    }
                    opendb_consensus::write_unit::ForwardStatement::Copy(copy) => {
                        UnitStatement::Copy(copy)
                    }
                })
                .collect(),
            expect: envelope.envelope.expect,
            mode: envelope.envelope.mode,
            implicit: envelope.envelope.implicit,
            limit_results: true,
        };
        // Derive Tokio Instant deadlines from the single ForwardBudgetsAnchor
        // carried in `envelope.clock` / `*_cutoff` (P0-3, P2-2).
        let deadlines = UnitDeadlines {
            started: now_inst,
            submission: now_inst + envelope.submission_cutoff.saturating_sub(now_clk),
            outcome: now_inst + envelope.outcome_cutoff.saturating_sub(now_clk),
            retry: std::time::Duration::ZERO,
        };
        self.execute_leader_unit_with_guard(&unit, deadlines, Some(guard))
            .await
    }

    #[cfg(feature = "test-forward-auth")]
    pub async fn execute_forward_unit(
        &self,
        envelope: opendb_consensus::forward::ForwardEnvelope,
    ) -> ForwardOutcome {
        let unit = LeaderUnit {
            clock_micros: envelope.clock_micros,
            statements: envelope
                .statements
                .into_iter()
                .map(|statement| match statement {
                    opendb_consensus::write_unit::ForwardStatement::Sql(sql) => {
                        UnitStatement::Sql(sql)
                    }
                    opendb_consensus::write_unit::ForwardStatement::Copy(copy) => {
                        UnitStatement::Copy(copy)
                    }
                })
                .collect(),
            expect: envelope.expect,
            mode: envelope.mode,
            implicit: envelope.implicit,
            limit_results: true,
        };
        let deadlines = UnitDeadlines {
            started: Instant::now(),
            submission: envelope.submission_deadline,
            outcome: envelope.outcome_deadline,
            retry: std::time::Duration::ZERO,
        };
        self.execute_leader_unit(&unit, deadlines).await
    }

    fn rejected_pre_dispatch(&self, sqlstate: &str, message: impl Into<String>) -> ForwardOutcome {
        let hint = match self.root_range.check_proposal_leader() {
            Err(OpenDbError::NotLeader {
                leader_id,
                leader_addr,
            }) => leader_hint_from_not_leader(leader_id, leader_addr.as_deref()),
            _ => None,
        };
        ForwardOutcome::Rejected {
            sqlstate: sqlstate.to_owned(),
            message: bounded_error_text(message.into()),
            hint,
            statement_index: None,
            pre_dispatch: true,
        }
    }

    async fn execute_leader_unit(
        &self,
        unit: &LeaderUnit,
        deadlines: UnitDeadlines,
    ) -> ForwardOutcome {
        self.execute_leader_unit_with_guard(unit, deadlines, None)
            .await
    }

    async fn execute_leader_unit_with_guard(
        &self,
        unit: &LeaderUnit,
        deadlines: UnitDeadlines,
        submission_guard: Option<opendb_consensus::root_range::ForwardSubmissionGuard>,
    ) -> ForwardOutcome {
        let remaining = match unit.validate() {
            Ok(remaining) => remaining,
            Err(error) => return error_to_rejected(&error, None),
        };
        let mut ever_prepared = false;
        loop {
            // P0-3: check fleet, suspend, and submission cutoff BEFORE
            // begin_proposal_until, deriving the Instant deadline from the
            // single ForwardBudgetsAnchor clock when present.
            let submission_deadline = if let Some(ref guard) = submission_guard {
                let pre = !ever_prepared;
                let reject = |msg: &str| {
                    if pre {
                        self.rejected_pre_dispatch("57P03", msg)
                    } else {
                        rejected_outcome("57P03", msg, None)
                    }
                };
                if guard.require_fleet_enforced && !self.root_range.peer_fleet_enforced() {
                    return reject("peer fleet is not enforced");
                }
                // On Linux, SystemMonotonicClock detects host suspend via
                // CLOCK_BOOTTIME - CLOCK_MONOTONIC (OQ-11, 2026-12-21).
                if guard.suspend_guard.has_suspended(&*guard.clock) {
                    return reject("monotonic clock suspend detected before prepare");
                }
                let now_clk = guard.clock.now();
                if now_clk >= guard.submission_cutoff {
                    return reject("forward submission deadline expired");
                }
                Instant::now() + guard.submission_cutoff.saturating_sub(now_clk)
            } else {
                deadlines.submission
            };
            if self.root_range.raft_bootstrap_pending() {
                // Preserve the leader hint before refusing local execution.
                return match self.root_range.check_proposal_leader() {
                    Ok(()) => rejected_outcome("57P03", ROOT_BOOTSTRAP_PENDING, None),
                    Err(error) => error_to_rejected(&error, None),
                };
            }
            let mut proposal = match self
                .root_range
                .begin_proposal_until(submission_deadline)
                .await
            {
                Ok(proposal) => proposal,
                Err(error) => return error_to_rejected(&error, None),
            };
            ever_prepared = true;
            if let Some(ref guard) = submission_guard {
                if guard.require_fleet_enforced && !self.root_range.peer_fleet_enforced() {
                    return rejected_outcome("57P03", "peer fleet is not enforced", None);
                }
                // On Linux, SystemMonotonicClock detects host suspend via
                // CLOCK_BOOTTIME - CLOCK_MONOTONIC (OQ-11, 2026-12-21).
                if guard.suspend_guard.has_suspended(&*guard.clock) {
                    return rejected_outcome(
                        "57P03",
                        "monotonic clock suspend detected after prepare",
                        None,
                    );
                }
                if guard.clock.now() >= guard.submission_cutoff {
                    return rejected_outcome(
                        "57P03",
                        "forward submission deadline expired after prepare",
                        None,
                    );
                }
                proposal = proposal.with_submission_guard(guard.clone());
            }
            let worker = match Arc::clone(&self.query_worker).try_acquire_owned() {
                Ok(worker) => worker,
                Err(_) => return rejected_outcome("57P03", "query worker is busy", None),
            };
            let snapshot = proposal.shared_snapshot();
            let shared = self.clone();
            let budget = ExecutionBudget::new(submission_deadline.into_std());
            let _cancel = CancelExecution(budget.clone());
            let work = unit.clone();
            let execute = tokio::task::spawn_blocking(move || {
                let _worker = worker;
                work.prepare(shared, &snapshot, budget, remaining)
            });
            let prepared = match tokio::time::timeout_at(submission_deadline, execute).await {
                Ok(Ok(prepared)) => prepared,
                Ok(Err(error)) => return rejected_outcome("XX000", error.to_string(), None),
                Err(_) => {
                    return rejected_outcome("57P03", "SQL preparation deadline expired", None);
                }
            };
            let error = match prepared {
                Ok(prepared) if unit.mode == UnitMode::Commit && !prepared.records.is_empty() => {
                    match proposal
                        .commit_until(prepared.records, deadlines.outcome)
                        .await
                    {
                        Ok(outcome) if outcome.applied => {
                            return ForwardOutcome::Committed {
                                log_id: outcome.log_id,
                                first_tx_id: outcome.first_tx_id,
                                last_tx_id: outcome.last_tx_id,
                                record_count: outcome.record_count,
                                results: prepared.results,
                            };
                        }
                        Ok(outcome) => {
                            return rejected_outcome(
                                "XX000",
                                outcome
                                    .rejected_reason
                                    .unwrap_or_else(|| "committed no-op".to_owned()),
                                None,
                            );
                        }
                        Err(OpenDbError::OutcomeUnknown(message)) => {
                            return ForwardOutcome::Unknown { message };
                        }
                        Err(error) => error,
                    }
                }
                prepared => {
                    match proposal
                        .confirm_read_index(
                            submission_deadline.saturating_duration_since(Instant::now()),
                        )
                        .await
                    {
                        Ok(()) => {
                            return match prepared {
                                Ok(prepared) => ForwardOutcome::Completed {
                                    results: prepared.results,
                                    catalog: prepared.catalog,
                                },
                                Err((error, index)) => error_to_rejected(&error, index),
                            };
                        }
                        Err(error) => error,
                    }
                }
            };
            match error {
                OpenDbError::Busy(ref message) if message == "stale proposal base" => continue,
                error => return error_to_rejected(&error, None),
            }
        }
    }

    /// Append `records` durably and return the WAL byte length once the round
    /// that carried them is fsynced.
    ///
    /// This is the node's single serialisation point for writes. Callers hand
    /// over records prepared against *some* view of the commit stream, whose
    /// tx ids may already be stale, so `renumber` re-derives them from the live
    /// tail. Allocation, append and durability all happen under one lock: the
    /// tail this writer numbers from already contains every record the previous
    /// writer committed, so two sessions can never stamp the same id and the
    /// "strictly increasing tx_id" replay invariant cannot reject a valid batch.
    ///
    /// The lock also means one commit-worker round per writer. That is the
    /// price of allocating ids from the durable stream; the E.2 coalescing
    /// inside a round still applies to the raft path, which serialises through
    /// consensus and does not go through here.
    async fn append(&self, records: Vec<CommitRecord>, renumber: bool) -> OpenDbResult<u64> {
        let sequencer = Arc::clone(&self.write_sequencer).lock_owned().await;
        self.append_sequenced(records, renumber, &sequencer).await
    }

    async fn append_sequenced(
        &self,
        records: Vec<CommitRecord>,
        renumber: bool,
        _sequencer: &OwnedMutexGuard<()>,
    ) -> OpenDbResult<u64> {
        // Only standalone writes may allocate IDs by replaying the WAL.
        let commit_worker = self.commit_worker.as_ref().ok_or_else(|| {
            OpenDbError::Storage("Raft writes require a reserved SQL unit".to_owned())
        })?;
        let batch = if renumber {
            let base = self.durable_tail_tx_id().await?;
            // Design §3.3: Proposal::commit allocates IDs from the pinned
            // tail with checked arithmetic; overflow discards the batch.
            let mut batch = Vec::with_capacity(records.len());
            for (offset, record) in records.into_iter().enumerate() {
                let tx_id = checked_tx_id(base, offset)?;
                batch.push(renumber_record(record, tx_id));
            }
            batch
        } else {
            records
        };
        commit_worker.commit(batch).await
    }

    /// `append` for a batch carrying COPY records. Under the same write
    /// sequencer, the canonical stream is replayed into a fresh engine and the
    /// batch is validated against it before anything is written: every COPY
    /// target must still be the table it pinned (`55000`), and every row must
    /// still satisfy the key and constraints (`23505`/`23503` with the COPY
    /// line). A session projection can be stale by a concurrent DDL or a
    /// sibling COPY; this is the one place that sees the durable truth.
    async fn append_guarded(
        &self,
        records: Vec<CommitRecord>,
        guards: Vec<(usize, CopyCommitGuard)>,
    ) -> OpenDbResult<u64> {
        let sequencer = Arc::clone(&self.write_sequencer).lock_owned().await;
        self.append_guarded_sequenced(records, guards, &sequencer)
            .await
    }

    /// The body of `append_guarded` for a caller that already holds the write
    /// sequencer, like `append_sequenced`.
    async fn append_guarded_sequenced(
        &self,
        records: Vec<CommitRecord>,
        guards: Vec<(usize, CopyCommitGuard)>,
        _sequencer: &OwnedMutexGuard<()>,
    ) -> OpenDbResult<u64> {
        // The commit-worker precondition comes first (design
        // section 7.3): in Raft mode this path must refuse before
        // paying a replay, and after rotation that replay is
        // suffix-only, so refusing first is also the only order
        // that cannot misread a suffix as history.
        let commit_worker = self.commit_worker.as_ref().ok_or_else(|| {
            OpenDbError::Storage("Raft writes require a reserved SQL unit".to_owned())
        })?;
        let (durable, _) = self.root_range.replay_with_wal_len().await?;
        let base = durable
            .last()
            .map(|record| record.tx_id.0)
            .unwrap_or_default();
        let mut batch = Vec::with_capacity(records.len());
        for (offset, record) in records.into_iter().enumerate() {
            let tx_id = checked_tx_id(base, offset)?;
            batch.push(renumber_record(record, tx_id));
        }
        let mut canonical = SqlEngine::from_commits(durable)?;
        canonical.validate_copy_commits(&batch, &guards)?;
        commit_worker.commit(batch).await
    }

    async fn submit_admin<T>(
        &self,
        prepare: impl Fn(&RangeCatalog) -> OpenDbResult<(Mutation, T)>,
    ) -> OpenDbResult<(u64, T)> {
        if self.root_range.is_raft_backed() {
            let deadlines = self.unit_deadlines(Instant::now());
            loop {
                let proposal = self
                    .root_range
                    .begin_proposal_until(deadlines.submission)
                    .await?;
                let prepared = prepare(proposal.range_catalog());
                let (mutation, result) = match prepared {
                    Ok(value) => value,
                    Err(error) => {
                        match proposal
                            .confirm_read_index(
                                deadlines
                                    .submission
                                    .saturating_duration_since(Instant::now()),
                            )
                            .await
                        {
                            Err(OpenDbError::Busy(message)) if message == "stale proposal base" => {
                                continue;
                            }
                            fence => fence?,
                        }
                        return Err(error);
                    }
                };
                let record = CommitRecord::new(
                    opendb_common::TransactionId(0),
                    opendb_common::LogicalTimestamp(0),
                    vec![mutation],
                );
                match proposal.commit_until(vec![record], deadlines.outcome).await {
                    Err(OpenDbError::Busy(message)) if message == "stale proposal base" => continue,
                    outcome => {
                        return Ok((
                            outcome?
                                .into_applied()?
                                .first_tx_id
                                .expect("admin write allocated an ID"),
                            result,
                        ));
                    }
                }
            }
        }

        let _sequencer = self.write_sequencer.lock().await;
        self.root_range.check_proposal_leader()?;
        let records = self.root_range.replay().await?;
        let catalog = RangeCatalog::rebuild(&records)?;
        let (mutation, result) = prepare(&catalog)?;
        let tx_id = checked_tx_id(records.last().map_or(0, |record| record.tx_id.0), 0)?;
        let record = CommitRecord::new(
            opendb_common::TransactionId(tx_id),
            opendb_common::LogicalTimestamp(tx_id),
            vec![mutation],
        );
        self.root_range
            .submit(RootRangeCommand::single(record))
            .await?;
        Ok((tx_id, result))
    }

    /// Tx id of the last record already in the WAL. Only meaningful under the
    /// write sequencer lock: every appender allocates from it while holding
    /// the lock, so no other writer can take the same id in between.
    async fn durable_tail_tx_id(&self) -> OpenDbResult<u64> {
        Ok(self
            .root_range
            .replay_with_wal_len()
            .await?
            .0
            .last()
            .map(|record| record.tx_id.0)
            .unwrap_or_default())
    }

    /// Re-reads the canonical commit stream and returns a fresh recovery status
    /// snapshot. Lives on the shared handle so the health and bootstrap loops
    /// do not have to open a session (and replay the whole WAL into a
    /// projection they immediately throw away) just to read it.
    pub async fn compute_recovery_status(&self) -> OpenDbResult<DatabaseRecoveryStatus> {
        DatabaseRecoveryStatus::compute(self.root_range()).await
    }

    pub async fn ensure_root_range_bootstrapped(&self) -> OpenDbResult<()> {
        self.root_range().ensure_bootstrapped().await
    }

    /// Test-only: makes the next durable append land a record the SQL
    /// projection cannot rebuild, which is how a real post-durability failure
    /// (corrupt record, projection bug) reaches a session.
    #[cfg(test)]
    pub(super) fn fail_next_projection(&self) {
        self.fail_next_projection
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    fn take_projection_fault(&self, record: &CommitRecord) -> OpenDbResult<CommitRecord> {
        if self
            .fail_next_projection
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Ok(CommitRecord::new(
                record.tx_id,
                record.ts,
                vec![Mutation::DropTable {
                    table: "table-that-never-existed".to_owned(),
                }],
            ));
        }
        Ok(record.clone())
    }
}

impl Database {
    /// Convenience constructor for tests that drive one projection directly
    /// instead of going through `Session`.
    #[cfg(test)]
    pub async fn open_with_root_range(root_range: Arc<RootRange>) -> OpenDbResult<Self> {
        Self::attach(SharedDatabase::open_with_root_range(root_range).await?).await
    }

    /// Builds a private checkpoint `Database` over a pinned leader
    /// snapshot (design §3.1 step 3): execution mutates only this
    /// checkpoint; the pinned records stay immutable for stamping.
    fn checkpoint_database(
        shared: SharedDatabase,
        snapshot: &opendb_consensus::root_range::SemanticAppendSnapshot,
        clock_micros: i64,
        budget: ExecutionBudget,
    ) -> Self {
        let (projection, range_catalog, next_tx, wal_watermark) = snapshot.sql_state();
        Self {
            shared,
            engine: SqlEngine::checkpoint(projection, next_tx, clock_micros, budget),
            range_catalog,
            last_replayed_wal: wal_watermark,
            last_copy_guard: None,
            #[cfg(test)]
            refresh_engine_from_wal_replay_count: 0,
        }
    }

    /// Builds a session-local `Database` projection (engine + range catalog)
    /// over shared storage. The projection is rebuilt from the commit stream at
    /// attach time; later appends are picked up by `refresh_engine_from_wal`.
    pub async fn attach(shared: SharedDatabase) -> OpenDbResult<Self> {
        if shared.root_range.is_raft_backed() {
            let snapshot = shared.root_range.pin_semantic_snapshot().await?;
            let (projection, range_catalog, next_tx, last_replayed_wal) = snapshot.sql_state();
            return Ok(Self {
                shared,
                engine: SqlEngine::from_projection(projection, next_tx),
                range_catalog,
                last_replayed_wal,
                last_copy_guard: None,
                #[cfg(test)]
                refresh_engine_from_wal_replay_count: 0,
            });
        }
        let (records, last_replayed_wal) = shared.root_range.replay_with_wal_len().await?;
        let range_catalog = RangeCatalog::rebuild(&records)?;
        let engine = SqlEngine::from_commits(records)?;

        Ok(Self {
            shared,
            engine,
            range_catalog: Arc::new(range_catalog),
            last_replayed_wal,
            last_copy_guard: None,
            #[cfg(test)]
            refresh_engine_from_wal_replay_count: 0,
        })
    }

    /// Read-only column list of a table in this session's projection.
    pub fn table_columns(&self, table: &str) -> Option<Vec<(String, ColumnType)>> {
        self.engine.table_columns(table)
    }

    #[allow(dead_code)]
    pub async fn execute(&mut self, statement: Statement) -> OpenDbResult<QueryResult> {
        self.execute_with_clock(statement, None).await
    }

    /// Execute with the unit clock captured by the origin (design §3.6):
    /// `now()`, `CURRENT_TIMESTAMP` and `DEFAULT now()` read this clock
    /// for the duration of the statement. `None` keeps the wall clock.
    pub(crate) async fn execute_with_clock(
        &mut self,
        statement: Statement,
        clock_micros: Option<i64>,
    ) -> OpenDbResult<QueryResult> {
        let previous = self.engine.clock_micros();
        self.engine.set_clock_micros(clock_micros);
        let result = self.execute_inner(statement).await;
        // Transaction openers snapshot the engine (clock included), so
        // only restore when no transaction snapshot captured it: the
        // snapshot clone carries the statement clock either way, which
        // is exactly the replay behaviour §3.6 requires inside BEGIN.
        self.engine.set_clock_micros(previous);
        result
    }

    async fn execute_inner(&mut self, statement: Statement) -> OpenDbResult<QueryResult> {
        if statement.is_read() {
            self.refresh_engine_from_wal().await?;
            return self.execute_read(statement).await;
        }
        if self.shared.root_range.is_raft_backed() {
            let unit = LeaderUnit::autocommit(
                UnitStatement::Parsed(Box::new(statement)),
                self.engine
                    .clock_micros()
                    .unwrap_or_else(opendb_sql::executor::now_micros),
                false,
            );
            let outcome = self
                .shared
                .execute_leader_unit(&unit, self.shared.unit_deadlines(Instant::now()))
                .await;
            return unit_result(outcome);
        }
        let owner = Arc::new(ReservationOwner::new(self.shared.reservations.clone()));
        self.execute_reserved(statement, owner, None)
            .await
            .map(|(result, _)| result)
    }

    async fn execute_read(&mut self, statement: Statement) -> OpenDbResult<QueryResult> {
        self.ensure_leader_for_client_query().await?;
        self.execute_buffered(statement, &mut Vec::new(), &mut |_| Ok(()))
    }

    async fn execute_reserved(
        &mut self,
        statement: Statement,
        owner: Arc<ReservationOwner>,
        mut transaction: Option<&mut TransactionBuffer>,
    ) -> OpenDbResult<(QueryResult, Vec<CommitRecord>)> {
        let mut refresh = statement.has_insert_conflict_clause();
        loop {
            let sequencer = self.shared.write_sequencer.clone().lock_owned().await;
            let released = owner.reservations.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if let Some(buffer) = transaction.as_deref_mut() {
                if refresh
                    && (buffer.opener.is_none()
                        || self.shared.root_range.wal_watermark().await? != self.last_replayed_wal)
                {
                    buffer.opener = Some(
                        self.refresh_transaction_for_conflict(&buffer.pending_records)
                            .await?,
                    );
                } else if buffer.opener.is_none() {
                    self.refresh_engine_from_wal().await?;
                    buffer.opener = Some(self.transaction_opener());
                }
            } else {
                self.refresh_engine_from_wal().await?;
            }

            let mut staged = self.transaction_opener();
            let mut records = Vec::new();
            // Nothing a previous statement left behind may be picked up as this
            // statement's COPY guard.
            self.last_copy_guard = None;
            let mut reservations = StatementReservations {
                owner: &owner,
                acquired: Vec::new(),
                wait: None,
            };
            let result = self.execute_buffered(statement.clone(), &mut records, &mut |keys| {
                reservations.reserve(keys)
            });
            // Keep the original projection in the session across the await.
            self.swap_opener(&mut staged);
            let result = result.and_then(|result| {
                // COPY reserves the keys its rows write, exactly like INSERT: a
                // concurrent uncommitted writer of one of those keys waits for
                // this statement, or for the transaction that buffered it,
                // instead of overtaking it. A conflict reservations do not
                // cover - a parent row a concurrent DELETE removed - is still
                // caught by the commit path, which replays the durable stream
                // and re-validates every COPY row against it
                // (`append_guarded_sequenced` -> `validate_copy_commits`).
                let mut keys = staged.engine.write_keys_since(&self.engine, &records);
                keys.sort_unstable();
                keys.dedup();
                reservations.reserve(keys.clone())?;
                Ok((result, keys))
            });
            let wait = reservations.wait.take();
            if let Some(wait) = wait {
                drop(reservations);
                drop(sequencer);
                released.await;
                drop(wait);
                refresh = true;
                continue;
            }
            let (result, keys) = result?;
            self.ensure_leader_for_client_query().await?;
            reservations.keep(&keys);
            drop(reservations);
            if transaction.is_some() {
                self.restore_opener(staged);
                return Ok((result, records));
            }
            // A COPY guard belongs to the record the statement prepared last;
            // anything else leaves the batch unguarded.
            let guards: Vec<(usize, CopyCommitGuard)> = self
                .last_copy_guard
                .take()
                .map(|guard| (records.len().saturating_sub(1), guard))
                .into_iter()
                .collect();
            self.finish_autocommit_batch(records, guards, sequencer, owner.clone())
                .await?;
            return Ok((result, Vec::new()));
        }
    }

    fn execute_buffered(
        &mut self,
        statement: Statement,
        produced_records: &mut Vec<CommitRecord>,
        reserve: &mut impl FnMut(Vec<WriteKey>) -> OpenDbResult<()>,
    ) -> OpenDbResult<QueryResult> {
        self.execute_buffered_with_order_keys(statement, produced_records, reserve, &mut None)
    }

    fn execute_buffered_with_order_keys(
        &mut self,
        statement: Statement,
        produced_records: &mut Vec<CommitRecord>,
        reserve: &mut impl FnMut(Vec<WriteKey>) -> OpenDbResult<()>,
        sort_keys: &mut Option<Vec<opendb_storage::commit_stream::Value>>,
    ) -> OpenDbResult<QueryResult> {
        // Transaction control is owned by `Session`, which holds the open
        // buffer. Letting `BEGIN`/`COMMIT`/`ROLLBACK` reach the engine here
        // would make them no-op command tags that silently bypass that buffer.
        if matches!(
            statement,
            Statement::Begin | Statement::Commit | Statement::Rollback
        ) {
            return Err(OpenDbError::Sql(
                "transaction control is not allowed inside DO or Database::execute".to_owned(),
            ));
        }

        self.engine.check_execution()?;
        if let Statement::InsertBatch(rows) = statement {
            let checkpoint = self.transaction_opener();
            let mut records = Vec::with_capacity(rows.len());
            let mut results = Vec::with_capacity(rows.len());
            for row in rows {
                let result = self.execute_buffered(row, &mut records, reserve);
                match result {
                    Ok(result) => results.push(result),
                    Err(error) => {
                        self.restore_opener(checkpoint);
                        return Err(error);
                    }
                }
            }
            produced_records.append(&mut records);
            return Ok(merge_insert_results(results));
        }

        if let Statement::DoBlock {
            inner,
            swallow_duplicate,
        } = statement
        {
            // A DO block is atomic in both modes. The block's records are
            // collected first and either flushed as one batch (autocommit) or
            // handed to the transaction buffer (`buffered`); a statement failing
            // halfway through therefore leaves neither the WAL nor the engine
            // with the rows its predecessors produced.
            let checkpoint = self.transaction_opener();
            let mut block_records: Vec<CommitRecord> = Vec::new();
            for inner_statement in inner {
                match self.execute_buffered(inner_statement, &mut block_records, reserve) {
                    Ok(_) => {}
                    Err(error) => {
                        if !swallow_duplicate
                            || !opendb_sql::executor::is_duplicate_object_error_for_do_block(&error)
                        {
                            self.restore_opener(checkpoint);
                            return Err(error);
                        }
                    }
                }
            }
            produced_records.append(&mut block_records);
            return Ok(QueryResult::Command {
                tag: "DO".to_owned(),
            });
        }

        match self.engine.prepare_with_reservation(statement, reserve)? {
            PreparedQuery::Read {
                result,
                route,
                order_keys,
            } => {
                let _target_range_id = self.resolve_route(&route)?;
                *sort_keys = order_keys;
                Ok(result)
            }
            PreparedQuery::SkippedInsert { result, route, .. } => {
                self.resolve_route(&route)?;
                Ok(result)
            }
            PreparedQuery::Write {
                mut record,
                tag,
                route,
                returning_result,
                copy_guard,
            } => {
                record.range_id = self.resolve_route(&route)?;
                // A COPY record carries the guard the commit path re-validates
                // against the durable stream; other writes carry none.
                self.last_copy_guard = copy_guard;
                self.engine.apply_buffered_record(&record)?;
                produced_records.push(record);
                if let Some(rows) = returning_result {
                    Ok(rows)
                } else {
                    Ok(QueryResult::Command { tag })
                }
            }
        }
    }

    async fn finish_autocommit_batch(
        &mut self,
        records: Vec<CommitRecord>,
        guards: Vec<(usize, CopyCommitGuard)>,
        sequencer: OwnedMutexGuard<()>,
        owner: Arc<ReservationOwner>,
    ) -> OpenDbResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        let shared = self.shared.clone();
        tokio::spawn(async move {
            let _owner = owner;
            if guards.is_empty() {
                shared.append_sequenced(records, true, &sequencer).await
            } else {
                // A COPY batch is pinned and re-validated against the durable
                // stream before it lands, under the sequencer already held.
                shared
                    .append_guarded_sequenced(records, guards, &sequencer)
                    .await
            }
        })
        .await
        .map_err(|error| OpenDbError::Storage(error.to_string()))??;
        if let Err(error) = self.rebuild_engine_from_wal().await {
            tracing::warn!(
                ?error,
                "refreshing the session view after an autocommit batch failed; forcing a replay"
            );
            self.invalidate_replay_watermark();
        }
        Ok(())
    }

    pub async fn propose_range_split(
        &mut self,
        request: ProposedRangeSplit,
    ) -> OpenDbResult<RangeSplitProposalResult> {
        let (tx_id, (left_range_id, right_range_id)) = self
            .shared
            .submit_admin(|catalog| Self::prepare_range_split(catalog, request.clone()))
            .await?;
        self.invalidate_replay_watermark();
        Ok(RangeSplitProposalResult {
            left_range_id,
            right_range_id,
            tx_id,
        })
    }

    fn prepare_range_split(
        catalog: &RangeCatalog,
        request: ProposedRangeSplit,
    ) -> OpenDbResult<(Mutation, (RangeId, RangeId))> {
        let source = catalog
            .descriptor(request.source_range_id)
            .cloned()
            .ok_or_else(|| {
                OpenDbError::InvalidInput(format!(
                    "split source range {:?} does not exist",
                    request.source_range_id
                ))
            })?;
        if !catalog
            .active_range_ids()
            .contains(&request.source_range_id)
        {
            return Err(OpenDbError::InvalidInput(format!(
                "split source range {:?} is not active",
                request.source_range_id
            )));
        }

        let left_range_id = request
            .left_range_id
            .unwrap_or_else(|| catalog.allocate_range_id());
        let right_range_id = request.right_range_id.unwrap_or_else(|| {
            let next_after_left = RangeId(left_range_id.0 + 1);
            let allocated = catalog.allocate_range_id();
            if allocated == left_range_id {
                next_after_left
            } else {
                allocated.max(next_after_left)
            }
        });
        if left_range_id == right_range_id {
            return Err(OpenDbError::InvalidInput(format!(
                "split children for range {:?} must use distinct new range ids",
                request.source_range_id
            )));
        }
        let split_key_bound = Some(request.split_key.clone());
        let left_replicas = request
            .left_replica_node_ids
            .unwrap_or_else(|| source.replica_node_ids.clone());
        let right_replicas = request
            .right_replica_node_ids
            .unwrap_or_else(|| source.replica_node_ids.clone());

        let split = RangeSplit {
            source_range_id: request.source_range_id,
            split_key: request.split_key,
            left: RangeDescriptor {
                range_id: left_range_id,
                parent_range_id: Some(request.source_range_id),
                key_start: source.key_start.clone(),
                key_end: split_key_bound.clone(),
                replica_node_ids: left_replicas,
            },
            right: RangeDescriptor {
                range_id: right_range_id,
                parent_range_id: Some(request.source_range_id),
                key_start: split_key_bound,
                key_end: source.key_end.clone(),
                replica_node_ids: right_replicas,
            },
        };

        Ok((
            Mutation::SplitRange { split },
            (left_range_id, right_range_id),
        ))
    }

    pub async fn propose_range_merge(
        &mut self,
        request: ProposedRangeMerge,
    ) -> OpenDbResult<RangeMergeProposalResult> {
        let (tx_id, merged_range_id) = self
            .shared
            .submit_admin(|catalog| Self::prepare_range_merge(catalog, request.clone()))
            .await?;
        self.invalidate_replay_watermark();
        Ok(RangeMergeProposalResult {
            merged_range_id,
            tx_id,
        })
    }

    fn prepare_range_merge(
        catalog: &RangeCatalog,
        request: ProposedRangeMerge,
    ) -> OpenDbResult<(Mutation, RangeId)> {
        if request.source_range_ids.len() < 2 {
            return Err(OpenDbError::InvalidInput(
                "range merge requires at least two source ranges".to_string(),
            ));
        }
        let mut source_descriptors = Vec::with_capacity(request.source_range_ids.len());
        for source_range_id in &request.source_range_ids {
            let descriptor = catalog
                .descriptor(*source_range_id)
                .cloned()
                .ok_or_else(|| {
                    OpenDbError::InvalidInput(format!(
                        "merge source range {:?} does not exist",
                        source_range_id
                    ))
                })?;
            if !catalog.active_range_ids().contains(source_range_id) {
                return Err(OpenDbError::InvalidInput(format!(
                    "merge source range {:?} is not active",
                    source_range_id
                )));
            }
            source_descriptors.push(descriptor);
        }

        let shared_parent = source_descriptors
            .first()
            .and_then(|descriptor| descriptor.parent_range_id)
            .ok_or_else(|| {
                OpenDbError::InvalidInput("range merge sources require a parent range".to_string())
            })?;

        let merged_range_id = request
            .merged_range_id
            .unwrap_or_else(|| catalog.allocate_range_id());

        let mut ordered = source_descriptors.clone();
        ordered.sort_by(|left, right| {
            left.key_start
                .cmp(&right.key_start)
                .then_with(|| left.key_end.cmp(&right.key_end))
                .then_with(|| left.range_id.cmp(&right.range_id))
        });
        let outer_start = ordered
            .first()
            .expect("non-empty sources")
            .key_start
            .clone();
        let outer_end = ordered.last().expect("non-empty sources").key_end.clone();

        let replica_node_ids = request.replica_node_ids.unwrap_or_else(|| {
            let mut union: Vec<u64> = source_descriptors
                .iter()
                .flat_map(|descriptor| descriptor.replica_node_ids.clone())
                .collect();
            union.sort_unstable();
            union.dedup();
            union
        });

        let merge = RangeMerge {
            source_range_ids: request.source_range_ids.clone(),
            merged: RangeDescriptor {
                range_id: merged_range_id,
                parent_range_id: Some(shared_parent),
                key_start: outer_start,
                key_end: outer_end,
                replica_node_ids,
            },
        };

        Ok((Mutation::MergeRanges { merge }, merged_range_id))
    }

    fn resolve_route(&self, route: &RouteIntent) -> OpenDbResult<RangeId> {
        match route {
            RouteIntent::Root | RouteIntent::Scan { .. } => Ok(RangeId::ROOT),
            RouteIntent::Key { key, .. } => self
                .range_catalog
                .route_key(key)
                .map(|descriptor| descriptor.range_id)
                .ok_or_else(|| OpenDbError::Storage(format!("no range route for key {key}"))),
        }
    }

    /// Rebuilds the in-memory SQL engine from the canonical commit stream.
    /// Used before every `execute` so that records committed via OpenRaft
    /// replication (which bypass `Database::execute`) are observed on reads.
    async fn refresh_engine_from_wal(&mut self) -> OpenDbResult<()> {
        if self.shared.root_range.wal_watermark().await? == self.last_replayed_wal {
            return Ok(());
        }
        self.rebuild_engine_from_wal().await
    }

    async fn rebuild_engine_from_wal(&mut self) -> OpenDbResult<()> {
        #[cfg(test)]
        {
            self.refresh_engine_from_wal_replay_count += 1;
        }
        if self.shared.root_range.is_raft_backed() {
            let snapshot = self.shared.root_range.pin_semantic_snapshot().await?;
            let (projection, range_catalog, next_tx, wal_watermark) = snapshot.sql_state();
            let clock = self.engine.clock_micros();
            self.engine = SqlEngine::from_projection(projection, next_tx);
            self.engine.set_clock_micros(clock);
            self.range_catalog = range_catalog;
            self.last_replayed_wal = wal_watermark;
            return Ok(());
        }
        let (records, wal_watermark) = self.shared.root_range.replay_with_wal_len().await?;
        #[cfg(test)]
        let records = {
            // Fault injection: the record stays durable, but the projection sees
            // a version of it its rebuild rejects. This is the shape of a real
            // post-durability failure (a corrupt or unprojectable record) and is
            // what the COMMIT/resync paths must survive without reporting the
            // already-durable transaction as failed.
            let mut injected = records;
            if let Some(last) = injected.last_mut() {
                *last = self.shared.take_projection_fault(last)?;
            }
            injected
        };
        self.range_catalog = Arc::new(RangeCatalog::rebuild(&records)?);
        let clock = self.engine.clock_micros();
        self.engine = SqlEngine::from_commits(records)?;
        self.engine.set_clock_micros(clock);
        self.last_replayed_wal = wal_watermark;
        Ok(())
    }

    /// Forces the next `refresh_engine_from_wal` to replay the whole stream.
    /// Used when a projection update failed partway: the watermark can no
    /// longer be trusted to describe what `engine` holds.
    fn invalidate_replay_watermark(&mut self) {
        // Generation 0 is never published (design section 7.1), so
        // the invalid pair cannot alias a real post-rotation or
        // post-install boundary the way bare length 0 could.
        self.last_replayed_wal = (0, 0);
    }

    /// Engine state captured when the transaction's first statement opened, so
    /// a ROLLBACK (or a COMMIT that never reached the WAL) can undo the
    /// transaction's in-memory mutations.
    fn transaction_opener(&self) -> OpenerSnapshot {
        OpenerSnapshot {
            engine: self.engine.clone(),
            range_catalog: self.range_catalog.clone(),
            wal: self.last_replayed_wal,
        }
    }

    /// Restores the three replay fields together. They are one invariant: the
    /// projection in `engine`/`range_catalog` always describes the WAL prefix
    /// `last_replayed_wal` bytes long. Restoring only the projection left
    /// `last_replayed_wal` ahead of it, so `refresh_engine_from_wal` skipped
    /// every later replay and everything committed in between disappeared from
    /// the session.
    fn restore_opener(&mut self, mut opener: OpenerSnapshot) {
        self.swap_opener(&mut opener);
    }

    fn swap_opener(&mut self, opener: &mut OpenerSnapshot) {
        std::mem::swap(&mut self.engine, &mut opener.engine);
        std::mem::swap(&mut self.range_catalog, &mut opener.range_catalog);
        std::mem::swap(&mut self.last_replayed_wal, &mut opener.wal);
    }

    /// Flushes records accumulated by an open transaction as ONE commit-worker
    /// request: already atomic from the client's point of view, and the worker
    /// batches it with whatever concurrent clients pushed in parallel.
    ///
    /// Tx ids are not assigned here: `SharedDatabase::append` renumbers the
    /// batch against the live tail while holding the write sequencer, so two
    /// sessions committing concurrently cannot reuse an id the other one just
    /// took and no retry loop is needed.
    ///
    /// The session projection is NOT touched: an error returned here always
    /// means nothing landed, and a success means the transaction is durable.
    async fn commit_transaction_records(
        &mut self,
        records: Vec<CommitRecord>,
        guards: Vec<(usize, CopyCommitGuard)>,
        owner: Arc<ReservationOwner>,
    ) -> OpenDbResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        let shared = self.shared.clone();
        tokio::spawn(async move {
            let _owner = owner;
            if guards.is_empty() {
                return shared.append(records, true).await.map(|_| ());
            }
            shared.append_guarded(records, guards).await.map(|_| ())
        })
        .await
        .map_err(|error| OpenDbError::Storage(error.to_string()))?
    }

    async fn refresh_transaction_for_conflict(
        &mut self,
        pending: &[CommitRecord],
    ) -> OpenDbResult<OpenerSnapshot> {
        let previous = self.transaction_opener();
        if let Err(error) = self.rebuild_engine_from_wal().await {
            self.restore_opener(previous);
            return Err(error);
        }
        let opener = self.transaction_opener();
        let base = self
            .engine
            .commits()
            .last()
            .map_or(0, |record| record.tx_id.0);
        for (offset, record) in pending.iter().enumerate() {
            if let Err(error) = self
                .engine
                .apply_committed(renumber_record(record.clone(), base + 1 + offset as u64))
            {
                self.restore_opener(previous);
                return Err(error);
            }
        }
        Ok(opener)
    }

    /// Test-only: number of post-durability rebuilds this projection attempted.
    #[cfg(test)]
    fn take_replay_count_for_test(&mut self) -> usize {
        std::mem::take(&mut self.refresh_engine_from_wal_replay_count)
    }

    #[cfg(test)]
    fn reset_refresh_replay_count_for_test(&mut self) {
        self.refresh_engine_from_wal_replay_count = 0;
    }

    #[cfg(test)]
    fn refresh_replay_count_for_test(&self) -> usize {
        self.refresh_engine_from_wal_replay_count
    }

    async fn ensure_leader_for_client_query(&self) -> OpenDbResult<()> {
        match &self.shared.peer_server {
            Some(peer_server) => {
                // Design §3.10: with forwarding off, retry unknown
                // leadership until R, then 57P03 with the latest leader
                // hint. A known leader answers immediately (there is no
                // local attempt to retry), and a zero budget allows the
                // initial attempt only.
                let policy =
                    opendb_consensus::not_leader_retry::NotLeaderRetryPolicy::from_deadline_ms(
                        self.shared.not_leader_retry_ms(),
                    );
                let started = Instant::now();
                let discovery_deadline = started + policy.deadline();
                let mut attempt: u32 = 0;
                loop {
                    match peer_server.ensure_leader().await {
                        Ok(()) => return Ok(()),
                        Err(OpenDbError::NotLeader {
                            leader_id: Some(leader_id),
                            leader_addr,
                        }) => {
                            return Err(OpenDbError::NotLeader {
                                leader_id: Some(leader_id),
                                leader_addr,
                            });
                        }
                        Err(error @ OpenDbError::NotLeader { .. }) => {
                            let now = Instant::now();
                            if now >= discovery_deadline {
                                return Err(error);
                            }
                            let elapsed = now.saturating_duration_since(started);
                            let delay = policy.delay_for_attempt(attempt, elapsed);
                            if !policy.should_retry(elapsed)
                                || delay.is_zero()
                                || now
                                    .checked_add(delay)
                                    .is_none_or(|wake| wake >= discovery_deadline)
                            {
                                return Err(error);
                            }
                            tokio::time::sleep(delay).await;
                            if Instant::now() >= discovery_deadline {
                                return Err(error);
                            }
                            attempt = attempt.saturating_add(1);
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            None => self.shared.root_range.ensure_client_query_leader().await,
        }
    }
}

/// PostgreSQL `25P02`: the transaction already failed.
fn transaction_aborted_error() -> OpenDbError {
    OpenDbError::InvalidInput(
        "25P02: current transaction is aborted, commands ignored until end of transaction block"
            .to_owned(),
    )
}

/// SQLSTATE when the error has no explicit code in its message.
pub(crate) fn default_sqlstate(error: &OpenDbError) -> &'static str {
    match error {
        OpenDbError::NotLeader { .. } | OpenDbError::Busy(_) => "57P03",
        OpenDbError::OutcomeUnknown(_) => "08007",
        OpenDbError::SerializationFailure(_) => "40001",
        OpenDbError::NumericValueOutOfRange(_) => "22003",
        OpenDbError::DuplicateKey { .. } => "23505",
        OpenDbError::InvalidConflictTarget => "42P10",
        OpenDbError::NotNullViolation { .. } => "23502",
        OpenDbError::NotFound(_) => "42P01",
        OpenDbError::InvalidInput(_) => "22023",
        // Generic fallback only (rev1 point 8): errors carrying an
        // embedded SQLSTATE prefix — e.g. the dispatch dry-run
        // `57P03: forward transport failed: ...` — are decoded from
        // that prefix by the protocol before this fallback is ever
        // consulted, so ordinary Sql errors keep 42601 here.
        OpenDbError::Sql(_) => "42601",
        OpenDbError::Storage(_) => "XX000",
    }
}

fn error_text(error: &OpenDbError) -> Option<&str> {
    match error {
        OpenDbError::InvalidInput(message)
        | OpenDbError::Sql(message)
        | OpenDbError::NotFound(message)
        | OpenDbError::Storage(message) => Some(message),
        _ => None,
    }
}

pub(crate) fn embedded_sqlstate(error: &OpenDbError) -> Option<(&str, &str)> {
    let (code, message) = error_text(error)?.split_once(": ")?;
    (code.len() == 5
        && code
            .bytes()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit()))
    .then_some((code, message))
}

fn clean_error_message(error: &OpenDbError) -> String {
    let rendered = error.to_string();
    let stripped = embedded_sqlstate(error)
        .map(|(_, message)| message)
        .or_else(|| error_text(error))
        .unwrap_or(&rendered);
    stripped
        .split_once("\nHINT:  ")
        .map(|(head, _)| head)
        .unwrap_or(stripped)
        .to_owned()
}

fn leader_hint_from_not_leader(
    leader_id: Option<u64>,
    leader_addr: Option<&str>,
) -> Option<String> {
    match (leader_addr, leader_id) {
        (Some(addr), _) => Some(format!("leader at {addr}")),
        (None, Some(id)) => Some(format!("leader node {id}")),
        (None, None) => None,
    }
}

fn error_to_rejected(error: &OpenDbError, statement_index: Option<usize>) -> ForwardOutcome {
    let (hint, pre_dispatch) = match error {
        OpenDbError::NotLeader {
            leader_id,
            leader_addr,
        } => (
            leader_hint_from_not_leader(*leader_id, leader_addr.as_deref()),
            true,
        ),
        _ => (None, false),
    };
    ForwardOutcome::Rejected {
        sqlstate: embedded_sqlstate(error)
            .map_or_else(|| default_sqlstate(error), |(code, _)| code)
            .to_owned(),
        message: bounded_error_text(clean_error_message(error)),
        hint,
        statement_index,
        pre_dispatch,
    }
}

fn bounded_error_text(mut message: String) -> String {
    const MAX_ERROR_BYTES: usize = 4096;
    if message.len() > MAX_ERROR_BYTES {
        message.truncate(message.floor_char_boundary(MAX_ERROR_BYTES));
    }
    message
}

fn rejected_outcome(
    sqlstate: &str,
    message: impl Into<String>,
    statement_index: Option<usize>,
) -> ForwardOutcome {
    ForwardOutcome::Rejected {
        sqlstate: sqlstate.to_owned(),
        message: bounded_error_text(message.into()),
        hint: None,
        statement_index,
        pre_dispatch: false,
    }
}

fn to_forward_result(result: QueryResult) -> ForwardResult {
    match result {
        QueryResult::Command { tag } => ForwardResult::Command { tag },
        QueryResult::Rows {
            columns,
            column_types,
            rows,
            command_tag,
        } => ForwardResult::Rows {
            columns,
            column_types,
            order_keys: None,
            rows,
            command_tag,
        },
    }
}

fn from_forward_result(result: &ForwardResult) -> QueryResult {
    match result {
        ForwardResult::Command { tag } => QueryResult::Command { tag: tag.clone() },
        ForwardResult::Rows {
            columns,
            column_types,
            rows,
            command_tag,
            ..
        } => QueryResult::Rows {
            columns: columns.clone(),
            column_types: column_types.clone(),
            rows: rows.clone(),
            command_tag: command_tag.clone(),
        },
    }
}

/// Replay isolation for dry-run prefixes (design §3.6): only plain
/// SELECT/INSERT/UPDATE/DELETE on the private checkpoint replay, and
/// inserts never allocate a synthetic auto-rowid from the global
/// counter. Everything else (DO, DDL, transaction control, sequences)
/// is rejected before any evaluation.
fn forward_replay_allowed(statement: &Statement, engine: &SqlEngine) -> bool {
    match statement {
        Statement::SelectAll { .. }
        | Statement::SelectExpr { .. }
        | Statement::SelectSeries { .. }
        | Statement::Select { .. }
        | Statement::UpdateRow { .. }
        | Statement::DeleteRow { .. }
        | Statement::UpdateWhere { .. }
        | Statement::DeleteWhere { .. } => true,
        Statement::Insert { table, .. } => !engine.table_uses_auto_rowid(table),
        Statement::CopyFromStdin { table, .. } => !engine.table_uses_auto_rowid(table),
        Statement::InsertSelect { table, query, .. } => {
            !engine.table_uses_auto_rowid(table) && forward_replay_allowed(query, engine)
        }
        Statement::InsertBatch(rows) => rows.iter().all(|row| forward_replay_allowed(row, engine)),
        _ => false,
    }
}

fn replay_results_match(expected: &ForwardResult, actual: &ForwardResult) -> bool {
    use opendb_sql::executor::compare_values;
    use opendb_storage::{commit_stream::Value, row_projection::values_equal};
    fn compare_rows(left: &[Value], right: &[Value]) -> std::cmp::Ordering {
        left.iter()
            .zip(right)
            .map(|(left, right)| compare_values(left, right))
            .find(|order| !order.is_eq())
            .unwrap_or_else(|| left.len().cmp(&right.len()))
    }
    fn same_rows(left: &[Vec<Value>], right: &[Vec<Value>]) -> bool {
        if left.len() != right.len() {
            return false;
        }
        let mut left: Vec<_> = left.iter().collect();
        let mut right: Vec<_> = right.iter().collect();
        left.sort_unstable_by(|left, right| compare_rows(left, right));
        right.sort_unstable_by(|left, right| compare_rows(left, right));
        left.into_iter().zip(right).all(|(left, right)| {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| values_equal(left, right))
        })
    }
    match (expected, actual) {
        (ForwardResult::Command { tag: left }, ForwardResult::Command { tag: right }) => {
            left == right
        }
        (
            ForwardResult::Rows {
                columns: lc,
                column_types: lt,
                order_keys: lk,
                rows: lr,
                command_tag: ltag,
            },
            ForwardResult::Rows {
                columns: rc,
                column_types: rt,
                order_keys: rk,
                rows: rr,
                command_tag: rtag,
            },
        ) => {
            lc == rc
                && lt == rt
                && ltag == rtag
                && match (lk, rk) {
                    (None, None) => same_rows(lr, rr),
                    (Some(keys), Some(actual_keys))
                        if keys.len() == lr.len()
                            && lr.len() == rr.len()
                            && keys.len() == actual_keys.len()
                            && keys
                                .iter()
                                .zip(actual_keys)
                                .all(|(left, right)| compare_values(left, right).is_eq()) =>
                    {
                        let mut start = 0;
                        while start < keys.len() {
                            let end = start
                                + keys[start..]
                                    .iter()
                                    .take_while(|key| compare_values(key, &keys[start]).is_eq())
                                    .count();
                            if !same_rows(&lr[start..end], &rr[start..end]) {
                                return false;
                            }
                            start = end;
                        }
                        true
                    }
                    _ => false,
                }
        }
        _ => false,
    }
}

fn unit_result(outcome: ForwardOutcome) -> OpenDbResult<QueryResult> {
    match outcome {
        ForwardOutcome::Committed { results, .. } | ForwardOutcome::Completed { results, .. } => {
            results.last().map(from_forward_result).ok_or_else(|| {
                OpenDbError::Storage("SQL unit returned no statement result".to_owned())
            })
        }
        ForwardOutcome::Rejected {
            sqlstate,
            message,
            hint,
            ..
        } => Err(rejected_to_error(&sqlstate, &message, hint)),
        ForwardOutcome::Unknown { message } => Err(OpenDbError::OutcomeUnknown(message)),
    }
}

impl LeaderUnit {
    fn autocommit(statement: UnitStatement, clock_micros: i64, limit_results: bool) -> Self {
        Self {
            clock_micros,
            statements: vec![statement],
            expect: None,
            mode: UnitMode::Commit,
            implicit: false,
            limit_results,
        }
    }

    fn validate(&self) -> OpenDbResult<usize> {
        let len = self.statements.len();
        if len == 0 || len > MAX_REPLAY_STATEMENTS {
            return Err(OpenDbError::Sql(
                "54000: invalid SQL unit statement count".to_owned(),
            ));
        }
        if let Some(expect) = &self.expect {
            let required = if self.mode == UnitMode::DryRun {
                len - 1
            } else {
                len
            };
            if expect.len() != required {
                return Err(OpenDbError::Sql(
                    "0A000: missing transaction replay evidence".to_owned(),
                ));
            }
        } else if len != 1 || self.mode != UnitMode::Commit {
            return Err(OpenDbError::Sql(
                "0A000: missing transaction replay evidence".to_owned(),
            ));
        }
        let remaining = self.replay_bytes_remaining()?;
        if let Some(expect) = &self.expect {
            opendb_storage::wal::bounded_json_len(expect, remaining)?;
        }
        Ok(remaining)
    }

    fn replay_bytes_remaining(&self) -> OpenDbResult<usize> {
        use opendb_storage::wal::bounded_json_len;
        let mut remaining = MAX_REPLAY_BYTES;
        for statement in &self.statements {
            remaining -= match statement {
                UnitStatement::Sql(sql) if self.expect.is_some() => {
                    bounded_json_len(sql, remaining)?
                }
                UnitStatement::Copy(copy) => bounded_json_len(copy, remaining)?,
                UnitStatement::Parsed(statement) => match &**statement {
                    Statement::CopyFromStdin { data, .. } => {
                        bounded_json_len(data.as_str(), remaining)?
                    }
                    _ => 0,
                },
                UnitStatement::Sql(_) => 0,
            };
        }
        Ok(remaining)
    }

    fn prepare(
        self,
        shared: SharedDatabase,
        snapshot: &opendb_consensus::root_range::SemanticAppendSnapshot,
        budget: ExecutionBudget,
        mut remaining: usize,
    ) -> Result<PreparedUnit, (OpenDbError, Option<usize>)> {
        use opendb_storage::wal::bounded_json_len;
        let mut retained = budget.memory();
        let expected_tail_budget = if let Some(expect) = &self.expect {
            let bytes = bounded_json_len(expect, remaining).map_err(|error| (error, None))?;
            retained
                .grow(bytes.saturating_mul(4))
                .map_err(|error| (error, None))?;
            // Sync reuses the original prefix, whose encoding can differ from
            // an equivalent replay result. Reserve its array and the next comma.
            let tail_budget = remaining.saturating_sub(bytes + usize::from(!expect.is_empty()));
            // The replayed results also need their brackets and separators.
            remaining = remaining.saturating_sub(self.statements.len() + 1);
            tail_budget
        } else {
            remaining
        };
        let mut checkpoint =
            Database::checkpoint_database(shared, snapshot, self.clock_micros, budget.clone());
        let mut records = Vec::new();
        let mut results = Vec::new();
        for (index, input) in self.statements.into_iter().enumerate() {
            let expected = self.expect.as_ref().and_then(|expect| expect.get(index));
            let failure = |error| (error, Some(index));
            budget.check().map_err(failure)?;
            let mut parsing = budget.memory();
            let statement = match input {
                UnitStatement::Sql(sql) => {
                    parsing
                        .grow(sql.len().saturating_mul(16))
                        .map_err(failure)?;
                    opendb_sql::parser::parse_at(&sql, self.clock_micros)
                        .map_err(|error| failure(replay_statement_error(expected, error)))?
                }
                UnitStatement::Copy(copy) => {
                    parsing
                        .grow(copy.sql.len().saturating_mul(16))
                        .map_err(failure)?;
                    let parsed = opendb_sql::parser::parse_at(&copy.sql, self.clock_micros)
                        .map_err(|error| failure(replay_statement_error(expected, error)))?;
                    if !matches!(parsed, Statement::CopyFromStdin { .. }) {
                        return Err(failure(OpenDbError::Sql(
                            "08P01: COPY payload requires COPY FROM STDIN".to_owned(),
                        )));
                    }
                    parsed
                        .with_copy_binding(CopyBinding {
                            table_generation: copy.table_generation,
                            columns: copy.columns,
                            max_rows: copy.max_rows,
                            max_decoded_bytes: copy.max_decoded_bytes,
                        })
                        .with_shared_copy_data(copy.data)
                }
                UnitStatement::Parsed(statement) => *statement,
            };
            if !self.implicit
                && self.expect.is_some()
                && !forward_replay_allowed(&statement, &checkpoint.engine)
            {
                return Err(failure(replay_statement_error(
                    expected,
                    OpenDbError::Sql(
                        "0A000: statement is not allowed in transaction replay".to_owned(),
                    ),
                )));
            }
            let mut sort_keys = None;
            let prior_records = records.len();
            let result = checkpoint
                .execute_buffered_with_order_keys(
                    statement,
                    &mut records,
                    &mut |_| Ok(()),
                    &mut sort_keys,
                )
                .map_err(|error| failure(replay_statement_error(expected, error)))?;
            for record in &records[prior_records..] {
                let bytes = bounded_json_len(record, 15 * 1024 * 1024).map_err(failure)?;
                retained
                    .grow(bytes.saturating_mul(5).saturating_add(256))
                    .map_err(failure)?;
            }
            let mut forwarded = to_forward_result(result);
            if let ForwardResult::Rows { order_keys, .. } = &mut forwarded {
                *order_keys = sort_keys;
            }
            if self.limit_results || self.expect.is_some() {
                let limit = if self.mode == UnitMode::DryRun && expected.is_none() {
                    remaining.min(expected_tail_budget)
                } else {
                    remaining
                };
                let bytes = bounded_json_len(&forwarded, limit).map_err(failure)?;
                remaining -= bytes;
                retained.grow(bytes.saturating_mul(4)).map_err(failure)?;
            }
            if expected.is_some_and(|expected| !replay_results_match(expected, &forwarded)) {
                return Err(failure(OpenDbError::SerializationFailure(
                    "transaction replay result changed".to_owned(),
                )));
            }
            results.push(forwarded);
        }
        let catalog = if self.mode == UnitMode::DryRun {
            replay_catalog(&checkpoint.engine, &records, remaining)
                .map_err(|error| (error, None))?
        } else {
            ForwardCatalog::new()
        };
        Ok(PreparedUnit {
            records,
            results,
            catalog,
        })
    }
}

fn replay_catalog(
    engine: &SqlEngine,
    records: &[CommitRecord],
    mut remaining: usize,
) -> OpenDbResult<ForwardCatalog> {
    use opendb_storage::{commit_stream::AlterTableOp, wal::bounded_json_len};
    let mut catalog = ForwardCatalog::new();
    for mutation in records.iter().flat_map(|record| &record.mutations) {
        let (table, renamed) = match mutation {
            Mutation::AlterTable {
                table,
                op: AlterTableOp::RenameTable { to, .. },
            } => (table, Some(to)),
            Mutation::CreateTable { table, .. }
            | Mutation::AlterTable { table, .. }
            | Mutation::DropTable { table } => (table, None),
            _ => continue,
        };
        for name in std::iter::once(table).chain(renamed) {
            if !catalog.contains_key(name) {
                engine.check_execution()?;
                let layout = engine.table_columns(name).map(|columns| ForwardTable {
                    generation: engine.table_generation(name),
                    columns,
                });
                remaining -= bounded_json_len(&(name, &layout), remaining)?;
                catalog.insert(name.clone(), layout);
            }
        }
    }
    Ok(catalog)
}

fn replay_statement_error(expected: Option<&ForwardResult>, error: OpenDbError) -> OpenDbError {
    if expected.is_some()
        && !matches!(&error, OpenDbError::Sql(message) if message.starts_with("54000:"))
    {
        OpenDbError::SerializationFailure(format!(
            "previous transaction statement failed during replay: {error}"
        ))
    } else {
        error
    }
}

fn rejected_to_error(sqlstate: &str, message: &str, hint: Option<String>) -> OpenDbError {
    match sqlstate {
        "40001" => OpenDbError::SerializationFailure(message.to_owned()),
        "08007" => OpenDbError::OutcomeUnknown(message.to_owned()),
        "22003" => OpenDbError::NumericValueOutOfRange(message.to_owned()),
        _ => {
            let mut text = format!("{sqlstate}: {message}");
            if let Some(hint) = hint {
                text.push_str(&format!("\nHINT:  {hint}"));
            }
            OpenDbError::Sql(text)
        }
    }
}

/// Checked tx-id allocation from the pinned tail (design §3.3): the id
/// for the `offset`-th record of a group is `tail + 1 + offset`, computed
/// with checked arithmetic. Overflow is a fenced 22003, never a wrap.
fn checked_tx_id(tail_tx_id: u64, offset: usize) -> OpenDbResult<u64> {
    let offset = u64::try_from(offset).map_err(|_| {
        OpenDbError::NumericValueOutOfRange(format!(
            "tx_id allocation overflow at tail {tail_tx_id} + {offset}"
        ))
    })?;
    tail_tx_id
        .checked_add(1)
        .and_then(|first| first.checked_add(offset))
        .ok_or_else(|| {
            OpenDbError::NumericValueOutOfRange(format!(
                "tx_id allocation overflow at tail {tail_tx_id} + 1 + {offset}"
            ))
        })
}

/// Overrides a prepared record's tx id and timestamp with the pair assigned at
/// COMMIT time. Everything else (range, actor, mutations) is kept as prepared.
fn renumber_record(record: CommitRecord, tx_id: u64) -> CommitRecord {
    CommitRecord {
        tx_id: opendb_common::TransactionId(tx_id),
        ts: opendb_common::LogicalTimestamp(tx_id),
        ..record
    }
}

/// B.4 (ODB-TXN-03) — one client session: its own `Database` projection over
/// the shared durable state, plus the open-transaction state that used to live
/// in the per-`Database` `transaction` field.
///
/// Every pgwire connection owns exactly one `Session`, so concurrent sessions
/// no longer share BEGIN/COMMIT state. Isolation is unchanged (no MVCC):
/// uncommitted writes stay in this session's engine projection and reach the
/// WAL only on COMMIT.
#[derive(Debug)]
pub struct Session {
    database: Database,
    transaction: Option<TransactionBuffer>,
    aborted: bool,
    /// Clock captured at BEGIN for the open transaction (design §3.6);
    /// `None` outside a transaction (autocommit captures per statement
    /// in `execute_sql`).
    txn_clock_micros: Option<i64>,
    min_applied: Option<RootRangeLogId>,
    replay_txn: Option<ReplayTransaction>,
    forward_request_seq: u64,
}

#[derive(Clone, Debug)]
struct ReplayTransaction {
    clock_micros: i64,
    statements: Vec<UnitStatement>,
    results: Vec<ForwardResult>,
    catalog: ForwardCatalog,
    implicit: bool,
}

/// An in-memory transaction buffer owned by a single `Session`.
#[derive(Debug)]
struct TransactionBuffer {
    /// Consistent view of the durable stream taken when the transaction's first
    /// statement opened. Restored on ROLLBACK and on a COMMIT that never reached
    /// the WAL; `None` until that first statement.
    opener: Option<OpenerSnapshot>,
    /// CommitRecords produced by writes during the transaction. They are
    /// applied to the engine immediately (so subsequent SELECTs see them)
    /// but only flushed to `root_range` on COMMIT.
    pending_records: Vec<CommitRecord>,
    /// COPY guards of the pending batch: (index in `pending_records`, guard).
    pending_guards: Vec<(usize, CopyCommitGuard)>,
    /// Key reservations of this transaction, so a concurrent writer of the
    /// same key waits for it instead of both committing.
    owner: Arc<ReservationOwner>,
    /// Set by a COPY that failed inside the transaction. Like PostgreSQL, a
    /// failed transaction refuses every statement but ROLLBACK (and COMMIT,
    /// which then rolls back) with `25P02`, and ReadyForQuery reports status
    /// `E`.
    failed: bool,
    clock_micros: i64,
}

impl Session {
    /// ReadyForQuery status byte: `F` after a session-level abort, `E` inside a
    /// transaction a failed COPY aborted, `T` inside a healthy transaction and
    /// `I` outside one.
    pub(crate) fn transaction_status(&self) -> u8 {
        if self.aborted {
            b'F'
        } else if matches!(&self.transaction, Some(buffer) if buffer.failed) {
            b'E'
        } else if self.transaction.is_some() || self.replay_txn.is_some() {
            b'T'
        } else {
            b'I'
        }
    }

    /// The clock this session's open transaction captured (design §3.6), so
    /// the wire layer folds `now()` with it instead of the wall clock.
    pub(crate) fn transaction_clock_micros(&self) -> Option<i64> {
        self.txn_clock_micros
    }

    /// Opens an implicit pipeline transaction at the clock already used to
    /// parse its first statement, so folded `now()` literals and engine
    /// defaults in that pipeline share one timestamp (design §3.6).
    pub(crate) async fn begin_implicit_transaction_at(
        &mut self,
        clock_micros: i64,
    ) -> OpenDbResult<QueryResult> {
        if self.uses_replay() {
            if self.aborted {
                return Err(OpenDbError::Sql(
                    "25P02: current transaction is aborted, commands ignored until ROLLBACK"
                        .to_owned(),
                ));
            }
            if self.replay_txn.is_some() {
                return Err(OpenDbError::Sql(
                    "BEGIN: a transaction is already open".to_owned(),
                ));
            }
            self.txn_clock_micros = Some(clock_micros);
            self.replay_txn = Some(ReplayTransaction {
                clock_micros,
                statements: vec![],
                results: vec![],
                catalog: ForwardCatalog::new(),
                implicit: true,
            });
            return Ok(QueryResult::Command {
                tag: "BEGIN".to_owned(),
            });
        }
        self.execute_at(Statement::Begin, Some(clock_micros)).await
    }

    /// Promotes an implicit pipeline transaction into an explicit `BEGIN`
    /// block, enabling the explicit-transaction replay restrictions.
    pub(crate) fn promote_implicit_transaction(&mut self) {
        if let Some(txn) = self.replay_txn.as_mut() {
            txn.implicit = false;
        }
    }

    pub async fn open(shared: SharedDatabase) -> OpenDbResult<Self> {
        Ok(Self {
            database: Database::attach(shared).await?,
            transaction: None,
            aborted: false,
            txn_clock_micros: None,
            min_applied: None,
            replay_txn: None,
            forward_request_seq: 0,
        })
    }

    /// Opens a session on a root range it bootstraps itself. Callers that
    /// already hold a `SharedDatabase` (every listener in `main`) use `open`
    /// instead so the durable state is opened once per node.
    #[cfg(test)]
    pub async fn open_with_root_range(root_range: Arc<RootRange>) -> OpenDbResult<Self> {
        Self::open(SharedDatabase::open_with_root_range(root_range).await?).await
    }

    /// Read-only column list of a table; never executes anything.
    pub fn table_columns(&self, table: &str) -> Option<Vec<(String, ColumnType)>> {
        match self.replay_table(table) {
            Some(layout) => layout.as_ref().map(|layout| layout.columns.clone()),
            None => self.database.table_columns(table),
        }
    }

    fn replay_table(&self, table: &str) -> Option<&Option<ForwardTable>> {
        self.replay_txn.as_ref()?.catalog.get(table)
    }

    /// Wait until this node's WAL tail reaches the session's
    /// `min_applied` floor (design §3.9); expiry is a definite Busy (57P03).
    async fn wait_for_min_applied(&self, deadline: Instant) -> OpenDbResult<()> {
        if let Some(floor) = self.min_applied {
            self.database
                .shared
                .root_range
                .wait_for_applied(floor, deadline)
                .await?;
        }
        Ok(())
    }

    pub(crate) fn uses_replay(&self) -> bool {
        self.database.shared.root_range.is_raft_backed()
            || cfg!(feature = "test-forward-auth")
                && self.database.shared.test_forwarding_enabled()
                && self
                    .database
                    .shared
                    .root_range
                    .follower_leader_hint()
                    .is_some()
    }

    pub(crate) fn unit_deadlines_now(&self) -> UnitDeadlines {
        self.database.shared.unit_deadlines(Instant::now())
    }

    async fn dispatch_unit(
        &mut self,
        unit: &LeaderUnit,
        deadlines: UnitDeadlines,
    ) -> OpenDbResult<ForwardOutcome> {
        use opendb_consensus::not_leader_retry::{NotLeaderRetryPolicy, SingleForwardGuard};
        unit.validate()?;
        let policy = NotLeaderRetryPolicy::new(deadlines.retry);
        let discovery_deadline = deadlines.discovery();
        let mut attempt = 0;
        let mut single_forward = SingleForwardGuard::new();
        let freshest_not_leader = |shared: &SharedDatabase, fallback: OpenDbError| match shared
            .root_range
            .check_proposal_leader()
        {
            Err(fresh @ OpenDbError::NotLeader { .. }) => fresh,
            _ => fallback,
        };
        loop {
            let shared = &self.database.shared;
            let definite = match shared.root_range.check_proposal_leader() {
                Ok(()) => {
                    self.wait_for_min_applied(deadlines.submission).await?;
                    let outcome = shared.execute_leader_unit(unit, deadlines).await;
                    if !matches!(
                        &outcome,
                        ForwardOutcome::Rejected {
                            sqlstate,
                            pre_dispatch: true,
                            ..
                        } if sqlstate == "57P03"
                    ) {
                        return Ok(outcome);
                    }
                    Ok(outcome)
                }
                Err(
                    error @ OpenDbError::NotLeader {
                        leader_id: Some(leader_id),
                        ..
                    },
                ) if shared.tls_forwarding_enabled() && shared.root_range.peer_fleet_enforced() => {
                    // P0-2: enforce at most one forward attempt per write unit.
                    // Never convert a definite pre-write refusal into a second
                    // forward without SingleForwardGuard allowing it; preserve
                    // the freshest leader hint when stopping.
                    if !single_forward.mark_forwarded() {
                        return Err(freshest_not_leader(shared, error));
                    }
                    use opendb_consensus::forward::{
                        ForwardClientError, ForwardStatement, WriteUnit,
                    };
                    let statements = unit
                        .statements
                        .iter()
                        .map(|statement| match statement {
                            UnitStatement::Sql(sql) => Some(ForwardStatement::Sql(sql.clone())),
                            UnitStatement::Copy(copy) => Some(ForwardStatement::Copy(copy.clone())),
                            UnitStatement::Parsed(_) => None,
                        })
                        .collect::<Option<Vec<_>>>();
                    let Some(statements) = statements else {
                        return Err(error);
                    };
                    let request = WriteUnit {
                        clock_micros: unit.clock_micros,
                        statements,
                        mode: unit.mode,
                        expect: unit.expect.clone(),
                        implicit: unit.implicit,
                    };
                    self.forward_request_seq = self.forward_request_seq.saturating_add(1);
                    shared.inc_origin(&shared.forward_config.origin_attempted);
                    match shared
                        .forward_to_leader_tls(
                            leader_id,
                            &request,
                            self.forward_request_seq,
                            deadlines,
                        )
                        .await
                    {
                        // P0-2: only retry 57P03 when provably pre-dispatch.
                        // Post-prepare 57P03 is returned immediately as definite.
                        Ok(outcome)
                            if matches!(
                                &outcome,
                                ForwardOutcome::Rejected {
                                    sqlstate,
                                    pre_dispatch: true,
                                    ..
                                } if sqlstate == "57P03"
                            ) =>
                        {
                            shared.record_forward_outcome(&outcome);
                            Ok(outcome)
                        }
                        Ok(outcome) => {
                            shared.record_forward_outcome(&outcome);
                            return Ok(outcome);
                        }
                        Err(ForwardClientError::AfterSend(message))
                            if unit.mode == UnitMode::Commit =>
                        {
                            shared.inc_origin(&shared.forward_config.origin_outcome_unknown);
                            return Err(OpenDbError::OutcomeUnknown(message));
                        }
                        // Enablement design §2.7 item 4: a dry run writes
                        // nothing, so an after-send transport failure is
                        // definite. Keep SQLSTATE 57P03 and say the forward
                        // transport failed instead of the generic
                        // not-leader text.
                        Err(ForwardClientError::AfterSend(message))
                            if unit.mode == UnitMode::DryRun =>
                        {
                            shared.inc_origin(&shared.forward_config.origin_rejected);
                            return Err(OpenDbError::Sql(format!(
                                "57P03: forward transport failed: {}",
                                bounded_error_text(message)
                            )));
                        }
                        Err(ForwardClientError::IncompatibleVersion(message)) => {
                            shared.inc_origin(&shared.forward_config.origin_rejected);
                            return Err(OpenDbError::Sql(format!("0A000: {message}")));
                        }
                        Err(_) => {
                            shared.inc_origin(&shared.forward_config.origin_not_sent);
                            Err(freshest_not_leader(shared, error))
                        }
                    }
                }
                #[cfg(feature = "test-forward-auth")]
                Err(
                    error @ OpenDbError::NotLeader {
                        leader_id: Some(leader_id),
                        ..
                    },
                ) if shared.test_forwarding_enabled() => {
                    use opendb_consensus::forward::{
                        ForwardClientError, ForwardStatement, WriteUnit,
                    };
                    let statements = unit
                        .statements
                        .iter()
                        .map(|statement| match statement {
                            UnitStatement::Sql(sql) => Some(ForwardStatement::Sql(sql.clone())),
                            UnitStatement::Copy(copy) => Some(ForwardStatement::Copy(copy.clone())),
                            UnitStatement::Parsed(_) => None,
                        })
                        .collect::<Option<Vec<_>>>();
                    let Some(statements) = statements else {
                        return Err(error);
                    };
                    let request = WriteUnit {
                        clock_micros: unit.clock_micros,
                        statements,
                        mode: unit.mode,
                        expect: unit.expect.clone(),
                        implicit: unit.implicit,
                    };
                    self.forward_request_seq = self.forward_request_seq.saturating_add(1);
                    shared.inc_origin(&shared.forward_config.origin_attempted);
                    match shared
                        .forward_to_leader(leader_id, &request, self.forward_request_seq, deadlines)
                        .await
                    {
                        Ok(outcome) if matches!(&outcome, ForwardOutcome::Rejected { sqlstate, .. } if sqlstate == "57P03") =>
                        {
                            shared.record_forward_outcome(&outcome);
                            Ok(outcome)
                        }
                        Ok(outcome) => {
                            shared.record_forward_outcome(&outcome);
                            return Ok(outcome);
                        }
                        Err(ForwardClientError::AfterSend(message))
                            if unit.mode == UnitMode::Commit =>
                        {
                            shared.inc_origin(&shared.forward_config.origin_outcome_unknown);
                            return Err(OpenDbError::OutcomeUnknown(message));
                        }
                        Err(ForwardClientError::AfterSend(message))
                            if unit.mode == UnitMode::DryRun =>
                        {
                            shared.inc_origin(&shared.forward_config.origin_rejected);
                            return Err(OpenDbError::Sql(format!(
                                "57P03: forward transport failed: {}",
                                bounded_error_text(message)
                            )));
                        }
                        Err(ForwardClientError::IncompatibleVersion(message)) => {
                            shared.inc_origin(&shared.forward_config.origin_rejected);
                            return Err(OpenDbError::Sql(format!("0A000: {message}")));
                        }
                        Err(_) => {
                            shared.inc_origin(&shared.forward_config.origin_not_sent);
                            Err(error)
                        }
                    }
                }
                Err(
                    error @ OpenDbError::NotLeader {
                        leader_id: Some(_), ..
                    },
                ) => return Err(error),
                Err(error) => Err(error),
            };

            let now = Instant::now();
            if now >= discovery_deadline {
                return definite;
            }
            let elapsed = now.saturating_duration_since(deadlines.started);
            let delay = policy.delay_for_attempt(attempt, elapsed);
            if !policy.should_retry(elapsed)
                || delay.is_zero()
                || now
                    .checked_add(delay)
                    .is_none_or(|wake| wake >= discovery_deadline)
            {
                return definite;
            }
            tokio::time::sleep(delay).await;
            if Instant::now() >= discovery_deadline {
                return definite;
            }
            attempt = attempt.saturating_add(1);
        }
    }

    async fn note_committed(&mut self, outcome: &ForwardOutcome, deadline: Instant) {
        if let ForwardOutcome::Committed {
            log_id: Some(log_id),
            ..
        } = outcome
            && self
                .min_applied
                .is_none_or(|floor| floor.index < log_id.index)
        {
            self.min_applied = Some(*log_id);
            let _ = tokio::time::timeout_at(deadline, async {
                if self.wait_for_min_applied(deadline).await.is_ok() {
                    let _ = self.database.refresh_engine_from_wal().await;
                }
            })
            .await;
        }
    }

    async fn execute_replay(
        &mut self,
        input: UnitStatement,
        statement: Statement,
        clock: i64,
        deadlines: UnitDeadlines,
    ) -> OpenDbResult<QueryResult> {
        match statement {
            Statement::Rollback => return self.rollback_transaction().await,
            Statement::Commit if self.aborted => {
                self.aborted = false;
                self.txn_clock_micros = None;
                return Ok(QueryResult::Command {
                    tag: "ROLLBACK".to_owned(),
                });
            }
            _ if self.aborted => {
                return Err(OpenDbError::Sql(
                    "25P02: current transaction is aborted, commands ignored until ROLLBACK"
                        .to_owned(),
                ));
            }
            Statement::Begin => {
                if self.replay_txn.is_some() {
                    return Err(OpenDbError::Sql(
                        "BEGIN: a transaction is already open".to_owned(),
                    ));
                }
                self.txn_clock_micros = Some(clock);
                self.replay_txn = Some(ReplayTransaction {
                    clock_micros: clock,
                    statements: vec![],
                    results: vec![],
                    catalog: ForwardCatalog::new(),
                    implicit: false,
                });
                return Ok(QueryResult::Command {
                    tag: "BEGIN".to_owned(),
                });
            }
            Statement::Commit => {
                self.txn_clock_micros = None;
                let buffer = self.replay_txn.take().ok_or_else(|| {
                    OpenDbError::Sql("25P01: there is no transaction in progress".to_owned())
                })?;
                if !buffer.statements.is_empty() {
                    let unit = LeaderUnit {
                        clock_micros: buffer.clock_micros,
                        statements: buffer.statements,
                        expect: Some(buffer.results),
                        mode: UnitMode::Commit,
                        implicit: buffer.implicit,
                        limit_results: true,
                    };
                    let outcome = self.dispatch_unit(&unit, deadlines).await?;
                    self.note_committed(&outcome, deadlines.outcome).await;
                    unit_result(outcome)?;
                }
                return Ok(QueryResult::Command {
                    tag: "COMMIT".to_owned(),
                });
            }
            _ => {}
        }
        if let Some(mut buffer) = self.replay_txn.take() {
            buffer.statements.push(input);
            let unit = LeaderUnit {
                clock_micros: buffer.clock_micros,
                statements: buffer.statements,
                expect: Some(buffer.results),
                mode: UnitMode::DryRun,
                implicit: buffer.implicit,
                limit_results: true,
            };
            return match self.dispatch_unit(&unit, deadlines).await {
                Ok(ForwardOutcome::Completed {
                    mut results,
                    catalog,
                }) if results.len() == unit.statements.len() => {
                    let last = results.pop().expect("dry-run result");
                    let result = from_forward_result(&last);
                    buffer.statements = unit.statements;
                    buffer.results = unit.expect.expect("dry-run prefix evidence");
                    buffer.results.push(last);
                    buffer.catalog = catalog;
                    self.replay_txn = Some(buffer);
                    Ok(result)
                }
                response => {
                    self.aborted = true;
                    self.txn_clock_micros = None;
                    match response {
                        Ok(outcome @ ForwardOutcome::Rejected { .. }) => unit_result(outcome),
                        Ok(_) => Err(OpenDbError::Storage(
                            "invalid transaction dry-run response".to_owned(),
                        )),
                        Err(error) => Err(error),
                    }
                }
            };
        }
        if statement.is_read() {
            let read = async {
                self.database.ensure_leader_for_client_query().await?;
                self.wait_for_min_applied(deadlines.outcome).await?;
                self.database.refresh_engine_from_wal().await?;
                self.database.engine.set_clock_micros(Some(clock));
                let result =
                    self.database
                        .execute_buffered(statement, &mut Vec::new(), &mut |_| Ok(()));
                self.database.engine.set_clock_micros(None);
                result
            };
            return tokio::time::timeout_at(deadlines.outcome, read)
                .await
                .map_err(|_| OpenDbError::Busy("read deadline expired".to_owned()))?;
        }

        let unit = LeaderUnit::autocommit(input, clock, false);
        let outcome = self.dispatch_unit(&unit, deadlines).await?;
        self.note_committed(&outcome, deadlines.outcome).await;
        unit_result(outcome)
    }

    #[allow(dead_code)]
    pub async fn execute(&mut self, statement: Statement) -> OpenDbResult<QueryResult> {
        self.execute_with_origin(None, statement).await
    }

    /// Wire entry (design §3.4/§3.10): runs `statement` and keeps the SQL text
    /// the client sent, so a follower forwards the unit as text instead of
    /// presenting its leader with a parsed statement the ingress cannot ship.
    /// For COPY the text is carried together with its bound payload.
    pub async fn execute_with_origin(
        &mut self,
        origin: Option<&str>,
        statement: Statement,
    ) -> OpenDbResult<QueryResult> {
        let deadlines = self.unit_deadlines_now();
        self.execute_with_origin_with_deadlines(origin, statement, deadlines)
            .await
    }

    pub(crate) async fn execute_with_origin_with_deadlines(
        &mut self,
        origin: Option<&str>,
        statement: Statement,
        deadlines: UnitDeadlines,
    ) -> OpenDbResult<QueryResult> {
        if self.uses_replay() {
            let clock = self
                .txn_clock_micros
                .unwrap_or_else(opendb_sql::executor::now_micros);
            let input = match (origin, &statement) {
                (
                    Some(sql),
                    Statement::CopyFromStdin {
                        data,
                        binding: Some(binding),
                        ..
                    },
                ) => UnitStatement::Copy(ForwardCopy {
                    sql: sql.to_owned(),
                    data: Arc::clone(data),
                    table_generation: binding.table_generation,
                    columns: binding.columns.clone(),
                    max_rows: binding.max_rows,
                    max_decoded_bytes: binding.max_decoded_bytes,
                }),
                (Some(sql), _) => UnitStatement::Sql(sql.to_owned()),
                (None, _) => UnitStatement::Parsed(Box::new(statement.clone())),
            };
            return self
                .execute_replay(input, statement, clock, deadlines)
                .await;
        }
        self.execute_at(statement, self.txn_clock_micros).await
    }

    // Programmatic entry (tests and embedding callers); the wire layer goes
    // through `execute_with_origin` with the client's own text.
    #[allow(dead_code)]
    pub async fn execute_sql(&mut self, sql: &str) -> OpenDbResult<QueryResult> {
        let deadlines = self.database.shared.unit_deadlines(Instant::now());
        let clock = self
            .txn_clock_micros
            .unwrap_or_else(opendb_sql::executor::now_micros);
        let statement = match opendb_sql::parser::parse_at(sql, clock) {
            Ok(statement) => statement,
            Err(error) => {
                if self.replay_txn.take().is_some() {
                    self.aborted = true;
                    self.txn_clock_micros = None;
                }
                return Err(error);
            }
        };
        if self.uses_replay() {
            return self
                .execute_replay(
                    UnitStatement::Sql(sql.to_owned()),
                    statement,
                    clock,
                    deadlines,
                )
                .await;
        }
        if matches!(statement, Statement::Commit) && self.transaction.is_none() && !self.aborted {
            return Err(OpenDbError::Sql(
                "25P01: there is no transaction in progress".to_owned(),
            ));
        }
        self.execute_at(statement, Some(clock)).await
    }

    async fn execute_at(
        &mut self,
        statement: Statement,
        autocommit_clock: Option<i64>,
    ) -> OpenDbResult<QueryResult> {
        if matches!(statement, Statement::Rollback) {
            return self.rollback_transaction().await;
        }
        if self.aborted {
            return Err(OpenDbError::Sql(
                "25P02: current transaction is aborted, commands ignored until ROLLBACK".to_owned(),
            ));
        }
        match &statement {
            Statement::Begin => {
                let clock = autocommit_clock.unwrap_or_else(opendb_sql::executor::now_micros);
                return self.begin_transaction(clock).await;
            }
            Statement::Commit => return self.commit_transaction().await,
            _ => {}
        }
        let Some(buffer) = self.transaction.as_mut() else {
            return self
                .database
                .execute_with_clock(statement, autocommit_clock)
                .await;
        };
        // A COPY that failed already aborted the block: PostgreSQL refuses every
        // statement but ROLLBACK (and COMMIT, which then rolls back) with
        // `25P02`, reads included.
        if buffer.failed {
            return Err(transaction_aborted_error());
        }
        self.database
            .engine
            .set_clock_micros(Some(buffer.clock_micros));
        if statement.is_read() {
            if buffer.opener.is_none() {
                self.database.refresh_engine_from_wal().await?;
                buffer.opener = Some(self.database.transaction_opener());
            }
            return self.database.execute_read(statement).await;
        }
        // A failed COPY aborts the block, as in PostgreSQL. At this layer other
        // rejected statements keep the engine's statement-level policy: a
        // rejected statement leaves no trace and does not cost the open
        // transaction. pgwire is stricter and aborts an explicit block on any
        // error, which is what PostgreSQL does.
        let is_copy = matches!(statement, Statement::CopyFromStdin { .. });
        let owner = buffer.owner.clone();
        self.database.last_copy_guard = None;
        let result = self
            .database
            .execute_reserved(statement, owner, Some(buffer))
            .await;
        let guard = self.database.last_copy_guard.take();
        match result {
            Ok((result, mut records)) => {
                if let Some(buffer) = self.transaction.as_mut() {
                    if let Some(guard) = guard {
                        buffer
                            .pending_guards
                            .push((buffer.pending_records.len(), guard));
                    }
                    buffer.pending_records.append(&mut records);
                }
                Ok(result)
            }
            Err(error) => {
                if matches!(&error, OpenDbError::Sql(message) if message.starts_with("40P01:")) {
                    self.rollback_transaction().await?;
                    self.aborted = true;
                } else if is_copy {
                    self.fail_transaction();
                }
                Err(error)
            }
        }
    }

    /// One resync per transaction, at its first statement: replay the commit
    /// stream so mutations a sibling session committed between BEGIN and now
    /// are visible. The view captured here is also the rollback point, so a
    /// ROLLBACK puts the session back on a WAL offset it has really replayed.
    /// No-op outside a transaction or once the view is captured. pgwire calls
    /// it at execution, including COPY, to pin the transaction view.
    pub(crate) async fn sync_transaction_view_until(
        &mut self,
        deadline: Instant,
    ) -> OpenDbResult<()> {
        self.refresh_catalog_view_until(deadline).await?;
        if let Some(buffer) = self.transaction.as_mut()
            && buffer.opener.is_none()
        {
            buffer.opener = Some(self.database.transaction_opener());
        }
        Ok(())
    }

    /// Refresh the base catalog without capturing an execution snapshot. A
    /// session that wrote through Raft must see at least its applied log floor.
    pub(crate) async fn refresh_catalog_view(&mut self) -> OpenDbResult<()> {
        let deadline = self.unit_deadlines_now().outcome;
        self.refresh_catalog_view_until(deadline).await
    }

    pub(crate) async fn refresh_catalog_view_until(
        &mut self,
        deadline: Instant,
    ) -> OpenDbResult<()> {
        tokio::time::timeout_at(deadline, async {
            if self.min_applied.is_some() {
                self.wait_for_min_applied(deadline).await?;
            }
            if self.min_applied.is_some()
                || self
                    .transaction
                    .as_ref()
                    .is_some_and(|buffer| buffer.opener.is_none())
                || self.replay_txn.is_some() && self.database.shared.root_range.is_raft_backed()
            {
                self.database.refresh_engine_from_wal().await?;
            }
            Ok(())
        })
        .await
        .map_err(|_| OpenDbError::Busy("catalog refresh deadline expired".to_owned()))?
    }

    /// Marks the open transaction (if any) as failed. The wire layer calls this
    /// for COPY failures the session never saw, such as a COPY that broke off
    /// mid-stream.
    pub fn fail_transaction(&mut self) {
        if let Some(buffer) = self.transaction.as_mut() {
            buffer.failed = true;
        }
        if self.replay_txn.take().is_some() {
            self.aborted = true;
            self.txn_clock_micros = None;
        }
    }

    /// Starts a `COPY ... FROM STDIN`: resolves the target against the same view
    /// the data will be applied to (the transaction's first-statement refresh
    /// included), pins the announced layout, the table generation and the row
    /// and decoded-byte bounds to the statement, and returns it with the
    /// column count `CopyInResponse` reports. The decoded budget is the raw
    /// byte limit: decoded charge (contents plus per-field overhead) is bound
    /// by the same `OPENDB_COPY_MAX_BYTES` value. An unknown table is refused
    /// with 42P01 instead of failing mid-stream, and a failed or aborted
    /// session refuses the COPY with 25P02 like any other statement.
    #[cfg(test)]
    pub async fn begin_copy(
        &mut self,
        statement: Statement,
        copy_limits: CopyLimits,
    ) -> OpenDbResult<(Statement, usize)> {
        let deadline = self.unit_deadlines_now().outcome;
        self.begin_copy_until(statement, copy_limits, deadline)
            .await
    }

    pub(crate) async fn begin_copy_until(
        &mut self,
        statement: Statement,
        copy_limits: CopyLimits,
        deadline: Instant,
    ) -> OpenDbResult<(Statement, usize)> {
        // The abort is a session-level state: a deadlock rolled the transaction
        // back and left no buffer behind, so the check cannot ride on
        // `in_transaction`. PostgreSQL refuses the statement before announcing
        // `CopyInResponse`, so no copy data is accepted either.
        if matches!(self.transaction_status(), b'E' | b'F') {
            return Err(transaction_aborted_error());
        }
        let binding = self.copy_binding(&statement, copy_limits, deadline).await;
        if binding.is_err() {
            self.fail_transaction();
        }
        let binding = binding?;
        let count = binding.columns.len();
        Ok((statement.with_copy_binding(binding), count))
    }

    async fn copy_binding(
        &mut self,
        statement: &Statement,
        limits: CopyLimits,
        deadline: Instant,
    ) -> OpenDbResult<CopyBinding> {
        let Statement::CopyFromStdin { table, columns, .. } = statement else {
            return Err(OpenDbError::InvalidInput(
                "expected COPY FROM STDIN".to_owned(),
            ));
        };
        tokio::time::timeout_at(deadline, async {
            self.sync_transaction_view_until(deadline).await?;
            if self.min_applied.is_none() && self.transaction.is_none() && self.replay_txn.is_none()
            {
                self.database.refresh_engine_from_wal().await?;
            }
            Ok(())
        })
        .await
        .map_err(|_| OpenDbError::Busy("catalog refresh deadline expired".to_owned()))??;
        let available = self
            .table_columns(table)
            .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
        let table_generation = self
            .replay_table(table)
            .and_then(Option::as_ref)
            .map_or_else(
                || self.database.engine.table_generation(table),
                |layout| layout.generation,
            );
        Ok(CopyBinding {
            table_generation,
            columns: SqlEngine::copy_layout_from_catalog(table, columns.as_deref(), available)?,
            max_rows: limits.max_rows,
            max_decoded_bytes: limits.max_bytes,
        })
    }

    pub(crate) fn copy_payload_limit(&self, configured: usize) -> usize {
        if self.uses_replay() {
            configured.min(MAX_REPLAY_BYTES)
        } else {
            configured
        }
    }

    /// Test-only: how many times this session rebuilt its projection from the
    /// durable stream since the last call. Zero after a COMMIT means the
    /// post-durability refresh never ran.
    #[cfg(test)]
    fn take_replay_count_for_test(&mut self) -> usize {
        self.database.take_replay_count_for_test()
    }

    pub async fn propose_range_split(
        &mut self,
        request: ProposedRangeSplit,
    ) -> OpenDbResult<RangeSplitProposalResult> {
        self.database.propose_range_split(request).await
    }

    pub async fn propose_range_merge(
        &mut self,
        request: ProposedRangeMerge,
    ) -> OpenDbResult<RangeMergeProposalResult> {
        self.database.propose_range_merge(request).await
    }

    /// Opens a transaction on this session. Errors if it already has one open
    /// (no nested transactions yet — Drizzle uses savepoints for nesting).
    async fn begin_transaction(&mut self, clock_micros: i64) -> OpenDbResult<QueryResult> {
        if self.transaction.is_some() {
            return Err(OpenDbError::Sql(
                "BEGIN: a transaction is already open".to_owned(),
            ));
        }
        // No projection capture here: the transaction's read view is only
        // meaningful once its first statement has replayed the commit stream.
        self.txn_clock_micros = Some(clock_micros);
        self.transaction = Some(TransactionBuffer {
            opener: None,
            pending_records: Vec::new(),
            pending_guards: Vec::new(),
            owner: Arc::new(ReservationOwner::new(
                self.database.shared.reservations.clone(),
            )),
            failed: false,
            clock_micros,
        });
        Ok(QueryResult::Command {
            tag: "BEGIN".to_owned(),
        })
    }

    /// Flushes the buffered records to storage atomically.
    ///
    /// Two outcomes only. An error means nothing reached the WAL: the session
    /// returns to its opener view and the transaction is aborted. A success
    /// means the transaction is durable, so the session re-syncs its view from
    /// the WAL and COMMIT is reported as successful — a refresh failure after
    /// durability must never be reported as a failed COMMIT.
    async fn commit_transaction(&mut self) -> OpenDbResult<QueryResult> {
        let Some(buffer) = self.transaction.take() else {
            // COMMIT outside a transaction is a no-op in Postgres (with a
            // warning); we mirror that as a successful command.
            return Ok(QueryResult::Command {
                tag: "COMMIT".to_owned(),
            });
        };
        self.txn_clock_micros = None;
        let TransactionBuffer {
            opener,
            pending_records,
            pending_guards,
            owner,
            failed,
            clock_micros: _,
        } = buffer;
        // COMMIT of a failed transaction rolls it back, and says so.
        if failed {
            if let Some(opener) = opener {
                self.database.restore_opener(opener);
            }
            return Ok(QueryResult::Command {
                tag: "ROLLBACK".to_owned(),
            });
        }
        // `BEGIN; COMMIT;` with no write recorded nothing, so there is nothing
        // to flush and no reason to replay the whole stream afterwards.
        if pending_records.is_empty() {
            return Ok(QueryResult::Command {
                tag: "COMMIT".to_owned(),
            });
        }
        if let Some(opener) = opener {
            self.database.restore_opener(opener);
        }
        self.database
            .commit_transaction_records(pending_records, pending_guards, owner)
            .await?;
        // Durable from here on: catch the view up with what actually landed,
        // and force a full replay on the next statement if even that fails.
        if let Err(error) = self.database.rebuild_engine_from_wal().await {
            tracing::warn!(
                ?error,
                "refreshing the session view after COMMIT failed; forcing a replay"
            );
            self.database.invalidate_replay_watermark();
        }
        Ok(QueryResult::Command {
            tag: "COMMIT".to_owned(),
        })
    }

    /// Discards the buffered records and restores the view captured by the
    /// transaction's first statement. Pure in-memory operation (no storage
    /// round-trip).
    ///
    /// The restore puts engine, catalog and replay watermark back together, so
    /// anything a sibling session committed while this transaction was open stays
    /// visible: the watermark points at the offset this session actually
    /// replayed, and the next read replays the rest.
    async fn rollback_transaction(&mut self) -> OpenDbResult<QueryResult> {
        self.aborted = false;
        self.txn_clock_micros = None;
        self.replay_txn = None;
        if let Some(buffer) = self.transaction.take()
            && let Some(opener) = buffer.opener
        {
            self.database.restore_opener(opener);
        }
        Ok(QueryResult::Command {
            tag: "ROLLBACK".to_owned(),
        })
    }
}

impl DatabaseRecoveryStatus {
    /// Reports the live durable state without holding a session projection.
    async fn compute(root_range: &RootRange) -> OpenDbResult<Self> {
        let snapshot = root_range.pin_semantic_snapshot().await?;
        let tail = snapshot.last_applied_ids();
        let (last_split_tx_id, last_merge_tx_id) = snapshot.last_range_changes();
        Ok(Self {
            root_descriptor_known: tail.is_some(),
            wal_replay_completed: true,
            last_replayed_tx_id: tail.map(|(tx_id, _)| tx_id),
            last_replayed_ts: tail.map(|(_, ts)| ts),
            archive_metadata_replayed: true,
            range_catalog: RangeCatalogStatusSnapshot {
                active_range_count: snapshot.range_catalog().active_range_ids().len(),
                last_split_tx_id,
                last_merge_tx_id,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Database, Session, SharedDatabase};
    use opendb_common::{LogicalTimestamp, OpenDbError, RangeId, TransactionId};
    use opendb_consensus::root_range::{RootRange, RootRangeAuthority, RootRangeCommand};
    use opendb_sql::{
        ast::{QueryResult, Statement},
        parser::parse,
    };
    use opendb_storage::commit_stream::{CommitRecord, Mutation, RangeSplit, Value};
    use opendb_storage::range_catalog::RangeDescriptor;

    #[tokio::test]
    async fn concurrent_conflict_inserts_only_append_and_return_one_row() {
        let directory = tempfile::tempdir().unwrap();
        let root = RootRange::new(directory.path());
        let shared = SharedDatabase::open_with_root_range(root.clone())
            .await
            .unwrap();
        let mut first = Session::open(shared.clone()).await.unwrap();
        first
            .execute(parse("CREATE TABLE pairs (a INT, b INT, PRIMARY KEY (a,b))").unwrap())
            .await
            .unwrap();
        let mut second = Session::open(shared).await.unwrap();
        let insert =
            parse("INSERT INTO pairs VALUES (1, 2) ON CONFLICT (a,b) DO NOTHING RETURNING *")
                .unwrap();
        let before = root.replay_with_wal_len().await.unwrap().0.len();
        let (a, b) = tokio::join!(first.execute(insert.clone()), second.execute(insert));
        let count = |result| match result {
            Ok(QueryResult::Rows {
                rows, command_tag, ..
            }) => {
                assert_eq!(command_tag, Some(format!("INSERT 0 {}", rows.len())));
                rows.len()
            }
            other => panic!("expected INSERT RETURNING, got {other:?}"),
        };
        assert_eq!(count(a) + count(b), 1);
        assert_eq!(
            root.replay_with_wal_len().await.unwrap().0.len(),
            before + 1
        );

        first.execute(Statement::Begin).await.unwrap();
        let insert =
            parse("INSERT INTO pairs VALUES (3, 4) ON CONFLICT DO NOTHING RETURNING *").unwrap();
        assert_eq!(count(first.execute(insert.clone()).await), 1);
        first.execute(Statement::Commit).await.unwrap();
        assert_eq!(count(second.execute(insert).await), 0);
        assert_eq!(
            root.replay_with_wal_len().await.unwrap().0.len(),
            before + 2
        );
    }

    #[tokio::test]
    async fn execute_persists_writes_through_root_range_and_replays_on_reopen() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let mut database = Database::open_with_root_range(RootRange::new(temp_dir.path()))
            .await
            .expect("open database");

        assert_eq!(
            database
                .execute(
                    parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse")
                )
                .await
                .expect("create"),
            QueryResult::Command {
                tag: "CREATE TABLE".to_owned(),
            }
        );
        assert_eq!(
            database
                .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
                .await
                .expect("insert"),
            QueryResult::Command {
                tag: "INSERT 0 1".to_owned(),
            }
        );

        drop(database);
        let mut reopened = Database::open_with_root_range(RootRange::new(temp_dir.path()))
            .await
            .expect("reopen database");

        assert_eq!(
            reopened
                .execute(parse("SELECT * FROM accounts").expect("parse"))
                .await
                .expect("select"),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]],
            }
        );
        assert!(
            temp_dir
                .path()
                .join("root-range")
                .join("commit.wal")
                .exists()
        );
    }

    #[tokio::test]
    async fn open_reports_recovery_status_from_bootstrap_replay() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let shared = SharedDatabase::open_with_root_range(RootRange::new(temp_dir.path()))
            .await
            .expect("open shared database");

        assert_eq!(
            shared
                .compute_recovery_status()
                .await
                .expect("compute recovery status"),
            super::DatabaseRecoveryStatus {
                root_descriptor_known: true,
                wal_replay_completed: true,
                last_replayed_tx_id: Some(0),
                last_replayed_ts: Some(0),
                archive_metadata_replayed: true,
                range_catalog: super::RangeCatalogStatusSnapshot {
                    active_range_count: 1,
                    last_split_tx_id: None,
                    last_merge_tx_id: None,
                },
            }
        );
    }

    #[tokio::test]
    async fn compute_recovery_status_reflects_records_appended_after_open() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let shared = SharedDatabase::open_with_root_range(RootRange::new(temp_dir.path()))
            .await
            .expect("open shared database");
        let mut database = Database::attach(shared.clone())
            .await
            .expect("attach database");
        let open_time_status = shared
            .compute_recovery_status()
            .await
            .expect("open-time recovery status");
        assert_eq!(open_time_status.last_replayed_tx_id, Some(0));

        database
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY)").expect("parse"))
            .await
            .expect("create table");

        let live = shared
            .compute_recovery_status()
            .await
            .expect("compute recovery status");
        assert!(live.root_descriptor_known);
        assert!(live.wal_replay_completed);
        assert_eq!(live.last_replayed_tx_id, Some(1));
        assert_eq!(live.last_replayed_ts, Some(1));
        assert!(live.archive_metadata_replayed);
    }

    #[tokio::test]
    async fn reopen_reports_recovery_status_from_last_replayed_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let mut database = Database::open_with_root_range(RootRange::new(temp_dir.path()))
            .await
            .expect("open database");
        database
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY)").expect("parse"))
            .await
            .expect("create table");
        drop(database);

        let reopened = SharedDatabase::open_with_root_range(RootRange::new(temp_dir.path()))
            .await
            .expect("reopen shared database");
        let status = reopened
            .compute_recovery_status()
            .await
            .expect("compute recovery status");

        assert_eq!(status.last_replayed_tx_id, Some(1));
        assert_eq!(status.last_replayed_ts, Some(1));
        assert!(status.root_descriptor_known);
        assert!(status.wal_replay_completed);
        assert!(status.archive_metadata_replayed);
    }

    #[tokio::test]
    async fn follower_database_rejects_writes_before_local_wal_append() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new_with_authority(
            temp_dir.path(),
            RootRangeAuthority::follower(0, Some("opendb-0.opendb-peer:7000".to_string())),
        );
        let mut database = Database::open_with_root_range(root_range.clone())
            .await
            .expect("open database");
        let shared = SharedDatabase::open_with_root_range(root_range)
            .await
            .expect("open shared database");
        assert_eq!(
            shared
                .compute_recovery_status()
                .await
                .expect("compute recovery status"),
            super::DatabaseRecoveryStatus {
                root_descriptor_known: false,
                wal_replay_completed: true,
                last_replayed_tx_id: None,
                last_replayed_ts: None,
                archive_metadata_replayed: true,
                range_catalog: super::RangeCatalogStatusSnapshot::default(),
            }
        );

        let result = database
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY)").expect("parse"))
            .await;

        assert!(matches!(
            result,
            Err(OpenDbError::NotLeader {
                leader_id: Some(0),
                leader_addr: Some(addr),
            }) if addr == "opendb-0.opendb-peer:7000"
        ));
        assert!(
            !temp_dir
                .path()
                .join("root-range")
                .join("commit.wal")
                .exists(),
            "follower write must not create a local WAL"
        );
    }

    #[tokio::test]
    async fn invalid_write_is_rejected_before_follower_leader_check() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new_with_authority(
            temp_dir.path(),
            RootRangeAuthority::follower(0, Some("opendb-0.opendb-peer:7000".to_string())),
        );
        let mut database = Database::open_with_root_range(root_range)
            .await
            .expect("open database");

        // Phase A 2026-05-22: CREATE TABLE without an explicit primary
        // key now auto-injects a synthetic rowid (PG-compat), so we
        // trigger an InvalidInput here via duplicate column names — a
        // path that still goes through the same "validate before follower
        // leader check" code we want to exercise.
        let result = database
            .execute(parse("CREATE TABLE accounts (id INT, id TEXT)").expect("parse"))
            .await;

        assert!(matches!(result, Err(OpenDbError::InvalidInput(_))));
        assert!(
            !temp_dir
                .path()
                .join("root-range")
                .join("commit.wal")
                .exists(),
            "invalid write must not create a local WAL"
        );
    }

    #[tokio::test]
    async fn execute_stamps_insert_with_catalog_routed_range() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let mut database = Database::open_with_root_range(root_range)
            .await
            .expect("open database");

        database
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .await
            .expect("create");

        let split_record = CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            vec![Mutation::SplitRange {
                split: RangeSplit {
                    source_range_id: RangeId::ROOT,
                    split_key: "accounts/2".to_owned(),
                    left: RangeDescriptor {
                        range_id: RangeId(2),
                        parent_range_id: Some(RangeId::ROOT),
                        key_start: None,
                        key_end: Some("accounts/2".to_owned()),
                        replica_node_ids: vec![0],
                    },
                    right: RangeDescriptor {
                        range_id: RangeId(3),
                        parent_range_id: Some(RangeId::ROOT),
                        key_start: Some("accounts/2".to_owned()),
                        key_end: None,
                        replica_node_ids: vec![0],
                    },
                },
            }],
        );
        let split_command = RootRangeCommand {
            records: vec![split_record],
            base_records: None,
        };
        let local_root_range = RootRange::new(temp_dir.path());
        local_root_range
            .submit(split_command)
            .await
            .expect("append split metadata");

        database
            .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
            .await
            .expect("insert");

        let records = local_root_range.replay().await.expect("replay");
        assert_eq!(records.last().expect("last record").range_id, RangeId(2));
    }

    #[tokio::test]
    async fn repeated_reads_skip_wal_replay_when_commit_stream_is_unchanged() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let mut database = Database::open_with_root_range(RootRange::new(temp_dir.path()))
            .await
            .expect("open database");
        database
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .await
            .expect("create");
        database
            .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
            .await
            .expect("insert");

        database.reset_refresh_replay_count_for_test();
        database
            .execute(parse("SELECT * FROM accounts WHERE id = 1").expect("parse"))
            .await
            .expect("first select");
        database
            .execute(parse("SELECT * FROM accounts WHERE id = 1").expect("parse"))
            .await
            .expect("second select");

        assert_eq!(
            database.refresh_replay_count_for_test(),
            0,
            "unchanged WAL should not be replayed for repeated reads"
        );
    }

    #[tokio::test]
    async fn read_refreshes_when_external_wal_append_changes_commit_stream() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let mut database = Database::open_with_root_range(RootRange::new(temp_dir.path()))
            .await
            .expect("open database");
        database
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .await
            .expect("create");

        let mut external = Database::open_with_root_range(RootRange::new(temp_dir.path()))
            .await
            .expect("open external database");
        external
            .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
            .await
            .expect("external insert");

        database.reset_refresh_replay_count_for_test();
        assert_eq!(
            database
                .execute(parse("SELECT * FROM accounts WHERE id = 1").expect("parse"))
                .await
                .expect("select after external append"),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]],
            }
        );
        assert_eq!(
            database.refresh_replay_count_for_test(),
            1,
            "changed WAL must be replayed exactly once before the read"
        );
    }

    #[tokio::test]
    async fn propose_range_split_assigns_ids_and_stamps_metadata_on_root() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let mut database = Database::open_with_root_range(root_range)
            .await
            .expect("open database");
        database
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .await
            .expect("create");

        let result = database
            .propose_range_split(super::ProposedRangeSplit {
                source_range_id: RangeId::ROOT,
                split_key: "accounts/5".to_owned(),
                left_range_id: None,
                right_range_id: None,
                left_replica_node_ids: None,
                right_replica_node_ids: None,
            })
            .await
            .expect("propose split");

        assert_eq!(result.left_range_id, RangeId(2));
        assert_eq!(result.right_range_id, RangeId(3));
        let records = RootRange::new(temp_dir.path())
            .replay()
            .await
            .expect("replay");
        let last = records.last().expect("last");
        assert_eq!(last.range_id, RangeId::ROOT);
        assert!(matches!(
            last.mutations.as_slice(),
            [opendb_storage::commit_stream::Mutation::SplitRange { .. }]
        ));
    }

    #[tokio::test]
    async fn propose_range_split_rejected_when_source_inactive() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let mut database = Database::open_with_root_range(root_range)
            .await
            .expect("open database");
        database
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .await
            .expect("create");
        database
            .propose_range_split(super::ProposedRangeSplit {
                source_range_id: RangeId::ROOT,
                split_key: "accounts/5".to_owned(),
                left_range_id: None,
                right_range_id: None,
                left_replica_node_ids: None,
                right_replica_node_ids: None,
            })
            .await
            .expect("first split");

        let result = database
            .propose_range_split(super::ProposedRangeSplit {
                source_range_id: RangeId::ROOT,
                split_key: "accounts/9".to_owned(),
                left_range_id: None,
                right_range_id: None,
                left_replica_node_ids: None,
                right_replica_node_ids: None,
            })
            .await;

        assert!(matches!(result, Err(OpenDbError::InvalidInput(_))));
    }

    #[tokio::test]
    async fn propose_range_merge_round_trip() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let mut database = Database::open_with_root_range(root_range)
            .await
            .expect("open database");
        database
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .await
            .expect("create");
        let split = database
            .propose_range_split(super::ProposedRangeSplit {
                source_range_id: RangeId::ROOT,
                split_key: "accounts/5".to_owned(),
                left_range_id: None,
                right_range_id: None,
                left_replica_node_ids: None,
                right_replica_node_ids: None,
            })
            .await
            .expect("split");

        let result = database
            .propose_range_merge(super::ProposedRangeMerge {
                source_range_ids: vec![split.left_range_id, split.right_range_id],
                merged_range_id: None,
                replica_node_ids: None,
            })
            .await
            .expect("merge");

        assert_eq!(result.merged_range_id, RangeId(4));
        let records = RootRange::new(temp_dir.path())
            .replay()
            .await
            .expect("replay");
        let last = records.last().expect("last");
        assert!(matches!(
            last.mutations.as_slice(),
            [opendb_storage::commit_stream::Mutation::MergeRanges { .. }]
        ));
    }

    #[tokio::test]
    async fn follower_read_checks_leadership_before_local_projection() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new_with_authority(
            temp_dir.path(),
            RootRangeAuthority::follower(0, Some("opendb-0.opendb-peer:7000".to_string())),
        );
        let mut database = Database::open_with_root_range(root_range)
            .await
            .expect("open database");

        let result = database
            .execute(Statement::select_all_legacy("accounts".to_string(), None))
            .await;

        assert!(matches!(
            result,
            Err(OpenDbError::NotLeader {
                leader_id: Some(0),
                leader_addr: Some(addr),
            }) if addr == "opendb-0.opendb-peer:7000"
        ));
    }
}

/// B.4 (ODB-TXN-03) — per-session transaction buffer.
///
/// Top risk recorded in `docs/roadmap/phase-b-sequencing-2026.md`: the pgwire
/// connection-task refactor leaks transaction state or breaks BEGIN/COMMIT
/// semantics under concurrent sessions. These tests pin that behaviour.
///
/// A pgwire connection is modelled by one `Session`: it owns the open
/// transaction buffer for the lifetime of the connection.
#[cfg(test)]
mod session_txn {
    use super::{OpenDbError, SharedDatabase};
    use crate::database::Session;
    use opendb_consensus::root_range::RootRange;
    use opendb_sql::{
        ast::{QueryResult, Statement},
        parser::parse,
    };
    use opendb_storage::commit_stream::{AlterTableOp, Value};
    use std::sync::Arc;

    #[test]
    fn round_4_parsed_copy_counts_toward_cumulative_replay_limit() {
        use super::{ForwardResult, LeaderUnit, MAX_REPLAY_BYTES, UnitMode, UnitStatement};

        let payload = "x".repeat(MAX_REPLAY_BYTES / 2);
        let copy = || {
            let statement = opendb_sql::parser::parse("COPY imported FROM STDIN").unwrap();
            UnitStatement::Parsed(Box::new(statement.with_copy_data(payload.clone())))
        };
        let mut unit = LeaderUnit {
            clock_micros: 42,
            statements: vec![copy()],
            expect: Some(vec![]),
            mode: UnitMode::DryRun,
            implicit: true,
            limit_results: true,
        };
        unit.validate().expect("one COPY fits");
        unit.statements.push(copy());
        unit.expect = Some(vec![ForwardResult::Command {
            tag: "COPY 1".into(),
        }]);
        let error = unit
            .validate()
            .expect_err("two COPY payloads exceed the cumulative cap");
        assert!(error.to_string().contains("54000"), "{error}");
    }

    #[tokio::test]
    async fn round_5_dry_run_charges_the_full_expected_results_array() {
        use super::{ForwardOutcome, ForwardResult, Instant, LeaderUnit, MAX_REPLAY_BYTES};
        use super::{UnitMode, UnitStatement};
        use opendb_storage::{commit_stream::ColumnType, wal::bounded_json_len};

        let directory = tempfile::tempdir().unwrap();
        let shared = SharedDatabase::open_with_root_range(RootRange::new(directory.path()))
            .await
            .unwrap();
        let mut writer = Session::open(shared.clone()).await.unwrap();
        writer
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, payload TEXT)")
            .await
            .unwrap();
        let sql = "SELECT payload FROM items";
        let empty_result = ForwardResult::Rows {
            columns: vec!["payload".into()],
            column_types: vec![ColumnType::Text],
            order_keys: None,
            rows: vec![vec![Value::Text(String::new())]],
            command_tag: None,
        };
        let fixed = 2
            * (bounded_json_len(sql, MAX_REPLAY_BYTES).unwrap()
                + bounded_json_len(&empty_result, MAX_REPLAY_BYTES).unwrap())
            + 3; // brackets and the comma for the two results
        let payload = "x".repeat((MAX_REPLAY_BYTES - fixed) / 2);
        writer
            .execute_sql(&format!("INSERT INTO items VALUES (1, '{payload}')"))
            .await
            .unwrap();

        let mut unit = LeaderUnit {
            clock_micros: 123,
            statements: vec![UnitStatement::Sql(sql.into())],
            expect: Some(vec![]),
            mode: UnitMode::DryRun,
            implicit: false,
            limit_results: true,
        };
        let run = |unit: LeaderUnit| {
            let shared = shared.clone();
            async move {
                shared
                    .execute_leader_unit(&unit, shared.unit_deadlines(Instant::now()))
                    .await
            }
        };
        let first = run(unit.clone()).await;
        let ForwardOutcome::Completed { results, .. } = first else {
            panic!("first result must fit: {first:?}");
        };
        unit.expect = Some(results);
        let padding = " ".repeat((MAX_REPLAY_BYTES - fixed) % 2);
        unit.statements
            .push(UnitStatement::Sql(format!("{sql}{padding}")));
        let exact = run(unit.clone()).await;
        let ForwardOutcome::Completed { results, .. } = exact else {
            panic!("exactly full result array must fit: {exact:?}");
        };
        let mut commit = unit.clone();
        commit.expect = Some(results);
        commit.mode = UnitMode::Commit;
        assert!(matches!(
            run(commit).await,
            ForwardOutcome::Completed { .. }
        ));

        unit.statements[1] = UnitStatement::Sql(format!("{sql}{padding} "));
        match run(unit).await {
            ForwardOutcome::Rejected { sqlstate, .. } => assert_eq!(sqlstate, "54000"),
            _ => panic!("dry run accepted a result array one byte over the replay limit"),
        }
    }

    #[tokio::test]
    async fn round_2_replay_compares_hidden_sort_key_ties() {
        use super::{ForwardOutcome, Instant, LeaderUnit, UnitMode, UnitStatement};

        let directory = tempfile::tempdir().unwrap();
        let shared = SharedDatabase::open_with_root_range(RootRange::new(directory.path()))
            .await
            .unwrap();
        let mut writer = Session::open(shared.clone()).await.unwrap();
        writer
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT, rank INT)")
            .await
            .unwrap();
        writer
            .execute_sql("INSERT INTO items VALUES (1, 'A', 2), (2, 'B', 2), (3, 'C', 3)")
            .await
            .unwrap();
        let mut unit = LeaderUnit {
            clock_micros: 123,
            statements: vec![UnitStatement::Sql(
                "SELECT name FROM items ORDER BY rank".into(),
            )],
            expect: Some(vec![]),
            mode: UnitMode::DryRun,
            implicit: false,
            limit_results: true,
        };
        let run = |unit: LeaderUnit| {
            let shared = shared.clone();
            async move {
                shared
                    .execute_leader_unit(&unit, shared.unit_deadlines(Instant::now()))
                    .await
            }
        };
        let result = run(unit.clone()).await;
        let ForwardOutcome::Completed { results, .. } = result else {
            panic!("dry-run SELECT failed: {result:?}");
        };
        writer
            .execute_sql("UPDATE items SET name = 'B' WHERE id = 1")
            .await
            .unwrap();
        writer
            .execute_sql("UPDATE items SET name = 'A' WHERE id = 2")
            .await
            .unwrap();
        unit.expect = Some(results);
        unit.mode = UnitMode::Commit;
        assert!(matches!(
            run(unit.clone()).await,
            ForwardOutcome::Completed { .. }
        ));

        writer
            .execute_sql("UPDATE items SET rank = 1 WHERE id = 3")
            .await
            .unwrap();
        assert!(
            matches!(run(unit).await, ForwardOutcome::Rejected { sqlstate, .. } if sqlstate == "40001")
        );
    }

    #[tokio::test]
    async fn round_2_small_write_after_large_history() {
        use super::{ForwardOutcome, Instant, LeaderUnit, UnitStatement};

        let directory = tempfile::tempdir().unwrap();
        let shared = SharedDatabase::open_with_root_range(RootRange::new(directory.path()))
            .await
            .unwrap();
        let mut writer = Session::open(shared.clone()).await.unwrap();
        writer
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, payload TEXT)")
            .await
            .unwrap();
        writer
            .execute_sql("INSERT INTO items VALUES (1, '')")
            .await
            .unwrap();
        let payload = "x".repeat(1024 * 1024);
        for _ in 0..13 {
            writer
                .execute_sql(&format!(
                    "UPDATE items SET payload = '{payload}' WHERE id = 1"
                ))
                .await
                .unwrap();
        }
        writer
            .execute_sql("DELETE FROM items WHERE id = 1")
            .await
            .unwrap();
        let unit = LeaderUnit::autocommit(
            UnitStatement::Sql("INSERT INTO items VALUES (2, '')".into()),
            123,
            true,
        );
        let result = shared
            .execute_leader_unit(&unit, shared.unit_deadlines(Instant::now()))
            .await;
        assert!(
            matches!(result, ForwardOutcome::Committed { .. }),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn raft_recovers_local_sql_writes_after_reopen() {
        use opendb_consensus::root_range::RootRangePeer;
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let peers = vec![RootRangePeer {
            node_id: 0,
            addr: "127.0.0.1:0".to_owned(),
        }];
        let (root, server) = RootRange::new_raft_backed(directory.path(), 0, peers.clone())
            .await
            .unwrap();
        server.initialize_cluster().await.unwrap();
        #[cfg(feature = "test-forward-auth")]
        server.elect_fixture().await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while !server.is_leader(0).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let server = Arc::new(server);
        let shared = SharedDatabase::open_with_root_range_peer_server(root, server.clone())
            .await
            .unwrap();
        let mut session = Session::open(shared).await.unwrap();
        session
            .execute_sql("CREATE TABLE local_write (id INT PRIMARY KEY)")
            .await
            .unwrap();
        session.execute_sql("BEGIN").await.unwrap();
        session
            .execute_sql("INSERT INTO local_write VALUES (1)")
            .await
            .unwrap();
        session.execute_sql("COMMIT").await.unwrap();
        drop(session);
        server.shutdown().await.unwrap();

        let (reopened, server) = RootRange::new_raft_backed(directory.path(), 0, peers)
            .await
            .unwrap();
        assert_eq!(reopened.replay().await.unwrap().len(), 3);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn raft_append_refuses_before_replaying_the_durable_tail() {
        use opendb_consensus::root_range::RootRangePeer;

        let directory = tempfile::tempdir().unwrap();
        let (root, server) = RootRange::new_raft_backed(
            directory.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: "127.0.0.1:0".to_owned(),
            }],
        )
        .await
        .unwrap();
        server.initialize_cluster().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !server.is_leader(0).await {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let shared = SharedDatabase::open_with_root_range(root).await.unwrap();
        // Make any premature replay observable as a different error.
        let wal = directory.path().join("root-range/commit.wal");
        let hidden = wal.with_extension("hidden");
        tokio::fs::rename(&wal, &hidden).await.unwrap();
        assert!(shared.durable_tail_tx_id().await.is_err());
        let error = shared.append(vec![], true).await.unwrap_err();
        assert!(
            matches!(error, OpenDbError::Storage(msg) if msg == "Raft writes require a reserved SQL unit")
        );
        tokio::fs::rename(&hidden, &wal).await.unwrap();
        server.shutdown().await.unwrap();
    }

    /// Lot 09d watermark regrow (design section 8.5): a live session
    /// whose recorded watermark predates a WAL rotation must still
    /// rebuild after the file regrows through its old length,
    /// because refresh compares the `(generation, length)` pair —
    /// never the bare length, which aliases across rotation.
    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn session_refresh_rebuilds_after_wal_regrows_through_pre_rotation_length() {
        use opendb_consensus::root_range::RootRangePeer;
        use std::time::Duration;

        async fn insert_row(session: &mut Session, id: i64) {
            session
                .execute_sql(&format!("INSERT INTO regrow_t VALUES ({id})"))
                .await
                .unwrap();
        }
        async fn row_count(session: &mut Session) -> usize {
            let selected = session
                .execute_sql("SELECT * FROM regrow_t ORDER BY id")
                .await
                .unwrap();
            let QueryResult::Rows { rows, .. } = selected else {
                panic!("expected rows, got {selected:?}");
            };
            rows.len()
        }

        let directory = tempfile::tempdir().unwrap();
        let peers = vec![RootRangePeer {
            node_id: 0,
            addr: "127.0.0.1:0".to_owned(),
        }];
        let (root, server) = RootRange::new_raft_backed(directory.path(), 0, peers)
            .await
            .unwrap();
        server.initialize_cluster().await.unwrap();
        server.elect_fixture().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !server.is_leader(0).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let server = Arc::new(server);
        let shared = SharedDatabase::open_with_root_range_peer_server(root.clone(), server.clone())
            .await
            .unwrap();
        let mut idle = Session::open(shared.clone()).await.unwrap();
        idle.execute_sql("CREATE TABLE regrow_t (id INT PRIMARY KEY)")
            .await
            .unwrap();
        insert_row(&mut idle, 1).await;
        assert_eq!(row_count(&mut idle).await, 1);
        let pre_rotation_len = root.wal_byte_len().await.unwrap();
        assert!(pre_rotation_len > 0);
        assert_eq!(idle.database.last_replayed_wal, (1, pre_rotation_len));

        // Snapshot + post-selection rotation shrink the WAL to its
        // empty suffix under generation 2.
        server.trigger_snapshot_fixture().await.unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let (generation, len) = root.wal_watermark().await.unwrap();
                if generation >= 2 && len == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("rotation publishes generation 2 with an empty suffix");

        // A second session regrows the WAL by two rows; the idle
        // session does not observe any of it yet.
        let mut writer = Session::open(shared).await.unwrap();
        insert_row(&mut writer, 2).await;
        insert_row(&mut writer, 3).await;
        assert!(root.wal_byte_len().await.unwrap() > 0);
        drop(writer);

        // The idle session rebuilds on its next read: its pair
        // `(1, pre_rotation_len)` differs from `(2, suffix_len)`.
        assert_eq!(row_count(&mut idle).await, 3);
        assert_eq!(idle.database.last_replayed_wal.0, 2);

        // The aliasing cell in its sharpest form: pretend the idle
        // session had recorded today's bare length under generation
        // 1 (exactly what a pre-rotation length comparison would
        // have kept). The pair still differs, so the refresh must
        // rebuild rather than skip — proven by a row written behind
        // its back while its engine is stale.
        let mut writer = Session::open(idle.database.shared.clone()).await.unwrap();
        insert_row(&mut writer, 4).await;
        drop(writer);
        idle.database.last_replayed_wal = (1, root.wal_byte_len().await.unwrap());
        assert_eq!(
            row_count(&mut idle).await,
            4,
            "pair comparison rebuilds even at an aliased bare length"
        );
        assert_eq!(idle.database.last_replayed_wal.0, 2);
        drop(idle);
        server.shutdown().await.unwrap();
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn forwarded_session_keeps_its_log_floor_when_the_follower_becomes_leader() {
        use opendb_consensus::forward::{ForwardHandler, ForwardServer};
        use opendb_consensus::root_range::RootRangePeer;
        use std::collections::{BTreeMap, HashSet};
        use std::time::Duration;
        use tokio::net::TcpListener;

        let directory = tempfile::tempdir().unwrap();
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let peers: Vec<_> = listeners
            .iter()
            .enumerate()
            .map(|(id, listener)| RootRangePeer {
                node_id: id as u64,
                addr: listener.local_addr().unwrap().to_string(),
            })
            .collect();
        let mut nodes = Vec::new();
        let mut tasks = Vec::new();
        for (id, listener) in listeners.into_iter().enumerate() {
            let (root, peer) = RootRange::new_raft_backed(
                directory.path().join(id.to_string()),
                id as u64,
                peers.clone(),
            )
            .await
            .unwrap();
            let peer = Arc::new(peer);
            let server = peer.clone();
            tasks.push(tokio::spawn(async move {
                server.serve_fixture_on(listener).await
            }));
            nodes.push((root, peer));
        }
        nodes[0].1.initialize_cluster().await.unwrap();
        let leader = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some((id, _)) = nodes
                    .iter()
                    .enumerate()
                    .find(|(_, (root, _))| root.check_proposal_leader().is_ok())
                {
                    break id;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let follower = (leader + 1) % nodes.len();
        let leader_shared = SharedDatabase::open_with_root_range_peer_server(
            nodes[leader].0.clone(),
            nodes[leader].1.clone(),
        )
        .await
        .unwrap();
        let mut leader_session = Session::open(leader_shared.clone()).await.unwrap();
        leader_session
            .execute_sql("CREATE TABLE promotion (id INT PRIMARY KEY)")
            .await
            .unwrap();
        nodes[follower]
            .0
            .wait_for_applied(
                leader_session.min_applied.unwrap(),
                super::Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let forward_addr = listener.local_addr().unwrap();
        let handler: ForwardHandler = Arc::new(move |unit| {
            let database = leader_shared.clone();
            Box::pin(async move { database.execute_forward_unit(unit).await })
        });
        let forward = Arc::new(ForwardServer::new(
            leader as u64,
            HashSet::from([0, 1, 2]),
            handler,
            Duration::from_secs(10),
        ));
        tasks.push(tokio::spawn(
            async move { forward.serve_on(listener).await },
        ));

        let shared = SharedDatabase::open_with_root_range_peer_server(
            nodes[follower].0.clone(),
            nodes[follower].1.clone(),
        )
        .await
        .unwrap();
        shared.configure_test_forwarding(
            follower as u64,
            BTreeMap::from([(leader as u64, forward_addr.to_string())]),
        );
        shared.configure_write_deadline(1000);
        let mut session = Session::open(shared.clone()).await.unwrap();
        let apply = nodes[follower].1.pause_fixture_apply().await;
        let inserted = session
            .execute_sql("INSERT INTO promotion VALUES (1) RETURNING id")
            .await
            .unwrap();
        assert!(
            matches!(inserted, QueryResult::Rows { ref rows, .. } if rows == &vec![vec![Value::Int64(1)]])
        );
        assert!(session.min_applied.is_some());
        assert_eq!(nodes[follower].0.replay().await.unwrap().len(), 2);

        session
            .execute_sql("CREATE TABLE forwarded_ddl (id INT PRIMARY KEY)")
            .await
            .unwrap();
        assert!(session.table_columns("forwarded_ddl").is_none());
        shared.configure_write_deadline(150);
        let catalog = session.refresh_catalog_view().await;
        let copy = session
            .begin_copy(
                parse("COPY forwarded_ddl FROM STDIN").unwrap(),
                super::CopyLimits::default(),
            )
            .await;
        assert!(
            matches!(catalog, Err(OpenDbError::Busy(_)))
                && matches!(copy, Err(OpenDbError::Busy(_))),
            "lagging catalog and COPY must report 57P03: {catalog:?}, {copy:?}"
        );

        nodes[leader].1.shutdown().await.unwrap();
        nodes[follower].1.elect_fixture().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while nodes[follower].0.check_proposal_leader().is_err() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        shared.configure_write_deadline(10_000);
        let read = session.execute_sql("SELECT * FROM promotion");
        tokio::pin!(read);
        tokio::select! {
            biased;
            result = &mut read => panic!("read answered before the session floor was applied: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        drop(apply);
        assert!(
            matches!(read.await.unwrap(), QueryResult::Rows { ref rows, .. } if rows == &vec![vec![Value::Int64(1)]])
        );
        for (id, (_, peer)) in nodes.iter().enumerate() {
            if id != leader {
                peer.shutdown().await.unwrap();
            }
        }
        for task in tasks {
            task.abort();
        }
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_6_catalog_refresh_and_copy_bound_store_lock_contention() {
        use opendb_consensus::root_range::RootRangePeer;
        use std::time::Duration;
        use tokio::net::TcpListener;

        let directory = tempfile::tempdir().unwrap();
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let peers: Vec<_> = listeners
            .iter()
            .enumerate()
            .map(|(id, listener)| RootRangePeer {
                node_id: id as u64,
                addr: listener.local_addr().unwrap().to_string(),
            })
            .collect();
        let mut nodes = Vec::new();
        let mut tasks = Vec::new();
        for (id, listener) in listeners.into_iter().enumerate() {
            let (root, peer) = RootRange::new_raft_backed(
                directory.path().join(id.to_string()),
                id as u64,
                peers.clone(),
            )
            .await
            .unwrap();
            let peer = Arc::new(peer);
            let server = peer.clone();
            tasks.push(tokio::spawn(async move {
                server.serve_fixture_on(listener).await
            }));
            nodes.push((root, peer));
        }
        nodes[0].1.initialize_cluster().await.unwrap();
        let leader = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some((id, _)) = nodes
                    .iter()
                    .enumerate()
                    .find(|(_, (root, _))| root.check_proposal_leader().is_ok())
                {
                    break id;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let follower = (leader + 1) % nodes.len();
        let leader_shared = SharedDatabase::open_with_root_range_peer_server(
            nodes[leader].0.clone(),
            nodes[leader].1.clone(),
        )
        .await
        .unwrap();
        let follower_shared = SharedDatabase::open_with_root_range_peer_server(
            nodes[follower].0.clone(),
            nodes[follower].1.clone(),
        )
        .await
        .unwrap();

        let mut leader_session = Session::open(leader_shared).await.unwrap();
        let mut txn_session = Session::open(follower_shared.clone()).await.unwrap();
        let mut copy_session = Session::open(follower_shared.clone()).await.unwrap();

        leader_session
            .execute_sql("CREATE TABLE r6_lock (id INT PRIMARY KEY)")
            .await
            .unwrap();
        nodes[follower]
            .0
            .wait_for_applied(
                leader_session.min_applied.unwrap(),
                super::Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap();
        // Enter BEGIN on `txn_session` with `min_applied == None` so
        // `refresh_catalog_view` skips `wait_for_min_applied` and goes
        // straight to `applied_semantic_snapshot()` -> Raft store mutex.
        txn_session.execute_sql("BEGIN").await.unwrap();
        follower_shared.configure_write_deadline(150);

        let store_lock = nodes[follower].1.lock_fixture_store().await;
        let catalog =
            tokio::time::timeout(Duration::from_secs(2), txn_session.refresh_catalog_view())
                .await
                .expect("catalog refresh must expire instead of hanging on Raft store mutex");
        let copy = tokio::time::timeout(
            Duration::from_secs(2),
            copy_session.begin_copy(
                parse("COPY r6_lock FROM STDIN").unwrap(),
                super::CopyLimits::default(),
            ),
        )
        .await
        .expect("COPY catalog refresh must expire instead of hanging on Raft store mutex");
        assert!(
            matches!(catalog, Err(OpenDbError::Busy(_)))
                && matches!(copy, Err(OpenDbError::Busy(_))),
            "store-lock contention must return Busy (57P03): catalog={catalog:?}, copy={copy:?}"
        );

        drop(store_lock);
        follower_shared.configure_write_deadline(5_000);
        txn_session.refresh_catalog_view().await.unwrap();
        assert!(txn_session.table_columns("r6_lock").is_some());
        copy_session
            .begin_copy(
                parse("COPY r6_lock FROM STDIN").unwrap(),
                super::CopyLimits::default(),
            )
            .await
            .unwrap();

        for (_, peer) in &nodes {
            peer.shutdown().await.unwrap();
        }
        for task in tasks {
            task.abort();
        }
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn follower_session_forwards_autocommit_and_transaction_to_leader() {
        // Design §3.6/§4 e2e: a follower session forwards autocommit
        // units and replays its transaction prefix at COMMIT; the
        // leader's WAL gains exactly the forwarded groups in order.
        use opendb_consensus::forward::{ForwardHandler, ForwardServer};
        use opendb_consensus::root_range::RootRangeAuthority;
        use std::collections::{BTreeMap as StdBTreeMap, HashSet};
        use std::time::Duration as StdDuration;

        // Deterministic fixture shape: a standalone leader plus a static
        // follower whose configured leader is node 0. The forward
        // ingress is the only network hop under test.
        let leader_dir = tempfile::tempdir().unwrap();
        let follower_dir = tempfile::tempdir().unwrap();
        let leader_root = RootRange::new(leader_dir.path());
        let leader_shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&leader_root))
                .await
                .expect("open leader shared"),
        );
        {
            let mut leader_db = crate::database::Database::attach((*leader_shared).clone())
                .await
                .expect("attach leader database");
            leader_db
                .execute(parse("CREATE TABLE t (id INT PRIMARY KEY)").expect("parse"))
                .await
                .expect("create table on leader");
        }
        let follower_root = RootRange::new_with_authority(
            follower_dir.path(),
            RootRangeAuthority::follower(0, Some("127.0.0.1:7000".to_string())),
        );

        let handler_shared = Arc::clone(&leader_shared);
        let handler: ForwardHandler = Arc::new(move |envelope| {
            let shared = Arc::clone(&handler_shared);
            Box::pin(async move { shared.execute_forward_unit(envelope).await })
        });
        let forward_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind forward listener");
        let forward_addr = forward_listener.local_addr().expect("forward addr");
        let forward_server = Arc::new(ForwardServer::new(
            0,
            HashSet::from([0_u64, 1_u64]),
            handler,
            StdDuration::from_secs(10),
        ));
        let forward_task = tokio::spawn(async move {
            let _ = forward_server.serve_on(forward_listener).await;
        });

        let follower_shared = SharedDatabase::open_with_root_range(Arc::clone(&follower_root))
            .await
            .expect("open follower shared");
        follower_shared
            .configure_test_forwarding(1, StdBTreeMap::from([(0_u64, forward_addr.to_string())]));
        let mut session = Session::open(follower_shared)
            .await
            .expect("follower session");

        session
            .execute_sql("INSERT INTO t VALUES (1)")
            .await
            .expect("forwarded autocommit insert");
        assert_eq!(
            session.execute_sql("BEGIN").await.expect("forwarded begin"),
            QueryResult::Command {
                tag: "BEGIN".to_owned()
            }
        );
        session
            .execute_sql("INSERT INTO t VALUES (2)")
            .await
            .expect("dry-run insert in forwarded txn");
        let selected = session
            .execute_sql("SELECT * FROM t ORDER BY id")
            .await
            .expect("dry-run select in forwarded txn");
        let QueryResult::Rows { rows, .. } = selected else {
            panic!("expected rows, got {selected:?}");
        };
        assert_eq!(
            rows.len(),
            2,
            "prefix replay sees autocommitted row plus own"
        );
        assert_eq!(
            session
                .execute_sql("COMMIT")
                .await
                .expect("forwarded commit"),
            QueryResult::Command {
                tag: "COMMIT".to_owned()
            }
        );

        let (records, _) = leader_root
            .replay_with_wal_len()
            .await
            .expect("leader replay");
        let tx_ids: Vec<u64> = records.iter().map(|record| record.tx_id.0).collect();
        assert!(
            tx_ids.windows(2).all(|pair| pair[1] == pair[0] + 1),
            "leader tx ids stay gapless: {tx_ids:?}"
        );
        // create (autocommit on leader) + forwarded insert + forwarded txn insert.
        assert_eq!(records.len(), 4, "bootstrap + create + 2 forwarded inserts");

        session.execute_sql("BEGIN").await.unwrap();
        session
            .execute_sql("INSERT INTO t VALUES (3)")
            .await
            .unwrap();
        session
            .execute_sql("SELECT * FROM t ORDER BY id")
            .await
            .unwrap();
        let mut local = Session::open((*leader_shared).clone()).await.unwrap();
        local.execute_sql("INSERT INTO t VALUES (4)").await.unwrap();
        let result = session.execute_sql("COMMIT").await;
        assert!(matches!(result, Err(OpenDbError::SerializationFailure(_))));
        assert_eq!(
            leader_root.replay().await.unwrap().len(),
            5,
            "conflicting replay wrote to WAL"
        );
        assert_eq!(session.transaction_status(), b'I');

        session.execute_sql("BEGIN").await.unwrap();
        session
            .execute_sql("INSERT INTO t VALUES (5)")
            .await
            .unwrap();
        forward_task.abort();
        forward_task.await.unwrap_err();
        session.database.shared.configure_not_leader_retry(0);
        assert!(session.execute_sql("COMMIT").await.is_err());
        assert_eq!(session.transaction_status(), b'I');
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_7_retry_does_not_start_attempt_after_discovery_deadline() {
        use super::{LeaderUnit, UnitStatement};
        use opendb_consensus::forward::{ForwardHandler, ForwardOutcome, ForwardServer};
        use opendb_consensus::root_range::RootRangeAuthority;
        use std::collections::{BTreeMap as StdBTreeMap, HashSet};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration as StdDuration;

        let leader_dir = tempfile::tempdir().unwrap();
        let follower_dir = tempfile::tempdir().unwrap();
        let leader_root = RootRange::new(leader_dir.path());
        let leader_shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&leader_root))
                .await
                .expect("open leader shared"),
        );
        {
            let mut leader_db = crate::database::Database::attach((*leader_shared).clone())
                .await
                .expect("attach leader database");
            leader_db
                .execute(parse("CREATE TABLE r7_retry (id INT PRIMARY KEY)").expect("parse"))
                .await
                .expect("create table on leader");
        }

        let reject_until = Arc::new(std::sync::Mutex::new(None::<super::Instant>));
        let attempts_total = Arc::new(AtomicUsize::new(0));
        let attempts_after_cutoff = Arc::new(AtomicUsize::new(0));

        let handler_shared = Arc::clone(&leader_shared);
        let handler_cutoff = Arc::clone(&reject_until);
        let handler_total = Arc::clone(&attempts_total);
        let handler_after = Arc::clone(&attempts_after_cutoff);
        let handler: ForwardHandler = Arc::new(move |envelope| {
            let shared = Arc::clone(&handler_shared);
            let cutoff = *handler_cutoff.lock().unwrap();
            let total = Arc::clone(&handler_total);
            let after = Arc::clone(&handler_after);
            Box::pin(async move {
                total.fetch_add(1, Ordering::SeqCst);
                if let Some(cutoff) = cutoff {
                    if super::Instant::now() < cutoff {
                        return ForwardOutcome::Rejected {
                            sqlstate: "57P03".to_owned(),
                            message: "leader busy before discovery cutoff".to_owned(),
                            hint: Some("127.0.0.1:7000".to_owned()),
                            statement_index: None,
                            pre_dispatch: true,
                        };
                    }
                    after.fetch_add(1, Ordering::SeqCst);
                }
                shared.execute_forward_unit(envelope).await
            })
        });

        let forward_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind forward listener");
        let forward_addr = forward_listener.local_addr().expect("forward addr");
        let forward_server = Arc::new(ForwardServer::new(
            0,
            HashSet::from([0_u64, 1_u64]),
            handler,
            StdDuration::from_secs(10),
        ));
        let forward_task = tokio::spawn(async move {
            let _ = forward_server.serve_on(forward_listener).await;
        });

        let follower_root = RootRange::new_with_authority(
            follower_dir.path(),
            RootRangeAuthority::follower(0, Some("127.0.0.1:7000".to_string())),
        );
        let follower_shared = SharedDatabase::open_with_root_range(Arc::clone(&follower_root))
            .await
            .expect("open follower shared");
        follower_shared
            .configure_test_forwarding(1, StdBTreeMap::from([(0_u64, forward_addr.to_string())]));
        follower_shared.configure_write_deadline(5_000);
        follower_shared.configure_not_leader_retry(200);

        let mut session = Session::open(follower_shared.clone())
            .await
            .expect("follower session");

        // Part 1: Every attempt before R receives definite 57P03. When the
        // backoff crosses R, dispatch_unit must return the last definite
        // outcome without entering another attempt at or after R.
        let deadlines = session.unit_deadlines_now();
        let discovery_deadline = deadlines.started + deadlines.retry;
        *reject_until.lock().unwrap() = Some(discovery_deadline);
        let unit = LeaderUnit::autocommit(
            UnitStatement::Sql("INSERT INTO r7_retry VALUES (1)".to_owned()),
            1_700_000_000_000_000,
            false,
        );
        let outcome = session
            .dispatch_unit(&unit, deadlines)
            .await
            .expect("definite outcome expected");
        assert!(
            attempts_total.load(Ordering::SeqCst) >= 1,
            "initial attempt must execute"
        );
        assert_eq!(
            attempts_after_cutoff.load(Ordering::SeqCst),
            0,
            "no retry attempt may reach the leader at or after discovery deadline R"
        );
        assert!(
            matches!(
                outcome,
                ForwardOutcome::Rejected {
                    ref sqlstate,
                    ref message,
                    ..
                } if sqlstate == "57P03" && message.contains("leader busy before discovery cutoff")
            ),
            "expected last definite 57P03 outcome on discovery expiry, got {outcome:?}"
        );
        assert_eq!(
            leader_root.replay().await.unwrap().len(),
            2,
            "leader WAL must contain only bootstrap + CREATE TABLE (no post-R write)"
        );

        // Part 2: Zero retry (R = 0) preserves the initial-attempt exception.
        follower_shared.configure_not_leader_retry(0);
        *reject_until.lock().unwrap() = None;
        attempts_total.store(0, Ordering::SeqCst);
        session
            .execute_sql("INSERT INTO r7_retry VALUES (2)")
            .await
            .expect("zero retry must allow initial attempt to known leader");
        assert_eq!(attempts_total.load(Ordering::SeqCst), 1);

        // With R = 0 and a busy leader, only the initial attempt runs (no retry).
        *reject_until.lock().unwrap() = Some(super::Instant::now() + StdDuration::from_secs(10));
        attempts_total.store(0, Ordering::SeqCst);
        let err = session
            .execute_sql("INSERT INTO r7_retry VALUES (3)")
            .await
            .expect_err("busy leader with zero retry must fail");
        assert!(
            matches!(&err, OpenDbError::Sql(message) if message.starts_with("57P03:")),
            "got {err:?}"
        );
        assert_eq!(attempts_total.load(Ordering::SeqCst), 1);

        // With R = 0 and an unknown leader, return NotLeader immediately.
        let unknown_dir = tempfile::tempdir().unwrap();
        let unknown_root = RootRange::new_with_authority(
            unknown_dir.path(),
            RootRangeAuthority::Follower {
                leader_id: None,
                leader_addr: None,
            },
        );
        let unknown_shared = SharedDatabase::open_with_root_range(unknown_root)
            .await
            .expect("open unknown-leader follower");
        unknown_shared.configure_write_deadline(5_000);
        unknown_shared.configure_not_leader_retry(0);
        let mut unknown_session = Session::open(unknown_shared)
            .await
            .expect("unknown-leader session");
        let unknown_deadlines = unknown_session.unit_deadlines_now();
        let unknown_started = super::Instant::now();
        let unknown_err = unknown_session
            .dispatch_unit(&unit, unknown_deadlines)
            .await
            .expect_err("unknown leader with zero retry must fail immediately");
        assert!(
            matches!(
                unknown_err,
                OpenDbError::NotLeader {
                    leader_id: None,
                    ..
                }
            ),
            "got {unknown_err:?}"
        );
        assert!(
            unknown_started.elapsed() < StdDuration::from_millis(200),
            "zero retry with unknown leader must not wait"
        );

        forward_task.abort();
        let _ = forward_task.await;
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn forwarded_unit_executes_on_leader_and_fences_replay_violations() {
        // Design §3.1/§3.6: the leader executes on a private checkpoint
        // at the captured clock, commits through the proposal lane, and
        // dry-run replay rejects unsupported operations before evaluation.
        use opendb_consensus::forward::{
            ForwardEnvelope, ForwardOutcome, ForwardStatement, UnitMode,
        };
        let directory = tempfile::tempdir().unwrap();
        let root = RootRange::new(directory.path());
        let shared = SharedDatabase::open_with_root_range(root.clone())
            .await
            .unwrap();
        let envelope = |mode: UnitMode, statements: Vec<&str>| ForwardEnvelope {
            origin_node_id: 1,
            clock_micros: 1_700_000_000_000_000,
            mode,
            statements: statements
                .iter()
                .map(|sql| ForwardStatement::Sql((*sql).to_owned()))
                .collect(),
            expect: (mode == UnitMode::DryRun).then(|| {
                (1..statements.len())
                    .map(|_| super::ForwardResult::Command {
                        tag: "INSERT 0 1".to_owned(),
                    })
                    .collect()
            }),
            implicit: false,
            submission_deadline: super::Instant::now() + std::time::Duration::from_secs(5),
            outcome_deadline: super::Instant::now() + std::time::Duration::from_secs(8),
        };

        let created = shared
            .execute_forward_unit(envelope(
                UnitMode::Commit,
                vec!["CREATE TABLE t (id INT PRIMARY KEY)"],
            ))
            .await;
        assert!(
            matches!(
                created,
                ForwardOutcome::Committed {
                    first_tx_id: Some(1),
                    ..
                }
            ),
            "create outcome: {created:?}"
        );

        let inserted = shared
            .execute_forward_unit(envelope(UnitMode::Commit, vec!["INSERT INTO t VALUES (1)"]))
            .await;
        assert!(
            matches!(
                inserted,
                ForwardOutcome::Committed {
                    first_tx_id: Some(2),
                    ..
                }
            ),
            "insert outcome: {inserted:?}"
        );

        // Duplicate key is state-dependent: fenced and definite.
        let duplicate = shared
            .execute_forward_unit(envelope(UnitMode::Commit, vec!["INSERT INTO t VALUES (1)"]))
            .await;
        assert!(
            matches!(&duplicate, ForwardOutcome::Rejected { sqlstate, .. } if sqlstate == "23505"),
            "duplicate outcome: {duplicate:?}"
        );

        // Dry-run replay of a DO block is unsupported before evaluation.
        let replay_do = shared
            .execute_forward_unit(envelope(
                UnitMode::DryRun,
                vec!["DO $$ BEGIN INSERT INTO t VALUES (2); END; $$"],
            ))
            .await;
        assert!(
            matches!(
                replay_do,
                ForwardOutcome::Rejected {
                    ref sqlstate,
                    statement_index: Some(0),
                    ..
                } if sqlstate == "0A000"
            ),
            "replay DO outcome: {replay_do:?}"
        );

        // A valid dry run completes without touching the WAL.
        let dry = shared
            .execute_forward_unit(envelope(
                UnitMode::DryRun,
                vec!["INSERT INTO t VALUES (2)", "SELECT * FROM t"],
            ))
            .await;
        assert!(
            matches!(dry, ForwardOutcome::Completed { ref results, .. } if results.len() == 2),
            "dry run outcome: {dry:?}"
        );
        assert_eq!(
            root.replay().await.expect("replay after dry run").len(),
            3,
            "bootstrap + create + insert only"
        );

        let created = shared
            .execute_forward_unit(envelope(
                UnitMode::Commit,
                vec!["CREATE TABLE time_check (id INT PRIMARY KEY, at TIMESTAMP DEFAULT now())"],
            ))
            .await;
        assert!(matches!(created, ForwardOutcome::Committed { .. }));
        let inserted = shared
            .execute_forward_unit(envelope(
                UnitMode::Commit,
                vec!["INSERT INTO time_check (id) VALUES (1) RETURNING at"],
            ))
            .await;
        assert!(matches!(inserted, ForwardOutcome::Committed { results, .. }
            if matches!(&results[..], [super::ForwardResult::Rows { rows, .. }]
                if rows == &vec![vec![Value::Timestamp(1_700_000_000_000_000)]])));
    }

    #[test]
    fn replay_compares_types_and_order_but_permits_sort_ties() {
        use opendb_storage::commit_stream::ColumnType;
        let result = |keys: &[i64], rows: &[i64], data_type| super::ForwardResult::Rows {
            columns: vec!["v".to_owned()],
            column_types: vec![data_type],
            order_keys: Some(keys.iter().map(|id| Value::Int64(*id)).collect()),
            rows: rows.iter().map(|id| vec![Value::Int64(*id)]).collect(),
            command_tag: None,
        };
        let expected = result(&[1, 1, 2], &[1, 2, 3], ColumnType::Int64);
        let ties = result(&[1, 1, 2], &[2, 1, 3], ColumnType::Int64);
        let reordered = result(&[2, 1, 1], &[3, 1, 2], ColumnType::Int64);
        let mistyped = result(&[1, 1, 2], &[1, 2, 3], ColumnType::Text);
        assert!(super::replay_results_match(&expected, &ties));
        assert!(!super::replay_results_match(&expected, &reordered));
        assert!(!super::replay_results_match(&expected, &mistyped));
    }

    #[test]
    fn checked_tx_id_accepts_last_fitting_and_rejects_overflow() {
        // Design §3.3/§4 ID overflow: the last fitting id is accepted and
        // the next allocation is a fenced 22003, never a wrap.
        use super::checked_tx_id;
        assert_eq!(checked_tx_id(41, 0).expect("first id"), 42);
        assert_eq!(
            checked_tx_id(u64::MAX - 2, 1).expect("last fitting"),
            u64::MAX
        );
        assert!(matches!(
            checked_tx_id(u64::MAX - 1, 1),
            Err(OpenDbError::NumericValueOutOfRange(_))
        ));
        assert!(matches!(
            checked_tx_id(u64::MAX, 0),
            Err(OpenDbError::NumericValueOutOfRange(_))
        ));
    }

    fn statement(sql: &str) -> Statement {
        parse(sql).expect("parse")
    }

    /// Every session in a test attaches to the SAME `SharedDatabase`, exactly
    /// like every listener in `main` does: one commit worker per node, one
    /// canonical WAL tail. Opening a `SharedDatabase` per session (spawning a
    /// separate commit worker) hid the cross-session races these tests pin.
    async fn open_shared(root_range: &Arc<RootRange>) -> SharedDatabase {
        SharedDatabase::open_with_root_range(Arc::clone(root_range))
            .await
            .expect("open shared database")
    }

    async fn open_session(shared: &SharedDatabase) -> Session {
        Session::open(shared.clone()).await.expect("open session")
    }

    fn command(tag: &str) -> QueryResult {
        QueryResult::Command {
            tag: tag.to_owned(),
        }
    }

    fn rows_of(result: QueryResult) -> Vec<Vec<Value>> {
        match result {
            QueryResult::Rows { rows, .. } => rows,
            other => panic!("expected rows, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn conflicting_inserts_wait_for_commit_or_rollback_without_blocking_other_keys() {
        let directory = tempfile::tempdir().unwrap();
        let root = RootRange::new(directory.path());
        let shared = open_shared(&root).await;
        let mut first = open_session(&shared).await;
        let mut second = open_session(&shared).await;
        let mut observer = open_session(&shared).await;
        first
            .execute(statement(
                "CREATE TABLE pairs (a INT, b INT, PRIMARY KEY (a,b))",
            ))
            .await
            .unwrap();

        for (key, end, expected) in [(1, Statement::Commit, 0), (2, Statement::Rollback, 1)] {
            first.execute(Statement::Begin).await.unwrap();
            second.execute(Statement::Begin).await.unwrap();
            let insert = statement(&format!(
                "INSERT INTO pairs VALUES ({key}, 2) ON CONFLICT DO NOTHING RETURNING *"
            ));
            assert_eq!(
                rows_of(first.execute(insert.clone()).await.unwrap()).len(),
                1
            );
            let mut contender = Box::pin(second.execute(insert));
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    tokio::select! {
                        result = &mut contender => panic!("INSERT returned before the owner ended: {result:?}"),
                        _ = tokio::task::yield_now() => {}
                    }
                    if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                        break;
                    }
                }
                observer.execute(statement(&format!("INSERT INTO pairs VALUES ({key}, 3)"))).await.unwrap();
                first.execute(end).await.unwrap();
                assert_eq!(rows_of(contender.as_mut().await.unwrap()).len(), expected);
            })
            .await
            .expect("reservation wait and unrelated writes must both progress");
            drop(contender);
            assert_eq!(
                second.execute(Statement::Commit).await.unwrap(),
                command("COMMIT")
            );
        }
    }

    #[tokio::test]
    async fn conflict_statement_rebases_pending_writes_on_every_insert() {
        let directory = tempfile::tempdir().unwrap();
        let root = RootRange::new(directory.path());
        let shared = open_shared(&root).await;
        let mut first = open_session(&shared).await;
        let mut second = open_session(&shared).await;
        for sql in [
            "CREATE TABLE pairs (a INT, b INT, PRIMARY KEY (a,b))",
            "BEGIN",
            "INSERT INTO pairs VALUES (1, 2) ON CONFLICT DO NOTHING",
        ] {
            first.execute(statement(sql)).await.unwrap();
        }
        second
            .execute(statement("INSERT INTO pairs VALUES (3, 4)"))
            .await
            .unwrap();
        assert_eq!(
            first
                .execute(statement(
                    "INSERT INTO pairs VALUES (1, 2), (3, 4), (5, 6) ON CONFLICT DO NOTHING"
                ))
                .await
                .unwrap(),
            command("INSERT 0 1"),
        );
        first.execute(Statement::Commit).await.unwrap();
        assert_eq!(
            rows_of(
                second
                    .execute(statement("SELECT * FROM pairs"))
                    .await
                    .unwrap()
            )
            .len(),
            3
        );
    }

    #[tokio::test]
    async fn conflict_insert_waits_for_a_reserved_unique_value_to_be_deleted() {
        for arbiter in ["token", "id"] {
            assert_insert_waits_for_unique_delete(arbiter).await;
        }
    }

    async fn assert_insert_waits_for_unique_delete(arbiter: &str) {
        let directory = tempfile::tempdir().unwrap();
        let shared = open_shared(&RootRange::new(directory.path())).await;
        let mut deleting = open_session(&shared).await;
        let mut inserting = open_session(&shared).await;
        for sql in [
            "CREATE TABLE entries (id INT PRIMARY KEY, token INT)",
            "ALTER TABLE entries ADD CONSTRAINT unique_token UNIQUE (token)",
            "INSERT INTO entries VALUES (1, 5)",
            "BEGIN",
            "DELETE FROM entries WHERE id = 1",
        ] {
            deleting.execute(statement(sql)).await.unwrap();
        }
        let mut insert = Box::pin(inserting.execute(statement(&format!(
            "INSERT INTO entries VALUES (2, 5) ON CONFLICT ({arbiter}) DO NOTHING RETURNING *",
        ))));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut insert => panic!("INSERT returned before DELETE committed: {result:?}"),
                    _ = tokio::task::yield_now() => {}
                }
                if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                    break;
                }
            }
            deleting.execute(Statement::Commit).await.unwrap();
            assert_eq!(
                rows_of(insert.await.unwrap()),
                [vec![Value::Int64(2), Value::Int64(5)]]
            );
        })
        .await
        .expect("INSERT must resume after the deleting transaction commits");
    }

    #[tokio::test]
    async fn cascade_waits_for_a_conflicting_child_unique_value_to_be_deleted() {
        let directory = tempfile::tempdir().unwrap();
        let shared = open_shared(&RootRange::new(directory.path())).await;
        let mut deleting = open_session(&shared).await;
        let mut updating = open_session(&shared).await;
        for sql in [
            "CREATE TABLE parent (a INT, b INT, PRIMARY KEY (a,b))",
            "CREATE TABLE child (id INT PRIMARY KEY, a INT, b INT)",
            "ALTER TABLE child ADD CONSTRAINT child_a UNIQUE (a)",
            "ALTER TABLE child ADD CONSTRAINT child_parent FOREIGN KEY (a,b) REFERENCES parent (a,b) ON UPDATE CASCADE",
            "INSERT INTO parent VALUES (1, 2), (3, 5)",
            "INSERT INTO child VALUES (1, 1, 2), (2, 3, 5)",
            "BEGIN",
            "DELETE FROM child WHERE id = 2",
        ] {
            deleting.execute(statement(sql)).await.unwrap();
        }
        updating.execute(Statement::Begin).await.unwrap();
        let mut update = Box::pin(updating.execute(statement(
            "UPDATE parent SET a = 3, b = 4 WHERE a = 1 AND b = 2",
        )));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut update => panic!("UPDATE returned before DELETE committed: {result:?}"),
                    _ = tokio::task::yield_now() => {}
                }
                if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                    break;
                }
            }
            deleting.execute(Statement::Commit).await.unwrap();
            update.await.unwrap();
        })
        .await
        .expect("UPDATE must resume after the deleting transaction commits");
        updating.execute(Statement::Commit).await.unwrap();
        let mut reopened = open_session(&shared).await;
        assert_eq!(
            rows_of(
                reopened
                    .execute(statement("SELECT * FROM child"))
                    .await
                    .unwrap()
            ),
            [vec![Value::Int64(1), Value::Int64(3), Value::Int64(4)]]
        );
    }

    #[tokio::test]
    async fn deadlock_discards_pending_writes_and_keeps_session_aborted_until_rollback() {
        let directory = tempfile::tempdir().unwrap();
        let shared = open_shared(&RootRange::new(directory.path())).await;
        let mut first = open_session(&shared).await;
        let mut second = open_session(&shared).await;
        for sql in [
            "CREATE TABLE entries (id INT PRIMARY KEY)",
            "BEGIN",
            "INSERT INTO entries VALUES (1)",
        ] {
            first.execute(statement(sql)).await.unwrap();
        }
        for sql in ["BEGIN", "INSERT INTO entries VALUES (2)"] {
            second.execute(statement(sql)).await.unwrap();
        }

        let mut blocked = Box::pin(first.execute(statement("INSERT INTO entries VALUES (2)")));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut blocked => panic!("INSERT completed before deadlock: {result:?}"),
                    _ = tokio::task::yield_now() => {}
                }
                if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                    break;
                }
            }
            assert!(matches!(
                second.execute(statement("INSERT INTO entries VALUES (1)")).await,
                Err(OpenDbError::Sql(message)) if message.starts_with("40P01:")
            ));
            blocked.await.unwrap();
        })
        .await
        .unwrap();

        for sql in [
            "SELECT * FROM entries",
            "INSERT INTO entries VALUES (3)",
            "COMMIT",
            "BEGIN",
        ] {
            assert!(
                matches!(second.execute(statement(sql)).await,
                Err(OpenDbError::Sql(message)) if message.starts_with("25P02:")),
                "{sql}"
            );
        }
        first.execute(Statement::Commit).await.unwrap();
        second.execute(Statement::Rollback).await.unwrap();
        assert_eq!(
            rows_of(
                second
                    .execute(statement("SELECT * FROM entries ORDER BY id"))
                    .await
                    .unwrap()
            ),
            [vec![Value::Int64(1)], vec![Value::Int64(2)]]
        );
        second
            .execute(statement("INSERT INTO entries VALUES (3)"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn composite_foreign_keys_follow_table_renames_through_wal_replay() {
        let directory = tempfile::tempdir().unwrap();
        let mut database = Session::open_with_root_range(RootRange::new(directory.path()))
            .await
            .unwrap();
        for sql in [
            "CREATE TABLE parent (a INT, b INT, PRIMARY KEY (a,b))",
            "CREATE TABLE child (a INT, b INT, PRIMARY KEY (a,b))",
            "CREATE TABLE grandchild (a INT, b INT, PRIMARY KEY (a,b))",
            "ALTER TABLE child ADD CONSTRAINT parent_fk FOREIGN KEY (a,b) REFERENCES parent (a,b) ON UPDATE CASCADE",
            "ALTER TABLE grandchild ADD CONSTRAINT child_fk FOREIGN KEY (a,b) REFERENCES child (a,b) ON UPDATE CASCADE",
            "INSERT INTO parent VALUES (1, 2)",
            "INSERT INTO child VALUES (1, 2)",
            "INSERT INTO grandchild VALUES (1, 2)",
            "ALTER TABLE parent RENAME TO renamed_parent",
            "ALTER TABLE child RENAME TO renamed_child",
            "UPDATE renamed_parent SET a = 3, b = 4 WHERE a = 1 AND b = 2",
        ] {
            database
                .execute(statement(sql))
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let select = "SELECT * FROM grandchild";
        assert_eq!(
            rows_of(database.execute(statement(select)).await.unwrap()),
            [vec![Value::Int64(3), Value::Int64(4)]]
        );

        drop(database);
        let mut reopened = Session::open_with_root_range(RootRange::new(directory.path()))
            .await
            .unwrap();
        assert_eq!(
            rows_of(reopened.execute(statement(select)).await.unwrap()),
            [vec![Value::Int64(3), Value::Int64(4)]]
        );
        reopened
            .execute(statement(
                "UPDATE renamed_parent SET a = 5, b = 6 WHERE a = 3 AND b = 4",
            ))
            .await
            .unwrap();
        assert_eq!(
            rows_of(reopened.execute(statement(select)).await.unwrap()),
            [vec![Value::Int64(5), Value::Int64(6)]]
        );
    }

    #[tokio::test]
    async fn legacy_table_rename_replays_with_the_original_foreign_key_reference() {
        let directory = tempfile::tempdir().unwrap();
        let mut database = Session::open_with_root_range(RootRange::new(directory.path()))
            .await
            .unwrap();
        for stmt in [
            statement("CREATE TABLE parent (id INT PRIMARY KEY)"),
            statement("CREATE TABLE child (id INT PRIMARY KEY)"),
            statement(
                "ALTER TABLE child ADD CONSTRAINT parent_fk FOREIGN KEY (id) REFERENCES parent (id)",
            ),
            Statement::AlterTable {
                table: "parent".to_owned(),
                op: AlterTableOp::RenameTable {
                    to: "renamed_parent".to_owned(),
                    preserve_primary_key_name: true,
                    update_foreign_key_references: false,
                },
            },
            // An older writer could reuse the original name and insert children against it.
            statement("CREATE TABLE parent (id INT PRIMARY KEY)"),
            statement("INSERT INTO parent VALUES (1)"),
            statement("INSERT INTO child VALUES (1)"),
        ] {
            database.execute(stmt).await.unwrap();
        }

        drop(database);
        let mut reopened = Session::open_with_root_range(RootRange::new(directory.path()))
            .await
            .unwrap();
        assert_eq!(
            rows_of(
                reopened
                    .execute(statement("SELECT * FROM child"))
                    .await
                    .unwrap()
            ),
            [vec![Value::Int64(1)]]
        );
    }

    #[tokio::test]
    async fn jsonb_primary_keys_survive_reopening_the_wal() {
        let directory = tempfile::tempdir().unwrap();
        let mut database = Session::open_with_root_range(RootRange::new(directory.path()))
            .await
            .unwrap();
        for sql in [
            "CREATE TABLE docs (id INT, data JSONB, PRIMARY KEY (id,data))",
            r#"INSERT INTO docs VALUES (1, '{"n":[9007199254740992.0]}')"#,
            r#"INSERT INTO docs VALUES (1, '{"n":[9007199254740993.0]}')"#,
            r#"INSERT INTO docs VALUES (1, '{"$serde_json::private::Number":"1.0"}')"#,
            "INSERT INTO docs VALUES (1, '1e131071')",
            "INSERT INTO docs VALUES (1, '1e-16383')",
        ] {
            database
                .execute(statement(sql))
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        drop(database);
        let mut database = Session::open_with_root_range(RootRange::new(directory.path()))
            .await
            .unwrap();
        for sql in [
            r#"INSERT INTO docs VALUES (1, '{"n":[90071992547409930e-1]}')"#,
            r#"INSERT INTO docs VALUES (1, '{"$serde_json::private::Number":"1.0"}')"#,
            "INSERT INTO docs VALUES (1, '10e131070')",
            "INSERT INTO docs VALUES (1, '0.1e-16382')",
        ] {
            assert!(
                matches!(
                    database.execute(statement(sql)).await,
                    Err(OpenDbError::DuplicateKey { .. })
                ),
                "{sql}"
            );
        }
        for sql in [
            "INSERT INTO docs VALUES (1, '1e131072')",
            "INSERT INTO docs VALUES (1, '[1e-16384]'::jsonb)",
            "INSERT INTO docs VALUES (1, 1e131072::jsonb)",
            "UPDATE docs SET data = '1e-16384' WHERE id = 1",
        ] {
            assert!(
                matches!(database.execute(statement(sql)).await,
                Err(OpenDbError::Sql(message)) if message.starts_with("22003:")),
                "{sql}"
            );
        }
        assert_eq!(
            rows_of(
                database
                    .execute(statement("SELECT * FROM docs"))
                    .await
                    .unwrap()
            )
            .len(),
            5
        );
    }

    #[tokio::test]
    async fn concurrent_sessions_keep_independent_transaction_state() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut first = open_session(&shared).await;
        let mut second = open_session(&shared).await;

        first
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        assert_eq!(
            first
                .execute(statement("BEGIN"))
                .await
                .expect("first begin"),
            command("BEGIN")
        );
        // The second session must be able to open its own transaction while the
        // first one is still open. Today this fails with "a transaction is
        // already open" because the buffer is shared at the Database level.
        assert_eq!(
            second
                .execute(statement("BEGIN"))
                .await
                .expect("second begin while first transaction is open"),
            command("BEGIN")
        );

        first
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("first insert");
        second
            .execute(statement("INSERT INTO accounts VALUES (2, 'Grace')"))
            .await
            .expect("second insert");

        // Uncommitted rows stay invisible to the other session.
        assert_eq!(
            rows_of(
                second
                    .execute(statement("SELECT * FROM accounts WHERE id = 1"))
                    .await
                    .expect("second read of first's uncommitted row")
            ),
            Vec::<Vec<Value>>::new()
        );

        assert_eq!(
            second
                .execute(statement("ROLLBACK"))
                .await
                .expect("rollback"),
            command("ROLLBACK")
        );
        assert_eq!(
            first.execute(statement("COMMIT")).await.expect("commit"),
            command("COMMIT")
        );

        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts WHERE id = 1"))
                    .await
                    .expect("read committed row")
            ),
            vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]]
        );
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts WHERE id = 2"))
                    .await
                    .expect("read rolled back row")
            ),
            Vec::<Vec<Value>>::new(),
            "ROLLBACK in the second session must not persist its row"
        );
    }

    #[tokio::test]
    async fn overlapping_transactions_commit_and_rollback_independently() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut first = open_session(&shared).await;
        let mut second = open_session(&shared).await;
        first
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        first
            .execute(statement("BEGIN"))
            .await
            .expect("first begin");
        second
            .execute(statement("BEGIN"))
            .await
            .expect("second begin");
        first
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("first insert");
        second
            .execute(statement("INSERT INTO accounts VALUES (2, 'Grace')"))
            .await
            .expect("second insert");

        first
            .execute(statement("COMMIT"))
            .await
            .expect("first commit");
        second
            .execute(statement("ROLLBACK"))
            .await
            .expect("second rollback");

        // Each session is back to autocommit once its transaction ended.
        second
            .execute(statement("INSERT INTO accounts VALUES (3, 'Linus')"))
            .await
            .expect("autocommit insert after rollback");

        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read all rows")
            ),
            vec![
                vec![Value::Int64(1), Value::Text("Ada".to_owned())],
                vec![Value::Int64(3), Value::Text("Linus".to_owned())],
            ]
        );
    }

    #[tokio::test]
    async fn dropping_a_session_mid_transaction_discards_its_buffer() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut setup = open_session(&shared).await;
        setup
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        let mut abandoned = open_session(&shared).await;
        abandoned.execute(statement("BEGIN")).await.expect("begin");
        abandoned
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("insert");
        drop(abandoned);

        // A fresh session sees no row and can open a transaction of its own.
        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read after abandoned transaction")
            ),
            Vec::<Vec<Value>>::new()
        );
        observer.execute(statement("BEGIN")).await.expect("begin");
        observer
            .execute(statement("INSERT INTO accounts VALUES (2, 'Grace')"))
            .await
            .expect("insert");
        observer.execute(statement("COMMIT")).await.expect("commit");

        let mut reopened = open_session(&shared).await;
        assert_eq!(
            rows_of(
                reopened
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read committed rows")
            ),
            vec![vec![Value::Int64(2), Value::Text("Grace".to_owned())]]
        );
    }

    #[tokio::test]
    async fn error_inside_a_transaction_keeps_the_session_usable() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut session = open_session(&shared).await;
        session
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");
        session.execute(statement("BEGIN")).await.expect("begin");
        session
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("insert");

        let duplicated = session
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada again')"))
            .await;
        assert!(
            matches!(duplicated, Err(OpenDbError::DuplicateKey { .. })),
            "conflicting primary key must be rejected, got {duplicated:?}"
        );

        // The rejected statement did not cost the open transaction.
        session
            .execute(statement("INSERT INTO accounts VALUES (2, 'Grace')"))
            .await
            .expect("insert after rejected statement");
        assert_eq!(
            session.execute(statement("COMMIT")).await.expect("commit"),
            command("COMMIT")
        );

        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read committed rows")
            ),
            vec![
                vec![Value::Int64(1), Value::Text("Ada".to_owned())],
                vec![Value::Int64(2), Value::Text("Grace".to_owned())],
            ]
        );
    }

    #[tokio::test]
    async fn uncommitted_rows_are_invisible_to_other_sessions() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut writer = open_session(&shared).await;
        let mut reader = open_session(&shared).await;
        writer
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        writer.execute(statement("BEGIN")).await.expect("begin");
        writer
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("insert");

        // The writer sees its own uncommitted row (current isolation semantics).
        assert_eq!(
            rows_of(
                writer
                    .execute(statement("SELECT * FROM accounts WHERE id = 1"))
                    .await
                    .expect("writer read")
            ),
            vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]]
        );
        // The reader does not, and neither does it inherit the writer's buffer.
        assert_eq!(
            rows_of(
                reader
                    .execute(statement("SELECT * FROM accounts WHERE id = 1"))
                    .await
                    .expect("reader read")
            ),
            Vec::<Vec<Value>>::new()
        );
        assert_eq!(
            reader
                .execute(statement("COMMIT"))
                .await
                .expect("noop commit"),
            command("COMMIT"),
            "COMMIT outside a transaction stays a successful no-op"
        );

        writer
            .execute(statement("ROLLBACK"))
            .await
            .expect("rollback");
    }

    /// P0-2 — ROLLBACK must not leave the session behind its own replay
    /// watermark. A table committed by a sibling session between BEGIN and the
    /// first transactional statement must stay readable on this session right
    /// after the transaction ends.
    #[tokio::test]
    async fn rollback_keeps_rows_committed_while_the_transaction_was_open() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut opener = open_session(&shared).await;
        let mut sibling = open_session(&shared).await;

        opener.execute(statement("BEGIN")).await.expect("begin");
        sibling
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table while sibling transaction is open");
        sibling
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("insert while sibling transaction is open");

        // First statement of the transaction resyncs the projection with the
        // WAL, so the table is visible inside the transaction.
        assert_eq!(
            rows_of(
                opener
                    .execute(statement("SELECT * FROM accounts WHERE id = 1"))
                    .await
                    .expect("read inside transaction")
            ),
            vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]]
        );

        assert_eq!(
            opener
                .execute(statement("ROLLBACK"))
                .await
                .expect("rollback"),
            command("ROLLBACK")
        );

        // After ROLLBACK the session must still see everything the WAL holds.
        assert_eq!(
            rows_of(
                opener
                    .execute(statement("SELECT * FROM accounts WHERE id = 1"))
                    .await
                    .expect("read right after rollback")
            ),
            vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]],
            "ROLLBACK must not hide rows committed while the transaction was open"
        );
    }

    /// P0-3 — an autocommit write returns the WAL length at the end of the
    /// commit worker's round, which includes records a sibling session
    /// coalesced into the same round. The session must not treat that length
    /// as replayed: the sibling's row has to stay visible.
    #[tokio::test]
    async fn autocommit_writes_do_not_hide_rows_committed_by_sibling_sessions() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut first = open_session(&shared).await;
        let mut second = open_session(&shared).await;
        first
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        // Interleave autocommit writes so both land in the same commit-worker
        // round: whichever session wrote second must still see the first row.
        let (first_insert, second_insert) = tokio::join!(
            first.execute(statement("INSERT INTO accounts VALUES (1, 'Ada')")),
            second.execute(statement("INSERT INTO accounts VALUES (2, 'Grace')")),
        );
        first_insert.expect("first concurrent autocommit insert");
        second_insert.expect("second concurrent autocommit insert");

        for (session, label) in [(&mut second, "second"), (&mut first, "first")] {
            assert_eq!(
                rows_of(
                    session
                        .execute(statement("SELECT * FROM accounts ORDER BY id"))
                        .await
                        .expect("read after concurrent autocommit")
                ),
                vec![
                    vec![Value::Int64(1), Value::Text("Ada".to_owned())],
                    vec![Value::Int64(2), Value::Text("Grace".to_owned())],
                ],
                "{label} session must see both autocommit rows"
            );
        }
    }

    /// P0-1 — two overlapping transactions on distinct keys must both COMMIT.
    /// Before a single serialisation point, both sessions derived the same
    /// next tx id and the loser aborted a valid transaction.
    #[tokio::test]
    async fn overlapping_transactions_both_commit_on_distinct_keys() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut first = open_session(&shared).await;
        let mut second = open_session(&shared).await;
        first
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        first
            .execute(statement("BEGIN"))
            .await
            .expect("first begin");
        second
            .execute(statement("BEGIN"))
            .await
            .expect("second begin");
        first
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("first insert");
        second
            .execute(statement("INSERT INTO accounts VALUES (2, 'Grace')"))
            .await
            .expect("second insert");

        assert_eq!(
            first
                .execute(statement("COMMIT"))
                .await
                .expect("first commit"),
            command("COMMIT")
        );
        assert_eq!(
            second
                .execute(statement("COMMIT"))
                .await
                .expect("second commit"),
            command("COMMIT")
        );

        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts ORDER BY id"))
                    .await
                    .expect("read both committed transactions")
            ),
            vec![
                vec![Value::Int64(1), Value::Text("Ada".to_owned())],
                vec![Value::Int64(2), Value::Text("Grace".to_owned())],
            ]
        );
    }

    /// P0-2 — the failed-COMMIT branch of the same invariant as ROLLBACK.
    /// A COMMIT rejected before durability restores the opener and reports an
    /// error. The restore puts engine, catalog and watermark back together, so
    /// the session stays on a WAL offset it really replayed and the next read
    /// picks up everything committed since — including a row a sibling landed
    /// after the opener was captured.
    #[tokio::test]
    async fn failed_commit_keeps_rows_committed_after_the_opener_visible() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut first = open_session(&shared).await;
        // Use an independent writer to exercise the durable validation fallback.
        let mut second = open_session(&open_shared(&root_range).await).await;
        first
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        first
            .execute(statement("BEGIN"))
            .await
            .expect("first begin");
        second
            .execute(statement("BEGIN"))
            .await
            .expect("second begin");
        // The opener is captured by the first transactional statement.
        first
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("first insert");
        second
            .execute(statement("INSERT INTO accounts VALUES (1, 'Grace')"))
            .await
            .expect("second insert of the same key");
        // The sibling commits after the opener was captured and before the
        // conflicting COMMIT below fails.
        assert_eq!(
            second
                .execute(statement("COMMIT"))
                .await
                .expect("second commit"),
            command("COMMIT")
        );

        let conflicted = first.execute(statement("COMMIT")).await;
        assert!(
            conflicted.is_err(),
            "committing a duplicate primary key must fail, got {conflicted:?}"
        );

        assert_eq!(
            rows_of(
                first
                    .execute(statement("SELECT * FROM accounts ORDER BY id"))
                    .await
                    .expect("read after the failed commit")
            ),
            vec![vec![Value::Int64(1), Value::Text("Grace".to_owned())]],
            "a failed COMMIT must leave the session on the durable stream"
        );
    }

    /// P0-1 — a batch prepared against a stale view and then renumbered must
    /// still be validated against the tail it is appended to. The renumber only
    /// rewrites `tx_id`/`ts`; the mutations are replayed against the canonical
    /// projection inside the root range, so a batch whose rows conflict with a
    /// sibling's commit is rejected *before* the WAL and the stream stays
    /// replayable.
    #[tokio::test]
    async fn renumbered_batch_is_validated_against_the_canonical_tail() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut stale = open_session(&shared).await;
        let mut sibling = open_session(&shared).await;
        stale
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        // The stale session prepares against its own view of the tail...
        sibling
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("sibling insert");
        // ...while the sibling commits key 1 behind its back, so the batch this
        // session is about to append carries a row the durable stream already
        // holds under the same primary key.
        let conflicted = stale
            .execute(statement(
                "DO $$ BEGIN INSERT INTO accounts VALUES (1, 'Grace'); INSERT INTO accounts VALUES (2, 'Linus'); END; $$",
            ))
            .await;
        assert!(
            conflicted.is_err(),
            "a renumbered batch must be validated against the canonical tail, got {conflicted:?}"
        );

        // Nothing of the rejected batch reached the WAL, and the loser did not
        // corrupt the stream: a fresh projection still opens and reads.
        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts ORDER BY id"))
                    .await
                    .expect("read after the rejected batch")
            ),
            vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]],
            "a batch rejected on the append must leave the durable stream intact"
        );
        // And the losing session stays usable.
        stale
            .execute(statement("INSERT INTO accounts VALUES (2, 'Linus')"))
            .await
            .expect("insert after the rejected batch");
    }

    /// P0-1 — a COMMIT that conflicts with a row a sibling committed in the
    /// meantime must fail cleanly, leave the WAL replayable, and leave the
    /// losing session usable.
    #[tokio::test]
    async fn conflicting_commit_fails_cleanly_and_leaves_the_wal_replayable() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut first = open_session(&shared).await;
        // Use an independent writer to exercise the durable validation fallback.
        let mut second = open_session(&open_shared(&root_range).await).await;
        first
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        first
            .execute(statement("BEGIN"))
            .await
            .expect("first begin");
        second
            .execute(statement("BEGIN"))
            .await
            .expect("second begin");
        first
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("first insert");
        second
            .execute(statement("INSERT INTO accounts VALUES (1, 'Grace')"))
            .await
            .expect("second insert of the same key");
        assert_eq!(
            first
                .execute(statement("COMMIT"))
                .await
                .expect("first commit"),
            command("COMMIT")
        );

        let conflicted = second.execute(statement("COMMIT")).await;
        assert!(
            conflicted.is_err(),
            "committing a duplicate primary key must fail, got {conflicted:?}"
        );

        // The losing session is back in autocommit and its row never landed.
        assert_eq!(
            rows_of(
                second
                    .execute(statement("SELECT * FROM accounts ORDER BY id"))
                    .await
                    .expect("read after conflicting commit")
            ),
            vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]]
        );

        // The WAL replay invariant held: a fresh projection still opens.
        let mut reopened = open_session(&shared).await;
        assert_eq!(
            rows_of(
                reopened
                    .execute(statement("SELECT * FROM accounts ORDER BY id"))
                    .await
                    .expect("read on a fresh session after the conflict")
            ),
            vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]]
        );
    }

    /// P1-3 — `c = 8` sessions synchronized on a barrier, mixing autocommit
    /// inserts and BEGIN/INSERT/COMMIT transactions. Every write must land
    /// exactly once and the WAL must stay replayable.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn eight_concurrent_sessions_commit_without_tx_id_collisions() {
        const SESSIONS: i64 = 8;
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        open_session(&shared)
            .await
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        let barrier = Arc::new(tokio::sync::Barrier::new(SESSIONS as usize));
        let mut handles = Vec::new();
        for id in 0..SESSIONS {
            let shared = shared.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let mut session = open_session(&shared).await;
                barrier.wait().await;
                if id % 2 == 0 {
                    session
                        .execute(statement(&format!(
                            "INSERT INTO accounts VALUES ({id}, 'auto{id}')"
                        )))
                        .await
                } else {
                    session.execute(statement("BEGIN")).await?;
                    session
                        .execute(statement(&format!(
                            "INSERT INTO accounts VALUES ({id}, 'txn{id}')"
                        )))
                        .await?;
                    session.execute(statement("COMMIT")).await
                }
            }));
        }
        for handle in handles {
            handle
                .await
                .expect("join concurrent session")
                .expect("concurrent write must commit");
        }

        let mut observer = open_session(&shared).await;
        let rows = rows_of(
            observer
                .execute(statement("SELECT * FROM accounts ORDER BY id"))
                .await
                .expect("read all concurrently committed rows"),
        );
        assert_eq!(
            rows.iter().map(|row| row[0].clone()).collect::<Vec<_>>(),
            (0..SESSIONS).map(Value::Int64).collect::<Vec<_>>(),
            "every concurrent session must commit exactly one row"
        );
    }

    /// P1-2 — the autocommit `DO` block is atomic too. A statement failing
    /// halfway through must not leave the rows its predecessors applied in the
    /// engine: nothing of the block reached the WAL, so a later read cannot be
    /// relied on to restore the projection (the WAL length is unchanged and the
    /// refresh is skipped).
    #[tokio::test]
    async fn mid_block_do_error_does_not_leak_rows_in_autocommit() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut session = open_session(&shared).await;
        session
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        let failing = session
            .execute(statement(
                "DO $$ BEGIN INSERT INTO accounts VALUES (1, 'Ada'); INSERT INTO accounts VALUES (1, 'Dup'); END; $$",
            ))
            .await;
        assert!(
            failing.is_err(),
            "the DO block must fail on the duplicate key, got {failing:?}"
        );

        // Nothing was committed, so neither this session nor a fresh one may
        // see the row the block applied before it failed.
        assert_eq!(
            rows_of(
                session
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read after the failed DO block")
            ),
            Vec::<Vec<Value>>::new(),
            "a failed autocommit DO block must not leave rows behind"
        );
        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("fresh session read after the failed DO block")
            ),
            Vec::<Vec<Value>>::new()
        );
    }

    /// P1-2 — an error in the middle of a DO block inside a transaction must
    /// not leave the statements already applied in the engine projection.
    #[tokio::test]
    async fn mid_block_do_error_does_not_leak_applied_rows_into_the_transaction() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut session = open_session(&shared).await;
        session
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");
        session.execute(statement("BEGIN")).await.expect("begin");

        let failing = session
            .execute(statement(
                "DO $$ BEGIN INSERT INTO accounts VALUES (1, 'Ada'); INSERT INTO accounts VALUES (1, 'Dup'); END; $$",
            ))
            .await;
        assert!(
            failing.is_err(),
            "the DO block must fail on the duplicate key, got {failing:?}"
        );

        assert_eq!(
            rows_of(
                session
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read inside transaction after DO error")
            ),
            Vec::<Vec<Value>>::new(),
            "rows applied before the failing statement must not survive in the transaction"
        );

        session
            .execute(statement("ROLLBACK"))
            .await
            .expect("rollback");
        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read after rollback"),
            ),
            Vec::<Vec<Value>>::new()
        );
    }

    /// P1-2 — transaction control nested inside a DO block is rejected instead
    /// of silently bypassing the session's transaction buffer.
    #[tokio::test]
    async fn nested_transaction_control_is_rejected() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut session = open_session(&shared).await;
        session
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        let nested = session
            .execute(statement("DO $$ BEGIN BEGIN; END; $$"))
            .await;
        assert!(
            matches!(nested, Err(OpenDbError::Sql(_))),
            "BEGIN inside a DO block must be rejected, got {nested:?}"
        );

        // The session is still usable and still in autocommit.
        session
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("insert after rejected nested transaction");
    }

    /// P1-2 — a bare `Database::execute` (no `Session` in front of it) must not
    /// let transaction control reach the engine as a no-op tag, and a nested
    /// `DO` must reject it at any depth. Both used to bypass the session buffer
    /// that owns BEGIN/COMMIT/ROLLBACK.
    #[tokio::test]
    async fn transaction_control_never_reaches_the_engine_directly() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut database = super::Database::attach(shared.clone())
            .await
            .expect("attach database");
        database
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        for sql in ["BEGIN", "COMMIT", "ROLLBACK", "DO $$ BEGIN COMMIT; END; $$"] {
            let rejected = database.execute(statement(sql)).await;
            assert!(
                matches!(rejected, Err(OpenDbError::Sql(_))),
                "{sql} must be rejected outside a session, got {rejected:?}"
            );
        }

        // The projection is untouched and still writable.
        database
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("insert after rejected transaction control");
        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read committed row")
            ),
            vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]]
        );
    }

    /// P0-2 — ROLLBACK must put the session back on the durable stream, not on
    /// the copy it captured when the transaction's first statement ran. Rows a
    /// sibling commits *after* that point must be visible right after the
    /// rollback, with no further write needed to trigger a replay.
    #[tokio::test]
    async fn rollback_keeps_rows_committed_after_the_first_transactional_statement() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut opener = open_session(&shared).await;
        let mut sibling = open_session(&shared).await;
        opener
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        opener.execute(statement("BEGIN")).await.expect("begin");
        opener
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("insert");
        // The sibling commits after the transaction captured its rollback point.
        sibling
            .execute(statement("INSERT INTO accounts VALUES (2, 'Grace')"))
            .await
            .expect("sibling insert");

        assert_eq!(
            opener
                .execute(statement("ROLLBACK"))
                .await
                .expect("rollback"),
            command("ROLLBACK")
        );

        assert_eq!(
            rows_of(
                opener
                    .execute(statement("SELECT * FROM accounts ORDER BY id"))
                    .await
                    .expect("read right after rollback")
            ),
            vec![vec![Value::Int64(2), Value::Text("Grace".to_owned())]],
            "ROLLBACK must leave the session on the durable stream, sibling commits included"
        );
    }

    /// P0-2 — `BEGIN; SELECT ...; ROLLBACK;` is a read-only transaction, but it
    /// still captures a rollback point. The session must not fall behind it.
    #[tokio::test]
    async fn read_only_transaction_rollback_keeps_the_session_up_to_date() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut reader = open_session(&shared).await;
        let mut sibling = open_session(&shared).await;
        reader
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");

        reader.execute(statement("BEGIN")).await.expect("begin");
        assert_eq!(
            rows_of(
                reader
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read inside transaction")
            ),
            Vec::<Vec<Value>>::new()
        );
        sibling
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("sibling insert");
        reader
            .execute(statement("ROLLBACK"))
            .await
            .expect("rollback");

        assert_eq!(
            rows_of(
                reader
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read after a read-only rollback")
            ),
            vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]],
            "a read-only transaction must not hide a sibling commit made while it was open"
        );
    }

    /// P1-1 — once a COMMIT has reached the WAL it is durable, so the client
    /// must be told it succeeded even if the session cannot rebuild its view
    /// from the stream afterwards. The failing rebuild must only cost the
    /// session its projection: the watermark is invalidated, the next statement
    /// replays, and no ROLLBACK of the committed transaction ever happens.
    #[tokio::test]
    async fn commit_reports_success_when_the_post_durability_rebuild_fails() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut writer = open_session(&shared).await;
        writer
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");
        writer.execute(statement("BEGIN")).await.expect("begin");
        writer
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("insert");

        // The record becomes durable, then the session's rebuild of it fails.
        writer.take_replay_count_for_test();
        shared.fail_next_projection();
        assert_eq!(
            writer.execute(statement("COMMIT")).await.expect("commit"),
            command("COMMIT"),
            "a COMMIT that reached the WAL must never be reported as failed"
        );
        assert!(
            writer.take_replay_count_for_test() >= 1,
            "COMMIT must attempt a post-durability rebuild (the armed fault must have fired)"
        );

        // The row is durable: a session that never saw the fault reads it.
        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read committed row from a fresh session")
            ),
            vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]]
        );
        // The writer recovers on its next statement instead of staying broken.
        assert_eq!(
            writer
                .execute(statement("SELECT * FROM accounts"))
                .await
                .expect("the writer must recover from a failed post-commit rebuild")
                .clone(),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]],
            }
        );
    }

    /// P1-3 — ROLLBACK after a statement error inside a transaction, as
    /// specified in the branch plan.
    #[tokio::test]
    async fn rollback_after_a_statement_error_discards_the_buffered_rows() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut session = open_session(&shared).await;
        session
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create table");
        session.execute(statement("BEGIN")).await.expect("begin");
        session
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
            .await
            .expect("insert");
        let duplicated = session
            .execute(statement("INSERT INTO accounts VALUES (1, 'Ada again')"))
            .await;
        assert!(
            duplicated.is_err(),
            "conflicting primary key must be rejected, got {duplicated:?}"
        );

        assert_eq!(
            session
                .execute(statement("ROLLBACK"))
                .await
                .expect("rollback after error"),
            command("ROLLBACK")
        );

        let mut observer = open_session(&shared).await;
        assert_eq!(
            rows_of(
                observer
                    .execute(statement("SELECT * FROM accounts"))
                    .await
                    .expect("read after rollback")
            ),
            Vec::<Vec<Value>>::new()
        );
    }

    /// COPY inside an explicit transaction: `BEGIN`, bind, copy, and leave the
    /// transaction open for the caller to COMMIT.
    async fn copy_in(
        session: &mut Session,
        sql: &str,
        data: &str,
    ) -> opendb_common::OpenDbResult<QueryResult> {
        let (bound, _) = session
            .begin_copy(statement(sql), crate::pgwire::CopyLimits::default())
            .await?;
        session.execute(bound.with_copy_data(data.to_owned())).await
    }

    /// Merge review P1 (fix linear r1): an explicit transaction runs on one
    /// clock, so a `DEFAULT now()` filled by INSERT and one filled by COPY
    /// carry the same timestamp (design §3.6). The follower's BEGIN receives
    /// its clock from the wire, pinned here to the value the wire would send.
    #[tokio::test]
    async fn explicit_transaction_copy_shares_the_insert_default_now_clock() {
        const CLOCK: i64 = 1_700_000_000_000_000;
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut session = open_session(&shared).await;
        session
            .execute(statement(
                "CREATE TABLE clocked (id INT PRIMARY KEY, ts TIMESTAMP DEFAULT now())",
            ))
            .await
            .expect("create table");
        session
            .execute_at(Statement::Begin, Some(CLOCK))
            .await
            .expect("begin at the captured clock");
        session
            .execute(statement("INSERT INTO clocked (id) VALUES (1)"))
            .await
            .expect("insert");
        copy_in(&mut session, "COPY clocked (id) FROM STDIN", "2\n")
            .await
            .expect("copy");
        session.execute(statement("COMMIT")).await.expect("commit");
        assert_eq!(
            rows_of(
                session
                    .execute(statement("SELECT id, ts FROM clocked ORDER BY id"))
                    .await
                    .expect("read")
            ),
            vec![
                vec![Value::Int64(1), Value::Timestamp(CLOCK)],
                vec![Value::Int64(2), Value::Timestamp(CLOCK)],
            ]
        );
    }

    /// Merge review P1 (fix linear r1): a unit replayed on a leader checkpoint
    /// at its captured clock reproduces the COPY `DEFAULT now()` instead of
    /// reading the leader's wall clock (design §3.6, §4 replay isolation).
    #[tokio::test]
    async fn leader_unit_replays_copy_defaults_at_the_captured_clock() {
        use super::{ForwardOutcome, Instant, LeaderUnit, UnitStatement};
        const CLOCK: i64 = 1_700_000_000_000_000;
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut reader = open_session(&shared).await;
        reader
            .execute(statement(
                "CREATE TABLE clocked (id INT PRIMARY KEY, ts TIMESTAMP DEFAULT now())",
            ))
            .await
            .expect("create table");
        let copy = statement("COPY clocked (id) FROM STDIN").with_copy_data("7\n".to_owned());
        let unit = LeaderUnit::autocommit(UnitStatement::Parsed(Box::new(copy)), CLOCK, false);
        let outcome = shared
            .execute_leader_unit(&unit, shared.unit_deadlines(Instant::now()))
            .await;
        assert!(
            matches!(outcome, ForwardOutcome::Committed { .. }),
            "copy unit outcome: {outcome:?}"
        );
        assert_eq!(
            rows_of(
                reader
                    .execute(statement("SELECT id, ts FROM clocked"))
                    .await
                    .expect("read")
            ),
            vec![vec![Value::Int64(7), Value::Timestamp(CLOCK)]]
        );
    }

    /// Review round 3 P1: an explicit transaction keeps its old projection, so
    /// a sibling that renames the target away and recreates it must make the
    /// COMMIT fail (55000) instead of landing the rows in the replacement.
    #[tokio::test]
    async fn commit_refuses_a_copy_whose_target_was_replaced_concurrently() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut copier = open_session(&shared).await;
        let mut ddl = open_session(&shared).await;
        copier
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create");

        copier.execute(statement("BEGIN")).await.expect("begin");
        copy_in(&mut copier, "COPY accounts FROM STDIN", "1\tAda\n")
            .await
            .expect("copy buffered");

        ddl.execute(statement("ALTER TABLE accounts RENAME TO old_accounts"))
            .await
            .expect("rename");
        ddl.execute(statement(
            "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
        ))
        .await
        .expect("recreate");

        let error = copier
            .execute(statement("COMMIT"))
            .await
            .expect_err("replaced target");
        assert!(error.to_string().contains("55000"), "{error}");

        let mut observer = open_session(&shared).await;
        for table in ["accounts", "old_accounts"] {
            assert!(
                rows_of(
                    observer
                        .execute(statement(&format!("SELECT * FROM {table}")))
                        .await
                        .expect("read")
                )
                .is_empty(),
                "{table} must hold no row of the refused copy"
            );
        }
    }

    #[tokio::test]
    async fn commit_refuses_copy_after_renaming_a_concurrently_replaced_table() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut copier = open_session(&shared).await;
        let mut ddl = open_session(&shared).await;
        let create = "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)";
        copier.execute(statement(create)).await.expect("create");

        copier.execute(statement("BEGIN")).await.expect("begin");
        copier
            .execute(statement("ALTER TABLE accounts RENAME TO renamed_accounts"))
            .await
            .expect("rename buffered");
        copy_in(&mut copier, "COPY renamed_accounts FROM STDIN", "1\tAda\n")
            .await
            .expect("copy buffered");

        ddl.execute(statement("BEGIN")).await.expect("begin");
        ddl.execute(statement("DROP TABLE accounts"))
            .await
            .expect("drop original");
        ddl.execute(statement(create))
            .await
            .expect("create replacement");
        ddl.execute(statement("COMMIT"))
            .await
            .expect("commit replacement");

        let error = copier
            .execute(statement("COMMIT"))
            .await
            .expect_err("renamed target was replaced");
        assert!(error.to_string().contains("55000"), "{error}");

        let mut observer = open_session(&shared).await;
        let replacement = observer
            .execute(statement("SELECT * FROM accounts"))
            .await
            .expect("read replacement");
        assert!(rows_of(replacement).is_empty());
        let error = observer
            .execute(statement("SELECT * FROM renamed_accounts"))
            .await
            .expect_err("rename must roll back with COPY");
        assert!(error.to_string().contains("renamed_accounts"), "{error}");
    }

    #[tokio::test]
    async fn commit_accepts_copy_after_renaming_a_table_created_in_the_same_transaction() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut copier = open_session(&shared).await;
        let mut ddl = open_session(&shared).await;

        copier.execute(statement("BEGIN")).await.expect("begin");
        copier
            .execute(statement("CREATE TABLE accounts (id INT PRIMARY KEY)"))
            .await
            .expect("create buffered");
        copier
            .execute(statement("ALTER TABLE accounts RENAME TO renamed_accounts"))
            .await
            .expect("rename buffered");
        copy_in(&mut copier, "COPY renamed_accounts FROM STDIN", "1\n")
            .await
            .expect("copy buffered");

        // This takes the identity the session allocated locally for accounts.
        ddl.execute(statement("CREATE TABLE other (id INT PRIMARY KEY)"))
            .await
            .expect("create unrelated table");

        assert_eq!(
            copier.execute(statement("COMMIT")).await.expect("commit"),
            command("COMMIT")
        );
        let mut observer = open_session(&shared).await;
        let result = observer
            .execute(statement("SELECT * FROM renamed_accounts"))
            .await
            .expect("read committed copy");
        assert_eq!(rows_of(result), vec![vec![Value::Int64(1)]]);
    }

    /// Review round 3 P1, adapted to the merge review: a COPY holds the keys
    /// its rows write exactly like INSERT, so the concurrent COPY waits for the
    /// transaction instead of overtaking it. Once the transaction commits, the
    /// waiting COPY re-checks against the durable stream and reports the same
    /// conflict with its own line.
    #[tokio::test]
    async fn concurrent_copy_waits_for_the_key_holder_and_reports_its_own_line() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut holder = open_session(&shared).await;
        let mut waiter = open_session(&shared).await;
        holder
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create");

        holder.execute(statement("BEGIN")).await.expect("begin");
        copy_in(
            &mut holder,
            "COPY accounts FROM STDIN",
            "7\tHolder\n8\tOther\n",
        )
        .await
        .expect("holder copy buffered");
        let mut blocked = Box::pin(copy_in(
            &mut waiter,
            "COPY accounts FROM STDIN",
            "8\tWaiter\n",
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut blocked => {
                        panic!("the COPY overtook the uncommitted key holder: {result:?}")
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                    break;
                }
            }
            holder.execute(statement("COMMIT")).await.expect("commit");
            let error = blocked
                .as_mut()
                .await
                .expect_err("the committed key now exists");
            let text = error.to_string();
            assert!(text.contains("23505"), "{text}");
            assert!(text.contains("CONTEXT:  COPY accounts, line 1"), "{text}");
        })
        .await
        .expect("the waiting COPY must resume after the COMMIT");

        let mut observer = open_session(&shared).await;
        let rows = rows_of(
            observer
                .execute(statement("SELECT * FROM accounts ORDER BY id"))
                .await
                .expect("read"),
        );
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(7), Value::Text("Holder".to_owned())],
                vec![Value::Int64(8), Value::Text("Other".to_owned())],
            ],
            "only the holder's rows landed"
        );
    }

    /// Merge review P1: COPY reserves the keys it writes like INSERT, so an
    /// uncommitted INSERT holding a key blocks a concurrent COPY of that key
    /// instead of being overtaken.
    #[tokio::test]
    async fn copy_waits_for_an_uncommitted_insert_holding_the_key() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut holder = open_session(&shared).await;
        let mut copier = open_session(&shared).await;
        holder
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create");

        holder.execute(statement("BEGIN")).await.expect("begin");
        holder
            .execute(statement("INSERT INTO accounts VALUES (1, 'Holder')"))
            .await
            .expect("insert buffered");
        let mut blocked = Box::pin(copy_in(
            &mut copier,
            "COPY accounts FROM STDIN",
            "1\tCopier\n2\tFresh\n",
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut blocked => {
                        panic!("the COPY overtook an uncommitted INSERT: {result:?}")
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                    break;
                }
            }
            holder.execute(Statement::Rollback).await.expect("rollback");
            assert_eq!(
                blocked.as_mut().await.expect("the key is free again"),
                command("COPY 2")
            );
        })
        .await
        .expect("the waiting COPY must resume after the ROLLBACK");

        let mut observer = open_session(&shared).await;
        let rows = rows_of(
            observer
                .execute(statement("SELECT * FROM accounts ORDER BY id"))
                .await
                .expect("read"),
        );
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1), Value::Text("Copier".to_owned())],
                vec![Value::Int64(2), Value::Text("Fresh".to_owned())],
            ]
        );
    }

    /// Merge review P1, other direction: an INSERT waits for the key a COPY
    /// buffered in an open transaction holds, exactly as it waits for an
    /// INSERT-carrying sibling.
    #[tokio::test]
    async fn insert_waits_for_a_copy_holding_the_same_key() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut copier = open_session(&shared).await;
        let mut inserter = open_session(&shared).await;
        copier
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create");

        copier.execute(statement("BEGIN")).await.expect("begin");
        copy_in(&mut copier, "COPY accounts FROM STDIN", "1\tCopier\n")
            .await
            .expect("copy buffered");
        let mut blocked =
            Box::pin(inserter.execute(statement("INSERT INTO accounts VALUES (1, 'Inserter')")));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut blocked => {
                        panic!("the INSERT overtook the COPY holding the key: {result:?}")
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                    break;
                }
            }
            copier.execute(Statement::Rollback).await.expect("rollback");
            assert_eq!(
                blocked.as_mut().await.expect("the key is free again"),
                command("INSERT 0 1")
            );
        })
        .await
        .expect("the waiting INSERT must resume after the ROLLBACK");
    }

    /// Merge review round 2 P1: COPY takes a row's reservations before it reads
    /// any conflict, so a composite key that an open transaction deleted
    /// without committing blocks the COPY instead of making it report `23505`
    /// from the stale projection. The COPY waits, then re-reads the durable
    /// stream and lands once the DELETE commits.
    #[tokio::test]
    async fn copy_waits_for_an_uncommitted_delete_of_a_composite_key() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut deleting = open_session(&shared).await;
        let mut copier = open_session(&shared).await;
        for sql in [
            "CREATE TABLE pairs (a INT, b INT, name TEXT, PRIMARY KEY (a,b))",
            "INSERT INTO pairs VALUES (1, 2, 'Original')",
            "BEGIN",
            "DELETE FROM pairs WHERE a = 1 AND b = 2",
        ] {
            deleting.execute(statement(sql)).await.expect(sql);
        }

        let mut blocked = Box::pin(copy_in(
            &mut copier,
            "COPY pairs FROM STDIN",
            "1\t2\tCopied\n",
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut blocked => {
                        panic!("the COPY overtook an uncommitted DELETE: {result:?}")
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                    break;
                }
            }
            deleting.execute(Statement::Commit).await.expect("commit");
            assert_eq!(
                blocked
                    .as_mut()
                    .await
                    .expect("the deleted key is free again"),
                command("COPY 1")
            );
        })
        .await
        .expect("the waiting COPY must resume after the COMMIT");

        let mut observer = open_session(&shared).await;
        let rows = rows_of(
            observer
                .execute(statement("SELECT * FROM pairs"))
                .await
                .expect("read"),
        );
        assert_eq!(
            rows,
            vec![vec![
                Value::Int64(1),
                Value::Int64(2),
                Value::Text("Copied".to_owned()),
            ]],
            "the deleting transaction's row is gone and the COPY's row landed"
        );
    }

    /// Merge review round 2 P1, UPDATE shape: an open transaction that moves a
    /// composite key away holds it until it ends, so a COPY reusing the key it
    /// is moving away from waits like an INSERT instead of reporting `23505`
    /// from the projection the UPDATE has already replaced.
    #[tokio::test]
    async fn copy_waits_for_an_uncommitted_update_moving_a_composite_key_away() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut updating = open_session(&shared).await;
        let mut copier = open_session(&shared).await;
        for sql in [
            "CREATE TABLE pairs (a INT, b INT, name TEXT, PRIMARY KEY (a,b))",
            "INSERT INTO pairs VALUES (1, 2, 'Original')",
            "BEGIN",
            "UPDATE pairs SET a = 3, b = 4 WHERE a = 1 AND b = 2",
        ] {
            updating.execute(statement(sql)).await.expect(sql);
        }

        let mut blocked = Box::pin(copy_in(
            &mut copier,
            "COPY pairs FROM STDIN",
            "1\t2\tCopied\n",
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut blocked => {
                        panic!("the COPY overtook an uncommitted UPDATE: {result:?}")
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                    break;
                }
            }
            updating.execute(Statement::Commit).await.expect("commit");
            assert_eq!(
                blocked.as_mut().await.expect("the moved key is free again"),
                command("COPY 1")
            );
        })
        .await
        .expect("the waiting COPY must resume after the COMMIT");
    }

    /// Merge review P2: the reservation INSERT takes on a COPY's composite key
    /// is the same one it takes on a sibling INSERT's, not a single-column
    /// special case.
    #[tokio::test]
    async fn insert_waits_for_a_copy_holding_a_composite_key() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut copier = open_session(&shared).await;
        let mut inserter = open_session(&shared).await;
        copier
            .execute(statement(
                "CREATE TABLE pairs (a INT, b INT, name TEXT, PRIMARY KEY (a,b))",
            ))
            .await
            .expect("create");

        copier.execute(statement("BEGIN")).await.expect("begin");
        copy_in(&mut copier, "COPY pairs FROM STDIN", "1\t2\tCopier\n")
            .await
            .expect("copy buffered");
        let mut blocked =
            Box::pin(inserter.execute(statement("INSERT INTO pairs VALUES (1, 2, 'Inserter')")));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut blocked => {
                        panic!("the INSERT overtook the COPY holding the key: {result:?}")
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                    break;
                }
            }
            copier.execute(Statement::Rollback).await.expect("rollback");
            assert_eq!(
                blocked.as_mut().await.expect("the key is free again"),
                command("INSERT 0 1")
            );
        })
        .await
        .expect("the waiting INSERT must resume after the ROLLBACK");
    }

    /// Merge review P1: a deadlock abort rolls the transaction back and leaves
    /// the session refused with no buffer, so COPY FROM STDIN must refuse the
    /// statement itself before any `CopyInResponse`.
    #[tokio::test]
    async fn copy_from_stdin_refuses_the_session_aborted_by_a_deadlock() {
        let directory = tempfile::tempdir().unwrap();
        let shared = open_shared(&RootRange::new(directory.path())).await;
        let mut first = open_session(&shared).await;
        let mut second = open_session(&shared).await;
        for sql in [
            "CREATE TABLE entries (id INT PRIMARY KEY)",
            "BEGIN",
            "INSERT INTO entries VALUES (1)",
        ] {
            first.execute(statement(sql)).await.unwrap();
        }
        for sql in ["BEGIN", "INSERT INTO entries VALUES (2)"] {
            second.execute(statement(sql)).await.unwrap();
        }

        let mut blocked = Box::pin(first.execute(statement("INSERT INTO entries VALUES (2)")));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut blocked => panic!("INSERT completed before deadlock: {result:?}"),
                    _ = tokio::task::yield_now() => {}
                }
                if !shared.reservations.state.lock().unwrap().waiting.is_empty() {
                    break;
                }
            }
            assert!(matches!(
                second.execute(statement("INSERT INTO entries VALUES (1)")).await,
                Err(OpenDbError::Sql(message)) if message.starts_with("40P01:")
            ));
            blocked.await.unwrap();
        })
        .await
        .unwrap();
        assert_eq!(second.transaction_status(), b'F');
        assert!(
            second.transaction.is_none(),
            "the deadlock rolled the transaction back"
        );

        let refused = second
            .begin_copy(
                statement("COPY entries FROM STDIN"),
                crate::pgwire::CopyLimits::default(),
            )
            .await
            .expect_err("an aborted session must refuse the COPY before CopyInResponse");
        assert!(refused.to_string().contains("25P02"), "{refused}");

        second.execute(Statement::Rollback).await.unwrap();
        assert_eq!(
            copy_in(&mut second, "COPY entries FROM STDIN", "9\n")
                .await
                .expect("a ROLLBACK clears the abort"),
            command("COPY 1")
        );
    }

    mod tls_forwarding_11i_tests {
        use super::*;
        use crate::database::{LeaderUnit, UnitDeadlines, UnitStatement};
        use opendb_consensus::forward::{
            ForwardAuthGate, ForwardOutcome, TlsForwardEnvelope, TlsForwardServer,
        };
        use opendb_consensus::not_leader_retry::{MonotonicClock, SuspendGuard};
        use opendb_consensus::peer_tls::{
            DirSyncFailure, LatchWriteCrashPoint, PeerEnforcedLatchFile, PeerFleetState,
            PeerMemberAddress, PeerTlsEnforceMode, PeerTlsRuntime, RawLocalMaterial,
            canonical_membership_record, generate_enforcement_epoch,
            write_peer_enforced_latch_durable, write_peer_identity_durable,
        };
        use opendb_consensus::root_range::{
            RootRange, RootRangeAuthority, RootRangePeer, SnapshotConfig,
        };
        use opendb_consensus::write_unit::UnitMode;
        use rustls_pki_types::UnixTime;
        use std::collections::BTreeMap as StdBTreeMap;
        use std::path::PathBuf;
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
        use std::time::Duration as StdDuration;
        use tokio::time::Instant;

        const CLUSTER: &str = "prod-cluster";
        const T0: u64 = 1_769_904_000; // 2026-02-01T00:00:00Z (inside fixture validity window)

        #[derive(Debug)]
        struct FixedTimeProvider(UnixTime);

        impl tokio_rustls::rustls::time_provider::TimeProvider for FixedTimeProvider {
            fn current_time(&self) -> Option<UnixTime> {
                Some(self.0)
            }
        }

        struct TestVirtualClock {
            now_nanos: AtomicU64,
            suspend_epoch: AtomicU64,
        }

        impl TestVirtualClock {
            fn new(initial: StdDuration) -> Arc<Self> {
                Arc::new(Self {
                    now_nanos: AtomicU64::new(initial.as_nanos() as u64),
                    suspend_epoch: AtomicU64::new(0),
                })
            }

            fn trigger_suspend(&self) {
                self.suspend_epoch.fetch_add(1, Ordering::SeqCst);
            }
        }

        impl MonotonicClock for TestVirtualClock {
            fn now(&self) -> StdDuration {
                StdDuration::from_nanos(self.now_nanos.load(Ordering::SeqCst))
            }

            fn suspend_epoch(&self) -> u64 {
                self.suspend_epoch.load(Ordering::SeqCst)
            }
        }

        fn build_cluster_tls_runtime(
            data_dir: &std::path::Path,
            node_id: u64,
            addrs: &[(u64, String)],
            confirmed: bool,
        ) -> Arc<PeerTlsRuntime> {
            let src = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../opendb-consensus/src/fixtures/peer_tls/cluster");
            let cert_chain =
                crate::pem_file::read_certificates(&src.join(format!("node-{node_id}.pem")))
                    .expect("read cert");
            // Git checks out fixture keys as 0644; pem_file::read_private_key enforces 0400/0600.
            let key_dir = tempfile::tempdir().expect("key tempdir");
            let key_copy = key_dir.path().join(format!("node-{node_id}-key.pem"));
            std::fs::copy(src.join(format!("node-{node_id}-key.pem")), &key_copy)
                .expect("copy key");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&key_copy, std::fs::Permissions::from_mode(0o600))
                    .expect("chmod 0600 key");
            }
            let private_key = crate::pem_file::read_private_key(&key_copy).expect("read key");
            let anchors = crate::pem_file::read_certificates(&src.join("ca.pem")).expect("read ca");
            let now = UnixTime::since_unix_epoch(StdDuration::from_secs(T0));
            let raw = RawLocalMaterial::validate_for_load(
                cert_chain,
                private_key,
                anchors,
                CLUSTER,
                node_id,
                None,
                now,
            )
            .expect("validate material");
            let rt = PeerTlsRuntime::strict_with_raw_material_and_time_provider(
                node_id,
                CLUSTER,
                None,
                raw,
                PeerTlsEnforceMode::Immediate,
                None,
                Some(data_dir.to_path_buf()),
                Arc::new(FixedTimeProvider(now)),
                now,
            )
            .expect("strict runtime");
            let mem = canonical_membership_record(
                "1:0:1".to_owned(),
                vec![addrs.iter().map(|(id, _)| *id).collect()],
                Vec::new(),
                addrs
                    .iter()
                    .map(|(id, addr)| PeerMemberAddress {
                        node_id: *id,
                        address: addr.clone(),
                    })
                    .collect(),
            );
            let fleet = if confirmed {
                PeerFleetState::Confirmed {
                    membership: mem.clone(),
                }
            } else {
                PeerFleetState::Unconfirmed {}
            };
            let latch = PeerEnforcedLatchFile {
                enforced: true,
                cluster: CLUSTER.to_owned(),
                node_id,
                enforcement_epoch: generate_enforcement_epoch(),
                enforced_at_unix_ms: (T0 as i64) * 1000,
                fleet,
            };
            write_peer_identity_durable(data_dir, CLUSTER, node_id).expect("identity");
            write_peer_enforced_latch_durable(
                data_dir,
                &latch,
                LatchWriteCrashPoint::None,
                DirSyncFailure::None,
            )
            .expect("latch");
            rt.initialize_from_durable_latch(&latch)
                .expect("init latch");
            rt.observe_membership(Some(mem.clone()), Some(mem));
            rt
        }

        async fn start_confirmed_one_node() -> (
            tempfile::TempDir,
            Arc<RootRange>,
            SharedDatabase,
            opendb_consensus::root_range::RootRangePeerServer,
        ) {
            let dir = tempfile::tempdir().expect("dir");
            let l = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let addr = l.local_addr().expect("addr").to_string();
            drop(l);
            let rt = build_cluster_tls_runtime(dir.path(), 0, &[(0, addr.clone())], false);
            let (rr, srv) = RootRange::new_raft_backed_with_peer_tls(
                dir.path(),
                0,
                vec![RootRangePeer { node_id: 0, addr }],
                opendb_storage::wal_writer::WalCommitDelay::default(),
                SnapshotConfig::default_for_build(),
                Arc::clone(&rt),
            )
            .await
            .expect("rr");
            srv.initialize_cluster().await.expect("init");
            tokio::time::timeout(StdDuration::from_secs(10), async {
                while !srv.is_leader(0).await {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("leader");
            srv.ensure_leader().await.expect("ensure leader");
            let rstat = rr.raft_status().await.expect("raft status");
            let live_mem = canonical_membership_record(
                rstat.membership_log_id.expect("membership log id"),
                vec![rstat.voters],
                rstat.learners,
                vec![PeerMemberAddress {
                    node_id: 0,
                    address: rr.effective_member_addr(0).expect("addr"),
                }],
            );
            rt.observe_membership(Some(live_mem.clone()), Some(live_mem.clone()));
            let _ = rt
                .attempt_fleet_confirm(|| (Some(live_mem.clone()), Some(live_mem.clone())))
                .await;
            assert!(rr.peer_fleet_enforced());
            let shared = SharedDatabase::open_with_root_range(Arc::clone(&rr))
                .await
                .expect("shared");
            shared
                .ensure_root_range_bootstrapped()
                .await
                .expect("bootstrap");
            (dir, rr, shared, srv)
        }

        // Rev1 point 5 causal-proof helpers for the joint test: applied
        // positions linked to a specific write and semantic row state,
        // never WAL suffix lengths (which alias across rotation).
        // Every wait is bounded and its timeout reports the last
        // applied position and WAL watermark (generation, length).
        async fn applied_index_of(rr: &RootRange) -> u64 {
            rr.raft_status()
                .await
                .and_then(|status| status.last_applied_index)
                .unwrap_or(0)
        }

        async fn wait_applied_of(rr: &RootRange, target: u64, desc: &str) {
            let deadline = std::time::Instant::now() + StdDuration::from_secs(60);
            loop {
                let applied = applied_index_of(rr).await;
                if applied >= target {
                    return;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "{desc}: timed out waiting applied index >= {target}; last_applied={applied} wal_watermark={:?}",
                    rr.wal_watermark().await.expect("wal watermark")
                );
                tokio::time::sleep(StdDuration::from_millis(50)).await;
            }
        }

        async fn semantic_ids_of(shared: &SharedDatabase) -> Option<Vec<i64>> {
            // Local applied-projection read, not a client SELECT: an
            // autocommit SELECT is leader-served (`execute_read` ->
            // `ensure_client_query_leader` refuses every OpenRaft node
            // without a peer server, leader included), so it can never
            // observe follower state. Attach pins the current semantic
            // snapshot on each poll (the round-6 sibling pattern:
            // follower visibility via the local projection, never a
            // follower autocommit SELECT).
            let mut database = crate::database::Database::attach(shared.clone())
                .await
                .ok()?;
            let statement = opendb_sql::parser::parse_at(
                "SELECT * FROM t_joint ORDER BY id",
                opendb_sql::executor::now_micros(),
            )
            .ok()?;
            let selected = database
                .execute_buffered(statement, &mut Vec::new(), &mut |_| Ok(()))
                .ok()?;
            let QueryResult::Rows { rows, .. } = selected else {
                return None;
            };
            Some(
                rows.iter()
                    .filter_map(|row| match row.first() {
                        Some(Value::Int64(id)) => Some(*id),
                        _ => None,
                    })
                    .collect(),
            )
        }

        async fn wait_semantic_table_of(shared: &SharedDatabase, rr: &RootRange, desc: &str) {
            let deadline = std::time::Instant::now() + StdDuration::from_secs(60);
            loop {
                if semantic_ids_of(shared).await.is_some() {
                    return;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "{desc}: timed out waiting for t_joint to exist semantically; applied={} wal_watermark={:?}",
                    applied_index_of(rr).await,
                    rr.wal_watermark().await.expect("wal watermark")
                );
                tokio::time::sleep(StdDuration::from_millis(50)).await;
            }
        }

        async fn wait_semantic_row_of(
            shared: &SharedDatabase,
            rr: &RootRange,
            id: i64,
            desc: &str,
        ) {
            let deadline = std::time::Instant::now() + StdDuration::from_secs(60);
            loop {
                let ids = semantic_ids_of(shared).await;
                if ids
                    .as_ref()
                    .is_some_and(|present| present.iter().filter(|row| **row == id).count() == 1)
                {
                    return;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "{desc}: timed out waiting semantic row {id} exactly once; ids={ids:?} applied={} wal_watermark={:?}",
                    applied_index_of(rr).await,
                    rr.wal_watermark().await.expect("wal watermark")
                );
                tokio::time::sleep(StdDuration::from_millis(50)).await;
            }
        }

        #[tokio::test]
        async fn tls_forwarding_end_to_end_via_node_wiring() {
            // Review r1 P0-1: exercises build_tls_forward_server, configure_tls_forwarding,
            // forward_to_leader_tls, execute_tls_forward_unit, execute_leader_unit_with_guard
            // with Some(guard), and Proposal::with_submission_guard over real TLS 1.3.
            let standalone_dir = tempfile::tempdir().expect("standalone dir");
            let standalone_root = RootRange::new_with_authority(
                standalone_dir.path(),
                RootRangeAuthority::Follower {
                    leader_id: None,
                    leader_addr: None,
                },
            );
            let standalone_shared = SharedDatabase::open_with_root_range(standalone_root)
                .await
                .expect("standalone");
            let standalone_cfg =
                crate::config::tests::parse_config_isolated(["opendb-node", "--node-id=0"]);
            assert!(
                crate::build_tls_forward_server(&standalone_cfg, Arc::new(standalone_shared))
                    .is_none(),
                "standalone node has no peer TLS runtime"
            );

            // Real 2-node Raft cluster with strict enforced, fleet-confirmed PeerTlsRuntimes.
            let dir0 = tempfile::tempdir().expect("dir0");
            let dir1 = tempfile::tempdir().expect("dir1");
            let l0 = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind0");
            let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind1");
            let a0 = l0.local_addr().expect("a0");
            let a1 = l1.local_addr().expect("a1");
            drop(l0);
            drop(l1);
            let addrs = vec![(0_u64, a0.to_string()), (1_u64, a1.to_string())];
            let rt0 = build_cluster_tls_runtime(dir0.path(), 0, &addrs, false);
            let rt1 = build_cluster_tls_runtime(dir1.path(), 1, &addrs, false);
            let peers = vec![
                RootRangePeer {
                    node_id: 0,
                    addr: a0.to_string(),
                },
                RootRangePeer {
                    node_id: 1,
                    addr: a1.to_string(),
                },
            ];
            let (rr0, srv0) = RootRange::new_raft_backed_with_peer_tls(
                dir0.path(),
                0,
                peers.clone(),
                opendb_storage::wal_writer::WalCommitDelay::default(),
                SnapshotConfig::default_for_build(),
                Arc::clone(&rt0),
            )
            .await
            .expect("rr0");
            let (rr1, srv1) = RootRange::new_raft_backed_with_peer_tls(
                dir1.path(),
                1,
                peers,
                opendb_storage::wal_writer::WalCommitDelay::default(),
                SnapshotConfig::default_for_build(),
                Arc::clone(&rt1),
            )
            .await
            .expect("rr1");
            let srv0_serve = srv0.clone();
            let srv1_serve = srv1.clone();
            let t0 = tokio::spawn(async move {
                let _ = srv0_serve.serve(a0).await;
            });
            let t1 = tokio::spawn(async move {
                let _ = srv1_serve.serve(a1).await;
            });
            srv0.initialize_cluster().await.expect("init cluster");
            let leader_id = tokio::time::timeout(StdDuration::from_secs(15), async {
                loop {
                    if let Some(id) = rr0.raft_status().await.and_then(|s| s.leader_id) {
                        break id;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("leader elected");
            tokio::time::timeout(StdDuration::from_secs(15), async {
                while !(rr0.peer_fleet_enforced() && rr1.peer_fleet_enforced()) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("both nodes must confirm fleet via real PeerHello");

            let shared0 = SharedDatabase::open_with_root_range(Arc::clone(&rr0))
                .await
                .expect("shared0");
            let shared1 = SharedDatabase::open_with_root_range(Arc::clone(&rr1))
                .await
                .expect("shared1");
            let (
                leader_id,
                leader_shared,
                leader_root,
                follower_id,
                follower_shared,
                follower_root,
            ) = if leader_id == 0 {
                (0_u64, shared0, rr0, 1_u64, shared1, rr1)
            } else {
                (1_u64, shared1, rr1, 0_u64, shared0, rr0)
            };
            leader_shared
                .ensure_root_range_bootstrapped()
                .await
                .expect("bootstrap");
            let mut leader_session = Session::open(leader_shared.clone())
                .await
                .expect("leader session");
            leader_session
                .execute_sql("CREATE TABLE t_tls_11i (id INT PRIMARY KEY)")
                .await
                .expect("create table on leader");
            let baseline = leader_root.replay().await.expect("leader replay").len();
            tokio::time::timeout(StdDuration::from_secs(10), async {
                while follower_root.replay().await.expect("follower replay").len() < baseline {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("follower caught up");

            let leader_cfg = crate::config::tests::parse_config_isolated([
                "opendb-node",
                "--node-id",
                &leader_id.to_string(),
                "--write-deadline-ms=5000",
            ]);
            let fwd_server =
                crate::build_tls_forward_server(&leader_cfg, Arc::new(leader_shared.clone()))
                    .expect("build_tls_forward_server must return Some in OpenRaft mode");
            let fwd_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind fwd");
            let fwd_addr = fwd_listener.local_addr().expect("fwd addr");
            let fwd_task = tokio::spawn(async move {
                let _ = fwd_server.serve_on(fwd_listener).await;
            });

            follower_shared.configure_tls_forwarding(
                follower_id,
                fwd_addr.port(),
                StdBTreeMap::from([(leader_id, fwd_addr.to_string())]),
            );
            follower_shared.configure_write_deadline(5_000);
            follower_shared.configure_not_leader_retry(500);
            let mut follower_session = Session::open(follower_shared.clone())
                .await
                .expect("follower session");
            let result = follower_session
                .execute_sql("INSERT INTO t_tls_11i VALUES (42)")
                .await
                .expect("forwarded TLS write must commit");
            assert_eq!(result, command("INSERT 0 1"));

            tokio::time::timeout(StdDuration::from_secs(10), async {
                while follower_root.replay().await.expect("replay").len() < baseline + 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("follower applied forwarded write");
            assert_eq!(leader_root.replay().await.unwrap().len(), baseline + 1);
            assert_eq!(follower_root.replay().await.unwrap().len(), baseline + 1);

            fwd_task.abort();
            t0.abort();
            t1.abort();
            let _ = srv0.shutdown().await;
            let _ = srv1.shutdown().await;
        }

        /// Enablement design §4.4 joint in-process test: both features armed
        /// through migration, real compaction, reload, learner promotion,
        /// leader change and fleet regression, with real TLS forwarding and
        /// correct 08007 / dry-run classification. Pattern: the 11h/11i
        /// in-process TLS tests above.
        #[tokio::test]
        async fn joint_forwarding_and_snapshots_migration_promotion_leader_change_regression_11k2()
        {
            let mut snap_cfg = SnapshotConfig::default_for_build();
            snap_cfg.snapshots_permitted = false;
            snap_cfg.build_armed = true;
            snap_cfg.log_threshold = 3;
            snap_cfg.keep_logs = 2;
            snap_cfg.min_free_bytes = 0;

            let dir0 = tempfile::tempdir().expect("dir0");
            let dir1 = tempfile::tempdir().expect("dir1");
            let dir2 = tempfile::tempdir().expect("dir2");
            let dirs = [&dir0, &dir1, &dir2];
            let mut addrs: Vec<(u64, String)> = Vec::new();
            for (id, dir) in dirs.iter().enumerate() {
                let _ = dir;
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind peer");
                let addr = listener.local_addr().expect("peer addr");
                drop(listener);
                addrs.push((id as u64, addr.to_string()));
            }
            let peers: Vec<RootRangePeer> = addrs
                .iter()
                .map(|(node_id, addr)| RootRangePeer {
                    node_id: *node_id,
                    addr: addr.clone(),
                })
                .collect();
            let mut rts: Vec<Arc<PeerTlsRuntime>> = Vec::new();
            let mut rrs: Vec<Arc<RootRange>> = Vec::new();
            let mut srvs: Vec<opendb_consensus::root_range::RootRangePeerServer> = Vec::new();
            for (idx, (node_id, _)) in addrs.iter().enumerate() {
                rts.push(build_cluster_tls_runtime(
                    dirs[idx].path(),
                    *node_id,
                    &addrs,
                    false,
                ));
            }
            for (idx, (node_id, _)) in addrs.iter().enumerate() {
                let (rr, srv) = RootRange::new_raft_backed_with_peer_tls(
                    dirs[idx].path(),
                    *node_id,
                    peers.clone(),
                    opendb_storage::wal_writer::WalCommitDelay::default(),
                    snap_cfg.clone(),
                    Arc::clone(&rts[idx]),
                )
                .await
                .expect("raft-backed genesis node");
                rrs.push(rr);
                srvs.push(srv);
            }

            // Migration precondition: latch-enforced (strict) but the fleet
            // is not confirmed anywhere before the peer servers run.
            for rr in &rrs {
                assert!(rr.peer_tls().expect("peer tls").peer_auth_enforced());
                assert!(!rr.peer_fleet_enforced(), "fleet must start unconfirmed");
            }

            // Rev3 point 6 prep: open shareds, sessions and real TLS
            // forwarding ingresses on every genesis node and arm
            // forwarding everywhere BEFORE the peer servers run, so at
            // election time nothing remains between the follower
            // learning its leader and the initial-window attempt
            // below. (Arming only after the election loses the window:
            // the fleet confirms within a few hundred ms of the
            // committed membership, before shared opens complete.)
            let mut shareds: Vec<SharedDatabase> = Vec::new();
            for rr in &rrs {
                shareds.push(
                    SharedDatabase::open_with_root_range(Arc::clone(rr))
                        .await
                        .expect("shared genesis"),
                );
            }
            let mut sessions: Vec<Session> = Vec::new();
            for shared in &shareds {
                sessions.push(
                    Session::open(shared.clone())
                        .await
                        .expect("genesis session"),
                );
            }
            let mut fwd_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();
            let mut fwd_addrs: Vec<std::net::SocketAddr> = Vec::new();
            let mut fwd_counters_all: Vec<Arc<opendb_consensus::forward::TlsForwardCounters>> =
                Vec::new();
            for (idx, shared) in shareds.iter().enumerate() {
                let node_cfg = crate::config::tests::parse_config_isolated([
                    "opendb-node",
                    "--node-id",
                    &idx.to_string(),
                    "--write-deadline-ms=5000",
                ]);
                let fwd_server =
                    crate::build_tls_forward_server(&node_cfg, Arc::new(shared.clone()))
                        .expect("build_tls_forward_server must return Some in OpenRaft mode");
                fwd_counters_all.push(fwd_server.counters());
                let fwd_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind fwd");
                fwd_addrs.push(fwd_listener.local_addr().expect("fwd addr"));
                fwd_tasks.push(tokio::spawn(async move {
                    let _ = fwd_server.serve_on(fwd_listener).await;
                }));
            }
            let fwd_map: StdBTreeMap<u64, String> = fwd_addrs
                .iter()
                .enumerate()
                .map(|(idx, addr)| (idx as u64, addr.to_string()))
                .collect();
            for (idx, shared) in shareds.iter().enumerate() {
                shared.configure_tls_forwarding(idx as u64, fwd_addrs[idx].port(), fwd_map.clone());
                shared.configure_write_deadline(5_000);
                // Zero discovery budget until the initial attempt below
                // completes: its refusal is then a single-attempt
                // definite NotLeader with no retry window in which
                // confirmation could land.
                shared.configure_not_leader_retry(0);
            }

            let mut serve_tasks: Vec<Option<tokio::task::JoinHandle<()>>> = Vec::new();
            for (idx, (_, addr)) in addrs.iter().enumerate() {
                let srv = srvs[idx].clone();
                let serve_addr = addr.clone();
                serve_tasks.push(Some(tokio::spawn(async move {
                    let _ = srv
                        .serve(serve_addr.parse().expect("peer serve addr"))
                        .await;
                })));
            }
            srvs[0].initialize_cluster().await.expect("init cluster");
            let leader_id = tokio::time::timeout(StdDuration::from_secs(60), async {
                loop {
                    if let Some(id) = rrs[0].raft_status().await.and_then(|s| s.leader_id) {
                        break id;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("leader elected");
            // Forwarding was armed on every node before the election
            // (prep above); select the elected leader's ingress and
            // the follower origin session without any further setup.
            let follower_id = (leader_id + 1) % 3;
            let fwd_counters = Arc::clone(&fwd_counters_all[leader_id as usize]);
            let fwd_addr = fwd_addrs[leader_id as usize];
            let mut follower_session = &mut sessions[follower_id as usize];

            // Rev3 point 6: initial transition with both features
            // already armed (snapshots via snap_cfg, forwarding above).
            // The follower knows the elected leader but its fleet is
            // not yet confirmed: the armed forward is refused
            // definitively, no forward is attempted at the origin and
            // nothing traverses the leader ingress.
            tokio::time::timeout(StdDuration::from_secs(60), async {
                loop {
                    if rrs[follower_id as usize]
                        .raft_status()
                        .await
                        .and_then(|s| s.leader_id)
                        == Some(leader_id)
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("follower learns the elected leader during the initial window");
            assert!(
                !rrs[follower_id as usize].peer_fleet_enforced(),
                "initial window: follower fleet must still be unconfirmed"
            );
            let served_initial_before = fwd_counters.snapshot(0).served;
            let refused_initial = follower_session
                .execute_sql("INSERT INTO t_joint VALUES (1000)")
                .await
                .expect_err("initial unconfirmed fleet must refuse the armed forward");
            assert!(
                matches!(refused_initial, OpenDbError::NotLeader { leader_id: Some(id), .. } if id == leader_id),
                "initial refusal must be definite NotLeader naming the leader, got {refused_initial:?}"
            );
            assert_eq!(
                fwd_counters.snapshot(0).served,
                served_initial_before,
                "refused initial forward must not traverse the leader ingress"
            );
            let initial_origin = shareds[follower_id as usize]
                .forwarding_status(false, None)
                .expect("initial forwarding status");
            assert_eq!(initial_origin.origin.attempted, 0);
            assert_eq!(initial_origin.origin.committed, 0);
            shareds[follower_id as usize].configure_not_leader_retry(500);
            tokio::time::timeout(StdDuration::from_secs(60), async {
                while !rrs.iter().all(|rr| rr.peer_fleet_enforced()) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("fleet confirmed via real PeerHello (migration complete)");

            shareds[leader_id as usize]
                .ensure_root_range_bootstrapped()
                .await
                .expect("bootstrap");
            let mut leader_session = Session::open(shareds[leader_id as usize].clone())
                .await
                .expect("leader session");
            leader_session
                .execute_sql("CREATE TABLE t_joint (id INT PRIMARY KEY)")
                .await
                .expect("create table on leader");
            // Rev1 point 5: catch-up is proven by the applied position
            // of the CREATE entry itself plus semantic table presence,
            // never by WAL suffix lengths (which reset at rotation).
            let create_target = applied_index_of(&rrs[leader_id as usize]).await;
            assert!(create_target > 0, "leader applied CREATE TABLE");
            for (idx, rr) in rrs.iter().enumerate() {
                wait_applied_of(
                    rr,
                    create_target,
                    &format!("genesis node {idx} applies CREATE TABLE"),
                )
                .await;
            }
            for (idx, shared) in shareds.iter().enumerate() {
                wait_semantic_table_of(
                    shared,
                    &rrs[idx],
                    &format!("genesis node {idx} exposes t_joint"),
                )
                .await;
            }

            // Rev3 point 6 (cont.): after the initial fleet
            // confirmation and CREATE TABLE propagation, the same
            // armed forwarding commits the initially refused write
            // (1000) on the same session, without any restart.
            assert!(
                rrs[follower_id as usize].peer_fleet_enforced(),
                "follower fleet must be confirmed for the initial-window retry"
            );
            assert_eq!(
                follower_session
                    .execute_sql("INSERT INTO t_joint VALUES (1000)")
                    .await
                    .expect("initially refused write must commit after confirmation"),
                command("INSERT 0 1")
            );
            let initial_target = applied_index_of(&rrs[leader_id as usize]).await;
            assert!(
                initial_target > create_target,
                "leader applied the initial-window retry past CREATE"
            );
            for (idx, rr) in rrs.iter().enumerate() {
                wait_applied_of(
                    rr,
                    initial_target,
                    &format!("genesis node {idx} applies initial-window 1000"),
                )
                .await;
                wait_semantic_row_of(
                    &shareds[idx],
                    rr,
                    1000,
                    &format!("genesis node {idx} semantic row 1000"),
                )
                .await;
            }
            let initial_retry_status = shareds[follower_id as usize]
                .forwarding_status(false, None)
                .expect("forwarding status after initial-window retry");
            assert_eq!(initial_retry_status.origin.attempted, 1);
            assert_eq!(initial_retry_status.origin.committed, 1);
            // Rev1 point 6: enforcement transition with forwarding
            // armed. Force the follower fleet unconfirmed, prove the
            // forwarded write is refused definitively and nothing is
            // written, then reconfirm and prove activation.
            let bogus_mem = canonical_membership_record(
                "1:0:999".to_owned(),
                vec![vec![0, 1, 2]],
                Vec::new(),
                addrs
                    .iter()
                    .map(|(node_id, address)| PeerMemberAddress {
                        node_id: *node_id,
                        address: address.clone(),
                    })
                    .collect(),
            );
            rts[follower_id as usize].observe_membership(Some(bogus_mem.clone()), Some(bogus_mem));
            assert!(
                !rrs[follower_id as usize].peer_fleet_enforced(),
                "follower fleet must be unconfirmed for the enforcement transition"
            );
            let refused_err = follower_session
                .execute_sql("INSERT INTO t_joint VALUES (1001)")
                .await
                .expect_err("unconfirmed fleet must refuse the armed forward definitively");
            assert!(
                matches!(refused_err, OpenDbError::NotLeader { .. }),
                "enforcement refusal must be definite NotLeader, got {refused_err:?}"
            );
            let leader_ids_after_refusal = semantic_ids_of(&shareds[leader_id as usize]).await;
            assert!(
                leader_ids_after_refusal
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&1001)),
                "refused forward must write nothing on the leader: {leader_ids_after_refusal:?}"
            );
            let follower_status = rrs[follower_id as usize]
                .raft_status()
                .await
                .expect("follower raft status");
            let mut genesis_members = follower_status.voters.clone();
            genesis_members.extend(follower_status.learners.iter().copied());
            let real_mem = canonical_membership_record(
                follower_status
                    .membership_log_id
                    .expect("membership log id"),
                vec![follower_status.voters.clone()],
                follower_status.learners.clone(),
                addrs
                    .iter()
                    .filter(|(node_id, _)| genesis_members.contains(node_id))
                    .map(|(node_id, address)| PeerMemberAddress {
                        node_id: *node_id,
                        address: address.clone(),
                    })
                    .collect(),
            );
            tokio::time::timeout(StdDuration::from_secs(60), async {
                loop {
                    rts[follower_id as usize]
                        .observe_membership(Some(real_mem.clone()), Some(real_mem.clone()));
                    let _ = rts[follower_id as usize]
                        .attempt_fleet_confirm(|| (Some(real_mem.clone()), Some(real_mem.clone())))
                        .await;
                    if rrs[follower_id as usize].peer_fleet_enforced() {
                        break;
                    }
                    tokio::time::sleep(StdDuration::from_millis(100)).await;
                }
            })
            .await
            .expect("follower fleet reconfirms after enforcement transition");
            let mut follower_session = Session::open(shareds[follower_id as usize].clone())
                .await
                .expect("follower session after enforcement transition");
            assert_eq!(
                follower_session
                    .execute_sql("INSERT INTO t_joint VALUES (1001)")
                    .await
                    .expect("forwarded TLS write must commit after activation"),
                command("INSERT 0 1")
            );
            let forwarded_target = applied_index_of(&rrs[leader_id as usize]).await;
            assert!(
                forwarded_target > create_target,
                "leader applied the forwarded write past CREATE"
            );
            for (idx, rr) in rrs.iter().enumerate() {
                wait_applied_of(
                    rr,
                    forwarded_target,
                    &format!("genesis node {idx} applies forwarded 1001"),
                )
                .await;
                wait_semantic_row_of(
                    &shareds[idx],
                    rr,
                    1001,
                    &format!("genesis node {idx} semantic row 1001"),
                )
                .await;
            }
            let origin_status = shareds[follower_id as usize]
                .forwarding_status(false, None)
                .expect("raft mode forwarding status");
            assert!(origin_status.enabled);
            // Two committed forwards on this origin: the rev3
            // initial-window retry (1000) and the 1001 retry above.
            assert_eq!(origin_status.origin.committed, 2);
            assert_eq!(origin_status.origin.outcome_unknown, 0);

            // Real compaction: armed builds select and purge on the leader.
            for id in 1002..=1006 {
                leader_session
                    .execute_sql(&format!("INSERT INTO t_joint VALUES ({id})"))
                    .await
                    .expect("leader write");
            }
            let snap_deadline = std::time::Instant::now() + StdDuration::from_secs(60);
            tokio::time::timeout(StdDuration::from_secs(60), async {
                loop {
                    let (snap, _) = rrs[leader_id as usize]
                        .snapshot_status()
                        .await
                        .expect("leader is raft-backed: snapshot status");
                    if snap.last_log_id.is_some() && snap.purged_log_id.is_some() {
                        break;
                    }
                    assert!(
                        std::time::Instant::now() < snap_deadline,
                        "leader selects a real snapshot and purges its log: timed out; last_log_id={:?} purged_log_id={:?} generation_index={:?} applied={} wal_watermark={:?}",
                        snap.last_log_id,
                        snap.purged_log_id,
                        snap.generation_index,
                        applied_index_of(&rrs[leader_id as usize]).await,
                        rrs[leader_id as usize]
                            .wal_watermark()
                            .await
                            .expect("wal watermark")
                    );
                    tokio::time::sleep(StdDuration::from_millis(50)).await;
                }
            })
            .await
            .expect("leader selects a real snapshot and purges its log");

            // Reload: same material publishes no new generation and
            // forwarding keeps working afterwards.
            let leader_rt = Arc::clone(&rts[leader_id as usize]);
            let src = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../opendb-consensus/src/fixtures/peer_tls/cluster");
            let cert_chain =
                crate::pem_file::read_certificates(&src.join(format!("node-{leader_id}.pem")))
                    .expect("read cert");
            let key_dir = tempfile::tempdir().expect("key tempdir");
            let key_copy = key_dir.path().join(format!("node-{leader_id}-key.pem"));
            std::fs::copy(src.join(format!("node-{leader_id}-key.pem")), &key_copy)
                .expect("copy key");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&key_copy, std::fs::Permissions::from_mode(0o600))
                    .expect("chmod 0600 key");
            }
            let private_key = crate::pem_file::read_private_key(&key_copy).expect("read key");
            let anchors = crate::pem_file::read_certificates(&src.join("ca.pem")).expect("read ca");
            let now = UnixTime::since_unix_epoch(StdDuration::from_secs(T0));
            let raw = RawLocalMaterial::validate_for_load(
                cert_chain,
                private_key,
                anchors,
                CLUSTER,
                leader_id,
                None,
                now,
            )
            .expect("validate reload material");
            let attempt_seq = leader_rt.allocate_reload_attempt_seq();
            let changed = leader_rt
                .reload_material(raw, attempt_seq, now)
                .expect("reload_material");
            assert!(!changed, "same material must not publish a new generation");
            assert!(leader_rt.peer_auth_enforced());
            // Rev1 point 6: a reload carrying changed material (anchor
            // bundle extended with a second CA anchor, same leaf chain
            // and key) must publish exactly one new generation. The
            // extra anchor must be a CA certificate: every anchor
            // requires cA=true + keyCertSign, so the leaf itself
            // (CA:FALSE) is rejected as InvalidTrustAnchor.
            let generation_before = leader_rt.material_generation();
            let changed_cert_chain =
                crate::pem_file::read_certificates(&src.join(format!("node-{leader_id}.pem")))
                    .expect("read cert again");
            let changed_key = crate::pem_file::read_private_key(&key_copy).expect("read key again");
            let mut changed_anchors =
                crate::pem_file::read_certificates(&src.join("ca.pem")).expect("read ca again");
            let other_ca = crate::pem_file::read_certificates(&src.join("other-ca.pem"))
                .expect("read other ca");
            changed_anchors.extend(other_ca);
            let changed_raw = RawLocalMaterial::validate_for_load(
                changed_cert_chain,
                changed_key,
                changed_anchors,
                CLUSTER,
                leader_id,
                None,
                now,
            )
            .expect("validate changed reload material");
            let changed_attempt_seq = leader_rt.allocate_reload_attempt_seq();
            let published = leader_rt
                .reload_material(changed_raw, changed_attempt_seq, now)
                .expect("reload changed material");
            assert!(published, "changed material must publish a new generation");
            assert_eq!(
                leader_rt.material_generation(),
                generation_before + 1,
                "reload must bump the material generation exactly once"
            );
            assert!(leader_rt.peer_auth_enforced());
            tokio::time::timeout(StdDuration::from_secs(60), async {
                while !rrs[leader_id as usize].peer_fleet_enforced() {
                    tokio::time::sleep(StdDuration::from_millis(100)).await;
                }
            })
            .await
            .expect("leader fleet reconfirms after generation-publishing reload");
            assert_eq!(
                follower_session
                    .execute_sql("INSERT INTO t_joint VALUES (1007)")
                    .await
                    .expect("forwarding must work after reload"),
                command("INSERT 0 1")
            );

            // Learner promotion: empty node 99 joins via Raft (snapshot
            // catch-up on the purged log) and promotes to voter.
            let dir99 = tempfile::tempdir().expect("dir99");
            // Rev2 point 2: 99 listens on A = 0.0.0.0:<port> but is
            // admitted and announced under B = 127.0.0.1:<port> — the
            // production shape (bind wildcard, advertise pod address)
            // with the same socket reachable under both strings.
            let l99 = tokio::net::TcpListener::bind("0.0.0.0:0")
                .await
                .expect("bind 99");
            let a99 = l99.local_addr().expect("addr99");
            drop(l99);
            let b99 = format!("127.0.0.1:{}", a99.port());
            assert_ne!(a99.to_string(), b99, "bind and announced addresses differ");
            let mut addrs99 = addrs.clone();
            addrs99.push((99, b99.clone()));
            let rt99 = build_cluster_tls_runtime(dir99.path(), 99, &addrs99, false);
            let (rr99, srv99) = RootRange::new_raft_backed_join_with_peer_tls(
                dir99.path(),
                99,
                peers.clone(),
                opendb_storage::wal_writer::WalCommitDelay::default(),
                snap_cfg.clone(),
                Arc::clone(&rt99),
            )
            .await
            .expect("join node 99");
            // Rev2 point 2: wire the announced address through the
            // production configuration path (`main.rs`:
            // `config.configured_advertise_addr()` into
            // `set_advertised_addr`), with bind A distinct from
            // announcement B — never a bootstrap peer entry.
            let peers99 = peers
                .iter()
                .map(|peer| format!("{}={}", peer.node_id, peer.addr))
                .collect::<Vec<_>>()
                .join(",");
            let config99 = crate::config::tests::parse_config_isolated([
                "opendb-node",
                "--node-id=99",
                "--join",
                &format!("--internal-addr={a99}"),
                &format!("--advertise-addr={b99}"),
                &format!("--initial-peers={peers99}"),
            ]);
            assert_eq!(config99.internal_addr, a99);
            assert_eq!(
                config99.configured_advertise_addr(),
                Some(b99.clone()),
                "configuration must carry the announced address B=127.0.0.1:<port>"
            );
            if let Some(advertised) = config99.configured_advertise_addr() {
                srv99.set_advertised_addr(advertised);
            }
            let srv99_serve = srv99.clone();
            let t99 = tokio::spawn(async move {
                let _ = srv99_serve.serve(a99).await;
            });
            // `serve` binds inside the spawned task: wait (bounded) until
            // the peer port accepts a connection before `add_learner`
            // sends its PeerHello, so a slow spawn cannot exhaust the
            // candidate PeerHello retry budget (connection refused).
            let b99_sock: std::net::SocketAddr = b99.parse().expect("announced addr 99");
            tokio::time::timeout(StdDuration::from_secs(30), async {
                loop {
                    if tokio::net::TcpStream::connect(b99_sock).await.is_ok() {
                        break;
                    }
                    tokio::time::sleep(StdDuration::from_millis(50)).await;
                }
            })
            .await
            .expect("learner 99 announced address B accepts connections before add_learner");
            // D-22 admission: an `add_learner` attempt's forward probe
            // triggers the candidate's reverse PeerHello, whose evidence
            // lands asynchronously on the leader. Wait (bounded) for
            // fresh bidirectional evidence, then re-attempt until admitted.
            let leader_tls = rrs[leader_id as usize]
                .peer_tls()
                .expect("leader peer tls runtime");
            let admit_deadline = std::time::Instant::now() + StdDuration::from_secs(60);
            loop {
                let remaining = admit_deadline.saturating_duration_since(std::time::Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "add learner 99: D-22 admission timed out"
                );
                match tokio::time::timeout(
                    remaining,
                    rrs[leader_id as usize].add_learner(99, b99.clone(), false),
                )
                .await
                {
                    Ok(Ok(())) => break,
                    Ok(Err(err)) => {
                        while !leader_tls.has_fresh_candidate_evidence(
                            99,
                            &b99,
                            tokio::time::Instant::now(),
                        ) {
                            assert!(
                                std::time::Instant::now() < admit_deadline,
                                "add learner 99: {err}"
                            );
                            tokio::time::sleep(StdDuration::from_millis(50)).await;
                        }
                        tokio::time::sleep(StdDuration::from_millis(50)).await;
                    }
                    Err(_) => panic!("add learner 99 timed out"),
                }
            }
            // Rev2 point 2: admission happened under B, not the bind
            // address A. The leader holds fresh bidirectional D-22
            // candidate evidence for (99, B) — both halves keyed by the
            // announced address — and its effective membership carries
            // 99 at B.
            tokio::time::timeout(StdDuration::from_secs(30), async {
                loop {
                    if leader_tls.has_fresh_candidate_evidence(
                        99,
                        &b99,
                        tokio::time::Instant::now(),
                    ) {
                        break;
                    }
                    tokio::time::sleep(StdDuration::from_millis(50)).await;
                }
            })
            .await
            .expect("leader holds fresh bidirectional D-22 evidence for (99, announced B)");
            tokio::time::timeout(StdDuration::from_secs(30), async {
                loop {
                    if rrs[leader_id as usize].effective_member_addr(99).as_deref()
                        == Some(b99.as_str())
                    {
                        break;
                    }
                    tokio::time::sleep(StdDuration::from_millis(50)).await;
                }
            })
            .await
            .expect("leader effective membership announces learner 99 at B, not bind A");
            // Rev1 point 5: before promotion, 99 must prove a causal
            // catch-up — a snapshot selected at or past the leader's
            // purged point, received by transfer, applied through the
            // leader position sampled after the last pre-join write
            // (1007), with row 1007 visible semantically. Replay
            // suffix lengths prove none of this after rotation.
            let snap_index_of = |log_id: &str| -> u64 {
                log_id
                    .rsplit(':')
                    .next()
                    .and_then(|index| index.parse().ok())
                    .unwrap_or(0)
            };
            let leader_applied_after_writes = applied_index_of(&rrs[leader_id as usize]).await;
            let shared99 = SharedDatabase::open_with_root_range(Arc::clone(&rr99))
                .await
                .expect("shared99");
            let catchup_deadline = std::time::Instant::now() + StdDuration::from_secs(90);
            let mut published_install_idx: Option<u64> = None;
            loop {
                let (snap99, _) = rr99
                    .snapshot_status()
                    .await
                    .expect("learner snapshot status");
                let (snap_leader, _) = rrs[leader_id as usize]
                    .snapshot_status()
                    .await
                    .expect("leader snapshot status");
                let leader_purged_idx = snap_leader
                    .purged_log_id
                    .as_deref()
                    .map(snap_index_of)
                    .unwrap_or(0);
                let snap99_idx = snap99
                    .last_log_id
                    .as_deref()
                    .map(snap_index_of)
                    .unwrap_or(0);
                let snap99_purged_idx = snap99
                    .purged_log_id
                    .as_deref()
                    .map(snap_index_of)
                    .unwrap_or(0);
                // Rev3 point 5: provenance from the published install,
                // not juxtaposition. Within this single snapshot_status
                // sample (read under one store lock) the selected
                // generation_index equals the last_log_id index, the
                // purge reaches it, and built_duration_ms is None: a
                // local B5 build sets that witness (raft.rs:10242)
                // while only the install swap + publish clears it
                // (raft.rs:9727), exposed on the status at
                // raft.rs:3241. The staging byte counter alone advances
                // at fragment writes, before validation and
                // installation. Latch the first such index: it is the
                // published install index, observed before promotion,
                // and a later local build superseding the selection
                // cannot unpublish it.
                let installed_selection = snap99.transfer_bytes_received > 0
                    && snap99.last_log_id.is_some()
                    && snap99.generation_index == Some(snap99_idx)
                    && snap99_purged_idx >= snap99_idx
                    && leader_purged_idx > 0
                    && snap99_idx >= leader_purged_idx
                    && snap99.built_duration_ms.is_none();
                if installed_selection {
                    published_install_idx = Some(snap99_idx);
                }
                let installed_transfer = published_install_idx.is_some();
                let applied99 = applied_index_of(&rr99).await;
                let semantic99 = semantic_ids_of(&shared99).await;
                let semantic_1007 = semantic99
                    .as_ref()
                    .is_some_and(|ids| ids.iter().filter(|id| **id == 1007).count() == 1);
                if installed_transfer && applied99 >= leader_applied_after_writes && semantic_1007 {
                    break;
                }
                assert!(
                    std::time::Instant::now() < catchup_deadline,
                    "learner 99 catches up past the snapshot: timed out; installed_transfer={installed_transfer} published_install_idx={published_install_idx:?} snap99_last={:?} snap99_idx={snap99_idx} snap99_generation={:?} snap99_purged_idx={snap99_purged_idx} leader_purged_idx={leader_purged_idx} transfer_received={} applied99={applied99} leader_target={leader_applied_after_writes} semantic_1007={semantic_1007} built_duration_ms={:?} wal99={:?} wal_leader={:?}",
                    snap99.last_log_id,
                    snap99.generation_index,
                    snap99.transfer_bytes_received,
                    snap99.built_duration_ms,
                    rr99.wal_watermark().await.expect("wal99 watermark"),
                    rrs[leader_id as usize]
                        .wal_watermark()
                        .await
                        .expect("leader wal watermark")
                );
                tokio::time::sleep(StdDuration::from_millis(50)).await;
            }
            tokio::time::timeout(
                StdDuration::from_secs(60),
                rrs[leader_id as usize].change_membership([0, 1, 2, 99], false),
            )
            .await
            .expect("change_membership must not time out")
            .expect("promote learner 99 to voter");
            tokio::time::timeout(StdDuration::from_secs(60), async {
                loop {
                    let voters = rrs[leader_id as usize]
                        .raft_status()
                        .await
                        .expect("raft status")
                        .voters;
                    if voters.contains(&99) {
                        break;
                    }
                    tokio::time::sleep(StdDuration::from_millis(50)).await;
                }
            })
            .await
            .expect("membership includes promoted voter 99");
            tokio::time::timeout(StdDuration::from_secs(60), async {
                while !(rrs.iter().all(|rr| rr.peer_fleet_enforced()) && rr99.peer_fleet_enforced())
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("fleet reconfirms with voter 99");

            // Rev2 point 6: migration with both functions already armed.
            // 99 is a promoted voter whose promotion membership is not
            // yet confirmed on 99 (it still observes the pre-promotion
            // membership, 99 as learner), fleet enforcement stays armed
            // by the latch, and forwarding is armed on 99 toward the
            // still-serving leader ingress. A forwarded write during
            // the transition is refused definitively, writes nothing
            // and never traverses the ingress; after reconfirmation
            // against the promoted membership the same write activates.
            shared99.configure_tls_forwarding(
                99,
                fwd_addr.port(),
                StdBTreeMap::from([(leader_id, fwd_addr.to_string())]),
            );
            shared99.configure_write_deadline(5_000);
            shared99.configure_not_leader_retry(500);
            let fwd_counters99 = fwd_counters;
            let served99_before = fwd_counters99.snapshot(0).served;
            let pre_promotion_mem = canonical_membership_record(
                "1:0:999".to_owned(),
                vec![vec![0, 1, 2]],
                vec![99],
                addrs99
                    .iter()
                    .map(|(node_id, address)| PeerMemberAddress {
                        node_id: *node_id,
                        address: address.clone(),
                    })
                    .collect(),
            );
            rt99.observe_membership(Some(pre_promotion_mem.clone()), Some(pre_promotion_mem));
            assert!(
                !rr99.peer_fleet_enforced(),
                "99 fleet must be unconfirmed while the promotion membership is unconfirmed"
            );
            let mut session99 = Session::open(shared99.clone())
                .await
                .expect("99 session during migration transition");
            let refused99 = session99
                .execute_sql("INSERT INTO t_joint VALUES (1020)")
                .await
                .expect_err("migration transition must refuse the armed forward definitively");
            assert!(
                matches!(refused99, OpenDbError::NotLeader { .. }),
                "migration refusal must be definite NotLeader, got {refused99:?}"
            );
            let leader_ids99 = semantic_ids_of(&shareds[leader_id as usize]).await;
            assert!(
                leader_ids99
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&1020)),
                "refused migration forward must write nothing on the leader: {leader_ids99:?}"
            );
            assert_eq!(
                fwd_counters99.snapshot(0).served,
                served99_before,
                "refused migration forward must not traverse the leader ingress"
            );
            let status99 = rr99.raft_status().await.expect("99 raft status");
            let mut members99 = status99.voters.clone();
            members99.extend(status99.learners.iter().copied());
            let promoted_mem = canonical_membership_record(
                status99.membership_log_id.expect("membership log id"),
                vec![status99.voters.clone()],
                status99.learners.clone(),
                addrs99
                    .iter()
                    .filter(|(node_id, _)| members99.contains(node_id))
                    .map(|(node_id, address)| PeerMemberAddress {
                        node_id: *node_id,
                        address: address.clone(),
                    })
                    .collect(),
            );
            tokio::time::timeout(StdDuration::from_secs(60), async {
                loop {
                    rt99.observe_membership(Some(promoted_mem.clone()), Some(promoted_mem.clone()));
                    let _ = rt99
                        .attempt_fleet_confirm(|| {
                            (Some(promoted_mem.clone()), Some(promoted_mem.clone()))
                        })
                        .await;
                    if rr99.peer_fleet_enforced() {
                        break;
                    }
                    tokio::time::sleep(StdDuration::from_millis(100)).await;
                }
            })
            .await
            .expect("99 fleet reconfirms against the promoted membership");
            let mut session99 = Session::open(shared99.clone())
                .await
                .expect("99 session after migration confirmation");
            assert_eq!(
                session99
                    .execute_sql("INSERT INTO t_joint VALUES (1020)")
                    .await
                    .expect("forwarded write must activate after migration confirmation"),
                command("INSERT 0 1")
            );
            let served99_deadline = std::time::Instant::now() + StdDuration::from_secs(30);
            loop {
                let served = fwd_counters99.snapshot(0).served;
                if served == served99_before + 1 {
                    break;
                }
                assert!(
                    std::time::Instant::now() < served99_deadline,
                    "leader ingress must serve the activated 1020 unit over TLS exactly once: served={served} served_before={served99_before}"
                );
                tokio::time::sleep(StdDuration::from_millis(50)).await;
            }
            wait_semantic_row_of(
                &shareds[leader_id as usize],
                &rrs[leader_id as usize],
                1020,
                "leader semantic row 1020 after migration activation",
            )
            .await;
            wait_semantic_row_of(
                &shared99,
                &rr99,
                1020,
                "99 semantic row 1020 after migration activation",
            )
            .await;

            // Leader change: abort the old leader's listener and shut
            // its Raft core down (09f-2 pattern), then let the
            // remaining quorum elect a new leader.
            if let Some(task) = serve_tasks[leader_id as usize].take() {
                task.abort();
            }
            srvs[leader_id as usize]
                .shutdown()
                .await
                .expect("old leader shutdown");
            let new_leader_id = tokio::time::timeout(StdDuration::from_secs(60), async {
                let mut seen: Option<u64> = None;
                loop {
                    for (idx, rr) in rrs.iter().enumerate() {
                        if idx as u64 == leader_id {
                            continue;
                        }
                        if let Some(id) = rr.raft_status().await.and_then(|s| s.leader_id)
                            && id != leader_id
                        {
                            if seen == Some(id) {
                                return id;
                            }
                            seen = Some(id);
                        }
                    }
                    tokio::time::sleep(StdDuration::from_millis(100)).await;
                }
            })
            .await
            .expect("surviving quorum elects a new leader");
            // Old leader shut down cleanly (09f-2 pattern): survivors only.
            tokio::time::timeout(StdDuration::from_secs(60), async {
                loop {
                    let mut done = true;
                    for (idx, rr) in rrs.iter().enumerate() {
                        if idx as u64 != leader_id && !rr.peer_fleet_enforced() {
                            done = false;
                            break;
                        }
                    }
                    if done {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("fleet reconfirms after leader change");

            // The promoted node 99 sits outside the genesis vectors
            // (shareds/rrs/rts hold ids 0..2): route every access by
            // new_leader_id through these locals, so the election of
            // 99 is a covered path instead of an out-of-bounds panic.
            let new_leader_rr = if new_leader_id == 99 {
                Arc::clone(&rr99)
            } else {
                Arc::clone(&rrs[new_leader_id as usize])
            };
            let new_leader_shared = if new_leader_id == 99 {
                shared99.clone()
            } else {
                shareds[new_leader_id as usize].clone()
            };

            // Forwarding through the new leader, from the promoted node.
            let leader2_cfg = crate::config::tests::parse_config_isolated([
                "opendb-node",
                "--node-id",
                &new_leader_id.to_string(),
                "--write-deadline-ms=5000",
            ]);
            let fwd_server2 =
                crate::build_tls_forward_server(&leader2_cfg, Arc::new(new_leader_shared.clone()))
                    .expect("build_tls_forward_server for the new leader");
            let fwd_listener2 = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind fwd2");
            let fwd_addr2 = fwd_listener2.local_addr().expect("fwd addr2");
            let fwd2_counters = fwd_server2.counters();
            let served_before = fwd_server2.leader_counters_snapshot().served;
            let fwd_task2 = tokio::spawn(async move {
                let _ = fwd_server2.serve_on(fwd_listener2).await;
            });
            // Rev1 point 6: the origin is a surviving genesis follower,
            // distinct from the new leader even when 99 was elected, and
            // TLS traversal is proven by the leader ingress counter.
            let origin_id = (0..3u64)
                .find(|id| *id != leader_id && *id != new_leader_id)
                .expect("a surviving genesis origin distinct from both leaders");
            assert_ne!(origin_id, new_leader_id);
            shareds[origin_id as usize].configure_tls_forwarding(
                origin_id,
                fwd_addr2.port(),
                StdBTreeMap::from([(new_leader_id, fwd_addr2.to_string())]),
            );
            shareds[origin_id as usize].configure_write_deadline(5_000);
            shareds[origin_id as usize].configure_not_leader_retry(500);
            let origin_committed_before = shareds[origin_id as usize]
                .forwarding_status(false, None)
                .expect("origin forwarding status before 1008")
                .origin
                .committed;
            let mut origin_session = Session::open(shareds[origin_id as usize].clone())
                .await
                .expect("origin session");
            assert_eq!(
                origin_session
                    .execute_sql("INSERT INTO t_joint VALUES (1008)")
                    .await
                    .expect("distinct origin forwards to the new leader"),
                command("INSERT 0 1")
            );
            let served_deadline = std::time::Instant::now() + StdDuration::from_secs(30);
            loop {
                let served = fwd2_counters.snapshot(0).served;
                if served == served_before + 1 {
                    break;
                }
                assert!(
                    std::time::Instant::now() < served_deadline,
                    "leader ingress must serve the 1008 unit over TLS exactly once: served={served} served_before={served_before}"
                );
                tokio::time::sleep(StdDuration::from_millis(50)).await;
            }
            let origin_status = shareds[origin_id as usize]
                .forwarding_status(false, None)
                .expect("origin forwarding status after 1008");
            assert_eq!(
                origin_status.origin.committed,
                origin_committed_before + 1,
                "distinct origin committed exactly the 1008 forward"
            );
            wait_semantic_row_of(
                &new_leader_shared,
                &new_leader_rr,
                1008,
                "new leader semantic row 1008 from distinct origin",
            )
            .await;

            // Retire the shut-down old leader from the voting
            // membership, by the same change_membership mechanism
            // used above to promote 99: a dead voter can never
            // produce fresh PeerHello evidence, so a fleet
            // re-confirmation against a membership still containing
            // it can never finish.
            let surviving_status = new_leader_rr.raft_status().await.expect("raft status");
            let mut surviving_voters = surviving_status.voters;
            surviving_voters.retain(|id| *id != leader_id);
            tokio::time::timeout(
                StdDuration::from_secs(60),
                new_leader_rr.change_membership(surviving_voters, false),
            )
            .await
            .expect("change_membership must not time out")
            .expect("retire shut-down old leader from voters");
            tokio::time::timeout(StdDuration::from_secs(60), async {
                loop {
                    let voters = new_leader_rr
                        .raft_status()
                        .await
                        .expect("raft status")
                        .voters;
                    if !voters.contains(&leader_id) {
                        break;
                    }
                    tokio::time::sleep(StdDuration::from_millis(50)).await;
                }
            })
            .await
            .expect("effective membership excludes the shut-down old leader");

            // Fleet regression: a mismatched observed membership downgrades
            // the follower fleet to unconfirmed; forwarding is a definite
            // 57P03 (NotLeader), never 08007. Re-confirmation restores it.
            // Surviving follower: alive and not the new leader (old leader shut down).
            let regression_follower = (0..3u64)
                .find(|id| *id != leader_id && *id != new_leader_id)
                .expect("a surviving follower distinct from both leaders");
            shareds[regression_follower as usize].configure_tls_forwarding(
                regression_follower,
                fwd_addr2.port(),
                StdBTreeMap::from([(new_leader_id, fwd_addr2.to_string())]),
            );
            shareds[regression_follower as usize].configure_write_deadline(5_000);
            shareds[regression_follower as usize].configure_not_leader_retry(500);
            let bogus_mem = canonical_membership_record(
                "1:0:999".to_owned(),
                vec![vec![0, 1, 2]],
                Vec::new(),
                vec![
                    PeerMemberAddress {
                        node_id: 0,
                        address: addrs[0].1.clone(),
                    },
                    PeerMemberAddress {
                        node_id: 1,
                        address: addrs[1].1.clone(),
                    },
                    PeerMemberAddress {
                        node_id: 2,
                        address: addrs[2].1.clone(),
                    },
                ],
            );
            rts[regression_follower as usize]
                .observe_membership(Some(bogus_mem.clone()), Some(bogus_mem));
            assert!(
                !rrs[regression_follower as usize].peer_fleet_enforced(),
                "fleet must be unconfirmed after the regression"
            );
            let mut regression_session =
                Session::open(shareds[regression_follower as usize].clone())
                    .await
                    .expect("regression session");
            let regression_unit = LeaderUnit::autocommit(
                UnitStatement::Sql("INSERT INTO t_joint VALUES (1009)".to_owned()),
                124,
                false,
            );
            let regression_err = regression_session
                .dispatch_unit(&regression_unit, regression_session.unit_deadlines_now())
                .await
                .expect_err("unconfirmed fleet must refuse forwarding definitively");
            assert!(
                matches!(regression_err, OpenDbError::NotLeader { .. }),
                "fleet regression must be definite NotLeader, got {regression_err:?}"
            );
            let live_status = new_leader_rr.raft_status().await.expect("raft status");
            // Only the effective membership read at the new leader:
            // the shut-down old leader was retired from the voters
            // above, and fleet confirmation requires fresh PeerHello
            // evidence for every listed address, which a dead address
            // can never produce.
            let mut surviving_members = live_status.voters.clone();
            surviving_members.extend(live_status.learners.iter().copied());
            surviving_members.retain(|id| *id != leader_id);
            let real_mem = canonical_membership_record(
                live_status.membership_log_id.expect("membership log id"),
                vec![live_status.voters.clone()],
                live_status.learners.clone(),
                addrs99
                    .iter()
                    .filter(|(node_id, _)| surviving_members.contains(node_id))
                    .map(|(node_id, address)| PeerMemberAddress {
                        node_id: *node_id,
                        address: address.clone(),
                    })
                    .collect(),
            );
            tokio::time::timeout(StdDuration::from_secs(60), async {
                loop {
                    rts[regression_follower as usize]
                        .observe_membership(Some(real_mem.clone()), Some(real_mem.clone()));
                    let _ = rts[regression_follower as usize]
                        .attempt_fleet_confirm(|| (Some(real_mem.clone()), Some(real_mem.clone())))
                        .await;
                    if rrs[regression_follower as usize].peer_fleet_enforced() {
                        break;
                    }
                    tokio::time::sleep(StdDuration::from_millis(100)).await;
                }
            })
            .await
            .expect("fleet reconfirms after regression ack path");

            // 08007 / dry-run classification (rev1 point 6, test 11i
            // pattern): a REAL TLS ingress on the new leader whose
            // handler executes the unit and then answers only after
            // the origin outcome deadline (5 s), so the response is
            // lost after admission+execution. Commit -> OutcomeUnknown
            // (08007) with the effect applied exactly once and no
            // automatic resubmission; DryRun -> definite 57P03
            // "forward transport failed" with no effect.
            let executed_units = Arc::new(AtomicUsize::new(0));
            // Rev2 point 11: record each handler's real outcome before
            // the delayed (lost) response, so the commit's issue is
            // verified directly instead of inferred from the counter
            // and the final row alone.
            let handler_outcomes: Arc<std::sync::Mutex<Vec<ForwardOutcome>>> =
                Arc::new(std::sync::Mutex::new(Vec::new()));
            let leader_handler_shared = new_leader_shared.clone();
            let executed_counter = Arc::clone(&executed_units);
            let outcomes_counter = Arc::clone(&handler_outcomes);
            let delaying_handler: opendb_consensus::forward::TlsForwardHandler =
                Arc::new(move |envelope| {
                    let shared = leader_handler_shared.clone();
                    let executed = executed_counter.clone();
                    let outcomes = outcomes_counter.clone();
                    Box::pin(async move {
                        executed.fetch_add(1, Ordering::SeqCst);
                        let outcome = shared.execute_tls_forward_unit(envelope).await;
                        outcomes
                            .lock()
                            .unwrap_or_else(|err| err.into_inner())
                            .push(outcome.clone());
                        tokio::time::sleep(StdDuration::from_secs(6)).await;
                        outcome
                    })
                });
            let delayed_server = Arc::new(TlsForwardServer::new(
                new_leader_id,
                new_leader_rr.peer_tls().expect("new leader peer tls"),
                new_leader_rr
                    .forward_auth_gate()
                    .expect("new leader forward auth gate"),
                delaying_handler,
                StdDuration::from_millis(5_000),
            ));
            let delayed_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind delayed-response ingress");
            let delayed_addr = delayed_listener.local_addr().expect("delayed addr");
            let delayed_task = tokio::spawn(async move {
                let _ = delayed_server.serve_on(delayed_listener).await;
            });
            shareds[regression_follower as usize].configure_tls_forwarding(
                regression_follower,
                delayed_addr.port(),
                StdBTreeMap::from([(new_leader_id, delayed_addr.to_string())]),
            );
            // The real ingress re-checks fleet enforcement on the
            // leader before HelloAck: on gate failure it closes the
            // stream silently, the origin sees NotSent and returns
            // the freshest NotLeader, and dispatch forwards at most
            // once per unit. The follower loop above reconfirms only
            // the follower, so wait (bounded) for the new leader's
            // own fleet before dispatching, as cifix7 did before the
            // retry.
            tokio::time::timeout(StdDuration::from_secs(60), async {
                while !new_leader_rr.peer_fleet_enforced() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("new leader fleet reconfirms before lost-response forwards");
            // Rev2 point 11: the dry-run inserts key 1011, distinct
            // from the commit key 1010 below, so the single surviving
            // row can never be misattributed between the two units.
            let dry_unit = LeaderUnit {
                clock_micros: 123,
                statements: vec![UnitStatement::Sql(
                    "INSERT INTO t_joint VALUES (1011)".to_owned(),
                )],
                expect: Some(Vec::new()),
                mode: UnitMode::DryRun,
                implicit: false,
                limit_results: true,
            };
            let dry_err = regression_session
                .dispatch_unit(&dry_unit, regression_session.unit_deadlines_now())
                .await
                .expect_err("dry-run after-send failure must be definite");
            assert!(
                matches!(&dry_err, OpenDbError::Sql(message) if message.contains("57P03") && message.contains("forward transport failed")),
                "dry-run must keep 57P03 and name the transport failure: {dry_err:?}"
            );
            // Rev1 point 8: the client SQLSTATE comes from the embedded
            // prefix the dispatch produced, never from the generic
            // fallback (restored above: ordinary Sql stays 42601).
            assert_eq!(
                crate::database::embedded_sqlstate(&dry_err).map(|(code, _)| code),
                Some("57P03")
            );
            assert_eq!(crate::database::default_sqlstate(&dry_err), "42601");
            // Rev2 point 11: prove the dry-run had no effect BEFORE the
            // commit is dispatched. Its handler already executed the
            // unit (real outcome recorded: Completed, no log entry),
            // yet neither its key 1011 nor the commit key 1010 exists
            // on the new leader.
            let dry_outcomes_deadline = std::time::Instant::now() + StdDuration::from_secs(30);
            loop {
                let recorded = handler_outcomes
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .len();
                if recorded >= 1 {
                    break;
                }
                assert!(
                    std::time::Instant::now() < dry_outcomes_deadline,
                    "dry-run handler outcome must be recorded before the commit: recorded={recorded}"
                );
                tokio::time::sleep(StdDuration::from_millis(50)).await;
            }
            let dry_outcomes = handler_outcomes
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .clone();
            assert!(
                matches!(dry_outcomes[0], ForwardOutcome::Completed { .. }),
                "dry-run handler outcome must be Completed without a log entry, got {:?}",
                dry_outcomes[0]
            );
            let leader_ids_dry = semantic_ids_of(&new_leader_shared).await;
            assert!(
                leader_ids_dry
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&1011) && !ids.contains(&1010)),
                "dry-run must write nothing on the new leader: {leader_ids_dry:?}"
            );
            let origin_committed_before_loss = shareds[regression_follower as usize]
                .forwarding_status(false, None)
                .expect("origin status before lost commit")
                .origin
                .committed;
            let commit_unit = LeaderUnit::autocommit(
                UnitStatement::Sql("INSERT INTO t_joint VALUES (1010)".to_owned()),
                125,
                false,
            );
            let commit_err = regression_session
                .dispatch_unit(&commit_unit, regression_session.unit_deadlines_now())
                .await
                .expect_err("commit after-send failure must be outcome-unknown");
            assert!(
                matches!(commit_err, OpenDbError::OutcomeUnknown(_)),
                "commit after-send must map to 08007, got {commit_err:?}"
            );
            assert_eq!(crate::database::default_sqlstate(&commit_err), "08007");
            assert_eq!(
                executed_units.load(Ordering::SeqCst),
                2,
                "exactly the dry-run and commit units reached the leader handler"
            );
            // Rev2 point 11: verify the commit's real handler issue, not
            // only the counter and the surviving row — it must be a
            // Committed INSERT 0 1, never a rejection (for example a
            // duplicate key) hidden behind the lost response.
            let commit_outcomes_deadline = std::time::Instant::now() + StdDuration::from_secs(30);
            loop {
                let recorded = handler_outcomes
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .len();
                if recorded >= 2 {
                    break;
                }
                assert!(
                    std::time::Instant::now() < commit_outcomes_deadline,
                    "commit handler outcome must be recorded: recorded={recorded}"
                );
                tokio::time::sleep(StdDuration::from_millis(50)).await;
            }
            let commit_outcomes = handler_outcomes
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .clone();
            assert_eq!(commit_outcomes.len(), 2, "exactly two handler outcomes");
            match &commit_outcomes[1] {
                ForwardOutcome::Committed { results, .. } => assert!(
                    results.iter().any(|result| matches!(
                        result,
                        opendb_consensus::write_unit::ForwardResult::Command { tag }
                            if tag == "INSERT 0 1"
                    )),
                    "lost-response commit must really insert once, got results={results:?}"
                ),
                other => {
                    panic!("lost-response commit handler outcome must be Committed, got {other:?}")
                }
            }
            // Effect verified without resubmission (11i pattern): the
            // commit landed exactly once on the new leader, the origin
            // recorded outcome-unknown without committing, and the
            // executed count stays put — nothing was resubmitted.
            wait_semantic_row_of(
                &new_leader_shared,
                &new_leader_rr,
                1010,
                "new leader semantic row 1010 after lost response",
            )
            .await;
            let origin_after_loss = shareds[regression_follower as usize]
                .forwarding_status(false, None)
                .expect("origin status after lost response");
            assert_eq!(
                origin_after_loss.origin.outcome_unknown, 1,
                "exactly one outcome-unknown for the lost commit response"
            );
            assert_eq!(
                origin_after_loss.origin.committed, origin_committed_before_loss,
                "lost response must not record a second commit"
            );
            tokio::time::sleep(StdDuration::from_secs(1)).await;
            assert_eq!(
                executed_units.load(Ordering::SeqCst),
                2,
                "no automatic resubmission after 08007"
            );
            delayed_task.abort();

            // Reconciliation after the lost response is a read, never a
            // blind resubmission (rev1 point 6): row 1010 is already
            // applied exactly once; prove the same applied position and
            // semantic row on every surviving replica (rev1 point 5).
            let retry_target = applied_index_of(&new_leader_rr).await;
            assert!(
                retry_target > 0,
                "new leader applied the lost-response write"
            );
            for (idx, rr) in rrs.iter().enumerate() {
                if idx as u64 == leader_id {
                    continue;
                }
                wait_applied_of(
                    rr,
                    retry_target,
                    &format!("survivor {idx} applies lost-response 1010"),
                )
                .await;
                wait_semantic_row_of(
                    &shareds[idx],
                    rr,
                    1010,
                    &format!("survivor {idx} semantic row 1010 exactly once"),
                )
                .await;
            }
            wait_applied_of(&rr99, retry_target, "learner 99 applies lost-response 1010").await;
            wait_semantic_row_of(
                &shared99,
                &rr99,
                1010,
                "learner 99 semantic row 1010 exactly once",
            )
            .await;
            wait_semantic_row_of(
                &new_leader_shared,
                &new_leader_rr,
                1010,
                "new leader semantic row 1010 exactly once",
            )
            .await;

            for task in &fwd_tasks {
                task.abort();
            }
            fwd_task2.abort();
            t99.abort();
            for task in serve_tasks.into_iter().flatten() {
                task.abort();
            }
            for srv in srvs {
                let _ = srv.shutdown().await;
            }
            let _ = srv99.shutdown().await;
        }

        #[tokio::test]
        async fn tls_forwarding_single_forward_guard_hint_and_57p03_classification() {
            // Review r1 P0-2: verifies SingleForwardGuard prevents re-forwarding
            // the same write on pre-dispatch 57P03, non-pre-dispatch 57P03 is not
            // retried, and NotSent preserves the freshest leader hint.
            struct AlwaysOkGate;
            impl ForwardAuthGate for AlwaysOkGate {
                fn peer_fleet_enforced(&self) -> bool {
                    true
                }
                fn is_leader(&self) -> bool {
                    true
                }
                fn is_effective_member(&self, _: u64) -> bool {
                    true
                }
            }
            let dir0 = tempfile::tempdir().expect("dir0");
            let dir1 = tempfile::tempdir().expect("dir1");
            let addrs = vec![
                (0_u64, "127.0.0.1:17400".to_owned()),
                (1_u64, "127.0.0.1:17401".to_owned()),
            ];
            let rt0 = build_cluster_tls_runtime(dir0.path(), 0, &addrs, true);
            let rt1 = build_cluster_tls_runtime(dir1.path(), 1, &addrs, true);
            let pre_dispatch_flag = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let hits = Arc::new(AtomicUsize::new(0));

            // Build a 2-node cluster so the follower genuinely has a live peer_tls() +
            // peer_fleet_enforced() + NotLeader{leader_id: Some(0)} from check_proposal_leader().
            let fdir0 = tempfile::tempdir().expect("fdir0");
            let fdir1 = tempfile::tempdir().expect("fdir1");
            let fl0 = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind fl0");
            let fl1 = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind fl1");
            let fa0 = fl0.local_addr().expect("fa0");
            let fa1 = fl1.local_addr().expect("fa1");
            drop(fl0);
            drop(fl1);
            let faddrs = vec![(0_u64, fa0.to_string()), (1_u64, fa1.to_string())];
            let frt0 = build_cluster_tls_runtime(fdir0.path(), 0, &faddrs, false);
            let frt1 = build_cluster_tls_runtime(fdir1.path(), 1, &faddrs, false);
            let fpeers = vec![
                RootRangePeer {
                    node_id: 0,
                    addr: fa0.to_string(),
                },
                RootRangePeer {
                    node_id: 1,
                    addr: fa1.to_string(),
                },
            ];
            let (frr0, fsrv0) = RootRange::new_raft_backed_with_peer_tls(
                fdir0.path(),
                0,
                fpeers.clone(),
                opendb_storage::wal_writer::WalCommitDelay::default(),
                SnapshotConfig::default_for_build(),
                Arc::clone(&frt0),
            )
            .await
            .expect("frr0");
            let (frr1, fsrv1) = RootRange::new_raft_backed_with_peer_tls(
                fdir1.path(),
                1,
                fpeers,
                opendb_storage::wal_writer::WalCommitDelay::default(),
                SnapshotConfig::default_for_build(),
                Arc::clone(&frt1),
            )
            .await
            .expect("frr1");
            let s0 = fsrv0.clone();
            let s1 = fsrv1.clone();
            let t0 = tokio::spawn(async move {
                let _ = s0.serve(fa0).await;
            });
            let t1 = tokio::spawn(async move {
                let _ = s1.serve(fa1).await;
            });
            fsrv0.initialize_cluster().await.expect("init");
            let leader_id = tokio::time::timeout(StdDuration::from_secs(15), async {
                loop {
                    if let Some(id) = frr0.raft_status().await.and_then(|s| s.leader_id) {
                        break id;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("leader");
            tokio::time::timeout(StdDuration::from_secs(15), async {
                while !(frr0.peer_fleet_enforced() && frr1.peer_fleet_enforced()) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("fleet confirmed");
            let (follower_id, follower_rr) = if leader_id == 0 {
                (1_u64, frr1)
            } else {
                (0_u64, frr0)
            };
            let (srv_rt, srv_id) = (
                if leader_id == 0 {
                    Arc::clone(&rt0)
                } else {
                    Arc::clone(&rt1)
                },
                leader_id,
            );
            let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind2");
            let fwd_addr2 = listener2.local_addr().expect("addr2");
            let pre_h2 = Arc::clone(&pre_dispatch_flag);
            let hits_h2 = Arc::clone(&hits);
            let server2 = Arc::new(TlsForwardServer::new(
                srv_id,
                srv_rt,
                Arc::new(AlwaysOkGate),
                Arc::new(move |_| {
                    let pre = pre_h2.load(Ordering::SeqCst);
                    let hits_h = Arc::clone(&hits_h2);
                    Box::pin(async move {
                        hits_h.fetch_add(1, Ordering::SeqCst);
                        ForwardOutcome::Rejected {
                            sqlstate: "57P03".to_owned(),
                            message: if pre {
                                "pre-dispatch busy".to_owned()
                            } else {
                                "forward submission deadline expired after prepare".to_owned()
                            },
                            hint: Some("leader hint".to_owned()),
                            statement_index: None,
                            pre_dispatch: pre,
                        }
                    })
                }),
                StdDuration::from_secs(5),
            ));
            let task2 = tokio::spawn(async move {
                let _ = server2.serve_on(listener2).await;
            });

            let fshared = SharedDatabase::open_with_root_range(follower_rr)
                .await
                .expect("fshared");
            assert!(fshared.root_range.raft_bootstrap_pending());
            fshared.configure_tls_forwarding(
                follower_id,
                fwd_addr2.port(),
                StdBTreeMap::from([(leader_id, fwd_addr2.to_string())]),
            );
            fshared.configure_write_deadline(5_000);
            fshared.configure_not_leader_retry(400);
            let mut session = Session::open(fshared.clone()).await.expect("session");
            let unit = LeaderUnit::autocommit(
                UnitStatement::Sql("INSERT INTO t VALUES (1)".to_owned()),
                123,
                false,
            );

            // Subcase A: pre_dispatch=true 57P03 -> SingleForwardGuard prevents second forward
            // and returns the freshest NotLeader hint.
            pre_dispatch_flag.store(true, Ordering::SeqCst);
            hits.store(0, Ordering::SeqCst);
            let err_a = session
                .dispatch_unit(&unit, session.unit_deadlines_now())
                .await
                .expect_err("SingleForwardGuard stops second forward and preserves NotLeader");
            assert_eq!(hits.load(Ordering::SeqCst), 1);
            assert!(
                matches!(err_a, OpenDbError::NotLeader { leader_id: Some(id), .. } if id == leader_id),
                "expected freshest NotLeader hint for {leader_id}, got {err_a:?}"
            );

            // Subcase B: pre_dispatch=false 57P03 -> returned immediately without retry.
            pre_dispatch_flag.store(false, Ordering::SeqCst);
            hits.store(0, Ordering::SeqCst);
            let out_b = session
                .dispatch_unit(&unit, session.unit_deadlines_now())
                .await
                .expect("non-pre-dispatch 57P03 returned as definite outcome");
            assert_eq!(hits.load(Ordering::SeqCst), 1);
            assert!(
                matches!(
                    out_b,
                    ForwardOutcome::Rejected {
                        ref sqlstate,
                        pre_dispatch: false,
                        ..
                    } if sqlstate == "57P03"
                ),
                "unexpected outcome: {out_b:?}"
            );

            // Subcase C: NotSent (unreachable port) -> preserves freshest NotLeader hint.
            let dead = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind dead");
            let dead_addr = dead.local_addr().expect("dead addr");
            drop(dead);
            fshared.configure_tls_forwarding(
                follower_id,
                dead_addr.port(),
                StdBTreeMap::from([(leader_id, dead_addr.to_string())]),
            );
            let err_c = session
                .dispatch_unit(&unit, session.unit_deadlines_now())
                .await
                .expect_err("NotSent must return freshest NotLeader hint");
            assert!(
                matches!(err_c, OpenDbError::NotLeader { leader_id: Some(id), .. } if id == leader_id),
                "expected freshest NotLeader hint for {leader_id}, got {err_c:?}"
            );

            task2.abort();
            t0.abort();
            t1.abort();
            let _ = fsrv0.shutdown().await;
            let _ = fsrv1.shutdown().await;
        }

        #[tokio::test]
        async fn execute_tls_forward_unit_checks_cutoff_before_begin_proposal_and_uses_single_clock()
         {
            // Review r1 P0-3: hold the proposal lane so begin_proposal_until would block,
            // then prove expired cutoff and suspend are rejected immediately with
            // pre_dispatch=true using the single anchor clock domain.
            let (_dir, rr, shared, srv) = start_confirmed_one_node().await;
            let _held_lane = rr
                .begin_proposal(StdDuration::from_secs(10))
                .await
                .expect("hold proposal lane");
            let rt = rr.peer_tls().expect("peer tls");
            let stream_auth = opendb_consensus::peer_tls::TlsStreamAuth {
                peer: opendb_consensus::peer_tls::PeerIdentity {
                    cluster: CLUSTER.to_owned(),
                    node_id: 0,
                },
                channel: opendb_consensus::peer_tls::PeerChannel::Forward,
                material_generation: rt.material_generation(),
                earliest_not_after_unix_secs: (T0 as i64) + 86_400,
            };

            // Case 1: VirtualClock already past submission_cutoff, even though
            // envelope.submission_deadline is far in the future.
            let clock = TestVirtualClock::new(StdDuration::from_secs(10));
            let suspend_guard = SuspendGuard::capture(&*clock);
            let env = TlsForwardEnvelope {
                envelope: opendb_consensus::forward::ForwardEnvelope {
                    origin_node_id: 0,
                    clock_micros: 123,
                    mode: UnitMode::Commit,
                    statements: vec![opendb_consensus::write_unit::ForwardStatement::Sql(
                        "SELECT 1".to_owned(),
                    )],
                    expect: None,
                    implicit: false,
                    submission_deadline: Instant::now() + StdDuration::from_secs(60),
                    outcome_deadline: Instant::now() + StdDuration::from_secs(60),
                },
                clock: Arc::clone(&clock) as Arc<dyn MonotonicClock>,
                suspend_guard,
                submission_cutoff: StdDuration::from_secs(5),
                outcome_cutoff: StdDuration::from_secs(15),
                stream_auth: stream_auth.clone(),
            };
            let out = tokio::time::timeout(
                StdDuration::from_millis(200),
                shared.execute_tls_forward_unit(env),
            )
            .await
            .expect("cutoff check must NOT wait for held proposal lane");
            assert!(
                matches!(
                    out,
                    ForwardOutcome::Rejected {
                        ref sqlstate,
                        pre_dispatch: true,
                        ..
                    } if sqlstate == "57P03"
                ),
                "unexpected outcome: {out:?}"
            );

            // Case 2: execute_leader_unit_with_guard directly with suspended clock
            // while proposal lane is held.
            let clock2 = TestVirtualClock::new(StdDuration::ZERO);
            let suspend_guard2 = SuspendGuard::capture(&*clock2);
            clock2.trigger_suspend();
            let guard = opendb_consensus::root_range::ForwardSubmissionGuard {
                clock: clock2,
                suspend_guard: suspend_guard2,
                submission_cutoff: StdDuration::from_secs(30),
                require_fleet_enforced: true,
            };
            let unit =
                LeaderUnit::autocommit(UnitStatement::Sql("SELECT 1".to_owned()), 123, false);
            let deadlines = UnitDeadlines {
                started: Instant::now(),
                submission: Instant::now() + StdDuration::from_secs(60),
                outcome: Instant::now() + StdDuration::from_secs(60),
                retry: StdDuration::ZERO,
            };
            let out2 = tokio::time::timeout(
                StdDuration::from_millis(200),
                shared.execute_leader_unit_with_guard(&unit, deadlines, Some(guard)),
            )
            .await
            .expect("suspend check must run BEFORE begin_proposal_until");
            assert!(
                matches!(
                    out2,
                    ForwardOutcome::Rejected {
                        ref sqlstate,
                        pre_dispatch: true,
                        ..
                    } if sqlstate == "57P03"
                ),
                "unexpected outcome: {out2:?}"
            );

            drop(_held_lane);
            srv.shutdown().await.expect("shutdown");
        }
    }
}
