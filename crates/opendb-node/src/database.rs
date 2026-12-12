use crate::pgwire::CopyLimits;
use opendb_common::{OpenDbError, OpenDbResult, RangeId};
use opendb_consensus::commit_worker::CommitWorker;
use opendb_consensus::root_range::{RootRange, RootRangeCommand, RootRangePeerServer};
use opendb_sql::{
    ast::{CopyBinding, QueryResult, Statement},
    executor::{CopyCommitGuard, PreparedQuery, RouteIntent, SqlEngine},
};
use opendb_storage::{
    commit_stream::{ColumnType, CommitRecord, Mutation, RangeMerge, RangeSplit},
    range_catalog::{RangeCatalog, RangeDescriptor},
};
use std::sync::Arc;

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
    /// Phase E.2 (2026-05-24) — funnel all autocommit / batch writes
    /// through a single tokio task that drains the queue, validates,
    /// and coalesces fsync across concurrent clients. Falls back to
    /// `root_range.apply_committed*` directly only for the raft path
    /// (which has its own consensus serialization).
    commit_worker: CommitWorker,
    /// The node's single write serialisation point. Every durable append a
    /// client can trigger — autocommit statements, `DO` batches, transaction
    /// COMMIT and admin split/merge — takes this lock, re-derives the next
    /// `tx_id` from the canonical commit stream while holding it, and hands
    /// the already-numbered records to the commit worker *before* releasing it.
    ///
    /// Without it two sessions sitting on the same WAL tail stamp the same
    /// `tx_id` and the loser aborts a valid transaction (the worker rejects
    /// the batch on the "strictly increasing tx_id" replay invariant). With
    /// it, ids are allocated and records are queued in one atomic step, so
    /// concurrent writers coalesce into a single commit-worker round instead
    /// of colliding, and each record is validated against the tail it is
    /// actually appended to.
    write_sequencer: Arc<tokio::sync::Mutex<()>>,
    peer_server: Option<Arc<RootRangePeerServer>>,
    /// Test-only switch that makes the next durable append land a record the
    /// SQL projection cannot rebuild. Lets the tests drive the post-durability
    /// failure path (a record that reached the WAL but cannot be replayed into
    /// a session's engine) without a fault-injection layer in storage.
    #[cfg(test)]
    fail_next_projection: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Debug)]
pub struct Database {
    shared: SharedDatabase,
    engine: SqlEngine,
    range_catalog: RangeCatalog,
    last_replayed_wal_len: u64,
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
    range_catalog: RangeCatalog,
    wal_len: u64,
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

impl RangeCatalogStatusSnapshot {
    fn from_replayed_records(records: &[CommitRecord]) -> Self {
        let mut last_split_tx_id = None;
        let mut last_merge_tx_id = None;
        for record in records {
            for mutation in &record.mutations {
                match mutation {
                    Mutation::SplitRange { .. } => {
                        last_split_tx_id = Some(record.tx_id.0);
                    }
                    Mutation::MergeRanges { .. } => {
                        last_merge_tx_id = Some(record.tx_id.0);
                    }
                    _ => {}
                }
            }
        }
        let catalog = RangeCatalog::rebuild(records).unwrap_or_default();
        Self {
            active_range_count: catalog.active_range_ids().len(),
            last_split_tx_id,
            last_merge_tx_id,
        }
    }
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
        let commit_worker = CommitWorker::spawn(Arc::clone(&root_range));
        Ok(Self {
            root_range,
            commit_worker,
            write_sequencer: Arc::new(tokio::sync::Mutex::new(())),
            peer_server,
            #[cfg(test)]
            fail_next_projection: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }

    pub fn root_range(&self) -> &Arc<RootRange> {
        &self.root_range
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
        let _sequencer = self.write_sequencer.lock().await;
        let batch = if renumber {
            let base = self.durable_tail_tx_id().await?;
            records
                .into_iter()
                .enumerate()
                .map(|(offset, record)| renumber_record(record, base + 1 + offset as u64))
                .collect()
        } else {
            records
        };
        self.commit_worker.commit(batch).await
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
        let _sequencer = self.write_sequencer.lock().await;
        let (durable, _) = self.root_range.replay_with_wal_len().await?;
        let base = durable
            .last()
            .map(|record| record.tx_id.0)
            .unwrap_or_default();
        let batch: Vec<CommitRecord> = records
            .into_iter()
            .enumerate()
            .map(|(offset, record)| renumber_record(record, base + 1 + offset as u64))
            .collect();
        let mut canonical = SqlEngine::from_commits(durable)?;
        canonical.validate_copy_commits(&batch, &guards)?;
        self.commit_worker.commit(batch).await
    }

    /// Submit one consensus-routed metadata command with a tx id allocated
    /// against the live WAL tail under the write sequencer. Same serialisation
    /// point as every other append, so a concurrent `CREATE TABLE` or admin
    /// split cannot take the id this command is about to stamp.
    async fn submit_renumbered(&self, mutations: Vec<Mutation>) -> OpenDbResult<u64> {
        let _sequencer = self.write_sequencer.lock().await;
        let base = self.durable_tail_tx_id().await?;
        let tx_id = base + 1;
        let record = CommitRecord::new(
            opendb_common::TransactionId(tx_id),
            opendb_common::LogicalTimestamp(tx_id),
            mutations,
        );
        self.root_range.submit(RootRangeCommand { record }).await?;
        Ok(tx_id)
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

    /// Builds a session-local `Database` projection (engine + range catalog)
    /// over shared storage. The projection is rebuilt from the commit stream at
    /// attach time; later appends are picked up by `refresh_engine_from_wal`.
    pub async fn attach(shared: SharedDatabase) -> OpenDbResult<Self> {
        let (records, last_replayed_wal_len) = shared.root_range.replay_with_wal_len().await?;
        let range_catalog = RangeCatalog::rebuild(&records)?;
        let engine = SqlEngine::from_commits(records)?;

        Ok(Self {
            shared,
            engine,
            range_catalog,
            last_replayed_wal_len,
            last_copy_guard: None,
            #[cfg(test)]
            refresh_engine_from_wal_replay_count: 0,
        })
    }

    pub async fn execute(&mut self, statement: Statement) -> OpenDbResult<QueryResult> {
        Box::pin(self.execute_with_refresh(statement, true)).await
    }

    /// Execute a statement inside an open transaction. The caller owns the
    /// transaction buffer, so the engine refresh is skipped: replaying the WAL
    /// would discard the in-memory mutations this transaction has not flushed
    /// yet. Returns the commit records produced (empty for reads), which the
    /// caller keeps until COMMIT.
    pub async fn execute_in_transaction(
        &mut self,
        statement: Statement,
    ) -> OpenDbResult<(QueryResult, Vec<CommitRecord>)> {
        let mut records = Vec::new();
        let result =
            Box::pin(self.execute_with_refresh_and_sink(statement, false, true, &mut records))
                .await?;
        Ok((result, records))
    }

    /// Resolves the columns (name and type) a `COPY ... FROM STDIN` will fill,
    /// so the wire layer can answer `CopyInResponse` before the payload arrives. `refresh`
    /// follows the same rule as the execute paths: a session with an open
    /// transaction must not replay the WAL, which would discard the in-memory
    /// mutations it has not flushed yet.
    pub async fn copy_target_layout(
        &mut self,
        statement: &Statement,
        refresh: bool,
    ) -> OpenDbResult<Vec<(String, ColumnType)>> {
        if refresh {
            self.refresh_engine_from_wal().await?;
        }
        self.engine.copy_target_layout(statement)
    }

    async fn execute_with_refresh(
        &mut self,
        statement: Statement,
        refresh_before_execute: bool,
    ) -> OpenDbResult<QueryResult> {
        let mut records = Vec::new();
        Box::pin(self.execute_with_refresh_and_sink(
            statement,
            refresh_before_execute,
            false,
            &mut records,
        ))
        .await
    }

    async fn execute_with_refresh_and_sink(
        &mut self,
        statement: Statement,
        refresh_before_execute: bool,
        buffered: bool,
        produced_records: &mut Vec<CommitRecord>,
    ) -> OpenDbResult<QueryResult> {
        // Records may arrive on this replica via OpenRaft replication
        // (`apply_to_state_machine` → `root_range.apply_committed`) without
        // ever going through `Database::execute`. Refresh the SQL engine from
        // the canonical commit stream before every query so that the engine
        // never lags behind the WAL — required for a follower that just won an
        // election to be able to read records the previous leader committed.
        // B.4: sessions with an open transaction call
        // `execute_in_transaction`, which never refreshes.
        if refresh_before_execute {
            self.refresh_engine_from_wal().await?;
        }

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

        if let Statement::DoBlock {
            inner,
            swallow_duplicate,
        } = statement
        {
            // Sprint 21 (group-commit fast path): when the DoBlock is a
            // multi-row INSERT VALUES exploded by parser.rs into N
            // Statement::Insert (shape produced at parser.rs:1163-1178) and
            // we're in autocommit, batch all rows into a single WAL fsync.
            // This matches PG's multi-row INSERT atomicity (all rows or
            // none) and removes the per-row fsync/lock/validate cost that
            // the 2026-05-21 timing breakdown showed dominating the seed.
            let try_batch_fast_path = !swallow_duplicate
                && !buffered
                && inner.len() >= 2
                && inner.iter().all(|s| matches!(s, Statement::Insert { .. }));
            if try_batch_fast_path {
                self.ensure_leader_for_client_query().await?;
                // The whole batch is one unit: if any row cannot be applied the
                // ones before it must not survive in the projection, and none of
                // them may reach the WAL.
                let checkpoint = self.transaction_opener();
                let mut records: Vec<CommitRecord> = Vec::with_capacity(inner.len());
                for inner_statement in inner {
                    let prepared = match self.engine.prepare(inner_statement) {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            self.restore_opener(checkpoint);
                            return Err(error);
                        }
                    };
                    match prepared {
                        PreparedQuery::Write {
                            mut record, route, ..
                        } => {
                            record.range_id = match self.resolve_route(&route) {
                                Ok(range_id) => range_id,
                                Err(error) => {
                                    self.restore_opener(checkpoint);
                                    return Err(error);
                                }
                            };
                            // Apply to engine first so the next prepare in
                            // the batch sees prior rows (intra-batch FK
                            // semantics match the per-row path).
                            if let Err(error) = self.engine.apply_committed(record.clone()) {
                                self.restore_opener(checkpoint);
                                return Err(error);
                            }
                            records.push(record);
                        }
                        PreparedQuery::Read { .. } => {
                            unreachable!("Statement::Insert always plans to PreparedQuery::Write")
                        }
                    }
                }
                // Phase E.2 (2026-05-24): route the local-path batch
                // through the commit worker so this DoBlock's records
                // can coalesce with whatever other autocommit clients
                // pushed in parallel — the worker drains its queue and
                // fsyncs once per round across all senders. The sequencer
                // renumbers the batch against the live tail, so concurrent
                // batches cannot collide on a tx id.
                if let Err(error) = self.shared.append(records, true).await {
                    self.restore_opener(checkpoint);
                    return Err(error);
                }
                // The round may have carried sibling records too, and the
                // renumber above may have shifted this batch's own ids: take
                // the durable stream back rather than assume what landed. The
                // batch is durable at this point, so a refresh failure must not
                // be reported as a failed write — it only costs the projection,
                // which the next statement replays.
                if let Err(error) = self.rebuild_engine_from_wal().await {
                    tracing::warn!(
                        ?error,
                        "refreshing the session view after a DO batch failed; forcing a replay"
                    );
                    self.invalidate_replay_watermark();
                }
                return Ok(QueryResult::Command {
                    tag: "DO".to_owned(),
                });
            }
            // A DO block is atomic in both modes. The block's records are
            // collected first and either flushed as one batch (autocommit) or
            // handed to the transaction buffer (`buffered`); a statement failing
            // halfway through therefore leaves neither the WAL nor the engine
            // with the rows its predecessors produced.
            let checkpoint = self.transaction_opener();
            let sink_len = produced_records.len();
            let mut block_records: Vec<CommitRecord> = Vec::new();
            for inner_statement in inner {
                match Box::pin(self.execute_with_refresh_and_sink(
                    inner_statement,
                    false,
                    // Nothing is durable until the whole block succeeded, so the
                    // inner statements always take the in-memory path.
                    true,
                    &mut block_records,
                ))
                .await
                {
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
            if buffered {
                produced_records.append(&mut block_records);
                return Ok(QueryResult::Command {
                    tag: "DO".to_owned(),
                });
            }
            // Autocommit: one durable batch for the whole block, so a crash or
            // a storage error cannot leave half of it committed.
            if !block_records.is_empty() {
                if let Err(error) = self.shared.append(block_records, true).await {
                    self.restore_opener(checkpoint);
                    return Err(error);
                }
                // The round may have carried sibling records and the renumber
                // shifted this block's ids: take the durable stream back. The
                // batch is durable, so a refresh failure only costs the
                // projection and must not be reported as a failed block.
                if let Err(error) = self.rebuild_engine_from_wal().await {
                    tracing::warn!(
                        ?error,
                        "refreshing the session view after a DO block failed; forcing a replay"
                    );
                    self.invalidate_replay_watermark();
                }
            }
            produced_records.truncate(sink_len);
            return Ok(QueryResult::Command {
                tag: "DO".to_owned(),
            });
        }

        if statement.is_read() {
            self.ensure_leader_for_client_query().await?;
        }

        match self.engine.prepare(statement)? {
            PreparedQuery::Read { result, route } => {
                let _target_range_id = self.resolve_route(&route)?;
                Ok(result)
            }
            PreparedQuery::Write {
                mut record,
                tag,
                route,
                returning_result,
                copy_guard,
            } => {
                self.ensure_leader_for_client_query().await?;
                record.range_id = self.resolve_route(&route)?;
                self.last_copy_guard = copy_guard;
                let record = self.apply_write(record, buffered).await?;
                produced_records.push(record);
                if let Some(rows) = returning_result {
                    Ok(rows)
                } else {
                    Ok(QueryResult::Command { tag })
                }
            }
        }
    }

    /// Applies a prepared write record.
    ///
    /// Autocommit (`buffered == false`) sends it through the Phase E.2 commit
    /// worker so it can coalesce with concurrent clients into one fsync. A
    /// transaction (`buffered == true`) only applies it in memory and hands it
    /// back: the caller keeps it until COMMIT, and COMMIT assigns its tx id.
    async fn apply_write(
        &mut self,
        record: CommitRecord,
        buffered: bool,
    ) -> OpenDbResult<CommitRecord> {
        if buffered {
            self.engine.apply_committed(record.clone())?;
            return Ok(record);
        }
        // (Autocommit only: a transaction's guard stays in `last_copy_guard`
        // for `Session`, which flushes it with the batch at COMMIT.)
        // Renumbered against the live tail under the write sequencer, so this
        // record cannot collide with a sibling's.
        match self.last_copy_guard.take() {
            Some(guard) => {
                self.shared
                    .append_guarded(vec![record], vec![(0, guard)])
                    .await?
            }
            None => self.shared.append(vec![record], true).await?,
        };
        // The worker's round may have carried sibling records as well, and the
        // id this session prepared with may have shifted: re-derive the view
        // from the durable stream instead of assuming what landed.
        self.rebuild_engine_from_wal().await?;
        let committed =
            self.engine.commits().last().cloned().ok_or_else(|| {
                OpenDbError::Storage("autocommit append landed no record".to_owned())
            })?;
        Ok(committed)
    }

    pub async fn propose_range_split(
        &mut self,
        request: ProposedRangeSplit,
    ) -> OpenDbResult<RangeSplitProposalResult> {
        self.refresh_engine_from_wal().await?;
        self.ensure_leader_for_client_query().await?;

        let source = self
            .range_catalog
            .descriptor(request.source_range_id)
            .cloned()
            .ok_or_else(|| {
                OpenDbError::InvalidInput(format!(
                    "split source range {:?} does not exist",
                    request.source_range_id
                ))
            })?;
        if !self
            .range_catalog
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
            .unwrap_or_else(|| self.range_catalog.allocate_range_id());
        let right_range_id = request.right_range_id.unwrap_or_else(|| {
            let next_after_left = RangeId(left_range_id.0 + 1);
            let allocated = self.range_catalog.allocate_range_id();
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

        let tx_id = self
            .shared
            .submit_renumbered(vec![Mutation::SplitRange { split }])
            .await?;
        self.rebuild_engine_from_wal().await?;

        Ok(RangeSplitProposalResult {
            left_range_id,
            right_range_id,
            tx_id,
        })
    }

    pub async fn propose_range_merge(
        &mut self,
        request: ProposedRangeMerge,
    ) -> OpenDbResult<RangeMergeProposalResult> {
        self.refresh_engine_from_wal().await?;
        self.ensure_leader_for_client_query().await?;

        if request.source_range_ids.len() < 2 {
            return Err(OpenDbError::InvalidInput(
                "range merge requires at least two source ranges".to_string(),
            ));
        }
        let mut source_descriptors = Vec::with_capacity(request.source_range_ids.len());
        for source_range_id in &request.source_range_ids {
            let descriptor = self
                .range_catalog
                .descriptor(*source_range_id)
                .cloned()
                .ok_or_else(|| {
                    OpenDbError::InvalidInput(format!(
                        "merge source range {:?} does not exist",
                        source_range_id
                    ))
                })?;
            if !self
                .range_catalog
                .active_range_ids()
                .contains(source_range_id)
            {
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
            .unwrap_or_else(|| self.range_catalog.allocate_range_id());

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

        let tx_id = self
            .shared
            .submit_renumbered(vec![Mutation::MergeRanges { merge }])
            .await?;
        self.rebuild_engine_from_wal().await?;

        Ok(RangeMergeProposalResult {
            merged_range_id,
            tx_id,
        })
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
        let wal_len = self.shared.root_range.wal_byte_len().await?;
        if wal_len == self.last_replayed_wal_len {
            return Ok(());
        }
        self.rebuild_engine_from_wal().await
    }

    async fn rebuild_engine_from_wal(&mut self) -> OpenDbResult<()> {
        #[cfg(test)]
        {
            self.refresh_engine_from_wal_replay_count += 1;
        }
        let (records, wal_len) = self.shared.root_range.replay_with_wal_len().await?;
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
        self.range_catalog = RangeCatalog::rebuild(&records)?;
        self.engine = SqlEngine::from_commits(records)?;
        self.last_replayed_wal_len = wal_len;
        Ok(())
    }

    /// Forces the next `refresh_engine_from_wal` to replay the whole stream.
    /// Used when a projection update failed partway: the watermark can no
    /// longer be trusted to describe what `engine` holds.
    fn invalidate_replay_watermark(&mut self) {
        self.last_replayed_wal_len = 0;
    }

    /// Engine state captured when the transaction's first statement opened, so
    /// a ROLLBACK (or a COMMIT that never reached the WAL) can undo the
    /// transaction's in-memory mutations.
    fn transaction_opener(&self) -> OpenerSnapshot {
        OpenerSnapshot {
            engine: self.engine.clone(),
            range_catalog: self.range_catalog.clone(),
            wal_len: self.last_replayed_wal_len,
        }
    }

    /// Restores the three replay fields together. They are one invariant: the
    /// projection in `engine`/`range_catalog` always describes the WAL prefix
    /// `last_replayed_wal_len` bytes long. Restoring only the projection left
    /// `last_replayed_wal_len` ahead of it, so `refresh_engine_from_wal` skipped
    /// every later replay and everything committed in between disappeared from
    /// the session.
    fn restore_opener(&mut self, opener: OpenerSnapshot) {
        self.engine = opener.engine;
        self.range_catalog = opener.range_catalog;
        self.last_replayed_wal_len = opener.wal_len;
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
    ) -> OpenDbResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        if guards.is_empty() {
            return self.shared.append(records, true).await.map(|_| ());
        }
        self.shared
            .append_guarded(records, guards)
            .await
            .map(|_| ())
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
            Some(peer_server) => peer_server.ensure_leader().await,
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
    /// Set by any error inside the transaction. Like PostgreSQL, a failed
    /// transaction refuses every statement but ROLLBACK (and COMMIT, which
    /// then rolls back) with `25P02`, and ReadyForQuery reports status `E`.
    failed: bool,
}

impl Session {
    pub async fn open(shared: SharedDatabase) -> OpenDbResult<Self> {
        Ok(Self {
            database: Database::attach(shared).await?,
            transaction: None,
        })
    }

    /// Opens a session on a root range it bootstraps itself. Callers that
    /// already hold a `SharedDatabase` (every listener in `main`) use `open`
    /// instead so the durable state is opened once per node.
    #[cfg(test)]
    pub async fn open_with_root_range(root_range: Arc<RootRange>) -> OpenDbResult<Self> {
        Self::open(SharedDatabase::open_with_root_range(root_range).await?).await
    }

    pub async fn execute(&mut self, statement: Statement) -> OpenDbResult<QueryResult> {
        match &statement {
            Statement::Begin => return self.begin_transaction().await,
            Statement::Commit => return self.commit_transaction().await,
            Statement::Rollback => return self.rollback_transaction().await,
            _ => {}
        }
        if self.transaction.is_none() {
            return self.database.execute(statement).await;
        }
        if self.transaction_status() == b'E' {
            return Err(transaction_aborted_error());
        }
        // A failed COPY aborts the block, as in PostgreSQL. Other statements keep
        // this engine's statement-level policy: a rejected statement leaves no
        // trace and does not cost the open transaction. Aborting on every error
        // is one condition away (the failed state, 25P02 and status `E` are
        // generic) but is a wider behaviour change than the COPY review asked
        // for, so it is left to an owner decision.
        let is_copy = matches!(statement, Statement::CopyFromStdin { .. });
        let result = self.execute_in_open_transaction(statement).await;
        if is_copy && result.is_err() {
            self.fail_transaction();
        }
        result
    }

    async fn execute_in_open_transaction(
        &mut self,
        statement: Statement,
    ) -> OpenDbResult<QueryResult> {
        self.open_transaction_view().await?;
        self.database.last_copy_guard = None;
        let (result, mut records) = self.database.execute_in_transaction(statement).await?;
        let guard = self.database.last_copy_guard.take();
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

    /// One resync per transaction, at its first statement: replay the commit
    /// stream so mutations a sibling session committed between BEGIN and now
    /// are visible. The view captured here is also the rollback point, so a
    /// ROLLBACK puts the session back on a WAL offset it has really replayed.
    /// COPY goes through here too, so it never resolves its target on a stale
    /// projection.
    async fn open_transaction_view(&mut self) -> OpenDbResult<()> {
        if let Some(buffer) = self.transaction.as_mut()
            && buffer.opener.is_none()
        {
            self.database.refresh_engine_from_wal().await?;
            buffer.opener = Some(self.database.transaction_opener());
        }
        Ok(())
    }

    /// ReadyForQuery status byte: `I` outside a transaction, `T` inside one,
    /// `E` inside one that already failed.
    pub fn transaction_status(&self) -> u8 {
        match &self.transaction {
            None => b'I',
            Some(buffer) if buffer.failed => b'E',
            Some(_) => b'T',
        }
    }

    /// Marks the open transaction (if any) as failed. The wire layer calls this
    /// for COPY failures the session never saw, such as a COPY that broke off
    /// mid-stream.
    pub fn fail_transaction(&mut self) {
        if let Some(buffer) = self.transaction.as_mut() {
            buffer.failed = true;
        }
    }

    /// Starts a `COPY ... FROM STDIN`: resolves the target against the same view
    /// the data will be applied to (the transaction's first-statement refresh
    /// included), pins the announced layout, the table generation and the row
    /// and decoded-byte bounds to the statement, and returns it with the
    /// column count `CopyInResponse` reports. The decoded budget is the raw
    /// byte limit: decoded charge (contents plus per-field overhead) is bound
    /// by the same `OPENDB_COPY_MAX_BYTES` value. An unknown table is refused
    /// with 42P01 instead of failing mid-stream, and a failed transaction
    /// refuses the COPY with 25P02 like any other statement.
    pub async fn begin_copy(
        &mut self,
        statement: Statement,
        copy_limits: CopyLimits,
    ) -> OpenDbResult<(Statement, usize)> {
        let in_transaction = self.transaction.is_some();
        if in_transaction {
            if self.transaction_status() == b'E' {
                return Err(transaction_aborted_error());
            }
            if let Err(error) = self.open_transaction_view().await {
                self.fail_transaction();
                return Err(error);
            }
        }
        match self
            .database
            .copy_target_layout(&statement, !in_transaction)
            .await
        {
            Ok(columns) => {
                let count = columns.len();
                // Same engine snapshot as the layout: no await intervenes.
                let table = match &statement {
                    Statement::CopyFromStdin { table, .. } => table.clone(),
                    _ => String::new(),
                };
                let pinned = CopyBinding {
                    table_generation: self.database.engine.table_generation(&table),
                    columns,
                    max_rows: copy_limits.max_rows,
                    max_decoded_bytes: copy_limits.max_bytes,
                };
                Ok((statement.with_copy_binding(pinned), count))
            }
            Err(error) => {
                self.fail_transaction();
                Err(error)
            }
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
    async fn begin_transaction(&mut self) -> OpenDbResult<QueryResult> {
        if self.transaction.is_some() {
            return Err(OpenDbError::Sql(
                "BEGIN: a transaction is already open".to_owned(),
            ));
        }
        // No projection capture here: the transaction's read view is only
        // meaningful once its first statement has replayed the commit stream.
        self.transaction = Some(TransactionBuffer {
            opener: None,
            pending_records: Vec::new(),
            pending_guards: Vec::new(),
            failed: false,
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
        let TransactionBuffer {
            opener,
            pending_records,
            pending_guards,
            failed,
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
        if let Err(error) = self
            .database
            .commit_transaction_records(pending_records, pending_guards)
            .await
        {
            if let Some(opener) = opener {
                self.database.restore_opener(opener);
            }
            return Err(error);
        }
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
        let (records, _) = root_range.replay_with_wal_len().await?;
        Ok(Self::from_replayed_records(&records))
    }

    fn from_replayed_records(records: &[CommitRecord]) -> Self {
        Self {
            root_descriptor_known: records.first().is_some_and(CommitRecord::is_root_bootstrap),
            wal_replay_completed: true,
            last_replayed_tx_id: records.last().map(|record| record.tx_id.0),
            last_replayed_ts: records.last().map(|record| record.ts.0),
            archive_metadata_replayed: true,
            range_catalog: RangeCatalogStatusSnapshot::from_replayed_records(records),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Database, SharedDatabase};
    use opendb_common::{LogicalTimestamp, OpenDbError, RangeId, TransactionId};
    use opendb_consensus::root_range::{RootRange, RootRangeAuthority, RootRangeCommand};
    use opendb_sql::{
        ast::{QueryResult, Statement},
        parser::parse,
    };
    use opendb_storage::commit_stream::{CommitRecord, Mutation, RangeSplit, Value};
    use opendb_storage::range_catalog::RangeDescriptor;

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
            record: split_record,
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
    use opendb_storage::commit_stream::Value;
    use std::sync::Arc;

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
            matches!(duplicated, Err(OpenDbError::InvalidInput(_))),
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

    /// Review round 3 P1: two COPY operations into the same key both pass
    /// their local checks; the loser reports 23505 with its COPY line.
    #[tokio::test]
    async fn concurrent_copy_loser_reports_a_unique_violation_with_copy_context() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        let shared = open_shared(&root_range).await;
        let mut winner = open_session(&shared).await;
        let mut loser = open_session(&shared).await;
        winner
            .execute(statement(
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
            ))
            .await
            .expect("create");

        loser.execute(statement("BEGIN")).await.expect("begin");
        copy_in(
            &mut loser,
            "COPY accounts FROM STDIN",
            "7\tLoser\n8\tOther\n",
        )
        .await
        .expect("loser copy buffered");
        copy_in(&mut winner, "COPY accounts FROM STDIN", "8\tWinner\n")
            .await
            .expect("winner autocommit");

        let error = loser.execute(statement("COMMIT")).await.expect_err("loser");
        let text = error.to_string();
        assert!(text.contains("23505"), "{text}");
        assert!(text.contains("CONTEXT:  COPY accounts, line 2"), "{text}");

        let mut observer = open_session(&shared).await;
        let rows = rows_of(
            observer
                .execute(statement("SELECT * FROM accounts"))
                .await
                .expect("read"),
        );
        assert_eq!(rows.len(), 1, "only the winner landed: {rows:?}");
    }
}
