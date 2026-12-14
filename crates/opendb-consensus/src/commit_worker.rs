//! Phase E.2 (2026-05-24) — commit worker task with cross-client
//! coalescing of validate + WAL fsync + snapshot commit.
//!
//! Before this layer the `RootRange::semantic_append_lock` serialized
//! the entire `validate → wal_writer.append → commit_snapshot` triple,
//! so client B was blocked at the lock for the duration of client A's
//! round (validate ≈1.1 ms + fsync ≈1 ms + commit ≈0.4 ms ≈ 2.5 ms per
//! record at c=4). The `WalWriter` task from E.1 already coalesced
//! fsyncs **within** a `validate + commit` round but could not do
//! anything across rounds because the semantic lock was held across
//! await on its reply.
//!
//! E.2 spawns a single tokio task that owns access to the semantic
//! state. Client requests arrive via an `mpsc::channel` and pile up
//! while the worker is busy. After each batch the worker:
//!
//! 1. Drains every queued request (`try_recv` loop).
//! 2. For each request, clones the working snapshot, applies the
//!    request's records, and on success advances the working snapshot
//!    and adds the records to the batch (on failure the request gets
//!    an `Err` reply and the working snapshot is unchanged).
//! 3. Calls `WalWriter::append_many_with_len` once per frame-sized
//!    batch — a single fsync covers each of them. A round that would
//!    cross the 16 MiB WAL frame cap flushes its batch first, so one
//!    oversized coalescing cannot fail the requests it covers.
//! 4. Commits the final working snapshot back to the
//!    `semantic_append_cache`.
//! 5. Sends `Ok(wal_len)` to every successful request's oneshot.
//!
//! Semantic: each request is still **per-request atomic** — the
//! request fails as a unit if any of its records fails validation.
//! Cross-request batching only commits **the successful prefix of
//! each request**, so a request whose validation passes does not get
//! penalised by a sibling request failing later in the same round.
//!
//! When uncontended (single-request rounds), the per-request cost is
//! a `send` + `await reply` hop (~5 µs) on top of the existing
//! validate + fsync path — same as E.1's `WalWriter` overhead.

use crate::root_range::{RootRange, SemanticAppendSnapshot};
use opendb_common::{OpenDbError, OpenDbResult};
use opendb_storage::commit_stream::CommitRecord;
use opendb_storage::wal::{MAX_WAL_GROUP_JSON_LEN, bounded_json_len};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

const DEFAULT_QUEUE_DEPTH: usize = 1024;

#[derive(Clone, Debug)]
pub struct CommitWorker {
    sender: mpsc::Sender<CommitRequest>,
}

struct CommitRequest {
    records: Vec<CommitRecord>,
    reply: oneshot::Sender<OpenDbResult<u64>>,
}

impl CommitWorker {
    /// Spawn the commit worker task bound to `root_range`. Keeps an
    /// `Arc<RootRange>` alive in the task; dropping every `CommitWorker`
    /// clone closes the channel and the task exits.
    pub fn spawn(root_range: Arc<RootRange>) -> Self {
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        tokio::spawn(worker_loop(root_range, receiver));
        Self { sender }
    }

    /// Submit a batch of records to the worker. Returns the WAL byte
    /// length after the records are durably committed. The batch is
    /// atomic: every record in `records` either commits together or
    /// the call returns `Err`. Multiple `commit()` calls from
    /// concurrent callers coalesce into one fsync per worker round.
    pub async fn commit(&self, records: Vec<CommitRecord>) -> OpenDbResult<u64> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(CommitRequest {
                records,
                reply: reply_tx,
            })
            .await
            .map_err(|_| OpenDbError::Storage("commit worker task is closed".to_owned()))?;
        reply_rx
            .await
            .map_err(|_| OpenDbError::Storage("commit worker task dropped reply".to_owned()))?
    }
}

/// Requests of one round that share a pending append. `encoded` and `merged`
/// track the frame the batch would produce, so the worker can tell before
/// appending whether one more request still fits inside one v2 WAL frame.
#[derive(Default)]
struct PendingBatch {
    records: Vec<CommitRecord>,
    replies: Vec<oneshot::Sender<OpenDbResult<u64>>>,
    /// Sum of the merged requests' encoded record arrays, brackets included.
    encoded: usize,
    /// Number of requests merged into `encoded`.
    merged: usize,
}

impl PendingBatch {
    fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Whether one more request of `request_len` encoded bytes keeps the merged
    /// record array inside the v2 frame cap. Merging shares one pair of brackets
    /// and gains one separator, so the array grows by `request_len - merged`.
    fn accepts(&self, request_len: usize) -> bool {
        self.encoded + request_len - self.merged <= MAX_WAL_GROUP_JSON_LEN
    }

    fn push(
        &mut self,
        records: Vec<CommitRecord>,
        request_len: usize,
        reply: oneshot::Sender<OpenDbResult<u64>>,
    ) {
        self.encoded += request_len;
        self.merged += 1;
        self.records.extend(records);
        self.replies.push(reply);
    }
}

/// Append one frame-sized batch, publish its snapshot, and answer its requests.
async fn flush_batch(
    root_range: &RootRange,
    batch: PendingBatch,
    snapshot: SemanticAppendSnapshot,
) -> OpenDbResult<u64> {
    let result = root_range
        .wal_writer
        .append_many_with_len(batch.records)
        .await;
    match &result {
        Ok(wal_len) => {
            root_range
                .commit_semantic_append_snapshot(snapshot, *wal_len)
                .await;
            for reply in batch.replies {
                let _ = reply.send(Ok(*wal_len));
            }
        }
        Err(error) => {
            for reply in batch.replies {
                let _ = reply.send(Err(error.clone()));
            }
        }
    }
    result
}

async fn worker_loop(root_range: Arc<RootRange>, mut rx: mpsc::Receiver<CommitRequest>) {
    while let Some(first) = rx.recv().await {
        let mut batch: Vec<CommitRequest> = vec![first];
        while let Ok(req) = rx.try_recv() {
            batch.push(req);
        }

        // Apply-record pre-check (cheap version validation) and slice
        // out probes (empty records) before doing any I/O.
        let mut work: Vec<CommitRequest> = Vec::with_capacity(batch.len());
        let mut probes: Vec<oneshot::Sender<OpenDbResult<u64>>> = Vec::new();
        for req in batch {
            if req.records.is_empty() {
                probes.push(req.reply);
                continue;
            }
            if let Some(err) = req
                .records
                .iter()
                .find_map(|r| root_range.validate_apply_record(r).err())
            {
                let _ = req.reply.send(Err(err));
                continue;
            }
            work.push(req);
        }

        if work.is_empty() {
            let current = root_range.wal_writer.append_many_with_len(Vec::new()).await;
            for reply in probes {
                let _ = reply.send(current.clone());
            }
            continue;
        }

        // This task keeps the same lock as direct applies through publishing
        // the snapshot, including when a request's caller drops its reply.
        let _guard = root_range.lock_semantic_append().await;
        let mut snapshot = match root_range.semantic_snapshot_for_append().await {
            Ok(s) => s,
            Err(e) => {
                for req in work {
                    let _ = req.reply.send(Err(e.clone()));
                }
                for reply in probes {
                    let _ = reply.send(Err(e.clone()));
                }
                continue;
            }
        };

        // For each request, validate atomically: clone snapshot, apply
        // records, then merge it into the pending batch. A batch that cannot
        // hold the next request inside one v2 WAL frame is flushed first, so
        // coalescing never fails the requests it would have covered.
        let mut pending = PendingBatch::default();
        let mut last_len: Option<u64> = None;
        let mut failure: Option<OpenDbError> = None;
        for req in work {
            if let Some(error) = &failure {
                // The round stopped at a frame that did not become durable:
                // every later request fails with the same error.
                let _ = req.reply.send(Err(error.clone()));
                continue;
            }
            let mut candidate = snapshot.clone();
            let mut failed: Option<OpenDbError> = None;
            for record in &req.records {
                if let Err(e) = root_range.apply_record_to_semantic_snapshot(&mut candidate, record)
                {
                    failed = Some(e);
                    break;
                }
            }
            if let Some(e) = failed {
                let _ = req.reply.send(Err(e));
                continue;
            }
            let request_len = match bounded_json_len(&req.records, MAX_WAL_GROUP_JSON_LEN) {
                Ok(len) => len,
                Err(e) => {
                    let _ = req.reply.send(Err(e));
                    continue;
                }
            };
            if !pending.accepts(request_len) {
                match flush_batch(&root_range, std::mem::take(&mut pending), snapshot.clone()).await
                {
                    Ok(len) => last_len = Some(len),
                    Err(e) => {
                        let _ = req.reply.send(Err(e.clone()));
                        failure = Some(e);
                        continue;
                    }
                }
            }
            snapshot = candidate;
            pending.push(req.records, request_len, req.reply);
        }

        if failure.is_none() && !pending.is_empty() {
            match flush_batch(&root_range, std::mem::take(&mut pending), snapshot).await {
                Ok(len) => last_len = Some(len),
                Err(e) => failure = Some(e),
            }
        }

        match (failure.is_none(), last_len) {
            (true, Some(wal_len)) => {
                for reply in probes {
                    let _ = reply.send(Ok(wal_len));
                }
            }
            (true, None) => {
                // Nothing durable from this round to report: give the probes
                // the durable length we can see, unless the WAL is already
                // fenced — a probe must never answer a length the writer would
                // refuse to extend (main WAL-14).
                match root_range.wal.failure() {
                    Some(error) => {
                        for reply in probes {
                            let _ = reply.send(Err(error.clone()));
                        }
                    }
                    None => {
                        let current = root_range.wal.byte_len().await;
                        for reply in probes {
                            let _ = reply.send(current.clone());
                        }
                    }
                }
            }
            (false, _) => {
                // flush_batch already answered every flushed request with
                // the failure; answer any unflushed remainder and the
                // probes with it too, never a fenced length (main WAL-14).
                let error = failure.expect("failure arm");
                for reply in std::mem::take(&mut pending.replies) {
                    let _ = reply.send(Err(error.clone()));
                }
                for reply in probes {
                    let _ = reply.send(Err(error.clone()));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::root_range::RootRange;
    use opendb_common::{LogicalTimestamp, TransactionId};
    use opendb_storage::commit_stream::{
        ColumnDefinition, ColumnType, ColumnValue, CommitRecord, Mutation, Value,
    };

    fn user_table_record() -> CommitRecord {
        CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(11),
            vec![Mutation::CreateTable {
                table: "users".to_owned(),
                columns: vec![
                    ColumnDefinition::primary_key("id", ColumnType::Int64),
                    ColumnDefinition::new("name", ColumnType::Text),
                ],
            }],
        )
    }

    fn user_row(tx: u64, ts: u64, id: i64, name: &str) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx),
            LogicalTimestamp(ts),
            vec![Mutation::InsertRow {
                table: "users".to_owned(),
                key: id.to_string(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(id),
                    },
                    ColumnValue {
                        column: "name".to_owned(),
                        value: Value::Text(name.to_owned()),
                    },
                ],
            }],
        )
    }

    fn user_row_with_text(tx: u64, ts: u64, id: i64, len: usize) -> CommitRecord {
        user_row(tx, ts, id, &"x".repeat(len))
    }

    #[tokio::test]
    async fn round10_coalesced_requests_split_at_the_frame_cap() {
        // Design §3.5: two individually valid requests must not fail because
        // coalescing them would push the shared WAL frame above the cap.
        let temp = tempfile::tempdir().expect("temp");
        let root_range = RootRange::new(temp.path());
        root_range.ensure_bootstrapped().await.expect("bootstrap");
        let worker = CommitWorker::spawn(root_range.clone());
        worker
            .commit(vec![user_table_record()])
            .await
            .expect("create table");

        let text_len = 9 * 1024 * 1024;
        assert!(
            2 * text_len > opendb_storage::wal::MAX_WAL_FRAME_LEN,
            "the fixture must overflow one coalesced frame"
        );
        let first = worker.commit(vec![user_row_with_text(10, 100, 1, text_len)]);
        let second = worker.commit(vec![user_row_with_text(11, 101, 2, text_len)]);
        let (first, second) = tokio::join!(first, second);
        first.expect("first coalesced request");
        second.expect("second coalesced request");

        let records = root_range.replay().await.expect("replay");
        // Bootstrap + CreateTable + both inserts.
        assert_eq!(records.len(), 4);
    }

    #[tokio::test]
    async fn commit_worker_single_request_round_trip() {
        let temp = tempfile::tempdir().expect("temp");
        let root_range = RootRange::new(temp.path());
        root_range.ensure_bootstrapped().await.expect("bootstrap");
        let worker = CommitWorker::spawn(root_range.clone());

        worker
            .commit(vec![user_table_record()])
            .await
            .expect("create table");
        worker
            .commit(vec![user_row(3, 12, 1, "Ada")])
            .await
            .expect("insert");

        let records = root_range.replay().await.expect("replay");
        // Bootstrap + CreateTable + InsertRow.
        assert_eq!(records.len(), 3);
    }

    #[tokio::test]
    async fn commit_worker_coalesces_concurrent_requests() {
        let temp = tempfile::tempdir().expect("temp");
        let root_range = RootRange::new(temp.path());
        root_range.ensure_bootstrapped().await.expect("bootstrap");
        let worker = Arc::new(CommitWorker::spawn(root_range.clone()));

        worker
            .commit(vec![user_table_record()])
            .await
            .expect("create table");

        // Fire N concurrent commits with disjoint PKs.
        let n: u64 = 16;
        let mut handles = Vec::new();
        for i in 0..n {
            let w = worker.clone();
            handles.push(tokio::spawn(async move {
                w.commit(vec![user_row(
                    10 + i,
                    100 + i,
                    (i + 100) as i64,
                    &format!("u{i}"),
                )])
                .await
            }));
        }
        for h in handles {
            h.await.expect("join").expect("commit succeeded");
        }

        let records = root_range.replay().await.expect("replay");
        // Bootstrap + CreateTable + N inserts.
        assert_eq!(records.len() as u64, 2 + n);
    }

    #[tokio::test]
    async fn commit_worker_per_request_atomicity_isolates_failure() {
        let temp = tempfile::tempdir().expect("temp");
        let root_range = RootRange::new(temp.path());
        root_range.ensure_bootstrapped().await.expect("bootstrap");
        let worker = CommitWorker::spawn(root_range.clone());

        worker
            .commit(vec![user_table_record()])
            .await
            .expect("create table");
        worker
            .commit(vec![user_row(3, 12, 1, "Ada")])
            .await
            .expect("first insert");

        // Re-inserting the same PK must fail without disturbing the
        // already-committed row.
        let dup = user_row(4, 13, 1, "Grace");
        let dup_err = worker.commit(vec![dup]).await;
        assert!(dup_err.is_err(), "duplicate PK must fail");

        // A fresh disjoint insert after the failure still succeeds.
        let fresh = user_row(5, 14, 2, "Hopper");
        worker.commit(vec![fresh]).await.expect("fresh insert");

        let records = root_range.replay().await.expect("replay");
        // Bootstrap + CreateTable + first insert + fresh insert.
        assert_eq!(records.len(), 4);
    }

    /// PR #90 review P2-2: exercises the `(true, None)` probe arm when a round
    /// carries only an oversized request (rejected with 54000 before any WAL
    /// append) alongside an empty probe.
    #[tokio::test]
    async fn commit_worker_probe_in_oversized_only_round_returns_durable_len() {
        let temp = tempfile::tempdir().expect("temp");
        let root_range = RootRange::new(temp.path());
        root_range.ensure_bootstrapped().await.expect("bootstrap");
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let (table_tx, table_rx) = oneshot::channel();
        sender
            .try_send(CommitRequest {
                records: vec![user_table_record()],
                reply: table_tx,
            })
            .expect("send table");
        let worker_task = tokio::spawn(worker_loop(root_range.clone(), receiver));
        let expected_len = table_rx.await.expect("table reply").expect("create table");

        // Enqueue an oversized request and an empty probe into the next round.
        let (over_tx, over_rx) = oneshot::channel();
        let (probe_tx, probe_rx) = oneshot::channel();
        let oversized = user_row_with_text(10, 100, 1, MAX_WAL_GROUP_JSON_LEN);
        sender
            .try_send(CommitRequest {
                records: vec![oversized],
                reply: over_tx,
            })
            .expect("send oversized");
        sender
            .try_send(CommitRequest {
                records: Vec::new(),
                reply: probe_tx,
            })
            .expect("send probe");
        drop(sender);
        worker_task.await.expect("worker exits cleanly");

        let err = over_rx
            .await
            .expect("oversized reply")
            .expect_err("oversized request must fail");
        assert!(err.to_string().contains("54000"), "unexpected error: {err}");
        let probed_len = probe_rx
            .await
            .expect("probe reply")
            .expect("healthy WAL probe returns durable length");
        assert_eq!(probed_len, expected_len);
    }
}
