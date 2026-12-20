//! Phase E.1 (2026-05-23) — single-writer task that coalesces concurrent
//! WAL append requests into one fsync per group of pending records.
//!
//! Before this layer, each `RootRange::apply_committed` call held the
//! WAL's per-path `append_lock` for the duration of its own `write_all` +
//! `sync_data`. With N concurrent clients all hitting the lock, the
//! observed cost was `N × (open + write + fsync)` — a per-record fsync
//! bottleneck of ~1.1 ms per record on the bench-concurrent c=4 baseline
//! (78 % of `wal.append_with_len`).
//!
//! Here we keep `Wal` as the underlying file primitive but funnel every
//! caller through an `mpsc::channel` consumed by exactly one writer task.
//! The writer task takes the next request, optionally waits for concurrent
//! appends, then drains a bounded snapshot of the queue. All drained records become one
//! `append_many_with_len` call: one open, one write_all, one sync_data.
//! On success the writer broadcasts the final WAL byte length to every
//! requester's oneshot reply. On failure it broadcasts the error.
//!
//! Cost when uncontended: an extra `send` + `await reply` pair (~5 µs
//! tokio task hop) vs. a direct `Wal::append_with_len` call. fsync
//! latency dominates, so the overhead is in the noise.
//!
//! Gain when contended (c=N): the first writer takes the fsync hit; the
//! N-1 following requesters pay only the channel hop. The fsync count
//! drops from `N` per round to `1` per round.
//!
//! Callers supply semantically validated records in queue order. The
//! writer acknowledges them only once the whole round is durable.

use crate::commit_stream::CommitRecord;
use crate::wal::{MAX_WAL_GROUP_JSON_LEN, Wal, bounded_json_len};
use opendb_common::{OpenDbError, OpenDbResult};
use std::str::FromStr;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

const DEFAULT_QUEUE_DEPTH: usize = 1024;
// Cap coalescing in requests so an existing atomic batch stays intact.
const MAX_BATCH_REQUESTS: usize = 64;
const MAX_COMMIT_DELAY_MICROS: u64 = 1_000;

/// Time to allow more appends to queue before draining the WAL writer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalCommitDelay(Duration);

impl FromStr for WalCommitDelay {
    type Err = OpenDbError;

    fn from_str(value: &str) -> OpenDbResult<Self> {
        match value.parse::<u64>() {
            Ok(micros) if micros <= MAX_COMMIT_DELAY_MICROS => {
                Ok(Self(Duration::from_micros(micros)))
            }
            _ => Err(OpenDbError::InvalidInput(format!(
                "WAL commit delay must be an integer in 0..={MAX_COMMIT_DELAY_MICROS} microseconds"
            ))),
        }
    }
}

#[derive(Clone, Debug)]
pub struct WalWriter {
    sender: mpsc::Sender<WalAppendRequest>,
    wal: Wal,
    /// Join handle of the single writer task, retained so shutdown can join
    /// it (09g drill fix: shutdown() must not return while the writer can
    /// still write commit.wal).
    handle: std::sync::Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>,
    shutdown: WriterShutdown,
    /// True from the moment `shutdown()` takes the join handle until the
    /// join completes. The handle slot itself is empty during the join
    /// (the handle was taken out to be awaited), so observers of a
    /// possibly-stalled shutdown must read this flag, not the slot.
    join_pending: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

struct WalAppendRequest {
    records: Vec<CommitRecord>,
    encoding: FrameEncoding,
    reply: oneshot::Sender<OpenDbResult<u64>>,
}

/// Frame encoding of one append request (design §3.4 S3): accepted commands
/// use one v2 group frame per batch, legacy suffix replay keeps the v1
/// single-record frames the command was committed with. One append covers one
/// encoding, so a round starts a new append whenever the encoding changes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FrameEncoding {
    Group,
    Legacy,
}

impl WalWriter {
    /// Spawn the single writer task and return a sender handle. The task
    /// runs until the last `WalWriter` clone is dropped (closing the
    /// channel).
    pub fn spawn(wal: Wal) -> Self {
        Self::spawn_with_commit_delay(wal, WalCommitDelay::default())
    }

    pub fn spawn_with_commit_delay(wal: Wal, commit_delay: WalCommitDelay) -> Self {
        Self::spawn_with_shutdown(wal, commit_delay, WriterShutdown::default())
    }

    fn spawn_with_shutdown(
        wal: Wal,
        commit_delay: WalCommitDelay,
        shutdown: WriterShutdown,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let handle = tokio::spawn(writer_loop_with_shutdown(
            wal.clone(),
            receiver,
            commit_delay,
            wait_for_commit_delay,
            shutdown.clone(),
        ));
        Self {
            sender,
            wal,
            handle: std::sync::Arc::new(std::sync::Mutex::new(Some(handle))),
            shutdown,
            join_pending: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Test-only spawn with the review r1 P1 race hook installed before the
    /// writer task starts, so the loop cannot pass the hook point before the
    /// test arms it (a post-spawn install would race the loop's first pass).
    #[cfg(test)]
    fn spawn_with_shutdown_race_hook(wal: Wal, hook: std::sync::Arc<ShutdownRaceHook>) -> Self {
        let shutdown = WriterShutdown {
            race_hook: std::sync::Arc::new(std::sync::Mutex::new(Some(hook))),
            ..WriterShutdown::default()
        };
        Self::spawn_with_shutdown(wal, WalCommitDelay::default(), shutdown)
    }

    /// Quiesce and join the writer task (09g drill fix): signal the loop, let
    /// it drain every queued append request, and await its join handle. After
    /// this returns the task is finished and no further write to the WAL can
    /// happen from it; new append requests fail with the closed error.
    ///
    /// The join is deliberately unbounded (review r1 P2-1): if the writer is
    /// blocked in an fsync, shutdown waits for it, because no write may
    /// outlive shutdown — aborting or timing out the join would re-open the
    /// data-dir write window this fix closes. A stuck fsync is a storage
    /// failure that surfaces through the WAL failure path, not something
    /// shutdown may paper over.
    pub async fn shutdown(&self) {
        self.shutdown
            .flag
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.shutdown.notify.notify_waiters();
        // Review r2: set join_pending while still holding the slot mutex,
        // so the take()-to-flag window (slot empty, flag still false) is
        // closed for observers that read the flag under the same mutex.
        // The flag is store-only (no lock held across the await), so this
        // cannot deadlock the join.
        let handle = match self.handle.lock() {
            Ok(mut guard) => {
                let handle = guard.take();
                if handle.is_some() {
                    self.join_pending
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                }
                handle
            }
            Err(poisoned) => {
                let mut guard = poisoned.into_inner();
                let handle = guard.take();
                if handle.is_some() {
                    self.join_pending
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                }
                handle
            }
        };
        if let Some(handle) = handle {
            let _ = handle.await;
            self.join_pending
                .store(false, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// Test-only (ODB-RAFT-22 shutdown diagnostics): whether the writer
    /// task join is in flight — `shutdown()` has taken the join handle and
    /// is awaiting the writer task's exit. `pub` because the consensus
    /// crate's tests observe it across the crate boundary (dependency
    /// crates compile without `cfg(test)`). Read this instead of the
    /// handle slot: the slot is empty for the whole duration of the join.
    #[doc(hidden)]
    pub fn join_pending(&self) -> bool {
        self.join_pending.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Append one record. Returns the new WAL byte length after the
    /// record is durably committed.
    pub async fn append_with_len(&self, record: CommitRecord) -> OpenDbResult<u64> {
        self.append_many_with_len(vec![record]).await
    }

    /// Append a pre-batched set of records. All records in the slice
    /// will be packed into the same coalescing round and fsync.
    pub async fn append_many_with_len(&self, records: Vec<CommitRecord>) -> OpenDbResult<u64> {
        self.append_with_encoding(records, FrameEncoding::Group)
            .await
    }

    /// Append records with the historical v1 single-record frames
    /// (design §3.4 S3 legacy replay).
    pub async fn append_legacy_many_with_len(
        &self,
        records: Vec<CommitRecord>,
    ) -> OpenDbResult<u64> {
        self.append_with_encoding(records, FrameEncoding::Legacy)
            .await
    }

    async fn append_with_encoding(
        &self,
        records: Vec<CommitRecord>,
        encoding: FrameEncoding,
    ) -> OpenDbResult<u64> {
        if self.shutdown.flag.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(self.closed_error());
        }
        if let Some(error) = self.wal.failure() {
            return Err(error.clone());
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(WalAppendRequest {
                records,
                encoding,
                reply: reply_tx,
            })
            .await
            .map_err(|_| self.closed_error())?;
        reply_rx.await.map_err(|_| self.closed_error())?
    }

    fn closed_error(&self) -> OpenDbError {
        self.wal
            .failure()
            .cloned()
            .unwrap_or_else(|| OpenDbError::Storage("wal writer task is closed".to_owned()))
    }
}

async fn wait_for_commit_delay(delay: Duration) {
    // Tokio timers round to milliseconds. Use the OS timer off the async executor
    // and count time spent waiting for a blocking thread against the deadline.
    let deadline = Instant::now() + delay;
    let mut sleeper = tokio::task::spawn_blocking(move || {
        std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
    });
    // Fall back to the async timer if the blocking pool cannot schedule the
    // microsecond sleep by the deadline.
    if tokio::time::timeout_at(deadline.into(), &mut sleeper)
        .await
        .is_err()
    {
        sleeper.abort();
    }
}

/// One append of a coalesced round: the requests that share an encoding,
/// kept per request so a group-frame append can split the round at the
/// frame cap without splitting a request (see the writer loop).
struct PendingAppend {
    encoding: FrameEncoding,
    requests: Vec<PendingRequest>,
}

/// One request of a coalesced round: its records stay together.
struct PendingRequest {
    records: Vec<CommitRecord>,
    reply: oneshot::Sender<OpenDbResult<u64>>,
}

/// Shutdown signal shared between a `WalWriter` handle and its writer task:
/// the flag is the source of truth (checked at the top of every loop pass),
/// the notify only wakes a blocked `recv` so the flag is re-checked.
#[derive(Clone, Debug, Default)]
struct WriterShutdown {
    flag: std::sync::Arc<std::sync::atomic::AtomicBool>,
    notify: std::sync::Arc<tokio::sync::Notify>,
    /// Review r1 P1 test hook: pauses the loop between its flag check and
    /// the notify registration so a test can force the lost-wakeup
    /// interleaving deterministically. `None` in production.
    #[cfg(test)]
    race_hook: std::sync::Arc<std::sync::Mutex<Option<std::sync::Arc<ShutdownRaceHook>>>>,
}

#[cfg(test)]
impl WriterShutdown {
    fn race_hook(&self) -> Option<std::sync::Arc<ShutdownRaceHook>> {
        self.race_hook.lock().expect("race hook lock").clone()
    }
}

/// Test hook (review r1 P1) that pauses the writer loop exactly between its
/// shutdown-flag check and the shutdown-notify registration, so a test can
/// set the flag and fire `notify_waiters` in that window and prove the
/// register-then-recheck pattern does not lose the wakeup.
#[cfg(test)]
#[derive(Debug)]
struct ShutdownRaceHook {
    at_hook: tokio::sync::Barrier,
    release: tokio::sync::Barrier,
}

#[cfg(test)]
impl ShutdownRaceHook {
    fn new() -> Self {
        Self {
            at_hook: tokio::sync::Barrier::new(2),
            release: tokio::sync::Barrier::new(2),
        }
    }

    /// Block the loop until the test rendezvouses at `at_hook`, forces the
    /// interleaving, and opens `release`.
    async fn pause(&self) {
        self.at_hook.wait().await;
        self.release.wait().await;
    }
}

/// Test-and-legacy entry with no shutdown signal: behaves exactly like the
/// pre-quiescence loop (the flag is never set, so the notify branch never
/// fires). Production spawns use `writer_loop_with_shutdown`.
#[cfg(test)]
async fn writer_loop(
    wal: Wal,
    rx: mpsc::Receiver<WalAppendRequest>,
    commit_delay: WalCommitDelay,
    wait: impl AsyncFnMut(Duration),
) {
    writer_loop_with_shutdown(wal, rx, commit_delay, wait, WriterShutdown::default()).await;
}

async fn writer_loop_with_shutdown(
    wal: Wal,
    mut rx: mpsc::Receiver<WalAppendRequest>,
    commit_delay: WalCommitDelay,
    mut wait: impl AsyncFnMut(Duration),
    shutdown: WriterShutdown,
) {
    loop {
        // Once shutdown is signalled, drain every request already queued
        // without blocking and exit when the queue is empty; requests
        // arriving after the flag was set are refused by
        // `append_with_encoding`, and a request racing the flag either lands
        // in the queue (and is drained here) or fails its send/reply against
        // the dropped receiver, so no caller hangs. Before the flag is set,
        // block on the next request, waking on the shutdown notify to
        // re-check the flag.
        //
        // Review r1 P1 (lost wakeup): `notify_waiters` stores no permit, so
        // the `Notified` future must be created, pinned and `enable()`d
        // (registered in the wait list) BEFORE the flag is re-checked, and
        // only then awaited in the `select!`. Checking the flag first and
        // registering afterwards would let a store+notify landing in between
        // be lost, leaving `rx.recv()` blocked forever (sender clones keep
        // the channel open) and `WalWriter::shutdown` hanging on the join.
        let first = if shutdown.flag.load(std::sync::atomic::Ordering::SeqCst) {
            match rx.try_recv() {
                Ok(request) => request,
                Err(_) => return,
            }
        } else {
            #[cfg(test)]
            if let Some(hook) = shutdown.race_hook() {
                hook.pause().await;
            }
            let notified = shutdown.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if shutdown.flag.load(std::sync::atomic::Ordering::SeqCst) {
                match rx.try_recv() {
                    Ok(request) => request,
                    Err(_) => return,
                }
            } else {
                tokio::select! {
                    request = rx.recv() => match request {
                        Some(request) => request,
                        None => return,
                    },
                    _ = notified => continue,
                }
            }
        };
        if wal.failure().is_none() && !commit_delay.0.is_zero() && !first.records.is_empty() {
            wait(commit_delay.0).await;
        }
        let mut batch: Vec<WalAppendRequest> = vec![first];
        for _ in 0..rx.len().min(MAX_BATCH_REQUESTS - 1) {
            if let Ok(req) = rx.try_recv() {
                batch.push(req);
            }
        }

        // Split out the no-op probes (empty record vectors) before we do
        // any I/O — they get answered with the current durable length and
        // do not trigger an fsync. Consecutive requests that share an
        // encoding coalesce; a change of encoding starts a new append
        // because one append carries one frame format.
        let mut appends: Vec<PendingAppend> = Vec::new();
        let mut probes: Vec<oneshot::Sender<OpenDbResult<u64>>> = Vec::new();
        for req in batch {
            if req.records.is_empty() {
                probes.push(req.reply);
                continue;
            }
            match appends.last_mut() {
                Some(pending) if pending.encoding == req.encoding => {
                    pending.requests.push(PendingRequest {
                        records: req.records,
                        reply: req.reply,
                    });
                }
                _ => appends.push(PendingAppend {
                    encoding: req.encoding,
                    requests: vec![PendingRequest {
                        records: req.records,
                        reply: req.reply,
                    }],
                }),
            }
        }

        // Append each group in arrival order and answer its requests. A
        // failed append fails its own group and every later group in the
        // round (their records stay out of the WAL), as main's group commit
        // answers a fenced round.
        let mut last_len: Option<u64> = None;
        let mut failure: Option<OpenDbError> = None;
        for pending in appends {
            if let Some(error) = &failure {
                for request in pending.requests {
                    let _ = request.reply.send(Err(error.clone()));
                }
                continue;
            }
            match pending.encoding {
                FrameEncoding::Group => {
                    // Split the coalesced requests into frame-sized chunks,
                    // as the commit worker splits its rounds: a request
                    // that fits the v2 frame cap alone must not fail
                    // because the requests it coalesced with overflow it.
                    // A request over the cap alone fails on its own,
                    // without fencing the round.
                    let mut chunk_records: Vec<CommitRecord> = Vec::new();
                    let mut chunk_replies: Vec<oneshot::Sender<OpenDbResult<u64>>> = Vec::new();
                    let mut chunk_encoded = 0usize;
                    let mut chunk_merged = 0usize;
                    for request in pending.requests {
                        if let Some(error) = &failure {
                            let _ = request.reply.send(Err(error.clone()));
                            continue;
                        }
                        let request_len =
                            match bounded_json_len(&request.records, MAX_WAL_GROUP_JSON_LEN) {
                                Ok(len) => len,
                                Err(error) => {
                                    let _ = request.reply.send(Err(error));
                                    continue;
                                }
                            };
                        if !chunk_records.is_empty()
                            && chunk_encoded + request_len - chunk_merged > MAX_WAL_GROUP_JSON_LEN
                        {
                            match wal
                                .append_group_with_len(&chunk_records, chunk_merged - 1)
                                .await
                            {
                                Ok(new_len) => {
                                    last_len = Some(new_len);
                                    for reply in chunk_replies.drain(..) {
                                        let _ = reply.send(Ok(new_len));
                                    }
                                }
                                Err(error) => {
                                    failure = Some(error.clone());
                                    for reply in chunk_replies.drain(..) {
                                        let _ = reply.send(Err(error.clone()));
                                    }
                                }
                            }
                            chunk_records = Vec::new();
                            chunk_encoded = 0;
                            chunk_merged = 0;
                            if let Some(error) = &failure {
                                let _ = request.reply.send(Err(error.clone()));
                                continue;
                            }
                        }
                        chunk_encoded += request_len;
                        chunk_merged += 1;
                        chunk_records.extend(request.records);
                        chunk_replies.push(request.reply);
                    }
                    if failure.is_none() && !chunk_records.is_empty() {
                        match wal
                            .append_group_with_len(&chunk_records, chunk_merged - 1)
                            .await
                        {
                            Ok(new_len) => {
                                last_len = Some(new_len);
                                for reply in chunk_replies {
                                    let _ = reply.send(Ok(new_len));
                                }
                            }
                            Err(error) => {
                                failure = Some(error.clone());
                                for reply in chunk_replies {
                                    let _ = reply.send(Err(error.clone()));
                                }
                            }
                        }
                    }
                }
                FrameEncoding::Legacy => {
                    let coalesced = pending.requests.len() - 1;
                    let total: usize = pending
                        .requests
                        .iter()
                        .map(|request| request.records.len())
                        .sum();
                    let mut records = Vec::with_capacity(total);
                    let mut replies = Vec::with_capacity(pending.requests.len());
                    for request in pending.requests {
                        records.extend(request.records);
                        replies.push(request.reply);
                    }
                    match wal.append_legacy_group_with_len(&records, coalesced).await {
                        Ok(new_len) => {
                            last_len = Some(new_len);
                            for reply in replies {
                                let _ = reply.send(Ok(new_len));
                            }
                        }
                        Err(error) => {
                            failure = Some(error.clone());
                            for reply in replies {
                                let _ = reply.send(Err(error.clone()));
                            }
                        }
                    }
                }
            }
        }

        // Probes from this round get answered with the post-fsync length
        // (consistent with what they would have seen if they raced just
        // after). When nothing was written they get the durable length we
        // can see, or the WAL failure when the WAL is fenced.
        let probe_result = if let Some(error) = &failure {
            Err(error.clone())
        } else if let Some(new_len) = last_len {
            Ok(new_len)
        } else {
            let len = wal.byte_len().await;
            wal.failure().map_or(len, |error| Err(error.clone()))
        };
        for reply in probes {
            let _ = reply.send(probe_result.clone());
        }
        if let Some(error) = wal.failure() {
            rx.close();
            while let Some(request) = rx.recv().await {
                let _ = request.reply.send(Err(error.clone()));
            }
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commit_stream::{ColumnValue, Mutation, Value};
    use opendb_common::{LogicalTimestamp, TransactionId};
    use std::cell::Cell;
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    fn insert_record(tx: u64, ts: u64, key: &str, name: &str) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx),
            LogicalTimestamp(ts),
            vec![Mutation::InsertRow {
                table: "users".to_string(),
                key: key.to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_string(),
                        value: Value::Int64(key.parse().unwrap_or(0)),
                    },
                    ColumnValue {
                        column: "name".to_string(),
                        value: Value::Text(name.to_string()),
                    },
                ],
            }],
        )
    }

    #[tokio::test]
    async fn writer_flushes_without_waiting_at_zero_delay() {
        let temp = tempfile::tempdir().expect("temp");
        let wal = Wal::new(temp.path().join("commit.wal"));
        let r = insert_record(1, 10, "1", "Ada");
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let reply = enqueue(&sender, r.clone());
        drop(sender);

        writer_loop(
            wal.clone(),
            receiver,
            WalCommitDelay::default(),
            async |_| panic!("zero delay must skip the wait"),
        )
        .await;

        let len = reply.await.expect("writer reply").expect("single append");
        assert!(len > 0);
        assert_eq!(wal.sync_count(), 1);
        let records = wal.read_all().await.expect("read");
        assert_eq!(records, vec![r]);
    }

    #[tokio::test]
    async fn writer_coalesces_appends_arriving_during_the_delay() {
        verify_commit_window(16).await;
    }

    #[tokio::test]
    async fn writer_waits_only_one_window_for_a_lone_append() {
        verify_commit_window(1).await;
    }

    /// Group commit (this writer's coalescing) meets the v2 frame cap
    /// (main WAL-14 delay window + the branch frame-size split): two
    /// appends that each fit the cap but not together must both land,
    /// in two frames, instead of failing the coalesced round.
    #[tokio::test]
    async fn writer_splits_a_coalesced_round_at_the_frame_cap() {
        let temp = tempfile::tempdir().expect("temp");
        let wal = Wal::new(temp.path().join("commit.wal"));
        let big = "x".repeat(12 * 1024 * 1024);
        let first = insert_record(1, 100, "1", &big);
        let second = insert_record(2, 101, "2", &big);
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let first_reply = enqueue(&sender, first.clone());
        let (release, gate) = oneshot::channel();
        let mut gate = Some(gate);
        let wait_entered = Cell::new(false);
        let mut writer = std::pin::pin!(writer_loop(
            wal.clone(),
            receiver,
            "1000".parse().expect("maximum delay"),
            async |delay| {
                assert_eq!(delay, Duration::from_micros(1_000));
                wait_entered.set(true);
                gate.take().expect("single wait").await.expect("release");
            },
        ));
        assert_eq!(
            writer
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Pending
        );
        assert!(wait_entered.get());
        let second_reply = enqueue(&sender, second.clone());
        drop(sender);
        release.send(()).expect("writer waiting");
        writer.await;

        let first_len = first_reply
            .await
            .expect("writer reply")
            .expect("first append fits the cap alone");
        let second_len = second_reply
            .await
            .expect("writer reply")
            .expect("second append fits the cap alone");
        assert!(first_len > 0 && second_len > first_len);
        assert_eq!(second_len, wal.byte_len().await.expect("durable length"));
        assert_eq!(wal.read_all().await.expect("read all"), vec![first, second]);
        assert_eq!(wal.sync_count(), 2);
    }

    async fn verify_commit_window(request_count: u64) {
        let temp = tempfile::tempdir().expect("temp");
        let wal = Wal::new(temp.path().join("commit.wal"));
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let mut first_reply = enqueue(&sender, insert_record(1, 100, "1", "Ada"));
        let (release, gate) = oneshot::channel();
        let mut gate = Some(gate);
        let wait_entered = Cell::new(false);
        let mut writer = std::pin::pin!(writer_loop(
            wal.clone(),
            receiver,
            "1000".parse().expect("maximum delay"),
            async |delay| {
                assert_eq!(delay, Duration::from_micros(1_000));
                wait_entered.set(true);
                gate.take().expect("single wait").await.expect("release");
            },
        ));

        assert_eq!(
            writer
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Pending
        );
        assert!(wait_entered.get());
        assert!(matches!(
            first_reply.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(wal.byte_len().await.expect("WAL length before release"), 0);
        let replies: Vec<_> = (2..=request_count)
            .map(|i| enqueue(&sender, insert_record(i, 99 + i, &i.to_string(), "Ada")))
            .collect();
        drop(sender);
        release.send(()).expect("writer waiting");
        writer.await;

        let durable_len = wal.byte_len().await.expect("durable WAL length");
        for reply in std::iter::once(first_reply).chain(replies) {
            assert_eq!(
                reply.await.expect("writer reply").expect("append"),
                durable_len
            );
        }
        let expected = (1..=request_count)
            .map(|i| insert_record(i, 99 + i, &i.to_string(), "Ada"))
            .collect::<Vec<_>>();
        assert_eq!(wal.read_all().await.expect("read all"), expected);
        assert_eq!(wal.sync_count(), 1);
    }

    #[tokio::test]
    async fn writer_flushes_bounded_fifo_rounds_while_the_queue_has_work() {
        let temp = tempfile::tempdir().expect("temp");
        let wal = Wal::new(temp.path().join("commit.wal"));
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        // A full bounded round followed by a shorter remainder.
        let records = (1..=MAX_BATCH_REQUESTS as u64 + 2)
            .map(|i| insert_record(i, i, &i.to_string(), "Ada"))
            .collect::<Vec<_>>();
        let replies = records
            .iter()
            .cloned()
            .map(|record| enqueue(&sender, record))
            .collect::<Vec<_>>();
        drop(sender);
        let waits = Cell::new(0);
        writer_loop(
            wal.clone(),
            receiver,
            "1000".parse().expect("maximum delay"),
            async |delay| {
                assert_eq!(delay, Duration::from_micros(1_000));
                waits.set(waits.get() + 1);
            },
        )
        .await;

        assert_eq!(waits.get(), 2, "the writer waits once per round");
        assert_eq!(wal.sync_count(), 2, "one fsync per round");
        let mut lengths = Vec::new();
        for reply in replies {
            lengths.push(reply.await.expect("writer reply").expect("append"));
        }
        let first_round = lengths[0];
        assert!(
            lengths[..MAX_BATCH_REQUESTS]
                .iter()
                .all(|len| *len == first_round),
            "the first round acknowledges every request it drained"
        );
        assert!(
            lengths[MAX_BATCH_REQUESTS..]
                .iter()
                .all(|len| *len > first_round),
            "the remainder lands in a later round"
        );
        assert_eq!(wal.read_all().await.expect("FIFO records"), records);
    }

    #[tokio::test]
    async fn writer_fences_pending_and_future_appends_after_failed_fsync() {
        let temp = tempfile::tempdir().expect("temp");
        let path = temp.path().join("commit.wal");
        let wal = Wal::new(&path);
        let first = insert_record(1, 10, "1", "Ada");
        let durable_len = wal.append_with_len(&first).await.expect("durable prefix");
        wal.fail_next_sync();

        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let writer = WalWriter {
            sender,
            wal: wal.clone(),
            handle: std::sync::Arc::new(std::sync::Mutex::new(None)),
            shutdown: WriterShutdown::default(),
            join_pending: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let replies = (2..=MAX_BATCH_REQUESTS as u64 + 2)
            .map(|i| {
                enqueue(
                    &writer.sender,
                    insert_record(i, 99 + i, &i.to_string(), "Grace"),
                )
            })
            .collect::<Vec<_>>();
        let probe = enqueue_batch(&writer.sender, Vec::new());
        writer_loop(
            wal.clone(),
            receiver,
            "1000".parse().expect("maximum delay"),
            async |_| {},
        )
        .await;

        let other_handle = Wal::new(&path);
        let failure = other_handle.failure().expect("shared WAL fence");
        assert!(failure.to_string().contains("injected WAL fsync failure"));
        for reply in replies.into_iter().chain([probe]) {
            assert_eq!(
                reply
                    .await
                    .expect("failure reply")
                    .expect_err("fenced")
                    .to_string(),
                failure.to_string()
            );
        }
        let later = insert_record(1000, 1000, "1000", "Later");
        assert!(writer.append_with_len(later.clone()).await.is_err());
        assert!(writer.append_many_with_len(Vec::new()).await.is_err());
        assert!(other_handle.append(&later).await.is_err());
        assert_eq!(
            wal.sync_count(),
            2,
            "one successful and one failed append sync"
        );
        assert_eq!(
            tokio::fs::metadata(&path)
                .await
                .expect("truncated WAL")
                .len(),
            durable_len
        );
        assert_eq!(
            other_handle
                .read_all_with_len()
                .await
                .expect("durable prefix"),
            (vec![first], durable_len)
        );
    }

    #[tokio::test]
    async fn cancelling_a_reply_during_the_delay_does_not_withdraw_the_append() {
        let temp = tempfile::tempdir().expect("temp");
        let wal = Wal::new(temp.path().join("commit.wal"));
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let record = insert_record(1, 10, "1", "Ada");
        let reply = enqueue(&sender, record.clone());
        let (entered, waiting) = oneshot::channel();
        let (release, gate) = oneshot::channel();
        let mut delay_gate = Some((entered, gate));
        let cancel = async {
            waiting.await.expect("writer entered delay");
            drop(reply);
            drop(sender);
            release.send(()).expect("end delay");
        };
        tokio::join!(
            writer_loop(
                wal.clone(),
                receiver,
                "1000".parse().expect("maximum delay"),
                async |_| {
                    let (entered, gate) = delay_gate.take().expect("one wait");
                    entered.send(()).expect("signal wait");
                    gate.await.expect("release");
                },
            ),
            cancel,
        );
        assert_eq!(wal.read_all().await.expect("durable records"), vec![record]);
        assert_eq!(wal.sync_count(), 1);
    }

    /// Round 5 regression: perf diagnostics used to run synchronously on the
    /// writer task before the reply was sent, so a diagnostic sink that
    /// never returns (a full or readerless logging pipe) parked the
    /// acknowledgement indefinitely and stalled every later batch.
    /// Diagnostics now submit to a bounded queue drained by a consumer
    /// thread, so the blocked sink parks only that thread: the current
    /// batch is still acknowledged and the next batch still completes.
    /// The 100-record batch guarantees a dump-threshold crossing, so a
    /// synchronous diagnostic implementation times out on the first reply.
    #[tokio::test]
    async fn writer_acknowledges_despite_a_diagnostic_sink_that_never_returns() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        struct BlockedSink {
            entered: Arc<AtomicBool>,
            gate: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
        }

        impl std::io::Write for BlockedSink {
            fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
                self.entered.store(true, Ordering::SeqCst);
                let (lock, released) = &*self.gate;
                let mut open = lock.lock().expect("blocked sink gate poisoned");
                while !*open {
                    open = released
                        .wait(open)
                        .expect("blocked sink gate poisoned while waiting");
                }
                Ok(buffer.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let entered = Arc::new(AtomicBool::new(false));
        let sink = BlockedSink {
            entered: entered.clone(),
            gate: Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new())),
        };
        let submitter = crate::wal::spawn_diagnostic_submitter(Box::new(sink), true);
        let temp = tempfile::tempdir().expect("temp");
        let wal = Wal::new_with_diagnostics(temp.path().join("commit.wal"), submitter);
        let writer = WalWriter::spawn(wal.clone());

        let batch: Vec<CommitRecord> = (1..=100)
            .map(|i| insert_record(i, i, &i.to_string(), "Ada"))
            .collect();
        let first_len = tokio::time::timeout(
            Duration::from_secs(10),
            writer.append_many_with_len(batch.clone()),
        )
        .await
        .expect("first acknowledgement within the deadline despite the blocked sink")
        .expect("first batch append");

        // The consumer must actually have reached the blocked sink, or the
        // timeouts above prove nothing.
        let deadline = Instant::now() + Duration::from_secs(10);
        while !entered.load(Ordering::SeqCst) {
            assert!(
                Instant::now() < deadline,
                "diagnostic consumer never reached the blocked sink"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let last = insert_record(101, 101, "101", "Grace");
        let second_len = tokio::time::timeout(
            Duration::from_secs(10),
            writer.append_with_len(last.clone()),
        )
        .await
        .expect("subsequent acknowledgement within the deadline despite the blocked sink")
        .expect("subsequent batch append");
        assert!(second_len > first_len);

        let mut expected = batch;
        expected.push(last);
        assert_eq!(wal.read_all().await.expect("durable records"), expected);
    }

    fn enqueue(
        sender: &mpsc::Sender<WalAppendRequest>,
        record: CommitRecord,
    ) -> oneshot::Receiver<OpenDbResult<u64>> {
        enqueue_batch(sender, vec![record])
    }

    fn enqueue_batch(
        sender: &mpsc::Sender<WalAppendRequest>,
        records: Vec<CommitRecord>,
    ) -> oneshot::Receiver<OpenDbResult<u64>> {
        let (reply, receiver) = oneshot::channel();
        assert!(
            sender
                .try_send(WalAppendRequest {
                    records,
                    encoding: FrameEncoding::Group,
                    reply,
                })
                .is_ok()
        );
        receiver
    }

    /// ChatGPT linear review P2 (missing regression coverage): a request over
    /// the v2 frame cap fails on its own, so the requests it coalesced with
    /// still commit and the WAL is not fenced.
    #[tokio::test]
    async fn writer_isolates_an_oversized_request_from_its_round() {
        let temp = tempfile::tempdir().expect("temp");
        let wal = Wal::new(temp.path().join("commit.wal"));
        let fits = insert_record(1, 100, "1", "Ada");
        let oversized = insert_record(2, 101, "2", &"x".repeat(MAX_WAL_GROUP_JSON_LEN));
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let fits_reply = enqueue(&sender, fits.clone());
        let oversized_reply = enqueue(&sender, oversized);
        drop(sender);
        writer_loop(
            wal.clone(),
            receiver,
            "0".parse().expect("maximum delay"),
            async |_| {},
        )
        .await;

        let durable = fits_reply
            .await
            .expect("writer reply")
            .expect("the fitting request commits");
        let error = oversized_reply
            .await
            .expect("writer reply")
            .expect_err("a request over the frame cap fails");
        assert!(
            error.to_string().contains("exceeds"),
            "unexpected error: {error}"
        );
        assert!(
            wal.failure().is_none(),
            "an oversized request must not fence the WAL"
        );
        assert_eq!(wal.read_all().await.expect("read all"), vec![fits]);
        assert_eq!(durable, wal.byte_len().await.expect("durable length"));
    }

    /// ChatGPT linear review P2 (missing regression coverage): one request of
    /// several records is one frame, one fsync and one acknowledgement, and a
    /// failed request leaves none of its records behind.
    #[tokio::test]
    async fn writer_commits_a_multi_record_request_atomically() {
        let temp = tempfile::tempdir().expect("temp");
        let path = temp.path().join("commit.wal");
        let wal = Wal::new(&path);
        let first = insert_record(1, 10, "1", "Ada");
        let second = insert_record(2, 11, "2", "Grace");
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let reply = enqueue_batch(&sender, vec![first.clone(), second.clone()]);
        drop(sender);
        writer_loop(
            wal.clone(),
            receiver,
            "0".parse().expect("maximum delay"),
            async |_| {},
        )
        .await;
        let durable = reply
            .await
            .expect("writer reply")
            .expect("both records commit");
        assert_eq!(wal.sync_count(), 1, "one fsync for the whole request");
        assert_eq!(wal.read_all().await.expect("read all"), vec![first, second]);
        assert_eq!(durable, wal.byte_len().await.expect("durable length"));

        wal.fail_next_sync();
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let failed = enqueue_batch(
            &sender,
            vec![
                insert_record(3, 12, "3", "Alan"),
                insert_record(4, 13, "4", "Edsger"),
            ],
        );
        drop(sender);
        writer_loop(
            wal.clone(),
            receiver,
            "0".parse().expect("maximum delay"),
            async |_| {},
        )
        .await;
        assert!(
            failed.await.expect("writer reply").is_err(),
            "the failed request reports the fence"
        );
        assert_eq!(
            std::fs::metadata(&path).expect("WAL length").len(),
            durable,
            "a failed request leaves none of its records behind"
        );
    }

    /// PR #90 review P2-2: when a single writer round splits across the v2
    /// frame cap and the second chunk fails its fsync, the first chunk stays
    /// durable and acknowledged, while the failing chunk, every later request
    /// in the round, and any empty probe in the round all fail with the fence.
    #[tokio::test]
    async fn writer_fails_second_split_chunk_after_first_became_durable() {
        let temp = tempfile::tempdir().expect("temp");
        let path = temp.path().join("commit.wal");
        let wal = Wal::new(&path);
        let text_len = 9 * 1024 * 1024;
        assert!(
            2 * text_len > MAX_WAL_GROUP_JSON_LEN,
            "two 9 MiB requests must split into two chunks"
        );
        let first = insert_record(1, 10, "1", &"a".repeat(text_len));
        let second = insert_record(2, 11, "2", &"b".repeat(text_len));
        let third = insert_record(3, 12, "3", "trailing");

        wal.fail_sync_on(2);
        let (sender, receiver) = mpsc::channel(DEFAULT_QUEUE_DEPTH);
        let first_reply = enqueue(&sender, first.clone());
        let second_reply = enqueue(&sender, second);
        let third_reply = enqueue(&sender, third);
        let probe_reply = enqueue_batch(&sender, Vec::new());
        drop(sender);
        writer_loop(
            wal.clone(),
            receiver,
            "0".parse().expect("maximum delay"),
            async |_| {},
        )
        .await;

        let durable_len = first_reply
            .await
            .expect("first reply")
            .expect("first split chunk must commit durably");
        assert!(
            second_reply.await.expect("second reply").is_err(),
            "second split chunk must fail on the injected fsync error"
        );
        assert!(
            third_reply.await.expect("third reply").is_err(),
            "trailing request after the failed chunk must fail with the fence"
        );
        assert!(
            probe_reply.await.expect("probe reply").is_err(),
            "probe in a fenced round must never report a length"
        );
        assert_eq!(wal.sync_count(), 2, "chunk 1 succeeded, chunk 2 failed");
        assert!(wal.failure().is_some(), "second chunk failure fences WAL");
        assert_eq!(
            std::fs::metadata(&path).expect("WAL length").len(),
            durable_len,
            "failed second chunk leaves no trailing bytes on disk"
        );
        assert_eq!(
            wal.read_all().await.expect("read durable prefix"),
            vec![first],
            "only the first split chunk is durable"
        );
    }

    #[tokio::test]
    async fn writer_empty_probe_returns_current_durable_len() {
        let temp = tempfile::tempdir().expect("temp");
        let wal = Wal::new(temp.path().join("commit.wal"));
        let writer = WalWriter::spawn(wal.clone());

        // Probe on empty WAL.
        let empty_len = writer
            .append_many_with_len(Vec::new())
            .await
            .expect("empty probe");
        assert_eq!(empty_len, 0);

        // Append something, then probe again.
        let r = insert_record(1, 10, "1", "Ada");
        let after = writer.append_with_len(r).await.expect("append");
        let probe_len = writer
            .append_many_with_len(Vec::new())
            .await
            .expect("probe after");
        assert_eq!(probe_len, after);
    }

    /// Review r1 P1 regression: a shutdown signal landing between the loop's
    /// flag check and its notify registration must not be lost.
    /// `notify_waiters` stores no permit, so the pre-fix loop (flag check,
    /// then `notified()` created inside `select!`) could miss the wakeup and
    /// block in `rx.recv()` forever — sender clones keep the channel open —
    /// hanging `WalWriter::shutdown` on the join. The hook pauses the loop
    /// exactly in that window; the test fires the signal there and asserts
    /// shutdown completes within a bounded timeout.
    #[tokio::test]
    async fn shutdown_wakeup_between_flag_check_and_registration_is_not_lost() {
        let temp = tempfile::tempdir().expect("temp");
        let wal = Wal::new(temp.path().join("commit.wal"));
        let hook = std::sync::Arc::new(ShutdownRaceHook::new());
        let writer = WalWriter::spawn_with_shutdown_race_hook(wal.clone(), hook.clone());

        // The loop's first pass reaches the hook: it has checked the flag
        // (false) and is paused before registering on the shutdown notify.
        hook.at_hook.wait().await;

        // Force the lost-wakeup interleaving: set the flag and fire
        // notify_waiters while the loop is paused between its flag check and
        // its notify registration — exactly the window the pre-fix code had.
        writer
            .shutdown
            .flag
            .store(true, std::sync::atomic::Ordering::SeqCst);
        writer.shutdown.notify.notify_waiters();
        hook.release.wait().await;

        // The loop must observe the flag on its post-registration re-check
        // and exit; shutdown must complete within a bounded timeout. Before
        // the register-then-recheck fix this hung forever.
        tokio::time::timeout(std::time::Duration::from_secs(5), writer.shutdown())
            .await
            .expect("shutdown completes despite the forced lost-wakeup interleaving");

        // The writer task is joined: new appends are refused.
        let err = writer
            .append_with_len(insert_record(1, 10, "1", "Ada"))
            .await
            .expect_err("appends are refused after shutdown");
        assert!(
            err.to_string().contains("closed"),
            "unexpected error: {err}"
        );
    }
}
