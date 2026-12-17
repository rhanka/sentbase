use crate::commit_stream::CommitRecord;
use opendb_common::perf_timing::{PerfCounter, Span, dump_perf_counters_to, perf_enabled};
use opendb_common::{OpenDbError, OpenDbResult};
use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use tokio::fs::{self, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Mutex;

static WAL_APPEND_OUTER: PerfCounter = PerfCounter::new("wal.append_with_len");
static WAL_OPEN: PerfCounter = PerfCounter::new("wal.open+seek+set_len");
static WAL_WRITE: PerfCounter = PerfCounter::new("wal.write_all");
static WAL_SYNC: PerfCounter = PerfCounter::new("wal.sync_data");
static WAL_PREFIX_SCAN: PerfCounter = PerfCounter::new("wal.durable_prefix_len_cold");
static WAL_ENCODE: PerfCounter = PerfCounter::new("wal.encode_frame_serde_json");
static WAL_APPEND_DUMP_COUNT: AtomicU64 = AtomicU64::new(0);
static WAL_COALESCED_REQUESTS: AtomicU64 = AtomicU64::new(0);

const WAL_MAGIC: &[u8; 4] = b"ODW1";
const WAL_FRAME_VERSION: u16 = 1;
/// Design §3.4: one v2 frame per accepted raft command. The payload is a
/// `u32` record count followed by the JSON record array; the shared frame
/// header carries the payload length and checksum. v1 frames (one record
/// per frame) stay readable for migration and the golden fixtures.
const WAL_FRAME_VERSION_V2: u16 = 2;
const GROUP_COUNT_LEN: usize = 4;
/// Design §3.4 R1: cap full v2 WAL frames at 16 MiB.
pub const MAX_WAL_FRAME_LEN: usize = 16 * 1024 * 1024;
const FRAME_HEADER_LEN: usize = 16;
const FRAME_RESERVED: u16 = 0;
/// Largest JSON record-array length one v2 group frame can carry: the cap
/// covers the header, the record count and the encoded array itself.
pub const MAX_WAL_GROUP_JSON_LEN: usize = MAX_WAL_FRAME_LEN - FRAME_HEADER_LEN - GROUP_COUNT_LEN;

/// Verify the v2 group size without allocating its encoded representation.
pub fn validate_group_frame_size(records: &[CommitRecord]) -> OpenDbResult<()> {
    if records.is_empty() {
        return Ok(());
    }
    u32::try_from(records.len())
        .map_err(|_| OpenDbError::Sql("54000: WAL group record count exceeds u32".to_owned()))?;
    bounded_json_len(records, MAX_WAL_GROUP_JSON_LEN)?;
    Ok(())
}

/// Measure an encoded JSON value, stopping as soon as it exceeds the caller's limit.
pub fn bounded_json_len<T: serde::Serialize + ?Sized>(
    value: &T,
    max: usize,
) -> OpenDbResult<usize> {
    struct Counter {
        remaining: usize,
        exceeded: bool,
    }
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if let Some(remaining) = self.remaining.checked_sub(bytes.len()) {
                self.remaining = remaining;
                Ok(bytes.len())
            } else {
                self.exceeded = true;
                Err(std::io::Error::other("JSON length limit exceeded"))
            }
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter {
        remaining: max,
        exceeded: false,
    };
    serde_json::to_writer(&mut counter, value).map_err(|error| {
        if counter.exceeded {
            OpenDbError::Sql(format!("54000: encoded value exceeds {max} bytes"))
        } else {
            OpenDbError::Storage(format!("encode JSON: {error}"))
        }
    })?;
    Ok(max - counter.remaining)
}

#[derive(Clone, Debug)]
pub struct Wal {
    path: PathBuf,
    state: Arc<WalState>,
}

#[derive(Debug, Default)]
struct WalState {
    durable_len: Mutex<Option<u64>>,
    failure: OnceLock<OpenDbError>,
    diagnostics: PerfDiagnosticSubmitter,
    #[cfg(test)]
    sync_count: AtomicU64,
    #[cfg(test)]
    fail_sync_countdown: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    fail_next_tail_truncation: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    fail_next_recovery_fence: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    unfenceable_failures: AtomicU64,
}

impl Wal {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let state = state_for_path(&path);
        Self { path, state }
    }

    #[cfg(test)]
    pub(crate) fn new_with_diagnostics(
        path: impl Into<PathBuf>,
        diagnostics: PerfDiagnosticSubmitter,
    ) -> Self {
        Self {
            path: path.into(),
            state: Arc::new(WalState {
                diagnostics,
                ..WalState::default()
            }),
        }
    }

    pub fn failure(&self) -> Option<&OpenDbError> {
        self.state.failure.get()
    }

    pub async fn append(&self, record: &CommitRecord) -> OpenDbResult<()> {
        self.append_with_len(record).await.map(|_| ())
    }

    pub async fn append_with_len(&self, record: &CommitRecord) -> OpenDbResult<u64> {
        self.append_many_with_len(std::slice::from_ref(record))
            .await
    }

    /// Atomically append all `records` to the WAL with a single fsync.
    ///
    /// Group-commit primitive: callers that have N records to durably append
    /// (typically a multi-row INSERT statement exploded into N CommitRecords)
    /// should use this rather than calling `append_with_len` N times. On
    /// success returns the WAL byte length after the batch. A persistence
    /// failure fences all handles for this WAL. Readers retain the previous
    /// durable prefix and the writer attempts to remove the failed tail.
    pub async fn append_many_with_len(&self, records: &[CommitRecord]) -> OpenDbResult<u64> {
        self.append_group_with_len(records, 0).await
    }

    pub(crate) async fn append_group_with_len(
        &self,
        records: &[CommitRecord],
        coalesced_requests: usize,
    ) -> OpenDbResult<u64> {
        self.append_encoded(
            || {
                let _encode_span = Span::start(&WAL_ENCODE);
                // Design §3.4 S3: one v2 group frame per accepted command/batch,
                // synced as a whole before the caller advances `A`/`W`.
                encode_group_frame(records)
            },
            records.len(),
            coalesced_requests,
        )
        .await
    }

    /// Atomically append `records` as one v1 frame each, with a single fsync.
    ///
    /// Design §3.4 S3 legacy replay: a normal entry without `base_records` was
    /// committed by a version whose WAL held one record per frame, so replay
    /// keeps that encoding. A v1 frame is bounded by its `u32` payload length,
    /// not by the 16 MiB v2 group cap, which lets a committed-but-unapplied
    /// legacy entry larger than the cap still be applied.
    pub async fn append_legacy_many_with_len(&self, records: &[CommitRecord]) -> OpenDbResult<u64> {
        self.append_legacy_group_with_len(records, 0).await
    }

    pub(crate) async fn append_legacy_group_with_len(
        &self,
        records: &[CommitRecord],
        coalesced_requests: usize,
    ) -> OpenDbResult<u64> {
        self.append_encoded(
            || {
                let _encode_span = Span::start(&WAL_ENCODE);
                encode_legacy_frames(records)
            },
            records.len(),
            coalesced_requests,
        )
        .await
    }

    /// Append one encoded request under the durable-length lock.
    ///
    /// `encode` runs only once the WAL is known to accept the append: a
    /// fenced WAL reports its fence before the request is encoded, so an
    /// oversize request never hides the recovery requirement behind 54000.
    async fn append_encoded(
        &self,
        encode: impl FnOnce() -> OpenDbResult<Vec<u8>>,
        record_count: usize,
        coalesced_requests: usize,
    ) -> OpenDbResult<u64> {
        let _outer_span = Span::start(&WAL_APPEND_OUTER);
        let mut cached = self.state.durable_len.lock().await;
        if let Some(error) = self.failure() {
            return Err(error.clone());
        }
        // A fenced WAL holds a tail a restart could replay. Read the fence
        // before every modification, whoever recorded it.
        self.require_recovered_tail().await?;
        let parent = containing_dir(&self.path);

        fs::create_dir_all(&parent)
            .await
            .map_err(|error| storage_error(&self.path, "create parent directory", error))?;

        let existed_before = match fs::try_exists(&self.path).await {
            Ok(exists) => exists,
            Err(error) => return Err(storage_error(&self.path, "check wal existence", error)),
        };

        let append_offset = match *cached {
            Some(len) => len,
            None => {
                let _scan_span = Span::start(&WAL_PREFIX_SCAN);
                let len = durable_prefix_len(&self.path).await?;
                *cached = Some(len);
                len
            }
        };

        if record_count == 0 {
            return Ok(append_offset);
        }

        let buffer = encode()?;

        let open_span = Span::start(&WAL_OPEN);
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&self.path)
            .await
            .map_err(|error| storage_error(&self.path, "open wal for append", error))?;

        file.set_len(append_offset)
            .await
            .map_err(|error| storage_error(&self.path, "truncate torn wal tail", error))?;
        file.seek(std::io::SeekFrom::Start(append_offset))
            .await
            .map_err(|error| storage_error(&self.path, "seek wal for append", error))?;
        drop(open_span);
        let persistence = async {
            {
                let _write_span = Span::start(&WAL_WRITE);
                file.write_all(&buffer)
                    .await
                    .map_err(|error| storage_error(&self.path, "write wal frame", error))?;
            }
            {
                let _sync_span = Span::start(&WAL_SYNC);
                self.sync_data(&mut file)
                    .await
                    .map_err(|error| storage_error(&self.path, "sync wal file data", error))?;
            }
            if !existed_before {
                sync_directory(&self.path, parent.clone()).await?;
            }
            Ok::<(), OpenDbError>(())
        }
        .await;
        if let Err(error) = persistence {
            let _ = self.state.failure.set(error.clone());
            // Flush any in-flight buffered write before truncating. The fence
            // still protects live readers if cleanup itself fails.
            let _ = file.flush().await;
            if let Err(_cleanup) = self
                .discard_failed_tail(&mut file, append_offset, parent, existed_before)
                .await
            {
                // Complete frames of an unacknowledged group may still be on
                // disk. Persist the recovery intent so reopening refuses the
                // WAL; if that write fails too, stop the process rather than
                // return an error a restart could contradict. No diagnostic
                // write happens here either: a synchronous stderr write can
                // block indefinitely on a full pipe while this append holds
                // the durable-length lock. The fence file on disk and the
                // persistence error returned below carry the facts.
                match self.write_recovery_fence(append_offset).await {
                    Ok(()) => {}
                    Err(_fence_error) => self.stop_unfenceable_wal(),
                }
            }
            return Err(error);
        }

        let new_len = append_offset + buffer.len() as u64;
        *cached = Some(new_len);
        // The record is durable and the acknowledgement is computed. Release
        // the durable-length lock, then hand diagnostics to the consumer
        // thread through a bounded try_send that drops its payload when the
        // queue is full. Nothing diagnostic runs on this path beyond two
        // atomic updates and that non-blocking submission, so a sink that
        // never returns can neither delay this acknowledgement nor the
        // writer's next batch, and a rejected or panicking sink cannot
        // unwind an append whose fsync already succeeded.
        drop(cached);

        if coalesced_requests > 0 {
            WAL_COALESCED_REQUESTS.fetch_add(coalesced_requests as u64, Ordering::Relaxed);
        }
        let before = WAL_APPEND_DUMP_COUNT.fetch_add(record_count as u64, Ordering::Relaxed);
        let after = before + record_count as u64;
        if before / 100 < after / 100 {
            let coalesced = WAL_COALESCED_REQUESTS.load(Ordering::Relaxed);
            self.state.diagnostics.submit(coalesced);
        }

        Ok(new_len)
    }

    /// Remove the frames a failed append left behind and make the removal
    /// durable, so the next append and the next restart both see the last
    /// acknowledged prefix. Returns why the cleanup failed when it did.
    async fn discard_failed_tail(
        &self,
        file: &mut fs::File,
        durable_len: u64,
        parent: PathBuf,
        existed_before: bool,
    ) -> OpenDbResult<()> {
        let truncate = async {
            self.truncate_failed_tail(file, durable_len).await?;
            file.sync_data().await
        }
        .await;
        match truncate {
            Err(error) => Err(storage_error(&self.path, "discard failed wal tail", error)),
            Ok(()) if !existed_before => sync_directory(&self.path, parent).await,
            Ok(()) => Ok(()),
        }
    }

    async fn truncate_failed_tail(&self, file: &mut fs::File, offset: u64) -> std::io::Result<()> {
        #[cfg(test)]
        if self
            .state
            .fail_next_tail_truncation
            .swap(false, Ordering::Relaxed)
        {
            return Err(std::io::Error::other(
                "injected WAL tail truncation failure",
            ));
        }
        file.set_len(offset).await
    }

    /// A failed append whose tail could be neither truncated nor fenced leaves
    /// complete but unacknowledged frames on disk. A restart could replay them,
    /// so no caller may receive an error here: stop the process instead, so the
    /// caller observes a dropped connection that no restart can contradict.
    /// Nothing runs before termination except the test counter: no lock, no
    /// diagnostic write, no flush. Synchronous stderr I/O can block
    /// indefinitely on a full or readerless pipe, and a panic guard cannot
    /// interrupt a write that never returns.
    fn stop_unfenceable_wal(&self) -> ! {
        #[cfg(test)]
        self.state
            .unfenceable_failures
            .fetch_add(1, Ordering::Relaxed);
        escalate_unfenceable_wal(terminate_unfenceable_wal)
    }

    async fn sync_data(&self, file: &mut fs::File) -> std::io::Result<()> {
        #[cfg(test)]
        {
            self.state.sync_count.fetch_add(1, Ordering::Relaxed);
            if self.state.fail_sync_countdown.try_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |n| n.checked_sub(1),
            ) == Ok(1)
            {
                file.flush().await?;
                return Err(std::io::Error::other("injected WAL fsync failure"));
            }
        }
        file.sync_data().await
    }

    fn recovery_fence_path(&self) -> PathBuf {
        let mut path = self.path.clone().into_os_string();
        path.push(".recovery-required");
        path.into()
    }

    async fn write_recovery_fence(&self, durable_len: u64) -> OpenDbResult<()> {
        let path = self.recovery_fence_path();
        #[cfg(test)]
        if self
            .state
            .fail_next_recovery_fence
            .swap(false, Ordering::Relaxed)
        {
            return Err(storage_error(
                &path,
                "persist WAL recovery fence",
                "injected WAL recovery fence failure",
            ));
        }
        let write = async {
            let mut fence = fs::File::create(&path).await?;
            fence.write_all(durable_len.to_string().as_bytes()).await?;
            fence.sync_all().await
        };
        write
            .await
            .map_err(|error| storage_error(&path, "persist WAL recovery fence", error))?;
        sync_directory(&path, containing_dir(&path)).await
    }

    async fn require_recovered_tail(&self) -> OpenDbResult<()> {
        let path = self.recovery_fence_path();
        if fs::try_exists(&path)
            .await
            .map_err(|error| storage_error(&path, "check WAL recovery fence", error))?
        {
            return Err(OpenDbError::Storage(format!(
                "recover WAL {} before reopening it (fence {})",
                self.path.display(),
                path.display()
            )));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn fail_next_sync(&self) {
        self.fail_sync_on(1);
    }

    /// Fail the `countdown`-th upcoming fsync (1 = next sync, 2 = second sync,
    /// leaving the first sync durable).
    #[cfg(test)]
    pub(crate) fn fail_sync_on(&self, countdown: usize) {
        self.state
            .fail_sync_countdown
            .store(countdown, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_tail_truncation(&self) {
        self.state
            .fail_next_tail_truncation
            .store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_recovery_fence(&self) {
        self.state
            .fail_next_recovery_fence
            .store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn unfenceable_failures(&self) -> u64 {
        self.state.unfenceable_failures.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn sync_count(&self) -> u64 {
        self.state.sync_count.load(Ordering::Relaxed)
    }

    pub async fn read_all(&self) -> OpenDbResult<Vec<CommitRecord>> {
        Ok(self.read_all_with_len().await?.0)
    }

    pub async fn read_all_with_len(&self) -> OpenDbResult<(Vec<CommitRecord>, u64)> {
        let cached = self.state.durable_len.lock().await;
        if cached.is_none() {
            self.require_recovered_tail().await?;
        }
        let mut bytes = match fs::read(&self.path).await {
            Ok(contents) => contents,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok((Vec::new(), 0)),
            Err(error) => return Err(storage_error(&self.path, "read wal file", error)),
        };

        if let Some(len) = *cached {
            bytes.truncate(len as usize);
        }
        drop(cached);
        let byte_len = bytes.len() as u64;
        Ok((decode_records(&self.path, &bytes)?.records, byte_len))
    }

    pub async fn byte_len(&self) -> OpenDbResult<u64> {
        let cached = self.state.durable_len.lock().await;
        if let Some(len) = *cached {
            return Ok(len);
        }
        self.require_recovered_tail().await?;
        match fs::metadata(&self.path).await {
            Ok(metadata) => Ok(metadata.len()),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(0),
            Err(error) => Err(storage_error(&self.path, "stat wal file", error)),
        }
    }

    /// Decode only complete frames within the published byte boundary.
    pub async fn read_strict_prefix(&self, len: u64) -> OpenDbResult<Vec<CommitRecord>> {
        let mut records = Vec::new();
        self.scan_prefix(len, |frame| records.extend(frame)).await?;
        Ok(records)
    }

    pub fn retained_verifier(&self, len: Option<u64>) -> OpenDbResult<RetainedWalVerifier<'_>> {
        self.retained_verifier_from(len, 0)
    }

    /// Start-at-offset verifier (design section 7.3): verification
    /// begins at byte `start` of the active WAL instead of byte 0, so
    /// suffix verification after rotation (or across the unrotated
    /// middle at startup, section 8.6 R1'(b2)) never re-reads the
    /// rotated-out prefix. `offset()` reports absolute file offsets.
    pub fn retained_verifier_from(
        &self,
        len: Option<u64>,
        start: u64,
    ) -> OpenDbResult<RetainedWalVerifier<'_>> {
        RetainedWalVerifier::at_path(&self.path, len, start)
    }

    /// Physical on-disk WAL length, ignoring the durable-length
    /// cache (design section 8.6 R0'): recovery decides a pending
    /// rotation intent by the file length it finds, which is this
    /// value — a missing file reads as 0.
    pub fn physical_len(&self) -> OpenDbResult<u64> {
        match std::fs::metadata(&self.path) {
            Ok(metadata) => Ok(metadata.len()),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(0),
            Err(error) => Err(storage_error(&self.path, "stat wal file", error)),
        }
    }

    /// Whether the on-disk recovery fence is present (design section
    /// 7.3 W1): rotation renames over `commit.wal` outside the append
    /// path, so it must refuse to touch a fenced WAL itself.
    pub async fn recovery_fence_present(&self) -> OpenDbResult<bool> {
        fs::try_exists(self.recovery_fence_path())
            .await
            .map_err(|error| storage_error(&self.path, "check WAL recovery fence", error))
    }

    /// Strict-stream summary of the byte range `[start, end)` (design
    /// section 8.6 R1'(b2)): frame headers and CRCs, strict record
    /// decode, record count and strictly increasing `(tx_id, ts)` —
    /// with no retained-group matching, for spans whose base entries
    /// or base snapshot no longer exist.
    pub fn strict_stream_summary(
        &self,
        start: u64,
        end: u64,
    ) -> OpenDbResult<StrictStreamSummary> {
        strict_stream_summary_at(&self.path, start, end)
    }

    /// Copy `self.path[start, start + len)` to `dest` (design section
    /// 7.3 W2), streamed with a fixed buffer and synced before
    /// returning. The durable-length lock is held for the whole copy,
    /// excluding appends exactly as `truncate_and_sync` does.
    pub async fn copy_suffix_to(
        &self,
        start: u64,
        len: u64,
        dest: &std::path::Path,
    ) -> OpenDbResult<u64> {
        let _cached = self.state.durable_len.lock().await;
        if let Some(error) = self.failure() {
            return Err(error.clone());
        }
        let mut source = fs::File::open(&self.path)
            .await
            .map_err(|error| storage_error(&self.path, "open wal for suffix copy", error))?;
        let physical = source
            .metadata()
            .await
            .map_err(|error| storage_error(&self.path, "stat wal for suffix copy", error))?
            .len();
        if start.checked_add(len).is_none_or(|end| end > physical) {
            return Err(storage_error(
                &self.path,
                "copy wal suffix",
                "suffix range exceeds physical WAL length",
            ));
        }
        source
            .seek(std::io::SeekFrom::Start(start))
            .await
            .map_err(|error| storage_error(&self.path, "seek wal for suffix copy", error))?;
        let mut target = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(dest)
            .await
            .map_err(|error| storage_error(dest, "create rotation staging file", error))?;
        let copied = tokio::io::copy(&mut source.take(len), &mut target)
            .await
            .map_err(|error| storage_error(dest, "copy wal suffix", error))?;
        target
            .sync_all()
            .await
            .map_err(|error| storage_error(dest, "sync rotation staging file", error))?;
        if copied != len {
            return Err(storage_error(
                dest,
                "copy wal suffix",
                "short suffix copy",
            ));
        }
        Ok(copied)
    }

    /// Rename a verified rotation staging file over the active WAL
    /// (design section 7.3 W4): rename, sync the WAL file, sync the
    /// directory, then update the durable-length cache to the actual
    /// post-rename length. Returns that length; a length other than
    /// `suffix_len` is reported as an error after the cache update, so
    /// no append can ever target a stale offset.
    pub async fn install_rotated_tmp(
        &self,
        tmp: &std::path::Path,
        suffix_len: u64,
    ) -> OpenDbResult<u64> {
        let mut cached = self.state.durable_len.lock().await;
        fs::rename(tmp, &self.path)
            .await
            .map_err(|error| storage_error(&self.path, "rename rotated wal", error))?;
        let parent = containing_dir(&self.path);
        let file = fs::File::open(&self.path)
            .await
            .map_err(|error| storage_error(&self.path, "open rotated wal", error))?;
        let physical = file
            .metadata()
            .await
            .map_err(|error| storage_error(&self.path, "stat rotated wal", error))?
            .len();
        *cached = Some(physical);
        file.sync_all()
            .await
            .map_err(|error| storage_error(&self.path, "sync rotated wal", error))?;
        drop(file);
        sync_directory(&self.path, parent).await?;
        if physical != suffix_len {
            return Err(storage_error(
                &self.path,
                "install rotated wal",
                format!("rotated wal length {physical} differs from expected suffix length {suffix_len}"),
            ));
        }
        Ok(physical)
    }

    async fn scan_prefix(
        &self,
        bound: u64,
        mut consume: impl FnMut(Vec<CommitRecord>),
    ) -> OpenDbResult<u64> {
        if bound == 0 {
            return Ok(0);
        }
        let invalid = |message: &str| storage_error(&self.path, "verify WAL prefix", message);
        let mut file = fs::File::open(&self.path)
            .await
            .map_err(|error| invalid(&error.to_string()))?;
        let physical = file
            .metadata()
            .await
            .map_err(|error| invalid(&error.to_string()))?
            .len();
        if bound > physical {
            return Err(invalid("prefix boundary exceeds physical WAL length"));
        }
        let mut offset = 0;
        let mut record_index = 0;
        while offset < bound {
            let mut header = [0; FRAME_HEADER_LEN];
            if bound - offset < FRAME_HEADER_LEN as u64 {
                return Err(invalid("incomplete prefix frame header"));
            }
            file.read_exact(&mut header)
                .await
                .map_err(|error| invalid(&error.to_string()))?;
            let version = u16::from_le_bytes(header[4..6].try_into().unwrap());
            let reserved = u16::from_le_bytes(header[6..8].try_into().unwrap());
            if &header[..4] != WAL_MAGIC
                || reserved != FRAME_RESERVED
                || !matches!(version, WAL_FRAME_VERSION | WAL_FRAME_VERSION_V2)
            {
                return Err(invalid("invalid prefix frame header"));
            }
            let payload_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
            let frame_len = FRAME_HEADER_LEN
                .checked_add(payload_len)
                .ok_or_else(|| invalid("frame length overflow"))?;
            if frame_len as u64 > bound - offset {
                return Err(invalid("frame crosses prefix boundary"));
            }
            let mut count_bytes = [0; GROUP_COUNT_LEN];
            let (count, json_len) = if version == WAL_FRAME_VERSION_V2 {
                if frame_len > MAX_WAL_FRAME_LEN || payload_len < GROUP_COUNT_LEN {
                    return Err(invalid("invalid v2 frame size"));
                }
                file.read_exact(&mut count_bytes)
                    .await
                    .map_err(|error| invalid(&error.to_string()))?;
                let count = u32::from_le_bytes(count_bytes) as usize;
                if count == 0 || count > payload_len - GROUP_COUNT_LEN {
                    return Err(invalid("invalid v2 frame count"));
                }
                (count, payload_len - GROUP_COUNT_LEN)
            } else {
                (1, payload_len)
            };
            let mut json = vec![0; json_len];
            file.read_exact(&mut json)
                .await
                .map_err(|error| invalid(&error.to_string()))?;
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&header[4..12]);
            if version == WAL_FRAME_VERSION_V2 {
                hasher.update(&count_bytes);
            }
            hasher.update(&json);
            if hasher.finalize() != u32::from_le_bytes(header[12..16].try_into().unwrap()) {
                return Err(invalid("frame checksum mismatch"));
            }
            let frame = if version == WAL_FRAME_VERSION_V2 {
                let mut decoder = serde_json::Deserializer::from_slice(&json);
                let records =
                    serde::de::DeserializeSeed::deserialize(ExactRecordCount(count), &mut decoder)
                        .map_err(|error| invalid(&error.to_string()))?;
                decoder.end().map_err(|error| invalid(&error.to_string()))?;
                records
            } else {
                vec![decode_frame(&self.path, &json, record_index)?]
            };
            record_index += count;
            consume(frame);
            offset += frame_len as u64;
        }
        Ok(offset)
    }

    /// Truncate the WAL to `len` bytes and sync file and directory
    /// (design §3.4 R2: discard exactly the unverified suffix).
    pub async fn truncate_and_sync(&self, len: u64) -> OpenDbResult<()> {
        // Appends hold `state.durable_len` for their whole append, so taking
        // it here excludes them for the truncate, as the old append lock did.
        let mut cached = self.state.durable_len.lock().await;
        let parent = containing_dir(&self.path);
        fs::create_dir_all(&parent)
            .await
            .map_err(|error| storage_error(&self.path, "create parent directory", error))?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&self.path)
            .await
            .map_err(|error| storage_error(&self.path, "open wal for truncate", error))?;
        file.set_len(len)
            .await
            .map_err(|error| storage_error(&self.path, "truncate wal suffix", error))?;
        file.sync_data()
            .await
            .map_err(|error| storage_error(&self.path, "sync truncated wal", error))?;
        drop(file);
        sync_directory(&self.path, parent).await?;
        *cached = Some(len);
        Ok(())
    }
}

fn state_for_path(path: &PathBuf) -> Arc<WalState> {
    static STATES: OnceLock<std::sync::Mutex<BTreeMap<PathBuf, Weak<WalState>>>> = OnceLock::new();
    let states = STATES.get_or_init(|| std::sync::Mutex::new(BTreeMap::new()));
    let mut states = states.lock().expect("wal state registry poisoned");
    if let Some(state) = states.get(path).and_then(Weak::upgrade) {
        return state;
    }
    let state = Arc::new(WalState::default());
    states.insert(path.clone(), Arc::downgrade(&state));
    state
}

#[derive(Debug)]
struct ExactRecordCount(usize);

pub struct RetainedWalVerifier<'a> {
    path: &'a std::path::Path,
    file: Option<std::fs::File>,
    bound: u64,
    exact: bool,
    offset: u64,
}

impl<'a> RetainedWalVerifier<'a> {
    /// Open a verifier over an arbitrary WAL-shaped file (the active
    /// `commit.wal`, or a rotation staging copy at W2) starting at
    /// absolute byte `start`. `offset()` reports absolute offsets
    /// from that start, and `finish()` requires exactly `bound` when
    /// `len` was given.
    pub fn at_path(
        path: &'a std::path::Path,
        len: Option<u64>,
        start: u64,
    ) -> OpenDbResult<RetainedWalVerifier<'a>> {
        use std::io::{Seek, SeekFrom};
        let mut file = match std::fs::File::open(path) {
            Ok(file) => Some(file),
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => return Err(storage_error(path, "verify WAL prefix", error)),
        };
        let physical = file
            .as_ref()
            .map_or(Ok(0), |file| file.metadata().map(|meta| meta.len()))
            .map_err(|error| storage_error(path, "verify WAL prefix", error))?;
        let bound = len.unwrap_or(physical);
        if bound > physical || start > bound {
            return Err(storage_error(
                path,
                "verify WAL prefix",
                "prefix boundary exceeds physical WAL length",
            ));
        }
        if let Some(file) = file.as_mut() {
            if start != 0 {
                file.seek(SeekFrom::Start(start))
                    .map_err(|error| storage_error(path, "verify WAL prefix", error))?;
            }
        } else if start != 0 {
            return Err(storage_error(
                path,
                "verify WAL prefix",
                "nonzero verifier start on a missing WAL file",
            ));
        }
        Ok(RetainedWalVerifier {
            path,
            file,
            bound,
            exact: len.is_some(),
            offset: start,
        })
    }

    /// Supply the original retained encoding for the legacy byte-match fast path.
    pub fn verify_group<R: std::io::Read>(
        &mut self,
        group: &[CommitRecord],
        mut legacy_record: impl FnMut() -> std::io::Result<(u64, R)>,
    ) -> OpenDbResult<()> {
        use std::io::{Read, Seek, SeekFrom};
        let invalid = |message| storage_error(self.path, "verify WAL prefix", message);
        let io_error = |error| storage_error(self.path, "verify WAL prefix", error);
        let mut remaining = group;
        while let Some(first) = remaining.first() {
            let mut header = [0; FRAME_HEADER_LEN];
            let available = self.bound - self.offset;
            if available < FRAME_HEADER_LEN as u64 {
                return Err(invalid("incomplete prefix frame header"));
            }
            let file = self
                .file
                .as_mut()
                .expect("nonempty verified WAL has a file");
            file.read_exact(&mut header)
                .map_err(|error| storage_error(self.path, "verify WAL prefix", error))?;
            let version = u16::from_le_bytes(header[4..6].try_into().unwrap());
            let reserved = u16::from_le_bytes(header[6..8].try_into().unwrap());
            if &header[..4] != WAL_MAGIC
                || reserved != FRAME_RESERVED
                || !matches!(version, WAL_FRAME_VERSION | WAL_FRAME_VERSION_V2)
            {
                return Err(invalid("invalid prefix frame header"));
            }
            let payload_len = u64::from(u32::from_le_bytes(header[8..12].try_into().unwrap()));
            let frame_len = FRAME_HEADER_LEN as u64 + payload_len;
            if frame_len > available {
                return Err(invalid("frame crosses prefix boundary"));
            }
            let mut checksum = crc32fast::Hasher::new();
            checksum.update(&header[4..12]);
            let legacy_mismatch = if version == WAL_FRAME_VERSION_V2 {
                if frame_len > MAX_WAL_FRAME_LEN as u64 || payload_len < GROUP_COUNT_LEN as u64 {
                    return Err(invalid("invalid v2 frame size"));
                }
                let mut count_bytes = [0; GROUP_COUNT_LEN];
                file.read_exact(&mut count_bytes)
                    .map_err(|error| storage_error(self.path, "verify WAL prefix", error))?;
                let json_len = payload_len - GROUP_COUNT_LEN as u64;
                let count = u32::from_le_bytes(count_bytes) as usize;
                if remaining.len() != group.len() || count != group.len() || count as u64 > json_len
                {
                    return Err(invalid("v2 frame count differs from retained group"));
                }
                checksum.update(&count_bytes);
                let mut checked = ChecksummedRead {
                    reader: file.by_ref().take(json_len),
                    checksum,
                };
                let mut decoder =
                    serde_json::Deserializer::from_reader(std::io::BufReader::new(&mut checked));
                serde::de::Deserializer::deserialize_seq(&mut decoder, MatchingRecords(remaining))
                    .map_err(|error| storage_error(self.path, "verify WAL prefix", error))?;
                decoder
                    .end()
                    .map_err(|error| storage_error(self.path, "verify WAL prefix", error))?;
                if checked.reader.limit() != 0 {
                    return Err(invalid("truncated frame"));
                }
                checksum = checked.checksum;
                remaining = &[];
                false
            } else {
                let (retained_len, mut expected) = legacy_record().map_err(io_error)?;
                let mut identical = payload_len == retained_len;
                if !identical {
                    // Bound the fallback by a trusted record size, allowing
                    // for historical defaults and JSON string escapes.
                    let encoded_len = bounded_json_len(first, usize::MAX)? as u64;
                    let limit = retained_len
                        .max(encoded_len)
                        .saturating_mul(6)
                        .saturating_add(64);
                    if payload_len > limit {
                        return Err(invalid("legacy frame length exceeds retained record size"));
                    }
                }
                let mut actual = file.by_ref().take(payload_len);
                let mut expected_chunk = [0; 8192];
                let mut actual_chunk = [0; 8192];
                while actual.limit() != 0 {
                    let len = actual.limit().min(actual_chunk.len() as u64) as usize;
                    let actual_bytes = &mut actual_chunk[..len];
                    actual.read_exact(actual_bytes).map_err(io_error)?;
                    if identical {
                        let expected_bytes = &mut expected_chunk[..len];
                        expected.read_exact(expected_bytes).map_err(io_error)?;
                        identical = actual_bytes == expected_bytes;
                    }
                    checksum.update(actual_bytes);
                }
                remaining = &remaining[1..];
                !identical
            };
            if checksum.finalize() != u32::from_le_bytes(header[12..16].try_into().unwrap()) {
                return Err(invalid("frame checksum mismatch"));
            }
            if legacy_mismatch {
                let start = self.offset + FRAME_HEADER_LEN as u64;
                file.seek(SeekFrom::Start(start)).map_err(io_error)?;
                let actual =
                    decode_legacy_commit_record(file.by_ref().take(payload_len), payload_len)
                        .map_err(|error| storage_error(self.path, "verify WAL prefix", error))?;
                if &actual != first {
                    return Err(invalid("frame differs from retained Raft record"));
                }
            }
            self.offset += frame_len;
        }
        Ok(())
    }

    /// Byte offset consumed so far: the end of the last verified frame
    /// group. Snapshot-aware startup (design section 8.6, R1'(b1))
    /// compares it against the persisted absolute WAL boundary at the
    /// snapshot point.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn finish(self) -> OpenDbResult<u64> {
        if self.exact && self.offset != self.bound {
            return Err(storage_error(
                self.path,
                "verify WAL prefix",
                "prefix does not contain exactly the retained groups",
            ));
        }
        Ok(self.offset)
    }
}

/// Result of a strict-stream scan (design section 8.6 R1'(b2)): the
/// record count in the scanned span and its final `(tx_id, ts)` tail.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StrictStreamSummary {
    pub records: u64,
    pub last: Option<(u64, u64)>,
}

struct StrictTailVisitor {
    previous: Option<(u64, u64)>,
    count: u64,
    last: Option<(u64, u64)>,
}

impl StrictTailVisitor {
    fn observe(&mut self, record: &CommitRecord) -> Result<(), String> {
        let tail = (record.tx_id.0, record.ts.0);
        if let Some(previous) = self.previous
            && (tail.0 <= previous.0 || tail.1 <= previous.1)
        {
            return Err(format!(
                "strict WAL stream is not strictly increasing: {tail:?} after {previous:?}"
            ));
        }
        self.previous = Some(tail);
        self.last = Some(tail);
        self.count += 1;
        Ok(())
    }
}

impl<'de> serde::de::Visitor<'de> for StrictTailVisitor {
    type Value = StrictTailVisitor;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "WAL group records with strictly increasing ids")
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut values: A) -> Result<Self::Value, A::Error> {
        use serde::de::Error;
        let mut tail = self;
        while let Some(record) = values.next_element::<CommitRecord>()? {
            tail.observe(&record)
                .map_err(|message| Error::custom(message))?;
        }
        Ok(tail)
    }
}

/// Strict-stream scan of `path[start, end)` with bounded scratch: one
/// frame at a time, records decoded and discarded after the
/// monotonicity check (design sections 7.3, 8.6 R1'(b2)). No retained
/// groups are consulted — this is the reader for spans whose base
/// entries no longer exist.
pub fn strict_stream_summary_at(
    path: &std::path::Path,
    start: u64,
    end: u64,
) -> OpenDbResult<StrictStreamSummary> {
    use std::io::{Read, Seek, SeekFrom};
    let invalid = |message: &str| storage_error(path, "strict WAL stream", message);
    let io_error = |error: std::io::Error| storage_error(path, "strict WAL stream", error);
    if end < start {
        return Err(invalid("stream end precedes stream start"));
    }
    let mut summary = StrictStreamSummary::default();
    if start == end {
        // Still prove the file reaches the empty span's end.
        match std::fs::File::open(path) {
            Ok(file) => {
                let physical = file.metadata().map_err(io_error)?.len();
                if end > physical {
                    return Err(invalid("stream end exceeds physical WAL length"));
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound && end == 0 => {}
            Err(error) => return Err(io_error(error)),
        }
        return Ok(summary);
    }
    let mut file = std::fs::File::open(path).map_err(io_error)?;
    let physical = file.metadata().map_err(io_error)?.len();
    if end > physical {
        return Err(invalid("stream end exceeds physical WAL length"));
    }
    file.seek(SeekFrom::Start(start)).map_err(io_error)?;
    let mut tail_state = StrictTailVisitor {
        previous: None,
        count: 0,
        last: None,
    };
    let mut offset = start;
    while offset < end {
        let available = end - offset;
        if available < FRAME_HEADER_LEN as u64 {
            return Err(invalid("incomplete frame header"));
        }
        let mut header = [0; FRAME_HEADER_LEN];
        file.read_exact(&mut header).map_err(io_error)?;
        let version = u16::from_le_bytes(header[4..6].try_into().unwrap());
        let reserved = u16::from_le_bytes(header[6..8].try_into().unwrap());
        if &header[..4] != WAL_MAGIC
            || reserved != FRAME_RESERVED
            || !matches!(version, WAL_FRAME_VERSION | WAL_FRAME_VERSION_V2)
        {
            return Err(invalid("invalid frame header"));
        }
        let payload_len = u64::from(u32::from_le_bytes(header[8..12].try_into().unwrap()));
        let frame_len = FRAME_HEADER_LEN as u64 + payload_len;
        if frame_len > available {
            return Err(invalid("frame crosses stream end"));
        }
        let expected_crc = u32::from_le_bytes(header[12..16].try_into().unwrap());
        let mut checksum = crc32fast::Hasher::new();
        checksum.update(&header[4..12]);
        if version == WAL_FRAME_VERSION_V2 {
            if frame_len > MAX_WAL_FRAME_LEN as u64 || payload_len < GROUP_COUNT_LEN as u64 {
                return Err(invalid("invalid v2 frame size"));
            }
            let mut count_bytes = [0; GROUP_COUNT_LEN];
            file.read_exact(&mut count_bytes).map_err(io_error)?;
            let json_len = payload_len - GROUP_COUNT_LEN as u64;
            let count = u32::from_le_bytes(count_bytes) as usize;
            if count == 0 || count as u64 > json_len {
                return Err(invalid("invalid v2 frame count"));
            }
            checksum.update(&count_bytes);
            let mut checked = ChecksummedRead {
                reader: file.by_ref().take(json_len),
                checksum,
            };
            let mut decoder =
                serde_json::Deserializer::from_reader(std::io::BufReader::new(&mut checked));
            let frame_tail = serde::de::Deserializer::deserialize_seq(
                &mut decoder,
                StrictTailVisitor {
                    previous: tail_state.previous,
                    count: 0,
                    last: tail_state.last,
                },
            )
            .map_err(|error| storage_error(path, "strict WAL stream", error.to_string()))?;
            decoder
                .end()
                .map_err(|error| storage_error(path, "strict WAL stream", error.to_string()))?;
            if checked.reader.limit() != 0 {
                return Err(invalid("truncated frame"));
            }
            if frame_tail.count != count as u64 {
                return Err(invalid("v2 frame count differs from decoded records"));
            }
            tail_state.previous = frame_tail.previous;
            tail_state.last = frame_tail.last;
            tail_state.count += frame_tail.count;
            checksum = checked.checksum;
        } else {
            let mut checked = ChecksummedRead {
                reader: file.by_ref().take(payload_len),
                checksum,
            };
            let record = decode_legacy_commit_record(&mut checked, payload_len)?;
            if checked.reader.limit() != 0 {
                return Err(invalid("truncated frame"));
            }
            tail_state
                .observe(&record)
                .map_err(|message| invalid(&message))?;
            checksum = checked.checksum;
        }
        if checksum.finalize() != expected_crc {
            return Err(invalid("frame checksum mismatch"));
        }
        offset += frame_len;
    }
    summary.records = tail_state.count;
    summary.last = tail_state.last;
    Ok(summary)
}

struct ChecksummedRead<R> {
    reader: R,
    checksum: crc32fast::Hasher,
}

impl<R: std::io::Read> std::io::Read for ChecksummedRead<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let count = self.reader.read(buffer)?;
        self.checksum.update(&buffer[..count]);
        Ok(count)
    }
}

const LEGACY_VALUE_TAGS: [&[u8]; 2] = [b"\"Json\"", b"\"Float64\""];

/// Decode a length-validated legacy record from WAL or retained Raft state.
/// `byte_len` is the caller-verified historical payload length. The record
/// streams straight into its typed form: a field type error stops the read
/// at that field, structured `Float64` values fail on their opening
/// delimiter, quoted `Float64` tokens stop at their token limit while
/// scanning, and `Json` growth is bounded by the historical length (each
/// node costs at most its encoded bytes, charged while scanning). Scratch
/// stays bounded by the reader buffer, the number token cap, and that
/// historical length.
pub fn decode_legacy_commit_record(
    reader: impl std::io::Read,
    byte_len: u64,
) -> OpenDbResult<CommitRecord> {
    use serde::Deserialize as _;

    let mut deserializer = crate::commit_stream::LegacyDeserializer::new(
        std::io::BufReader::with_capacity(8192, reader),
        usize::try_from(byte_len).unwrap_or(usize::MAX),
    );
    let record = CommitRecord::deserialize(&mut deserializer)
        .map_err(|error| OpenDbError::Storage(format!("decode legacy commit record: {error}")))?;
    deserializer
        .end()
        .map_err(|error| OpenDbError::Storage(format!("decode legacy commit record: {error}")))?;
    Ok(record)
}

fn has_legacy_value_tag(payload: &[u8]) -> bool {
    LEGACY_VALUE_TAGS
        .iter()
        .any(|tag| payload.windows(tag.len()).any(|window| window == *tag))
}

struct MatchingRecords<'a>(&'a [CommitRecord]);

impl<'de> serde::de::Visitor<'de> for MatchingRecords<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "exactly {} retained WAL records", self.0.len())
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut values: A) -> Result<(), A::Error> {
        use serde::de::Error;
        for expected in self.0 {
            let value = values.next_element::<CommitRecord>()?;
            if value.as_ref() != Some(expected) {
                return Err(Error::custom("frame differs from retained Raft record"));
            }
        }
        // The JSON deserializer checks the closing bracket when the visitor returns.
        Ok(())
    }
}

impl<'de> serde::de::DeserializeSeed<'de> for ExactRecordCount {
    type Value = Vec<CommitRecord>;

    fn deserialize<D: serde::Deserializer<'de>>(self, decoder: D) -> Result<Self::Value, D::Error> {
        decoder.deserialize_seq(self)
    }
}

impl<'de> serde::de::Visitor<'de> for ExactRecordCount {
    type Value = Vec<CommitRecord>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "exactly {} WAL records", self.0)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut array: A,
    ) -> Result<Self::Value, A::Error> {
        use serde::de::{Error, Unexpected};
        let mut records = Vec::new();
        for index in 0..self.0 {
            records.push(
                array
                    .next_element()?
                    .ok_or_else(|| Error::invalid_length(index, &self))?,
            );
        }
        // serde_json checks the closing delimiter when the visitor returns.
        // Inspect one additional token without allocating a decoded record.
        struct Extra;
        impl<'de> serde::de::DeserializeSeed<'de> for Extra {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, _: D) -> Result<(), D::Error> {
                Err(Error::invalid_value(
                    Unexpected::Seq,
                    &"the end of the WAL record array",
                ))
            }
        }
        array.next_element_seed(Extra)?;
        Ok(records)
    }
}

struct DecodedWal {
    records: Vec<CommitRecord>,
    durable_prefix_len: u64,
}

/// v1 single-record encoder (design §3.4 S3): production appends write v2
/// group frames (`encode_group_frame`), and legacy suffix replay keeps this
/// encoding, whose only payload bound is the `u32` frame header length.
fn encode_frame(record: &CommitRecord) -> OpenDbResult<Vec<u8>> {
    let payload = serde_json::to_vec(record)
        .map_err(|error| OpenDbError::Storage(format!("encode wal record as json: {error}")))?;
    let payload_len = u32::try_from(payload.len()).map_err(|_| {
        OpenDbError::Storage(format!(
            "encode wal record frame: payload too large: {} bytes",
            payload.len()
        ))
    })?;
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());

    frame.extend_from_slice(WAL_MAGIC);
    frame.extend_from_slice(&WAL_FRAME_VERSION.to_le_bytes());
    frame.extend_from_slice(&FRAME_RESERVED.to_le_bytes());
    frame.extend_from_slice(&payload_len.to_le_bytes());
    frame.extend_from_slice(&0_u32.to_le_bytes());
    frame.extend_from_slice(&payload);
    let checksum = frame_checksum(&frame[4..8], &frame[8..12], &payload);
    frame[12..16].copy_from_slice(&checksum.to_le_bytes());

    Ok(frame)
}

/// Encode one v1 frame per record for legacy suffix replay (design §3.4 S3):
/// the encoding a legacy command was committed with, synced as a whole.
fn encode_legacy_frames(records: &[CommitRecord]) -> OpenDbResult<Vec<u8>> {
    let mut buffer = Vec::new();
    for record in records {
        buffer.extend_from_slice(&encode_frame(record)?);
    }
    Ok(buffer)
}

/// Bounded JSON buffer for one v2 group frame (design §3.4 S3): the encoder
/// stops as soon as the payload would cross the frame cap, so a rejected group
/// never materializes its full encoding and growth stays inside the cap.
struct FrameBuffer {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl FrameBuffer {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
            exceeded: false,
        }
    }

    fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

impl std::io::Write for FrameBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let needed = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .ok_or_else(|| std::io::Error::other("frame length overflow"))?;
        if needed > self.limit {
            self.exceeded = true;
            return Err(std::io::Error::other("frame length limit exceeded"));
        }
        if needed > self.bytes.capacity() {
            let target = self
                .bytes
                .capacity()
                .saturating_mul(2)
                .max(needed)
                .min(self.limit);
            self.bytes
                .try_reserve_exact(target - self.bytes.len())
                .map_err(|_| std::io::Error::other("frame allocation failed"))?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Encode one v2 group frame for `records` (design §3.4 S3): payload is
/// the record count (`u32` LE) followed by the JSON record array, capped
/// at [`MAX_WAL_FRAME_LEN`] for the full frame. The cap is enforced by the
/// bounded buffer while encoding, so an oversized group is rejected without
/// allocating its encoding first.
fn encode_group_frame(records: &[CommitRecord]) -> OpenDbResult<Vec<u8>> {
    let count = u32::try_from(records.len()).map_err(|_| {
        OpenDbError::Storage(format!(
            "encode wal group frame: record count too large: {}",
            records.len()
        ))
    })?;
    let mut buffer = FrameBuffer::new(MAX_WAL_GROUP_JSON_LEN);
    if let Err(error) = serde_json::to_writer(&mut buffer, records) {
        if buffer.exceeded {
            return Err(OpenDbError::Sql(format!(
                "54000: encoded value exceeds {MAX_WAL_GROUP_JSON_LEN} bytes"
            )));
        }
        return Err(OpenDbError::Storage(format!(
            "encode wal group records as json: {error}"
        )));
    }
    let array = buffer.into_bytes();

    let payload_len = GROUP_COUNT_LEN
        .checked_add(array.len())
        .and_then(|len| u32::try_from(len).ok())
        .ok_or_else(|| {
            OpenDbError::Storage(format!(
                "encode wal group frame: payload too large: {} bytes",
                array.len()
            ))
        })?;
    let frame_len = FRAME_HEADER_LEN + payload_len as usize;
    let mut payload = Vec::with_capacity(payload_len as usize);
    payload.extend_from_slice(&count.to_le_bytes());
    payload.extend_from_slice(&array);
    let mut frame = Vec::with_capacity(frame_len);
    frame.extend_from_slice(WAL_MAGIC);
    frame.extend_from_slice(&WAL_FRAME_VERSION_V2.to_le_bytes());
    frame.extend_from_slice(&FRAME_RESERVED.to_le_bytes());
    frame.extend_from_slice(&payload_len.to_le_bytes());
    frame.extend_from_slice(&0_u32.to_le_bytes());
    frame.extend_from_slice(&payload);
    let checksum = frame_checksum(&frame[4..8], &frame[8..12], &payload);
    frame[12..16].copy_from_slice(&checksum.to_le_bytes());
    Ok(frame)
}

/// Decode a v2 group payload: count first, checked against the payload
/// length before any allocation is trusted, then the JSON record array.
fn decode_group_frame(
    path: &std::path::Path,
    payload: &[u8],
    frame_index: usize,
) -> OpenDbResult<Vec<CommitRecord>> {
    if payload.len() < GROUP_COUNT_LEN {
        return Err(OpenDbError::Storage(format!(
            "read wal {} group frame {frame_index}: payload shorter than record count",
            path.display()
        )));
    }
    let count = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
    // Every record needs at least one payload byte; a count beyond the
    // payload length is corruption, rejected before decoding the array.
    if count > payload.len() {
        return Err(OpenDbError::Storage(format!(
            "read wal {} group frame {frame_index}: record count {count} exceeds payload length {}",
            path.display(),
            payload.len()
        )));
    }
    let records: Vec<CommitRecord> =
        serde_json::from_slice(&payload[GROUP_COUNT_LEN..]).map_err(|error| {
            OpenDbError::Storage(format!(
                "read wal {} group frame {frame_index}: decode records: {error}",
                path.display()
            ))
        })?;
    if records.len() != count {
        return Err(OpenDbError::Storage(format!(
            "read wal {} group frame {frame_index}: record count {count} but decoded {} records",
            path.display(),
            records.len()
        )));
    }
    Ok(records)
}

fn decode_records(path: &std::path::Path, bytes: &[u8]) -> OpenDbResult<DecodedWal> {
    decode_frames(path, bytes, false)
}

fn decode_frames(path: &std::path::Path, bytes: &[u8], strict: bool) -> OpenDbResult<DecodedWal> {
    let mut records = Vec::new();
    let mut offset = 0;
    let mut record_index = 0;

    while offset < bytes.len() {
        let remaining = bytes.len() - offset;
        if remaining < FRAME_HEADER_LEN {
            if strict {
                return Err(OpenDbError::Storage(format!(
                    "read wal {} record {record_index}: incomplete frame header within verified wal prefix",
                    path.display()
                )));
            }
            return Ok(DecodedWal {
                records,
                durable_prefix_len: offset as u64,
            });
        }

        let header = &bytes[offset..offset + FRAME_HEADER_LEN];
        if &header[0..4] != WAL_MAGIC {
            return Err(OpenDbError::Storage(format!(
                "read wal {} record {record_index}: invalid frame magic",
                path.display()
            )));
        }

        let frame_version = u16::from_le_bytes([header[4], header[5]]);
        if frame_version != WAL_FRAME_VERSION && frame_version != WAL_FRAME_VERSION_V2 {
            return Err(OpenDbError::Storage(format!(
                "read wal {} record {record_index}: unsupported wal frame version {frame_version}, expected {WAL_FRAME_VERSION}",
                path.display()
            )));
        }

        let reserved = u16::from_le_bytes([header[6], header[7]]);
        if reserved != FRAME_RESERVED {
            return Err(OpenDbError::Storage(format!(
                "read wal {} record {record_index}: invalid reserved header value {reserved}, expected {FRAME_RESERVED}",
                path.display()
            )));
        }

        let payload_len =
            u32::from_le_bytes([header[8], header[9], header[10], header[11]]) as usize;
        // Design §3.4 R1: reject an oversized v2 frame from its header
        // before trusting or decoding its payload.
        if frame_version == WAL_FRAME_VERSION_V2
            && FRAME_HEADER_LEN
                .checked_add(payload_len)
                .is_none_or(|len| len > MAX_WAL_FRAME_LEN)
        {
            return Err(OpenDbError::Storage(format!(
                "read wal {} record {record_index}: v2 frame length {} exceeds cap {MAX_WAL_FRAME_LEN}",
                path.display(),
                FRAME_HEADER_LEN.saturating_add(payload_len)
            )));
        }
        let frame_len = FRAME_HEADER_LEN + payload_len;
        let expected_checksum =
            u32::from_le_bytes([header[12], header[13], header[14], header[15]]);
        let available_payload = if remaining > FRAME_HEADER_LEN {
            &bytes[offset + FRAME_HEADER_LEN..]
        } else {
            &[]
        };
        if remaining < frame_len {
            if strict {
                return Err(OpenDbError::Storage(format!(
                    "read wal {} record {record_index}: incomplete frame within verified wal prefix",
                    path.display()
                )));
            }
            if frame_version == WAL_FRAME_VERSION
                && serde_json::from_slice::<CommitRecord>(available_payload).is_ok()
            {
                let actual_checksum =
                    frame_checksum(&header[4..8], &header[8..12], available_payload);
                return Err(OpenDbError::Storage(format!(
                    "read wal {} record {record_index}: checksum mismatch: expected {expected_checksum}, got {actual_checksum}",
                    path.display()
                )));
            }
            return Ok(DecodedWal {
                records,
                durable_prefix_len: offset as u64,
            });
        }

        let payload_start = offset + FRAME_HEADER_LEN;
        let payload_end = payload_start + payload_len;
        let payload = &bytes[payload_start..payload_end];
        let actual_checksum = frame_checksum(&header[4..8], &header[8..12], payload);
        if actual_checksum != expected_checksum {
            return Err(OpenDbError::Storage(format!(
                "read wal {} record {record_index}: checksum mismatch: expected {expected_checksum}, got {actual_checksum}",
                path.display()
            )));
        }

        if frame_version == WAL_FRAME_VERSION_V2 {
            let group = decode_group_frame(path, payload, record_index)?;
            record_index += group.len();
            records.extend(group);
        } else {
            records.push(decode_frame(path, payload, record_index)?);
            record_index += 1;
        }
        offset += frame_len;
    }

    Ok(DecodedWal {
        records,
        durable_prefix_len: offset as u64,
    })
}

async fn durable_prefix_len(path: &std::path::Path) -> OpenDbResult<u64> {
    let bytes = match fs::read(path).await {
        Ok(contents) => contents,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(storage_error(path, "read wal before append", error)),
    };

    Ok(decode_records(path, &bytes)?.durable_prefix_len)
}

fn frame_checksum(version_reserved: &[u8], payload_len: &[u8], payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(version_reserved);
    hasher.update(payload_len);
    hasher.update(payload);
    hasher.finalize()
}

fn decode_frame(
    path: &std::path::Path,
    payload: &[u8],
    record_index: usize,
) -> OpenDbResult<CommitRecord> {
    #[derive(serde::Deserialize)]
    struct Version {
        version: Option<u64>,
    }
    let version: Version = serde_json::from_slice(payload).map_err(|error| {
        OpenDbError::Storage(format!(
            "read wal {} record {record_index}: decode json: {error}",
            path.display()
        ))
    })?;
    let record_version = version.version.ok_or_else(|| {
        OpenDbError::Storage(format!(
            "read wal {} record {record_index}: missing commit record version",
            path.display()
        ))
    })?;

    if record_version != u64::from(CommitRecord::VERSION) {
        return Err(OpenDbError::Storage(format!(
            "read wal {} record {record_index}: unsupported commit record version {}, expected {}",
            path.display(),
            record_version,
            CommitRecord::VERSION
        )));
    }

    let decode_error = |error: &dyn std::fmt::Display| {
        OpenDbError::Storage(format!(
            "read wal {} record {record_index}: decode commit record version {}: {error}",
            path.display(),
            CommitRecord::VERSION
        ))
    };
    // Decode new records directly. Legacy JSONB and Float64 values can
    // contain decimal tokens that the workspace JSON parser rounds.
    if has_legacy_value_tag(payload) {
        decode_legacy_commit_record(std::io::Cursor::new(payload), payload.len() as u64)
            .map_err(|error| decode_error(&error))
    } else {
        serde_json::from_slice(payload).map_err(|error| decode_error(&error))
    }
}

fn containing_dir(path: &std::path::Path) -> PathBuf {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

async fn sync_directory(wal_path: &std::path::Path, dir: PathBuf) -> OpenDbResult<()> {
    let wal_path = wal_path.to_path_buf();
    let task_wal_path = wal_path.clone();
    tokio::task::spawn_blocking(move || {
        std::fs::File::open(&dir)
            .and_then(|file| file.sync_all())
            .map_err(|error| {
                storage_error(
                    &task_wal_path,
                    &format!("sync containing directory {}", dir.display()),
                    error,
                )
            })
    })
    .await
    .map_err(|error| {
        OpenDbError::Storage(format!(
            "sync wal {} containing directory task: {error}",
            wal_path.display()
        ))
    })?
}

fn storage_error(
    path: &std::path::Path,
    operation: &str,
    error: impl std::fmt::Display,
) -> OpenDbError {
    OpenDbError::Storage(format!("{} for {}: {error}", operation, path.display()))
}

/// Bounded queue depth for periodic WAL perf diagnostics. Dumps are a lossy
/// observability aid, not commit data: when the consumer falls behind (or is
/// parked forever in a blocked sink), extra submissions are dropped instead
/// of ever waiting.
const PERF_DIAGNOSTIC_QUEUE_CAPACITY: usize = 8;

/// Non-blocking submitter for periodic WAL perf diagnostics.
///
/// A clone shares one bounded channel drained by a single consumer thread
/// that performs every dump write. `submit` is a `try_send`: it drops the
/// payload when the queue is full or the consumer is gone, and it never
/// locks, writes, or otherwise waits on the sink. Computing the
/// acknowledgement is not delivering it, so the diagnostic work itself —
/// registry snapshot, formatting, stderr I/O — happens only on the consumer
/// thread, after the writer has replied.
#[derive(Clone, Debug)]
pub(crate) struct PerfDiagnosticSubmitter {
    sender: std::sync::mpsc::SyncSender<u64>,
    enabled: bool,
}

impl PerfDiagnosticSubmitter {
    fn submit(&self, coalesced_requests: u64) {
        if !self.enabled {
            return;
        }
        let _ = self.sender.try_send(coalesced_requests);
    }
}

impl Default for PerfDiagnosticSubmitter {
    fn default() -> Self {
        global_perf_diagnostic_submitter()
    }
}

/// Spawn the diagnostic consumer thread over `sink` and return its submitter.
/// Each queued payload produces one dump plus the coalesced-requests line,
/// emitted behind the panic guard in `emit_perf_diagnostics`. If the thread
/// cannot be spawned the receiver is dropped with the closure, so every
/// submission then takes the disconnected branch and is discarded.
pub(crate) fn spawn_diagnostic_submitter(
    mut sink: Box<dyn std::io::Write + Send>,
    enabled: bool,
) -> PerfDiagnosticSubmitter {
    let (sender, receiver) = std::sync::mpsc::sync_channel::<u64>(PERF_DIAGNOSTIC_QUEUE_CAPACITY);
    let _ = std::thread::Builder::new()
        .name("opendb-wal-perf-diagnostics".to_owned())
        .spawn(move || {
            while let Ok(coalesced_requests) = receiver.recv() {
                emit_perf_diagnostics(&mut *sink, coalesced_requests, dump_perf_counters_to);
            }
        });
    PerfDiagnosticSubmitter { sender, enabled }
}

/// The process-wide submitter: one stderr consumer thread, enabled only when
/// `OPENDB_PERF_TIMING` is set. Created lazily on first use.
fn global_perf_diagnostic_submitter() -> PerfDiagnosticSubmitter {
    static GLOBAL: OnceLock<PerfDiagnosticSubmitter> = OnceLock::new();
    GLOBAL
        .get_or_init(|| spawn_diagnostic_submitter(Box::new(std::io::stderr()), perf_enabled()))
        .clone()
}

/// Write one perf dump plus the coalesced-requests line to `sink`, discarding
/// every failure and panic the sink or the dump raises. Runs only on the
/// diagnostic consumer thread; the commit path never calls this.
fn emit_perf_diagnostics(
    sink: &mut dyn std::io::Write,
    coalesced_requests: u64,
    dump_counters: fn(&mut dyn std::io::Write),
) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        dump_counters(sink);
        let _ = writeln!(
            sink,
            "OPENDB_PERF count=wal.coalesced_requests total={coalesced_requests}"
        );
    }));
}

/// Terminate the process for an unfenceable WAL failure, without any
/// diagnostic I/O first.
///
/// Round 3 wrote the diagnostic through `io::Write` behind a panic guard, so a
/// rejected or panicking stderr could no longer unwind the writer. That still
/// left termination hostage to a write that never returns: acquiring the
/// stderr lock, writing, and flushing are synchronous, a blocked logging pipe
/// (full, or with no reader draining it) parks the thread inside the write,
/// and `catch_unwind` cannot interrupt blocking I/O. The process would never
/// abort, never answer its callers, and leave the replayable tail in place.
/// The fatal path therefore attempts no diagnostic at all: the signature has
/// no sink, path, or errors to write, so nothing here can lock, write, flush,
/// fail, or block before `terminate` runs.
fn escalate_unfenceable_wal(terminate: fn() -> !) -> ! {
    terminate()
}

#[cfg(not(test))]
fn terminate_unfenceable_wal() -> ! {
    std::process::abort()
}

/// A test process cannot survive `abort()`, so the escalation ends in a sentinel
/// panic. The child-process test opts into the production abort through
/// `ESCALATE_TO_ABORT`.
#[cfg(test)]
fn terminate_unfenceable_wal() -> ! {
    if ESCALATE_TO_ABORT.load(Ordering::Relaxed) {
        std::process::abort();
    }
    panic!("unfenceable WAL: a live process aborts here")
}

#[cfg(test)]
static ESCALATE_TO_ABORT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::archive_manifest::{
        ArchiveBackendKind, ArchiveObjectPointer, CompressionKind, RecoveryArtifactKind,
        RecoveryArtifactPointer,
    };
    use crate::commit_stream::{
        AlterTableOp, ColumnDefinition, ColumnType, ColumnValue, CommitRecord, DefaultExpr,
        Mutation, RangeSplit, Value,
    };
    use crate::range_catalog::RangeDescriptor;
    use opendb_common::{LogicalTimestamp, RangeId, TransactionId};

    struct PeakAllocator;

    thread_local! {
        static ALLOC_TRACKING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        static ALLOC_LIVE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        static ALLOC_PEAK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[global_allocator]
    static GLOBAL_ALLOCATOR: PeakAllocator = PeakAllocator;

    // The default `GlobalAlloc::realloc` also allocates through this wrapper.
    unsafe impl std::alloc::GlobalAlloc for PeakAllocator {
        unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
            let _ = ALLOC_TRACKING.try_with(|tracking| {
                if tracking.get() {
                    let _ = ALLOC_LIVE.try_with(|live| {
                        let live = live.get() + layout.size();
                        ALLOC_PEAK.with(|peak| peak.set(peak.get().max(live)));
                        live
                    });
                }
            });
            // SAFETY: Forward the allocator caller's layout unchanged.
            unsafe { std::alloc::System.alloc(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
            let _ = ALLOC_TRACKING.try_with(|tracking| {
                if tracking.get() {
                    let _ = ALLOC_LIVE
                        .try_with(|live| live.set(live.get().saturating_sub(layout.size())));
                }
            });
            // SAFETY: The pointer was allocated by System with this layout.
            unsafe { std::alloc::System.dealloc(ptr, layout) }
        }
    }

    fn peak_allocation_during<R>(work: impl FnOnce() -> R) -> (R, usize) {
        ALLOC_TRACKING.with(|tracking| tracking.set(true));
        ALLOC_LIVE.with(|live| live.set(0));
        ALLOC_PEAK.with(|peak| peak.set(0));
        let result = work();
        let peak = ALLOC_PEAK.with(|peak| peak.get());
        ALLOC_TRACKING.with(|tracking| tracking.set(false));
        ALLOC_LIVE.with(|live| live.set(0));
        (result, peak)
    }

    #[tokio::test]
    async fn wal_appends_and_reads_records_in_order() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("nested").join("commit.log"));

        assert_eq!(wal.read_all().await.expect("read missing wal"), Vec::new());

        let first = CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(10),
            vec![Mutation::CreateTable {
                table: "users".to_string(),
                columns: users_columns(),
            }],
        );
        let second = CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(11),
            vec![Mutation::InsertRow {
                table: "users".to_string(),
                key: "1".to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_string(),
                        value: Value::Int64(1),
                    },
                    ColumnValue {
                        column: "name".to_string(),
                        value: Value::Text("Ada".to_string()),
                    },
                ],
            }],
        );

        wal.append(&first).await.expect("append first record");
        wal.append(&second).await.expect("append second record");

        assert_eq!(
            wal.read_all().await.expect("read appended records"),
            vec![first, second]
        );
    }

    #[tokio::test]
    async fn wal_appends_and_reads_range_descriptor_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        let record = CommitRecord::new(
            TransactionId(3),
            LogicalTimestamp(12),
            vec![Mutation::PutRangeDescriptor {
                descriptor: RangeDescriptor {
                    range_id: RangeId::ROOT,
                    parent_range_id: None,
                    key_start: None,
                    key_end: None,
                    replica_node_ids: vec![0, 1, 2],
                },
            }],
        );

        wal.append(&record)
            .await
            .expect("append range descriptor record");

        assert_eq!(
            wal.read_all().await.expect("read range descriptor record"),
            vec![record]
        );
    }

    #[tokio::test]
    async fn wal_appends_and_reads_typed_column_definition_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        let record = CommitRecord::new(
            TransactionId(7),
            LogicalTimestamp(16),
            vec![Mutation::CreateTable {
                table: "typed_events".to_owned(),
                columns: vec![
                    ColumnDefinition::primary_key("id", ColumnType::Int64),
                    ColumnDefinition::new("completed", ColumnType::Bool)
                        .with_default(DefaultExpr::Const(Value::Bool(false))),
                    ColumnDefinition::new("ratio", ColumnType::Float64),
                    ColumnDefinition::new("created_at", ColumnType::Timestamp)
                        .not_null()
                        .with_default(DefaultExpr::Now),
                ],
            }],
        );

        wal.append(&record).await.expect("append typed record");

        assert_eq!(
            wal.read_all().await.expect("read typed record"),
            vec![record]
        );
    }

    #[tokio::test]
    async fn wal_appends_and_reads_typed_values_insert_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        let record = CommitRecord::new(
            TransactionId(8),
            LogicalTimestamp(17),
            vec![Mutation::InsertRow {
                table: "typed_events".to_owned(),
                key: "1".to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(1),
                    },
                    ColumnValue {
                        column: "completed".to_owned(),
                        value: Value::Bool(true),
                    },
                    ColumnValue {
                        column: "ratio".to_owned(),
                        value: Value::Float64(0.5),
                    },
                    ColumnValue {
                        column: "created_at".to_owned(),
                        value: Value::Timestamp(1_700_000_000_000_000),
                    },
                    ColumnValue {
                        column: "note".to_owned(),
                        value: Value::Null,
                    },
                ],
            }],
        );

        wal.append(&record).await.expect("append typed insert");

        assert_eq!(
            wal.read_all().await.expect("read typed insert"),
            vec![record]
        );
    }

    #[tokio::test]
    async fn wal_appends_and_reads_delete_row_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        let record = CommitRecord::new(
            TransactionId(11),
            LogicalTimestamp(20),
            vec![Mutation::DeleteRow {
                table: "accounts".to_owned(),
                key: "1".to_owned(),
            }],
        );
        wal.append(&record).await.expect("append delete");
        assert_eq!(wal.read_all().await.expect("read delete"), vec![record]);
    }

    #[tokio::test]
    async fn wal_appends_and_reads_alter_table_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        let record = CommitRecord::new(
            TransactionId(10),
            LogicalTimestamp(19),
            vec![Mutation::AlterTable {
                table: "accounts".to_owned(),
                op: AlterTableOp::AddColumn(
                    ColumnDefinition::new("status", ColumnType::Text)
                        .with_default(DefaultExpr::Const(Value::Text("active".to_owned()))),
                ),
            }],
        );

        wal.append(&record).await.expect("append alter");

        assert_eq!(wal.read_all().await.expect("read alter"), vec![record]);
    }

    #[tokio::test]
    async fn wal_appends_and_reads_jsonb_insert_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        let record = CommitRecord::new(
            TransactionId(9),
            LogicalTimestamp(18),
            vec![Mutation::InsertRow {
                table: "documents".to_owned(),
                key: "1".to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(1),
                    },
                    ColumnValue {
                        column: "data".to_owned(),
                        value: Value::Json(serde_json::json!({"k":"v","arr":[1,2,3]})),
                    },
                ],
            }],
        );

        wal.append(&record).await.expect("append jsonb insert");

        assert_eq!(
            wal.read_all().await.expect("read jsonb insert"),
            vec![record]
        );
    }

    #[tokio::test]
    async fn wal_rejects_unknown_field_in_typed_column_definition() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("commit.wal");
        let payload = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"CreateTable":{"table":"t","columns":[{"name":"id","data_type":"Int64","primary_key":true,"nullable":false,"default":"Now","unexpected":true}]}}]}"#;
        fs::write(&wal_path, encode_raw_payload_frame(payload))
            .await
            .expect("write fixture");

        let error = Wal::new(&wal_path)
            .read_all()
            .await
            .expect_err("reject unknown column definition field");

        assert!(
            error.to_string().contains("unknown field"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn wal_appends_and_reads_range_split_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        let record = CommitRecord::new(
            TransactionId(6),
            LogicalTimestamp(15),
            vec![Mutation::SplitRange {
                split: RangeSplit {
                    source_range_id: RangeId::ROOT,
                    split_key: "orders/".to_owned(),
                    left: RangeDescriptor {
                        range_id: RangeId(2),
                        parent_range_id: Some(RangeId::ROOT),
                        key_start: None,
                        key_end: Some("orders/".to_owned()),
                        replica_node_ids: vec![0, 1, 2],
                    },
                    right: RangeDescriptor {
                        range_id: RangeId(3),
                        parent_range_id: Some(RangeId::ROOT),
                        key_start: Some("orders/".to_owned()),
                        key_end: None,
                        replica_node_ids: vec![0, 1, 2],
                    },
                },
            }],
        );

        wal.append(&record).await.expect("append split record");

        assert_eq!(
            wal.read_all().await.expect("read split record"),
            vec![record]
        );
    }

    #[tokio::test]
    async fn wal_rejects_unknown_field_in_range_split_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("commit.wal");
        let payload = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"SplitRange":{"split":{"source_range_id":1,"split_key":"orders/","left":{"range_id":2,"parent_range_id":1,"key_start":null,"key_end":"orders/","replica_node_ids":[0]},"right":{"range_id":3,"parent_range_id":1,"key_start":"orders/","key_end":null,"replica_node_ids":[0]},"unexpected":true}}}]}"#;
        fs::write(&wal_path, encode_raw_payload_frame(payload))
            .await
            .expect("write fixture");

        let error = Wal::new(&wal_path)
            .read_all()
            .await
            .expect_err("reject unknown split field");

        assert!(
            error.to_string().contains("unknown field"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn wal_appends_and_reads_archive_object_pointer_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range").join("commit.wal"));
        let record = CommitRecord::new(
            TransactionId(4),
            LogicalTimestamp(13),
            vec![Mutation::PutArchiveObjectPointer {
                pointer: ArchiveObjectPointer {
                    backend: ArchiveBackendKind::AzureBlobCompatible,
                    bucket: "opendb-archives".to_owned(),
                    key: "root-range/00000003.wal".to_owned(),
                    content_sha256:
                        "1111111111111111111111111111111111111111111111111111111111111111"
                            .to_owned(),
                },
            }],
        );

        wal.append(&record)
            .await
            .expect("append archive object pointer record");

        assert_eq!(
            wal.read_all()
                .await
                .expect("read archive object pointer record"),
            vec![record]
        );
    }

    #[test]
    fn wal_frame_has_stable_shape_for_known_record() {
        let record = insert_record(1, 10, "1", "Ada");
        let frame = encode_frame(&record).expect("encode frame");

        assert_eq!(&frame[0..4], WAL_MAGIC);
        assert_eq!(u16::from_le_bytes([frame[4], frame[5]]), WAL_FRAME_VERSION);

        let payload_len = u32::from_le_bytes([frame[8], frame[9], frame[10], frame[11]]) as usize;
        assert_eq!(payload_len, frame.len() - FRAME_HEADER_LEN);

        let checksum = u32::from_le_bytes([frame[12], frame[13], frame[14], frame[15]]);
        let payload = &frame[FRAME_HEADER_LEN..];
        assert_eq!(
            checksum,
            frame_checksum(&frame[4..8], &frame[8..12], payload)
        );
        assert_eq!(
            std::str::from_utf8(payload).expect("utf8 payload"),
            r#"{"version":2,"tx_id":1,"range_id":1,"ts":10,"actor":"system","mutations":[{"InsertRow":{"table":"users","key":"1","values":[{"column":"id","value":{"Int64":1}},{"column":"name","value":{"Text":"Ada"}}]}}]}"#
        );
        assert_eq!(
            decode_frame(std::path::Path::new("golden.wal"), payload, 0).expect("decode payload"),
            record
        );
    }

    #[test]
    fn wal_frame_has_stable_shape_for_archive_pointer_record() {
        let record = CommitRecord::new(
            TransactionId(4),
            LogicalTimestamp(13),
            vec![Mutation::PutArchiveObjectPointer {
                pointer: ArchiveObjectPointer {
                    backend: ArchiveBackendKind::S3Compatible,
                    bucket: "opendb-archives".to_owned(),
                    key: "root-range/00000003.wal".to_owned(),
                    content_sha256:
                        "1111111111111111111111111111111111111111111111111111111111111111"
                            .to_owned(),
                },
            }],
        );
        let frame = encode_frame(&record).expect("encode frame");
        let payload = &frame[FRAME_HEADER_LEN..];

        assert_eq!(
            std::str::from_utf8(payload).expect("utf8 payload"),
            r#"{"version":2,"tx_id":4,"range_id":1,"ts":13,"actor":"system","mutations":[{"PutArchiveObjectPointer":{"pointer":{"backend":"s3_compatible","bucket":"opendb-archives","key":"root-range/00000003.wal","content_sha256":"1111111111111111111111111111111111111111111111111111111111111111"}}}]}"#
        );
        assert_eq!(
            decode_frame(std::path::Path::new("archive-pointer.wal"), payload, 0)
                .expect("decode payload"),
            record
        );
    }

    #[test]
    fn wal_frame_has_stable_shape_for_recovery_artifact_record() {
        let record = CommitRecord::new(
            TransactionId(5),
            LogicalTimestamp(14),
            vec![Mutation::PutRecoveryArtifactPointer {
                artifact: RecoveryArtifactPointer {
                    artifact_kind: RecoveryArtifactKind::WalSegment,
                    range_id: RangeId::ROOT,
                    object: ArchiveObjectPointer {
                        backend: ArchiveBackendKind::S3Compatible,
                        bucket: "opendb-archives".to_owned(),
                        key: "root-range/00000005.wal".to_owned(),
                        content_sha256:
                            "2222222222222222222222222222222222222222222222222222222222222222"
                                .to_owned(),
                    },
                    format_version: 1,
                    tx_id_start: TransactionId(0),
                    tx_id_end: TransactionId(10),
                    ts_start: LogicalTimestamp(0),
                    ts_end: LogicalTimestamp(10),
                    record_count: 11,
                    byte_len: 4096,
                    compression: CompressionKind::None,
                },
            }],
        );
        let frame = encode_frame(&record).expect("encode frame");
        let payload = &frame[FRAME_HEADER_LEN..];

        assert_eq!(
            std::str::from_utf8(payload).expect("utf8 payload"),
            r#"{"version":2,"tx_id":5,"range_id":1,"ts":14,"actor":"system","mutations":[{"PutRecoveryArtifactPointer":{"artifact":{"artifact_kind":"wal_segment","range_id":1,"object":{"backend":"s3_compatible","bucket":"opendb-archives","key":"root-range/00000005.wal","content_sha256":"2222222222222222222222222222222222222222222222222222222222222222"},"format_version":1,"tx_id_start":0,"tx_id_end":10,"ts_start":0,"ts_end":10,"record_count":11,"byte_len":4096,"compression":"none"}}}]}"#
        );
        assert_eq!(
            decode_frame(std::path::Path::new("recovery-artifact.wal"), payload, 0)
                .expect("decode payload"),
            record
        );
    }

    #[tokio::test]
    async fn wal_recovery_fence_prevents_replaying_an_unremoved_complete_tail() {
        let temp = tempfile::tempdir().expect("temp");
        let path = temp.path().join("commit.wal");
        let first = insert_record(1, 10, "1", "Ada");
        let tail = insert_record(2, 11, "2", "Grace");
        let durable_len = {
            let wal = Wal::new(&path);
            let durable_len = wal.append_with_len(&first).await.expect("durable prefix");
            // Fail the append fsync, then the tail truncation, so the failure
            // path has to persist the fence itself.
            wal.fail_next_sync();
            wal.fail_next_tail_truncation();
            let error = wal
                .append_with_len(&tail)
                .await
                .expect_err("failed append fences the WAL");
            assert!(error.to_string().contains("injected WAL fsync failure"));
            assert_eq!(wal.unfenceable_failures(), 0, "the fence was persisted");
            assert!(
                wal.recovery_fence_path().exists(),
                "the failure path must persist its recovery intent"
            );
            assert_eq!(
                wal.read_all_with_len().await.expect("live durable prefix"),
                (vec![first.clone()], durable_len)
            );
            durable_len
        };
        assert!(
            std::fs::metadata(&path).expect("failed tail").len() > durable_len,
            "the failed tail is still on disk"
        );
        assert!(
            decode_records(&path, &std::fs::read(&path).expect("read WAL"))
                .expect("complete failed tail")
                .records
                .contains(&tail),
            "the failed tail decodes as complete frames"
        );
        let reopened = Wal::new(&path);
        let error = reopened
            .read_all()
            .await
            .expect_err("reopening requires recovery");
        assert!(error.to_string().contains("before reopening"));
        assert!(reopened.byte_len().await.is_err());
        assert!(reopened.append(&tail).await.is_err());
    }

    #[tokio::test]
    async fn wal_refuses_to_append_once_a_recovery_fence_exists() {
        let temp = tempfile::tempdir().expect("temp");
        let path = temp.path().join("commit.wal");
        let wal = Wal::new(&path);
        let first = insert_record(1, 10, "1", "Ada");
        let durable_len = wal.append_with_len(&first).await.expect("durable prefix");
        // The durable length is warm, so only the fence read can stop the append.
        wal.write_recovery_fence(durable_len)
            .await
            .expect("persist fence");
        let error = wal
            .append(&insert_record(2, 11, "2", "Grace"))
            .await
            .expect_err("a fenced WAL must not grow");
        assert!(error.to_string().contains("before reopening"));
        assert_eq!(
            std::fs::metadata(&path).expect("WAL length").len(),
            durable_len,
            "a fenced WAL keeps its last acknowledged prefix"
        );
        assert_eq!(wal.sync_count(), 1);
    }

    #[tokio::test]
    async fn wal_reports_the_recovery_fence_before_an_oversize_request() {
        // Merge review P2: an append on an already fenced WAL reports the
        // fence even when the request would not fit a v2 frame, so the caller
        // sees the recovery requirement instead of the frame cap.
        let temp = tempfile::tempdir().expect("temp");
        let path = temp.path().join("commit.wal");
        let wal = Wal::new(&path);
        let durable_len = wal
            .append_with_len(&insert_record(1, 10, "1", "Ada"))
            .await
            .expect("durable prefix");
        wal.write_recovery_fence(durable_len)
            .await
            .expect("persist fence");
        let oversized = [
            text_insert_record(2, 11, "2", 9 * 1024 * 1024),
            text_insert_record(3, 12, "3", 9 * 1024 * 1024),
        ];
        let error = wal
            .append_many_with_len(&oversized)
            .await
            .expect_err("a fenced WAL must not grow");
        assert!(
            error.to_string().contains("before reopening"),
            "unexpected error: {error}"
        );
        assert_eq!(
            std::fs::metadata(&path).expect("WAL length").len(),
            durable_len,
            "a fenced WAL keeps its last acknowledged prefix"
        );
    }

    #[tokio::test]
    async fn wal_stops_the_process_when_a_failed_append_cannot_be_fenced() {
        let temp = tempfile::tempdir().expect("temp");
        let path = temp.path().join("commit.wal");
        let wal = Wal::new(&path);
        let first = insert_record(1, 10, "1", "Ada");
        wal.append_with_len(&first).await.expect("durable prefix");
        wal.fail_next_sync();
        wal.fail_next_tail_truncation();
        wal.fail_next_recovery_fence();
        // Tests replace `abort()` with a sentinel panic, so the append runs in its
        // own task: the escalation must end it instead of returning an error.
        let escalated = tokio::spawn({
            let wal = wal.clone();
            async move {
                wal.append_with_len(&insert_record(2, 11, "2", "Grace"))
                    .await
            }
        })
        .await;
        assert!(
            escalated
                .expect_err("an unfenceable failure must not return to the caller")
                .is_panic(),
            "the escalation must stop the append, not hand back a persistence error"
        );
        assert_eq!(
            wal.unfenceable_failures(),
            1,
            "an unfenceable failure must stop the process, not return an error"
        );
        assert!(
            !wal.recovery_fence_path().exists(),
            "the injected fence failure left no fence on disk"
        );
        assert!(
            wal.append(&insert_record(3, 12, "3", "Alan"))
                .await
                .is_err(),
            "live handles stay fenced after the failure"
        );
        assert_eq!(wal.sync_count(), 2);
    }

    #[derive(Default)]
    struct RejectingDiagnosticSink {
        attempts: usize,
    }

    impl std::io::Write for RejectingDiagnosticSink {
        fn write(&mut self, _buffer: &[u8]) -> std::io::Result<usize> {
            self.attempts += 1;
            Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "stderr rejected the diagnostic",
            ))
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "stderr rejected the flush",
            ))
        }
    }

    struct PanickingDiagnosticSink;

    impl std::io::Write for PanickingDiagnosticSink {
        fn write(&mut self, _buffer: &[u8]) -> std::io::Result<usize> {
            panic!("the diagnostic sink panics");
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn escalate_with_sentinel() -> ! {
        panic!("escalation termination reached")
    }

    /// Round 4 regression: the round-3 escalation wrote its diagnostic to a
    /// sink before terminating, so a sink that never returns (a full or
    /// readerless logging pipe) blocked termination indefinitely. That form
    /// failed this test by timeout (`.h2a/test-r4-prefix-blocking.log`). The
    /// escalation now takes no sink at all, so there is no diagnostic write,
    /// lock, or flush left to block on; termination is the only step.
    #[test]
    fn wal_escalation_terminates_without_diagnostic_io() {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            escalate_unfenceable_wal(escalate_with_sentinel);
        }));
        assert_eq!(
            outcome
                .expect_err("termination is reached")
                .downcast_ref::<&str>()
                .copied(),
            Some("escalation termination reached"),
            "the fatal escalation must terminate without diagnostic I/O"
        );
    }

    /// Round 4 regression (P1-2): the coalesced-requests line used
    /// `eprintln!` after a successful fsync, so a stderr failure panicked out
    /// of the append and durable records were reported as an error. The
    /// diagnostic now discards write failures; removing the guard or
    /// restoring `eprintln!` semantics fails these tests.
    #[test]
    fn perf_diagnostics_do_not_panic_when_the_sink_rejects_the_write() {
        let mut sink = RejectingDiagnosticSink::default();
        emit_perf_diagnostics(&mut sink, 7, dump_perf_counters_to);
        assert!(sink.attempts > 0, "the diagnostic was attempted");
    }

    #[test]
    fn perf_diagnostics_do_not_panic_when_the_sink_panics() {
        emit_perf_diagnostics(&mut PanickingDiagnosticSink, 7, dump_perf_counters_to);
    }

    #[test]
    fn perf_diagnostics_do_not_panic_when_the_dump_panics() {
        fn panicking_dump(_sink: &mut dyn std::io::Write) {
            panic!("the perf dump panics");
        }
        let mut sink = Vec::new();
        emit_perf_diagnostics(&mut sink, 7, panicking_dump);
    }

    const ESCALATION_CHILD_ENV: &str = "OPENDB_WAL_ESCALATION_CHILD";
    const ESCALATION_CHILD_PATH: &str = "OPENDB_WAL_ESCALATION_PATH";

    /// The production escalation ends in `abort()`, which a test process cannot
    /// survive, so a child runs the fatal path and the parent checks the signal.
    /// A returning escalation panics in the child and fails this assertion; the
    /// sink tests above cover the diagnostic itself.
    #[test]
    fn wal_escalation_stops_the_process_instead_of_returning_the_error() {
        if std::env::var_os(ESCALATION_CHILD_ENV).is_some() {
            return;
        }
        let temp = tempfile::tempdir().expect("temp");
        let path = temp.path().join("commit.wal");
        let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .arg("--nocapture")
            .arg("wal_escalation_child_stops_the_process")
            .env(ESCALATION_CHILD_ENV, "1")
            .env(ESCALATION_CHILD_PATH, &path)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn the escalating child");
        let output = wait_for_child(child);
        let stdout = String::from_utf8_lossy(&output.stdout);
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(
                output.status.signal(),
                Some(6),
                "the escalation must abort the child instead of returning: {stdout}"
            );
        }
        #[cfg(not(unix))]
        assert!(
            output.status.code().is_none(),
            "the escalation must not exit normally: {stdout}"
        );
        assert!(
            !path.with_file_name("commit.wal.recovery-required").exists(),
            "the injected fence failure left no fence on disk"
        );
    }

    fn wait_for_child(mut child: std::process::Child) -> std::process::Output {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            if child
                .try_wait()
                .expect("poll the escalating child")
                .is_some()
            {
                return child
                    .wait_with_output()
                    .expect("collect the escalating child output");
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the escalating child did not stop within 60s");
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    /// Child half of `wal_escalation_stops_the_process_instead_of_returning_the_error`:
    /// the same failure path, with the production abort instead of the sentinel.
    #[tokio::test]
    async fn wal_escalation_child_stops_the_process() {
        let Some(path) = std::env::var_os(ESCALATION_CHILD_PATH) else {
            return;
        };
        ESCALATE_TO_ABORT.store(true, Ordering::Relaxed);
        let wal = Wal::new(PathBuf::from(path));
        wal.append_with_len(&insert_record(1, 10, "1", "Ada"))
            .await
            .expect("durable prefix");
        wal.fail_next_sync();
        wal.fail_next_tail_truncation();
        wal.fail_next_recovery_fence();
        let _ = wal
            .append_with_len(&insert_record(2, 11, "2", "Grace"))
            .await;
        panic!("the escalation must stop the process before the append returns");
    }

    #[tokio::test]
    async fn wal_ignores_torn_final_frame() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let first = insert_record(1, 10, "1", "Ada");
        let second = insert_record(2, 11, "2", "Grace");

        wal.append(&first).await.expect("append first");
        let mut torn = encode_frame(&second).expect("encode second");
        torn.truncate(torn.len() - 5);

        let mut file = OpenOptions::new()
            .append(true)
            .open(&wal_path)
            .await
            .expect("open wal for torn append");
        file.write_all(&torn).await.expect("append torn frame");
        file.sync_data().await.expect("sync torn frame");

        assert_eq!(
            wal.read_all().await.expect("read with torn tail"),
            vec![first]
        );
    }

    #[tokio::test]
    async fn append_truncates_torn_final_frame_before_writing_new_record() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let first = insert_record(1, 10, "1", "Ada");
        let torn_record = insert_record(2, 11, "2", "Grace");
        let replacement = insert_record(3, 12, "3", "Katherine");

        wal.append(&first).await.expect("append first");
        let mut torn = encode_frame(&torn_record).expect("encode torn");
        torn.truncate(torn.len() - 5);

        let mut file = OpenOptions::new()
            .append(true)
            .open(&wal_path)
            .await
            .expect("open wal for torn append");
        file.write_all(&torn).await.expect("append torn frame");
        file.sync_data().await.expect("sync torn frame");

        wal.append(&replacement)
            .await
            .expect("append replacement after torn tail");

        assert_eq!(
            wal.read_all()
                .await
                .expect("read after truncating torn tail"),
            vec![first, replacement]
        );
    }

    #[tokio::test]
    async fn append_caches_durable_len_across_consecutive_appends() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let records: Vec<CommitRecord> = (0..16)
            .map(|i| insert_record(i + 1, 100 + i, &format!("{i}"), &format!("name{i}")))
            .collect();

        let mut expected_len = 0u64;
        for record in &records {
            // Each append is one v2 group frame (design §3.4 S3).
            let frame = encode_group_frame(std::slice::from_ref(record)).expect("encode");
            expected_len += frame.len() as u64;
            let returned = wal
                .append_with_len(record)
                .await
                .expect("append returns cached len");
            assert_eq!(returned, expected_len);
            let cached = wal.state.durable_len.lock().await;
            assert_eq!(*cached, Some(expected_len));
        }
        assert_eq!(
            wal.read_all().await.expect("read after cached appends"),
            records
        );
    }

    #[tokio::test]
    async fn append_recomputes_durable_len_after_drop_for_fresh_wal_instance() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let first = insert_record(1, 10, "1", "Ada");
        let second = insert_record(2, 11, "2", "Grace");

        {
            let wal = Wal::new(&wal_path);
            wal.append(&first).await.expect("append first");
        }

        let wal_b = Wal::new(&wal_path);
        {
            let cached = wal_b.state.durable_len.lock().await;
            assert!(
                cached.is_none(),
                "fresh Wal instance should start with empty cache"
            );
        }
        wal_b.append(&second).await.expect("append second");
        assert_eq!(
            wal_b.read_all().await.expect("read after fresh wal append"),
            vec![first, second]
        );
    }

    #[tokio::test]
    async fn append_many_appends_records_in_order_with_single_call() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let records: Vec<CommitRecord> = (0..8)
            .map(|i| insert_record(i + 1, 100 + i, &format!("{i}"), &format!("name{i}")))
            .collect();

        // One v2 group frame for the whole batch (design §3.4 S3).
        let expected_len = encode_group_frame(&records).expect("encode").len() as u64;

        let returned = wal
            .append_many_with_len(&records)
            .await
            .expect("batch append");
        assert_eq!(returned, expected_len);
        {
            let cached = wal.state.durable_len.lock().await;
            assert_eq!(*cached, Some(expected_len));
        }
        assert_eq!(
            wal.read_all().await.expect("read after batch append"),
            records
        );
    }

    #[tokio::test]
    async fn append_many_empty_slice_returns_current_durable_len() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let pre = insert_record(1, 10, "1", "Ada");
        let pre_len = wal.append_with_len(&pre).await.expect("append pre");

        let returned = wal
            .append_many_with_len(&[])
            .await
            .expect("empty batch is a no-op");
        assert_eq!(returned, pre_len);
        assert_eq!(
            wal.read_all().await.expect("read after empty batch"),
            vec![pre]
        );
    }

    #[tokio::test]
    async fn append_many_chains_with_prior_single_appends() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let first = insert_record(1, 10, "1", "Ada");
        let batch: Vec<CommitRecord> = (0..5)
            .map(|i| {
                insert_record(
                    10 + i + 1,
                    200 + i,
                    &format!("{}", 10 + i + 1),
                    &format!("batch{i}"),
                )
            })
            .collect();
        let trailing = insert_record(99, 999, "99", "Trailing");

        wal.append(&first).await.expect("append first");
        wal.append_many_with_len(&batch)
            .await
            .expect("append batch");
        wal.append(&trailing).await.expect("append trailing");

        let mut expected = vec![first];
        expected.extend(batch);
        expected.push(trailing);
        assert_eq!(
            wal.read_all()
                .await
                .expect("read after mixed single+batch appends"),
            expected
        );
    }

    #[tokio::test]
    async fn wal_rejects_corrupt_complete_final_frame_header() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let first = insert_record(1, 10, "1", "Ada");
        let second = insert_record(2, 11, "2", "Grace");

        let mut bytes = encode_frame(&first).expect("encode first");
        let second_offset = bytes.len();
        bytes.extend_from_slice(&encode_frame(&second).expect("encode second"));
        let length_offset = second_offset + 8;
        let corrupt_len = u32::MAX.to_le_bytes();
        bytes[length_offset..length_offset + corrupt_len.len()].copy_from_slice(&corrupt_len);

        fs::write(&wal_path, bytes)
            .await
            .expect("write corrupt complete final frame");

        let error = wal
            .read_all()
            .await
            .expect_err("reject corrupt complete final frame header");
        assert!(error.to_string().contains("record 1"));
        assert!(error.to_string().contains("checksum mismatch"));
        assert!(
            error
                .to_string()
                .contains(wal_path.to_str().expect("utf8 path"))
        );
    }

    #[tokio::test]
    async fn wal_rejects_nonzero_reserved_header() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let mut frame = encode_frame(&insert_record(1, 10, "1", "Ada")).expect("encode frame");
        frame[6] = 1;

        fs::write(&wal_path, frame)
            .await
            .expect("write reserved corruption");

        let error = wal.read_all().await.expect_err("reject reserved field");
        assert!(error.to_string().contains("record 0"));
        assert!(error.to_string().contains("invalid reserved header value"));
    }

    #[tokio::test]
    async fn wal_replays_legacy_jsonb_objects_and_exact_number_tokens() {
        use crate::commit_stream::Value;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("commit.wal");
        let create = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"CreateTable":{"table":"docs","columns":[{"name":"id","data_type":"Json","primary_key":true}]}}]}"#;
        let insert = br#"{"version":2,"tx_id":2,"range_id":1,"ts":2,"actor":"system","mutations":[{"InsertRow":{"table":"docs","key":"{\"$serde_json::private::Number\":\"1.0\"}","values":[{"column":"id","value":{"Json":{"$serde_json::private::Number":"1.0"}}}]}},{"InsertRow":{"table":"docs","key":"9007199254740993.0","values":[{"column":"id","value":{"Json":9007199254740993.0}}]}}]}"#;
        let mut frames = encode_raw_payload_frame(create);
        frames.extend(encode_raw_payload_frame(insert));
        fs::write(&path, frames).await.unwrap();

        let records = Wal::new(path).read_all().await.unwrap();
        let projection = crate::row_projection::RowProjection::rebuild(&records).unwrap();
        let rows = &projection.table("docs").unwrap().rows;
        let object = &rows[r#"{"$serde_json::private::Number":"1.0"}"#]["id"];
        assert_eq!(
            object,
            &Value::Json(serde_json::json!({"$serde_json::private::Number": "1.0"}))
        );
        let number = &rows["9007199254740993.0"]["id"];
        assert_eq!(
            number.as_jsonb().unwrap().canonical_key(),
            "9007199254740993"
        );
        // Ordinary workspace consumers still use serde_json's native range.
        assert!(serde_json::from_str::<serde_json::Number>("1e400").is_err());
    }

    #[test]
    fn round7_rejects_invalid_typed_field_without_buffering_the_remaining_record() {
        use std::io::Read;

        struct CountRead<R>(R, usize);
        impl<R: Read> Read for CountRead<R> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                let count = self.0.read(buf)?;
                self.1 += count;
                Ok(count)
            }
        }

        let mut bytes = br#"{"version":"invalid","mutations":["#.to_vec();
        bytes.resize(bytes.len() + 1024 * 1024, b' ');
        bytes.extend_from_slice(b"]}");
        let mut reader = CountRead(bytes.as_slice(), 0);

        assert!(decode_legacy_commit_record(&mut reader, bytes.len() as u64).is_err());
        assert!(
            reader.1 <= 8192,
            "read {} bytes after a type error",
            reader.1
        );
    }

    #[test]
    fn round8_rejects_structured_float64_without_buffering_the_value() {
        use std::io::Read;

        struct CountRead<R>(R, usize);
        impl<R: Read> Read for CountRead<R> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                let count = self.0.read(buf)?;
                self.1 += count;
                Ok(count)
            }
        }

        let mut bytes = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"InsertRow":{"table":"t","key":"1","values":[{"column":"v","value":{"Float64":{"pad":""#.to_vec();
        bytes.resize(bytes.len() + 1024 * 1024, b'x');
        bytes.extend_from_slice(br#""}}}]}}]}"#);
        let mut reader = CountRead(bytes.as_slice(), 0);

        assert!(decode_legacy_commit_record(&mut reader, bytes.len() as u64).is_err());
        assert!(
            reader.1 <= 8192,
            "read {} bytes before rejecting a structured Float64",
            reader.1
        );
    }

    #[test]
    fn round9_decodes_json_object_containing_former_number_marker_key() {
        let marker = "$opendb-legacy-number\u{0}v1";
        for (payload, expected) in [
            (
                br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"InsertRow":{"table":"t","key":"1","values":[{"column":"v","value":{"Json":{"$opendb-legacy-number\u0000v1":"1.5"}}}]}}]}"#.to_vec(),
                Value::Json(serde_json::json!({marker: "1.5"})),
            ),
            (
                br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"InsertRow":{"table":"t","key":"1","values":[{"column":"v","value":{"Json":{"$opendb-legacy-number\u0000v1":42,"other":true}}}]}}]}"#.to_vec(),
                Value::Json(serde_json::json!({marker: 42, "other": true})),
            ),
        ] {
            let record = decode_legacy_commit_record(payload.as_slice(), payload.len() as u64)
                .expect("decode record");
            let Mutation::InsertRow { values, .. } = &record.mutations[0] else {
                panic!("expected an insert row mutation");
            };
            assert_eq!(values[0].value, expected);
        }
    }

    #[test]
    fn round9_decodes_dense_json_array_below_historical_cap() {
        let mut bytes = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"InsertRow":{"table":"t","key":"1","values":[{"column":"v","value":{"Json":["#.to_vec();
        bytes.extend_from_slice(&b"0,".repeat(2_000_000));
        bytes.extend_from_slice(br#"0]}}]}}]}"#);

        let record = decode_legacy_commit_record(bytes.as_slice(), bytes.len() as u64)
            .expect("decode dense array");
        let Mutation::InsertRow { values, .. } = &record.mutations[0] else {
            panic!("expected an insert row mutation");
        };
        let Value::Json(serde_json::Value::Array(elements)) = &values[0].value else {
            panic!("expected a Json array value");
        };
        assert_eq!(elements.len(), 2_000_001);
        assert!(
            elements
                .iter()
                .all(|element| element == &serde_json::json!(0))
        );
    }

    #[test]
    fn round9_rejects_oversized_quoted_float64_with_bounded_peak_allocation() {
        let mut bytes = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"InsertRow":{"table":"t","key":"1","values":[{"column":"v","value":{"Float64":""#.to_vec();
        bytes.resize(bytes.len() + 8 * 1024 * 1024, b'1');
        bytes.extend_from_slice(br#""}}}]}}]}"#);

        let (result, peak) = peak_allocation_during(|| {
            decode_legacy_commit_record(bytes.as_slice(), bytes.len() as u64)
        });
        assert!(result.is_err(), "oversized quoted Float64 must be rejected");
        assert!(
            peak <= 256 * 1024,
            "peak allocation {peak} bytes while rejecting an oversized quoted Float64"
        );
    }

    #[test]
    fn round9_rejects_oversized_json_string_with_bounded_peak_allocation() {
        let mut bytes = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"InsertRow":{"table":"t","key":"1","values":[{"column":"v","value":{"Json":"#.to_vec();
        bytes.push(b'"');
        bytes.resize(bytes.len() + 4 * 1024 * 1024, b'x');
        bytes.extend_from_slice(br#""}}]}}]}"#);

        // The verified historical length is far below the string length, so
        // scanning must stop at the remaining length, not after buffering it.
        let (result, peak) =
            peak_allocation_during(|| decode_legacy_commit_record(bytes.as_slice(), 1024));
        assert!(result.is_err(), "oversized Json string must be rejected");
        assert!(
            peak <= 256 * 1024,
            "peak allocation {peak} bytes while rejecting an oversized Json string"
        );
    }

    #[test]
    fn round5_recovers_large_legacy_wal_frame() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("commit.wal");
        let wal = Wal::new(&path);
        let record = insert_record(1, 10, "1", &"x".repeat(300 * 1024));
        let frame = encode_frame(&record).unwrap();
        let payload = serde_json::to_vec(&record).unwrap();
        std::fs::write(&path, &frame).unwrap();
        for bound in [None, Some(frame.len() as u64)] {
            let mut verifier = wal.retained_verifier(bound).unwrap();
            verifier
                .verify_group(std::slice::from_ref(&record), || {
                    Ok((payload.len() as u64, payload.as_slice()))
                })
                .unwrap();
            assert_eq!(verifier.finish().unwrap(), frame.len() as u64);
        }
        let mut corrupt = frame.clone();
        corrupt[12] ^= 1;
        std::fs::write(&path, &corrupt).unwrap();
        let error = wal
            .retained_verifier(Some(corrupt.len() as u64))
            .unwrap()
            .verify_group(&[record], || Ok((payload.len() as u64, payload.as_slice())))
            .unwrap_err();
        assert!(
            error.to_string().contains("frame checksum mismatch"),
            "{error}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), corrupt);
    }

    #[test]
    fn retained_wal_matches_legacy_decimals_and_rejects_mismatched_length() {
        use std::io::Seek;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("commit.wal");
        let wal = Wal::new(&path);
        let mut record = insert_record(1, 10, "1", "Ada");
        let crate::commit_stream::Mutation::InsertRow { values, .. } = &mut record.mutations[0]
        else {
            unreachable!();
        };
        values[1].value = crate::jsonb::Jsonb::parse("9007199254740993.0")
            .unwrap()
            .into_value();
        let encoded_value = serde_json::to_string(&values[1].value).unwrap();
        let json = serde_json::to_string(&record).unwrap();
        let legacy = json.replace(&encoded_value, r#"{"Json":9007199254740993.0}"#);
        let retained = || Ok((legacy.len() as u64, legacy.as_bytes()));
        std::fs::write(&path, encode_raw_payload_frame(legacy.as_bytes())).unwrap();
        wal.retained_verifier(None)
            .unwrap()
            .verify_group(std::slice::from_ref(&record), retained)
            .unwrap();
        let reserialized = || Ok((json.len() as u64, json.as_bytes()));
        wal.retained_verifier(None)
            .unwrap()
            .verify_group(std::slice::from_ref(&record), reserialized)
            .unwrap();

        // Both numbers can decode to the same native f64. Their persisted
        // JSONB values are distinct, even when the CRC is valid.
        let different = legacy.replace("9007199254740993.0", "9007199254740992.0");
        std::fs::write(&path, encode_raw_payload_frame(different.as_bytes())).unwrap();
        let error = wal
            .retained_verifier(None)
            .unwrap()
            .verify_group(std::slice::from_ref(&record), retained)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("frame differs from retained Raft record"),
            "{error}"
        );

        // A real file of this size and a valid CRC cannot bypass the
        // historical encoding length check.
        let padding = " ".repeat(256 * 1024);
        let frame = encode_raw_payload_frame(format!("{legacy}{padding}").as_bytes());
        std::fs::write(&path, &frame).unwrap();
        let mut verifier = wal.retained_verifier(None).unwrap();
        let error = verifier.verify_group(&[record], retained).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("legacy frame length exceeds retained record size"),
            "{error}"
        );
        assert_eq!(
            verifier.file.unwrap().stream_position().unwrap(),
            FRAME_HEADER_LEN as u64
        );
        assert_eq!(std::fs::read(&path).unwrap(), frame);
    }

    #[tokio::test]
    async fn start_at_offset_verifier_and_strict_stream_scan_suffixes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("commit.wal");
        let wal = Wal::new(&path);
        let first = insert_record(1, 10, "1", "Ada");
        let second = insert_record(2, 11, "2", "Bo");
        let third = insert_record(3, 12, "3", "Cy");
        let first_len = wal.append_with_len(&first).await.unwrap();
        wal.append_with_len(&second).await.unwrap();
        let total = wal.append_with_len(&third).await.unwrap();
        let suffix_start = first_len;

        // Start-at-offset: only the suffix groups verify, offsets stay absolute.
        let mut verifier = wal
            .retained_verifier_from(Some(total), suffix_start)
            .unwrap();
        assert_eq!(verifier.offset(), suffix_start);
        let unused_legacy = || {
            Err::<(
                u64,
                std::io::Cursor<Vec<u8>>,
            ), std::io::Error>(std::io::Error::other("v2 frames need no legacy bytes"))
        };
        verifier
            .verify_group(std::slice::from_ref(&second), unused_legacy)
            .unwrap();
        verifier
            .verify_group(std::slice::from_ref(&third), unused_legacy)
            .unwrap();
        assert_eq!(verifier.offset(), total);
        assert_eq!(verifier.finish().unwrap(), total);
        assert!(wal.retained_verifier_from(Some(total), total + 1).is_err());

        // Strict stream: whole span, suffix span, empty span, and rejection.
        let whole = wal.strict_stream_summary(0, total).unwrap();
        assert_eq!(whole.records, 3);
        assert_eq!(whole.last, Some((3, 12)));
        let suffix = wal.strict_stream_summary(suffix_start, total).unwrap();
        assert_eq!(suffix.records, 2);
        assert_eq!(suffix.last, Some((3, 12)));
        assert_eq!(
            wal.strict_stream_summary(total, total).unwrap(),
            StrictStreamSummary::default()
        );
        assert!(wal.strict_stream_summary(0, total - 1).is_err());
        assert!(wal.strict_stream_summary(total, 0).is_err());

        let mut corrupt = fs::read(&path).await.unwrap();
        let at = (suffix_start + 20) as usize;
        corrupt[at] ^= 0xff;
        fs::write(&path, &corrupt).await.unwrap();
        let error = wal.strict_stream_summary(0, total).unwrap_err();
        assert!(
            error.to_string().contains("checksum mismatch")
                || error.to_string().contains("strict WAL stream"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn strict_stream_rejects_non_increasing_ids() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("commit.wal");
        let wal = Wal::new(&path);
        wal.append_with_len(&insert_record(5, 50, "5", "Ada"))
            .await
            .unwrap();
        let total = wal
            .append_with_len(&insert_record(4, 40, "4", "Bo"))
            .await
            .unwrap();
        let error = wal.strict_stream_summary(0, total).unwrap_err();
        assert!(
            error.to_string().contains("strictly increasing"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn suffix_copy_and_rotate_install_exclude_prefix_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("commit.wal");
        let wal = Wal::new(&path);
        let first = insert_record(1, 10, "1", "Ada");
        let second = insert_record(2, 11, "2", "Bo");
        let first_len = wal.append_with_len(&first).await.unwrap();
        let total = wal.append_with_len(&second).await.unwrap();
        let full = fs::read(&path).await.unwrap();

        assert!(!wal.recovery_fence_present().await.unwrap());
        let tmp = directory.path().join("commit.wal.rotate.tmp");
        let copied = wal.copy_suffix_to(first_len, total - first_len, &tmp).await.unwrap();
        assert_eq!(copied, total - first_len);
        assert_eq!(fs::read(&tmp).await.unwrap(), full[first_len as usize..]);
        assert!(wal.copy_suffix_to(total, 1, &tmp).await.is_err());

        let installed = wal
            .install_rotated_tmp(&tmp, total - first_len)
            .await
            .unwrap();
        assert_eq!(installed, total - first_len);
        assert_eq!(wal.byte_len().await.unwrap(), total - first_len);
        assert_eq!(wal.read_all().await.unwrap(), vec![second]);

        let mut fence = path.clone().into_os_string();
        fence.push(".recovery-required");
        fs::write(PathBuf::from(fence), b"1").await.unwrap();
        assert!(wal.recovery_fence_present().await.unwrap());
    }

    #[tokio::test]
    async fn wal_rejects_unknown_commit_record_version() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let mut record = insert_record(1, 10, "1", "Ada");
        record.version = CommitRecord::VERSION + 1;

        fs::write(
            &wal_path,
            encode_frame(&record).expect("encode invalid version"),
        )
        .await
        .expect("write invalid version");

        let error = wal.read_all().await.expect_err("reject invalid version");
        assert!(error.to_string().contains("record 0"));
        assert!(
            error
                .to_string()
                .contains("unsupported commit record version")
        );
        assert!(
            error
                .to_string()
                .contains(wal_path.to_str().expect("utf8 path"))
        );
    }

    #[tokio::test]
    async fn wal_rejects_legacy_v1_create_table_shape_with_version_error() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let legacy_payload = br#"{"version":1,"tx_id":1,"range_id":1,"ts":10,"actor":"system","mutations":[{"CreateTable":{"table":"users","columns":["id","name"]}}]}"#;

        fs::write(&wal_path, encode_raw_payload_frame(legacy_payload))
            .await
            .expect("write legacy wal frame");

        let error = wal
            .read_all()
            .await
            .expect_err("reject legacy v1 create table shape");
        assert!(error.to_string().contains("record 0"));
        assert!(
            error
                .to_string()
                .contains("unsupported commit record version 1")
        );
        assert!(
            error
                .to_string()
                .contains(wal_path.to_str().expect("utf8 path"))
        );
    }

    #[tokio::test]
    async fn wal_rejects_known_record_with_unknown_field() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("commit.wal");
        let payload = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","unexpected":true,"mutations":[]}"#;
        fs::write(&wal_path, encode_raw_payload_frame(payload))
            .await
            .expect("write fixture");

        let error = Wal::new(&wal_path)
            .read_all()
            .await
            .expect_err("reject unknown field");

        assert!(
            error.to_string().contains("unknown field"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn wal_rejects_known_mutation_with_unknown_nested_field() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("commit.wal");
        let payload = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"PutRangeDescriptor":{"descriptor":{"range_id":1,"parent_range_id":null,"key_start":null,"key_end":null,"replica_node_ids":[0,1,2],"unexpected":true}}}]}"#;
        fs::write(&wal_path, encode_raw_payload_frame(payload))
            .await
            .expect("write fixture");

        let error = Wal::new(&wal_path)
            .read_all()
            .await
            .expect_err("reject nested unknown field");

        assert!(error.to_string().contains("record 0"));
        assert!(
            error.to_string().contains("unknown field"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn wal_rejects_recovery_artifact_with_unknown_nested_field() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("commit.wal");
        let payload = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"PutRecoveryArtifactPointer":{"artifact":{"artifact_kind":"wal_segment","range_id":1,"object":{"backend":"s3_compatible","bucket":"opendb-archives","key":"root-range/00000005.wal","content_sha256":"2222222222222222222222222222222222222222222222222222222222222222","unexpected":true},"format_version":1,"tx_id_start":0,"tx_id_end":10,"ts_start":0,"ts_end":10,"record_count":11,"byte_len":4096,"compression":"none"}}}]}"#;
        fs::write(&wal_path, encode_raw_payload_frame(payload))
            .await
            .expect("write fixture");

        let error = Wal::new(&wal_path)
            .read_all()
            .await
            .expect_err("reject nested unknown field");

        assert!(error.to_string().contains("record 0"));
        assert!(
            error.to_string().contains("unknown field"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn wal_rejects_recovery_artifact_with_unknown_artifact_field() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("commit.wal");
        let payload = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"PutRecoveryArtifactPointer":{"artifact":{"artifact_kind":"wal_segment","range_id":1,"object":{"backend":"s3_compatible","bucket":"opendb-archives","key":"root-range/00000005.wal","content_sha256":"2222222222222222222222222222222222222222222222222222222222222222"},"format_version":1,"tx_id_start":0,"tx_id_end":10,"ts_start":0,"ts_end":10,"record_count":11,"byte_len":4096,"compression":"none","unexpected":true}}}]}"#;
        fs::write(&wal_path, encode_raw_payload_frame(payload))
            .await
            .expect("write fixture");

        let error = Wal::new(&wal_path)
            .read_all()
            .await
            .expect_err("reject artifact unknown field");

        assert!(error.to_string().contains("record 0"));
        assert!(
            error.to_string().contains("unknown field"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn wal_rejects_unknown_mutation_variant() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("commit.wal");
        let payload = br#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"DropEverything":{}}]}"#;
        fs::write(&wal_path, encode_raw_payload_frame(payload))
            .await
            .expect("write fixture");

        let error = Wal::new(&wal_path)
            .read_all()
            .await
            .expect_err("reject unknown mutation");

        assert!(
            error.to_string().contains("unknown variant"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn append_does_not_truncate_future_commit_version_frame() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let wal = Wal::new(&wal_path);
        let mut future_record = insert_record(1, 10, "1", "Ada");
        future_record.version = CommitRecord::VERSION + 1;
        let original = encode_frame(&future_record).expect("encode future version");
        fs::write(&wal_path, &original)
            .await
            .expect("write future version wal");

        let result = wal.append(&insert_record(2, 11, "2", "Grace")).await;

        assert!(result.is_err());
        assert_eq!(
            fs::read(&wal_path)
                .await
                .expect("read wal after append error"),
            original
        );
    }

    #[tokio::test]
    async fn cloned_wal_instances_serialize_appends() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal = Wal::new(temp_dir.path().join("root-range.wal"));
        let left = wal.clone();
        let right = wal.clone();
        let first = insert_record(1, 10, "1", "Ada");
        let second = insert_record(2, 11, "2", "Grace");
        let first_for_task = first.clone();
        let second_for_task = second.clone();

        let first_append = tokio::spawn(async move { left.append(&first_for_task).await });
        let second_append = tokio::spawn(async move { right.append(&second_for_task).await });
        first_append
            .await
            .expect("first task")
            .expect("first append");
        second_append
            .await
            .expect("second task")
            .expect("second append");

        let records = wal.read_all().await.expect("read records");
        assert_eq!(records.len(), 2);
        assert!(records.contains(&first));
        assert!(records.contains(&second));
    }

    #[tokio::test]
    async fn independent_wal_instances_serialize_appends_to_same_path() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let wal_path = temp_dir.path().join("root-range.wal");
        let left = Wal::new(&wal_path);
        let right = Wal::new(&wal_path);
        let reader = Wal::new(&wal_path);
        let first = insert_record(1, 10, "1", "Ada");
        let second = insert_record(2, 11, "2", "Grace");
        let first_for_task = first.clone();
        let second_for_task = second.clone();

        let first_append = tokio::spawn(async move { left.append(&first_for_task).await });
        let second_append = tokio::spawn(async move { right.append(&second_for_task).await });
        first_append
            .await
            .expect("first task")
            .expect("first append");
        second_append
            .await
            .expect("second task")
            .expect("second append");

        let records = reader.read_all().await.expect("read records");
        assert_eq!(records.len(), 2);
        assert!(records.contains(&first));
        assert!(records.contains(&second));
    }

    #[tokio::test]
    async fn append_many_writes_one_v2_group_frame_per_batch() {
        // Design §3.4 S3: one v2 frame per accepted command/batch.
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let path = temp_dir.path().join("commit.wal");
        let wal = Wal::new(&path);
        let records = vec![
            insert_record(1, 10, "1", "Ada"),
            insert_record(2, 11, "2", "Grace"),
            insert_record(3, 12, "3", "Edsger"),
        ];

        let len = wal
            .append_many_with_len(&records)
            .await
            .expect("append group");
        let bytes = tokio::fs::read(&path).await.expect("read wal bytes");
        assert_eq!(bytes.len() as u64, len);
        assert_eq!(&bytes[0..4], b"ODW1");
        assert_eq!(u16::from_le_bytes([bytes[4], bytes[5]]), 2);
        let payload_len = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
        assert_eq!(FRAME_HEADER_LEN + payload_len, bytes.len());
        assert_eq!(
            u32::from_le_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]),
            3,
            "group payload starts with the record count"
        );

        assert_eq!(wal.read_all().await.expect("read group"), records);
        // A following single append is its own group frame after the first.
        let fourth = insert_record(4, 13, "4", "Barbara");
        wal.append(&fourth).await.expect("append fourth");
        let mut expected = records.clone();
        expected.push(fourth);
        assert_eq!(wal.read_all().await.expect("read all"), expected);
    }

    #[tokio::test]
    async fn strict_prefix_reads_exactly_the_verified_bytes() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let path = temp_dir.path().join("commit.wal");
        let wal = Wal::new(&path);
        let first = insert_record(1, 10, "1", "Ada");
        let second = insert_record(2, 11, "2", "Grace");
        let first_len = wal.append_with_len(&first).await.expect("append first");
        wal.append(&second).await.expect("append second");
        let physical = wal.byte_len().await.expect("byte len");
        assert!(physical > first_len);

        // The verified prefix decodes only the first group; the suffix is
        // never read (design §3.4 R1-R2).
        assert_eq!(
            wal.read_strict_prefix(first_len)
                .await
                .expect("strict prefix"),
            vec![first]
        );
        // A length past the physical file fails without mutation.
        assert!(wal.read_strict_prefix(physical + 1).await.is_err());
        // A length cutting a frame in half fails strictly.
        assert!(wal.read_strict_prefix(first_len - 1).await.is_err());
        assert_eq!(wal.byte_len().await.expect("byte len"), physical);

        // Truncating to the verified prefix discards the suffix durably.
        wal.truncate_and_sync(first_len)
            .await
            .expect("truncate to verified prefix");
        assert_eq!(
            wal.read_all().await.expect("read after truncate"),
            vec![insert_record(1, 10, "1", "Ada")]
        );
    }

    #[tokio::test]
    async fn wal_rejects_oversized_v2_frame_header_before_decode() {
        // Design §3.4 R1: an overflowing/oversized frame length is rejected
        // from the header, before allocating or decoding from it.
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let path = temp_dir.path().join("commit.wal");
        let mut frame = Vec::new();
        frame.extend_from_slice(b"ODW1");
        frame.extend_from_slice(&2u16.to_le_bytes());
        frame.extend_from_slice(&0u16.to_le_bytes());
        frame.extend_from_slice(&u32::MAX.to_le_bytes());
        frame.extend_from_slice(&0u32.to_le_bytes());
        frame.extend_from_slice(&3u32.to_le_bytes());
        frame.extend_from_slice(b"[]");
        tokio::fs::write(&path, &frame).await.expect("write wal");

        let error = Wal::new(&path)
            .read_all()
            .await
            .expect_err("reject oversized v2 frame");
        assert!(
            error.to_string().contains("exceeds cap"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn frame_boundary_after_counts_group_frames() {
        // Covered end-to-end by the async strict-prefix test; keep a sync
        // sanity check on the boundary walk over a written group frame.
        let frame = encode_group_frame(&[insert_record(1, 10, "1", "Ada")]).expect("encode");
        assert_eq!(u16::from_le_bytes([frame[4], frame[5]]), 2);
        assert!(frame.len() <= MAX_WAL_FRAME_LEN);
    }

    #[test]
    fn round10_rejects_overflowing_group_frame_without_materializing_it() {
        // Design §3.4 S3: the writer enforces the 16 MiB frame cap while it
        // encodes, so an oversized group never allocates its full buffer.
        let records = vec![
            text_insert_record(1, 10, "1", 12 * 1024 * 1024),
            text_insert_record(2, 11, "2", 12 * 1024 * 1024),
            text_insert_record(3, 12, "3", 12 * 1024 * 1024),
        ];
        let (result, peak) = peak_allocation_during(|| encode_group_frame(&records));
        let error = result.expect_err("a group frame above the cap must be rejected");
        assert!(error.to_string().contains("exceeds"), "{error}");
        assert!(
            peak < MAX_WAL_FRAME_LEN + 1024 * 1024,
            "peak allocation {peak} bytes while rejecting a 36 MiB group frame"
        );
    }

    fn text_insert_record(tx_id: u64, ts: u64, key: &str, len: usize) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(ts),
            vec![Mutation::InsertRow {
                table: "users".to_owned(),
                key: key.to_owned(),
                values: vec![ColumnValue {
                    column: "name".to_owned(),
                    value: Value::Text("x".repeat(len)),
                }],
            }],
        )
    }

    fn insert_record(tx_id: u64, ts: u64, key: &str, name: &str) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(ts),
            vec![Mutation::InsertRow {
                table: "users".to_string(),
                key: key.to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_string(),
                        value: Value::Int64(key.parse().expect("integer key")),
                    },
                    ColumnValue {
                        column: "name".to_string(),
                        value: Value::Text(name.to_string()),
                    },
                ],
            }],
        )
    }

    fn users_columns() -> Vec<ColumnDefinition> {
        vec![
            ColumnDefinition::primary_key("id", ColumnType::Int64),
            ColumnDefinition::new("name", ColumnType::Text),
        ]
    }

    fn encode_raw_payload_frame(payload: &[u8]) -> Vec<u8> {
        let payload_len = u32::try_from(payload.len())
            .expect("legacy payload should fit wal frame")
            .to_le_bytes();
        let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
        frame.extend_from_slice(WAL_MAGIC);
        frame.extend_from_slice(&WAL_FRAME_VERSION.to_le_bytes());
        frame.extend_from_slice(&FRAME_RESERVED.to_le_bytes());
        frame.extend_from_slice(&payload_len);
        frame.extend_from_slice(&0_u32.to_le_bytes());
        frame.extend_from_slice(payload);
        let checksum = frame_checksum(&frame[4..8], &frame[8..12], payload);
        frame[12..16].copy_from_slice(&checksum.to_le_bytes());
        frame
    }
}
