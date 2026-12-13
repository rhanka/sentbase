//! Lightweight env-gated perf counters used to attribute hot-path cost to
//! named spans. Designed for short-lived benchmark runs (sentropic POC seed)
//! where we want to know "where do the milliseconds go" without pulling in
//! a full flamegraph toolchain.
//!
//! Enable by setting `OPENDB_PERF_TIMING=1` in the process environment. When
//! the env var is not set, `Span::start` is a single atomic load and the
//! recording calls are no-ops, so the overhead in normal builds is
//! negligible.
//!
//! Counters are registered once via `register_counter` and looked up by
//! identity (pointer-equality on the leaked `&'static PerfCounter`). The
//! benchmark process dumps accumulated totals to stderr via
//! `dump_perf_counters_to_stderr`, called periodically inside `wal::append`
//! once the env var is set.

use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use std::time::Instant;

pub struct PerfCounter {
    name: &'static str,
    total_ns: AtomicU64,
    calls: AtomicU64,
}

impl PerfCounter {
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            total_ns: AtomicU64::new(0),
            calls: AtomicU64::new(0),
        }
    }

    pub fn record(&self, elapsed: Duration) {
        if !perf_enabled() {
            return;
        }
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.total_ns.fetch_add(ns, Ordering::Relaxed);
        self.calls.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> (u64, u64) {
        (
            self.total_ns.load(Ordering::Relaxed),
            self.calls.load(Ordering::Relaxed),
        )
    }
}

static PERF_REGISTRY: Mutex<Vec<&'static PerfCounter>> = Mutex::new(Vec::new());

pub fn register_counter(counter: &'static PerfCounter) {
    let mut registry = PERF_REGISTRY.lock().expect("perf registry poisoned");
    if !registry
        .iter()
        .any(|existing| std::ptr::eq(*existing, counter))
    {
        registry.push(counter);
    }
}

pub fn perf_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("OPENDB_PERF_TIMING").is_ok())
}

pub struct Span {
    counter: &'static PerfCounter,
    start: Instant,
    enabled: bool,
}

impl Span {
    pub fn start(counter: &'static PerfCounter) -> Self {
        let enabled = perf_enabled();
        if enabled {
            register_counter(counter);
        }
        Self {
            counter,
            start: Instant::now(),
            enabled,
        }
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        if self.enabled {
            self.counter.record(self.start.elapsed());
        }
    }
}

pub fn dump_perf_counters_to_stderr() {
    if !perf_enabled() {
        return;
    }
    let mut stderr = std::io::stderr().lock();
    dump_perf_counters_to(&mut stderr);
}

/// Write the accumulated counters to `sink`, discarding every failure.
///
/// Diagnostics must never be able to fail the operation that triggered them:
/// the previous form used `eprintln!`, which panics when stderr rejects the
/// write, and `expect` on the registry lock, which panics when the lock is
/// poisoned. Either panic unwound a WAL append that had already been made
/// durable and turned its successful commit into an error response. Write
/// results are therefore discarded, and a poisoned registry is recovered
/// instead of panicking. A sink that itself panics can still unwind through
/// `writeln!`; the WAL diagnostic consumer guards the call accordingly.
///
/// The registry lock is released before the first write: the counters are
/// snapshotted under the lock, then written with no lock held. A sink whose
/// write never returns therefore parks only the thread performing the dump,
/// never every later `Span::start` or `register_counter` call that needs the
/// registry. Callers gate on `perf_enabled` (the stderr helper does, and the
/// WAL consumer only receives submissions made while perf timing is enabled),
/// so this helper itself does not re-check it.
pub fn dump_perf_counters_to(sink: &mut dyn std::io::Write) {
    let counters: Vec<&'static PerfCounter> = {
        let registry = match PERF_REGISTRY.lock() {
            Ok(registry) => registry,
            Err(poisoned) => poisoned.into_inner(),
        };
        registry.clone()
    };
    for counter in counters.iter() {
        let (total_ns, calls) = counter.snapshot();
        let total_ms = total_ns as f64 / 1_000_000.0;
        let mean_us = if calls > 0 {
            (total_ns as f64 / calls as f64) / 1_000.0
        } else {
            0.0
        };
        let _ = writeln!(
            sink,
            "OPENDB_PERF span={} total_ms={:.3} calls={} mean_us={:.3}",
            counter.name, total_ms, calls, mean_us
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn perf_counter_records_when_enabled() {
        // Force-enable for this test by writing to the OnceLock bypass via a fresh counter.
        // We can't toggle the global env at test time without races, so instead we just
        // verify the Drop+record path on a counter when perf is enabled at process start.
        if !perf_enabled() {
            return;
        }
        static C: PerfCounter = PerfCounter::new("test.counter");
        {
            let _span = Span::start(&C);
            std::thread::sleep(Duration::from_micros(50));
        }
        let (ns, calls) = C.snapshot();
        assert!(calls >= 1);
        assert!(ns >= 50_000);
    }

    #[test]
    fn dump_to_a_rejecting_sink_does_not_panic() {
        struct RejectingSink;
        impl std::io::Write for RejectingSink {
            fn write(&mut self, _buffer: &[u8]) -> std::io::Result<usize> {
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
        static C: PerfCounter = PerfCounter::new("dump.test");
        register_counter(&C);
        dump_perf_counters_to(&mut RejectingSink);
    }

    /// A sink that announces every write, then parks until the test releases
    /// it. The release gate is shared so the parked dump thread can finish.
    struct BlockingSink {
        entered: std::sync::mpsc::Sender<()>,
        release: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    }

    impl std::io::Write for BlockingSink {
        fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
            let _ = self.entered.send(());
            let (lock, released) = &*self.release;
            let mut open = lock.lock().expect("release gate poisoned");
            while !*open {
                open = released
                    .wait(open)
                    .expect("release gate poisoned while waiting");
            }
            Ok(buffer.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Round 5 regression: the dump used to hold the registry lock for the
    /// whole write loop, so a sink that never returns also blocked every
    /// later counter registration. While the dump is parked in the sink, a
    /// registration must still complete promptly; holding the lock during
    /// I/O fails this test by timeout.
    #[test]
    fn dump_does_not_hold_the_registry_lock_during_sink_io() {
        use std::sync::mpsc;
        use std::time::Duration as StdDuration;

        static DUMPED: PerfCounter = PerfCounter::new("lock-during-io.dumped");
        static LATE: PerfCounter = PerfCounter::new("lock-during-io.late");
        register_counter(&DUMPED);

        let release =
            std::sync::Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let (entered_tx, entered_rx) = mpsc::channel();
        let dump_release = release.clone();
        let dump = std::thread::spawn(move || {
            let mut sink = BlockingSink {
                entered: entered_tx,
                release: dump_release,
            };
            dump_perf_counters_to(&mut sink);
        });
        entered_rx
            .recv_timeout(StdDuration::from_secs(10))
            .expect("dump must reach the blocking sink");

        let (done_tx, done_rx) = mpsc::channel();
        std::thread::spawn(move || {
            register_counter(&LATE);
            let _ = done_tx.send(());
        });
        let registered = done_rx.recv_timeout(StdDuration::from_secs(10));
        {
            let (lock, released) = &*release;
            *lock.lock().expect("release gate poisoned") = true;
            released.notify_all();
        }
        dump.join().expect("dump thread must finish after release");
        registered.expect("registry lock must be free while the sink is blocked");
    }

    #[test]
    fn registry_dedupes_same_pointer() {
        static C: PerfCounter = PerfCounter::new("dedupe.test");
        register_counter(&C);
        register_counter(&C);
        let registry = PERF_REGISTRY.lock().unwrap();
        let same_count = registry.iter().filter(|c| std::ptr::eq(**c, &C)).count();
        assert_eq!(same_count, 1);
    }
}
