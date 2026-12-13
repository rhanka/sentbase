# Feature: WAL commit delay

## Objective
Add a bounded, opt-in group-commit window to the WAL writer for ODB-WAL-14.

## Scope / Guardrails
- Scope limited to WAL batching, its perf count, and node startup configuration.
- Make-only workflow in `tmp/wal14`.
- Commit via `make commit` with the attribution hook enabled.
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-storage/src/wal.rs`
  - `crates/opendb-storage/src/wal_writer.rs`
  - `crates/opendb-common/src/perf_timing.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-consensus/src/commit_worker.rs`
  - `crates/opendb-node/src/health.rs`
  - `crates/opendb-node/src/main.rs`
  - `docs/roadmap/wal-commit-delay-2026.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `.track/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/*/Cargo.toml`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional or forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- The dossier sets the default to 0 µs and excludes benchmark gating. The maximum is 1000 µs, the highest value in the roadmap sweep.
- The writer delay can improve throughput when independent batches reach its queue concurrently. Standalone SQL serializes those submissions today. SQL-layer grouping remains follow-up work under ODB-TXN-05 (parse and prepare outside the lock) and ODB-RAFT-10 (group commit with Raft fsync).
- The writer waits at most one configured window before draining up to 64 requests from the queued backlog. A pre-batched request stays intact. Timer granularity and task scheduling can extend elapsed time beyond the deadline.
- Every append reads the `.recovery-required` fence before it modifies the WAL, and an unfenceable persistence failure stops the process. A recovery-intent record on every append would add one durable write per commit, the cost this branch reduces, and it still needs a last resort when the intent write fails.
- Peer review could not be launched because the required `h2a_run` MCP tool was unavailable.
- Round 4 adds `crates/opendb-common/src/perf_timing.rs` to Allowed Paths: the shared perf dump helper lives there, its only caller is `wal.rs`, and making the dump non-panicking at the helper is what keeps a diagnostic failure off the commit acknowledgement.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm `tmp/wal14` and `harness check branch`.
  - [x] Confirm scope boundaries.
- [x] **Lot 1 — WAL commit delay and count**
  - [x] Implement the bounded writer wait and count coalesced requests in the WAL perf output.
  - [x] Verify grouping, zero delay, and the single-window bound with deterministic writer tests.
- [x] **Lot 2 — Node startup configuration**
  - [x] Parse the environment at startup and configure the root WAL writer.
  - [x] Verify valid, invalid, and out-of-range configuration.
- [x] **Lot 3 — Final validation**
  - [x] `make lint`
  - [x] `make test`
  - [x] `make check-no-python`
  - [x] `make scope-check`

## Review round 1 (ChatGPT)

- [x] Fence the WAL after persistence failure. Reject pending and future appends, keep replay at the durable prefix, and report WAL health.
- [x] Keep semantic validation and snapshot publication serialized when an apply caller is cancelled.
- [x] Bound each drain by a single delay window and 64 queued requests. Verify FIFO record order and the exact number of append fsyncs.
- [x] Reject nonzero delay in OpenRaft mode and verify the startup error.
- [x] Keep the default at 0 µs and document the concurrent-batch prerequisite and SQL follow-ups.

## Review round 2 (ChatGPT)

- [x] Read the recovery fence before every append, so a fenced WAL never grows, whether the fence came from this process or a previous one. Verify a warm durable length cannot append past the fence.
- [x] Persist the recovery fence from the production failure path when the failed tail cannot be discarded, and stop the process when even that write fails, so no restart can replay records a caller was told had failed.
- [x] Replace the test that created the fence by hand with the injected cleanup failure, and add the injected fence failure to cover the escalation.
- [x] Make the bounded-round writer test deterministic; its producer and yield handshake failed intermittently.
- [x] Verify every round-one finding stays closed and keep the SQL batching layer out of scope under ODB-TXN-05 and ODB-RAFT-10.

## Review round 3 (ChatGPT)

- [x] Write the fatal diagnostic through `io::Write` with its result discarded behind a panic guard, so an unusable stderr can no longer make the escalation unwind. The recovery-fence diagnostic in the same failure path gets the same treatment.
- [x] Make termination unconditional: `stop_unfenceable_wal` returns `!` and ends in `process::abort()`, so no caller receives a persistence error for a tail a restart could replay.
- [x] Cover the escalation with a rejecting sink, a panicking sink, and a child process that checks the production abort.

## Review round 4 (ChatGPT)

- [x] Abort the fatal WAL escalation without any synchronous diagnostic I/O, so a blocked stderr lock, write, or flush can no longer park termination indefinitely. The escalation signature takes no sink, path, or errors, and the recovery-fence success path in the same failure branch drops its stderr write too.
- [x] Make performance diagnostics non-panicking and independent of the commit acknowledgement: the shared dump discards write failures and recovers a poisoned registry lock, the coalesced-requests line writes through `io::Write` with its result discarded, both run behind a panic guard after the durable-length lock is released, and the acknowledgement is computed before any of it.
- [x] Regression tests: a sink that never returns timed the escalation out on the round-3 code, and the panicking-sink and panicking-dump perf tests fail when the guard is removed.

## Review round 5 (ChatGPT)

- [x] Move WAL perf diagnostics off the commit path: the append only counts records and submits through a bounded `try_send` queue (capacity 8, payload dropped when full) drained by one consumer thread, so the writer acknowledgement is delivered without waiting on any diagnostic I/O and a permanently blocked sink parks only that thread.
- [x] Never hold the global perf registry lock during sink I/O: `dump_perf_counters_to` snapshots the registered counters under the lock, releases it, then writes.
- [x] Regression tests: the writer acknowledges the triggering batch and a subsequent batch while the diagnostic sink never returns, and counter registration completes while a dump is parked in the sink; both fail when the synchronous or lock-holding behavior is restored.
