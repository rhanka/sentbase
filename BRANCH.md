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
- Peer review could not be launched because the required `h2a_run` MCP tool was unavailable.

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
