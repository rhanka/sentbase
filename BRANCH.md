# Feat: B.4 — per-session transaction buffer (ODB-TXN-03)

## Objective
Move open-transaction state out of the per-`Database` `transaction` field into the
pgwire connection session, so concurrent sessions keep independent
BEGIN/COMMIT/ROLLBACK state while the existing (non-MVCC) isolation semantics are
preserved.

## Scope / Guardrails
- Scope limited to the node crate (database/pgwire/admin/main) and the roadmap docs.
- Make-only workflow; branch work in worktree `tmp/engine-b4`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- No pgrust material consulted (clean room), per the owner decision.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/**`
  - `docs/roadmap/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `tools/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-*/Cargo.toml`
  - `tools/sentropic-poc/**`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/engine-b4` on branch `feat/engine-b4-session-txn`.
  - [x] Read `rules/MASTER.md`, `harness.profile.json`, `docs/roadmap/phase-b-sequencing-2026.md`,
    `docs/roadmap/perf-vision-2026.md`, `handover.md`.
  - [x] Confirm scope boundaries; no `BRxx-EXn` exception needed so far.
- [x] **Lot 1 — Tests first (RED)**
  - [x] Concurrent-session tests: two or more sessions with interleaved
    BEGIN/INSERT/ROLLBACK/COMMIT keep independent state.
  - [x] Session drop mid-transaction leaves durable storage clean.
  - [x] Error inside a transaction keeps the session usable and rolls back on ROLLBACK.
  - [x] Wire-level tests on real pgwire connections (concurrent BEGIN, dropped
    connection mid-transaction) via `pgwire::serve_on` on an ephemeral port.
  - [x] Lot gate: the tests failed on the pre-B.4 code (second BEGIN rejected with
    "a transaction is already open"); `opendb-node` is a binary crate, so the tests
    live in `#[cfg(test)]` modules rather than `tests/`.
- [x] **Lot 2 — Session-owned transaction buffer (GREEN)**
  - [x] `TransactionBuffer` moves from `Database` to a session type owned by the pgwire
    connection task; each session holds its own `Database` projection over the shared
    `RootRange` + commit worker.
  - [x] pgwire/admin narrow their outer `Mutex<Database>` so sessions no longer serialize
    on shared transaction state. Isolation semantics unchanged (no MVCC).
  - [x] Lot gate: `make test` green.
- [x] **Lot 2b — Cross-review fixes (Carbon review on PR #39)**
  - [x] P0-1: one serialisation point. `SharedDatabase::append` allocates the tx id
    from the live WAL tail, renumbers the batch and appends, all under one lock;
    autocommit, `DO` batches, transaction COMMIT and admin split/merge all use it.
    The blind retry loop and the unvalidated renumber are gone.
  - [x] P0-2: ROLLBACK and a failed COMMIT restore engine, range catalog and replay
    watermark together, so rows committed while the transaction was open stay visible.
  - [x] P0-3: a session no longer trusts the WAL length returned by a commit round;
    it re-derives its view from the durable stream, sibling records included.
  - [x] P1-1: a COMMIT that reached the WAL is never reported as a failure; a post-durability
    refresh error forces a replay instead of rolling the transaction back.
  - [x] P1-2: a mid-block `DO` error rolls back the statements it already applied, and
    `BEGIN`/`COMMIT`/`ROLLBACK` nested in a `DO` block are rejected instead of
    bypassing the session buffer.
  - [x] P1-3: tests share one `SharedDatabase` (the earlier per-session helper spawned a
    commit worker per session and hid the races). Added overlapping double COMMIT,
    conflicting-PK COMMIT, c=8 barrier concurrency in-process and over TCP, post-ROLLBACK
    reads, and ROLLBACK after a statement error.
  - [x] P2-1: recovery status is read from `SharedDatabase`; the health and bootstrap
    loops no longer open sessions and hold dead projections. `Database::recovery_status`,
    `Session::database: Option<..>` and the empty-transaction replay are gone.
  - [x] P2-2: `pgwire::serve` doc comment matches the concurrent session attachment.
  - [x] P0-1 follow-up: a batch renumbered against a stale view is validated by the
    canonical projection on append, so a conflicting batch is rejected before the
    WAL. Pinned by `renumbered_batch_is_validated_against_the_canonical_tail`.
  - [x] P1-2 follow-up: transaction control is rejected on the direct
    `Database::execute` path and inside a nested `DO`, not only in the session.
    Pinned by `transaction_control_never_reaches_the_engine_directly`.
  - [x] Lot gate: `make build`, `make test` (node crate) green.
- [x] **Lot 3 — Final validation**
  - [x] `make build`, `make test`, `make lint`, `make check`.
  - [x] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD` (15 commits, clean).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
