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
- [ ] **Lot 0 — Baseline & constraints**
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
- [ ] **Lot 3 — Final validation**
  - [ ] `make build`, `make test`, `make lint`, `make check`.
  - [ ] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
