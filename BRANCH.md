# Feature: Forward or retry client writes on NotLeader (ODB-RAFT-08)

## Objective
Client writes reaching a follower are forwarded once to the known leader over the peer RPC; with no leader known they retry with bounded exponential backoff until `OPENDB_NOT_LEADER_RETRY_MS` (default 2000) and only then fail with 57P03. Reads are unchanged.

## Scope / Guardrails
- Scope limited to `crates/opendb-consensus`, `crates/opendb-node`, one design note in `docs/notes/`, and this file.
- Make-only workflow; branch work in worktree `tmp/raft08` (`feat/raft-forward-not-leader`).
- Commits via `make commit`; no AI/agent attribution (hook + CI). Builder does not commit; the conductor commits.
- Zero Python. All new text in English.
- One `make test` run at the end; `df -BG /` checked before the build.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-consensus/src/not_leader_retry.rs`
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-consensus/src/commit_worker.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/src/database.rs`
  - `docs/notes/raft-not-leader-forwarding-2026-12-10.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `crates/*/Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `.track/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `deploy/**`
  - `tests/**`
  - `docs/**` (other than the allowed design note)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.
  - No exception was needed on this branch: no forbidden or conditional path changed, and no new dependency was added.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- No feedback-loop event was raised; builder report is in `.h2a/REPORT.md`.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft08` on branch `feat/raft-forward-not-leader` and read `rules/MASTER.md`.
  - [x] Confirm scope boundaries; no `BRxx-EXn` exception needed.
- [x] **Lot 1 — Retry policy and single-forward guard**
  - [x] Add `crates/opendb-consensus/src/not_leader_retry.rs`: `OPENDB_NOT_LEADER_RETRY_MS` parsing (default 2000), bounded exponential backoff, `SingleForwardGuard`, with unit tests.
- [x] **Lot 2 — Peer RPC forward**
  - [x] Add `ClientWrite` request/response variants to the framed peer RPC in `raft.rs`.
  - [x] Add `forward_client_write`: connect failure returns the `NotLeader` hint; post-connect failure returns an unknown-outcome `Storage` error and is never retried.
  - [x] Add leader-side `submit_forwarded_client_write`: validate + propose locally, never re-forward.
- [x] **Lot 3 — Submit wiring**
  - [x] `RootRange::submit` (OpenRaft): forward once on a leader hint; retry unknown-leader attempts until the deadline; leader-side validation stays authoritative.
  - [x] `RootRange::submit` / `submit_batch` (local follower): forward once to the static leader, or wait out the deadline with no hint.
  - [x] Commit worker: OpenRaft and local-follower writes go through `RootRange::submit`; local standalone/leader coalescing unchanged.
- [x] **Lot 4 — Node wiring**
  - [x] `OPENDB_NOT_LEADER_RETRY_MS` in `NodeConfig` (default 2000), passed to both root-range constructors in `main.rs`.
  - [x] Remove upfront leadership gates for writes (single write, DoBlock fast path, split, merge); read gate unchanged.
- [x] **Lot 5 — Tests**
  - [x] Unit tests: retry policy, single-forward guard, config parsing.
  - [x] Fake-leader tests: unknown outcome is not retried (one connection), connect failure returns the hint, definite `NotLeader` is returned without a second forward.
  - [x] Unknown-leader deadline test at the `RootRange` boundary.
  - [x] In-process two-node tests: write through a follower (consensus `submit` and SQL `INSERT`) and read the value back from the leader.
- [x] **Lot 6 — Docs & final validation**
  - [x] Design note `docs/notes/raft-not-leader-forwarding-2026-12-10.md`.
  - [x] `df -BG /` checked before each build (66 GB free on the first run, 63 GB on the second, above the 50 GB floor).
  - [ ] Lot gate: `make test` — run 1 failed to compile (missing `Arc` import in the new node test, fixed); runs 2–3 compiled the workspace and reported `opendb-consensus` 53 passed / 8 failed, all election timeouts under heavy machine load (load average 44–66 on 32 cores), stopping before the node tests. Baseline check on unmodified code: parallel `make test` failed 3 of the same election tests (47 passed), and the pre-existing replication test also failed serially on baseline (Candidate, no leader in 5s, 111s), so the timeouts are not attributable to this change. Serial runs of both new follower tests fail at the same election wait before any forwarding; the new unit, fake-leader, and unknown-leader deadline tests pass. Rerun `make test` on a quieter machine (conductor); see `.h2a/REPORT.md`.
  - [ ] `make check` full pipeline and PR body = this `BRANCH.md`; CI green on the PR (conductor).
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge (conductor).
