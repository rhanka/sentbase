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

## Review round 1 (ChatGPT)

- [x] **P0 — Forwarded writes bypass `openraft_submit_lock`**: one submit lock arc is shared by the outer `RootRange` and the raft harness; the leader-side forward handler validates and proposes under it with a bounded wait, exactly like local writes. Test: `concurrent_forwarded_writers_land_exactly_once`.
- [x] **P0 — Leadership can change between validation and submission**: leadership fence (leader id + term) captured before validation and re-checked under the lock; a moved fence forces re-validation. Tests: `fence_requires_revalidation_when_leadership_moves`, handler fence in `submit_forwarded_client_write`.
- [x] **P0 — Unauthenticated peer transport accepts durable mutations**: forwarding is off by default behind `OPENDB_FORWARD_WRITES=on` plus `OPENDB_PEER_NETWORK_AUTHENTICATED=on`; the node refuses to start when forwarding is on without peer authentication configured, and the leader handler rejects forwards while disabled. Tests: `forward_writes_defaults_off_and_requires_peer_authentication`, `forwarded_write_is_rejected_when_forwarding_is_disabled`, `forwarding_disabled_follower_submit_retries_then_returns_hint`.
- [x] **P1 — Transaction atomicity regression**: one transaction is one atomic unit end to end — commit worker submits one batch per request, `RootRangeCommand` carries the whole transaction as one log entry, and a forward carries every record in one request. Test: `forwarded_batch_is_atomic_and_leader_allocates_tx_ids`, `commit_worker_follower_batch_fails_as_one_unit`.
- [x] **P1 — Transaction IDs allocated on the follower**: the leader renumbers forwarded batches from its own WAL tail under the submit lock. Test: stale ids 5/6 land as 41/42 in `forwarded_batch_is_atomic_and_leader_allocates_tx_ids`.
- [x] **P1 — SQL preparation uses stale follower state**: the leader re-validates the whole batch against its own snapshot and allocates ids; at the node layer a table missing on the follower now returns the `NotLeader` hint instead of an authoritative `NotFound`. Test: `follower_insert_into_unknown_table_returns_not_leader_hint`. Remaining limit (statement text is not forwarded) is recorded in the design note.
- [x] **P1 — Socket writes have no timeout**: connect, write, and response stages of a forward are time-bounded, as are peer-handler frame reads and writes. Test: `forward_client_write_stalled_leader_times_out_as_unknown_outcome`.
- [x] **P1 — Retry deadline bounds only sleeps**: the deadline starts at submit entry and covers submit-lock acquisition, validation, fence re-validation, and non-leader `client_write` attempts. Test: `follower_submit_lock_wait_is_bounded_by_the_retry_deadline`, `remaining_time_is_bounded_by_the_deadline`.
- [x] **P1 — Unbounded peer-handler tasks**: forwarded writes are admission-bounded on the leader (definite not-applied rejection when full, surfacing as 57P03) and peer RPC connections are bounded. Tests: `forward_admission_bounds_in_flight_work_without_waiting`, `forwarded_write_is_rejected_when_admission_is_full`.
- [x] **P1 — Former leader validates before checking leadership**: leadership is checked before validation on the handler and on the local submit path. Test: `forwarded_write_checks_leadership_before_validation`.
- [x] **P2 — Timing-fragile integration tests**: two-node tests keep their bound listeners (`serve_with_listener`) and wait on observable state with a generous bound instead of released port reservations and 5-second election deadlines.
- [x] **P2 — End-to-end forwarding coverage**: successful integration tests now cover concurrent forwarded writers, a forwarded batch failing as a whole, leader tx allocation, forwarding disabled, and the SQL follower write reading back from the leader.
- [x] Design note updated: `docs/notes/raft-not-leader-forwarding-2026-12-10.md`.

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
  - [x] Lot gate: `make test` green in review round 1 (398 tests: consensus 75, node 72, others 251) after the timing fixes in the review section above; earlier red runs under load 44-66 and their baseline comparison are recorded in `.h2a/REPORT.md` and `.h2a/FIX-CHATGPT-REPORT.md`.
  - [ ] `make check` full pipeline and PR body = this `BRANCH.md`; CI green on the PR (conductor).
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge (conductor).
