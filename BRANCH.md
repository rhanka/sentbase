# feat(raft): Not-leader forwarding v2 (ODB-RAFT-08)

## Objective
Implement the approved design `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md`
(forward SQL units to the leader, leader fences Rule P/N, fenced WAL v2 group apply,
bounded unknown-leader retry then 57P03 with leader hint; forwarding test-only until
ODB-RAFT-11).

## Scope / Guardrails
- Scope limited to the paths below. Make-only workflow; branch work in worktree `tmp/raft08v2`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- TMPDIR=<worktree>/.h2a/tmp. Never touch `.track`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `Makefile` (BR08-EX2 targets only)
  - `crates/opendb-node/Cargo.toml` (BR08-EX1 passthrough only)
  - `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md`
  - `crates/opendb-common/src/error.rs`
  - `crates/opendb-sql/src/**`
  - `crates/opendb-storage/src/wal.rs`
  - `crates/opendb-storage/src/wal_writer.rs`
  - `crates/opendb-storage/src/commit_stream.rs`
  - `crates/opendb-storage/tests/wal_golden.rs`
  - `crates/opendb-consensus/src/**`
  - `crates/opendb-node/src/**`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-consensus/Cargo.toml` (exception BR08-EX1 below)
- **Exception process**:
  - Declare exception ID `BR08-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- BR08-EX1: add default-off feature `test-forward-auth` to `crates/opendb-consensus/Cargo.toml` and the passthrough to `crates/opendb-node/Cargo.toml`.
  Reason: design §3.10 requires the fixture authenticator and forward ingress wiring compiled
  only in a separate test build, with the release binary rejecting `OPENDB_TEST_FORWARD_WRITES=on`.
  Impact: one feature flag, no new dependency (`Cargo.lock` unchanged). Rollback: revert the
  feature declaration and its `cfg` gates; default builds never enable it.
- BR08-EX2: add `build-test-forward` / `test-test-forward` Makefile targets (conditional path `Makefile`).
  Reason: the `test-forward-auth` fixture code (forward ingress, leader handler) only compiles
  behind the feature; make-only rules forbid direct cargo, so the feature build needs a target.
  Impact: two additive targets, default `build`/`test` unchanged and still release-safe (feature off).
  Rollback: remove the two targets; no other target changes.
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Design note committed**
  - [x] Commit `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md` first.
  - [x] Declare scope above (incl. BR08-EX1) and write the early report.
- [x] **Lot 1 — Error codes + SQL clock parameter (design §3.6, §3.3)**
  - [x] Typed SQLSTATE errors (40001, 08007, 54000, 22003, 25P01) in `error.rs` + pgwire mapping.
  - [x] `parse_at` / `prepare_at` / engine clock so `now()`, `CURRENT_TIMESTAMP`, `DEFAULT now()` use the captured clock.
  - [ ] Lot gate: `make lint` + `make test` (sql tests pass; full run pending Lot 2 retest).
- [x] **Lot 2 — WAL v2 group frames + raft state v2 (design §3.3–§3.5)**
  - [x] One v2 WAL frame per accepted command; keep v1 frame decoding.
  - [x] `raft-state.json` v2 with `applied_wal_len` + rejection map; v1 migration derives `W`.
  - [x] `base_records` on new commands; checked ID allocation (`Proposal::commit`).
  - [x] Startup R1–R3: validate within `W`, truncate suffix to `W`, reject purge/snapshot/gaps.
  - [ ] Lot gate: `make lint` + `make test` (storage/sql pass; consensus election tests time out under host load >30, rerun at Lot 6).
- [x] **Lot 3 — Leader lane fences Rule P / Rule N (design §3.1–§3.2, §3.8)**
  - [x] `begin_proposal` lane: reserve by `S`, sample `(E,A,W)` under the store mutex, pin the snapshot, release before execution.
  - [x] Rule P via `client_write_many` + `WriteOption::expect_leader((T,L)).with_last_log_id(B)`; `Proposal::commit` stamps checked IDs.
  - [x] Rule N via fresh `get_read_linearizer(ReadIndex)` barrier check.
  - [ ] Lot gate: `make lint` + `make test` (`make test` green at this lot; lint at Lot 6).
- [x] **Lot 4 — Retry policy + forward RPC + production gate (design §3.7, §3.10)**
  - [x] Carry `not_leader_retry` policy (bounded unknown-leader retry, then 57P03 + hint).
  - [x] Forward ingress/client with Hello, budgets, origin binding behind `test-forward-auth`.
  - [x] `OPENDB_FORWARD_WRITES=on` fails startup; test flag rejected in the release binary.
  - [ ] Lot gate: `make lint` + `make test` (feature build green; election tests pending a low-load rerun).
- [x] **Lot 5 — pgwire transaction replay (design §3.6, §3.9)**
  - [x] Follower transaction buffer records SQL + results with the BEGIN clock; COMMIT replays and compares (40001 on change).
  - [x] Session states `I/T/E`, repeated COMMIT warns 25P01, 08007 closes the session.
  - [ ] Lot gate: `make lint` + `make test` (`test-test-forward` green at this lot; default gates at Lot 6).
- [ ] **Lot 6 — Acceptance tests + final validation (design §4)**
  - [ ] Deterministic §4 checks alongside each lot; record unimplemented points in `.h2a/REPORT.md`.
  - [ ] `make lint`, `make test`, `make check-no-python`, `make scope-check`.
  - [ ] PR body = this `BRANCH.md`; owner sign-off; remove `BRANCH.md` in the last commit before merge.
