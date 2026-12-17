# feat(raft): purge, WAL rotation, floor semantics (ODB-RAFT-09d)

## Objective
Build lot ODB-RAFT-09d of `docs/specs/2026-12-16-raft-snapshots-design.md`
(r4, section 12 lot 09d; sections 2.5/S-8, 7.1-7.3, 8.5, 8.6 R0'(b)/R1'(b2))
based on `origin/main` after lots 09a–09c: real
`RaftLogStorage::purge` (P1-P3, candidate-first persist, exact-key rejection
pruning, no configuration gate — Rule S-8: no peer/policy/transient `Err`
reaches openraft from purge), WAL rotation W1-W4 decoupled from the purge
argument and due on `wal_unrotated > 0` (`wal_base`, `wal_generation`, W4
any-failure `apply_failed`), R0' resolution of `pending_wal_rotation`, R1'(b2)
strict-stream middle validation, R3' single persist, `PublishedPrefix` /
`SemanticAppendSnapshot` watermarks `(wal_generation, wal_len)` with every
consumer made pair-aware, four-branch `wait_for_applied` floors, S1 redelivery
across the purge point, and `try_get_log_entries` boundaries. Policy stays
`Never`; no transfer/install (09e). Rotation is attempted after each B5
selection, after each P2, and after R3' at startup, per section 7.2 P3.

## Scope / Guardrails
- Scope limited to the paths below. Make-only workflow; worktree
  `tmp/raft09d` on branch `feat/raft-snapshot-purge-v2` (PR #117). Never push, never rebase.
- Commits via `make commit SCOPE_RANGE=origin/main...HEAD`
  with selective `git add` by name; no AI attribution.
- ZERO PYTHON (no python, python3, or any Python script, in any form).
  Node or shell only.
- Clean-room: no pgrust code read. Never touch `.track`.
- Gates one at a time inside the locks
  (`DOCKER_CONTEXT=kiri COMPOSE_PARALLEL_LIMIT=1`, unset `BUILDX_BUILDER`,
  fleet lock outside, rust-build lock inside), one cargo build at a time.
- No new dependency.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft.rs` (purge, rotation, startup
    R0'/R1'/R3', floors, watermarks, tests — including minimal updates to
    09c tests whose assertions encode pre-09d no-rotation behaviour:
    `lazy_v3_store_stays_v2_until_first_selection` generation/`wal_base`
    assertions, standalone-`replay()` assertions after a rotated restart,
    and `malformed_selection_documents_fail_before_mutation` cases that
    09d makes valid (`wal_generation = 2`, consistent `wal_base`,
    consistent rotation intent, purge marker) — those cases are reworked
    to still-invalid variants of the same fields so the
    fail-before-mutation intent is preserved)
  - `crates/opendb-consensus/src/raft/retained_log.rs` (prefix-drop)
  - `crates/opendb-consensus/src/raft/snapshot.rs` (declared by the lot;
    touch only if a helper is needed)
  - `crates/opendb-consensus/src/root_range.rs` (watermark pair in
    `SemanticAppendSnapshot::sql_state`, `cached_applied_projection` pair
    key, `replay_with_wal_len` pair return, `wal_watermark()`,
    snapshot+suffix `load_semantic_snapshot_from_wal`,
    `begin_proposal_until` pair loop, test-fixture purge forwarding)
  - `crates/opendb-storage/src/wal.rs` (suffix copy/rename helpers,
    start-at-offset `RetainedWalVerifier`, bounded strict-stream reader,
    fence-presence check)
  - `crates/opendb-node/src/database.rs` (watermark pair +
    `append_guarded_sequenced` and `append_sequenced` guard reorders, plus their tests)
  - `.h2a/RAFT09D-REPORT.md` (builder report)
  - `.h2a/RAFT09D-FIX1-REPORT.md` (review fixes and validation)
- **Audit-declared conditional paths** (grep audit completed before any
  edit; touch only a compile-forced one-line fix, and only in the shape
  the audit names):
  - `crates/opendb-node/src/pgwire.rs` — audit result: `wal_byte_len()`
    polls and `replay_with_wal_len().1` equality in tests run without
    rotation (policy `Never`, no snapshot trigger), so the pair return
    type compiles unchanged; no edit planned.
  - `crates/opendb-consensus/src/commit_worker.rs` — audit result: its
    `commit_semantic_append_snapshot(snapshot, wal_len)` call keeps its
    signature (generation travels inside the snapshot); standalone-mode
    `replay()` tests are unaffected; no edit planned.
  - `crates/opendb-node/src/health.rs` — audit result: `/status` exposes
    WAL health only in this lot (snapshot observability is 09f); the
    rotation alarm state lives in the store (`rotation_failures` /
    last error) and is asserted there; no edit planned.
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`, `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`,
    `tools/**`, `tests/**`, `deploy/**`, `packages/**`, `admission/**`,
    `.github/**`, `.githooks/**`, `LICENSE`, `plan/**`, `spec/**`,
    `rules/**`, `docs/**`, `crates/opendb-common/**`,
    `crates/opendb-sql/**`, `crates/opendb-operator/**`,
    `crates/opendb-consensus/src/lib.rs`,
    `crates/opendb-consensus/src/forward.rs`,
    `crates/opendb-consensus/src/write_unit.rs`,
    `crates/opendb-consensus/src/not_leader_retry.rs`,
    `crates/opendb-consensus/src/fixtures/**`,
    `crates/opendb-node/src/**` except `database.rs` above,
    `.track/**`
- **Conditional Paths**: audit-declared `pgwire.rs` / `commit_worker.rs` /
  `health.rs` above, documentation only unless a compile error forces
  the named minimal fix (then record it here before touching).
- **Exception process**:
  - Declare exception ID `BR09d-EXn` in `## Feedback Loop` before
    touching any conditional/forbidden path.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- No exceptions declared for this lot.

## Plan / Todo (lot-based)
- [ ] **Storage helpers** — wal.rs: start-at-offset verifier, strict-stream
  reader (headers/CRCs/count/monotonic tail), suffix copy + rename-over
  helpers under the durable-len lock, fence-presence check.
- [ ] **Watermark types** — `PublishedPrefix` gains `wal_generation`,
  `base_log_id`, `base_records`; `SemanticAppendSnapshot` gains
  `wal_generation`, `sql_state()` returns the pair;
  `cached_applied_projection` and `replay_with_wal_len` take/return the
  pair; `wal_watermark()` beside `wal_byte_len()`;
  `load_semantic_snapshot_from_wal` starts from the selected snapshot
  replay and applies post-snapshot suffix records.
- [ ] **Purge + rotation** — RetainedLog prefix-drop; purge P1-P3
  (candidate-first, exact-key pruning, rotation after P2 never returned);
  rotation W1-W4 with alarms, W4 any-failure `apply_failed`, test
  persist-failure injection.
- [ ] **Startup** — R0'(b) in-memory resolution, R1'(b1)/(b2) split on
  genesis availability, R2' suffix truncate, R3' single persist +
  `.rotate.tmp` reclaim + due-rotation attempt.
- [ ] **Floors + database** — four-branch `wait_for_applied` with the
  index re-check; `database.rs` pair watermarks (`(0,0)` invalid) and
  `append_guarded_sequenced` reorder; `begin_proposal_until` pair loop.
- [ ] **Tests + gates** — every 09d acceptance item; gates one at a time
  inside the locks; report; `make clean-target`.

## Hydrogen review follow-up
- [x] R1'(b2) checks every retained snapshot boundary ID. Exercise a blank
  boundary, a retained rejection with its key pruned and both purge points.
- [x] Verify W4 rejects apply in both closing failure modes and preserves
  the nonempty WAL suffix byte for byte through restart.
- [x] Validate R0'(b) intent version, selection, base and span before choosing either WAL length.
- [x] Retry dropped manual snapshot requests in multi-cycle 09d tests only. Keep single-trigger forwarder coverage.
- [x] Exercise the proposal retry with a real length alias and both failure fences after purge and rotation.
- [x] Retry Raft replay on WAL replacement and refuse unreserved writes before durable tail replay.
