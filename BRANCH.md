# feat(raft): durable selection and snapshot-aware startup (ODB-RAFT-09c)

## Objective
Land lot ODB-RAFT-09c of the Raft snapshots design
(`docs/specs/2026-12-16-raft-snapshots-design.md`, section 12): store format
v3 with lazy writing (documents stay v2 until the first snapshot selection,
section 9.2), the B5 selection persist after a successful local build, and
snapshot-aware startup (R1'(a) snapshot decode with header/selection
cross-checks, the R2' transitional cross-check of snapshot `(A, tail)` against
the full-WAL rebuild prefix, R3' orphan reclamation after validation).
Still no purge, no WAL rotation and no transfer: `SnapshotPolicy` stays
`Never`, purge and install stay refused, and the WAL stays full, so R2'
validates the whole retained history exactly as R1 does today.

## Scope / Guardrails
- Scope limited to the paths below. Make-only workflow; branch work in
  worktree `tmp/raft09c` on branch `feat/raft-snapshot-select`, stacked on
  `feat/raft-snapshot-build` (PR #110, lot 09b). Never push, never rebase.
- Commits via `make commit` with selective `git add`; no AI/agent
  attribution (hook + CI).
- Zero Python (no python, python3, or any Python script, in any form).
  All new text in English.
- Clean-room: no pgrust code read. Never touch `.track`.
- Lock order for Rust builds: kiri fleet lock outside, sentbase Rust
  build lock inside, `DOCKER_CONTEXT=kiri` without `BUILDX_BUILDER`;
  one cargo build at a time; `TMPDIR=<worktree>/.h2a/tmp`.
- No new dependency (the 09a codec and `tokio::fs::File` are already in
  the workspace).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/raft/retained_log.rs` (document version
    handling only)
  - `crates/opendb-consensus/src/raft/snapshot.rs`
  - `crates/opendb-consensus/src/raft/fixtures/**` (new golden v3 document)
  - `.h2a/RAFT09C-REPORT.md` (builder report, local only)
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `tools/**`
  - `tests/**`
  - `deploy/**`
  - `packages/**`
  - `admission/**`
  - `.github/**`
  - `.githooks/**`
  - `LICENSE`
  - `plan/**`
  - `spec/**`
  - `rules/**`
  - `docs/**`
  - `crates/opendb-common/**`
  - `crates/opendb-sql/**`
  - `crates/opendb-node/**`
  - `crates/opendb-operator/**`
  - `crates/opendb-storage/**`
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-consensus/src/commit_worker.rs`
  - `crates/opendb-consensus/src/forward.rs`
  - `crates/opendb-consensus/src/write_unit.rs`
  - `crates/opendb-consensus/src/not_leader_retry.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-consensus/src/fixtures/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none beyond the Allowed Paths above
- **Exception process**:
  - Declare exception ID `BR09c-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- No exceptions declared for this lot.

## Plan / Todo (lot-based)
- [ ] **Lot 0 — Baseline & constraints**
  - [ ] Confirm worktree `tmp/raft09c` on `feat/raft-snapshot-select`, stacked on `feat/raft-snapshot-build` (PR #110).
  - [ ] Read `build-common.md`, design sections 3, 4, 5, 7.1, 8.6, 9.2, 12 (09c), 14, 15.
  - [ ] Declare scope boundaries above; no exceptions.
- [ ] **Lot 1 — Store format v3 types and lazy versioned persist**
  - [ ] `SnapshotBase` / `PendingWalRotation` document types; `RAFT_STORE_VERSION_V3 = 3` beside the kept v2 constant (the ODS1 header pin stays 2, so the 09a golden bytes do not move).
  - [ ] `persist()` writes v3 only once a snapshot is selected; v2 documents keep their exact key set (`skip_serializing_if` on the new fields).
- [ ] **Lot 2 — Snapshot-aware startup (R1', R2', R3')**
  - [ ] `validate_persisted_state_matches_wal` accepts a selected snapshot in v3 (still rejects purge markers and a rotation intent), verifies the generation header/trailer, cross-checks header against `current_snapshot` + `snapshot_base` before decoding sections, then fully decodes (R1'(a)).
  - [ ] Transitional cross-check (R2'): the full-WAL rebuild prefix at `L_s` must match the snapshot `(A, tail)`; the recovered replay is snapshot + suffix.
  - [ ] `from_persisted` restores the in-memory generation registry from the selection; orphan reclamation (staging + unselected generations) runs only after validation and publish (R3').
  - [ ] Fail-before-mutation tests in the `round7_*` style: v3 with missing `snapshot_base`, header/selection mismatch, missing generation file — files byte-identical afterwards.
- [ ] **Lot 3 — B5 selection persist in the builder**
  - [ ] After B4 rename + directory sync, persist v3 with `current_snapshot` + `snapshot_base` under the store mutex (re-checking `last_applied` still covers `L_s`), then register the generation and retire the previous file (B5/B6).
  - [ ] Update the 09b assertions that pinned memory-only selection; restart matrix: selected snapshot with full WAL recovers the pre-restart state, crash between B4 and B5 (unselected generation) recovers the old state and reclaims the orphan.
  - [ ] Lazy-v3 proof: a v2 store with snapshots never triggered stays v2 on disk after normal persists.
- [ ] **Lot 4 — Golden v3 fixture**
  - [ ] New golden v3 document under `raft/fixtures/`; decode test pins the selection fields (09a/0.9 golden style).
- [ ] **Lot 5 — Final validation**
  - [ ] `make lint`, `make test`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/feat/raft-snapshot-build..HEAD` (with `SCOPE_RANGE` likewise) — one at a time, fleet lock outside / Rust lock inside.
  - [ ] Small atomic commits via `make commit`; report at `.h2a/RAFT09C-REPORT.md`; `make clean-target`.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
