# feat(raft): durable snapshot selection and snapshot-aware startup (ODB-RAFT-09c, rework)

## Objective
Rework lot ODB-RAFT-09c of the Raft snapshots design
(`docs/specs/2026-12-16-raft-snapshots-design.md`, merged on `main` at
revision r4, section 12 lot 09c rework items 1-4) on top of the reworked
lot 09b (PR #113, `feat/raft-snapshot-build-v2`). The r1 09c build (on
spec r1) is ported and fixed per the cross-family review
(`.h2a/REVIEW-raft09abc-hydrogen.md`, 09c section): store format v3
(section 7.1: `SnapshotBase` with absolute `wal_abs_offset`, `WalBase`,
`PendingWalRotation` with `new_wal_base`, `PendingSnapshotInstall`,
`wal_generation`, all new records `#[serde(deny_unknown_fields)]`, lazy
v3 writing so documents stay byte-identical v2 until the first
selection); B5 durable selection inside the 09b background build
(section 6.3: supersede check, candidate-first persist through a
rename-classified atomic write, publish only on success,
`apply_failed` on an ambiguous post-rename failure, rejection pruning
to indices `> L_s.index`, watchdog assignment under the same lock
hold); snapshot-aware startup (section 8.6: R0' resolves intents in
memory only — in 09c every non-null intent, `wal_base`, or purge
marker fails before mutation; R1'(a) header/selection *and* configured
bootstrap-set cross-checks plus full decode; R1'(b1) transitional
genesis-replay check with no rejection-map lookup at or below `L_s`
and `(A, tail)` + verifier-offset equality at `L_s`; R1'(c) suffix
threading with mandatory disposition agreement in both arms, never
swallowed; R3' single durable persist then orphan reclamation with
exact 20-digit filename parsing). Still no purge, no WAL rotation, no
transfer: `SnapshotPolicy` stays `Never`, purge and install stay
refused, and the WAL stays full. Production behaviour does not change
until a snapshot build is manually triggered in tests.

## Scope / Guardrails
- Scope limited to the paths below. Make-only workflow; branch work in
  worktree `tmp/raft09c` on branch `feat/raft-snapshot-select-v2`, stacked
  on `feat/raft-snapshot-build-v2` (PR #113, lot 09b reworked). Never
  push, never rebase.
- Commits via `make commit` with selective `git add` by name; no AI/agent
  attribution (hook + CI).
- Zero Python (no python, python3, or any Python script, in any form).
  All new text in English.
- Clean-room: no pgrust code read. Never touch `.track`.
- Lock order for Rust builds: kiri fleet lock outside, sentbase Rust
  build lock inside, `DOCKER_CONTEXT=kiri` without `BUILDX_BUILDER`;
  one cargo build at a time; gates run one at a time inside the locks.
- No new dependency (the 09a codec is already in the workspace).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/raft/retained_log.rs`
  - `crates/opendb-consensus/src/raft/snapshot.rs`
  - `crates/opendb-consensus/src/raft/fixtures/**` (new golden v3 document)
  - `crates/opendb-storage/src/wal.rs` (only under exception BR09c-EX1 below)
  - `crates/opendb-consensus/src/root_range.rs` (only if needed for a
    same-root-cause accessor; none planned)
  - `.h2a/RAFT09C-R2-REPORT.md` (builder report, local only)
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
  - `crates/opendb-storage/**` except the single BR09c-EX1 accessor in
    `crates/opendb-storage/src/wal.rs`
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-consensus/src/commit_worker.rs`
  - `crates/opendb-consensus/src/forward.rs`
  - `crates/opendb-consensus/src/write_unit.rs`
  - `crates/opendb-consensus/src/not_leader_retry.rs`
  - `crates/opendb-consensus/src/fixtures/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none beyond the Allowed Paths and BR09c-EX1 above
- **Exception process**:
  - Declare exception ID `BR09c-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- **BR09c-EX1** — `crates/opendb-storage/src/wal.rs`: add a read-only
  `RetainedWalVerifier::offset()` accessor returning the verifier's
  current byte offset. Reason: spec section 12 lot 09c names exactly
  this accessor (R1'(b1) must assert the verifier offset at `L_s`
  equals the persisted absolute boundary `wal_abs_offset`); the
  verifier's `offset` field is private to `opendb-storage`. Impact:
  one additive getter, no behaviour change. Rollback: delete the
  method (callers in `raft.rs` would stop compiling, failing the
  build rather than silently changing behaviour).
- No other exceptions declared for this lot.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft09c` on `feat/raft-snapshot-select-v2`, stacked on `feat/raft-snapshot-build-v2` (PR #113); the branch starts at the 09b rework tip with a clean tree.
  - [x] Read the merged spec r4 whole (sections 6.3 B5/B6, 7.1, 8.6 R0'/R1'(a)(b1)(b2)/R2'/R3', 9.2, 12 lot 09c "As built" + rework items 1-4 + acceptance), the cross-family review 09c section, and the r1 09c build (`49b9977`) as porting source material.
  - [x] Declare scope boundaries above (plus BR09c-EX1); no other exceptions.
- [x] **Lot 1 — Store format v3 types and lazy versioned persist (section 7.1, rework item 4)**
  - [x] `SnapshotBase` (absolute `wal_abs_offset`, no file-relative `snapshot_wal_len`), `WalBase`, `PendingWalRotation { from_wal_len, suffix_len, new_wal_base }`, `PendingSnapshotInstall { meta, snapshot_base, old_wal_len }` — all `#[serde(deny_unknown_fields)]`.
  - [x] Persisted document gains `snapshot_base`, `wal_base`, `wal_generation`, `pending_wal_rotation`, `pending_snapshot_install` (all `#[serde(default, skip_serializing_if = "Option::is_none")]`); `persist()` writes v3 only once a snapshot is selected (`wal_generation` projected to `None` while v2, `Some(1)` in v3); in-memory `wal_generation: u64` defaults to 1.
  - [x] `write_state_file_atomic` extended to report whether the rename already committed (new classified variant; existing callers keep their signature/behaviour).
  - [x] `RetainedWalVerifier::offset()` accessor (BR09c-EX1).
- [x] **Lot 2 — Snapshot-aware startup (R0'/R1'/R2'/R3', rework items 1+3)**
  - [x] R0' in memory: both intents set, any non-null intent, any `wal_base`, `wal_generation` `Some(0)` (any version) / v3 absent or `!= Some(1)`, `last_purged_log_id` set, half-set `(current_snapshot, snapshot_base)`, or a selection in a v1/v2 document all fail before mutation.
  - [x] R1'(a): verify header/trailer, cross-check header against selection *and* against the configured `bootstrap_replica_node_ids`, then full decode.
  - [x] R1'(b1): genesis replay with disposition recomputation but no rejection-map lookup/counting at or below `L_s`; at `L_s` require rebuilt `(A, tail)` == header and verifier `offset()` == `wal_abs_offset`; R1'(c) suffix threading evaluating `group_disposition` against the snapshot replay for every `index > L_s.index` in both prefix arms (`Ok`/`Err`), failing startup on any disagreement (applied-vs-rejected flip or differing reason, index in the message); final rejection equality over the suffix key set only.
  - [x] R2' truncate to the verified length; R3' publish, then orphan reclamation (staging + unselected generations) with strict `snapshot-` + 20 ASCII digits + `.odsn[.tmp]` parsing; selected generation never reclaimed; registry restored from the persisted selection.
- [x] **Lot 3 — B5 durable selection in the background build (rework item 2)**
  - [x] Supersede check against the persisted selection (`current_snapshot.last_log_id < L_s`, `last_purged_log_id < L_s`, `last_applied >= L_s` full-ID); loser unlinked unless it is the selected generation's path, no completed slot, no error.
  - [x] Candidate-first persist: build the v3 candidate document (selection + pruned rejections to indices `> L_s.index` by exact `log_id_key` removal) and write it classified *before* mutating memory; on `Ok` swap into memory under the same lock hold (registration, completed slot, watchdog assignment); on a provably pre-rename failure discard (memory untouched, build counted failed); on an ambiguous post-rename failure set `apply_failed = true`.
  - [x] The synchronous section 6.4 fallback shares the same B5.
- [x] **Lot 4 — Golden fixture and tests (section 12 acceptance)**
  - [x] `raft-state-v3.json` golden: `wal_abs_offset` rename + `"wal_generation": 1`, no `wal_base`/`pending_snapshot_install` key; decode test pins the selection fields; v2 documents carry no v3-only key after normal persists.
  - [x] Update the 09b assertions that pinned memory-only selection to durable selection.
  - [x] Restart matrix: selected + full WAL recovers pre-restart state (asserting `applied_semantic_snapshot()`); crash between B4/B5 (unselected generation) recovers old state and reclaims the orphan.
  - [x] Fail-before-mutation (byte-identical files): v3 missing `snapshot_base`, header/selection mismatch, missing generation, wrong-cluster header, `(A, tail)`/boundary-offset mismatch at `L_s`, suffix disposition divergence in both prefix arms, v2-with-selection, `(None, Some(base))`, non-null intents, `wal_base`, `last_purged_log_id`, `wal_generation` `Some(0)`/`Some(2)`.
  - [x] Rejected entry inside the snapshotted prefix (pruned at B5) restarts cleanly; hand-restored unpruned key at or below `L_s` fails the suffix count; snapshot followed by applied *and* rejected suffix entries recovers `applied_semantic_snapshot()`.
  - [x] Injected pre-rename persist failure leaves memory+disk on the old selection with apply green; injected post-rename failure sets `apply_failed`. Existing R1-R3 and round5/6/7/10 migration tests unchanged.
- [x] **Lot 5 — Final validation**
  - [x] `make lint`, `make test`, `make check`, `make scope-check SCOPE_RANGE=origin/feat/raft-snapshot-build-v2..HEAD`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/feat/raft-snapshot-build-v2..HEAD` — one at a time, inside the locks. Known load flakes (`install_snapshot_*` timing, root_range replicate tests) rerun once and noted, not edited.
  - [x] Small atomic commits via `make commit` (stage by name); report at `.h2a/RAFT09C-R2-REPORT.md`; `make clean-target`.
- [x] **Lot 6 — Cross-family review r2 fixes**
  - [x] P1: B5 refuses under the store lock before building its candidate when `apply_failed` is set (build slot cleared for background builds, `snapshot_last_error` recorded); `try_create_snapshot_builder(false)` refuses before spawning in case 3 (watchdog request consumed, `snapshot_last_error` recorded, no build failure counted), so neither a later trigger nor an in-flight build can write `raft-state.json` on a frozen store.
  - [x] P2: `SnapshotBuildOutcome::Selected(Option<SnapshotFile>)` — background B5 no longer lends a generation it would drop at once; only the synchronous section 6.4 caller lends under the B5 lock hold.
  - [x] P2: `malformed_selection_documents_fail_before_mutation` gains the both-intents-set case and the v2 `wal_generation: 0` case; new `trigger_after_apply_failure_leaves_state_file_byte_identical` pins the P1 lockout in both phases (in-flight B5 refusal, then pre-spawn refusal) by byte-identical `raft-state.json`.
  - [x] Final validation rerun inside the locks (see the r2 fixes section of `.h2a/RAFT09C-R2-REPORT.md`); known load flakes rerun once and noted, not edited.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
