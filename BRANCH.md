# Feat: ODB-RAFT-11f — Latch file and strict startup classification

## Objective
Implement lot 11f of ODB-RAFT-11 (`docs/specs/2026-12-19-raft-peer-mtls-design.md`, r5): the enforcement latch file `peer-tls-enforced.json` with crash-boundary durability (temp, `sync_all`, rename, directory sync), and the full §10.6 startup classification matrix including every `strict` row, exercised through an internal harness. `strict` startup itself stays refused at the node level until lot 11g lifts the refusal; no live cutover (11g), no k8s (11j).

## Scope / Guardrails
- Scope limited strictly to lot 11f (no live cutover/fleet state 11g, no snapshot production path 11h, no forwarding 11i, no k8s/stager 11j).
- Zero new dependencies; no `Cargo.toml` / `Cargo.lock` / `Makefile` changes.
- Make-only workflow; branch work in worktree `tmp/raft11f`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Clean-room: never read pgrust code. Never read `.env` files or `~/.kube/config`; never touch the real kube context.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `.h2a/RAFT11F-REPORT.md`
  - `crates/opendb-consensus/src/peer_tls.rs`
  - `crates/opendb-consensus/src/root_range.rs`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `crates/opendb-node/**`
  - `crates/opendb-operator/**`
  - `crates/opendb-consensus/src/raft.rs`
  - `deploy/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - None expected.
- **Exception process**:
  - Declare exception ID `BR11f-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- `deferred`: Wiring the §10.6 `strict` classification into `opendb-node` startup (`crates/opendb-node/src/peer_tls_config.rs`, `main.rs`, `config.rs`) and lifting the `strict` refusal: those files are outside the 11f file list (`peer_tls.rs`, `root_range.rs`, internal harness) and belong to lot 11g, which "lifts the `strict` refusal". 11f delivers the classification, latch write and crash-boundary harness as library + internal harness only.
- `deferred`: Live cutover, quiescence barrier, evidence and fleet state (`§10.3`/`§10.4`): lot 11g.
- `note`: `strict` startup remains refused at the node level in 11f per the lot table ("`strict` startup stays refused"); the §10.6 `strict` rows are implemented and proven through the internal harness (`evaluate_startup_classification` + `RootRange::classify_startup_11f`).

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11f` on branch `feat/raft-peer-tls-latch` from `origin/main` (lots 11a-11e).
  - [x] Declare scope boundaries in `BRANCH.md` and run `make scope-check`.
- [x] **Lot 1 — Latch file type and durable write (`peer_tls.rs`)**
  - [x] `PeerEnforcedLatchFile` (`{enforced, cluster, node_id, enforcement_epoch, enforced_at_unix_ms, fleet}`) with strict decoding.
  - [x] `write_peer_enforced_latch_durable` (temp, `sync_all`, rename, directory sync) with injectable crash-boundary fault hook; both disk images (entry present, entry absent) at every boundary.
  - [x] `read_and_validate_latch_file` (strict decode, size cap, regular-file check, cluster/node match).
- [x] **Lot 2 — Full §10.6 classification (`peer_tls.rs`)**
  - [x] `PeerTlsEnforceMode` (`confirmed`/`immediate`), `StartupDecision11f` strict variants, `evaluate_startup_classification` covering every row and column of §10.6 (11c evaluator kept for compatibility).
  - [x] Strict rows: fresh (identity then latch, unbound until durable), identity-only (latch), identity+latch no raft state (enforcing empty node), raft state no identity (refuse unless `immediate`), raft state + identity (phase 2 / immediate), raft state + identity + latch (enforcing), latch-without-identity / bad files / foreign cluster or node (refuse, no mutation).
- [x] **Lot 3 — Internal harness (`root_range.rs`)**
  - [x] `RootRange::classify_startup_11f`: classify, apply decision durably, re-establish latch durability before bind; refuses to bind without a durable latch on fresh and `immediate` paths.
  - [x] `StartupBinding11f` reporting `bound_enforcing`/`durable_latch` and the latch record.
- [x] **Lot 4 — Acceptance tests**
  - [x] Both disk images at every boundary of the latch write, of the identity write and of directory creation; each boundary proven to classify correctly on restart.
  - [x] Every row and column of §10.6, each with no mutation on refusal (directory tree compared before/after: names, sizes, contents).
  - [x] Fresh and `immediate` never bind without a durable latch.
- [x] **Lot 5 — Final validation**
  - [x] `make lint`
  - [x] `make test`
  - [x] `make test-test-forward` (load flakes in untouched pre-existing raft tests, rerun and noted)
  - [x] `make check`
  - [x] `make scope-check` (inside every commit)
  - [x] `make check-no-python`
  - [x] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [x] Write `.h2a/RAFT11F-REPORT.md`
  - [x] `make clean-target` — run at end of session (freed 76 GB → 89 GB)

## Review r1 fixes (Gemini Helium review `.h2a/REVIEW-raft11f-helium.md`, verdict CHANGES)
- [x] P1-1: `data_dir` fsynced unconditionally in both durable writers; `data_dir.parent()` fsynced when `data_dir` itself was created (commit "fix(consensus): fsync data_dir unconditionally in the 11f durable writers").
- [x] P2-1: latch install uses atomic `hard_link` + unlink on Unix (no TOCTOU overwrite window).
- [x] P2-5: redundant `.exists()` pre-check before `write_peer_identity_durable` removed from `classify_startup_11f`.
- [x] P1-3: `expected_cluster` presence and DNS-1123 validity validated inside `evaluate_startup_classification` before any `Ok` row for every non-`off` mode (§7); refusal now precedes `cleanup_stale_peer_temp_files` and any write (commit "fix(consensus): validate expected_cluster before any Ok classification row").
- [x] P1-4: `#[serde(deny_unknown_fields)]` on `PeerFleetState` (with `Unconfirmed` declared as an empty struct variant so serde's internally-tagged unit visitor cannot ignore extra keys) and on the new `PeerMembershipRecord`/`PeerMemberAddress`; `Confirmed.membership` aligned with §10.4 now — the whole stored membership record (`PeerMembershipRecord { log_id, voter_sets, learners, addresses }`), the exact type lot 11g must write (commit "feat(consensus): strict fleet-state decoding and §10.4 membership record").
- [x] P2-2: `generate_enforcement_epoch` draws 256 bits from the OS CSPRNG (`getrandom(2)` via the direct `libc` dependency) instead of SipHash over predictable inputs.
- [x] P2-3: `validate_latch_record` doc corrected (no wall-clock claim on `enforced_at_unix_ms`); empty `confirmed` membership and empty `suspended.regression_id` now refused.
- [x] P1-2: crash-boundary harness extended — entry-absent image at `AfterRename` (separate crash-then-restart invocation instead of the inline re-establish), directory-creation crash points (`LatchWriteCrashPoint::AfterDirCreate`, `IdentityWriteCrashPoint::AfterDirCreate/AfterTempCreate/AfterTempWrite/AfterTempSync/AfterInstall/AfterRootRangeSync`), failed directory syncs that keep the node unbound (`DirSyncFailure::{FailRootRangeSync,FailDataDirSync,FailParentSync}`), crash injection inside `write_peer_identity_durable` itself (via `write_peer_identity_durable_with_crash`, not hand-built files). Per-thread `DurabilityStep` log (`#[cfg(test)]` hooks) lets each test assert exactly which steps ran before the crash. Mutation-verified: removing the unconditional `data_dir` sync failed 2 tests; removing the temp-file `sync_all` failed 1 test — both reverted, suite green.
- [x] P1-5: no-mutation coverage for EVERY refusal row of §10.6 through `RootRange::classify_startup_11f` — new test `every_refusal_row_mutates_nothing_through_the_harness` covers rows 3, 4, 6 (off/permissive/strict arms as applicable) and every row-7 variant (latch-without-identity, malformed/oversized/non-regular/symlink identity or latch, foreign cluster, foreign node, `enforced=false`, bad `enforcement_epoch`). `snapshot_tree` hardened: uses `symlink_metadata` (never follows symlinks), propagates every read error (no `unwrap_or_default`), and fails on a missing root so a missing directory cannot be confused with an empty created one.
- [x] P2-4: `assert!(c.bind_requires_durable_latch)` added to `section_10_6_row_raft_state_identity_and_latch_all_columns`; the remaining row-7 assertion-strength gaps (symlink/oversized/non-regular/foreign/enforced=false/bad-epoch through `classify`) are covered by the new P1-5 harness test above, which drives every variant through `classify_startup_11f` in all mode/enforce columns and compares the tree before/after.

## Review r2 fixes (Helium round-2 review `.h2a/REVIEW-raft11f-helium-r2.md`, verdict CHANGES)
- [x] P1-1 (remaining): `data_dir.parent()` fsynced UNCONDITIONALLY in `write_peer_identity_durable_with_crash`, `write_peer_enforced_latch_durable` and `reestablish_latch_durability` — no longer gated on `created_data_dir`, so a previous attempt that crashed after `create_dir_all` created `data_dir` and before syncing the parent is covered on restart. Single-component relative `data_dir` paths (whose `Path::parent()` is the empty, unopenable path) are skipped via the shared `data_dir_parent_to_sync` helper. Regression coverage extended in `restart_after_dir_create_crash_still_syncs_data_dir` (parent sync asserted on restart for both writers and for `reestablish_latch_durability`, plus the empty-parent guard cases).
- [x] P1-A: the latch file no longer reuses the 4 KiB identity limit. New `MAX_PEER_ENFORCED_FILE_LEN = 256 KiB`, sized for a full §10.4 joint membership with Kubernetes FQDN addresses (~105 bytes/member pretty-printed; a two-set 25+25 joint configuration plus 25 learners lands near 12 KB — already over 4 KiB; 256 KiB covers ~2500 such members, ~30x the realistic maximum, and still bounds the classification read). Used on read in `inspect_startup_dir` and `read_and_validate_latch_file`, and enforced on write in `write_peer_enforced_latch_durable` (oversized payloads refused before anything is written). Boundary tests in `latch_file_size_cap_boundaries`: at-cap accepted on read, one byte over refused on read, oversized refused on write with no temp file and no entry left, and a full joint FQDN membership over 4 KiB round-trips.
- [x] P1-B: `validate_latch_record` now enforces the §10.4 whole-record invariants for `Confirmed` via the new `validate_confirmed_membership`: canonical `log_id` (`"<term>:<node>:<index>"` with u64 parts, no leading zeros, matching `format_snapshot_log_id`); non-empty addresses covering every voter and learner with non-empty address strings and no orphan entries; no duplicate `node_id` within `addresses`, `learners` or a single voter set, and no node both voter and learner (a node MAY appear in several voter sets — that is a joint configuration, which §10.4 requires the record to carry); canonical sorted order enforced on write and checked on read (`voter_sets` sorted, each set sorted, `learners` sorted, `addresses` sorted by `node_id`) so whole-record equality is order-independent; and the membership contains `latch.node_id`. Negative tests for each invariant in `confirmed_membership_invariant_refusals` (each refused by `validate_latch_record`, on read, and by the durable writer with nothing written), plus `peer_member_address_denies_unknown_fields` for an unknown field inside a `PeerMemberAddress`. Hygiene: stale "4 x 16 hex chars" assertion message corrected to "32 random bytes = 64 hex chars = 256 bits".
- [x] Gates after r2 fixes: `make lint`, `make test`, `make test-test-forward`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD` — all pass. Load flakes in untouched tests, rerun once and noted: `raft::tests::install_election_pause_starts_at_gate_acquisition_and_restores_on_error` + `raft::tests::receiver_idle_timeout_abandons_staging_and_gate_toggle_applies` (raft.rs, `make test` first run) and `pgwire::tests::round_7_simple_copy_propagates_deadline_across_sync_and_dispatch` + `pgwire::tests::round_6_lagging_follower_parse_bind_describe_copy_expire_and_recover` (opendb-sql, `make test-test-forward` first run) — all four pass on rerun and on the subsequent full runs.
