# Feat: ODB-RAFT-09f-2 snapshot arming, watchdog, observability and ODB-RAFT-18 residuals

## Objective
Build sub-lot 09f-2 of `docs/specs/2026-12-16-raft-snapshots-design.md` (r5c): activate the final §10.1 AND on `snapshot_build_enabled()`, arm `SnapshotPolicy::LogsSinceLast` and the §6.1 byte watchdog from configuration, enforce `OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES`, expose the §10.3 observability surface (`snapshot_build_failures`, `snapshot.lastError`, `snapshotCluster.latchError`, both `/status` blocks, perf counters, tracing), run the end-to-end Admission and release-binary gate matrix, and document the upgrade runbook. Fold in Track item ODB-RAFT-18 (the 09f-1 r2 review residuals): a distinct latchError operator signal with logging and backoff on a persistent latch write fault, the fallback JSON probe restricted to EOF, real-listener tests for a higher-vote refusal through `full_snapshot` and a permitted peer through the `full_snapshot` fallback, and a bounded `observed_age_ms` assertion.

## Scope / Guardrails
- Scope limited to ODB-RAFT-09f-2 and ODB-RAFT-18 per `docs/specs/2026-12-16-raft-snapshots-design.md` §12 "09f — Finalization and enablement (D-9/D-10)" items tagged [09f-2].
- Make-only workflow; branch work in worktree `tmp/raft09f2` on `feat/raft-snapshot-enable`.
- Commits via `export DOCKER_CONTEXT=kiri; make commit MSG="..."`; selective `git add`; no AI/agent attribution (hook + CI).
- Zero Python. Clean-room (never read pgrust). Never touch the real kube context. All new text in English.
- Do not rebase, do not push.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/raft/retained_log.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/src/health.rs`
  - `crates/opendb-node/src/database.rs`
  - `docs/roadmap/raft-snapshots-upgrade-runbook.md`
  - `.h2a/RAFT09F2-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `docs/specs/2026-12-16-raft-snapshots-design.md`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Cargo.toml` (workspace root and `crates/opendb-consensus/Cargo.toml`)
  - `Cargo.lock` (only the one-line `opendb-consensus` dependency-list edge from BR09f-EX1)
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-common/src/perf_timing.rs`
- **Exception process**:
  - Declare exception ID `BR09f-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- **Exceptions declared**:
  - `BR09f-EX1` — `crates/opendb-consensus/Cargo.toml` + the one-line `Cargo.lock` edge: add `tracing.workspace = true` to `[dependencies]`. Reason: spec §10.3 mandates "Structured `tracing` events at every crash-point transition" and ODB-RAFT-18 P2-N1 requires a `latchError` operator log signal; `opendb-consensus` currently has no logging facility and `tracing` is already a workspace dependency (root `Cargo.toml`, used by `opendb-node`) already present in `Cargo.lock`, so this adds no new crate to the dependency graph — it only wires an existing workspace dependency into the consensus crate, mirroring how `opendb-node` declares it. Impact: additive dependency edge only; the `Cargo.lock` diff is exactly one line (`"tracing"` in the `opendb-consensus` package dependency list), no version change, no new package entry. Rollback: remove the one line and the `tracing::` call sites.

## Plan / Todo (lot-based)
- [ ] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft09f2` on `feat/raft-snapshot-enable` at `origin/main` (`c34f58c`), 09f-1 merged.
  - [x] Read the spec (§6.1-§6.3, §9.2, §10.1-§10.3, §12 09f, §14 D-3/D-9/D-10) and the merged 09f-1 code.
  - [x] Create `BRANCH.md` declaring Allowed / Forbidden / Conditional paths.
- [x] **Lot 1 — ODB-RAFT-18 residuals**
  - [x] Distinct `latchError` operator signal: tracing log line on set/clear, and unknown-style backoff on a persistent latch write fault in `next_prober_sleep_duration`.
  - [x] Restrict the `full_snapshot` fallback JSON probe to EOF / connection-reset header-ack errors only.
  - [x] Real-listener tests: higher-vote refusal through `full_snapshot` leaves D-3 empty; permitted peer through the `full_snapshot` fallback leaves D-3 empty.
  - [x] Replace the exact `observed_age_ms == 35_000` assertions with bounded ones.
  - [ ] Lot gate: `make lint` + `make test` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`. (consensus suite: 189 passed; full `make test` and `make lint` run at Lot 5)
- [x] **Lot 2 — Final AND, policy arming and byte watchdog**
  - [x] Activate the final §10.1 AND on `snapshot_build_enabled()` at Case 3, `full_snapshot` and `has_watchdog_pending()`.
  - [x] Arm `SnapshotPolicy::LogsSinceLast(log_threshold)` from `SnapshotConfig` when the operator arm is on.
  - [x] Arm the byte watchdog: set `snapshot_byte_threshold` from config, edge-triggered flag setting in `apply()`, B5 re-arm, failure re-arm one threshold past the failure point, Case 3 preservation while inactive, activation pending-request reconstruction.
  - [x] Enforce `OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES` in Case 3 preflight (UNVERIFIED-6 decision recorded).
  - [x] Lot gate: `make lint` + `make test`. (`make test`: 189 consensus + 338 node + all others green; `make test-test-forward`: 196 consensus green)
- [x] **Lot 3 — Observability**
  - [x] `snapshot_build_failures`, `snapshot.lastError`, build/rotation state accessors on the harness/`RootRange`.
  - [x] `/status` `snapshot` and `snapshotCluster` blocks (distinct `latchError`) in `health.rs`, wired from `main.rs`.
  - [x] Perf counters (`raft.snapshot.*`) and tracing events for finalize, suppress, resume, B4/B5, P2, W3/W4, I2/I4.
  - [x] Lot gate: `make lint` + `make test` + `make test-node`. (`make test`: 189 consensus + 338 node + all others green)
- [x] **Lot 4 — Acceptance tests**
  - [x] Full gate matrix over both switches (shipping refuses before bind; fixture cells) — `snapshot_gate_matrix_refuses_all_switches_in_shipping_build` + `snapshot_gate_matrix_in_fixture_build` in `config.rs`.
  - [x] Single-node self-finalizing run producing periodic snapshots and bounded files without manual triggers — `single_node_self_finalizes_and_builds_periodic_snapshots_09f2`.
  - [x] Watchdog cases — `watchdog_fires_once_on_large_entry_and_does_not_refire_while_building_09f2`, `watchdog_refires_only_after_another_threshold_following_failure_09f2`, `watchdog_crossing_during_completed_slot_drain_spawns_next_build_09f2`, `watchdog_crossing_covered_by_inflight_b5_spawns_no_redundant_rebuild_09f2`.
  - [x] 3-node mixed cluster building once the last voter is flipped capable (gate setters: `three_node_mixed_cluster_blocks_until_third_voter_advertises_one_then_activates_09f2`; rolling restart: `three_node_mixed_cluster_rolling_restart_activates_builds_09f2`).
  - [x] New leader building from its own latch (`new_leader_builds_from_its_own_latch_09f2`); voter restarted without its latch re-deriving finalization (`voter_restarted_without_latch_re_derives_finalization_09f2`).
  - [x] Suppression on an explicit refusal (`live_suppression_on_explicit_refusal_after_finalization_09f2`) plus four negative tests (`d3_suppression_classifier_positive_and_four_negatives`, `d3_suppression_real_listener_negatives_never_set_flag`).
  - [x] `/status` golden JSON (`status_snapshot_blocks_golden_json_09f2`); startup refusal of invalid knobs before any bind (`snapshot_config_rejects_invalid_knobs_before_bind` in `config.rs`).
  - [x] Lot gate: `make test-test-forward` (206 consensus green) + `make test-node` (338 node green).
- [ ] **Lot 5 — Runbook and final validation**
  - [ ] Upgrade runbook at `docs/roadmap/raft-snapshots-upgrade-runbook.md` (both phases, status checks, no-force rule, latch backup/reset).
  - [ ] Serialized locked gates: `make lint`, `make test`, `make test-test-forward`, `make test-node`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [ ] Write `.h2a/RAFT09F2-REPORT.md`, copy to `/home/antoinefa/src/sentbase/tmp/packets/RAFT09F2-REPORT.md`.
  - [ ] Run `make clean-target`.
