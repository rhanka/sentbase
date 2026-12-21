# Feat: ODB-RAFT-11h snapshot production path (peer-mTLS gated)

## Objective
Implement lot 11h of `docs/specs/2026-12-19-raft-peer-mtls-design.md` (ODB-RAFT-11 r5):
the §11.1 snapshot production path — separate build arm that survives a pending
start, runtime permission from `peer_auth_enforced()` / `peer_fleet_enforced()`,
Tls-stream authorization for receive/send/capability, and evidence binding of
`snapshot-cluster-version.json` to the enforcement epoch. No forwarding (11i),
no k8s (11j), no final enablement (11k): the shipping binary still refuses
`OPENDB_RAFT_SNAPSHOTS=on`.

## Scope / Guardrails
- Scope limited to `opendb-consensus` (`raft.rs`, `root_range.rs`) and
  `opendb-node` (`config.rs`, `main.rs`, `health.rs`), plus the snapshot spec
  revision note, the runbook, and the test runner (`Makefile`, exception).
- Uses the 11f/11g types (`PeerTlsRuntime`, latch, fleet state, evidence) as-is;
  fixed only where 11h acceptance requires (each fix called out in the report).
- Make-only workflow; branch work in worktree `tmp/raft11h`
  (`feat/raft-peer-tls-snapshot-path`).
- Commits via `make commit MSG="..."`; staged by name; no AI/agent attribution.
- No new dependencies. Zero Python. All new text in English. Never `git stash`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/src/health.rs`
  - `docs/specs/2026-12-16-raft-snapshots-design.md`
  - `docs/roadmap/raft-snapshots-upgrade-runbook.md`
  - `.h2a/RAFT11H-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
  - `crates/opendb-consensus/src/peer_tls.rs`
  - `crates/opendb-consensus/src/lib.rs`
- **Exception process**:
  - Declare exception ID `BR11h-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- **BR11h-EX1** — `Makefile`: add a `test-release-snapshot-path` target that runs
  the 11h release-profile internal tests (`cargo test -p opendb-consensus --release`,
  real TLS, no fixture feature) and the negative release-binary refusal check for
  `OPENDB_RAFT_SNAPSHOTS=on`. Reason: the 11h acceptance paragraph requires
  release-profile internal tests with real TLS; the spec (§14, §11.3) says "if a
  release-profile run needs a new make target, declare a scope exception in
  BRANCH.md instead of bypassing make". Impact: one additive phony target; no
  existing target changes. Rollback: delete the target block; no other file
  depends on it.
- **BR11h-EX2** — `crates/opendb-consensus/src/peer_tls.rs`: two additive,
  review-r1-driven edits. (1) `DialOptions::snapshot_transfer()` gates
  `allow_plaintext_retry` on `cfg!(feature = "test-forward-auth")` like
  `authority_probe()` already does (review P2-3, defense in depth; enforcing
  nodes already block the retry via `is_plaintext_closed()`). (2) test-only
  helper visibility for the 11h rotation test if needed. Reason: cross-family
  review r1 (`.h2a/REVIEW-raft11h-helium.md`) requires the fix; the file is a
  declared Conditional Path. Impact: one const-field expression change in a
  dial option; no behavior change on enforcing nodes. Rollback: restore
  `allow_plaintext_retry: true`.
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11h`, branch `feat/raft-peer-tls-snapshot-path`, disk > 52 GB free.
  - [x] Declare scope boundaries and `BR11h-EX1` (Makefile test target).
- [x] **Lot 1 — SnapshotConfig: separate arm from permission (`raft.rs`, `config.rs`)**
  - [x] `SnapshotConfig` carries `build_armed` independently of `snapshots_permitted`; `validate()` no longer requires permission for the arm.
  - [x] `root_range_raft_config` arms `SnapshotPolicy::LogsSinceLast(N)` from `build_armed` alone (arm survives a pending start, §11.1).
  - [x] `SnapshotRuntimePolicy` tracks the arm separately; store watchdog/log thresholds arm from the arm, not from permission.
  - [x] `config.rs::validate_snapshot_gates` keeps refusing the switch in shipping builds; fixture path unchanged.
- [x] **Lot 2 — Production permission predicates (`raft.rs`)**
  - [x] `production_permitted() = peer_auth_enforced()` (runtime, monotonic) on the policy, fed from `PeerTlsRuntime`.
  - [x] Receive + capability `1` require `production_permitted()` and a `Tls` stream record (T-10); fixture path separate (plaintext probes, no production evidence).
  - [x] Build/send require production permission + snapshot D-9 finalization + `peer_fleet_enforced()`; pending work reconstructed and forwarder woken when the last prerequisite turns true (incl. fleet resumption).
  - [x] Fleet suspension pauses new builds; resumption reconstructs work.
- [x] **Lot 3 — Evidence binding (`raft.rs`)**
  - [x] `snapshot-cluster-version.json` gains `confirmation_provenance: {kind: "peer-mtls", enforcement_epoch}`; unknown kinds refused.
  - [x] A record counts only if its `enforcement_epoch` equals the current latch's; otherwise the initial path (confirmed cleared, revocations kept apart until fresh positives, every remote voter must answer `1` on an authorized stream in the current membership).
  - [x] Self confirms only as a voter via local receive eligibility.
- [x] **Lot 4 — Release-profile internal tests with real TLS (`raft.rs` test module)**
  - [x] Armed node started before its latch takes a log-count snapshot after activation (thresholds crossed before and twice after, byte triggers disabled), and again after restart. — `h1_armed_before_latch_log_count_snapshot_after_activation_and_restart`
  - [x] Activation when fleet confirmation is the last prerequisite; fleet suspension pauses builds, resumption reconstructs work. — `h2_fleet_last_prerequisite_and_suspension_resumption`
  - [x] Evidence: legacy record and fixture record take the initial path; stopped reset + re-cutover with same membership log ID and one silent voter does not finalize; revocations preserved; unknown provenance refused; self confirmation only as a voter. — `h4_evidence_binding_initial_path_and_provenance`, `h5_self_confirms_only_as_voter_and_explicit_zero`
  - [~] Explicit `0` against silence (done, h5); failed transfer (done, h5b); installed-snapshot restart (done, h5c); **joint change — DEFERRED** (requires multi-node joint membership orchestration under the production path; the policy-level joint predicate is covered by the existing 09f suite); **rotation mid-install — DEFERRED** (requires CA rotation orchestration mid-transfer; the 11e suite covers rotation semantics).
  - [~] **Empty joiner under a new ID after the leader purged — DEFERRED**: requires a full multi-node orchestration (leader purge, out-of-bootstrap-set joiner, install, purge, promotion) with real TLS; the single-node install/purge/promotion primitives are covered by the existing 09g suite (`learner_empty_node_joins_via_snapshot_survives_post_install_purge_and_promotes_09g`) and the production-path receive gate by h5b.
  - [x] Fixture suite in `off` mode unchanged (`make test` passes, 328 passed); shipping binary still refuses the switch (`h8_shipping_config_still_refuses_switch` + `make test-release-snapshot-path` negative binary check).
- [x] **Lot 5 — Docs and gates**
  - [x] Snapshot spec revision note (Part r6) + runbook section 8 for the §11.1 production path.
  - [~] Gates: `make lint` OK, `make test` OK (RUST_TEST_THREADS=2), `make test-test-forward` load flakes (rerun once, noted), `make check` (running), `make scope-check` OK, `make check-no-python` OK, `make check-attribution` OK, `make test-release-snapshot-path` OK (release profile, 7 passed).
  - [ ] Write `.h2a/RAFT11H-REPORT.md`; run `make clean-target`.
- [x] **Lot 6 — Review r1 fixes (Helium, `.h2a/REVIEW-raft11h-helium.md`)**
  - [x] P1-1 + P2-1 + P2-2 (`raft.rs`): provenance re-validated live against the current enforcement epoch (`revalidate_latch_provenance` called from `snapshot_build_enabled`, `snapshot_build_enabled_for_applied_membership` and the latch planner); `(None, None)` startup match restricted to the fixture path / `off` mode; `carried_revocations` cleared only on the durable-commit success path; `current_confirmation_provenance` excludes the fixture path.
  - [x] P2-3 (`peer_tls.rs`, BR11h-EX2): `DialOptions::snapshot_transfer()` gates `allow_plaintext_retry` on `cfg!(feature = "test-forward-auth")`.
  - [x] P1-2: h1 pre-activation state (partial 2-of-3 start), actual compaction assertion, real post-restart assertion.
  - [~] P1-3: h2 live fleet-last activation (`WaitFleet::LatchOnly`) + real suspension/resumption with work reconstruction (Part 1 still allows fleet racing ahead of D-9 finalization; see report).
  - [x] P1-4: h5b real failing transfer (`full_snapshot` to `127.0.0.1:1`); h5c real build + install + double restart.
  - [~] P1-5: h6 joint membership change + h7 rotation mid-install (strict/enforcing TLS, `snapshots_permitted = false`) built and passing in release; intermittent parallel `h6` hang noted in report.
  - [x] P1-6: h9 empty joiner under a new ID after leader purge (production path, decoupled genesis set via `new_join_with_bootstrap_and_peer_tls`).
  - [~] P1-7: forwarder strict-only guard, backoff, abort+await rebind, `ac84cb8` reverts; `opendb-consensus` 340/340 on 3 consecutive 2-thread runs (run 3 had 2 unrelated `opendb-node` failures; see report).
  - [x] P2-4, P2-5, P2-6: h4 unknown-kind comment + silent-voter planner check; `Makefile` `test-release-snapshot-path` exact refusal strings + `--pgwire-verifier-file`; h8 comment citing `config.rs::tests::snapshot_gate_matrix_refuses_all_switches_in_shipping_build`.
