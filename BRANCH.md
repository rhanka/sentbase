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
- [ ] **Lot 4 — Release-profile internal tests with real TLS (`raft.rs` test module)**
  - [ ] Armed node started before its latch takes a log-count snapshot after activation (thresholds crossed before and twice after, byte triggers disabled), and again after restart.
  - [ ] Activation when fleet confirmation is the last prerequisite; fleet suspension pauses builds, resumption reconstructs work.
  - [ ] Evidence: legacy record and fixture record take the initial path; stopped reset + re-cutover with same membership log ID and one silent voter does not finalize; revocations preserved; unknown provenance refused; self confirmation only as a voter.
  - [ ] Explicit `0` against silence; joint change; failed transfer; rotation mid-install; installed-snapshot restart.
  - [ ] Empty joiner under a new ID after the leader purged, leader outside the joiner's bootstrap set, through install, purge and promotion; assertions on actual compaction and core progress.
  - [ ] Fixture suite in `off` mode unchanged; shipping binary still refuses the switch.
- [ ] **Lot 5 — Docs and gates**
  - [ ] Snapshot spec revision note + runbook update for the §11.1 production path.
  - [ ] Gates: `make lint`, `make test`, `make test-test-forward`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`, plus the new `make test-release-snapshot-path` (BR11h-EX1).
  - [ ] Write `.h2a/RAFT11H-REPORT.md`; run `make clean-target`.
