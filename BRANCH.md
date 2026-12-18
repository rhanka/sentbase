# Feat: ODB-RAFT-16 install gate hardening and ODB-RAFT-09f-1 snapshot configuration & finalization

## Objective
Harden the snapshot install gate and test harness (ODB-RAFT-16), fold in the spec r5c review residuals (ODB-RAFT-17 R-1..R-6), and build sub-lot ODB-RAFT-09f-1: snapshot configuration knobs and D-6/D-10 gate validation, the read-only `SnapshotCapability` peer-RPC advertisement, the voter prober with injectable monotonic clock and membership continuity, the monotonic `snapshot-cluster-version.json` latch validated before store load, and the §10.1 effective predicate while keeping `SnapshotPolicy::Never`, byte threshold `0`, and ordinary builds/sends inactive until 09f-2.

## Scope / Guardrails
- Scope limited to ODB-RAFT-16, ODB-RAFT-17 (R-1..R-6), and ODB-RAFT-09f-1 per `docs/specs/2026-12-16-raft-snapshots-design.md`.
- Make-only workflow; branch work in worktree `tmp/raft09f1` on `feat/raft-snapshot-finalize`.
- Commits via `export DOCKER_CONTEXT=kiri; make commit MSG="..."`; selective `git add`; no AI/agent attribution (hook + CI).
- Zero Python. Clean-room (never read pgrust). Never touch real kube context. All new text in English.
- Do not rebase, do not push.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `docs/specs/2026-12-16-raft-snapshots-design.md`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/src/health.rs`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-consensus/src/lib.rs`
- **Exception process**:
  - Declare exception ID `BR09f1-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline, scope & spec residuals (ODB-RAFT-17)**
  - [x] Create `BRANCH.md` declaring Allowed / Forbidden / Conditional paths.
  - [x] Add ODB-RAFT-17 (R-1..R-6) precisions and 09f-1/09f-2 acceptance tags to `docs/specs/2026-12-16-raft-snapshots-design.md`.
- [x] **Lot 1 — ODB-RAFT-16 install gate test hardening**
  - [x] Start `InstallElectionPause` at `append_entries_install_gate` acquisition and add deterministic regression tests.
  - [x] Fix P2-2 phase A test so timeout drops cannot be counted as overflow drops.
  - [x] Fix P2-1 test to arm install pauses before spawning the follower peer server.
  - [x] Preserve the one-shot fixture permit across Case-3 preflight refusals and add regression test.
- [x] **Lot 2 — 09f-1 configuration knobs, gate validation and threading**
  - [x] Add `SnapshotConfig` (defaults, validation) and thread through `RootRange::new_raft_backed_with_commit_delay` while preserving 3-arg `new_raft_backed` with `SnapshotConfig::default_for_build()`.
  - [x] Add `NodeConfig` snapshot knobs, `validate_snapshot_gates()` (D-6/D-10), pre-bind validation in `main.rs`, and `snapshotTestMode` in `health.rs`.
  - [x] Add config parsing, chunk bound, gate matrix, constructor, and health unit tests.
- [x] **Lot 3 — 09f-1 SnapshotCapability RPC, monotonic latch & Case-3 lastError (R-5)**
  - [x] Add read-only `SnapshotCapability` JSON peer-RPC method answered in every build (`1` permitted, `0` gated), rejecting unknown fields and oversized frames before allocation.
  - [x] Add `snapshot-cluster-version.json` monotonic latch validated at the top of `open_with_policy` before `RootRangeRaftStoreState::load`, with atomic temp write and L1-L3 crash injection hooks.
  - [x] Preserve `lastError` on inactive Case-3 deferral (R-5) and update the fixture deferral test (`raft.rs ~14581-14603`).
  - [x] Add capability round-trip, corrupt-latch refusal (byte-identical files), and L1-L3 crash matrix tests.
- [x] **Lot 4 — 09f-1 prober, membership continuity (R-1/R-2), D-3 classifier & effective predicate (R-3)**
  - [x] Record `apply()` membership transition pair under the store mutex (cleared on restart/install) and mirror `applied_membership_id` at load/apply/install.
  - [x] Implement capability prober with injectable monotonic clock, unknown/backoff handling, R-1 pair evaluation, R-2 one-time stray temp unlink, removal pruning, ID reuse, explicit `0` revocation, learner/empty-voter handling, and clean shutdown.
  - [x] Implement §10.1 effective predicate, `buildInactiveReason`, D-3 JSON-Fatal-only classifier, and test accessors (`build_eligible`, `latch_error`, cluster status) while keeping `snapshot_build_enabled()` on the 09e gate formula (R-3).
- [x] **Lot 5 — 09f-1 acceptance test suite**
  - [x] Add prober unknown/backoff, injectable clock, R-1/R-2, empty voter set, learner-self, removal pruning/ID reuse, explicit `0` vs stale/unknown, D-3 positive & negative tests, 3-node mixed cluster, predicate unit matrix, and grep-proven negative space test.
- [x] **Lot 6 — Final validation & report**
  - [x] Run serialized locked gates: `make lint`, `make test`, `make test-test-forward`, `make test-node`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [x] Write `.h2a/RAFT09F1-REPORT.md` and copy to `/home/antoinefa/src/sentbase/tmp/packets/RAFT09F1-REPORT.md`.
  - [x] Run `make clean-target`.
- [ ] **Lot 7 — Review r1 fixes (Sonnet 5.5 review)**
  - [x] Tag `OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES` enforcement / UNVERIFIED-6 to `09f-2` and note `snapshot_max_chunk_size` in shipping builds in the spec (P2-6, P2-8).
  - [x] Wire D-3 classifier unconditionally into `TcpRaftNetwork` JSON `InstallSnapshot` response path and add real-listener positive + negative tests (P1-1).
  - [x] Keep `latchError` and pending revocations paused across reply expiry with regression tests (P2-1).
  - [ ] Add prober steady-state / zero-reply backoff, skip store mutex on unchanged membership, and prune removed `peer_probes` (P2-2, P2-3).
  - [ ] Add real-Raft `apply()` pair recorder + install-clear test, pending-intent corrupt-latch seed, injected-clock prober-loop test, and strengthened negative-space check (P2-4, P2-5, P2-7).
  - [ ] Re-run all serialized locked gates, update `.h2a/RAFT09F1-REPORT.md` (fixing inaccuracies and appending Review r1 fixes), copy to `/home/antoinefa/src/sentbase/tmp/packets/RAFT09F1-REPORT.md`, and run `make clean-target` (P2-6).
