# Feat: ODB-RAFT-09g learner join, join mode, rolling upgrade drill and k3s snapshot lab

## Objective
Build lot 09g of `docs/specs/2026-12-16-raft-snapshots-design.md` (r5c): add `add_learner` and `change_membership` consensus wrappers with D-9 learner capability gating (never send a snapshot to or promote a learner without a fresh `SnapshotCapability` `1`), add explicit join mode (`--join` / `OPENDB_JOIN`) separating discovery/bootstrap peers from genesis `initial_peers`, validate empty-node snapshot join and wrong-cluster refusal (both directions), add the rolling upgrade drill, add the TypeScript cluster test (`tests/cluster/snapshot-join.test.ts`), and validate snapshot catch-up and bounded PVC growth in an isolated disposable k3s lab.

## Scope / Guardrails
- Scope limited to ODB-RAFT-09g per `docs/specs/2026-12-16-raft-snapshots-design.md` §§8.4, 9.2, 10.1, 12 ("09g — Learner join and cluster validation (k3s lab)") and §14.
- Make-only workflow; branch work in worktree `tmp/raft09g` on `feat/raft-snapshot-join`.
- Commits via `export DOCKER_CONTEXT=kiri; make commit MSG="..."`; selective `git add`; no AI/agent attribution (hook + CI).
- Zero Python. Clean-room (never read pgrust). No new dependency. No operator change. No `deploy/**` change.
- Kube safety: never touch the real kube context or `~/.kube/config`; k3s/k3d lab runs only against a disposable lab cluster with `KUBECONFIG` inside this worktree and `kubeContextIsAllowed` left in force; delete the lab cluster at the end.
- Do not rebase, do not push. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/main.rs`
  - `tests/cluster/snapshot-join.test.ts`
  - `tools/k3s-snapshot-lab.ts`
  - `.h2a/RAFT09G-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `docs/specs/2026-12-16-raft-snapshots-design.md`
  - `crates/opendb-operator/**`
  - `deploy/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `tools/k3s-smoke.ts`
  - `crates/opendb-node/src/database.rs`
  - `crates/opendb-node/src/health.rs`
- **Exception process**:
  - Declare exception ID `BR09g-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- **Exceptions declared**: none.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft09g` on `feat/raft-snapshot-join` at `origin/main`, 09a..09f-2 merged.
  - [x] Read spec `docs/specs/2026-12-16-raft-snapshots-design.md` (§§8.4, 9.2, 10.1, 12 09g, 14) and existing code.
  - [x] Declare scope boundaries in `BRANCH.md` from `plan/BRANCH_TEMPLATE.md`.
- [x] **Lot 1 — Rust learner wrappers, D-9 learner gates, and join mode**
  - [x] Add `add_learner` and `change_membership` wrappers on `RootRangeRaftHarness`, `RootRangePeerServer`, and `RootRange`.
  - [x] Enforce D-9 learner capability gating: never send a snapshot to a learner without a fresh `SnapshotCapability` `1`, and refuse `change_membership` promotion without a fresh `1`.
  - [x] Add join mode (`--join` / `OPENDB_JOIN`) in `config.rs`, `main.rs`, `root_range.rs`, and `raft.rs` (self not required in `initial_peers`, `bootstrap_replica_node_ids` = existing set verbatim, `initialize_cluster()` skipped, never substitute `initial_peers` or insert self).
  - [x] Add `config.rs` and `main.rs` join-mode unit tests.
- [x] **Lot 2 — Rust in-process 09g acceptance tests**
  - [x] 3 voters with purge history + empty 4th node (`OPENDB_TEST_RAFT_SNAPSHOTS=on`, `OPENDB_RAFT_SNAPSHOTS=off`) joins via snapshot (I4 empty-WAL shortcut), survives queued post-install `purge(L_s)`, promotes only after advertising `1`, serves linearizable reads only after promotion.
  - [x] Capability-0 learner fixture is never sent a snapshot and never promoted; voters remain unaffected.
  - [x] `membership-unconfirmed` holds on armed voters until the promoted voter's confirmation is persisted.
  - [x] Repeat after removal and re-addition of the same node ID.
  - [x] Armed joiner with no effective voters cannot latch before receiving membership.
  - [x] Wrong-cluster refusal tested in both directions (wrong `--initial-peers` learner rejected at install; mismatched snapshot rejected at install).
- [x] **Lot 3 — Rolling upgrade drill**
  - [x] Pre-lot cluster -> phase 1 (lazy v3, v2 rollback intact) -> arm -> finalize (assert no build or purge before last voter's advertisement, D-9) -> purge -> old-binary node cannot start on new data dir (asserted failure, no mutation, documented door).
- [x] **Lot 4 — TypeScript cluster test and isolated k3s snapshot lab**
  - [x] Add `tools/k3s-snapshot-lab.ts` (strict worktree `KUBECONFIG` isolation, `~/.kube/config` unchanged guard, `kubeContextIsAllowed` guard, 3-node StatefulSet snapshot cycles + PVC growth bound + pod wipe catch-up, cleanup in `finally`).
  - [x] Add `tests/cluster/snapshot-join.test.ts` (join-mode CLI/HTTP/status subprocess tests, non-destructive `make smoke-k3s` default check, kube isolation & lab guard tests).
  - [x] Run disposable k3s lab under the Kiri fleet lock and delete lab cluster on completion.
- [x] **Lot 5 — Final validation & report**
  - [x] Run all serialized locked gates (`make lint`, `make test`, `make test-test-forward`, `make test-node`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`).
  - [x] Write `.h2a/RAFT09G-REPORT.md` and copy to `/home/antoinefa/src/sentbase/tmp/packets/RAFT09G-REPORT.md`.
  - [x] Run `make clean-target`.
- [x] **Lot 6 — Review r1 fixes (Sonnet cross-family review)**
  - [x] P1-1 & P2-9: isolate `KUBECONFIG` on every `k3d` and `kubectl` invocation (plus `--kubeconfig` on `kubectl`), enforce `~/.kube/config` hash precondition + postcondition, fix `..foo` path boundary check, and add TS unit tests.
  - [x] P1-2: add idempotent once-only `SIGINT`/`SIGTERM`/`SIGHUP` cleanup with prefix-guarded `k3d cluster delete` even if `create` is interrupted, and add TS cleanup-plan unit tests.
  - [x] P2-6 & P2-7 & P2-10 (TS/lab): stop pod via StatefulSet scale-down + short-lived wipe helper pod before wiping PVC, factor in-scope `k3s-smoke.ts` helpers (`captureCommand`, `summarizeOpenDbPods`), add explicit TS test timeouts and missing-binary hint.
  - [x] P2-1..P2-7 (Rust): add `learner_snapshot_probe_refusals` counter and direct probe-refusal assertion, add unknown-capability (`unknown`) + accurately labeled capability-0 (`not-capable`) drill stages, document `pre_lot_v2_startup_rejections` oracle limit, `is_learner_target` production/fixture scope, and `change_membership` gate-off skip, remove dead `new_join_with_snapshot_config_and_prober`, replace fixed sleeps with deterministic synchronization, and add `AddrInUse` bind retry in `restart_voter`.
  - [x] Re-run all serialized locked gates, append "Review r1 fixes" to `.h2a/RAFT09G-REPORT.md`, copy packet, and run `make clean-target`.
