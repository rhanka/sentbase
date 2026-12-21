# Feature: Deployment, Operator Condition, Lab Infrastructure (ODB-RAFT-11j)

## Objective
Implement lot 11j of `docs/specs/2026-12-19-raft-peer-mtls-design.md` (§14 "11j — Deployment, operator condition, lab infrastructure", acceptance and lab scope r2 N2): the advisory `PeerTransportSecure` operator condition with unit tests, the peer-TLS stager and base manifests in `deploy/k8s/base` checked by `tools/check-manifests.ts`, and the isolated lab tool with its `make` target. No enablement (11k): the shipping binary still refuses both feature switches.

## Scope / Guardrails
- Scope limited to lot 11j (`docs/specs/2026-12-19-raft-peer-mtls-design.md` §14).
- Make-only workflow; branch work in worktree `tmp/raft11j` on `feat/raft-peer-tls-deploy-lab`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. The lab tool is Node/TS. All new text in English.
- No new dependencies.
- Shipping binary still refuses `OPENDB_RAFT_SNAPSHOTS=on` and `OPENDB_FORWARD_WRITES=on` (§11.3); no config or gate edit in this lot.
- Kubernetes safety: the lab tool refuses to run unless `KUBECONFIG` points inside this worktree and the current context name matches the lab's own cluster name; the lab cluster is a disposable k3d cluster through the existing docker context and is torn down at the end. No fallback to any existing cluster.
- The lab target is distinct from `make smoke-k3s` and from the destructive drill, and is declared below as a scope exception (BR11j-EX2).
- OQ-12b bounds the claims: no remove / add-learner / promote in the lab; the retained-state lagging follower that needs a snapshot is covered instead (r2 N2). D-20: no volume delete + base-ordinal restart (genesis).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-operator/src/crd.rs`
  - `crates/opendb-operator/src/main.rs`
  - `crates/opendb-operator/src/recovery.rs`
  - `deploy/k8s/base/**`
  - `deploy/k8s/README.md`
  - `tools/check-manifests.ts`
  - `tools/peer-tls-lab/**`
  - `tests/tools/peer-tls-stager.test.ts`
  - `tests/tools/peer-tls-lab-guards.test.ts`
  - `tests/tools/peer-tls-lab-render.test.ts`
  - `tests/cluster/manifests.test.ts` (via `BR11j-EX3`)
  - `Makefile` (via `BR11j-EX2`)
  - `package.json` (via `BR11j-EX4`)
  - `.h2a/RAFT11J-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Cargo.lock`
  - `crates/opendb-consensus/**`
  - `crates/opendb-node/**`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `Dockerfile*`
  - `tools/check-attribution.sh`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
  - `package.json`
  - `tests/cluster/manifests.test.ts`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- `BR11j-EX1` (conditional path `crates/opendb-operator/src/{crd,main,recovery}.rs` — listed as allowed, declared here for the record):
  - Reason: §14 lot 11j names these files for the advisory `PeerTransportSecure` condition (§12.2 Operator). The condition is computed from the bounded `/status` envelope of lot 11d plus the `raft`/`peerTls` blocks of lot 11e, decoded additively.
  - Impact: additive decode structs and a pure condition function with unit tests; no change to the existing recovery conditions or the reconcile loop's patch shape beyond one more condition entry.
  - Rollback: revert the commits touching `crates/opendb-operator/`.
- `BR11j-EX2` (conditional path `Makefile`):
  - Reason: §14 lot 11j requires a lab `make` target distinct from `make smoke-k3s` and from the destructive drill, plus stager unit-test targets. MASTER rules require every command through `make`.
  - Impact: adds `lab-peer-tls` (and `lab-peer-tls-down`) targets invoking `tools/peer-tls-lab/` and a `test-peer-tls-stager` target; no change to existing targets.
  - Rollback: revert the `Makefile` edit.
- `BR11j-EX3` (conditional path `tests/cluster/manifests.test.ts`):
  - Reason: the vitest manifest suite mirrors `tools/check-manifests.ts`; the new peer-TLS stager, NetworkPolicy and probe assertions must be covered there too so `make vitest` keeps testing the base.
  - Impact: additive assertions for the new manifests; no existing assertion removed.
  - Rollback: revert the commit touching the test file.
- `BR11j-EX4` (conditional path `package.json`):
  - Reason: the lab tool and stager tests are Node/TS run through npm scripts, as the existing `smoke:k3s` and `lab:cnpg:*` scripts are.
  - Impact: adds `lab:peer-tls`, `lab:peer-tls:down` and `test:peer-tls-stager` scripts; no dependency added, no existing script changed.
  - Rollback: revert the `package.json` edit.
- `BR11j-EX5` (allowed path `tests/tools/peer-tls-lab-render.test.ts`, declared here for the record):
  - Reason: the lab renders the base StatefulSet through an explicit transform (shipping image tag, per-pod source mount, hostPath volume, OnDelete); the transform must be locked against base-manifest drift so `make vitest` catches a base edit that silently changes what the lab deploys.
  - Impact: one new vitest file asserting the transform and the byte-identical invariants (node env, stager command, startup probe, read-only staging mount); no existing file changed.
  - Rollback: delete the test file and the `export` on `renderLabStatefulset`.
- `deferred` — live lab run items that need an isolated cluster: if no disposable k3d cluster can be created in this environment, the lab target reports "not run: no isolated cluster" and nothing falls back to an existing cluster (owner instruction; spec §14 lab scope r2 N2).

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11j`, branch `feat/raft-peer-tls-deploy-lab`, `harness check branch`.
  - [x] Declare `BR11j-EX1`..`BR11j-EX4`.
- [x] **Lot 1 — Operator condition `PeerTransportSecure`**
  - [x] Additive decode of the `raft` and `peerTls` `/status` blocks in `recovery.rs`.
  - [x] Pure condition function in `crd.rs`: expected membership from a majority view incl. the leader; `True` only with distinct node IDs, same cluster name, `enforced`, `fleetState: confirmed`, fresh bidirectional evidence and usable material; `Unknown` on incomplete/stale/duplicate/contradictory views incl. zero pods and an all-permissive fleet; `False` with a reason otherwise.
  - [x] Wire into the reconcile loop in `main.rs`.
  - [x] Unit tests for each reason: all-permissive fleet (not `True`), zero pods, duplicate IDs, contradictory memberships.
  - [x] Commit atomically; lot gate: `make lint` + `make test`.
- [x] **Lot 2 — Peer-TLS stager**
  - [x] Restartable stager (`tools/peer-tls-lab/peer-tls-stager.sh`, shell in the node image): copy each complete mounted generation into a new directory of the memory-backed volume, pin the source generation while copying (re-check the source pointer afterwards, discard on change), switch one pointer by atomic rename, keep at most two generations.
  - [x] Startup probe on the stager holds the node container until the first generation is published; the node mounts it read-only.
  - [x] Tests under the real UID (`tests/tools/peer-tls-stager.test.ts`): first publication gates node start, failed rotation, retention of two generations.
  - [x] Commit atomically; lot gate: `make lint` + `make test`.
- [x] **Lot 3 — Manifests and static checks**
  - [x] `deploy/k8s/base`: peer-TLS Secret + stager init container + startup probe + read-only node mount, NetworkPolicy restricting the peer and forward ports to the cluster's own pods (§12.2 Isolation), features-off env (`OPENDB_PEER_TLS_MODE: "off"`).
  - [x] Extend `tools/check-manifests.ts` and `tests/cluster/manifests.test.ts`; update `deploy/k8s/README.md` (issuance commands of §12.3, shared-Secret compromise domain note).
  - [x] Commit atomically; lot gate: `make check-manifests` + `make vitest` + `make check-ts`.
- [x] **Lot 4 — Lab tool and `make` target**
  - [x] `tools/peer-tls-lab/` (Node/TS): KUBECONFIG guards (unset, outside worktree, context name mismatch all refused with a clear error), disposable k3d cluster up/down with a volume mount for the PKI directory, shipping-image import (the image is built out of band through `make poc-image`; the tool refuses to run without it), certificate issuance per node (90 days, one per node) with the §12.3 source layout built as real symlinks (one directory per generation plus a `current` pointer switched by rename — real symlinks survive a volume mount, not a Secret), the base StatefulSet rendered for the lab (shipping image, per-pod source via hostPath + subPathExpr, OnDelete strategy, mode off, features off), the stager gate verification (node container absent while the source is empty, running after the first publication), the /status mode-off verification, and one permissive OnDelete replacement attempt on a non-leader pod with a structured result file.
  - [ ] Deferred to a live run with more time budget (recorded as not run in `.h2a/RAFT11J-REPORT.md`): the full §10.5 roll from the all-old fleet to fleet confirmation under write load (the first two replacements on the legacy-leader branch), leader replacement, full CA overlap rotation with no pod restart, a pod with another cluster's certificate refused, and the retained-state lagging follower that needs a snapshot. The one-pod permissive attempt records what completes and what does not.
  - [x] `Makefile` targets `lab-peer-tls` / `lab-peer-tls-down` / `lab-peer-tls-status` (`BR11j-EX2`), npm scripts (`BR11j-EX4`).
  - [x] Guard tests (`tests/tools/peer-tls-lab-guards.test.ts`): unset KUBECONFIG, outside worktree, non-existent file, context mismatch, run refusal.
  - [x] Render tests (`tests/tools/peer-tls-lab-render.test.ts`): the lab transform of the base StatefulSet (image tag, per-pod subPathExpr, hostPath source volume, OnDelete) and the invariants that stay byte-identical to the base (node env, stager command, startup probe, read-only staging mount).
  - [x] Commit atomically; lot gate: `make check-ts` + guard tests + render tests.
- [x] **Lot 5 — Final validation**
  - [x] Gates one at a time: `make lint`, `make test`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`, then the lab target.
  - [x] Lab transcript summary in `.h2a/RAFT11J-REPORT.md` with the KUBECONFIG path and context name used.
  - [x] Tear down the lab cluster; `make clean-target`.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
