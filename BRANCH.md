# 11k-0 manifests lot: G4+G5+G6 (cert per ordinal, OnDelete, volume)

## Objective
Close gaps G4, G5 and G6 of the 11k design (`docs/specs/2026-12-22-raft-enable-11k-design.md`
l.132-139, decisions Q3-A and Q4-A of 2026-12-26) in the base Kubernetes manifests:
- G4: one certificate pair per ordinal instead of a single shared Secret mounted in all
  3 pods (`deploy/k8s/base/statefulset.yaml` currently lines ~389-399), matching the
  per-node-ID verification in the peer-TLS code. Base tier per Q3-A (production tier
  stays a documented overlay, out of scope here).
- G5: `updateStrategy: OnDelete` on the StatefulSet (mTLS spec requirement; only the
  leader is ready), as the lab already does.
- G6: raise the base volume request from 1 GiB to 10 GiB and keep the 1 GiB free-space
  floor (Q4-A). Determine and record whether local-path actually enforces volume size
  (`unverified` in the design); the determination lands in the lot report, not in a
  runbook rewrite (G8 stays its own lot).
Text and manifest checks only; no image build in this lot.
Post-review widening (2026-12-27, cross-review g456rev1 CHANGES-REQUESTED, 3 P1):
the G4 projection and G5 OnDelete break three surrounding contracts that must be
fixed in this lot before PR — the `tests/cluster/manifests.test.ts` fixtures still
describe the old flat Secret layout (ts CI would fail), `deploy/k8s/README.md`
still documents the old single-pair issuance command and rotation without pod
recreation, and `tools/k3s-smoke.ts` still uses `kubectl rollout restart/status`
which is incompatible with `OnDelete`. The CR example `storageSize` is aligned
to 10Gi in the same pass (review P2). Lab dedup (review P3) stays a follow-up.
Post-CI widening (2026-12-28, first #168 CI run): the pre-existing guard in
`tests/cluster/snapshot-join.test.ts` (default-plan non-destructive check) forbade
the namespace+selector-scoped pod recreation that the approved OnDelete fix
introduced in `tools/k3s-smoke.ts`; scoping that guard to the exact approved
recreation (and counting the pgwire fixture operation) is part of this lot.
Reviewed by g456rev5-rev9 (cross-family APPROVE on the final head).

## Scope / Guardrails
- Branch work in worktree `tmp/g456`, branch `feat/raft-11k0-g456-manifests`, off `origin/main`.
- Commits only via `make commit MSG="..."`, staged by name; no AI/agent attribution.
- Zero Python. Builder lane writes code; cross-family review before PR/merge.
- Merge waits for CI green on the reviewed head and owner GO relayed by swarm.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `deploy/k8s/base/statefulset.yaml`
  - `deploy/k8s/base/opendb-cluster.yaml`
  - `deploy/k8s/README.md`
  - `tools/check-manifests.ts`
  - `tools/check-manifests*.ts`
  - `tools/k3s-smoke.ts`
  - `tests/cluster/manifests.test.ts`
  - `tests/cluster/k3s-smoke.test.ts`
  - `tests/cluster/snapshot-join.test.ts`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`
  - `docs/**`
  - `.github/**`
  - `.track/**`
  - `Makefile`
  - `Cargo.toml`
  - `LICENSE`
  - anything not listed under Allowed Paths
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none in this lot
- **Exception process**:
  - none in this lot; any out-of-scope need stops the lot and goes back to the conductor.
