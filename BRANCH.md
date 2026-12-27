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

## Scope / Guardrails
- Branch work in worktree `tmp/g456`, branch `feat/raft-11k0-g456-manifests`, off `origin/main`.
- Commits only via `make commit MSG="..."`, staged by name; no AI/agent attribution.
- Zero Python. Builder lane writes code; cross-family review before PR/merge.
- Merge waits for CI green on the reviewed head and owner GO relayed by swarm.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `deploy/k8s/base/statefulset.yaml`
  - `tools/check-manifests.ts`
  - `tools/check-manifests*.ts`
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
