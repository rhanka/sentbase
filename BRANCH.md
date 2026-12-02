# Fix: CloudNativePG Astra review

## Objective
Resolve all ten findings in section A of the Astra review and preserve the Kubernetes r2 handover contract.

## Scope / Guardrails
- Scope limited to the CloudNativePG package, lab tooling and lab tests.
- Make-only workflow in `tmp/fix-cnpg-astra-review` using local tools. No cluster, Docker or deployment commands.
- Commits via `make commit` with the attribution hook. Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `packages/sentbase-cloudnative/**`
  - `tools/cnpg-lab/**`
  - `tests/cnpg-lab/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `Cargo.toml`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - None.
- **Exception process**:
  - Declare a `BRxx-EXn` in the feedback loop with rationale, impact and rollback before changing an exceptional path.

## Feedback Loop
- [ ] Record any verification blockers or scope exceptions.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline and constraints**
  - [x] Confirm branch and scope with the harness.
- [x] **Lot 1 — Managed target egress** (`network.test.ts`)
- [x] **Lot 2 — Pool egress revisions** (`gatekeeper.test.ts`)
- [x] **Lot 3 — Move SQL peers and policy ordering** (`network.test.ts`, `review.test.ts`)
- [x] **Lot 4 — Installer-owned NetworkPolicies** (`gatekeeper.test.ts`, `rbac.test.ts`)
- [x] **Lot 5 — Named Secret reads** (`rbac.test.ts`)
- [x] **Lot 6 — Pool admission and scoped lab grants** (`runners.test.ts`)
- [x] **Lot 7 — Safe failure diagnostics** (`runners.test.ts`)
- [x] **Lot 8 — Exact API and approved S3 egress** (`network.test.ts`)
- [x] **Lot 9 — Installer bootstrap and explicit CNPG RBAC** (`rbac.test.ts`, `backup-policy.test.ts`)
- [x] **Lot 10 — cert-manager readiness** (`install.test.ts`)
- [ ] **Final validation**
  - [ ] Record a failing and passing regression test for each finding.
  - [ ] Run `make check-ts`, `make vitest`, `make lint`, `make check-no-python`, `make scope-check` and the range attribution check.
  - [ ] Deliver the fix report and Kubernetes handoff changes.
