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
- Host gates used the installed toolchains and a worktree-local Cargo cache. Full test suites passed with `TMPDIR=/dev/shm` after disk-backed timeout failures.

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
- [x] **Final validation**
  - [x] Record a failing and passing regression test for each finding.
  - [x] Run `make check-ts`, `make vitest`, `make lint`, `make check-no-python`, `make scope-check` and the range attribution check.
  - [x] Deliver the fix report and Kubernetes handoff changes.

## Astra re-review
- [x] R1 · Reject obsolete Cluster plans and install the scratch isolation baseline.
- [x] R2 · Bind policy write receipts to the plan and live revision.
- [x] R3 · Revoke exercise bindings before removing admission.
- [x] R4 · Keep isolation until teardown and installer cleanup are confirmed.
- [x] R5 · Resolve approved move peers in the runnable path.
- [x] R6 · Exercise pool writer denial independently from shape.
- [x] R7 · Assign named parameter and store deletion.
  - [x] After workload teardown, the installer deletes the assigned ObjectStore before the parameter ConfigMap. Remove the parameter after confirming that the store is gone.
- [x] R8 · Verify cert-manager admission in the release namespace.
- [x] Exercise obsolete digests with matching installer receipts and confirm teardown waits for API deletion as well as pod removal.

## Astra second re-review
- [x] F1 · Verify the approved plan and all policy scopes before the installer writes.
- [x] F2 · Require complete installed policy inventory and selector-level quiescence for teardown.
- [x] F3 · Guard admission exercise mutations with dry-run-only admission and isolate the operator probe.
- [x] F4 · Bind the current isolation-policy version into approvals and refuse obsolete plans at both ports.
- [x] F5 · Install and retire move egress through the platform client and create the Job through the scoped tenant client.
- [x] F6 · Constrain installer ConfigMap creation to the assigned name and allow named store cleanup reads.
- [x] F7 · Bootstrap a confirmed-absent CNPG namespace from the verified release before cert-manager probes.
- [x] PITR · Allow the assigned S3 Service backend for the recovery Cluster and its CNPG full-recovery Job pods before bootstrap.

## Astra third re-review
- [x] Finding 1 · Create move Jobs as conductor and grant a Pod-bound identity only named client access.
- [x] Finding 2 · Foreground-delete approved Jobs and check for pod producers before releasing isolation.
- [x] Finding 3 · Keep the dry-run guard installed and verify its current admission denial before granting exercise writes.
- [x] Finding 4 · Reconcile move Job ownership and delete only with the captured UID.
- [x] Finding 5 · Journal each confirmed installer policy write and verify the live revision before reuse.
- [x] Finding 6 · Include the shared move pool in the lab admission bundle and exercise writer and backup-shape admission there.
- [x] Dedicated readiness · Budget cold image pulls explicitly and capture allow-listed Cluster and pod states on failure.

## Astra fourth re-review
- [x] Finding 1 · Bind move tokens to pods running as the per-move ServiceAccount.
- [x] Finding 2 · Run the public tenant entry point with conductor-approved pod sessions.
- [x] Finding 3 · Grant named Job deletion only during approved teardown.
- [x] Finding 4 · Keep isolation until matching schedules, controllers, Jobs and Pods are gone.
- [x] Finding 5 · Persist pending NetworkPolicy writes and reconcile marked live revisions on retry.
- [x] Finding 6 · Sample sibling activity through the session that started the measurement load.
