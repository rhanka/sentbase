# Fix: CNPG teardown follow-up (REREVIEW5 findings)

## Objective
Close the six findings of the fifth Astra re-review (`REREVIEW5.md`, Track SB-CNPG-07..12) before the first teardown rehearsal on `poc-ca`: tenant subprocess isolation, bounded teardown Job grants, the teardown admission fence, pending-create identity, drill selector overlap, and per-move mutual exclusion.

## Scope / Guardrails
- Scope limited to the CloudNativePG platform library, the cnpg lab tooling, and their tests.
- Make-only workflow; branch work in worktree `tmp/fix-cnpg-followup`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `packages/sentbase-cloudnative/**`
  - `tools/cnpg-lab/**`
  - `tests/cnpg-lab/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `Dockerfile*`
  - `docker-compose*`
  - `rust-toolchain.toml`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `plan/**`
- **Exception process**:
  - Declare exception ID `BR-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/fix-cnpg-followup` and scope boundaries.
  - [x] Baseline: `make check-ts`, `make vitest`, `make test` green at `4c9bc21`.
- [x] **Lot 1 — SB-CNPG-07 (P1) Tenant subprocess isolation**
  - [x] RED: extend `tests/cnpg-lab/review.test.ts` so all four tenant commands run under an isolated OS boundary (private home, scoped credentials only, no lab dir, no Docker socket).
  - [x] GREEN: conductor spawns the tenant CLI via a sandbox principal with a private home and artifact directory; scoped runner in `tools/cnpg-lab/common.ts`; no installer identity in the tenant environment.
  - [x] Lot gate: scoped `make vitest` for `tests/cnpg-lab/**`.
- [x] **Lot 2 — SB-CNPG-12 (P2) Per-move lock for the standalone CLI**
  - [x] RED: second direct transfer invocation is refused before its first mutation while the first holds the lock.
  - [x] GREEN: per-move lock acquired in the scoped entry point of `tools/cnpg-lab/move.ts` before route check and pod file access; separate identity from the conductor lock.
  - [x] Lot gate: scoped `make vitest`.
- [x] **Lot 3 — SB-CNPG-08 (P1) Bounded, reconciled teardown Job grants**
  - [x] RED: plan-derived grant identity with recorded expiry; revoke on retry with the Job already gone; no receipt without confirmed revocation.
  - [x] GREEN: digest-derived grant name, expiry annotation, pre-reconcile revoke of a surviving grant before any new teardown, bounded worker credential recorded for the host.
  - [x] Lot gate: scoped `make vitest` for `packages/sentbase-cloudnative/test/gatekeeper.test.ts`.
- [x] **Lot 4 — SB-CNPG-09 (P1) Teardown admission fence**
  - [x] RED: a workload admitted between the final pod list and policy deletion keeps the policies; fence installed before the final check and removed after policy deletion.
  - [x] GREEN: VAP/binding fence denying pod-producing creates in the teardown scope; fail closed without a fence port; receipt requires confirmed fence removal.
  - [x] Lot gate: scoped `make vitest`.
- [x] **Lot 5 — SB-CNPG-10 (P2) Pending create identity**
  - [x] RED: a lost create response plus a same-name replacement with matching markers and spec is refused and stays pending; explicit reapproval adopts a verified UID.
  - [x] GREEN: journal records the persisted create response before final confirmation; ambiguous creates never adopt a replacement UID.
  - [x] Lot gate: scoped `make vitest`.
- [x] **Lot 6 — SB-CNPG-11 (P2) Recovery drill selector isolation**
  - [x] RED: two recoveries in one scratch namespace select only their own drill pods.
  - [x] GREEN: mandatory recovery identity label in the drill selector, pod template, policy selectors, and cleanup receipt.
  - [x] Lot gate: scoped `make vitest`.
- [ ] **Lot 7 — Carbon cross-review follow-up**
  - [x] **Lot 7.1 — P1 route copy-back hardening**
    - [x] RED: a tenant-planted symlink or hard link to the installer's lab config and an unexpected `*-route.json` are refused instead of re-ingested; only the active move's route crosses the boundary.
    - [x] GREEN: single request-scoped route filename, `O_NOFOLLOW` copy-back with a regular single-link size-bounded file and an approved source/target payload check.
    - [x] Lot gate: scoped `make vitest` for `tests/cnpg-lab/review.test.ts`.
  - [x] **Lot 7.2 — P1 teardown fence retention and pod relabel**
    - [x] RED: a pod relabel admitted during the fence window is refused, a pod status update keeps its labels admitted, and a partial policy deletion keeps the fence installed until a retry completes the removal.
    - [x] GREEN: pod `CREATE`/`UPDATE` rule with a label-equality expression in the fence, fence installed before the Job drain, and release only when no policy was deleted or every policy is confirmed absent.
    - [x] Lot gate: scoped `make vitest` for `packages/sentbase-cloudnative/test/gatekeeper.test.ts`.
  - [x] **Lot 7.3 — P2 replanning grant and fence reconciliation**
    - [x] RED: a replanned teardown that approves no Job still revokes the surviving grant of the interrupted plan and removes the fence the earlier plan installed.
    - [x] GREEN: grant and fence identities keyed to the retiring cluster with `sentbase.io/teardown-namespace|cluster|plan` marks, and a reconciliation revoke that runs whenever the worker port is supplied.
    - [x] Lot gate: scoped `make vitest` for `packages/sentbase-cloudnative/test/gatekeeper.test.ts`.
  - [x] **Lot 7.4 — P2 sandbox checkout exposure**
    - [x] RED: the sandbox mount set masks the checkout's `.h2a` scratch tree empty, never leaves `.git` as a plain path whether it is a directory or a worktree file, and derives the Node prefix from a stand-in home.
    - [x] GREEN: masked mountpoints appended after `--ro-bind root root` for the dot-directories this checkout has (`--tmpfs` for a directory, `/dev/null` for a worktree `.git` file), and the Node prefix re-bound read-only after the home mask.
    - [x] Lot gate: scoped `make vitest` for `tests/cnpg-lab/review.test.ts`.
- [ ] **Lot 8 — Final validation**
  - [x] `make check-ts`, `make vitest`, `make test`, `make lint`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [x] Follow-up report to the review dossier; PR body = this `BRANCH.md`.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
