# Fix: apply the deferred P2 findings of the PR #56 cross review (SB-REC-03)

## Objective
Apply the deferred P2 findings P2-1, P2-2, P2-3, P2-4, P2-5, P2-7, P2-8, P2-9 and P2-10 of
`REVIEW-MUSE-PR56.md` to the recovery package, the lab tooling, its tests and the recovery docs, refusing
any finding that no longer applies to the code on `main`.

## Scope / Guardrails
- Scope limited to `packages/sentbase-recovery/**`, `tools/recovery-lab/**`, `tests/recovery-lab/**`,
  `docs/recovery/**`, and the `lab-recovery-*` targets of the `Makefile` under `BR17-EX1`.
- Make-only workflow; branch work in worktree `tmp/rec03`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Each finding is checked against `main` before it is applied; a finding that no longer applies is
  refused with its reason in `## Feedback Loop`.
- No cluster, no lab start on this branch: scenarios that need a live lab are proven by unit tests only.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `packages/sentbase-recovery/src/**`
  - `packages/sentbase-recovery/test/**`
  - `tools/recovery-lab/**`
  - `tests/recovery-lab/**`
  - `docs/recovery/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile` (except the `lab-recovery-*` targets under `BR17-EX1`)
  - `Cargo.toml`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `Dockerfile*`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile` (`lab-recovery-*` targets only)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop

**BR17-EX1 — `Makefile`, `lab-recovery-*` targets only.**
- *Reason*: P2-9 is a Makefile finding. The four `lab-recovery-*` recipes invoke bare `node --import tsx`
  on the host, so a host Node older than 22.15 reaches the zstd imports and fails deep inside a scenario
  instead of at startup; every other quality target already runs through `$(TOOLCHAIN_RUN)` (the pinned
  Rust + Node image). The exception also lets the node-version floor be enforced by the image itself
  rather than by a host accident.
- *Impact*: only `lab-recovery-pin`, `lab-recovery-up`, `lab-recovery-down`, `lab-recovery-prove` and
  `lab-recovery-drill` change. No pre-existing target, no variable, no CI job is touched. The lab still
  needs a reachable local docker daemon (the pinned image runs with the docker socket not mounted and
  uses `docker` from the host `PATH`), exactly as before.
- *Rollback*: revert the one commit that reworks those five recipes; the rest of the branch is
  independent of it, and the `preflight()` Node/zstd refusal (part of P2-9) stays useful either way.

- subagent/agent: none — no finding was refused on re-inspection.
- conductor/owner: `attention` — P2-2(c) and P1-4 own the S4/S10 receipt numbers; this branch adds the
  disclosure fields and the runbook wording but cannot re-measure them without a lab run.

## Plan / Todo (lot-based)
- [ ] **Lot 0 — Baseline & constraints**
  - [ ] Confirm worktree `tmp/rec03` and the branch scope above.
  - [ ] Re-check every P2 finding against `main`; record the verdict per finding.

- [ ] **Lot 1 — Documentation and fail-closed primitives (no live behaviour change)**
  - [x] P2-10 — assumption register: drop the duplicated U6–U8 rows and reword U5 to match the code.
  - [x] P2-5 — fence: `verifyFence` rejects a nested object, mirroring `restore` and `verify`.
  - [x] P2-8 — `s3.ts` stale `--raw` comment, prefix-listing and glob unit tests, region remainder row.
  - [x] P2-1 — the gap refusal reports the last contiguous segment and its upload time as an upper bound.
  - [ ] Lot gate: `make lint` + `make test` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`

- [ ] **Lot 2 — Lab isolation, toolchain and receipt disclosure**
  - [ ] P2-4 — the lab guard refuses `DOCKER_HOST`/`DOCKER_CONTEXT`; scenario children get the lab env.
  - [ ] P2-9 — `preflight()` refuses a Node older than 22.15 or no zstd; lab targets use the pinned image.
  - [ ] P2-2 — receipts mark simulated clocks and lab-only parameters; widen path proven at default slack.
  - [ ] P2-3 — `archive once` gets an end-to-end CLI proof.
  - [ ] Lot gate: `make lint` + `make test` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`

- [ ] **Lot 3 — Restore pre-flight**
  - [ ] P2-7 — `df` both filesystems, verify every recorded part before `tar`, assert plaintext length.
  - [ ] Lot gate: `make lint` + `make test` + `make vitest MAXWORKERS=2`

- [ ] **Lot 4 — Final validation**
  - [ ] `make lint`, `make test`, `make vitest MAXWORKERS=2`, `make check-ts`, `make check-no-python`,
        `make scope-check`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
