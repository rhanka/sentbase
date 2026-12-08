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
- No cluster. The recovery lab was run by the conductor after the build (see Lot 4).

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

**BR17-EX1 — `Makefile`, `lab-recovery-*` targets only. DECLARED, THEN WITHDRAWN UNUSED.**
- *Reason*: P2-9 was expected to rework the five `lab-recovery-*` recipes so the lab runs on the pinned
  Node instead of the host `node --import tsx`.
- *Why it was not used*: the pinned toolchain image ships Node 26 and Rust but **no docker CLI**, and the
  lab's whole job is to drive the host docker daemon (`docker run/exec`, plus the lab's own disk and S3
  admin calls). Running the recipes through `$(TOOLCHAIN_RUN)` would either need a docker CLI installed
  in the image (a new image, which design §9 forbids: "adds no image to the repo's pins") or the docker
  socket mounted into it, which design §9 forbids explicitly ("the docker socket is mounted nowhere") and
  which `docs/recovery/ASSUMPTIONS.md` states as the lab's isolation premise. The Makefile half of P2-9
  is therefore refused with that reason; the finding's own preferred fix (a startup refusal) is applied
  instead, in `preflight()`.
- *Impact of the withdrawal*: the `Makefile` is untouched by this branch and stays a forbidden path.
- *Rollback*: nothing to roll back — no Makefile edit was made.

- subagent/agent: `attention` — P2-9's Makefile half is refused, see BR17-EX1 above.
- conductor/owner: `attention` — P2-2(c) own the S4 receipt numbers and P2-2(b) the S3/S11 simulated
  clocks; this branch adds the disclosure fields and the runbook wording but cannot re-measure them
  without a lab run. P1-4 (not in this branch) owns the S10 rate recomputation.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/rec03` and the branch scope above.
  - [x] Re-check every P2 finding against `main`; record the verdict per finding (see `## Feedback Loop`).

- [x] **Lot 1 — Documentation and fail-closed primitives (no live behaviour change)**
  - [x] P2-10 — assumption register: drop the duplicated U6–U8 rows and reword U5 to match the code.
  - [x] P2-5 — fence: `verifyFence` rejects a nested object, mirroring `restore` and `verify`.
  - [x] P2-8 — `s3.ts` stale `--raw` comment, prefix-listing and glob unit tests, region remainder row.
  - [x] P2-1 — the gap refusal reports the last contiguous segment and its upload time as an upper bound.
  - [x] Lot gate: `make lint` + `make test` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`

- [x] **Lot 2 — Lab isolation, toolchain and receipt disclosure**
  - [x] P2-4 — the lab guard refuses `DOCKER_HOST`/`DOCKER_CONTEXT`; scenario children get the lab env.
  - [x] P2-9 — `preflight()` refuses a Node older than 22.15 or no zstd. The Makefile half is refused
        (BR17-EX1 withdrawn unused): see `## Feedback Loop`.
  - [x] P2-2 — receipts mark simulated clocks and lab-only parameters; widen path proven at default slack.
  - [x] P2-3 — `archive once` gets an end-to-end CLI proof (S13 step 4).
  - [x] Lot gate: `make lint` + `make test` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`

- [x] **Lot 3 — Restore pre-flight**
  - [x] P2-7 — `df` both filesystems, verify every recorded part before `tar`, assert plaintext length.
  - [x] Lot gate: `make lint` + `make test` + `make vitest MAXWORKERS=2`

- [x] **Review fix P1-1** — lab `labExecFile`/`Bytes`/`Spawn` merge the caller env over `labEnv`, keep the
      caller PATH and strip only `DOCKER_HOST`/`DOCKER_CONTEXT`/`KUBECONFIG`.

- [ ] **Lot 4 — Final validation**
  - [x] `make lint`, `make test`, `make vitest MAXWORKERS=2`, `make check-ts`, `make check-no-python`,
        `make scope-check`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD` — all green.
  - [x] Cross review (muse-ember-1.0, builder deepseek-4.1-flash): CHANGES with one P1 (lab child env dropped the S3 keys and the s5cmd PATH), fixed in the Review fix P1-1 commit.
  - [x] Recovery lab (`make lab-recovery-up/prove/down`): first run failed S1 on that P1, second run failed S13 step 4 on a test bug (it checked the still-open WAL segment), fixed; final run passes S1-S9 and S11-S15 (14/14). `make lab-recovery-drill SIZE_GB=1` passes (1 GiB backup in 38 s, RTO target 120 min).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
