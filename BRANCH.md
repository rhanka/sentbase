# Feature: Lot 1.0 — recovery tooling for plain PostgreSQL

## Objective
Ship `@sentropic/sentbase-recovery`: continuous WAL archiving, base backups, WAL-gap detection and
point-in-time restore for a tenant that runs a plain `postgres:16-alpine` StatefulSet, with archives
stored off-domain and encrypted under a key the service never holds (design
`DESIGN-LOT-1.0.r2.md`, stage A acceptance).

## Scope / Guardrails
- Scope limited to one Node/TS package, its unit tests, a disposable local docker lab, the package's
  documentation and additive `make` targets.
- Make-only workflow; branch work in worktree `tmp/lot10-build`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- No cluster command of any kind: the `kubectl` transport is covered by unit tests against a fake
  `execFile` and by rendered-argv assertions only. The lab is disposable, local docker.
- No new image: the lab reuses the digests already recorded in `tools/cnpg-lab/versions.json`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `packages/sentbase-recovery/**`
  - `packages/sentbase-recovery/src/**`
  - `packages/sentbase-recovery/test/**`
  - `tools/recovery-lab/**`
  - `tests/recovery-lab/**`
  - `docs/recovery/**`
  - `package.json`
  - `package-lock.json`
  - `tsconfig.json`
  - `vitest.config.ts`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Cargo.lock`
  - `crates/**`
  - `Dockerfile.alpine`
  - `docker-compose*.yml`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `tools/cnpg-lab/**`
  - `packages/sentbase-cloudnative/**`
  - `LICENSE`
  - `rules/**`
  - `plan/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- `BR10-EX1` — conditional path `Makefile`, additive targets only.
  - Reason: design §8 names six workflow targets (`test-recovery`, `lab-recovery-pin`,
    `lab-recovery-up`, `lab-recovery-down`, `lab-recovery-prove`, `lab-recovery-drill`); the
    make-only rule forbids running the package's jobs any other way.
  - Impact: new `.PHONY` targets and npm scripts that wrap them; no existing target's behaviour or
    recipe changes. `make check` gains `test-recovery` once the suite exists.
  - Rollback: remove the added targets (and the `test-recovery` entry in `check`); nothing else
    depends on them.
  - Landed scope: `test-recovery` plus the five lab targets, all `.PHONY`, all invoking the pinned
    toolchain image through `$(TOOLCHAIN_RUN)`; the lab drives the host docker CLI as design §9
    states (no `docker.sock` is mounted anywhere).
- subagent/agent: `attention` — the `Makefile` diff is bounded to the targets above.
- conductor/owner: `acknowledge` — sign-off on `BR10-EX1` and on the stage A / stage B split on PR.
- `BR10-EX2` — conditional path `Makefile`, one-line fix inside the `BR10-EX1` target.
  - Reason: `lab-recovery-drill` passed `--size-gb ${SIZE_GB:-1}`, which GNU Make expands as a Make
    variable named `SIZE_GB:-1` (empty), so the drill ran with no argument.
  - Impact: the recipe now uses `$(or $(strip $(SIZE_GB)),1)`; default and `SIZE_GB=` both render `1`,
    `SIZE_GB=3` renders `3`. No other target changes.
  - Rollback: restore the previous recipe line; the drill's `--size-gb` default is unaffected.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/lot10-build` on branch `feat/lot-1.0-pg-recovery`.
  - [x] Declare `BR10-EX1` for the additive `Makefile` targets of design §8.
  - [x] Step 0: record each `unverified` assumption of design §13 in `docs/recovery/ASSUMPTIONS.md`
        (docker lab only, no cluster).
- [x] **Lot 1 — Mount points: config, transport, package skeleton**
  - [x] Package skeleton (`packages/sentbase-recovery`), config schema and validation.
  - [x] `ExecTransport` (docker + kubectl argv rendering, privilege drop), `test-recovery` target.
  - [x] Lot gate: `make lint` + `make test-recovery` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
- [x] **Lot 2 — Analysis core and `verify`**
  - [x] Segment arithmetic, spool name filter, contiguity, freshness, base age.
  - [x] `verify` (shallow) over a fake listing, exit 0/2/3.
- [x] **Lot 3 — Cryptography**
  - [x] `sbenc1` to the byte layout of §6 with fixed vectors; `keygen`.
- [x] **Lot 4 — S3 port, fence, archiving**
  - [x] `s5cmd` port (`pipe`, `cat`, `ls`, `rm`) with one credential role per call.
  - [x] `init` and the fence; `archive once` / `archive run` (session lock, no-overwrite guard,
        heartbeat).
- [x] **Lot 5 — Base backups**
  - [x] Streaming tar reader, `backup run`, `backup.json` + `backup.json.sbenc` completion rule.
- [x] **Lot 6 — Restore**
  - [x] `restore` (target.json, disk pre-flight, pause/resume, end-of-WAL path), receipt writer,
        `receipt check`.
- [x] **Lot 7 — Lab**
  - [x] `lab-recovery-pin`, `-up`, `-down`, `-drill` (S10) declared; the S1–S9, S11–S15 bodies
        are declared but refuse until implemented, so no scenario reports a pass it did not observe.
- [x] **Lot 8 — Operator surface and docs**
  - [x] `config render`, `doctor`, `replicate`, `prune`, `verify --deep`.
  - [x] `docs/recovery/RUNBOOK.md`, key and credential register template.
- [ ] **Lot N — Final validation**
  - [x] `make lint`, `make test`, `make check-no-python`, `make scope-check`,
        `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
