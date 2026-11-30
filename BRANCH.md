# chore: migrate CloudNativePG package into sentbase as sentbase-cloudnative

## Objective
Replay the 26 opendb `feat/opendb-cloudnative-package` patches onto sentbase main and rename the package to `@sentropic/sentbase-cloudnative`, per owner decisions 2026-11-29.

## Scope / Guardrails
- Scope limited to the CloudNativePG package migration and rename.
- Make-only workflow; branch work in worktree `tmp/feat-sentbase-cloudnative`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `packages/**`
  - `tools/cnpg-lab/**`
  - `tests/cnpg-lab/**`
  - `docs/**`
  - `package.json`
  - `package-lock.json`
  - `tsconfig.json`
  - `vitest.config.ts`
  - `BRANCH.md`
  - `.h2a-lane.json`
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
  - (none)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/feat-sentbase-cloudnative` and scope boundaries.
  - [x] Write BRANCH.md and commit it first.
- [ ] **Lot 1 — Replay 26 opendb patches**
  - [ ] `git am -3 --committer-date-is-author-date` all patches, resolving conflicts for sentbase main.
  - [ ] Lot gate: `make lint` + `make test` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
- [x] **Lot 2 — Rename to sentbase-cloudnative**
  - [x] `git mv packages/opendb-cloudnative packages/sentbase-cloudnative`, rename package + references.
  - [x] Rename lab identifiers and sentbase-owned rendered prefixes; keep CNPG/upstream names.
- [ ] **Lot N — Final validation**
  - [ ] `make check`
  - [ ] `make scope-check`
  - [ ] Package build + pack dry-run through make if a target exists, else report it.
  - [ ] Write migrate report to `tmp/dossiers/cnpg-lane/migrate-report.md` (outside branch scope).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
