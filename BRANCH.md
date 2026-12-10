# feat: Port pgbench-runner.sh (Bash) to TypeScript

## Objective
Port `tools/pgbench-runner.sh` to TypeScript under `tools/` (Node 24 built-ins only, run through the existing tsx/vitest toolchain) with the same env/CLI interface, outputs and exit codes, remove the Bash script, update its references, and add unit tests with pgbench mocked. Track item ODB-GOV-02.

## Scope / Guardrails
- Scope limited to the pgbench runner port, its tests, and the three reference updates named in the dossier.
- Make-only workflow; branch work in worktree `tmp/pgbench-ts` (branch `feat/pgbench-runner-ts`).
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- The Bash script has no Make target, so no Makefile change is needed and no exception is declared.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `tools/pgbench-runner.ts`
  - `tools/pgbench-runner.sh`
  - `tests/tools/**`
  - `handover.md`
  - `docs/bench/pgbench-phase-a-2026-05-22.md`
  - `docs/roadmap/perf-vs-transactional-2026-05-22.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `.track/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.
  - No exception is declared in this branch: the Bash script had no Make target, so `Makefile` stays untouched and hypothetical exception `BR-PGB-EX1` is not needed.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/pgbench-ts` on branch `feat/pgbench-runner-ts` and read `rules/MASTER.md`.
  - [x] Confirm scope boundaries; no `BR-PGB-EX1` exception needed (no Make target for the Bash script).
- [x] **Lot 1 — TypeScript port**
  - [x] Implement `tools/pgbench-runner.ts` (Node built-ins only) with identical env vars, outputs, log paths and exit codes.
  - [x] Add unit tests in `tests/tools/pgbench-runner.test.ts` covering argument parsing, command construction and result parsing, with pgbench mocked.
  - [x] Remove `tools/pgbench-runner.sh` and update references in `handover.md`, `docs/bench/pgbench-phase-a-2026-05-22.md` and `docs/roadmap/perf-vs-transactional-2026-05-22.md`.
  - [x] Lot gate: `make lint` + `make check-ts` + `make vitest MAXWORKERS=2` + `make check-no-python` + `make scope-check`
- [x] **Lot 2 — Review round 1 (DeepSeek review, verdict CHANGES → fixed)**
  - [x] P1: SIGINT/SIGTERM now run the former `trap cleanup EXIT` (PG container, opendb-node child, data dir) and exit 130/143; the opendb-node child carries an `error` listener.
  - [x] P2: empty inline values rejected, `--skip-pg=0|false` honoured, numeric env accepted like Bash, dead `parsePgbenchLog` removed, unspawnable docker is rc 127, plus the listed test gaps.
  - [x] Lot gate: `make lint` + `make check-ts` + `make vitest MAXWORKERS=2` + `make check-no-python` + `make scope-check`.
- [x] **Lot N — Final validation**
  - [x] Gates green (see `.h2a/REPORT.md`); conductor commits per the commit plan there.
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
