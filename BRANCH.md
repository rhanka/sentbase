# chore: remove machine-specific paths from the Makefile

## Objective
Track item ODB-GOV-09: the Makefile hard-codes one developer's home directory
(`SENTROPIC_ROOT ?= /home/antoinefa/src/sentropic/api`). Replace it with an
environment/command-line variable with no machine-specific default, fail with a
clear message when it is unset, document it, and guard against regressions with a
vitest scan. Every other target keeps working unchanged on this machine.

## Scope / Guardrails
- Scope limited to `Makefile` (SENTROPIC_ROOT only), a new guard test under
  `tests/tools/`, the developer documentation in `README.md`, and this `BRANCH.md`.
- Make-only workflow (`nice -n 19 make …`); branch work in worktree `tmp/mkpaths`,
  branch `chore/makefile-portable-paths`, cut from `main`.
- Commits via `make commit`; no AI/agent attribution (hook + CI). The builder does
  not commit or push; the conductor commits.
- Zero Python. All new text in English. Never touches `.track`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `tests/tools/**`
  - `README.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `rust-toolchain.toml`
  - `Dockerfile*`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `.track/**`
  - `harness.profile.json`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile` — remove the machine-specific `SENTROPIC_ROOT` default, BR20-EX1.
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- Exception BR20-EX1 declared below before any `Makefile` edit.

### BR20-EX1 — `Makefile` is a default forbidden path
- **Rationale**: `Makefile` is listed in `harness.profile.json`
  `forbiddenPathDefaults`. Track item ODB-GOV-09 cannot be done without editing
  it: it set `SENTROPIC_ROOT ?= /home/antoinefa/src/sentropic/api`, an
  absolute path from one developer's machine, so the `audit-sentropic-*` targets
  silently point at a directory that does not exist anywhere else.
- **Impact**: limited to the `SENTROPIC_ROOT` variable and its four
  `audit-sentropic-*` targets. The variable becomes required: unset or pointing
  at a missing directory now stops with an explicit message. This is wider than
  the old raw grep errors: `audit-sentropic-tables`, `audit-sentropic-types`
  and `audit-sentropic-grep` used to die with a grep error on a wrong path,
  while `audit-sentropic-verbs` silently printed ten zero rows and exited 0.
  Each target now also validates the paths it reads (`src/db/schema.ts`,
  `drizzle/*.sql`, `src/`) under `SENTROPIC_ROOT` and quotes the value, so a
  directory that merely exists but is not a sentropic checkout fails with a
  named message instead of a grep error or zero rows. On this machine the
  targets resolve identically with `SENTROPIC_ROOT` passed on the command line
  or via the environment (shown by `make -n`). No other target, recipe or
  variable changes behaviour. The
  `/usr/local/bin/node` strings inside the `toolchain` target stay: they are
  paths inside the pinned Node container image, not host paths. `.githooks/`,
  `tools/*.sh` and `tools/*.mjs` were scanned and contain no `/home/` or
  `/Users/` path, so they are not touched.
- **Rollback**: restore the single `SENTROPIC_ROOT ?= …` line and drop the guard
  and expected-path lines in the four audit targets (one `Makefile` hunk); the
  guard test and the README section can be removed with it. No commit history
  rewrite needed.

## Review round 1 (DeepSeek)

- [x] P1: exception renamed to `BR20-EX1`, the numeric form required by
  `exceptionIdPattern`; `Makefile` removed from Allowed Paths so the exception
  is the sole grant and `scope-check` passes on the exception alone.
- [x] P2: guard test now covers `$(HOME)/`, `${HOME}/`, `~/`, `~<user>/` and
  `C:\Users\` forms, scans included files and root `*.mk` files, and asserts
  every `audit-sentropic-*` target refuses an unset, missing, or wrong
  `SENTROPIC_ROOT` while still running against a valid checkout.
- [x] P2: audit targets quote `$(SENTROPIC_ROOT)` and validate the files they
  read (`src/db/schema.ts`, `drizzle/*.sql`, `src/` with `.ts` files).
- [x] P2: impact note corrected (`audit-sentropic-verbs` previously printed
  ten zero rows and exited 0); Lot 2 was ticked in `8a0a7a8` before its test
  landed in `c608db8` — this fix updates the test and this file together.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/mkpaths` and branch `chore/makefile-portable-paths`.
  - [x] Confirm scope boundaries and declare `BR20-EX1` exception before editing `Makefile`.
  - [x] Scan `Makefile`, `.githooks/`, `tools/*.sh`, `tools/*.mjs` for absolute user/home/host paths: only `Makefile:449` matched.
- [x] **Lot 1 — Portable SENTROPIC_ROOT**
  - [x] Drop the hard-coded default; require `SENTROPIC_ROOT` with a clear error in `audit-sentropic-tables`, `audit-sentropic-types`, `audit-sentropic-verbs`, `audit-sentropic-grep`.
  - [x] Document `SENTROPIC_ROOT` and the other overridable make variables in `README.md`.
  - [x] Lot gate: `make -n` dry runs for each changed target, with and without `SENTROPIC_ROOT`.
- [x] **Lot 2 — Guard test**
  - [x] Add `tests/tools/makefile-paths.test.ts`: fails if a machine-specific path (`/home/`, `/Users/`, `$(HOME)/`, `~/`, `C:\Users\`) appears in `Makefile` or its includes, and asserts each `audit-sentropic-*` target refuses an invalid `SENTROPIC_ROOT`.
- [ ] **Lot 3 — Final validation**
  - [ ] `make lint`, `make check-ts`, `make vitest MAXWORKERS=2`, `make check-no-python`, `make scope-check`.
  - [ ] PR body = this `BRANCH.md`; owner sign-off; remove `BRANCH.md` in the last commit before merge.
