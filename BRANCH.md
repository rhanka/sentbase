# feat: jsonb concatenation operator and jsonb_build_object (ODB-SQL-25)

## Objective
Add the PostgreSQL `jsonb || jsonb` concatenation operator and the
`jsonb_build_object(...)` function to `crates/opendb-sql`, with PostgreSQL
semantics, error messages, NULL propagation, and unit plus end-to-end tests.

## Scope / Guardrails
- Scope limited to `crates/opendb-sql`.
- Make-only workflow; branch work in worktree `tmp/jsonb25`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-sql/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-node/**`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/jsonb25` and branch `feat/jsonb-concat-build-object`.
  - [x] Confirm scope boundaries; no `BRxx-EXn` exceptions needed.
- [x] **Lot 1 — jsonb `||` operator and `jsonb_build_object` in opendb-sql**
  - [x] Parse `||` (left-folded, top-level split) and variadic `jsonb_build_object(...)` in SELECT expressions; constant-fold both in literal positions (VALUES, SET, WHERE) via the shared evaluator.
  - [x] Evaluate with PostgreSQL semantics: object merge (right wins), array concatenation, array/scalar append and prepend, remaining pairs wrapped into a two-element array, NULL propagation for `||`, JSON null for NULL build_object values, PostgreSQL error messages (`InvalidInput`, reported as SQLSTATE 22023 by pgwire) for odd argument count and NULL keys.
  - [x] Unit tests for every case plus NULL propagation, parser tests, and one end-to-end SQL test (SELECT expressions and INSERT into a JSONB column).
  - [x] Lot gate: `make lint` + `make test` + `make check-no-python` + `make scope-check`.
- [x] **Lot N — Final validation**
  - [x] Gates run (see `.h2a/REPORT.md` for the Docker caveat and host equivalents).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
