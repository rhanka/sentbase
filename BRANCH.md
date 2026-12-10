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
- BR25-EX1 exception (conditional path `crates/opendb-node/**`): pgwire
  must emit SQLSTATE 54001/22P02/42883 and the HINT field for the new
  jsonb errors. Impact is limited to error-response encoding in
  `crates/opendb-node/src/pgwire.rs`. Rollback: revert that hunk; the
  SQL-layer messages stay valid and wire codes fall back to the coarse
  variant mapping.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/jsonb25` and branch `feat/jsonb-concat-build-object`.
  - [x] Confirm scope boundaries; exception BR25-EX1 declared for pgwire error encoding (see Feedback Loop).
- [x] **Lot 1 — jsonb `||` operator and `jsonb_build_object` in opendb-sql**
  - [x] Parse `||` (left-folded, top-level split) and variadic `jsonb_build_object(...)` in SELECT expressions; constant-fold both in literal positions (VALUES, SET, WHERE) via the shared evaluator.
  - [x] Evaluate with PostgreSQL semantics: object merge (right wins), array concatenation, array/scalar append and prepend, remaining pairs wrapped into a two-element array, NULL propagation for `||`, JSON null for NULL build_object values, PostgreSQL error messages (`InvalidInput`, reported as SQLSTATE 22023 by pgwire) for odd argument count and NULL keys.
  - [x] Unit tests for every case plus NULL propagation, parser tests, and one end-to-end SQL test (SELECT expressions and INSERT into a JSONB column).
  - [x] Lot gate: `make lint` + `make test` + `make check-no-python` + `make scope-check`.
## Review round 1 (DeepSeek)
- [x] P0: lint green — `args.as_chunks::<2>()` replaces `chunks_exact` under clippy `-D warnings`.
- [x] P1: `||` type gate — text concatenation for text operands (`'a' || 'b'` = `ab`, `'a' || 1` = `a1`); jsonb concatenation only when an operand is typed jsonb (`::jsonb` cast, jsonb column value, `jsonb_build_object` result); `1 || 2` raises 42883. Tests cover text||text, text||number, jsonb||jsonb, and mixed operands.
- [x] P1: PostgreSQL error texts for `jsonb_build_object` — odd count `argument list must have even number of elements` plus HINT, NULL key `argument N: key must not be null`, SQLSTATE 22023; pgwire emits the HINT field (BR25-EX1).
- [x] P1: expression recursion bounded (depth 100 across parens, casts, nested calls) with SQLSTATE 54001; deep-nesting tests for SELECT and VALUES.
- [x] P1: text values are JSON strings, never re-parsed (`jsonb_build_object('k', 'true')` = `{"k": "true"}`); invalid jsonb cast or concat input raises 22P02.
- [x] P2: cast suffix after concatenation (`(a || b)::jsonb`); case-insensitive `jsonb_build_object`; WHERE predicate LHS expressions (`data || ... = ...`) with a clear unsupported-LHS error otherwise; ISO `T` separator for timestamps inside JSON; INSERT/WHERE jsonb evaluation deferred until after table resolution (42P01 wins over jsonb runtime errors).
- [x] Gates (host equivalents; the Docker daemon is unavailable in the fix sandbox, so `make` fails at its toolchain step): `cargo fmt --check`, workspace clippy `-D warnings`, opendb-sql 119 tests, opendb-node 70 tests, workspace tests green except one consensus raft timing test that passes isolated; no-Python scan clean; `node tools/scope-check.mjs` OK (5 paths, BR25-EX1).
- [x] **Lot N — Final validation**
  - [x] Gates run (see `.h2a/REPORT.md` for the Docker caveat and host equivalents).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
