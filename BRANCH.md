# feat: INSERT ... SELECT and generate_series (ODB-SQL-23)

## Objective
Implement `INSERT INTO <table> [(columns)] SELECT ...` for any SELECT the
engine already supports (single-table, joined, expression, WHERE, ORDER BY,
LIMIT/OFFSET) and the set-returning `generate_series(start, stop [, step])`
for integers in FROM (including as an INSERT ... SELECT source), with
PostgreSQL semantics: column-count (42601) and type-coercion (42804) errors,
constraint SQLSTATEs (23505 unique, 23502 not-null, 23503 foreign key), one
all-or-nothing write, `INSERT 0 n` command tag, RETURNING, and a configurable
materialized-source row bound (SQLSTATE 54000 beyond it).

## Scope / Guardrails
- Scope limited to the SQL parser/executor, SQLSTATE message prefixes in the
  storage projection, and pgwire SQLSTATE decoding plus its end-to-end test.
- Make-only workflow; branch work in worktree `tmp/sql23`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- `generate_series` is integer-only: the engine has no interval type
  (`ColumnType`/`Value` carry no interval variant), so the timestamp overload
  is documented as unsupported rather than approximated.
- The bound defaults to 1,000,000 materialized source rows and is configurable
  on `SqlEngine` (`with_max_source_rows` / `set_max_source_rows`).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-sql/src/ast.rs`
  - `crates/opendb-sql/src/parser.rs`
  - `crates/opendb-sql/src/executor.rs`
  - `crates/opendb-storage/src/row_projection.rs`
  - `crates/opendb-node/src/pgwire.rs`
  - `tools/pgwire-smoke.ts` (BR23-EX1)
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `.track/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-node/src/database.rs`
  - `docs/integration/sentropic-on-opendb.md`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- BR23-EX1 (conductor, 2026-12-14): `tools/pgwire-smoke.ts` — reason: after ODB-PLAT-01 (#92) the smoke asserts the FK SQLSTATE, and this branch maps a foreign-key violation to PostgreSQL 23503 instead of 22023; impact: one expected code in the smoke; rollback: revert 13d1c7a together with the 23503 mapping.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/sql23` on branch `feat/sql-insert-select`, cut from main.
  - [x] Confirm scope boundaries above; no exception declared.
- [x] **Lot 1 — AST nodes**
  - [x] Add `Statement::InsertSelect`, `Statement::SelectSeries`, `SeriesSource` types.
  - [x] Lot gate: `make lint` + `make test-sql`
- [x] **Lot 2 — Parser**
  - [x] Parse `INSERT INTO t [(cols)] SELECT ... [RETURNING ...]` reusing every read-SELECT parser.
  - [x] Parse `FROM generate_series(...) [AS] alias[(col)]` with projection expressions, WHERE, ORDER BY, LIMIT/OFFSET.
  - [x] Parser unit tests for both forms and their malformed inputs.
  - [x] Lot gate: `make lint` + `make test-sql`
- [x] **Lot 3 — Executor**
  - [x] Execute series SELECTs with the configurable materialization bound (54000).
  - [x] Execute INSERT ... SELECT as one all-or-nothing write with `INSERT 0 n` and RETURNING.
  - [x] Prefix constraint/coercion errors with SQLSTATEs (23505, 23502, 23503, 42804, 42601).
  - [x] Executor unit tests (supported SELECT shapes, errors, atomicity, bound).
  - [x] Lot gate: `make lint` + `make test-sql` + `make test-storage`
- [x] **Lot 4 — pgwire**
  - [x] Decode the new SQLSTATE prefixes onto the wire.
  - [x] End-to-end pgwire test: INSERT ... SELECT from generate_series, tag and error code.
  - [x] Lot gate: `make lint` + `make test-node`
- [x] **Lot N — Final validation**
  - [x] `make lint`, `make test`, `make check-no-python`, `make scope-check`, attribution check. (`make test` fails only in pre-existing `opendb-consensus` raft timeouts; see `.h2a/REPORT.md`.)
  - [x] Report in `.h2a/REPORT.md`; commits left for conductor review (no push).
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.

## Review round 1 (ChatGPT)

- [x] Resolve series aliases and qualified references, and derive series result types before evaluation.
- [x] Bind implicit target columns and validate source types and target lists before scanning.
- [x] Check BIGINT assignment rounding and overflow, including wire SQLSTATE 22003.
- [x] Bound source materialization during execution.
- [x] Preserve RETURNING types and INSERT command tags for empty and nonempty results.
- [x] Reproduce all eight P1 findings on `e183703` with regression tests.

## Review round 2 (ChatGPT)

- [x] Reproduce the three P1 and the P2 findings on `c648697` with regression tests that fail before the fixes.
- [x] P1: keep an `unknown` literal untyped until assignment, so `INSERT ... SELECT '42'` resolves through the target column type (22P02 when its input function rejects the text).
- [x] P1: round a typed DOUBLE PRECISION source ties-to-even while a bare decimal constant keeps `numeric` half-away-from-zero.
- [x] P1: pass the reservation callback and reserve every primary and unique key before the record is validated, as INSERT VALUES does.
- [x] P2: check the materialization and scan bounds before the candidate row is built or projected.
- [x] No new source file: round 2 touches `crates/opendb-sql/src/executor.rs` and this file.

## Review round 3 (ChatGPT)

- [x] Reproduce the P1 findings on `e369bc1` with regression tests that fail before the fixes.
- [x] P1-2: an out-of-range BIGINT literal reports 22003 (`int8in` overflow) instead of 22P02, and a malformed literal keeps 22P02.
- [x] P1-3: implement PostgreSQL's assignment cast matrix for INSERT ... SELECT — every source assigns to TEXT through the automatic I/O conversion, while a typed TEXT source into JSONB is refused with 42804 and an unknown literal is parsed as JSONB.
- [x] P1-1 deferred by the conductor: the engine stores decimal literals as `f64` everywhere, so exact values such as `9007199254740993.0` need a separate engine item; the literal representation is untouched.
- [x] No new source file: round 3 touches `crates/opendb-sql/src/executor.rs` and this file.

## Review round 4 (ChatGPT)

- [x] Reproduce the P1 and the P2 findings on `83f197c` with regression tests that fail before the fixes.
- [x] P1: drop the BIGINT and TEXT assignment casts to TIMESTAMP from the matrix, so a typed integer or a typed TEXT source is refused with 42804 while an `unknown` literal is still parsed by the timestamp input function.
- [x] P2: implement PostgreSQL 16's BIGINT input syntax for an `unknown` literal — surrounding whitespace, one optional sign, single digit separators, and the `0x` / `0o` / `0b` base prefixes — with the 22P02 syntax error still ahead of the 22003 range error.
- [x] No new source file: round 4 touches `crates/opendb-sql/src/executor.rs` and this file.

## Review round 5 (ChatGPT)

- [x] Reproduce the P1 and the P2 findings on `83ceac9` with regression tests that fail before the fixes.
- [x] P1: validate every `unknown` literal against its target column before the source query runs, through the same assignment and coercion as the per-row path, so a rejected literal fails even when the source yields no row.
- [x] P2: report a BIGINT literal overflow (22003) as soon as the accumulator passes the signed limit, as PostgreSQL 16's `pg_strtoint64_safe` does, so it precedes any later invalid character, while an invalid character reached first stays 22P02.
- [x] No new source file: round 5 touches `crates/opendb-sql/src/executor.rs` and this file.

## Review round 6 (ChatGPT)

- [x] Reproduce the P1 and the P2 findings on `414e30e` with regression tests that fail before the fixes.
- [x] P1: a DOUBLE PRECISION `unknown` literal that overflows, or underflows to zero, reports 22003 as PostgreSQL's `float8in` does, while the `Infinity`, `-Infinity` and `NaN` spellings (and subnormal results) stay accepted.
- [x] P2: BIGINT input checks the accumulator capacity during the scan but the signed range after the whole token is validated, so `9223372036854775808x` reports 22P02 while a capacity overflow reached during the scan still reports 22003.
- [x] No new source file: round 6 touches `crates/opendb-sql/src/executor.rs` and this file.

## Review round 7 (linear replay, ChatGPT)

- [x] Reproduce the P1 and the P2 findings on `e835bc3` with extended-protocol tests that fail before the fixes (Parse/Describe/Bind/Execute).
- [x] P1: `analyze()` describes a `generate_series` read from the AST alone — names, wire types and every projection/WHERE/ORDER BY reference — so Describe answers a RowDescription without running the series, and Bind checks the result-format count.
- [x] P1: `analyze()` describes `INSERT ... SELECT ... RETURNING` from the target catalog, validating the target table and columns and analyzing the source, so an invalid statement fails at Parse instead of after the write.
- [x] P2: `bound_read()` covers `SelectSeries`, so the remaining session budget caps the series before it materializes and the retention error replaces the source-bound error in an almost-full session.
- [x] Series shapes are described but not promised across Parse/Bind: substituting a parameter can change a projection expression's type, which would break the "cached plan must not change result type" check.
- [x] No new source file: round 7 touches `crates/opendb-sql/src/executor.rs`, `crates/opendb-node/src/pgwire.rs` and this file.

## Review round 8 (rebase r2, Wonder)

- [x] Rebase onto `origin/main` (toolchain image from PR #89) as `feat/sql-insert-select-v3`: the 21 commits replay with every patch identical, so no conflict needed a decision and `BRANCH.md` keeps this branch's scope.
- [x] Reproduce the P2-1 finding on the rebased branch with an extended-protocol test (`series_projection_keeps_a_declared_parameter_type`).
- [x] P2-1: `describe_shape` applies the declared parameter OIDs to a `Shape::Series` description and Bind fills `param_columns` for a series, so `SELECT $1 FROM generate_series(1, 2) AS g(n)` reports INT4 in Describe 'S' and encodes the bound value against INT4, as `SELECT $1` does on main.
- [x] `select_list_params` scans only the projection, ending at a top-level `FROM`, so the series source no longer becomes part of the last select item.
- [x] No new source file: round 8 touches `crates/opendb-node/src/pgwire.rs` and this file.
