# Feature: Composite SQL primary keys

## Objective
Support ordered table-level primary keys across SQL execution and WAL replay (ODB-SQL-24).

## Scope / Guardrails
- Limit changes to SQL parsing and execution, row projection, and PostgreSQL error reporting.
- Use Make in the SQL24 worktree and commit through `make commit`.
- Keep single-column WAL records compatible. No new dependencies or Python.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-common/src/error.rs`
  - `crates/opendb-node/src/pgwire.rs`
  - `crates/opendb-sql/src/parser.rs`
  - `crates/opendb-sql/src/executor.rs`
  - `crates/opendb-storage/src/commit_stream.rs`
  - `crates/opendb-storage/src/row_projection.rs`
  - `crates/opendb-storage/tests/wal_golden.rs`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `.track/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-consensus/**`
- **Exception process**:
  - Declare a `BR24-EXn` with rationale, impact, and rollback before changing restricted paths.

## Feedback Loop
- [x] No scope exceptions needed.
- [x] Git index is read-only in this workspace; the delivery report records the commit plan.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline and constraints**
  - [x] Confirm worktree, branch, and harness branch check.
  - [x] Confirm scope boundaries.
- [x] **Lot 1 — Ordered primary key metadata and row projection**
  - [x] Preserve single-column WAL reads and enforce composite identity in storage.
- [x] **Lot 2 — SQL entry points and PostgreSQL diagnostics**
  - [x] Parse table-level keys and resolve full-key predicates.
  - [x] Cover composite INSERT, UPDATE, DELETE, and ON CONFLICT.
  - [x] Verify SQLSTATE 23505 and protocol DETAIL.
- [x] **Lot 3 — Final validation**
  - [x] Run `make lint`, `make test`, `make check-no-python`, and `make scope-check`.
