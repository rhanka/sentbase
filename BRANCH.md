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
  - `crates/opendb-node/src/database.rs`
  - `crates/opendb-node/src/pgwire.rs`
  - `crates/opendb-sql/src/ast.rs`
  - `crates/opendb-sql/src/parser.rs`
  - `crates/opendb-sql/src/executor.rs`
  - `crates/opendb-storage/src/commit_stream.rs`
  - `crates/opendb-storage/src/row_projection.rs`
  - `crates/opendb-storage/tests/wal_golden.rs`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `.track/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Cargo.toml`
  - `crates/opendb-consensus/**`
- **Exception process**:
  - Declare a `BR24-EXn` with rationale, impact, and rollback before changing restricted paths.

## Feedback Loop
- [x] BR24-EX1 allows `Cargo.toml` for the existing serde_json dependency's arbitrary-precision feature. It preserves decimal digits for JSONB key equality through parsing and replay. Rollback: revert the feature together with JSONB key canonicalization.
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

## ChatGPT review round

- [x] P0: Reject non-finite float literals and prevent WAL serialization of non-finite values. Regressions check SQLSTATE `22003` and durability of the WAL prefix.
- [x] P1: Canonicalize JSONB numeric keys at full decimal precision, including nested numbers. A replay regression checks duplicate and distinct keys.
- [x] P1: Validate conflict targets against enforced constraints and reject unsupported actions and predicates. The pgwire regression checks `42P10` and `0A000`.
- [x] P1: Resolve concurrent conflict inserts under the write sequencer. The concurrency regression checks return counts and persisted records.
- [x] P1: Preserve INSERT RETURNING rows and emit `INSERT 0 n`. The pgwire regression covers inserted, skipped, and mixed batches.
- [x] P2: Persist explicitly named primary keys and report their names in duplicate diagnostics. The regression checks the wire response after replay.
- [x] P2: Report `23502` when an inserted key component is NULL or omitted. The pgwire regression covers both.
- [x] P2: Exercise durable composite rekeying after reopen, ignore a torn frame, and append on the recovered WAL.
