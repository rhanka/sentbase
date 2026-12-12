# Feature: Composite SQL primary keys

## Objective
Support ordered table-level primary keys across SQL execution and WAL replay (ODB-SQL-24).

## Scope / Guardrails
- Limit changes to SQL parsing and execution, row projection, and PostgreSQL error reporting.
- Use Make in the SQL24 worktree and commit through `make commit`.
- Keep single-column WAL records compatible. No new dependencies or Python.
- The storage manifest change restores the exact declaration from `origin/main`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-common/src/error.rs`
  - `crates/opendb-node/src/database.rs`
  - `crates/opendb-node/src/pgwire.rs`
  - `crates/opendb-sql/src/ast.rs`
  - `crates/opendb-sql/src/parser.rs`
  - `crates/opendb-sql/src/executor.rs`
  - `crates/opendb-storage/Cargo.toml`
  - `crates/opendb-storage/src/commit_stream.rs`
  - `crates/opendb-storage/src/row_projection.rs`
  - `crates/opendb-storage/tests/wal_golden.rs`
  - `Cargo.lock`
  - `tools/pgwire-smoke.ts` (parity smoke expectations follow the PostgreSQL SQLSTATEs this branch returns)
  - `crates/opendb-storage/src/lib.rs`
  - `crates/opendb-storage/src/jsonb.rs`
  - `crates/opendb-storage/src/wal.rs`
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
- [x] BR24-EX1 withdrawn. Restore the workspace's original serde_json declaration.
- [x] BR24-EX2 activates the existing MIT-licensed workspace `rust_decimal` declaration in storage and records the resolved graph in `Cargo.lock`. Storage enables serde_json's float round-trip parser to retain native numeric values across WAL decoding. Rollback: revert this manifest and lockfile change together with the JSONB key and WAL changes.
- [x] BR24-EX3 withdrawn. Restore the original serde_json declaration and store canonical JSONB keys explicitly.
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

## Review round 2 (ChatGPT)

- [x] P0: Preserve the original constraint comparisons and physical primary keys when replaying unmarked records. A legacy WAL containing UNIQUE JSONB values `1` and `1.0` keeps both rows. Marked writes check against both historical and new rows with semantic equality. This allows recovery without losing rows or admitting new duplicates.
- [x] P1: Restrict the write sequencer to the autocommit statement or durable COMMIT. The commit worker validates buffered writes atomically against the live WAL. If a concurrent duplicate invalidates a transaction that already returned an INSERT result, COMMIT returns retryable SQLSTATE `40001`. The regression exercises unrelated writes and atomic rollback after a late conflict.
- [x] P1: Use one exact decimal comparison over serde_json's native number representation for single and composite primary keys, UNIQUE, and conflict arbitration. Cover legacy primary key aliases, out-of-range textual fallback, and new writes after replay.
- [x] P1: Reject a UNIQUE constraint that shares the primary key name with SQLSTATE `42P07`. Resolve conflict targets by constraint identity.
- [x] P1: Use the same JSONB equality for foreign key lookup and referential actions, including after replay.
- [x] P2: Group equal JSONB numbers together and sort numbers by numeric value. Remove arbitrary-precision serde_json storage and verify that native numbers round-trip through the WAL.

## Review round 3 (ChatGPT)

- [x] P1: Retain exact JSONB decimal tokens during SQL input and WAL decoding. Regressions distinguish adjacent values above the binary64 exact-integer range and reject an equivalent exponent spelling after replay.
- [x] P1: Reserve primary and unique keys through transaction end. Regressions cover competing inserts after COMMIT and ROLLBACK, unrelated key writes, and arbitration while a unique value is being deleted.
- [x] P1: Refresh each conflict statement and reapply pending records. A regression covers a batch that sees both the transaction's previous insert and a separately committed tuple.
- [x] P1: Apply declared ON UPDATE actions during composite rekeying. A regression checks cascading rekeys after replay and rollback when another reference restricts the cascade.
- [x] P1: Reject explicit primary key names colliding with a relation in the implicit schema. A regression checks SQLSTATE `42P07` across tables and name reuse after DROP.
- [x] P2: Compare JSONB objects in length-first key storage order and rank an empty top-level array below null.
- [x] P2: Remove the storage dependency on `rust_decimal` and replace the workspace-wide `float_roundtrip` feature. The WAL regression checks bit-for-bit round trips for Float64, including negative zero and subnormals.

The WAL marker is optional for reads and absent from legacy records. Older binaries cannot read marked records. Numbers already rounded by older writers retain their persisted value during replay.

## Review round 4 (ChatGPT)

- [x] P0: Validate the commit version and exercise legacy JSONB decoding through real WAL frames, including objects with serde's internal token spelling.
- [x] P1: Reserve candidate keys before constraint checks and retry against refreshed state when a concurrent delete releases a UNIQUE value.
- [x] P1: Check table, index and constraint relation names in the same namespace.
- [x] P1: Evaluate composite self-references against the staged row during rekeying.
- [x] P1: Discard the deadlock victim's buffered writes and retain SQLSTATE `25P02` until ROLLBACK.
- [x] P1: Enforce PostgreSQL JSONB numeric range with SQLSTATE `22003` and persist exact canonical keys.
- [x] P2: Emit deadlock SQLSTATE `40P01` over pgwire.
- [x] P2: Withdraw BR24-EX3, restore the original serde_json features and retain legacy WAL compatibility.

## Review round 5 (ChatGPT)

- [x] **P1** Reserve the old and new keys of staged cascading updates before uniqueness checks. A concurrent DELETE regression verifies that the waiting transaction refreshes its view and commits the cascade.
- [x] **P1** Preserve primary key and index names through table rename and WAL replay. Regressions cover the namespace, named conflict handling, and tables created by earlier writers.
- [x] **P1** Bound JSONB object and array construction by parser depth and PostgreSQL numeric limits. Regressions cover depth overflow and SQLSTATE `22003` for numbers already stored by older writers.
- [x] **P2** Allocate the first available PostgreSQL-style implicit primary key name in the shared namespace and persist it in the CREATE TABLE record.

The new rename WAL field defaults to historical behavior when replaying an older record. Readers need the updated binary to replay records containing the new field.

## Review round 6 (ChatGPT)

- [x] **P1** Update foreign key references atomically on table rename. A WAL regression renames both the parent and the child, rekeys the composite parent, reopens the database, and rekeys it again.
- [x] Preserve historical replay for rename records written before the foreign key update was recorded.
