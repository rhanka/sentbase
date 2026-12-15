# test: composite primary key residual P2 gaps (ODB-SQL-30)

## Objective
Close the residual P2 test gaps from the ODB-SQL-24 review (PR #69): add
3-column and 4-column composite primary key tests across SQL execution and
storage row projection, and add end-to-end pgwire extended-protocol tests
driving `handle_parse`, `handle_bind`, and `handle_execute` over a real
authenticated connection with composite-key tables.

## Scope / Guardrails
- Test-only lot; fix the engine only if a new test exposes a real defect
  (recorded as a finding with pre-fix evidence).
- Make-only workflow; branch work in worktree `tmp/sql30`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-sql/src/**`
  - `crates/opendb-node/src/pgwire.rs`
  - `crates/opendb-storage/src/**`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `deploy/**`
  - `tools/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `.track/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-node/src/database.rs`
  - `crates/opendb-storage/tests/**`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/sql30` on branch `test/sql-composite-key-gaps`, cut from `origin/main`.
  - [x] Confirm scope boundaries in `BRANCH.md` and run `make scope-check`.
- [x] **Lot 1 — Gap 1: 3-column and 4-column composite primary keys**
  - [x] Add 3-column and 4-column composite PK tests in `crates/opendb-sql/src/executor.rs`: create, insert, duplicate detection (`23505` with constraint name), NULL/omitted component (`23502`), lookup/UPDATE/DELETE by full key, rekey of one component, `ON CONFLICT` on full key, FK referencing a 3-column key, and WAL replay durability after reopen.
  - [x] Add 3-column and 4-column composite PK projection & rebuild tests in `crates/opendb-storage/src/row_projection.rs`.
  - [x] Lot gate: `make lint` + `make test-sql` + `make test-storage`
- [x] **Lot 2 — Gap 2: end-to-end pgwire extended protocol for composite keys**
  - [x] Add end-to-end pgwire tests in `crates/opendb-node/src/pgwire.rs` using `serve_on(..., startup::TlsOffering::plaintext(), test_verifiers())` driving Parse/Bind/Execute over a real TCP connection: Bind parameter substitution into key columns for `INSERT`, `SELECT ... WHERE a = $1 AND b = $2` (and verify `(a, b) = ($1, $2)` behaviour: rejected at Parse with `42601` `sql error: unsupported WHERE predicate LHS expression: (a, b)`), `UPDATE`, `DELETE`; duplicate via Bind returning `23505` with constraint name; NULL parameter for key column returning `23502` with column name; binary-format `INT4` and `TEXT` parameters.
  - [x] Lot gate: `make lint` + `make test-node`
- [x] **Lot 3 — Review R1 remediation & final validation**
  - [x] Remediate P2-1..P2-5 from `.h2a/REVIEW-sql30-pr96-wonder.md`: pin `23503` + `child_triple_fk` on FK violations & replay; split storage NULL vs omitted key checks and pin exact `NotNullViolation`/`InvalidInput`/`DuplicateKey` fields; assert 3-col replay payload values; pin `NotNullViolation` `table`/`column` and wire `23502` column message; add extended-protocol `WHERE (a, b) = ($1, $2)` test asserting `42601`.
  - [x] Gates one at a time: `make lint`, `make test-sql`, `make test-node`, `make test`, `make check`, `make scope-check`, `make check-no-python`.
  - [x] Write concise report to `.h2a/SQL30-R1-REPORT.md` and run `make clean-target` at the end.
  - [ ] Follow-up (out of test-only scope): support PostgreSQL row-value comparison `WHERE (a, b) = ($1, $2)` in `opendb-sql` parser/executor (currently rejected at Parse with SQLSTATE `42601`).
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
- [x] **Lot 4 — Review R2 remediation (assertion strength only, no production change)**
  - [x] P1-1 `crates/opendb-node/src/pgwire.rs`: the composite CRUD test now inserts `(7, alpha)`, `(8, beta)`, `(7, gamma)` and `(9, alpha)`, so one row shares the first key component and another the second. Every keyed statement asserts its exact tag and the exact whole-table row set (binary formats, sorted by wire bytes) afterwards: the keyed SELECT returns only its own row, the value UPDATE and the rekey each report `UPDATE 1` and leave the siblings untouched, and the DELETE targets `(9, gamma)`, a row sharing `a` with `(9, alpha)` and `b` with `(7, gamma)`, so dropping either half of the predicate also deletes a second row and fails the tag and the surviving set.
  - [x] P1-2 `crates/opendb-sql/src/executor.rs`: the 3-column and 4-column replay tests read the whole table back as sorted tuples (key columns and payload) and compare both the live engine and the replay against the same expected set, which includes the reordered-column insert `r4` (written as `(c, b, a) = (1, 'y', 1)`) and the row `reused` that refills the key the rekey freed.
  - [x] P1-3 `crates/opendb-storage/src/row_projection.rs`: the incremental projection and the rebuild are each compared to the expected `key -> {column: value}` maps, so a rekey that moves the key while leaving the stale values under it fails instead of matching a shared implementation defect.
  - [x] P2: the `42601` tuple-form assertion is unchanged and now carries a comment marking it as a temporary characterisation tracked as Track ODB-SQL-32 (PostgreSQL supports row-value equality; `0A000` would be the interim code). The authenticated test server helper documents that it uses loopback Trust authentication, not SCRAM.
  - [x] Prove each strengthened assertion locally, then revert (never committed): a keyed SELECT forced to a scan with `any()` predicate semantics failed with `12DDDCZ` instead of `12DCZ`; value breaks on the post-UPDATE sibling, on the post-DELETE survivors, on the replayed `r4` and `reused` rows and on the projected `c` value each failed their own assertion.
  - [x] Gates one at a time: `make lint`, `make test`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution`.
  - [x] Report `.h2a/SQL30-R2-REPORT.md`; commit via `make commit`; `make clean-target` at the end.
- [x] **Lot 5 — Review R3 remediation (assertion strength only, no production change)**
  - [x] P1-2 residual `crates/opendb-sql/src/executor.rs`: the reordered-column insert `r4` is now `(c, b, a) = (4, 'y', 1)` and is expected back as `(a, b, c) = (1, 'y', 4)` before and after replay, so a replay that swaps `a` and `c` fails.
  - [x] P2 `crates/opendb-node/src/pgwire.rs`: the rejected-write test ends with an exact whole-table read (`(1, one, v1)`, `(2, two, v2)`), so a partial mutation left by a duplicate, NULL or omitted-key error fails.
  - [x] Gates: `make lint`, `make test-sql`, `make check` (exit 0), `make scope-check`. One earlier `make check` hit the known Raft snapshot timing flake (Track ODB-RAFT-12) and one standalone `make test-node` run hit lock-wait timeouts in `session_txn` under host load 24; neither touches this lot.
