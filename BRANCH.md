# feat: COPY <table> FROM STDIN in text and CSV format (ODB-SQL-22)

## Objective
Add `COPY <table> [(columns)] FROM STDIN` to the pgwire front end and to
`crates/opendb-sql`: text format (tab delimiter, `\N` NULL, backslash escapes,
`\.` end marker) and CSV format (`WITH (FORMAT csv, HEADER, DELIMITER, NULL,
QUOTE)`), inserted through the existing SQL execution path as one transaction
and reported with the `COPY n` command tag.

## Scope / Guardrails
- Scope limited to `crates/opendb-sql` and the pgwire/session layer of `crates/opendb-node`.
- Make-only workflow; branch work in worktree `tmp/sql22`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-sql/src/ast.rs`
  - `crates/opendb-sql/src/copy.rs`
  - `crates/opendb-sql/src/executor.rs`
  - `crates/opendb-sql/src/lib.rs`
  - `crates/opendb-sql/src/parser.rs`
  - `crates/opendb-node/src/database.rs`
  - `crates/opendb-node/src/pgwire.rs`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `Dockerfile*`
  - `docker-compose*.yml`
  - `LICENSE`
  - `.track/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-common/**`
  - `crates/opendb-storage/**`
  - `docs/**`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- `BR22-EX1` — conditional path `crates/opendb-storage/src/row_projection.rs`, to publish the
  constraint predicates the INSERT path already applies (`KeyEquality`, `has_unique_conflict`,
  `fk_reference_matches`) so COPY calls them instead of duplicating them.
  - Reason: the merge review requires one shared predicate; a private one cannot be called from
    `crates/opendb-sql`.
  - Impact: two `pub` markers and one extraction of an inline closure, no behaviour change for
    INSERT (same comparison, same error paths).
  - Rollback: revert the commit; COPY keeps local copies and the divergence returns.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/sql22` and branch `feat/sql-copy-from-stdin`.
  - [x] Confirm scope boundaries; no `BRxx-EXn` exceptions needed.
- [x] **Lot 1 — Syntax and options in opendb-sql**
  - [x] `Statement::CopyFromStdin` in `ast.rs` with `CopyOptions` (format, header, delimiter, NULL marker, quote) and the `with_copy_data` attach point.
  - [x] `parse_copy` in `parser.rs`: `COPY <table> [(cols)] FROM STDIN [[WITH] (option, ...)]`, option validation, `COPY ... TO` and server-side-file forms rejected.
- [x] **Lot 2 — Text and CSV decoders**
  - [x] `copy.rs`: text reader (tab default, `\N`, `\b \f \n \r \t \v \\`, octal and `\xHH` escapes, CRLF, `\.` end marker) and CSV reader (quote doubling, embedded newlines, quoted empty vs NULL, HEADER skip, custom delimiter/NULL/QUOTE).
  - [x] Unit tests for both decoders: escapes, NULL, quotes, embedded newlines, malformed input.
- [x] **Lot 3 — Execution path**
  - [x] `prepare_copy_from_stdin` in `executor.rs`: schema-driven field typing, one `CommitRecord` with one `InsertRow` per row, `COPY n` tag, 22P04 bad-copy-data errors.
  - [x] `SqlEngine::copy_target_columns` so the wire layer can answer `CopyInResponse` before the payload.
- [x] **Lot 4 — pgwire copy sub-protocol**
  - [x] `CopyInResponse` / `CopyData` / `CopyDone` / `CopyFail` in `pgwire.rs`, with 57014 on CopyFail, 08P01 on protocol violation, 42P01 for an unknown table before any data.
  - [x] `Session::begin_copy` (resolves and pins the target layout; never replays the WAL inside an open transaction).
  - [x] Unit tests for the parsers plus one pgwire test driving the sub-protocol end to end (text, CSV, CopyFail, all-or-nothing rollback).
  - [x] Lot gate: `make lint` + `make test` + `make check-no-python` + `make scope-check`.
- [x] **Lot 5 — Rebase onto PR #76 (extended query protocol)**
  - [x] Replayed the 24 commits on `origin/main` (`ceb536b`), keeping both features: PR #76's session transaction state (`TxnState`, `sync_transaction_view`, portals, typed Describe, binary parameters) and the COPY sub-protocol (pinned target, INSERT-like key reservations, 25P02 after a failed COPY).
  - [x] `COPY ... FROM STDIN` over Parse/Bind/Describe/Execute enters copy-in mode like PostgreSQL: Execute answers `CopyInResponse`, reads `CopyData`/`CopyDone` with Flush and Sync tolerated, then reports `COPY n`; an aborted block still refuses the COPY with 25P02 before any announcement.
  - [x] Test `copy_from_stdin_runs_through_the_extended_protocol`: Parse/Describe/Bind headers, `CopyInResponse`, `COPY 2`, ReadyForQuery `I` only at Sync, rows readable afterwards.
- [ ] **Lot N — Final validation**
  - [x] Gates run (see `.h2a/REPORT.md`). `make test` is green with `RUST_TEST_THREADS=4`: the
        pre-existing opendb-consensus raft tests race on loopback port reservation when cargo test
        runs one thread per core (32 here), and fail there whatever the branch contains.
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.

## Review round 1 — ChatGPT (`.h2a/REVIEW-sql22-chatgpt.md`, verdict CHANGES)
Every item below has a regression test; PostgreSQL behaviour is matched where the review cites it.
- [x] **P0 — Unbounded memory**: cumulative `CopyData` bytes bounded by `OPENDB_COPY_MAX_BYTES` (default 64 MiB) and rows by `OPENDB_COPY_MAX_ROWS` (default 1,000,000), both failing with `54000`; the decoder stops before buffering more rows.
- [x] **P0 — End marker**: `\.` is only an end marker at a record start; in a later column it is `22P04` "end-of-copy marker corrupt".
- [x] **P1 — Final empty field**: `1<TAB>` without a newline yields the empty last field.
- [x] **P1 — Failed transaction**: any error inside `BEGIN` aborts the block (`25P02` afterwards, COMMIT rolls back with the `ROLLBACK` tag, ReadyForQuery `I`/`T`/`E`).
- [x] **P1 — Stale snapshot**: COPY goes through the same first-statement WAL refresh as every statement of a transaction.
- [x] **P1 — Pinned target**: the layout announced in `CopyInResponse` is pinned (`CopyBinding`); a change before `CopyDone` fails with `55000`.
- [x] **P1 — Protocol recovery**: Sync/Flush are ignored while copy data is awaited; stray `CopyData`/`CopyDone`/`CopyFail` outside a COPY are ignored.
- [x] **P1 — SQLSTATEs**: `22P02` malformed input, `22003` integer overflow, `22007` timestamp, `22021` invalid UTF-8, `23505` duplicate key (tests no longer pin `22P04` / `22023`).
- [x] **P1 — Error context**: HEADER counts in line numbers; ErrorResponse carries DETAIL (`D`) and CONTEXT (`W`) such as `COPY t, line 3, column id: "abc"`; constraint failures carry the line.
- [x] **P1 — Duplicate columns**: refused (`42701`) before `CopyInResponse`, whatever the row count.
- [x] **P1 — CSV quoting**: whitespace around quoted values and quotes inside a field follow PostgreSQL.
- [x] **P1 — Mixed line endings**: a second record-terminator style is rejected (`22P04`, with HINT).
- [x] **P1 — Option validation**: a repeated option is refused; an empty text NULL marker is accepted.
- [x] **P2 — Boolean input**: unique prefixes and surrounding whitespace.
- [x] **P2 — Tests**: byte-level fragmentation, invalid UTF-8, quoted `\.`, transaction recovery, resource limits.
- [x] **P2 — Commit size**: the fixes land as separate atomic commits; the decoder rewrite (`copy.rs`) is the one commit above the ~150-line guideline because the file is replaced as a unit (declared here, not an exception to scope).
- [ ] Re-review by ChatGPT after these commits.

## Review round 2 — ChatGPT (`.h2a/REVIEW-sql22-chatgpt-r2.md`, verdict CHANGES)
Every item below has a regression test; PostgreSQL behaviour is matched where the review cites it.
- [x] **P1 — Encoding**: invalid UTF-8 produced by escape decoding is `22021` (not `22P04`); embedded NUL in a decoded field is rejected (`22021`) instead of stored as text.
- [x] **P1 — Memory bound**: the expected column count is enforced during decoding, and decoded memory is bounded in bytes (content plus per-field overhead) with `54000`, not only by rows.
- [x] **P1 — Target identity**: `CopyBinding` pins a stable table generation (OID-equivalent); a DROP/CREATE with identical columns before `CopyDone` fails `55000` instead of redirecting into the replacement.
- [x] **P1 — Constraint diagnostics**: NOT NULL violations are `23502`; secondary UNIQUE/FK failures are `23505`/`23503` with COPY line context.
- [x] **P1 — Malformed CopyDone**: a `CopyDone` with a body is refused (`08P01`) instead of committing the import.
- [x] **P2 — pgwire**: invalid-UTF-8 diagnostics count CR-only record terminators.
- [x] **P2 — Parser**: delimiter and NULL-marker compatibility checks completed.
- [x] **Round-2 gates**: `make lint`, `make check-no-python` and `make scope-check` pass; `make test-sql` (177 tests) and `make test-node` (95 tests) pass on the final head. Full-workspace `make test` is red only in 7 pre-existing `opendb-consensus` raft tests, identical on base `b38fc2e` under the same command (the branch touches no consensus file; the Makefile docker wrapper does not forward `RUST_TEST_THREADS`, so the run used 32 test threads). See `.h2a/FIX-CHATGPT-R2-REPORT.md`.
- [ ] Re-review by ChatGPT after these commits.

## Review round 3 — ChatGPT (`.h2a/REVIEW-sql22-chatgpt-r3.md`, verdict CHANGES)
Every P1 has a regression test.
- [x] **P1 — Target identity**: table identity is drawn from one engine-wide counter that never rewinds and moves with RENAME, so rename-away then recreate cannot reuse an identity (`table_identity_survives_rename_then_recreate`, replay-stable).
- [x] **P1 — Identity at commit**: each COPY record carries a `CopyCommitGuard`; `append_guarded` replays the canonical stream under the write sequencer and refuses a replaced or dropped target with `55000`, inside explicit transactions too (`commit_refuses_a_copy_whose_target_was_replaced_concurrently`).
- [x] **P1 — Memory budget**: every row is charged before allocation (typed fields, defaults of omitted columns, column names, row/value overhead, times the retained copies) against the configured `OPENDB_COPY_MAX_BYTES`, failing `54000` with COPY context (`copy_charges_omitted_column_defaults_against_the_byte_budget`).
- [x] **P1 — Concurrent UNIQUE**: the commit-time check re-validates key, UNIQUE and FK against the durable stream; the loser gets `23505`/`23503` with its COPY line (`concurrent_copy_loser_reports_a_unique_violation_with_copy_context`, `commit_validation_reports_conflicts_with_copy_context`).
- [x] **Residual limits (P2, inherited engine behaviour, unchanged here)**: partially NULL composite UNIQUE keys are treated differently from PostgreSQL; forward/self-referencing FKs differ from PostgreSQL; secondary UNIQUE validation scans quadratically over imported rows.
- [x] Note: the materialized charge is stricter than the decoded charge (names and overhead), so one existing test budget was raised to 286.
- [ ] Re-review by ChatGPT after these commits.

## Review round 4 (ChatGPT)

- [x] **P1 — Identity at commit** follows the table across buffered renames. When a concurrent transaction replaces the original, `COMMIT` fails with `55000` and rolls back the rename and COPY. A table created and renamed in the same transaction still accepts COPY if concurrent DDL shifts its allocated identity. Both cases have session regression tests.

## Merge review (ChatGPT) — `.h2a/REVIEW-sql22-chatgpt-merge.md`, verdict CHANGES
The merge of `origin/main` into this branch was reviewed: COPY must follow exactly the same rules as
INSERT on current main. Every item below has a regression test that fails before its fix.
- [x] **P1 — Key reservations**: COPY takes the reservations INSERT takes. Removing the exemption makes a concurrent uncommitted writer of a key block a COPY exactly as it blocks another INSERT (`copy_waits_for_an_uncommitted_insert_holding_the_key`, `insert_waits_for_a_copy_holding_the_same_key`).
- [x] **P1 — Composite UNIQUE**: a candidate carrying any NULL never conflicts, through main's `has_unique_conflict` (`copy_lets_a_composite_unique_candidate_holding_a_null_repeat`).
- [x] **P1 — Foreign keys**: the check includes the current row and main's semantic equality, so a composite self-reference INSERT accepts is accepted by COPY (`copy_accepts_the_composite_self_reference_insert_accepts`).
- [x] **P1 — Aborted session**: after a deadlock abort with no transaction buffer, COPY FROM STDIN returns `25P02` instead of `CopyInResponse` (`copy_from_stdin_refuses_the_session_aborted_by_a_deadlock`).
- [x] **P2 — Concurrency coverage**: the concurrent COPY test no longer assumes the bypass (`concurrent_copy_waits_for_the_key_holder_and_reports_its_own_line`), and COPY/INSERT concurrency is covered in both directions.
- [ ] Merge commit of `origin/main` (never rebase) and gates `make lint`, `make test`, `make check-no-python`, `make scope-check`.

## Merge review round 2 (ChatGPT) — `.h2a/REVIEW-sql22-chatgpt-merge-r2.md`, verdict CHANGES
`origin/main` is not merged again. See `.h2a/FIX-MERGE-R2-REPORT.md`.
- [x] **P1 — Reservation point**: COPY takes its keys at the point INSERT takes them, inside preparation and before the primary-key, secondary UNIQUE and FK checks of that row, instead of after preparation returned. An uncommitted DELETE or UPDATE of a key therefore makes a COPY of that key wait and re-read the durable stream rather than report `23505` from a replaced projection (`copy_waits_for_an_uncommitted_delete_of_a_composite_key`, `copy_waits_for_an_uncommitted_update_moving_a_composite_key_away`; both fail on the previous head with the immediate `23505`).
- [x] **P2 — Concurrency coverage**: reservations are covered in both directions on composite keys, not only on single-column integer keys (`insert_waits_for_a_copy_holding_a_composite_key`).
- [ ] Re-review by ChatGPT after this commit.

## Rebase review (ChatGPT) — `.h2a/REVIEW-sql22v2-chatgpt.md`, verdict CHANGES
Every item below has a regression test that fails before its fix. See `.h2a/FIX-REBASE-REPORT.md`.
- [x] **P1 — Aborted-block guard**: the shared copy entry point (`collect_copy_data`) refuses a COPY with `25P02` before `CopyInResponse` while the session's block is failed, so the simple protocol stops announcing a copy the healthy database buffer would still accept (`an_aborted_block_refuses_copy_through_the_simple_protocol`; it announced a copy before the fix).
- [x] **P2 — Fatal framing**: a frame length the server cannot trust during COPY ends the connection with one FATAL `08P01` followed by a close, as PostgreSQL, instead of a recoverable statement error answered from a stream that already lost its boundaries (`an_untrusted_frame_length_during_an_extended_copy_is_fatal`; it read `ERROR` before the fix).
- [x] **P2 — Extended COPY transaction coverage**: Sync rolls back an INSERT and an abandoned COPY of the same implicit pipeline (`I`); a COPY that fails inside an explicit block keeps `E` across the Sync, answers `25P02` afterwards and rolls back at COMMIT; a successful COPY followed by a failing Execute leaves nothing durable (`sync_rolls_back_an_insert_and_a_failed_copy_of_one_pipeline`, `a_copy_that_fails_in_an_explicit_block_aborts_it_across_the_sync`, `a_failing_execute_after_a_copy_rolls_back_the_whole_pipeline`).
- [ ] Re-review by ChatGPT after these commits.
