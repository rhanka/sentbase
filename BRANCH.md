# Feature: pgwire binary parameters, binary results and portals (ODB-SQL-26)

## Objective
Extend the PostgreSQL extended query protocol: binary-format Bind parameters, binary result columns,
and several named statements/portals per session with Close, row-limited Execute (PortalSuspended)
and Sync-based error recovery.

## Scope / Guardrails
- Scope limited to `crates/opendb-node/src/pgwire.rs`.
- Make-only workflow; branch work in worktree `tmp/sql26`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-node/src/pgwire.rs`
  - `BRANCH.md`
  - `crates/opendb-sql/src/parser.rs` (BR26-EX1, see Feedback Loop)
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-sql/**`
- **Exception process**:
  - Declare exception ID `BR26-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.

## Feedback Loop
- BR26-EX1: `crates/opendb-sql/src/parser.rs` touched by two fixes needed for the ChatGPT review (corrupted strings): `strip_sql_comments` widened every byte to a char (UTF-8 corruption) and the literal parser did not decode a doubled quote. Impact: 2 small hunks, covered by pgwire round-trip tests. Rollback: revert the parser commit.
  Note: the pgwire fixes cannot rely on typed AST parameters (the SQL layer is textual); substitution is instead lexer-aware and bounded.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Worktree `tmp/sql26`, scope limited to pgwire.rs.
- [x] **Lot 1 — Implementation**
  - [x] Binary parameter decoding by declared OID / format codes.
  - [x] Binary result columns, per-portal result formats.
  - [x] Portals with row limit, PortalSuspended, Close, Sync error recovery.
- [x] **Lot 2 — Tests**
  - [x] Hand-built protocol messages: each binary type, mixed formats, interleaved portals, suspend, error recovery.
- [ ] **Lot N — Final validation**
  - [x] `make lint`, `make test-node` (77 pass), `make check-no-python`, `make scope-check`.

## Review round 1 — ChatGPT (`.h2a/REVIEW-sql26-chatgpt.md`)
All items below are ticked once fixed with a regression test in `pgwire.rs` (module `tests`).

### P0
- [x] Unbounded SQL expansion: `MAX_EXPANDED_SQL_BYTES` (4 MiB) checked during substitution, 54000. Tests: `expansion_is_bounded`, `repeated_placeholders_cannot_expand_past_the_budget`.
- [x] Unbounded session memory: caps of 1024 statements, 1024 portals and 64 MiB retained (SQL text + buffered rows), 54000. Tests: `statement_and_portal_counts_are_capped`, `retained_statement_bytes_are_capped`, `buffered_rows_are_capped_per_session`.
- [x] Lexical SQL injection: `scan_placeholders` skips comments, quotes, quoted identifiers and dollar quotes, rejects unterminated ones (42601); `1-$1` with a negative value no longer fuses into `--`; NUL rejected. Typed AST parameters are not possible (textual SQL layer): partial by design. Tests: `placeholder_scanner_skips_comments_quotes_and_rejects_unterminated`, `substitution_skips_comments_and_never_fuses_signs`, `comment_swallowing_parameter_cannot_drop_the_predicate`.

### P1
- [x] Error recovery bypass: every message but Sync/Terminate is discarded after an error. Test: `simple_query_after_failed_bind_is_discarded_until_sync`.
- [x] Transaction state: ReadyForQuery `I/T/E`, 25P02 inside an aborted block, COMMIT of an aborted block rolls back. Test: `ready_for_query_reports_transaction_state`.
- [x] Pipeline atomicity: implicit transaction from the first Execute, commit at Sync, rollback after an error. Test: `pipeline_is_atomic_until_sync`.
- [x] Portal lifecycle: portals end with their transaction (Sync outside BEGIN, COMMIT/ROLLBACK inside), simple Query drops the unnamed statement and portal. Test: `portals_end_with_their_transaction`.
  - Disagreement (checked against PostgreSQL semantics): closing a prepared statement does NOT invalidate portals already bound from it in PostgreSQL; kept as is and asserted by `closing_a_statement_keeps_its_bound_portals`.
- [x] Invalid Bind: format codes, lengths < -1, parameter count, format-count mismatch and trailing bytes are rejected (22023 / 08P01). Test: `bind_rejects_invalid_codes_lengths_and_counts`.
- [x] Type resolution: a binary parameter with unspecified OID is rejected (42P18); text-format parameters of textual declared types are always string literals. Test: `binary_parameter_without_declared_type_is_rejected`. Text-format parameters with unspecified OID keep the numeric/boolean heuristic (partial).
- [x] Describe: statement Describe answers ParameterDescription + NoData; portal Describe answers RowDescription/NoData (read and RETURNING portals run at Describe inside the pipeline transaction) and Execute then sends no RowDescription; unknown portal/statement 34000/26000. Test: `describe_follows_the_protocol`. Partial: a statement Describe cannot list columns (no planner), so a portal never described still gets its RowDescription at Execute.
- [x] Validation after mutation: result-format count is checked inside the transaction, which an error aborts before commit. Test: `result_format_mismatch_aborts_before_commit`.
- [x] Completion semantics: PortalSuspended whenever the row limit is reached; INSERT/UPDATE/DELETE RETURNING keep their own command tag. Test: `row_limit_suspends_and_returning_keeps_its_tag`.
- [x] Corrupted strings: doubled quotes decoded, UTF-8 preserved by `strip_sql_comments` (BR26-EX1). Test: `quotes_and_utf8_in_parameters_round_trip`.
- [x] Timestamp/JSONB: infinity sentinels rejected (0A000), out-of-range values 22008 (no more "now"), checked binary output subtraction, JSON syntax validated (22P02). Test: `timestamp_edges_and_json_syntax_are_validated`.

### P2
- [x] Tests: nonconforming tests corrected (portal persistence), injection, memory-budget and malformed-frame fuzz tests added (`malformed_frames_never_kill_the_connection`). PostgreSQL differential tests: not covered (no PostgreSQL server in the toolchain; source-gap).
- [x] Commit size: the review round is split into separate commits (parser, pgwire, docs); the pgwire change itself cannot be split further because the state machine is one coupled rewrite of a single file.
