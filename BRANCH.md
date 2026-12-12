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
  - `docs/notes/pgwire-residual-limits-r4.md` (round 4 residual limits)
  - `crates/opendb-sql/src/parser.rs` (BR26-EX1, see Feedback Loop)
  - `crates/opendb-sql/src/executor.rs`, `crates/opendb-node/src/database.rs` (BR26-EX2, see Feedback Loop)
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
- BR26-EX2: round 2 needs a catalog read for Describe (no execution): `SqlEngine::table_columns` (executor.rs) and `Database::/Session::table_columns` (database.rs), plus quote-aware keyword search in `parser.rs` (` WHERE `, trailing ` LIMIT/OFFSET/ORDER BY/HAVING/GROUP BY `) so bound text cannot split a clause. Impact: 2 read-only accessors (no behaviour change) and 5 parser call sites. Rollback: revert the commits tagged BR26-EX2.
  Note: the pgwire fixes cannot rely on typed AST parameters (the SQL layer is textual); substitution is instead lexer-aware and bounded.
- BR26-EX3: round 3 touches `crates/opendb-sql/src/parser.rs` (select-item ` AS ` searched outside quotes) and `executor.rs` (`aggregate_item_default_name` made pub, new `select_expr_column_name` shared with pgwire Describe). Impact: no behaviour change for valid input. Rollback: revert the commits tagged BR26-EX3.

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

## Review round 2 — ChatGPT (`.h2a/REVIEW-sql26-chatgpt-r2.md`)
Each item is ticked once fixed with a regression test in `pgwire.rs` (module `tests`) or `parser.rs`.

### P1 — protocol correctness
- [x] Statement Describe returns the real RowDescription for SELECT; Execute never sends a RowDescription. Catalog read (BR26-EX2) for `SELECT */cols` and `RETURNING`; read-only one-row probe for joins/aggregates/expressions. Test: `statement_describe_returns_the_real_row_description_without_executing`, `described_portal_executes_without_a_second_row_description`.
- [x] Describe never executes `INSERT/UPDATE/DELETE RETURNING` (portal or statement): Bind, Describe, Close, Sync leaves the table untouched. Test: `describe_never_executes_a_returning_write`.
- [x] Materialized portals obey the aborted-transaction rule: Execute after error + Sync inside BEGIN returns 25P02, no rows. Test: `materialized_portal_cannot_leak_rows_from_an_aborted_transaction`.
- [x] Parse validates syntax (placeholders replaced by stand-ins, two attempts) so invalid SQL fails at Parse. Test: `parse_rejects_invalid_sql_before_bind`.
- [x] Result-format count is checked at Bind for row statements (catalog columns); statements without a result set ignore the codes (PostgreSQL `PortalSetResultFormat`; the review's claim for INSERT is not followed: no PostgreSQL server available, source-gap); execution-time check kept for probe-only shapes. Test: `result_format_count_is_checked_at_bind_for_row_statements`.
- [x] Parameter type identity: declared bool/int/float text values must parse (22P02/22003), JSON/JSONB values carry an explicit `::json(b)` cast (binary and text), so `SELECT $1` keeps JSONB. Unspecified-OID text keeps the numeric/boolean heuristic (partial). Test: `parameter_type_identity_is_preserved`.
- [x] Unsupported message tags enter discard-until-Sync (no premature ReadyForQuery). Test: `unsupported_message_tags_are_discarded_until_sync`.
- [x] Repeated BEGIN: NoticeResponse 25001, transaction state unchanged. Test: `repeated_begin_is_a_warning_not_an_abort`.
- [x] Close: closing a statement closes the portals bound from it (PostgreSQL protocol documentation, Close); the round-1 disagreement is withdrawn. Differential test against a real PostgreSQL: not covered (source-gap). Test: `closing_a_statement_closes_its_bound_portals`.

### P1 — security and resource control
- [x] Retention quota counts statement/portal names, parameter OID vectors, result-format vectors, described types; portals hold only text (parsed again at first Execute), so no AST is retained. Tests: `statement_and_portal_names_count_toward_the_quota`, `retained_bytes_cover_names_formats_and_oids`.
- [ ] Peak allocation before the quota (partial / source-gap, left unticked): the engine returns a fully materialized result, so the quota is applied right after execution and the portal is dropped on overflow; bounding the peak needs a streaming executor in `opendb-sql` (out of scope).
- [x] Substitution security: parser keyword search is quote-aware (` WHERE `, trailing ` LIMIT/OFFSET/ORDER BY/HAVING/GROUP BY `, non-ASCII safe), typed rendering for declared types. Test: `quoted_keywords_in_bound_text_never_change_the_parse`, parser tests. Remaining partial: the SQL layer stays textual (no typed AST parameters).

### P2 — tests and repository rules
- [x] Describe test asserted nonconforming behaviour: corrected (`describe_follows_the_protocol`).
- [x] Malformed frames: Query (no terminator, invalid UTF-8, empty) answers ErrorResponse + ReadyForQuery, Sync/Flush with stray bytes, outer length mutations answered FATAL 08P01 then close, server stays up. Test: `malformed_query_sync_flush_and_outer_lengths_do_not_break_the_server`.
- [ ] Commit size (partial): round 2 is split into parser (d55a40a), accessors (04418f3), pgwire (7fc3af3, ~1100 lines incl. tests: one coupled file, not splittable without non-compiling commits) and docs; the round-1 commit `0037388` stays as is (history is not rewritten, no owner exception requested).

## Review round 3 — ChatGPT (`.h2a/REVIEW-sql26-chatgpt-r3.md`)
Each item is ticked once fixed with a regression test in `pgwire.rs` (module `tests`) or `parser.rs`.

### P1
- [x] Statement Describe derives metadata from the declared parameter types, never from a NULL stand-in: `SELECT $1` with INT8 reports INT8 (catalog analysis, no execution; a bare `$n` select item keeps its declared OID, unspecified resolves to TEXT). Test: `statement_describe_reports_declared_parameter_types`.
- [x] Parameter type identity: wire OIDs are kept independently of storage types (INT2/INT4/FLOAT4/UUID/BYTEA/JSON/JSONB/timestamps) in RowDescription and binary/text DataRow encoding. Tests: `declared_wire_types_survive_binary_results`, `parameter_type_identity_is_preserved` (now asserts INT4 = 23).
- [x] Result-format arity is resolved at Bind for every row-returning shape (constant select, star/explicit/aggregated select, joins, RETURNING); the failed Bind creates no portal. Test: `result_format_arity_is_checked_at_bind_for_every_shape`.
- [x] Parse performs semantic analysis shared with Bind and Describe (`analyze`): unknown relation 42P01, unknown column 42703 for select lists, predicates, ORDER/GROUP BY, INSERT/UPDATE targets, RETURNING. Test: `parse_rejects_missing_relations_and_columns`.
- [x] Stale catalog metadata: the shape promised at Parse/Describe is kept by the statement and its portals; Bind and Execute reject a changed shape with 0A000 ("cached plan must not change result type"), names compared for catalog-derived shapes. Test: `promised_result_shape_cannot_change_after_describe`. Partial: the in-memory catalog is read without a refresh, so the promise is checked rather than a snapshot taken.
- [x] Resource exhaustion: Describe no longer executes anything except a table-less constant SELECT (probes of joins/aggregates removed); portal reads are executed with a LIMIT capped by the remaining quota, so the engine never materializes more rows than the session could retain (54000 as before). Test: `reads_are_bounded_by_the_remaining_quota_and_writes_untouched`. Partial: RETURNING writes cannot be capped (they are bounded by the rows they write) and simple Query is unchanged.
- [x] Textual substitution: select-item ` AS ` is searched outside quoted literals (BR26-EX3). Tests: parser `quoted_as_in_select_items_is_not_an_alias`, pgwire `bound_text_containing_as_is_a_plain_string`. Remaining partial: the SQL layer stays textual.
- [x] BEGIN inside an aborted block answers 25P02 (the warning is kept for a healthy explicit block). Test: `begin_inside_an_aborted_block_is_rejected`.

### P2
- [ ] Commit size (partial): the pgwire change of this round is one coupled rewrite of a single file (~870 lines incl. tests); no owner exception requested.
- [ ] PostgreSQL differential testing: not covered (no PostgreSQL server in the toolchain; source-gap).

### Gates
- [x] `make lint`, `make test-node` (119 pass), `make test-sql`, `make check-no-python`, `make scope-check`. `make test`: 7 raft/root_range failures in `opendb-storage`, a crate this branch does not touch (unverified on main).

## Review round 4 (ChatGPT) (`.h2a/REVIEW-sql26-chatgpt-r4.md`)
Scope decision: no planner or streaming executor on this branch; residual limits in `docs/notes/pgwire-residual-limits-r4.md`.

- [x] Stale catalog: Execute re-analyzes against the execution snapshot and rejects any change of column names, arity or types with 0A000 "cached plan must not change result type". Test: `execute_rejects_a_catalog_change_after_bind`.
- [x] ParameterDescription never reports OID 0: declared OID, else the compared column's type, else 25; binary values of unspecified parameters use the reported type. Test: `parameter_description_never_reports_oid_zero`.
- [x] Describe does not fail a valid statement on dummy-value evaluation: falls back to declared/inferred types (text otherwise). Test: `describe_does_not_fail_when_dummy_evaluation_fails`.
- [ ] Residual (follow-up Track item "pgwire semantic Parse via a typed planner"): JOIN ON / WHERE / ORDER BY / GROUP BY analysis for joins.
- [ ] Residual (follow-up Track item "streaming executor for bounded portal reads"): result quota bound before materialization.
- [ ] Commit size and PostgreSQL differential testing: unchanged (no owner exception; source-gap).

## Review round 5 (ChatGPT) (`.h2a/REVIEW-sql26-chatgpt-r5.md`)
- [x] Stale catalog in explicit transactions: `Session::sync_transaction_view` captures the execution snapshot (WAL replay) before Execute validates the promised shape, so a same-name type change committed by another session is rejected with 0A000. Test: `execute_rejects_a_same_name_type_change_in_an_explicit_transaction` (fails without the fix).
- [x] Text-format Bind uses the resolved parameter OID (the one ParameterDescription reports), like binary: `SELECT $1` bound with the text `null` is the string `null`, never SQL NULL. Test: `text_bind_uses_the_resolved_parameter_type`.
- [x] Describe fallback keeps aliases and derives result types from the AST without evaluation (`static_expr_oid`: jsonb-typed expressions JSONB, now/current_timestamp timestamp, literals by value, else TEXT); binary Execute matches. Test: `describe_fallback_keeps_aliases_and_function_result_types` asserts exact name, OID and binary bytes.
- [ ] P2 commit size and PostgreSQL differential testing: out of scope (unchanged; source-gap).
- Scope note: `expr_is_jsonb_typed` in `executor.rs` made `pub` (BR26-EX3 covers executor.rs).

## Review round 6 (ChatGPT) (`.h2a/REVIEW-sql26-chatgpt-r6.md`)
- [x] P1 successful dummy evaluation lost JSONB typing: `describe_shape` now overrides the evaluated OID with JSONB for any jsonb-typed expression (`expr_is_jsonb_typed`, e.g. `$1::jsonb`) before parameter OIDs apply, so a NULL dummy no longer demotes it to text. Test: `explicit_jsonb_cast_on_a_text_parameter_is_described_and_sent_as_jsonb` (alias, OID 3802, binary version byte).
- [ ] P2 commit size and PostgreSQL differential testing: out of scope (unchanged; source-gap).

## Merge review (ChatGPT)

- [x] Validate each insert in a batch and describe its `RETURNING` columns without executing it. Test `merge_review_describe_reports_batch_insert_returning_columns` reproduces the `NoData` response and checks the metadata against the rows returned by Execute.
- [x] Count canonical and optional display strings in buffered `JsonKey` values. Test `merge_review_buffered_rows_count_json_key_strings` reproduces the undercount with both value forms.
