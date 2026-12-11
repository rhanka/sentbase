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
  - [x] `Session::copy_target_columns` (never replays the WAL inside an open transaction).
  - [x] Unit tests for the parsers plus one pgwire test driving the sub-protocol end to end (text, CSV, CopyFail, all-or-nothing rollback).
  - [x] Lot gate: `make lint` + `make test` + `make check-no-python` + `make scope-check`.
- [ ] **Lot N — Final validation**
  - [x] Gates run (see `.h2a/REPORT.md`). `make test` is green with `RUST_TEST_THREADS=4`: the
        pre-existing opendb-consensus raft tests race on loopback port reservation when cargo test
        runs one thread per core (32 here), and fail there whatever the branch contains.
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
