# fix: comment-aware series projection scan at Describe and Bind (review P2-1)

## Objective
Make the `generate_series` projection scan in `pgwire` read the SQL the way the
parser reads it. The projection scanners (`select_list_params`,
`select_list_end`, `keyword_starts_at`) stop at a top-level `FROM` by skipping
quoted identifiers and string literals only, while their sibling scanners
(`scan_placeholders`, `substitute_parameters`) also skip comments and
dollar-quoted bodies. A `-- ...` or `/* ... */` comment holding a `FROM` in the
projection therefore mis-splits it on the raw SQL, so a declared parameter in
`SELECT $1 /* FROM x */ FROM generate_series(1, 2) AS g(n)` loses its type at
Describe 'S' and Bind. One shared non-code skipper serves every scanner in the
module, so a comment, a quoted `FROM`, a dollar-quoted body or a comma inside
them never splits a statement.

## Scope / Guardrails
- Scope limited to the projection scanners of `crates/opendb-node/src/pgwire.rs`
  and their tests; no parser, executor or wire-protocol behaviour changes.
- Make-only workflow; branch work in worktree `tmp/sql31`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- The shared skipper keeps the exact 42601 messages `scan_placeholders` already
  reports for unterminated quotes, comments and dollar quotes.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-node/src/pgwire.rs`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/**`
  - `.track/**`
  - `LICENSE`
  - every path not listed under Allowed Paths (out of scope for this branch)
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- No exception declared: the whole change fits `crates/opendb-node/src/pgwire.rs`.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/sql31` on branch `fix/sql-series-projection-comments`.
  - [x] Confirm scope boundaries above; no exception declared.
- [x] **Lot 1 — Failing tests first**
  - [x] Unit test of `select_list_params`: line comment, block comment and a
        nested `/* /* */ ... */` holding a `FROM` or a comma, a comment before
        an alias, and a dollar-quoted body holding a `FROM` and a comma.
  - [x] End-to-end pgwire test: `Describe 'S'` reports the declared parameter
        type for a projection with a line comment, a block comment, a nested
        block comment, and with a comment between `FROM` and the source.
  - [x] Lot gate: `make test-node` fails on the new tests only — 301 passed, the
        two new tests failed (TEXT 25 where INT4 23 was declared).
- [x] **Lot 2 — Fix**
  - [x] Extract the comment/quote/dollar-quote skipping of `scan_placeholders`
        into one shared skipper and read the projection scanners through it.
  - [x] Drop comments from a projection item so a comment cannot make a bare
        `$n` look like an expression.
  - [x] Lot gate: `make test-node` green (303 passed, 0 failed).
- [x] **Lot N — Final validation**
  - [x] `make lint`, `make test-node`, `make test`, `make check`, `make scope-check`,
        `make check-no-python` one at a time — all green.
  - [x] Report in `.h2a/SQL31-REPORT.md`; commits left for conductor review (no push).
  - [x] `make clean-target`.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
