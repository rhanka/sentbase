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
- none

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
