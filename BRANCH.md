# Docs: Raft snapshots and log compaction design (ODB-RAFT-09)

## Objective
Write the buildable design spec for Track lot ODB-RAFT-09 "Raft snapshots and log
compaction": snapshot contents and format, build/persist/purge crash safety,
InstallSnapshot transfer and install, WAL rotation, compatibility, limits,
observability, a lot-based build plan, and owner decisions. Design only; no Rust
implementation in this branch.

## Scope / Guardrails
- Scope limited to the two documentation files below.
- Make-only workflow; branch work in worktree `tmp/raft09`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Clean-room: no pgrust code read. No cargo builds in this branch (reading and writing task).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `docs/specs/2026-12-16-raft-snapshots-design.md`
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`
  - `tools/**`
  - `tests/**`
  - `deploy/**`
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `.github/**`
  - `.githooks/**`
  - `LICENSE`
  - `plan/**`
  - `spec/**`
  - `rules/**`
  - `docs/**` (except the single allowed spec file above)
  - `packages/**`
  - `admission/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none
- **Exception process**:
  - Declare exception ID `BR09-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- No exceptions declared.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft09` on branch `docs/raft-snapshots-design` from `origin/main`.
  - [x] Read `crates/opendb-consensus` (raft, root range, commit worker, forward, write unit),
        `crates/opendb-node` consumers, WAL code, forwarding note, sprint 2/4/5 designs, WAL roadmaps.
  - [x] Confirm scope boundaries; no `BR09-EXn` exceptions needed.
- [x] **Lot 1 — Design spec**
  - [x] Write `docs/specs/2026-12-16-raft-snapshots-design.md` (format, lifecycle, transfer,
        compatibility, limits, build lots ODB-RAFT-09a..09g, risks and owner decisions).
  - [x] Lot gate: `make scope-check` (docs-only branch; no cargo build per design-lane brief).
- [ ] **Lot 2 — Final validation**
  - [ ] `make scope-check` green; report in `.h2a/RAFT09-DESIGN-REPORT.md` (ignored path, not committed).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
- [x] **Owner decisions D-1..D-8 recorded** (2026-12-16, all recommended options retained; spec section 14).
