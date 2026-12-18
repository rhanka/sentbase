# Docs: Raft snapshots design revision r5 (D-9/D-10, as-built 09a-09e)

## Objective
Record the 2026-12-18 owner decisions D-9/D-10 in the snapshots design spec, specify the finalized-cluster mechanism for lot 09f, and mark as-built deviations of merged lots 09a-09e. Docs only; no implementation.

## Scope / Guardrails
- Scope limited to the design spec and this branch file.
- Make-only workflow; branch work in worktree `tmp/raft09-r5`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Do not push.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `docs/specs/2026-12-16-raft-snapshots-design.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`
  - `tools/**`
  - `tests/**`
  - `deploy/**`
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `.github/**`
  - `.githooks/**`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `rust-toolchain.toml`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `docs/roadmap/**`
- **Exception process**:
  - Declare exception ID `BR09-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- [x] No exception declared; no conditional or forbidden path touched.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft09-r5` on `docs/raft-snapshots-design-r5` from `origin/main` and clean tree.
  - [x] Confirm scope boundaries (spec + `BRANCH.md` only) and declare `BR09-EXn` exceptions if needed (none).
  - [x] Read merged code (`raft.rs`, `raft/snapshot.rs`, `root_range.rs`, node `config.rs`/`health.rs`) and re-verify openraft 0.10.2 purge-`Fatal` claim.
- [x] **Lot 1 — Spec revision r5**
  - [x] Record D-9 (OQ-1 option 2, finalized cluster) mechanism in sec. 9.2/10.1/10.3 + F-16 and D-10 (OQ-2 option 1) with option-2 predicate variant removed.
  - [x] Add sec. 14 D-9/D-10, close Open Questions, add r5 disposition, update sec. 12 09f (Change/Files/Acceptance) with ODB-RAFT-15/16 prerequisites.
  - [x] Mark as-built deviations DEV-1..DEV-8 and stale-text fixes for 09a-09e / ODB-RAFT-15.
- [ ] **Lot 2 — Final validation**
  - [x] `make scope-check`
  - [ ] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [ ] Write ignored lane report `.h2a/RAFT09-R5-REPORT.md` (not staged, not committed).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
