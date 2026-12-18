# Raft snapshots design revisions r5, r5b and r5c

## Objective
Record D-9/D-10 and merged behavior through ODB-RAFT-15. Reconcile the reviews of r5 and r5b with the proposed 09f/09g design and acceptance tests. This branch changes documentation only.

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
- [x] The [r5b disposition](docs/specs/2026-12-16-raft-snapshots-design.md#r5b-disposition) records the evidence for three P1 and two P2 findings. All are accepted. D-9 and D-10 stand.
- [x] [Part r5c](docs/specs/2026-12-16-raft-snapshots-design.md#part-r5c) accepts N-1 through N-7 from the review of `57b3ca1`. ODB-RAFT-16 remains first.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft09-r5` on `docs/raft-snapshots-design-r5` from `origin/main` and clean tree.
  - [x] Confirm scope boundaries (spec + `BRANCH.md` only) and declare `BR09-EXn` exceptions if needed (none).
  - [x] Read merged code (`raft.rs`, `raft/snapshot.rs`, `root_range.rs`, node `config.rs`/`health.rs`) and re-verify openraft 0.10.2 purge-`Fatal` claim.
- [x] **Lot 1 — Spec revision r5**
  - [x] Record D-9 (OQ-1 option 2, finalized cluster) mechanism in sec. 9.2/10.1/10.3 + F-16 and D-10 (OQ-2 option 1) with option-2 predicate variant removed.
  - [x] Add sec. 14 D-9/D-10, close Open Questions, add r5 disposition, update sec. 12 09f (Change/Files/Acceptance) with ODB-RAFT-15/16 prerequisites.
  - [x] Mark as-built deviations DEV-1..DEV-8 and stale-text fixes for 09a-09e / ODB-RAFT-15.
- [x] **Lot 2 — Revision r5b**
  - [x] Check r5 against `41cfd3c`, the ODB-RAFT-15 follow-ups at `fe4281a` and openraft 0.10.2.
  - [x] Require non-empty membership and latch validation before store recovery. Preserve due work through activation and resume.
  - [x] Specify voter removal, ID reuse, capability revocation, constructor defaults and `snapshotCluster` JSON. Add the 09f/09g regression cases.
- [x] **Lot 3 — Revision r5c**
  - [x] Check the full review against `fe4281a` and openraft 0.10.2. Update the merged install and fixture behavior.
  - [x] Require direct membership continuity and synchronous admission checks. Separate latch errors and retain peer history.
  - [x] Split 09f-1 and 09f-2 in the spec. Specify crash, restart, membership, clock and status tests.
- [ ] **Lot 4 — Final validation**
  - [x] `make scope-check`
  - [x] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [x] Keep the lane report `.h2a/RAFT09-R5-REPORT.md` outside the commit. Record final gate results there.
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
