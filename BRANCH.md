# Fix: gate pgwire writes on validated root bootstrap (57P03 until ready)

## Objective
A node must not accept user writes before the root descriptor bootstrap is
committed: an early client receives a definitive `57P03` not-ready refusal
(never `22023`), on first start, restart, and leader change before bootstrap.
Bounded in time; no indefinite block.

## Scope / Guardrails
- Scope limited to the bootstrap/readiness path in node + root-range code
  and one new integration test.
- Make-only workflow; branch work in worktree `tmp/bootstrap-fix`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/src/database.rs`
  - `crates/opendb-node/src/health.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-node/tests/bootstrap_readiness.rs`
  - `.github/workflows/no-coauthor-trailer.yml` (BRBS-EX1)
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `docs/**`
  - anything not listed under Allowed Paths
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/peer_tls.rs`
- **Exception process**:
  - Declare exception ID `BRBS-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

### Scope exceptions (declared before touching the path)
- `BRBS-EX1` — `.github/workflows/no-coauthor-trailer.yml`, pin line only:
  the pinned upstream commit `43038a55` no longer exists on any branch
  after the rhanka/h2a history rewrite (2026-12-28), so GitHub refuses to
  start the reusable workflow (0-job failures on PRs #172/#173). Repin to
  the exact equivalent `91c8ca91` on swarm's explicit order. Rollback:
  restore the previous pin line.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Worktree `tmp/bootstrap-fix` on `origin/main` (`624bf75a`); defect
        evidence: 11k-2 shipping run 52490744799 (`22023` on first DDL of a
        freshly elected single voter, `root_range.rs:1582` guard).
  - [x] Scope boundaries above; owner decision via swarm: small stacked PR
        on main, cross-family review, owner fusion ask after green+review.
- [ ] **Lot 1 — Readiness gate + regression test**
  - [x] Failing-first integration test: single-voter first DDL before
        bootstrap commit receives `57P03`, never `22023`; after bootstrap
        commits the same write succeeds. Restart-before-bootstrap and
        leader-change-before-bootstrap variants. Baseline defect observed in
        run 52490744799. Execution of this fixture is pending CI.
  - [x] Minimal production fix: write acceptance requires validated
        bootstrap; early writes get definitive `57P03` not-ready; bounded
        (no indefinite wait); pgwire listener behaviour otherwise unchanged.
        HTTP `/ready` also requires the locally applied descriptor in Raft mode.
  - [x] Resolve leadership and TLS submission guards before refusing local
        execution while bootstrap is pending. Cover the unbootstrapped follower
        in the TLS single-forward guard test.
  - [x] Generate fresh P-256 peer certificates in the readiness integration
        test using existing dependencies.
  - [ ] Lot gate: CI green on the branch (push series by conductor).
- [ ] **Lot N — Final validation**
  - [ ] Cross-family review APPROVE (different family from builder).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off via swarm; remove `BRANCH.md` in the last commit
        before merge.
