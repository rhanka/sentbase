# Docs: Raft peer mTLS design (ODB-RAFT-11)

## Objective
Write the normative design spec for authenticated, encrypted peer transport between opendb nodes
(Raft RPCs, snapshot transfer, follower write forwarding, capability RPC), including how snapshot
decision D-10 is lifted. Documentation only: no code, manifest or dependency change.

## Scope / Guardrails
- Scope limited to one new spec file under `docs/specs/` and this `BRANCH.md`.
- Make-only workflow; branch work in worktree `tmp/raft11-design`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Clean-room: no pgrust source is read.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `docs/specs/2026-12-19-raft-peer-mtls-design.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `crates/**`
  - `deploy/**`
  - `tools/**`
  - `tests/**`
  - `packages/**`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `docs/specs/2026-12-16-raft-snapshots-design.md`
  - `docs/roadmap/**`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- `attention`: the spec records open questions OQ-1, 3, 4, 6, 9, 11, 12 and 13 for the owner; build lots 11a..11k do not
  start on a decision's surface before the owner answers.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11-design` on `docs/raft-peer-mtls-design` from `origin/main`.
  - [x] Confirm scope boundaries; no exception needed.
- [x] **Lot 1 — Design spec**
  - [x] Read the snapshot spec (§1-§2, §8, §9.2, §10.1-§10.3, §14 D-10) and every ODB-RAFT-11 mention.
  - [x] Read the peer transport, forwarding, node config and deploy/operator sources.
  - [x] Write `docs/specs/2026-12-19-raft-peer-mtls-design.md`.
  - [x] Lot gate: `make scope-check` before each commit (docs-only branch; `make lint` / `make test`
        have no changed input).
- [ ] **Lot N — Final validation**
  - [x] Cross-family design review of r1 (2 P0, 9 P1, 4 P2) folded in as revision r2, with a disposition section.
  - [x] Round-2 review of r2 folded in as revision r3, with owner decisions of 2026-12-19 recorded.
  - [x] Round-3 review of r3 folded in as revision r4.
  - [x] Round-4 review of r4 folded in as revision r5.
  - [ ] Round-5 review of r5.
  - [ ] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner answers the open questions of spec §18; remove `BRANCH.md` in the last commit before merge.
