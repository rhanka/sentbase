# Feature: ODB-RAFT-11k enablement design document

## Objective

Deliver the lot 11k design document produced by the Opus 5.6 design lane
(`sentbase-design11k`, 2026-12-22): `docs/specs/2026-12-22-raft-enable-11k-design.md`
— how to lift the shipping binary's refusals of `OPENDB_RAFT_SNAPSHOTS=on`
and `OPENDB_FORWARD_WRITES=on` (§11.3 of the mTLS spec) in stages, after
lot 11j (PR #154, merged). Design only: no code, manifest or test change
in this lot. Owner decisions Q1-Q6 (§5 of the design) stay open; Q1-Q3
were posed via the native question tool without answer, Q4-Q6 are posed
with this lot. No implementation (11k-1/11k-2) starts before those answers.

## Scope / Guardrails

- Make-only workflow; branch work in worktree `tmp/design11k` on branch
  `docs/11k-enable-design`. Commits via `make commit`; `make scope-check`
  before committing. No AI/agent attribution (hook + CI).
- Zero Python. The design document is the only deliverable besides this file.
- No merge of the resulting PR without an explicit owner GO.

## Branch Scope Boundaries (MANDATORY)

- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `docs/specs/2026-12-22-raft-enable-11k-design.md`
- **Forbidden Paths**:
  - `crates/**`
  - `deploy/**`
  - `tools/**`
  - `tests/**`
  - `.github/**`
  - `Makefile`
