# Chore: .track SB-FLAKE-01 evidence link (kill-matrix occurrence PR #164)

## Objective
Inscribe in Track the HANDOVER §8 flake-protocol occurrence of PR #164
(kill-matrix `revoke-outside-rotate-lock-order` failure, run 52152087400,
green on single rerun) as an evidence link on SB-FLAKE-01
(`01M9E3NS9Y40Q6BM5PR760WWC8`, same signature). Journal event only,
written via the track CLI (`item link --kind evidence`).

## Scope / Guardrails
- Scope limited to the Track journal event and this file.
- Make-only workflow; branch work in worktree `tmp/track-flake`, branch `chore/track-flake-evidence`, off `origin/main`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Merge waits for CI green and owner GO relayed by swarm.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.track/events.jsonl`
  - `.track/head.json`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `crates/**`
  - `docs/**`
  - anything not listed under Allowed Paths
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none in this lot
- **Exception process**:
  - none in this lot; any out-of-scope need stops the lot and goes back to the conductor.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/track-flake` off `origin/main`.
  - [x] Confirm scope boundaries; no exception needed.
- [x] **Lot 1 — Journal event**
  - [x] `track item link` evidence on SB-FLAKE-01, verified on the item.
- [ ] **Lot N — Final validation**
  - [ ] `make check`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
