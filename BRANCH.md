# Record PR #164 merge trace in Track (track-164-trace)

## Objective
Post-merge bookkeeping for PR #164 (merged by rebase on 2026-12-27): link
https://github.com/rhanka/sentbase/pull/164 to Track item ODB-RAFT-11k
(`01MATAWERMPDYXFGMYASAET0ST`, owner Q1-Q9 decisions) and create the follow-up
item `01MAWDDWE5QZQRDBT1FXKRBC8V` for stabilising the flaky `test-oauth-contract`
kill-matrix race (`r2.refresh-race`, failed once on run 52152087400 job
161265138954, green on rerun). Track files only; no product code.

## Scope / Guardrails
- Only `.track/events.jsonl` and `.track/head.json`, written by the `track` CLI.
- Branch work in worktree `tmp/tracktrace`, branch `chore/track-164-trace`, off `origin/main`.
- Commits only via `make commit MSG="..."`, staged by name; no AI/agent attribution.
- Merge waits for CI green on the pushed head and owner GO relayed by swarm.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.track/events.jsonl`
  - `.track/head.json`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`
  - `docs/**`
  - `.github/**`
  - `Makefile`
  - `Cargo.toml`
  - `LICENSE`
  - anything not listed under Allowed Paths
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none in this lot
- **Exception process**:
  - none in this lot; any out-of-scope need stops the lot and goes back to the conductor.
