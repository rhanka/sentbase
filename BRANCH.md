# Repin no-coauthor-trailer reusable workflow (trailer-fix)

## Objective
Separate small fix, independent of PR #164: the caller workflow `.github/workflows/no-coauthor-trailer.yml`
pins a reusable workflow at h2a commit `39e833936b2f89458a7b487904dbeaac6f32cce8`, no longer attached to
h2a main (probable cause of the startup failure on run 52122465462, relayed by swarm 2026-12-27 from h2a).
Repin to `43038a55d4acdb497c06a1973c880922e134398c` (the version used by sentropic) and declare the bot
identities, because `.github/dependabot.yml` exists in this repo and the stricter pin refuses bots by default.
Push and PR creation wait for swarm's signal; merge waits for CI green on the pushed head and owner GO.

## Scope / Guardrails
- Two-line declarative change in one workflow file. No code, no build, no local test run.
- Branch work in worktree `tmp/trailerfix`, branch `fix/no-coauthor-pin`, off `origin/main` (`b880a22f`).
- Commits only via `make commit MSG="..."`, staged by name; no AI/agent attribution (hook + CI).
- Zero Python. No push from the builder lane.
- Conductor verifications (2026-12-27): `.github/dependabot.yml` present on origin/main; the 15 most recent
  main commits and all 5 branch commits of #164 are authored `Fabien Antoine <fabien.antoine@m4x.org>`,
  which matches the new pin's default `allowed-author-email`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.github/workflows/no-coauthor-trailer.yml`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`
  - `Makefile`
  - `Cargo.toml`
  - `docs/**`
  - `.track/**`
  - `.githooks/**`
  - `LICENSE`
  - anything not listed under Allowed Paths
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none in this lot
- **Exception process**:
  - Declare exception ID `BRTF-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- conductor 2026-12-27: swarm relayed h2a's one-line fix and the stricter-pin precautions; separate PR from
  #164, push after swarm's signal (GitHub queue reserved to h2a 1279).

## Plan / Todo (lot-based)
- [ ] **Lot TF-1 — Repin + bot identities** (builder lane, this lot)
  - [ ] Replace pin `39e833936b2f89458a7b487904dbeaac6f32cce8` with `43038a55d4acdb497c06a1973c880922e134398c`; refresh the trailing comment date.
  - [ ] Add under `with:`: `allowed-bot-identities: "dependabot[bot],github-actions[bot]"`.
  - [ ] `make scope-check`, then commit via `make commit` (stage by name). No push.
- [ ] **Lot TF-2 — Push + PR** (conductor, after swarm signal)
  - [ ] Push `fix/no-coauthor-pin`, open PR, cross-family review, CI green, owner GO, rebase-merge.
