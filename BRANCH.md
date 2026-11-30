# Chore: Initialize Track and import the opendb backlog

## Objective
Initialize Track in rhanka/sentbase and import the reconstructed opendb backlog plus the sentbase workpackages,
as ratified by the owner on 2026-11-29 (11 ODB workpackages + 3 SB workpackages).

## Scope / Guardrails
- Scope limited to `.track/` (append-only event log written by the `track` CLI) and this `BRANCH.md`.
- Make-only workflow; branch work in worktree `tmp/chore-track-init`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.track/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none
- **Exception process**:
  - Declare exception ID `BR03-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- conductor/owner: `acknowledge` — workpackage set ratified 2026-11-29 (AskUserQuestion, choice "11 ODB + 3 SB").
- conductor/owner: `acknowledge` — licence closure D-A amended 2026-11-29 to include ISC (not part of this branch's content).

## Import content
- Source for ODB items: opendb sessions memory r1 §7 (132 items, 11 workpackages), reconstructed from git history,
  docs/roadmap and the opendb agent sessions. Each item carries its memory evidence as an `evidence` link.
- Status refresh from sentbase facts: ODB-GOV-05/06/07/08 done (PR #1), ODB-GOV-13 done (PR #26),
  ODB-GOV-12 and ODB-GOV-14 in progress. Every other ODB item keeps the memory status; `to-specify` maps to `to-do`.
- SB items (16): governance (PR #1, history purge, PR #26, schemars, cyber autofix, Track, opendb archive),
  CloudNativePG lane (package rounds, K3s 1.36 lab, k8s handover, rename, migration), lakehouse trajectory
  (dossier r3, Engram G0 amendment, after-D1–D4 design, lot 1.0).
- Totals: 162 items (14 workpackages); 85 done, 8 in progress, 13 specified, 56 to do. `track validate` clean.
- Known limit: the June 2026 Track IDs (A.1…I) are lost; titles reuse only IDs named in docs; ratification of the
  June designs stays `unverified` (memory OD-S8).

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Worktree `tmp/chore-track-init` from `main` f0e5e57; scope limited to `.track/**` and `BRANCH.md`.
- [x] **Lot 1 — Track init and import**
  - [x] `track init`; scripted import (dry run in a throwaway repository first, same counts).
  - [x] `track validate`: integrity + desync clean.
- [ ] **Lot N — Final validation**
  - [ ] `make check`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
