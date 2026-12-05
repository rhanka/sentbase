# Fix: scope-check passes on an empty range (main CI after merges)

## Objective
CI on `main` fails `scope-check` since 2026-12-03: after a merge, `SCOPE_RANGE=origin/main...HEAD` is empty and `main` has no
`BRANCH.md`, so `tools/scope-check.mjs` throws "this branch declares no scope". With no changed path there is nothing to scope.

## Scope / Guardrails
- Scope limited to `tools/scope-check.mjs` and this `BRANCH.md`. Make-only; `make commit`; no AI attribution; zero Python.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `tools/scope-check.mjs`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none

## Feedback Loop
- conductor: `attention` — main CI lint red on 066ef97, 4c9bc21, 1250581 (scope-check on an empty range).

## Plan / Todo (lot-based)
- [x] **Lot 1 — Pass on an empty range**: no changed path and no `BRANCH.md` → print and exit 0; any changed path still requires
  a declared scope (unchanged behaviour). Verified on a detached `main` checkout: clean range passes (exit 0, "no changed path"); the same range with an untracked file still fails (exit 1); the previous script fails on the clean range (exit 1).
- [ ] **Lot N — Final validation**: CI green; owner sign-off; remove `BRANCH.md` before merge.
