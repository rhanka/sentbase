# Daily cyber autofix — sentbase pilot

Pilot scope for the daily cyber autofix on sentbase (owner request 2026-11-29). The pilot detects
and proposes dependency fixes; it never merges, deploys or publishes on its own.

## Owners
- sentropic (agents), h-cond (h2a harness wiring), sentbase (pilot repo).

## Scope
- Ecosystems: npm (`package-lock.json`) and cargo (`Cargo.lock`).
- Detection: `make npm-audit` (fails on high or critical) and `make cargo-audit`
  (RustSec audit of `Cargo.lock`, fails on vulnerabilities).
- Out of scope: secrets, any workflow that commits, dependency changes without an advisory.

## Fix policy
- All fixes of one run are grouped in ONE pull request — never one pull request per advisory.
- Zero Python in any fix.
- Licence gate D-A applies to every bumped dependency: MIT, Apache-2.0, BSD, ISC, CC0 or
  PostgreSQL License only; copyleft and source-available licences are refused.
- Known deferral: schemars 1.x stays out of the fixes (blocked by kube-derive 1.1.0).

## Merge gates
- CI must be green before any merge: attribution (`make check-attribution`),
  no-python (`make check-no-python`), lint (`make lint`), test (`make test`),
  ts (`make check-ts`), image (`make image`).
- Every merge needs an explicit owner GO.

## Commit identity and open points
- Commits carry the owner identity and no AI/agent attribution (hook + `make check-attribution`).
- OPEN: committer authentication — per the pending owner decision, question 2 of the
  sentropic dossier.
- OPEN: the daily trigger itself — pending owner decision; nothing is scheduled until it is
  set, and this pilot adds no workflow that commits.
