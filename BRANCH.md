# chore: prepare sentbase as the daily cyber autofix pilot

## Objective
Make sentbase the pilot repo of the daily cyber autofix (owner request 2026-11-29): a pinned
`make cargo-audit` detection target next to `npm-audit`, and the pilot scope written down in
`docs/security/CYBER-AUTOFIX-PILOT.md`. The owner decisions on the run trigger and on committer
authentication are still pending, so this branch adds no secrets and no workflow that commits.

## Scope / Guardrails
- Scope limited to the pilot preparation: the `cargo-audit` make target (BR05-EX1), the pilot
  scope doc, and this file.
- Make-only workflow; branch work in worktree `tmp/cyber-pilot`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- No dependency bump and no advisory fix on this branch: an audit finding is recorded and
  reported, not acted on here.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `docs/security/**`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Cargo.lock`
  - `package.json`
  - `package-lock.json`
  - `crates/**`
  - `tests/**`
  - `tools/**`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile` (BR05-EX1)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- `BR05-EX1` Makefile: add a read-only `cargo-audit` check target next to `npm-audit`, so RustSec
  detection on `Cargo.lock` goes through make like the npm audit. Impact: one new phony target,
  no change to other targets. Rollback: revert the commit.
- `attention` Tool licence: cargo-audit 0.23.0 (crates.io metadata, published 2026-11-10) is
  `Apache-2.0 OR MIT` — permissive, accepted by the repo licence policy; check tooling only,
  not a product dependency.
- `attention` First `make cargo-audit` run (2026-12-01): 2 vulnerabilities, reported for the pilot
  backlog and not fixed on this branch — RUSTSEC-2026-0600 (kube-client 1.1.0, medium: `openssl-tls`
  trusts OpenSSL's default CA store besides the cluster CA) and RUSTSEC-2026-0235 (rkyv 0.7.46:
  insufficient archive validation, out-of-bounds reads with Rc/Arc). 8 allowed warnings:
  unmaintained chrono, rustls-pemfile, unsafe-libyaml; unsound anyhow, event-listener, rustix,
  tokio; yanked validit. After the Astra review (2026-12-02, B-P1), nothing is cached: each run installs
  cargo-audit fresh in a throwaway container (about 8.5 minutes) and reported the same result.
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/cyber-pilot` and `harness check branch` (PASS C1).
  - [x] Confirm scope boundaries and declare `BR05-EX1` (Makefile) for the cargo-audit target.
- [ ] **Lot 1 — Detection: `make cargo-audit` (BR05-EX1)**
  - [x] Add the phony target: cargo-audit 0.23.0 installed `--locked` on every run in a throwaway
    container (CARGO_HOME, binary and advisory-db in the container /tmp); only `Cargo.lock` is mounted, read-only.
  - [x] Run `make cargo-audit` and record the audit result in this file (a finding is reported,
    not fixed here).
  - [x] Lot gate: `make lint` + `make test` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
- [ ] **Lot 2 — Pilot scope doc**
  - [x] `docs/security/CYBER-AUTOFIX-PILOT.md` (≤ 60 lines): ecosystems, detection, one PR per run,
    CI gates, owner GO, zero Python, licence gate D-A, open owner decisions, owners.
- [ ] **Lot N — Final validation**
  - [x] Gates: `make lint`, `make test`, `make scope-check`,
    `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [x] Report to `tmp/packets/cyber-pilot-report.md` (outside the branch; `tmp/` is ignored).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
