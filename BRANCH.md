# Docs: Raft snapshots and log compaction design (ODB-RAFT-09)

## Objective
Write the buildable design spec for Track lot ODB-RAFT-09 "Raft snapshots and log
compaction": snapshot contents and format, build/persist/purge crash safety,
InstallSnapshot transfer and install, WAL rotation, compatibility, limits,
observability, a lot-based build plan, and owner decisions. Design only; no Rust
implementation in this branch.

## Scope / Guardrails
- Scope limited to the two documentation files below.
- Make-only workflow; branch work in worktree `tmp/raft09`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Clean-room: no pgrust code read. No cargo builds in this branch (reading and writing task).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `docs/specs/2026-12-16-raft-snapshots-design.md`
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`
  - `tools/**`
  - `tests/**`
  - `deploy/**`
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `.github/**`
  - `.githooks/**`
  - `LICENSE`
  - `plan/**`
  - `spec/**`
  - `rules/**`
  - `docs/**` (except the single allowed spec file above)
  - `packages/**`
  - `admission/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none
- **Exception process**:
  - Declare exception ID `BR09-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- No exceptions declared.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft09` on branch `docs/raft-snapshots-design` from `origin/main`.
  - [x] Read `crates/opendb-consensus` (raft, root range, commit worker, forward, write unit),
        `crates/opendb-node` consumers, WAL code, forwarding note, sprint 2/4/5 designs, WAL roadmaps.
  - [x] Confirm scope boundaries; no `BR09-EXn` exceptions needed.
- [x] **Lot 1 — Design spec**
  - [x] Write `docs/specs/2026-12-16-raft-snapshots-design.md` (format, lifecycle, transfer,
        compatibility, limits, build lots ODB-RAFT-09a..09g, risks and owner decisions).
  - [x] Lot gate: `make scope-check` (docs-only branch; no cargo build per design-lane brief).
- [x] **Lot 1b — Revision r2 after cross-family review**
  - [x] Re-verify every design-review (7 P0 / 5 P1 / 4 P2) and code-review (09a/09b/09c)
        finding plus the conductor F-1 note against openraft 0.10.2 and repo sources.
  - [x] Revise the spec: never-fatal snapshot paths (Rule S-8, background build with prebuilt
        handoff, receiver pre-validation, D-3 by build suppression), decoupled WAL rotation,
        `wal_base` vs selection, dedicated install intent, `wal_generation` watermark,
        `legacy_json_keys` as-built, P1/P2 resolutions, 09b/09c rework lists in section 12,
        disposition section and "Open questions for the owner (r2)" (OQ-1, OQ-2).
  - [x] Lot gate: `make scope-check` before each commit (via `make commit`); report in
        `.h2a/RAFT09-DESIGN-R2-REPORT.md` (ignored path, not committed). No push.
- [x] **Lot 1c — Revision r3 after round-2 review of r2**
  - [x] Re-verify every round-2 finding (round-1 P0-1/P0-3/P0-7/P1-1 partial, new
        2 P0 / 3 P1 / 2 P2, OQ safety assessment) plus the 09a-09c code review and
        conductor notes against openraft 0.10.2 and repo sources; none rejected.
  - [x] Revise the spec: `purge` carries no configuration gate (install-driven
        `purge(L_s)` on builds-off nodes), R1'(b1)/(b2) split for pruned rejections
        and unlinked/purged bases, looping B6 forwarder + watchdog forwarder/cooldown,
        W4/I4 any-failure `apply_failed`, install slot clear/retire + I2 keep rule +
        empty-WAL shortcut, `wal_generation` Option document shape, floor index check,
        09b-09g r3 rework/acceptance, disposition part r3, OQ safety under every option.
        D-1..D-8 unchanged; ODS1 frozen (no 09a format change).
  - [x] Lot gate: `make scope-check` before each commit (via `make commit`); report in
        `.h2a/RAFT09-DESIGN-R3-REPORT.md` (ignored path, not committed). No push.
- [x] **Lot 1d — Revision r4 after round-3 review of r3**
  - [x] Re-verify every round-3 finding (all round-1/round-2 closed, no P0 left; new
        1 P1 / 2 P2, OQ safety check) against openraft 0.10.2, `crates/opendb-node`
        `config.rs`, `crates/opendb-consensus` and built lot 09c in `tmp/raft09c`;
        none rejected.
  - [x] Revise the spec: §10.1 predicates make "permitted + builds off" reachable
        (test switch grants permission alone; build switch alone toggles building),
        watchdog drained through the forwarder predicate loop (consume-on-spawn,
        conditional B5 stale-clear), 09c rework names `new_wal_base` /
        `pending_snapshot_install` fields and the both-arms suffix check, R0'
        resolves intents in memory with R3' as the single durable persist,
        disposition part r4. D-1..D-8 unchanged; ODS1 frozen; OQ-1/OQ-2 still open
        with the recommended options.
  - [x] Lot gate: `make scope-check` before each commit (via `make commit`); report in
        `.h2a/RAFT09-DESIGN-R4-REPORT.md` (ignored path, not committed). No push.
- [ ] **Lot 2 — Final validation**
  - [ ] `make scope-check` green; report in `.h2a/RAFT09-DESIGN-REPORT.md` (ignored path, not committed).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off (incl. OQ-1/OQ-2 in the r2 spec); remove `BRANCH.md` in the last commit before merge.
- [x] **Owner decisions D-1..D-8 recorded** (2026-12-16, all recommended options retained; spec section 14).
