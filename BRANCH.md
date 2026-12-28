# Feat: 11k-1 snapshot candidate — strict gate in validate_snapshot_gates

## Objective
Enable Raft snapshots alone (design `docs/specs/2026-12-22-raft-enable-11k-design.md`
§2.2/§2.3, owner decisions Q1–Q9 option A): `OPENDB_RAFT_SNAPSHOTS=on` becomes
accepted iff (Raft mode AND `OPENDB_PEER_TLS_MODE=strict`) OR (fixture build AND
`OPENDB_TEST_RAFT_SNAPSHOTS=on`); otherwise refused before bind, naming both
variables and the mode found. Forwarding stays refused. No new variable.
Candidate rule (mTLS spec :850-855): the gate edit is the last change; all
evidence runs on that candidate and is replayed after any later change.

## Scope / Guardrails
- Scope limited to the snapshot gate, its startup matrices, and lab evidence.
- Make-only workflow; branch work in worktree `tmp/11k1`, branch `feat/raft-11k1-snapshot-gate`, off `origin/main`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. Builder lane writes code; cross-family review before PR/merge.
- Prerequisite: 11k-0 merged (decisions §5.2 + G1–G8). Rebase onto the merged
  main before the builder lane starts; do not build on the pre-#168 base.
- Heavy trials one at a time; swarm container precautions (2026-12-28 01:24Z):
  one heavy container, `--tmpfs` test data when possible, `sync` before
  deletion, nothing new for 40 s after; exit 255 = trial not done.
- Merge waits for CI green on the reviewed head and owner GO relayed by swarm.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-consensus/src/raft.rs`
  - `tests/cluster/snapshot-join.test.ts`
  - `tests/cluster/k3s-smoke.test.ts`
  - `tools/k3s-smoke.ts`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Cargo.lock`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `docs/**`
  - `.track/**`
  - anything not listed under Allowed Paths
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
  - `Dockerfile*`
  - `.github/workflows/**`
- **Exception process**:
  - Declare exception ID `BR11k-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

### Declared exceptions
- `BR11k-EX1` (conductor, 28/12, swarm relaying owner-approved recommendations):
  `Makefile` allowed ONLY to update the expected refusal text in
  `test-release-snapshot-path` (former « refused until ODB-RAFT-11 peer
  authentication ships » → new §2.3 refusal wording). Extending that target to
  the full §4.2 executable matrix is DEFERRED to a following lot (Track item).
- Deferred to a following lot (Track item): design §2.8 send-refusal text
  (« disabled in milestone 1 » → carry `buildInactiveReason`, preserving D-3
  classification). Not in 11k-1; do not reopen `raft.rs` for it here.

## Plan / Todo (lot-based)
- [ ] **Lot 0 — Baseline & constraints**
  - [ ] Rebase onto merged 11k-0 main; confirm worktree `tmp/11k1` and `harness check branch`.
  - [ ] Confirm scope boundaries; declare `BR11k-EXn` exceptions if needed.
- [ ] **Lot 1 — Snapshot gate edit + startup matrices**
  - [ ] Builder lane (Muse Ember 1.1 max): `validate_snapshot_gates()` rule of §2.3,
        matrices of §2.3/§4.2 incl. fixture-build strict case and standalone refusal.
  - [ ] Cross-family review (Codex Sol medium) on the builder head.
  - [x] Review fix round 2 (Codex rev1 findings 1-7): h10 unarmed-leader canary
        proof with a committed-local-build counter (both lanes, install-surviving,
        fresh-store zero baseline); committed-install (I4) evidence in h5d/h11/h12;
        observed per-target send refusal in h11; admission→fleet-confirmation
        gating window in h12; complete §4.2 unit matrices over TLS mode × node
        mode × both switches with exact refusal diagnostics; strict-join
        downstream peer-TLS context in snapshot-join.test.ts. CI replay on the
        pushed head remains the evidence gate.
  - [x] Review fix round 3 (Codex rev2 findings 1-4): h10 pins the quorum-checked
        disarmed leader id+committed term and routes the measured writes to that
        leader only, requiring the same term through the canary's observed local
        build and purge (monotonic vote-term checks catch transient elections
        between samples); h5d requires the committed install to cover the leader's
        measured purge index and the follower to apply an acknowledged post-install
        write by log id; h11 attributes the send refusal to the pinned leader+term
        with its fleet gate proven open and the build switch off (recovery re-arms
        the pinned leader); h12 observes committed admission on the voters and holds
        the confirmation pause through the bounded sender reconvergence and the
        joiner's local membership update, then asserts the Q8=A gating (armed,
        unconfirmed, build-gated, zero committed builds) before release. No local
        build/test per brief (rustfmt parse/format check only); CI replay on the
        pushed head remains the evidence gate.
  - [x] Review fix round 4 (rev3 findings 1-2): h5d keeps the exact log id
        returned by the successful post-install `client_write` and requires the
        restarted follower to apply a prefix containing that entry (no more log
        tail sampled from a locally reported leader); h11 records test-only
        refusal evidence at the send gate (target, session vote, fleet and
        switch state from the same gate evaluation) and requires a NEW refusal
        matching the pinned leader+term with the fleet gate open and the switch
        off, then re-verifies the pin after observation; the bounded fleet-gate
        poll, zero-reception checks and recovery assertions are unchanged. No
        local build/test per brief (rustfmt parse/format check only); CI replay
        on the pushed head remains the evidence gate.
- [ ] **Lot 2 — Lab evidence on the candidate**
  - [ ] §4.3 scenarios (written in 11k-0, not yet passing with snapshots on) green on the candidate.
  - [ ] Replay all evidence after the last change (candidate rule).
- [ ] **Lot N — Final validation**
  - [ ] `make check`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
