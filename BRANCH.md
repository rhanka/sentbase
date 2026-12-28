# Feat: 11k-2 forwarding candidate — strict+platform gate in validate_forwarding_gates

## Objective
Enable Raft write forwarding (design `docs/specs/2026-12-22-raft-enable-11k-design.md`
§2.2 lot 11k-2, §2.3 forwarding gate, §4.4 verification; owner decisions Q1–Q9 option A):
`OPENDB_FORWARD_WRITES=on` becomes accepted iff accepted platform AND Raft mode AND
`OPENDB_PEER_TLS_MODE=strict`; accepted platform = Linux x86_64 only (Q6 option A).
Content order per design: wiring, status block, fixes, THEN the forwarding gate edit last
(candidate rule: all evidence runs on that candidate and is replayed after any later change).
Also narrow `validate_forwarding_platform()` (`not_leader_retry.rs`) to x86_64 with a message
stating arm64 evidence is missing. No new variable. Shipping behavior after merge: both
snapshots (11k-1) and forwarding accepted under the rules above.

## Scope / Guardrails
- Make-only workflow; branch work in worktree `tmp/11k2`, branch `feat/raft-11k2-forwarding-gate`, off `origin/main` (`624bf75a`, post-11k-1).
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. Builder lane writes code; cross-family review before PR/merge.
- Prerequisite: 11k-1 merged (done, main `624bf75a`).
- Heavy trials one at a time; trials run on GitHub CI, not on the workstation
  (swarm disk orders). No local cargo builds while disk pressure stands.
- Merge waits for CI green on the reviewed head and owner GO relayed by swarm.
- GitHub pushes frozen until swarm signal (28/12): local commits only until then.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/src/database.rs`
  - `crates/opendb-consensus/src/not_leader_retry.rs`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/peer_tls.rs`
  - `crates/opendb-consensus/src/root_range.rs` (BR11k2-EX5)
  - `crates/opendb-node/tests/forward_startup_bind.rs` (BR11k2-EX6)
  - `crates/opendb-node/src/pgwire.rs` (BR11k2-EX7)
  - `crates/opendb-node/src/health.rs` (BR11k2-EX1)
  - `crates/opendb-consensus/src/forward.rs` (BR11k2-EX2)
  - `crates/opendb-node/tests/fixtures/status-current.json` (BR11k2-EX3)
  - `crates/opendb-operator/tests/fixtures/status-current.json` (BR11k2-EX3)
  - `crates/opendb-node/tests/fixtures/status-nested-additive.json` (BR11k2-EX4)
  - `crates/opendb-operator/tests/fixtures/status-nested-additive.json` (BR11k2-EX4)
  - `tests/cluster/forward-writes.test.ts`
  - `tests/cluster/snapshot-join.test.ts`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Cargo.lock`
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
  - Declare exception ID `BR11k2-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

### Scope exceptions (declared before touching the path)
- `BR11k2-EX1` — `crates/opendb-node/src/health.rs`: the §3.5 `forwarding`
  `/status` block (design item 6 of §2.7) is serialized by `health.rs`;
  no other file can emit it. Rollback: revert the health.rs hunks.
- `BR11k2-EX2` — `crates/opendb-consensus/src/forward.rs`: leader-side
  rejection/slot counters and the `ForwardingStatus` type live on
  `TlsForwardServer`, where those rejections happen (§3.5). Rollback:
  revert the forward.rs hunks.
- `BR11k2-EX3` — golden `/status` fixtures
  `crates/opendb-node/tests/fixtures/status-current.json` and its
  byte-for-byte operator copy
  `crates/opendb-operator/tests/fixtures/status-current.json`: both gain
  the `forwarding` block in the same commit (§3.5). Rollback: revert
  both fixture files together.
- `BR11k2-EX4` — golden `/status` fixtures
  `crates/opendb-node/tests/fixtures/status-nested-additive.json` and its
  byte-for-byte operator copy
  `crates/opendb-operator/tests/fixtures/status-nested-additive.json`:
  the nested-additive case derives from the current body in the golden
  test (`health.rs`), so it gains the same §3.5 `forwarding` block as
  EX3 (cifix3, PR #172). Rollback: revert both fixture files together.
- `BR11k2-EX5` — `crates/opendb-consensus/src/root_range.rs`: one
  forwarding method (`set_advertised_addr`) so `main.rs` can pass the
  configured advertised address to the peer server (rev1 point 2, D-22:
  advertised address is configuration, distinct from the bind address;
  the logic lives in `raft.rs`). Rollback: revert the root_range.rs
  method with the raft/main/config hunks of the same commit.
- `BR11k2-EX6` — `crates/opendb-node/tests/forward_startup_bind.rs`:
  one integration test executing the real shipping binary in strict
  valid Raft configuration on occupied port 7400 (rev1 point 7,
  enablement design §4.4 startup row). Rollback: delete the test file
  with the same commit's config hunks.
- `BR11k2-EX7` — `crates/opendb-node/src/pgwire.rs`: one wire-level
  `ErrorResponse` test for the dry-run 57P03 classification (rev1
  point 8, verdict cites `pgwire.rs:3535,3592,4051`); no production
  pgwire code changes. Rollback: revert the pgwire.rs test hunk with
  the same commit's database.rs hunks.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/11k2` on `origin/main` post-11k-1 (`624bf75a`, branch commit `fb867ebf`); `harness check branch` unavailable on this host (`harness: not found`), recorded in the builder report.
  - [x] Confirm scope boundaries; declare `BR11k2-EXn` exceptions if needed (`BR11k2-EX1`, `BR11k2-EX2` below).
- [ ] **Lot 1 — Wiring, status block, fixes (pre-gate)**
  - [x] Builder lane (Mistral 5 Flash first per swarm consigne): forwarding wiring and
        status block and fixes from the design, gate edit explicitly LAST.
  - [ ] Cross-family review (different family from builder) on pre-gate head.
- [ ] **Lot 2 — Forwarding gate edit + §4.4 evidence on the candidate**
  - [x] `validate_forwarding_gates()` rule of §2.3; platform narrowed to x86_64 (Q6=A).
  - [ ] §4.4 rows: unit matrix (platform/join/standalone, dry-run, bracketed host),
        startup port-7400, SQL/pgwire matrix on production TLS shipping binary,
        joint in-process test, `make measure-forward-tls`, lab evidence (candidate rule).
  - [ ] Replay all evidence after the last change.
- [ ] **Lot N — Final validation**
  - [ ] `make check`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
