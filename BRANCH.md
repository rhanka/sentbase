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
  - `docs/specs/2026-12-19-raft-peer-mtls-design.md` (BR11k2-EX8)
  - `Makefile` (BR11k2-EX9)
  - `docs/specs/2026-12-22-raft-enable-11k-design.md` (BR11k2-EX10, §2.3 only)
  - `crates/opendb-node/src/health.rs` (BR11k2-EX1)
  - `crates/opendb-consensus/src/forward.rs` (BR11k2-EX2)
  - `crates/opendb-node/tests/fixtures/status-current.json` (BR11k2-EX3)
  - `crates/opendb-operator/tests/fixtures/status-current.json` (BR11k2-EX3)
  - `crates/opendb-node/tests/fixtures/status-nested-additive.json` (BR11k2-EX4)
  - `crates/opendb-operator/tests/fixtures/status-nested-additive.json` (BR11k2-EX4)
  - `tests/cluster/forward-writes.test.ts`
  - `tests/cluster/snapshot-join.test.ts`
  - `crates/opendb-node/tests/forward_shipping_matrix.rs` (BR11k2-EX11, harness lot)
  - `tools/peer-tls-lab/**` (BR11k2-EX11, harness lot)
  - `Makefile` harness targets only (BR11k2-EX11, harness lot)
  - `.github/workflows/ci.yml` (BR11k2-EX12, bounded shipping-matrix job only)
  - `Dockerfile.alpine` (BR11k2-EX13)
  - `tools/check-image-inputs.mjs` (BR11k2-EX13)
  - `tools/admission/pins.ts` (BR11k2-EX13)
  - `admission/policy.json` (BR11k2-EX13)
  - `admission/decisions/EX-20261230-01.json` (BR11k2-EX13)
  - `admission/decisions/EX-20261230-02.json` (BR11k2-EX14)
  - `admission/evidence/images/8b4d9eb2faa5ecb781ca13e6cfe17eb285345d2a3572b6c91775d6b1b21a1565.json` (BR11k2-EX13)
  - `admission/verdicts.json` (BR11k2-EX13)
  - `admission/REPORT.md` (BR11k2-EX13)
  - `tests/admission/register.test.ts` (BR11k2-EX13)
  - `tests/admission/verdicts.test.ts` (BR11k2-EX13)
  - `tools/image-integration.sh` (BR11k2-EX15)
  - `tools/image-pgwire-libpq.sh` (BR11k2-EX15)
  - `tools/image-health.sh` (BR11k2-EX15)
  - `tools/peer-tls-lab/h6-lab-runbook.md` (BR11k2-EX16)
  - `.track/events.jsonl` (BR11k2-EX14, BR11k2-EX17)
  - `.track/head.json` (BR11k2-EX14, BR11k2-EX17)
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Cargo.lock`
  - `.githooks/**`
  - `LICENSE`
  - `docs/**`
  - Other `.track/**` paths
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
- `BR11k2-EX16` — Track the H6 runbook beside the lab tooling so the
  lease, receipt, and owner protocols are available from a checkout.
  Impact: lab documentation. Rollback: remove the runbook and this declaration.
- `BR11k2-EX17` — Link the two reported PR #172 CI flake occurrences to
  SB-FLAKE-01 through the branch Track journal. Impact: evidence links
  for CI triage. Rollback: record any correction in the append-only journal.
- `BR11k2-EX15` — Adapt image integration to the shell-free runtime.
  Stage test fixtures and probe health with the existing toolchain image.
  Rollback: revert the three test helper scripts together.
- `BR11k2-EX14` — Record the owner-approved base/cc licence decision in this
  worktree through the Track CLI so admission can resolve its event.
  Record the owner-approved derived-image extension separately and bind it
  to the exact Dockerfile digest and reasons hash. Impact: release admission
  for these two subjects through the approved expiry. Rollback: revert the
  admission bindings and retain the append-only records.
- `BR11k2-EX13` — Migrate the release runtime to the owner-selected base/cc
  digest. Scope covers staging, pinned-input checks, and exact-image admission
  evidence, decision and repository-data assertions. Rollback: revert the migration and its admission
  records together.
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
- `BR11k2-EX8` — `docs/specs/2026-12-19-raft-peer-mtls-design.md`, two
  named mentions only (UNVERIFIED-8 and the OQ-11 decision record):
  align the arm64 platform statements with the 11k-2 gate under Q6
  option A (enablement design §2.8 lists exactly these two lines for
  11k-2; rev1 point 9). No other doc text changes. Rollback: revert
  both hunks with the same commit's BRANCH.md derogation.
- `BR11k2-EX9` — `Makefile`, the `TOOLCHAIN_APK` line and its comment
  only: add exact-pinned `openssl=3.6.5-r10` (verified to exist in the
  current Wolfi index, `https://packages.wolfi.dev/os/x86_64/APKINDEX.tar.gz`)
  so the startup-bind integration test (rev1 point 7, `BR11k2-EX6`) can
  spawn the `openssl` CLI inside the toolchain container to generate
  fresh peer TLS material at the system date (fix-rev1h: CI `test` failed
  with `openssl CLI is required ... No such file or directory`).
  Rollback: remove the package from `TOOLCHAIN_APK` (the image tag
  changes back).
- `BR11k2-EX10` — `docs/specs/2026-12-22-raft-enable-11k-design.md`, §2.3
  only: record the rev1 priority rule for the double-switch cell
  (production `OPENDB_FORWARD_WRITES=on` together with fixture
  `OPENDB_TEST_FORWARD_WRITES=on` excluded and refused before bind; a
  single ingress mode per process) in the forwarding gate acceptance
  rule (rev2 point 1). No other design passage changes. Rollback:
  revert the §2.3 hunks with this declaration.
- `BR11k2-EX11` — harness lot (owner option B, 29/12): the §4
  shipping-binary matrix (forwarding note §4) and §4.4 lab rows must run
  BEFORE the merge of this PR. Declared paths: new integration test
  `crates/opendb-node/tests/forward_shipping_matrix.rs`, lab tooling
  under `tools/peer-tls-lab/**`, and Makefile harness targets only
  (new `test-shipping-forward-matrix` wiring; no change to existing
  targets or pins). Steps H1-H7 in the Plan below. Rollback per step:
  revert that step's commits (the lot lands step by step).
- `BR11k2-EX12` — `.github/workflows/ci.yml`, one bounded job
  (`shipping-forward-matrix`) running only
  `make test-shipping-forward-matrix`: the H1 startup row must be proven
  on the release artifact, and no existing CI job runs any release
  target (verified on `75a4d2e3`: no `release` occurrence in `ci.yml`;
  the `test` job runs debug workspace tests, where the scaffold's
  `CARGO_BIN_EXE_opendb-node` fallback resolves the debug binary, not
  the release artifact). Rollback: remove the job and this declaration.
- `BR11k2-DEROGATION-1` (gate order, rev1 point 9): the §2.3 gate
  edit (`076328aa`, formerly `c0700dbd`) closed the initial series, but functional
  corrections followed on the published branch — the cifix series up
  to `039f8640` (formerly `06bed3e5`, including the production PeerHello and
  SQLSTATE mapping changes) and the rev1 corrections `232220e2`..`111b9bd4`
  (formerly `7d72ede3`..`3f5f0a74`)
  (rev1 points 1–8). Published history is not rewritten (no force):
  this derogation records the deviation from the candidate order
  (enablement design §2.2) for rev2 arbitration. All evidence is
  replayed by CI on the final head (single push, PR #172 checks);
  no local build/test stands in for it.

## Plan / Todo (lot-based)
- [ ] Base/cc migration
  - [x] Confirm registry pin, CA bundle and runtime account.
  - [x] Record the base and derived-image admission decisions.
  - [x] Align committed-repository admission tests with the generated register and policy.
  - [x] Run fixture staging and health probes outside the runtime image.
  - [ ] Obtain GitHub image job proof on the conductor's pushed candidate.
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/11k2` on `origin/main` post-11k-1 (`624bf75a`, branch commit `fb867ebf`); `harness check branch` unavailable on this host (`harness: not found`), recorded in the builder report.
  - [x] Confirm scope boundaries; declare `BR11k2-EXn` exceptions if needed (`BR11k2-EX1`, `BR11k2-EX2` below).
- [ ] **Lot 1 — Wiring, status block, fixes (pre-gate)**
  - [x] Builder lane (Mistral 5 Flash first per swarm consigne): forwarding wiring and
        status block and fixes from the design, gate edit explicitly LAST.
  - [x] Cross-family review (different family from builder) on pre-gate head.
    Codex rev1 verdict: CHANGES REQUESTED (9 points); rev1 fixes applied
    in `232220e2`..`111b9bd4`, rev2 arbitration pending (DEROGATION-1).
- [ ] **Lot 2 — Forwarding gate edit + §4.4 evidence on the candidate**
  - [x] `validate_forwarding_gates()` rule of §2.3; platform narrowed to x86_64 (Q6=A).
  - [x] §4.4 unit matrix (platform/join/standalone, dry-run, bracketed host)
        — platform-injected with independent oracle (rev1 point 7).
  - [x] §4.4 startup port-7400 on the real shipping binary (rev1 point 7).
  - [ ] §4.4 SQL/pgwire matrix on production TLS shipping binary — STOP
        rev1 point 8: joint in-process TLS rows and the wire ErrorResponse
        test delivered; a shipping-binary §4 harness is out of lot scope.
  - [x] §4.4 joint in-process test with causal proofs (rev1 points 5–6).
  - [x] rev2 bounded corrections (points 1, 2, 5, 6, 10, 11) and PR body
        refresh (point 12): point 1 design §2.3 cell exclusion (EX10);
        point 2 explicit advertise equal to the default preserved plus a
        real in-process admission with bind distinct from the announced
        address; point 5 install provenance correlated to the published
        install index; point 6 migration sequence with fleet enforcement
        and forwarding already armed; point 10 startup-bind test bounded
        to Linux x86_64 with child kill/reap on timeout; point 11
        distinct dry-run/commit keys with no-effect proof and real
        handler outcome. Rev3 point 5 landed here: node 99 selection
        latched to the published install index via the status
        `built_duration_ms` witness (cleared only by the install swap,
        `raft.rs:9727`; set by local builds, `raft.rs:10242`).
        Rev3 point 6 landed here: initial-window armed-forward refusal
        (key 1000, zero discovery budget) before the first fleet
        confirmation, same write commits after confirmation and CREATE
        propagation without restart; the 1020 block is unchanged. The
        rev3 point 12 PR-body alignment follows the single push.
  - [ ] `make measure-forward-tls`, lab evidence (candidate rule) —
        measurements, lab and soak are outside the rev1 verdict scope.
  - [ ] Replay all evidence after the last change — CI on the final head
        after the single rev1 push (DEROGATION-1).
- [ ] **Lot H — Shipping harness + lab (owner option B, before merge)**
  - [x] H0 — Cadrage: this section + `BR11k2-EX11`; rev4 APPROVE-BORNÉ on
        bounded points (5/6 closed, `4f50597d`).
  - [x] H1 — Shipping runner scaffold: release-binary scenario launcher
        (production TLS material generated fresh, isolated env) +
        startup-7400 row on the release artifact (rev2 point 7 volet).
        Scaffold `forward_shipping_matrix.rs`, target
        `test-shipping-forward-matrix`, bounded CI job (EX12); the
        release-artifact proof itself runs in CI at the conductor's
        single push.
  - [x] H2 — Matrix §4 fences + queue/clock rows on the shipping binary
        External process, network and deadline checks run on the release artifact
        at the conductor’s single push. The H2 report records the internal
        scheduling and clock checks that still require hooks.
    - [x] Share the certificate authority and configure independent node processes.
    - [x] Drive pgwire sessions with SCRAM and collect SQLSTATEs and result rows.
    - [x] Control Raft and forwarding traffic between shipping processes.
    - [x] Observe elections, persisted Raft entries, WAL and replica publication.
    - [x] Exercise stale results across failover and replacement of an uncommitted entry.
    - [x] Exercise proposal-lane saturation, a connected timeout and disconnect after append.
    - [x] Exercise 500 ms TLS transit, exhausted submission budget and zero retry.
    - [x] Exercise SQL scan cancellation and record the deterministic gaps in the H2 report.
  - [x] H2b — Fix replica row observation and sequence literal updates while
        retaining exact applied-record counts. Shipping CI replay is pending.
  - [ ] H3 — Matrix §4 durability, dispositions and limits/IDs.
    - [x] Test local and TLS-forwarded writes to the isolated former leader
          and check their effects after convergence.
    - [x] Exercise process-kill restart, offline WAL/metadata variants,
          bad-base replay across all voters and v1 migration.
    - [x] Exercise concurrent local/forwarded writes, gapless IDs, oversized
          results and transaction replay, plus the internal Raft frame cap.
    - [x] H3b — Wait for the exact successor and forward attempt count in
          the shipping health snapshots after CI run 52484378917.
    - [x] H3d — Require stable leader and term agreement after the fences
          partition heals, before stopping the original successor.
    - [x] H3d — Log the isolated forwarding reply before polling exact
          origin outcomes and retain dispatch evidence for CI diagnosis.
    - [x] H3e — Verify recovery on the stable leader of the surviving
          quorum and compare its applied WAL with every healed voter.
    - [x] H3e — Confirm scan-worker release with a fenced no-op, then
          submit one recovery key and verify one applied record.
    - [x] H3fix — Retry the exact 57P03 root-range bootstrap-pending reply
          in the shared shipping write helper with a bounded poll of the
          write outcome (explicit last-Reply failure on bound); no other
          sqlstate masked, no scenario line touched.
    - [ ] Replay in CI. The H3 report records the remaining power-loss,
          reader timing, rejection redelivery and shipping frame STOPs.
  - [ ] H4 — Matrix §4 transactions + promotion + gate/isolation +
        replay-isolation rows.
    - [x] H4a — Forwarded multi-statement transaction (mixed read/write)
          commits exactly once across a leader change: per-statement dry-run
          prefix evidence, disjoint intervening write, single Raft group,
          origin counters, convergence on identical WALs.
    - [x] H4b — Transaction COMMIT across a leader change with a
          conflicting intervening write is fenced 40001 (replay of a
          previously successful statement fails), appends nothing, keeps
          the session usable, and the conflicting value wins everywhere.
    - [x] H4c — INSERT…SELECT commits locally and forwarded as one
          autocommit unit; UPDATE…FROM (outside the parser grammar)
          refuses 42601 on both cells with no proposal, no forward
          attempt and no side effect.
    - [x] H4d — Gate startup suite on the shipping binary: accepted cell
          (strict + Raft genesis + forward on) opens the forward socket
          with default knobs; default cell (switch off) opens none even
          with an address configured; TLS unset/off, standalone and
          fixture-switch cells refuse before any bind with the §2.3
          diagnostic, no data directory and no socket.
    - [x] H4e — Promotion executable steps: baseline forwarded write, old
          leader disconnected (frozen log/WAL), local + forwarded writes on
          the successor, old leader reintegrated, former follower promoted
          and serving read+write, full convergence. Membership steps
          (3→4, joint consensus, removal, learner reintegration/promotion)
          have no shipping control path: STOPs in the H4 report.
    - [x] H4f — Replay isolation: ordered publication of sequenced local +
          forwarded writes (per-step values, +1 group, append-only WAL),
          unique replay across a full restart (byte-identical WALs, equal
          counts/boundaries, one more write applies once), and 0A000
          fences for DO/DDL/auto-rowid inserts inside an explicit
          transaction (no proposal, failed block, zero side effects).
    - [x] H4fix — CI run 52592459172 (17 passed / 2 failed) corrections,
          test-only: the leader-change transaction row now derives its
          record count from the operations issued (applied_normal_count
          counts WAL records per applied command, raft.rs:7313; the
          transaction group carries 2 records in one command), and the
          heap INSERT literals use a named column list so the omitted
          __opendb_rowid column takes its AutoRowId default
          (executor.rs:4613 materialize_insert_values). H4fix section in
          .h2a/h4-report.md.
    - [x] H5c-diag — Isolated diagnostic of
          `raft::peer_tls_11h_tests::h5c_installed_snapshot_restart_progresses`
          (CI run 52606597373, attempts 1+2 identical: left 23 / right 3).
          Decision (a), test sampling race, not a product regression: the
          pre-restart wait used pre-commit evidence (install call count +
          transfer bytes fire before the I4 state swap), so the live
          current_snapshot_index sample read the genesis-era selection
          recovery had restored (index 3; genesis = 4 entries against
          LogsSinceLast(4)) while the install then committed at 23 and
          the second restart correctly recovered 23. Test-only hardening
          in raft.rs: the wait now requires the I4 commit record
          (last_committed_install_index) and install_snapshot_commits()
          >= 1 before sampling the live field, and the post-restart check
          polls the exact expected index with a bound reporting the last
          observation. Report: .h2a/h5c-diag-report.md.
    - [ ] Replay in CI. The H4 report records the membership, hot-reload,
          apply-hold promotion, positive UPDATE…FROM and changed-default
          STOPs plus the carried-forward H2/H2b/H3 inventory.
  - [ ] H5 — Matrix §4 feature/memory + store mutex/lane + retention/
        bounded-decoding + ID-overflow rows.
    - [x] H5 feature/memory — snapshot enable flags refused before any bind
          on the release binary (fixture snapshot switch, wrong-mode
          production arm, invalid switch value; the H4 suite had covered
          the forwarding switches), plus an accepted strict-mode arm cell.
          Forwarded units crossing the 64 MiB execution-accounting cap with
          results far under the 3 MiB replay bound are fenced 54000
          "SQL execution exceeds 64 MiB" before any proposal (sorted UPDATE
          scan, join INSERT…SELECT, joined count(*) dry run inside a
          transaction) with log/WAL/applied-count unchanged, exact origin
          counters, and continued replication afterwards. Fixture
          authentication in a feature-on build is compile-time only: STOP.
    - [x] H5 store mutex/lane — 20 concurrent real pgwire clients x 3
          sequenced literal forwarded writes: every write commits exactly
          once or refuses with a definite 57P03 (never 08007, 23505 or a
          closed session), origin counters account for every outcome
          exactly, forward slots drain back to 0, and a fresh write
          proceeds. Mutex-resample, waiter-expiry-at-S and
          reservation-expiry sub-lines need internal hooks: STOPs.
    - [x] H5 retention/bounded decoding — with the production snapshot arm
          on (log threshold 4, keep 2) the shipping binary builds and purges;
          every surviving retained entry is byte-identical across the purge
          and a restart recovers through snapshot plus retained suffix.
          Offline purge-marker / retained-gap / wrong full last_applied
          inputs fail startup before mutation with both files
          byte-unchanged; frame-length overflow, undersized v2 frame,
          count mismatch and nested-payload injections inside W are refused
          before the CRC check with files unchanged. Oversized legacy
          lengths: STOP (v1 frames are deliberately uncapped).
    - [x] H5 ID overflow — tails seeded offline at the representable limits
          (last applied record IDs edited in raft-state.json plus a
          group-by-group WAL re-encode): the last fitting range stamps
          tx_id = ts = u64::MAX and commits, the next write fences 22003 on
          the TX endpoint, and a ts-at-MAX tail with fitting tx_id fences
          22003 on the timestamp endpoint alone — both with log, WAL and
          applied count unchanged, reads still serving, and restored inputs
          recovering cleanly.
    - [x] H5mem-diag — CI run 52645504198 churn has a source-supported
          test-runtime starvation hypothesis: synchronous full-state
          observations share the current-thread runtime with the Raft relays
          under the memory-cap retained documents. The hypothesis and the
          reverted sampler-only variant are recorded in
          .h2a/h5mem-diag-report.md before the final edit. Only this scenario
          now uses four Tokio workers so every observation leaves relay tasks
          schedulable; product timers, workload and final assertions are
          unchanged. Product attribution remains unverified until the
          conductor replay; persistent churn takes the brief's STOP branch.
    - [ ] Replay in CI. The H5 report records the new STOPs plus the full
          carried-forward H2/H2b/H3/H4 inventory. Report:
          .h2a/h5-report.md.
  - [ ] H6 — Lab isolé §4.4: clock-rate (≥1 h), suspend/hypervisor pause,
        connection-cut faults 100×3 unique keys, `measure-forward-tls`
        recorded; soak 24 h mixed writes.
    - [x] H6 tooling and protocols versioned under `tools/peer-tls-lab/**`
          with `tools/peer-tls-lab/h6-lab-runbook.md`: isolated preflight with a five-file
          authoritative product bundle revalidated and hash-compared at every
          initial/final inspection, exact manifest/config runtime digests and
          pod node identity, direct per-sample clock/boot/namespace probe,
          live-edge detached collectors, probe distribution receipts,
          partial-safe controller/UID cleanup, token-revalidated trial lease
          with proof-based PID-less recovery and no natural-exit release,
          standalone monotonic supervisor/orphan SIGTERM stop without
          automatic escalation, apply-watermark-fresh complete-counter soak
          with exact final reconciliation, and generation-bound owner watches
          with raw coverage recomputation and continuous-coverage requirements
          for negative verdicts. The latest scripts are unexecuted and
          unparsed locally; conductor static and runtime validation is pending.
    - [ ] `measure-forward-tls`: STOP for workstation execution (release build
          required); conductor command and artifact contract are ready.
    - [ ] Connection-cut faults 100×3: argued STOP; deterministic black-box
          before/during/after-send TLS boundaries are not observable by the
          current shipping relay. Internal coverage and the missing
          observation are recorded in `.h2a/h6-report.md`.
    - [ ] Clock-rate ≥1 h and 24 h mixed-write soak: trusted product/probe
          receipts, owner topology evidence, conductor execution and
          checkpoints pending on three independent Linux x86_64 kernels.
    - [ ] Host suspend and hypervisor pause: STOP, « exécution par décision
          owner »; watch protocols ready, no owner-station action taken.
    - [ ] Reconcile the design §4.3 prose saying 512 MiB by default with the
          candidate's actual 256 MiB default (`raft.rs:77`, `config.rs:141`)
          before using the proposed 2× `walSuffixBytes` bound as gate evidence.
  - [ ] H7 — Final cross-family re-read on the complete candidate;
        owner validation of `BR11k2-DEROGATION-1` at the final ask.
    - [x] F3 — Refresh the derogation's commit references after rebase.
    - [x] F5 — Version the H6 runbook beside the lab tooling.
    - [x] F6 — Link both reported CI flake occurrences to SB-FLAKE-01.
- [ ] **Lot N — Final validation**
  - [ ] `make check`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
- [ ] Shipping sampler hardening
  - [x] Instrument the existing leader wait with per-sample cost and full-state read totals.
  - [x] Use bounded metadata samples for leadership and memory-cap catch-up, and bound old-leader corroboration by consecutive observations.
  - [ ] Obtain conductor CI measurements on the instrumented baseline and corrected head. Product starvation attribution remains open.
