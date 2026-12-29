# ODB-RAFT-11k — Enabling Raft snapshots and write forwarding

- **Status:** r2, owner decisions recorded 2026-12-26 (§5.2: option A on Q1–Q9; Track
  `01MATAWERMPDYXFGMYASAET0ST`), amended after cross-family review r1. Design only, no code in this
  change. r2 keeps the numbers Q1–Q6, rewrites the options of Q1, Q2, Q3, Q5 and Q6, and adds Q7–Q9.
- **Base:** `bbb3d74` (tip of PR #154, contains lot 11j). All `file:line` references are to that tree,
  except the certificate stager row of §1.3, which cites the tree at `9242187f`. No file cited at `bbb3d74` differs at
  `70f0af04`, the current `origin/main`.
- **Short file names:** `config.rs`, `main.rs`, `database.rs`, `health.rs` and `peer_tls_config.rs` are in
  `crates/opendb-node/src/`; `raft.rs`, `peer_tls.rs`, `forward.rs` and `not_leader_retry.rs` in
  `crates/opendb-consensus/src/`; `crd.rs` and `recovery.rs` in `crates/opendb-operator/src/`; `statefulset.yaml` in
  `deploy/k8s/base/`; `lab.ts` in `tools/peer-tls-lab/`. A bare `:line` refers to the last file named.
- **Parent spec:** `docs/specs/2026-12-19-raft-peer-mtls-design.md`, cited below as *mTLS spec*.
- **Related:** `docs/specs/2026-12-16-raft-snapshots-design.md` (*snapshot spec*),
  `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md` (*forwarding note*),
  `docs/roadmap/raft-snapshots-upgrade-runbook.md` (*snapshot runbook*).
- **openraft:** `openraft: path:line` refers to the pinned openraft 0.10.2 crate source, not to this tree.

Evidence labels used in this document:

| Label | Meaning |
|---|---|
| no label, with `file:line` | read in the tree at `bbb3d74` |
| `track-local` | read in the project's local Track log, but not committed on any ref on 2026-12-22, so a reader of the tree cannot check it. The four records committed in 11k-0 on 2026-12-26 (OQ-13, OQ-4, OQ-11 and Q1–Q9, §5.2) are the exception and are marked committed where cited; every other Track ID below is `track-local` |
| `reported` | stated by a lot 11j report or review, not re-run for this design. Those files are not committed either |
| `derived` | concluded from reading code, not reproduced by a test |
| `unverified` | not checked |

## Summary

1. **Ship in two steps.** Stage 1 enables snapshots only. Stage 2 enables forwarding in a separate candidate.
   This rests on OQ-13 (may snapshots ship alone?). The owner's answer (yes, 2026-12-19) is recorded in Track
   (`01MATAW7SVTN836PXYFAVE8HKE`, committed in 11k-0) and the mTLS spec lists OQ-13 as decided. That record is
   committed before 11k-1 starts (§5.2).
2. **The two switches are not at the same distance from production.** Snapshots need a gate edit: the production
   path is already built and wired. Forwarding also needs runtime wiring that `main()` does not have, status
   reporting that does not exist, and clock evidence from a real cluster.
3. **Both switches stay `off` by default.** `on` becomes acceptable only with `OPENDB_PEER_TLS_MODE=strict`. No new
   environment variable is needed.
4. **The operator condition `PeerTransportSecure` gates the human step, not the binary.** The node's own fleet state
   remains the authority.
5. **Arming snapshots leads to a point of no return.** After a node selects its first snapshot, its data directory
   cannot go back to a pre-snapshot binary. On a node with a long log, this can happen as soon as the capability record
   finalizes (`derived`).
6. **Stage 0 must close first.** The peer-TLS latency gate was missed in the only recorded run found, several snapshot
   tests fail intermittently under load, and the Kubernetes base cannot run peer TLS on three pods as shipped.

---

## 1. Current state

### 1.1 Refusal sites

Both gates run in `main()` before any socket is bound and before the data directory is created
(`crates/opendb-node/src/main.rs:64-72`, directory creation at `:83`).

| Switch | Refusal | What happens today |
|---|---|---|
| `OPENDB_FORWARD_WRITES=on` | `crates/opendb-node/src/config.rs:324-335` | Always refused. An unsupported platform gets its own message first (`:325-330`); every other case gets "refused until ODB-RAFT-11 peer authentication ships" (`:331-334`). This also holds in the fixture build |
| `OPENDB_TEST_FORWARD_WRITES=on` | `config.rs:336-342` | Refused unless built with `test-forward-auth` |
| `OPENDB_RAFT_SNAPSHOTS=on` | `config.rs:378-389` | Refused in a shipping build (`:379-384`). In a fixture build it needs the test switch (`:385-388`) |
| `OPENDB_TEST_RAFT_SNAPSHOTS=on` | `config.rs:372-376` | Refused unless built with `test-forward-auth` |

A separate build guard prevents the fixture feature from reaching a release build; it is tested by
`make test-release-fixture-rejection` (`Makefile:153-165`). Lot 11k does not touch it.

These checks assert the refusals and must change with the gates:

| Check | Location |
|---|---|
| `production_forward_switch_fails_startup_gate` | `config.rs:1467-1483` |
| `snapshot_gate_matrix_refuses_all_switches_in_shipping_build` | `config.rs:1679-1727` |
| `snapshot_gate_matrix_in_fixture_build` | `config.rs:1729` onward |
| Join mode refuses `--raft-snapshots=on` (no peer TLS mode set). This case stays refused after 11k-1; a `strict` case is added per Q8 | `tests/cluster/snapshot-join.test.ts:427-448` |
| `make test-release-forward-gates` | `Makefile:138-151` |
| `make test-release-snapshot-path`, which matches the exact refusal text | `Makefile:167-187`, text at `:180` |

The two release targets above are not part of `make check`, which runs only the fixture-rejection one
(`Makefile:400`), and no CI job names them (`.github/workflows/ci.yml:66-138`).

### 1.2 What each switch gates

**`OPENDB_RAFT_SNAPSHOTS` gates building and sending, not receiving.**

- It sets `build_armed` (`config.rs:418`), which selects the openraft policy at construction: `LogsSinceLast(N)` when
  armed, `Never` otherwise (`crates/opendb-consensus/src/raft.rs:5399-5403`). Changing it needs a restart.
- Receiving depends only on an authorized TLS stream and local enforcement (`raft.rs:1256-1261`, `:1225-1227`). **An
  enforcing 11j node therefore already accepts snapshots and already answers capability `1`** (`raft.rs:1210-1221`),
  with the switch off.
- A build or a send needs all of: permission, the arm, a confirmed fleet, a finalized capability record, no record
  error, no incapable voter, and a matching membership (`raft.rs:816-833`). The first missing condition is published as
  `buildInactiveReason` (`raft.rs:835-862`).
- The capability record finalizes on an armed node once **every voter answers `1`**. It does not require the other
  voters to be armed (`raft.rs:12311-12325`).
- With the switch off, a leader also refuses to **send** a snapshot it already has (`raft.rs:10843-10851`).

**`OPENDB_FORWARD_WRITES` would gate both roles of write forwarding**: a follower sending a write unit to the leader,
and a leader serving it. Today it gates nothing, because production wiring is absent:

- `build_tls_forward_server()` exists but `main()` never calls it (`main.rs:252-283`). `main()` only starts the fixture
  ingress (`main.rs:150-179`).
- `configure_tls_forwarding()` is also never called from `main()` (`crates/opendb-node/src/database.rs:410-435`), so
  the TLS branch of the write path cannot be entered (`database.rs:2610`).

With forwarding off, a follower that knows the leader returns 57P03 with a leader hint (`database.rs:2725-2729`).

### 1.3 What 11j and earlier lots provide

| Provided | Where | Use in 11k |
|---|---|---|
| Local enforcement latch, monotonic within a process | `crates/opendb-consensus/src/peer_tls.rs:4255-4259` | Permission for both features |
| Fleet state: exact effective and committed membership match | `peer_tls.rs:4439-4453` | Runtime gate for both features |
| Fleet changes propagated to the build predicate | `raft.rs:10310-10331` | Pauses and resumes builds without a restart |
| Capability evidence bound to the enforcement epoch | `raft.rs:1229-1243` | Old or fixture records do not count |
| TLS-only forward ingress, re-checked before dispatch | `crates/opendb-consensus/src/forward.rs:512-518`, `:640-650` | Stage 2 server side |
| Status blocks `snapshot`, `snapshotCluster`, `raft`, `peerTls` | `crates/opendb-node/src/health.rs:216-235` | Stage 1 signals |
| Advisory condition `PeerTransportSecure` | `crates/opendb-operator/src/crd.rs:387`, `:499-852` | Human precondition |
| Certificate stager: native sidecar `peer-tls-stager`. Since PR #159 its command is the node binary (`opendb-node stage peer-tls`) and its startup probe is `opendb-node stage probe`, with no shell; `tools/peer-tls-lab/peer-tls-stager.sh` is lab tooling only | `deploy/k8s/base/statefulset.yaml:117-131`, probe `:139-147` (this row only: tree at `9242187f`, after PR #159) | Kubernetes base |
| Peer-TLS environment entries, forward port 7400, NetworkPolicy | `statefulset.yaml:295-302`, `:327-328`; `networkpolicy.yaml:27-36` | Kubernetes base |
| Peer-TLS lab on the shipping image, features off | `tools/peer-tls-lab/lab.ts:2466-2503`; `Makefile:382-397` | Reused in §4 |

The last 11j lab run ended with `LAB_EXIT=0` (`reported`; the summary is committed in `BRANCH.md:140` at `127683b6`, the
run log is not). Its lagging-follower scenario proves catch-up of a retained-state follower, not a snapshot install: its
own comment defers the install to 11k (`lab.ts:2292-2303`). The catch-up came from log replication, because the shipping
binary refuses the snapshot switch (`derived`). The scenario accepts a lag of 10 entries or more (`lab.ts:2426`); no
committed artifact gives the measured value.

### 1.4 Gaps that block enablement

| # | Gap | Evidence | Blocks |
|---|---|---|---|
| G1 | The peer-TLS performance gate has no passing run. A 30 s loopback run under load showed p99 +192 % and one extra election; the gate is at most +20 % and zero | `track-local`: Track `01MA8ZZZD9BR0TS20NWF0BT02T`, 2026-12-20: "The 30 s loopback run under load showed p99 +192 % and 1 extra election […] Must close before 11k enablement." No closing event and no raw output found. P1 (§4.1) replaces this evidence with a committed run | Stage 1 |
| G2 | Mixed clusters with real pre-ODB-RAFT-11 binaries are untested at the transport level | same Track item | Stage 1 |
| G3 | Snapshot and restart tests fail intermittently under load, then pass on retry. Every recorded failure message is a missed deadline (no leader in time, write or exchange timeout, snapshot not selected in time). The 11j review judged this host-load timing; no root cause is recorded | `reported`, 11j r3 review | Stage 1 |
| G4 | The base mounts one certificate Secret in all three pods (`statefulset.yaml:389-399`), but each node checks the certificate against its own node ID (`crates/opendb-node/src/peer_tls_config.rs:384-392`). The lab works around it with a per-pod host path (`lab.ts:1154-1166`) | code | Stage 1 on Kubernetes |
| G5 | The base sets no `updateStrategy`, while the mTLS spec requires `OnDelete` because only the leader is ready (`:954-957`). Only the lab sets it (`lab.ts:1168`) | code | Stage 1 on Kubernetes |
| G6 | The base volume is 1 GiB (`statefulset.yaml:420-429`) and the default free-space floor is also 1 GiB (`raft.rs:82`). On storage that enforces the volume size, every build and receive would be refused (`raft.rs:4348-4362`, `:8914-8948`). Whether `local-path` enforces it is `unverified` | `derived` | Stage 1 on Kubernetes |
| G7 | The peer state `legacy-plaintext` is specified (mTLS spec `:1032`) and known to the operator (`recovery.rs:138`), but no consensus code produces it. Emitting it or amending the contract is decision Q9 | Track `01MAD98ANR0DGDBYH03FR7G0S0`, assigned to 11k | Stage 1 |
| G8 | The snapshot runbook's arm step uses the test switch, which a shipping binary refuses (`:53-57`) | doc | Stage 1 |
| G9 | No forwarding block or counter exists in `/status` (`health.rs:216-235`) | code | Stage 2 |
| G10 | No cluster evidence for the clock-rate bound or suspend detection (mTLS spec `:1376-1380`). The shipping image is x86_64 only (`Dockerfile.alpine:14`, `Makefile:532-535`) | code and spec | Stage 2 |

---

## 2. Enablement design

### 2.1 Order: snapshots first, then forwarding

| Criterion | Snapshots | Forwarding |
|---|---|---|
| Work left | Gate edit, runbook, lab | Gate edit, plus ingress and origin wiring, status block, two small fixes |
| Partial arming | Safe: unarmed enforcing nodes already receive | Definite refusal while the leader has no ingress (§3.4) |
| Observability | Present in `/status` | Missing (G9) |
| Open evidence | Lab run with snapshots on | Clock evidence, SQL matrix over TLS, joint test |
| Value in the Kubernetes base | Bounded log growth, catch-up for lagging followers | Limited: see below |

Forwarding helps clients that reach a follower. In the base, `/ready` is true only on the leader (`main.rs:437-446`,
`health.rs:264-268`) and the SQL Service does not publish not-ready pods (`deploy/k8s/base/services.yaml:17-29`). That
Service therefore normally routes to the leader. Forwarding also does not serve autocommit reads on a follower
(forwarding note `:167`).

A single step would couple a feature that is ready for its candidate to one that is not, and would make a regression
harder to attribute. At `bbb3d74`, the mTLS spec describes the split conditionally (`:1294-1296`): if OQ-13
allows snapshots alone, a snapshots-only candidate carries positive snapshot and negative forwarding matrices, and
the joint test moves to the forwarding candidate. That condition is satisfied: OQ-13 was decided yes by the owner on
2026-12-19 (Track `01MATAW7SVTN836PXYFAVE8HKE`, committed in 11k-0, §5.2), and the Track decision recorded
there (Q1–Q9 = option A) confirms the two-stage order.

### 2.2 Pull requests

The candidate rule applies to stages 1 and 2: the gate edit is the last edit, all evidence runs on that candidate, and
everything runs again after its last change (mTLS spec `:850-855`).

| PR | Content | Shipping behavior |
|---|---|---|
| **11k-0** prerequisites | First, the decision records of §5.2. Then G1–G8: measurements, interop, test stability, manifests, runbook, `legacy-plaintext`. Lab scenarios written but not yet passing with snapshots on | Unchanged, both switches refused |
| **11k-1** snapshot candidate | Snapshot gate edit, its matrices, lab evidence | Snapshots accepted with `strict`; forwarding refused |
| **11k-2** forwarding candidate, in 11k or in its own lot (Q5) | Wiring, status block, fixes, then the forwarding gate edit | Both accepted with `strict`, forwarding only on the architectures of Q6 |

11k-0 may be split into several PRs to respect the commit and size limits in `rules/MASTER.md`.

`Makefile`, `Dockerfile*` and `.github/workflows/**` are forbidden paths by default (`harness.profile.json:3-13`).
Each PR that touches them declares a `BR11k-EXn` exception.

### 2.3 Gate rules

No new variable is introduced. The existing refusals become conditional.

**Snapshot gate (11k-1), in `validate_snapshot_gates()`:**

```
OPENDB_TEST_RAFT_SNAPSHOTS=on            -> unchanged: fixture build only
OPENDB_RAFT_SNAPSHOTS=on accepted if and only if
     (Raft mode AND OPENDB_PEER_TLS_MODE=strict)
  OR (fixture build AND OPENDB_TEST_RAFT_SNAPSHOTS=on)
otherwise -> refused before bind, naming both variables and the mode found
```

**Forwarding gate (11k-2), in `validate_forwarding_gates()`:**

```
OPENDB_TEST_FORWARD_WRITES=on            -> unchanged: fixture build only
OPENDB_FORWARD_WRITES=on accepted if and only if
     accepted platform AND Raft mode AND OPENDB_PEER_TLS_MODE=strict

accepted platform = Linux x86_64            under Q6 option A (recommended)
                  = Linux x86_64 or arm64   under Q6 options B and C

both switches on simultaneously           -> refused before bind (excluded cell)
```

Design points:

- **The platform rule is enforced by the gate, not by the absence of an image.** Anyone can build an arm64 binary from
  source. Today `validate_forwarding_platform()` accepts Linux x86_64 **and** arm64
  (`not_leader_retry.rs:114-132`). Under Q6 option A, 11k-2 narrows that function to x86_64, with a message saying that
  arm64 evidence is missing. The startup gate, the ingress and the client all call it (`config.rs:325`,
  `main.rs:262`, `forward.rs:456`, `:698`), so one edit covers them. The decision takes OS and architecture as
  arguments, so the arm64 refusal can be tested on an x86_64 host.
- **The two switches cannot both be on.** The acceptance rule above excludes
  the cell `OPENDB_FORWARD_WRITES=on` together with
  `OPENDB_TEST_FORWARD_WRITES=on`: the production TLS ingress and the fixture
  ingress both bind `OPENDB_FORWARD_ADDR`, so `validate_forwarding_gates()`
  refuses the pair before any bind instead of letting the two listeners race
  for the port. One ingress mode runs per process, and the origin role
  follows the surviving switch.
- **Join mode follows the same rule** (decision Q8). `uses_openraft()` is true for a joining node (`config.rs:241-243`),
  so `--join` with `strict` counts as Raft mode. A joining node that is armed stays pending until the fleet confirms a
  membership that contains it (mTLS spec `:647-649`).
- **The check stays where it is.** The gates run before the TLS mode is resolved (`main.rs:64-82`), but they can read
  the raw setting (`config.rs:187-188`). An unset mode never resolves to `strict`: it becomes `off`, or startup fails
  (`peer_tls_config.rs:535-555`). Refusals keep happening before the data directory exists.
- **`strict` but not yet enforcing is accepted.** The node starts armed and pending, as the parent matrix requires
  (mTLS spec `:863-873`). The runtime predicates keep the feature inactive.
- **Refusal covers standalone mode.** Neither feature has a meaning without peers. The parent matrix does not state
  this case, so 11k adds it.
- **`snapshots_permitted` stays false in a shipping build.** It is the fixture permission (`raft.rs:1245-1250`).
  Production permission is evaluated at runtime.
- **One fixture-build case changes.** A fixture build now accepts `OPENDB_RAFT_SNAPSHOTS=on` with `strict` in Raft mode
  and the test switch off. It then runs the production path: `snapshots_permitted` is false and `build_armed` is true.
  Without `strict`, the fixture build still requires the test switch, as today (`config.rs:385-388`).

Expected startup matrix after 11k-1, for a shipping binary:

| `OPENDB_PEER_TLS_MODE` | Snapshots `on` | Forwarding `on` | Either test switch `on` |
|---|---|---|---|
| unset, `off`, `permissive`, with or without `--join` | refused | refused | refused |
| `strict`, Raft mode, genesis member | accepted | refused (after 11k-2: accepted on the platforms of Q6) | refused |
| `strict`, Raft mode, `--join` | accepted (Q8 option A) | same as above | refused |
| `strict`, standalone | refused | refused | refused |

### 2.4 Default posture

- Both switches keep `off` as default, in the binary and in the base manifests.
- The base keeps `OPENDB_PEER_TLS_MODE=off`, which `tools/check-manifests.ts:846` already asserts. 11k-0 adds an
  assertion that the base never sets either feature switch to `on`.
- An operator enables a feature explicitly, per cluster, after the preconditions of §3.1.
- Automatic enablement when the condition turns green is rejected. The first snapshot is irreversible for the binary
  version (§3.2) and needs a backup first, so it must be a deliberate act.

### 2.5 Interaction with `PeerTransportSecure`

The mTLS spec makes the operator's view advisory (`:945-946`). 11k keeps that boundary:

| Layer | Role |
|---|---|
| Startup gate | Refuses configurations that can never be safe |
| Node runtime predicates | **Authority.** Decide on each build, send and forward |
| `PeerTransportSecure` | **Human precondition.** Must be `True` with reason `FleetSecure` before the first arm and again before each following pod |
| Operator | Reads status only; never sets a switch or restarts a pod for this purpose |

The condition expects fresh evidence toward every member, with a 30 s bound (`crd.rs:389-392`), so it is expected to
leave `True` while a pod restarts. Waiting for it to return is the natural pace of the rollout.

The condition has two limits the runbook must state:

- It reads only the `raft` and `peerTls` blocks (`crd.rs:414-422`). It says nothing about snapshots or forwarding.
- It does not prove network isolation, which no status endpoint can attest (mTLS spec `:948-952`).

Without the operator, the same precondition is read from each node: `peerTls.enforced: true` and
`peerTls.fleetState: confirmed` on every node (mTLS spec `:713`).

### 2.6 Kubernetes manifests (11k-0)

| Change | Reason |
|---|---|
| Certificate per ordinal (owner decision Q3) | G4 |
| `updateStrategy: OnDelete` | G5. A default rolling update waits for a restarted follower to become ready, which does not happen |
| Larger volume request (owner decision Q4) | G6 |
| Commented `OPENDB_CLUSTER_NAME` entry beside the TLS mode | Required when the mode is not `off` (`statefulset.yaml:293-294`) |
| Commented feature switches, with a pointer to the runbook | Discoverable without changing the default |
| Checks for all of the above in `tools/check-manifests.ts` | Prevents drift |

The CRD needs no new field: the operator does not manage the StatefulSet (`deploy/k8s/README.md:159-162`).

### 2.7 Forwarding wiring (11k-2)

1. **Bind before announcing.** `serve()` binds inside the server (`forward.rs:427-432`), and the fixture only logs a
   failure from a spawned task (`main.rs:174-178`). Production binds first, fails startup if the bind fails, then
   passes the listener to `serve_on()` (`forward.rs:434`).
2. **Configure both roles together** from the same switch: the ingress, and `configure_tls_forwarding()` with the port
   of `OPENDB_FORWARD_ADDR` and the explicit peer map.
3. **Report an ingress that stops** in `/status` instead of only in a log line.
4. **Classify a failed dry run.** When a dry-run request fails after sending, the code falls through to the generic
   not-leader error (`database.rs:2665-2673`). The effect is definite and nothing was written. Keep SQLSTATE 57P03, and
   change the message to say that the forward transport failed.
5. **Refuse a bracketed non-IP host** in the forward peer map (Track `01MACMPDN81F6AEDMBJMKGGQVW`, item 5).
6. **Add the status block of §3.5.**

### 2.8 Text that becomes false

In 11k-0, before any other change, the mTLS spec is aligned with the decision records of §5.2: its header, which listed
OQ-4, OQ-11 and OQ-13 as open, and §18 (OQ-4, OQ-13). OQ-3 and OQ-9 stay open: the committed OQ-13 Track record
(`01MATAW7SVTN836PXYFAVE8HKE`) answers OQ-13 only and contains no answer to OQ-3 or OQ-9, and no other committed source
records an owner decision on them; §18 keeps the author's recommendations for both.

The rest is corrected in the candidate that changes the behavior:

- `config.rs:80-81`, `:99`, `:108-111`, `:320-322`; `main.rs:64`, `:252-255`; `database.rs:410-413`, `:583-585`
- `crates/opendb-consensus/src/not_leader_retry.rs:20-24` and the unused mesh constant at `:42-46`
- the send refusal "snapshots are disabled in milestone 1" (`raft.rs:10844-10847`), which should carry the inactive
  reason instead
- under Q6 option A, in 11k-2: `not_leader_retry.rs:110-115`, and mTLS spec `:1376-1380` and `:1439-1441`, which name
  both architectures

---

## 3. Safety and rollout

### 3.1 Rollout on a cluster

Each stage is a separate roll. "Healthy" means the condition is `True`, or its per-node equivalent (§2.5), and the
restarted node has applied a commit position sampled from the leader after its restart.

**Stage 1: snapshots**

| Step | Action | Continue when |
|---|---|---|
| 1.0 | Complete the TLS migration to `strict` with both switches off (mTLS spec §10.5) | Fleet confirmed on every node |
| 1.1 | Check free space: at least the floor plus **two** snapshot sizes on every node, estimated from the state size. The code itself requires the floor for a build, and the floor plus one snapshot for a receive; the second one is a proposed margin | Satisfied on every node |
| 1.2 | Back up every data directory | Each backup's restore has been tried on a disposable host **with no network route to the cluster**: the copy carries the node's identity. The trial copy never rejoins, so it needs no approval under Q7 |
| 1.3 | Bring every follower to within `KEEP_LOGS` of the leader | Lag below 1000 entries (default, `raft.rs:80`) |
| 1.4 | **Canary:** arm one non-leader and restart it, with writes running | On that node: `buildActive: true`, then one full **local** cycle: its own `lastLogId` and `purgedLogId` advance, no errors. The leader is still unarmed at this point |
| 1.5 | Arm the remaining non-leaders one at a time, then the leader | Same checks on each node |
| 1.6 | Observe | §4.3 soak criteria |

**Why an unarmed leader does not block step 1.4.** Building and purging are local to each node; only sending a snapshot
is a leader's act. The chain, on the canary:

1. The arm finalizes locally. Every node runs its own capability prober (`raft.rs:2232-2249`), and finalization needs
   the other voters' answers, not their arms (`raft.rs:12311-12325`).
2. openraft checks the snapshot policy in the main loop of **every** node, against the committed index as that node
   knows it, with no leader condition (openraft: `src/core/raft_core.rs:1100-1115`, `:1556`;
   `src/config/config.rs:125-143`). The policy comes from the node's own arm (`raft.rs:5399-5403`).
3. The build is admitted by the local predicate (`raft.rs:8841-8867`). The node's own forwarder task, started on every
   node (`raft.rs:2213-2218`), then hands the finished snapshot to openraft (`raft.rs:10362-10364`).
4. After the build, openraft schedules the purge. A node that is not leading purges at once (openraft:
   `src/engine/engine_impl.rs:802-828`, `:842-853`).

The leader's refusal of §1.2 (`raft.rs:10843-10851`) covers only `full_snapshot`, the send path, which the canary does
not use. This chain is `derived`: the existing rolling-restart test checks a build on the leader only
(`raft.rs:26412-26429`). §4.2 adds the missing in-process test, and S2 repeats it in the lab.

The cycle needs data. With default settings a build starts once 5000 entries or 256 MiB have accumulated since the last
snapshot (`raft.rs:76-77`), and the purge keeps the last 1000 entries. A node with a longer log builds as soon as its
record finalizes. On a cluster with a short log, step 1.4 waits for writes; that is not a failure.

The canary limits the irreversible change to one node while the others keep their full logs. Do not stop there for long:
an unarmed node that installs a snapshot loses its log prefix but cannot serve one as leader.

**Stage 2: forwarding.** It starts only after stage 1 has met its soak criteria on that cluster, and only once the
trigger chosen in Q5 has occurred.

| Step | Action | Continue when |
|---|---|---|
| 2.1 | Check that port 7400 is reachable between pods and from nowhere else | Probe results recorded |
| 2.2 | Arm each node, non-leaders first | Ingress listening on that node |
| 2.3 | Send a canary write through each follower | Committed once, result returned |
| 2.4 | Open follower access to ordinary clients | §4.4 soak criteria |

### 3.2 Rollback

| Situation | Rollback | Limit |
|---|---|---|
| Armed, no snapshot selected yet (`snapshot.lastLogId` is `null`) | Switch off, restart **on the same binary** | None for the same binary. This row is not a downgrade path: finalization alone may already have triggered a first build (summary, point 5). Before any older binary, stop the node and check that `version` in `raft-state.json` is not 3; it becomes 3 only when a snapshot is selected (`raft.rs:1657-1663`). A pre-snapshot binary also predates peer TLS, so an enforcing fleet refuses it (mTLS spec `:1305`) |
| At least one snapshot selected | Switch off, restart. The 11j binary already reads this state format (`raft.rs:1666`, `:6618-6622`), but it refuses the switch, so set it to `off` **before** changing the image. Tested by S8 | A binary without version 3 state support refuses the directory (snapshot spec `:1873`, `:1878-1882`) |
| Return to a pre-snapshot binary | Restore the backup, or resynchronize | Writes since the backup are lost if the whole cluster is restored |
| Forwarding armed | Switch off, restart | No stored state to undo. Clients that received 08007 must still reconcile |
| Peer TLS after any latch | No live rollback; stopped-cluster procedure on owner decision (mTLS spec `:720-723`) | Turn both features off first, or startup is refused by §2.3 |

**Switching snapshots off can strand a follower.** The leader has purged its log up to the snapshot, and with the
switch off it refuses to send that snapshot (`raft.rs:10843-10851`). A follower behind the purge point then cannot
catch up. Two rules follow:

1. Before switching off, bring every follower past the leader's `purgedLogId`.
2. If a follower is already stranded, arm the leader again. Do not wipe the follower: restarting an empty base ordinal
   runs cluster genesis, which the mTLS spec forbids (`:1267-1270`).

A fleet suspension has the same effect while it lasts, since it also disables sends.

Who may approve a restored directory is question OQ-12a of the mTLS spec (§18). Q7 option A (2026-12-26) decides it
for the first deployments: the owner vouches case by case. Until a later revision names a delegate, bringing a restored
directory back into a cluster is an owner act. A trial restore that never rejoins (step 1.2) needs no approval.

### 3.3 Combinations to avoid

| Never combine | Why | Enforced by |
|---|---|---|
| Either feature with `off` or `permissive` | Peers are not authenticated | Startup gate |
| A test switch with a shipping binary | Bypasses authentication | Startup gate and build guard |
| Arming with the TLS migration in the same roll | A failure cannot be attributed, and the TLS rollback path closes | Runbook |
| Arming with `OPENDB_PEER_TLS_ENFORCE=immediate` | A peer that was not ready is cut off (mTLS spec `:1313`) | Runbook |
| Arming with a CA or certificate rotation | A stream on a superseded certificate generation gets no new work (mTLS spec `:904-910`), so transfers abort | Runbook |
| Arming with a membership change | Any difference from the confirmed membership returns the fleet to unconfirmed (mTLS spec `:655-664`) | Node predicate and runbook |
| Snapshots and forwarding in the same roll | Two new behaviors on the same leader | Runbook |
| Arming with a binary upgrade | Same attribution problem, plus the irreversible state change | Runbook |
| Snapshots off while a follower is behind the purge point | Strands the follower (§3.2) | Runbook, with a lab test |

### 3.4 Failure modes

**Snapshots**

| ID | Failure | Behavior | Response |
|---|---|---|---|
| K-1 | **First-snapshot shock.** The whole live state is encoded once per node (snapshot spec `:3164-3169`) | CPU and disk load; one build at a time per node (`raft.rs:8830-8832`) | Canary, one node at a time, off-peak |
| K-2 | **Transfer timeout loop.** One transfer has 300 s in total (`raft.rs:81`, `:10924`). At the 8 MiB/s planning rate of the mTLS spec (`:460-464`), a snapshot above about 2.3 GiB cannot finish and is retried from the start. `derived` | `transferBytesSent` grows, follower never installs | Before arming, check `snapshot size / measured rate` against half the timeout. Raising the timeout also lengthens the certificate cutoff bound (mTLS spec `:916-919`) |
| K-3 | **Purge overtakes the transfer.** openraft postpones a purge for logs being sent, but not for a snapshot being sent (openraft 0.10.2, `src/progress/entry/mod.rs:169-188`, `src/engine/handler/replication_handler/mod.rs:665-696`). Builds are not deferred during a send either (`raft.rs:8788-8912`). If a new build completes during a transfer, the leader keeps only `KEEP_LOGS` entries before it. The follower may then install a snapshot whose next entries are already purged, and need another one. With default settings, about 5000 entries during one transfer are enough, or fewer if the byte threshold triggers a build. `derived` | Repeated installs, no convergence | Size `KEEP_LOGS` above `write rate × transfer time`. Tested by lab scenario S5 |
| K-4 | **Several followers behind at once.** The sender has no global limit: one transfer per peer (snapshot spec `:2269-2272`) | Leader bandwidth shared, risk of elections | Never take two followers down together; scenario S6 |
| K-5 | **Free space below the floor** | Refusal without stopping Raft; the log keeps growing | Alert on `lastError` and `buildFailures` |
| K-6 | **Fleet suspended or unconfirmed** | Builds and sends pause; reason `fleet-not-confirmed` | Follow the incident procedure. Do not disable TLS |
| K-7 | **Leader lost during a transfer** | Transfer abandoned; the new leader continues only if it can send | Finish arming every node; scenario S4 |

**Forwarding**

| ID | Failure | Behavior | Response |
|---|---|---|---|
| K-8 | **Ambiguous commit.** Connection lost after a commit was sent | 08007; the unit is applied at most once and never replayed (mTLS spec `:825-832`, `database.rs:2665-2669`) | Clients reconcile before retrying; document it |
| K-9 | **Divergence between replicas.** A forwarded unit runs on the leader and enters the same Raft log as a local write, so forwarding adds no second write path (`derived`). The remaining risk is one unit executed twice | One forward attempt per unit (`database.rs:2611-2617`) | Joint test compares row contents on every replica |
| K-10 | **Pause not seen by the suspend detector.** It compares two Linux clocks (`not_leader_retry.rs:153-163`). A comment says it catches brief VM pauses (`:101-107`). A hypervisor that freezes both clocks equally would be invisible. `unverified` | Leader may accept a unit after the origin's deadline; the origin still answers 08007 at its own deadline | Test on a real VM pause before stage 2, and correct the comment if needed |
| K-11 | **Partial arming.** Follower armed, leader has no ingress | The unit is never sent, so the client gets 57P03 | Expected during the roll |
| K-12 | **Slot exhaustion.** The leader has 16 forward slots (`forward.rs:68-69`) | Extra connections are closed without a reply (`forward.rs:529-531`); the client gets 57P03 (`derived`) | Alert on refusals; raise only with evidence |

### 3.5 Signals that gate each stage

**Stage 1 signals already exist** in `/status` (`raft.rs:406-452`, `:3067-3141`):

| Signal | Go | Stop |
|---|---|---|
| `peerTls.enforced`, `peerTls.fleetState` | `true`, `confirmed` on every node | Anything else |
| `snapshotCluster.finalized`, `.buildActive` | `true` on each armed node | `false` for more than 60 s while the fleet is confirmed |
| `snapshotCluster.buildInactiveReason`, `.latchError` | `null` on each armed node | Non-null |
| `snapshot.lastLogId`, `snapshot.purgedLogId` | Advance every cycle | Static while more than two thresholds of entries are applied |
| `snapshot.buildFailures`, `.rotationFailures` | No increase | Any increase |
| `snapshot.lastError` | `null` | Non-null |
| `snapshot.sendingTo` with `transferBytesSent` | Empty in steady state | Same peer present for longer than the transfer timeout |
| Follower lag (`raft.lastAppliedIndex` against the leader's `clusterCommittedIndex`) | Below `KEEP_LOGS` | Growing across two samples 60 s apart |

The 60 s windows are proposed values, to be confirmed by the lab.

**Stage 2 signals must be added first** (G9). Proposed `/status` block, present only in Raft mode:

```
forwarding: {
  enabled, ingressListening, lastError,
  origin: { attempted, committed, rejected, notSent, outcomeUnknown },
  leader: { served, rejectedNotEnforced, rejectedNotLeader, rejectedNotMember,
            rejectedSuspend, rejectedDeadline, slotsInUse, slotsRefused }
}
```

Counters carry no peer-supplied text, following the rule of the mTLS spec (`:1033-1036`). `outcomeUnknown` is the
main safety signal: in steady state, with no failure injected, it must stay at zero.

---

## 4. Verification plan

Commands go through `make`. Every run records the commit, the binary digest and the image digest. The summary and raw
figures of each run that serves as evidence are committed under `docs/`, so that no gate rests on a `track-local` or
`reported` figure. If the image changes between the lab and the merge, the lab runs again. That matters now because a
separate lane is migrating base images (Track `01MAFA4BZ1FJBQJCFHJFCMZC6T`).

### 4.1 Stage 0 exit criteria

| ID | Evidence | Pass |
|---|---|---|
| P1 | `make measure-peer-tls` with its default 600 s soak (`Makefile:553-559`), on an otherwise idle host | At most +1 ms p50, +20 % p99, zero extra elections (OQ-4, §5.2). If the run meets them, Q1 has no effect. If it misses, the answer to Q1 decides: **A**, P1 stays open until the remedy passes the same run; **B**, P1 closes with the measured miss published in the runbook; **C**, P1 is judged against the revised thresholds |
| P2 | Rolling restarts between a real pre-ODB-RAFT-11 binary and the candidate, both directions | Every restart catches up; no lost write |
| P3 | The tests with a recorded intermittent failure (`reported`): h1, h2 and h9 of `peer_tls_11h_tests`; `procedure_rolling_migration_stopped_drill_and_rollback_before_latch`; `raft_11b_large_entry_gate_envelope_default_options_single_and_catchup_batch`; `activation_restart_finalized_node_writes_stopped_09f2` | Per owner decision Q2 |
| P4 | Base rendered for three pods | Each pod starts in `strict` with its own identity; `make check-manifests` rejects a shared one |
| P5 | `legacy-plaintext` resolved as decided in Q9 | **A**, emitted, with a test using a real pre-ODB-RAFT-11 peer (shared with P2); **B**, mTLS spec, operator comment and operator test amended together |
| P6 | `test-release-forward-gates` and `test-release-snapshot-path` run in CI | Both required for merge |
| P7 | Runbook followed literally by someone who did not write it | Completed without an undocumented step |

### 4.2 Stage 1: unit and integration

| Level | Evidence | Pass |
|---|---|---|
| Unit | Matrix of §2.3 over mode × (genesis member, `--join`, standalone) × both snapshot switches × build type | Every cell asserted, including message content. Two cells are new: fixture build with `strict`, Raft mode, master `on` and test switch `off` is accepted with `snapshots_permitted` false and `build_armed` true; `--join` with `strict` and master `on` follows Q8 |
| Executable | Same matrix on the real release binary (extend `make test-release-snapshot-path`) | Each refusal exits non-zero **and** leaves no data directory. Each accepted case reaches a listening status port |
| Executable | Forwarding still refused in every cell | `make test-release-forward-gates` passes |
| In-process, real TLS | Existing 11h suite (`Makefile:167-172`), plus the missing success half of test h5b (Track `01MABXT0SFDC63263HY86S123T`) | All pass |
| In-process | New: snapshots switched off after a purge; the follower is stranded, then recovers once re-armed | Both halves asserted |
| In-process, real TLS | New: three enforcing voters, only one non-leader armed (§3.1 step 1.4) | The armed non-leader selects a snapshot and purges its own log; the unarmed leader builds nothing and sends nothing |
| In-process, real TLS | New: a joining learner armed before admission (if Q8 option A) | Pending until the fleet confirms a membership that contains it; receives and installs a snapshot; then builds its own |
| Fixture | `make test-test-forward` | Passes. Without `strict`, fixture behavior is unchanged; the one changed case is the `strict` cell above, added to `snapshot_gate_matrix_in_fixture_build` (`config.rs:1729` onward) |
| Standing gates | `make check`, which includes `test-release-fixture-rejection`. PRs that touch a manifest also run `make sbom` and `make check-admission` (mTLS spec `:1050-1056`) | All pass |

### 4.3 Stage 1: lab

The lab extends `make lab-peer-tls`, on the shipping image with the real TLS roll. It starts from the state left by
scenario (a). The older fixture lab does not qualify, because it relies on the test switch
(`tools/k3s-snapshot-lab.ts:599-602`). S2 runs first, because it is the roll that arms the cluster; the other scenarios
use the armed cluster.

Thresholds are lowered to keep runs short (proposed: 200 entries, 50 kept). One run uses the default values.

| ID | Scenario | Pass |
|---|---|---|
| S1 | **Retained-state follower.** Stop a follower, write until the leader purges past it, restart it on the same volume | (a) before restart, leader `purgedLogId` index is above the follower's last applied index; (b) `transferBytesSent` on the leader rises by at least the snapshot size; (c) the follower's `snapshot.lastLogId` equals the leader's at the time of sending; (d) the follower applies past a commit position sampled **after** the install; (e) volume UID and node ID unchanged; (f) row contents identical on all nodes |
| S2 | Canary, then full arm, under write load | Step 1.4 met on the canary **while the leader is still unarmed** (leader `buildInactiveReason` is `build-switch-off`, its `lastLogId` stays `null`); then step 1.5; no acknowledged write lost |
| S3 | Fleet suspension while armed, then acknowledgment | Reason becomes `fleet-not-confirmed`; no build during the suspension; builds resume without a restart |
| S4 | Kill the leader during a transfer | Follower converges through the new leader; no staging file left |
| S5 | **Purge overtakes the transfer (K-3).** Throttle the link and write more than one threshold during the transfer | Converges in at most two installs with the documented sizing. The unsafe sizing is also run, and its result recorded |
| S6 | Two followers behind at once | Both converge; no election beyond those caused by the scenario |
| S7 | Free space below the floor | Refusal reported, Raft stays available, recovery after space is freed |
| S8 | Switch off, then return to the 11j image | Starts with the switch off; data intact |
| S9 | CA rotation on an armed cluster, no transfer active | No pod restart; builds continue |

**Soak:** 24 h with default thresholds, long enough for at least three snapshot cycles per node. Pass: zero
`buildFailures`, `latchError` always null, zero extra elections, and a bounded `walSuffixBytes`. That field counts the
WAL bytes after the selected snapshot (`raft.rs:3080-3089`), so it is not zero on a live node. Bounded means that it
drops each time `snapshot.generationIndex` changes and never exceeds twice `OPENDB_RAFT_SNAPSHOT_BYTE_THRESHOLD`
(512 MiB by default): one threshold requests a build, the second leaves room for writes made during that build. The
duration and the factor of two are proposals.

### 4.4 Stage 2

Everything in §4.2 and §4.3 runs again on the forwarding candidate, plus the rows below. The rows that depend on the
architecture follow the answer to Q6, like the gate of §2.3.

| Level | Evidence | Pass |
|---|---|---|
| Unit | Forwarding matrix, including platform, `--join` and standalone cases; dry-run classification; bracketed host | Every cell asserted. The arm64 cell expects a refusal under Q6 option A, acceptance under B and C |
| Startup | Port 7400 already in use | Startup fails with a clear error |
| SQL and pgwire | The forwarding note's §4 matrix (`:255-274`) over production TLS, on the shipping binary | Every row passes |
| Joint in-process test | Both features armed through migration, leader change, learner promotion, reload and fleet regression (mTLS spec `:1282-1285`) | Real compaction, successful forwarding, correct 08007 handling |
| Measurement | `make measure-forward-tls` (`Makefile:561-565`) | Recorded; a latency budget is set from the first run |
| Lab, clock rate | Rate ratio between every pair of nodes, sampled for at least 1 h. Under Q6 option A: x86_64 only. Under B: x86_64 and arm64. Under C: x86_64 only, and the missing arm64 run is recorded as accepted by the owner | Every ratio at or above 0.999 |
| Lab, suspend | Host suspend, and a hypervisor pause, longer than the write deadline, on the same architectures as the clock-rate row | Suspend detected. For the pause: detected, or the result recorded and K-10 decided before the gate opens |
| Lab, faults | Cut the connection before send, during send and after send, 100 times each, with a unique key per write | Zero duplicates; zero writes reported committed but absent; before-send failures never return 08007 |
| Soak | 24 h of mixed local and forwarded writes | `outcomeUnknown` stays at zero; row contents identical on all nodes |

### 4.5 What stays unproven after 11k

- Replacing a node that lost its data. No shipping control path removes, adds or promotes a member (mTLS spec
  `:1267-1273`).
- NetworkPolicy enforcement on a cluster whose network plugin differs from the lab's.
- Behavior above the tested snapshot size and write rate. The runbook states the tested maximum.

---

## 5. Risks and owner decisions

### 5.1 Main risks

| Risk | Treatment |
|---|---|
| The first snapshot makes the binary version irreversible | Backup and canary (§3.1); no automatic enablement |
| Snapshots never converge on a large or busy cluster (K-2, K-3) | Sizing rule in the runbook, S5, soak |
| Peer TLS adds latency that causes elections (G1) | Decision Q1 |
| A real defect is dismissed as an intermittent test failure (G3) | Decision Q2 |
| Restore authority for the first deployments (OQ-12a) | Decided by Q7 option A (2026-12-26): the owner vouches case by case; naming a delegate is a later revision |
| A decision this design relies on is not recorded in the tree (OQ-13, OQ-4) | Records committed first in 11k-0 (§5.2) |

### 5.2 Decisions requested — now recorded

**Decided 2026-12-26.** The owner selected option A on Q1–Q9 below. The record is Track
`01MATAWERMPDYXFGMYASAET0ST`, committed in 11k-0 together with the OQ-13, OQ-4 and OQ-11 records cited in the
table below. Each question is marked decided in place.

**Earlier decisions this design relies on.** They are not asked again, and their records are now committed:

| Question | Recorded answer | Record | In the tree |
|---|---|---|---|
| OQ-13, snapshots alone | "OQ-13 yes, snapshots may ship alone with forwarding refused" (owner, 2026-12-19) | Track `01MATAW7SVTN836PXYFAVE8HKE` (committed in 11k-0) | **Decided:** mTLS spec header and §18 corrected in 11k-0 |
| OQ-4, performance gates | "<= +1 ms p50, <= +20% p99, zero extra elections in a 10-minute soak" (owner, 2026-12-19) | Track `01MATAWEEHHFRQP6VGXT26MWM0` (committed in 11k-0) | **Decided:** mTLS spec §18 marks the OQ-4 thresholds as decided by the owner (2026-12-19) and the header is corrected in 11k-0. The 8 MiB/s planning rate is likewise marked as an owner decision, in a code comment (`peer_tls.rs:1012-1013`) |
| OQ-11, forwarding clock | Linux x86_64 and arm64, `r = 0.999` (owner, 2026-12-21) | mTLS spec `:1439-1450`; Track `01MATAWEKTMM4H6DBWEZXE999A` (committed in 11k-0) | **Decided.** The header is corrected in 11k-0; Q6 option A narrows the 11k-2 gate (see Q6) |

The first change of 11k-0 commits the Track log and corrects the spec (§2.8), as done in this lot. **11k-1 does not
start before that commit.** If the owner does not recognize one of these answers, it becomes an open question again;
for OQ-13 that reopens the two-stage order (§2.1).

Each question below takes exactly one option.

**Q1. If the peer-TLS performance gate still misses on an idle host, is the release rule upheld or overridden?** Blocks
11k-1. The mTLS spec already sets the rule: a miss blocks release until a measured remedy exists, namely a persistent
authenticated connection per peer (`:474-476`, `:1318`). Without an answer, the rule applies.

**Decided 2026-12-26: option A.**

- **A. Uphold the rule (recommended, and the default).** Stage 1 waits until the remedy is built and passes P1. Cost:
  one more transport lot.
- B. Override the rule: ship snapshots with the measured miss documented as a limit. Faster, but an extra election under
  load would reach production. The spec must record the exception.
- C. Override the thresholds: reopen OQ-4 and set new values from the measurement. The rule stays, with the new values.

**Q2. What proof of stability is required for the snapshot tests that fail intermittently?** Blocks 11k-1. The options
are grades of one standard: each asks for less than the one before it. The final bar of A and B is the same, 20
consecutive passes of the P3 tests on an idle host; one failure restarts the count.

**Decided 2026-12-26: option A.**

- **A. A bounded investigation, then 20 passes (recommended).** Each failing test is run under a controlled, recorded
  load with tracing, for at most 200 runs or one working day. It ends in one of three ways:
  1. a root cause is found and fixed;
  2. every failure is a missed deadline and no state check fails: the test is recorded as "timing, cause not found",
     with its traces, and this does **not** block;
  3. any failure shows wrong state (lost or duplicated write, divergent rows, panic outside a deadline): this blocks
     11k-1 until the cause is found.

  A root cause is therefore not required in every case. The 11j review found none, so an absolute requirement could
  block 11k-0 without end. These tests cover the restart and leader paths that stage 1 enables, so the evidence is worth
  more than B gives.
- B. 20 passes only, without investigation. Cheaper, but a rare real defect could remain.
- C. Neither: keep accepting a pass on retry, as for 11j.

The limits of 200 runs and one day are proposals.

**Q3. Does 11k keep the certificate tiers of the mTLS spec on Kubernetes?** Blocks stage 1 on Kubernetes only. The spec
already sets two tiers (`:967-971`): production uses per-workload issuance, for example the cert-manager CSI driver; the
base uses one Secret with a pair per ordinal, mounted only in the stager, and documents that all keys share one
compromise domain. The current base implements neither (G4).

**Decided 2026-12-26: option A.**

- **A. Confirm both tiers (recommended).** 11k-0 implements the base tier and documents the production tier as an
  overlay. No new dependency in the base.
- B. Raise the bar: a cluster that arms an 11k feature must use the production tier. Better isolation, but cert-manager
  becomes mandatory for those clusters and the spec's base tier must be amended.
- C. Limit 11k to plain hosts and handle Kubernetes in a later lot.

**Q4. How should the base satisfy the 1 GiB free-space floor on a 1 GiB volume?** Blocks stage 1 on Kubernetes only.

**Decided 2026-12-26: option A.**

- **A. Raise the base volume request to 10 GiB and keep the floor (recommended).** New clusters with a small state pass
  the check by default. Larger ones do not: step 1.1 asks for the floor plus two snapshot sizes, so 10 GiB is too small
  once a snapshot nears 4.5 GiB, and earlier when live data and logs are counted. Kubernetes does not allow volume
  templates of an existing StatefulSet to be edited, so existing clusters need a documented procedure.
- B. Lower the default floor, for example to 128 MiB. No storage change, but less protection against a full disk.
- C. Leave both and require the operator to set them before arming.

**Q5. When does forwarding follow snapshots?** Blocks 11k-2 only. In the base, the SQL Service normally reaches only the
leader, so forwarding has little effect until clients are routed to followers. That routing is out of scope here (§6).

**Decided 2026-12-26: option A.**

- **A. In its own lot, opened by a decision to route clients to followers (recommended).** 11k closes after stage 1. The
  owner takes the routing decision; the conductor raises it when the stage 1 soak closes, and records the answer in
  Track. The forwarding parts of this document (§2.3, §2.7, §3.1, §3.5, §4.4) move to that lot unchanged, and Q6 can
  wait until it opens. This merges the former options A and C, which led to the same work.
- B. In 11k, directly after the stage 1 soak, without waiting for a routing decision. Helps clients that connect to a
  pod directly.

**Q6. What is required for arm64 before forwarding is accepted there?** Blocks 11k-2 only. OQ-11 names both
architectures, and the mTLS spec asks for lab evidence on both before enabling forwarding (`:1376-1380`). No arm64 image
exists (G10). The answer sets the gate (§2.3) and the lab rows (§4.4) together:

**Decided 2026-12-26: option A.**

| Option | Gate accepts | Clock and suspend evidence before the gate opens |
|---|---|---|
| **A. x86_64 only until arm64 evidence exists (recommended)** | x86_64; arm64 refused by the binary | x86_64. The arm64 run is due before a later change that accepts arm64 |
| B. Both together | x86_64 and arm64 | Both, which needs an arm64 image and lab first |
| C. arm64 on unit tests alone | x86_64 and arm64 | x86_64. The arm64 requirement of the spec is waived |

A temporarily narrows OQ-11. C overrides the spec's evidence rule.

**Q7. Who may vouch for a restored or legacy data directory before it enters a cluster?** This is OQ-12a of the mTLS
spec (`:1451-1455`). Blocks the stage 1 **rollout** on any cluster whose data matters (legacy adoption in step 1.0,
rollback in §3.2), not the 11k-1 candidate. The node cannot detect a paired restore, because both records come back with
matching epochs (snapshot runbook `:189-192`). In A and B, both records are invalidated and the node is requalified
only before readmitting an ambiguously restored directory; case-by-case approval otherwise remains applicable to
restored or inherited directories.

**Decided 2026-12-26: option A.**

- **A. The owner, case by case (recommended for the first rollouts).** Keeps the interim rule of §3.2 until it is
  revised. Cost: a rollback waits for the owner.
- B. A cluster operator named in advance, following the written procedure and recording each case in Track. Faster, and
  suitable once the procedure has been exercised.

**Q8. May a joining node (`--join`) start with snapshots armed?** Blocks 11k-1. The mTLS startup matrix does not mention
join mode. The switch does not affect receiving (§1.2), so a joining node can install a snapshot either way.

**Decided 2026-12-26: option A.**

- **A. Yes, under the same rule as any Raft node (recommended).** The node starts armed and pending. A joined node is
  not in the genesis peer list, and a start without `--join` then fails (`config.rs:280-297`), so it keeps the flag on
  every restart.
- B. No: refuse `--join` with the switch on. The set of accepted configurations stays smaller, but a joined node could
  then never build snapshots, so its log would shrink only when a leader sends it one. Adding the node to its own peer
  list is no way out: that changes the expected bootstrap set, and both replay and snapshot staging refuse a mismatch
  (`crates/opendb-consensus/src/root_range.rs:1646-1661`, `raft.rs:4684-4688`; `derived`).

In both cases the evidence is in-process only (§4.2): no shipping control path admits a learner (mTLS spec
`:1267-1273`), so the lab cannot run it.

**Q9. Is the peer state `legacy-plaintext` emitted, or removed from the contract?** Blocks 11k-0 (P5), hence 11k-1.
Neither option changes `PeerTransportSecure`, which accepts only `tls-ok` (`crd.rs:763-764`).

**Decided 2026-12-26: option A.**

- **A. Emit it (recommended).** The rolling procedure asks the operator to see legacy connectivity toward nodes that are
  not yet restarted (mTLS spec `:693-697`), and this state is how `/status` would show it. Cost: a consensus change with
  a test, in 11k-0.
- B. Remove it: amend mTLS spec `:1032` and `:693-697`, `recovery.rs:138` and the operator test (`crd.rs:1847`). No
  consensus change, but a plaintext edge is then not distinguishable by name during a migration.

Delegation was not needed: the owner decided Q9 on 2026-12-26.

### 5.3 Precedents

Read on 2026-12-22 in public documentation, not checked again for r2. All bullets are paraphrases; the reading depth
differs and is stated in each. A statement that something is absent covers only the pages linked.

- **etcd 3.6** (read through a summarizing tool; exact wording `unverified`). During a rolling upgrade the cluster runs
  the protocol of the lowest member version, and new features become available once every member is upgraded. Members
  can go back to the old binary before that point; after it, the upgrade page points to restoring a snapshot. According
  to the maintenance page, a follower that asks for compacted entries receives a Raft snapshot. Whether snapshots can be
  disabled was not checked.
  [Upgrade](https://etcd.io/docs/v3.6/upgrades/upgrade_3_6/),
  [maintenance](https://etcd.io/docs/v3.6/op-guide/maintenance/)
- **CockroachDB** (upgrade page read directly, paraphrased). New binaries roll out first; features that need the new
  version stay unavailable until the upgrade is finalized. Finalization is automatic by default and can be made manual.
  After it, the cluster cannot roll back to the previous major version, and recovery means restoring a backup into a new
  cluster.
  [Upgrade](https://docs.cockroachlabs.com/docs/stable/upgrade-cockroach-version)
- **TiKV** (TLS page read directly; configuration page read only in part, so the figures below are `partial`). Snapshot
  load is limited by configuration: 32 concurrent sends, 32 concurrent receives and 100 MiB/s of snapshot disk bandwidth
  by default. TLS between components cannot be enabled for only some of them. No rolling procedure for switching TLS on
  was found on that page.
  [Configuration](https://docs.pingcap.com/tidb/stable/tikv-configuration-file),
  [TLS](https://docs.pingcap.com/tidb/stable/enable-tls-between-components)

What this design takes from them: a feature that becomes available only once every member can support it, as in etcd and
CockroachDB; a manual arm, as in CockroachDB's manual finalization; and a backup before the irreversible step. The
mechanism differs: those systems compare versions across the cluster, while sentbase finalizes a record on each armed
node after a direct capability answer from every voter. Unlike TiKV, sentbase has no bandwidth setting for snapshots
among its options (snapshot spec `:2175-2185`), which is why K-2 to K-4 rely on sizing rules and lab evidence.

---

## 6. Out of scope for 11k

- Membership administration: removing, adding or promoting members through a shipping control path (OQ-12b), and
  replacing a node that lost its data.
- Enabling either feature by default, or any automatic enablement by the operator.
- Letting the operator write configuration, restart pods or read Secrets.
- Changing the base default `OPENDB_PEER_TLS_MODE=off`.
- Follower reads, follower readiness and a Service that routes clients to followers (only the timing link in Q5).
- Incremental snapshots, a bandwidth limiter, a global send limit, or deferring builds during a send. If S5 or S6
  fails with the documented sizing, a fix becomes a new prerequisite and returns to the owner.
- Sending an existing snapshot while the switch is off. It would remove the stranding hazard of §3.2, but it changes the
  reviewed meaning of the switch. Recommended as a follow-up lot.
- The persistent peer connection, unless Q1 selects it.
- Exactly-once retries after 08007.
- Certificate revocation lists and a signing helper.
- Live rollback of peer TLS after a latch.
- Forwarding on platforms other than Linux x86_64 and arm64 and, under Q6 option A, on arm64 until its evidence exists.
- Application database backups.
