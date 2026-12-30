# H6 isolated lab runbook

Status: **protocol ready for conductor validation; not executed**. Base: `e43374fc122c135a833a6507acbe0356e7da053d`.
Candidate: `5b4b39fc6adb21eef5690551b7220924dbd14a54` (local commit only, not pushed).
Design: `docs/specs/2026-12-22-raft-enable-11k-design.md:537-552`.
Tooling: `tools/peer-tls-lab/h6-*` and the `lab-h6-*` Make targets.

The builder performed no build, test, syntax parse, image build, cluster operation, suspend, hypervisor pause or push. In particular, the latest launcher, process, collector and receipt revisions have not passed `bash -n`, `node --check`, C compilation or an import smoke locally. The conductor must run `make lab-h6-check` after the candidate commit and must not treat that static gate as runtime proof.

## 1. Safety, scope and required resources

- Run one heavy trial at a time. Long modes require detachment; `H6_DETACH ?= 1` is the Make default, and the launcher refuses `H6_DETACH=0` for them. The launcher holds per-run `.launch.lock` only to serialize launch/stop and the shared `tmp/peer-tls-lab/h6/.active.lock` for the full collector lifetime. The lease contains `run-id`, `mode`, `run-dir`, `token` and `pid`; release requires the same token. A second long mode under any run ID in this worktree is refused. `status` and `stop` remain available during a run; preflight, provision and owner-action refuse an active lease. Standalone cleanup is refused during a live lease except for the same-run recovery path proven by `stop.json`. The lease is per canonical worktree, so owner attestation remains required to exclude trials from another worktree targeting the same cluster.
- The supervisor never releases the lease on natural exit or failure; the parent can release it only before `setsid` has been attempted, and every later failure retains it for verified recovery. Probe-mode release requires a valid `cleanup.json` proving zero owned resources **and** proven collector-group exit. A PID-less release additionally requires a prior `stop.json` proving that exact PID exited, followed by a current `/proc` and process-group absence check; cleanup alone is insufficient. `clock-owner.json`, `clock-owner-candidate.json` and `clock-pod-owner.json` trigger the cleanup gate even when lease and PID metadata are absent. Repeated stops carry the prior exit proof forward instead of erasing it.
- Use an explicitly authorized isolated Kubernetes context and namespace. Never use the ambient `~/.kube/config` and never fall back to another context.
- The DB pods must be `opendb-0`, `opendb-1`, `opendb-2`, on three distinct Linux x86_64 Kubernetes nodes. Clock evidence additionally requires pairwise-distinct kernel boot IDs. A mono-host k3d cluster is invalid even if all ratios equal 1.
- Physical-host and hypervisor independence, time-namespace provenance and kubectl delivery jitter require owner/conductor evidence. The structured topology file is an owner attestation, not independent physical proof.
- The cluster must already be armed and must already have the applicable §4.3 evidence, including S2 arm-under-write-load. There is no `lab-h6-arm` target and no automatic arming step in this runbook.
- Required conductor resources: trusted CI handoff of the complete image verification bundle (receipt, metadata, integration, admission and CI context), pinned Docker/Rust/Node toolchain, npm dependency cache, authorized registry pull/import mechanism, persistent artifact disk, loopback ports and an isolated multi-node Kubernetes lab. `measure-forward-tls` additionally needs a release Cargo build/cache and sufficient disk. Do not run these on the constrained workstation.
- Required owner resources for suspend/pause: the physical station or real VM hypervisor console, permission to suspend/pause it, and independent event evidence. These rows are **STOP — exécution par décision owner**.

## 2. Run identity and environment

Use a fresh lowercase DNS-safe run ID for every attempt. Put the authorized kubeconfig at the exact path below. `loadConfig` refuses a missing file, a symlink, another path or a context mismatch.

```bash
export H6_RUN_ID='h6-<date>-<source-sha7>-<attempt>'
export H6_CONTEXT='<isolated-context>'
export H6_CONFIRM_CONTEXT="$H6_CONTEXT"
export H6_NAMESPACE='<isolated-namespace>'
export KUBECONFIG="$PWD/tmp/peer-tls-lab/h6/$H6_RUN_ID/kubeconfig"
export H6_CONFIRM_ISOLATION='one-writer-one-heavy-trial'
export H6_IMAGE_RECEIPT="$PWD/tmp/peer-tls-lab/h6/image-receipt.json"

# Required only for clock-rate/clock-watch/suspend-watch:
export H6_PROBE_BUILD_RECEIPT="$PWD/tmp/peer-tls-lab/h6/probe-build-receipt.json"
export H6_PROBE_IMAGE='<authorized-registry>/opendb-h6-clock-probe@sha256:<digest>'
export H6_TOPOLOGY_EVIDENCE="$PWD/tmp/peer-tls-lab/h6/$H6_RUN_ID/topology-evidence.json"
```

The Make targets supply `H6_TOOLCHAIN_IMAGE` and `H6_EXPECTED_NODE_VERSION` from `H6_NODE_VERSION` (default `v26.15.0`, matching `tools/Dockerfile.pins`). The host Node executable must report exactly that version, including for emergency `lab-h6-stop`; `lab-h6-check` compares both host and toolchain Node versions and runs JS checks/import smoke through `TOOLCHAIN_RUN`. The launcher re-execs both parent and detached supervisor under `env -i` with only `PATH`, `HOME`, `LANG`, `KUBECONFIG` and exported `H6_*`; absolute `/usr/bin/env` and `/bin/bash` plus executable-path Node resolution prevent exported shell functions from bypassing the scrub or version check. The conductor must make the pinned Docker image inspect work in that environment. `H6_EXPECTED_IMAGE_DIGEST` and `H6_STATEFULSET` are not used: the expected product digest comes from the verified image receipt.

Optional overrides are `H6_PODS` (exactly three distinct `opendb-<id>` pods with IDs 0, 1, 2), `H6_PGWIRE_SECRET`, `H6_VERIFIER_SECRET`, `H6_DURATION_SECS`, `H6_SAMPLE_INTERVAL_MS`, `H6_WRITE_INTERVAL_MS` and `H6_CHECKPOINT_INTERVAL_SECS`. Defaults are clock-rate 3700 s, soak 86400 s, watch 180 s; clock sample 1000 ms; write interval 1000 ms; checkpoints 300 s for clock-rate, 900 s for soak and 30 s for watch modes.

Artifacts live under:

```text
tmp/peer-tls-lab/h6/$H6_RUN_ID/
```

The shared, conductor-verified trust inputs live under `tmp/peer-tls-lab/h6/`. Do not publish kubeconfig, pgwire Secret data, `tmp/pgwire-runs/`, owner-only recovery directories or any artifact whose content has not been reviewed for credentials.

## 3. Trusted inputs, static gate and preflight

### 3.1 Product image receipt

On the conductor, in the trusted CI/context that holds the exact candidate receipt and image:

```bash
make lab-h6-image-receipt IMAGE_TAG='<exact-product-image-tag>'
```

This runs `make verify-image-receipt`, then `h6-image-receipt.mjs` re-verifies and publishes five files into the shared trust root: `image-receipt.json`, `image-metadata.json`, `image-integration.json`, `admission-status.json` and `image-verification-context.json` (CI context, `CI_NEEDS` and exact loaded image ID). It requires a clean candidate worktree. At **every initial and final inspection**, the collector calls the authoritative `verifyReceipt` again with all five current inputs, the current source and the current verification day; a copied receipt alone is insufficient. Each file is read once per inspection. The collector records the bare 64-hex SHA-256 of every one of the five files in `imageBundleFileSha256`, plus an aggregate `imageVerificationBundleSha256` over that ordered map; initial/final identity and owner-action compare both, so a change to any input byte invalidates the run.

Runtime image matching parses only an exact terminal `sha256:<64hex>`. A `docker-pullable://` image ID must equal the receipt manifest digest; a CRI config image ID must equal `containerimage.config.digest` from the verified metadata. Substring matching and silently treating manifest and config digests as interchangeable are refused. All three pods must present one identical runtime digest representation.

A local JSON bundle is not self-authenticating. The conductor must record the trusted CI run/attempt and artifact handoff. If that provenance, any bundle input, or current revalidation is absent, execution is a STOP; do not manufacture a receipt locally.

### 3.2 Probe build and distributed receipt

Build only on the conductor:

```bash
make lab-h6-probe-image H6_PROBE_IMAGE_TAG='opendb-h6-clock-probe:<run-id>'
```

The target requires a clean worktree and records the candidate SHA, C-source SHA-256, toolchain image ID, local image ID, local inspect and `probe-image-id`. Its initial status is `local-build-distributed-digest-required`; it is not yet usable by the collector.

The conductor must make that exact image available through its authorized registry/import process. No registry push is performed or authorized by this lot. After distribution, run:

```bash
make lab-h6-probe-receipt H6_PROBE_IMAGE='<authorized-registry>/opendb-h6-clock-probe@sha256:<digest>'
```

This target pulls the exact digest, writes `probe-distributed-inspect.json`, and finalizes `probe-build-receipt.json` as `distributed-receipt-verified`. It refuses a dirty/different source, C-source or toolchain mismatch, local/distributed image-ID mismatch, missing exact `RepoDigests` entry, label mismatch or inspect-hash mismatch. The Dockerfile labels bind the candidate SHA, C-source SHA-256 and toolchain image ID. Live probe pods use the same exact manifest-versus-config runtime matching as the product: pullable IDs match the distributed manifest digest and CRI config IDs match `receipt.localImageId`.

### 3.3 Owner-attested topology

Before a clock run, create the exact `H6_TOPOLOGY_EVIDENCE` file from independent owner/conductor observations. Do not copy values back from the run that is supposed to prove them. If boot ID or namespace values cannot be observed independently, clock execution is blocked pending owner evidence.

```json
{
  "schema": 1,
  "status": "owner-attested",
  "runId": "h6-<same-run-id>",
  "sourceSha": "<same-40-digit-source-sha>",
  "context": "<same-context>",
  "namespace": "<same-namespace>",
  "evidence": "<owner-console-host-inventory-and-observation-id>",
  "nodes": [
    {
      "pod": "opendb-0",
      "nodeName": "<kubernetes-node-0>",
      "physicalHost": "<owner-host-0>",
      "hypervisor": "<owner-hypervisor-0>",
      "bootId": "<independently-observed-kernel-boot-id-0>",
      "timeNamespace": "<independently-observed-probe-time-namespace-0>",
      "timeForChildrenNamespace": "<independently-observed-probe-children-namespace-0>"
    },
    {
      "pod": "opendb-1",
      "nodeName": "<kubernetes-node-1>",
      "physicalHost": "<owner-host-1>",
      "hypervisor": "<owner-hypervisor-1>",
      "bootId": "<independently-observed-kernel-boot-id-1>",
      "timeNamespace": "<independently-observed-probe-time-namespace-1>",
      "timeForChildrenNamespace": "<independently-observed-probe-children-namespace-1>"
    },
    {
      "pod": "opendb-2",
      "nodeName": "<kubernetes-node-2>",
      "physicalHost": "<owner-host-2>",
      "hypervisor": "<owner-hypervisor-2>",
      "bootId": "<independently-observed-kernel-boot-id-2>",
      "timeNamespace": "<independently-observed-probe-time-namespace-2>",
      "timeForChildrenNamespace": "<independently-observed-probe-children-namespace-2>"
    }
  ]
}
```

The collector requires an exact node/boot-ID/namespace match with the first live sample and re-reads boot ID and both namespace links in every C sample. Any subsequent change fails the run. Physical/hypervisor independence remains an owner attestation even when this JSON matches.

### 3.4 Static gate and cluster preflight

Run after the candidate commit, on the conductor:

```bash
make lab-h6-check
make lab-h6-preflight
```

`lab-h6-check` compares host/toolchain Node versions, performs `node --check` and the import smoke through the pinned `TOOLCHAIN_RUN`, then runs host `bash -n` and pinned `gcc -fsyntax-only -Wall -Wextra -Werror`. It does not execute a collector or prove runtime behavior. Ordinary `make check-ts` does not cover these `.mjs` files; entry-point and kubectl output-shape behavior still require conductor runtime validation.

Preflight requires a clean candidate HEAD and re-reads it on every inspection. It refuses an ambiguous cluster, missing/invalid/incomplete product verification bundle, failed current `verifyReceipt`, mismatched runtime manifest/config identity, missing pod UID/container ID/process generation, non-Linux/x86_64 node, shared DB node, non-running container, fixture switch, non-strict or unconfirmed fleet, wrong voters, missing `raft.lastAppliedIndex` or `raft.membershipLogId`, leader disagreement, unarmed forwarding/snapshots, non-listening ingress, nonzero `outcomeUnknown`, nonzero `snapshot.buildFailures`, non-null latch errors, `valueFrom` for checked literal settings, or different write deadlines/snapshot thresholds. SQL/status tunnels use a kubectl-assigned local port parsed from the child's own bind line rather than a close-then-rebind free-port race; every `/status` response must also have `peerTls.nodeId` exactly matching the requested `opendb-<id>` pod.

It records the actual write deadline (default 10000 ms), actual snapshot byte threshold (candidate default 256 MiB), and `walSuffixBoundBytes = 2 ×` that actual threshold. It does not assume the stale 512 MiB prose default.

### 3.5 Credentials, only if not already provisioned

These commands mutate the isolated lab and require explicit conductor authorization:

```bash
make lab-h6-provision
make lab-h6-preflight
```

`provision` generates one matched verifier/client pair with `preparePgwireRun`, applies both Secrets and verifies both by readback. It records no password and deletes local temporary credentials after success. A partial failure retains an owner-only recovery directory and records that fact; do not publish it. A restart required by the existing deployment contract remains a separate conductor step. There is no automatic arm or S2 substitution.

## 4. `measure-forward-tls` — workstation STOP, conductor protocol ready

**STOP (swarm).** Risk: an unmeasured forwarding latency budget can invalidate deadline assumptions. Existing internal coverage: the ignored strict-TLS loopback measurement `peer_tls_11i_forward_measurements` in `crates/opendb-consensus/src/raft.rs` and the `measure-forward-tls` target. Missing observation: an executed release-profile run on the exact candidate, raw figures and an owner-set budget.

Exact conductor command and capture pattern:

```bash
measure_dir="$PWD/tmp/peer-tls-lab/h6/$H6_RUN_ID/measure-forward-tls"
mkdir -p "$measure_dir"
git rev-parse HEAD >"$measure_dir/source-sha"
uname -a >"$measure_dir/uname"
date -u +'%Y-%m-%dT%H:%M:%S.%3NZ' >"$measure_dir/started-at"
set +e
set -o pipefail
make measure-forward-tls FORWARD_TLS_SAMPLE_COUNT=200 2>&1 | tee "$measure_dir/stdout-stderr.log"
rc=${PIPESTATUS[0]}
set -e
printf '%s\n' "$rc" >"$measure_dir/exit-code"
date -u +'%Y-%m-%dT%H:%M:%S.%3NZ' >"$measure_dir/ended-at"
test "$rc" -eq 0
```

Required resource: pinned toolchain, release Cargo build/cache, sufficient disk and temporary storage, free loopback ports `127.0.0.1:17400` and `:17401`, and an ephemeral forward listener. Record the toolchain image ID/digest and CI/conductor identity with the artifacts.

Preserve the complete raw line without rounding it away:

```text
ODB-RAFT-11i forward TLS measurement: samples=... ok=... failures=... p50_us=... p99_us=... max_us=... throughput_ops_s=...
```

Record samples, ok, failures, p50/p99/max and throughput. The test uses two strict in-process runtimes and a stub completion handler on loopback; it is not a multi-host shipping-binary measurement. The first run establishes the latency budget: do not invent a threshold before that run. Any later candidate/image change requires a rerun.

## 5. Clock rate ≥1 h — detached conductor protocol

Start only after the product/probe/topology receipts, static gate, preflight and required credentials are ready:

```bash
H6_DURATION_SECS=3700 H6_SAMPLE_INTERVAL_MS=1000 H6_DETACH=1 make lab-h6-clock-rate
make lab-h6-status
```

The launcher prints `started`, PID, log, future exit-code path and run directory. `started` is not a pass. Check `clock-rate/checkpoint.json` every 300 s and preserve `clock-rate.log` and `clock-rate.exit`.

The probe uses `kubectl logs -f --tail=0`; historical log replay is not a sample timebase. The first live sequence may be nonzero. Any later sequence gap/restart, backward clock, boot-ID/node/platform/namespace change, stream failure or probe restart fails the run. Samples received during initialization remain raw but are excluded from the explicit measured window.

For an abnormal stop:

```bash
make lab-h6-stop       # may fail and retain lease; stop.json must prove group exit
make lab-h6-cleanup    # same-run recovery only against that proof
make lab-h6-stop       # revalidates proof and cleanup, then may release the lease
make lab-h6-status
```

`lab-h6-stop` needs `H6_RUN_ID`, the canonical run directory and the exact host Node supplied by the Make target: it does not depend on npm-ci, kubeconfig, cluster access or a clean worktree. It verifies supervisor identity, lease token and process-group membership. The normal path signals only the supervisor, whose trap forwards at most one SIGTERM to Node; if the supervisor is absent, it signals one uniquely validated `h6-lab.mjs` orphan instead. A monotonic 180 s grace follows, with no automatic SIGKILL escalation and no automatic forced cluster deletion. `stopped` records actual signal delivery and target; `exited-without-signal` is recorded separately when the target had already exited. Timeout, unverified membership, remaining PID files or unconfirmed cleanup publishes partial `stop.json`, retains recovery state and exits nonzero. Repeated stops carry the earlier exit-proof entries forward. Forced kill and manual recovery are owner decisions; another run's lease is never released.

A PID-less lease release requires both a prior `stop.json` proving that exact lease PID exited and a current `/proc`/process-group absence check. Probe ownership artifacts require the cleanup gate even if the lease and all PID files have disappeared. After a proven stop, standalone same-run `cleanup` is allowed against that proof; with no lease but ownership artifacts, exactly one previously proven collector PID is required. The following second `lab-h6-stop` revalidates the proof and cleanup receipt before release. Missing PID metadata, a live/reused PID, an ambiguous create or missing `clock-owner.json` remains **STOP — récupération owner manuelle**; do not remove the lease or delete candidates blindly.

An ambiguous probe create is recorded in `clock-owner-candidate.json` with `cleanupAuthorized:false`; the collector never adopts or deletes that unconfirmed object. `cleanup` requires the full environment and discovers the union of run-labeled pods and recorded pod names/UIDs, so a changed run label cannot hide an owned pod. Partial initial sets are allowed. It validates controller UID, app identity, recorded pod UID/node and uses API pre-delete GET plus UID-preconditioned DELETE for the DaemonSet and any remaining pods. If the DaemonSet is already absent or foreground deletion stalls, remaining recorded pods are deleted by UID and a second bounded removal wait follows. `cleanup.json` is written only after a final read confirms zero owned pods and zero owned DaemonSet; otherwise no success receipt exists and the lease remains retained.

Artifacts include:

- `preflight.json`, `clock-rate/final-preflight.json`;
- `clock-rate/daemonset.json`, `probe-identities.json`, `probe-receipt.json`, `topology-receipt.json`;
- `clock-pod-owner.json` and `clock-owner.json`;
- `stop.json` and, after confirmed removal, `cleanup.json` during stop/recovery;
- `clock-rate/samples-opendb-{0,1,2}.jsonl` with raw samples, collector monotonic/realtime receipts and the live-edge marker;
- `clock-rate/checkpoint.json`, `result.json`, detached log and exit code.

Pass requires all of the following in `result.json`:

1. Initial/final clean source, product receipt/digest, pod UID/node/image/container ID/process generation/kernel and probe/topology receipts are unchanged. Exactly one controller-owned probe pod per expected node was used, with unchanged pod UID/container ID/image and zero restarts.
2. Pairwise-distinct boot IDs and exact owner-topology matches on three Linux x86_64 nodes; a common measured window of at least 3600 s; at least 60 retained samples per node; and no internal or boundary gap over 10 s.
3. No `CLOCK_BOOTTIME - CLOCK_MONOTONIC` increase over the product's 10 ms tolerance inside the measured window.
4. For every one of the six ordered pairs, the point ratio and the lower joint bound are at least `0.999`. Rates are OLS slopes of probe `CLOCK_MONOTONIC` against collector monotonic time, with Newey–West HAC errors using an approximately 60 s lag. Three slope intervals use a Bonferroni-simultaneous family (`z=2.40`, exact quantile rounded up); all six ratio bounds derive from those joint slope intervals.

The interval is a large-sample diagnostic, not proof that network artifacts are impossible. Preserve raw samples for independent recalculation. Any non-finite variance/ratio, missing stream, sequence gap, kernel reboot, short common interval, identity/receipt change, cleanup failure or nonzero exit is not a pass.

## 6. Soak 24 h mixed writes — detached conductor protocol

Start after preflight and matched credentials are present:

```bash
H6_DURATION_SECS=86400 H6_WRITE_INTERVAL_MS=1000 H6_DETACH=1 make lab-h6-soak
make lab-h6-status
```

Check `soak/checkpoint.json` every 900 s and preserve `soak.log` and `soak.exit`. Every write iteration reads all three statuses, and each pod response receives its own monotonic and wall-clock receipt timestamps. Full raw status samples and pod identity reads occur at least every 60 s and at checkpoints/reconnects/finalization. Final convergence time is not counted in the write window.

The collector alternates one leader-local and one follower-forwarded INSERT, with a fresh unique key for every actual write. It never retries the same key. Read-only reconciliation is not a resubmission. In the no-fault run, any write error, leader disagreement, nonzero `outcomeUnknown`, unexpected counter movement, unstable leader/identity or coverage-bound violation fails the run; the raw write record is retained where the failure occurs after classification.

Artifacts include:

- `soak/setup.jsonl`, `writes.jsonl`, `status.jsonl`, `leader-observations.jsonl` when applicable;
- `soak/checkpoint.json`, `final-preflight.json`, `final-rows-opendb-{0,1,2}.json`, `result.json`;
- root `preflight.json`, detached log and exit code.

Pass requires:

1. A write window of at least 86400 s and unchanged initial/final source, current authoritative image bundle/runtime identity, pod UID/node/image/container ID/process generation/kernel and `raft.membershipLogId`.
2. Absolute `forwarding.origin.outcomeUnknown == 0` on every node in every sample, before convergence and at the final verdict; no `08007`, write error, duplicate-key error, uncertain classification, leader disagreement or observed leader-ID change. `rejectedSuspend` is high-water checked at **every** status observation, so an intermediate reset cannot be hidden by equal endpoints, and its initial-to-final delta must be zero in this no-fault run. Zero observed leader-ID change is a collector quality bound, not proof of zero same-leader re-elections or zero extra elections.
3. Exact expected row contents on every node: zero missing, extra, changed or duplicate rows, and identical row hashes. A write reported committed but absent, or an errored write that nevertheless appeared, fails the run.
4. Complete route-counter and freshness evidence. A proven local write has zero delta in `attempted`, `committed`, `rejected`, `notSent` and `outcomeUnknown`. A proven forwarded write has exactly `attempted +1`, `committed +1`, and zero delta in the other three. Every successful write also requires the target's `raft.lastAppliedIndex` to be strictly greater after the write than before it; identical cached responses are polled until a bounded deadline and then fail as unproven, never classified from sleep time alone. Leader, process/pod and membership identity must remain stable, and `intendedPath` remains separate from `observedRouteClassification`.
5. Exact final counter reconciliation. For each pod, the final complete origin vector must equal its initial vector plus only the deltas attributed to writes actually proven in `writes.jsonl`; any delayed, duplicate, retry or other-writer residual makes `finalOriginExact` false and fails the no-fault pass.
6. Sustained workload, not a workload-free 24 h timer: every required coverage segment of at least 60 s contains both proven routes; maximum overall commit idle is 300 s and maximum per-path idle is 600 s, measured from write acknowledgment timestamps. These are collector quality bounds, not new product design thresholds. No per-pod status-monitoring gap may exceed 60 s.

The product exposes no per-key route ID, status-observation timestamp, current Raft term or election counter. The collector therefore records its own independent per-pod receipt times and apply-watermark freshness, but route proof still relies on exact counter vectors, stable identities and the one-writer attestation. Stable `leaderId` and `membershipLogId` do not prove zero elections; that stronger claim remains explicitly `unproven`. Provision disk for raw writes, status samples and three full final-row copies.

The table and Secrets are intentionally retained for evidence/reconnects. The owner must review them before any destructive cleanup.

### §4.3 snapshot-soak evidence is not implied

The status artifacts include snapshot generation/build/latch/WAL fields, but this H6 run does not automatically prove three snapshot cycles or the proposed `walSuffixBytes` drop/bound. `/status` exposes `membershipLogId` but no `currentTerm` or direct election counter; zero extra elections and same-leader re-election absence are explicitly **unproven**, even when leader ID and membership log ID stay stable. Those rows remain separate evidence/STOP items.

Design §4.3 says 512 MiB by default at `docs/specs/2026-12-22-raft-enable-11k-design.md:534`, while the candidate uses 256 MiB at `crates/opendb-consensus/src/raft.rs:77` and `crates/opendb-node/src/config.rs:141`. The owner must reconcile that discrepancy before using the proposed factor-of-two bound as gate evidence.

## 7. Host suspend and hypervisor pause — STOP, owner execution only

**STOP — exécution par décision owner.** The builder must not suspend the workstation or pause a hypervisor. The following combined detached watch records data and always writes `pass:false`.

Let `D` be the preflight write deadline and choose an event duration `E > D`. Choose a watch duration with at least 60 s of actual collection before and after the event, plus setup margin. Example for default `D = 10 s`: `E = 30 s`, `W = 180 s`.

Start for a host suspend:

```bash
H6_EVENT_KIND='host-suspend' H6_DURATION_SECS=180 H6_DETACH=1 make lab-h6-suspend-watch
make lab-h6-status
```

For a hypervisor pause, use `H6_EVENT_KIND='hypervisor-pause'` with the same command shape. Wait for `suspend-watch/ready.json` with a generation and active `clock` and `soak` components, then wait at least 60 s of actual collection. Only the owner now executes the approved station/VM action. Examples are conditional, not universal instructions: `systemctl suspend` only on an owner-approved systemd station, or `virsh suspend <vm>` only on an owner-approved libvirt hypervisor. Record the actual mechanism verbatim, keep the event active for `E`, resume, and leave at least 60 s of post-event collection.

After resume, the owner records canonical ISO UTC timestamps with milliseconds, exact command, independent evidence, explicit verdict and verdict evidence:

```bash
H6_EVENT_KIND='host-suspend' \
H6_EVENT_STARTED_AT='<YYYY-MM-DDTHH:MM:SS.mmmZ>' \
H6_EVENT_ENDED_AT='<YYYY-MM-DDTHH:MM:SS.mmmZ>' \
H6_EVENT_COMMAND='<exact-owner-command>' \
H6_EVENT_EVIDENCE='<console-hypervisor-event-id>' \
H6_OWNER_DETECTION_VERDICT='detected' \
H6_OWNER_VERDICT_EVIDENCE='<owner-correlation-of-raw-artifacts>' \
  make lab-h6-owner-action
```

Use `H6_OWNER_DETECTION_VERDICT='not-detected'` when that is the owner's verdict. A not-detected hypervisor pause also requires:

```bash
H6_K10_DECISION='<exact-owner-K-10-decision>'
```

`owner-action` refuses missing/mismatched run/SHA/context/namespace/image bundle, failed or mismatched watch components, a missing generation/barrier, an event outside either collection window, margins under 60 s, event duration `<= D`, missing baseline/final/delta counters, missing final origin reconciliation/election-evidence limit, missing raw clock coverage, or inconsistent raw samples. It also re-runs clean-HEAD/product/pod inspection and current authoritative `verifyReceipt`, then compares all five product bundle file hashes and their aggregate, probe receipt, local/distributed inspect files, C source and topology file hashes with the initial/final collector artifacts.

Detection signals are selected by overlap with `[eventStart, eventEnd + 60 s]`:

- direct offset events inside that window;
- product replies containing `monotonic clock suspend detected` whose SQL interval overlaps that window, even when the reply finishes later; `writeEndedAt` is captured immediately after the SQL reply, separately from classification time;
- `rejectedSuspend` increases whose raw sample bracket overlaps that window, including a bracket straddling its end, using each pod's own `statusTimings[pod].receivedAt` rather than one collection-wide timestamp, with baseline/final/delta consistency.

For a host suspend verdict `detected`, at least one offset/product pair must corroborate the same event within `max(5 s, D)` **and** match DB pod, Kubernetes node and kernel boot ID through the collected topology receipt. Temporal overlap with a different identity is preserved in `rejectedCorrelations` and does not count as corroboration. For a hypervisor-pause verdict `detected`, a product signal overlapping the bounded window is required.

`owner-action` independently recomputes clock coverage from every raw `samples-*.jsonl` and requires an exact match with the watch result. Every verdict needs no unexplained gap over 10 s, no wall-clock reversal, one sample within 10 s before the event, one within 10 s after the detection window, and a fresh final sample proving post-event collection. Gaps overlapping the owner event remain visible in `clockCoverage`; a `detected` verdict may rely on the required signals and this pre/post recovery around a real pause. A `not-detected` verdict additionally requires, on every pod, at least one sample inside the detection window and zero gap overlapping it (`continuousDetectionCoverage`). Silent or incomplete coverage therefore cannot support a negative verdict. Any objective signal contradicting `not-detected`, or any failed coverage rule, writes `status:"fail"` and exits nonzero. Counter brackets are not per-write timestamps; the owner must correlate the exact cause. Every verdict remains an attestation and `pass:false`.

Artifacts are `suspend-watch/{ready.json,lifecycle.jsonl,result.json}`, `clock-watch/{samples-*.jsonl,final-preflight.json,result.json}`, `soak-watch/{writes.jsonl,status.jsonl,final-rows-*.json,final-preflight.json,result.json}` and `owner-action.json`.

| Row | Evidence required before any owner pass decision | If absent or contradictory |
|---|---|---|
| Host suspend | Valid owner event `E > D`; direct offset over 10 ms; explicit product detection by suspend reply or correlated `rejectedSuspend`; post-event handoff and row reconciliation reviewed | **STOP: detection/observation missing.** An origin `notSent` increment alone is insufficient. |
| Hypervisor pause | Same product evidence if detection is claimed; otherwise recorded result and explicit K-10 decision | **STOP — exécution par décision owner.** Equal freezing of both clocks can be invisible (design K-10, line 439). |

Every `08007` and every row difference remains visible. No ambiguous write is retried with the same key. The watch and owner-action results are never automatic passes.

## 8. Connection-cut faults 100×3 — argued STOP

No probabilistic substitute is authorized. The current shipping relay has only `LinkMode::{Open,Cut,UplinkDelay}` (`forward_shipping_matrix.rs:722-790`); it relays encrypted bytes and cannot deterministically identify TLS unit-write, commit and response boundaries. A delay/byte-count cut would mislabel the before-send, during-send and after-send phases and could hide loss or duplication.

The STOP records the risk, existing `NotSent`/`AfterSend` and single-effect internal coverage, and the missing observation: 100 deterministic black-box cuts in each phase, with unique keys and direct phase evidence, zero duplicates, zero writes reported committed but absent, and no before-send `08007`. See `.h2a/h6-report.md` for exact source references. Do not mark this row covered or green.

## 9. Evidence handoff

After every natural detached exit, preserve the log/exit code and run `make lab-h6-stop` before any new trial. The stale PID is reaped only after identity checks; probe-mode lease release still requires the confirmed cleanup receipt. A natural collector exit does not itself release the shared lease. Any later PID-less stop requires the earlier exit proof plus a current process/group absence check, and repeated stops preserve that proof for the cleanup → second-stop recovery sequence.

1. Preserve the complete run directory, shared receipt inputs and their trusted CI/owner provenance, detached logs, exit codes and every checkpoint. Record source SHA, product/probe/toolchain digests, kernel/architecture, timestamps, sample/write counts and identity generations.
2. Review every artifact for credentials before publication. Never include kubeconfig, pgwire Secret data or owner-only recovery material.
3. Design §4 requires evidence summaries/raw figures under `docs/`, but the current branch scope does not authorize new `docs/**` files and this lot forbids push. The conductor/owner must provide the separate scope and publication decision; `.h2a/` reports remain local and are not gate evidence.
4. Any later source, image verification bundle input, runtime image identity, probe receipt or topology change invalidates the affected run and requires a fresh run ID and full replay of the affected rows.
5. Until the conductor has run the static gate and the actual protocol, the tooling is **unverified**, not evidence. Watch modes are `recorded-not-a-pass`; no risk is declared covered.

FIN
