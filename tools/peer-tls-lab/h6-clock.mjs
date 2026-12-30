import { spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import {
  CLOCK_COVERAGE_MAX_GAP_NS,
  appendJsonLine,
  assertStableIdentity,
  cleanupProbe,
  delay,
  evaluateClockCoverage,
  formatError,
  inspectCluster,
  jsonText,
  kubectl,
  kubectlInput,
  probeName,
  repoRoot,
  runtimeImageMatches,
  sha256,
  writeJson
} from "./h6-common.mjs";

const RATE_MINIMUM = 0.999;
const SUSPEND_TOLERANCE_NS = 10000000n;
// Three simultaneous 95% slope intervals: exact normal quantile 2.393979..., rounded up.
const SLOPE_INTERVAL_Z = 2.40;

function parseSample(line, expectedPod) {
  const sample = JSON.parse(line);
  if (sample.schema !== 1 || sample.pod !== expectedPod ||
      typeof sample.bootId !== "string" || sample.bootId === "" ||
      typeof sample.node !== "string" || sample.node === "" ||
      typeof sample.sysname !== "string" || sample.sysname === "" ||
      typeof sample.machine !== "string" || sample.machine === "" ||
      typeof sample.timeNamespace !== "string" || sample.timeNamespace === "" ||
      typeof sample.timeForChildrenNamespace !== "string" || sample.timeForChildrenNamespace === "" ||
      !/^\d+$/.test(String(sample.seq)) ||
      !/^\d+$/.test(sample.realtimeNs) || !/^\d+$/.test(sample.boottimeNs) ||
      !/^\d+$/.test(sample.monotonicNs) || !/^\d+$/.test(sample.offsetNs)) {
    throw new Error(`invalid clock sample on ${expectedPod}`);
  }
  const realtimeNs = BigInt(sample.realtimeNs);
  const boottimeNs = BigInt(sample.boottimeNs);
  const monotonicNs = BigInt(sample.monotonicNs);
  const offsetNs = BigInt(sample.offsetNs);
  const derivedOffsetNs = boottimeNs >= monotonicNs ? boottimeNs - monotonicNs : 0n;
  if (offsetNs !== derivedOffsetNs) {
    throw new Error(`${expectedPod}: offsetNs does not equal the raw BOOTTIME-MONOTONIC difference`);
  }
  return {
    seq: BigInt(sample.seq),
    pod: sample.pod,
    node: sample.node,
    bootId: sample.bootId,
    sysname: sample.sysname,
    machine: sample.machine,
    timeNamespace: sample.timeNamespace,
    timeForChildrenNamespace: sample.timeForChildrenNamespace,
    realtimeNs,
    boottimeNs,
    monotonicNs,
    offsetNs: derivedOffsetNs
  };
}

function probeManifest(config, nodeNames) {
  const name = probeName(config);
  const labels = { "app.kubernetes.io/name": "opendb-h6-clock", "h6-run": config.runId };
  return {
    apiVersion: "apps/v1",
    kind: "DaemonSet",
    metadata: { name, namespace: config.namespace, labels },
    spec: {
      selector: { matchLabels: labels },
      updateStrategy: { type: "OnDelete" },
      template: {
        metadata: { labels },
        spec: {
          affinity: {
            nodeAffinity: {
              requiredDuringSchedulingIgnoredDuringExecution: {
                nodeSelectorTerms: [{
                  matchExpressions: [{
                    key: "kubernetes.io/hostname",
                    operator: "In",
                    values: nodeNames
                  }]
                }]
              }
            }
          },
          terminationGracePeriodSeconds: 5,
          containers: [{
            name: "clock-probe",
            image: config.probeImage,
            imagePullPolicy: "IfNotPresent",
            env: [
              { name: "POD_NAME", valueFrom: { fieldRef: { fieldPath: "metadata.name" } } },
              { name: "NODE_NAME", valueFrom: { fieldRef: { fieldPath: "spec.nodeName" } } },
              { name: "H6_SAMPLE_INTERVAL_MS", value: String(config.sampleIntervalMs) }
            ],
            securityContext: {
              allowPrivilegeEscalation: false,
              readOnlyRootFilesystem: true,
              runAsNonRoot: true,
              runAsUser: 65532,
              runAsGroup: 65532,
              capabilities: { drop: ["ALL"] }
            }
          }]
        }
      }
    }
  };
}

function ownedByDaemonSet(pod, uid) {
  return (pod.metadata?.ownerReferences ?? []).some((reference) =>
    reference.kind === "DaemonSet" && reference.controller === true && reference.uid === uid);
}

async function probePods(config, ownerUid = null) {
  const list = JSON.parse(await kubectl(config, [
    "-n", config.namespace, "get", "pods", "-l", `h6-run=${config.runId}`, "-o", "json"
  ]));
  const pods = list.items ?? [];
  if (ownerUid !== null) {
    for (const pod of pods) {
      if (!ownedByDaemonSet(pod, ownerUid)) {
        throw new Error(`probe pod ${pod.metadata?.name} carries this run label but is not controlled by DaemonSet UID ${ownerUid}`);
      }
    }
  }
  return pods;
}

async function waitForProbePods(config, expectedNodes, ownerUid) {
  const deadline = Date.now() + 180000;
  let last = "no probe pods";
  const expected = new Set(expectedNodes);
  while (Date.now() < deadline) {
    const pods = await probePods(config, ownerUid);
    const byNode = new Map();
    for (const pod of pods) {
      const node = pod.spec?.nodeName;
      if (node !== undefined && !expected.has(node)) {
        throw new Error(`probe pod ${pod.metadata?.name} is on unexpected node ${node}`);
      }
      if (node !== undefined) {
        const entries = byNode.get(node) ?? [];
        entries.push(pod);
        byNode.set(node, entries);
        if (entries.length !== 1) throw new Error(`multiple owned probe pods exist on ${node}`);
      }
    }
    const ready = new Map();
    for (const [node, entries] of byNode) {
      const pod = entries[0];
      const container = (pod.status?.containerStatuses ?? []).find((entry) => entry.name === "clock-probe");
      if (pod.status?.phase === "Running" && container?.ready === true) ready.set(node, pod.metadata.name);
    }
    if (pods.length === expectedNodes.length && expectedNodes.every((node) => ready.has(node))) {
      return new Map(expectedNodes.map((node) => [node, ready.get(node)]));
    }
    last = JSON.stringify(pods.map((pod) => ({
      pod: pod.metadata?.name,
      uid: pod.metadata?.uid,
      node: pod.spec?.nodeName,
      phase: pod.status?.phase,
      container: pod.status?.containerStatuses?.find((entry) => entry.name === "clock-probe")?.state
    })));
    await delay(2000);
  }
  throw new Error(`clock probe pods not ready on ${expectedNodes.join(",")}: ${last}`);
}

function startLogStream(config, pod, onSample, onFailure) {
  const child = spawn("kubectl", [
    ...config.prefix, "-n", config.namespace, "logs", "-f", "--tail=0", pod
  ], {
    stdio: ["ignore", "pipe", "pipe"],
    env: { ...process.env, KUBECONFIG: config.kubeconfig }
  });
  let buffered = "";
  let stderr = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => {
    buffered += chunk;
    while (true) {
      const newline = buffered.indexOf("\n");
      if (newline < 0) break;
      const line = buffered.slice(0, newline);
      buffered = buffered.slice(newline + 1);
      if (line.length === 0) continue;
      try {
        onSample(parseSample(line, pod));
      } catch (error) {
        onFailure(error);
      }
    }
  });
  child.stderr.on("data", (chunk) => {
    stderr = `${stderr}${chunk}`.slice(-8192);
  });
  child.once("error", (error) => onFailure(error));
  child.once("close", (code, signal) => {
    onFailure(new Error(`kubectl logs -f ${pod} ended unexpectedly (code=${code}, signal=${signal}): ${stderr}`));
  });
  return {
    child,
    stop: async () => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      const closed = new Promise((resolvePromise) => child.once("close", resolvePromise));
      child.kill("SIGTERM");
      await Promise.race([closed, delay(5000)]);
      if (child.exitCode === null && child.signalCode === null) {
        child.kill("SIGKILL");
        await Promise.race([closed, delay(5000)]);
      }
      if (child.exitCode === null && child.signalCode === null) {
        throw new Error(`kubectl logs -f ${pod} did not terminate after SIGTERM/SIGKILL`);
      }
    }
  };
}

function offsetTracker() {
  let baseline = null;
  const events = [];
  return {
    events,
    observe(sample, collectorNs, collectorRealtimeMs) {
      if (baseline === null) {
        baseline = sample.offsetNs;
        return;
      }
      if (sample.offsetNs > baseline + SUSPEND_TOLERANCE_NS) {
        events.push({
          pod: sample.pod,
          probePod: sample.probePod,
          node: sample.node,
          bootId: sample.bootId,
          seq: sample.seq,
          collectorMonotonicNs: collectorNs,
          collectorRealtimeMs,
          previousBaselineNs: baseline,
          offsetNs: sample.offsetNs,
          increaseNs: sample.offsetNs - baseline
        });
        baseline = sample.offsetNs;
      }
    }
  };
}

function fitSamples(records, boundaryStartNs, boundaryEndNs) {
  if (records.length < 3) throw new Error("at least three samples are required per node");
  const first = records[0];
  const leadingGapSec = Number(first.collectorNs - boundaryStartNs) / 1e9;
  const trailingGapSec = Number(boundaryEndNs - records[records.length - 1].collectorNs) / 1e9;
  if (leadingGapSec < 0 || trailingGapSec < 0) throw new Error("invalid clock coverage boundary");
  const points = records.map((record) => ({
    t: Number(record.collectorNs - first.collectorNs) / 1e9,
    m: Number(record.sample.monotonicNs - first.sample.monotonicNs) / 1e9
  }));
  const count = points.length;
  const meanT = points.reduce((sum, point) => sum + point.t, 0) / count;
  const meanM = points.reduce((sum, point) => sum + point.m, 0) / count;
  let sxx = 0;
  let sxy = 0;
  for (const point of points) {
    sxx += (point.t - meanT) ** 2;
    sxy += (point.t - meanT) * (point.m - meanM);
  }
  if (sxx <= 0) throw new Error("clock sample timestamps have zero variance");
  const slope = sxy / sxx;
  const intercept = meanM - slope * meanT;
  let residualSum = 0;
  let maxResidualSec = 0;
  let maxGapSec = Math.max(leadingGapSec, trailingGapSec);
  const score = [];
  for (let index = 0; index < count; index++) {
    const point = points[index];
    const residual = point.m - (intercept + slope * point.t);
    score.push((point.t - meanT) * residual);
    residualSum += residual ** 2;
    maxResidualSec = Math.max(maxResidualSec, Math.abs(residual));
    if (index > 0) maxGapSec = Math.max(maxGapSec, point.t - points[index - 1].t);
  }
  const typicalGapSec = (points[count - 1].t - points[0].t) / (count - 1);
  if (!(typicalGapSec > 0)) throw new Error("clock samples have no positive mean sampling interval");
  const hacLag = Math.min(count - 1, Math.max(1, Math.ceil(60 / typicalGapSec)));
  let meat = score.reduce((sum, value) => sum + value ** 2, 0);
  for (let lag = 1; lag <= hacLag; lag++) {
    let covariance = 0;
    for (let index = lag; index < count; index++) covariance += score[index] * score[index - lag];
    meat += 2 * (1 - lag / (hacLag + 1)) * covariance;
  }
  const hacVariance = (count / (count - 2)) * meat / (sxx * sxx);
  const standardError = Math.sqrt(hacVariance);
  const slopeLower95 = slope - SLOPE_INTERVAL_Z * standardError;
  const slopeUpper95 = slope + SLOPE_INTERVAL_Z * standardError;
  if (!Number.isFinite(slope) || slope <= 0 || !Number.isFinite(hacVariance) || hacVariance < 0 ||
      !Number.isFinite(standardError) || !Number.isFinite(slopeLower95) ||
      !Number.isFinite(slopeUpper95) || slopeLower95 <= 0 || slopeUpper95 < slopeLower95) {
    throw new Error(`${first.sample.pod}: non-positive or non-finite clock slope/confidence bound`);
  }
  return {
    pod: first.sample.pod,
    node: first.sample.node,
    bootId: first.sample.bootId,
    samples: count,
    slope,
    slopeStandardError: standardError,
    slopeLower95,
    slopeUpper95,
    olsSlopeStandardError: Math.sqrt((residualSum / (count - 2)) / sxx),
    hacLagSamples: hacLag,
    hacVariance,
    maxResidualSec,
    maxGapSec,
    firstCollectorMonotonicNs: first.collectorNs,
    lastCollectorMonotonicNs: records[records.length - 1].collectorNs,
    firstMonotonicNs: first.sample.monotonicNs,
    lastMonotonicNs: records[records.length - 1].sample.monotonicNs
  };
}

export function evaluateClockSamples(recordsByPod, offsetEvents, collectionEndNs, collectionStartNs = null) {
  const pods = [...recordsByPod.keys()].sort();
  if (pods.length !== 3) throw new Error(`expected three clock sample streams, got ${pods.length}`);
  if (pods.some((pod) => (recordsByPod.get(pod) ?? []).length < 3)) {
    throw new Error("every clock stream needs at least three samples");
  }
  const firstStart = pods.map((pod) => recordsByPod.get(pod)[0].collectorNs).reduce((a, b) => a > b ? a : b);
  if (collectionStartNs !== null && typeof collectionStartNs !== "bigint") {
    throw new Error("clock collection start must be a monotonic bigint");
  }
  const commonStart = collectionStartNs !== null && collectionStartNs > firstStart ? collectionStartNs : firstStart;
  const commonEnd = collectionEndNs;
  if (typeof commonEnd !== "bigint" || commonEnd <= commonStart) {
    throw new Error("clock streams have no positive collection interval");
  }
  const commonDurationSec = Number(commonEnd - commonStart) / 1e9;
  const fits = pods.map((pod) => {
    const filtered = recordsByPod.get(pod).filter((record) =>
      record.collectorNs >= commonStart && record.collectorNs <= commonEnd);
    return fitSamples(filtered, commonStart, commonEnd);
  });
  const ratios = [];
  for (const numerator of fits) {
    for (const denominator of fits) {
      if (numerator.pod === denominator.pod) continue;
      const point = numerator.slope / denominator.slope;
      const lower95 = (numerator.slopeLower95) / (denominator.slopeUpper95);
      const upper95 = (numerator.slopeUpper95) / (denominator.slopeLower95);
      if (![point, lower95, upper95].every((value) => Number.isFinite(value) && value > 0) ||
          lower95 > point || point > upper95) {
        throw new Error(`invalid joint ratio interval for ${numerator.pod}/${denominator.pod}`);
      }
      ratios.push({
        numerator: numerator.pod,
        denominator: denominator.pod,
        point,
        lower95,
        upper95,
        pass: Number.isFinite(point) && Number.isFinite(lower95) && Number.isFinite(upper95) &&
          upper95 >= point && point >= RATE_MINIMUM && lower95 >= RATE_MINIMUM
      });
    }
  }
  const gapsValid = fits.every((fit) => fit.samples >= 60 && fit.maxGapSec <= 10);
  const windowOffsetEvents = offsetEvents.filter((event) =>
    event.collectorMonotonicNs >= commonStart && event.collectorMonotonicNs <= commonEnd);
  const pass = commonDurationSec >= 3600 && gapsValid && windowOffsetEvents.length === 0 &&
    ratios.length === 6 && ratios.every((ratio) => ratio.pass);
  return {
    commonDurationSec,
    requiredDurationSec: 3600,
    rateMinimum: RATE_MINIMUM,
    method: "OLS slopes with Newey-West HAC errors (60 s lag) and Bonferroni-simultaneous 95% intervals across the three slopes (z=2.40, rounded up); all six ratio bounds are joint under those slope intervals. Every ordered pair needs point and lower bound >= 0.999",
    intervalZ: SLOPE_INTERVAL_Z,
    jointIntervalFamily: "three-slope Bonferroni family; six ratios derive from the same simultaneous slope intervals",
    gapsValid,
    offsetEventCount: windowOffsetEvents.length,
    offsetEvents: windowOffsetEvents,
    collectionStartMonotonicNs: commonStart,
    collectionEndMonotonicNs: commonEnd,
    fits,
    ratios,
    pass
  };
}

function inspectEntries(value, path) {
  const entries = Array.isArray(value) ? value : [value];
  if (entries.length === 0 || entries.some((entry) => entry === null || typeof entry !== "object")) {
    throw new Error(`invalid docker image inspect artifact ${path}`);
  }
  return entries;
}

function verifyProbeLabels(entry, receipt, path) {
  const labels = entry?.Config?.Labels ?? {};
  if (labels["org.opencontainers.image.revision"] !== receipt.sourceSha ||
      labels["org.opendb.h6.probe-source-sha256"] !== receipt.probeSourceSha256 ||
      labels["org.opendb.h6.toolchain-image-id"] !== receipt.toolchainImageId) {
    throw new Error(`probe image labels do not match the receipt in ${path}`);
  }
}

function validateProbeReceipt(config) {
  if (typeof config.probeBuildReceipt !== "string" || config.probeBuildReceipt === "") {
    throw new Error("H6_PROBE_BUILD_RECEIPT must point to the conductor-final probe-build-receipt.json");
  }
  if (typeof config.probeImage !== "string" || !/@sha256:[0-9a-f]{64}$/.test(config.probeImage)) {
    throw new Error("H6_PROBE_IMAGE must name the distributed probe by sha256 digest");
  }
  const h6Root = realpathSync(join(repoRoot, "tmp", "peer-tls-lab", "h6"));
  const expectedPath = join(h6Root, "probe-build-receipt.json");
  if (realpathSync(config.probeBuildReceipt) !== expectedPath) {
    throw new Error(`H6_PROBE_BUILD_RECEIPT must resolve exactly to ${expectedPath}`);
  }
  const receiptBytes = readFileSync(expectedPath);
  const receipt = JSON.parse(receiptBytes.toString("utf8"));
  const sourcePath = join(repoRoot, "tools", "peer-tls-lab", "h6-clock-probe.c");
  const actualSourceHash = sha256(readFileSync(sourcePath));
  if (receipt.schema !== 1 || receipt.status !== "distributed-receipt-verified" ||
      receipt.sourceSha !== config.sourceSha || receipt.probeSourceSha256 !== actualSourceHash ||
      receipt.toolchainImageId !== config.toolchainImageId ||
      !/^sha256:[0-9a-f]{64}$/.test(receipt.localImageId ?? "") ||
      receipt.probeImage !== config.probeImage) {
    throw new Error("probe build receipt is incomplete or does not match source, toolchain and distributed image");
  }

  const localIdPath = join(h6Root, "probe-image-id");
  const localInspectPath = join(h6Root, "probe-image-inspect.json");
  const distributedInspectPath = join(h6Root, "probe-distributed-inspect.json");
  const localId = readFileSync(localIdPath, "utf8").trim();
  const localInspectBytes = readFileSync(localInspectPath);
  const distributedInspectBytes = readFileSync(distributedInspectPath);
  if (receipt.localInspectSha256 !== sha256(localInspectBytes) ||
      receipt.distributedInspectSha256 !== sha256(distributedInspectBytes)) {
    throw new Error("probe receipt does not match the local and distributed inspect bytes");
  }
  if (localId !== receipt.localImageId) throw new Error("probe-image-id does not match receipt.localImageId");
  const localEntry = inspectEntries(JSON.parse(localInspectBytes.toString("utf8")), localInspectPath)
    .find((entry) => entry?.Id === receipt.localImageId);
  if (localEntry === undefined) throw new Error("local probe inspect does not contain receipt.localImageId");
  verifyProbeLabels(localEntry, receipt, localInspectPath);
  const distributedEntry = inspectEntries(JSON.parse(distributedInspectBytes.toString("utf8")), distributedInspectPath)
    .find((entry) => (entry?.RepoDigests ?? []).includes(config.probeImage));
  if (distributedEntry === undefined || distributedEntry.Id !== receipt.localImageId) {
    throw new Error("distributed probe inspect does not bind the exact RepoDigest to receipt.localImageId");
  }
  verifyProbeLabels(distributedEntry, receipt, distributedInspectPath);
  return {
    schema: 1,
    receipt,
    receiptSha256: sha256(receiptBytes),
    localImageId: localId,
    localInspectSha256: sha256(localInspectBytes),
    distributedInspectSha256: sha256(distributedInspectBytes),
    distributedRepoDigest: config.probeImage
  };
}

function validateTopologyReceipt(config) {
  if (typeof config.topologyEvidence !== "string" || config.topologyEvidence === "") {
    throw new Error("H6_TOPOLOGY_EVIDENCE must point to the run's owner-attested topology-evidence.json");
  }
  const expectedPath = join(config.runDir, "topology-evidence.json");
  if (realpathSync(config.topologyEvidence) !== expectedPath) {
    throw new Error(`H6_TOPOLOGY_EVIDENCE must resolve exactly to ${expectedPath}`);
  }
  const bytes = readFileSync(expectedPath);
  const receipt = JSON.parse(bytes.toString("utf8"));
  const nodes = receipt.nodes;
  if (receipt.schema !== 1 || receipt.status !== "owner-attested" ||
      receipt.runId !== config.runId || receipt.sourceSha !== config.sourceSha ||
      receipt.context !== config.context || receipt.namespace !== config.namespace ||
      typeof receipt.evidence !== "string" || receipt.evidence.trim() === "" ||
      !Array.isArray(nodes) || nodes.length !== 3 ||
      new Set(nodes.map((node) => node?.pod)).size !== 3 ||
      nodes.some((node) => !config.pods.includes(node?.pod) ||
        ["nodeName", "physicalHost", "hypervisor", "bootId", "timeNamespace", "timeForChildrenNamespace"]
          .some((field) => typeof node?.[field] !== "string" || node[field] === ""))) {
    throw new Error("topology receipt is incomplete or does not match this run, source, context and namespace");
  }
  return { schema: 1, receipt, sha256: sha256(bytes), authentication: "owner-attestation-not-independent-proof" };
}

function validateObservedTopology(topology, identity, recordsByPod) {
  for (const record of identity.pods) {
    const expected = topology.receipt.nodes.find((node) => node.pod === record.pod);
    const first = recordsByPod.get(record.pod)?.[0]?.sample;
    if (expected === undefined || first === undefined || expected.nodeName !== record.nodeName ||
        expected.bootId !== first.bootId || expected.timeNamespace !== first.timeNamespace ||
        expected.timeForChildrenNamespace !== first.timeForChildrenNamespace) {
      throw new Error(`${record.pod}: observed node/boot/time namespaces do not match topology-evidence.json`);
    }
  }
}

export async function runClock(config, watch) {
  const directory = join(config.runDir, watch ? "clock-watch" : "clock-rate");
  mkdirSync(directory, { recursive: true });
  if (existsSync(join(directory, "result.json")) || existsSync(join(directory, "checkpoint.json")) ||
      config.pods.some((pod) => existsSync(join(directory, `samples-${pod}.jsonl`)))) {
    throw new Error(`${directory} already contains clock artifacts; use a fresh H6_RUN_ID`);
  }
  const lockPath = join(directory, "collector.lock");
  try {
    writeFileSync(lockPath, `${process.pid}\n`, { flag: "wx", mode: 0o600 });
  } catch (error) {
    if (error?.code === "EEXIST") {
      throw new Error(`${lockPath} already exists; use a fresh H6_RUN_ID or verify and stop its recorded owner before any manual recovery`);
    }
    throw error;
  }
  const recordsByPod = new Map(config.pods.map((pod) => [pod, []]));
  const seenSamples = new Map(config.pods.map((pod) => [pod, new Map()]));
  const trackers = new Map(config.pods.map((pod) => [pod, offsetTracker()]));
  const streams = [];
  const expectedBootIds = new Map();
  let stopping = false;
  let acceptingSamples = true;
  let streamFailure = null;
  let outcome = null;
  let failure = null;
  let cleanupFailure = null;
  let cleanupRequired = false;
  let resourceMayRemain = false;
  let createAttempted = false;
  let createdUid = null;
  let collectionStartedNs = null;
  let collectionEndedNs = null;
  let collectionStartedAt = null;
  let collectionEndedAt = null;
  const onSignal = () => { stopping = true; };
  process.on("SIGINT", onSignal);
  process.on("SIGTERM", onSignal);

  const recordSample = (sample) => {
    const collectorNs = process.hrtime.bigint();
    const records = recordsByPod.get(sample.pod);
    const seen = seenSamples.get(sample.pod);
    if (records === undefined || seen === undefined) {
      throw new Error(`unexpected database pod in clock sample: ${sample.pod}`);
    }
    const fingerprint = jsonText(sample);
    if (seen.has(sample.seq)) {
      if (seen.get(sample.seq) !== fingerprint) {
        throw new Error(`${sample.pod}: conflicting duplicate clock sequence ${sample.seq}`);
      }
      return;
    }
    const previous = records[records.length - 1];
    if (previous !== undefined && sample.seq !== previous.sample.seq + 1n) {
      throw new Error(`${sample.pod}: clock sequence gap/restart ${previous.sample.seq} -> ${sample.seq}`);
    }
    if (previous !== undefined &&
        (sample.monotonicNs < previous.sample.monotonicNs || sample.boottimeNs < previous.sample.boottimeNs)) {
      throw new Error(`${sample.pod}: monotonic or boottime clock moved backwards`);
    }
    if (previous !== undefined &&
        (sample.node !== previous.sample.node || sample.sysname !== previous.sample.sysname ||
         sample.machine !== previous.sample.machine || sample.timeNamespace !== previous.sample.timeNamespace ||
         sample.timeForChildrenNamespace !== previous.sample.timeForChildrenNamespace)) {
      throw new Error(`${sample.pod}: node, platform or time namespace changed during collection`);
    }
    const expectedBootId = expectedBootIds.get(sample.pod);
    if (expectedBootId === undefined) expectedBootIds.set(sample.pod, sample.bootId);
    else if (expectedBootId !== sample.bootId) {
      throw new Error(`${sample.pod}: kernel boot_id changed during collection`);
    }
    const collectorRealtimeMs = Date.now();
    const record = { collectorNs, collectorRealtimeMs, sample };
    records.push(record);
    trackers.get(sample.pod).observe(sample, collectorNs, collectorRealtimeMs);
    appendJsonLine(join(directory, `samples-${sample.pod}.jsonl`), {
      collectorMonotonicNs: collectorNs,
      collectorRealtimeMs,
      sample,
      liveEdge: "kubectl logs -f --tail=0"
    });
    seen.set(sample.seq, fingerprint);
  };

  const reconcileProbeOwner = async () => {
    const existing = JSON.parse(await kubectl(config, [
      "-n", config.namespace, "get", "daemonset", "-o", "json"
    ]));
    const matches = (existing.items ?? []).filter((entry) =>
      entry.metadata?.name === probeName(config) || entry.metadata?.labels?.["h6-run"] === config.runId);
    if (matches.length > 1) throw new Error("multiple clock DaemonSet candidates require manual owner recovery");
    writeJson(join(config.runDir, "clock-owner-candidate.json"), {
      schema: 1,
      runId: config.runId,
      name: probeName(config),
      namespace: config.namespace,
      ownership: "unconfirmed-manual-recovery-required",
      cleanupAuthorized: false,
      candidate: matches.length === 0 ? null : {
        uid: matches[0].metadata?.uid ?? null,
        labels: matches[0].metadata?.labels ?? null
      },
      note: "The create response was not confirmed. This candidate is recorded for owner recovery and is never adopted or deleted by the collector."
    });
  };

  try {
    const probeEvidence = validateProbeReceipt(config);
    const topologyEvidence = validateTopologyReceipt(config);
    writeJson(join(directory, "probe-receipt.json"), probeEvidence);
    writeJson(join(directory, "topology-receipt.json"), topologyEvidence);
    const identity = await inspectCluster(config, { requireArmed: true });
    const nodeNames = identity.pods.map((record) => record.nodeName);
    const manifest = probeManifest(config, nodeNames);
    writeJson(join(directory, "daemonset.json"), manifest);
    const existing = JSON.parse(await kubectl(config, [
      "-n", config.namespace, "get", "daemonset", "-o", "json"
    ]));
    if ((existing.items ?? []).some((entry) =>
      entry.metadata?.name === probeName(config) || entry.metadata?.labels?.["h6-run"] === config.runId) ||
        (await probePods(config)).length !== 0) {
      throw new Error(`a clock probe name, pod or run label already exists for ${config.runId}; refusing to replace it`);
    }
    resourceMayRemain = true;
    createAttempted = true;
    const createResponse = await kubectlInput(config, ["create", "-f", "-", "-o", "json"], JSON.stringify(manifest));
    const created = JSON.parse(createResponse.stdout);
    if (typeof created.metadata?.uid !== "string" || created.metadata.uid === "" ||
        created.metadata?.labels?.["h6-run"] !== config.runId ||
        created.metadata?.labels?.["app.kubernetes.io/name"] !== "opendb-h6-clock") {
      throw new Error("created clock DaemonSet has no verifiable UID/run ownership");
    }
    createdUid = created.metadata.uid;
    writeJson(join(config.runDir, "clock-owner.json"), {
      schema: 1,
      runId: config.runId,
      name: probeName(config),
      namespace: config.namespace,
      uid: createdUid,
      labels: created.metadata.labels
    });
    cleanupRequired = true;
    const podByNode = await waitForProbePods(config, nodeNames, createdUid);
    const runningProbePods = await probePods(config, createdUid);
    const configuredDigest = config.probeImage.slice(config.probeImage.indexOf("@") + 1);
    const probeIdentities = identity.pods.map((record) => {
      const podName = podByNode.get(record.nodeName);
      const pod = runningProbePods.find((entry) => entry.metadata?.name === podName);
      const container = (pod?.spec?.containers ?? []).find((entry) => entry.name === "clock-probe");
      const status = (pod?.status?.containerStatuses ?? []).find((entry) => entry.name === "clock-probe");
      if (container?.image !== config.probeImage ||
          !runtimeImageMatches(status?.imageID, configuredDigest, probeEvidence.receipt.localImageId)) {
        throw new Error(`${podName}: probe image identity mismatch for its manifest/config representation: spec=${container?.image} status=${status?.imageID}`);
      }
      if (status?.restartCount !== 0) {
        throw new Error(`${podName}: probe container restarted ${status?.restartCount} time(s); clock coverage is invalid`);
      }
      if (typeof pod?.metadata?.uid !== "string" || pod.metadata.uid === "" ||
          typeof status?.containerID !== "string" || status.containerID === "" ||
          !ownedByDaemonSet(pod, createdUid)) {
        throw new Error(`${podName}: probe pod UID/container ID/controller ownership is not verifiable`);
      }
      return {
        pod: podName,
        uid: pod.metadata.uid,
        containerId: status.containerID,
        controllerUid: createdUid,
        node: record.nodeName,
        image: container.image,
        imageId: status.imageID,
        restartCount: status.restartCount
      };
    });
    writeJson(join(directory, "probe-identities.json"), {
      schema: 1,
      configuredImage: config.probeImage,
      configuredDigest,
      pods: probeIdentities
    });
    writeJson(join(config.runDir, "clock-pod-owner.json"), {
      schema: 1,
      runId: config.runId,
      controllerUid: createdUid,
      pods: probeIdentities.map((pod) => ({
        name: pod.pod,
        uid: pod.uid,
        containerId: pod.containerId,
        node: pod.node,
        imageId: pod.imageId
      }))
    });
    for (const record of identity.pods) {
      const probePod = podByNode.get(record.nodeName);
      const stream = startLogStream(config, probePod, (sample) => {
        if (!acceptingSamples) return;
        try {
          if (sample.node !== record.nodeName || sample.sysname !== "Linux" || sample.machine !== "x86_64") {
            throw new Error(`${probePod}: wrong probe identity/node/platform`);
          }
          recordSample({ ...sample, pod: record.pod, probePod });
        } catch (error) {
          streamFailure ??= error;
        }
      }, (error) => {
        if (acceptingSamples) streamFailure ??= error;
      });
      streams.push(stream);
    }
    const liveDeadline = Date.now() + 30000;
    while (config.pods.some((pod) => recordsByPod.get(pod).length === 0)) {
      if (streamFailure !== null) throw streamFailure;
      if (Date.now() >= liveDeadline) {
        throw new Error(`live clock streams did not all produce a sample: ${JSON.stringify(
          Object.fromEntries([...recordsByPod].map(([pod, records]) => [pod, records.length])))}`);
      }
      await delay(50);
    }
    if (streamFailure !== null) throw streamFailure;
    if (new Set(expectedBootIds.values()).size !== 3) {
      throw new Error(`clock nodes do not have independent kernel boot IDs: ${[...expectedBootIds.values()].join(",")}`);
    }
    validateObservedTopology(topologyEvidence, identity, recordsByPod);
    if (config.onReady !== undefined) await config.onReady("clock");

    collectionStartedNs = process.hrtime.bigint();
    collectionStartedAt = new Date().toISOString();
    const startedNs = collectionStartedNs;
    let nextCheckpointNs = startedNs + BigInt(config.checkpointIntervalSecs) * 1000000000n;
    while (!stopping && streamFailure === null &&
           process.hrtime.bigint() - startedNs < BigInt(config.durationSecs) * 1000000000n) {
      await delay(1000);
      const now = process.hrtime.bigint();
      if (now >= nextCheckpointNs) {
        writeJson(join(directory, "checkpoint.json"), {
          schema: 1,
          status: "running",
          runId: config.runId,
          sourceSha: config.sourceSha,
          watch,
          elapsedSec: Number(now - startedNs) / 1e9,
          durationSecs: config.durationSecs,
          samples: Object.fromEntries([...recordsByPod].map(([pod, records]) => [pod, records.length])),
          sampleFreshness: Object.fromEntries([...recordsByPod].map(([pod, records]) => {
            const lastNs = records.at(-1)?.collectorNs ?? startedNs;
            const ageNs = now - lastNs;
            return [pod, {
              lastSampleAgeSec: Number(ageNs) / 1e9,
              maxAllowedSec: Number(CLOCK_COVERAGE_MAX_GAP_NS) / 1e9,
              fresh: ageNs <= CLOCK_COVERAGE_MAX_GAP_NS
            }];
          })),
          offsetEvents: [...trackers.values()].flatMap((tracker) => tracker.events),
          updatedAt: new Date().toISOString()
        });
        nextCheckpointNs = now + BigInt(config.checkpointIntervalSecs) * 1000000000n;
      }
    }
    collectionEndedNs = process.hrtime.bigint();
    collectionEndedAt = new Date().toISOString();
    if (stopping) throw new Error("clock collection interrupted by signal");
    if (streamFailure !== null) throw streamFailure;

    const finalIdentity = await inspectCluster(config, {
      requireArmed: true,
      artifactName: `${watch ? "clock-watch" : "clock-rate"}/final-preflight.json`
    });
    assertStableIdentity(identity, finalIdentity);
    if (jsonText(validateProbeReceipt(config)) !== jsonText(probeEvidence) ||
        jsonText(validateTopologyReceipt(config)) !== jsonText(topologyEvidence)) {
      throw new Error("probe or topology receipt changed during clock collection");
    }
    const finalProbePods = await probePods(config, createdUid);
    if (finalProbePods.length !== probeIdentities.length) {
      throw new Error("probe pod count changed during clock collection");
    }
    for (const expected of probeIdentities) {
      const current = finalProbePods.find((pod) => pod.metadata?.name === expected.pod);
      const status = (current?.status?.containerStatuses ?? []).find((entry) => entry.name === "clock-probe");
      if (current?.metadata?.uid !== expected.uid || current?.spec?.nodeName !== expected.node ||
          status?.containerID !== expected.containerId || status?.imageID !== expected.imageId ||
          status?.restartCount !== 0 || !ownedByDaemonSet(current, createdUid)) {
        throw new Error(`${expected.pod}: probe pod identity or restart count changed during collection`);
      }
    }

    const offsetEvents = [...trackers.values()].flatMap((tracker) => tracker.events);
    if (watch) {
      const coverage = Object.fromEntries([...recordsByPod].map(([pod, records]) => {
        const windowRecords = records.filter((record) =>
          record.collectorNs >= collectionStartedNs && record.collectorNs <= collectionEndedNs);
        return [pod, {
          ...evaluateClockCoverage(records, {
            startedNs: collectionStartedNs,
            endedNs: collectionEndedNs,
            startedAt: collectionStartedAt,
            endedAt: collectionEndedAt
          }),
          firstSequence: windowRecords[0]?.sample.seq ?? null,
          lastSequence: windowRecords.at(-1)?.sample.seq ?? null
        }];
      }));
      outcome = {
        schema: 1,
        status: "recorded-not-a-pass",
        pass: false,
        watch: true,
        eventKind: config.eventKind,
        probeImage: config.probeImage,
        note: "Diagnostic clock recording for owner suspend/pause evaluation. This is not clock-rate or suspend evidence by itself.",
        durationSecs: config.durationSecs,
        offsetEvents,
        sampleCounts: Object.fromEntries([...recordsByPod].map(([pod, records]) => [pod, records.length])),
        collectionStartedNs,
        collectionEndedNs,
        collectionStartedAt,
        collectionEndedAt,
        coverageValid: Object.values(coverage).every((entry) => entry.valid),
        coverageMaxGapSec: Number(CLOCK_COVERAGE_MAX_GAP_NS) / 1e9,
        coverage
      };
    } else {
      const evaluation = evaluateClockSamples(recordsByPod, offsetEvents, collectionEndedNs, collectionStartedNs);
      outcome = {
        schema: 1,
        status: evaluation.pass ? "pass" : "fail",
        pass: evaluation.pass,
        watch: false,
        runId: config.runId,
        sourceSha: config.sourceSha,
        probeImage: config.probeImage,
        sampleIntervalMs: config.sampleIntervalMs,
        offsetEvents,
        collectionStartedNs,
        collectionEndedNs,
        collectionStartedAt,
        collectionEndedAt,
        evaluation
      };
    }
  } catch (error) {
    failure = error;
  } finally {
    acceptingSamples = false;
    process.off("SIGINT", onSignal);
    process.off("SIGTERM", onSignal);
    const streamCleanup = await Promise.allSettled(streams.map((stream) => stream.stop()));
    const rejectedStream = streamCleanup.find((entry) => entry.status === "rejected");
    if (rejectedStream !== undefined) cleanupFailure ??= rejectedStream.reason;
    if (createAttempted && !cleanupRequired) {
      try {
        await reconcileProbeOwner();
      } catch (error) {
        cleanupFailure ??= error;
      }
    }
    if (cleanupRequired) {
      try {
        await cleanupProbe(config);
        resourceMayRemain = false;
      } catch (error) {
        cleanupFailure = error;
      }
    }
  }

  const offsetEvents = [...trackers.values()].flatMap((tracker) => tracker.events);
  const result = {
    ...(outcome ?? {
      schema: 1,
      watch,
      runId: config.runId,
      sourceSha: config.sourceSha,
      pass: false,
      offsetEvents,
      sampleCounts: Object.fromEntries([...recordsByPod].map(([pod, records]) => [pod, records.length]))
    }),
    runId: config.runId,
    sourceSha: config.sourceSha,
    finishedAt: new Date().toISOString(),
    collectionStartedAt,
    collectionEndedAt,
    error: failure === null ? null : formatError(failure),
    cleanupError: cleanupFailure === null ? null : formatError(cleanupFailure),
    resourceMayRemain,
    artifacts: {
      directory,
      preflight: join(config.runDir, "preflight.json"),
      finalPreflight: join(directory, "final-preflight.json"),
      checkpoint: join(directory, "checkpoint.json"),
      daemonset: join(directory, "daemonset.json"),
      probeIdentities: join(directory, "probe-identities.json"),
      probeReceipt: join(directory, "probe-receipt.json"),
      topologyReceipt: join(directory, "topology-receipt.json")
    }
  };
  if (failure !== null || cleanupFailure !== null || resourceMayRemain) {
    result.status = "fail";
    result.pass = false;
  }
  writeJson(join(directory, "result.json"), result);
  try {
    rmSync(lockPath, { force: true });
  } catch (error) {
    result.status = "fail";
    result.pass = false;
    result.cleanupError = formatError(error);
    writeJson(join(directory, "result.json"), result);
    throw error;
  }
  if (failure !== null) throw failure;
  if (cleanupFailure !== null) throw cleanupFailure;
  if (resourceMayRemain) throw new Error(`clock probe resources may remain; owner recovery is required; see ${join(directory, "result.json")}`);
  if (!watch && !result.pass) throw new Error(`clock-rate evidence did not pass; see ${join(directory, "result.json")}`);
  return result;
}
