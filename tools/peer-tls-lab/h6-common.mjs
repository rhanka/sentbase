import { execFile, spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import {
  appendFileSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  writeFileSync
} from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import { verifyReceipt } from "../image-receipt.mjs";
import { preparePgwireRun } from "../pgwire-run.js";
import { assertRecordedGroupExit, stopDetachedProcesses } from "./h6-process.mjs";

const execFileAsync = promisify(execFile);
export const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..", "..");
const DEFAULT_PODS = ["opendb-0", "opendb-1", "opendb-2"];
const DEFAULT_BYTE_THRESHOLD = 256n * 1024n * 1024n;
const DEFAULT_WRITE_DEADLINE_MS = 10000;
const EVIDENCE_ENV_ALLOWLIST = new Set([
  "OPENDB_PEER_TLS_MODE",
  "OPENDB_FORWARD_WRITES",
  "OPENDB_RAFT_SNAPSHOTS",
  "OPENDB_TEST_FORWARD_WRITES",
  "OPENDB_TEST_RAFT_SNAPSHOTS",
  "OPENDB_WRITE_DEADLINE_MS",
  "OPENDB_NOT_LEADER_RETRY_MS",
  "OPENDB_FORWARD_ADDR",
  "OPENDB_RAFT_SNAPSHOT_BYTE_THRESHOLD",
  "OPENDB_RAFT_SNAPSHOT_LOG_THRESHOLD",
  "OPENDB_RAFT_SNAPSHOT_CHUNK_BYTES",
  "OPENDB_RAFT_SNAPSHOT_MAX_BYTES",
  "OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES",
  "OPENDB_INITIAL_PEERS",
  "OPENDB_BOOTSTRAP_NODE_ID",
  "OPENDB_JOIN"
]);
const CHECKED_ENV = [
  "OPENDB_PEER_TLS_MODE",
  "OPENDB_FORWARD_WRITES",
  "OPENDB_RAFT_SNAPSHOTS",
  "OPENDB_TEST_FORWARD_WRITES",
  "OPENDB_TEST_RAFT_SNAPSHOTS",
  "OPENDB_WRITE_DEADLINE_MS",
  "OPENDB_RAFT_SNAPSHOT_BYTE_THRESHOLD"
];

export function formatError(error) {
  return error instanceof Error ? error.message : String(error);
}

export function delay(ms) {
  return new Promise((resolvePromise) => setTimeout(resolvePromise, ms));
}

export function jsonText(value, pretty = false) {
  return `${JSON.stringify(value, (_key, entry) => {
    if (typeof entry === "bigint") return entry.toString();
    if (typeof entry === "number" && !Number.isFinite(entry)) return String(entry);
    return entry;
  }, pretty ? 2 : undefined)}\n`;
}

export const CLOCK_COVERAGE_MAX_GAP_NS = 10000000000n;

export function evaluateClockCoverage(records, boundary) {
  const { startedNs, endedNs, startedAt, endedAt } = boundary;
  if (typeof startedNs !== "bigint" || typeof endedNs !== "bigint" || endedNs <= startedNs) {
    throw new Error("invalid clock coverage monotonic boundary");
  }
  const startedMs = Date.parse(startedAt);
  const endedMs = Date.parse(endedAt);
  if (!Number.isFinite(startedMs) || !Number.isFinite(endedMs) ||
      new Date(startedMs).toISOString() !== startedAt || new Date(endedMs).toISOString() !== endedAt ||
      endedMs < startedMs) {
    throw new Error("invalid clock coverage wall boundary");
  }
  for (const record of records) {
    if (typeof record?.collectorNs !== "bigint" || !Number.isFinite(record?.collectorRealtimeMs)) {
      throw new Error("invalid raw clock coverage sample");
    }
  }
  const ordered = records.filter((record) => record.collectorNs >= startedNs && record.collectorNs <= endedNs)
    .sort((left, right) => left.collectorNs < right.collectorNs ? -1 : left.collectorNs > right.collectorNs ? 1 : 0);
  const gaps = [];
  let previousNs = startedNs;
  let previousMs = startedMs;
  let maximumGapNs = 0n;
  let wallMonotonic = true;
  const observe = (collectorNs, collectorRealtimeMs) => {
    if (collectorNs < previousNs) throw new Error("clock coverage samples moved backwards in monotonic time");
    if (collectorRealtimeMs < previousMs) wallMonotonic = false;
    const gapNs = collectorNs - previousNs;
    if (gapNs > maximumGapNs) maximumGapNs = gapNs;
    if (gapNs > CLOCK_COVERAGE_MAX_GAP_NS) {
      gaps.push({
        startedMonotonicNs: previousNs,
        endedMonotonicNs: collectorNs,
        startedAt: new Date(previousMs).toISOString(),
        endedAt: new Date(collectorRealtimeMs).toISOString(),
        durationSec: Number(gapNs) / 1e9
      });
    }
    previousNs = collectorNs;
    previousMs = collectorRealtimeMs;
  };
  for (const record of ordered) observe(record.collectorNs, record.collectorRealtimeMs);
  observe(endedNs, endedMs);
  return {
    valid: ordered.length > 0 && gaps.length === 0 && wallMonotonic,
    sampleCount: ordered.length,
    maxGapSec: Number(maximumGapNs) / 1e9,
    maxGapAllowedSec: Number(CLOCK_COVERAGE_MAX_GAP_NS) / 1e9,
    wallMonotonic,
    firstCollectorMonotonicNs: ordered[0]?.collectorNs ?? null,
    lastCollectorMonotonicNs: ordered.at(-1)?.collectorNs ?? null,
    firstCollectorRealtimeMs: ordered[0]?.collectorRealtimeMs ?? null,
    lastCollectorRealtimeMs: ordered.at(-1)?.collectorRealtimeMs ?? null,
    gaps
  };
}

export function writeJson(path, value) {
  mkdirSync(dirname(path), { recursive: true });
  const temporary = join(dirname(path), `.${randomBytes(8).toString("hex")}.tmp`);
  writeFileSync(temporary, jsonText(value, true), { mode: 0o600 });
  renameSync(temporary, path);
}

export function appendJsonLine(path, value) {
  mkdirSync(dirname(path), { recursive: true });
  appendFileSync(path, jsonText(value), { mode: 0o600 });
}

export function sha256(value) {
  return createHash("sha256").update(value).digest("hex");
}

function requiredEnv(name) {
  const value = process.env[name];
  if (value === undefined || value.trim() === "") {
    throw new Error(`${name} is required`);
  }
  return value.trim();
}

function integerEnv(name, fallback, minimum, maximum) {
  const configured = process.env[name];
  if (configured === undefined || configured === "") return fallback;
  if (!/^\d+$/.test(configured)) throw new Error(`${name} must be a decimal integer`);
  const value = Number.parseInt(configured, 10);
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(`${name} must be from ${minimum} to ${maximum}`);
  }
  return value;
}

function defaultDuration(command) {
  if (command === "clock-rate") return 3700;
  if (command === "soak") return 86400;
  return 180;
}

function ensureCanonicalDirectory(path) {
  if (existsSync(path)) {
    const stat = lstatSync(path);
    if (stat.isSymbolicLink() || !stat.isDirectory()) {
      throw new Error(`refusing symlinked or non-directory H6 path: ${path}`);
    }
  } else {
    mkdirSync(path, { mode: 0o700 });
  }
  if (realpathSync(path) !== path) throw new Error(`H6 path escapes its canonical parent: ${path}`);
}

export async function loadConfig(command) {
  const runId = requiredEnv("H6_RUN_ID");
  if (!/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(runId)) {
    throw new Error("H6_RUN_ID must be a DNS-safe lowercase run identifier");
  }
  const context = requiredEnv("H6_CONTEXT");
  const confirmedContext = requiredEnv("H6_CONFIRM_CONTEXT");
  if (context !== confirmedContext) {
    throw new Error("H6_CONFIRM_CONTEXT must exactly match H6_CONTEXT; refusing an ambiguous cluster target");
  }
  const namespace = requiredEnv("H6_NAMESPACE");
  if (!/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(namespace)) {
    throw new Error("H6_NAMESPACE must be a DNS-safe namespace");
  }

  const canonicalRepoRoot = realpathSync(repoRoot);
  for (const relative of ["tmp", "tmp/peer-tls-lab", "tmp/peer-tls-lab/h6", `tmp/peer-tls-lab/h6/${runId}`]) {
    ensureCanonicalDirectory(join(canonicalRepoRoot, relative));
  }
  const canonicalH6Root = join(canonicalRepoRoot, "tmp", "peer-tls-lab", "h6");
  const canonicalRunDir = join(canonicalH6Root, runId);
  const runDir = canonicalRunDir;

  const kubeconfig = join(canonicalRunDir, "kubeconfig");
  if (resolve(requiredEnv("KUBECONFIG")) !== kubeconfig || !existsSync(kubeconfig)) {
    throw new Error(`KUBECONFIG must name the existing worktree-local file ${kubeconfig}`);
  }
  const canonicalKubeconfig = realpathSync(kubeconfig);
  if (canonicalKubeconfig !== kubeconfig) {
    throw new Error("H6 kubeconfig must not be a symlink");
  }

  const prefix = ["--kubeconfig", canonicalKubeconfig, "--context", context];
  const { stdout } = await execFileAsync("kubectl", [...prefix, "config", "current-context"], {
    timeout: 10000,
    env: { ...process.env, KUBECONFIG: canonicalKubeconfig }
  });
  if (stdout.trim() !== context) {
    throw new Error(`current context ${JSON.stringify(stdout.trim())} does not match H6_CONTEXT=${context}`);
  }

  const pods = (process.env.H6_PODS ?? DEFAULT_PODS.join(",")).split(",").map((pod) => pod.trim());
  if (pods.length !== 3 || new Set(pods).size !== 3 || pods.some((pod) => !/^opendb-[0-9]+$/.test(pod))) {
    throw new Error("H6_PODS must name exactly three distinct opendb-<id> pods");
  }
  const nodeIds = pods.map((pod) => Number.parseInt(pod.slice("opendb-".length), 10)).sort((a, b) => a - b);
  if (nodeIds.join(",") !== "0,1,2") throw new Error("H6 pods must have node IDs 0, 1 and 2");
  pods.sort((left, right) =>
    Number.parseInt(left.slice("opendb-".length), 10) - Number.parseInt(right.slice("opendb-".length), 10));

  const sourceSha = (await execFileAsync("git", ["-C", repoRoot, "rev-parse", "HEAD"], {
    timeout: 10000
  })).stdout.trim();
  if (!/^[0-9a-f]{40}$/.test(sourceSha)) throw new Error("could not record the exact source SHA");
  const worktreeStatus = (await execFileAsync("git", ["-C", repoRoot, "status", "--porcelain"], {
    timeout: 10000
  })).stdout.trim();
  if (worktreeStatus !== "") {
    throw new Error("H6 evidence requires a clean candidate worktree at the recorded HEAD; commit or remove every tracked/untracked change");
  }
  const isolationAttestation = process.env.H6_CONFIRM_ISOLATION ?? null;
  if (["preflight", "provision", "clock-rate", "clock-watch", "soak", "soak-watch", "suspend-watch", "owner-action", "cleanup"].includes(command) &&
      isolationAttestation !== "one-writer-one-heavy-trial") {
    throw new Error("H6_CONFIRM_ISOLATION=one-writer-one-heavy-trial is required for this command");
  }

  const toolchainImage = process.env.H6_TOOLCHAIN_IMAGE ?? null;
  let toolchainImageId = null;
  let toolchainImageError = null;
  if (toolchainImage !== null) {
    try {
      toolchainImageId = (await execFileAsync("docker", ["image", "inspect", toolchainImage, "--format", "{{.Id}}"], {
        timeout: 15000
      })).stdout.trim();
    } catch (error) {
      toolchainImageError = formatError(error);
    }
  }

  return {
    command,
    runId,
    runDir,
    kubeconfig: canonicalKubeconfig,
    context,
    namespace,
    prefix,
    pods,
    nodeIds,
    pgwireSecret: process.env.H6_PGWIRE_SECRET ?? "opendb-pgwire-client",
    verifierSecret: process.env.H6_VERIFIER_SECRET ?? "opendb-pgwire-verifiers",
    probeImage: process.env.H6_PROBE_IMAGE ?? null,
    imageReceipt: process.env.H6_IMAGE_RECEIPT ?? null,
    probeBuildReceipt: process.env.H6_PROBE_BUILD_RECEIPT ?? null,
    topologyEvidence: process.env.H6_TOPOLOGY_EVIDENCE ?? null,
    isolationAttestation,
    durationSecs: integerEnv("H6_DURATION_SECS", defaultDuration(command), 1, 172800),
    sampleIntervalMs: integerEnv("H6_SAMPLE_INTERVAL_MS", 1000, 100, 60000),
    writeIntervalMs: integerEnv("H6_WRITE_INTERVAL_MS", 1000, 100, 60000),
    checkpointIntervalSecs: integerEnv(
      "H6_CHECKPOINT_INTERVAL_SECS",
      command.includes("watch") ? 30 : command.startsWith("clock") ? 300 : 900,
      30,
      3600
    ),
    eventKind: process.env.H6_EVENT_KIND ?? "unspecified",
    sourceSha,
    toolchainImage,
    toolchainImageId,
    toolchainImageError,
    startedAt: new Date().toISOString()
  };
}

export async function kubectl(config, args, options = {}) {
  try {
    const { stdout } = await execFileAsync("kubectl", [...config.prefix, ...args], {
      timeout: options.timeout ?? 30000,
      maxBuffer: options.maxBuffer ?? 32 * 1024 * 1024,
      env: { ...process.env, KUBECONFIG: config.kubeconfig }
    });
    return stdout;
  } catch (error) {
    if (options.sensitive) throw new Error(`sensitive kubectl ${args[0] ?? "call"} failed; streams withheld`);
    throw error;
  }
}

export async function kubectlInput(config, args, input, options = {}) {
  return await new Promise((resolvePromise, reject) => {
    const child = spawn("kubectl", [...config.prefix, ...args], {
      stdio: ["pipe", "pipe", "pipe"],
      env: { ...process.env, KUBECONFIG: config.kubeconfig }
    });
    let stdout = "";
    let stderr = "";
    let settled = false;
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk) => {
      stdout = `${stdout}${chunk}`.slice(-33554432);
    });
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      child.kill("SIGKILL");
      reject(new Error(`kubectl ${args[0] ?? "call"} timed out${options.sensitive ? "; streams withheld" : `: ${stderr.slice(-2000)}`}`));
    }, options.timeout ?? 30000);
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk) => {
      stderr = `${stderr}${chunk}`.slice(-8192);
    });
    child.once("error", (error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(options.sensitive ? new Error(`sensitive kubectl ${args[0] ?? "call"} failed; streams withheld`) : error);
    });
    child.once("close", (code) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (code === 0) {
        resolvePromise({ stdout, stderr });
      } else {
        reject(new Error(`kubectl ${args[0] ?? "call"} exited ${code}${options.sensitive ? "; streams withheld" : `: ${stderr}`}`));
      }
    });
    child.stdin.on("error", (error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      child.kill("SIGKILL");
      reject(options.sensitive ? new Error(`sensitive kubectl ${args[0] ?? "call"} stdin failed; streams withheld`) : error);
    });
    child.stdin.end(input);
  });
}

async function waitForListenerPort(child, timeoutMs, pattern, getSpawnError = () => null) {
  return await new Promise((resolvePromise, reject) => {
    let output = "";
    let settled = false;
    const finish = (callback, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      child.stdout.off("data", onData);
      child.stderr.off("data", onData);
      child.off("exit", onExit);
      child.off("error", onError);
      callback(value);
    };
    const onData = (chunk) => {
      output = `${output}${chunk.toString()}`.slice(-8192);
      const match = pattern.exec(output);
      if (match === null) return;
      const port = Number.parseInt(match[1], 10);
      if (!Number.isInteger(port) || port <= 0 || port > 65535) {
        finish(reject, new Error(`kubectl reported an invalid listener port: ${output}`));
        return;
      }
      finish(resolvePromise, port);
    };
    const onExit = (code, signal) => {
      finish(reject, new Error(`kubectl listener exited code=${code} signal=${signal}: ${output}`));
    };
    const onError = (error) => finish(reject, error);
    const timer = setTimeout(() => {
      finish(reject, new Error(`kubectl listener was not ready within ${timeoutMs}ms: ${output}`));
    }, timeoutMs);
    child.stdout.on("data", onData);
    child.stderr.on("data", onData);
    child.once("exit", onExit);
    child.once("error", onError);
    const spawnError = getSpawnError();
    if (spawnError !== null) onError(spawnError);
    else if (child.exitCode !== null || child.signalCode !== null) onExit(child.exitCode, child.signalCode);
  });
}

export async function startTunnel(config, pod, remotePort) {
  if (!Number.isInteger(remotePort) || remotePort <= 0 || remotePort > 65535) {
    throw new Error(`invalid remote port for ${pod}: ${remotePort}`);
  }
  const child = spawn("kubectl", [
    ...config.prefix,
    "-n", config.namespace,
    "port-forward", `pod/${pod}`, `:${remotePort}`
  ], {
    stdio: ["ignore", "pipe", "pipe"],
    env: { ...process.env, KUBECONFIG: config.kubeconfig }
  });
  let output = "";
  let spawnError = null;
  const capture = (chunk) => { output = `${output}${chunk}`.slice(-8192); };
  child.once("error", (error) => { spawnError = error; });
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", capture);
  child.stderr.on("data", capture);
  let port;
  try {
    const ready = new RegExp(`Forwarding from (?:127\\.0\\.0\\.1|localhost|\\[::1\\]):(\\d+) -> ${remotePort}(?:\\r?\\n|$)`);
    port = await waitForListenerPort(child, 15000, ready, () => spawnError);
  } catch (error) {
    child.kill("SIGTERM");
    throw new Error(`port-forward ${pod}:${remotePort} failed: ${formatError(error)}; ${output}`);
  }
  return {
    pod,
    remotePort,
    port,
    child,
    stderr: () => output,
    stop: async () => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      const exited = new Promise((resolvePromise) => child.once("close", resolvePromise));
      child.kill("SIGTERM");
      await Promise.race([exited, delay(5000)]);
      if (child.exitCode === null && child.signalCode === null) {
        child.kill("SIGKILL");
        await Promise.race([exited, delay(5000)]);
      }
      if (child.exitCode === null && child.signalCode === null) {
        throw new Error(`port-forward ${pod}:${remotePort} did not terminate after SIGTERM/SIGKILL`);
      }
    }
  };
}

async function deleteNamespacedResourceWithUid(config, apiGroupVersion, plural, kind, name, uid) {
  const child = spawn("kubectl", [
    ...config.prefix,
    "proxy", "--address=127.0.0.1", "--port=0",
    "--accept-hosts=^127\\.0\\.0\\.1(:[0-9]+)?$", "--reject-methods=^$"
  ], {
    stdio: ["ignore", "pipe", "pipe"],
    env: { ...process.env, KUBECONFIG: config.kubeconfig }
  });
  let output = "";
  let spawnError = null;
  const capture = (chunk) => { output = `${output}${chunk}`.slice(-8192); };
  child.once("error", (error) => { spawnError = error; });
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", capture);
  child.stderr.on("data", capture);
  const stopProxy = async () => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const closed = new Promise((resolvePromise) => child.once("close", resolvePromise));
    child.kill("SIGTERM");
    await Promise.race([closed, delay(5000)]);
    if (child.exitCode === null && child.signalCode === null) {
      child.kill("SIGKILL");
      await Promise.race([closed, delay(5000)]);
    }
    if (child.exitCode === null && child.signalCode === null) {
      throw new Error("kubectl proxy did not terminate after SIGTERM/SIGKILL");
    }
  };
  try {
    const port = await waitForListenerPort(child, 15000,
      /Starting to serve on (?:127\.0\.0\.1|\[::1\]):(\d+)(?:\r?\n|$)/, () => spawnError);
    const path = `/${apiGroupVersion}/namespaces/${encodeURIComponent(config.namespace)}/${plural}/${encodeURIComponent(name)}`;
    const currentResponse = await fetch(`http://127.0.0.1:${port}${path}`, {
      headers: { accept: "application/json" },
      signal: AbortSignal.timeout(30000)
    });
    const currentText = await currentResponse.text();
    if (!currentResponse.ok) throw new Error(`proxy pre-delete GET returned ${currentResponse.status}: ${currentText.slice(0, 2000)}`);
    const current = JSON.parse(currentText);
    if (current?.kind !== kind || current?.metadata?.uid !== uid) {
      throw new Error(`proxy pre-delete GET did not return the exact ${kind} UID`);
    }
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method: "DELETE",
      headers: { accept: "application/json", "content-type": "application/json" },
      body: JSON.stringify({
        apiVersion: "v1",
        kind: "DeleteOptions",
        propagationPolicy: "Foreground",
        preconditions: { uid }
      }),
      signal: AbortSignal.timeout(30000)
    });
    const responseText = await response.text();
    if (!response.ok) {
      throw new Error(`UID-preconditioned ${kind} delete returned ${response.status}: ${responseText.slice(0, 2000)}`);
    }
    return { httpStatus: response.status };
  } catch (error) {
    throw new Error(`UID-preconditioned ${kind} delete failed: ${formatError(error)}; proxy: ${output}`);
  } finally {
    await stopProxy();
  }
}

export async function readStatus(tunnel) {
  const response = await fetch(`http://127.0.0.1:${tunnel.port}/status`, {
    signal: AbortSignal.timeout(5000)
  });
  if (!response.ok) throw new Error(`GET /status on ${tunnel.pod} returned ${response.status}`);
  const status = await response.json();
  const match = /^opendb-(\d+)$/.exec(tunnel.pod);
  const expectedNodeId = match === null ? null : Number.parseInt(match[1], 10);
  if (expectedNodeId === null || status?.peerTls?.nodeId !== expectedNodeId) {
    throw new Error(`${tunnel.pod}: /status peerTls.nodeId ${status?.peerTls?.nodeId ?? "missing"} does not match expected ${expectedNodeId}`);
  }
  return status;
}

export async function withStatusTunnels(config, callback) {
  const tunnels = [];
  let result;
  let callbackError = null;
  try {
    for (const pod of config.pods) tunnels.push(await startTunnel(config, pod, 8080));
    result = await callback(tunnels);
  } catch (error) {
    callbackError = error;
  }
  const cleanup = await Promise.allSettled(tunnels.map((tunnel) => tunnel.stop()));
  const cleanupErrors = cleanup.filter((entry) => entry.status === "rejected").map((entry) => entry.reason);
  if (callbackError !== null || cleanupErrors.length > 0) {
    throw new AggregateError([...(callbackError === null ? [] : [callbackError]), ...cleanupErrors],
      "status collection or tunnel cleanup failed");
  }
  return result;
}

function envMap(container) {
  const result = new Map();
  for (const entry of container.env ?? []) {
    if (result.has(entry.name)) throw new Error(`duplicate container env entry ${entry.name}`);
    result.set(entry.name, entry.value ?? "");
  }
  return result;
}

function switchOn(value) {
  return ["on", "true", "1", "yes"].includes((value ?? "").trim().toLowerCase());
}

export function parseByteSize(value) {
  const match = /^(\d+)(B|KiB|MiB|GiB)?$/.exec(value ?? "");
  if (match === null) throw new Error(`invalid byte size ${JSON.stringify(value)}`);
  const amount = BigInt(match[1]);
  const multiplier = { B: 1n, KiB: 1024n, MiB: 1024n ** 2n, GiB: 1024n ** 3n }[match[2] ?? "B"];
  return amount * multiplier;
}

export async function assertCleanCandidate(config) {
  const currentSha = (await execFileAsync("git", ["-C", repoRoot, "rev-parse", "HEAD"], {
    timeout: 10000
  })).stdout.trim();
  const worktreeStatus = (await execFileAsync("git", ["-C", repoRoot, "status", "--porcelain"], {
    timeout: 10000
  })).stdout.trim();
  if (currentSha !== config.sourceSha || worktreeStatus !== "") {
    throw new Error(`H6 candidate changed: expected clean ${config.sourceSha}, got ${currentSha} with status ${JSON.stringify(worktreeStatus)}`);
  }
}

function validateImageReceipt(config) {
  if (typeof config.imageReceipt !== "string" || config.imageReceipt === "") {
    throw new Error("H6_IMAGE_RECEIPT must point to the conductor-verified CI image-receipt.json");
  }
  const h6Root = realpathSync(join(repoRoot, "tmp", "peer-tls-lab/h6"));
  const expectedPath = join(h6Root, "image-receipt.json");
  if (realpathSync(config.imageReceipt) !== expectedPath) {
    throw new Error(`H6_IMAGE_RECEIPT must resolve exactly to ${expectedPath}`);
  }
  const readBundleJson = (name) => {
    const path = join(h6Root, name);
    if (realpathSync(path) !== path) throw new Error(`H6 image verification bundle path escapes its root: ${name}`);
    const bytes = readFileSync(path);
    return { path, bytes, value: JSON.parse(bytes.toString("utf8")), sha256: sha256(bytes) };
  };
  const stored = readBundleJson("image-receipt.json");
  const metadataFile = readBundleJson("image-metadata.json");
  const integrationFile = readBundleJson("image-integration.json");
  const admissionFile = readBundleJson("admission-status.json");
  const contextFile = readBundleJson("image-verification-context.json");
  const bundle = contextFile.value;
  if (bundle?.schema !== 1 || typeof bundle.context !== "object" || typeof bundle.needs !== "object" ||
      typeof bundle.imageId !== "string") {
    throw new Error("H6 image verification context is incomplete");
  }
  if (bundle.context.sourceSha !== config.sourceSha) {
    throw new Error("H6 image verification context names another source SHA");
  }
  // Rebuild the receipt from every authoritative input at each initial/final preflight. A copied
  // receipt alone is not evidence that current CI, integration and admission inputs still agree.
  verifyReceipt(stored.value, bundle.context, bundle.needs, metadataFile.value, bundle.imageId,
    integrationFile.value, admissionFile.value, new Date().toISOString().slice(0, 10));
  const bundleFileSha256 = Object.fromEntries([
    ["image-receipt.json", stored],
    ["image-metadata.json", metadataFile],
    ["image-integration.json", integrationFile],
    ["admission-status.json", admissionFile],
    ["image-verification-context.json", contextFile]
  ].map(([name, file]) => [name, file.sha256]));
  return {
    receipt: stored.value,
    metadata: metadataFile.value,
    sha256: stored.sha256,
    bundleFileSha256,
    verificationBundleSha256: sha256(jsonText(bundleFileSha256))
  };
}

export function runtimeImageDigest(imageId) {
  if (typeof imageId !== "string") return null;
  return /(sha256:[0-9a-f]{64})$/.exec(imageId)?.[1] ?? null;
}

export function runtimeImageMatches(imageId, manifestDigest, configDigest) {
  const digest = runtimeImageDigest(imageId);
  if (digest === null || !/^sha256:[0-9a-f]{64}$/.test(manifestDigest ?? "") ||
      !/^sha256:[0-9a-f]{64}$/.test(configDigest ?? "")) return false;
  // docker-pullable names the manifest; CRI config image IDs name the image config. Never accept a
  // digest merely because it occurs as a substring of an arbitrary runtime identifier.
  return imageId.startsWith("docker-pullable://") ? digest === manifestDigest : digest === configDigest;
}

export async function readPod(config, pod) {
  return JSON.parse(await kubectl(config, ["-n", config.namespace, "get", "pod", pod, "-o", "json"]));
}

async function readNode(config, name) {
  return JSON.parse(await kubectl(config, ["get", "node", name, "-o", "json"]));
}

export async function inspectCluster(config, options = {}) {
  await assertCleanCandidate(config);
  const requireArmed = options.requireArmed ?? true;
  const artifactName = options.artifactName ?? "preflight.json";
  if (typeof artifactName !== "string" || artifactName === "" || artifactName.startsWith("/") ||
      artifactName.split("/").includes("..")) {
    throw new Error("invalid H6 preflight artifact name");
  }
  const imageReceipt = requireArmed ? validateImageReceipt(config) : null;
  const expectedImageDigest = imageReceipt?.receipt.imageDigest ?? null;
  const errors = [];
  const check = (condition, message) => {
    if (!condition) errors.push(message);
  };
  const pods = await Promise.all(config.pods.map((pod) => readPod(config, pod)));
  const podRecords = pods.map((pod, index) => {
    const name = config.pods[index];
    const container = (pod.spec?.containers ?? []).find((entry) => entry.name === "opendb-node");
    const containerStatus = (pod.status?.containerStatuses ?? []).find((entry) => entry.name === "opendb-node");
    check(container !== undefined, `${name}: opendb-node container is absent`);
    check(typeof pod.metadata?.uid === "string" && pod.metadata.uid !== "", `${name}: pod UID is absent`);
    check(pod.spec?.nodeName !== undefined && pod.spec.nodeName !== "", `${name}: spec.nodeName is absent`);
    check(containerStatus?.state?.running !== undefined && containerStatus.started === true,
      `${name}: opendb-node is not running and started`);
    check(runtimeImageDigest(containerStatus?.imageID) !== null,
      `${name}: container imageID has no exact sha256 digest suffix`);
    check(typeof containerStatus?.containerID === "string" && containerStatus.containerID !== "",
      `${name}: container ID is absent`);
    const env = envMap(container ?? {});
    for (const checkedName of CHECKED_ENV) {
      const raw = (container?.env ?? []).find((entry) => entry.name === checkedName);
      check(raw === undefined || raw.valueFrom === undefined,
        `${name}: ${checkedName} uses valueFrom; a literal verified value is required`);
    }
    check(env.get("OPENDB_PEER_TLS_MODE") === "strict", `${name}: OPENDB_PEER_TLS_MODE is not strict`);
    check(!switchOn(env.get("OPENDB_TEST_FORWARD_WRITES")), `${name}: fixture forwarding switch is on`);
    check(!switchOn(env.get("OPENDB_TEST_RAFT_SNAPSHOTS")), `${name}: fixture snapshot switch is on`);
    if (requireArmed) {
      check(env.get("OPENDB_FORWARD_WRITES") === "on", `${name}: OPENDB_FORWARD_WRITES is not on`);
      check(env.get("OPENDB_RAFT_SNAPSHOTS") === "on", `${name}: OPENDB_RAFT_SNAPSHOTS is not on`);
    }
    const writeDeadlineMs = Number.parseInt(env.get("OPENDB_WRITE_DEADLINE_MS") ?? String(DEFAULT_WRITE_DEADLINE_MS), 10);
    const byteThreshold = parseByteSize(env.get("OPENDB_RAFT_SNAPSHOT_BYTE_THRESHOLD") ?? "256MiB");
    check(Number.isSafeInteger(writeDeadlineMs) && writeDeadlineMs > 0,
      `${name}: OPENDB_WRITE_DEADLINE_MS is not a positive integer`);
    check(byteThreshold > 0n, `${name}: OPENDB_RAFT_SNAPSHOT_BYTE_THRESHOLD must be positive`);
    return {
      pod: name,
      uid: pod.metadata?.uid ?? null,
      nodeName: pod.spec?.nodeName ?? null,
      image: container?.image ?? null,
      imageId: containerStatus?.imageID ?? null,
      containerId: containerStatus?.containerID ?? null,
      env: Object.fromEntries([...env.entries()].filter(([key]) => EVIDENCE_ENV_ALLOWLIST.has(key))),
      writeDeadlineMs,
      byteThreshold
    };
  });

  check(podRecords.every((record) => record.writeDeadlineMs === podRecords[0]?.writeDeadlineMs),
    "OPENDB_WRITE_DEADLINE_MS differs between nodes");
  check(podRecords.every((record) => record.byteThreshold === podRecords[0]?.byteThreshold),
    "OPENDB_RAFT_SNAPSHOT_BYTE_THRESHOLD differs between nodes");
  const imageDigests = podRecords.map((record) => runtimeImageDigest(record.imageId));
  check(imageDigests.every((digest) => digest !== null) && new Set(imageDigests).size === 1,
    "the three DB pods do not run one identical sha256 image digest");
  const actualImageDigest = imageDigests[0];
  let runtimeImageIdentitiesValid = imageDigests.every((digest) => digest !== null) && new Set(imageDigests).size === 1;
  if (requireArmed) {
    const configDigest = imageReceipt.metadata["containerimage.config.digest"];
    runtimeImageIdentitiesValid = runtimeImageIdentitiesValid && podRecords.every((record) =>
      runtimeImageMatches(record.imageId, expectedImageDigest, configDigest));
    check(runtimeImageIdentitiesValid,
      `running image IDs do not match the receipt manifest/config digest for their runtime representation: ${imageDigests.join(",")}`);
  }
  const nodes = await Promise.all(podRecords.map((record) => {
    if (typeof record.nodeName !== "string" || record.nodeName === "") {
      throw new Error(`${record.pod}: cannot read a node without spec.nodeName`);
    }
    return readNode(config, record.nodeName);
  }));
  const nodeRecords = nodes.map((node, index) => {
    const record = podRecords[index];
    const info = node.status?.nodeInfo ?? {};
    const labels = node.metadata?.labels ?? {};
    const architecture = info.architecture ?? labels["kubernetes.io/arch"];
    const operatingSystem = info.operatingSystem ?? labels["kubernetes.io/os"];
    check(operatingSystem === "linux" && architecture === "amd64",
      `${record.pod}: node ${record.nodeName} is not Linux x86_64 (os=${operatingSystem}, arch=${architecture})`);
    return {
      nodeName: record.nodeName,
      architecture,
      operatingSystem,
      kernelVersion: info.kernelVersion ?? null,
      kubeletVersion: info.kubeletVersion ?? null,
      containerRuntimeVersion: info.containerRuntimeVersion ?? null
    };
  });
  check(new Set(podRecords.map((record) => record.nodeName)).size === 3,
    "the three opendb pods do not occupy three distinct Kubernetes nodes");

  let statuses = [];
  try {
    statuses = await withStatusTunnels(config, async (tunnels) => await Promise.all(tunnels.map(readStatus)));
  } catch (error) {
    errors.push(`status collection failed: ${formatError(error)}`);
  }
  const statusRecords = statuses.map((status, index) => {
    const pod = config.pods[index];
    const tls = status?.peerTls;
    const forwarding = status?.forwarding;
    check(tls?.mode === "strict" && tls?.enforced === true && tls?.fleetState === "confirmed",
      `${pod}: peer TLS is not strict/enforced/confirmed`);
    check(Number.isSafeInteger(tls?.processGeneration) && tls.processGeneration >= 0,
      `${pod}: peerTls.processGeneration is not a nonnegative safe integer`);
    check(tls?.latchError === null, `${pod}: peerTls.latchError is not null`);
    check(status?.snapshotCluster?.latchError === null, `${pod}: snapshotCluster.latchError is not null`);
    check(status?.snapshot !== undefined && status?.snapshotCluster !== undefined,
      `${pod}: snapshot status blocks are absent`);
    check(status?.snapshot?.buildFailures === 0, `${pod}: snapshot.buildFailures is not zero`);
    check(Array.isArray(status?.raft?.voters) && [...status.raft.voters].sort((a, b) => a - b).join(",") === "0,1,2",
      `${pod}: raft voters are not exactly [0,1,2]`);
    check(Number.isSafeInteger(status?.raft?.lastAppliedIndex) && status.raft.lastAppliedIndex >= 0,
      `${pod}: raft.lastAppliedIndex is not a nonnegative safe integer`);
    check(typeof status?.raft?.membershipLogId === "string" && status.raft.membershipLogId !== "",
      `${pod}: raft.membershipLogId is absent`);
    if (requireArmed) {
      check(forwarding?.enabled === true && forwarding?.ingressListening === true,
        `${pod}: forwarding is not enabled with a listening ingress`);
      check(forwarding?.lastError === null, `${pod}: forwarding.lastError is not null`);
      check(forwarding?.origin?.outcomeUnknown === 0, `${pod}: forwarding.origin.outcomeUnknown is not zero`);
    }
    return {
      pod,
      leaderId: status?.raft?.leaderId ?? null,
      processGeneration: tls?.processGeneration ?? null,
      outcomeUnknown: forwarding?.origin?.outcomeUnknown ?? null,
      rejectedSuspend: forwarding?.leader?.rejectedSuspend ?? null,
      origin: forwarding?.origin ?? null,
      leader: forwarding?.leader ?? null,
      snapshot: status?.snapshot ?? null,
      snapshotCluster: status?.snapshotCluster ?? null,
      raft: status?.raft ?? null
    };
  });
  const leaders = new Set(statusRecords.map((record) => record.leaderId));
  check(leaders.size === 1 && !leaders.has(null), `voters do not agree on one leader: ${[...leaders].join(",")}`);
  check([...leaders].every((leader) => Number.isInteger(leader) && leader >= 0 && leader <= 2),
    `agreed leader is not one of voters [0,1,2]: ${[...leaders].join(",")}`);

  const identity = {
    schema: 1,
    command: config.command,
    runId: config.runId,
    context: config.context,
    namespace: config.namespace,
    sourceSha: config.sourceSha,
    worktreeClean: true,
    isolationAttestation: config.isolationAttestation,
    expectedImageDigest,
    actualImageDigest,
    runtimeImageIdentitiesValid,
    imageReceipt: config.imageReceipt,
    imageReceiptSha256: imageReceipt?.sha256 ?? null,
    imageVerificationBundleSha256: imageReceipt?.verificationBundleSha256 ?? null,
    imageBundleFileSha256: imageReceipt?.bundleFileSha256 ?? null,
    topologyEvidence: config.topologyEvidence,
    probeBuildReceipt: config.probeBuildReceipt,
    toolchainImage: config.toolchainImage,
    toolchainImageId: config.toolchainImageId,
    toolchainImageError: config.toolchainImageError,
    probeImage: config.probeImage,
    capturedAt: new Date().toISOString(),
    writeDeadlineMs: podRecords[0]?.writeDeadlineMs ?? null,
    byteThreshold: podRecords[0]?.byteThreshold ?? DEFAULT_BYTE_THRESHOLD,
    walSuffixBoundBytes: (podRecords[0]?.byteThreshold ?? DEFAULT_BYTE_THRESHOLD) * 2n,
    pods: podRecords.map((record, index) => ({ ...record, node: nodeRecords[index], status: statusRecords[index] })),
    errors
  };
  check(config.toolchainImageId !== null && /^sha256:[0-9a-f]{64}$/.test(config.toolchainImageId),
    "the pinned toolchain image ID could not be recorded");
  if (requireArmed && config.probeImage !== null) {
    check(/@sha256:[0-9a-f]{64}$/.test(config.probeImage), "H6_PROBE_IMAGE must be pinned by sha256 digest");
  }
  const preflightPath = join(config.runDir, artifactName);
  let previousPreflightAnchored = false;
  if (existsSync(preflightPath)) {
    const previous = JSON.parse(readFileSync(preflightPath, "utf8"));
    if (previous.runId === config.runId) {
      check(previous.sourceSha === config.sourceSha, "source SHA changed within one H6 run ID");
      check(previous.actualImageDigest === actualImageDigest, "product image digest changed within one H6 run ID");
      previousPreflightAnchored = true;
    }
  }
  identity.previousPreflightAnchored = previousPreflightAnchored;
  identity.errors = errors;
  writeJson(preflightPath, identity);
  if (errors.length > 0) {
    throw new Error(`H6 preflight refused ${errors.length} check(s); see ${preflightPath}: ${errors.join("; ")}`);
  }
  return identity;
}

export function assertStableIdentity(before, after) {
  const identityFields = [
    "runId", "context", "namespace", "sourceSha", "expectedImageDigest", "actualImageDigest",
    "runtimeImageIdentitiesValid", "imageReceiptSha256", "imageVerificationBundleSha256",
    "probeImage", "toolchainImageId"
  ];
  for (const field of identityFields) {
    if (before?.[field] !== after?.[field]) {
      throw new Error(`H6 identity changed during collection: ${field}: ${before?.[field]} -> ${after?.[field]}`);
    }
  }
  if (jsonText(before?.imageBundleFileSha256) !== jsonText(after?.imageBundleFileSha256)) {
    throw new Error("H6 identity changed during collection: one or more authoritative bundle file hashes changed");
  }
  if (!Array.isArray(before?.pods) || !Array.isArray(after?.pods) || before.pods.length !== after.pods.length) {
    throw new Error("H6 pod identity list changed during collection");
  }
  for (let index = 0; index < before.pods.length; index++) {
    const initial = before.pods[index];
    const final = after.pods[index];
    const fields = ["pod", "uid", "nodeName", "image", "imageId", "containerId"];
    for (const field of fields) {
      if (initial?.[field] !== final?.[field]) {
        throw new Error(`H6 pod identity changed during collection: ${initial?.pod} ${field}: ${initial?.[field]} -> ${final?.[field]}`);
      }
    }
    if (initial?.status?.processGeneration !== final?.status?.processGeneration ||
        initial?.node?.kernelVersion !== final?.node?.kernelVersion ||
        initial?.status?.raft?.membershipLogId !== final?.status?.raft?.membershipLogId) {
      throw new Error(`H6 process, kernel or membership generation changed during collection on ${initial?.pod}`);
    }
  }
}

export async function provisionCredentials(config) {
  const run = preparePgwireRun({ label: `h6-${config.runId}` });
  const completed = [];
  let verified = false;
  try {
    const verifier = await kubectl(config, [
      "create", "secret", "generic", config.verifierSecret,
      "-n", config.namespace,
      `--from-file=verifiers.json=${run.verifierFile}`,
      "--dry-run=client", "-o", "json"
    ], { sensitive: true });
    await kubectlInput(config, ["apply", "-f", "-"], verifier, { sensitive: true });
    completed.push(`applied ${config.verifierSecret}`);
    const client = await kubectl(config, [
      "create", "secret", "generic", config.pgwireSecret,
      "-n", config.namespace,
      `--from-literal=user=${run.user}`,
      `--from-file=password=${run.passwordFile}`,
      "--dry-run=client", "-o", "json"
    ], { sensitive: true });
    await kubectlInput(config, ["apply", "-f", "-"], client, { sensitive: true });
    completed.push(`applied ${config.pgwireSecret}`);

    const verifierReadback = JSON.parse(await kubectl(config, [
      "-n", config.namespace, "get", "secret", config.verifierSecret, "-o", "json"
    ], { sensitive: true }));
    const clientReadback = JSON.parse(await kubectl(config, [
      "-n", config.namespace, "get", "secret", config.pgwireSecret, "-o", "json"
    ], { sensitive: true }));
    const verifierBytes = Buffer.from(verifierReadback.data?.["verifiers.json"] ?? "", "base64").toString("utf8");
    const user = Buffer.from(clientReadback.data?.user ?? "", "base64").toString("utf8");
    const password = Buffer.from(clientReadback.data?.password ?? "", "base64").toString("utf8");
    if (verifierBytes !== readFileSync(run.verifierFile, "utf8") || user !== run.user || password !== run.password) {
      throw new Error("pgwire Secret readback does not match the generated credential pair");
    }
    verified = true;
    const result = {
      schema: 1,
      status: "provisioned-restart-required",
      runId: config.runId,
      sourceSha: config.sourceSha,
      appliedAt: new Date().toISOString(),
      verifierSecret: config.verifierSecret,
      clientSecret: config.pgwireSecret,
      user: run.user,
      completed,
      verifiedReadback: true,
      restartRequired: true,
      passwordRecorded: false,
      recoveryDirectoryRetained: false
    };
    writeJson(join(config.runDir, "provision.json"), result);
    return result;
  } catch (error) {
    // preparePgwireRun registered this same cleanup on exit; unregister it to retain recovery bytes.
    process.removeListener("exit", run.cleanup);
    writeJson(join(config.runDir, "provision.json"), {
      schema: 1,
      status: "failed-recovery-retained",
      runId: config.runId,
      sourceSha: config.sourceSha,
      completed,
      error: formatError(error),
      recoveryDirectory: run.directory,
      recoveryDirectoryRetained: true,
      warning: "Owner-only recovery material remains. Do not publish it; recover or securely delete it after repair."
    });
    throw error;
  } finally {
    if (verified) run.cleanup();
  }
}

export async function readClientCredentials(config) {
  const secret = JSON.parse(await kubectl(config, [
    "-n", config.namespace, "get", "secret", config.pgwireSecret, "-o", "json"
  ], { sensitive: true }));
  const user = Buffer.from(secret.data?.user ?? "", "base64").toString("utf8");
  const password = Buffer.from(secret.data?.password ?? "", "base64").toString("utf8");
  if (user === "" || password === "") throw new Error(`${config.pgwireSecret} lacks user/password`);
  return { user, password };
}

export async function recordOwnerAction(config) {
  if (!["host-suspend", "hypervisor-pause"].includes(config.eventKind)) {
    throw new Error("H6_EVENT_KIND must be host-suspend or hypervisor-pause");
  }
  const timestampMs = (value, label) => {
    const milliseconds = Date.parse(value);
    if (!Number.isFinite(milliseconds) || new Date(milliseconds).toISOString() !== value) {
      throw new Error(`${label} must be a canonical ISO UTC timestamp with milliseconds`);
    }
    return milliseconds;
  };
  const readJson = (path) => JSON.parse(readFileSync(path, "utf8"));
  const readJsonLines = (path) => readFileSync(path, "utf8").split("\n")
    .filter((line) => line.length > 0).map((line) => JSON.parse(line));
  const startedAt = requiredEnv("H6_EVENT_STARTED_AT");
  const endedAt = requiredEnv("H6_EVENT_ENDED_AT");
  const evidence = requiredEnv("H6_EVENT_EVIDENCE");
  const eventCommand = requiredEnv("H6_EVENT_COMMAND");
  const startedMs = timestampMs(startedAt, "H6_EVENT_STARTED_AT");
  const endedMs = timestampMs(endedAt, "H6_EVENT_ENDED_AT");
  const preflight = readJson(join(config.runDir, "preflight.json"));
  if (preflight.runId !== config.runId || preflight.sourceSha !== config.sourceSha ||
      preflight.context !== config.context || preflight.namespace !== config.namespace ||
      preflight.worktreeClean !== true || preflight.isolationAttestation !== "one-writer-one-heavy-trial" ||
      !Array.isArray(preflight.errors) || preflight.errors.length !== 0 ||
      preflight.runtimeImageIdentitiesValid !== true ||
      !/^[0-9a-f]{64}$/.test(preflight.imageReceiptSha256 ?? "") ||
      !/^[0-9a-f]{64}$/.test(preflight.imageVerificationBundleSha256 ?? "")) {
    throw new Error("preflight.json does not match this run, source, context, namespace and verified image receipt");
  }
  const writeDeadlineMs = preflight.writeDeadlineMs;
  if (!Number.isSafeInteger(writeDeadlineMs) || writeDeadlineMs <= 0) {
    throw new Error("preflight.json has no valid write deadline");
  }
  const durationMs = endedMs - startedMs;
  if (durationMs <= writeDeadlineMs) {
    throw new Error(`owner event duration ${durationMs}ms must be longer than the write deadline ${writeDeadlineMs}ms`);
  }

  const watch = readJson(join(config.runDir, "suspend-watch", "result.json"));
  const ready = readJson(join(config.runDir, "suspend-watch", "ready.json"));
  if (watch.runId !== config.runId || watch.sourceSha !== config.sourceSha ||
      watch.eventKind !== config.eventKind || watch.status !== "recorded-not-a-pass" || watch.pass !== false ||
      typeof watch.generation !== "string" || watch.generation === "" ||
      ready.runId !== config.runId || ready.sourceSha !== config.sourceSha ||
      ready.eventKind !== config.eventKind || ready.generation !== watch.generation ||
      ready.status !== "ready-for-owner-event" || ready.pass !== false ||
      !Array.isArray(watch.components) || watch.components.length !== 2) {
    throw new Error("suspend-watch result/ready artifacts do not match this run, source and event kind");
  }
  const componentResults = {};
  for (const component of watch.components) {
    if (!["clock", "soak"].includes(component.component) || component.collectorStatus !== "fulfilled" ||
        component.evidenceStatus !== "recorded-not-a-pass" || component.pass !== false || component.error !== null ||
        component.result?.runId !== config.runId || component.result?.sourceSha !== config.sourceSha ||
        component.result?.watch !== true || component.result?.status !== "recorded-not-a-pass" ||
        component.result?.pass !== false || component.result?.error !== null || component.result?.cleanupError !== null) {
      throw new Error(`suspend-watch component ${component.component} is not a successful diagnostic recording`);
    }
    const started = timestampMs(component.result.collectionStartedAt, `${component.component} collectionStartedAt`);
    const ended = timestampMs(component.result.collectionEndedAt, `${component.component} collectionEndedAt`);
    if (started >= ended || startedMs - started < 60000 || ended - endedMs < 60000) {
      throw new Error(`${component.component} does not cover the owner event with 60 s margins on both sides`);
    }
    if (component.component === "clock" && (component.result.resourceMayRemain !== false ||
        typeof component.result.coverageValid !== "boolean" || component.result.coverage === null ||
        typeof component.result.coverage !== "object" || component.result.coverageMaxGapSec !== 10)) {
      throw new Error("clock probe resources or raw coverage evidence are incomplete; owner verdict is refused");
    }
    componentResults[component.component] = { started, ended, result: component.result };
  }
  if (Object.keys(componentResults).sort().join(",") !== "clock,soak") {
    throw new Error("suspend-watch needs exactly one clock and one soak component");
  }
  const readyMs = timestampMs(ready.readyAt, "suspend-watch readyAt");
  if (startedMs - readyMs < 60000 || ready.components?.clock?.active !== true || ready.components?.soak?.active !== true) {
    throw new Error("owner event does not follow the active two-component ready barrier by at least 60 s");
  }
  const lifecycle = readJsonLines(join(config.runDir, "suspend-watch", "lifecycle.jsonl"));
  const barriers = lifecycle.filter((entry) => entry.event === "barrier-ready" && entry.generation === watch.generation);
  if (barriers.length !== 1) throw new Error("suspend-watch lifecycle has no unique matching ready barrier");
  for (const entry of lifecycle.filter((item) => item.event === "component-ended" && item.generation === watch.generation)) {
    if (timestampMs(entry.at, "component-ended lifecycle timestamp") < endedMs) {
      throw new Error(`${entry.component} ended before the owner event completed`);
    }
  }

  const currentIdentity = await inspectCluster(config, {
    requireArmed: true,
    artifactName: "owner-action/preflight.json"
  });
  if (currentIdentity.imageReceiptSha256 !== preflight.imageReceiptSha256 ||
      currentIdentity.imageVerificationBundleSha256 !== preflight.imageVerificationBundleSha256 ||
      jsonText(currentIdentity.imageBundleFileSha256) !== jsonText(preflight.imageBundleFileSha256)) {
    throw new Error("the authoritative H6 image verification bundle changed after the initial preflight");
  }
  for (const [name, component] of Object.entries(componentResults)) {
    const expectedPath = join(config.runDir, `${name}-watch`, "final-preflight.json");
    if (component.result.artifacts?.finalPreflight !== expectedPath) {
      throw new Error(`${name} final preflight path does not match this run`);
    }
    assertStableIdentity(readJson(expectedPath), currentIdentity);
  }
  const clockArtifacts = componentResults.clock.result.artifacts ?? {};
  const expectedProbeArtifact = join(config.runDir, "clock-watch", "probe-receipt.json");
  const expectedTopologyArtifact = join(config.runDir, "clock-watch", "topology-receipt.json");
  if (clockArtifacts.probeReceipt !== expectedProbeArtifact || clockArtifacts.topologyReceipt !== expectedTopologyArtifact ||
      typeof config.probeBuildReceipt !== "string" || typeof config.topologyEvidence !== "string") {
    throw new Error("clock receipt artifact paths or owner-action receipt inputs are missing");
  }
  const probeArtifact = readJson(expectedProbeArtifact);
  const topologyArtifact = readJson(expectedTopologyArtifact);
  const h6Root = realpathSync(join(repoRoot, "tmp", "peer-tls-lab", "h6"));
  const currentProbePath = join(h6Root, "probe-build-receipt.json");
  const currentTopologyPath = join(config.runDir, "topology-evidence.json");
  if (realpathSync(config.probeBuildReceipt) !== currentProbePath ||
      realpathSync(config.topologyEvidence) !== currentTopologyPath) {
    throw new Error("owner-action probe or topology input path differs from the collected run");
  }
  const currentProbeSha256 = sha256(readFileSync(currentProbePath));
  const currentLocalInspectSha256 = sha256(readFileSync(join(h6Root, "probe-image-inspect.json")));
  const currentDistributedInspectSha256 = sha256(readFileSync(join(h6Root, "probe-distributed-inspect.json")));
  const currentTopologySha256 = sha256(readFileSync(currentTopologyPath));
  const currentProbeSourceSha256 = sha256(readFileSync(join(repoRoot, "tools", "peer-tls-lab", "h6-clock-probe.c")));
  if (currentProbeSha256 !== probeArtifact.receiptSha256 ||
      currentLocalInspectSha256 !== probeArtifact.localInspectSha256 ||
      currentDistributedInspectSha256 !== probeArtifact.distributedInspectSha256 ||
      currentTopologySha256 !== topologyArtifact.sha256 ||
      currentProbeSourceSha256 !== probeArtifact.receipt?.probeSourceSha256 ||
      probeArtifact.receipt?.probeImage !== config.probeImage ||
      componentResults.clock.result.probeImage !== config.probeImage) {
    throw new Error("probe, distributed inspect, C source or topology trust input changed before owner verdict");
  }
  const trustRevalidation = {
    preflight: join(config.runDir, "owner-action", "preflight.json"),
    imageVerificationBundleSha256: currentIdentity.imageVerificationBundleSha256,
    imageBundleFileSha256: currentIdentity.imageBundleFileSha256,
    probeReceiptSha256: currentProbeSha256,
    localInspectSha256: currentLocalInspectSha256,
    distributedInspectSha256: currentDistributedInspectSha256,
    topologySha256: currentTopologySha256,
    probeSourceSha256: currentProbeSourceSha256
  };

  const summary = watch.detectionSummary;
  const baseline = summary?.rejectedSuspendBaseline;
  const final = summary?.rejectedSuspendFinal;
  const delta = summary?.rejectedSuspendDelta;
  const counterMapsValid = [baseline, final, delta].every((map) => map !== null && typeof map === "object" &&
    config.pods.every((pod) => Number.isSafeInteger(map[pod]) && map[pod] >= 0));
  if (!counterMapsValid || config.pods.some((pod) => delta[pod] !== final[pod] - baseline[pod]) ||
      jsonText(summary.rejectedSuspendBaseline) !== jsonText(componentResults.soak.result.baselineRejectedSuspend) ||
      jsonText(summary.rejectedSuspendFinal) !== jsonText(componentResults.soak.result.finalRejectedSuspend) ||
      jsonText(summary.rejectedSuspendDelta) !== jsonText(componentResults.soak.result.rejectedSuspendDelta)) {
    throw new Error("rejectedSuspend baseline/final/delta artifacts are missing or inconsistent");
  }
  const soakResult = componentResults.soak.result;
  const originReconciliation = soakResult.finalOriginReconciliation;
  const originFields = ["attempted", "committed", "rejected", "notSent", "outcomeUnknown"];
  const reconciliationValid = originReconciliation !== null && typeof originReconciliation === "object" &&
    config.pods.every((pod) => {
      const entry = originReconciliation[pod];
      if (entry === null || typeof entry !== "object") return false;
      const maps = [entry.initial, entry.attributedDelta, entry.expectedFinal, entry.actualFinal, entry.actualDelta];
      if (maps.some((map) => map === null || typeof map !== "object" || originFields.some((field) =>
        !Number.isSafeInteger(map[field]) || map[field] < 0)) ||
          entry.unattributedDelta === null || typeof entry.unattributedDelta !== "object" ||
          originFields.some((field) => !Number.isSafeInteger(entry.unattributedDelta[field]))) return false;
      for (const field of originFields) {
        if (entry.expectedFinal[field] !== entry.initial[field] + entry.attributedDelta[field] ||
            entry.actualDelta[field] !== entry.actualFinal[field] - entry.initial[field] ||
            entry.unattributedDelta[field] !== entry.actualFinal[field] - entry.expectedFinal[field] ||
            entry.actualFinal[field] !== soakResult.finalForwarding?.[pod]?.origin?.[field]) return false;
      }
      return entry.exact === originFields.every((field) => entry.unattributedDelta[field] === 0);
    });
  const recomputedFinalExact = reconciliationValid && config.pods.every((pod) => originReconciliation[pod].exact);
  if (typeof soakResult.finalOriginExact !== "boolean" || !reconciliationValid ||
      soakResult.finalOriginExact !== recomputedFinalExact ||
      summary.finalOriginExact !== soakResult.finalOriginExact ||
      jsonText(summary.finalOriginReconciliation) !== jsonText(originReconciliation) ||
      summary.electionEvidenceLimit !== soakResult.electionEvidenceLimit ||
      typeof soakResult.electionEvidenceLimit !== "string") {
    throw new Error("final origin reconciliation or the Raft election evidence limit is missing/inconsistent");
  }
  if (summary.clockCoverageValid !== componentResults.clock.result.coverageValid ||
      jsonText(summary.clockCoverage) !== jsonText(componentResults.clock.result.coverage)) {
    throw new Error("suspend-watch clock coverage summary does not match the clock result");
  }

  const detectionEndMs = endedMs + 60000;
  const correlationToleranceMs = Math.max(5000, writeDeadlineMs);
  if (detectionEndMs > componentResults.clock.ended || detectionEndMs > componentResults.soak.ended) {
    throw new Error("owner event lacks the bounded 60 s post-event detection window");
  }
  const offsetEvents = (summary.offsetEvents ?? []).filter((event) =>
    Number.isFinite(event.collectorRealtimeMs) && event.collectorRealtimeMs >= startedMs &&
    event.collectorRealtimeMs <= detectionEndMs);
  const suspendReplies = (summary.suspendReplies ?? []).filter((reply) => {
    const replyStarted = timestampMs(reply.startedAt, "suspend reply startedAt");
    const replyEnded = timestampMs(reply.finishedAt, "suspend reply finishedAt");
    if (replyEnded < replyStarted) throw new Error("suspend reply finishedAt precedes startedAt");
    return replyStarted <= detectionEndMs && replyEnded >= startedMs;
  });
  const statusSamples = readJsonLines(join(config.runDir, "soak-watch", "status.jsonl"));
  const counterBrackets = [];
  for (const pod of config.pods) {
    const samples = statusSamples.map((sample) => {
      const value = sample.statuses?.[pod]?.forwarding?.leader?.rejectedSuspend;
      if (!Number.isSafeInteger(value) || value < 0) {
        throw new Error(`${pod}: rejectedSuspend is missing or invalid in a raw status sample`);
      }
      const receivedAt = sample.statusTimings?.[pod]?.receivedAt;
      if (typeof receivedAt !== "string" || !/^\d+$/.test(String(sample.statusTimings?.[pod]?.receivedMonotonicNs))) {
        throw new Error(`${pod}: independent status receipt timestamps are absent in a raw status sample`);
      }
      return {
        at: receivedAt,
        milliseconds: timestampMs(receivedAt, "soak per-pod status receivedAt"),
        receivedMonotonicNs: sample.statusTimings[pod].receivedMonotonicNs,
        value
      };
    }).sort((left, right) => left.milliseconds - right.milliseconds);
    for (let index = 1; index < samples.length; index++) {
      const previous = samples[index - 1];
      const current = samples[index];
      const increase = current.value - previous.value;
      if (increase < 0) throw new Error(`${pod}: rejectedSuspend reset in raw status samples`);
      if (increase > 0 && previous.milliseconds <= detectionEndMs && current.milliseconds >= startedMs) {
        counterBrackets.push({
          pod,
          previousAt: previous.at,
          currentAt: current.at,
          previousValue: previous.value,
          currentValue: current.value,
          increase,
          proofLimit: "the increase is bracketed around the event; owner must correlate the exact cause from raw artifacts"
        });
      }
    }
  }
  const productIntervals = [
    ...suspendReplies.map((reply) => ({
      type: "suspend-reply",
      startedMs: timestampMs(reply.startedAt, "suspend reply startedAt"),
      endedMs: timestampMs(reply.finishedAt, "suspend reply finishedAt"),
      evidence: reply
    })),
    ...counterBrackets.map((bracket) => ({
      type: "rejected-suspend-bracket",
      startedMs: timestampMs(bracket.previousAt, "counter bracket previousAt"),
      endedMs: timestampMs(bracket.currentAt, "counter bracket currentAt"),
      evidence: bracket
    }))
  ];
  const corroboratedPairs = [];
  const rejectedCorrelations = [];
  const topologyByPod = new Map((topologyArtifact.receipt?.nodes ?? []).map((node) => [node.pod, node]));
  const identityByPod = new Map(currentIdentity.pods.map((pod) => [pod.pod, pod]));
  for (const event of offsetEvents) {
    for (const signal of productIntervals) {
      const temporalOverlap = signal.startedMs <= event.collectorRealtimeMs + correlationToleranceMs &&
        signal.endedMs >= event.collectorRealtimeMs - correlationToleranceMs;
      if (!temporalOverlap) continue;
      const productPod = signal.type === "suspend-reply" ? signal.evidence.targetPod : signal.evidence.pod;
      const eventTopology = topologyByPod.get(event.pod);
      const productTopology = topologyByPod.get(productPod);
      const currentPod = identityByPod.get(productPod);
      const sameIdentity = event.pod === productPod && eventTopology !== undefined &&
        productTopology !== undefined && currentPod !== undefined &&
        event.node === eventTopology.nodeName && event.bootId === eventTopology.bootId &&
        productTopology.nodeName === eventTopology.nodeName && productTopology.bootId === eventTopology.bootId &&
        currentPod.nodeName === eventTopology.nodeName;
      const pair = {
        offsetPod: event.pod,
        offsetProbePod: event.probePod ?? null,
        offsetNode: event.node,
        offsetBootId: event.bootId ?? null,
        productPod,
        offsetSeq: event.seq,
        offsetAt: new Date(event.collectorRealtimeMs).toISOString(),
        productType: signal.type,
        productStartedAt: new Date(signal.startedMs).toISOString(),
        productEndedAt: new Date(signal.endedMs).toISOString(),
        evidence: signal.evidence
      };
      if (sameIdentity) {
        corroboratedPairs.push(pair);
      } else {
        rejectedCorrelations.push({ ...pair, reason: "temporal overlap without matching pod/node/boot identity" });
      }
    }
  }
  const clockResult = componentResults.clock.result;
  const coverageBoundaryNs = (value, label) => {
    if (typeof value !== "string" || !/^\d+$/.test(value)) throw new Error(`${label} is not an unsigned monotonic timestamp`);
    return BigInt(value);
  };
  const coverageStartedNs = coverageBoundaryNs(clockResult.collectionStartedNs, "clock collectionStartedNs");
  const coverageEndedNs = coverageBoundaryNs(clockResult.collectionEndedNs, "clock collectionEndedNs");
  const rawClockCoverage = {};
  const rawClockRecords = {};
  for (const pod of config.pods) {
    const records = readJsonLines(join(config.runDir, "clock-watch", `samples-${pod}.jsonl`)).map((record) => {
      if (typeof record?.collectorMonotonicNs !== "string" || !/^\d+$/.test(record.collectorMonotonicNs) ||
          !Number.isFinite(record?.collectorRealtimeMs)) {
        throw new Error(`${pod}: invalid raw clock sample receipt`);
      }
      return {
        collectorNs: BigInt(record.collectorMonotonicNs),
        collectorRealtimeMs: record.collectorRealtimeMs,
        sample: record.sample
      };
    });
    rawClockRecords[pod] = records;
    const windowRecords = records.filter((record) =>
      record.collectorNs >= coverageStartedNs && record.collectorNs <= coverageEndedNs);
    const coverage = {
      ...evaluateClockCoverage(records, {
        startedNs: coverageStartedNs,
        endedNs: coverageEndedNs,
        startedAt: clockResult.collectionStartedAt,
        endedAt: clockResult.collectionEndedAt
      }),
      firstSequence: windowRecords[0]?.sample?.seq ?? null,
      lastSequence: windowRecords.at(-1)?.sample?.seq ?? null
    };
    if (jsonText(coverage) !== jsonText(clockResult.coverage?.[pod])) {
      throw new Error(`${pod}: raw clock coverage does not match the watch result`);
    }
    rawClockCoverage[pod] = coverage;
  }
  const clockCoverage = Object.fromEntries(config.pods.map((pod) => {
    const coverage = rawClockCoverage[pod];
    const records = rawClockRecords[pod];
    const preEventBracket = records.some((record) =>
      record.collectorRealtimeMs <= startedMs && record.collectorRealtimeMs >= startedMs - 10000);
    const postEventBracket = records.some((record) =>
      record.collectorRealtimeMs >= detectionEndMs && record.collectorRealtimeMs <= detectionEndMs + 10000);
    const eventWindowSample = records.some((record) =>
      record.collectorRealtimeMs >= startedMs && record.collectorRealtimeMs <= detectionEndMs);
    const gaps = coverage.gaps.map((gap) => {
      const gapStartedMs = timestampMs(gap.startedAt, "clock coverage gap startedAt");
      const gapEndedMs = timestampMs(gap.endedAt, "clock coverage gap endedAt");
      const wallIntervalValid = gapEndedMs >= gapStartedMs;
      return {
        ...gap,
        wallIntervalValid,
        overlapsOwnerEvent: wallIntervalValid && gapStartedMs <= detectionEndMs && gapEndedMs >= startedMs
      };
    });
    const unexplainedGaps = gaps.filter((gap) => !gap.overlapsOwnerEvent);
    const detectionWindowGapCount = gaps.filter((gap) => gap.overlapsOwnerEvent).length;
    const continuousDetectionCoverage = eventWindowSample && detectionWindowGapCount === 0;
    const lastSampleMs = coverage.lastCollectorRealtimeMs;
    const postEventFresh = Number.isFinite(lastSampleMs) && lastSampleMs >= detectionEndMs - 10000 &&
      lastSampleMs <= componentResults.clock.ended && componentResults.clock.ended - lastSampleMs <= 10000;
    const validForVerdict = coverage.sampleCount > 0 && coverage.wallMonotonic &&
      unexplainedGaps.length === 0 && preEventBracket && postEventBracket && postEventFresh;
    return [pod, {
      ...coverage,
      gaps,
      unexplainedGaps,
      preEventBracket,
      postEventBracket,
      eventWindowSample,
      detectionWindowGapCount,
      continuousDetectionCoverage,
      postEventFresh,
      validForVerdict
    }];
  }));
  const clockCoverageValidForVerdict = Object.values(clockCoverage).every((entry) => entry.validForVerdict);
  const productSignal = productIntervals.length > 0;
  const anySignal = offsetEvents.length > 0 || productSignal;
  const k10Decision = process.env.H6_K10_DECISION ?? null;
  if (k10Decision !== null && k10Decision.trim() === "") throw new Error("H6_K10_DECISION must not be empty");
  const detectionVerdict = requiredEnv("H6_OWNER_DETECTION_VERDICT");
  if (!["detected", "not-detected"].includes(detectionVerdict)) {
    throw new Error("H6_OWNER_DETECTION_VERDICT must be detected or not-detected");
  }
  const verdictEvidence = requiredEnv("H6_OWNER_VERDICT_EVIDENCE");
  if (config.eventKind === "hypervisor-pause" && detectionVerdict === "not-detected" && k10Decision === null) {
    throw new Error("a not-detected hypervisor pause requires H6_K10_DECISION before the gate");
  }
  const notDetectedCoverageValid = clockCoverageValidForVerdict &&
    Object.values(clockCoverage).every((entry) => entry.continuousDetectionCoverage);
  const verdictCoverageValid = detectionVerdict === "not-detected"
    ? notDetectedCoverageValid
    : clockCoverageValidForVerdict;
  const contradictory = !verdictCoverageValid || (detectionVerdict === "not-detected"
    ? anySignal
    : config.eventKind === "host-suspend"
      ? corroboratedPairs.length === 0
      : !productSignal);
  const result = {
    schema: 1,
    status: contradictory ? "fail" : "owner-verdict-recorded-not-a-pass",
    pass: false,
    runId: config.runId,
    sourceSha: config.sourceSha,
    context: config.context,
    namespace: config.namespace,
    eventKind: config.eventKind,
    generation: watch.generation,
    detectionVerdict,
    verdictEvidence,
    contradictory,
    detectionWindow: {
      startedAt,
      endedAt: new Date(detectionEndMs).toISOString(),
      postEventMs: 60000,
      correlationToleranceMs
    },
    objectiveSignals: { offsetEvents, suspendReplies, counterBrackets, corroboratedPairs, rejectedCorrelations },
    clockCoverageValidForVerdict,
    notDetectedCoverageValid,
    verdictCoverageValid,
    clockCoverage,
    correlationIdentityRequirement: "A retained pair must match DB pod, Kubernetes node and kernel boot ID through the collected topology receipt; temporal proximity alone is rejected and preserved for owner review.",
    rejectedSuspend: { baseline, final, delta },
    collectionWindows: Object.fromEntries(Object.entries(componentResults).map(([name, value]) => [name, {
      startedAt: value.result.collectionStartedAt,
      endedAt: value.result.collectionEndedAt
    }])),
    startedAt,
    endedAt,
    durationMs,
    writeDeadlineMs,
    eventCommand,
    evidence,
    k10Decision,
    imageReceiptSha256: preflight.imageReceiptSha256,
    imageVerificationBundleSha256: preflight.imageVerificationBundleSha256,
    imageBundleFileSha256: preflight.imageBundleFileSha256,
    trustRevalidation,
    note: "Owner evidence and verdict are attestations, not independent proof. Counter increases are sample-bracketed, not per-write timestamps. This neither executes the event nor marks suspend, pause, K-10 or the gate as passed.",
    recordedAt: new Date().toISOString()
  };
  writeJson(join(config.runDir, "owner-action.json"), result);
  if (contradictory) throw new Error(`owner verdict ${detectionVerdict} contradicts the objective artifacts; see owner-action.json`);
  return result;
}

export async function stopDetached(config) {
  return await stopDetachedProcesses({
    runId: config.runId,
    runDir: config.runDir,
    publish: async (result) => writeJson(join(config.runDir, "stop.json"), result)
  });
}

export function authorizeStandaloneCleanup(config) {
  const activeLease = join(dirname(config.runDir), ".active.lock");
  const ownershipRecorded = ["clock-owner.json", "clock-owner-candidate.json", "clock-pod-owner.json"]
    .some((name) => existsSync(join(config.runDir, name)));
  if (!existsSync(activeLease)) {
    if (!ownershipRecorded) return { activeLeasePresent: false, verifiedDeadPid: null };
    const stop = JSON.parse(readFileSync(join(config.runDir, "stop.json"), "utf8"));
    if (!Array.isArray(stop?.stopped)) throw new Error("standalone cleanup requires a structured stop.json");
    const provenPids = [...new Set(stop.stopped.filter((entry) => entry?.exitConfirmed === true &&
      ["stopped", "stale-pid", "exited-without-signal"].includes(entry.status) &&
      Number.isSafeInteger(entry.pid) && entry.pid > 1).map((entry) => entry.pid))];
    if (provenPids.length !== 1) {
      throw new Error("standalone cleanup without a lease requires exactly one proven collector PID");
    }
    assertRecordedGroupExit({ runId: config.runId, runDir: config.runDir, pid: provenPids[0], allowLeaseAbsent: true });
    return { activeLeasePresent: false, verifiedDeadPid: provenPids[0] };
  }
  const stat = lstatSync(activeLease);
  if (stat.isSymbolicLink() || !stat.isDirectory()) {
    throw new Error(`refusing symlinked or non-directory active lease ${activeLease}`);
  }
  const readRequired = (name) => readFileSync(join(activeLease, name), "utf8").trim();
  const ownerRunId = readRequired("run-id");
  const mode = readRequired("mode");
  const pid = Number.parseInt(readRequired("pid"), 10);
  if (ownerRunId !== config.runId || !["clock-rate", "clock-watch", "suspend-watch"].includes(mode) ||
      !Number.isSafeInteger(pid) || pid <= 1) {
    throw new Error("standalone cleanup lease does not match this probe run; stop and owner recovery are required");
  }
  assertRecordedGroupExit({ runId: config.runId, runDir: config.runDir, pid });
  return { activeLeasePresent: true, verifiedDeadPid: pid };
}

export async function cleanupProbe(config) {
  const name = probeName(config);
  const ownerPath = join(config.runDir, "clock-owner.json");
  if (!existsSync(ownerPath)) throw new Error(`refusing probe cleanup without ${ownerPath}`);
  const owner = JSON.parse(readFileSync(ownerPath, "utf8"));
  if (owner.runId !== config.runId || owner.name !== name || owner.namespace !== config.namespace ||
      typeof owner.uid !== "string" || owner.uid === "") {
    throw new Error("probe cleanup ownership record does not match this run");
  }
  const podOwnerPath = join(config.runDir, "clock-pod-owner.json");
  const podOwner = existsSync(podOwnerPath) ? JSON.parse(readFileSync(podOwnerPath, "utf8")) : null;
  if (podOwner !== null && (podOwner.runId !== config.runId || podOwner.controllerUid !== owner.uid ||
      !Array.isArray(podOwner.pods) || podOwner.pods.some((pod) =>
        typeof pod?.name !== "string" || pod.name === "" || typeof pod?.uid !== "string" || pod.uid === "" ||
        typeof pod?.node !== "string" || pod.node === ""))) {
    throw new Error("probe pod ownership record does not match the DaemonSet owner");
  }
  const controlled = (pod) => (pod.metadata?.ownerReferences ?? []).some((reference) =>
    reference.kind === "DaemonSet" && reference.controller === true && reference.uid === owner.uid);
  const readPods = async () => {
    // A label-only read misses an owned pod whose run label changed. Select the union of the run
    // label and every recorded name/UID, then validate ownership before any delete.
    const items = (JSON.parse(await kubectl(config, [
      "-n", config.namespace, "get", "pods", "-o", "json"
    ]))).items ?? [];
    return items.filter((pod) => pod.metadata?.labels?.["h6-run"] === config.runId ||
      (podOwner?.pods ?? []).some((expected) => expected.name === pod.metadata?.name || expected.uid === pod.metadata?.uid));
  };
  const validatePods = (pods) => {
    for (const pod of pods) {
      if (pod.metadata?.labels?.["app.kubernetes.io/name"] !== "opendb-h6-clock" || !controlled(pod) ||
          typeof pod.metadata?.uid !== "string" || pod.metadata.uid === "") {
        throw new Error(`unexpected or foreign pod ${pod.metadata?.name} carries an H6 run label or recorded identity`);
      }
      if (podOwner !== null) {
        const expected = podOwner.pods.find((entry) => entry.name === pod.metadata?.name);
        if (expected === undefined || expected.uid !== pod.metadata.uid || expected.node !== pod.spec?.nodeName) {
          throw new Error(`probe pod ${pod.metadata?.name} differs from clock-pod-owner.json`);
        }
      }
    }
    if (podOwner !== null && pods.length > podOwner.pods.length) {
      throw new Error("probe pod count exceeds clock-pod-owner.json");
    }
  };
  const readDaemonSets = async () => (JSON.parse(await kubectl(config, [
    "-n", config.namespace, "get", "daemonset", "-o", "json"
  ]))).items ?? [];
  const validateDaemonSets = (entries) => {
    for (const entry of entries) {
      if (entry.metadata?.name === name || entry.metadata?.uid === owner.uid ||
          entry.metadata?.labels?.["h6-run"] === config.runId) {
        if (entry.metadata?.name !== name || entry.metadata?.uid !== owner.uid ||
            entry.metadata?.labels?.["h6-run"] !== config.runId ||
            entry.metadata?.labels?.["app.kubernetes.io/name"] !== "opendb-h6-clock") {
          throw new Error(`refusing DaemonSet cleanup: UID, name or labels differ for ${entry.metadata?.name}`);
        }
      }
    }
    return entries.find((entry) => entry.metadata?.name === name);
  };
  const deletePods = async (pods) => await Promise.all(pods.map(async (pod) => {
    const deletion = await deleteNamespacedResourceWithUid(config, "api/v1", "pods", "Pod",
      pod.metadata.name, pod.metadata.uid);
    return { pod: pod.metadata.name, uid: pod.metadata.uid, httpStatus: deletion.httpStatus };
  }));
  const waitForRemoval = async (timeoutMs) => {
    const deadline = process.hrtime.bigint() + BigInt(timeoutMs) * 1000000n;
    while (true) {
      const remaining = await readPods();
      validatePods(remaining);
      const remainingDaemonSet = validateDaemonSets(await readDaemonSets());
      if ((remaining.length === 0 && remainingDaemonSet === undefined) || process.hrtime.bigint() >= deadline) {
        return { remaining, remainingDaemonSet };
      }
      await delay(2000);
    }
  };

  const initialPods = await readPods();
  validatePods(initialPods);
  const current = validateDaemonSets(await readDaemonSets());
  let deleted = false;
  let deleteHttpStatus = null;
  const podDeletions = [];
  if (current !== undefined) {
    const deletion = await deleteNamespacedResourceWithUid(config, "apis/apps/v1", "daemonsets", "DaemonSet", name, owner.uid);
    deleteHttpStatus = deletion.httpStatus;
    deleted = true;
  } else if (initialPods.length > 0) {
    podDeletions.push(...await deletePods(initialPods));
  }
  let { remaining, remainingDaemonSet } = await waitForRemoval(60000);
  if (remaining.length > 0) {
    podDeletions.push(...await deletePods(remaining));
    ({ remaining, remainingDaemonSet } = await waitForRemoval(60000));
  } else if (remainingDaemonSet !== undefined) {
    ({ remaining, remainingDaemonSet } = await waitForRemoval(60000));
  }
  if (remaining.length > 0 || remainingDaemonSet !== undefined) {
    throw new Error(`probe resources remain after UID-preconditioned cleanup: pods=${remaining.map((pod) => pod.metadata?.name).join(",")} daemonset=${remainingDaemonSet?.metadata?.name ?? "none"}`);
  }
  const result = {
    schema: 1,
    runId: config.runId,
    deletedDaemonSet: deleted ? name : null,
    alreadyAbsent: !deleted,
    deleteHttpStatus,
    podDeletions,
    verifiedOwnerUid: owner.uid,
    verifiedPodUids: podOwner?.pods.map((pod) => pod.uid) ?? [],
    observedPodUids: initialPods.map((pod) => pod.metadata.uid),
    remainingProbePods: [],
    deletedAt: new Date().toISOString()
  };
  writeJson(join(config.runDir, "cleanup.json"), result);
  return result;
}

export function probeName(config) {
  return `h6-clock-${config.runId}`;
}
