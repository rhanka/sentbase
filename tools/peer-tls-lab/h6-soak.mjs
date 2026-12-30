import { existsSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { Client } from "pg";

import {
  appendJsonLine,
  assertStableIdentity,
  delay,
  formatError,
  inspectCluster,
  readClientCredentials,
  readPod,
  readStatus,
  sha256,
  startTunnel,
  writeJson
} from "./h6-common.mjs";

const MAX_STATUS_GAP_SEC = 60;
const FINAL_CONVERGENCE_TIMEOUT_MS = 120000;
const MAX_OVERALL_COMMIT_IDLE_SEC = 300;
const MAX_PATH_COMMIT_IDLE_SEC = 600;
const MIN_COVERAGE_SEGMENT_SEC = 60;

class NodeConnection {
  constructor(config, pod, credentials, queryTimeoutMs, identityGuard) {
    this.config = config;
    this.pod = pod;
    this.credentials = { user: credentials.user, password: credentials.password };
    this.queryTimeoutMs = queryTimeoutMs;
    this.identityGuard = identityGuard;
    this.health = null;
    this.pgTunnel = null;
    this.client = null;
    this.reconnects = 0;
  }

  async start() {
    this.health = await startTunnel(this.config, this.pod, 8080);
    try {
      await this.startPg();
    } catch (error) {
      await this.health.stop();
      this.health = null;
      throw error;
    }
  }

  async startPg() {
    this.pgTunnel = await startTunnel(this.config, this.pod, 5432);
    this.client = new Client({
      host: "127.0.0.1",
      port: this.pgTunnel.port,
      user: this.credentials.user,
      password: this.credentials.password,
      connectionTimeoutMillis: 5000,
      query_timeout: this.queryTimeoutMs
    });
    try {
      await this.client.connect();
    } catch (error) {
      await this.pgTunnel.stop();
      this.pgTunnel = null;
      this.client = null;
      throw error;
    }
  }

  async status() {
    try {
      return await readStatus(this.health);
    } catch (firstError) {
      await this.health.stop();
      this.health = await startTunnel(this.config, this.pod, 8080);
      this.reconnects++;
      try {
        await this.identityGuard();
        return await readStatus(this.health);
      } catch (secondError) {
        throw new Error(`${this.pod}: status failed twice: ${formatError(firstError)}; ${formatError(secondError)}`);
      }
    }
  }

  async query(sql) {
    if (this.client === null) throw new Error(`${this.pod}: pg client is not connected`);
    return await this.client.query({ text: sql, rowMode: "array" });
  }

  async reconnectPg() {
    if (this.client !== null) await this.client.end().catch(() => undefined);
    this.client = null;
    if (this.pgTunnel !== null) await this.pgTunnel.stop();
    this.pgTunnel = null;
    this.reconnects++;
    await this.startPg();
    await this.identityGuard();
  }

  async stop() {
    const errors = [];
    if (this.client !== null) {
      try {
        await this.client.end();
      } catch (error) {
        errors.push(error);
      }
    }
    this.client = null;
    const tunnels = await Promise.allSettled([this.health?.stop(), this.pgTunnel?.stop()]);
    for (const result of tunnels) {
      if (result.status === "rejected") errors.push(result.reason);
    }
    this.health = null;
    this.pgTunnel = null;
    if (errors.length > 0) throw errors[0];
  }
}

function agreedLeader(statuses, pods) {
  const leaders = statuses.map((status) => status?.raft?.leaderId ?? null);
  if (leaders.some((leader) => leader === null) || new Set(leaders).size !== 1) return null;
  const leader = leaders[0];
  return Number.isInteger(leader) && leader >= 0 && leader < pods.length ? leader : null;
}

const ORIGIN_COUNTERS = ["attempted", "committed", "rejected", "notSent", "outcomeUnknown"];

function origin(status) {
  const value = status?.forwarding?.origin;
  if (value === null || typeof value !== "object") throw new Error("forwarding.origin status is absent");
  for (const field of ORIGIN_COUNTERS) {
    if (!Number.isSafeInteger(value[field]) || value[field] < 0) {
      throw new Error(`forwarding.origin.${field} is not a nonnegative safe integer`);
    }
  }
  return value;
}

function unknown(status) {
  return origin(status).outcomeUnknown;
}

function rejectedSuspend(status) {
  const value = status?.forwarding?.leader?.rejectedSuspend;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error("forwarding.leader.rejectedSuspend is not a nonnegative safe integer");
  }
  return value;
}

function expectedOriginDelta(path) {
  return {
    attempted: path === "forwarded" ? 1 : 0,
    committed: path === "forwarded" ? 1 : 0,
    rejected: 0,
    notSent: 0,
    outcomeUnknown: 0
  };
}

function originDelta(before, after) {
  return Object.fromEntries(ORIGIN_COUNTERS.map((field) => [field, after[field] - before[field]]));
}

function exactOriginDelta(before, after, path) {
  const expected = expectedOriginDelta(path);
  const actual = originDelta(before, after);
  return ORIGIN_COUNTERS.every((field) => actual[field] === expected[field]);
}

function unexpectedOriginFields(before, after, path) {
  const expected = expectedOriginDelta(path);
  const actual = originDelta(before, after);
  return ORIGIN_COUNTERS.filter((field) => actual[field] < 0 || actual[field] > expected[field] ||
    (expected[field] === 0 && actual[field] !== 0));
}

function tableName(runId) {
  const cleaned = runId.replace(/-/g, "_").slice(0, 40);
  return `h6_soak_${cleaned}_${sha256(runId).slice(0, 8)}`;
}

function canonicalRows(rows) {
  return rows.map((row) => row.map((value) => {
    if (value === null || value === undefined) throw new Error("NULL in a NOT NULL soak column");
    return String(value);
  }));
}

function rowDiff(expected, actual) {
  const expectedByKey = new Map(expected.map((row) => [row[0], row]));
  const actualByKey = new Map(actual.map((row) => [row[0], row]));
  const expectedCounts = new Map();
  const actualCounts = new Map();
  for (const row of expected) expectedCounts.set(row[0], (expectedCounts.get(row[0]) ?? 0) + 1);
  for (const row of actual) actualCounts.set(row[0], (actualCounts.get(row[0]) ?? 0) + 1);
  const keys = new Set([...expectedCounts.keys(), ...actualCounts.keys()]);
  const missingKeys = [];
  const extraKeys = [];
  const duplicateKeys = [];
  let missingCount = 0;
  let extraCount = 0;
  let duplicateCount = 0;
  for (const key of keys) {
    const expectedCount = expectedCounts.get(key) ?? 0;
    const actualCount = actualCounts.get(key) ?? 0;
    const missing = Math.max(expectedCount - actualCount, 0);
    const extra = Math.max(actualCount - expectedCount, 0);
    missingCount += missing;
    extraCount += extra;
    if (missing > 0) missingKeys.push(key);
    if (extra > 0) extraKeys.push(key);
    if (actualCount > 1) {
      duplicateKeys.push(key);
      duplicateCount += actualCount - 1;
    }
  }
  const changedKeys = expected.filter((row) => {
    const other = actualByKey.get(row[0]);
    return other !== undefined && JSON.stringify(row) !== JSON.stringify(other);
  }).map((row) => row[0]);
  return {
    expectedCount: expected.length,
    actualCount: actual.length,
    missingCount,
    extraCount,
    changedCount: changedKeys.length,
    duplicateCount,
    missingKeys: missingKeys.slice(0, 100),
    extraKeys: extraKeys.slice(0, 100),
    changedKeys: changedKeys.slice(0, 100),
    duplicateKeys: duplicateKeys.slice(0, 100)
  };
}

export async function runSoak(config, watch) {
  const directory = join(config.runDir, watch ? "soak-watch" : "soak");
  mkdirSync(directory, { recursive: true });
  if (["result.json", "checkpoint.json", "writes.jsonl", "setup.jsonl"].some((name) =>
    existsSync(join(directory, name)))) {
    throw new Error(`${directory} already contains soak artifacts; use a fresh H6_RUN_ID`);
  }
  const lockPath = join(directory, "writer.lock");
  try {
    writeFileSync(lockPath, `${process.pid}\n`, { flag: "wx", mode: 0o600 });
  } catch (error) {
    if (error?.code === "EEXIST") {
      throw new Error(`${lockPath} already exists; use a fresh H6_RUN_ID or verify and stop its recorded owner before any manual recovery`);
    }
    throw error;
  }

  const connections = [];
  const expectedRows = [];
  const suspendReplies = [];
  const lastStatusNs = new Map();
  const lastStatusTimings = new Map();
  let expectedLeaderId = null;
  const originHighWater = new Map();
  const initialOriginVectors = new Map();
  const expectedFinalOriginDeltas = new Map();
  const rejectedSuspendHighWater = new Map();
  const expectedIdentities = new Map();
  const checkPodIdentity = async (pod) => {
    const expected = expectedIdentities.get(pod);
    if (expected === undefined) throw new Error(`${pod}: no initial H6 pod identity is recorded`);
    const current = await readPod(config, pod);
    const container = (current.spec?.containers ?? []).find((entry) => entry.name === "opendb-node");
    const status = (current.status?.containerStatuses ?? []).find((entry) => entry.name === "opendb-node");
    if (current.metadata?.uid !== expected.uid || current.spec?.nodeName !== expected.nodeName ||
        container?.image !== expected.image || status?.imageID !== expected.imageId ||
        status?.containerID !== expected.containerId) {
      throw new Error(`${pod}: pod UID, node, image or container identity changed during soak`);
    }
    return {
      uid: current.metadata.uid,
      nodeName: current.spec.nodeName,
      image: container.image,
      imageId: status.imageID,
      containerId: status.containerID
    };
  };
  const observeRejectedSuspend = (pod, status) => {
    const current = rejectedSuspend(status);
    const previous = rejectedSuspendHighWater.get(pod);
    if (previous !== undefined && current < previous) {
      throw new Error(`${pod}: forwarding.leader.rejectedSuspend reset ${previous} -> ${current}`);
    }
    rejectedSuspendHighWater.set(pod, current);
    return current;
  };
  const checkStatusIdentity = (pod, status) => {
    const expected = expectedIdentities.get(pod);
    if (expected === undefined || status?.peerTls?.processGeneration !== expected.processGeneration) {
      throw new Error(`${pod}: peerTls.processGeneration changed or is absent during soak`);
    }
    const voters = status?.raft?.voters;
    if (!Array.isArray(voters) || [...voters].sort((a, b) => a - b).join(",") !== "0,1,2") {
      throw new Error(`${pod}: raft voters changed during soak`);
    }
    if (!Number.isSafeInteger(status?.raft?.lastAppliedIndex) || status.raft.lastAppliedIndex < 0) {
      throw new Error(`${pod}: raft.lastAppliedIndex is absent or invalid during soak`);
    }
    if (typeof status?.raft?.membershipLogId !== "string" ||
        status.raft.membershipLogId !== expected.membershipLogId) {
      throw new Error(`${pod}: raft.membershipLogId changed or is absent during soak`);
    }
    observeRejectedSuspend(pod, status);
  };
  const observeOrigin = (pod, status) => {
    const current = { ...origin(status) };
    const previous = originHighWater.get(pod);
    if (previous !== undefined) {
      for (const field of ORIGIN_COUNTERS) {
        if (current[field] < previous[field]) {
          throw new Error(`${pod}: forwarding.origin.${field} reset ${previous[field]} -> ${current[field]}`);
        }
      }
    }
    originHighWater.set(pod, current);
    return current;
  };
  const attributeProvenOrigin = (pod, path) => {
    const attributed = expectedFinalOriginDeltas.get(pod);
    if (attributed === undefined) throw new Error(`${pod}: no initial origin vector is recorded`);
    const delta = expectedOriginDelta(path);
    for (const field of ORIGIN_COUNTERS) attributed[field] += delta[field];
  };
  const counts = {
    attempted: 0,
    reportedCommitted: 0,
    errors: 0,
    definiteErrors: 0,
    duplicateKeyErrors: 0,
    outcomeUnknownReplies: 0,
    provenLocal: 0,
    provenForwarded: 0,
    uncertain: 0,
    leaderDisagreements: 0,
    leaderChanges: 0
  };
  const observeCommitIdle = (now) => {
    if (lastOverallCommitNs !== null) {
      maxOverallCommitIdleSec = Math.max(maxOverallCommitIdleSec, Number(now - lastOverallCommitNs) / 1e9);
    }
    for (const path of ["local", "forwarded"]) {
      if (lastPathCommitNs[path] !== null) {
        maxPathCommitIdleSec = Math.max(maxPathCommitIdleSec, Number(now - lastPathCommitNs[path]) / 1e9);
      }
    }
    if (!watch && (maxOverallCommitIdleSec > MAX_OVERALL_COMMIT_IDLE_SEC ||
        maxPathCommitIdleSec > MAX_PATH_COMMIT_IDLE_SEC)) {
      throw new Error(`write coverage idle bound exceeded: overall=${maxOverallCommitIdleSec}s path=${maxPathCommitIdleSec}s`);
    }
  };
  const noteProvenCommit = (path, acknowledgedNs) => {
    observeCommitIdle(acknowledgedNs);
    lastOverallCommitNs = acknowledgedNs;
    lastPathCommitNs[path] = acknowledgedNs;
    provenCommitEvents.push({ path, acknowledgedNs });
  };
  const recordCoverageSegment = (now, force = false) => {
    if (coverageSegmentStartNs === null) return;
    const durationSec = Number(now - coverageSegmentStartNs) / 1e9;
    if (!force && durationSec < MIN_COVERAGE_SEGMENT_SEC) return;
    const inSegment = (path) => provenCommitEvents.filter((event) =>
      event.path === path && event.acknowledgedNs > coverageSegmentStartNs && event.acknowledgedNs <= now).length;
    coverageSegments.push({
      startedMonotonicNs: coverageSegmentStartNs,
      endedMonotonicNs: now,
      durationSec,
      countsRequired: durationSec >= MIN_COVERAGE_SEGMENT_SEC,
      localCommitted: inSegment("local"),
      forwardedCommitted: inSegment("forwarded")
    });
    coverageSegmentStartNs = now;
  };
  let stopping = false;
  let failure = null;
  let cleanupFailure = null;
  let outcome = null;
  let table = null;
  let maxStatusGapSec = 0;
  let writeWindowSec = 0;
  let collectionStartedAt = null;
  let collectionEndedAt = null;
  let baselineRejectedSuspend = null;
  let finalRejectedSuspend = null;
  let lastOverallCommitNs = null;
  const lastPathCommitNs = { local: null, forwarded: null };
  let maxOverallCommitIdleSec = 0;
  let maxPathCommitIdleSec = 0;
  const coverageSegments = [];
  const provenCommitEvents = [];
  let coverageSegmentStartNs = null;
  const onSignal = () => { stopping = true; };
  process.on("SIGINT", onSignal);
  process.on("SIGTERM", onSignal);
  let lastPodIdentities = {};

  const readAllStatuses = async (sample = false) => {
    const requestedNs = process.hrtime.bigint();
    if (sample) {
      lastPodIdentities = Object.fromEntries(await Promise.all(config.pods.map(async (pod) =>
        [pod, await checkPodIdentity(pod)])));
    }
    const responses = await Promise.all(connections.map(async (connection) => {
      const podRequestedNs = process.hrtime.bigint();
      const status = await connection.status();
      const receivedNs = process.hrtime.bigint();
      const receivedAt = new Date().toISOString();
      return { status, podRequestedNs, receivedNs, receivedAt };
    }));
    const statuses = responses.map((response) => response.status);
    const now = responses.reduce((latest, response) =>
      response.receivedNs > latest ? response.receivedNs : latest, requestedNs);
    const statusTimings = {};
    statuses.forEach((status, index) => {
      const pod = config.pods[index];
      const timing = {
        requestedMonotonicNs: responses[index].podRequestedNs,
        receivedMonotonicNs: responses[index].receivedNs,
        receivedAt: responses[index].receivedAt
      };
      statusTimings[pod] = timing;
      lastStatusTimings.set(pod, timing);
      checkStatusIdentity(pod, status);
      observeOrigin(pod, status);
      const previous = lastStatusNs.get(pod);
      if (previous !== undefined) {
        maxStatusGapSec = Math.max(maxStatusGapSec, Number(timing.receivedMonotonicNs - previous) / 1e9);
      }
      lastStatusNs.set(pod, timing.receivedMonotonicNs);
      if (maxStatusGapSec > MAX_STATUS_GAP_SEC) {
        throw new Error(`${pod}: status monitoring gap ${maxStatusGapSec}s exceeds ${MAX_STATUS_GAP_SEC}s`);
      }
      if (!watch && unknown(status) !== 0) {
        throw new Error(`${pod}: forwarding.origin.outcomeUnknown=${unknown(status)} during soak`);
      }
    });
    if (sample) {
      appendJsonLine(join(directory, "status.jsonl"), {
        requestedMonotonicNs: requestedNs,
        collectorMonotonicNs: now,
        collectedAt: new Date().toISOString(),
        podIdentities: lastPodIdentities,
        statusTimings,
        statuses: Object.fromEntries(config.pods.map((pod, index) => [pod, statuses[index]]))
      });
    }
    return statuses;
  };

  try {
    if (!watch && config.durationSecs < 86400) {
      throw new Error("the §4.4 soak requires H6_DURATION_SECS >= 86400; use soak-watch only for owner diagnostics");
    }
    const identity = await inspectCluster(config, { requireArmed: true });
    for (const record of identity.pods) {
      expectedIdentities.set(record.pod, {
        uid: record.uid,
        nodeName: record.nodeName,
        image: record.image,
        imageId: record.imageId,
        containerId: record.containerId,
        processGeneration: record.status.processGeneration,
        membershipLogId: record.status.raft.membershipLogId
      });
      const initialOrigin = observeOrigin(record.pod, { forwarding: { origin: record.status.origin } });
      initialOriginVectors.set(record.pod, initialOrigin);
      expectedFinalOriginDeltas.set(record.pod, Object.fromEntries(ORIGIN_COUNTERS.map((field) => [field, 0])));
      observeRejectedSuspend(record.pod, { forwarding: { leader: { rejectedSuspend: record.status.rejectedSuspend } } });
    }
    baselineRejectedSuspend = Object.fromEntries(rejectedSuspendHighWater.entries());
    const queryTimeoutMs = Math.max(15000, identity.writeDeadlineMs + 5000);
    const credentials = await readClientCredentials(config);
    for (const pod of config.pods) {
      const connection = new NodeConnection(config, pod, credentials, queryTimeoutMs,
        () => checkPodIdentity(pod));
      connections.push(connection);
      await connection.start();
      await checkPodIdentity(pod);
    }
    credentials.user = "";
    credentials.password = "";

    let statuses = await readAllStatuses(true);
    let leader = agreedLeader(statuses, config.pods);
    if (leader === null) throw new Error("no agreed leader for soak table creation");
    expectedLeaderId = leader;
    table = tableName(config.runId);
    const createResult = await connections[leader].query(
      `CREATE TABLE ${table} (key TEXT PRIMARY KEY, seq INT NOT NULL, intended_path TEXT NOT NULL, payload TEXT NOT NULL)`
    );
    appendJsonLine(join(directory, "setup.jsonl"), {
      kind: "create-table",
      table,
      leaderPod: config.pods[leader],
      command: createResult.command,
      at: new Date().toISOString()
    });

    for (let index = 0; index < connections.length; index++) {
      const tableDeadline = Date.now() + FINAL_CONVERGENCE_TIMEOUT_MS;
      let visible = false;
      let lastError = "not read";
      while (Date.now() < tableDeadline && !visible) {
        try {
          const result = await connections[index].query(`SELECT key, seq, intended_path, payload FROM ${table} ORDER BY key LIMIT 1`);
          if (result.rows.length !== 0) throw new Error(`${config.pods[index]}: new soak table is not empty`);
          visible = true;
        } catch (error) {
          lastError = formatError(error);
          await connections[index].reconnectPg();
          await delay(1000);
        }
      }
      if (!visible) throw new Error(`${config.pods[index]}: soak table did not become visible: ${lastError}`);
    }

    statuses = await readAllStatuses(true);
    const postSetupRejectedSuspend = Object.fromEntries(config.pods.map((pod, index) => [pod, rejectedSuspend(statuses[index])]));
    if (config.onReady !== undefined) await config.onReady("soak");
    const startedNs = process.hrtime.bigint();
    collectionStartedAt = new Date().toISOString();
    lastOverallCommitNs = startedNs;
    lastPathCommitNs.local = startedNs;
    lastPathCommitNs.forwarded = startedNs;
    coverageSegmentStartNs = startedNs;
    let nextCheckpointNs = startedNs + BigInt(config.checkpointIntervalSecs) * 1000000000n;
    let nextStatusSampleNs = startedNs + 60000000000n;
    let sequence = 0;
    let lastWriterError = null;

    while (!stopping && process.hrtime.bigint() - startedNs < BigInt(config.durationSecs) * 1000000000n) {
      const iterationNs = process.hrtime.bigint();
      observeCommitIdle(iterationNs);
      statuses = await readAllStatuses(iterationNs >= nextStatusSampleNs);
      if (iterationNs >= nextStatusSampleNs) nextStatusSampleNs = iterationNs + 60000000000n;
      leader = agreedLeader(statuses, config.pods);
      if (leader === null) {
        counts.leaderDisagreements++;
        appendJsonLine(join(directory, "leader-observations.jsonl"), {
          at: new Date().toISOString(),
          collectorMonotonicNs: iterationNs,
          leaders: statuses.map((status) => status?.raft?.leaderId ?? null),
          action: "no SQL issued; waiting for agreement"
        });
        if (!watch) throw new Error("leader disagreement during the no-fault soak; workload coverage is invalid");
        await delay(250);
        continue;
      }
      if (expectedLeaderId === null) expectedLeaderId = leader;
      else if (leader !== expectedLeaderId) {
        const previousLeaderId = expectedLeaderId;
        counts.leaderChanges++;
        appendJsonLine(join(directory, "leader-observations.jsonl"), {
          at: new Date().toISOString(),
          collectorMonotonicNs: iterationNs,
          previousLeaderId,
          newLeaderId: leader,
          leaders: statuses.map((status) => status?.raft?.leaderId ?? null),
          action: watch ? "leader change recorded for owner diagnostic" : "no SQL issued; leader change invalidates no-fault soak"
        });
        if (!watch) throw new Error(`leader changed from ${previousLeaderId} to ${leader} during the no-fault soak`);
        expectedLeaderId = leader;
      }

      const intendedPath = sequence % 2 === 0 ? "local" : "forwarded";
      const target = intendedPath === "local" ? leader : (leader + 1) % config.pods.length;
      const key = `${config.runId}-${sequence.toString().padStart(8, "0")}`;
      const payload = `payload-${config.runId}-${sequence}`;
      const sql = `INSERT INTO ${table} VALUES ('${key}', ${sequence}, '${intendedPath}', '${payload}')`;
      const before = statuses[target];
      const beforeOrigin = { ...origin(before) };
      const beforeLastAppliedIndex = before?.raft?.lastAppliedIndex;
      if (!Number.isSafeInteger(beforeLastAppliedIndex) || beforeLastAppliedIndex < 0) {
        throw new Error(`${config.pods[target]}: no valid pre-write raft.lastAppliedIndex`);
      }
      const beforeStatusTiming = lastStatusTimings.get(config.pods[target]) ?? null;
      const startedAt = new Date().toISOString();
      const writeStartedNs = process.hrtime.bigint();
      let reply = null;
      let writeError = null;
      try {
        const result = await connections[target].query(sql);
        reply = { command: result.command, rowCount: result.rowCount };
        if (result.rowCount !== 1) throw new Error(`INSERT returned rowCount=${result.rowCount}`);
      } catch (error) {
        const code = typeof error?.code === "string" && /^[0-9A-Z]{5}$/.test(error.code) ? error.code : null;
        writeError = {
          sqlstate: code,
          message: error?.message ?? String(error),
          severity: error?.severity ?? null,
          clientCode: typeof error?.code === "string" ? error.code : null
        };
      }
      const writeEndedNs = process.hrtime.bigint();
      const writeEndedAt = new Date().toISOString();
      counts.attempted++;
      if (writeError === null) {
        counts.reportedCommitted++;
        expectedRows.push([key, String(sequence), intendedPath, payload]);
      } else {
        counts.errors++;
        if (writeError.sqlstate === "23505") counts.duplicateKeyErrors++;
        if (writeError.sqlstate === "08007") {
          counts.outcomeUnknownReplies++;
        } else if (writeError.sqlstate !== null) {
          counts.definiteErrors++;
        }
      }

      /* The sleep is only an initial grace period; the apply watermark, not elapsed time, proves freshness. */
      await delay(1200);
      let after = null;
      let afterOrigin = null;
      let afterStatusTiming = null;
      let statusError = null;
      let routeError = null;
      const classificationBoundMs = queryTimeoutMs + 5000;
      const classificationDeadline = process.hrtime.bigint() + BigInt(classificationBoundMs) * 1000000n;
      while (process.hrtime.bigint() < classificationDeadline) {
        try {
          const statusRequestedNs = process.hrtime.bigint();
          after = await connections[target].status();
          const statusReceivedNs = process.hrtime.bigint();
          const statusReceivedAt = new Date().toISOString();
          afterStatusTiming = {
            requestedMonotonicNs: statusRequestedNs,
            receivedMonotonicNs: statusReceivedNs,
            receivedAt: statusReceivedAt
          };
          checkStatusIdentity(config.pods[target], after);
          afterOrigin = observeOrigin(config.pods[target], after);
          if (writeError === null) {
            const unexpected = unexpectedOriginFields(beforeOrigin, afterOrigin, intendedPath);
            if (unexpected.length > 0) {
              routeError = new Error(`${key}: unexpected origin counter movement in ${unexpected.join(",")}; another writer, retry or duplicate is suspected`);
              break;
            }
            const exact = exactOriginDelta(beforeOrigin, afterOrigin, intendedPath);
            const fresh = after.raft.lastAppliedIndex > beforeLastAppliedIndex;
            if (exact && fresh) break;
            if (intendedPath === "local" && !exact) {
              routeError = new Error(`${key}: local route did not preserve the complete origin counter vector`);
              break;
            }
          } else {
            break;
          }
        } catch (error) {
          after = null;
          afterOrigin = null;
          afterStatusTiming = null;
          statusError = formatError(error);
        }
        await delay(250);
      }
      if (after === null || afterOrigin === null) {
        throw new Error(`${config.pods[target]}: no post-write status: ${statusError}`);
      }
      if (writeError === null && routeError === null && after.raft.lastAppliedIndex <= beforeLastAppliedIndex) {
        routeError = new Error(`${key}: post-write status did not advance raft.lastAppliedIndex above ${beforeLastAppliedIndex}; refusing to classify a stale response`);
      }
      if (writeError === null && routeError === null && !exactOriginDelta(beforeOrigin, afterOrigin, intendedPath)) {
        routeError = new Error(`${key}: exact route counter vector was not observed before the classification bound`);
      }
      if (writeError === null && routeError === null && intendedPath === "local" &&
          (before?.raft?.leaderId !== target || after?.raft?.leaderId !== target)) {
        routeError = new Error(`${key}: leader identity changed around the intended local write`);
      }
      if (writeError === null && routeError === null && intendedPath === "forwarded" &&
          (before?.raft?.leaderId === target || after?.raft?.leaderId !== before?.raft?.leaderId)) {
        routeError = new Error(`${key}: leader identity changed around the intended forwarded write`);
      }
      const unknownAfter = unknown(after);
      const unknownError = !watch && unknownAfter !== 0
        ? new Error(`${config.pods[target]}: outcomeUnknown=${unknownAfter} after ${key}`)
        : null;

      let classification = "uncertain";
      if (writeError !== null) {
        classification = writeError.sqlstate === "08007"
          ? "outcome-unknown"
          : writeError.sqlstate === null ? "uncertain-transport-error" : "definite-sql-error";
        if (writeError.sqlstate === null) counts.uncertain++;
      } else if (routeError === null && intendedPath === "local" && exactOriginDelta(beforeOrigin, afterOrigin, "local")) {
        classification = "proven-local";
        counts.provenLocal++;
        attributeProvenOrigin(config.pods[target], "local");
        noteProvenCommit("local", writeEndedNs);
      } else if (routeError === null && intendedPath === "forwarded" &&
          exactOriginDelta(beforeOrigin, afterOrigin, "forwarded")) {
        classification = "proven-forwarded";
        counts.provenForwarded++;
        attributeProvenOrigin(config.pods[target], "forwarded");
        noteProvenCommit("forwarded", writeEndedNs);
      } else {
        counts.uncertain++;
      }

      const record = {
        schema: 1,
        key,
        sequence,
        table,
        sql,
        intendedPath,
        targetPod: config.pods[target],
        leaderBefore: before?.raft?.leaderId ?? null,
        leaderAfter: after?.raft?.leaderId ?? null,
        beforeLastAppliedIndex,
        afterLastAppliedIndex: after?.raft?.lastAppliedIndex ?? null,
        beforeStatusTiming,
        afterStatusTiming,
        classificationBoundMs,
        startedAt,
        writeEndedAt,
        finishedAt: writeEndedAt,
        classificationFinishedAt: new Date().toISOString(),
        writeAcknowledgedMonotonicNs: writeError === null ? writeEndedNs : null,
        durationMs: Number(writeEndedNs - writeStartedNs) / 1e6,
        reply,
        error: writeError,
        beforeOrigin,
        afterOrigin,
        originDelta: originDelta(beforeOrigin, afterOrigin),
        outcomeUnknownAfter: unknownAfter,
        observedRouteClassification: classification,
        routeEvidenceError: routeError === null ? null : formatError(routeError),
        routeEvidence: "complete origin counter-vector delta, strictly advanced target raft.lastAppliedIndex, independent per-pod status receipt times, stable leader/pod/process/membership identity and one-writer attestation; no per-key product route ID exists"
      };
      appendJsonLine(join(directory, "writes.jsonl"), record);
      if (writeError?.message?.includes("monotonic clock suspend detected")) {
        suspendReplies.push({
          key,
          targetPod: config.pods[target],
          sqlstate: writeError.sqlstate,
          message: writeError.message,
          startedAt,
          finishedAt: record.finishedAt,
          classificationFinishedAt: record.classificationFinishedAt
        });
      }
      if (routeError !== null && !watch) throw routeError;
      if (unknownError !== null) throw unknownError;
      lastWriterError = writeError;
      sequence++;

      if (writeError !== null) {
        if (!watch) {
          throw new Error(`${key}: ${writeError.sqlstate ?? "indeterminate transport error"} during no-fault soak: ${writeError.message}`);
        }
        await connections[target].reconnectPg();
      }

      const now = process.hrtime.bigint();
      if (now >= nextCheckpointNs) {
        observeCommitIdle(now);
        recordCoverageSegment(now);
        const checkpointStatuses = await readAllStatuses(true);
        writeJson(join(directory, "checkpoint.json"), {
          schema: 1,
          status: "running",
          watch,
          runId: config.runId,
          sourceSha: config.sourceSha,
          table,
          elapsedSec: Number(now - startedNs) / 1e9,
          durationSecs: config.durationSecs,
          counts,
          maxStatusGapSec,
          maxOverallCommitIdleSec,
          maxPathCommitIdleSec,
          coverageSegments,
          lastWriterError,
          podIdentities: lastPodIdentities,
          statuses: Object.fromEntries(config.pods.map((pod, index) => [pod, {
            leaderId: checkpointStatuses[index]?.raft?.leaderId ?? null,
            lastAppliedIndex: checkpointStatuses[index]?.raft?.lastAppliedIndex ?? null,
            membershipLogId: checkpointStatuses[index]?.raft?.membershipLogId ?? null,
            processGeneration: checkpointStatuses[index]?.peerTls?.processGeneration ?? null,
            origin: origin(checkpointStatuses[index]),
            leader: checkpointStatuses[index]?.forwarding?.leader ?? null,
            snapshot: checkpointStatuses[index]?.snapshot ?? null,
            snapshotCluster: checkpointStatuses[index]?.snapshotCluster ?? null
          }])),
          updatedAt: new Date().toISOString()
        });
        console.log(`H6 soak checkpoint elapsed=${(Number(now - startedNs) / 1e9).toFixed(1)}s attempted=${counts.attempted} local=${counts.provenLocal} forwarded=${counts.provenForwarded} uncertain=${counts.uncertain} unknownReplies=${counts.outcomeUnknownReplies}`);
        nextCheckpointNs = now + BigInt(config.checkpointIntervalSecs) * 1000000000n;
      } else {
        const remainingMs = config.writeIntervalMs - Number(process.hrtime.bigint() - iterationNs) / 1e6;
        if (remainingMs > 0) await delay(remainingMs);
      }
    }
    if (stopping) throw new Error("soak interrupted by signal");
    const writeEndedNs = process.hrtime.bigint();
    collectionEndedAt = new Date().toISOString();
    writeWindowSec = Number(writeEndedNs - startedNs) / 1e9;
    observeCommitIdle(writeEndedNs);
    recordCoverageSegment(writeEndedNs, true);

    const finalStatuses = await readAllStatuses(true);
    const preConvergenceUnknown = Object.fromEntries(config.pods.map((pod, index) => [pod, unknown(finalStatuses[index])]));
    const expected = canonicalRows(expectedRows).sort((left, right) => left[0].localeCompare(right[0]));
    const finalRows = {};
    const differences = {};
    let rowsIdentical = true;
    for (let index = 0; index < connections.length; index++) {
      const convergenceDeadline = Date.now() + FINAL_CONVERGENCE_TIMEOUT_MS;
      const pod = config.pods[index];
      let actual = null;
      let lastReadError = null;
      while (Date.now() < convergenceDeadline) {
        try {
          const result = await connections[index].query(`SELECT key, seq, intended_path, payload FROM ${table} ORDER BY key`);
          actual = canonicalRows(result.rows);
          const diff = rowDiff(expected, actual);
          if (diff.missingCount === 0 && diff.extraCount === 0 && diff.changedCount === 0 &&
              diff.duplicateCount === 0 && actual.length === expected.length) {
            lastReadError = null;
            break;
          }
          lastReadError = JSON.stringify(diff);
        } catch (error) {
          lastReadError = formatError(error);
          await connections[index].reconnectPg();
        }
        await readAllStatuses(false);
        await delay(1000);
      }
      const diff = actual === null ? {
        expectedCount: expected.length,
        actualCount: 0,
        missingCount: expected.length,
        extraCount: 0,
        changedCount: 0,
        error: lastReadError
      } : rowDiff(expected, actual);
      differences[pod] = { ...diff, lastReadError };
      if (actual === null || diff.missingCount !== 0 || diff.extraCount !== 0 ||
          diff.changedCount !== 0 || diff.duplicateCount !== 0 || actual.length !== expected.length) {
        rowsIdentical = false;
      }
      finalRows[pod] = actual;
      writeJson(join(directory, `final-rows-${pod}.json`), {
        schema: 1,
        pod,
        table,
        rowCount: actual?.length ?? 0,
        sha256: actual === null ? null : sha256(JSON.stringify(actual)),
        rows: actual,
        difference: differences[pod]
      });
    }
    const hashes = Object.fromEntries(Object.entries(finalRows).map(([pod, rows]) => [
      pod, rows === null ? null : sha256(JSON.stringify(rows))
    ]));
    if (new Set(Object.values(hashes)).size !== 1) rowsIdentical = false;

    const finalIdentity = await inspectCluster(config, {
      requireArmed: true,
      artifactName: `${watch ? "soak-watch" : "soak"}/final-preflight.json`
    });
    assertStableIdentity(identity, finalIdentity);
    const verdictStatuses = await readAllStatuses(true);
    const finalUnknown = Object.fromEntries(config.pods.map((pod, index) => [pod, unknown(verdictStatuses[index])]));
    finalRejectedSuspend = Object.fromEntries(config.pods.map((pod, index) => [pod, rejectedSuspend(verdictStatuses[index])]));
    const rejectedSuspendDelta = Object.fromEntries(config.pods.map((pod) => [
      pod, finalRejectedSuspend[pod] - baselineRejectedSuspend[pod]
    ]));
    const finalOriginReconciliation = Object.fromEntries(config.pods.map((pod, index) => {
      const initial = initialOriginVectors.get(pod);
      const attributedDelta = expectedFinalOriginDeltas.get(pod);
      if (initial === undefined || attributedDelta === undefined) {
        throw new Error(`${pod}: final origin reconciliation lacks its initial vector`);
      }
      const actualFinal = { ...origin(verdictStatuses[index]) };
      const expectedFinal = Object.fromEntries(ORIGIN_COUNTERS.map((field) =>
        [field, initial[field] + attributedDelta[field]]));
      const unattributedDelta = Object.fromEntries(ORIGIN_COUNTERS.map((field) =>
        [field, actualFinal[field] - expectedFinal[field]]));
      const exact = ORIGIN_COUNTERS.every((field) => unattributedDelta[field] === 0);
      return [pod, {
        initial,
        attributedDelta: { ...attributedDelta },
        expectedFinal,
        actualFinal,
        actualDelta: originDelta(initial, actualFinal),
        unattributedDelta,
        exact
      }];
    }));
    const finalOriginExact = Object.values(finalOriginReconciliation).every((entry) => entry.exact);
    if (Object.values(rejectedSuspendDelta).some((value) => value < 0)) {
      throw new Error("forwarding.leader.rejectedSuspend reset during soak");
    }
    const finalLeaderStable = verdictStatuses.every((status) => status?.raft?.leaderId === expectedLeaderId);
    if (!finalLeaderStable) {
      counts.leaderChanges++;
      appendJsonLine(join(directory, "leader-observations.jsonl"), {
        at: new Date().toISOString(),
        expectedLeaderId,
        leaders: verdictStatuses.map((status) => status?.raft?.leaderId ?? null),
        action: "final leader differs from the tracked leader"
      });
      if (!watch) throw new Error("final leader differs from the tracked no-fault soak leader");
    }
    const coveragePass = coverageSegments.every((segment) =>
      !segment.countsRequired || (segment.localCommitted > 0 && segment.forwardedCommitted > 0));
    const elapsedSec = Number(process.hrtime.bigint() - startedNs) / 1e9;
    const pass = !watch && writeWindowSec >= 86400 && rowsIdentical && coveragePass &&
      counts.provenLocal > 0 && counts.provenForwarded > 0 && counts.uncertain === 0 &&
      counts.errors === 0 && counts.leaderDisagreements === 0 && counts.leaderChanges === 0 && finalLeaderStable &&
      counts.duplicateKeyErrors === 0 &&
      counts.outcomeUnknownReplies === 0 && Object.values(preConvergenceUnknown).every((value) => value === 0) &&
      Object.values(finalUnknown).every((value) => value === 0) &&
      Object.values(rejectedSuspendDelta).every((value) => value === 0) && finalOriginExact &&
      maxStatusGapSec <= MAX_STATUS_GAP_SEC &&
      maxOverallCommitIdleSec <= MAX_OVERALL_COMMIT_IDLE_SEC &&
      maxPathCommitIdleSec <= MAX_PATH_COMMIT_IDLE_SEC;
    outcome = {
      schema: 1,
      status: watch ? "recorded-not-a-pass" : pass ? "pass" : "fail",
      pass,
      watch,
      eventKind: config.eventKind,
      note: watch
        ? "Diagnostic write recording for owner suspend/pause evaluation. This is not a 24 h soak pass."
        : null,
      runId: config.runId,
      sourceSha: config.sourceSha,
      table,
      elapsedSec,
      writeWindowSec,
      collectionStartedAt,
      collectionEndedAt,
      baselineRejectedSuspend,
      postSetupRejectedSuspend,
      finalRejectedSuspend,
      rejectedSuspendDelta,
      rejectedSuspendHighWater: Object.fromEntries(rejectedSuspendHighWater.entries()),
      finalOriginExact,
      finalOriginReconciliation,
      requiredWriteWindowSec: watch ? null : 86400,
      writeIntervalMs: config.writeIntervalMs,
      counts,
      maxStatusGapSec,
      maxStatusGapAllowedSec: MAX_STATUS_GAP_SEC,
      maxOverallCommitIdleSec,
      maxPathCommitIdleSec,
      maxOverallCommitIdleAllowedSec: MAX_OVERALL_COMMIT_IDLE_SEC,
      maxPathCommitIdleAllowedSec: MAX_PATH_COMMIT_IDLE_SEC,
      coveragePass,
      coverageSegments,
      preConvergenceUnknown,
      finalUnknown,
      expectedLeaderId,
      finalLeaderStable,
      finalForwarding: Object.fromEntries(config.pods.map((pod, index) => [pod, {
        origin: origin(verdictStatuses[index]),
        leader: verdictStatuses[index]?.forwarding?.leader ?? null
      }])),
      suspendReplies,
      retainedResources: {
        table,
        secrets: [config.verifierSecret, config.pgwireSecret],
        note: "Intentionally retained for evidence and reconnects. Owner must review before any destructive cleanup."
      },
      routeEvidenceLimit: "intendedPath is the collector's choice. observedRouteClassification uses the complete origin counter-vector delta, a strictly advanced target apply watermark, per-pod status receipt times, stable leader/pod/process/membership identity and the one-writer attestation; the product exposes no per-key route ID.",
      electionEvidenceLimit: "RaftStatus exposes no currentTerm or election counter. Stable leaderId and membershipLogId do not prove zero same-leader re-elections or zero extra elections; that stronger claim remains unproven.",
      rowsIdentical,
      rowHashes: hashes,
      differences,
      reconnects: Object.fromEntries(connections.map((connection) => [connection.pod, connection.reconnects])),
      interpretation: {
        reportedCommittedAbsent: Object.fromEntries(Object.entries(differences).map(([pod, diff]) => [pod, diff.missingCount ?? 0])),
        duplicateOrExtraRows: Object.fromEntries(Object.entries(differences).map(([pod, diff]) => [pod, diff.extraCount ?? 0])),
        duplicateRows: Object.fromEntries(Object.entries(differences).map(([pod, diff]) => [pod, diff.duplicateCount ?? 0])),
        definiteErrorsInvalidateNoFaultPass: counts.definiteErrors,
        uncertainClassificationsInvalidatePass: counts.uncertain
      }
    };
  } catch (error) {
    failure = error;
  } finally {
    process.off("SIGINT", onSignal);
    process.off("SIGTERM", onSignal);
    const cleanupResults = await Promise.allSettled(connections.map((connection) => connection.stop()));
    const rejected = cleanupResults.find((entry) => entry.status === "rejected");
    if (rejected !== undefined) cleanupFailure ??= rejected.reason;
  }

  const result = {
    ...(outcome ?? {
      schema: 1,
      watch,
      pass: false,
      runId: config.runId,
      sourceSha: config.sourceSha,
      table,
      counts,
      maxStatusGapSec
    }),
    runId: config.runId,
    sourceSha: config.sourceSha,
    finishedAt: new Date().toISOString(),
    collectionStartedAt,
    collectionEndedAt,
    error: failure === null ? null : formatError(failure),
    cleanupError: cleanupFailure === null ? null : formatError(cleanupFailure),
    artifacts: {
      directory,
      writes: join(directory, "writes.jsonl"),
      statuses: join(directory, "status.jsonl"),
      checkpoint: join(directory, "checkpoint.json"),
      preflight: join(config.runDir, "preflight.json"),
      finalPreflight: join(directory, "final-preflight.json")
    }
  };
  if (failure !== null || cleanupFailure !== null) {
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
  if (!watch && !result.pass) throw new Error(`soak evidence did not pass; see ${join(directory, "result.json")}`);
  return result;
}
