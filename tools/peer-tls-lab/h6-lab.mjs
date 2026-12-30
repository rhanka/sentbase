#!/usr/bin/env -S node --conditions=@sentropic/source --import tsx

import { randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";

import {
  appendJsonLine,
  authorizeStandaloneCleanup,
  cleanupProbe,
  delay,
  formatError,
  inspectCluster,
  loadConfig,
  provisionCredentials,
  recordOwnerAction,
  stopDetached,
  writeJson
} from "./h6-common.mjs";

const COMMANDS = new Set([
  "preflight",
  "provision",
  "clock-rate",
  "clock-watch",
  "soak",
  "soak-watch",
  "suspend-watch",
  "owner-action",
  "status",
  "stop",
  "cleanup"
]);

function printResult(command, config, result, commandStatus = "completed") {
  if (typeof result?.pass === "boolean" && ["pass", "fail"].includes(result?.status) &&
      ((result.status === "pass") !== result.pass)) {
    throw new Error(`inconsistent H6 result status=${result.status} pass=${result.pass}`);
  }
  const evidenceStatus = typeof result?.status === "string"
    ? result.status
    : result?.pass === true ? "pass" : result?.pass === false ? "recorded-not-a-pass" : "not-applicable";
  const pass = result?.pass === true || (result?.pass === undefined && result?.status === "pass");
  const summary = {
    commandStatus,
    evidenceStatus,
    pass,
    command,
    runId: config.runId,
    runDir: config.runDir,
    result: result ?? null
  };
  process.stdout.write(`${JSON.stringify(summary, (_key, value) => {
    if (typeof value === "bigint") return value.toString();
    if (typeof value === "number" && !Number.isFinite(value)) return String(value);
    return value;
  }, 2)}\n`);
}

let errorEvidenceStatus = "not-run";

async function main() {
  const command = process.argv[2] ?? "status";
  if (!COMMANDS.has(command)) throw new Error(`unknown H6 command ${command}; expected ${[...COMMANDS].join("|")}`);
  const config = await loadConfig(command);
  errorEvidenceStatus = ["stop", "status"].includes(command) ? "not-applicable" : "fail";

  switch (command) {
    case "preflight": {
      const identity = await inspectCluster(config, { requireArmed: true });
      const result = {
        status: "pass",
        preflight: join(config.runDir, "preflight.json"),
        sourceSha: identity.sourceSha,
        pods: identity.pods.map((record) => ({
          pod: record.pod,
          node: record.nodeName,
          imageId: record.imageId,
          leaderId: record.status.leaderId
        }))
      };
      writeJson(join(config.runDir, "preflight-result.json"), result);
      printResult(command, config, result);
      break;
    }
    case "provision": {
      const result = await provisionCredentials(config);
      printResult(command, config, result);
      break;
    }
    case "suspend-watch": {
      if (!["host-suspend", "hypervisor-pause"].includes(config.eventKind)) {
        throw new Error("H6_EVENT_KIND must be host-suspend or hypervisor-pause");
      }
      const ready = new Map();
      const settled = new Set();
      const lifecyclePath = join(config.runDir, "suspend-watch", "lifecycle.jsonl");
      let generation = null;
      config.onReady = async (component) => {
        if (!["clock", "soak"].includes(component) || ready.has(component) || settled.size > 0) {
          throw new Error(`invalid or late H6 ready barrier component ${component}`);
        }
        ready.set(component, { readyAt: new Date().toISOString(), active: true });
        appendJsonLine(lifecyclePath, {
          event: "component-ready",
          component,
          generation,
          at: new Date().toISOString()
        });
        if (ready.size === 2) {
          await delay(100);
          if (settled.size > 0) throw new Error("an H6 collector ended before the combined ready barrier");
          generation = randomUUID();
          writeJson(join(config.runDir, "suspend-watch", "ready.json"), {
            schema: 1,
            status: "ready-for-owner-event",
            pass: false,
            runId: config.runId,
            sourceSha: config.sourceSha,
            eventKind: config.eventKind,
            generation,
            components: Object.fromEntries(ready),
            readyAt: new Date().toISOString(),
            note: "Both collectors were active at this barrier. Start the owner-approved event only after the required pre-event margin; this marker is not a pass."
          });
          appendJsonLine(lifecyclePath, {
            event: "barrier-ready",
            generation,
            at: new Date().toISOString()
          });
        }
      };
      const [{ runClock }, { runSoak }] = await Promise.all([
        import("./h6-clock.mjs"),
        import("./h6-soak.mjs")
      ]);
      const invoke = async (component, collector) => {
        try {
          return await collector();
        } finally {
          settled.add(component);
          appendJsonLine(lifecyclePath, {
            event: "component-ended",
            component,
            generation,
            at: new Date().toISOString()
          });
        }
      };
      const results = await Promise.allSettled([
        invoke("clock", () => runClock(config, true)),
        invoke("soak", () => runSoak(config, true))
      ]);
      const failures = results.filter((entry) => entry.status === "rejected" || entry.value?.status === "fail");
      const clockResult = results[0].status === "fulfilled" ? results[0].value : null;
      const soakResult = results[1].status === "fulfilled" ? results[1].value : null;
      const detectionSummary = {
        verdict: "owner-review-required",
        detected: null,
        offsetEventCount: clockResult?.offsetEvents?.length ?? null,
        offsetEvents: clockResult?.offsetEvents ?? [],
        clockCoverageValid: clockResult?.coverageValid ?? null,
        clockCoverage: clockResult?.coverage ?? null,
        suspendReplyCount: soakResult?.suspendReplies?.length ?? null,
        suspendReplies: soakResult?.suspendReplies ?? [],
        rejectedSuspendBaseline: soakResult?.baselineRejectedSuspend ?? null,
        rejectedSuspendFinal: soakResult?.finalRejectedSuspend ?? null,
        rejectedSuspendDelta: soakResult?.rejectedSuspendDelta ?? null,
        finalOriginExact: soakResult?.finalOriginExact ?? null,
        finalOriginReconciliation: soakResult?.finalOriginReconciliation ?? null,
        electionEvidenceLimit: soakResult?.electionEvidenceLimit ?? null,
        collectionWindows: {
          clock: {
            startedAt: clockResult?.collectionStartedAt ?? null,
            endedAt: clockResult?.collectionEndedAt ?? null
          },
          soak: {
            startedAt: soakResult?.collectionStartedAt ?? null,
            endedAt: soakResult?.collectionEndedAt ?? null
          }
        },
        note: "Objective summaries only. The owner must correlate the event window and record detected/not-detected plus any K-10 decision."
      };
      const result = {
        schema: 1,
        status: failures.length === 0 ? "recorded-not-a-pass" : "fail",
        pass: false,
        runId: config.runId,
        sourceSha: config.sourceSha,
        eventKind: config.eventKind,
        generation,
        lifecycle: lifecyclePath,
        detectionSummary,
        components: results.map((entry, index) => ({
          component: index === 0 ? "clock" : "soak",
          collectorStatus: entry.status,
          evidenceStatus: entry.status === "fulfilled" ? entry.value.status : "fail",
          pass: false,
          error: entry.status === "rejected" ? formatError(entry.reason) : null,
          result: entry.status === "fulfilled" ? entry.value : null
        })),
        finishedAt: new Date().toISOString(),
        note: "Combined owner diagnostic only. Suspend detection and K-10 require owner review of the raw artifacts and owner-action.json."
      };
      writeJson(join(config.runDir, "suspend-watch", "result.json"), result);
      printResult(command, config, {
        status: result.status,
        pass: false,
        result: join(config.runDir, "suspend-watch", "result.json")
      }, failures.length === 0 ? "completed" : "failed");
      if (failures.length > 0) process.exitCode = 1;
      break;
    }
    case "owner-action": {
      const result = await recordOwnerAction(config);
      printResult(command, config, result);
      break;
    }
    case "clock-rate":
    case "clock-watch": {
      const { runClock } = await import("./h6-clock.mjs");
      const result = await runClock(config, command === "clock-watch");
      printResult(command, config, {
        status: result.status,
        pass: result.pass,
        artifacts: result.artifacts,
        result: join(config.runDir, command, "result.json")
      });
      break;
    }
    case "soak":
    case "soak-watch": {
      const { runSoak } = await import("./h6-soak.mjs");
      const result = await runSoak(config, command === "soak-watch");
      printResult(command, config, {
        status: result.status,
        pass: result.pass,
        artifacts: result.artifacts,
        result: join(config.runDir, command, "result.json")
      });
      break;
    }
    case "status": {
      const names = [
        "preflight-result.json",
        "provision.json",
        "clock-pod-owner.json",
        "clock-rate/checkpoint.json",
        "clock-rate/final-preflight.json",
        "clock-rate/result.json",
        "clock-watch/checkpoint.json",
        "clock-watch/final-preflight.json",
        "clock-watch/result.json",
        "soak/checkpoint.json",
        "soak/final-preflight.json",
        "soak/result.json",
        "soak-watch/checkpoint.json",
        "soak-watch/final-preflight.json",
        "soak-watch/result.json",
        "suspend-watch/ready.json",
        "suspend-watch/result.json",
        "owner-action.json",
        "stop.json",
        "cleanup.json"
      ];
      const artifacts = {};
      for (const name of names) {
        const path = join(config.runDir, name);
        if (existsSync(path)) artifacts[name] = JSON.parse(readFileSync(path, "utf8"));
      }
      printResult(command, config, artifacts);
      break;
    }
    case "stop": {
      const result = await stopDetached(config);
      printResult(command, config, result);
      break;
    }
    case "cleanup": {
      authorizeStandaloneCleanup(config);
      const result = await cleanupProbe(config);
      printResult(command, config, result);
      break;
    }
  }
}

main().catch((error) => {
  process.stderr.write(`${JSON.stringify({
    commandStatus: "failed",
    evidenceStatus: errorEvidenceStatus,
    pass: false,
    command: process.argv[2] ?? "status",
    runId: process.env.H6_RUN_ID ?? null,
    error: formatError(error)
  }, null, 2)}\n`);
  process.exitCode = 1;
});
