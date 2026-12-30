import {
  existsSync,
  lstatSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  rmdirSync
} from "node:fs";
import { dirname, join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

function linuxProcessIdentity(pid) {
  const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
  const close = stat.lastIndexOf(")");
  if (close < 0) throw new Error(`invalid /proc/${pid}/stat`);
  const fields = stat.slice(close + 2).split(" ");
  const identity = {
    state: fields[0],
    pgrp: Number.parseInt(fields[2], 10),
    startTime: fields[19]
  };
  if (!Number.isSafeInteger(identity.pgrp) || identity.startTime === undefined) {
    throw new Error(`invalid process identity for PID ${pid}`);
  }
  return identity;
}

function readProcess(pid) {
  return {
    pid,
    ...linuxProcessIdentity(pid),
    cmdline: readFileSync(`/proc/${pid}/cmdline`, "utf8"),
    environment: readFileSync(`/proc/${pid}/environ`, "utf8")
  };
}

function processGroupAlive(pgid) {
  try {
    process.kill(-pgid, 0);
    return true;
  } catch (error) {
    if (error?.code === "ESRCH") return false;
    throw error;
  }
}

function isMissingProcess(error) {
  return error?.code === "ENOENT" || error?.code === "ESRCH";
}

function groupMembers(pgid) {
  const members = [];
  for (const entry of readdirSync("/proc")) {
    if (!/^\d+$/.test(entry)) continue;
    const pid = Number.parseInt(entry, 10);
    try {
      const identity = linuxProcessIdentity(pid);
      if (identity.pgrp !== pgid) continue;
      members.push({
        pid,
        ...identity,
        cmdline: readFileSync(`/proc/${pid}/cmdline`, "utf8"),
        environment: readFileSync(`/proc/${pid}/environ`, "utf8")
      });
    } catch (error) {
      if (!isMissingProcess(error)) throw error;
    }
  }
  return members;
}

function validateRunMember(member, runId, pgid) {
  return member.pgrp === pgid && member.environment.split("\0").includes(`H6_RUN_ID=${runId}`);
}

async function waitForGroupExit(pgid, leaderIdentity, timeoutMs) {
  const deadline = process.hrtime.bigint() + BigInt(timeoutMs) * 1000000n;
  while (process.hrtime.bigint() < deadline) {
    if (!processGroupAlive(pgid)) return true;
    if (leaderIdentity !== null) {
      try {
        const current = linuxProcessIdentity(pgid);
        if (current.startTime !== leaderIdentity.startTime || current.pgrp !== pgid) {
          throw new Error(`PID ${pgid} was replaced while waiting for its process group`);
        }
      } catch (error) {
        if (!isMissingProcess(error)) throw error;
      }
    }
    await delay(100);
  }
  return !processGroupAlive(pgid);
}

async function stopOne(runDir, entry, runId) {
  const path = join(runDir, entry);
  const pid = Number.parseInt(readFileSync(path, "utf8").trim(), 10);
  if (!Number.isSafeInteger(pid) || pid <= 1) throw new Error(`invalid PID file ${path}`);
  let leader = null;
  try {
    leader = readProcess(pid);
  } catch (error) {
    if (!isMissingProcess(error)) throw error;
  }
  const alive = processGroupAlive(pid);
  if (leader === null && !alive) {
    rmSync(path, { force: true });
    return { pid, mode: entry.slice(0, -4), status: "stale-pid", exitConfirmed: true };
  }
  let initialMembers = [];
  if (leader === null) {
    initialMembers = groupMembers(pid);
    if (!alive || initialMembers.length === 0 ||
        initialMembers.some((member) => !validateRunMember(member, runId, pid))) {
      throw new Error(`PID ${pid} is absent but its process group is alive or unverified; PID file and active lease retained`);
    }
  } else {
    if (!alive || leader.pgrp !== pid || !leader.cmdline.includes("h6-lab.mjs") ||
        !validateRunMember(leader, runId, pid)) {
      throw new Error(`refusing to stop PID ${pid}: identity does not match this detached H6 run`);
    }
    initialMembers = [leader];
  }

  let signalTargetPid = null;
  let signalTargetRole = null;
  let signalDelivered = false;
  const signalOrphanedCollector = () => {
    const members = groupMembers(pid);
    if (members.length === 0) return null;
    if (members.some((member) => !validateRunMember(member, runId, pid))) {
      throw new Error(`process group ${pid} has unverified membership; refusing orphaned-collector signal`);
    }
    const collectors = members.filter((member) => member.cmdline.includes("h6-lab.mjs"));
    if (collectors.length !== 1) {
      throw new Error(`process group ${pid} has ${collectors.length} collector candidates; manual recovery is required`);
    }
    try {
      process.kill(collectors[0].pid, "SIGTERM");
      return collectors[0].pid;
    } catch (error) {
      if (error?.code === "ESRCH") return null;
      throw error;
    }
  };
  if (leader === null) {
    signalTargetPid = signalOrphanedCollector();
    signalTargetRole = signalTargetPid === null ? null : "orphaned-collector";
    signalDelivered = signalTargetPid !== null;
  } else {
    // Signal only the verified supervisor. Its trap forwards at most one SIGTERM to the Node child;
    // signaling the whole group would deliver a second signal during asynchronous cleanup.
    try {
      process.kill(pid, "SIGTERM");
      signalTargetPid = pid;
      signalTargetRole = "supervisor";
      signalDelivered = true;
    } catch (error) {
      if (error?.code !== "ESRCH") throw error;
      signalTargetPid = signalOrphanedCollector();
      signalTargetRole = signalTargetPid === null ? null : "orphaned-collector";
      signalDelivered = signalTargetPid !== null;
    }
  }
  const leaderIdentity = leader === null ? null : { startTime: leader.startTime, pgrp: pid };
  // Bound the normal collector cleanup path (60 s resource poll, 30 s API call, 30 s log-stream
  // stop, plus 60 s margin). If it is insufficient, fail with PID/lease retained; forced SIGKILL and
  // resource deletion are separate owner recovery decisions, never automatic escalation here.
  const stopGraceMs = 180000;
  const exitConfirmed = await waitForGroupExit(pid, leaderIdentity, stopGraceMs);
  if (!exitConfirmed) {
    throw new Error(`process group ${pid} did not exit within ${stopGraceMs}ms (${signalDelivered ? `SIGTERM delivered to ${signalTargetRole} PID ${signalTargetPid}` : "no signal delivered"}); PID file and active lease retained for owner recovery`);
  }
  rmSync(path, { force: true });
  return {
    pid,
    mode: entry.slice(0, -4),
    status: signalDelivered ? "stopped" : "exited-without-signal",
    leaderMissing: leader === null,
    initialMemberCount: initialMembers.length,
    signal: signalDelivered ? "SIGTERM" : null,
    signalDelivered,
    signalTargetPid,
    signalTargetRole,
    stopGraceMs,
    automaticEscalation: false,
    exitConfirmed
  };
}

const LEASE_FILES = ["run-id", "mode", "run-dir", "token", "pid"];

function readActiveLease(activeLease, h6Root) {
  let stat;
  try {
    stat = lstatSync(activeLease);
  } catch (error) {
    if (error?.code === "ENOENT") return { exists: false, owned: false, ownerRunId: null, token: null, pid: null };
    throw error;
  }
  if (stat.isSymbolicLink() || !stat.isDirectory()) throw new Error(`refusing symlinked or non-directory active lease ${activeLease}`);
  const readRequired = (name, trim = true) => {
    const value = readFileSync(join(activeLease, name), "utf8");
    return trim ? value.trim() : value;
  };
  const ownerRunId = readRequired("run-id");
  const mode = readRequired("mode");
  const ownerRunDir = readRequired("run-dir", false);
  const token = readRequired("token");
  if (!/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(ownerRunId) ||
      !["clock-rate", "clock-watch", "soak", "soak-watch", "suspend-watch"].includes(mode) ||
      ownerRunDir !== join(h6Root, ownerRunId) || token === "") {
    throw new Error(`active lease owner metadata is malformed at ${activeLease}; manual recovery is required`);
  }
  let pid = null;
  try {
    pid = Number.parseInt(readRequired("pid"), 10);
    if (!Number.isSafeInteger(pid) || pid <= 1) throw new Error("invalid lease PID");
  } catch (error) {
    if (error?.code !== "ENOENT") throw new Error(`active lease PID is malformed at ${activeLease}`);
  }
  return { exists: true, owned: false, ownerRunId, mode, ownerRunDir, token, pid };
}

export function assertRecordedGroupExit({ runId, runDir, pid, allowLeaseAbsent = false }) {
  if (!Number.isSafeInteger(pid) || pid <= 1) throw new Error("recorded group exit requires a valid PID");
  const stop = JSON.parse(readFileSync(join(runDir, "stop.json"), "utf8"));
  const ownerMatches = stop?.runId === runId && (stop.activeLeaseOwner === runId ||
    (allowLeaseAbsent && stop.activeLeaseOwner === null && stop.activeLeaseAlreadyAbsent === true));
  const proven = ownerMatches && stop.activeLeaseReleased === false && stop.leaseRecoveryRequired === true &&
    Array.isArray(stop.remainingPidFiles) && stop.remainingPidFiles.length === 0 &&
    Array.isArray(stop.stopped) && stop.stopped.some((entry) => entry?.pid === pid &&
      entry.exitConfirmed === true && ["stopped", "stale-pid", "exited-without-signal"].includes(entry.status));
  if (!proven) throw new Error(`stop.json does not prove recorded exit of collector PID ${pid} for ${runId}`);
  let leader = null;
  try {
    leader = readProcess(pid);
  } catch (error) {
    if (!isMissingProcess(error)) throw error;
  }
  if (leader !== null || processGroupAlive(pid)) {
    throw new Error(`recorded collector PID ${pid} or its process group is still present; lease retained`);
  }
  return { pid, stop };
}

const PROBE_CLEANUP_MODES = new Set(["clock-rate", "clock-watch", "suspend-watch"]);

function readConfirmedCleanup(runDir, runId) {
  const path = join(runDir, "cleanup.json");
  const receipt = JSON.parse(readFileSync(path, "utf8"));
  const ownerPath = join(runDir, "clock-owner.json");
  const owner = existsSync(ownerPath) ? JSON.parse(readFileSync(ownerPath, "utf8")) : null;
  if (receipt?.schema !== 1 || receipt.runId !== runId ||
      !Array.isArray(receipt.remainingProbePods) || receipt.remainingProbePods.length !== 0 ||
      typeof receipt.verifiedOwnerUid !== "string" || receipt.verifiedOwnerUid === "" ||
      (typeof receipt.deletedDaemonSet !== "string" && receipt.alreadyAbsent !== true) ||
      !Number.isFinite(Date.parse(receipt.deletedAt)) || owner === null ||
      owner.runId !== runId || owner.uid !== receipt.verifiedOwnerUid) {
    throw new Error(`cleanup receipt ${path} does not confirm removal of this run's owned probe resources`);
  }
  return { path, receipt };
}

export async function stopDetachedProcesses({ runId, runDir, publish }) {
  const launchLock = join(runDir, ".launch.lock");
  const h6Root = dirname(runDir);
  const activeLease = join(h6Root, ".active.lock");
  try {
    mkdirSync(launchLock);
  } catch (error) {
    if (error?.code === "EEXIST") throw new Error(`another H6 launch or stop holds ${launchLock}; retry after it exits`);
    throw error;
  }
  try {
    let lease;
    let leaseError = null;
    try {
      lease = readActiveLease(activeLease, h6Root);
      lease.owned = lease.exists && lease.ownerRunId === runId;
    } catch (error) {
      leaseError = error;
      lease = { exists: true, owned: false, ownerRunId: null };
    }
    const initialPidEntries = readdirSync(runDir).filter((entry) => entry.endsWith(".pid"));
    const probeOwnershipRecorded = ["clock-owner.json", "clock-owner-candidate.json", "clock-pod-owner.json"]
      .some((name) => existsSync(join(runDir, name)));
    let cleanupReceipt = null;
    let cleanupError = null;
    let recoveredWithoutPid = false;
    let recoveredExitEntries = [];
    if (leaseError === null && initialPidEntries.length === 0 && lease.owned) {
      if (lease.pid === null) {
        leaseError = new Error(`active lease for ${runId} has no PID metadata; manual recovery is required`);
      } else {
        try {
          const proof = assertRecordedGroupExit({ runId, runDir, pid: lease.pid });
          recoveredWithoutPid = true;
          recoveredExitEntries = proof.stop.stopped.filter((entry) => entry?.pid === lease.pid &&
            entry.exitConfirmed === true && ["stopped", "stale-pid", "exited-without-signal"].includes(entry.status));
        } catch (error) {
          leaseError = error;
        }
      }
    } else if (leaseError === null && initialPidEntries.length === 0 && !lease.exists && probeOwnershipRecorded) {
      try {
        const previous = JSON.parse(readFileSync(join(runDir, "stop.json"), "utf8"));
        const provenPids = [...new Set((Array.isArray(previous?.stopped) ? previous.stopped : [])
          .filter((entry) => entry?.exitConfirmed === true &&
            ["stopped", "stale-pid", "exited-without-signal"].includes(entry.status) &&
            Number.isSafeInteger(entry?.pid) && entry.pid > 1).map((entry) => entry.pid))];
        if (provenPids.length !== 1) throw new Error("lease-less probe recovery requires exactly one previously proven collector PID");
        const proof = assertRecordedGroupExit({ runId, runDir, pid: provenPids[0], allowLeaseAbsent: true });
        recoveredExitEntries = proof.stop.stopped.filter((entry) => entry?.pid === provenPids[0] &&
          entry.exitConfirmed === true && ["stopped", "stale-pid", "exited-without-signal"].includes(entry.status));
      } catch (error) {
        leaseError = error;
      }
    }
    const stopped = [...recoveredExitEntries];
    let stopFailed = false;
    for (let pass = 0; pass < 3 && !stopFailed; pass++) {
      const entries = readdirSync(runDir).filter((entry) => entry.endsWith(".pid"));
      if (entries.length === 0) break;
      for (const entry of entries) {
        try {
          stopped.push(await stopOne(runDir, entry, runId));
        } catch (error) {
          stopFailed = true;
          leaseError ??= error;
          stopped.push({ mode: entry.slice(0, -4), status: "stop-failed", error: error.message });
          break;
        }
      }
      if (!stopFailed) await delay(100);
    }
    const remaining = readdirSync(runDir).filter((entry) => entry.endsWith(".pid"));
    if (remaining.length > 0) {
      leaseError ??= new Error(`PID files remain after stop: ${remaining.join(",")}; active lease retained`);
    }
    const cleanupModes = new Set([
      ...(lease.owned ? [lease.mode] : []),
      ...stopped.map((entry) => entry.mode)
    ]);
    if ((probeOwnershipRecorded || [...cleanupModes].some((mode) => PROBE_CLEANUP_MODES.has(mode))) &&
        cleanupReceipt === null) {
      try {
        cleanupReceipt = readConfirmedCleanup(runDir, runId);
      } catch (error) {
        cleanupError = error;
        leaseError ??= error;
      }
    }
    let activeLeaseReleased = false;
    let activeLeaseAlreadyAbsent = !lease.exists;
    if (leaseError === null && cleanupError === null && remaining.length === 0 && lease.owned) {
      try {
        const current = readActiveLease(activeLease, h6Root);
        if (!current.exists) {
          activeLeaseAlreadyAbsent = true;
        } else {
          if (current.ownerRunId !== lease.ownerRunId || current.ownerRunDir !== lease.ownerRunDir ||
              current.token !== lease.token || current.pid !== lease.pid ||
              (lease.pid !== null && !recoveredWithoutPid && !stopped.some((entry) => entry.pid === lease.pid))) {
            throw new Error(`active lease owner or token changed before release for ${runId}; manual recovery is required`);
          }
          for (const name of LEASE_FILES) rmSync(join(activeLease, name), { force: true });
          try {
            rmdirSync(activeLease);
            activeLeaseReleased = true;
          } catch (error) {
            if (error?.code !== "ENOENT") throw error;
            activeLeaseAlreadyAbsent = true;
          }
        }
      } catch (error) {
        leaseError = error;
      }
    }
    const result = {
      schema: 1,
      runId,
      stoppedAt: new Date().toISOString(),
      stopped,
      activeLeaseReleased,
      activeLeaseAlreadyAbsent,
      activeLeaseOwner: lease.exists ? lease.ownerRunId : null,
      probeOwnershipRecorded,
      recoveredWithoutPid,
      cleanupReceipt: cleanupReceipt?.path ?? null,
      cleanupError: cleanupError === null ? null : cleanupError.message,
      leaseConflict: lease.exists && !lease.owned && stopped.some((entry) => entry.status === "stopped"),
      leaseRecoveryRequired: leaseError !== null || cleanupError !== null || remaining.length > 0,
      leaseError: leaseError === null ? null : leaseError.message,
      remainingPidFiles: remaining,
      automaticEscalation: false,
      postWaitRescan: `up to three passes; remaining PID files: ${remaining.join(",") || "none"}`
    };
    await publish(result);
    if (leaseError !== null) throw leaseError;
    if (cleanupError !== null) throw cleanupError;
    if (result.leaseConflict) throw new Error(`processes for ${runId} were stopped while another run held the shared lease; see stop.json`);
    return result;
  } finally {
    rmdirSync(launchLock);
  }
}
