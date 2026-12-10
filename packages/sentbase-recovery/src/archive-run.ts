import { classifySpoolName, parseLsn, parseSegment } from "./analysis.js";
import { isIntegrityRefusal } from "./binding.js";
import {
  buildHeartbeat,
  checkSegmentSize,
  decideUpload,
  heartbeatKey,
  orderSpool,
  sealObject,
  unarchivedBytes,
} from "./archive.js";
import type { CredentialRole, RecoveryConfig, TargetConfig } from "./config.js";
import { fenceKeyFor, verifyFence } from "./fence.js";
import { readLiveDatabase } from "./live.js";
import { acquireAdvisoryLock, AdvisoryLockError, ARCHIVE_LOCK_KEY } from "./lock.js";
import { kidOf } from "./sbenc.js";
import type { S3Client } from "./s3.js";
import { encrypt } from "./sbenc.js";
import { commandArgv, type ExecTransport } from "./transport.js";
import { objectPrefix, walKey, type Heartbeat } from "./verify.js";

/**
 * Live WAL archiver (`archive once` and `archive run`, design §3.4, §3.6). Holds a long-lived PostgreSQL
 * advisory lock session, checks the prefix fence before every pass, seals and uploads spooled WAL objects
 * to every configured target, removes a spooled file only after every required target is confirmed, and
 * writes `status/archiver.json`.
 */

const NON_SEGMENT_MAX_BYTES = 1024 * 1024;
/** `SizeOfXLogLongPHD` in PostgreSQL is 40 bytes; an untouched post-switch segment sits within 64 bytes. */
const IDLE_PAGE_HEADER_MAX = 64;

export interface ArchiveRunOptions {
  config: RecoveryConfig;
  once: boolean;
  transport: ExecTransport;
  makeS3: (target: TargetConfig, role: CredentialRole, prefix: string) => S3Client;
  now?: () => number;
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
  signal?: AbortSignal;
  onLine?: (line: string) => void;
  lockTimeoutMs?: number;
  maxLoops?: number;
}

export interface ArchiveRunResult {
  exitCode: 0 | 1 | 3;
  lines: string[];
  archived: string[];
  degradedTargets: string[];
  heartbeat: Heartbeat | null;
  error?: string;
}

function defaultSleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function parseDfAvailableBytes(stdout: string): number {
  const lines = stdout
    .split("\n")
    .map((line) => line.trim())
    .filter((line) => line.length > 0);
  if (lines.length < 2) return 0;
  const columns = lines[lines.length - 1]!.split(/\s+/);
  const availKb = Number.parseInt(columns[3] ?? "", 10);
  if (!Number.isFinite(availKb) || availKb < 0) return 0;
  return availKb * 1024;
}

/**
 * `docker exec` exit codes meaning the daemon or container itself failed, not the inner command:
 * the source container is gone mid-run (S4 removes the primary and its volume). Design §3.4 assigns
 * the lost source the lock-loss code: exit 1 with a JSON error line, never an uncaught rejection.
 */
const LOST_SOURCE_CODES = new Set([125, 126, 127, 128]);

function lostSourceCode(detail: string): number | null {
  const match = /(?:\(|\bexited\s+)(12[5678])\b/.exec(detail);
  if (!match) return null;
  const code = Number(match[1]);
  return LOST_SOURCE_CODES.has(code) ? code : null;
}

function lostSourceDetail(raw: string): string {
  const code = lostSourceCode(raw);
  return code === null ? raw : `source container lost mid-run (docker exec exited ${code}): ${raw}`;
}

async function listSpoolNames(transport: ExecTransport): Promise<string[]> {
  const res = await transport.run(["ls", "-1A", transport.spool]);
  if (res.code !== 0) {
    throw new Error(`failed to list spool ${transport.spool} (${res.code}): ${res.stderr.trim()}`);
  }
  return res.stdout
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0 && line !== "." && line !== "..");
}

async function oldestSpoolAgeSeconds(
  transport: ExecTransport,
  acceptedNames: readonly string[],
  nowMs: number,
): Promise<number> {
  if (acceptedNames.length === 0) return 0;
  const nowSec = Math.floor(nowMs / 1000);
  let oldest = nowSec;
  for (const name of acceptedNames) {
    const res = await transport.run(["stat", "-c", "%Y", `${transport.spool}/${name}`]);
    if (res.code !== 0) continue;
    const mtime = Number.parseInt(res.stdout.trim(), 10);
    if (Number.isFinite(mtime) && mtime > 0 && mtime < oldest) {
      oldest = mtime;
    }
  }
  return Math.max(0, nowSec - oldest);
}

async function readStatArchiverLastWal(transport: ExecTransport, role: string): Promise<string> {
  const res = await transport.run(
    commandArgv.psql(role, "SELECT COALESCE(last_archived_wal, '') FROM pg_stat_archiver"),
  );
  if (res.code !== 0) return "";
  return res.stdout.trim();
}

export async function runArchive(options: ArchiveRunOptions): Promise<ArchiveRunResult> {
  const { config, once, transport, makeS3 } = options;
  const now = options.now ?? (() => Date.now());
  const sleep = options.sleep ?? defaultSleep;
  const lines: string[] = [];
  const archived: string[] = [];
  const emit = (payload: Record<string, unknown>) => {
    const line = JSON.stringify(payload);
    lines.push(line);
    options.onLine?.(line);
  };

  // Fail closed before the lock: an sbenc1 config without a usable public key must never archive
  // plaintext under `.sbenc` names. The CLI validates this too, but `runArchive` is a library
  // entry point and every other check here fails closed.
  if (config.encryption.mode === "sbenc1") {
    const key = config.encryption.publicKey ?? null;
    let keyError: string | null = key === null ? "encryption mode sbenc1 requires a public key" : null;
    if (key !== null) {
      try {
        kidOf(key);
      } catch (error) {
        keyError = error instanceof Error ? error.message : String(error);
      }
    }
    if (keyError !== null) {
      const message = `refusing archive: ${keyError}`;
      emit({ event: "error", detail: message });
      return {
        exitCode: 3,
        lines,
        archived,
        degradedTargets: [],
        heartbeat: null,
        error: message,
      };
    }
  }

  let lock;
  try {
    lock = await acquireAdvisoryLock(transport, config.source.role, ARCHIVE_LOCK_KEY, options.lockTimeoutMs);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    emit({ event: "error", detail: message });
    return {
      exitCode: isIntegrityRefusal(error) ? 3 : 1,
      lines,
      archived,
      degradedTargets: [],
      heartbeat: null,
      error: message,
    };
  }

  const prefix = objectPrefix(config.tenant, config.cluster);
  const fenceDir = fenceKeyFor(prefix);
  const publicKey = config.encryption.mode === "sbenc1" ? (config.encryption.publicKey ?? null) : null;
  const targets = config.targets.map((target) => ({
    target,
    writer: makeS3(target, "writer", prefix),
  }));

  let lastArchivedSeg: string | null = null;
  let lastArchivedAt: string | null = null;
  let lastHeartbeatMs = 0;
  let lastHeartbeat: Heartbeat | null = null;
  let lastDegraded: string[] = [];
  let loops = 0;

  try {
    while (true) {
      if (!lock.alive) {
        const message = "advisory lock session ended unexpectedly";
        emit({ event: "error", detail: message });
        return { exitCode: 1, lines, archived, degradedTargets: lastDegraded, heartbeat: lastHeartbeat, error: message };
      }

      const live = await readLiveDatabase(transport, config.source.role);
      if (live.inRecovery) {
        const message = "refusing archive: database is in recovery (standby), not a primary";
        emit({ event: "error", detail: message });
        return { exitCode: 3, lines, archived, degradedTargets: lastDegraded, heartbeat: lastHeartbeat, error: message };
      }

      const degraded = new Set<string>();
      for (const { target, writer } of targets) {
        try {
          const fenceKeys = (await writer.ls(fenceDir)).map((entry) => entry.key);
          const check = verifyFence({
            keys: fenceKeys,
            live: { systemIdentifier: live.systemIdentifier, timeline: live.timeline },
            fenceDir,
          });
          if (!check.ok) {
            if (target.required) {
              emit({ event: "fence-refusal", target: target.name, detail: check.reason });
              return {
                exitCode: 3,
                lines,
                archived,
                degradedTargets: [...degraded],
                heartbeat: lastHeartbeat,
                error: `target ${target.name}: ${check.reason}`,
              };
            }
            degraded.add(target.name);
            emit({ event: "warning", target: target.name, detail: `optional target fence check failed: ${check.reason}` });
          }
        } catch (error) {
          // An integrity refusal is not an unreachable target: the next poll would spawn the same refused bytes.
          if (isIntegrityRefusal(error)) throw error;
          const detail = error instanceof Error ? error.message : String(error);
          if (target.required) {
            emit({ event: "fence-refusal", target: target.name, detail });
            return {
              exitCode: 3,
              lines,
              archived,
              degradedTargets: [...degraded],
              heartbeat: lastHeartbeat,
              error: `target ${target.name}: ${detail}`,
            };
          }
          degraded.add(target.name);
          emit({ event: "warning", target: target.name, detail: `optional target unreachable: ${detail}` });
        }
      }

      const spool = orderSpool(await listSpoolNames(transport));
      for (const unknown of spool.unknown) {
        emit({ event: "warning", file: unknown, detail: "leaving unknown spool entry untouched" });
      }

      for (const file of spool.accepted) {
        if (!lock.alive) {
          const message = "advisory lock session ended mid-pass";
          emit({ event: "error", detail: message });
          return { exitCode: 1, lines, archived, degradedTargets: [...degraded], heartbeat: lastHeartbeat, error: message };
        }
        const kind = classifySpoolName(file.name);
        const cap = kind === "segment" ? live.walSegmentSize + 1 : NON_SEGMENT_MAX_BYTES;
        const raw = await transport.cat(file.name, cap);
        checkSegmentSize({ name: file.name, bytes: raw.length }, live.walSegmentSize);

        const objectKey = walKey(prefix, file.name);
        const sealed = sealObject({
          plaintext: raw,
          objectKey,
          publicKey,
          encrypt: (plaintext, key) => encrypt({ plaintext, objectKey: key, publicKey: publicKey! }),
        });

        const confirmed = new Set<string>();
        for (const { target, writer } of targets) {
          if (degraded.has(target.name)) continue;
          try {
            const existing = await writer.head(objectKey);
            const decision = decideUpload(existing, sealed.ciphertextBytes);
            if (decision.action === "stop") {
              const detail = `target ${target.name}: ${objectKey} ${decision.reason}`;
              emit({ event: "conflict", target: target.name, file: file.name, objectKey, detail });
              return {
                exitCode: 1,
                lines,
                archived,
                degradedTargets: [...degraded],
                heartbeat: lastHeartbeat,
                error: detail,
              };
            }
            if (decision.action === "skip") {
              confirmed.add(target.name);
              continue;
            }
            await writer.put(objectKey, sealed.sealed);
            const after = await writer.head(objectKey);
            if (!after || after.size !== sealed.ciphertextBytes) {
              throw new Error(
                `post-upload verification failed for ${objectKey}: observed ${after?.size ?? "absent"}, expected ${sealed.ciphertextBytes}`,
              );
            }
            confirmed.add(target.name);
          } catch (error) {
            // An integrity refusal is not a target failure: the bytes on disk are not the pinned ones, so a
            // retry or the next spool file would execute them again. It leaves this loop at once.
            if (isIntegrityRefusal(error)) throw error;
            const detail = error instanceof Error ? error.message : String(error);
            if (target.required) {
              emit({ event: "error", target: target.name, file: file.name, detail });
              return {
                exitCode: 1,
                lines,
                archived,
                degradedTargets: [...degraded],
                heartbeat: lastHeartbeat,
                error: `target ${target.name}: ${detail}`,
              };
            }
            degraded.add(target.name);
            emit({ event: "warning", target: target.name, file: file.name, detail: `optional upload failed: ${detail}` });
          }
        }

        const requiredOk = targets.filter((t) => t.target.required).every((t) => confirmed.has(t.target.name));
        if (!requiredOk) {
          const detail = `required target confirmation incomplete for ${file.name}`;
          emit({ event: "error", file: file.name, detail });
          return { exitCode: 1, lines, archived, degradedTargets: [...degraded], heartbeat: lastHeartbeat, error: detail };
        }

        const rmRes = await transport.run(commandArgv.rm(`${config.source.spool}/${file.name}`));
        if (rmRes.code !== 0) {
          const detail = `failed to remove spooled ${file.name} (${rmRes.code}): ${rmRes.stderr.trim()}`;
          emit({ event: "error", file: file.name, detail });
          return { exitCode: 1, lines, archived, degradedTargets: [...degraded], heartbeat: lastHeartbeat, error: detail };
        }
        archived.push(file.name);
        if (kind === "segment") {
          if (lastArchivedSeg === null || file.name > lastArchivedSeg) {
            lastArchivedSeg = file.name;
            lastArchivedAt = new Date(now()).toISOString();
          }
        }
        emit({
          event: "archived",
          file: file.name,
          objectKey,
          plaintextBytes: sealed.plaintextBytes,
          ciphertextBytes: sealed.ciphertextBytes,
          targets: [...confirmed],
          degradedTargets: [...degraded],
        });
      }

      const currentMs = now();
      const heartbeatDue =
        once || lastHeartbeatMs === 0 || currentMs - lastHeartbeatMs >= config.schedule.heartbeatSeconds * 1000;
      if (heartbeatDue) {
        const freshLive = await readLiveDatabase(transport, config.source.role);
        const remainingSpool = orderSpool(await listSpoolNames(transport));
        const spoolDepth = remainingSpool.accepted.length;
        const oldestAge = await oldestSpoolAgeSeconds(
          transport,
          remainingSpool.accepted.map((f) => f.name),
          currentMs,
        );
        const df = await transport.run(["df", "-Pk", config.source.spool]);
        const spoolFreeBytes = df.code === 0 ? parseDfAvailableBytes(df.stdout) : 0;

        if (lastArchivedSeg === null) {
          const requiredTarget = targets.find((t) => t.target.required);
          if (requiredTarget) {
            const tliHex = freshLive.timeline.toString(16).toUpperCase().padStart(8, "0");
            const walPrefix = `${prefix}wal/${tliHex}/`;
            const existingWal = await requiredTarget.writer.ls(walPrefix);
            const segments = existingWal
              .map((entry) => ({
                rel: entry.key.slice(walPrefix.length),
                lastModified: entry.lastModified,
              }))
              .filter((entry) => /^[0-9A-F]{24}\.zst\.sbenc$/.test(entry.rel))
              .sort((a, b) => a.rel.localeCompare(b.rel));
            const newest = segments[segments.length - 1];
            if (newest) {
              lastArchivedSeg = newest.rel.slice(0, 24);
              lastArchivedAt = newest.lastModified || new Date(currentMs).toISOString();
            }
          }
        }

        const statLastWal = await readStatArchiverLastWal(transport, config.source.role);
        let unarchived = 0;
        if (lastArchivedSeg !== null) {
          const parsedSeg = parseSegment(lastArchivedSeg, freshLive.walSegmentSize);
          if (parsedSeg && parsedSeg.timeline === freshLive.timeline) {
            const endLsn = (parsedSeg.index + 1n) * BigInt(freshLive.walSegmentSize);
            const rawDiff = unarchivedBytes(parseLsn(freshLive.currentInsertLsn), endLsn);
            const idleTail =
              spoolDepth === 0 &&
              (statLastWal === "" || statLastWal === lastArchivedSeg) &&
              rawDiff <= IDLE_PAGE_HEADER_MAX;
            unarchived = idleTail ? 0 : rawDiff;
          } else {
            unarchived = unarchivedBytes(parseLsn(freshLive.currentInsertLsn), null);
          }
        } else {
          unarchived = unarchivedBytes(parseLsn(freshLive.currentInsertLsn), null);
        }

        const beat = buildHeartbeat({
          now: currentMs,
          timeline: freshLive.timeline,
          currentInsertLsn: freshLive.currentInsertLsn,
          lastArchivedSeg,
          lastArchivedAt,
          unarchivedBytes: unarchived,
          spoolDepth,
          oldestSpoolFileAgeSeconds: oldestAge,
          spoolFreeBytes,
          degradedTargets: [...degraded].sort(),
        });
        const beatBytes = Buffer.from(JSON.stringify(beat, null, 2) + "\n", "utf8");
        const beatKey = heartbeatKey(prefix);
        for (const { target, writer } of targets) {
          if (degraded.has(target.name)) continue;
          try {
            await writer.put(beatKey, beatBytes);
          } catch (error) {
            // An integrity refusal during this optional write is terminal like any other: the outer catch
            // reports it as exit 3 with the binding's own message instead of a degraded-target warning.
            if (isIntegrityRefusal(error)) throw error;
            const detail = error instanceof Error ? error.message : String(error);
            if (target.required) {
              emit({ event: "error", target: target.name, detail: `heartbeat write failed: ${detail}` });
              return {
                exitCode: 1,
                lines,
                archived,
                degradedTargets: [...degraded],
                heartbeat: lastHeartbeat,
                error: `target ${target.name}: ${detail}`,
              };
            }
            degraded.add(target.name);
            emit({ event: "warning", target: target.name, detail: `optional heartbeat write failed: ${detail}` });
          }
        }
        lastHeartbeat = beat;
        lastHeartbeatMs = currentMs;
        emit({ event: "heartbeat", ...beat });
      }

      lastDegraded = [...degraded].sort();
      loops += 1;
      if (once || options.signal?.aborted || (options.maxLoops !== undefined && loops >= options.maxLoops)) {
        break;
      }

      const sleepOutcome = await Promise.race([
        sleep(config.schedule.pollSeconds * 1000, options.signal).then(() => "slept" as const),
        lock.closed.then(() => "lock-closed" as const),
      ]);
      if (sleepOutcome === "lock-closed" || !lock.alive) {
        const message = "advisory lock session ended while waiting for next poll";
        emit({ event: "error", detail: message });
        return { exitCode: 1, lines, archived, degradedTargets: lastDegraded, heartbeat: lastHeartbeat, error: message };
      }
      if (options.signal?.aborted) break;
    }

    return { exitCode: 0, lines, archived, degradedTargets: lastDegraded, heartbeat: lastHeartbeat };
  } catch (error) {
    // P2-6: every failure inside the runner (transport errors, spool listing, lock session end,
    // S3 errors) ends here with exit 1 and one JSON error line instead of rejecting unhandled.
    // Explicit exits above (fence refusals with 3, lock loss with 1) return before this catch.
    //
    // An integrity refusal is the exception: the binary the runner spawns is not the one it pinned, so no
    // further spawn can be trusted. It reports 3 like the other refusals, and its own message — never a
    // reformatted source-loss detail — because it names the binary and both digests.
    const raw = error instanceof Error ? error.message : String(error);
    const integrity = isIntegrityRefusal(error);
    const detail = integrity ? raw : lostSourceDetail(raw);
    try {
      emit({ event: "error", detail });
    } catch {
      // An observer failure must not turn a reported result into a rejection.
    }
    return {
      exitCode: integrity ? 3 : 1,
      lines,
      archived,
      degradedTargets: lastDegraded,
      heartbeat: lastHeartbeat,
      error: detail,
    };
  } finally {
    await lock.release().catch(() => {
      // Release must never turn a reported result into a rejection.
    });
  }
}
