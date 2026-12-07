import { formatSegment } from "./analysis.js";
import { sealObject } from "./archive.js";
import {
  baseKey,
  buildBackupRecord,
  newBackupId,
  PART_BYTES,
  partName,
  serializeRecord,
} from "./backup.js";
import type { CredentialRole, RecoveryConfig, TargetConfig } from "./config.js";
import { fenceKeyFor, verifyFence } from "./fence.js";
import { readLiveDatabase } from "./live.js";
import { acquireAdvisoryLock, BACKUP_LOCK_KEY } from "./lock.js";
import type { S3Client } from "./s3.js";
import { encrypt, kidOf } from "./sbenc.js";
import { TarReader } from "./tar.js";
import { commandArgv, type ExecTransport } from "./transport.js";
import { objectPrefix, type BaseBackupRecord, type PartRecord } from "./verify.js";

/**
 * Live base backup (`backup run`, design §4). Takes its own advisory lock session, checks the prefix fence,
 * streams `pg_basebackup -Ft -X none --manifest-checksums=SHA256` through `TarReader` while slicing the raw
 * tar stream into 64 MiB independently compressed/encrypted parts, waits until `[startSeg, stopSeg]` are
 * confirmed on every required target, then writes `backup.json` and `backup.json.sbenc`.
 */

const TOOL_VERSION = "0.1.0";
const CLOCK_SQL = "SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')";

export interface BackupRunOptions {
  config: RecoveryConfig;
  transport: ExecTransport;
  makeS3: (target: TargetConfig, role: CredentialRole, prefix: string) => S3Client;
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
  partBytes?: number;
  walWaitTimeoutMs?: number;
  walWaitPollMs?: number;
  lockTimeoutMs?: number;
  toolVersion?: string;
}

export interface BackupRunResult {
  exitCode: 0 | 1 | 3;
  backupId: string | null;
  record: BaseBackupRecord | null;
  durationMs: number;
  ciphertextBytes: number;
  degradedTargets: string[];
  error?: string;
}

function defaultSleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function readClockTimestamp(transport: ExecTransport, role: string): Promise<string> {
  const res = await transport.run(commandArgv.psql(role, CLOCK_SQL));
  if (res.code !== 0) {
    throw new Error(`clock_timestamp() failed (${res.code}): ${res.stderr.trim()}`);
  }
  const stamp = res.stdout.trim();
  if (!stamp) throw new Error("clock_timestamp() returned empty output");
  return stamp;
}

export async function runBackup(options: BackupRunOptions): Promise<BackupRunResult> {
  const { config, transport, makeS3 } = options;
  const now = options.now ?? (() => Date.now());
  const sleep = options.sleep ?? defaultSleep;
  const partBytes = options.partBytes ?? PART_BYTES;
  const walWaitTimeoutMs = options.walWaitTimeoutMs ?? 15 * 60_000;
  const walWaitPollMs = options.walWaitPollMs ?? 1000;
  const startedWall = now();

  let lock;
  try {
    lock = await acquireAdvisoryLock(transport, config.source.role, BACKUP_LOCK_KEY, options.lockTimeoutMs);
  } catch (error) {
    return {
      exitCode: 1,
      backupId: null,
      record: null,
      durationMs: Math.max(0, now() - startedWall),
      ciphertextBytes: 0,
      degradedTargets: [],
      error: error instanceof Error ? error.message : String(error),
    };
  }

  const prefix = objectPrefix(config.tenant, config.cluster);
  const fenceDir = fenceKeyFor(prefix);
  const publicKey = config.encryption.mode === "sbenc1" ? (config.encryption.publicKey ?? null) : null;
  const kid = publicKey === null ? null : kidOf(publicKey);
  const targets = config.targets.map((target) => ({
    target,
    writer: makeS3(target, "writer", prefix),
  }));

  try {
    const live = await readLiveDatabase(transport, config.source.role);
    if (live.inRecovery) {
      return {
        exitCode: 3,
        backupId: null,
        record: null,
        durationMs: Math.max(0, now() - startedWall),
        ciphertextBytes: 0,
        degradedTargets: [],
        error: "refusing backup: database is in recovery (standby), not a primary",
      };
    }

    const degraded = new Set<string>();
    for (const { target, writer } of targets) {
      try {
        const fenceKeys = (await writer.ls(fenceDir)).map((entry) => entry.key);
        const check = verifyFence({
          keys: fenceKeys,
          live: { systemIdentifier: live.systemIdentifier, timeline: live.timeline },
        });
        if (!check.ok) {
          if (target.required) {
            return {
              exitCode: 3,
              backupId: null,
              record: null,
              durationMs: Math.max(0, now() - startedWall),
              ciphertextBytes: 0,
              degradedTargets: [...degraded],
              error: `target ${target.name}: ${check.reason}`,
            };
          }
          degraded.add(target.name);
        }
      } catch (error) {
        const detail = error instanceof Error ? error.message : String(error);
        if (target.required) {
          return {
            exitCode: 3,
            backupId: null,
            record: null,
            durationMs: Math.max(0, now() - startedWall),
            ciphertextBytes: 0,
            degradedTargets: [...degraded],
            error: `target ${target.name}: ${detail}`,
          };
        }
        degraded.add(target.name);
      }
    }

    const backupId = newBackupId(now());
    const startTime = await readClockTimestamp(transport, config.source.role);

    const proc = transport.spawn(commandArgv.pgBasebackup(config.source.replicationRole, backupId));
    proc.stdin.end();
    const stderrChunks: Buffer[] = [];
    let stderrBytes = 0;
    proc.stderr.on("data", (chunk: Buffer) => {
      if (stderrBytes < 64 * 1024) {
        const copy = Buffer.from(chunk);
        stderrChunks.push(copy);
        stderrBytes += copy.length;
      }
    });

    const tarReader = new TarReader();
    let manifestBytes: Buffer | null = null;
    const parts: PartRecord[] = [];
    let totalPlaintextBytes = 0;
    let totalCiphertextBytes = 0;
    let partIndex = 0;
    let pending: Buffer[] = [];
    let pendingLength = 0;

    const uploadRawSlice = async (rawSlice: Buffer): Promise<void> => {
      if (!lock.alive) throw new Error("advisory lock session ended during base backup");
      const name = partName(partIndex);
      const objectKey = baseKey(prefix, backupId, name);
      const sealed = sealObject({
        plaintext: rawSlice,
        objectKey,
        publicKey,
        encrypt: (plaintext, key) => encrypt({ plaintext, objectKey: key, publicKey: publicKey! }),
      });

      for (const { target, writer } of targets) {
        if (degraded.has(target.name)) continue;
        try {
          await writer.put(objectKey, sealed.sealed);
          const confirmed = await writer.head(objectKey);
          if (!confirmed || confirmed.size !== sealed.ciphertextBytes) {
            throw new Error(
              `post-upload verification failed for ${objectKey}: observed ${confirmed?.size ?? "absent"}, expected ${sealed.ciphertextBytes}`,
            );
          }
        } catch (error) {
          if (target.required) throw error;
          degraded.add(target.name);
        }
      }

      parts.push({
        name,
        plaintextBytes: sealed.plaintextBytes,
        ciphertextBytes: sealed.ciphertextBytes,
        sha256: sealed.sha256,
      });
      totalCiphertextBytes += sealed.ciphertextBytes;
      partIndex += 1;
    };

    try {
      for await (const chunk of proc.stdout) {
        const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
        totalPlaintextBytes += buf.length;
        const captured = tarReader.push(buf);
        for (const entry of captured) {
          if (entry.name === "backup_manifest" || entry.name === "./backup_manifest") {
            manifestBytes = entry.bytes;
          }
        }
        pending.push(buf);
        pendingLength += buf.length;

        while (pendingLength >= partBytes) {
          const combined = pending.length === 1 ? pending[0]! : Buffer.concat(pending, pendingLength);
          const slice = combined.subarray(0, partBytes);
          const rest = combined.subarray(partBytes);
          pending = rest.length > 0 ? [rest] : [];
          pendingLength = rest.length;
          await uploadRawSlice(slice);
        }
      }

      if (pendingLength > 0) {
        const tail = pending.length === 1 ? pending[0]! : Buffer.concat(pending, pendingLength);
        pending = [];
        pendingLength = 0;
        await uploadRawSlice(tail);
      }
    } catch (error) {
      proc.kill("SIGTERM");
      await proc.exit.catch(() => {});
      return {
        exitCode: 1,
        backupId,
        record: null,
        durationMs: Math.max(0, now() - startedWall),
        ciphertextBytes: totalCiphertextBytes,
        degradedTargets: [...degraded].sort(),
        error: error instanceof Error ? error.message : String(error),
      };
    }

    const exitRes = await proc.exit;
    if (exitRes.code !== 0) {
      const errText = Buffer.concat(stderrChunks).toString("utf8").trim();
      return {
        exitCode: 1,
        backupId,
        record: null,
        durationMs: Math.max(0, now() - startedWall),
        ciphertextBytes: totalCiphertextBytes,
        degradedTargets: [...degraded].sort(),
        error: `pg_basebackup exited ${exitRes.code}: ${errText || "no stderr"}`,
      };
    }

    try {
      tarReader.end();
    } catch (error) {
      return {
        exitCode: 1,
        backupId,
        record: null,
        durationMs: Math.max(0, now() - startedWall),
        ciphertextBytes: totalCiphertextBytes,
        degradedTargets: [...degraded].sort(),
        error: error instanceof Error ? error.message : String(error),
      };
    }

    if (manifestBytes === null) {
      return {
        exitCode: 1,
        backupId,
        record: null,
        durationMs: Math.max(0, now() - startedWall),
        ciphertextBytes: totalCiphertextBytes,
        degradedTargets: [...degraded].sort(),
        error: "pg_basebackup tar stream contained no backup_manifest entry",
      };
    }

    const stopTime = await readClockTimestamp(transport, config.source.role);
    const record = buildBackupRecord({
      backupId,
      systemIdentifier: live.systemIdentifier,
      manifest: manifestBytes.toString("utf8"),
      walSegmentSize: live.walSegmentSize,
      startTime,
      stopTime,
      uncompressedBytes: totalPlaintextBytes,
      parts,
      kid,
      toolVersion: options.toolVersion ?? TOOL_VERSION,
    });

    // Step 4: wait until every segment in [startSeg, stopSeg] is confirmed on every required target.
    const startSeg = BigInt(record.startSeg);
    const stopSeg = BigInt(record.stopSeg);
    const tliHex = record.timeline.toString(16).toUpperCase().padStart(8, "0");
    const walPrefix = `${prefix}wal/${tliHex}/`;
    const neededKeys: string[] = [];
    for (let idx = startSeg; idx <= stopSeg; idx++) {
      const name = formatSegment(record.timeline, idx, record.walSegmentSize);
      neededKeys.push(`${walPrefix}${name}.zst.sbenc`);
    }

    const requiredTargets = targets.filter((t) => t.target.required);
    const deadline = Date.now() + walWaitTimeoutMs;
    while (true) {
      if (!lock.alive) {
        return {
          exitCode: 1,
          backupId,
          record: null,
          durationMs: Math.max(0, now() - startedWall),
          ciphertextBytes: totalCiphertextBytes,
          degradedTargets: [...degraded].sort(),
          error: "advisory lock session ended while waiting for base WAL segments",
        };
      }
      let allPresent = true;
      for (const { writer } of requiredTargets) {
        const listed = await writer.ls(walPrefix);
        const present = new Set(listed.filter((e) => e.size > 0).map((e) => e.key));
        if (!neededKeys.every((key) => present.has(key))) {
          allPresent = false;
          break;
        }
      }
      if (allPresent) break;
      if (Date.now() >= deadline) {
        return {
          exitCode: 1,
          backupId,
          record: null,
          durationMs: Math.max(0, now() - startedWall),
          ciphertextBytes: totalCiphertextBytes,
          degradedTargets: [...degraded].sort(),
          error: `timed out waiting for WAL segments [${record.startSeg}..${record.stopSeg}] on required targets`,
        };
      }
      await sleep(walWaitPollMs);
    }

    // Write cleartext backup.json, then authenticated backup.json.sbenc (completion marker last).
    const recBytes = serializeRecord(record);
    const jsonKey = baseKey(prefix, backupId, "backup.json");
    const sealedKey = baseKey(prefix, backupId, "backup.json.sbenc");
    const sealedRec = sealObject({
      plaintext: recBytes,
      objectKey: sealedKey,
      publicKey,
      encrypt: (plaintext, key) => encrypt({ plaintext, objectKey: key, publicKey: publicKey! }),
    });

    for (const { target, writer } of targets) {
      if (degraded.has(target.name)) continue;
      try {
        await writer.put(jsonKey, recBytes);
        await writer.put(sealedKey, sealedRec.sealed);
      } catch (error) {
        if (target.required) {
          return {
            exitCode: 1,
            backupId,
            record: null,
            durationMs: Math.max(0, now() - startedWall),
            ciphertextBytes: totalCiphertextBytes,
            degradedTargets: [...degraded].sort(),
            error: `target ${target.name}: ${error instanceof Error ? error.message : String(error)}`,
          };
        }
        degraded.add(target.name);
      }
    }

    return {
      exitCode: 0,
      backupId,
      record,
      durationMs: Math.max(0, now() - startedWall),
      ciphertextBytes: totalCiphertextBytes,
      degradedTargets: [...degraded].sort(),
    };
  } finally {
    await lock.release();
  }
}
