import { zstdDecompressSync } from "node:zlib";
import { contiguity, formatMissingRanges, formatSegment, parseSegment } from "./analysis.js";
import { isIntegrityRefusal } from "./binding.js";
import { heartbeatKey } from "./archive.js";
import { parseRecord, selectBase, type BaseCandidate } from "./backup.js";
import type { CredentialRole, RecoveryConfig, TargetConfig } from "./config.js";
import { fenceKeyFor, parseFence } from "./fence.js";
import { probeExecUser } from "./live.js";
import {
  buildReceipt,
  emptyTimings,
  rtoMinutes,
  type EndOfWalEvidence,
  type Receipt,
  type TargetReached,
} from "./receipt.js";
import {
  classifyReplayOutcome,
  endOfWalPasses,
  historyFileFor,
  lostFoundArg,
  managedBlock,
  permanentAutoConf,
  renderAutoConf,
  walWindowsToStage,
  type SegmentObject,
  type TargetConfig as RestoreTargetConfig,
} from "./restore.js";
import {
  diskPreflight,
  fetchPart,
  loadBase,
  missingParts,
  type DiskPreflight,
  RestoreError,
  type DirectorySpace,
} from "./restore-run.js";
import type { S3Client } from "./s3.js";
import { decrypt } from "./sbenc.js";
import { commandArgv, ExecTransport } from "./transport.js";
import {
  objectPrefix,
  parseHeartbeat,
  walKey,
  type BaseBackupRecord,
  type Heartbeat,
} from "./verify.js";

/**
 * Live end-to-end restore procedure (design §7). Uses `reader` credentials only, authenticates before writing
 * any byte into `PGDATA`, streams base parts into `tar -xf -`, verifies with `pg_verifybackup -n`, stages
 * authenticated WAL into `stagingDir`, runs `pg_ctl` replay with pause/resume, widen-and-retry, and
 * end-of-WAL classification, runs the write probe and tenant checks, finalizes `postgresql.auto.conf`,
 * removes `stagingDir`, stops PostgreSQL cleanly, and emits a versioned `Receipt`.
 */

const HISTORY_MAX_BYTES = 1024 * 1024;
const SEGMENT_REL = /^[0-9A-F]{24}\.zst\.sbenc$/;

export interface RestoreLiveOptions {
  config: RecoveryConfig;
  targetConfig: RestoreTargetConfig;
  targetTime: string;
  allowEarlier: boolean;
  privateKeys: readonly string[];
  targetTransport: ExecTransport;
  makeS3: (target: TargetConfig, role: CredentialRole, prefix: string) => S3Client;
  /** Which target in `config.targets` to read from (defaults to first required target). */
  sourceTargetName?: string;
  toolGitSha?: string;
  imageDigests?: Record<string, string>;
  synthetic?: boolean;
  pollIntervalMs?: number;
  replayTimeoutMs?: number;
  /**
   * Explicit replay budget in minutes (`--replay-timeout-minutes`). When absent, the budget is the
   * profile RTO (2 h standard, 4 h geo); an explicit `replayTimeoutMs` still wins for tests.
   */
  replayTimeoutMinutes?: number;
  walWindowSlackMs?: number;
  now?: () => number;
}

export interface RestoreLiveResult {
  exitCode: 0 | 3;
  receipt: Receipt | null;
  replayTimestamp: string | null;
  checkResults: { name: string; row: string }[];
  widenedRetry: boolean;
  diskPreflight?: DiskPreflight;
  /** `stopTime` of the oldest complete base, reported when the target precedes every base. */
  lastBaseStopTime?: string | null;
  /** Upload time of `lastContiguousSegment`: an upper bound, never the instant of a replayed commit. */
  lastContiguousSegmentUploadedAt?: string | null;
  lastContiguousSegment?: string | null;
  error?: string;
  logTail?: string;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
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
 * Free bytes and filesystem identity of one directory on the target. The device is what tells two paths that
 * share a volume apart from two paths that do not, so the preflight can compare each against its own share.
 */
async function measureDirectory(
  transport: ExecTransport,
  path: string,
): Promise<{ space: DirectorySpace } | { error: string }> {
  const dfRes = await transport.run(["df", "-Pk", path]);
  if (dfRes.code !== 0) return { error: `df ${path} failed: ${dfRes.stderr.trim()}` };
  const statRes = await transport.run(["stat", "-c", "%d", path]);
  if (statRes.code !== 0) return { error: `stat ${path} failed: ${statRes.stderr.trim()}` };
  const device = statRes.stdout.trim();
  if (device === "") return { error: `stat ${path} reported no filesystem identity` };
  return { space: { freeBytes: parseDfAvailableBytes(dfRes.stdout), device } };
}

async function writeWithBackpressure(stream: NodeJS.WritableStream, chunk: Buffer): Promise<void> {
  if (stream.write(chunk)) return;
  await new Promise<void>((resolve, reject) => {
    const onDrain = () => {
      stream.off("error", onError);
      resolve();
    };
    const onError = (err: Error) => {
      stream.off("drain", onDrain);
      reject(err);
    };
    stream.once("drain", onDrain);
    stream.once("error", onError);
  });
}

function openWalPayload(
  sealed: Buffer,
  objectKey: string,
  privateKeys: readonly string[],
  mode: "sbenc1" | "none",
  maxOutputLength: number,
): Buffer {
  const compressed = mode === "none" ? sealed : decrypt({ sealed, objectKey, privateKeys: [...privateKeys] });
  return zstdDecompressSync(compressed, { maxOutputLength });
}

function parseLastCompletedTxFromLog(log: string): string | null {
  const matches = [...log.matchAll(/last completed transaction was at log time ([^\r\n]+)/gi)];
  const last = matches[matches.length - 1];
  return last ? last[1]!.trim() : null;
}

export async function runRestore(options: RestoreLiveOptions): Promise<RestoreLiveResult> {
  const { config, targetConfig, targetTime, allowEarlier, privateKeys, targetTransport, makeS3 } = options;
  const now = options.now ?? (() => Date.now());
  const pollIntervalMs = options.pollIntervalMs ?? 250;
  // One replay budget from the profile RTO (production replay outlasts any fixed bound), with an
  // explicit override; it drives `pg_ctl -t`, the exec deadline and every poll loop below.
  const replayTimeoutMs =
    options.replayTimeoutMs ?? (options.replayTimeoutMinutes ?? rtoMinutes(config.profile)) * 60_000;
  const replayTimeoutSecs = Math.max(1, Math.ceil(replayTimeoutMs / 1000));
  const timings = emptyTimings();

  const fail = (
    error: string,
    extra: Partial<RestoreLiveResult> = {},
  ): RestoreLiveResult => ({
    exitCode: 3,
    receipt: null,
    replayTimestamp: null,
    checkResults: [],
    widenedRetry: false,
    error,
    ...extra,
  });

  // Fail closed before touching PGDATA if encryption is enabled and no private key is supplied (S6).
  if (config.encryption.mode === "sbenc1" && privateKeys.length === 0) {
    return fail("encryption mode sbenc1 requires at least one private key (--key-env)");
  }

  const readTarget = options.sourceTargetName
    ? config.targets.find((t) => t.name === options.sourceTargetName)
    : config.targets.find((t) => t.required);
  if (!readTarget) {
    return fail(`no readable target found${options.sourceTargetName ? ` (${options.sourceTargetName})` : ""}`);
  }

  const prefix = objectPrefix(config.tenant, config.cluster);
  const reader = makeS3(readTarget, "reader", prefix);
  const isLatest = targetTime === "latest";

  let record: BaseBackupRecord;
  let heartbeat: Heartbeat | null = null;
  let availableSegments: SegmentObject[] = [];
  let initialWindow: string[] = [];
  let stagedSet = new Set<string>();
  let totalPlaintextBytes = 0;
  let totalCiphertextBytes = 0;
  let walBytesDownloaded = 0;
  // Per-phase byte counts for receipt rates: base download moves ciphertext, extract writes
  // plaintext tar bytes, WAL fetch moves ciphertext; totals stay cumulative across all phases.
  let baseCiphertextBytes = 0;
  let extractPlaintextBytes = 0;
  let walCiphertextBytes = 0;
  let widenedRetry = false;
  let preflightResult: DiskPreflight | undefined;
  let truncatedAtGap = false;
  let firstMissingSegment: string | null = null;

  // --- Phase 1: resolve ---
  const tResolve = performance.now();
  try {
    if (!targetTransport.probed) {
      const probeTransport = new ExecTransport({
        execFile: (targetTransport as unknown as { execFile: never }).execFile,
        source: {
          ...config.source,
          transport: targetConfig.transport,
          namespace: targetConfig.namespace,
          pod: targetConfig.pod,
          container: targetConfig.container,
          pgdata: targetConfig.pgdata,
          spool: targetConfig.stagingDir,
        },
        privilegePrefix: [],
      });
      const probe = await probeExecUser(probeTransport);
      targetTransport.setPrivilegePrefix(probe);
    }

    const allEntries = await reader.ls(prefix);
    const fenceDir = fenceKeyFor(prefix);
    const fenceEntries = allEntries.filter((e) => e.key.startsWith(fenceDir));
    if (fenceEntries.length !== 1) {
      return fail(`expected exactly one fence entry under ${fenceDir}, found ${fenceEntries.length}`);
    }
    const fenceRel = fenceEntries[0]!.key.slice(fenceDir.length);
    const parsedFence = !fenceRel.includes("/") ? parseFence(fenceRel) : null;
    if (!parsedFence) {
      return fail(`malformed fence entry ${fenceEntries[0]!.key}`);
    }

    // Discover all complete bases (both backup.json and backup.json.sbenc present) and authenticate every one.
    const basePrefix = `${prefix}base/`;
    const baseFiles = new Map<string, Set<string>>();
    for (const entry of allEntries) {
      if (!entry.key.startsWith(basePrefix)) continue;
      const rest = entry.key.slice(basePrefix.length);
      const slash = rest.indexOf("/");
      if (slash <= 0) continue;
      const backupId = rest.slice(0, slash);
      const file = rest.slice(slash + 1);
      const set = baseFiles.get(backupId) ?? new Set<string>();
      set.add(file);
      baseFiles.set(backupId, set);
    }

    const candidates: BaseCandidate[] = [];
    for (const [backupId, files] of baseFiles) {
      if (!files.has("backup.json") || !files.has("backup.json.sbenc")) continue;
      const loaded = await loadBase({
        source: reader,
        prefix,
        backupId,
        privateKeys,
        mode: config.encryption.mode,
      });
      if (loaded.systemIdentifier !== parsedFence.systemIdentifier || loaded.timeline !== parsedFence.timeline) {
        return fail(
          `base ${backupId} (${loaded.systemIdentifier}/${loaded.timeline}) disagrees with fence (${parsedFence.systemIdentifier}/${parsedFence.timeline})`,
        );
      }
      candidates.push({ backupId, record: loaded, complete: true, authenticated: true });
    }

    const selected = selectBase({ candidates, targetTime });
    if (!selected.ok) {
      return fail(selected.reason, { lastBaseStopTime: selected.lastBaseStopTime });
    }
    record = selected.base.record;

    // Load heartbeat if present (used for S11 end-of-wal archive-extent proof).
    const beatKey = heartbeatKey(prefix);
    if (allEntries.some((e) => e.key === beatKey)) {
      try {
        heartbeat = parseHeartbeat(JSON.parse((await reader.get(beatKey)).toString("utf8")));
      } catch (error) {
        // A refused binary is not a missing heartbeat: it is terminal and the outer catch fails the restore.
        if (isIntegrityRefusal(error)) throw error;
        heartbeat = null;
      }
    }

    // Build WAL segment listing and verify contiguity from startSeg.
    const timelineHex = record.timeline.toString(16).toUpperCase().padStart(8, "0");
    const walPrefix = `${prefix}wal/${timelineHex}/`;
    const startSeg = BigInt(record.startSeg);
    const stopSeg = BigInt(record.stopSeg);

    const allWal: SegmentObject[] = allEntries
      .filter((e) => e.key.startsWith(walPrefix))
      .map((e) => ({ rel: e.key.slice(walPrefix.length), lastModified: e.lastModified }))
      .filter((e) => SEGMENT_REL.test(e.rel))
      .map((e) => ({ name: e.rel.slice(0, 24), lastModified: e.lastModified }))
      .filter((e) => {
        const parsed = parseSegment(e.name, record.walSegmentSize);
        return parsed !== null && parsed.timeline === record.timeline && parsed.index >= startSeg;
      })
      .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));

    const segLastModified = new Map<bigint, string>();
    for (const seg of allWal) {
      const parsed = parseSegment(seg.name, record.walSegmentSize)!;
      segLastModified.set(parsed.index, seg.lastModified);
    }

    // The staging window first: instant targets stage through the first segment whose upload
    // time exceeds T + slack (and at least through stopSeg); latest stages everything. Contiguity
    // is required only from startSeg through the window end, so a gap entirely after the target no
    // longer refuses a PITR the continuous chain fully covers; latest keeps the through-newest rule.
    const startSegName = formatSegment(record.timeline, startSeg, record.walSegmentSize);
    const fullWindow = new Set(
      walWindowsToStage({
        segments: allWal,
        targetTime: isLatest ? null : targetTime,
        latest: isLatest,
        startSeg: startSegName,
        slackMs: options.walWindowSlackMs,
      }),
    );
    for (const seg of allWal) {
      const parsed = parseSegment(seg.name, record.walSegmentSize)!;
      if (parsed.index <= stopSeg) fullWindow.add(seg.name);
    }
    let windowEnd = stopSeg;
    for (const name of fullWindow) {
      const parsed = parseSegment(name, record.walSegmentSize)!;
      if (parsed.index > windowEnd) windowEnd = parsed.index;
    }

    // `contiguity` always walks to the newest name it sees, so only the window (through the
    // window end) is passed in: names beyond it must not fail this restore.
    const windowNames = allWal
      .filter((seg) => parseSegment(seg.name, record.walSegmentSize)!.index <= windowEnd)
      .map((s) => s.name);
    const chain = contiguity({
      names: windowNames,
      timeline: record.timeline,
      walSegmentSize: record.walSegmentSize,
      from: startSeg,
      through: windowEnd,
    });

    if (!chain.complete) {
      const missingText = formatMissingRanges(chain.missing, record.timeline, record.walSegmentSize);
      const lastContig = chain.lastContiguous;
      firstMissingSegment =
        chain.missing.length > 0 ? formatSegment(record.timeline, chain.missing[0]!, record.walSegmentSize) : null;
      const lastInstant =
        lastContig !== null && lastContig >= stopSeg
          ? (segLastModified.get(lastContig) ?? record.stopTime)
          : null;
      const lastSegmentName =
        lastContig !== null && lastContig >= stopSeg
          ? formatSegment(record.timeline, lastContig, record.walSegmentSize)
          : null;
      if (lastContig === null || lastContig < stopSeg) {
        return fail(`base ${record.backupId} cannot reach consistency: missing WAL ${missingText}`, {
          lastContiguousSegmentUploadedAt: null,
          lastContiguousSegment: null,
        });
      }
      if (!allowEarlier) {
        return fail(
          `WAL gap before target (missing ${missingText}); last contiguous segment ${lastSegmentName ?? "unknown"} was uploaded at ${lastInstant ?? "unknown"} (an upload-time upper bound, not the last replayed commit; pass --allow-earlier to restore before the gap)`,
          { lastContiguousSegmentUploadedAt: lastInstant, lastContiguousSegment: lastSegmentName },
        );
      }
      // Restrict to the continuous chain before the gap.
      availableSegments = allWal.filter((seg) => {
        const parsed = parseSegment(seg.name, record.walSegmentSize)!;
        return parsed.index <= lastContig;
      });
      truncatedAtGap = true;
    } else {
      if (chain.lastSegment === null || chain.lastSegment < stopSeg) {
        return fail(`base ${record.backupId} has incomplete WAL coverage through stopSeg ${stopSeg}`);
      }
      // Contiguity stays window-scoped (P1-1), but the full chain is retained so the
      // single widen-and-retry can stage segments beyond the first window (S3).
      availableSegments = [...allWal];
    }

    // Require history file presence up front for timeline > 1.
    const historyName = historyFileFor(record.timeline);
    if (historyName !== null) {
      const histKey = walKey(prefix, historyName);
      if (!allEntries.some((e) => e.key === histKey)) {
        return fail(`timeline ${record.timeline} requires ${histKey}, which is absent from the archive`);
      }
    }

    const chosen = new Set(
      walWindowsToStage({
        segments: availableSegments,
        targetTime: isLatest ? null : targetTime,
        latest: isLatest,
        startSeg: startSegName,
        slackMs: options.walWindowSlackMs,
      }),
    );
    // Always include [startSeg..stopSeg] for base consistency (-X none).
    for (const seg of availableSegments) {
      const parsed = parseSegment(seg.name, record.walSegmentSize)!;
      if (parsed.index <= stopSeg) chosen.add(seg.name);
    }
    initialWindow = availableSegments.map((s) => s.name).filter((name) => chosen.has(name));

    // Prepare target directories (create if missing, mode 0700) and refuse non-empty pgdata.
    const mkPgdata = await targetTransport.run(["mkdir", "-p", targetConfig.pgdata]);
    if (mkPgdata.code !== 0) return fail(`mkdir ${targetConfig.pgdata} failed: ${mkPgdata.stderr.trim()}`);
    await targetTransport.run(["chmod", "0700", targetConfig.pgdata]);

    const mkStaging = await targetTransport.run(["mkdir", "-p", targetConfig.stagingDir]);
    if (mkStaging.code !== 0) return fail(`mkdir ${targetConfig.stagingDir} failed: ${mkStaging.stderr.trim()}`);
    await targetTransport.run(["chmod", "0700", targetConfig.stagingDir]);

    const lsPgdata = await targetTransport.run(["ls", "-A", targetConfig.pgdata]);
    if (lsPgdata.code !== 0) return fail(`ls ${targetConfig.pgdata} failed: ${lsPgdata.stderr.trim()}`);
    const existingEntries = lsPgdata.stdout
      .split(/\r?\n/)
      .map((s) => s.trim())
      .filter((s) => s.length > 0);
    const nonLostFound = existingEntries.filter((e) => e !== "lost+found");
    if (nonLostFound.length > 0) {
      return fail(`target pgdata ${targetConfig.pgdata} is not empty: found ${nonLostFound.slice(0, 5).join(", ")}`);
    }

    // Disk preflight (design §7 step 1) for BOTH directories: `stagingDir` may be a different volume
    // (design §3.2), so a single `df` on `pgdata` would pass while WAL staging filled its own filesystem.
    const pgdataSpace = await measureDirectory(targetTransport, targetConfig.pgdata);
    if ("error" in pgdataSpace) return fail(pgdataSpace.error);
    const stagingSpace = await measureDirectory(targetTransport, targetConfig.stagingDir);
    if ("error" in stagingSpace) return fail(stagingSpace.error);
    preflightResult = await diskPreflight({
      record,
      stagedSegments: initialWindow.length,
      pgdata: pgdataSpace.space,
      staging: stagingSpace.space,
    });
    if (!preflightResult.ok) {
      return fail(`insufficient disk space on target: ${preflightResult.findings.join("; ")}`, {
        diskPreflight: preflightResult,
      });
    }

    // Every recorded part must be present with its recorded ciphertext size before `tar` starts: fetching
    // them one at a time left a partial PGDATA behind, which then blocked every retry.
    const missingKeys = missingParts(record, allEntries, prefix);
    if (missingKeys.length > 0) {
      return fail(
        `base ${record.backupId} is missing ${missingKeys.length} part(s): ${missingKeys
          .slice(0, 5)
          .map((part) => part.name)
          .join(", ")}`,
        { diskPreflight: preflightResult },
      );
    }
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
  timings.resolve = Math.round(performance.now() - tResolve);

  // --- Phase 2: baseDownload + extract ---
  try {
    if (record.parts.length === 0) {
      return fail(`base backup ${record.backupId} has zero parts`);
    }
    // Authenticate part 0 BEFORE spawning tar or writing a single byte into PGDATA (design §6).
    const tDown0 = performance.now();
    const firstPartBytes = await fetchPart({
      source: reader,
      prefix,
      backupId: record.backupId,
      part: record.parts[0]!,
      privateKeys,
      mode: config.encryption.mode,
    });
    timings.baseDownload += Math.round(performance.now() - tDown0);
    totalPlaintextBytes += firstPartBytes.length;
    totalCiphertextBytes += record.parts[0]!.ciphertextBytes;
    baseCiphertextBytes += record.parts[0]!.ciphertextBytes;
    extractPlaintextBytes += firstPartBytes.length;

    const tarProc = await targetTransport.spawn(commandArgv.tarExtract(targetConfig.pgdata));
    const tarErr: Buffer[] = [];
    tarProc.stderr.on("data", (chunk: Buffer) => tarErr.push(Buffer.from(chunk)));
    tarProc.stdout.resume();

    try {
      const tExt0 = performance.now();
      await writeWithBackpressure(tarProc.stdin, firstPartBytes);
      timings.extract += Math.round(performance.now() - tExt0);

      for (let i = 1; i < record.parts.length; i++) {
        const part = record.parts[i]!;
        const tDown = performance.now();
        const raw = await fetchPart({
          source: reader,
          prefix,
          backupId: record.backupId,
          part,
          privateKeys,
          mode: config.encryption.mode,
        });
        timings.baseDownload += Math.round(performance.now() - tDown);
        totalPlaintextBytes += raw.length;
        totalCiphertextBytes += part.ciphertextBytes;
        baseCiphertextBytes += part.ciphertextBytes;
        extractPlaintextBytes += raw.length;

        const tExt = performance.now();
        await writeWithBackpressure(tarProc.stdin, raw);
        timings.extract += Math.round(performance.now() - tExt);
      }

      const tEnd = performance.now();
      await new Promise<void>((resolve, reject) => {
        tarProc.stdin.once("error", reject);
        tarProc.stdin.end(() => resolve());
      });
      const tarExit = await tarProc.exit;
      timings.extract += Math.round(performance.now() - tEnd);
      if (tarExit.code !== 0) {
        return fail(`tar extract exited ${tarExit.code}: ${Buffer.concat(tarErr).toString("utf8").trim()}`);
      }
    } catch (error) {
      tarProc.kill("SIGTERM");
      await tarProc.exit.catch(() => {});
      throw error;
    }

    const tVerify = performance.now();
    const lsAfter = await targetTransport.run(["ls", "-A", targetConfig.pgdata]);
    const entriesAfter = lsAfter.stdout
      .split(/\r?\n/)
      .map((s) => s.trim())
      .filter((s) => s.length > 0);
    const verifyRes = await targetTransport.run(
      commandArgv.pgVerifybackup(targetConfig.pgdata, lostFoundArg(entriesAfter)),
      { timeoutMs: targetTransport.transferTimeoutMs },
    );
    timings.extract += Math.round(performance.now() - tVerify);
    if (verifyRes.code !== 0) {
      return fail(`pg_verifybackup failed (${verifyRes.code}): ${verifyRes.stderr.trim() || verifyRes.stdout.trim()}`);
    }
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error), { diskPreflight: preflightResult });
  }

  // --- Phase 3: WAL staging helper ---
  const timelineHex = record.timeline.toString(16).toUpperCase().padStart(8, "0");
  const walPrefix = `${prefix}wal/${timelineHex}/`;

  const stageSegmentNames = async (names: readonly string[]): Promise<void> => {
    const tWal = performance.now();
    for (const name of names) {
      if (stagedSet.has(name)) continue;
      const key = `${walPrefix}${name}.zst.sbenc`;
      const sealed = await reader.get(key);
      const plaintext = openWalPayload(sealed, key, privateKeys, config.encryption.mode, record.walSegmentSize);
      if (plaintext.length !== record.walSegmentSize) {
        throw new RestoreError([
          `${key} decompressed to ${plaintext.length} bytes, expected walSegmentSize ${record.walSegmentSize}`,
        ]);
      }
      await targetTransport.writeSpoolFile(name, plaintext);
      stagedSet.add(name);
      walBytesDownloaded += plaintext.length;
      totalPlaintextBytes += plaintext.length;
      totalCiphertextBytes += sealed.length;
      walCiphertextBytes += sealed.length;
    }
    timings.walFetch += Math.round(performance.now() - tWal);
  };

  try {
    await stageSegmentNames(initialWindow);
    const historyName = historyFileFor(record.timeline);
    if (historyName !== null) {
      const tHist = performance.now();
      const histKey = walKey(prefix, historyName);
      const sealed = await reader.get(histKey);
      const plaintext = openWalPayload(sealed, histKey, privateKeys, config.encryption.mode, HISTORY_MAX_BYTES);
      await targetTransport.writeSpoolFile(historyName, plaintext);
      totalPlaintextBytes += plaintext.length;
      totalCiphertextBytes += sealed.length;
      walCiphertextBytes += sealed.length;
      timings.walFetch += Math.round(performance.now() - tHist);
    }
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error), { diskPreflight: preflightResult });
  }

  // --- Phase 4 & 5: Configure + Replay + Promote ---
  let existingAutoConf = "";
  let targetReached: TargetReached = isLatest ? "latest" : "instant";
  let endOfWalEvidence: EndOfWalEvidence | undefined;
  let replayTimestamp: string | null = null;
  let pgStarted = false;

  const startPg = async (): Promise<{ code: number; stderr: string; postmasterAlive: boolean }> => {
    // Classify only the current attempt's log: drop the previous attempt's lines first, so a retry
    // is never routed by the first attempt's "recovery ended before configured recovery target".
    try {
      await targetTransport.run(commandArgv.rm(`${targetConfig.stagingDir}/postgres.log`));
    } catch (error) {
      if (isIntegrityRefusal(error)) throw error;
    }
    const argv = commandArgv.pgCtl(
      targetConfig.pgdata,
      "-l",
      `${targetConfig.stagingDir}/postgres.log`,
      "-w",
      "-t",
      String(replayTimeoutSecs),
      "start",
      targetConfig.postgresOptions,
    );
    try {
      const res = await targetTransport.run(argv, { timeoutMs: replayTimeoutMs });
      if (res.code !== 0 && (await aliveOrFallback(false))) {
        // `pg_ctl -w` timed out but the postmaster is recovering: unknown state, not a refusal.
        pgStarted = true;
        return { code: res.code, stderr: res.stderr, postmasterAlive: true };
      }
      return { code: res.code, stderr: res.stderr, postmasterAlive: false };
    } catch (error) {
      // An integrity refusal is terminal even when the postmaster happens to be alive.
      if (isIntegrityRefusal(error)) throw error;
      // The exec itself failed (deadline, transport): the postmaster may still have been launched.
      if (await aliveOrFallback(false)) {
        pgStarted = true;
        return { code: -1, stderr: error instanceof Error ? error.message : String(error), postmasterAlive: true };
      }
      throw error;
    }
  };

  /**
   * Only `pg_ctl status` exit 3 ("no server running") confirms the postmaster is down; exit 0 and any
   * other result (transport error, inaccessible data directory) count as alive, so the check fails closed.
   */
  const postmasterAlive = async (): Promise<boolean> => {
    const status = await targetTransport.run(commandArgv.pgCtl(targetConfig.pgdata, "status"));
    return status.code !== 3;
  };

  /**
   * The replay handlers' shared rule: a transport answer that could not be obtained falls back to the
   * caller's conservative default, but an integrity refusal is rethrown before that fallback — the binary
   * that would answer the next probe is the refused one, so processing must not continue on a guess.
   */
  const aliveOrFallback = async (fallback: boolean): Promise<boolean> => {
    try {
      return await postmasterAlive();
    } catch (error) {
      if (isIntegrityRefusal(error)) throw error;
      return fallback;
    }
  };

  /** The log tail when it can be read, empty when it cannot — except that an integrity refusal propagates. */
  const tailOrEmpty = async (): Promise<string> => {
    try {
      return await targetTransport.readLogTail();
    } catch (error) {
      if (isIntegrityRefusal(error)) throw error;
      return "";
    }
  };

  /**
   * Confirmed shutdown: `pg_ctl -m fast -t <budget> stop` must exit 0 and the postmaster must be
   * gone before the volume is handed over. Returns ok=false with the log tail when the server
   * cannot be confirmed down; callers then refuse with exit 3 and no receipt.
   */
  const stopPg = async (): Promise<{ ok: boolean; logTail?: string }> => {
    if (!pgStarted) return { ok: true };
    const stopRes = await targetTransport.run(
      commandArgv.pgCtl(targetConfig.pgdata, "-m", "fast", "-t", String(replayTimeoutSecs), "stop"),
      { timeoutMs: replayTimeoutMs },
    );
    if (stopRes.code !== 0) {
      // `pg_ctl stop` exits non-zero when the postmaster already exited on its own (a FATAL end of
      // recovery): that is a confirmed stop, provided `pg_ctl status` agrees it is down.
      if (!(await aliveOrFallback(true))) {
        pgStarted = false;
        return { ok: true };
      }
      const tail = await tailOrEmpty();
      return { ok: false, logTail: tail || stopRes.stderr.trim() || undefined };
    }
    const confirmDeadline = Date.now() + Math.min(30_000, replayTimeoutMs);
    while (Date.now() < confirmDeadline) {
      if (!(await aliveOrFallback(true))) {
        pgStarted = false;
        return { ok: true };
      }
      await sleep(pollIntervalMs);
    }
    const tail = await tailOrEmpty();
    return { ok: false, logTail: tail || undefined };
  };

  /** Stop with confirmation, then refuse: no receipt is ever written over an unconfirmed server. */
  const failAfterStop = async (reason: string, extra: Partial<RestoreLiveResult> = {}): Promise<RestoreLiveResult> => {
    const stopped = await stopPg();
    if (!stopped.ok) {
      return fail(
        `refusing receipt: PostgreSQL could not be confirmed stopped after ${reason} (${stopped.logTail ?? "no log tail"})`,
        { ...extra, logTail: stopped.logTail ?? extra.logTail },
      );
    }
    return fail(reason, extra);
  };

  const writeRecoveryConfig = async (effectiveTargetTime: string | null) => {
    await targetTransport.writePgdataFile("recovery.signal", "");
    const conf = renderAutoConf(
      existingAutoConf,
      managedBlock({
        timeline: record.timeline,
        stagingDir: targetConfig.stagingDir,
        targetTime: effectiveTargetTime,
      }),
    );
    await targetTransport.writePgdataFile("postgresql.auto.conf", conf);
  };

  const waitUntilPromoted = async (): Promise<void> => {
    const deadline = Date.now() + replayTimeoutMs;
    while (Date.now() < deadline) {
      const rec = await targetTransport.run(
        commandArgv.psql(config.source.role, "SELECT pg_is_in_recovery()"),
      );
      if (rec.code === 0 && rec.stdout.trim() === "f") return;
      await sleep(pollIntervalMs);
    }
    throw new Error("timed out waiting for PostgreSQL promotion (pg_is_in_recovery() = f)");
  };

  const readReplayTimestamp = async (): Promise<string | null> => {
    const ts = await targetTransport.run(
      commandArgv.psql(config.source.role, "SELECT COALESCE(pg_last_xact_replay_timestamp()::text, '')"),
    );
    if (ts.code === 0 && ts.stdout.trim() !== "") return ts.stdout.trim();
    const log = await targetTransport.readLogTail();
    return parseLastCompletedTxFromLog(log);
  };

  try {
    existingAutoConf = (await targetTransport.readPgdataFile("postgresql.auto.conf")) ?? "";
    let directToEnd = false;
    if (!isLatest && allowEarlier && truncatedAtGap) {
      const newestAt =
        availableSegments
          .map((s) => s.lastModified)
          .filter(Boolean)
          .sort()
          .pop() ?? null;
      const targetMs = Date.parse(targetTime);
      const newestMs = newestAt !== null ? Date.parse(newestAt) : Number.NaN;
      if (newestAt !== null && !Number.isNaN(targetMs) && !Number.isNaN(newestMs) && targetMs > newestMs) {
        directToEnd = true;
      }
    }
    await writeRecoveryConfig(isLatest || directToEnd ? null : targetTime);

    const tReplay = performance.now();
    const restartAtEndOfWal = async (logTail: string): Promise<RestoreLiveResult | null> => {
      const newestSegmentAt =
        availableSegments
          .map((s) => s.lastModified)
          .filter(Boolean)
          .sort()
          .pop() ?? null;
      // A gap-truncated chain never earns end-of-WAL evidence: a segment needed to reach T is
      // known missing, so upload times and heartbeats cannot prove the archive extends to T.
      const passes = !truncatedAtGap && endOfWalPasses({
        targetTime,
        newestSegmentAt,
        heartbeat,
        timeline: record.timeline,
      });
      if (!passes && !allowEarlier) {
        return fail(
          `recovery ended before target ${targetTime} and archive does not demonstrably extend to ${targetTime} (pass --allow-earlier to restore to end of WAL)`,
          { logTail },
        );
      }
      await writeRecoveryConfig(null);
      const retryStart = await startPg();
      if (retryStart.code !== 0 && !retryStart.postmasterAlive) {
        const retryLog = await targetTransport.readLogTail();
        // Name the current attempt's own FATAL line: the log is reset before every start (P1-7).
        const fatal = retryLog
          .split(/\r?\n/)
          .filter((line) => line.includes("FATAL:"))
          .pop()
          ?.trim();
        const cause = fatal ?? retryStart.stderr.trim();
        return fail(`end-of-wal replay start failed (${retryStart.code}): ${cause}`, {
          logTail: retryLog,
        });
      }
      pgStarted = true;
      await waitUntilPromoted();
      timings.replay = Math.round(performance.now() - tReplay);
      const tProm = performance.now();
      replayTimestamp = await readReplayTimestamp();
      timings.promote = Math.round(performance.now() - tProm);
      targetReached = truncatedAtGap ? "earlier" : "end-of-wal";
      if (passes) {
        endOfWalEvidence = {
          baseTimeline: record.timeline,
          newestSegmentAt,
          heartbeat: heartbeat
            ? {
                checkedAt: heartbeat.checkedAt,
                timeline: heartbeat.timeline,
                unarchivedBytes: heartbeat.unarchivedBytes,
                spoolDepth: heartbeat.spoolDepth,
              }
            : null,
        };
      }
      return null;
    };
    const widenOnce = async (unstaged: string[], logTail: string): Promise<RestoreLiveResult | null> => {
      const pgdataRetry = await measureDirectory(targetTransport, targetConfig.pgdata);
      if ("error" in pgdataRetry) return fail(pgdataRetry.error, { logTail });
      const stagingRetry = await measureDirectory(targetTransport, targetConfig.stagingDir);
      if ("error" in stagingRetry) return fail(stagingRetry.error, { logTail });
      const retryPreflight = await diskPreflight({
        record,
        stagedSegments: availableSegments.length,
        pgdata: pgdataRetry.space,
        staging: stagingRetry.space,
      });
      if (!retryPreflight.ok) {
        return fail(
          `insufficient disk space for widen-and-retry: ${retryPreflight.findings.join("; ")}`,
          { diskPreflight: retryPreflight, logTail },
        );
      }
      await stageSegmentNames(unstaged);
      widenedRetry = true;
      return null;
    };
    if (isLatest || directToEnd) {
      const startRes = await startPg();
      if (startRes.code !== 0 && !startRes.postmasterAlive) {
        const logTail = await targetTransport.readLogTail();
        return fail(`pg_ctl start failed (${startRes.code}): ${startRes.stderr.trim()}`, { logTail });
      }
      pgStarted = true;
      await waitUntilPromoted();
      timings.replay = Math.round(performance.now() - tReplay);
      const tProm = performance.now();
      replayTimestamp = await readReplayTimestamp();
      timings.promote = Math.round(performance.now() - tProm);
      // A gap-truncated chain replays only to the end of the continuous chain: an `earlier`
      // restore, never a `latest` pass, for instant and `latest` requests alike.
      targetReached = truncatedAtGap ? "earlier" : "latest";
    } else {
      let alreadyWidened = false;
      while (true) {
        const startRes = await startPg();
        if (startRes.code === 0 || startRes.postmasterAlive) {
          pgStarted = true;
          // Wait until paused at target (or promoted). Detect a server stop during recovery
          // without waiting for the full deadline: pg_ctl -w start returns once read-only
          // connections are ready, but recovery can still fail afterwards (S2 WAL gap).
          const deadline = Date.now() + replayTimeoutMs;
          let paused = false;
          let stoppedLogTail: string | null = null;
          while (Date.now() < deadline) {
            const state = await targetTransport.run(
              commandArgv.psql(config.source.role, "SELECT pg_get_wal_replay_pause_state()"),
            );
            if (state.code === 0 && state.stdout.trim() === "paused") {
              paused = true;
              break;
            }
            const inRec = await targetTransport.run(
              commandArgv.psql(config.source.role, "SELECT pg_is_in_recovery()"),
            );
            if (inRec.code === 0 && inRec.stdout.trim() === "f") break;
            if (state.code !== 0 && inRec.code !== 0) {
              const probeTail = await targetTransport.readLogTail();
              if (probeTail && /fatal|shut|postmaster|recovery ended/i.test(probeTail)) {
                stoppedLogTail = probeTail;
                break;
              }
            }
            await sleep(pollIntervalMs);
          }
          if (!paused && stoppedLogTail !== null) {
            const unstagedProbe = availableSegments.map((s) => s.name).filter((n) => !stagedSet.has(n));
            const probeOutcome = classifyReplayOutcome({
              paused: false,
              fatal: stoppedLogTail,
              stagedThroughTarget: unstagedProbe.length === 0,
              hasNewerSegments: unstagedProbe.length > 0,
              alreadyWidened,
            });
            if (probeOutcome.action === "refuse") {
              return failAfterStop(`replay stopped: ${probeOutcome.reason}`, { logTail: stoppedLogTail });
            }
            if (probeOutcome.action === "widen-and-retry") {
              const stoppedForWiden = await stopPg();
              if (!stoppedForWiden.ok) {
                return fail(
                  `refusing receipt: PostgreSQL could not be confirmed stopped before widen-and-retry (${stoppedForWiden.logTail ?? "no log tail"})`,
                  { logTail: stoppedForWiden.logTail ?? stoppedLogTail },
                );
              }
              const widenFail = await widenOnce(unstagedProbe, stoppedLogTail);
              if (widenFail) return widenFail;
              alreadyWidened = true;
              continue;
            }
            const stoppedForEnd = await stopPg();
            if (!stoppedForEnd.ok) {
              return fail(
                `refusing receipt: PostgreSQL could not be confirmed stopped before the end-of-WAL restart (${stoppedForEnd.logTail ?? "no log tail"})`,
                { logTail: stoppedForEnd.logTail ?? stoppedLogTail },
              );
            }
            const endFail = await restartAtEndOfWal(stoppedLogTail);
            if (endFail) return endFail;
            break;
          }
          if (!paused) {
            const logTail = await targetTransport.readLogTail();
            return failAfterStop("PostgreSQL did not pause at configured recovery_target_time", { logTail });
          }
          replayTimestamp = await readReplayTimestamp();
          timings.replay = Math.round(performance.now() - tReplay);

          const tProm = performance.now();
          const resumeRes = await targetTransport.run(
            commandArgv.psql(config.source.role, "SELECT pg_wal_replay_resume()"),
          );
          if (resumeRes.code !== 0) {
            const logTail = await targetTransport.readLogTail();
            return failAfterStop(`pg_wal_replay_resume() failed: ${resumeRes.stderr.trim()}`, { logTail });
          }
          await waitUntilPromoted();
          timings.promote = Math.round(performance.now() - tProm);
          targetReached = "instant";
          break;
        }

        // pg_ctl start exited non-zero: inspect server log and classify per design §7 step 5.
        const logTail = await targetTransport.readLogTail();
        const unstaged = availableSegments.map((s) => s.name).filter((n) => !stagedSet.has(n));
        const outcome = classifyReplayOutcome({
          paused: false,
          fatal: logTail,
          stagedThroughTarget: unstaged.length === 0,
          hasNewerSegments: unstaged.length > 0,
          alreadyWidened,
        });

        if (outcome.action === "refuse") {
          return fail(`replay failed: ${outcome.reason}`, { logTail });
        }

        if (outcome.action === "widen-and-retry") {
          const widenFail = await widenOnce(unstaged, logTail);
          if (widenFail) return widenFail;
          alreadyWidened = true;
          continue;
        }

        // outcome.action === "end-of-wal": restart without target settings (S11 / S2).
        const endFail = await restartAtEndOfWal(logTail);
        if (endFail) return endFail;
        break;
      }
    }

    // --- Phase 6: write probe, tenant checks, finalize, stop ---
    const tChecks = performance.now();
    const versionRes = await targetTransport.run(
      commandArgv.psql(config.source.role, "SHOW server_version"),
    );
    const postgresVersion = versionRes.code === 0 ? versionRes.stdout.trim() : "unknown";

    const probeRes = await targetTransport.run(
      commandArgv.psql(config.source.role, "CREATE TEMP TABLE sentbase_recovery_probe (ok int)"),
    );
    if (probeRes.code !== 0) {
      return failAfterStop(`write probe failed (${probeRes.code}): ${probeRes.stderr.trim()}`);
    }

    const checkResults: { name: string; row: string }[] = [];
    for (const check of config.checks) {
      const cleanedSql = check.sql.trim().replace(/;$/, "");
      const res = await targetTransport.run(commandArgv.psql(config.source.role, cleanedSql), {
        timeoutMs: targetTransport.transferTimeoutMs,
      });
      if (res.code !== 0) {
        return failAfterStop(`tenant check ${check.name} failed (${res.code}): ${res.stderr.trim()}`);
      }
      const rows = res.stdout
        .split(/\r?\n/)
        .map((line) => line.trim())
        .filter((line) => line.length > 0);
      if (rows.length !== 1) {
        return failAfterStop(
          `tenant check ${check.name} returned ${rows.length} row(s), expected 1 (stdout=${JSON.stringify(res.stdout.slice(0, 200))}, stderr=${JSON.stringify(res.stderr.slice(0, 200))})`,
        );
      }
      checkResults.push({ name: check.name, row: rows[0]! });
    }

    // Permanent postgresql.auto.conf (archive_mode = off), remove stagingDir, stop cleanly. The
    // receipt is written only after the server is confirmed down.
    await targetTransport.writePgdataFile("postgresql.auto.conf", permanentAutoConf(existingAutoConf));
    await targetTransport.run(["rm", "-rf", targetConfig.stagingDir]);
    const stoppedFinal = await stopPg();
    if (!stoppedFinal.ok) {
      return fail(
        `refusing receipt: PostgreSQL could not be confirmed stopped (${stoppedFinal.logTail ?? "no log tail"})`,
        { logTail: stoppedFinal.logTail },
      );
    }
    timings.checks = Math.max(1, Math.round(performance.now() - tChecks));

    const stopMs = Date.parse(record.stopTime);
    const baseAgeMinutes = Number.isNaN(stopMs) ? 0 : Math.max(0, Math.round((now() - stopMs) / 60_000));
    const receipt = buildReceipt({
      tenant: config.tenant,
      cluster: config.cluster,
      profile: config.profile,
      toolGitSha: options.toolGitSha ?? "unknown",
      imageDigests: options.imageDigests ?? {},
      postgresVersion,
      databaseBytes: record.uncompressedBytes,
      base: { backupId: record.backupId, ageMinutes: baseAgeMinutes, bytes: record.uncompressedBytes },
      wal: { segments: stagedSet.size, bytes: walBytesDownloaded },
      targetTime,
      targetReached,
      ...(endOfWalEvidence ? { endOfWalEvidence } : {}),
      // The gap fields ride only on `earlier`: a pause exactly at T with a later gap in the
      // window is a clean `instant` pass, since replay never needed the truncated tail.
      ...(targetReached === "earlier" && truncatedAtGap && firstMissingSegment
        ? { allowEarlier: true as const, gapSegment: firstMissingSegment }
        : {}),
      kid: record.kid ?? "none",
      bucket: readTarget.bucket,
      failureDomain: readTarget.failureDomain,
      timings,
      verdict: "pass",
      synthetic: options.synthetic ?? false,
      plaintextBytes: totalPlaintextBytes,
      ciphertextBytes: totalCiphertextBytes,
      baseCiphertextBytes,
      extractBytes: extractPlaintextBytes,
      walCiphertextBytes,
      findings: [],
    });

    return {
      exitCode: 0,
      receipt,
      replayTimestamp,
      checkResults,
      widenedRetry,
      diskPreflight: preflightResult,
    };
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    // An integrity refusal is terminal here too: no cleanup probe may downgrade it, and no receipt follows.
    if (isIntegrityRefusal(error)) {
      return fail(message, { diskPreflight: preflightResult });
    }
    let logTail = "";
    try {
      logTail = await tailOrEmpty();
    } catch (tailError) {
      if (isIntegrityRefusal(tailError)) {
        return fail(tailError instanceof Error ? tailError.message : String(tailError), {
          diskPreflight: preflightResult,
        });
      }
    }
    try {
      await stopPg();
    } catch (stopError) {
      if (isIntegrityRefusal(stopError)) {
        return fail(stopError instanceof Error ? stopError.message : String(stopError), {
          diskPreflight: preflightResult,
          logTail: logTail || undefined,
        });
      }
    }
    return fail(message, {
      diskPreflight: preflightResult,
      logTail: logTail || undefined,
    });
  }
}
