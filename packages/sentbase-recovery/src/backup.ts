import { createHash } from "node:crypto";
import { randomBytes } from "node:crypto";
import { readManifestWalRanges, lsnValue } from "./tar.js";
import { stopSegmentOf } from "./analysis.js";
import type { BaseBackupRecord, PartRecord } from "./verify.js";

/**
 * Base backup metadata (design §4). `backup.json` is cleartext and holds no row data, so keyless commands
 * can plan a restore; `backup.json.sbenc` holds the same bytes and is the completion marker.
 */

export const PART_BYTES = 64 * 1024 * 1024;

export function newBackupId(now: number, random: () => Buffer = () => randomBytes(2)): string {
  const stamp = new Date(now).toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "Z");
  return `${stamp}-${random().toString("hex")}`;
}

export function partName(index: number): string {
  return `part-${String(index).padStart(5, "0")}.zst.sbenc`;
}

export function baseKey(prefix: string, backupId: string, name: string): string {
  return `${prefix}base/${backupId}/${name}`;
}

export interface BuildRecordInput {
  backupId: string;
  systemIdentifier: string;
  manifest: string;
  walSegmentSize: number;
  startTime: string;
  stopTime: string;
  uncompressedBytes: number;
  parts: PartRecord[];
  kid: string | null;
  toolVersion: string;
}

/** Reads the WAL range from the manifest, never from `backup_label`, which carries no stop position. */
export function buildBackupRecord(input: BuildRecordInput): BaseBackupRecord {
  const range = readManifestWalRanges(input.manifest);
  const startSeg = lsnValue(range.startLsn) / BigInt(input.walSegmentSize);
  const stopSeg = stopSegmentOf(lsnValue(range.stopLsn), input.walSegmentSize);
  return {
    backupId: input.backupId,
    systemIdentifier: input.systemIdentifier,
    timeline: range.timeline,
    walSegmentSize: input.walSegmentSize,
    startLsn: range.startLsn,
    stopLsn: range.stopLsn,
    startSeg: startSeg.toString(),
    stopSeg: stopSeg.toString(),
    startTime: input.startTime,
    stopTime: input.stopTime,
    uncompressedBytes: input.uncompressedBytes,
    parts: input.parts,
    kid: input.kid,
    toolVersion: input.toolVersion,
  };
}

/** Canonical bytes for both files; the encrypted copy must equal this byte for byte. */
export function serializeRecord(record: BaseBackupRecord): Buffer {
  return Buffer.from(JSON.stringify(record, null, 2) + "\n", "utf8");
}

export function parseRecord(bytes: Buffer | string): BaseBackupRecord {
  const text = typeof bytes === "string" ? bytes : bytes.toString("utf8");
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("backup.json is not JSON");
  }
  const record = parsed as BaseBackupRecord;
  for (const field of [
    "backupId",
    "systemIdentifier",
    "startLsn",
    "stopLsn",
    "startSeg",
    "stopSeg",
    "startTime",
    "stopTime",
  ] as const) {
    if (typeof record[field] !== "string") throw new Error(`backup.json field ${field} is missing`);
  }
  if (!Array.isArray(record.parts)) throw new Error("backup.json parts are missing");
  if (typeof record.walSegmentSize !== "number") throw new Error("backup.json walSegmentSize is missing");
  if (typeof record.timeline !== "number") throw new Error("backup.json timeline is missing");
  return record;
}

export interface BaseCandidate {
  backupId: string;
  record: BaseBackupRecord;
  /** Both `backup.json` and `backup.json.sbenc` are present. */
  complete: boolean;
  /** The staged copy of `backup.json.sbenc` authenticated against `backup.json`. */
  authenticated: boolean;
}

export type SelectRefusal = { ok: false; reason: string; lastRestorableInstant: string | null };
export type SelectResult = { ok: true; base: BaseCandidate };

/**
 * Design §7 step 1: trust nothing that was not authenticated; choose the newest complete base whose
 * `stopTime ≤ T` (the newest overall for `latest`).
 */
export function selectBase(input: {
  candidates: readonly BaseCandidate[];
  targetTime: string | "latest";
}): SelectResult | SelectRefusal {
  const usable = input.candidates.filter((candidate) => candidate.complete && candidate.authenticated);
  if (usable.length === 0) {
    return { ok: false, reason: "no complete, authenticated base backup", lastRestorableInstant: null };
  }
  if (input.targetTime === "latest") {
    const newest = [...usable].sort((a, b) => Date.parse(b.record.stopTime) - Date.parse(a.record.stopTime))[0]!;
    return { ok: true, base: newest };
  }
  const target = Date.parse(input.targetTime);
  if (Number.isNaN(target)) return { ok: false, reason: `invalid target time ${input.targetTime}`, lastRestorableInstant: null };
  const eligible = usable
    .filter((candidate) => Date.parse(candidate.record.stopTime) <= target)
    .sort((a, b) => Date.parse(b.record.stopTime) - Date.parse(a.record.stopTime));
  if (eligible.length === 0) {
    const oldest = [...usable].sort((a, b) => Date.parse(a.record.stopTime) - Date.parse(b.record.stopTime))[0]!;
    return {
      ok: false,
      reason: `target ${input.targetTime} precedes the oldest complete base (${oldest.record.stopTime})`,
      lastRestorableInstant: oldest.record.stopTime,
    };
  }
  return { ok: true, base: eligible[0]! };
}

/** Disk pre-flight of design §7 step 1, printed before anything is downloaded. */
export function requiredBytes(input: {
  uncompressedBytes: number;
  stagedSegments: number;
  walSegmentSize: number;
}): number {
  const staged = input.stagedSegments * input.walSegmentSize;
  const headroom = Math.max(2 * 1024 ** 3, input.uncompressedBytes * 0.2);
  return input.uncompressedBytes + staged + Math.ceil(headroom);
}

export function sha256(bytes: Buffer): string {
  return createHash("sha256").update(bytes).digest("hex");
}
