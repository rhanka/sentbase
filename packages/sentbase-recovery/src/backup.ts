import { createHash } from "node:crypto";
import { randomBytes } from "node:crypto";
import { readManifestWalRanges, lsnValue } from "./tar.js";
import { parseLsn, stopSegmentOf } from "./analysis.js";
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

/** RFC 3339 with an optional fraction: what `backup.json` records and what a recovery target may say. */
const INSTANT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})$/;
const BACKUP_ID = /^\d{8}T\d{6}Z-[0-9a-f]{4}$/;
const PART_NAME = /^part-\d{5}\.zst\.sbenc$/;
const MIN_WAL_SEGMENT_BYTES = 1024 * 1024;
const MAX_WAL_SEGMENT_BYTES = 1024 * 1024 * 1024;

function isSupportedWalSegmentSize(size: number): boolean {
  return (
    Number.isInteger(size) &&
    size >= MIN_WAL_SEGMENT_BYTES &&
    size <= MAX_WAL_SEGMENT_BYTES &&
    (size & (size - 1)) === 0
  );
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * An RFC 3339 instant in nanoseconds, or null when it cannot be read. PostgreSQL commit stamps are
 * microseconds while `Date.parse` keeps milliseconds, so two commits in the same millisecond would compare
 * equal and a base stopping after the target would be selected.
 */
export function instantNanos(text: string): bigint | null {
  if (!INSTANT.test(text) || Number.isNaN(Date.parse(text))) return null;
  const dot = text.indexOf(".");
  const zone = text.search(/(?:Z|[+-]\d{2}:\d{2})$/);
  const fraction = dot === -1 ? "" : text.slice(dot + 1, zone);
  const wholeMs = Date.parse(dot === -1 ? text : text.slice(0, dot) + text.slice(zone));
  return BigInt(wholeMs) * 1_000_000n + BigInt(fraction.padEnd(9, "0"));
}

function requireInstant(record: Record<string, unknown>, field: string): void {
  if (typeof record[field] !== "string" || instantNanos(record[field]) === null) {
    throw new Error(`backup.json field ${field} is not an RFC 3339 instant`);
  }
}

export function parseRecord(bytes: Buffer | string): BaseBackupRecord {
  const text = typeof bytes === "string" ? bytes : bytes.toString("utf8");
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("backup.json is not JSON");
  }
  if (!isObject(parsed)) throw new Error("backup.json is not a JSON object");
  const record = parsed as unknown as BaseBackupRecord;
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
  if (!BACKUP_ID.test(record.backupId)) {
    throw new Error("backup.json backupId does not match <yyyymmddThhmmssZ>-<4 hex>");
  }
  requireInstant(parsed, "startTime");
  requireInstant(parsed, "stopTime");
  if (!/^\d{1,20}$/.test(record.startSeg) || !/^\d{1,20}$/.test(record.stopSeg)) {
    throw new Error("backup.json segment indices are not decimal strings");
  }
  if (typeof record.walSegmentSize !== "number" || !isSupportedWalSegmentSize(record.walSegmentSize)) {
    throw new Error("backup.json walSegmentSize must be a power of two from 1 MiB through 1 GiB");
  }
  if (
    typeof record.timeline !== "number" ||
    !Number.isInteger(record.timeline) ||
    record.timeline < 1 ||
    record.timeline > 0xffff_ffff
  ) {
    throw new Error("backup.json timeline must be an integer in 1..0xffffffff");
  }
  const startLsnVal = parseLsn(record.startLsn);
  const stopLsnVal = parseLsn(record.stopLsn);
  if (stopLsnVal <= 0n || startLsnVal > stopLsnVal) {
    throw new Error("backup.json startLsn/stopLsn are not an increasing positive LSN pair");
  }
  const startSegVal = BigInt(record.startSeg);
  const stopSegVal = BigInt(record.stopSeg);
  if (startSegVal > stopSegVal) {
    throw new Error("backup.json startSeg exceeds stopSeg");
  }
  const expectedStartSeg = startLsnVal / BigInt(record.walSegmentSize);
  const expectedStopSeg = stopSegmentOf(stopLsnVal, record.walSegmentSize);
  if (startSegVal !== expectedStartSeg) {
    throw new Error(`backup.json startSeg ${startSegVal} disagrees with startLsn ${record.startLsn} (${expectedStartSeg})`);
  }
  if (stopSegVal !== expectedStopSeg) {
    throw new Error(`backup.json stopSeg ${stopSegVal} disagrees with stopLsn ${record.stopLsn} (${expectedStopSeg})`);
  }
  if (typeof record.uncompressedBytes !== "number" || !Number.isInteger(record.uncompressedBytes) || record.uncompressedBytes < 0) {
    throw new Error("backup.json uncompressedBytes is not a non-negative integer");
  }
  if (!Array.isArray(record.parts)) throw new Error("backup.json parts are missing");
  let plaintextSum = 0;
  record.parts.forEach((part, index) => {
    if (!isObject(part)) throw new Error(`backup.json parts[${index}] is not an object`);
    const expectedName = partName(index);
    if (typeof part.name !== "string" || !PART_NAME.test(part.name) || part.name !== expectedName) {
      throw new Error(`backup.json parts[${index}].name must be ${expectedName}`);
    }
    for (const field of ["plaintextBytes", "ciphertextBytes"] as const) {
      const value = part[field];
      if (typeof value !== "number" || !Number.isInteger(value) || value < 0) {
        throw new Error(`backup.json parts[${index}].${field} is not a non-negative integer`);
      }
    }
    if (part.plaintextBytes > PART_BYTES) {
      throw new Error(`backup.json parts[${index}].plaintextBytes exceeds PART_BYTES (${PART_BYTES})`);
    }
    plaintextSum += part.plaintextBytes;
    if (typeof part.sha256 !== "string" || !/^[0-9a-f]{64}$/.test(part.sha256)) {
      throw new Error(`backup.json parts[${index}].sha256 is not a lowercase hex digest`);
    }
  });
  if (plaintextSum !== record.uncompressedBytes) {
    throw new Error(
      `backup.json parts plaintextBytes sum (${plaintextSum}) does not equal uncompressedBytes (${record.uncompressedBytes})`,
    );
  }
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
  const stamped = usable
    .map((candidate) => ({ candidate, stopNanos: instantNanos(candidate.record.stopTime) }))
    .filter((entry): entry is { candidate: BaseCandidate; stopNanos: bigint } => entry.stopNanos !== null);
  if (stamped.length === 0) {
    return {
      ok: false,
      reason: "no complete, authenticated base backup with a valid stopTime",
      lastRestorableInstant: null,
    };
  }
  const byStopDesc = (a: { stopNanos: bigint }, b: { stopNanos: bigint }): number =>
    a.stopNanos > b.stopNanos ? -1 : a.stopNanos < b.stopNanos ? 1 : 0;
  if (input.targetTime === "latest") {
    const newest = [...stamped].sort(byStopDesc)[0]!;
    return { ok: true, base: newest.candidate };
  }
  const target = instantNanos(input.targetTime);
  if (target === null) {
    return { ok: false, reason: `invalid target time ${input.targetTime}`, lastRestorableInstant: null };
  }
  const eligible = stamped.filter((entry) => entry.stopNanos <= target).sort(byStopDesc);
  if (eligible.length === 0) {
    const oldest = [...stamped].sort((a, b) => -byStopDesc(a, b))[0]!;
    return {
      ok: false,
      reason: `target ${input.targetTime} precedes the oldest complete base (${oldest.candidate.record.stopTime})`,
      lastRestorableInstant: oldest.candidate.record.stopTime,
    };
  }
  return { ok: true, base: eligible[0]!.candidate };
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
