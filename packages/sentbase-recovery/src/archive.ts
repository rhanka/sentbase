import { createHash } from "node:crypto";
import { zstdCompressSync } from "node:zlib";
import { classifySpoolName, isExactSegment } from "./analysis.js";
import type { Heartbeat } from "./verify.js";

/** The runner loop of design §3.4, expressed as pure steps so the order is testable without a cluster. */

export interface SpoolFile {
  name: string;
  bytes: number;
}

export interface SpoolListing {
  /** Files to process, already ordered: `.history`, then segments ascending, then `.backup`. */
  accepted: SpoolFile[];
  /** Names that match no shape: logged and left in place. */
  unknown: string[];
  /** Temporary files written by `archive_command`; never touched. */
  ignored: string[];
}

const RANK: Record<string, number> = { history: 0, segment: 1, backup: 2 };

export function orderSpool(names: readonly string[], sizes: Record<string, number> = {}): SpoolListing {
  const accepted: SpoolFile[] = [];
  const unknown: string[] = [];
  const ignored: string[] = [];
  for (const name of names) {
    const kind = classifySpoolName(name);
    if (kind === "unknown") {
      unknown.push(name);
      continue;
    }
    if (kind === "ignored") {
      ignored.push(name);
      continue;
    }
    accepted.push({ name, bytes: sizes[name] ?? 0 });
  }
  accepted.sort((a, b) => {
    const kindA = classifySpoolName(a.name);
    const kindB = classifySpoolName(b.name);
    const rank = (RANK[kindA] ?? 0) - (RANK[kindB] ?? 0);
    return rank !== 0 ? rank : a.name.localeCompare(b.name);
  });
  return { accepted, unknown, ignored };
}

export interface TargetUpload {
  name: string;
  required: boolean;
  /** Size the pipeline produced for this file, or the size observed before uploading. */
  size: number;
  present: boolean;
  uploaded: boolean;
}

export interface UploadDecision {
  action: "upload" | "skip" | "stop";
  reason: string;
}

/**
 * Design §3.4 step 3: absent means upload; present with the expected size means already uploaded; present
 * with another size means stop, because the writer could only overwrite it.
 */
export function decideUpload(existing: { size: number } | null, expectedSize: number): UploadDecision {
  if (!existing) return { action: "upload", reason: "absent" };
  if (existing.size === expectedSize) return { action: "skip", reason: "already uploaded" };
  return {
    action: "stop",
    reason: `present with ${existing.size} bytes, expected ${expectedSize}: refusing to overwrite`,
  };
}

/** A 24-hex segment must be exactly one segment long before it is read (design §3.4 step 2). */
export function checkSegmentSize(file: SpoolFile, walSegmentSize: number): void {
  if (classifySpoolName(file.name) !== "segment") return;
  if (!isExactSegment(file.bytes, walSegmentSize)) {
    throw new Error(
      `${file.name} is ${file.bytes} bytes, not one ${walSegmentSize}-byte segment: leaving it in the spool`,
    );
  }
}

/** Compress then encrypt, in that order: the ciphertext is what is stored and hashed. */
export function sealObject(input: {
  plaintext: Buffer;
  objectKey: string;
  publicKey: string | null;
  encrypt: (plaintext: Buffer, objectKey: string) => Buffer;
}): { sealed: Buffer; plaintextBytes: number; ciphertextBytes: number; sha256: string } {
  const compressed = zstdCompressSync(input.plaintext);
  const sealed =
    input.publicKey === null
      ? compressed
      : input.encrypt(compressed, input.objectKey);
  return {
    sealed,
    plaintextBytes: input.plaintext.length,
    ciphertextBytes: sealed.length,
    sha256: createHash("sha256").update(sealed).digest("hex"),
  };
}

export interface ArchivePlanInput {
  prefix: string;
  timeline: number;
  files: readonly SpoolFile[];
  /** Same size the pipeline produces, per file name; sizes are content dependent, so the caller measures. */
  expectedSizes: Record<string, number>;
  targets: readonly { name: string; required: boolean; present: Record<string, { size: number } | null> }[];
}

export interface ArchiveStep {
  file: string;
  objectKey: string;
  uploads: { target: string; required: boolean; action: "upload" | "skip" | "stop"; reason: string }[];
  /** True only when every required target already holds the sealed object with the expected size. */
  alreadyComplete: boolean;
  /** True only when the spool file may already be removed before any pending upload executes. */
  removable: boolean;
  stop: boolean;
}

export function planArchive(input: ArchivePlanInput): ArchiveStep[] {
  const hex = input.timeline.toString(16).toUpperCase().padStart(8, "0");
  return input.files.map((file) => {
    const objectKey = `${input.prefix}wal/${hex}/${file.name}.zst.sbenc`;
    const expected = input.expectedSizes[file.name];
    if (expected === undefined || !Number.isInteger(expected) || expected < 0) {
      throw new Error(`missing expected sealed size for ${file.name}`);
    }
    const uploads = input.targets.map((target) => {
      const decision = decideUpload(target.present[file.name] ?? null, expected);
      return { target: target.name, required: target.required, ...decision };
    });
    const stop = uploads.some((upload) => upload.action === "stop");
    const required = uploads.filter((u) => u.required);
    const alreadyComplete =
      !stop && required.length > 0 && required.every((u) => u.action === "skip");
    return {
      file: file.name,
      objectKey,
      uploads,
      alreadyComplete,
      removable: alreadyComplete,
      stop,
    };
  });
}

/**
 * Post-upload removability: a spool file may be unlinked only after every required target either already
 * held the sealed bytes (`skip`) or succeeded in the upload pass (`uploaded` contains the target name).
 */
export function removableAfter(step: ArchiveStep, uploaded: ReadonlySet<string>): boolean {
  if (step.stop) return false;
  const required = step.uploads.filter((u) => u.required);
  if (required.length === 0) return false;
  return required.every(
    (u) => u.action === "skip" || (u.action === "upload" && uploaded.has(u.target)),
  );
}

export interface HeartbeatInput {
  now: number;
  timeline: number;
  currentInsertLsn: string;
  lastArchivedSeg: string | null;
  lastArchivedAt: string | null;
  unarchivedBytes: number;
  spoolDepth: number;
  oldestSpoolFileAgeSeconds: number;
  spoolFreeBytes: number;
  degradedTargets: string[];
}

export function buildHeartbeat(input: HeartbeatInput): Heartbeat {
  return {
    checkedAt: new Date(input.now).toISOString(),
    timeline: input.timeline,
    currentInsertLsn: input.currentInsertLsn,
    lastArchivedSeg: input.lastArchivedSeg,
    lastArchivedAt: input.lastArchivedAt,
    unarchivedBytes: input.unarchivedBytes,
    spoolDepth: input.spoolDepth,
    oldestSpoolFileAgeSeconds: input.oldestSpoolFileAgeSeconds,
    spoolFreeBytes: input.spoolFreeBytes,
    degradedTargets: input.degradedTargets,
  };
}

/** `unarchivedBytes` = current insert LSN − end of the last uploaded segment, floored at zero. */
export function unarchivedBytes(currentInsertLsn: bigint, lastArchivedEndLsn: bigint | null): number {
  if (lastArchivedEndLsn === null) return Number(currentInsertLsn);
  const delta = currentInsertLsn - lastArchivedEndLsn;
  return delta > 0n ? Number(delta) : 0;
}

export function heartbeatKey(prefix: string): string {
  return `${prefix}status/archiver.json`;
}

export function probeKey(prefix: string, random: string, now: number): string {
  return `${prefix}probes/${new Date(now).toISOString()}-${random}`;
}
