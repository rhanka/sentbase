import { zstdDecompressSync } from "node:zlib";
import { decrypt } from "./sbenc.js";
import { parseRecord, baseKey, requiredBytes, sha256, PART_BYTES } from "./backup.js";
import { contiguity, formatSegment, parseSegment } from "./analysis.js";
import { walWindowsToStage, historyFileFor, type SegmentObject } from "./restore.js";
import { walKey, type BaseBackupRecord, type PartRecord } from "./verify.js";

/**
 * The byte side of design §7: what is downloaded, in which order, and what must be written into PGDATA before
 * the next object is fetched. Kept apart from the transport so the ordering rules (nothing into PGDATA before
 * the first object authenticates, `backup.json.sbenc` must equal `backup.json`) are testable without docker.
 */

/** `backup.json` is a few kilobytes; the bound exists so a crafted object cannot inflate past memory. */
const RECORD_MAX_BYTES = 16 * 1024 * 1024;
/** A history file is a few hundred bytes of timeline switches. */
const HISTORY_MAX_BYTES = 1024 * 1024;
const SEGMENT_REL = /^[0-9A-F]{24}\.zst\.sbenc$/;

export interface ObjectSource {
  get(key: string): Promise<Buffer>;
  ls(prefix: string): Promise<{ key: string; size: number; lastModified: string }[]>;
}

export class RestoreError extends Error {
  readonly messages: string[];
  constructor(messages: string[]) {
    super(messages.join("; "));
    this.name = "RestoreError";
    this.messages = messages;
  }
}

function open(
  sealed: Buffer,
  objectKey: string,
  privateKeys: readonly string[],
  mode: "sbenc1" | "none",
  maxOutputLength: number,
): Buffer {
  const compressed = mode === "none" ? sealed : decrypt({ sealed, objectKey, privateKeys: [...privateKeys] });
  // A bounded inflate is what keeps a crafted object from exhausting the restore host's memory.
  return zstdDecompressSync(compressed, { maxOutputLength });
}

/**
 * Design §4 completion rule and §7 step 1: a base is usable only when both files are present, the encrypted
 * copy authenticates, and its bytes equal the cleartext one. Anything else is refused before a byte of base
 * data is downloaded.
 */
export async function loadBase(input: {
  source: ObjectSource;
  prefix: string;
  backupId: string;
  privateKeys: readonly string[];
  mode: "sbenc1" | "none";
}): Promise<BaseBackupRecord> {
  const jsonKey = baseKey(input.prefix, input.backupId, "backup.json");
  const sealedKey = baseKey(input.prefix, input.backupId, "backup.json.sbenc");
  const [cleartext, sealed] = await Promise.all([input.source.get(jsonKey), input.source.get(sealedKey)]);
  const authenticated = open(sealed, sealedKey, input.privateKeys, input.mode, RECORD_MAX_BYTES);
  if (!authenticated.equals(cleartext)) {
    throw new RestoreError([`${sealedKey} does not match ${jsonKey}: refusing to trust either`]);
  }
  const record = parseRecord(cleartext);
  if (record.backupId !== input.backupId) {
    throw new RestoreError([`backup.json backupId ${record.backupId} does not match ${input.backupId}`]);
  }
  return record;
}

export interface StagedSegment {
  name: string;
  plaintext: Buffer;
}

/** The WAL window of §7 step 3, authenticated, decompressed, in segment order. */
export async function stageWal(input: {
  source: ObjectSource;
  prefix: string;
  record: BaseBackupRecord;
  targetTime: string | null;
  latest: boolean;
  privateKeys: readonly string[];
  mode: "sbenc1" | "none";
}): Promise<{ segments: StagedSegment[]; history: StagedSegment | null; listing: SegmentObject[] }> {
  const timelineHex = input.record.timeline.toString(16).toUpperCase().padStart(8, "0");
  const walPrefix = `${input.prefix}wal/${timelineHex}/`;
  const startSeg = BigInt(input.record.startSeg);
  const stopSeg = BigInt(input.record.stopSeg);
  const rawListing = await input.source.ls(walPrefix);
  const listing = rawListing
    .map((entry) => ({ rel: entry.key.slice(walPrefix.length), lastModified: entry.lastModified }))
    .filter((entry) => SEGMENT_REL.test(entry.rel))
    .map((entry) => ({ name: entry.rel.slice(0, 24), lastModified: entry.lastModified }));
  const inBase = (name: string): boolean => {
    const parsed = parseSegment(name, input.record.walSegmentSize);
    return parsed !== null && parsed.timeline === input.record.timeline && parsed.index >= startSeg;
  };
  const chosen = new Set(
    walWindowsToStage({
      segments: listing,
      targetTime: input.targetTime,
      latest: input.latest,
      // The base covers `[startSeg, stopSeg]`: an older segment belongs to a previous base.
      startSeg: formatSegment(input.record.timeline, startSeg, input.record.walSegmentSize),
    }),
  );
  // The base was taken with `-X none`, so the segments through `stopSeg` are part of the recovery set
  // whatever their `LastModified` says: a replication target stamps the copy time, not the write time.
  for (const entry of listing) {
    if (inBase(entry.name)) {
      const parsed = parseSegment(entry.name, input.record.walSegmentSize)!;
      if (parsed.index <= stopSeg) chosen.add(entry.name);
    }
  }

  // Timeline > 1 requires its history file at `wal/<8-hex tli>.history.zst.sbenc` (design §3.3, §3.6, §7 step 3).
  const historyName = historyFileFor(input.record.timeline);
  const historyKey = historyName === null ? null : walKey(input.prefix, historyName);
  if (historyKey !== null) {
    const historyListing = await input.source.ls(historyKey);
    if (!historyListing.some((entry) => entry.key === historyKey)) {
      throw new RestoreError([
        `timeline ${input.record.timeline} requires ${historyKey}, which is absent from the archive`,
      ]);
    }
  }

  // Prove full contiguity from startSeg through the highest chosen segment (and never below stopSeg)
  // before downloading any segment body.
  let highestChosen = stopSeg;
  for (const name of chosen) {
    const parsed = parseSegment(name, input.record.walSegmentSize);
    if (parsed && parsed.timeline === input.record.timeline && parsed.index > highestChosen) {
      highestChosen = parsed.index;
    }
  }
  const chain = contiguity({
    names: [...chosen],
    timeline: input.record.timeline,
    walSegmentSize: input.record.walSegmentSize,
    from: startSeg,
    through: highestChosen,
  });
  if (!chain.complete || chain.lastSegment === null || chain.lastSegment < stopSeg) {
    const firstMissing = chain.missing[0] ?? startSeg;
    throw new RestoreError([
      `base backup ${input.record.backupId} has no WAL segment for index ${firstMissing}`,
    ]);
  }

  const segments: StagedSegment[] = [];
  for (const name of listing.map((entry) => entry.name).filter(inBase).sort()) {
    if (!chosen.has(name)) continue;
    const key = `${walPrefix}${name}.zst.sbenc`;
    const plaintext = open(
      await input.source.get(key),
      key,
      input.privateKeys,
      input.mode,
      input.record.walSegmentSize,
    );
    if (plaintext.length !== input.record.walSegmentSize) {
      throw new RestoreError([
        `${key} decompressed to ${plaintext.length} bytes, expected walSegmentSize ${input.record.walSegmentSize}`,
      ]);
    }
    segments.push({ name, plaintext });
  }
  let history: StagedSegment | null = null;
  if (historyName !== null && historyKey !== null) {
    history = {
      name: historyName,
      plaintext: open(await input.source.get(historyKey), historyKey, input.privateKeys, input.mode, HISTORY_MAX_BYTES),
    };
  }
  return { segments, history, listing };
}

/** Free space and filesystem identity of one directory, as `df -Pk` and `stat -c %d` report them. */
export interface DirectorySpace {
  freeBytes: number;
  /** Filesystem identity; two paths reporting the same device share one pool of free space. */
  device: string;
}

/** Result of the disk pre-flight: both directories' verdict plus the numbers behind it. */
export interface DiskPreflight {
  required: number;
  free: number;
  ok: boolean;
  findings: string[];
}

/**
 * Design §7 step 1: printed before anything is downloaded, so an operator learns an exit 3 up front. Both
 * directories are measured — `stagingDir` may be a different volume (design §3.2's second layout), so a
 * single `df` on `pgdata` would pass while WAL staging filled its own filesystem.
 */
export async function diskPreflight(input: {
  record: BaseBackupRecord;
  stagedSegments: number;
  pgdata: DirectorySpace;
  staging: DirectorySpace;
}): Promise<DiskPreflight> {
  const required = requiredBytes({
    uncompressedBytes: input.record.uncompressedBytes,
    stagedSegments: input.stagedSegments,
    walSegmentSize: input.record.walSegmentSize,
  });
  const walBytes = input.stagedSegments * input.record.walSegmentSize;
  const baseNeed = input.record.uncompressedBytes + Math.ceil(Math.max(2 * 1024 ** 3, input.record.uncompressedBytes * 0.2));
  const findings: string[] = [];
  if (input.pgdata.device === input.staging.device) {
    const free = input.pgdata.freeBytes;
    if (free < required) {
      findings.push(
        `shared filesystem (device ${input.pgdata.device}) holds both pgdata and staging: required ${required} bytes, free ${free} bytes`,
      );
    }
    return { required, free, ok: findings.length === 0, findings };
  }
  if (input.pgdata.freeBytes < baseNeed) {
    findings.push(`pgdata (device ${input.pgdata.device}) requires ${baseNeed} bytes, free ${input.pgdata.freeBytes} bytes`);
  }
  if (input.staging.freeBytes < walBytes) {
    findings.push(
      `staging (device ${input.staging.device}) requires ${walBytes} bytes for ${input.stagedSegments} staged segment(s), free ${input.staging.freeBytes} bytes`,
    );
  }
  return {
    required,
    free: input.pgdata.freeBytes + input.staging.freeBytes,
    ok: findings.length === 0,
    findings,
  };
}

/**
 * Every part the record names must be present, with the recorded ciphertext size, before `tar` starts.
 * Discovering a missing part one `get` at a time left a partial `PGDATA` behind, which then blocks retries.
 */
export function missingParts(
  record: BaseBackupRecord,
  listing: readonly { key: string; size: number }[],
  prefix: string,
): PartRecord[] {
  const sizes = new Map(listing.map((entry) => [entry.key, entry.size]));
  const missing: PartRecord[] = [];
  for (const part of record.parts) {
    const key = baseKey(prefix, record.backupId, part.name);
    const size = sizes.get(key);
    if (size === undefined) {
      missing.push(part);
      continue;
    }
    if (size !== part.ciphertextBytes) {
      throw new RestoreError([`${key} is ${size} bytes, backup.json records ${part.ciphertextBytes}`]);
    }
  }
  return missing;
}

/**
 * One base part after authentication and decompression: raw tar bytes, ready for `tar -xf -`. The part is
 * checked against the authenticated `backup.json` record (size and SHA-256) before it is decompressed, so a
 * writer holding only the public key cannot swap a part out from under a locked `backup.json.sbenc`.
 */
export async function fetchPart(input: {
  source: ObjectSource;
  prefix: string;
  backupId: string;
  part: PartRecord;
  privateKeys: readonly string[];
  mode: "sbenc1" | "none";
}): Promise<Buffer> {
  if (!/^part-\d{5}\.zst\.sbenc$/.test(input.part.name)) {
    throw new RestoreError([`invalid base part name ${input.part.name}`]);
  }
  const key = baseKey(input.prefix, input.backupId, input.part.name);
  const sealed = await input.source.get(key);
  if (sealed.length !== input.part.ciphertextBytes || sha256(sealed) !== input.part.sha256) {
    throw new RestoreError([`${key} does not match the size or sha256 recorded in backup.json`]);
  }
  const raw = open(sealed, key, input.privateKeys, input.mode, PART_BYTES * 2);
  // The authenticated record also states the uncompressed length: a part that decompressed to less than the
  // record says would otherwise reach PGDATA and be rejected only by tar, after earlier parts were written.
  if (raw.length !== input.part.plaintextBytes) {
    throw new RestoreError([
      `${key} decompresses to ${raw.length} bytes, backup.json records a plaintext length of ${input.part.plaintextBytes}`,
    ]);
  }
  return raw;
}
