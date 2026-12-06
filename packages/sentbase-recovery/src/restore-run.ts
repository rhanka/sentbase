import { zstdDecompressSync } from "node:zlib";
import { decrypt } from "./sbenc.js";
import { parseRecord, baseKey, requiredBytes } from "./backup.js";
import { walWindowsToStage, historyFileFor, type SegmentObject } from "./restore.js";
import type { BaseBackupRecord } from "./verify.js";

/**
 * The byte side of design §7: what is downloaded, in which order, and what must be written into PGDATA before
 * the next object is fetched. Kept apart from the transport so the ordering rules (nothing into PGDATA before
 * the first object authenticates, `backup.json.sbenc` must equal `backup.json`) are testable without docker.
 */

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

function open(sealed: Buffer, objectKey: string, privateKeys: readonly string[], mode: "sbenc1" | "none"): Buffer {
  const compressed = mode === "none" ? sealed : decrypt({ sealed, objectKey, privateKeys: [...privateKeys] });
  return zstdDecompressSync(compressed);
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
  const authenticated = open(sealed, sealedKey, input.privateKeys, input.mode);
  if (!authenticated.equals(cleartext)) {
    throw new RestoreError([`${sealedKey} does not match ${jsonKey}: refusing to trust either`]);
  }
  return parseRecord(cleartext);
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
  const listing = (await input.source.ls(walPrefix))
    .filter((entry) => /[0-9A-F]{24}\.zst\.sbenc$/.test(entry.key))
    .map((entry) => ({
      name: entry.key.slice(walPrefix.length).replace(/\.zst\.sbenc$/, ""),
      lastModified: entry.lastModified,
    }));
  const chosen = new Set(
    walWindowsToStage({ segments: listing, targetTime: input.targetTime, latest: input.latest }),
  );
  const segments: StagedSegment[] = [];
  for (const name of listing.map((entry) => entry.name).sort()) {
    if (!chosen.has(name)) continue;
    const key = `${walPrefix}${name}.zst.sbenc`;
    segments.push({ name, plaintext: open(await input.source.get(key), key, input.privateKeys, input.mode) });
  }
  const historyName = historyFileFor(input.record.timeline);
  let history: StagedSegment | null = null;
  if (historyName !== null) {
    const key = `${input.prefix}wal/${historyName}.zst.sbenc`;
    const found = (await input.source.ls(key)).some((entry) => entry.key === key);
    if (found) history = { name: historyName, plaintext: open(await input.source.get(key), key, input.privateKeys, input.mode) };
  }
  return { segments, history, listing };
}

/** Design §7 step 1: printed before anything is downloaded, so an operator learns an exit 3 up front. */
export async function diskPreflight(input: {
  record: BaseBackupRecord;
  stagedSegments: number;
  freeBytes: number;
}): Promise<{ required: number; free: number; ok: boolean }> {
  const required = requiredBytes({
    uncompressedBytes: input.record.uncompressedBytes,
    stagedSegments: input.stagedSegments,
    walSegmentSize: input.record.walSegmentSize,
  });
  return { required, free: input.freeBytes, ok: input.freeBytes >= required };
}

/** One base part after authentication and decompression: raw tar bytes, ready for `tar -xf -`. */
export async function fetchPart(input: {
  source: ObjectSource;
  prefix: string;
  backupId: string;
  name: string;
  privateKeys: readonly string[];
  mode: "sbenc1" | "none";
}): Promise<Buffer> {
  const key = baseKey(input.prefix, input.backupId, input.name);
  return open(await input.source.get(key), key, input.privateKeys, input.mode);
}
