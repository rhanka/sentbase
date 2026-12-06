import { describe, expect, it } from "vitest";
import { zstdCompressSync } from "node:zlib";
import { encrypt, generateKeyPair } from "../src/sbenc.js";
import { loadBase, stageWal, diskPreflight, fetchPart, RestoreError } from "../src/restore-run.js";
import { serializeRecord } from "../src/backup.js";
import type { BaseBackupRecord } from "../src/verify.js";

const keys = generateKeyPair();
const prefix = "acme/prod/v1/";

const record: BaseBackupRecord = {
  backupId: "20261205T100000Z-1a2b",
  systemIdentifier: "7411",
  timeline: 2,
  walSegmentSize: 16,
  startLsn: "0/0",
  stopLsn: "0/60",
  startSeg: "0",
  stopSeg: "3",
  startTime: "2026-12-05T10:00:00Z",
  stopTime: "2026-12-05T10:05:00Z",
  uncompressedBytes: 1024,
  parts: [{ name: "part-00000.zst.sbenc", plaintextBytes: 4, ciphertextBytes: 0, sha256: "" }],
  kid: null,
  toolVersion: "0.1.0",
};

function sourceOf(objects: Record<string, Buffer>) {
  return {
    get: async (key: string) => {
      const value = objects[key];
      if (!value) throw new Error(`missing ${key}`);
      return value;
    },
    ls: async (walPrefix: string) =>
      Object.keys(objects)
        .filter((key) => key.startsWith(walPrefix))
        .map((key) => ({ key, size: objects[key]!.length, lastModified: "2026-12-05T10:00:00Z" })),
  };
}

function sealed(objectKey: string, plaintext: Buffer): Buffer {
  return encrypt({
    plaintext: zstdCompressSync(plaintext),
    objectKey,
    publicKey: keys.publicKey,
  });
}

describe("loadBase", () => {
  const clear = serializeRecord(record);
  const jsonKey = `${prefix}base/${record.backupId}/backup.json`;
  const sealedKey = `${jsonKey}.sbenc`;

  it("accepts a base whose authenticated copy equals the cleartext one", async () => {
    const source = sourceOf({ [jsonKey]: clear, [sealedKey]: sealed(sealedKey, clear) });
    const loaded = await loadBase({
      source,
      prefix,
      backupId: record.backupId,
      privateKeys: [keys.privateKey],
      mode: "sbenc1",
    });
    expect(loaded.backupId).toBe(record.backupId);
  });

  it("refuses when the two copies differ", async () => {
    const other = serializeRecord({ ...record, walSegmentSize: 32 });
    const source = sourceOf({ [jsonKey]: clear, [sealedKey]: sealed(sealedKey, other) });
    await expect(
      loadBase({ source, prefix, backupId: record.backupId, privateKeys: [keys.privateKey], mode: "sbenc1" }),
    ).rejects.toThrow(RestoreError);
  });

  it("refuses without a key, before trusting anything", async () => {
    const source = sourceOf({ [jsonKey]: clear, [sealedKey]: sealed(sealedKey, clear) });
    await expect(
      loadBase({ source, prefix, backupId: record.backupId, privateKeys: [], mode: "sbenc1" }),
    ).rejects.toThrow(/no private key/);
  });
});

describe("stageWal", () => {
  it("stages the window in order and the timeline history", async () => {
    const walPrefix = `${prefix}wal/00000002/`;
    const segment = (index: number) => `${walPrefix}${`00000002000000000000000${index}`.slice(0, 24)}.zst.sbenc`;
    const objects: Record<string, Buffer> = {
      [`${prefix}wal/00000002.history.zst.sbenc`]: sealed(`${prefix}wal/00000002.history.zst.sbenc`, Buffer.from("hist")),
    };
    for (const index of [1, 2, 3]) objects[segment(index)] = sealed(segment(index), Buffer.alloc(16, index));
    const staged = await stageWal({
      source: sourceOf(objects),
      prefix,
      record,
      targetTime: null,
      latest: true,
      privateKeys: [keys.privateKey],
      mode: "sbenc1",
    });
    expect(staged.segments.map((s) => s.name)).toEqual([
      "000000020000000000000001",
      "000000020000000000000002",
      "000000020000000000000003",
    ]);
    expect(staged.history?.name).toBe("00000002.history");
    expect(staged.segments[1]!.plaintext[0]).toBe(2);
  });

  it("stages nothing from another timeline directory", async () => {
    const foreign = `${prefix}wal/00000001/000000010000000000000001.zst.sbenc`;
    const staged = await stageWal({
      source: sourceOf({ [foreign]: sealed(foreign, Buffer.alloc(16)) }),
      prefix,
      record,
      targetTime: null,
      latest: true,
      privateKeys: [keys.privateKey],
      mode: "sbenc1",
    });
    expect(staged.segments).toEqual([]);
  });

  it("skips the history file for timeline 1", async () => {
    const staged = await stageWal({
      source: sourceOf({}),
      prefix,
      record: { ...record, timeline: 1 },
      targetTime: null,
      latest: true,
      privateKeys: [keys.privateKey],
      mode: "sbenc1",
    });
    expect(staged.history).toBeNull();
  });
});

describe("disk preflight and parts", () => {
  it("requires the base, the staged segments and a headroom", async () => {
    const result = await diskPreflight({ record, stagedSegments: 10, freeBytes: 3 * 1024 ** 3 });
    expect(result.required).toBe(1024 + 160 + 2 * 1024 ** 3);
    expect(result.ok).toBe(true);
    const refused = await diskPreflight({ record, stagedSegments: 10, freeBytes: 1024 });
    expect(refused.ok).toBe(false);
  });

  it("returns one part as raw tar bytes after authentication", async () => {
    const key = `${prefix}base/${record.backupId}/part-00000.zst.sbenc`;
    const part = await fetchPart({
      source: sourceOf({ [key]: sealed(key, Buffer.from("tar-bytes")) }),
      prefix,
      backupId: record.backupId,
      name: "part-00000.zst.sbenc",
      privateKeys: [keys.privateKey],
      mode: "sbenc1",
    });
    expect(part.toString()).toBe("tar-bytes");
  });
});
