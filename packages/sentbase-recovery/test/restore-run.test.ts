import { describe, expect, it } from "vitest";
import { zstdCompressSync } from "node:zlib";
import { encrypt, generateKeyPair } from "../src/sbenc.js";
import { loadBase, stageWal, diskPreflight, fetchPart, missingParts, RestoreError } from "../src/restore-run.js";
import { serializeRecord, sha256 } from "../src/backup.js";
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
  parts: [{ name: "part-00000.zst.sbenc", plaintextBytes: 4, ciphertextBytes: 0, sha256: "0".repeat(64) }],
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
  const validRecord: BaseBackupRecord = {
    ...record,
    walSegmentSize: 16 * 1024 ** 2,
    startLsn: "0/1000028",
    stopLsn: "0/1000100",
    startSeg: "1",
    stopSeg: "1",
    uncompressedBytes: 4,
    parts: [{ name: "part-00000.zst.sbenc", plaintextBytes: 4, ciphertextBytes: 0, sha256: "0".repeat(64) }],
  };
  const clear = serializeRecord(validRecord);
  const jsonKey = `${prefix}base/${validRecord.backupId}/backup.json`;
  const sealedKey = `${jsonKey}.sbenc`;

  it("accepts a base whose authenticated copy equals the cleartext one", async () => {
    const source = sourceOf({ [jsonKey]: clear, [sealedKey]: sealed(sealedKey, clear) });
    const loaded = await loadBase({
      source,
      prefix,
      backupId: validRecord.backupId,
      privateKeys: [keys.privateKey],
      mode: "sbenc1",
    });
    expect(loaded.backupId).toBe(validRecord.backupId);
  });

  it("refuses when the two copies differ", async () => {
    const other = serializeRecord({ ...validRecord, walSegmentSize: 32 * 1024 ** 2 });
    const source = sourceOf({ [jsonKey]: clear, [sealedKey]: sealed(sealedKey, other) });
    await expect(
      loadBase({ source, prefix, backupId: validRecord.backupId, privateKeys: [keys.privateKey], mode: "sbenc1" }),
    ).rejects.toThrow(RestoreError);
  });

  it("refuses without a key, before trusting anything", async () => {
    const source = sourceOf({ [jsonKey]: clear, [sealedKey]: sealed(sealedKey, clear) });
    await expect(
      loadBase({ source, prefix, backupId: validRecord.backupId, privateKeys: [], mode: "sbenc1" }),
    ).rejects.toThrow(/no private key/);
  });

  it("refuses a record describing another backup", async () => {
    const otherId = "20261205T110000Z-ffff";
    const otherJson = `${prefix}base/${otherId}/backup.json`;
    const otherSealed = `${otherJson}.sbenc`;
    const source = sourceOf({ [otherJson]: clear, [otherSealed]: sealed(otherSealed, clear) });
    await expect(
      loadBase({ source, prefix, backupId: otherId, privateKeys: [keys.privateKey], mode: "sbenc1" }),
    ).rejects.toThrow(/does not match/);
  });
});

describe("stageWal", () => {
  it("stages the window in order and the timeline history", async () => {
    const walPrefix = `${prefix}wal/00000002/`;
    const histKey = `${prefix}wal/00000002.history.zst.sbenc`;
    const segment = (index: number) => `${walPrefix}${`00000002000000000000000${index}`.slice(0, 24)}.zst.sbenc`;
    const objects: Record<string, Buffer> = {
      [histKey]: sealed(histKey, Buffer.from("hist")),
    };
    for (const index of [0, 1, 2, 3]) objects[segment(index)] = sealed(segment(index), Buffer.alloc(16, index));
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
      "000000020000000000000000",
      "000000020000000000000001",
      "000000020000000000000002",
      "000000020000000000000003",
    ]);
    // The history file lives inside the timeline directory, where `planArchive` uploads it.
    expect(staged.history?.name).toBe("00000002.history");
    expect(staged.history?.plaintext.toString()).toBe("hist");
    expect(staged.segments[2]!.plaintext[0]).toBe(2);
  });

  it("refuses when a segment of the base window is missing", async () => {
    const walPrefix = `${prefix}wal/00000002/`;
    const histKey = `${prefix}wal/00000002.history.zst.sbenc`;
    const segment = (index: number) => `${walPrefix}${`00000002000000000000000${index}`.slice(0, 24)}.zst.sbenc`;
    const objects: Record<string, Buffer> = {
      [histKey]: sealed(histKey, Buffer.from("hist")),
      [segment(1)]: sealed(segment(1), Buffer.alloc(16)),
      [segment(2)]: sealed(segment(2), Buffer.alloc(16)),
      [segment(3)]: sealed(segment(3), Buffer.alloc(16)),
    };
    await expect(
      stageWal({
        source: sourceOf(objects),
        prefix,
        record,
        targetTime: null,
        latest: true,
        privateKeys: [keys.privateKey],
        mode: "sbenc1",
      }),
    ).rejects.toThrow(/has no WAL segment for index 0/);
  });

  it("stages the base window even when LastModified lags the target time", async () => {
    const walPrefix = `${prefix}wal/00000002/`;
    const histKey = `${prefix}wal/00000002.history.zst.sbenc`;
    const segment = (index: number) => `${walPrefix}${`00000002000000000000000${index}`.slice(0, 24)}.zst.sbenc`;
    const objects: Record<string, Buffer> = {
      [histKey]: sealed(histKey, Buffer.from("1\t0/3000000\tno recovery target specified\n")),
      [segment(0)]: sealed(segment(0), Buffer.alloc(16)),
      [segment(1)]: sealed(segment(1), Buffer.alloc(16)),
      [segment(2)]: sealed(segment(2), Buffer.alloc(16)),
      [segment(3)]: sealed(segment(3), Buffer.alloc(16)),
    };
    const source = {
      get: async (key: string) => objects[key]!,
      ls: async (p: string) =>
        Object.keys(objects)
          .filter((key) => key.startsWith(p))
          .map((key) => ({ key, size: 1, lastModified: "2030-01-01T00:00:00Z" })),
    };
    const staged = await stageWal({
      source,
      prefix,
      record,
      targetTime: "2026-12-05T10:02:00Z",
      latest: false,
      privateKeys: [keys.privateKey],
      mode: "sbenc1",
    });
    expect(staged.segments.map((s) => s.name)).toHaveLength(4);
  });

  it("refuses a segment chain that holds nothing of the base window", async () => {
    const foreign = `${prefix}wal/00000001/000000010000000000000001.zst.sbenc`;
    await expect(
      stageWal({
        source: sourceOf({
          [`${prefix}wal/00000002.history.zst.sbenc`]: sealed(
            `${prefix}wal/00000002.history.zst.sbenc`,
            Buffer.from("hist"),
          ),
          [foreign]: sealed(foreign, Buffer.alloc(16)),
        }),
        prefix,
        record,
        targetTime: null,
        latest: true,
        privateKeys: [keys.privateKey],
        mode: "sbenc1",
      }),
    ).rejects.toThrow(/has no WAL segment for index 0/);
  });

  it("ignores a segment nested under a sub-path of the timeline directory", async () => {
    const walPrefix = `${prefix}wal/00000002/`;
    const histKey = `${prefix}wal/00000002.history.zst.sbenc`;
    const segment = (index: number) => `${walPrefix}${`00000002000000000000000${index}`.slice(0, 24)}.zst.sbenc`;
    const nested = `${walPrefix}sub/000000020000000000000009.zst.sbenc`;
    const objects: Record<string, Buffer> = {
      [histKey]: sealed(histKey, Buffer.from("hist")),
      [segment(0)]: sealed(segment(0), Buffer.alloc(16)),
      [segment(1)]: sealed(segment(1), Buffer.alloc(16)),
      [segment(2)]: sealed(segment(2), Buffer.alloc(16)),
      [segment(3)]: sealed(segment(3), Buffer.alloc(16)),
      [nested]: sealed(nested, Buffer.alloc(16)),
    };
    const staged = await stageWal({
      source: sourceOf(objects),
      prefix,
      record,
      targetTime: null,
      latest: true,
      privateKeys: [keys.privateKey],
      mode: "sbenc1",
    });
    expect(staged.segments.map((s) => s.name)).not.toContain("sub/000000020000000000000009");
  });

  it("throws for a timeline > 1 base when the history object is absent", async () => {
    const walPrefix = `${prefix}wal/00000002/`;
    const segment = (index: number) => `${walPrefix}${`00000002000000000000000${index}`.slice(0, 24)}.zst.sbenc`;
    const objects: Record<string, Buffer> = {
      [segment(0)]: sealed(segment(0), Buffer.alloc(16)),
      [segment(1)]: sealed(segment(1), Buffer.alloc(16)),
      [segment(2)]: sealed(segment(2), Buffer.alloc(16)),
      [segment(3)]: sealed(segment(3), Buffer.alloc(16)),
    };
    await expect(
      stageWal({
        source: sourceOf(objects),
        prefix,
        record,
        targetTime: null,
        latest: true,
        privateKeys: [keys.privateKey],
        mode: "sbenc1",
      }),
    ).rejects.toThrow(/00000002\.history/);
  });

  it("refuses a gap after stopSeg (stopSeg + 1 missing while stopSeg + 2 exists) before fetching bodies", async () => {
    const walPrefix = `${prefix}wal/00000002/`;
    const histKey = `${prefix}wal/00000002.history.zst.sbenc`;
    const segment = (index: number) => `${walPrefix}${`00000002000000000000000${index}`.slice(0, 24)}.zst.sbenc`;
    const objects: Record<string, Buffer> = {
      [histKey]: sealed(histKey, Buffer.from("hist")),
      [segment(0)]: sealed(segment(0), Buffer.alloc(16)),
      [segment(1)]: sealed(segment(1), Buffer.alloc(16)),
      [segment(2)]: sealed(segment(2), Buffer.alloc(16)),
      [segment(3)]: sealed(segment(3), Buffer.alloc(16)),
      // index 4 (stopSeg + 1) is missing, index 5 (stopSeg + 2) exists!
      [segment(5)]: sealed(segment(5), Buffer.alloc(16)),
    };
    let fetchedSegments = 0;
    const baseSource = sourceOf(objects);
    const trackingSource = {
      ls: baseSource.ls,
      get: async (key: string) => {
        if (!key.endsWith(".history.zst.sbenc")) fetchedSegments++;
        return baseSource.get(key);
      },
    };
    await expect(
      stageWal({
        source: trackingSource,
        prefix,
        record,
        targetTime: null,
        latest: true,
        privateKeys: [keys.privateKey],
        mode: "sbenc1",
      }),
    ).rejects.toThrow(/index 4/);
    expect(fetchedSegments).toBe(0);
  });

  it("refuses a decrypted WAL segment whose length does not equal walSegmentSize", async () => {
    const walPrefix = `${prefix}wal/00000002/`;
    const histKey = `${prefix}wal/00000002.history.zst.sbenc`;
    const segment = (index: number) => `${walPrefix}${`00000002000000000000000${index}`.slice(0, 24)}.zst.sbenc`;
    const objects: Record<string, Buffer> = {
      [histKey]: sealed(histKey, Buffer.from("hist")),
      [segment(0)]: sealed(segment(0), Buffer.alloc(16)),
      [segment(1)]: sealed(segment(1), Buffer.alloc(12)), // wrong length!
      [segment(2)]: sealed(segment(2), Buffer.alloc(16)),
      [segment(3)]: sealed(segment(3), Buffer.alloc(16)),
    };
    await expect(
      stageWal({
        source: sourceOf(objects),
        prefix,
        record,
        targetTime: null,
        latest: true,
        privateKeys: [keys.privateKey],
        mode: "sbenc1",
      }),
    ).rejects.toThrow(/walSegmentSize/);
  });

  it("skips the history file for timeline 1", async () => {
    const walPrefix = `${prefix}wal/00000001/`;
    const seg0 = `${walPrefix}000000010000000000000000.zst.sbenc`;
    const staged = await stageWal({
      source: sourceOf({ [seg0]: sealed(seg0, Buffer.alloc(16)) }),
      prefix,
      record: { ...record, timeline: 1, startSeg: "0", stopSeg: "0" },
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
    const both = { freeBytes: 3 * 1024 ** 3, device: "8:1" };
    const result = await diskPreflight({ record, stagedSegments: 10, pgdata: both, staging: both });
    expect(result.required).toBe(1024 + 160 + 2 * 1024 ** 3);
    expect(result.ok).toBe(true);
    const refused = await diskPreflight({
      record,
      stagedSegments: 10,
      pgdata: { freeBytes: 1024, device: "8:1" },
      staging: { freeBytes: 1024, device: "8:1" },
    });
    expect(refused.ok).toBe(false);
  });

  it("returns one part as raw tar bytes after authentication", async () => {
    const key = `${prefix}base/${record.backupId}/part-00000.zst.sbenc`;
    const cleartext = Buffer.from("tar-bytes");
    const sealedPart = sealed(key, cleartext);
    const part = await fetchPart({
      source: sourceOf({ [key]: sealedPart }),
      prefix,
      backupId: record.backupId,
      part: {
        name: "part-00000.zst.sbenc",
        plaintextBytes: cleartext.length,
        ciphertextBytes: sealedPart.length,
        sha256: sha256(sealedPart),
      },
      privateKeys: [keys.privateKey],
      mode: "sbenc1",
    });
    expect(part.toString()).toBe("tar-bytes");
  });

  it("refuses a part whose bytes do not match the authenticated record", async () => {
    const key = `${prefix}base/${record.backupId}/part-00000.zst.sbenc`;
    const sealedPart = sealed(key, Buffer.from("tar-bytes"));
    await expect(
      fetchPart({
        source: sourceOf({ [key]: sealedPart }),
        prefix,
        backupId: record.backupId,
        part: {
          name: "part-00000.zst.sbenc",
          plaintextBytes: 9,
          ciphertextBytes: sealedPart.length,
          sha256: "0".repeat(64),
        },
        privateKeys: [keys.privateKey],
        mode: "sbenc1",
      }),
    ).rejects.toThrow(/does not match the size or sha256/);
  });

  it("refuses a part name outside the part shape", async () => {
    await expect(
      fetchPart({
        source: sourceOf({}),
        prefix,
        backupId: record.backupId,
        part: { name: "../backup.json", plaintextBytes: 0, ciphertextBytes: 0, sha256: "" },
        privateKeys: [keys.privateKey],
        mode: "sbenc1",
      }),
    ).rejects.toThrow(/invalid base part name/);
  });

  // P2-7: the decompressed length was never compared to the authenticated record, so a part that sealed a
  // shorter payload under the right ciphertext hash was written into PGDATA before anything noticed.
  it("refuses a part whose decompressed length disagrees with the record", async () => {
    const key = `${prefix}base/${record.backupId}/part-00000.zst.sbenc`;
    const cleartext = Buffer.from("tar-bytes");
    const sealedPart = sealed(key, cleartext);
    await expect(
      fetchPart({
        source: sourceOf({ [key]: sealedPart }),
        prefix,
        backupId: record.backupId,
        part: {
          name: "part-00000.zst.sbenc",
          // The record claims a longer payload than the part actually carries.
          plaintextBytes: cleartext.length + 1,
          ciphertextBytes: sealedPart.length,
          sha256: sha256(sealedPart),
        },
        privateKeys: [keys.privateKey],
        mode: "sbenc1",
      }),
    ).rejects.toThrow(/plaintext length/);
  });
});

describe("part presence before extraction", () => {
  // P2-7: parts were discovered one `get` at a time while earlier parts were already extracted, leaving a
  // partial PGDATA that blocks every retry.
  it("names every missing part from the initial listing before any download", () => {
    const listing = [
      { key: `${prefix}base/${record.backupId}/backup.json`, size: 10, lastModified: "2026-12-05T10:00:00Z" },
      {
        key: `${prefix}base/${record.backupId}/part-00000.zst.sbenc`,
        size: record.parts[0]!.ciphertextBytes,
        lastModified: "2026-12-05T10:00:00Z",
      },
    ];
    const missing = missingParts(
      record,
      listing.map((entry) => ({ key: entry.key, size: entry.size })),
      prefix,
    );
    expect(missing.map((part) => part.name)).toEqual(
      record.parts.slice(1).map((part) => part.name),
    );
  });

  it("refuses a part whose listed size differs from the record", () => {
    const listing = record.parts.map((part, index) => ({
      key: `${prefix}base/${record.backupId}/${part.name}`,
      size: index === 0 ? part.ciphertextBytes + 1 : part.ciphertextBytes,
    }));
    expect(() => missingParts(record, listing, prefix)).toThrow(
      /part-00000\.zst\.sbenc is \d+ bytes, backup\.json records \d+/,
    );
  });

  it("accepts a complete base listing", () => {
    const listing = record.parts.map((part) => ({
      key: `${prefix}base/${record.backupId}/${part.name}`,
      size: part.ciphertextBytes,
    }));
    expect(missingParts(record, listing, prefix)).toEqual([]);
  });
});

describe("disk preflight across two filesystems", () => {
  // P2-7: only `pgdata` was measured, so WAL staging could fill its own volume after the check passed.
  it("checks each directory against its own share when they are separate filesystems", async () => {
    const result = await diskPreflight({
      record,
      stagedSegments: 10,
      pgdata: { freeBytes: 3 * 1024 ** 3, device: "8:1" },
      // 10 staged segments at 16 bytes each need 160 bytes; 128 is short on the staging volume only.
      staging: { freeBytes: 128, device: "8:2" },
    });
    expect(result.ok).toBe(false);
    expect(result.findings.join(" ")).toMatch(/staging/);
    expect(result.findings.join(" ")).not.toMatch(/pgdata/);
  });

  it("sums the shares against one requirement when both paths are on the same filesystem", async () => {
    // One volume holds both directories: the requirement is base + staged WAL + headroom, and the free
    // space of that one filesystem has to cover it.
    const required = 1024 + 160 + 2 * 1024 ** 3;
    const ok = await diskPreflight({
      record,
      stagedSegments: 10,
      pgdata: { freeBytes: 3 * 1024 ** 3, device: "8:1" },
      staging: { freeBytes: 1024 ** 3, device: "8:1" },
    });
    expect(ok.required).toBe(required);
    // One filesystem, so its free space is counted once, not twice.
    expect(ok.free).toBe(3 * 1024 ** 3);
    expect(ok.ok).toBe(true);

    const refused = await diskPreflight({
      record,
      stagedSegments: 10,
      pgdata: { freeBytes: 1024 ** 3, device: "8:1" },
      staging: { freeBytes: 1024 ** 3, device: "8:1" },
    });
    expect(refused.free).toBe(1024 ** 3);
    expect(refused.ok).toBe(false);
    expect(refused.findings.join(" ")).toMatch(/shared/);
  });
});
