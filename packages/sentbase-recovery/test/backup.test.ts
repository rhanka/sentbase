import { describe, expect, it } from "vitest";
import {
  buildBackupRecord,
  newBackupId,
  partName,
  parseRecord,
  requiredBytes,
  selectBase,
  serializeRecord,
  type BaseCandidate,
} from "../src/backup.js";

const manifest = JSON.stringify({
  "PostgreSQL-Backup-Manifest-Version": 1,
  "WAL-Ranges": [{ Timeline: 1, "Start-LSN": "0/3000028", "End-LSN": "0/3000100" }],
});

const size = 16 * 1024 * 1024;

function record(overrides: Record<string, unknown> = {}) {
  return buildBackupRecord({
    backupId: "20261206T000000Z-abcd",
    systemIdentifier: "7716262232635494419",
    manifest,
    walSegmentSize: size,
    startTime: "2026-12-06T00:00:00Z",
    stopTime: "2026-12-06T00:05:00Z",
    uncompressedBytes: 24_204_800,
    parts: [{ name: partName(1), plaintextBytes: 24_204_800, ciphertextBytes: 24_210_000, sha256: "ab" }],
    kid: "0123456789abcdef",
    toolVersion: "0.1.0",
    ...overrides,
  });
}

describe("backup id and part names", () => {
  it("uses the UTC stamp and four random hex digits", () => {
    expect(newBackupId(Date.parse("2026-12-06T13:14:15Z"), () => Buffer.from([0xab, 0xcd]))).toBe(
      "20261206T131415Z-abcd",
    );
  });

  it("numbers parts to five digits", () => {
    expect(partName(1)).toBe("part-00001.zst.sbenc");
    expect(partName(12345)).toBe("part-12345.zst.sbenc");
  });
});

describe("record from the manifest", () => {
  it("takes the timeline and both segment positions from WAL-Ranges", () => {
    const built = record();
    expect(built.timeline).toBe(1);
    expect(built.startLsn).toBe("0/3000028");
    expect(built.stopLsn).toBe("0/3000100");
    expect(built.startSeg).toBe("3");
    // End-LSN 0/3000100 is 256 bytes into segment 3, so the backup stops in segment 3.
    expect(built.stopSeg).toBe("3");
  });

  it("round-trips through the canonical bytes both files hold", () => {
    const built = record();
    const bytes = serializeRecord(built);
    expect(parseRecord(bytes)).toEqual(built);
    // The same bytes are what `backup.json.sbenc` encrypts, so a re-serialisation must be stable.
    expect(serializeRecord(parseRecord(bytes)).equals(bytes)).toBe(true);
  });

  it("refuses a record missing the completion fields", () => {
    expect(() => parseRecord(JSON.stringify({ backupId: "x" }))).toThrow(/systemIdentifier/);
    expect(() => parseRecord("not json")).toThrow(/not JSON/);
  });
});

describe("base selection", () => {
  function candidate(id: string, stopTime: string, overrides: Partial<BaseCandidate> = {}): BaseCandidate {
    return {
      backupId: id,
      record: record({ backupId: id, stopTime }),
      complete: true,
      authenticated: true,
      ...overrides,
    };
  }

  const candidates = [
    candidate("old", "2026-12-01T00:05:00Z"),
    candidate("mid", "2026-12-04T00:05:00Z"),
    candidate("new", "2026-12-06T00:05:00Z"),
  ];

  it("chooses the newest base whose stopTime is at or before the target", () => {
    const result = selectBase({ candidates, targetTime: "2026-12-05T00:00:00Z" });
    expect(result.ok && result.base.backupId).toBe("mid");
  });

  it("accepts a target exactly at a base's stopTime", () => {
    const result = selectBase({ candidates, targetTime: "2026-12-04T00:05:00Z" });
    expect(result.ok && result.base.backupId).toBe("mid");
  });

  it("chooses the newest overall for latest", () => {
    const result = selectBase({ candidates, targetTime: "latest" });
    expect(result.ok && result.base.backupId).toBe("new");
  });

  it("refuses a target earlier than every base and names the earliest base", () => {
    const result = selectBase({ candidates, targetTime: "2026-11-30T00:00:00Z" });
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.lastRestorableInstant).toBe("2026-12-01T00:05:00Z");
  });

  it("never selects an unauthenticated or incomplete base", () => {
    const tainted = [
      candidate("forged", "2026-12-06T00:05:00Z", { authenticated: false }),
      candidate("partial", "2026-12-05T00:05:00Z", { complete: false }),
      candidate("good", "2026-12-04T00:05:00Z"),
    ];
    const result = selectBase({ candidates: tainted, targetTime: "latest" });
    expect(result.ok && result.base.backupId).toBe("good");
  });

  it("refuses when nothing is usable", () => {
    const result = selectBase({ candidates: [candidate("x", "2026-12-06T00:05:00Z", { authenticated: false })], targetTime: "latest" });
    expect(result.ok).toBe(false);
  });
});

describe("disk pre-flight", () => {
  it("adds the staged segments and a headroom of at least 2 GiB", () => {
    expect(
      requiredBytes({ uncompressedBytes: 1024, stagedSegments: 10, walSegmentSize: size }),
    ).toBe(1024 + 10 * size + 2 * 1024 ** 3);
  });

  it("uses 20 percent of the base when that is larger than 2 GiB", () => {
    const base = 50 * 1024 ** 3;
    expect(requiredBytes({ uncompressedBytes: base, stagedSegments: 0, walSegmentSize: size })).toBe(
      base + Math.ceil(base * 0.2),
    );
  });
});
