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
    parts: [{ name: partName(0), plaintextBytes: 24_204_800, ciphertextBytes: 24_210_000, sha256: "a".repeat(64) }],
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

  it("refuses a record whose parts, timestamps or sizes are malformed", () => {
    const good = record();
    const broken = (overrides: Record<string, unknown>) => () => parseRecord(JSON.stringify({ ...good, ...overrides }));
    expect(broken({ parts: [{ name: "part-00000.zst.sbenc" }] })).toThrow(/parts\[0\]\.plaintextBytes/);
    expect(broken({ parts: [{ ...good.parts[0]!, name: "../../escape" }] })).toThrow(/parts\[0\]\.name/);
    expect(broken({ parts: [{ ...good.parts[0]!, sha256: "not-hex" }] })).toThrow(/parts\[0\]\.sha256/);
    expect(broken({ parts: [{ ...good.parts[0]!, ciphertextBytes: -1 }] })).toThrow(/parts\[0\]\.ciphertextBytes/);
    expect(broken({ startTime: "yesterday" })).toThrow(/startTime/);
    expect(broken({ stopTime: "2026-12-06 00:05:00" })).toThrow(/stopTime/);
    expect(() => parseRecord("[]")).toThrow(/not a JSON object/);
  });

  it("enforces every backup.json record invariant (segment size, LSNs, timeline, backupId, part sequence and sums)", () => {
    const good = record();
    const broken = (overrides: Record<string, unknown>) => () => parseRecord(JSON.stringify({ ...good, ...overrides }));
    // Non-power-of-two or out-of-range walSegmentSize
    expect(broken({ walSegmentSize: 3 })).toThrow(/walSegmentSize/);
    expect(broken({ walSegmentSize: 512 * 1024 })).toThrow(/walSegmentSize/);
    expect(broken({ walSegmentSize: 2 * 1024 ** 3 })).toThrow(/walSegmentSize/);
    // Invalid LSNs and derived startSeg/stopSeg mismatch
    expect(broken({ startLsn: "not-an-lsn" })).toThrow(/LSN/i);
    expect(broken({ stopLsn: "not-an-lsn" })).toThrow(/LSN/i);
    expect(broken({ startSeg: "2" })).toThrow(/startSeg/);
    expect(broken({ stopSeg: "4" })).toThrow(/stopSeg/);
    // startSeg > stopSeg (e.g. startLsn > stopLsn)
    expect(broken({ startLsn: "0/4000028", stopLsn: "0/3000100", startSeg: "4", stopSeg: "3" })).toThrow(/startSeg|LSN/i);
    // Timeline out of 32-bit range
    expect(broken({ timeline: 0x1_0000_0000 })).toThrow(/timeline/);
    // backupId does not match generated pattern
    expect(broken({ backupId: "not-a-backup-id" })).toThrow(/backupId/);
    // Non-sequential or duplicate part names
    expect(broken({ parts: [{ ...good.parts[0]!, name: "part-00001.zst.sbenc" }] })).toThrow(/parts\[0\]\.name/);
    expect(
      broken({
        uncompressedBytes: 20,
        parts: [
          { ...good.parts[0]!, name: "part-00000.zst.sbenc", plaintextBytes: 10 },
          { ...good.parts[0]!, name: "part-00000.zst.sbenc", plaintextBytes: 10 },
        ],
      }),
    ).toThrow(/parts\[1\]\.name/);
    // Part plaintextBytes > PART_BYTES (64 MiB)
    expect(
      broken({
        uncompressedBytes: 64 * 1024 * 1024 + 1,
        parts: [{ ...good.parts[0]!, plaintextBytes: 64 * 1024 * 1024 + 1 }],
      }),
    ).toThrow(/PART_BYTES|exceeds/);
    // Plaintext sum !== uncompressedBytes
    expect(broken({ uncompressedBytes: good.uncompressedBytes + 1 })).toThrow(/uncompressedBytes/);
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

  it("refuses a target earlier than every base and names the earliest base stopTime", () => {
    const result = selectBase({ candidates, targetTime: "2026-11-30T00:00:00Z" });
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.lastBaseStopTime).toBe("2026-12-01T00:05:00Z");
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

  // PostgreSQL commit stamps are microseconds; `Date.parse` keeps milliseconds, so a base stopping
  // 400 µs after the target would be selected and its recovery_target_time could never be reached.
  it("compares the fractional seconds of a target, not their milliseconds", () => {
    const micros = [candidate("early", "2026-12-06T00:05:00.000100Z"), candidate("late", "2026-12-06T00:05:00.000500Z")];
    const before = selectBase({ candidates: micros, targetTime: "2026-12-06T00:05:00.000200Z" });
    expect(before.ok && before.base.backupId).toBe("early");
    const between = selectBase({ candidates: micros, targetTime: "2026-12-06T00:05:00.000300Z" });
    expect(between.ok && between.base.backupId).toBe("early");
    const after = selectBase({ candidates: micros, targetTime: "2026-12-06T00:05:00.000600Z" });
    expect(after.ok && after.base.backupId).toBe("late");
    // The same rule orders the `latest` pick and the refusal that names the oldest base.
    const latest = selectBase({ candidates: [...micros].reverse(), targetTime: "latest" });
    expect(latest.ok && latest.base.backupId).toBe("late");
  });

  it("refuses a target whose microseconds cannot be read", () => {
    const result = selectBase({ candidates: [candidate("x", "2026-12-06T00:05:00Z")], targetTime: "2026-12-06 00:05:00" });
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.reason).toMatch(/invalid target time/);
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
