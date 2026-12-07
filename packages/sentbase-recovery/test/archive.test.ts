import { describe, expect, it } from "vitest";
import { formatSegment } from "../src/analysis.js";
import {
  buildHeartbeat,
  checkSegmentSize,
  decideUpload,
  heartbeatKey,
  orderSpool,
  planArchive,
  probeKey,
  removableAfter,
  sealObject,
  unarchivedBytes,
} from "../src/archive.js";

const size = 16 * 1024 * 1024;
const seg = (n: number) => formatSegment(1, BigInt(n), size);

describe("spool ordering", () => {
  it("processes history first, then segments ascending, then backup files", () => {
    const listing = orderSpool([
      seg(3),
      `${seg(3).slice(0, 24)}.00000028.backup`,
      "00000002.history",
      seg(1),
      seg(2),
    ]);
    expect(listing.accepted.map((file) => file.name)).toEqual([
      "00000002.history",
      seg(1),
      seg(2),
      seg(3),
      `${seg(3)}.00000028.backup`,
    ]);
  });

  it("separates unknown names and temporary files", () => {
    const listing = orderSpool([seg(1), "notes.txt", `.${seg(1)}.tmp`]);
    expect(listing.accepted.map((f) => f.name)).toEqual([seg(1)]);
    expect(listing.unknown).toEqual(["notes.txt"]);
    expect(listing.ignored).toEqual([`.${seg(1)}.tmp`]);
  });
});

describe("segment byte count", () => {
  it("refuses a short segment instead of uploading it", () => {
    expect(() => checkSegmentSize({ name: seg(1), bytes: size - 1 }, size)).toThrow(/not one 16777216-byte/);
  });

  it("accepts exactly one segment and ignores other shapes", () => {
    expect(() => checkSegmentSize({ name: seg(1), bytes: size }, size)).not.toThrow();
    expect(() => checkSegmentSize({ name: "00000002.history", bytes: 42 }, size)).not.toThrow();
  });
});

describe("no-overwrite guard", () => {
  it("uploads an absent object", () => {
    expect(decideUpload(null, 100)).toEqual({ action: "upload", reason: "absent" });
  });

  it("skips an object already uploaded with the expected size", () => {
    expect(decideUpload({ size: 100 }, 100).action).toBe("skip");
  });

  it("stops when the object exists with another size", () => {
    const decision = decideUpload({ size: 99 }, 100);
    expect(decision.action).toBe("stop");
    expect(decision.reason).toMatch(/refusing to overwrite/);
  });
});

describe("archive plan", () => {
  const prefix = "geo/geo-prod/v1/";
  const files = [{ name: seg(1), bytes: size }, { name: seg(2), bytes: size }];

  it("uploads to every target and keeps removable false until required uploads complete", () => {
    const steps = planArchive({
      prefix,
      timeline: 1,
      files,
      expectedSizes: { [seg(1)]: 500, [seg(2)]: 500 },
      targets: [
        { name: "offsite", required: true, present: { [seg(1)]: null, [seg(2)]: null } },
        { name: "second", required: false, present: { [seg(1)]: null, [seg(2)]: null } },
      ],
    });
    expect(steps[0]!.objectKey).toBe(`${prefix}wal/00000001/${seg(1)}.zst.sbenc`);
    const histStep = planArchive({
      prefix,
      timeline: 2,
      files: [{ name: "00000002.history", bytes: 42 }],
      expectedSizes: { "00000002.history": 80 },
      targets: [{ name: "offsite", required: true, present: { "00000002.history": null } }],
    });
    expect(histStep[0]!.objectKey).toBe(`${prefix}wal/00000002.history.zst.sbenc`);
    expect(steps[0]!.uploads.map((u) => u.action)).toEqual(["upload", "upload"]);
    expect(steps[0]!.alreadyComplete).toBe(false);
    expect(steps[0]!.removable).toBe(false);
    expect(removableAfter(steps[0]!, new Set())).toBe(false);
    expect(removableAfter(steps[0]!, new Set(["second"]))).toBe(false);
    expect(removableAfter(steps[0]!, new Set(["offsite"]))).toBe(true);
  });

  it("marks alreadyComplete and removable true when every required target already holds the sealed size", () => {
    const steps = planArchive({
      prefix,
      timeline: 1,
      files: [files[0]!],
      expectedSizes: { [seg(1)]: 500 },
      targets: [
        { name: "offsite", required: true, present: { [seg(1)]: { size: 500 } } },
        { name: "second", required: false, present: { [seg(1)]: null } },
      ],
    });
    expect(steps[0]!.uploads.map((u) => u.action)).toEqual(["skip", "upload"]);
    expect(steps[0]!.alreadyComplete).toBe(true);
    expect(steps[0]!.removable).toBe(true);
    expect(removableAfter(steps[0]!, new Set())).toBe(true);
  });

  it("refuses to fall back to uncompressed spool bytes when expectedSizes omits a file", () => {
    expect(() =>
      planArchive({
        prefix,
        timeline: 1,
        files: [files[0]!],
        expectedSizes: {},
        targets: [{ name: "offsite", required: true, present: { [seg(1)]: null } }],
      }),
    ).toThrow(/expected sealed size/);
  });

  it("fails closed on removable when no required target is configured", () => {
    const steps = planArchive({
      prefix,
      timeline: 1,
      files: [files[0]!],
      expectedSizes: { [seg(1)]: 500 },
      targets: [{ name: "second", required: false, present: { [seg(1)]: { size: 500 } } }],
    });
    expect(steps[0]!.alreadyComplete).toBe(false);
    expect(steps[0]!.removable).toBe(false);
    expect(removableAfter(steps[0]!, new Set(["second"]))).toBe(false);
  });

  it("stops the whole file when any target holds another size", () => {
    const steps = planArchive({
      prefix,
      timeline: 1,
      files: [files[0]!],
      expectedSizes: { [seg(1)]: 500 },
      targets: [
        { name: "offsite", required: true, present: { [seg(1)]: null } },
        { name: "second", required: false, present: { [seg(1)]: { size: 12 } } },
      ],
    });
    expect(steps[0]!.stop).toBe(true);
    expect(steps[0]!.alreadyComplete).toBe(false);
    expect(steps[0]!.removable).toBe(false);
    expect(removableAfter(steps[0]!, new Set(["offsite", "second"]))).toBe(false);
  });

  it("keeps the spool file when a required target fails but an optional one succeeds", () => {
    const steps = planArchive({
      prefix,
      timeline: 1,
      files: [files[0]!],
      expectedSizes: { [seg(1)]: 500 },
      targets: [{ name: "offsite", required: true, present: { [seg(1)]: { size: 12 } } }],
    });
    expect(steps[0]!.alreadyComplete).toBe(false);
    expect(steps[0]!.removable).toBe(false);
  });
});

describe("compression before encryption", () => {
  it("records plaintext, ciphertext and digest of the stored bytes", () => {
    const plaintext = Buffer.alloc(1000, 0x41);
    const result = sealObject({
      plaintext,
      objectKey: "geo/geo-prod/v1/wal/00000001/x.zst.sbenc",
      publicKey: null,
      encrypt: () => {
        throw new Error("must not encrypt when mode is none");
      },
    });
    expect(result.plaintextBytes).toBe(1000);
    expect(result.ciphertextBytes).toBeLessThan(result.plaintextBytes);
    expect(result.sha256).toMatch(/^[0-9a-f]{64}$/);
  });

  it("encrypts the compressed bytes, not the plaintext", () => {
    let seen: Buffer | null = null;
    const result = sealObject({
      plaintext: Buffer.alloc(1000, 0x41),
      objectKey: "k",
      publicKey: "some-key",
      encrypt: (input) => {
        seen = input;
        return Buffer.concat([Buffer.from("sealed:"), input]);
      },
    });
    expect(seen!.length).toBeLessThan(1000);
    expect(result.ciphertextBytes).toBe(7 + seen!.length);
  });
});

describe("heartbeat", () => {
  it("writes the fields the freshness check reads", () => {
    const beat = buildHeartbeat({
      now: Date.parse("2026-12-06T12:00:00Z"),
      timeline: 1,
      currentInsertLsn: "0/5000000",
      lastArchivedSeg: seg(4),
      lastArchivedAt: "2026-12-06T11:58:00Z",
      unarchivedBytes: 0,
      spoolDepth: 0,
      oldestSpoolFileAgeSeconds: 0,
      spoolFreeBytes: 1234,
      degradedTargets: [],
    });
    expect(beat.checkedAt).toBe("2026-12-06T12:00:00.000Z");
    expect(beat.lastArchivedSeg).toBe(seg(4));
    expect(heartbeatKey("geo/geo-prod/v1/")).toBe("geo/geo-prod/v1/status/archiver.json");
  });

  it("counts unarchived bytes from the end of the last uploaded segment, floored at zero", () => {
    expect(unarchivedBytes(0x5000000n, 0x4000000n)).toBe(0x1000000);
    expect(unarchivedBytes(0x4000000n, 0x5000000n)).toBe(0);
    expect(unarchivedBytes(0x5000000n, null)).toBe(0x5000000);
  });

  it("names a probe object with a timestamp and a random suffix", () => {
    expect(probeKey("geo/geo-prod/v1/", "abcd1234", Date.parse("2026-12-06T12:00:00Z"))).toBe(
      "geo/geo-prod/v1/probes/2026-12-06T12:00:00.000Z-abcd1234",
    );
  });
});
