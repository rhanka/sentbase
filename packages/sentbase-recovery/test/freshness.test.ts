import { describe, expect, it } from "vitest";
import { formatSegment } from "../src/analysis.js";
import {
  baseAgeLevel,
  freshnessLevel,
  objectPrefix,
  verifyTarget,
  walKey,
  worstLevel,
  type BaseBackupRecord,
  type BasePrefix,
  type Heartbeat,
  type ListEntry,
  type TargetListing,
} from "../src/verify.js";

const now = Date.parse("2026-12-06T12:00:00Z");
const minutesAgo = (minutes: number) => new Date(now - minutes * 60_000).toISOString();
const DAY = 24 * 60 * 60_000;

function heartbeat(overrides: Partial<Heartbeat> = {}): Heartbeat {
  return {
    checkedAt: minutesAgo(1),
    timeline: 1,
    currentInsertLsn: "0/5000000",
    lastArchivedSeg: "000000010000000000000003",
    lastArchivedAt: minutesAgo(2),
    unarchivedBytes: 0,
    spoolDepth: 0,
    oldestSpoolFileAgeSeconds: 0,
    spoolFreeBytes: 10_000_000_000,
    degradedTargets: [],
    ...overrides,
  };
}

function base(overrides: Partial<BaseBackupRecord> = {}): BaseBackupRecord {
  return {
    backupId: "20261206T000000Z-abcd",
    systemIdentifier: "7716262232635494419",
    timeline: 1,
    walSegmentSize: 16 * 1024 * 1024,
    startLsn: "0/3000028",
    stopLsn: "0/3000100",
    startSeg: "3",
    stopSeg: "3",
    startTime: "2026-12-06T00:00:00Z",
    stopTime: "2026-12-06T00:05:00Z",
    uncompressedBytes: 24_204_800,
    parts: [
      { name: "part-00001.zst.sbenc", plaintextBytes: 24_204_800, ciphertextBytes: 24_210_000, sha256: "ab" },
    ],
    kid: "0123456789abcdef",
    toolVersion: "0.1.0",
    ...overrides,
  };
}

/**
 * The freshness matrix of design §5: an idle database must never raise an alert, a stopped archiver must
 * always raise one, and a missing heartbeat is level 3 because nothing can be proven.
 */
describe("freshness matrix", () => {
  const rpoMinutes = 15;

  it("is clean when the archiver proves the database is idle", () => {
    // The newest segment is hours old, but the heartbeat says nothing is pending.
    const level = freshnessLevel({
      heartbeat: heartbeat({ checkedAt: minutesAgo(2), lastArchivedAt: minutesAgo(180) }),
      newestSegmentAt: new Date(now - 3 * 60 * 60_000).toISOString(),
      now,
      rpoMinutes,
    });
    expect(level).toBe(0);
  });

  it("warns when the heartbeat itself is stale but under the RPO", () => {
    const level = freshnessLevel({
      heartbeat: heartbeat({ checkedAt: minutesAgo(12) }),
      newestSegmentAt: minutesAgo(5),
      now,
      rpoMinutes,
    });
    expect(level).toBe(2);
  });

  it("is level 3 when the lag passes the RPO", () => {
    const level = freshnessLevel({
      heartbeat: heartbeat({ checkedAt: minutesAgo(20) }),
      newestSegmentAt: minutesAgo(20),
      now,
      rpoMinutes,
    });
    expect(level).toBe(3);
  });

  it("counts the oldest spool file as lag when the runner is stopped", () => {
    const level = freshnessLevel({
      heartbeat: heartbeat({ checkedAt: minutesAgo(30), spoolDepth: 3, oldestSpoolFileAgeSeconds: 1800 }),
      newestSegmentAt: minutesAgo(31),
      now,
      rpoMinutes,
    });
    expect(level).toBe(3);
  });

  it("takes the newest segment age into the lag when WAL is unarchived", () => {
    const level = freshnessLevel({
      heartbeat: heartbeat({ checkedAt: minutesAgo(1), unarchivedBytes: 16 * 1024 * 1024 }),
      newestSegmentAt: minutesAgo(25),
      now,
      rpoMinutes,
    });
    expect(level).toBe(3);
  });

  it("is level 3 when the heartbeat is missing", () => {
    expect(freshnessLevel({ heartbeat: null, newestSegmentAt: minutesAgo(1), now, rpoMinutes })).toBe(3);
  });

  it("ignores the newest segment age when the heartbeat proves idle", () => {
    const level = freshnessLevel({
      heartbeat: heartbeat({ checkedAt: minutesAgo(1) }),
      newestSegmentAt: null,
      now,
      rpoMinutes,
    });
    expect(level).toBe(0);
  });

  it("applies the geo profile's longer RPO", () => {
    const args = {
      heartbeat: heartbeat({ checkedAt: minutesAgo(30) }),
      newestSegmentAt: minutesAgo(30),
      now,
    };
    expect(freshnessLevel({ ...args, rpoMinutes: 15 })).toBe(3);
    expect(freshnessLevel({ ...args, rpoMinutes: 60 })).toBe(2);
  });
});

describe("base backup age", () => {
  const interval = DAY;

  it("is clean for a base younger than the interval plus the grace", () => {
    expect(baseAgeLevel({ ageMs: 6 * 60 * 60_000, intervalMs: interval, complete: true })).toBe(0);
  });

  it("warns once the age passes the interval plus two hours", () => {
    expect(baseAgeLevel({ ageMs: interval + 3 * 60 * 60_000, intervalMs: interval, complete: true })).toBe(2);
  });

  it("is level 3 past twice the interval", () => {
    expect(baseAgeLevel({ ageMs: 2 * interval + 60_000, intervalMs: interval, complete: true })).toBe(3);
  });

  it("is level 3 when the newest base is incomplete", () => {
    expect(baseAgeLevel({ ageMs: 60_000, intervalMs: interval, complete: false })).toBe(3);
  });

  it("is level 3 when there is no base at all", () => {
    expect(baseAgeLevel({ ageMs: null, intervalMs: interval, complete: false })).toBe(3);
  });
});

describe("report aggregation", () => {
  const size = 16 * 1024 * 1024;
  const index = (n: number) => formatSegment(1, BigInt(n), size);
  const object = (n: number, minutesOld: number) => ({
    name: `${prefix}wal/00000001/${index(n)}.zst.sbenc`,
    bytes: 100,
    lastModified: minutesAgo(minutesOld),
  });
  const prefix = `${"geo"}/${"geo-prod"}/v1/`;

  function record(overrides: Partial<BaseBackupRecord> = {}) {
    return base(overrides);
  }

  function completeBase(id: string, stopTime: string): BasePrefix {
    return {
      backupId: id,
      record: record({ backupId: id, stopTime, startSeg: "1", stopSeg: "3" }),
      hasCompletionMarker: true,
      oldestLastModified: stopTime,
    };
  }

  /** The part objects a complete base must ship: `verify` refuses a base whose parts are absent. */
  function partsOf(id: string, minutesOld = 120): ListEntry[] {
    return [
      {
        name: `${prefix}base/${id}/part-00001.zst.sbenc`,
        bytes: 24_210_000,
        lastModified: minutesAgo(minutesOld),
      },
    ];
  }

  function report(target: TargetListing, bases: BasePrefix[]) {
    return verifyTarget({
      target,
      tenant: "geo",
      cluster: "geo-prod",
      systemIdentifier: "7716262232635494419",
      profileBaseIntervalMs: 24 * 60 * 60_000,
      rpoMinutes: 15,
      now,
      bases,
    });
  }

  function listing(overrides: Partial<TargetListing> = {}): TargetListing {
    return {
      name: "offsite",
      required: true,
      objects: [
        { name: `${prefix}fence/7716262232635494419-00000001`, bytes: 0, lastModified: minutesAgo(600) },
        ...partsOf("b1"),
        object(1, 30),
        object(2, 25),
        object(3, 20),
      ],
      heartbeat: heartbeat({ checkedAt: minutesAgo(1) }),
      ...overrides,
    };
  }

  it("reports a clean target with its last contiguous segment and last restorable instant", () => {
    const result = report(listing(), [completeBase("b1", minutesAgo(120))]);
    expect(result.level).toBe(0);
    expect(result.lastContiguousSegment).toBe(index(3));
    expect(result.lastContiguousSegmentUploadedAt).toBe(minutesAgo(20));
    expect(worstLevel([result])).toBe(0);
  });

  it("names a missing segment and refuses the last instant when the base cannot reach stopSeg", () => {
    const objects = listing().objects.filter((entry) => !entry.name.includes(index(2)));
    const result = report(listing({ objects }), [completeBase("b1", minutesAgo(120))]);
    expect(result.level).toBe(3);
    expect(result.findings.find((f) => f.check === "contiguity")?.detail).toContain(index(2));
    expect(result.lastContiguousSegment).toBeNull();
    expect(result.lastContiguousSegmentUploadedAt).toBeNull();
  });

  it("validates every complete base, detects gaps and missing parts in an older base, and reports ranges", () => {
    const olderBase: BasePrefix = {
      backupId: "b0",
      record: record({ backupId: "b0", stopTime: minutesAgo(1440), startSeg: "10", stopSeg: "11" }),
      hasCompletionMarker: true,
      oldestLastModified: minutesAgo(1440),
    };
    const newerBase: BasePrefix = {
      backupId: "b1",
      record: record({ backupId: "b1", stopTime: minutesAgo(120), startSeg: "15", stopSeg: "16" }),
      hasCompletionMarker: true,
      oldestLastModified: minutesAgo(120),
    };
    const allSegs = [10, 11, 12, 13, 14, 15, 16].map((n) => object(n, 30 - n));
    const baseListing = listing({
      objects: [
        { name: `${prefix}fence/7716262232635494419-00000001`, bytes: 0, lastModified: minutesAgo(2000) },
        ...partsOf("b0", 1440),
        ...partsOf("b1", 120),
        ...allSegs,
      ],
      heartbeat: heartbeat({ checkedAt: minutesAgo(1), lastArchivedSeg: index(16) }),
    });
    expect(report(baseListing, [olderBase, newerBase]).level).toBe(0);

    // Gap in segments 13..14 (between older base stopSeg=11 and newer base startSeg=15):
    // must fail at level 3 with a formatted range and report segment 12 as last contiguous.
    const withGap = {
      ...baseListing,
      objects: baseListing.objects.filter((e) => !e.name.includes(index(13)) && !e.name.includes(index(14))),
    };
    const gapReport = report(withGap, [olderBase, newerBase]);
    expect(gapReport.level).toBe(3);
    expect(gapReport.findings.find((f) => f.check === "contiguity")?.detail).toContain(`${index(13)}..${index(14)}`);
    expect(gapReport.lastContiguousSegment).toBe(index(12));
    expect(gapReport.lastContiguousSegmentUploadedAt).toBe(minutesAgo(30 - 12));

    // Missing part belonging only to the older base must not return level 0.
    const olderPartMissing = {
      ...baseListing,
      objects: baseListing.objects.filter((e) => e.name !== `${prefix}base/b0/part-00001.zst.sbenc`),
    };
    const olderPartReport = report(olderPartMissing, [olderBase, newerBase]);
    expect(olderPartReport.level).toBeGreaterThanOrEqual(2);
    expect(olderPartReport.findings.find((f) => f.check === "base-parts")?.detail).toContain("b0");

    // Directory / record backupId mismatch fails closed at level 3.
    const mismatchedId: BasePrefix = {
      backupId: "b0",
      record: record({ backupId: "other-id", stopTime: minutesAgo(1440), startSeg: "10", stopSeg: "11" }),
      hasCompletionMarker: true,
      oldestLastModified: minutesAgo(1440),
    };
    expect(report(baseListing, [mismatchedId, newerBase]).level).toBe(3);
  });

  it("rejects trailing-garbage fences, nested fences, wrong-directory WAL segments, and nested WAL paths", () => {
    // Trailing garbage in fence name
    const garbageFence = listing({
      objects: listing().objects.map((entry) =>
        entry.name.includes("fence/") ? { ...entry, name: `${entry.name}-extra` } : entry,
      ),
    });
    expect(report(garbageFence, [completeBase("b1", minutesAgo(120))]).findings.find((f) => f.check === "fence")?.level).toBe(3);

    // Nested fence object
    const nestedFence = listing({
      objects: listing().objects.map((entry) =>
        entry.name.includes("fence/")
          ? { ...entry, name: `${prefix}fence/nested/7716262232635494419-00000001` }
          : entry,
      ),
    });
    expect(report(nestedFence, [completeBase("b1", minutesAgo(120))]).findings.find((f) => f.check === "fence")?.level).toBe(3);

    // Segment of timeline 1 placed under timeline 2 directory must NOT count for contiguity and must flag timeline.
    const wrongDir = listing({
      objects: listing().objects.map((entry) =>
        entry.name.includes(index(2))
          ? { ...entry, name: `${prefix}wal/00000002/${index(2)}.zst.sbenc` }
          : entry,
      ),
    });
    const wrongDirReport = report(wrongDir, [completeBase("b1", minutesAgo(120))]);
    expect(wrongDirReport.level).toBe(3);
    expect(wrongDirReport.findings.find((f) => f.check === "timeline")?.level).toBe(3);
    expect(wrongDirReport.findings.find((f) => f.check === "contiguity")?.detail).toContain(index(2));

    // Nested object under wal/<tli>/sub/ must be reported instead of silently ignored.
    const nestedWal = listing({
      objects: [
        ...listing().objects,
        { name: `${prefix}wal/00000001/sub/${index(4)}.zst.sbenc`, bytes: 100, lastModified: minutesAgo(10) },
      ],
    });
    expect(report(nestedWal, [completeBase("b1", minutesAgo(120))]).level).toBe(3);
  });

  it("refuses a target with no fence, or a fence for another system identifier", () => {
    const objects = listing().objects.filter((entry) => !entry.name.includes("fence/"));
    expect(report(listing({ objects }), [completeBase("b1", minutesAgo(120))]).findings[0]!.check).toBe("fence");
    const foreign = listing().objects.map((entry) =>
      entry.name.includes("fence/")
        ? { ...entry, name: `${prefix}fence/9999999999999999999-00000001` }
        : entry,
    );
    const result = report(listing({ objects: foreign }), [completeBase("b1", minutesAgo(120))]);
    expect(result.findings.find((f) => f.check === "fence")?.level).toBe(3);
  });

  it("refuses an object under a foreign timeline directory", () => {
    const objects = [
      ...listing().objects,
      { name: `${prefix}wal/00000002/${formatSegment(2, 3n, size)}.zst.sbenc`, bytes: 1, lastModified: minutesAgo(1) },
    ];
    const result = report(listing({ objects }), [completeBase("b1", minutesAgo(120))]);
    expect(result.findings.find((f) => f.check === "timeline")?.level).toBe(3);
  });

  it("caps an optional target at level 2 even when the chain is broken", () => {
    const objects = listing().objects.filter((entry) => !entry.name.includes(index(2)));
    const result = report(listing({ name: "second", required: false, objects }), [
      completeBase("b1", minutesAgo(120)),
    ]);
    expect(result.level).toBe(2);
    expect(worstLevel([result])).toBe(2);
  });

  it("reports an incomplete newest base as level 3 and an old incomplete base as a warning", () => {
    const incomplete = report(listing(), [
      // 600 min is 10 h: under the 24 h grace, so only the incomplete newest base is reported.
      { backupId: "b1", record: null, hasCompletionMarker: false, oldestLastModified: minutesAgo(600) },
      { backupId: "b0", record: null, hasCompletionMarker: false, oldestLastModified: minutesAgo(30 * 60) },
    ]);
    expect(incomplete.findings.find((f) => f.check === "base")?.level).toBe(3);
    expect(incomplete.findings.find((f) => f.check === "incomplete-base")?.level).toBe(2);
    // 600 min is 10 h: under the 24 h grace, so an abandoned base that young is not reported.
    const recent = report(listing(), [
      { backupId: "b1", record: null, hasCompletionMarker: false, oldestLastModified: minutesAgo(600) },
    ]);
    expect(recent.findings.find((f) => f.check === "incomplete-base")).toBeUndefined();
  });

  it("takes the worst level across targets", () => {
    const clean = report(listing(), [completeBase("b1", minutesAgo(120))]);
    const warning = report(listing({ name: "second", required: false, heartbeat: heartbeat({ checkedAt: minutesAgo(12) }) }), [
      completeBase("b1", minutesAgo(120)),
    ]);
    expect(worstLevel([clean, warning])).toBe(2);
  });

  it("refuses a target whose tail was deleted past the newest base", () => {
    // The base stops at segment 3, the archiver reported 5: segments 4 and 5 were pruned away.
    const objects = listing().objects.filter((entry) => !/00000003000[45]/.test(entry.name));
    const withTail = listing({ objects, heartbeat: heartbeat({ lastArchivedSeg: index(5) }) });
    const result = report(withTail, [completeBase("b1", minutesAgo(120))]);
    expect(result.level).toBe(3);
    expect(result.findings.find((f) => f.check === "contiguity")?.detail).toContain("4");
  });

  it("parses heartbeat lastArchivedSeg across the 4 GiB log-file rollover and detects gaps at 256", () => {
    // 16 MiB segments: 256 per 4 GiB log file. Indexes 255 (log 0 seg FF), 256 (log 1 seg 00), 257 (log 1 seg 01).
    const rolloverBase: BasePrefix = {
      backupId: "b1",
      record: record({ backupId: "b1", stopTime: minutesAgo(120), startSeg: "255", stopSeg: "255" }),
      hasCompletionMarker: true,
      oldestLastModified: minutesAgo(120),
    };
    const rolloverObjects = [
      { name: `${prefix}fence/7716262232635494419-00000001`, bytes: 0, lastModified: minutesAgo(600) },
      ...partsOf("b1"),
      object(255, 30),
      object(256, 25),
      object(257, 20),
    ];
    const clean = report(
      listing({
        objects: rolloverObjects,
        heartbeat: heartbeat({ checkedAt: minutesAgo(1), lastArchivedSeg: index(257) }),
      }),
      [rolloverBase],
    );
    expect(clean.level).toBe(0);
    expect(clean.lastContiguousSegment).toBe(index(257));
    expect(clean.lastContiguousSegmentUploadedAt).toBe(minutesAgo(20));

    // Delete 256 with heartbeat at 257: must report 256 missing and last contiguous 255.
    const deleted256 = report(
      listing({
        objects: rolloverObjects.filter((e) => !e.name.includes(index(256))),
        heartbeat: heartbeat({ checkedAt: minutesAgo(1), lastArchivedSeg: index(257) }),
      }),
      [rolloverBase],
    );
    expect(deleted256.level).toBe(3);
    expect(deleted256.findings.find((f) => f.check === "contiguity")?.detail).toContain(index(256));
    expect(deleted256.lastContiguousSegment).toBe(index(255));

    // Malformed or wrong-timeline heartbeat lastArchivedSeg must fail closed at level 3.
    const badSeg = report(
      listing({
        objects: rolloverObjects,
        heartbeat: heartbeat({ checkedAt: minutesAgo(1), lastArchivedSeg: "not-a-segment" }),
      }),
      [rolloverBase],
    );
    expect(badSeg.level).toBe(3);
    expect(badSeg.findings.find((f) => f.check === "heartbeat-segment")?.level).toBe(3);

    const wrongTliSeg = report(
      listing({
        objects: rolloverObjects,
        heartbeat: heartbeat({ checkedAt: minutesAgo(1), lastArchivedSeg: formatSegment(2, 257n, size) }),
      }),
      [rolloverBase],
    );
    expect(wrongTliSeg.level).toBe(3);
    expect(wrongTliSeg.findings.find((f) => f.check === "heartbeat-segment")?.level).toBe(3);
  });

  it("refuses a target with no WAL object at all", () => {
    const objects = listing().objects.filter((entry) => !entry.name.includes("/wal/"));
    const result = report(listing({ objects }), [completeBase("b1", minutesAgo(120))]);
    expect(result.level).toBe(3);
    expect(result.findings.find((f) => f.check === "contiguity")?.detail).toContain("no WAL segment");
    expect(result.lastContiguousSegmentUploadedAt).toBeNull();
  });

  it("refuses a zero-byte WAL object and a base whose parts are gone or resized", () => {
    const zeroWal = listing().objects.map((entry) =>
      entry.name.includes(index(2)) ? { ...entry, bytes: 0 } : entry,
    );
    expect(report(listing({ objects: zeroWal }), [completeBase("b1", minutesAgo(120))]).findings.find(
      (f) => f.check === "wal-size",
    )?.level).toBe(3);

    const partName = `${prefix}base/b1/part-00001.zst.sbenc`;
    const resized = listing({
      objects: listing().objects.map((entry) => (entry.name === partName ? { ...entry, bytes: 1 } : entry)),
    });
    expect(report(resized, [completeBase("b1", minutesAgo(120))]).findings.find(
      (f) => f.check === "base-parts",
    )?.level).toBe(3);
    const gone = listing({
      objects: listing().objects.filter((entry) => entry.name !== partName),
    });
    expect(
      report(gone, [completeBase("b1", minutesAgo(120))]).findings.find((f) => f.check === "base-parts")
        ?.detail,
    ).toContain("missing");
  });

  it("refuses a base from another system identifier or timeline than the fence and heartbeat", () => {
    const foreign = report(listing(), [completeBase("b1", minutesAgo(120))]);
    expect(foreign.findings.find((f) => f.check === "system-identifier")).toBeUndefined();

    const otherSystem = verifyTarget({
      target: listing(),
      tenant: "geo",
      cluster: "geo-prod",
      systemIdentifier: "7716262232635494419",
      expectedSystemIdentifier: "1234",
      profileBaseIntervalMs: 24 * 60 * 60_000,
      rpoMinutes: 15,
      now,
      bases: [completeBase("b1", minutesAgo(120))],
    });
    expect(otherSystem.level).toBe(3);

    const wrongHeartbeat = listing({ heartbeat: heartbeat({ timeline: 2, lastArchivedSeg: index(3) }) });
    expect(report(wrongHeartbeat, [completeBase("b1", minutesAgo(120))]).findings.find(
      (f) => f.check === "heartbeat-timeline",
    )?.level).toBe(3);
  });

  it("refuses a target the archiver reports degraded", () => {
    const result = report(listing({ heartbeat: heartbeat({ degradedTargets: ["offsite"] }) }), [
      completeBase("b1", minutesAgo(120)),
    ]);
    expect(result.findings.find((f) => f.check === "degraded")?.level).toBe(3);
  });

  it("never reads an unparsable timestamp as fresh", () => {
    expect(
      freshnessLevel({ heartbeat: heartbeat({ checkedAt: "not-a-time" }), newestSegmentAt: minutesAgo(1), now, rpoMinutes: 15 }),
    ).toBe(3);
    // Unarchived bytes with no WAL object in the bucket is not "lag 0".
    expect(
      freshnessLevel({
        heartbeat: heartbeat({ unarchivedBytes: 16 * 1024 * 1024 }),
        newestSegmentAt: null,
        now,
        rpoMinutes: 15,
      }),
    ).toBe(3);
    const badStamp = report(
      listing(),
      [{ backupId: "b1", record: record({ stopTime: "yesterday-ish" }), hasCompletionMarker: true, oldestLastModified: minutesAgo(120) }],
    );
    expect(badStamp.findings.find((f) => f.check === "base-age")?.level).toBe(3);
    expect(badStamp.newestBase).toBeNull();
  });
});

describe("object keys", () => {
  it("builds the archive prefix from two slugs", () => {
    expect(objectPrefix("geo", "geo-prod")).toBe("geo/geo-prod/v1/");
  });

  it("refuses a tenant or cluster slug that could escape the prefix", () => {
    for (const bad of ["", "../other", "geo/prod", "Geo", "geo.prod", "-geo", "a".repeat(64)]) {
      expect(() => objectPrefix(bad, "geo-prod")).toThrow(/invalid tenant slug/);
      expect(() => objectPrefix("geo", bad)).toThrow(/invalid cluster slug/);
    }
  });

  it("names the WAL object of a segment, a timeline history and a backup label", () => {
    expect(walKey("geo/geo-prod/v1/", "0000000A0000000000000003")).toBe(
      "geo/geo-prod/v1/wal/0000000A/0000000A0000000000000003.zst.sbenc",
    );
    expect(walKey("p/", "0000000A.history")).toBe("p/wal/0000000A.history.zst.sbenc");
    expect(walKey("p/", "0000000A0000000000000003.0000000A.backup")).toBe(
      "p/wal/0000000A/0000000A0000000000000003.0000000A.backup.zst.sbenc",
    );
  });

  it("refuses a name that has no timeline, instead of emitting a bogus directory", () => {
    for (const bad of ["", "garbage", "0000000a0000000000000003", "../../etc/passwd", "0000000A/"]) {
      expect(() => walKey("p/", bad)).toThrow(/invalid WAL object name/);
    }
  });
});
