import { describe, expect, it } from "vitest";
import {
  classifySpoolName,
  contiguity,
  formatSegment,
  isExactSegment,
  lastContiguousSegmentName,
  parseSegment,
  segmentsPerLogFile,
  stopSegmentOf,
} from "../src/analysis.js";

const LSN = (hi: number, lo: number) => BigInt(hi) * 0x1_0000_0000n + BigInt(lo);

describe("segment arithmetic", () => {
  it("maps an LSN to its segment for each supported segment size", () => {
    expect(parseSegment("000000010000000000000001", 16 * 1024 * 1024)).toEqual({
      logFile: 0,
      segment: 1,
      timeline: 1,
      index: 1n,
    });
    // 1 GiB segments: four per 4 GiB log file, so the third name in a log file has index 2.
    expect(parseSegment("000000010000000000000002", 1024 * 1024 * 1024)?.index).toBe(2n);
    // 64 MiB segments: 64 per log file, so log 1 segment 0 is index 64.
    expect(parseSegment("000000010000000100000000", 64 * 1024 * 1024)?.index).toBe(64n);
  });

  it("counts segments per log file from the segment size", () => {
    expect(segmentsPerLogFile(16 * 1024 * 1024)).toBe(256);
    expect(segmentsPerLogFile(64 * 1024 * 1024)).toBe(64);
    expect(segmentsPerLogFile(1024 * 1024 * 1024)).toBe(4);
    expect(() => segmentsPerLogFile(0)).toThrow();
  });

  it("round-trips a segment index to its 24-hex name", () => {
    for (const size of [16 * 1024 * 1024, 64 * 1024 * 1024, 1024 * 1024 * 1024]) {
      for (const index of [1n, 2n, 255n, 256n, 257n, 4097n]) {
        const name = formatSegment(1, index, size);
        expect(parseSegment(name, size)?.index).toBe(index);
      }
    }
  });

  it("formats the timeline in the high 8 hex digits", () => {
    expect(formatSegment(2, 1, 16 * 1024 * 1024)).toBe("000000020000000000000001");
    expect(formatSegment(0x2a, 5, 16 * 1024 * 1024)).toBe("0000002A0000000000000005");
    // Log-file rollover happens inside a timeline: index 256 is the first segment of log 1.
    expect(formatSegment(1, 256n, 16 * 1024 * 1024)).toBe("000000010000000100000000");
    // 1 GiB segments: 4 per log file, so index 5 is log 1 segment 1.
    expect(formatSegment(1, 5n, 1024 * 1024 * 1024)).toBe("000000010000000100000001");
  });

  it("computes stopSeg with the XLByteToPrevSeg rule", () => {
    const size = 16 * 1024 * 1024;
    // End-LSN exactly on a boundary names the previous segment, one byte past it names this one.
    expect(stopSegmentOf(0x2000000n, size)).toBe(1n);
    expect(stopSegmentOf(0x2000001n, size)).toBe(2n);
    expect(stopSegmentOf(0x3000100n, size)).toBe(3n);
    expect(stopSegmentOf(0x4000000n, size)).toBe(3n);
    expect(stopSegmentOf(0x4000001n, size)).toBe(4n);
    // The value a real backup reports: Start-LSN 0/3000028, End-LSN 0/3000100.
    expect(stopSegmentOf(LSN(0, 0x3000100), size)).toBe(3n);
  });

  it("parses PostgreSQL LSN text form", () => {
    expect(parseSegment("000000010000000000000003", 16 * 1024 * 1024)?.index).toBe(3n);
    expect(parseSegment("00000001000000000000000G", 16 * 1024 * 1024)).toBeNull();
    expect(parseSegment("short", 16 * 1024 * 1024)).toBeNull();
  });

  it("recognises an exactly sized segment and refuses other lengths", () => {
    expect(isExactSegment(16 * 1024 * 1024, 16 * 1024 * 1024)).toBe(true);
    expect(isExactSegment(16 * 1024 * 1024 - 1, 16 * 1024 * 1024)).toBe(false);
  });
});

describe("spool name filter", () => {
  it("accepts the three handled shapes", () => {
    expect(classifySpoolName("000000010000000000000001")).toBe("segment");
    expect(classifySpoolName("00000001.history")).toBe("history");
    expect(classifySpoolName("000000010000000000000003.00000028.backup")).toBe("backup");
  });

  it("ignores the temporary files the archive_command writes for segments, history, and backup labels", () => {
    expect(classifySpoolName(".000000010000000000000001.tmp")).toBe("ignored");
    expect(classifySpoolName(".00000002.history.tmp")).toBe("ignored");
    expect(classifySpoolName(".000000010000000000000003.00000028.backup.tmp")).toBe("ignored");
    expect(classifySpoolName(".notes.txt.tmp")).toBe("unknown");
  });

  it("reports anything else so the caller can warn and leave it", () => {
    expect(classifySpoolName("notes.txt")).toBe("unknown");
    expect(classifySpoolName("0000000g0000000000000001")).toBe("unknown");
    expect(classifySpoolName("../escape")).toBe("unknown");
    expect(classifySpoolName("000000010000000000000001.partial")).toBe("unknown");
  });

  it("orders history first, then segments ascending, then backup files", () => {
    const names = [
      "000000010000000000000002",
      "000000010000000000000003.00000028.backup",
      "00000002.history",
      "000000010000000000000001",
      "notes.txt",
      ".000000010000000000000009.tmp",
    ];
    expect(classifySpoolName("00000001.history")).toBe("history");
    const sorted = names
      .map((name) => ({ name, kind: classifySpoolName(name) }))
      .filter((entry) => entry.kind === "segment" || entry.kind === "history" || entry.kind === "backup")
      .sort((a, b) => {
        const rank = (kind: string) => (kind === "history" ? 0 : kind === "segment" ? 1 : 2);
        return rank(a.kind) - rank(b.kind) || a.name.localeCompare(b.name);
      })
      .map((entry) => entry.name);
    expect(sorted).toEqual([
      "00000002.history",
      "000000010000000000000001",
      "000000010000000000000002",
      "000000010000000000000003.00000028.backup",
    ]);
  });
});

describe("contiguity", () => {
  const size = 16 * 1024 * 1024;
  const names = (...indexes: number[]) =>
    indexes.map((index) => formatSegment(1, BigInt(index), size));

  it("reports a complete chain inside one log file", () => {
    const result = contiguity({ names: names(1, 2, 3), timeline: 1, walSegmentSize: size, from: 1n });
    expect(result).toMatchObject({ complete: true, missing: [], lastSegment: 3n });
  });

  it("names a gap at the start of the range", () => {
    const result = contiguity({ names: names(2, 3), timeline: 1, walSegmentSize: size, from: 1n });
    expect(result.complete).toBe(false);
    expect(result.missing).toEqual([1n]);
  });

  it("names a gap in the middle", () => {
    const result = contiguity({ names: names(1, 2, 4, 5), timeline: 1, walSegmentSize: size, from: 1n });
    expect(result.missing).toEqual([3n]);
  });

  it("crosses a log-file boundary without a gap", () => {
    const result = contiguity({
      names: names(255, 256, 257),
      timeline: 1,
      walSegmentSize: size,
      from: 255n,
    });
    expect(result).toMatchObject({ complete: true, missing: [], lastSegment: 257n });
  });

  it("names a gap across a log-file boundary", () => {
    const result = contiguity({
      names: names(255, 257, 258),
      timeline: 1,
      walSegmentSize: size,
      from: 255n,
    });
    expect(result.missing).toEqual([256n]);
  });

  it("ignores .backup objects in the gap math", () => {
    const result = contiguity({
      names: [...names(1, 2, 3), "000000010000000000000003.00000028.backup"],
      timeline: 1,
      walSegmentSize: size,
      from: 1n,
    });
    expect(result).toMatchObject({ complete: true, missing: [], lastSegment: 3n });
  });

  it("ignores another timeline's segments and counts their presence separately", () => {
    const result = contiguity({
      names: [...names(1, 2), formatSegment(2, 3, size)],
      timeline: 1,
      walSegmentSize: size,
      from: 1n,
    });
    expect(result.complete).toBe(true);
    expect(result.foreignTimeline).toEqual([formatSegment(2, 3, size)]);
  });

  it("caps the missing list so a long outage stays readable", () => {
    const result = contiguity({ names: names(1), timeline: 1, walSegmentSize: size, from: 1n });
    // The chain stops at the newest object present: segment 1 only.
    expect(result.complete).toBe(true);
    const capped = contiguity({
      names: names(1, 400),
      timeline: 1,
      walSegmentSize: size,
      from: 1n,
      maxMissing: 5,
    });
    expect(capped.missing).toHaveLength(5);
    expect(capped.missingTruncated).toBe(true);
  });

  it("reports the last contiguous segment, not an instant claimed as restorable", () => {
    const result = contiguity({ names: names(1, 2, 3), timeline: 1, walSegmentSize: size, from: 1n });
    expect(result.lastContiguous).toBe(3n);
    expect(lastContiguousSegmentName(result, 1, size)).toBe(formatSegment(1, 3n, size));

    // When a gap follows a contiguous prefix, lastContiguous names the last usable segment before the gap.
    const gapped = contiguity({ names: names(1, 2, 3, 5), timeline: 1, walSegmentSize: size, from: 1n });
    expect(gapped.complete).toBe(false);
    expect(gapped.lastContiguous).toBe(3n);
    expect(lastContiguousSegmentName(gapped, 1, size)).toBe(formatSegment(1, 3n, size));

    // When `from` itself is missing, there is no contiguous prefix.
    const missingStart = contiguity({ names: names(2, 3), timeline: 1, walSegmentSize: size, from: 1n });
    expect(missingStart.lastContiguous).toBeNull();
    expect(lastContiguousSegmentName(missingStart, 1, size)).toBeNull();
  });

  it("is incomplete when only segments below `from` are present", () => {
    // The chain starts at 5; stale segments 1..3 are retained but nothing at or after 5 exists.
    const result = contiguity({ names: names(1, 2, 3), timeline: 1, walSegmentSize: size, from: 5n });
    expect(result.complete).toBe(false);
    expect(result.lastSegment).toBeNull();
    expect(lastContiguousSegmentName(result, 1, size)).toBeNull();
  });

  it("is incomplete when `from` itself is the only segment below a required `through`", () => {
    const result = contiguity({
      names: names(1),
      timeline: 1,
      walSegmentSize: size,
      from: 1n,
      through: 4n,
    });
    expect(result.complete).toBe(false);
    expect(result.missing).toEqual([2n, 3n, 4n]);
    expect(result.lastSegment).toBe(1n);
  });

  it("is complete when every segment through `through` is present", () => {
    const result = contiguity({
      names: names(1, 2, 3, 4),
      timeline: 1,
      walSegmentSize: size,
      from: 1n,
      through: 4n,
    });
    expect(result).toMatchObject({ complete: true, missing: [], lastSegment: 4n });
  });

  it("stops scanning once the missing list is full on a sparse high segment", () => {
    // Segment 100000 is present; scanning 2..100000 for gaps must stop at the cap, not the end.
    const result = contiguity({
      names: names(1, 100_000),
      timeline: 1,
      walSegmentSize: size,
      from: 1n,
      maxMissing: 3,
    });
    expect(result.missing).toEqual([2n, 3n, 4n]);
    expect(result.missingTruncated).toBe(true);
    expect(result.complete).toBe(false);
  });

  it("does not flag truncation when the missing list exactly fills the cap", () => {
    const result = contiguity({
      names: names(1, 5),
      timeline: 1,
      walSegmentSize: size,
      from: 1n,
      maxMissing: 3,
    });
    expect(result.missing).toEqual([2n, 3n, 4n]);
    expect(result.missingTruncated).toBe(false);
  });
});
