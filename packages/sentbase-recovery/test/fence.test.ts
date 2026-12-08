import { describe, expect, it } from "vitest";
import { formatSegment } from "../src/analysis.js";
import { assertFenceEmpty, fenceEntryName, fenceKeyFor, parseFence, prefixFor, verifyFence } from "../src/fence.js";

describe("prefix", () => {
  it("nests the tenant, cluster and format version under the bucket and rejects invalid slugs", () => {
    expect(prefixFor("geo", "geo-prod")).toBe("geo/geo-prod/v1/");
    expect(() => prefixFor("../other", "geo-prod")).toThrow(/invalid tenant slug/);
    expect(() => prefixFor("geo", "bad/cluster")).toThrow(/invalid cluster slug/);
  });

  it("builds the fence key with a trailing slash so a listing returns the entries", () => {
    expect(fenceKeyFor("geo/geo-prod/v1/")).toBe("geo/geo-prod/v1/fence/");
  });
});

describe("fence entry", () => {
  it("binds a prefix to one system identifier and one timeline", () => {
    expect(fenceEntryName("7716262232635494419", 1)).toBe("7716262232635494419-00000001");
    expect(fenceEntryName("7716262232635494419", 0x2a)).toBe("7716262232635494419-0000002a");
  });

  it("parses an entry back", () => {
    expect(parseFence("7716262232635494419-00000001")).toEqual({
      systemIdentifier: "7716262232635494419",
      timeline: 1,
    });
    expect(parseFence("nonsense")).toBeNull();
    expect(parseFence("7716262232635494419-0000000")).toBeNull();
  });
});

describe("fence decision", () => {
  const live = { systemIdentifier: "7716262232635494419", timeline: 1 };
  const fenceDir = fenceKeyFor(prefixFor("geo", "geo-prod"));
  const verify = (keys: readonly string[], target = live) => verifyFence({ keys, live: target, fenceDir });

  it("accepts exactly one entry equal to the live pair", () => {
    const result = verify([fenceEntryName("7716262232635494419", 1)]);
    expect(result.ok).toBe(true);
    expect(result.exitCode).toBe(0);
  });

  it("refuses an empty fence with exit 3", () => {
    const result = verify([]);
    expect(result.ok).toBe(false);
    expect(result.exitCode).toBe(3);
    expect(result.reason).toMatch(/no fence/);
  });

  it("refuses more than one entry", () => {
    const result = verify([fenceEntryName("7716262232635494419", 1), fenceEntryName("7716262232635494419", 2)]);
    expect(result.exitCode).toBe(3);
    expect(result.reason).toMatch(/2 entries/);
  });

  it("refuses a restored copy on a new timeline", () => {
    const result = verify([fenceEntryName("7716262232635494419", 1)], { systemIdentifier: "7716262232635494419", timeline: 2 });
    expect(result.exitCode).toBe(3);
    expect(result.reason).toMatch(/timeline/);
  });

  it("refuses another database with the same timeline", () => {
    const result = verify([fenceEntryName("1111111111111111111", 1)]);
    expect(result.exitCode).toBe(3);
    expect(result.reason).toMatch(/system identifier/);
  });

  // A listing of `fence/` carrying anything the fence cannot account for is not a one-entry fence.
  it("refuses an unexpected object next to the fence entry", () => {
    const result = verify([`${fenceDir}${fenceEntryName("7716262232635494419", 1)}`, `${fenceDir}notes.txt`]);
    expect(result.ok).toBe(false);
    expect(result.exitCode).toBe(3);
    expect(result.reason).toMatch(/unexpected object/);
  });

  it("reads an uppercase-hex timeline and the key path", () => {
    expect(parseFence("7716262232635494419-000000AB")).toEqual({
      systemIdentifier: "7716262232635494419",
      timeline: 0xab,
    });
    const result = verify(["geo/geo-prod/v1/fence/7716262232635494419-00000001"]);
    expect(result.ok).toBe(true);
  });

  // `parseFence` reads the last path segment, so without the directory the archiver and the backup would
  // accept `fence/<anything>/<pair>` while a real listing of `fence/` is empty. Restore and verify already
  // require a direct child; the writers must too (review P2-5).
  it("refuses a nested object whose last segment looks like a fence entry", () => {
    const result = verify(["geo/geo-prod/v1/fence/nested/7716262232635494419-00000001"]);
    expect(result.ok).toBe(false);
    expect(result.exitCode).toBe(3);
    expect(result.reason).toMatch(/not a direct child/);
  });

  it("refuses a nested object even next to a correct direct child", () => {
    const result = verify([
      "geo/geo-prod/v1/fence/7716262232635494419-00000001",
      "geo/geo-prod/v1/fence/nested/7716262232635494419-00000001",
    ]);
    expect(result.exitCode).toBe(3);
    expect(result.reason).toMatch(/not a direct child/);
  });
});

describe("init refusal", () => {
  it("refuses to write a second fence into a non-empty fence prefix", () => {
    expect(() => assertFenceEmpty([fenceEntryName("7716262232635494419", 1)])).toThrow(/already holds 1/);
    expect(() => assertFenceEmpty([])).not.toThrow();
  });
});

describe("segment naming inside the archive", () => {
  it("matches the object layout of the design", () => {
    const prefix = prefixFor("geo", "geo-prod");
    const segment = formatSegment(1, 3, 16 * 1024 * 1024);
    expect(`${prefix}wal/00000001/${segment}.zst.sbenc`).toBe(
      "geo/geo-prod/v1/wal/00000001/000000010000000000000003.zst.sbenc",
    );
  });
});
