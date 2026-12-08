import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { readBinaryRegistry, rsReferencePatterns } from "../../tools/admission/pins.js";
import { confirmsPin, pinsToCheck } from "../../tools/admission/binary-pins.js";
import { ruleReasons } from "../../tools/admission/check.js";
import type { Policy } from "../../tools/admission/verdicts.js";

// A cross review found rule RS weakened: `tools/admission/binaries.json` was read with a silent
// `continue` per entry, so a missing file, a malformed pin or a binary dropped from the registry
// simply left the subject set, and the release surface could reference a binary the gate never saw.
// The registry now fails closed, and RS refuses a reference to a binary the registry does not pin.

const POLICY: Policy = {
  allow: ["MIT", "Apache-2.0"],
  firstPartyAllow: ["MIT"],
  copyleftFamilies: ["GPL"],
  networkCopyleftFamilies: ["AGPL"],
  sourceAvailableFamilies: ["SSPL"],
  dep5Aliases: {},
  commonLicenceFamilies: {},
  gatedScopes: ["release", "operator-only"],
  operands: [],
  allowedNodeMajors: [24, 26],
  releaseSurface: ["Dockerfile.alpine"],
  exceptionMaxDays: 90,
  exceptionWarnDays: 14,
};

const SHA_A = "a".repeat(64);

const ENTRY = {
  id: "s5cmd",
  kind: "native-binary",
  scope: "release",
  version: "v2.3.0",
  url: "https://example.org/s5cmd.tar.gz",
  sha256: SHA_A,
  license: "MIT",
  checksumSource: "https://example.org/s5cmd_checksums.txt",
  referencePatterns: ["\\bs5cmd\\b"],
};

function registryTree(registry: unknown | string): string {
  const root = mkdtempSync(join(tmpdir(), "sentbase-binaries-"));
  mkdirSync(join(root, "tools/admission"), { recursive: true });
  writeFileSync(
    join(root, "tools/admission/binaries.json"),
    typeof registry === "string" ? registry : JSON.stringify(registry, null, 2),
  );
  return root;
}

const archived = (root: string) => rmSync(root, { recursive: true, force: true });

describe("binary registry: fail closed", () => {
  it("reads a conforming registry", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY] });
    const registry = readBinaryRegistry(root);
    expect(registry.problems).toEqual([]);
    expect(registry.binaries.map((entry) => entry.id)).toEqual(["s5cmd"]);
    archived(root);
  });

  it("reports a missing registry instead of reading it as no binaries", () => {
    const root = mkdtempSync(join(tmpdir(), "sentbase-binaries-"));
    const registry = readBinaryRegistry(root);
    expect(registry.problems).toContain("missing:tools/admission/binaries.json");
    expect(registry.binaries).toEqual([]);
    archived(root);
  });

  it("reports malformed JSON", () => {
    const root = registryTree('{ "binaries": [');
    expect(readBinaryRegistry(root).problems).toContain("invalid-json:tools/admission/binaries.json");
    archived(root);
  });

  it("refuses a non-object document and a missing binaries array", () => {
    const arrayRoot = registryTree([ENTRY]);
    expect(readBinaryRegistry(arrayRoot).problems).toContain("registry:not-object");
    archived(arrayRoot);
    const noList = registryTree({ platform: "linux/amd64" });
    expect(readBinaryRegistry(noList).problems).toContain("registry:binaries");
    archived(noList);
  });

  it("refuses a pin without url, id, sha256, or reference patterns", () => {
    const cases: [Record<string, unknown>, string][] = [
      [{ ...ENTRY, url: undefined }, "entry:s5cmd:url"],
      [{ ...ENTRY, url: "" }, "entry:s5cmd:url"],
      [{ ...ENTRY, sha256: undefined }, "entry:s5cmd:sha256"],
      [{ ...ENTRY, sha256: "deadbeef" }, "entry:s5cmd:sha256"],
      [{ ...ENTRY, id: "" }, "entry:0:id"],
      [{ ...ENTRY, referencePatterns: [] }, "entry:s5cmd:referencePatterns"],
      [{ ...ENTRY, referencePatterns: ["("] }, "entry:s5cmd:referencePatterns"],
    ];
    for (const [entry, problem] of cases) {
      const root = registryTree({ platform: "linux/amd64", binaries: [entry] });
      expect(readBinaryRegistry(root).problems).toContain(problem);
      archived(root);
    }
  });

  it("refuses a checksum source, version and licence that are absent", () => {
    for (const [field, problem] of [
      ["checksumSource", "entry:s5cmd:checksumSource"],
      ["version", "entry:s5cmd:version"],
      ["license", "entry:s5cmd:license"],
    ] as const) {
      const root = registryTree({ platform: "linux/amd64", binaries: [{ ...ENTRY, [field]: "" }] });
      expect(readBinaryRegistry(root).problems).toContain(problem);
      archived(root);
    }
  });

  it("refuses a scope outside the registry's admitted scopes", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [{ ...ENTRY, scope: "candidate" }] });
    expect(readBinaryRegistry(root).problems).toContain("entry:s5cmd:scope");
    archived(root);
  });

  it("refuses a duplicate id, so one binary cannot shadow another", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY, { ...ENTRY, sha256: "b".repeat(64) }] });
    expect(readBinaryRegistry(root).problems).toContain("entry:s5cmd:duplicate-id");
    archived(root);
  });
});

describe("rule RS: referenced binaries", () => {
  const surface = (content: string) => new Map([["Dockerfile.alpine", content]]);
  // The required binaries are what the release surface references; the registry argument is what is
  // left of the registry once it has been read strictly.
  const REQUIRED = ["s5cmd", "kubectl"];
  const context = (binaries: { id: string; referencePatterns: string[] }[]) => ({
    policy: POLICY,
    allowedDigests: new Set([SHA_A]),
    nonAdmittedReferences: [] as string[],
    candidates: [] as { id: string; referencePatterns: string[] }[],
    binaryReferences: rsReferencePatterns(binaries),
    requiredBinaries: REQUIRED,
  });

  it("accepts a referenced binary that the registry pins", () => {
    const reasons = ruleReasons(surface("COPY --from=build /out/s5cmd /usr/local/bin/s5cmd"), context([ENTRY]));
    expect(reasons).toEqual([]);
  });

  it("refuses a referenced binary that is absent from the registry", () => {
    // `s5cmd` was dropped from the registry: the surface still names it, so RS must fail by name.
    const reasons = ruleReasons(surface("RUN curl -o /bin/s5cmd https://example.org/s5cmd"), context([]));
    expect(reasons).toContain("referenced-unpinned:s5cmd");
  });

  it("refuses each required binary the registry drops, naming it", () => {
    // Both required binaries are absent: each name in the surface fails on its own line.
    const reasons = ruleReasons(
      surface("RUN curl -o /bin/s5cmd https://example.org/s5cmd\nRUN install /tmp/kubectl /usr/local/bin/kubectl"),
      context([]),
    );
    expect(reasons).toEqual(["referenced-unpinned:kubectl", "referenced-unpinned:s5cmd"]);
  });

  it("collects the reference patterns of the registry entries", () => {
    expect(rsReferencePatterns([ENTRY])).toEqual([{ id: "s5cmd", referencePatterns: ["\\bs5cmd\\b"] }]);
  });
});

describe("binary pin provenance", () => {
  const SHA = "de0fdbfa3aceae55e069ba81a0fc17b2026567637603734a387b2fca06c299b4";

  it("confirms a pin the publisher's checksum file lists", () => {
    const text = [
      "8c1e0e2a9d3aa1b5a0c2ea69dce7f8ce58d0dd0f2d0b5e0b6a6b0f6d0c2a7f11  s5cmd_2.3.0_Linux-arm64.tar.gz",
      `${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`,
    ].join("\n");
    expect(confirmsPin(text, SHA)).toBe(true);
    // A `sha256:` prefix and a different case are the same digest.
    expect(confirmsPin(text, `sha256:${SHA.toUpperCase()}`)).toBe(true);
  });

  it("refuses a checksum file that does not publish the recorded digest", () => {
    const other = "0".repeat(64);
    for (const text of [
      `${other}  s5cmd_2.3.0_Linux-64bit.tar.gz`,
      `${SHA}abc  s5cmd_2.3.0_Linux-64bit.tar.gz`,
      `# ${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`,
      `s5cmd_2.3.0_Linux-64bit.tar.gz  ${SHA}`,
      "",
    ]) {
      expect(confirmsPin(text, SHA)).toBe(false);
    }
  });

  it("refuses a malformed pin rather than matching anything", () => {
    expect(confirmsPin(`${SHA}  x`, "not-a-digest")).toBe(false);
    expect(confirmsPin(`${SHA}  x`, "")).toBe(false);
  });

  it("resolves the checksum source of every registry entry", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY] });
    expect(pinsToCheck(root)).toEqual([
      { id: "s5cmd", sha256: SHA_A, checksumSource: "https://example.org/s5cmd_checksums.txt" },
    ]);
    archived(root);
  });
});
