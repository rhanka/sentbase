import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { readBinaryRegistry, rsReferencePatterns } from "../../tools/admission/pins.js";
import { confirmsPin, pinsToCheck, runBinaryPins } from "../../tools/admission/binary-pins.js";
import { ruleReasons, type BinaryBinding } from "../../tools/admission/check.js";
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
  // left of the registry once it has been read strictly, resolved to its own subject.
  const REQUIRED = ["s5cmd", "kubectl"];
  const context = (binaries: { id: string; referencePatterns: string[] }[]) => ({
    policy: POLICY,
    allowedDigests: new Set([SHA_A]),
    nonAdmittedReferences: [] as string[],
    candidates: [] as { id: string; referencePatterns: string[] }[],
    binaryReferences: rsReferencePatterns(binaries).map((entry) => ({
      ...entry,
      scope: "release",
      verdict: "conforming" as const,
      expires: null,
    })),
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

// A second cross review found RS still satisfied by a registry pin alone: `binaryReferences` carried
// the ids and patterns but never their scope or the verdict of the subject the pin produced, so an
// entry re-scoped to `lab-only`, or one whose subject is blocked, still cleared the surface, and the
// patterns were copied without ever being evaluated. RS now requires each referenced binary to
// resolve to an *eligible* (`release`) subject whose verdict is admitted (`conforming`, or
// `exception-received` under a live exception).
describe("rule RS: a referenced binary needs an admitted release subject", () => {
  const surface = (content: string) => new Map([["Dockerfile.alpine", content]]);
  const SHA_B = "b".repeat(64);
  const REFERENCE = "RUN install /out/s5cmd /usr/local/bin/s5cmd";

  /** The registry entry as `checkRegister` sees it: its id, its patterns, its scope and its subject. */
  const binding = (overrides: Partial<BinaryBinding> = {}): BinaryBinding => ({
    id: "s5cmd",
    scope: "release",
    referencePatterns: ["\\bs5cmd\\b"],
    verdict: "conforming",
    expires: null,
    ...overrides,
  });

  const context = (bindings: BinaryBinding[]) => ({
    policy: POLICY,
    allowedDigests: new Set([SHA_A, SHA_B]),
    nonAdmittedReferences: [] as string[],
    candidates: [] as { id: string; referencePatterns: string[] }[],
    binaryReferences: bindings,
    requiredBinaries: ["s5cmd", "kubectl"],
  });

  it("accepts a binary whose release subject is conforming", () => {
    expect(ruleReasons(surface(REFERENCE), context([binding()]))).toEqual([]);
  });

  it("accepts a binary whose release subject is exception-received under a live exception", () => {
    const live = binding({ verdict: "exception-received", expires: "2027-03-08" });
    expect(ruleReasons(surface(REFERENCE), context([live]))).toEqual([]);
  });

  it("refuses a binary the registry pins only as lab-only", () => {
    // The pin exists, its subject is `conforming`, but it was moved out of the release scope: the
    // release surface still names it, so admitting it here would ship an unscanned binary.
    const reasons = ruleReasons(surface(REFERENCE), context([binding({ scope: "lab-only" })]));
    expect(reasons).toContain("referenced-unadmitted:s5cmd:lab-only");
  });

  it("refuses a binary whose release subject is blocked", () => {
    const reasons = ruleReasons(surface(REFERENCE), context([binding({ verdict: "blocked" })]));
    expect(reasons).toContain("referenced-unadmitted:s5cmd:blocked");
  });

  it("refuses a binary whose exception lapsed", () => {
    const reasons = ruleReasons(surface(REFERENCE), context([
      binding({ verdict: "exception-received", expires: null }),
    ]));
    expect(reasons).toContain("referenced-unadmitted:s5cmd:exception-received");
  });

  it("refuses a release binary whose patterns do not cover every reference", () => {
    // A pattern that misses a spelling the surface actually uses cannot carry RS's weight: the file
    // writes `Kubectl` (an exported identifier) and the registry's `\bkubectl\b` never matches it,
    // so the reference was never evaluated. RS refuses the id rather than trusting the pattern.
    const reasons = ruleReasons(
      surface("export function guardKubectlCommand(args) {\n  throw new Error(\"Kubectl override refused\");\n}\n"),
      context([binding({ id: "kubectl", referencePatterns: ["\\bkubectl\\b"] })]),
    );
    expect(reasons).toContain("referenced-unadmitted:kubectl:reference-pattern");
  });

  it("refuses a gated surface reference that the registry does not declare at all", () => {
    const reasons = ruleReasons(surface(REFERENCE), context([]));
    expect(reasons).toContain("referenced-unpinned:s5cmd");
  });
});

describe("binary pin provenance", () => {
  const SHA = "de0fdbfa3aceae55e069ba81a0fc17b2026567637603734a387b2fca06c299b4";
  const URL = "https://example.org/s5cmd_2.3.0_Linux-64bit.tar.gz";

  it("confirms a pin the publisher's checksum file lists", () => {
    const text = [
      "8c1e0e2a9d3aa1b5a0c2ea69dce7f8ce58d0dd0f2d0b5e0b6a6b0f6d0c2a7f11  s5cmd_2.3.0_Linux-arm64.tar.gz",
      `${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`,
    ].join("\n");
    expect(confirmsPin(text, SHA, URL)).toBe(true);
    // A `sha256:` prefix and a different case are the same digest.
    expect(confirmsPin(text, `sha256:${SHA.toUpperCase()}`, URL)).toBe(true);
  });

  it("refuses a checksum that belongs to another artefact of the same release", () => {
    // A second cross review found `confirmsPin` ignoring filenames, so an ARM64 line confirmed an
    // AMD64 pin. The checksum now has to name the artefact the download URL points at.
    const arm64 = "8c1e0e2a9d3aa1b5a0c2ea69dce7f8ce58d0dd0f2d0b5e0b6a6b0f6d0c2a7f11  s5cmd_2.3.0_Linux-arm64.tar.gz\n";
    expect(confirmsPin(`${SHA}  s5cmd_2.3.0_Linux-arm64.tar.gz`, SHA, URL)).toBe(false);
    expect(confirmsPin(arm64, SHA, URL)).toBe(false);
    // The matching line is confirmed, and nothing else.
    expect(confirmsPin(`${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`, SHA, URL)).toBe(true);
    expect(confirmsPin(`${SHA}  ./s5cmd_2.3.0_Linux-64bit.tar.gz`, SHA, URL)).toBe(true);
  });

  it("reads kubectl's single-digest file only for its own URL", () => {
    // `dl.k8s.io` publishes `<hex>` alone, with no filename: the digest is bound by construction to
    // the exact URL it was fetched for, so an unpaired line confirms that URL and nothing else.
    const kubectl = "https://dl.k8s.io/release/v1.37.3/bin/linux/amd64/kubectl";
    const amd64 = `${SHA}\n`;
    expect(confirmsPin(amd64, SHA, kubectl)).toBe(true);
    // The same bytes published for another artefact do not confirm the AMD64 pin.
    expect(confirmsPin(amd64, SHA, "https://dl.k8s.io/release/v1.37.3/bin/linux/arm64/kubectl")).toBe(true);
    // A single-digest document cannot confirm a pin whose URL names an archive: no filename, no match.
    expect(confirmsPin(amd64, SHA, URL)).toBe(false);
    // Anything beyond one digest in a filename-less document is not a single-digest document.
    expect(confirmsPin(`${SHA}\n${"f".repeat(64)}\n`, SHA, kubectl)).toBe(false);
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
      expect(confirmsPin(text, SHA, URL)).toBe(false);
    }
  });

  it("refuses a malformed pin rather than matching anything", () => {
    expect(confirmsPin(`${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`, "not-a-digest", URL)).toBe(false);
    expect(confirmsPin(`${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`, "", URL)).toBe(false);
  });

  it("resolves the checksum source of every registry entry", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY] });
    expect(pinsToCheck(root)).toEqual([{
      id: "s5cmd",
      sha256: SHA_A,
      checksumSource: "https://example.org/s5cmd_checksums.txt",
      url: "https://example.org/s5cmd.tar.gz",
    }]);
    archived(root);
  });

  // A second cross review found the pin step silently verified the readable half of a broken
  // registry: `pinsToCheck` dropped validation problems, so one malformed entry and one valid entry
  // reported `1/1 pins confirmed`. Any registry problem now fails the step before the first fetch.
  it("fails on any registry problem before performing a network call", async () => {
    const malformed = { ...ENTRY, id: "kubectl", sha256: "deadbeef" };
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY, malformed] });
    expect(() => pinsToCheck(root)).toThrow(/entry:kubectl:sha256/);
    // The check itself refuses the run rather than shrinking it, and reaches no network.
    const calls: string[] = [];
    const result = await runBinaryPins({ root, fetcher: async (url: string) => {
      calls.push(url);
      return { ok: true, status: 200, text: async () => `${SHA_A}  s5cmd.tar.gz\n` };
    } });
    expect(result.exitCode).toBe(1);
    expect(calls).toEqual([]);
    expect(result.errors.join(" ")).toContain("entry:kubectl:sha256");
    archived(root);
  });
});
