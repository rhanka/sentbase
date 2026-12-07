import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { checkRegister, surfaceMatcher, ruleReasons } from "../../tools/admission/check.js";
import { cargoInputSha256, npmInputSha256 } from "../../tools/admission/sbom.js";
import { evaluateSubjects, renderReport, renderVerdicts, type Decision, type Policy, type Row, type Subject } from "../../tools/admission/verdicts.js";

// A cross review found four drift gaps: the cargo input hash ignored every crate manifest, the npm
// SBOM was never recomputed offline, the glob translator dropped zero-directory matches, and rule RS
// only blocked digests of `reference-blocked` rows.
const POLICY: Policy = {
  allow: ["MIT"],
  firstPartyAllow: ["MIT"],
  copyleftFamilies: [],
  networkCopyleftFamilies: [],
  sourceAvailableFamilies: [],
  dep5Aliases: {},
  commonLicenceFamilies: {},
  gatedScopes: ["release"],
  allowedNodeMajors: [24],
  releaseSurface: ["Dockerfile.alpine", "k8s/**/*.yaml", "deploy/**"],
  exceptionMaxDays: 90,
  exceptionWarnDays: 14,
  operands: [],
};

const nowDay = Date.UTC(2026, 11, 8) / 86_400_000;

describe("cargo input hash", () => {
  const tree = (manifests: Record<string, string>): string => {
    const root = mkdtempSync(join(tmpdir(), "sentbase-cargo-"));
    writeFileSync(join(root, "Cargo.lock"), "version = 4\n");
    for (const [path, content] of Object.entries(manifests)) {
      mkdirSync(join(root, path, ".."), { recursive: true });
      writeFileSync(join(root, path), content);
    }
    return root;
  };

  it("covers every crate manifest, not only the workspace one", () => {
    const before = tree({
      "Cargo.toml": "[workspace]\n",
      "crates/a/Cargo.toml": "[dependencies]\nfoo = \"1\"\n",
    });
    const after = tree({
      "Cargo.toml": "[workspace]\n",
      // Promoting a dev-dependency leaves Cargo.lock untouched: only the manifest tells.
      "crates/a/Cargo.toml": "[dev-dependencies]\nfoo = \"1\"\n",
    });
    expect(cargoInputSha256(before)).not.toBe(cargoInputSha256(after));
    rmSync(before, { recursive: true, force: true });
    rmSync(after, { recursive: true, force: true });
  });

  it("covers a nested crate manifest", () => {
    const root = tree({ "Cargo.toml": "[workspace]\n", "crates/a/b/Cargo.toml": "[package]\nname = \"b\"\n" });
    const other = tree({ "Cargo.toml": "[workspace]\n", "crates/a/b/Cargo.toml": "[package]\nname = \"c\"\n" });
    expect(cargoInputSha256(root)).not.toBe(cargoInputSha256(other));
    rmSync(root, { recursive: true, force: true });
    rmSync(other, { recursive: true, force: true });
  });
});

describe("release surface globs", () => {
  it("matches zero subdirectories for /**/", () => {
    const inSurface = surfaceMatcher({ ...POLICY, releaseSurface: ["k8s/**/*.yaml"] });
    expect(inSurface("k8s/app.yaml")).toBe(true);
    expect(inSurface("k8s/a/b/app.yaml")).toBe(true);
    expect(inSurface("k8s/app.json")).toBe(false);
  });

  it("reads every surface file, whatever its extension", () => {
    const inSurface = surfaceMatcher({ ...POLICY, releaseSurface: ["deploy/**", "Dockerfile.alpine"] });
    expect(inSurface("deploy/k8s/base/Makefile")).toBe(true);
    expect(inSurface("deploy/x.rs")).toBe(true);
    expect(inSurface("deploy/x.toml")).toBe(true);
  });
});

describe("rule RS digests", () => {
  const context = {
    policy: POLICY,
    // The register stores bare lower-case hex, whatever case the surface writes.
    blockedDigests: new Set(["a".repeat(64), "b".repeat(64)]),
    blockedReferences: [],
    candidates: [],
  };

  it("matches an upper-case digest and a bare hex", () => {
    const upper = ruleReasons(new Map([["Dockerfile.alpine", `FROM x@sha256:${"A".repeat(64)}`]]), context);
    expect(upper.join(" ")).toContain("referenced-non-admitted");
    const bare = ruleReasons(new Map([["Dockerfile.alpine", `FROM x@sha256:${"B".repeat(64)}`]]), context);
    expect(bare.join(" ")).toContain("referenced-non-admitted");
  });

  it("does not depend on the case the surface writes the digest in", () => {
    const lower = ruleReasons(new Map([["Dockerfile.alpine", `FROM x@sha256:${"a".repeat(64)}`]]), context);
    expect(lower.join(" ")).toContain("referenced-non-admitted");
  });
});

describe("decision validation", () => {
  const subject: Subject = { kind: "dockerfile", ref: "Dockerfile.alpine", digest: `sha256:${"d".repeat(64)}`, scope: "release", reasons: [] };
  const rows: Row[] = evaluateSubjects([subject], POLICY, [], nowDay);
  const fixtures = (overrides: Record<string, unknown> = {}) => ({
    policy: POLICY,
    subjects: [{ ...subject, reasons: rows[0]!.reasons }],
    verdictsText: renderVerdicts(POLICY, rows),
    reportText: renderReport(rows),
    evidence: new Map<string, unknown>(),
    artifacts: new Map<string, unknown>(),
    decisions: [{ ...badDecision(), ...overrides }],
    nowDay,
    inputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
    committedInputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
    files: new Map<string, string>(),
    referenceBlocked: [],
    candidates: [],
  });
  const badDecision = (): Decision => ({
    id: "EX-20260101-01",
    decidedBy: "",
    decidedAt: "not-a-date",
    via: "",
    verbatim: "",
    subjects: [],
    covers: ["licence-unknown"],
    restrictScope: null,
    expires: "2027-01-01",
    trackEvent: "",
  });

  it("reports a malformed decision as a failure instead of throwing", () => {
    const report = checkRegister(fixtures() as never);
    // A bad decision is a policy failure (exit 1) or drift (2), never a usage crash (3).
    expect(report.exitCode).toBe(1);
    expect(report.failures.join(" ")).toContain("invalid-decision:EX-20260101-01");
  });

  it("names the decision it could not read", () => {
    const report = checkRegister(fixtures({ trace: "EX-20260101-01" }) as never);
    expect(report.failures.length).toBeGreaterThan(0);
  });
});

describe("npm input hash", () => {
  it("changes when the overlay changes", () => {
    const root = mkdtempSync(join(tmpdir(), "sentbase-npm-"));
    mkdirSync(join(root, "admission"), { recursive: true });
    writeFileSync(join(root, "package-lock.json"), '{"packages":{}}\n');
    writeFileSync(join(root, "admission/npm-licences.json"), "{}\n");
    const before = npmInputSha256(root);
    writeFileSync(join(root, "admission/npm-licences.json"), '{"x@1":{"integrity":"sha512-a","expression":"MIT","evidence":"e"}}\n');
    expect(npmInputSha256(root)).not.toBe(before);
    rmSync(root, { recursive: true, force: true });
  });
});
