import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { checkRegister, referencedFiles, ruleReasons, runCheck, surfaceMatcher } from "../../tools/admission/check.js";
import { cargoInputSha256, npmInputSha256 } from "../../tools/admission/sbom.js";
import {
  decisionCovers,
  evaluateSubjects,
  reasonsSha256,
  renderReport,
  renderVerdicts,
  type Decision,
  type Policy,
  type Row,
  type Subject,
} from "../../tools/admission/verdicts.js";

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

  it("covers the root Cargo.toml workspace manifest", () => {
    const before = tree({ "Cargo.toml": "[workspace]\nmembers = [\"crates/a\"]\n", "crates/a/Cargo.toml": "[package]\nname = \"a\"\n" });
    const after = tree({ "Cargo.toml": "[workspace]\nmembers = [\"crates/a\"]\n[workspace.dependencies]\nfoo = \"1\"\n", "crates/a/Cargo.toml": "[package]\nname = \"a\"\n" });
    expect(cargoInputSha256(before)).not.toBe(cargoInputSha256(after));
    rmSync(before, { recursive: true, force: true });
    rmSync(after, { recursive: true, force: true });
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

  it("walks directories for wildcard-leading globs and reads non-binary files regardless of extension", () => {
    const root = mkdtempSync(join(tmpdir(), "sentbase-surface-"));
    mkdirSync(join(root, "nested/sub"), { recursive: true });
    mkdirSync(join(root, "deploy/scripts"), { recursive: true });
    writeFileSync(join(root, "nested/sub/app.yaml"), "image: x\n");
    writeFileSync(join(root, "deploy/Makefile"), "all:\n");
    writeFileSync(join(root, "deploy/lib.rs"), "fn main() {}\n");
    writeFileSync(join(root, "deploy/Cargo.toml"), "[package]\n");
    writeFileSync(join(root, "deploy/init.sql"), "SELECT 1;\n");
    writeFileSync(join(root, "deploy/scripts/run"), "#!/bin/sh\n");
    writeFileSync(join(root, "deploy/blob.bin"), Buffer.from([0x7f, 0x45, 0x4c, 0x46, 0x00, 0x01]));
    const files = referencedFiles(root, { ...POLICY, releaseSurface: ["**/*.yaml", "deploy/**"] });
    expect(files.has("nested/sub/app.yaml")).toBe(true);
    expect(files.has("deploy/Makefile")).toBe(true);
    expect(files.has("deploy/lib.rs")).toBe(true);
    expect(files.has("deploy/Cargo.toml")).toBe(true);
    expect(files.has("deploy/init.sql")).toBe(true);
    expect(files.has("deploy/scripts/run")).toBe(true);
    expect(files.has("deploy/blob.bin")).toBe(false);
    rmSync(root, { recursive: true, force: true });
  });
});

describe("rule RS digests", () => {
  const context = {
    policy: POLICY,
    // Allowlist of bare lower-case hex; anything outside it is refused regardless of casing.
    allowedDigests: new Set(["c".repeat(64)]),
    nonAdmittedReferences: [],
    candidates: [],
    nowDay,
  };

  it("flags an upper-case or lower-case digest outside allowedDigests and allows a permitted one regardless of case", () => {
    const upper = ruleReasons(new Map([["Dockerfile.alpine", `FROM x@sha256:${"A".repeat(64)}`]]), context);
    expect(upper.join(" ")).toContain("referenced-non-admitted");
    const lower = ruleReasons(new Map([["Dockerfile.alpine", `FROM x@sha256:${"a".repeat(64)}`]]), context);
    expect(lower.join(" ")).toContain("referenced-non-admitted");
    const allowedUpper = ruleReasons(new Map([["Dockerfile.alpine", `FROM x@sha256:${"C".repeat(64)}`]]), context);
    expect(allowedUpper).toEqual([]);
  });

  it("refuses to evaluate at all when the evaluation day is omitted", () => {
    // The day decides whether an `exception-received` binding is still live, so a missing one used to
    // mean day 0 and every lapsed exception read as live. It is now required in the type and at
    // runtime: a caller that never resolved the day gets a refusal, not an admission
    // (review round 3, P1).
    const { nowDay: _omitted, ...withoutDay } = context;
    expect(() => ruleReasons(new Map([["Dockerfile.alpine", "FROM x"]]), withoutDay as never)).toThrow(/evaluation day/);
    expect(() => ruleReasons(new Map([["Dockerfile.alpine", "FROM x"]]), { ...context, nowDay: undefined } as never)).toThrow(
      /evaluation day/,
    );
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

  it("reports a malformed decision as drift (exit 2) instead of throwing", () => {
    const report = checkRegister(fixtures() as never);
    // Invalid register schema is drift (exit 2), never a policy failure (1) or usage crash (3).
    expect(report.exitCode).toBe(2);
    expect(report.drift.join(" ")).toContain("invalid-decision:EX-20260101-01");
  });

  it("names the decision it could not read", () => {
    const report = checkRegister(fixtures({ trace: "EX-20260101-01" }) as never);
    expect(report.drift.length).toBeGreaterThan(0);
  });

  it("reports non-EX filenames and filename/id mismatches as drift without throwing", () => {
    const nonEx = checkRegister({ ...fixtures(), decisions: [{ __invalid: "DA-20261201-01.json" }] } as never);
    expect(nonEx.exitCode).toBe(2);
    expect(nonEx.drift.join(" ")).toContain("DA-20261201-01");

    const mismatch = checkRegister({
      ...fixtures(),
      decisions: [
        {
          __filename: "EX-20261201-02.json",
          id: "EX-20261201-01",
          decidedBy: "owner",
          decidedAt: "2026-12-01T10:00:00Z",
          via: "review",
          verbatim: "ok",
          subjects: [],
          covers: ["closure-unverified"],
          restrictScope: null,
          expires: "2027-02-01",
          trackEvent: "evt-1",
        },
      ],
    } as never);
    expect(mismatch.exitCode).toBe(2);
    expect(mismatch.drift.join(" ")).toContain("EX-20261201-02.json");
  });

  it("accepts closure-unverified in covers and emits warnings inside exceptionWarnDays", () => {
    const blocked: Subject = {
      kind: "image",
      ref: "ghcr.io/x/go:1",
      digest: `sha256:${"e".repeat(64)}`,
      scope: "release",
      reasons: ["closure-unverified"],
      evidence: {
        pinnedDigest: `sha256:${"e".repeat(64)}`,
        platform: "linux/amd64",
        platformManifestDigest: `sha256:${"e".repeat(64)}`,
        config: { diffIds: [], labels: {}, env: {} },
        python: { interpreters: [], libraries: [], packages: [], markers: [], shebangs: [] },
        binaries: {},
        unpackagedExecutables: ["/app"],
        oversizedEntries: [],
        packages: [],
        upstreamSbom: { present: false, sha256: null, predicateType: null, packageCount: 0, applicationPackageCount: 0 },
        scanner: { version: 2 },
      } as never,
    };
    const expiring: Decision = {
      id: "EX-20261201-01",
      decidedBy: "owner",
      decidedAt: "2026-12-01T10:00:00Z",
      via: "review",
      verbatim: "ok",
      subjects: [{ ref: blocked.ref, digest: blocked.digest!, reasonsSha256: reasonsSha256(["closure-unverified"]) }],
      covers: ["closure-unverified"],
      restrictScope: null,
      expires: "2026-12-15",
      trackEvent: "evt-1",
    };
    const evaluated = evaluateSubjects([blocked], POLICY, [expiring], nowDay);
    const report = checkRegister({
      policy: POLICY,
      subjects: [blocked],
      verdictsText: renderVerdicts(POLICY, evaluated),
      reportText: renderReport(evaluated),
      evidence: new Map([["e".repeat(64), blocked.evidence]]),
      artifacts: new Map(),
      decisions: [expiring],
      nowDay,
      inputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
      committedInputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
      files: new Map(),
      referenceBlocked: [],
      candidates: [],
    });
    expect(report.exitCode).toBe(0);
    expect(report.warnings.join(" ")).toContain("EX-20261201-01");
  });

  it("rejects subjects: [null] and unknown trackEvent without crashing", () => {
    const withNullSubject = checkRegister({
      ...fixtures(),
      decisions: [
        {
          id: "EX-20261201-01",
          decidedBy: "owner",
          decidedAt: "2026-12-01T10:00:00Z",
          via: "review",
          verbatim: "ok",
          subjects: [null],
          covers: ["closure-unverified"],
          restrictScope: null,
          expires: "2027-02-01",
          trackEvent: "evt-1",
        },
      ],
    } as never);
    expect(withNullSubject.exitCode).not.toBe(0);
    expect([...withNullSubject.drift, ...withNullSubject.failures].join(" ")).toContain("subjects");

    const unknownTrack = checkRegister({
      ...fixtures(),
      trackEvents: new Set(["01M8N3822F67N7BJQ1FMNMVRZ6"]),
      decisions: [
        {
          id: "EX-20261201-01",
          decidedBy: "owner",
          decidedAt: "2026-12-01T10:00:00Z",
          via: "review",
          verbatim: "ok",
          subjects: [{ ref: subject.ref, digest: subject.digest!, reasonsSha256: "a".repeat(64) }],
          covers: ["closure-unverified"],
          restrictScope: null,
          expires: "2027-02-01",
          trackEvent: "not-in-track",
        },
      ],
    } as never);
    expect(unknownTrack.exitCode).not.toBe(0);
    expect([...unknownTrack.drift, ...unknownTrack.failures].join(" ")).toContain("trackEvent");
  });

  it("returns false from decisionCovers on invalid id, empty provenance or bad dates without throwing", () => {
    const blocked: Subject = {
      kind: "image",
      ref: "ghcr.io/x/go:1",
      digest: `sha256:${"e".repeat(64)}`,
      scope: "release",
      reasons: ["closure-unverified"],
    };
    const valid: Decision = {
      id: "EX-20261201-01",
      decidedBy: "owner",
      decidedAt: "2026-12-01T10:00:00Z",
      via: "review",
      verbatim: "ok",
      subjects: [{ ref: blocked.ref, digest: blocked.digest!, reasonsSha256: reasonsSha256(["closure-unverified"]) }],
      covers: ["closure-unverified"],
      restrictScope: null,
      expires: "2027-02-01",
      trackEvent: "evt-1",
    };
    expect(decisionCovers({ ...valid, id: "BAD-1" }, blocked, nowDay, POLICY)).toBe(false);
    expect(decisionCovers({ ...valid, decidedBy: " " }, blocked, nowDay, POLICY)).toBe(false);
    expect(decisionCovers({ ...valid, via: "" }, blocked, nowDay, POLICY)).toBe(false);
    expect(decisionCovers({ ...valid, verbatim: "" }, blocked, nowDay, POLICY)).toBe(false);
    expect(decisionCovers({ ...valid, decidedAt: "not-a-date" }, blocked, nowDay, POLICY)).toBe(false);
    expect(decisionCovers({ ...valid, expires: "not-a-date" }, blocked, nowDay, POLICY)).toBe(false);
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

describe("register schema validation and fail-closed missing inputs", () => {
  it("reports missing or malformed verdicts.json, SBOMs, or components.json as drift (exit 2) without throwing", () => {
    const root = mkdtempSync(join(tmpdir(), "sentbase-schema-"));
    try {
      mkdirSync(join(root, "admission/sbom"), { recursive: true });
      mkdirSync(join(root, "tools/cnpg-lab"), { recursive: true });
      writeFileSync(join(root, "admission/policy.json"), JSON.stringify(POLICY));
      writeFileSync(join(root, "admission/components.json"), "{not valid json");
      writeFileSync(join(root, "admission/sbom/npm.cdx.json"), "{not valid json");
      writeFileSync(join(root, "admission/sbom/cargo.cdx.json"), "{not valid json");
      writeFileSync(join(root, "tools/cnpg-lab/versions.json"), JSON.stringify({ images: [], legacy: {} }));
      writeFileSync(join(root, "package-lock.json"), JSON.stringify({ lockfileVersion: 3, packages: {} }));
      writeFileSync(join(root, "admission/npm-licences.json"), "{}\n");
      writeFileSync(join(root, "Cargo.lock"), "version = 4\n");
      writeFileSync(join(root, "package.json"), JSON.stringify({ name: "sentbase", license: "MIT" }));
      // verdicts.json and REPORT.md are absent.
      const { report } = runCheck(root, { offline: true, nowDay });
      expect(report.exitCode).toBe(2);
      expect(report.drift.join(" ")).toContain("verdicts.json");
      expect(report.drift.join(" ")).toContain("components.json");
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  it("rejects reduced or mismatched image evidence as schema drift (exit 2)", () => {
    const hex = "e".repeat(64);
    const reducedEvidence = {
      pinnedDigest: `sha256:${"f".repeat(64)}`, // wrong digest
      packages: [{ origin: "dpkg", name: "a", version: "1", licences: ["MIT"], licenceSource: "dep5", families: [] }],
      unpackagedExecutables: [],
      // missing platform, config, python, scanner.version
    };
    const sub: Subject = {
      kind: "image",
      ref: "ghcr.io/x/y:1",
      digest: `sha256:${hex}`,
      scope: "release",
      reasons: [],
      evidence: reducedEvidence as never,
    };
    const evaluated = evaluateSubjects([sub], POLICY, [], nowDay);
    const report = checkRegister({
      policy: POLICY,
      subjects: [sub],
      verdictsText: renderVerdicts(POLICY, evaluated),
      reportText: renderReport(evaluated),
      evidence: new Map([[hex, reducedEvidence]]),
      artifacts: new Map(),
      decisions: [],
      nowDay,
      inputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
      committedInputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
      files: new Map(),
      referenceBlocked: [],
      candidates: [],
    });
    expect(report.exitCode).toBe(2);
    expect(report.drift.join(" ")).toContain("invalid-evidence");
  });

  it("rejects malformed oversizedEntries in image evidence as schema drift (exit 2)", () => {
    const hex = "d".repeat(64);
    const badEvidence = {
      pinnedDigest: `sha256:${hex}`,
      platform: "linux/amd64",
      config: { diffIds: [], labels: {}, env: {} },
      python: { interpreters: [], libraries: [], packages: [], markers: [], shebangs: [] },
      unpackagedExecutables: [],
      packages: [],
      binaries: {},
      upstreamSbom: { present: false, sha256: null, predicateType: null, packageCount: 0, applicationPackageCount: 0 },
      oversizedEntries: [{ path: "", size: -1, limit: 0 }],
      scanner: { version: 2 },
    };
    const sub: Subject = {
      kind: "image",
      ref: "ghcr.io/x/y:1",
      digest: `sha256:${hex}`,
      scope: "release",
      reasons: ["closure-unverified"],
      evidence: badEvidence as never,
    };
    const evaluated = evaluateSubjects([sub], POLICY, [], nowDay);
    const report = checkRegister({
      policy: POLICY,
      subjects: [sub],
      verdictsText: renderVerdicts(POLICY, evaluated),
      reportText: renderReport(evaluated),
      evidence: new Map([[hex, badEvidence]]),
      artifacts: new Map(),
      decisions: [],
      nowDay,
      inputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
      committedInputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
      files: new Map(),
      referenceBlocked: [],
      candidates: [],
    });
    expect(report.exitCode).toBe(2);
    expect(report.drift.join(" ")).toContain("oversizedEntries");
  });

  it("rejects image evidence missing oversizedEntries as stale-evidence drift (exit 2)", () => {
    const hex = "e".repeat(64);
    const staleEvidence = {
      pinnedDigest: `sha256:${hex}`,
      platform: "linux/amd64",
      config: { diffIds: [], labels: {}, env: {} },
      python: { interpreters: [], libraries: [], packages: [], markers: [], shebangs: [] },
      unpackagedExecutables: [],
      packages: [],
      binaries: {},
      upstreamSbom: { present: false, sha256: null, predicateType: null, packageCount: 0, applicationPackageCount: 0 },
      scanner: { version: 2 },
    };
    const sub: Subject = {
      kind: "image",
      ref: "ghcr.io/x/y:1",
      digest: `sha256:${hex}`,
      scope: "release",
      reasons: ["closure-unverified"],
      evidence: staleEvidence as never,
    };
    const evaluated = evaluateSubjects([sub], POLICY, [], nowDay);
    const report = checkRegister({
      policy: POLICY,
      subjects: [sub],
      verdictsText: renderVerdicts(POLICY, evaluated),
      reportText: renderReport(evaluated),
      evidence: new Map([[hex, staleEvidence]]),
      artifacts: new Map(),
      decisions: [],
      nowDay,
      inputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
      committedInputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
      files: new Map(),
      referenceBlocked: [],
      candidates: [],
    });
    expect(report.exitCode).toBe(2);
    expect(report.drift.join(" ")).toContain("oversizedEntries");
  });
});
