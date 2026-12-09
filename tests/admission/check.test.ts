import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  checkRegister,
  ruleReasons,
  type CheckInput,
  type CheckReport,
} from "../../tools/admission/check.js";
import {
  evaluateSubjects,
  renderReport,
  renderVerdicts,
  type Policy,
  type Row,
  type Subject,
} from "../../tools/admission/verdicts.js";

const POLICY: Policy = {
  allow: ["MIT", "Apache-2.0", "ISC"],
  firstPartyAllow: ["MIT"],
  copyleftFamilies: ["GPL"],
  networkCopyleftFamilies: ["AGPL"],
  sourceAvailableFamilies: ["SSPL"],
  dep5Aliases: { Expat: "MIT" },
  commonLicenceFamilies: { GPL: "GPL" },
  gatedScopes: ["release", "operator-only"],
  operands: [],
  allowedNodeMajors: [24, 26],
  releaseSurface: ["Dockerfile.alpine", ".github/workflows/**"],
  exceptionMaxDays: 90,
  exceptionWarnDays: 14,
};

const nowDay = Date.UTC(2026, 11, 8) / 86_400_000;

const PACKAGE = { origin: "dpkg", name: "libc6", version: "2.41", licences: ["MIT"], licenceSource: "dep5", families: [] };

const makeEvidence = (digest: string, overrides: Record<string, unknown> = {}) => ({
  pinnedDigest: digest,
  platform: "linux/amd64",
  platformManifestDigest: digest,
  config: { diffIds: [], labels: {}, env: {} },
  packages: [PACKAGE],
  unpackagedExecutables: [],
  oversizedEntries: [],
  python: { interpreters: [], libraries: [], packages: [], markers: [], shebangs: [] },
  binaries: {
    "/usr/local/bin/node": { resolved: "/usr/local/bin/node", type: "file", mode: "0755", size: 1, sha256: "a".repeat(64) },
  },
  upstreamSbom: { present: false, sha256: null, predicateType: null, packageCount: 0, applicationPackageCount: 0 },
  scanner: { version: 2 },
  ...overrides,
});

const subject = (overrides: Partial<Subject> = {}): Subject => {
  const digest = overrides.digest ?? "sha256:" + "2".repeat(64);
  return {
    kind: "image",
    ref: "ghcr.io/x/y:1",
    digest,
    scope: "release",
    evidence: makeEvidence(digest),
    ...overrides,
  };
};

const conforming = subject({ scope: "release" });
const blockedSubject = subject({
  ref: "ghcr.io/x/y:2",
  digest: "sha256:" + "3".repeat(64),
  scope: "reference-blocked",
  // A negative ledger row: `admission: not-admitted` is a structural reason.
  evidence: makeEvidence("sha256:" + "3".repeat(64), { ledger: "not-admitted" }),
});

// The register the fixtures describe: two pins with committed evidence, one verdicts file as computed.
function fixture(options: {
  overwriteVerdicts?: string;
  dropEvidence?: boolean;
  extraEvidence?: boolean;
  extraImageRow?: boolean;
} = {}): CheckInput {
  const subjects: Subject[] = [conforming, blockedSubject];
  const rows: Row[] = evaluateSubjects(subjects, POLICY, [], nowDay);
  const verdicts = options.overwriteVerdicts ?? renderVerdicts(POLICY, rows);
  const evidence = new Map<string, unknown>();
  if (!options.dropEvidence) evidence.set("2".repeat(64), conforming.evidence);
  evidence.set("3".repeat(64), blockedSubject.evidence);
  if (options.extraEvidence) evidence.set("4".repeat(64), conforming.evidence);
  return {

    policy: POLICY,

    subjects: subjects.map((item, index): Subject => ({ ...item, reasons: rows[index]!.reasons })),
    verdictsText: verdicts,
    // The report is part of the register: a missing one is drift (P0-1).
    reportText: renderReport(rows),
    evidence,
    artifacts: new Map<string, unknown>(),
    decisions: [],
    nowDay,
    inputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
    committedInputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
    files: new Map<string, string>(),
    referenceBlocked: [blockedSubject.ref],
    candidates: [],
  };
}

describe("drift and gate", () => {
  it("passes a consistent register", () => {
    const report: CheckReport = checkRegister(fixture());
    expect(report.exitCode).toBe(0);
    expect(report.drift).toEqual([]);
    expect(report.failures).toEqual([]);
  });

  it("exits 2 on a hand-edited or reformatted verdicts file (byte-for-byte comparison)", () => {
    const edited = renderVerdicts(POLICY, []).replace("conforming", "blocked");
    const report = checkRegister(fixture({ overwriteVerdicts: edited }));
    expect(report.exitCode).toBe(2);
    expect(report.drift.join(" ")).toContain("verdicts.json");

    // Semantically equivalent JSON without the trailing newline must still fail byte comparison.
    const clean = fixture();
    const reformatted = clean.verdictsText.trimEnd();
    const reformatReport = checkRegister({ ...clean, verdictsText: reformatted });
    expect(reformatReport.exitCode).toBe(2);
    expect(reformatReport.drift.join(" ")).toContain("verdicts.json");
  });

  it("exits 2 on a missing or hand-edited REPORT.md", () => {
    for (const reportText of ["", "tampered\n"]) {
      const input = fixture();
      input.reportText = reportText;
      const report = checkRegister(input);
      expect(report.exitCode).toBe(2);
      expect(report.drift.join(" ")).toContain("REPORT.md");
    }
  });

  it("keeps REPORT.md byte-reproducible across two UTC days", () => {
    // The report carries no generation day, so a check at a later midnight is not drift.
    const rows = evaluateSubjects([conforming, blockedSubject], POLICY, [], nowDay);
    expect(renderReport(rows)).toBe(renderReport(rows));
    expect(renderReport(rows)).not.toMatch(/UTC day|\d{4}-\d{2}-\d{2}/);
  });

  it("exits 2 when a pin has no evidence", () => {
    const report = checkRegister(fixture({ dropEvidence: true }));
    expect(report.exitCode).toBe(2);
    expect(report.drift.join(" ")).toContain("no-evidence");
  });

  it("exits 2 on orphan evidence", () => {
    const report = checkRegister(fixture({ extraEvidence: true }));
    expect(report.exitCode).toBe(2);
    expect(report.drift.join(" ")).toContain("orphan");
  });

  it("exits 2 on missing or orphan artifact evidence", () => {
    const missing = fixture();
    const artifactSubject: Subject = {
      kind: "artifact",
      ref: `sha256:${"a".repeat(64)}`,
      digest: `sha256:${"a".repeat(64)}`,
      scope: "release",
      reasons: ["no-evidence"],
    };
    missing.subjects = [...missing.subjects, artifactSubject];
    const missingRows = evaluateSubjects(missing.subjects, POLICY, [], nowDay);
    missing.verdictsText = renderVerdicts(POLICY, missingRows);
    missing.reportText = renderReport(missingRows);
    const missingReport = checkRegister(missing);
    expect(missingReport.exitCode).toBe(2);
    expect(missingReport.drift.join(" ")).toContain("no-evidence");

    const orphan = fixture();
    orphan.artifacts.set("b".repeat(64), { sha256: "b".repeat(64), urls: ["https://example.org/x"], byteLength: 1, kind: "binary", referencedImages: [], scanner: { version: 1 } });
    const orphanReport = checkRegister(orphan);
    expect(orphanReport.exitCode).toBe(2);
    expect(orphanReport.drift.join(" ")).toContain("orphan");
  });

  it("exits 2 on a stale SBOM input hash", () => {
    const input = fixture();
    input.committedInputSha256 = { npm: "c".repeat(64), cargo: "b".repeat(64) };
    const report = checkRegister(input);
    expect(report.exitCode).toBe(2);
    expect(report.drift.join(" ")).toContain("inputSha256");
  });

  it("exits 2 when a reference-blocked row is not blocked", () => {
    const input = fixture();
    // The ledger row is forced to `conforming` in the committed file, and the verdicts stay
    // internally consistent so only rule 5 can catch it.
    const document = JSON.parse(input.verdictsText) as { subjects: { ref: string; verdict: string; reasons: string[] }[] };
    for (const row of document.subjects) {
      if (row.ref !== blockedSubject.ref) continue;
      row.verdict = "conforming";
      row.reasons = [];
    }
    input.verdictsText = `${JSON.stringify(document, null, 2)}\n`;
    input.subjects = input.subjects.map((item) =>
      item.ref === blockedSubject.ref ? { ...item, reasons: [] } : item,
    );
    const report = checkRegister(input);
    expect(report.exitCode).toBe(2);
    expect(report.drift.join(" ")).toContain("reference-blocked");
  });

  it("exits 1 when a gated subject is blocked", () => {
    const input = fixture();
    input.subjects = [subject({ evidence: { ...conforming.evidence, ledger: "not-admitted" } }), blockedSubject];
    input.referenceBlocked = [];
    const rows = evaluateSubjects(input.subjects, POLICY, [], nowDay);
    input.verdictsText = renderVerdicts(POLICY, rows);
    input.reportText = renderReport(rows);
    const report = checkRegister(input);
    expect(report.exitCode).toBe(1);
    expect(report.failures.join(" ")).toContain("ledger-not-admitted");
  });

  it("exits 2 when drift and a policy failure happen together", () => {
    const input = fixture({ dropEvidence: true });
    input.subjects = [subject({ evidence: { ...conforming.evidence, ledger: "not-admitted" } })];
    input.referenceBlocked = [];
    const rows = evaluateSubjects(input.subjects, POLICY, [], nowDay);
    input.verdictsText = renderVerdicts(POLICY, rows);
    input.reportText = renderReport(rows);
    const report = checkRegister(input);
    expect(report.exitCode).toBe(2);
    expect(report.failures.length).toBeGreaterThan(0);
  });
});

describe("rule RS", () => {
  const surface = (path: string, content: string) => new Map([[path, content]]);
  const context = {
    policy: POLICY,
    allowedDigests: new Set(["2".repeat(64)]),
    nonAdmittedReferences: ["ghcr.io/x/y:2", `ghcr.io/x/y@sha256:${"3".repeat(64)}`],
    candidates: [{ id: "s5cmd", referencePatterns: ["\\bs5cmd\\b"] }],
    nowDay,
  };

  const BINARY_SHA = "b".repeat(64);
  const BINARY_URL = "https://example.org/s5cmd_2.3.0_Linux-64bit.tar.gz";

  /**
   * The artifact subject a binary's pin resolves to: the scope comes from the binding under test and
   * the reasons from its verdict, so an `exception-received` binding needs the live decision this
   * fixture does not model and gets the reasons of a blocked subject instead.
   */
  const artifactRow = (binding: { scope: string; verdict: string; expires?: string | null; id?: string }): Subject => {
    const digest = `sha256:${BINARY_SHA}`;
    const reasons = binding.verdict === "conforming" ? [] : ["ledger-not-admitted"];
    return {
      kind: "artifact",
      ref: digest,
      digest,
      scope: binding.scope,
      reasons,
      evidence: { packages: [] },
    };
  };

  it("reports a candidate named in a surface file", () => {
    const reasons = ruleReasons(surface("Dockerfile.alpine", "RUN curl -o /bin/s5cmd https://x"), context);
    expect(reasons.join(" ")).toContain("referenced-non-admitted");
    expect(reasons.join(" ")).toContain("s5cmd");
  });

  it("reports a reference-blocked digest, an unknown digest, and a lab-only reference in the surface", () => {
    const digest = ruleReasons(surface("Dockerfile.alpine", `FROM x@sha256:${"3".repeat(64)}`), context);
    expect(digest.join(" ")).toContain("referenced-non-admitted");
    const unknown = ruleReasons(surface("Dockerfile.alpine", `FROM unpinned@sha256:${"9".repeat(64)}`), context);
    expect(unknown.join(" ")).toContain("referenced-non-admitted");
    const tag = ruleReasons(surface(".github/workflows/ci.yml", "image: ghcr.io/x/y:2"), context);
    expect(tag.join(" ")).toContain("referenced-non-admitted");
  });

  it("flags a conforming lab-only tag and an unknown digest through checkRegister", () => {
    const labConforming = subject({
      ref: "docker.io/library/postgres:16-alpine",
      digest: "sha256:" + "5".repeat(64),
      scope: "lab-only",
      evidence: { ...conforming.evidence, pinnedDigest: "sha256:" + "5".repeat(64) },
    });
    const input = fixture();
    input.subjects = [...input.subjects, labConforming];
    input.evidence.set("5".repeat(64), labConforming.evidence);
    const rows = evaluateSubjects(input.subjects, POLICY, [], nowDay);
    expect(rows.find((r) => r.ref === labConforming.ref)?.verdict).toBe("conforming");
    input.verdictsText = renderVerdicts(POLICY, rows);
    input.reportText = renderReport(rows);
    input.files = new Map([
      [".github/workflows/ci.yml", `image: docker.io/library/postgres:16-alpine\nFROM unknown@sha256:${"f".repeat(64)}\n`],
    ]);
    const report = checkRegister(input);
    expect(report.exitCode).toBe(1);
    expect(report.failures.join(" ")).toContain("docker.io/library/postgres:16-alpine");
    expect(report.failures.join(" ")).toContain(`sha256:${"f".repeat(64)}`);
  });

  it("ignores the same strings outside the surface", () => {
    const reasons = ruleReasons(new Map([["Makefile", "s5cmd ghcr.io/x/y:2"]]), context);
    expect(reasons).toEqual([]);
  });

  it("accepts a release digest in the surface", () => {
    const reasons = ruleReasons(surface("Dockerfile.alpine", `FROM x@sha256:${"2".repeat(64)}`), context);
    expect(reasons).toEqual([]);
  });

  it("fails RS when a pinned binary's own subject is out of the release scope or blocked", () => {
    // A second cross review found the required-binary check satisfied by the registry entry alone:
    // re-scoping `s5cmd` to `lab-only`, or a blocked subject, still cleared the surface. The binary
    // is now resolved to the subject its pin produced, and only an eligible scope with an admitted
    // verdict may be named by the release surface. The case lives on `Dockerfile.alpine` alone: that
    // file is where the release surface names `s5cmd`, and the other required binary stays unpinned so
    // this test isolates the scope and verdict rules.
    const binding = (overrides: Record<string, unknown>) => ({
      id: "s5cmd",
      referencePatterns: ["\\bs5cmd\\b"],
      scope: "release",
      verdict: "conforming",
      expires: null,
      ...overrides,
    });
    const run = (bindings: ReturnType<typeof binding>[]) => {
      const input = fixture();
      input.files = new Map([["Dockerfile.alpine", "RUN install /out/s5cmd /usr/local/bin/s5cmd\n"]]);
      input.subjects = [...input.subjects, artifactRow(bindings[0] ?? binding({}))];
      const rows = evaluateSubjects(input.subjects, POLICY, [], nowDay);
      input.verdictsText = renderVerdicts(POLICY, rows);
      input.reportText = renderReport(rows);
      input.artifacts.set(BINARY_SHA, {
        sha256: BINARY_SHA, urls: [BINARY_URL], byteLength: 1, kind: "binary", referencedImages: [], scanner: { version: 2 },
      });
      input.artifactPins = [{ key: "s5cmd", url: BINARY_URL, sha256: BINARY_SHA, kind: "binary", scope: "release" }];
      // The registry entry is the only description of the binary the rule takes: the operator and the
      // verdict come from the register, through `binaryBindings`.
      input.binaryReferences = [{ id: "s5cmd", referencePatterns: ["\\bs5cmd\\b"] }];
      const report = checkRegister(input);
      expect(report.drift).toEqual([]);
      return report;
    };
    // The admitted case has no RS failure at all: this fixture names `s5cmd` alone, and the required
    // binaries it does not declare are only refused where the surface names them.
    expect(run([binding({})]).failures).toEqual([]);
    const labOnly = run([binding({ scope: "lab-only" })]);
    expect(labOnly.exitCode).toBe(1);
    expect(labOnly.failures).toContain("referenced-unadmitted:s5cmd:lab-only");
    // A blocked artifact row is no subject at all, so the pin resolves to nothing: the surface is
    // refused as unresolved rather than reported as a blocked verdict (review round 3, P0).
    const blocked = run([binding({ verdict: "blocked" })]);
    expect(blocked.failures).toContain("referenced-unadmitted:s5cmd:no-registered-artifact");
    // An exception-received row whose decision this fixture never loads keeps the reasons of its
    // subject, so the register reads it as blocked and the pin resolves to nothing either.
    const lapsed = run([binding({ verdict: "exception-received", expires: "2026-12-08" })]);
    expect(lapsed.failures).toContain("referenced-unadmitted:s5cmd:no-registered-artifact");
  });

  it("refuses a binary the register resolves to no artifact row, whatever the caller passes in", () => {
    // Review round 3, P0: `checkRegister` used to forward a caller-supplied `verdict` whenever the
    // pin resolved to no artifact row, so an injected pre-admitted binding cleared the surface and
    // the rule never saw the register. The only input left is the registry's id and patterns: the
    // resolution is the register's, and an entry it cannot resolve is `blocked` by name.
    const input = fixture();
    input.files = new Map([["Dockerfile.alpine", "RUN install /out/s5cmd /usr/local/bin/s5cmd\n"]]);
    input.binaryReferences = [{ id: "s5cmd", referencePatterns: ["\\bs5cmd\\b"] }];
    const report = checkRegister(input);
    expect(report.exitCode).toBe(1);
    expect(report.failures).toContain("referenced-unadmitted:s5cmd:no-registered-artifact");
  });
});



describe("surface matching", () => {
  it("applies the policy glob to direct children and recursive matches", () => {
    const policy = { ...POLICY, releaseSurface: ["Dockerfile.alpine", "packages/*/src/**"] };
    const context = {
      policy,
      allowedDigests: new Set<string>(),
      nonAdmittedReferences: [],
      candidates: [{ id: "wal-g", referencePatterns: ["\\bwal-g\\b"] }],
      nowDay,
    };
    expect(ruleReasons(new Map([["Dockerfile.alpine", "wal-g"]]), context).length).toBe(1);
    expect(ruleReasons(new Map([["packages/a/src/x.ts", "wal-g"]]), context).length).toBe(1);
    expect(ruleReasons(new Map([["packages/a/test/x.ts", "wal-g"]]), context).length).toBe(0);
    expect(ruleReasons(new Map([["packages/a/src/", "wal-g"]]), context).length).toBe(0);
  });
});

describe("policy loading helper", () => {
  it("keeps the release surface of the committed policy", () => {
    const committed = JSON.parse(
      // eslint-disable-next-line @typescript-eslint/no-require-imports
      require("node:fs").readFileSync(join(process.cwd(), "admission/policy.json"), "utf8"),
    ) as Policy;
    expect(committed.releaseSurface).toContain("Dockerfile.alpine");
    expect(committed.gatedScopes).toEqual(["release", "operator-only"]);
  });

  it("admits exactly the pinned 18-standard-trixie tenant operand", () => {
    // The owner narrowed the tenant operands to PostgreSQL 18 while CNPG 1.30.2 is current (2026-12-08,
    // "18 maintenant, 1.31 dès stable"): no 19 tag and no other 18.x tag may pass (review P1.1).
    const committed = JSON.parse(
      // eslint-disable-next-line @typescript-eslint/no-require-imports
      require("node:fs").readFileSync(join(process.cwd(), "admission/policy.json"), "utf8"),
    ) as Policy;
    const operand = committed.operands.find((entry) => entry.repository === "ghcr.io/cloudnative-pg/postgresql");
    expect(operand).toBeDefined();
    const admitted = operand!.admittedTagPatterns.map((pattern) => new RegExp(pattern));
    const accepts = (tag: string) => admitted.some((pattern) => pattern.test(tag));
    expect(accepts("18-standard-trixie")).toBe(true);
    for (const tag of [
      "19-standard-trixie",
      "17-standard-trixie",
      "18.4-standard-trixie",
      "18-1-standard-trixie",
      "18-standard-bookworm",
      "18-standard-trixie-rc1",
      "standard-trixie",
    ]) {
      expect(accepts(tag)).toBe(false);
    }
  });
});
