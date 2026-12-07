import { describe, expect, it } from "vitest";
import { licenceReasons, operandReasons, subjectReasons, type Evidence, type Policy } from "../../tools/admission/verdicts.js";

// A cross review found rule 2 inverted: `evidence.binaries` only tracks the PostgreSQL operands, so
// every other image (an alpine base with a complete `apk` database) was `closure-unverified`, while
// an image with no package database at all escaped when its operand binaries happened to be present.
const POLICY: Policy = {
  allow: ["MIT", "Apache-2.0", "ISC"],
  firstPartyAllow: ["MIT"],
  copyleftFamilies: ["GPL"],
  networkCopyleftFamilies: ["AGPL"],
  sourceAvailableFamilies: ["SSPL"],
  dep5Aliases: {},
  commonLicenceFamilies: {},
  gatedScopes: ["release", "operator-only"],
  allowedNodeMajors: [24],
  releaseSurface: ["Dockerfile.alpine"],
  exceptionMaxDays: 90,
  exceptionWarnDays: 14,
  operands: [
    {
      repository: "ghcr.io/x/postgresql",
      admittedTagPatterns: ["^(\\d+)-standard$"],
      forbiddenTagPatterns: [],
      requiredBinaries: ["/usr/lib/postgresql/$1/bin/pg_basebackup"],
      serverBinary: "/usr/lib/postgresql/$1/bin/postgres",
      inventoryBinaries: ["pg_dump"],
    },
  ],
};

const python = { interpreters: [], libraries: [], packages: [], markers: [], shebangs: [] };
const binary = { resolved: "/bin/x", type: "file", mode: "0755", size: 1, sha256: "a".repeat(64) };

const image = (evidence: Evidence, ref = "ghcr.io/x/base:1"): Parameters<typeof subjectReasons>[0] => ({
  kind: "image",
  ref,
  digest: "sha256:" + "1".repeat(64),
  scope: "release",
  evidence: { pinnedDigest: "sha256:" + "1".repeat(64), packages: [], python, binaries: {}, ...evidence },
});

describe("rule 2: closure", () => {
  it("accepts an image whose package database enumerates every package", () => {
    const reasons = subjectReasons(
      image({
        packages: [{ origin: "apk", name: "busybox", version: "1.36.1", licences: ["MIT"], licenceSource: "apk-L", families: [] }],
      }),
      POLICY,
    );
    expect(reasons).not.toContain("closure-unverified");
  });

  it("refuses an image with no package database, whatever binaries it lists", () => {
    const withBinaries = subjectReasons(image({ binaries: { "/bin/x": binary } }), POLICY);
    expect(withBinaries).toContain("closure-unverified");
    expect(subjectReasons(image({}), POLICY)).toContain("closure-unverified");
  });

  it("accepts an image whose package database enumerates its closure, without an operand", () => {
    const reasons = subjectReasons(
      image({ packages: [{ origin: "apk", name: "busybox", version: "1.36.1", licences: ["MIT"], licenceSource: "apk-L", families: [] }] }),
      POLICY,
    );
    expect(reasons).not.toContain("closure-unverified");
  });

  it("accepts a verified upstream SBOM when the package database is empty", () => {
    const reasons = subjectReasons(
      image({ upstreamSbom: { present: true, applicationPackageCount: 3 } as never }),
      POLICY,
    );
    expect(reasons).not.toContain("closure-unverified");
  });
});

describe("rule 5: the server binary", () => {
  const operand = POLICY.operands[0]!;

  it("flags a server binary without an execute bit", () => {
    const reasons = operandReasons(
      image(
        {
          binaries: {
            "/usr/lib/postgresql/16/bin/pg_basebackup": binary,
            // A listed-but-not-executable server binary must not pass on size alone.
            "/usr/lib/postgresql/16/bin/postgres": { ...binary, mode: "0644" },
          },
          postgres: {
            major: 16,
            serverPackage: { name: "postgresql-16", version: "16.6", ownsServer: true },
            clientPackage: { name: "postgresql-client-16", version: "16.6", owns: operand.requiredBinaries.map((raw) => raw.replaceAll("$1", "16")) },
          },
        },
        "ghcr.io/x/postgresql:16-standard",
      ),
      POLICY,
    );
    expect(reasons).toContain("binary-not-executable:/usr/lib/postgresql/16/bin/postgres");
  });
});

describe("first-party licences", () => {
  it("reports a non-MIT first-party closure entry as structural, never as a coverable class", () => {
    const pkg = { origin: "spdx", name: "sentbase", version: "0.0.0", licences: ["Apache-2.0"], licenceSource: "spdx", families: [] };
    expect(licenceReasons([pkg], POLICY, true)).toEqual(["first-party-not-mit:spdx:sentbase(Apache-2.0)"]);
    const subject = subjectReasons(
      { kind: "npm", ref: "pkg:npm/sentbase-workspace", digest: null, scope: "release", firstParty: true, evidence: { packages: [pkg] } },
      POLICY,
    );
    expect(subject).toEqual(["first-party-not-mit:pkg:npm/sentbase-workspace"]);
  });
});
