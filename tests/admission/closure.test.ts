import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import { parseUpstreamSbom, scanImage } from "../../tools/admission/scan.js";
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
  it("accepts an image whose package database owns every executable", () => {
    const reasons = subjectReasons(
      image({
        packages: [{ origin: "apk", name: "busybox", version: "1.36.1", licences: ["MIT"], licenceSource: "apk-L", families: [] }],
        unpackagedExecutables: [],
      }),
      POLICY,
    );
    expect(reasons).not.toContain("closure-unverified");
  });

  it("emits closure-unverified when an image has a complete dpkg database plus one unpackaged executable", async () => {
    const tar = tarBuffer([
      { name: "var/lib/dpkg/status", contents: "Package: base-files\nStatus: install ok installed\nVersion: 12\n" },
      { name: "var/lib/dpkg/info/base-files.list", contents: "/bin/sh\n" },
      { name: "usr/share/doc/base-files/copyright", contents: "Format: https://www.debian.org/doc/packaging-manuals/copyright-format/1.0/\n\nFiles: *\nLicense: MIT\n" },
      { name: "bin/sh", mode: 0o755, contents: "ELF-SH" },
      { name: "manager", mode: 0o755, contents: "ELF-GO-BINARY" },
    ]);
    const ev = await scanImage(JSON.stringify([{ RootFS: { Layers: [] }, Config: { Labels: {}, Env: [] } }]), Readable.from([tar]), {
      policy: POLICY,
      digest: "sha256:" + "1".repeat(64),
    });
    expect(ev.unpackagedExecutables).toEqual(["/manager"]);
    expect(ev.scanner.version).toBe(2);
    const reasons = subjectReasons(image(ev), POLICY);
    expect(reasons).toContain("closure-unverified");
  });

  it("refuses an image with no package database, whatever binaries it lists", () => {
    const withBinaries = subjectReasons(image({ binaries: { "/bin/x": binary }, unpackagedExecutables: [] }), POLICY);
    expect(withBinaries).toContain("closure-unverified");
    expect(subjectReasons(image({}), POLICY)).toContain("closure-unverified");
  });

  it("refuses a bare upstreamSbom count when no spdx packages are present in evidence.packages", () => {
    const reasons = subjectReasons(
      image({ upstreamSbom: { present: true, sha256: "a".repeat(64), predicateType: "https://spdx.dev/Document", packageCount: 3, applicationPackageCount: 3 } }),
      POLICY,
    );
    expect(reasons).toContain("closure-unverified");
  });

  it("refuses an OS-only upstream SBOM (applicationPackageCount === 0) when unpackaged executables exist", () => {
    const platformDigest = "sha256:" + "2".repeat(64);
    const statement = JSON.stringify({
      _type: "https://in-toto.io/Statement/v0.1",
      subject: [{ name: "img", digest: { sha256: "2".repeat(64) } }],
      predicateType: "https://spdx.dev/Document",
      predicate: {
        packages: [
          {
            name: "libc6",
            versionInfo: "2.36",
            licenseConcluded: "MIT",
            externalRefs: [{ referenceType: "purl", referenceLocator: "pkg:deb/debian/libc6@2.36" }],
          },
        ],
      },
    });
    const parsed = parseUpstreamSbom(statement, platformDigest);
    expect(parsed.upstreamSbom.present).toBe(true);
    expect(parsed.upstreamSbom.applicationPackageCount).toBe(0);
    const reasons = subjectReasons(
      image({ packages: parsed.packages, upstreamSbom: parsed.upstreamSbom, unpackagedExecutables: ["/manager"] }),
      POLICY,
    );
    expect(reasons).toContain("closure-unverified");
  });

  it("lifts closure for a verified upstream SPDX SBOM with application packages and evaluates their licences", () => {
    const platformDigest = "sha256:" + "3".repeat(64);
    const statement = JSON.stringify({
      _type: "https://in-toto.io/Statement/v0.1",
      subject: [{ name: "img", digest: { sha256: "3".repeat(64) } }],
      predicateType: "https://spdx.dev/Document",
      predicate: {
        packages: [
          {
            name: "github.com/example/app",
            versionInfo: "1.0.0",
            licenseConcluded: "MIT",
            externalRefs: [{ referenceType: "purl", referenceLocator: "pkg:golang/github.com/example/app@1.0.0" }],
          },
          {
            name: "github.com/example/gpl-dep",
            versionInfo: "2.0.0",
            licenseConcluded: "NOASSERTION",
            licenseDeclared: "GPL-3.0-only",
            externalRefs: [{ referenceType: "purl", referenceLocator: "pkg:golang/github.com/example/gpl-dep@2.0.0" }],
          },
        ],
      },
    });
    const parsed = parseUpstreamSbom(statement, platformDigest);
    expect(parsed.upstreamSbom.present).toBe(true);
    expect(parsed.upstreamSbom.sha256).toBe(createHash("sha256").update(statement).digest("hex"));
    expect(parsed.upstreamSbom.applicationPackageCount).toBe(2);
    const reasons = subjectReasons(
      image({ packages: parsed.packages, upstreamSbom: parsed.upstreamSbom, unpackagedExecutables: ["/manager"] }),
      POLICY,
    );
    expect(reasons).not.toContain("closure-unverified");
    expect(reasons).toContain("copyleft:spdx:github.com/example/gpl-dep(GPL-3.0-only)");

    // Wrong subject digest must be rejected fail-closed.
    const wrongSubject = parseUpstreamSbom(statement, "sha256:" + "9".repeat(64));
    expect(wrongSubject.upstreamSbom.present).toBe(false);
    expect(wrongSubject.packages).toEqual([]);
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

  it("accepts a first-party MIT closure entry without emitting first-party-not-mit", () => {
    const mit = { origin: "spdx", name: "sentbase", version: "0.0.0", licences: ["MIT"], licenceSource: "spdx", families: [] };
    expect(licenceReasons([mit], POLICY, true)).toEqual([]);
    const subject = subjectReasons(
      { kind: "npm", ref: "pkg:npm/sentbase-workspace", digest: null, scope: "release", firstParty: true, evidence: { packages: [mit] } },
      POLICY,
    );
    expect(subject).toEqual([]);
  });

  it("emits structural first-party-not-mit when a first-party subject has no licence or NOASSERTION", () => {
    const missing = subjectReasons(
      { kind: "npm", ref: "pkg:npm/sentbase-workspace", digest: null, scope: "release", firstParty: true, evidence: { packages: [] } },
      POLICY,
    );
    expect(missing).toEqual(["first-party-not-mit:pkg:npm/sentbase-workspace"]);
    const unasserted = { origin: "spdx", name: "sentbase", version: "0.0.0", licences: ["NOASSERTION"], licenceSource: "spdx", families: [] };
    expect(licenceReasons([unasserted], POLICY, true)).toEqual(["first-party-not-mit:spdx:sentbase(NOASSERTION)"]);
  });
});

function tarBuffer(entries: { name: string; mode?: number; contents?: string }[]): Buffer {
  const parts = entries.map((e) => {
    const contents = e.contents ?? "";
    const h = Buffer.alloc(512);
    h.write(e.name, 0, 100);
    h.write((e.mode ?? 0o644).toString(8).padStart(7, "0"), 100);
    h.write(Buffer.byteLength(contents).toString(8).padStart(11, "0"), 124);
    h.fill(32, 148, 156);
    h.write("0", 156);
    h.write("ustar\0", 257);
    const sum = h.reduce((a, b) => a + b, 0);
    h.write(`${sum.toString(8).padStart(6, "0")}\0 `, 148);
    return Buffer.concat([h, Buffer.from(contents), Buffer.alloc((512 - (Buffer.byteLength(contents) % 512)) % 512)]);
  });
  return Buffer.concat([...parts, Buffer.alloc(1024)]);
}

describe("scanImage multiple operands", () => {
  it("unions serverBinary across every operand in policy.operands", async () => {
    const multiPolicy = {
      operands: [
        {
          repository: "ghcr.io/x/postgresql",
          requiredBinaries: ["/usr/lib/postgresql/$1/bin/pg_basebackup"],
          serverBinary: "/usr/lib/postgresql/$1/bin/postgres",
          inventoryBinaries: ["pg_dump"],
        },
        {
          repository: "ghcr.io/y/alt-pg",
          requiredBinaries: ["/opt/pg/$1/bin/pg_receivewal"],
          serverBinary: "/opt/pg/$1/bin/alt-postgres",
          inventoryBinaries: ["pg_restore"],
        },
      ],
      commonLicenceFamilies: {},
    };
    const tar = tarBuffer([
      { name: "var/lib/dpkg/status", contents: "Package: postgresql-16\nStatus: install ok installed\nVersion: 16.6\n" },
      { name: "var/lib/dpkg/info/postgresql-16.list", contents: "/opt/pg/16/bin/alt-postgres\n" },
      { name: "opt/pg/16/bin/alt-postgres", mode: 0o755, contents: "ELF-ALT-SERVER" },
      { name: "opt/pg/16/bin/pg_receivewal", mode: 0o755, contents: "ELF-ALT-WAL" },
    ]);
    const evidence = await scanImage(JSON.stringify([{ RootFS: { Layers: [] }, Config: { Labels: {}, Env: [] } }]), Readable.from([tar]), {
      policy: multiPolicy,
      digest: "sha256:" + "1".repeat(64),
    });
    expect(evidence.binaries["/opt/pg/16/bin/alt-postgres"]).toMatchObject({ resolved: "/opt/pg/16/bin/alt-postgres" });
    expect(evidence.binaries["/opt/pg/16/bin/pg_receivewal"]).toMatchObject({ resolved: "/opt/pg/16/bin/pg_receivewal" });
    expect(evidence.postgres.serverPackage?.ownsServer).toBe(true);
  });
});
