import { describe, expect, it } from "vitest";
import {
  decisionCovers,
  dockerfileReasons,
  evaluateSubjects,
  operandReasons,
  reasonClass,
  utcDay,
  type Decision,
  type Evidence,
  type Policy,
  type Subject,
} from "../../tools/admission/verdicts.js";

const POLICY: Policy = {
  dep5Aliases: { Expat: "MIT", "GPL-2+": "GPL-2.0-or-later", "GPL-3+": "GPL-3.0-or-later" },
  commonLicenceFamilies: { GPL: "GPL", "GPL-2": "GPL", "GPL-3": "GPL" },
  allowedNodeMajors: [24, 26],
  releaseSurface: ["Dockerfile.alpine"],
  allow: ["MIT", "Apache-2.0", "BSD-2-Clause", "BSD-3-Clause", "ISC", "Zlib", "PostgreSQL", "CC0-1.0"],
  firstPartyAllow: ["MIT"],
  copyleftFamilies: ["GPL", "LGPL", "MPL", "EPL", "CDDL", "EUPL"],
  networkCopyleftFamilies: ["AGPL", "OSL"],
  sourceAvailableFamilies: ["SSPL", "BUSL", "Elastic", "Commons-Clause"],
  gatedScopes: ["release", "operator-only"],
  operands: [
    {
      repository: "ghcr.io/cloudnative-pg/postgresql",
      admittedTagPatterns: ["^(\\d+)(?:\\.\\d+)*(?:-\\d+)?-standard-(?:bookworm|bullseye|trixie)$"],
      forbiddenTagPatterns: [
        "^\\d+(?:\\.\\d+)*(?:-\\d+)?$",
        "^\\d+(?:\\.\\d+)*(?:-\\d+)?-system-.*$",
        "^\\d+(?:\\.\\d+)*(?:-\\d+)?-(?:bookworm|bullseye|trixie)$",
      ],
      requiredBinaries: ["/usr/lib/postgresql/$1/bin/pg_basebackup", "/usr/lib/postgresql/$1/bin/pg_receivewal"],
      serverBinary: "/usr/lib/postgresql/$1/bin/postgres",
      inventoryBinaries: ["pg_dump", "pg_restore"],
    },
  ],
  exceptionMaxDays: 90,
  exceptionWarnDays: 14,
};

const operand = (overrides: Partial<Evidence> = {}): Evidence => ({
  pinnedDigest: "sha256:" + "1".repeat(64),
  platform: "linux/amd64",
  platformManifestDigest: "sha256:" + "1".repeat(64),
  config: { diffIds: [], labels: {}, env: {} },
  osRelease: { id: "debian", versionId: "12" },
  python: { interpreters: [], libraries: [], packages: [], markers: [], shebangs: [] },
  barman: [],
  barmanCloud: [],
  walG: [],
  shell: [],
  binaries: {
    "/usr/lib/postgresql/16/bin/pg_basebackup": { resolved: "x", type: "file", mode: "0755", size: 1, sha256: "a".repeat(64) },
    "/usr/lib/postgresql/16/bin/pg_receivewal": { resolved: "y", type: "file", mode: "0755", size: 1, sha256: "b".repeat(64) },
    "/usr/lib/postgresql/16/bin/postgres": { resolved: "z", type: "file", mode: "0755", size: 1, sha256: "c".repeat(64) },
  },
  inventoryBinaries: { pg_dump: [], pg_restore: [] },
  postgres: {
    major: 16,
    serverPackage: { name: "postgresql-16", version: "16.6", ownsServer: true },
    clientPackage: { name: "postgresql-client-16", version: "16.6", owns: ["/usr/lib/postgresql/16/bin/pg_basebackup", "/usr/lib/postgresql/16/bin/pg_receivewal"] },
  },
  packages: [] as { origin: string; name: string; version: string; licences: string[]; licenceSource: string; families: string[] }[],
  upstreamSbom: { present: false, sha256: null, predicateType: null, packageCount: 0, applicationPackageCount: 0 },
  ...overrides,
});

const image = (ref: string, digest: string, scope = "release"): Subject => ({
  kind: "image",
  ref,
  digest,
  scope,
  evidence: operand(),
});

describe("reason classes", () => {
  it.each([
    ["copyleft:dpkg:bash(GPL-3.0-or-later)", "copyleft"],
    ["licence-unknown:dpkg:libc6", "licence-unknown"],
    ["licence-not-allowed:dpkg:foo(Unicode-3.0)", "licence-not-allowed"],
    ["closure-unverified", "closure-unverified"],
    ["python-present", "python-present"],
    ["network-copyleft:spdx:foo(AGPL-3.0-only)", "network-copyleft"],
    ["source-available:spdx:bar(BUSL-1.1)", "source-available"],
    ["missing-binary:/usr/lib/postgresql/16/bin/pg_receivewal", "structural"],
    ["forbidden-variant", "structural"],
    ["ledger-not-admitted", "structural"],
    ["no-evidence", "structural"],
  ])("%s is %s", (reason, expected) => {
    expect(reasonClass(reason)).toBe(expected);
  });
});

describe("operand rules", () => {
  const tag = (ref: string, digest = "sha256:" + "1".repeat(64)) =>
    operandReasons({ ...image(ref, digest), evidence: operand() }, POLICY);

  it("emits nothing for an admitted standard tag with both binaries", () => {
    expect(tag("ghcr.io/cloudnative-pg/postgresql:16-standard-bookworm")).toEqual([]);
  });

  it("accepts point-release and build-segment tags and requires the captured major", () => {
    expect(tag("ghcr.io/cloudnative-pg/postgresql:16.6-standard-bookworm")).toEqual([]);
    expect(tag("ghcr.io/cloudnative-pg/postgresql:16.6-1-standard-bookworm")).toEqual([]);
    expect(tag("ghcr.io/cloudnative-pg/postgresql:16.6-standard-trixie")).toEqual([]);
  });

  it.each([
    "ghcr.io/cloudnative-pg/postgresql:16",
    "ghcr.io/cloudnative-pg/postgresql:17.2",
    "ghcr.io/cloudnative-pg/postgresql:16.6-system-bookworm",
    "ghcr.io/cloudnative-pg/postgresql:17.2-bookworm",
  ])("%s is a forbidden variant", (ref) => {
    expect(tag(ref)).toContain("forbidden-variant");
  });

  it.each(["ghcr.io/cloudnative-pg/postgresql:16.6-minimal-bookworm", "ghcr.io/cloudnative-pg/postgresql:16-odd-shape"])(
    "%s has no admitted tag shape in a gated scope",
    (ref) => {
      expect(tag(ref)).toContain("unmatched-operand-tag");
    },
  );

  it("flags an admitted tag that shares a forbidden tag's digest", () => {
    const reasons = operandReasons(
      { ...image("ghcr.io/cloudnative-pg/postgresql:16-standard-bookworm", "sha256:" + "9".repeat(64)), evidence: operand({ pinnedDigest: "sha256:" + "9".repeat(64) }) },
      POLICY,
      { forbiddenDigests: new Set(["sha256:" + "9".repeat(64)]) },
    );
    expect(reasons).toContain("forbidden-variant");
  });

  it("flags a missing binary, an unexecutable one and a version mismatch", () => {
    const evidence = operand({
      binaries: {
        "/usr/lib/postgresql/16/bin/pg_basebackup": { resolved: "x", type: "file", mode: "0644", size: 1, sha256: "a".repeat(64) },
      },
      postgres: {
        major: 16,
        serverPackage: { name: "postgresql-16", version: "16.6", ownsServer: true },
        clientPackage: { name: "postgresql-client-16", version: "16.4", owns: ["/usr/lib/postgresql/16/bin/pg_basebackup"] },
      },
    });
    const reasons = operandReasons({ ...image("ghcr.io/cloudnative-pg/postgresql:16-standard-bookworm", "sha256:" + "1".repeat(64)), evidence }, POLICY);
    expect(reasons).toContain("binary-not-executable:/usr/lib/postgresql/16/bin/pg_basebackup");
    expect(reasons).toContain("missing-binary:/usr/lib/postgresql/16/bin/pg_receivewal");
    expect(reasons).toContain("binary-version-mismatch");
  });

  it("flags a zero-size binary", () => {
    const evidence = operand({
      binaries: {
        "/usr/lib/postgresql/16/bin/pg_basebackup": { resolved: "x", type: "file", mode: "0755", size: 0, sha256: "a".repeat(64) },
        "/usr/lib/postgresql/16/bin/pg_receivewal": { resolved: "y", type: "file", mode: "0755", size: 1, sha256: "b".repeat(64) },
      },
    });
    expect(operandReasons({ ...image("ghcr.io/cloudnative-pg/postgresql:16-standard-bookworm", "sha256:" + "1".repeat(64)), evidence }, POLICY)).toContain(
      "missing-binary:/usr/lib/postgresql/16/bin/pg_basebackup",
    );
  });
});

describe("dockerfile rules", () => {
  const real = [
    "FROM alpine:3.24@sha256:" + "f".repeat(64),
    "RUN test \"$(apk info -v 2>/dev/null | grep '^ca-certificates-bundle-')\" = 'ca-certificates-bundle-20261020-r0'",
    "COPY target/x86_64-unknown-linux-musl/release/opendb-node /usr/local/bin/opendb-node",
    "USER opendb",
  ].join("\n");

  it("accepts a pinned FROM with a read-only apk info assertion", () => {
    expect(
      dockerfileReasons(real, { buildOutputs: ["target/x86_64-unknown-linux-musl/release/opendb-node"] }),
    ).toEqual([]);
  });

  it.each([
    ["apk add", real.replace("USER opendb", "RUN apk add --no-cache curl")],
    ["ADD", real.replace("COPY target", "ADD target")],
    ["curl", real.replace("USER opendb", "RUN curl -fsSL https://example.org/x -o /x")],
    ["apt-get", real.replace("USER opendb", "RUN apt-get install -y curl")],
    ["npm", real.replace("USER opendb", "RUN npm install x")],
    ["pip", real.replace("USER opendb", "RUN pip3 install x")],
    ["COPY of a non-build-output", real.replace("COPY target/x86_64-unknown-linux-musl/release/opendb-node", "COPY secrets/x")],
  ])("flags %s", (_label, body) => {
    expect(dockerfileReasons(body, { buildOutputs: ["target/x86_64-unknown-linux-musl/release/opendb-node"] })).toContain(
      "dockerfile-live-resolution",
    );
  });

  it.each([
    ["unpinned FROM", real.replace(/:3\.24@sha256:f{64}/, ":3.24")],
    ["tag-only FROM", real.replace(/:3\.24@sha256:f{64}/, "")],
    ["ARG in FROM", real.replace("FROM alpine:3.24", "ARG BASE\nFROM ${BASE}")],
  ])("flags an unpinned base: %s", (_label, body) => {
    const reasons = dockerfileReasons(body, { buildOutputs: ["target/x86_64-unknown-linux-musl/release/opendb-node"] });
    expect(reasons).toContain("unpinned-base");
    expect(reasons).not.toContain("dockerfile-live-resolution");
  });
});

describe("UTC day arithmetic", () => {
  it("converts an offseated instant to its UTC calendar day", () => {
    // 2026-12-07T23:30-05:00 is 2026-12-08T04:30Z: the UTC day is the 8th.
    expect(utcDay("2026-12-07T23:30:00-05:00")).toBe(Date.UTC(2026, 11, 8) / 86_400_000);
    expect(utcDay("2026-12-08T01:30:00+02:00")).toBe(Date.UTC(2026, 11, 7) / 86_400_000);
    expect(utcDay("2026-12-07")).toBe(Date.UTC(2026, 11, 7) / 86_400_000);
  });
});

describe("decisions", () => {
  const subject = (ref: string, digest: string, scope = "release"): Subject => ({
    kind: "image",
    ref,
    digest,
    scope,
    evidence: operand(),
  });
  const withReasons = (subject: Subject, reasons: string[]): Subject => ({ ...subject, reasons });

  const decision = (overrides: Partial<Decision> = {}): Decision => ({
    id: "EX-20261207-01",
    decidedBy: "owner",
    decidedAt: "2026-12-07T10:00:00-05:00",
    via: "AskUserQuestion, session sentbase",
    verbatim: "approved",
    subjects: [],
    covers: ["copyleft", "licence-unknown"],
    restrictScope: null,
    expires: "2027-03-07",
    trackEvent: "track-1",
    ...overrides,
  });

  const now = Date.UTC(2026, 11, 8) / 86_400_000;
  const base = withReasons(subject("ghcr.io/x/y:1", "sha256:" + "2".repeat(64)), [
    "copyleft:dpkg:bash(GPL-3.0-or-later)",
  ]);

  it("covers a subject whose exact (ref, digest) and reason hash are named", () => {
    const { reasonsSha256 } = evaluateSubjects([base], POLICY, [], now)[0]!;
    const decisionRow = decision({ subjects: [{ ref: base.ref, digest: base.digest!, reasonsSha256 }] });
    expect(decisionCovers(decisionRow, base, now, POLICY)).toBe(true);
    expect(evaluateSubjects([base], POLICY, [decisionRow], now)[0]!.verdict).toBe("exception-received");
  });

  it("does not cover a different digest", () => {
    const { reasonsSha256 } = evaluateSubjects([base], POLICY, [], now)[0]!;
    const decisionRow = decision({ subjects: [{ ref: base.ref, digest: "sha256:" + "3".repeat(64), reasonsSha256 }] });
    expect(decisionCovers(decisionRow, base, now, POLICY)).toBe(false);
  });

  it("does not cover a stale reason hash after one added reason", () => {
    const { reasonsSha256 } = evaluateSubjects([base], POLICY, [], now)[0]!;
    const grown = withReasons(base, [...base.reasons!, "licence-unknown:dpkg:libc6"]);
    const decisionRow = decision({ subjects: [{ ref: base.ref, digest: base.digest!, reasonsSha256 }] });
    expect(decisionCovers(decisionRow, grown, now, POLICY)).toBe(false);
  });

  it("does not cover a class outside covers", () => {
    const withUnknown = withReasons(base, ["licence-unknown:dpkg:libc6"]);
    const { reasonsSha256 } = evaluateSubjects([withUnknown], POLICY, [], now)[0]!;
    const decisionRow = decision({ covers: ["copyleft"], subjects: [{ ref: base.ref, digest: base.digest!, reasonsSha256 }] });
    expect(decisionCovers(decisionRow, withUnknown, now, POLICY)).toBe(false);
  });

  it("requires a single subject for network-copyleft and source-available", () => {
    const agpl = withReasons(subject("ghcr.io/x/y:1", "sha256:" + "4".repeat(64)), ["network-copyleft:spdx:foo(AGPL-3.0-only)"]);
    const { reasonsSha256 } = evaluateSubjects([agpl], POLICY, [], now)[0]!;
    const twoSubjects = decision({
      covers: ["network-copyleft"],
      subjects: [
        { ref: agpl.ref, digest: agpl.digest!, reasonsSha256 },
        { ref: "other", digest: "sha256:" + "5".repeat(64), reasonsSha256 },
      ],
    });
    expect(decisionCovers(twoSubjects, agpl, now, POLICY)).toBe(false);
    const single = decision({ covers: ["network-copyleft"], subjects: [{ ref: agpl.ref, digest: agpl.digest!, reasonsSha256 }] });
    expect(decisionCovers(single, agpl, now, POLICY)).toBe(true);
  });

  it("honours restrictScope and requires operator-only for python-present", () => {
    const python = withReasons(subject("ghcr.io/x/y:1", "sha256:" + "6".repeat(64), "operator-only"), ["python-present"]);
    const { reasonsSha256 } = evaluateSubjects([python], POLICY, [], now)[0]!;
    const scoped = decision({ covers: ["python-present"], restrictScope: "operator-only", subjects: [{ ref: python.ref, digest: python.digest!, reasonsSha256 }] });
    expect(decisionCovers(scoped, python, now, POLICY)).toBe(true);
    const unscoped = decision({ covers: ["python-present"], restrictScope: null, subjects: [{ ref: python.ref, digest: python.digest!, reasonsSha256 }] });
    expect(decisionCovers(unscoped, python, now, POLICY)).toBe(false);
    const release = withReasons(subject("ghcr.io/x/y:1", "sha256:" + "6".repeat(64), "release"), ["python-present"]);
    const releaseDecision = decision({ covers: ["python-present"], restrictScope: "operator-only", subjects: [{ ref: release.ref, digest: release.digest!, reasonsSha256 }] });
    expect(decisionCovers(releaseDecision, release, now, POLICY)).toBe(false);
  });

  it("rejects a lifetime above 90 days, an expired decision and honours the warning window", () => {
    const { reasonsSha256 } = evaluateSubjects([base], POLICY, [], now)[0]!;
    const subjects = [{ ref: base.ref, digest: base.digest!, reasonsSha256 }];
    const tooLong = decision({ subjects, expires: "2027-03-08" });
    expect(decisionCovers(tooLong, base, now, POLICY)).toBe(false);
    const expired = decision({ subjects, expires: "2026-12-08" });
    expect(decisionCovers(expired, base, now, POLICY)).toBe(false);
    const warning = decision({ subjects, expires: "2026-12-20" });
    expect(decisionCovers(warning, base, now, POLICY)).toBe(true);
  });

  it("computes the day boundaries from the UTC date of the instant", () => {
    const { reasonsSha256 } = evaluateSubjects([base], POLICY, [], now)[0]!;
    const subjects = [{ ref: base.ref, digest: base.digest!, reasonsSha256 }];
    // 2026-12-06T23:30-05:00 is UTC 2026-12-07, so a decision decided then is in force on day 8 and
    // 89 days of lifetime stay under the 90-day bound.
    const lastDay = decision({ decidedAt: "2026-12-06T23:30:00-05:00", subjects, expires: "2027-03-06" });
    expect(decisionCovers(lastDay, base, now, POLICY)).toBe(true);
    // The same UTC date read from a +02:00 instant gives the same answer.
    const sameUtcDay = decision({ decidedAt: "2026-12-07T01:30:00+02:00", subjects, expires: "2027-03-06" });
    expect(decisionCovers(sameUtcDay, base, now, POLICY)).toBe(true);
    // `decidedDay <= nowDay` holds on the equality day: an instant on UTC day 8 covers day 8.
    const decidedToday = decision({ decidedAt: "2026-12-07T23:30:00-05:00", subjects, expires: "2027-03-07" });
    expect(decisionCovers(decidedToday, base, now, POLICY)).toBe(true);
    // `nowDay < expiresDay` is strict: an expiry on UTC day 8 does not cover day 8.
    const expiresToday = decision({ decidedAt: "2026-12-06T23:30:00-05:00", subjects, expires: "2026-12-08" });
    expect(decisionCovers(expiresToday, base, now, POLICY)).toBe(false);
  });

  it("never covers a structural reason", () => {
    const structural = withReasons(subject("ghcr.io/x/y:1", "sha256:" + "7".repeat(64)), ["forbidden-variant"]);
    const decisionRow = decision({ covers: ["forbidden-variant"] as never, subjects: [{ ref: structural.ref, digest: structural.digest!, reasonsSha256: "" }] });
    expect(evaluateSubjects([structural], POLICY, [decisionRow], now)[0]!.verdict).toBe("blocked");
  });
});

describe("verdicts", () => {
  const now = Date.UTC(2026, 11, 8) / 86_400_000;

  it("marks a subject without reasons conforming", () => {
    const clean = { ...image("ghcr.io/x/y:1", "sha256:" + "8".repeat(64)), reasons: [] } as Subject;
    expect(evaluateSubjects([clean], POLICY, [], now)[0]!.verdict).toBe("conforming");
  });

  it("marks python-present in every scope", () => {
    for (const scope of ["release", "operator-only", "toolchain", "lab-only", "candidate"]) {
      const withPython = {
        ...image("ghcr.io/x/y:1", "sha256:" + "8".repeat(64), scope),
        evidence: operand({ python: { interpreters: ["/usr/bin/python3"], libraries: [], packages: [], markers: [], shebangs: [] } }),
      };
      const row = evaluateSubjects([withPython], POLICY, [], now)[0]!;
      expect(row.reasons).toContain("python-present");
    }
  });

  it("marks a candidate not-pinned and closure-unverified", () => {
    const candidate: Subject = { kind: "component", ref: "s5cmd", digest: null, scope: "candidate" };
    const row = evaluateSubjects([candidate], POLICY, [], now)[0]!;
    expect(row.reasons).toEqual(["closure-unverified", "not-pinned"]);
    expect(row.verdict).toBe("blocked");
  });

  it("marks a pin without evidence no-evidence", () => {
    const orphan: Subject = { kind: "image", ref: "ghcr.io/x/y:1", digest: "sha256:" + "9".repeat(64), scope: "release" };
    const row = evaluateSubjects([orphan], POLICY, [], now)[0]!;
    expect(row.reasons).toContain("no-evidence");
    expect(row.verdict).toBe("blocked");
  });

  it("sorts reasons and hashes them joined by a newline", () => {
    const messy = {
      ...image("ghcr.io/x/y:1", "sha256:" + "a".repeat(64)),
      evidence: operand({
        python: { interpreters: ["/usr/bin/python3"], libraries: [], packages: [], markers: [], shebangs: [] },
        packages: [{ origin: "dpkg", name: "zsh", version: "1", licences: ["GPL-3.0-only"], licenceSource: "dep5", families: [] }],
      }),
    };
    const row = evaluateSubjects([messy], POLICY, [], now)[0]!;
    expect(row.reasons).toEqual([...row.reasons!].sort());
    expect(row.reasonsSha256).toMatch(/^[a-f0-9]{64}$/);
  });
});
