import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import { readJson } from "../../tools/admission/common.js";
import { dockerfileBuildOutputs } from "../../tools/admission/register.js";
import {
  decisionCovers,
  dockerfileReasons,
  evaluateSubjects,
  licenceReasons,
  nodeMajorReasons,
  operandReasons,
  reasonClass,
  renderReport,
  subjectReasons,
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
    ["oversized-entry:/usr/share/doc/huge/copyright", "structural"],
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

// A cross review found `dep5Aliases` declared but never applied: a DEP-5 short name such as
// `Expat` or `GPL-2+` reached the classifier verbatim and was reported as unknown, and a name absent
// from the table was treated as an unread licence rather than as one more short name.
describe("licence reasons for a DEP-5 package", () => {
  const pkg = (licences: string[]) => ({ origin: "dpkg" as const, name: "libfoo", version: "1.0", licences, licenceSource: "dep5" as const, families: [] });

  it("maps a DEP-5 short name to its SPDX id before classifying", () => {
    expect(licenceReasons([pkg(["Expat"])], POLICY)).toEqual([]);
    expect(licenceReasons([pkg(["GPL-2+"])], POLICY)).toEqual(["copyleft:dpkg:libfoo(GPL-2.0-or-later)"]);
  });

  it("requires every DEP-5 field of the copyright to pass", () => {
    expect(licenceReasons([pkg(["Expat", "PostgreSQL"])], POLICY)).toEqual([]);
    expect(licenceReasons([pkg(["Expat", "GPL-3+"])], POLICY)).toEqual([
      // The reason quotes the mapped ids: the alias table is what the verdict was decided on.
      "copyleft:dpkg:libfoo((MIT) AND (GPL-3.0-or-later))",
    ]);
  });

  it("refuses a short name the alias table does not know", () => {
    expect(licenceReasons([pkg(["Artistic-9"])], POLICY)).toEqual(["licence-unknown:dpkg:libfoo"]);
  });

  it("normalizes compound DEP-5 expressions token-wise (aliases and and/or/with operators)", () => {
    expect(licenceReasons([pkg(["GPL-2+ or Expat"])], POLICY)).toEqual([]);
    expect(licenceReasons([pkg(["GPL-2+ and Expat"])], POLICY)).toEqual([
      "copyleft:dpkg:libfoo(GPL-2.0-or-later AND MIT)",
    ]);
    expect(licenceReasons([pkg(["(GPL-2+ or Expat) and PostgreSQL"])], POLICY)).toEqual([]);
  });

  it("emits licence-unknown alongside any recognised refusal when a DEP-5 stanza is NOASSERTION or unmapped", () => {
    expect(licenceReasons([pkg(["NOASSERTION", "MIT"])], POLICY)).toEqual(["licence-unknown:dpkg:libfoo"]);
    expect(licenceReasons([pkg(["NOASSERTION", "GPL-2+"])], POLICY)).toEqual([
      "copyleft:dpkg:libfoo((NOASSERTION) AND (GPL-2.0-or-later))",
      "licence-unknown:dpkg:libfoo",
    ]);
    expect(licenceReasons([pkg(["GPL-2+ or CustomFoo"])], POLICY)).toEqual([
      "copyleft:dpkg:libfoo(GPL-2.0-or-later OR CustomFoo)",
      "licence-unknown:dpkg:libfoo",
    ]);
  });
});

describe("SPDX tree evaluation in verdict path", () => {
  const spdxPkg = (expression: string) => ({
    origin: "spdx" as const,
    name: "crate-x",
    version: "1.0.0",
    licences: [expression],
    licenceSource: "spdx" as const,
    families: [],
  });
  const crateSubject = (expression: string): Subject => ({
    kind: "crate",
    ref: "pkg:cargo/crate-x@1.0.0",
    digest: null,
    scope: "release",
    evidence: { packages: [], ledger: expression },
  });

  it.each([
    "MIT OR GPL-3.0-only",
    "Unlicense OR MIT",
    "Apache-2.0 WITH LLVM-exception OR MIT",
    "Apache-2.0 OR BSL-1.0",
  ])("passes satisfied OR expression %s through licenceReasons and subjectReasons", (expression) => {
    expect(licenceReasons([spdxPkg(expression)], POLICY)).toEqual([]);
    expect(subjectReasons(crateSubject(expression), POLICY)).toEqual([]);
  });

  it("classifies only minimal failing subtrees for unsatisfied compound expressions", () => {
    expect(licenceReasons([spdxPkg("(MIT OR SSPL-1.0) AND GPL-3.0-only")], POLICY)).toEqual([
      "copyleft:spdx:crate-x((MIT OR SSPL-1.0) AND GPL-3.0-only)",
    ]);
    expect(subjectReasons(crateSubject("(MIT OR SSPL-1.0) AND GPL-3.0-only"), POLICY)).toEqual([
      "copyleft:cargo:pkg:cargo/crate-x@1.0.0((MIT OR SSPL-1.0) AND GPL-3.0-only)",
    ]);
    expect(licenceReasons([spdxPkg("(MIT OR Apache-2.0) AND Unicode-3.0")], POLICY)).toEqual([
      "licence-not-allowed:spdx:crate-x((MIT OR Apache-2.0) AND Unicode-3.0)",
    ]);
    expect(subjectReasons(crateSubject("(MIT OR Apache-2.0) AND Unicode-3.0"), POLICY)).toEqual([
      "licence-not-allowed:cargo:pkg:cargo/crate-x@1.0.0((MIT OR Apache-2.0) AND Unicode-3.0)",
    ]);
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

  it("accepts the committed Dockerfile.alpine from disk", () => {
    const committed = readFileSync(resolve(process.cwd(), "Dockerfile.alpine"), "utf8");
    const policy = readJson<Policy>(resolve(process.cwd(), "admission/policy.json"));
    expect(
      dockerfileReasons(committed, { buildOutputs: dockerfileBuildOutputs(policy) }),
    ).toEqual([]);
  });

  it.each([
    ["apk add", real.replace("USER opendb", "RUN apk add --no-cache openssl")],
    ["ADD", real.replace("COPY target", "ADD target")],
    ["curl", real.replace("USER opendb", "RUN curl -fsSL https://example.org/x -o /x")],
    ["apt-get", real.replace("USER opendb", "RUN apt-get install -y openssl")],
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

// A cross review found three gaps in rule 6: a `RUN` split over a backslash continuation was
// read as a single line (so `apk` on the second half escaped the scan), `apk --no-cache add` was
// not matched, and `COPY --from=<stage>` was read as a plain source.
describe("dockerfile rule 6 boundaries", () => {
  const OUTPUTS = ["target/x86_64-unknown-linux-musl/release/opendb-node"];
  const rules = (body: string) => dockerfileReasons(body, { buildOutputs: OUTPUTS });
  const base = `FROM alpine:3.24@sha256:${"f".repeat(64)}`;

  it("joins a backslash continuation before scanning the instruction", () => {
    expect(rules([base, "RUN test -f /x && \\", "    apk add --no-cache openssl"].join("\n"))).toContain(
      "dockerfile-live-resolution",
    );
    expect(rules([base, "RUN apk add \\", "    --no-cache python3"].join("\n"))).toContain("dockerfile-live-resolution");
  });

  it("keeps a continuation as one instruction, so the install cannot hide behind ENV", () => {
    // Joined, ENV carries no command; appended as a separate line, the ENV prefix masks the apk.
    expect(rules([base, "ENV FOO=1 \\", "  BAR=2 apk add openssl"].join("\n"))).not.toContain(
      "dockerfile-live-resolution",
    );
    expect(rules([base, "RUN echo hi \\", "  && apk add busybox-extras"].join("\n"))).toContain("dockerfile-live-resolution");
  });

  it.each([
    "RUN apk --no-cache add openssl",
    "RUN apk -U --no-cache add busybox-extras",
    "RUN apk --update add python3",
    "RUN apk --no-cache del openssl",
    "RUN apk update",
    "RUN apk upgrade",
    "RUN apk fetch openssl",
  ])("flags every mutating apk subcommand in any option order: %s", (line) => {
    expect(rules([base, line].join("\n"))).toContain("dockerfile-live-resolution");
  });

  it("accepts a read-only apk query in any option order", () => {
    expect(rules([base, "RUN apk --no-cache info -v | grep x", "USER opendb"].join("\n"))).toEqual([]);
  });

  it("anchors the base digest: a short or upper-case sha256 is not a pin", () => {
    for (const reference of ["alpine:3.24@sha256:ff", `alpine@sha512:${"f".repeat(64)}`, `alpine@sha256:${"F".repeat(64)}`]) {
      expect(rules([`FROM ${reference}`].join("\n"))).toContain("unpinned-base");
    }
  });

  it("accepts a platform flag and a pinned named stage (with stage provenance), and flags unpinned stages or comment digests", () => {
    expect(rules([`FROM --platform=linux/amd64 ${base.slice(5)}`, "USER opendb"].join("\n"))).toEqual([]);
    expect(rules([`${base} AS build`, "FROM build AS runtime", "USER opendb"].join("\n"))).toEqual([]);
    // An undefined stage alias carries no pinned provenance, so it is unpinned.
    expect(rules([base, "FROM builder AS second"].join("\n"))).toContain("unpinned-base");
    expect(rules([`# FROM scratch@sha256:${"f".repeat(64)}`, "FROM alpine:3.24"].join("\n"))).toContain(
      "unpinned-base",
    );
  });
});

describe("UTC day arithmetic", () => {
  it("converts an offseated instant to its UTC calendar day and rejects offset-less instants or invalid calendar dates", () => {
    // 2026-12-07T23:30-05:00 is 2026-12-08T04:30Z: the UTC day is the 8th.
    expect(utcDay("2026-12-07T23:30:00-05:00", "instant")).toBe(Date.UTC(2026, 11, 8) / 86_400_000);
    expect(utcDay("2026-12-08T01:30:00+02:00", "instant")).toBe(Date.UTC(2026, 11, 7) / 86_400_000);
    expect(utcDay("2026-12-07", "date")).toBe(Date.UTC(2026, 11, 7) / 86_400_000);
    expect(() => utcDay("2026-12-07T10:00:00")).toThrow(/invalid/i);
    expect(() => utcDay("2027-02-30", "date")).toThrow(/invalid/i);
    expect(() => utcDay("2027-03-07T00:00:00Z", "date")).toThrow(/invalid/i);
    expect(() => utcDay("2026-12-07", "instant")).toThrow(/invalid/i);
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

  it("is total over malformed subjects ([null]) and enforces verbatim trackEvent membership when trackEvents are supplied", () => {
    const { reasonsSha256 } = evaluateSubjects([base], POLICY, [], now)[0]!;
    const nullSubject = decision({ subjects: [null as never] });
    expect(() => decisionCovers(nullSubject, base, now, POLICY)).not.toThrow();
    expect(decisionCovers(nullSubject, base, now, POLICY)).toBe(false);

    const valid = decision({
      trackEvent: "01M8N3822F67N7BJQ1FMNMVRZ6",
      subjects: [{ ref: base.ref, digest: base.digest!, reasonsSha256 }],
    });
    expect(decisionCovers(valid, base, now, POLICY, { trackEvents: new Set(["01M8N3822F67N7BJQ1FMNMVRZ6"]) })).toBe(true);
    expect(decisionCovers(valid, base, now, POLICY, { trackEvents: new Set(["other-event"]) })).toBe(false);
    expect(decisionCovers(valid, base, now, POLICY, { trackEvents: new Set() })).toBe(false);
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

  it("enforces allowedNodeMajors (20 blocked, 24 and 26 allowed) and cross-checks NODE_VERSION and engines.node", () => {
    const nodeSub = (tag: string, nodeVersion?: string): Subject => ({
      kind: "image",
      ref: `node:${tag}`,
      digest: "sha256:" + "1".repeat(64),
      scope: "toolchain",
      nodeStage: true,
      evidence: operand({
        config: { diffIds: [], labels: {}, env: nodeVersion ? { NODE_VERSION: nodeVersion } : {} },
        packages: [{ origin: "dpkg", name: "base", version: "1", licences: ["MIT"], licenceSource: "dep5", families: [] }],
        unpackagedExecutables: [],
      }),
    });
    expect(nodeMajorReasons(nodeSub("20-bookworm", "20.18.0"), POLICY)).toEqual(["node-major-not-allowed"]);
    expect(nodeMajorReasons(nodeSub("24-bookworm", "24.1.0"), POLICY)).toEqual([]);
    expect(nodeMajorReasons(nodeSub("26-bookworm", "26.0.0"), POLICY)).toEqual([]);
    expect(nodeMajorReasons(nodeSub("26-bookworm", "27.0.0"), POLICY)).toEqual(["node-major-not-allowed"]);
    expect(nodeMajorReasons(nodeSub("26-bookworm", "26.0.0"), POLICY, { enginesNode: ">=20" })).toEqual(["node-major-not-allowed"]);
    expect(nodeMajorReasons(nodeSub("26-bookworm", "26.0.0"), POLICY, { enginesNode: ">=24" })).toEqual([]);
    expect(subjectReasons(nodeSub("27-bookworm", "27.0.0"), POLICY)).toContain("node-major-not-allowed");
  });

  it("enforces rule 8 on the tagless nodedev base, reading its Node from the scan", () => {
    // The toolchain base has no Node tag and no NODE_VERSION: the apk package is the source, the
    // `dev.rhanka.base.track` label the fallback, and an unreadable base is refused, not assumed.
    const nodePkg = (name: string, version: string) =>
      ({ origin: "apk", name, version, licences: ["MIT"], licenceSource: "apk-L", families: [] });
    const base = (overrides: Partial<Evidence> = {}): Subject => ({
      kind: "image",
      ref: "ghcr.io/rhanka/base/node-dev",
      digest: "sha256:" + "2".repeat(64),
      scope: "toolchain",
      nodeDevStage: true,
      evidence: operand({ config: { diffIds: [], labels: {}, env: {} }, packages: [], ...overrides }),
    });
    const scanned = (name: string, version: string, overrides: Partial<Evidence> = {}) =>
      base({ packages: [nodePkg(name, version)], ...overrides });

    expect(nodeMajorReasons(scanned("nodejs-26-official", "26.13.1-r0"), POLICY)).toEqual([]);
    expect(nodeMajorReasons(scanned("nodejs-26-official", "26.13.1-r0", {
      packages: [nodePkg("nodejs-26-official", "26.13.1-r0"), nodePkg("nodejs-26-official-npm", "26.13.1-r0")],
    }), POLICY)).toEqual([]);
    expect(nodeMajorReasons(scanned("nodejs-27-official", "27.0.0-r0"), POLICY)).toEqual(["node-major-not-allowed"]);
    expect(nodeMajorReasons(scanned("nodejs-26-official", "27.0.0-r0"), POLICY)).toEqual(["node-major-not-allowed"]);
    expect(nodeMajorReasons(base({ config: { diffIds: [], labels: { "dev.rhanka.base.track": "26" }, env: {} } }), POLICY)).toEqual([]);
    expect(nodeMajorReasons(base({ config: { diffIds: [], labels: { "dev.rhanka.base.track": "27" }, env: {} } }), POLICY)).toEqual(["node-major-not-allowed"]);
    expect(nodeMajorReasons(base(), POLICY)).toEqual(["node-major-not-allowed"]);
    expect(nodeMajorReasons(scanned("nodejs-26-official", "26.13.1-r0", {
      config: { diffIds: [], labels: {}, env: { NODE_VERSION: "27.0.0" } },
    }), POLICY)).toEqual(["node-major-not-allowed"]);
    expect(subjectReasons(scanned("nodejs-27-official", "27.0.0-r0"), POLICY)).toContain("node-major-not-allowed");
    // The repository alone is enough: register.ts sets the flag, a hand-built subject may not.
    expect(nodeMajorReasons({ ...base(), nodeDevStage: undefined, evidence: operand({ packages: [nodePkg("nodejs-27-official", "27.0.0-r0")] }) }, POLICY))
      .toEqual(["node-major-not-allowed"]);
  });

  it("renders Base and Python columns in REPORT.md", () => {
    const withBase = {
      ...image("ghcr.io/x/y:1", "sha256:" + "8".repeat(64)),
      base: { kind: "matched-layers", ref: "alpine:3.24" },
      reasons: ["python-present"],
    } as Subject;
    const rows = evaluateSubjects([withBase], POLICY, [], now);
    const md = renderReport(rows);
    expect(md).toContain("| Subject | Digest | Base | Python | Verdict | Reasons |");
    expect(md).toContain("matched-layers:alpine:3.24");
    expect(md).toContain("| yes |");
  });

  it("blocks a digest with oversizedEntries using structural oversized-entry:<path> reasons", () => {
    const sub: Subject = {
      kind: "image",
      ref: "docker.io/x/y:1",
      digest: "sha256:" + "7".repeat(64),
      scope: "release",
      evidence: operand({
        packages: [{ origin: "dpkg", name: "base", version: "1", licences: ["MIT"], licenceSource: "dep5", families: [] }],
        unpackagedExecutables: [],
        oversizedEntries: [{ path: "/etc/os-release", size: 2_000_000, limit: 1_048_576 }],
      }),
    };
    const reasons = subjectReasons(sub, POLICY);
    expect(reasons).toEqual(["oversized-entry:/etc/os-release"]);
    const rows = evaluateSubjects([sub], POLICY, [], now);
    expect(rows[0]!.verdict).toBe("blocked");
  });
});
