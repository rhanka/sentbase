import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { buildRegisterSubjects, nearestCoveringDecision } from "../../tools/admission/register.js";
import { reasonsSha256 } from "../../tools/admission/verdicts.js";
import { stableJson } from "../../tools/admission/common.js";
import type { Decision, Policy } from "../../tools/admission/verdicts.js";

// A cross review found the register gate incomplete: `verdicts.ts:main()` and `check.ts:runCheck()`
// each built their own subject list, so the npm and cargo SBOMs, the URL artifacts, `Dockerfile.alpine`
// and the component scope never reached the verdicts, and `check-admission` passed on registers those
// facts should have blocked.
const POLICY: Policy = {
  allow: ["MIT", "Apache-2.0", "ISC", "Zlib", "PostgreSQL", "CC0-1.0"],
  firstPartyAllow: ["MIT"],
  copyleftFamilies: ["GPL", "LGPL", "MPL"],
  networkCopyleftFamilies: ["AGPL", "OSL"],
  sourceAvailableFamilies: ["SSPL"],
  dep5Aliases: { Expat: "MIT" },
  commonLicenceFamilies: { GPL: "GPL" },
  gatedScopes: ["release", "operator-only"],
  operands: [],
  allowedNodeMajors: [24, 26],
  releaseSurface: ["Dockerfile.alpine"],
  dockerfileBuildOutputs: ["target/x86_64-unknown-linux-musl/release/opendb-node"],
  exceptionMaxDays: 90,
  exceptionWarnDays: 14,
};

const DIGEST = "sha256:" + "1".repeat(64);
const OTHER = "sha256:" + "2".repeat(64);

const VERSIONS = {
  images: [{ repository: "ghcr.io/x/y", tag: "16", digest: DIGEST }],
  legacy: {},
};

const COMPONENTS = [
  { id: "s5cmd", kind: "native-binary", scope: "candidate", referencePatterns: ["\\bs5cmd\\b"] },
  { id: "wal-g", kind: "native-binary", scope: "lab-only", referencePatterns: ["\\bwal-g\\b"] },
];

const DOCKERFILE = [
  "FROM alpine:3.24@sha256:" + "f".repeat(64),
  "RUN test \"$(apk info -v)\" = x",
  "COPY target/x86_64-unknown-linux-musl/release/opendb-node /usr/local/bin/opendb-node",
].join("\n");

function sbom(generator: "npm" | "cargo", components: { purl: string; expression: string | null; scope: string }[]): string {
  return stableJson({
    bomFormat: "CycloneDX",
    metadata: {
      component: { name: `sentbase-${generator}-closure`, type: "application" },
      properties: [{ name: "sentbase:generator", value: generator }],
    },
    specVersion: "1.6",
    version: 1,
    components: components.map((component) => ({
      licenses: component.expression ? [{ expression: component.expression }] : [],
      name: component.purl.split("/").at(-1)!.split("@")[0]!,
      properties: [{ name: "sentbase:scope", value: component.scope }],
      purl: component.purl,
      type: "library",
      version: "1.0.0",
    })),
  });
}

interface TreeOptions {
  npm?: { purl: string; expression: string | null; scope: string }[];
  cargo?: { purl: string; expression: string | null; scope: string }[];
  artifacts?: Record<string, unknown>[];
  dockerfile?: string;
  components?: unknown[];
  npmManifest?: { name: string; license?: string };
}

function tree(options: TreeOptions = {}): string {
  const root = mkdtempSync(join(tmpdir(), "sentbase-register-"));
  const write = (path: string, content: unknown) => {
    mkdirSync(join(root, path, ".."), { recursive: true });
    writeFileSync(join(root, path), typeof content === "string" ? content : stableJson(content));
  };
  write("tools/cnpg-lab/versions.json", VERSIONS);
  write("admission/components.json", options.components ?? COMPONENTS);
  write("admission/sbom/npm.cdx.json", sbom("npm", options.npm ?? []));
  write("admission/sbom/cargo.cdx.json", sbom("cargo", options.cargo ?? []));
  write("Dockerfile.alpine", options.dockerfile ?? DOCKERFILE);
  write("package.json", options.npmManifest ?? { name: "sentbase", license: "MIT" });
  for (const artifact of options.artifacts ?? []) write(`admission/evidence/artifacts/${artifact.sha256 as string}.json`, artifact);
  return root;
}

const ARTIFACT = {
  sha256: "a".repeat(64),
  urls: ["https://example.org/operator.yaml"],
  byteLength: 10,
  kind: "k8s-manifest",
  referencedImages: ["ghcr.io/x/y:16"],
  scope: "release",
  scanner: { version: 1 },
};

const archived = (root: string) => rmSync(root, { recursive: true, force: true });

describe("register subjects", () => {
  it("keeps the ledger image pins with their evidence", () => {
    const root = tree();
    const subjects = buildRegisterSubjects(root, POLICY);
    const image = subjects.find((subject) => subject.kind === "image");
    expect(image).toMatchObject({ ref: "ghcr.io/x/y:16", digest: DIGEST, scope: "release" });
    archived(root);
  });

  it("adds the npm and cargo SBOM subjects with their ledger expression", () => {
    const root = tree({
      npm: [{ purl: "pkg:npm/yaml@2.1.0", expression: "ISC", scope: "release" }],
      cargo: [{ purl: "pkg:cargo/serde@1.0.0", expression: "MIT OR Apache-2.0", scope: "toolchain" }],
    });
    const subjects = buildRegisterSubjects(root, POLICY);
    expect(subjects).toContainEqual(
      expect.objectContaining({ kind: "npm", ref: "pkg:npm/yaml@2.1.0", scope: "release", evidence: expect.objectContaining({ ledger: "ISC" }) }),
    );
    expect(subjects).toContainEqual(
      expect.objectContaining({ kind: "crate", ref: "pkg:cargo/serde@1.0.0", scope: "toolchain" }),
    );
    archived(root);
  });

  it("evaluates the Dockerfile as its own subject with the file digest", () => {
    const root = tree();
    const subjects = buildRegisterSubjects(root, POLICY);
    const dockerfile = subjects.find((subject) => subject.kind === "dockerfile");
    expect(dockerfile).toMatchObject({ ref: "Dockerfile.alpine", scope: "release", reasons: [] });
    expect(dockerfile!.digest).toMatch(/^sha256:[a-f0-9]{64}$/);
    archived(root);
  });

  it("blocks the Dockerfile on a live resolution rule", () => {
    const root = tree({ dockerfile: DOCKERFILE.replace("RUN test", "RUN apk add openssl && test") });
    const subjects = buildRegisterSubjects(root, POLICY);
    expect(subjects.find((subject) => subject.kind === "dockerfile")!.reasons).toContain("dockerfile-live-resolution");
    archived(root);
  });

  it("takes the component scope from components.json, never a hardcoded one", () => {
    const root = tree();
    const subjects = buildRegisterSubjects(root, POLICY);
    expect(subjects.find((subject) => subject.ref === "wal-g")).toMatchObject({ kind: "component", scope: "lab-only" });
    archived(root);
  });

  it("flags a manifest that references an image absent from the ledger", () => {
    const root = tree({ artifacts: [{ ...ARTIFACT, referencedImages: ["ghcr.io/x/y:16", "ghcr.io/evil/other:1"] }] });
    const subjects = buildRegisterSubjects(root, POLICY);
    const artifact = subjects.find((subject) => subject.kind === "artifact");
    expect(artifact).toMatchObject({ ref: `sha256:${"a".repeat(64)}`, scope: "release" });
    expect(artifact!.reasons).toContain("unlisted-image:ghcr.io/evil/other:1");
    archived(root);
  });

  it("accepts a manifest that references only ledger images, by tag or by digest", () => {
    const root = tree({
      artifacts: [{ ...ARTIFACT, referencedImages: ["ghcr.io/x/y:16", `ghcr.io/x/y@${DIGEST}`] }],
    });
    const artifact = buildRegisterSubjects(root, POLICY).find((subject) => subject.kind === "artifact");
    expect(artifact!.reasons).toEqual([]);
    archived(root);
  });

  it("takes the artifact scope from its evidence file", () => {
    const root = tree({ artifacts: [{ ...ARTIFACT, scope: "lab-only" }] });
    expect(buildRegisterSubjects(root, POLICY).find((subject) => subject.kind === "artifact")).toMatchObject({
      scope: "lab-only",
    });
    archived(root);
  });

  it("marks the first-party manifests so a non-MIT licence is refused", () => {
    const root = tree({ npmManifest: { name: "sentbase", license: "Apache-2.0" } });
    const firstParty = buildRegisterSubjects(root, POLICY).find((subject) => subject.firstParty === true);
    expect(firstParty).toBeDefined();
    expect(firstParty!.evidence?.packages?.[0]?.licences).toEqual(["Apache-2.0"]);
    archived(root);
  });

  it("ignores a workspace manifest that declares no licence", () => {
    const root = tree({ npmManifest: { name: "sentbase" } });
    expect(buildRegisterSubjects(root, POLICY).some((subject) => subject.firstParty === true)).toBe(false);
    archived(root);
  });
});

describe("image receipt expiry", () => {
  // `dockerfile-live-resolution` is structural and never covered: the expiry is recorded for a
  // coverable licence reason, which is what an exception on our own image actually accepts.
  const subject = {
    ref: "Dockerfile.alpine",
    digest: `sha256:${"d".repeat(64)}`,
    reasons: ["licence-unknown:npm:pkg:npm/yaml@2.1.0"],
  };
  const decision = (overrides: Partial<Decision> = {}): Decision => ({
    id: "EX-20261201-01",
    decidedBy: "owner",
    decidedAt: "2026-12-01",
    via: "dossier",
    verbatim: "accepted",
    subjects: [{ ...subject, reasonsSha256: reasonsSha256(subject.reasons) }],
    covers: ["licence-unknown"],
    restrictScope: null,
    expires: "2027-03-01",
    trackEvent: "BR02-EX1",
    ...overrides,
  });

  it("reports the earliest expiry of a decision covering the subject", () => {
    const nowDay = Date.UTC(2026, 11, 8) / 86_400_000;
    const decisions = [decision({ expires: "2027-02-01" }), decision({ id: "EX-20261201-02", expires: "2027-01-15" })];
    expect(nearestCoveringDecision(decisions, "Dockerfile.alpine", subject.reasons, nowDay, POLICY, subject.digest)).toBe(
      "2027-01-15",
    );
  });

  it("ignores a decision that does not cover the reason", () => {
    const nowDay = Date.UTC(2026, 11, 8) / 86_400_000;
    expect(nearestCoveringDecision([decision()], "Dockerfile.alpine", ["closure-unverified"], nowDay, POLICY, subject.digest)).toBeNull();
  });

  it("ignores an expired decision", () => {
    const nowDay = Date.UTC(2027, 5, 1) / 86_400_000;
    expect(nearestCoveringDecision([decision()], "Dockerfile.alpine", subject.reasons, nowDay, POLICY, subject.digest)).toBeNull();
  });
});
