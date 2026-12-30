import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { buildRegisterSubjects, nearestCoveringDecision } from "../../tools/admission/register.js";
import { allArtifactPins, allImagePins } from "../../tools/admission/pins.js";
import { evaluateSubjects, reasonsSha256 } from "../../tools/admission/verdicts.js";
import { readJson, stableJson } from "../../tools/admission/common.js";
import type { Decision, Policy, Row } from "../../tools/admission/verdicts.js";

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
const BASE_DIGEST = "sha256:" + "f".repeat(64);
const NODE_DIGEST = "sha256:" + "2".repeat(64);
const RUST_DIGEST = "sha256:" + "3".repeat(64);
const MUSL_DIGEST = "sha256:" + "4".repeat(64);
const ACTIONLINT_DIGEST = "sha256:" + "5".repeat(64);

const ARTIFACT_SHA = "a".repeat(64);
const K3D_SHA = "b".repeat(64);

const VERSIONS = {
  operator: { version: "v1.30.2", url: "https://example.org/operator.yaml", sha256: ARTIFACT_SHA },
  k3d: { version: "v5.9.0", url: "https://example.org/k3d", sha256: K3D_SHA },
  images: [{ repository: "ghcr.io/x/y", tag: "16", digest: DIGEST }],
  legacy: {},
};

const DOCKERFILE_PINS = [
  `FROM node:26-bookworm@${NODE_DIGEST} AS node`,
  `FROM rust:bookworm@${RUST_DIGEST} AS rust`,
  `FROM rust:alpine@${MUSL_DIGEST} AS musl`,
  `FROM rhysd/actionlint:latest@${ACTIONLINT_DIGEST} AS actionlint`,
].join("\n");

const COMPONENTS = [
  { id: "s5cmd", kind: "native-binary", scope: "candidate", referencePatterns: ["\\bs5cmd\\b"] },
  { id: "wal-g", kind: "native-binary", scope: "lab-only", referencePatterns: ["\\bwal-g\\b"] },
];

const DOCKERFILE = [
  `FROM alpine:3.24@${BASE_DIGEST}`,
  "RUN test \"$(apk info -v)\" = x",
  "COPY target/x86_64-unknown-linux-musl/release/opendb-node /usr/local/bin/opendb-node",
].join("\n");

const CLEAN_IMAGE_EVIDENCE = (digest: string) => ({
  pinnedDigest: digest,
  platform: "linux/amd64",
  platformManifestDigest: digest,
  config: { diffIds: [], labels: {}, env: {} },
  osRelease: { id: "alpine", versionId: "3.24" },
  python: { interpreters: [], libraries: [], packages: [], markers: [], shebangs: [] },
  barman: [],
  barmanCloud: [],
  walG: [],
  shell: [],
  binaries: {},
  inventoryBinaries: {},
  unpackagedExecutables: [],
  postgres: { major: null, serverPackage: null, clientPackage: null },
  packages: [{ origin: "apk", name: "ca-certificates", version: "1", licences: ["MIT"], licenceSource: "apk-L", families: [] }],
  upstreamSbom: { present: false, sha256: null, predicateType: null, packageCount: 0, applicationPackageCount: 0 },
  fileBytes: 10,
  scanner: { version: 2 },
});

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
  imageEvidence?: Record<string, unknown>;
  dockerfile?: string;
  dockerfilePins?: string | null;
  labDockerfiles?: boolean;
  versions?: Record<string, unknown>;
  components?: unknown[];
  npmManifest?: { name: string; license?: string };
}

function tree(options: TreeOptions = {}): string {
  const root = mkdtempSync(join(tmpdir(), "sentbase-register-"));
  const write = (path: string, content: unknown) => {
    mkdirSync(join(root, path, ".."), { recursive: true });
    writeFileSync(join(root, path), typeof content === "string" ? content : stableJson(content));
  };
  write("tools/cnpg-lab/versions.json", options.versions ?? VERSIONS);
  if (options.dockerfilePins !== null) {
    write("tools/Dockerfile.pins", options.dockerfilePins ?? DOCKERFILE_PINS);
  }
  if (options.labDockerfiles) {
    write("deploy/docker/Dockerfile.node", "FROM debian:trixie-slim\nRUN apt-get update\n");
    write("deploy/docker/Dockerfile.operator", "FROM debian:trixie-slim\nRUN apt-get update\n");
  }
  write("admission/components.json", options.components ?? COMPONENTS);
  write("admission/sbom/npm.cdx.json", sbom("npm", options.npm ?? []));
  write("admission/sbom/cargo.cdx.json", sbom("cargo", options.cargo ?? []));
  write("Dockerfile.alpine", options.dockerfile ?? DOCKERFILE);
  write("package.json", options.npmManifest ?? { name: "sentbase", license: "MIT" });
  const defaultImages: Record<string, unknown> = options.imageEvidence ?? {
    [BASE_DIGEST.slice(7)]: CLEAN_IMAGE_EVIDENCE(BASE_DIGEST),
  };
  for (const [hex, ev] of Object.entries(defaultImages)) {
    write(`admission/evidence/images/${hex}.json`, ev);
  }
  for (const artifact of options.artifacts ?? []) write(`admission/evidence/artifacts/${artifact.sha256 as string}.json`, artifact);
  return root;
}

const ARTIFACT = {
  sha256: ARTIFACT_SHA,
  urls: ["https://example.org/operator.yaml"],
  byteLength: 10,
  kind: "k8s-manifest",
  referencedImages: ["ghcr.io/x/y:16"],
  scanner: { version: 1 },
};

const K3D_ARTIFACT = {
  sha256: K3D_SHA,
  urls: ["https://example.org/k3d"],
  byteLength: 20,
  kind: "binary",
  referencedImages: [],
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

  it("enumerates one toolchain image subject per Dockerfile.pins stage and one release image for the Alpine base", () => {
    const root = tree({ labDockerfiles: true });
    const subjects = buildRegisterSubjects(root, POLICY);
    expect(subjects).toContainEqual(
      expect.objectContaining({ kind: "image", ref: "node:26-bookworm", digest: NODE_DIGEST, scope: "toolchain" }),
    );
    expect(subjects).toContainEqual(
      expect.objectContaining({ kind: "image", ref: "rust:bookworm", digest: RUST_DIGEST, scope: "toolchain" }),
    );
    expect(subjects).toContainEqual(
      expect.objectContaining({ kind: "image", ref: "rust:alpine", digest: MUSL_DIGEST, scope: "toolchain" }),
    );
    expect(subjects).toContainEqual(
      expect.objectContaining({ kind: "image", ref: "rhysd/actionlint:latest", digest: ACTIONLINT_DIGEST, scope: "toolchain" }),
    );
    expect(subjects).toContainEqual(
      expect.objectContaining({ kind: "image", ref: "alpine:3.24", digest: BASE_DIGEST, scope: "release" }),
    );
    expect(subjects).toContainEqual(
      expect.objectContaining({
        kind: "dockerfile",
        ref: "deploy/docker/Dockerfile.node",
        scope: "lab-only",
        reasons: ["dockerfile-live-resolution", "unpinned-base"],
      }),
    );
    expect(subjects).toContainEqual(
      expect.objectContaining({
        kind: "dockerfile",
        ref: "deploy/docker/Dockerfile.operator",
        scope: "lab-only",
        reasons: ["dockerfile-live-resolution", "unpinned-base"],
      }),
    );
    archived(root);
  });

  it("unions Dockerfile.alpine reasons with its base image reasons and cargo release closure", () => {
    const rootMissingBase = tree({ imageEvidence: {} });
    const missingBaseDf = buildRegisterSubjects(rootMissingBase, POLICY).find((s) => s.ref === "Dockerfile.alpine");
    expect(missingBaseDf!.reasons).toContain("no-evidence");
    archived(rootMissingBase);

    const rootBlocked = tree({
      imageEvidence: {
        [BASE_DIGEST.slice(7)]: {
          ...CLEAN_IMAGE_EVIDENCE(BASE_DIGEST),
          packages: [{ origin: "apk", name: "busybox", version: "1", licences: ["GPL-2.0-only"], licenceSource: "apk-L", families: [] }],
        },
      },
      cargo: [
        { purl: "pkg:cargo/rel-bad@1.0.0", expression: "Unicode-3.0", scope: "release" },
        { purl: "pkg:cargo/dev-bad@1.0.0", expression: "GPL-3.0-only", scope: "toolchain" },
      ],
    });
    const blockedDf = buildRegisterSubjects(rootBlocked, POLICY).find((s) => s.ref === "Dockerfile.alpine");
    expect(blockedDf!.reasons).toContain("copyleft:apk:busybox(GPL-2.0-only)");
    expect(blockedDf!.reasons).toContain("licence-not-allowed:cargo:pkg:cargo/rel-bad@1.0.0(Unicode-3.0)");
    expect(blockedDf!.reasons).not.toContain("copyleft:cargo:pkg:cargo/dev-bad@1.0.0(GPL-3.0-only)");
    archived(rootBlocked);
  });

  it("emits no-evidence when a versions.json artifact pin has no evidence file", () => {
    const root = tree({ artifacts: [] });
    const subjects = buildRegisterSubjects(root, POLICY);
    const op = subjects.find((s) => s.kind === "artifact" && s.digest === `sha256:${ARTIFACT_SHA}`);
    const k3d = subjects.find((s) => s.kind === "artifact" && s.digest === `sha256:${K3D_SHA}`);
    expect(op).toMatchObject({ scope: "release", reasons: ["no-evidence"] });
    expect(k3d).toMatchObject({ scope: "lab-only", reasons: ["no-evidence"] });
    archived(root);
  });

  it("derives artifact scope from the pin and ignores a self-declared scope in evidence", () => {
    const root = tree({
      artifacts: [{ ...ARTIFACT, scope: "lab-only", referencedImages: ["ghcr.io/evil/x:1"] }, { ...K3D_ARTIFACT, scope: "release" }],
    });
    const subjects = buildRegisterSubjects(root, POLICY);
    const op = subjects.find((s) => s.kind === "artifact" && s.digest === `sha256:${ARTIFACT_SHA}`);
    const k3d = subjects.find((s) => s.kind === "artifact" && s.digest === `sha256:${K3D_SHA}`);
    expect(op).toMatchObject({ scope: "release", reasons: ["unlisted-image:ghcr.io/evil/x:1"] });
    expect(k3d).toMatchObject({ scope: "lab-only", reasons: [] });
    archived(root);
  });

  it("marks the nodedev base as the rule 8 subject the toolchain actually runs", () => {
    const NODEDEV_DIGEST = "sha256:" + "6".repeat(64);
    const pins = [`FROM ghcr.io/rhanka/base/node-dev@${NODEDEV_DIGEST} AS nodedev`, DOCKERFILE_PINS].join("\n");
    const scanned = (major: number) => ({
      ...CLEAN_IMAGE_EVIDENCE(NODEDEV_DIGEST),
      packages: [{ origin: "apk", name: `nodejs-${major}-official`, version: `${major}.1.0-r0`, licences: ["MIT"], licenceSource: "apk-L", families: [] }],
    });
    const current = tree({ dockerfilePins: pins, imageEvidence: { [NODEDEV_DIGEST.slice(7)]: scanned(26) } });
    const subject = buildRegisterSubjects(current, POLICY).find((s) => s.ref === "ghcr.io/rhanka/base/node-dev");
    expect(subject).toMatchObject({ kind: "image", scope: "toolchain", nodeDevStage: true });
    expect(subject!.reasons).toEqual([]);
    archived(current);

    const bumped = tree({ dockerfilePins: pins, imageEvidence: { [NODEDEV_DIGEST.slice(7)]: scanned(27) } });
    const next = buildRegisterSubjects(bumped, POLICY).find((s) => s.ref === "ghcr.io/rhanka/base/node-dev");
    expect(next!.reasons).toEqual(["node-major-not-allowed"]);
    archived(bumped);
  });

  it("enumerates the registered image digests and URL artifact pins from the committed repo", () => {
    const images = allImagePins(process.cwd());
    const { subjects } = readJson<{ subjects: Row[] }>(join(process.cwd(), "admission/verdicts.json"));
    const registeredImages = subjects.filter((subject) => subject.kind === "image" && subject.digest !== null);
    expect(registeredImages.length).toBeGreaterThan(0);
    expect(new Set(images.map((pin) => pin.digest))).toEqual(new Set(registeredImages.map((subject) => subject.digest)));
    expect(images.filter((pin) => pin.source === "Dockerfile.alpine")).toMatchObject([
      { stage: "runtime", scope: "release" },
      { stage: "staging", scope: "toolchain" },
    ]);
    const artifacts = allArtifactPins(process.cwd());
    expect(artifacts.map((a) => `${a.key}:${a.scope}`)).toEqual([
      "operator:release",
      "plugin:release",
      "certManager:release",
      "k3d:lab-only",
      "s5cmd:release",
      "kubectl:release",
    ]);
  });

  it("marks the first-party manifests so a non-MIT licence is refused", () => {
    const root = tree({ npmManifest: { name: "sentbase", license: "Apache-2.0" } });
    const firstParty = buildRegisterSubjects(root, POLICY).find((subject) => subject.firstParty === true);
    expect(firstParty).toBeDefined();
    expect(firstParty!.evidence?.packages?.[0]?.licences).toEqual(["Apache-2.0"]);
    archived(root);
  });

  it("blocks a workspace manifest that declares no licence with first-party-not-mit", () => {
    const root = tree({ npmManifest: { name: "sentbase" } });
    const firstParty = buildRegisterSubjects(root, POLICY).find(
      (subject) => subject.firstParty === true && subject.ref === "pkg:npm/sentbase-workspace",
    );
    expect(firstParty).toBeDefined();
    expect(firstParty!.reasons).toEqual(["first-party-not-mit:pkg:npm/sentbase-workspace"]);
    archived(root);
  });

  it("enumerates packages/*/package.json and cargo sentbase:firstParty components unconditionally", () => {
    const root = tree();
    mkdirSync(join(root, "packages/sentbase-cloudnative"), { recursive: true });
    writeFileSync(
      join(root, "packages/sentbase-cloudnative/package.json"),
      JSON.stringify({ name: "@sentropic/sentbase-cloudnative", version: "0.1.0" }),
    );
    writeFileSync(
      join(root, "admission/sbom/cargo.cdx.json"),
      stableJson({
        bomFormat: "CycloneDX",
        metadata: {
          component: { name: "sentbase-cargo-closure", type: "application" },
          properties: [{ name: "sentbase:generator", value: "cargo" }],
        },
        specVersion: "1.6",
        version: 1,
        components: [
          {
            licenses: [{ expression: "Apache-2.0" }],
            name: "opendb-node",
            properties: [
              { name: "sentbase:firstParty", value: "true" },
              { name: "sentbase:scope", value: "release" },
            ],
            purl: "pkg:cargo/opendb-node@0.1.0",
            type: "library",
            version: "0.1.0",
          },
        ],
      }),
    );
    const subjects = buildRegisterSubjects(root, POLICY);
    const pkgSub = subjects.find((s) => s.ref.includes("sentbase-cloudnative"));
    expect(pkgSub).toMatchObject({ kind: "npm", scope: "release", firstParty: true });
    expect(pkgSub!.reasons).toEqual([`first-party-not-mit:${pkgSub!.ref}`]);

    const cargoFp = subjects.find((s) => s.ref === "pkg:cargo/opendb-node@0.1.0");
    expect(cargoFp).toMatchObject({ kind: "crate", scope: "release", firstParty: true });
    expect(cargoFp!.reasons).toEqual(["first-party-not-mit:pkg:cargo/opendb-node@0.1.0"]);
    archived(root);
  });

  it("carries SBOM hashes as subject digests so a decision covers a crate by checksum and rejects a bumped checksum", () => {
    const checksum = "c".repeat(64);
    const bumped = "d".repeat(64);
    const root = tree();
    writeFileSync(
      join(root, "admission/sbom/cargo.cdx.json"),
      stableJson({
        bomFormat: "CycloneDX",
        metadata: {
          component: { name: "sentbase-cargo-closure", type: "application" },
          properties: [{ name: "sentbase:generator", value: "cargo" }],
        },
        specVersion: "1.6",
        version: 1,
        components: [
          {
            hashes: [{ alg: "SHA-256", content: checksum }],
            licenses: [{ expression: "(MIT OR Apache-2.0) AND Unicode-3.0" }],
            name: "unicode-ident",
            properties: [{ name: "sentbase:scope", value: "release" }],
            purl: "pkg:cargo/unicode-ident@1.0.22",
            type: "library",
            version: "1.0.22",
          },
        ],
      }),
    );
    const subjects = buildRegisterSubjects(root, POLICY);
    const crate = subjects.find((s) => s.ref === "pkg:cargo/unicode-ident@1.0.22");
    expect(crate).toBeDefined();
    expect(crate!.digest).toBe(`sha256:${checksum}`);
    expect(crate!.reasons).toEqual([
      "licence-not-allowed:cargo:pkg:cargo/unicode-ident@1.0.22((MIT OR Apache-2.0) AND Unicode-3.0)",
    ]);
    const nowDay = Date.UTC(2026, 11, 8) / 86_400_000;
    const dec: Decision = {
      id: "EX-20261207-01",
      decidedBy: "owner",
      decidedAt: "2026-12-07T10:00:00Z",
      via: "review",
      verbatim: "allow unicode-ident",
      subjects: [{ ref: crate!.ref, digest: `sha256:${checksum}`, reasonsSha256: reasonsSha256(crate!.reasons!) }],
      covers: ["licence-not-allowed"],
      restrictScope: null,
      expires: "2027-03-01",
      trackEvent: "evt-1",
    };
    expect(evaluateSubjects([crate!], POLICY, [dec], nowDay)[0]!.verdict).toBe("exception-received");
    const bumpedCrate = { ...crate!, digest: `sha256:${bumped}` };
    expect(evaluateSubjects([bumpedCrate], POLICY, [dec], nowDay)[0]!.verdict).toBe("blocked");
    archived(root);
  });

  it("marks a missing Dockerfile.alpine as blocked with no-evidence instead of conforming", () => {
    const root = tree();
    rmSync(join(root, "Dockerfile.alpine"));
    const subjects = buildRegisterSubjects(root, POLICY);
    const df = subjects.find((s) => s.ref === "Dockerfile.alpine");
    expect(df).toMatchObject({ kind: "dockerfile", scope: "release", digest: null, reasons: ["no-evidence"] });
    archived(root);
  });

  it("rejects an unknown scope in components.json at subject construction", () => {
    const root = tree({ components: [{ id: "bad", kind: "native-binary", scope: "typo-scope", referencePatterns: [] }] });
    expect(() => buildRegisterSubjects(root, POLICY)).toThrow(/scope/i);
    archived(root);
  });

  it("detects image bases by matched-layers, declared label, os-release, and unknown fallback", () => {
    const L1 = "sha256:" + "1".repeat(64);
    const L2 = "sha256:" + "2".repeat(64);
    const root = tree({
      imageEvidence: {
        [BASE_DIGEST.slice(7)]: {
          ...CLEAN_IMAGE_EVIDENCE(BASE_DIGEST),
          config: { diffIds: [L1], labels: {}, env: {} },
          osRelease: { id: "alpine", versionId: "3.24" },
        },
        [DIGEST.slice(7)]: {
          ...CLEAN_IMAGE_EVIDENCE(DIGEST),
          config: { diffIds: [L1, L2], labels: {}, env: {} },
          osRelease: { id: "alpine", versionId: "3.24" },
        },
        [NODE_DIGEST.slice(7)]: {
          ...CLEAN_IMAGE_EVIDENCE(NODE_DIGEST),
          config: { diffIds: [], labels: { "org.opencontainers.image.base.name": "debian:bookworm-slim" }, env: { NODE_VERSION: "26.1.0" } },
          osRelease: { id: "debian", versionId: "12" },
        },
        [RUST_DIGEST.slice(7)]: {
          ...CLEAN_IMAGE_EVIDENCE(RUST_DIGEST),
          config: { diffIds: [], labels: {}, env: {} },
          osRelease: { id: "debian", versionId: "12" },
        },
        [MUSL_DIGEST.slice(7)]: {
          ...CLEAN_IMAGE_EVIDENCE(MUSL_DIGEST),
          config: { diffIds: [], labels: {}, env: {} },
          osRelease: { id: null, versionId: null },
        },
      },
    });
    const subjects = buildRegisterSubjects(root, POLICY);
    expect(subjects.find((s) => s.ref === "ghcr.io/x/y:16")?.base).toEqual({
      kind: "matched-layers",
      ref: "alpine:3.24",
    });
    expect(subjects.find((s) => s.ref === "node:26-bookworm")?.base).toEqual({
      kind: "declared",
      ref: "debian:bookworm-slim",
    });
    expect(subjects.find((s) => s.ref === "rust:bookworm")?.base).toEqual({
      kind: "os-release",
      ref: "debian:12",
    });
    expect(subjects.find((s) => s.ref === "rust:alpine")?.base).toEqual({
      kind: "unknown",
      ref: null,
    });
    archived(root);
  });

  it("reports a conforming first-party row for @sentropic/sentbase-cloudnative on the committed repo", () => {
    const subjects = buildRegisterSubjects(process.cwd(), POLICY);
    const cloudnative = subjects.find((s) => s.ref.includes("sentbase-cloudnative"));
    expect(cloudnative).toMatchObject({ kind: "npm", scope: "release", firstParty: true });
    expect(cloudnative!.reasons).toEqual([]);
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
    decidedAt: "2026-12-01T10:00:00Z",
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
