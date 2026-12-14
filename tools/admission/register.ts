// The register subject list (§3.4), built in one place so `make admission-verdicts` and
// `make check-admission` can never disagree on what the register contains: one reader for the pins,
// the SBOMs, the URL artifacts, the Dockerfile and the candidate components.

import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import {
  HEX64,
  ROOT,
  readJson,
  readJsonIfPresent,
  sha256,
  stableJson,
} from "./common.js";
import { allArtifactPins, allDockerfilePins, allImagePins, type ArtifactPin } from "./pins.js";
import { assertValidScope } from "./schema.js";
import {
  decisionCovers,
  detectImageBases,
  dockerfileReasons,
  imageSubjects,
  ledgerPins,
  sortedReasons,
  subjectReasons,
  utcDay,
  type Decision,
  type Evidence,
  type Policy,
  type Row,
  type Subject,
  type Versions,
} from "./verdicts.js";

/** A committed `evidence/artifacts/<64-hex>.json` (§3.3). */
export interface ArtifactEvidence {
  sha256: string;
  urls: string[];
  byteLength: number;
  kind: "k8s-manifest" | "binary";
  referencedImages: string[];
  /** The scope of the artifact subject; defaults to `release`. */
  scope?: string;
  scanner: { version: number };
}

/** One component of a CycloneDX document, as `renderSbom` writes it (§5.1). */
export interface SbomComponent {
  purl: string;
  name: string;
  version: string;
  hashes?: { alg: string; content: string }[];
  licenses?: { expression?: string }[];
  properties?: { name: string; value: string }[];
}

export interface Sbom {
  components?: SbomComponent[];
}

/** A first-party licence fact, kept in the shape a package fact takes (§3.5). */
export function firstPartyFacts(expression: string): Evidence {
  return { packages: [{ origin: "spdx", name: "sentbase", version: "0.0.0", licences: [expression], licenceSource: "spdx", families: [] }] };
}

/**
 * The build outputs the Dockerfile may `COPY` (§3.6 rule 6). They are declared in the policy, because
 * only the release image rule knows which target paths its build produces.
 */
export function dockerfileBuildOutputs(policy: Policy): string[] {
  return policy.dockerfileBuildOutputs ?? [];
}

function sbomDigest(hashes: { alg: string; content: string }[] | undefined): string | null {
  const first = hashes?.[0];
  if (!first || typeof first.alg !== "string" || typeof first.content !== "string") return null;
  const alg = first.alg.toLowerCase().replaceAll("-", "");
  const content = first.content.toLowerCase();
  return alg && /^[a-f0-9]+$/.test(content) ? `${alg}:${content}` : null;
}

/** The npm and cargo closure, one subject per component (§3.4). */
export function sbomSubjects(sbom: Sbom, kind: "npm" | "crate"): Subject[] {
  const subjects: Subject[] = [];
  for (const component of sbom.components ?? []) {
    const scope = component.properties?.find((property) => property.name === "sentbase:scope")?.value ?? "release";
    assertValidScope(scope, `sbom:${component.purl}`);
    const firstParty = component.properties?.some(
      (property) => property.name === "sentbase:firstParty" && property.value === "true",
    );
    const expression = component.licenses?.[0]?.expression ?? null;
    subjects.push({
      kind,
      ref: component.purl,
      digest: sbomDigest(component.hashes),
      scope,
      ...(firstParty ? { firstParty: true } : {}),
      evidence: expression === null ? { packages: [] } : { packages: [], ledger: expression },
    });
  }
  return subjects;
}

/** Validates that a committed artifact evidence object matches its pin (§2, §3.3). */
export function artifactEvidenceMatchesPin(artifact: unknown, pin: ArtifactPin): boolean {
  if (!artifact || typeof artifact !== "object") return false;
  const value = artifact as Partial<ArtifactEvidence>;
  return (
    value.sha256 === pin.sha256 &&
    value.kind === pin.kind &&
    Array.isArray(value.urls) &&
    value.urls.includes(pin.url) &&
    Array.isArray(value.referencedImages)
  );
}

/**
 * Every URL artifact subject derived from the `versions.json` pins (§2): missing or mismatched
 * evidence yields `no-evidence`, scope always comes from the pin, and rule 7 is applied against
 * the ledger for manifests.
 */
export function artifactSubjects(
  admission: string,
  pins: ArtifactPin[],
  ledgerRefs: ReadonlySet<string>,
): Subject[] {
  const directory = join(admission, "evidence/artifacts");
  const subjects: Subject[] = [];
  for (const pin of pins) {
    const digest = `sha256:${pin.sha256}`;
    const filePath = join(directory, `${pin.sha256}.json`);
    if (!existsSync(filePath)) {
      subjects.push({
        kind: "artifact",
        ref: digest,
        digest,
        scope: pin.scope,
        reasons: ["no-evidence"],
      });
      continue;
    }
    let artifact: ArtifactEvidence;
    try {
      artifact = readJson<ArtifactEvidence>(filePath);
    } catch {
      subjects.push({
        kind: "artifact",
        ref: digest,
        digest,
        scope: pin.scope,
        reasons: ["no-evidence"],
      });
      continue;
    }
    if (!artifactEvidenceMatchesPin(artifact, pin)) {
      subjects.push({
        kind: "artifact",
        ref: digest,
        digest,
        scope: pin.scope,
        reasons: ["no-evidence"],
      });
      continue;
    }
    const reasons =
      pin.kind === "k8s-manifest"
        ? artifact.referencedImages
            .filter((reference) => !ledgerRefs.has(reference))
            .map((reference) => `unlisted-image:${reference}`)
        : [];
    subjects.push({
      kind: "artifact",
      ref: digest,
      digest,
      scope: pin.scope,
      reasons: sortedReasons(reasons),
      evidence: { packages: [] },
    });
  }
  return subjects;
}

/** The `repository:tag` and `repository@sha256:…` forms an artifact may reference (§3.6 rule 7). */
export function ledgerReferences(pins: { repository: string; tag: string; digest: string }[]): Set<string> {
  const references = new Set<string>();
  for (const pin of pins) {
    references.add(`${pin.repository}:${pin.tag}`);
    references.add(`${pin.repository}@${pin.digest}`);
  }
  return references;
}

/**
 * Every subject of the register: image pins (`versions.json`, `tools/Dockerfile.pins`,
 * `Dockerfile.alpine` base), npm and cargo closures, URL artifact pins, our own `Dockerfile.alpine`
 * plus lab Dockerfiles, first-party manifests, and candidate components. Reasons are computed here
 * against the policy so the verdicts tool and the gate read exactly the same rows.
 *
 * The `Dockerfile.alpine` subject carries the exact union of rule 6 on the file, its base-digest
 * image subject's reasons, and the cargo `release` closure reasons (§3.6).
 */
export function buildRegisterSubjects(root = ROOT, policy: Policy): Subject[] {
  const admission = join(root, "admission");
  const versions = readJson<Versions>(join(root, "tools/cnpg-lab/versions.json"));
  const ledgerOnlyPins = ledgerPins(versions);
  const pins = allImagePins(root);
  const artifactPins = allArtifactPins(root);

  const evidence = new Map<string, Evidence>();
  const evidenceDir = join(admission, "evidence/images");
  if (existsSync(evidenceDir)) {
    for (const file of readdirSync(evidenceDir).sort()) {
      if (!file.endsWith(".json")) continue;
      const hex = file.slice(0, -5);
      if (!HEX64.test(hex)) continue;
      evidence.set(hex, readJson<Evidence>(join(evidenceDir, file)));
    }
  }

  const forbidden = new Set<string>();
  for (const pin of pins) {
    const operand = policy.operands.find((entry) => entry.repository === pin.repository);
    if (operand && operand.forbiddenTagPatterns.some((pattern) => new RegExp(pattern).test(pin.tag))) forbidden.add(pin.digest);
  }

  // Rule 8 follows the Node the toolchain actually runs: the `node` stage and the `nodedev` base the
  // toolchain image is built `FROM` (the base carries no tag, so its major comes from its evidence).
  const images = imageSubjects(pins, evidence).map((subject, idx) => {
    const stage = pins[idx]?.source === "tools/Dockerfile.pins" ? pins[idx]?.stage : undefined;
    if (stage === "node") return { ...subject, nodeStage: true };
    if (stage === "nodedev") return { ...subject, nodeDevStage: true };
    return subject;
  });
  const npm = sbomSubjects(readJsonIfPresent<Sbom>(join(admission, "sbom/npm.cdx.json"), {}), "npm");
  const cargo = sbomSubjects(readJsonIfPresent<Sbom>(join(admission, "sbom/cargo.cdx.json"), {}), "crate");
  const artifacts = artifactSubjects(admission, artifactPins, ledgerReferences(ledgerOnlyPins));

  // The first-party npm manifests (root `package.json` and every `packages/*/package.json`):
  // enumerated unconditionally; a missing, blank, non-string, or non-MIT licence fails with
  // structural `first-party-not-mit` (§3.5).
  const firstParty: Subject[] = [];
  const manifest = readJsonIfPresent<{ license?: unknown; engines?: { node?: unknown } }>(join(root, "package.json"), {});
  const enginesNode = typeof manifest.engines?.node === "string" ? manifest.engines.node : null;
  const rootLicence = typeof manifest.license === "string" && manifest.license.trim().length > 0 ? manifest.license.trim() : null;
  firstParty.push({
    kind: "npm",
    ref: "pkg:npm/sentbase-workspace",
    digest: null,
    scope: "release",
    firstParty: true,
    evidence: rootLicence ? firstPartyFacts(rootLicence) : { packages: [] },
  });
  const packagesDir = join(root, "packages");
  if (existsSync(packagesDir)) {
    for (const entry of readdirSync(packagesDir, { withFileTypes: true }).sort((a, b) => (a.name < b.name ? -1 : 1))) {
      if (!entry.isDirectory()) continue;
      const pkgJsonPath = join(packagesDir, entry.name, "package.json");
      if (!existsSync(pkgJsonPath)) continue;
      const pkgManifest = readJsonIfPresent<{ name?: unknown; version?: unknown; license?: unknown }>(pkgJsonPath, {});
      const rawName = typeof pkgManifest.name === "string" && pkgManifest.name.trim() ? pkgManifest.name.trim() : entry.name;
      const encodedName = rawName.startsWith("@") ? `%40${rawName.slice(1)}` : rawName;
      const version = typeof pkgManifest.version === "string" && pkgManifest.version.trim() ? `@${pkgManifest.version.trim()}` : "";
      const lic =
        typeof pkgManifest.license === "string" && pkgManifest.license.trim().length > 0 ? pkgManifest.license.trim() : null;
      firstParty.push({
        kind: "npm",
        ref: `pkg:npm/${encodedName}${version}`,
        digest: null,
        scope: "release",
        firstParty: true,
        evidence: lic ? firstPartyFacts(lic) : { packages: [] },
      });
    }
  }

  const components: Subject[] = readJsonIfPresent<{ id: string; scope?: string }[]>(join(admission, "components.json"), []).map(
    (component) => {
      const scope = component.scope ?? "candidate";
      assertValidScope(scope, `components.json:${component.id}`);
      return { kind: "component", ref: component.id, digest: null, scope };
    },
  );

  const evaluateOne = (subject: Subject): Subject =>
    subject.kind === "component" || subject.reasons !== undefined
      ? { ...subject, reasons: sortedReasons(subject.reasons ?? subjectReasons(subject, policy)) }
      : { ...subject, reasons: subjectReasons(subject, policy, { forbiddenDigests: forbidden, enginesNode }) };

  const evaluatedImages = detectImageBases(images.map(evaluateOne));
  const evaluatedNpm = npm.map(evaluateOne);
  const evaluatedCargo = cargo.map(evaluateOne);
  const evaluatedArtifacts = artifacts.map(evaluateOne);
  const evaluatedFirstParty = firstParty.map(evaluateOne);
  const evaluatedComponents = components.map(evaluateOne);

  const alpineBasePin = pins.find((pin) => pin.source === "Dockerfile.alpine");
  const alpineBaseReasons = alpineBasePin
    ? (evaluatedImages.find(
        (subject) =>
          subject.digest === alpineBasePin.digest &&
          subject.ref === (alpineBasePin.tag ? `${alpineBasePin.repository}:${alpineBasePin.tag}` : alpineBasePin.repository),
      )?.reasons ?? ["no-evidence"])
    : [];
  const cargoReleaseReasons = evaluatedCargo
    .filter((subject) => subject.scope === "release")
    .flatMap((subject) => subject.reasons ?? []);

  const dockerfiles: Subject[] = [];
  for (const df of allDockerfilePins(root)) {
    assertValidScope(df.scope, df.ref);
    if (!df.exists) {
      dockerfiles.push({
        kind: "dockerfile",
        ref: df.ref,
        digest: null,
        scope: df.scope,
        reasons: ["no-evidence"],
      });
      continue;
    }
    const filePath = join(root, df.ref);
    const text = readFileSync(filePath, "utf8");
    const buildOutputs = df.ref === "Dockerfile.alpine" ? dockerfileBuildOutputs(policy) : [];
    const ruleReasons = dockerfileReasons(text, { buildOutputs });
    const reasons =
      df.ref === "Dockerfile.alpine"
        ? sortedReasons([...ruleReasons, ...alpineBaseReasons, ...cargoReleaseReasons])
        : ruleReasons;
    dockerfiles.push({
      kind: "dockerfile",
      ref: df.ref,
      digest: `sha256:${sha256(text)}`,
      scope: df.scope,
      reasons,
    });
  }

  const all = [
    ...evaluatedImages,
    ...evaluatedNpm,
    ...evaluatedCargo,
    ...evaluatedArtifacts,
    ...dockerfiles,
    ...evaluatedFirstParty,
    ...evaluatedComponents,
  ];
  for (const subject of all) assertValidScope(subject.scope, subject.ref);
  return all;
}

/**
 * The earliest expiry of every decision covering the subject, or null when none does. This is what
 * the image receipt records so it can refuse an exception that lapsed between two builds.
 */
export function nearestCoveringDecision(
  decisions: Decision[],
  ref: string,
  reasons: string[],
  nowDay: number,
  policy: Policy,
  digest: string | null,
  digestSubject?: Subject,
  options: { trackEvents?: ReadonlySet<string> | null } = {},
): string | null {
  const subject: Subject =
    digestSubject ?? { kind: "dockerfile", ref, digest, scope: "release", reasons };
  let earliest: string | null = null;
  for (const decision of decisions) {
    if (!decisionCovers(decision, subject, nowDay, policy, options)) continue;
    if (earliest === null || utcDay(decision.expires) < utcDay(earliest)) earliest = decision.expires;
  }
  return earliest;
}

/** A stable digest of the rows, so a status file can name the verdicts it was computed from. */
export function registerDigest(rows: Row[]): string {
  return sha256(stableJson(rows));
}
