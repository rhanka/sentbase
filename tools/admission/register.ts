// The register subject list (§3.4), built in one place so `make admission-verdicts` and
// `make check-admission` can never disagree on what the register contains: one reader for the pins,
// the SBOMs, the URL artifacts, the Dockerfile and the candidate components.

import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import {
  ADMISSION,
  HEX64,
  ROOT,
  readJson,
  readJsonIfPresent,
  sha256,
  stableJson,
} from "./common.js";
import {
  decisionCovers,
  dockerfileReasons,
  imageSubjects,
  ledgerPins,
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

/** The npm and cargo closure, one subject per component (§3.4). */
export function sbomSubjects(sbom: Sbom, kind: "npm" | "crate"): Subject[] {
  const subjects: Subject[] = [];
  for (const component of sbom.components ?? []) {
    const scope = component.properties?.find((property) => property.name === "sentbase:scope")?.value ?? "release";
    const expression = component.licenses?.[0]?.expression ?? null;
    subjects.push({
      kind,
      ref: component.purl,
      digest: null,
      scope,
      evidence: expression === null ? undefined : { packages: [], ledger: expression },
    });
  }
  return subjects;
}

/** Every URL artifact of `evidence/artifacts`, with rule 7 applied against the ledger. */
export function artifactSubjects(admission: string, ledgerReferences: ReadonlySet<string>): Subject[] {
  const directory = join(admission, "evidence/artifacts");
  if (!existsSync(directory)) return [];
  const subjects: Subject[] = [];
  for (const file of readdirSync(directory).sort()) {
    if (!file.endsWith(".json")) continue;
    const hex = file.slice(0, -5);
    if (!HEX64.test(hex)) throw new Error(`invalid artifact evidence name: ${file}`);
    const artifact = readJson<ArtifactEvidence>(join(directory, file));
    if (artifact.sha256 !== hex) throw new Error(`artifact evidence ${file} does not hash to its name`);
    const reasons = artifact.referencedImages
      .filter((reference) => !ledgerReferences.has(reference))
      .map((reference) => `unlisted-image:${reference}`);
    subjects.push({
      kind: "artifact",
      ref: `sha256:${hex}`,
      digest: `sha256:${hex}`,
      scope: artifact.scope ?? "release",
      reasons,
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
 * Every subject of the register: image pins, npm and cargo closure, URL artifacts, our own
 * Dockerfile and the candidate components. Reasons are computed here against the policy so the
 * verdicts tool and the gate read exactly the same rows.
 *
 * The Dockerfile subject carries the union of rule 6 on the file and its base image's reasons, per
 * §3.6: our own image is the thing that ships.
 */
export function buildRegisterSubjects(root = ROOT, policy: Policy): Subject[] {
  const admission = join(root, "admission");
  const versions = readJson<Versions>(join(root, "tools/cnpg-lab/versions.json"));
  const pins = ledgerPins(versions);

  const evidence = new Map<string, Evidence>();
  const evidenceDir = join(admission, "evidence/images");
  if (existsSync(evidenceDir)) {
    for (const file of readdirSync(evidenceDir).sort()) {
      if (!file.endsWith(".json")) continue;
      evidence.set(file.slice(0, -5), readJson<Evidence>(join(evidenceDir, file)));
    }
  }

  const forbidden = new Set<string>();
  for (const pin of pins) {
    const operand = policy.operands.find((entry) => entry.repository === pin.repository);
    if (operand && operand.forbiddenTagPatterns.some((pattern) => new RegExp(pattern).test(pin.tag))) forbidden.add(pin.digest);
  }

  const subjects: Subject[] = imageSubjects(pins, evidence);
  subjects.push(...sbomSubjects(readJsonIfPresent<Sbom>(join(admission, "sbom/npm.cdx.json"), {}), "npm"));
  subjects.push(...sbomSubjects(readJsonIfPresent<Sbom>(join(admission, "sbom/cargo.cdx.json"), {}), "crate"));
  subjects.push(...artifactSubjects(admission, ledgerReferences(pins)));

  const dockerfilePath = join(root, "Dockerfile.alpine");
  const dockerfileText = existsSync(dockerfilePath) ? readFileSync(dockerfilePath, "utf8") : "";
  const dockerfileRules = dockerfileReasons(dockerfileText, { buildOutputs: dockerfileBuildOutputs(policy) });
  subjects.push({
    kind: "dockerfile",
    ref: "Dockerfile.alpine",
    digest: `sha256:${sha256(dockerfileText)}`,
    scope: "release",
    reasons: dockerfileRules,
  });

  // The first-party workspaces: a licence that is not in `firstPartyAllow` is a refusal (§3.5).
  const manifest = readJsonIfPresent<{ license?: unknown }>(join(root, "package.json"), {});
  if (typeof manifest.license === "string" && manifest.license.length > 0) {
    subjects.push({
      kind: "npm",
      ref: "pkg:npm/sentbase-workspace",
      digest: null,
      scope: "release",
      firstParty: true,
      evidence: firstPartyFacts(manifest.license),
    });
  }

  const components = readJsonIfPresent<{ id: string; scope?: string }[]>(join(admission, "components.json"), []);
  for (const component of components) {
    subjects.push({ kind: "component", ref: component.id, digest: null, scope: component.scope ?? "candidate" });
  }

  const withReasons = subjects.map((subject) =>
    subject.kind === "component" || subject.reasons !== undefined
      ? { ...subject, reasons: subject.reasons ?? subjectReasons(subject, policy) }
      : { ...subject, reasons: subjectReasons(subject, policy, { forbiddenDigests: forbidden }) },
  );
  return withReasons;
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
): string | null {
  const subject: Subject =
    digestSubject ?? { kind: "dockerfile", ref, digest, scope: "release", reasons };
  let earliest: string | null = null;
  for (const decision of decisions) {
    if (!decisionCovers(decision, subject, nowDay, policy)) continue;
    if (earliest === null || utcDay(decision.expires) < utcDay(earliest)) earliest = decision.expires;
  }
  return earliest;
}

/** A stable digest of the rows, so a status file can name the verdicts it was computed from. */
export function registerDigest(rows: Row[]): string {
  return sha256(stableJson(rows));
}
