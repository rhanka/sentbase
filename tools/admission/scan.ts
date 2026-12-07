// Per-digest image and artifact evidence (DESIGN-LOT-0.2.r2 §5.2).
// Reads `docker inspect` JSON and a flattened export; never calls docker itself and never imports
// the lab guard/kubeconfig helpers.

import { existsSync, mkdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import type { Readable } from "node:stream";
import { join } from "node:path";
import { ADMISSION, hexOf, readJson, sha256, stableJson } from "./common.js";
import { buildImageInventory, inventoryEvidence, SCANNER_VERSION, type PackageFact } from "./image-inventory.js";

interface PolicyOperand {
  repository: string;
  requiredBinaries: string[];
  serverBinary: string;
  inventoryBinaries: string[];
}

interface Policy {
  operands?: PolicyOperand[];
  commonLicenceFamilies?: Record<string, string>;
}

/** Every `image:` value of a manifest, through a line scanner: no YAML dependency is added. */
export function loadManifestImages(body: string): string[] {
  const images = new Set<string>();
  for (const line of body.split(/\r?\n/)) {
    // A trailing `# comment` is allowed after the value; the comment is not part of the reference.
    const match = /^\s*(?:-\s*)?image:\s*["']?([^\s"'#]+)["']?\s*(?:#.*)?$/.exec(line);
    if (match) images.add(match[1]!);
  }
  return [...images].sort();
}

function isFile(path: string): boolean {
  return existsSync(path) && statSync(path).isFile();
}

// The evidence file name is the bare 64-hex digest: a colon breaks Make and some filesystems.
export function evidencePath(digest: string, kind: "images" | "artifacts"): string {
  return join(ADMISSION, "evidence", kind, `${hexOf(digest)}.json`);
}

export function imageEvidenceExists(digest: string): boolean {
  return isFile(evidencePath(digest, "images"));
}

export function writeEvidenceFile(digest: string, kind: "images" | "artifacts", value: unknown): string {
  const directory = join(ADMISSION, "evidence", kind);
  mkdirSync(directory, { recursive: true });
  const path = evidencePath(digest, kind);
  writeFileSync(path, stableJson(value));
  return path;
}

interface InspectImage {
  RootFS?: { Layers?: string[] };
  Config?: { Labels?: Record<string, string>; Env?: string[] };
}

/** Parses `docker image inspect` output in either array (`[...]`) or object (`{...}`) form. */
function parseInspect(inspectJson: string): InspectImage {
  const parsed: unknown = JSON.parse(inspectJson);
  const image = Array.isArray(parsed) ? parsed[0] : parsed;
  if (!image || typeof image !== "object") {
    throw new Error("docker image inspect returned no image object");
  }
  return image as InspectImage;
}

/**
 * Resolves the `linux/amd64` platform manifest digest from `docker buildx imagetools inspect --raw`.
 * Single-arch manifests or empty input fall back to `pinnedDigest`.
 */
export function resolvePlatformManifestDigest(indexJson: string, pinnedDigest: string): string {
  if (!indexJson.trim()) return pinnedDigest;
  let parsed: unknown;
  try {
    parsed = JSON.parse(indexJson);
  } catch {
    return pinnedDigest;
  }
  if (!parsed || typeof parsed !== "object") return pinnedDigest;
  const manifests = (parsed as { manifests?: unknown }).manifests;
  if (!Array.isArray(manifests)) return pinnedDigest;
  for (const item of manifests) {
    if (!item || typeof item !== "object") continue;
    const entry = item as {
      digest?: unknown;
      platform?: { os?: unknown; architecture?: unknown };
      annotations?: Record<string, unknown>;
    };
    if (entry.annotations?.["vnd.docker.reference.type"] === "attestation-manifest") continue;
    if (
      entry.platform?.os === "linux" &&
      entry.platform?.architecture === "amd64" &&
      typeof entry.digest === "string" &&
      /^sha256:[a-f0-9]{64}$/.test(entry.digest)
    ) {
      return entry.digest;
    }
  }
  return pinnedDigest;
}

const APPLICATION_PURL = /^pkg:(?:golang|cargo|npm|maven|generic)\//i;

export interface UpstreamSbomFact {
  present: boolean;
  sha256: string | null;
  predicateType: string | null;
  packageCount: number;
  applicationPackageCount: number;
}

const EMPTY_UPSTREAM_SBOM: UpstreamSbomFact = {
  present: false,
  sha256: null,
  predicateType: null,
  packageCount: 0,
  applicationPackageCount: 0,
};

function cleanSpdxLicence(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  if (!trimmed) return null;
  const upper = trimmed.toUpperCase();
  if (upper === "NOASSERTION" || upper === "NONE") return null;
  return trimmed;
}

/**
 * Finds the attestation manifest digest attached to `platformManifestDigest` inside an OCI image
 * index (`vnd.docker.reference.type = "attestation-manifest"`), or null when absent.
 */
export function findAttestationManifestDigest(indexJson: string, platformManifestDigest: string): string | null {
  if (!indexJson.trim()) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(indexJson);
  } catch {
    return null;
  }
  const manifests = (parsed as { manifests?: unknown })?.manifests;
  if (!Array.isArray(manifests)) return null;
  for (const item of manifests) {
    if (!item || typeof item !== "object") continue;
    const entry = item as { digest?: unknown; annotations?: Record<string, unknown> };
    if (
      entry.annotations?.["vnd.docker.reference.type"] === "attestation-manifest" &&
      entry.annotations?.["vnd.docker.reference.digest"] === platformManifestDigest &&
      typeof entry.digest === "string" &&
      /^sha256:[a-f0-9]{64}$/.test(entry.digest)
    ) {
      return entry.digest;
    }
  }
  return null;
}

/**
 * Verifies an in-toto SPDX SBOM attestation statement against `platformManifestDigest` and extracts
 * its packages for evaluation (§5.2). Fails closed (returns `present: false`) on any mismatch.
 */
export function parseUpstreamSbom(
  statementJson: string,
  platformManifestDigest: string,
  indexJson = "",
): { upstreamSbom: UpstreamSbomFact; packages: PackageFact[] } {
  if (!statementJson.trim()) return { upstreamSbom: { ...EMPTY_UPSTREAM_SBOM }, packages: [] };
  let parsed: unknown;
  try {
    parsed = JSON.parse(statementJson);
  } catch {
    return { upstreamSbom: { ...EMPTY_UPSTREAM_SBOM }, packages: [] };
  }
  if (!parsed || typeof parsed !== "object") return { upstreamSbom: { ...EMPTY_UPSTREAM_SBOM }, packages: [] };
  const stmt = parsed as {
    subject?: unknown;
    predicateType?: unknown;
    predicate?: { packages?: unknown };
    [platform: string]: unknown;
  };
  let predicateType: string | null = null;
  let rawPackages: unknown[] | null = null;

  if (typeof stmt.predicateType === "string" && stmt.predicateType.startsWith("https://spdx.dev/Document")) {
    const expectedHex = hexOf(platformManifestDigest);
    const subjects = Array.isArray(stmt.subject) ? stmt.subject : [];
    const matchesSubject = subjects.some((item) => {
      if (!item || typeof item !== "object") return false;
      const digest = (item as { digest?: Record<string, unknown> }).digest;
      return typeof digest?.sha256 === "string" && digest.sha256.toLowerCase() === expectedHex;
    });
    if (!matchesSubject) return { upstreamSbom: { ...EMPTY_UPSTREAM_SBOM }, packages: [] };
    predicateType = stmt.predicateType;
    rawPackages = Array.isArray(stmt.predicate?.packages) ? stmt.predicate!.packages : [];
  } else {
    // Support `docker buildx imagetools inspect --format '{{json .SBOM}}'` output only when the
    // raw OCI index explicitly binds an attestation-manifest to `platformManifestDigest`.
    const platformEntry = stmt["linux/amd64"] as { SPDX?: { packages?: unknown } } | undefined;
    if (
      platformEntry?.SPDX &&
      Array.isArray(platformEntry.SPDX.packages) &&
      findAttestationManifestDigest(indexJson, platformManifestDigest) !== null
    ) {
      predicateType = "https://spdx.dev/Document";
      rawPackages = platformEntry.SPDX.packages;
    }
  }
  if (!predicateType || !rawPackages) return { upstreamSbom: { ...EMPTY_UPSTREAM_SBOM }, packages: [] };

  const packages: PackageFact[] = [];
  let applicationPackageCount = 0;
  for (const item of rawPackages) {
    if (!item || typeof item !== "object") continue;
    const pkg = item as {
      name?: unknown;
      versionInfo?: unknown;
      licenseConcluded?: unknown;
      licenseDeclared?: unknown;
      externalRefs?: unknown;
    };
    if (typeof pkg.name !== "string" || !pkg.name) continue;
    const licence = cleanSpdxLicence(pkg.licenseConcluded) ?? cleanSpdxLicence(pkg.licenseDeclared);
    packages.push({
      origin: "spdx",
      name: pkg.name,
      version: typeof pkg.versionInfo === "string" ? pkg.versionInfo : "",
      licences: licence ? [licence] : [],
      licenceSource: licence ? "spdx" : "none",
      families: [],
    });
    const refs = Array.isArray(pkg.externalRefs) ? pkg.externalRefs : [];
    const isApp = refs.some((ref) => {
      if (!ref || typeof ref !== "object") return false;
      const r = ref as { referenceType?: unknown; referenceLocator?: unknown };
      return r.referenceType === "purl" && typeof r.referenceLocator === "string" && APPLICATION_PURL.test(r.referenceLocator);
    });
    if (isApp) applicationPackageCount += 1;
  }
  packages.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
  return {
    upstreamSbom: {
      present: true,
      sha256: sha256(statementJson),
      predicateType,
      packageCount: packages.length,
      applicationPackageCount,
    },
    packages,
  };
}

/** Verifies downloaded artifact bytes against the pinned sha256 and builds the artifact evidence. */
export function scanArtifact(
  bytes: Buffer,
  options: { url: string; kind: "k8s-manifest" | "binary"; expectedSha256: string },
) {
  const expected = hexOf(options.expectedSha256);
  const actual = sha256(bytes);
  if (actual !== expected) {
    throw new Error(`artifact sha256 mismatch for ${options.url}: expected ${expected}, got ${actual}`);
  }
  return {
    sha256: actual,
    urls: [options.url],
    byteLength: bytes.length,
    kind: options.kind,
    referencedImages: options.kind === "k8s-manifest" ? loadManifestImages(bytes.toString("utf8")) : [],
    scanner: { version: SCANNER_VERSION },
  };
}

/** Evidence for one pulled digest, from the `docker inspect` JSON and the flattened export. */
export async function scanImage(
  inspectJson: string,
  exportStream: Readable,
  options: { policy: Policy; digest: string; platformManifestDigest?: string; indexJson?: string; attestationJson?: string },
) {
  const image = parseInspect(inspectJson);
  const labels = image.Config?.Labels ?? {};
  const env = Object.fromEntries(
    (image.Config?.Env ?? []).map((entry) => {
      const equals = entry.indexOf("=");
      return equals < 0 ? [entry, ""] : [entry.slice(0, equals), entry.slice(equals + 1)];
    }),
  );
  // The inventory covers every operand, not just the first: one register, one scan, all the paths a
  // verdict may look for.
  const operands = options.policy.operands ?? [];
  const serverBinaries = union(operands.map((operand) => operand.serverBinary).filter(Boolean));
  const inventory = await buildImageInventory(exportStream, {
    requiredBinaries: union(operands.flatMap((operand) => operand.requiredBinaries ?? [])),
    serverBinary: serverBinaries[0] ?? "/usr/lib/postgresql/$1/bin/postgres",
    serverBinaries: serverBinaries.length > 0 ? serverBinaries : ["/usr/lib/postgresql/$1/bin/postgres"],
    inventoryBinaries: union(operands.flatMap((operand) => operand.inventoryBinaries ?? [])),
    commonLicenceFamilies: options.policy.commonLicenceFamilies ?? {},
  });
  const platformManifestDigest =
    options.platformManifestDigest ?? resolvePlatformManifestDigest(options.indexJson ?? "", options.digest);
  const base = inventoryEvidence(inventory, {
    pinnedDigest: options.digest,
    platformManifestDigest,
    diffIds: image.RootFS?.Layers ?? [],
    labels,
    env,
  });
  const parsedSbom = parseUpstreamSbom(options.attestationJson ?? "", platformManifestDigest, options.indexJson ?? "");
  if (!parsedSbom.upstreamSbom.present) return base;
  return {
    ...base,
    packages: [...base.packages, ...parsedSbom.packages].sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0)),
    upstreamSbom: parsedSbom.upstreamSbom,
  };
}

/** Sorted, de-duplicated union, so an added operand never changes the order of an existing list. */
function union(values: string[]): string[] {
  return [...new Set(values)].sort();
}

async function main(): Promise<number> {
  const [mode, ...rest] = process.argv.slice(2);
  const policy = readJson<Policy>(join(ADMISSION, "policy.json"));
  if (mode === "--image-stdin") {
    const [digest, inspectFile, ...extra] = rest;
    if (!digest || !inspectFile) {
      process.stderr.write("usage: scan.ts --image-stdin <digest> <inspect.json> [--index <index.json>]\n");
      return 3;
    }
    const indexFlag = extra.indexOf("--index");
    const indexFile = indexFlag >= 0 ? extra[indexFlag + 1] : undefined;
    const indexJson = indexFile && existsSync(indexFile) ? readFileSync(indexFile, "utf8") : "";
    const attestFlag = extra.indexOf("--attestation");
    const attestFile = attestFlag >= 0 ? extra[attestFlag + 1] : undefined;
    const attestationJson = attestFile && existsSync(attestFile) ? readFileSync(attestFile, "utf8") : "";
    const evidence = await scanImage(readFileSync(inspectFile, "utf8"), process.stdin, {
      policy,
      digest,
      indexJson,
      attestationJson,
    });
    writeEvidenceFile(digest, "images", evidence);
    process.stdout.write(`evidence/images/${hexOf(digest)}.json\n`);
    return 0;
  }
  if (mode === "--artifact") {
    const [url, kind, expectedSha, file] = rest;
    if (!url || (kind !== "k8s-manifest" && kind !== "binary") || !expectedSha || !file) {
      process.stderr.write("usage: scan.ts --artifact <url> <k8s-manifest|binary> <expected-sha256> <file>\n");
      return 3;
    }
    const bytes = readFileSync(file);
    try {
      const artifact = scanArtifact(bytes, { url, kind, expectedSha256: expectedSha });
      writeEvidenceFile(artifact.sha256, "artifacts", artifact);
      process.stdout.write(`evidence/artifacts/${artifact.sha256}.json\n`);
      return 0;
    } catch (error) {
      process.stderr.write(`${(error as Error).message}\n`);
      return 1;
    }
  }
  process.stderr.write(
    "usage: scan.ts --image-stdin <digest> <inspect.json> [--index <index.json>] | --artifact <url> <kind> <expected-sha256> <file>\n",
  );
  return 3;
}

if (process.argv[1] && process.argv[1].endsWith("scan.ts")) {
  process.exit(await main());
}
