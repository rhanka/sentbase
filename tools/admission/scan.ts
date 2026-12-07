// Per-digest image and artifact evidence (DESIGN-LOT-0.2.r2 §5.2).
// Reads `docker inspect` JSON and a flattened export; never calls docker itself and never imports
// the lab guard/kubeconfig helpers.

import { existsSync, mkdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import type { Readable } from "node:stream";
import { join } from "node:path";
import { ADMISSION, hexOf, readJson, sha256, stableJson } from "./common.js";
import { buildImageInventory, inventoryEvidence } from "./image-inventory.js";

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

/** Evidence for one pulled digest, from the `docker inspect` JSON and the flattened export. */
export async function scanImage(
  inspectJson: string,
  exportStream: Readable,
  options: { policy: Policy; digest: string; platformManifestDigest?: string },
) {
  const inspect = JSON.parse(inspectJson) as {
    RootFS?: { Layers?: string[] };
    Config?: { Labels?: Record<string, string>; Env?: string[] };
  }[];
  const image = inspect[0] ?? {};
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
  return inventoryEvidence(inventory, {
    pinnedDigest: options.digest,
    platformManifestDigest: options.platformManifestDigest ?? options.digest,
    diffIds: image.RootFS?.Layers ?? [],
    labels,
    env,
  });
}

/** Sorted, de-duplicated union, so an added operand never changes the order of an existing list. */
function union(values: string[]): string[] {
  return [...new Set(values)].sort();
}

async function main(): Promise<number> {
  const [mode, ...rest] = process.argv.slice(2);
  const policy = readJson<Policy>(join(ADMISSION, "policy.json"));
  if (mode === "--image-stdin") {
    const [digest, inspectFile] = rest;
    if (!digest || !inspectFile) {
      process.stderr.write("usage: scan.ts --image-stdin <digest> <inspect.json>\n");
      return 3;
    }
    const evidence = await scanImage(readFileSync(inspectFile, "utf8"), process.stdin, { policy, digest });
    writeEvidenceFile(digest, "images", evidence);
    process.stdout.write(`evidence/images/${hexOf(digest)}.json\n`);
    return 0;
  }
  if (mode === "--artifact") {
    const [url, kind, file] = rest;
    if (!url || !kind || !file) {
      process.stderr.write("usage: scan.ts --artifact <url> <k8s-manifest|binary> <file>\n");
      return 3;
    }
    const bytes = readFileSync(file);
    const digest = sha256(bytes);
    writeEvidenceFile(digest, "artifacts", {
      sha256: digest,
      urls: [url],
      byteLength: bytes.length,
      kind,
      referencedImages: kind === "k8s-manifest" ? loadManifestImages(bytes.toString("utf8")) : [],
      scanner: { version: 1 },
    });
    process.stdout.write(`evidence/artifacts/${digest}.json\n`);
    return 0;
  }
  process.stderr.write("usage: scan.ts --image-stdin <digest> <inspect.json> | --artifact <url> <kind> <file>\n");
  return 3;
}

if (process.argv[1] && process.argv[1].endsWith("scan.ts")) {
  process.exit(await main());
}
