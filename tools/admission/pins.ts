// Single pin enumeration for the admission register and scanner (DESIGN-LOT-0.2.r2 §2).
// Every pin source — `versions.json`, `tools/Dockerfile.pins`, `Dockerfile.alpine`, and the
// `deploy/docker` lab Dockerfiles — is parsed here so `scan.sh`, `verdicts.ts`, and `check.ts`
// always agree on the exact subject set.

import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { HEX64, ROOT, readJson } from "./common.js";
import { ledgerPins, type Pin, type Versions } from "./verdicts.js";

export interface ImagePin extends Pin {
  source: "versions.json" | "tools/Dockerfile.pins" | "Dockerfile.alpine";
  stage?: string;
}

export interface ArtifactPin {
  key: string;
  url: string;
  sha256: string;
  kind: "k8s-manifest" | "binary";
  scope: "release" | "lab-only";
}

/** One entry of `tools/admission/binaries.json`, the registry of the binaries the runner hands over. */
export interface BinaryEntry {
  id: string;
  kind: string;
  scope: "release" | "lab-only";
  version: string;
  url: string;
  sha256: string;
  license: string;
  checksumSource: string;
  referencePatterns: string[];
}

interface BinariesRegistry {
  platform: "linux/amd64";
  binaries: BinaryEntry[];
}

export const BINARIES_FILE = "tools/admission/binaries.json";

export interface DockerfilePin {
  ref: string;
  scope: "release" | "lab-only";
  exists: boolean;
}

interface ParsedFrom {
  repository: string;
  tag: string;
  digest: string;
  stage?: string;
}

const PINNED_REF = /^([^@\s]+)@(sha256:[a-f0-9]{64})$/;

/** Parses every pinned `FROM <ref>@sha256:<64-hex> [AS <stage>]` line from a Dockerfile. */
export function parsePinnedFroms(text: string): ParsedFrom[] {
  const results: ParsedFrom[] = [];
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line.startsWith("#")) continue;
    const words = line.split(/\s+/);
    if ((words[0] ?? "").toUpperCase() !== "FROM") continue;
    const positional = words.slice(1).filter((word) => !word.startsWith("--"));
    const ref = positional[0] ?? "";
    const match = PINNED_REF.exec(ref);
    if (!match) continue;
    const head = match[1]!;
    const digest = match[2]!;
    const colon = head.lastIndexOf(":");
    const hasTag = colon > head.lastIndexOf("/");
    const repository = hasTag ? head.slice(0, colon) : head;
    const tag = hasTag ? head.slice(colon + 1) : "";
    const stage = (positional[1] ?? "").toUpperCase() === "AS" ? positional[2] : undefined;
    results.push({ repository, tag, digest, stage });
  }
  return results;
}

/**
 * Every image pin across all sources of §2:
 * - `tools/cnpg-lab/versions.json` (`images[]` + `legacy.*`)
 * - `tools/Dockerfile.pins` (`toolchain`)
 * - `Dockerfile.alpine` runtime base (`release`)
 */
export function allImagePins(root = ROOT): ImagePin[] {
  const versions = readJson<Versions>(join(root, "tools/cnpg-lab/versions.json"));
  const pins: ImagePin[] = ledgerPins(versions).map((pin) => ({ ...pin, source: "versions.json" }));

  const toolchainPath = join(root, "tools/Dockerfile.pins");
  if (existsSync(toolchainPath)) {
    for (const entry of parsePinnedFroms(readFileSync(toolchainPath, "utf8"))) {
      pins.push({
        repository: entry.repository,
        tag: entry.tag,
        digest: entry.digest,
        scope: "toolchain",
        ledger: null,
        source: "tools/Dockerfile.pins",
        stage: entry.stage,
      });
    }
  }

  const alpinePath = join(root, "Dockerfile.alpine");
  if (existsSync(alpinePath)) {
    for (const entry of parsePinnedFroms(readFileSync(alpinePath, "utf8"))) {
      pins.push({
        repository: entry.repository,
        tag: entry.tag,
        digest: entry.digest,
        scope: "release",
        ledger: null,
        source: "Dockerfile.alpine",
        stage: entry.stage,
      });
    }
  }

  return pins;
}

type VersionsAssetKey = "operator" | "plugin" | "certManager" | "k3d";

const ARTIFACT_KEYS: readonly {
  key: VersionsAssetKey;
  kind: ArtifactPin["kind"];
  scope: ArtifactPin["scope"];
}[] = [
  { key: "operator", kind: "k8s-manifest", scope: "release" },
  { key: "plugin", kind: "k8s-manifest", scope: "release" },
  { key: "certManager", kind: "k8s-manifest", scope: "release" },
  { key: "k3d", kind: "binary", scope: "lab-only" },
];

/** Every URL artifact pin, with pin-derived scope (§2). */
export function allArtifactPins(root = ROOT): ArtifactPin[] {
  const versions = readJson<Versions>(join(root, "tools/cnpg-lab/versions.json"));
  const pins: ArtifactPin[] = [];
  for (const spec of ARTIFACT_KEYS) {
    const entry = versions[spec.key];
    if (!entry || typeof entry.url !== "string" || typeof entry.sha256 !== "string") continue;
    const hex = entry.sha256.replace(/^sha256:/, "").toLowerCase();
    if (!HEX64.test(hex)) continue;
    pins.push({
      key: spec.key,
      url: entry.url,
      sha256: hex,
      kind: spec.kind,
      scope: spec.scope,
    });
  }
  pins.push(...binaryArtifactPins(root));
  return pins;
}

/**
 * The native binaries the release runner hands over (`tools/admission/binaries.json`): the release
 * surface references `s5cmd` and `kubectl` by name, so each is pinned by release URL and SHA-256 and
 * carries the scope of its own registry entry (§2, rule RS).
 */
export function binaryArtifactPins(root = ROOT): ArtifactPin[] {
  const path = join(root, BINARIES_FILE);
  if (!existsSync(path)) return [];
  const registry = readJson<BinariesRegistry>(path);
  const pins: ArtifactPin[] = [];
  for (const entry of registry.binaries ?? []) {
    if (typeof entry.url !== "string" || typeof entry.sha256 !== "string") continue;
    const hex = entry.sha256.replace(/^sha256:/, "").toLowerCase();
    if (!HEX64.test(hex)) continue;
    pins.push({ key: entry.id, url: entry.url, sha256: hex, kind: "binary", scope: entry.scope });
  }
  return pins;
}

/** Every Dockerfile subject of §2: `Dockerfile.alpine` (`release`) and `deploy/docker/Dockerfile.{node,operator}` (`lab-only`). */
export function allDockerfilePins(root = ROOT): DockerfilePin[] {
  const list: DockerfilePin[] = [
    { ref: "Dockerfile.alpine", scope: "release", exists: existsSync(join(root, "Dockerfile.alpine")) },
  ];
  for (const ref of ["deploy/docker/Dockerfile.node", "deploy/docker/Dockerfile.operator"]) {
    if (existsSync(join(root, ref))) list.push({ ref, scope: "lab-only", exists: true });
  }
  return list;
}

function main(): number {
  const [mode] = process.argv.slice(2);
  const root = process.env.ADMISSION_WORK || ROOT;
  if (mode === "--list-images") {
    const filter = process.env.IMAGES ? new RegExp(process.env.IMAGES) : null;
    const seen = new Set<string>();
    for (const pin of allImagePins(root)) {
      const ref = pin.tag ? `${pin.repository}:${pin.tag}` : pin.repository;
      if (filter && !filter.test(ref)) continue;
      if (seen.has(pin.digest)) continue;
      seen.add(pin.digest);
      process.stdout.write(`${pin.repository} ${pin.digest}\n`);
    }
    return 0;
  }
  if (mode === "--list-artifacts") {
    for (const pin of allArtifactPins(root)) {
      process.stdout.write(`${pin.kind} ${pin.key} ${pin.sha256} ${pin.url}\n`);
    }
    return 0;
  }
  process.stderr.write("usage: pins.ts --list-images | --list-artifacts\n");
  return 3;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  process.exitCode = main();
}
