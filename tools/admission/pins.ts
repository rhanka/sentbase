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
  /**
   * The digest of the file the runner executes, next to `sha256` (the release artefact's). Equal to
   * `sha256` when the artefact is the executable itself, different when it is an archive: the runner
   * image build verifies both, and the runtime binding compares against this one.
   */
  executableSha256: string;
  license: string;
  checksumSource: string;
  referencePatterns: string[];
}

/** The scopes a registry entry may declare: a lab-only binary never reaches the release surface. */
const BINARY_SCOPES: ReadonlySet<string> = new Set(["release", "lab-only"]);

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
 * Rule RS reads the registry's `referencePatterns` as its allowlist: a registry that fails to parse,
 * or an entry whose patterns are missing, must refuse the surface rather than shrink it. `problems`
 * is empty only for a registry every entry of which passed validation.
 */
export interface BinaryRegistry {
  /**
   * The platform every entry's URL downloads for, as `linux/amd64`: the runner image bakes it into its manifest,
   * and image mode refuses a manifest baked for another one. Empty when the document does not record it.
   */
  platform: string;
  binaries: BinaryEntry[];
  problems: string[];
}

/** The 64 lowercase hex digits of a digest, wherever it is spelled with a `sha256:` prefix or uppercase. */
function hexOrNull(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const hex = value.replace(/^sha256:/i, "").toLowerCase();
  return HEX64.test(hex) ? hex : null;
}

const nonEmptyString = (value: unknown): value is string => typeof value === "string" && value.trim().length > 0;

/**
 * A registry pattern, in the dialect rule RS evaluates: an optional leading `(?i)` for a
 * case-insensitive reference, then a `RegExp` body. `(?i)` is not a JS flag, so it is stripped before
 * the body is compiled — the same reading `check.ts` applies — and a pattern that only compiles
 * without it is still refused here rather than silently ignored there.
 */
function regexpValid(pattern: string): boolean {
  try {
    new RegExp(pattern.startsWith("(?i)") ? pattern.slice(4) : pattern);
    return true;
  } catch {
    return false;
  }
}

/** A release URL the publisher ships several builds of: its own digest never describes the executable. */
const ARCHIVE_URL = /\.(?:tar|tar\.gz|tgz|tar\.xz|txz|tar\.bz2|zip|gz|xz|bz2)$/i;

/** One entry, as problems: a pin without url, sha256, id, version, licence or patterns never counts. */
function binaryEntryProblems(entry: unknown, index: number): { problems: string[]; id: string } {
  if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
    return { problems: [`entry:${index}:not-object`], id: String(index) };
  }
  const value = entry as Partial<BinaryEntry>;
  const id = nonEmptyString(value.id) ? value.id : String(index);
  const problems: string[] = [];
  if (!nonEmptyString(value.id)) problems.push(`entry:${id}:id`);
  if (!nonEmptyString(value.kind)) problems.push(`entry:${id}:kind`);
  if (!nonEmptyString(value.scope) || !BINARY_SCOPES.has(value.scope)) problems.push(`entry:${id}:scope`);
  if (!nonEmptyString(value.version)) problems.push(`entry:${id}:version`);
  if (!nonEmptyString(value.url)) problems.push(`entry:${id}:url`);
  if (!nonEmptyString(value.license)) problems.push(`entry:${id}:license`);
  if (!nonEmptyString(value.checksumSource)) problems.push(`entry:${id}:checksumSource`);
  // Both digests are compared in the one normal form (`sha256:` prefix and case folded, as
  // `readBinaryRegistry` normalises them), so the two rules below cannot be dodged by spelling the same
  // digest two ways (cross review round 1, P1).
  const archive = hexOrNull(value.sha256);
  const executable = hexOrNull(value.executableSha256);
  if (archive === null) problems.push(`entry:${id}:sha256`);
  // The executable digest is what the runner binds before every spawn: an entry without one would bake a
  // binary nobody pinned. A publisher ships a bare executable as itself, so its two digests are one value;
  // an archive's digest covers the wrapper, never the file inside it, so the two must differ.
  if (executable === null) {
    problems.push(`entry:${id}:executableSha256`);
  } else if (nonEmptyString(value.url) && archive !== null) {
    if (ARCHIVE_URL.test(value.url) && executable === archive) {
      problems.push(`entry:${id}:executableSha256-equals-sha256`);
    }
    if (!ARCHIVE_URL.test(value.url) && executable !== archive) {
      problems.push(`entry:${id}:executableSha256-differs-sha256`);
    }
  }
  if (!Array.isArray(value.referencePatterns) || value.referencePatterns.length === 0) {
    problems.push(`entry:${id}:referencePatterns`);
  } else if (!value.referencePatterns.every((pattern) => typeof pattern === "string" && regexpValid(pattern))) {
    problems.push(`entry:${id}:referencePatterns`);
  }
  return { problems, id };
}

/** The platform form the registry records and the runner image bakes: `<os>/<arch>`, lowercase. */
const PLATFORM = /^[a-z0-9]+\/[a-z0-9]+$/;

/**
 * Reads `tools/admission/binaries.json` strictly. A missing file, malformed JSON, a non-object
 * document, a missing `binaries` array, a missing or malformed `platform`, or one malformed entry yields a
 * problem; the caller turns problems into register drift, so an unreadable registry can never mean "no
 * binaries" — and a registry that does not say which platform its URLs download for can never be baked
 * into a runner image whose manifest names one.
 */
export function readBinaryRegistry(root = ROOT): BinaryRegistry {
  const path = join(root, BINARIES_FILE);
  if (!existsSync(path)) return { platform: "", binaries: [], problems: [`missing:${BINARIES_FILE}`] };
  const text = readFileSync(path, "utf8");
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return { platform: "", binaries: [], problems: [`invalid-json:${BINARIES_FILE}`] };
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    return { platform: "", binaries: [], problems: ["registry:not-object"] };
  }
  const authored = (parsed as { platform?: unknown }).platform;
  const platform = typeof authored === "string" ? authored : "";
  const platformProblems = PLATFORM.test(platform) ? [] : ["registry:platform"];
  const list = (parsed as { binaries?: unknown }).binaries;
  if (!Array.isArray(list)) return { platform, binaries: [], problems: [...platformProblems, "registry:binaries"] };
  if (list.length === 0) return { platform, binaries: [], problems: [...platformProblems, "registry:empty"] };

  const problems: string[] = [...platformProblems];
  const binaries: BinaryEntry[] = [];
  const seen = new Set<string>();
  for (const [index, entry] of list.entries()) {
    const checked = binaryEntryProblems(entry, index);
    problems.push(...checked.problems);
    if (seen.has(checked.id)) {
      problems.push(`entry:${checked.id}:duplicate-id`);
      continue;
    }
    seen.add(checked.id);
    if (checked.problems.length > 0) continue;
    const value = entry as BinaryEntry;
    binaries.push({
      ...value,
      sha256: value.sha256.replace(/^sha256:/, "").toLowerCase(),
      executableSha256: value.executableSha256.replace(/^sha256:/i, "").toLowerCase(),
    });
  }
  return { platform, binaries, problems };
}

/** The RS reference patterns of the registry entries, in registry order. */
export function rsReferencePatterns(
  binaries: readonly { id: string; referencePatterns: string[] }[],
): { id: string; referencePatterns: string[] }[] {
  return binaries.map((entry) => ({ id: entry.id, referencePatterns: [...entry.referencePatterns] }));
}

/**
 * The native binaries the release runner hands over (`tools/admission/binaries.json`): the release
 * surface references `s5cmd` and `kubectl` by name, so each is pinned by release URL and SHA-256 and
 * carries the scope of its own registry entry (§2, rule RS).
 */
export function binaryArtifactPins(root = ROOT): ArtifactPin[] {
  return readBinaryRegistry(root).binaries.map((entry) => ({
    key: entry.id,
    url: entry.url,
    sha256: entry.sha256,
    kind: "binary",
    scope: entry.scope,
  }));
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
