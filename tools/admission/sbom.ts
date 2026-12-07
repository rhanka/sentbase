// CycloneDX 1.6 subset for the npm and cargo closures (DESIGN-LOT-0.2.r2 §5.1).
// The committed lockfiles are the only input: node_modules is never read while generating an SBOM.

import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { ADMISSION, ROOT, readJsonIfPresent, sha256, stableJson } from "./common.js";

export type Scope = "release" | "toolchain";

export interface Component {
  name: string;
  version: string;
  purl: string;
  expression: string | null;
  scope: Scope;
  integrity: string | null;
  firstParty?: boolean;
  dependsOn?: string[];
}

interface LockEntry {
  version?: string;
  license?: unknown;
  dev?: boolean;
  link?: boolean;
  integrity?: string;
  dependencies?: Record<string, string>;
  optionalDependencies?: Record<string, string>;
}

interface OverlayEntry {
  integrity: string;
  expression: string;
  evidence: string;
}

export type Overlay = Record<string, OverlayEntry>;

// Package names are stored as `node_modules/<name>` (or nested under a parent's
// `node_modules/`); workspace packages appear as `packages/<dir>`.
function npmName(path: string): string | null {
  const marker = path.lastIndexOf("node_modules/");
  if (marker < 0) return null;
  return path.slice(marker + "node_modules/".length);
}

/**
 * License expression for one lockfile entry: its own `license` field, else the overlay entry
 * bound to the same integrity. A different integrity is a forged overlay entry and is ignored.
 */
function npmExpression(name: string, version: string, entry: LockEntry, overlay: Overlay): string | null {
  if (typeof entry.license === "string" && entry.license.trim().length > 0) return entry.license.trim();
  const candidate = overlay[`${name}@${version}`];
  if (!candidate) return null;
  const integrity = entry.integrity ?? "";
  return candidate.integrity === integrity ? candidate.expression : null;
}

/** Package URL spec for npm: scoped names encode `@` as `%40` and preserve the `/` separator. */
function npmPurl(name: string, version: string): string {
  const encoded = name.startsWith("@") ? `%40${name.slice(1)}` : name;
  return `pkg:npm/${encoded}@${version}`;
}

export function npmComponents(lockfileText: string, overlay: Overlay = {}): Component[] {
  const lock = JSON.parse(lockfileText) as { packages?: Record<string, LockEntry> };
  const packages = lock.packages ?? {};
  const purlByPath = new Map<string, string>();
  const rawEntries: { path: string; name: string; version: string; purl: string; entry: LockEntry }[] = [];
  for (const [path, entry] of Object.entries(packages)) {
    const name = npmName(path);
    if (!name || entry.link) continue;
    const version = entry.version ?? "";
    const purl = npmPurl(name, version);
    purlByPath.set(path, purl);
    rawEntries.push({ path, name, version, purl, entry });
  }
  const resolveDep = (fromPath: string, depName: string): string | null => {
    let dir = fromPath;
    for (;;) {
      const candidate = dir ? `${dir}/node_modules/${depName}` : `node_modules/${depName}`;
      const hit = purlByPath.get(candidate);
      if (hit) return hit;
      if (!dir) return null;
      const idx = dir.lastIndexOf("/node_modules/");
      dir = idx >= 0 ? dir.slice(0, idx) : "";
    }
  };
  const components: Component[] = rawEntries.map(({ path, name, version, purl, entry }) => {
    const depNames = [
      ...Object.keys(entry.dependencies ?? {}),
      ...Object.keys(entry.optionalDependencies ?? {}),
    ];
    const dependsOn = [...new Set(depNames.map((d) => resolveDep(path, d)).filter((x): x is string => x !== null))].sort();
    return {
      name,
      version,
      purl,
      expression: npmExpression(name, version, entry, overlay),
      scope: entry.dev ? "toolchain" : "release",
      integrity: entry.integrity ?? null,
      dependsOn,
    };
  });
  return components.sort((a, b) => (a.purl < b.purl ? -1 : a.purl > b.purl ? 1 : 0));
}

export function readOverlay(path = join(ADMISSION, "npm-licences.json")): Overlay {
  return readJsonIfPresent<Overlay>(path, {});
}

export function loadNpmComponents(root = ROOT): Component[] {
  const lockfile = readFileSync(join(root, "package-lock.json"), "utf8");
  return npmComponents(lockfile, readOverlay(join(root, "admission", "npm-licences.json")));
}

// sha256 over the lockfile, the npm overlay and (for cargo) every workspace manifest.
export function npmInputSha256(root = ROOT): string {
  const lockfile = readFileSync(join(root, "package-lock.json"), "utf8");
  const overlay = readFileSync(join(root, "admission", "npm-licences.json"), "utf8");
  return sha256(`${lockfile}\n${overlay}`);
}

interface MetadataPackage {
  id: string;
  name: string;
  version: string;
  license?: string | null;
  source?: string | null;
  manifest_path?: string;
}

interface DepKind {
  kind?: string | null;
  target?: string | null;
}

interface ResolveNode {
  id: string;
  deps?: { name: string; pkg?: string; dep_kinds?: DepKind[] }[];
}

export interface CargoMetadata {
  packages?: MetadataPackage[];
  resolve?: { nodes?: ResolveNode[] };
  workspace_members?: string[];
}

export function readCargoMetadata(text: string): CargoMetadata {
  let metadata: CargoMetadata;
  try {
    metadata = JSON.parse(text) as CargoMetadata;
  } catch {
    throw new Error("cargo metadata did not return JSON");
  }
  if (!Array.isArray(metadata.workspace_members)) throw new Error("cargo metadata returned no workspace members");
  return metadata;
}

/**
 * Scope per resolved crate id: a crate reached through a `normal` or `build` edge from a
 * workspace member is `release`, one reached only through `dev` edges is `toolchain`.
 * Workspace members themselves are first-party and get no entry.
 */
export function cargoScopeAssignment(metadata: CargoMetadata): Map<string, Scope> {
  const members = new Set(metadata.workspace_members ?? []);
  if (!members.size) throw new Error("cargo metadata returned no workspace members");
  const nodes = new Map((metadata.resolve?.nodes ?? []).map((node) => [node.id, node]));
  const assignment = new Map<string, Scope>();
  // Breadth-first walk over the resolve graph, starting at every workspace member.
  const queue: { id: string; scope: Scope }[] = [...members].map((id) => ({ id, scope: "release" }));
  const seen = new Set<string>();
  while (queue.length) {
    const { id, scope } = queue.shift()!;
    const key = `${id}\u0000${scope}`;
    if (seen.has(key)) continue;
    seen.add(key);
    for (const dep of nodes.get(id)?.deps ?? []) {
      // Missing or empty `dep_kinds` fails closed as `normal` (`release`), never silently `toolchain`.
      const rawKinds = dep.dep_kinds && dep.dep_kinds.length > 0 ? dep.dep_kinds : [{ kind: "normal" }];
      const kinds = rawKinds.map((kind) => kind.kind ?? "normal");
      // A target-filtered edge (`cfg(windows)`) is not in the resolve graph for this platform.
      const release = kinds.includes("normal") || kinds.includes("build");
      const depScope: Scope = scope === "release" && release ? "release" : "toolchain";
      const target = dep.pkg ?? dep.name;
      const previous = assignment.get(target);
      if (previous !== "release") assignment.set(target, depScope);
      queue.push({ id: target, scope: depScope });
    }
  }
  for (const member of members) assignment.delete(member);
  return assignment;
}

export function loadCargoMetadata(root = ROOT): CargoMetadata {
  const output = execFileSync(
    "cargo",
    ["metadata", "--locked", "--format-version", "1", "--filter-platform", "x86_64-unknown-linux-musl"],
    { cwd: root, encoding: "utf8", maxBuffer: 64 * 1024 * 1024, stdio: ["ignore", "pipe", "inherit"] },
  );
  return readCargoMetadata(output);
}

/** Parses `[[package]]` checksums from `Cargo.lock`, keyed by `<name>@<version>`. */
export function parseCargoLockChecksums(lockText: string): Map<string, string> {
  const checksums = new Map<string, string>();
  for (const block of lockText.split(/^\[\[package\]\]\s*$/m).slice(1)) {
    const name = /^name\s*=\s*"([^"]+)"/m.exec(block)?.[1];
    const version = /^version\s*=\s*"([^"]+)"/m.exec(block)?.[1];
    const checksum = /^checksum\s*=\s*"([a-fA-F0-9]{64})"/m.exec(block)?.[1];
    if (name && version && checksum) checksums.set(`${name}@${version}`, checksum.toLowerCase());
  }
  return checksums;
}

export function cargoComponents(metadata: CargoMetadata, checksums?: ReadonlyMap<string, string>): Component[] {
  const assignment = cargoScopeAssignment(metadata);
  const packages = new Map((metadata.packages ?? []).map((item) => [item.id, item]));
  const nodes = new Map((metadata.resolve?.nodes ?? []).map((node) => [node.id, node]));
  const purlOf = (id: string): string | null => {
    const item = packages.get(id);
    return item ? `pkg:cargo/${item.name}@${item.version}` : null;
  };
  const depsOf = (id: string): string[] => {
    const deps = nodes.get(id)?.deps ?? [];
    return [...new Set(deps.map((d) => purlOf(d.pkg ?? d.name)).filter((x): x is string => x !== null))].sort();
  };
  const components: Component[] = [];
  for (const id of metadata.workspace_members ?? []) {
    const item = packages.get(id);
    if (!item) continue;
    const lic = typeof item.license === "string" && item.license.trim().length > 0 ? item.license.trim() : null;
    components.push({
      name: item.name,
      version: item.version,
      purl: `pkg:cargo/${item.name}@${item.version}`,
      expression: lic,
      scope: "release",
      integrity: null,
      firstParty: true,
      dependsOn: depsOf(id),
    });
  }
  for (const [id, scope] of assignment) {
    const item = packages.get(id);
    if (!item) continue;
    const checksum = checksums?.get(`${item.name}@${item.version}`);
    components.push({
      name: item.name,
      version: item.version,
      purl: `pkg:cargo/${item.name}@${item.version}`,
      expression: typeof item.license === "string" && item.license.trim().length > 0 ? item.license.trim() : null,
      scope,
      integrity: checksum ? `sha256:${checksum}` : null,
      dependsOn: depsOf(id),
    });
  }
  return components.sort((a, b) => (a.purl < b.purl ? -1 : a.purl > b.purl ? 1 : 0));
}

export function cargoInputSha256(root = ROOT): string {
  const lock = readFileSync(join(root, "Cargo.lock"), "utf8");
  const rootManifestPath = join(root, "Cargo.toml");
  const rootManifest = existsSync(rootManifestPath) ? [readFileSync(rootManifestPath, "utf8")] : [];
  // Every workspace manifest is an input: promoting a dev-dependency to a dependency leaves
  // Cargo.lock unchanged, so only the manifests can show it.
  return sha256([lock, ...rootManifest, ...cargoManifests(join(root, "crates"))].join("\n"));
}

/** Every `Cargo.toml` under a directory, sorted so the hash does not depend on the walk order. */
function cargoManifests(directory: string): string[] {
  if (!existsSync(directory)) return [];
  const found: string[] = [];
  const walk = (current: string) => {
    for (const entry of readdirSync(current, { withFileTypes: true }).sort((a, b) => (a.name < b.name ? -1 : 1))) {
      const path = join(current, entry.name);
      if (entry.isDirectory()) {
        if (entry.name !== "target" && entry.name !== "node_modules") walk(path);
      } else if (entry.name === "Cargo.toml") found.push(readFileSync(path, "utf8"));
    }
  };
  walk(directory);
  return found;
}

const SRI_ALGORITHMS: Record<string, string> = {
  sha512: "SHA-512",
  sha256: "SHA-256",
  sha1: "SHA-1",
};

/**
 * CycloneDX 1.6 hashes require lowercase hex and the matching algorithm name; accepts both npm
 * base64 SRI strings (sometimes space-separated) and `sha256:<hex>` Cargo.lock checksums.
 */
function sriHashes(integrity: string | null): { alg: string; content: string }[] {
  if (!integrity) return [];
  const first = integrity.trim().split(/\s+/)[0] ?? "";
  const hexMatch = /^(sha512|sha256|sha1):([a-fA-F0-9]+)$/.exec(first);
  if (hexMatch) {
    return [{ alg: SRI_ALGORITHMS[hexMatch[1]!]!, content: hexMatch[2]!.toLowerCase() }];
  }
  const match = /^(sha512|sha256|sha1)-([A-Za-z0-9+/=]+)$/.exec(first);
  if (!match) return [];
  const alg = SRI_ALGORITHMS[match[1]!]!;
  const content = Buffer.from(match[2]!, "base64").toString("hex");
  return content.length > 0 ? [{ alg, content }] : [];
}

/**
 * Minimal CycloneDX 1.6 document: no serialNumber, no timestamp, components sorted by purl.
 * `inputSha256` is recorded as a property so drift in the lockfiles is detectable.
 */
export function renderSbom(components: Component[], options: { generator: "npm" | "cargo"; inputSha256: string }): string {
  const sorted = [...components].sort((a, b) => (a.purl < b.purl ? -1 : a.purl > b.purl ? 1 : 0));
  const document = {
    bomFormat: "CycloneDX",
    metadata: {
      component: { name: `sentbase-${options.generator}-closure`, type: "application" },
      properties: [
        { name: "sentbase:cyclonedxSubset", value: "minimal-1.6" },
        { name: "sentbase:generator", value: options.generator },
        { name: "sentbase:inputSha256", value: options.inputSha256 },
      ],
    },
    specVersion: "1.6",
    version: 1,
    components: sorted.map((component) => ({
      hashes: sriHashes(component.integrity),
      licenses: component.expression ? [{ expression: component.expression }] : [],
      name: component.name,
      properties: [
        ...(component.firstParty ? [{ name: "sentbase:firstParty", value: "true" }] : []),
        { name: "sentbase:scope", value: component.scope },
      ],
      purl: component.purl,
      type: "library",
      version: component.version,
    })),
    dependencies: sorted.map((component) => ({
      ref: component.purl,
      ...(component.dependsOn && component.dependsOn.length > 0 ? { dependsOn: [...new Set(component.dependsOn)].sort() } : {}),
    })),
  };
  return stableJson(document);
}

export function renderNpmSbom(root = ROOT): string {
  return renderSbom(loadNpmComponents(root), {
    generator: "npm",
    inputSha256: npmInputSha256(root),
  });
}

export function renderCargoSbom(root = ROOT): string {
  const lockText = readFileSync(join(root, "Cargo.lock"), "utf8");
  const checksums = parseCargoLockChecksums(lockText);
  return renderSbom(cargoComponents(loadCargoMetadata(root), checksums), {
    generator: "cargo",
    inputSha256: cargoInputSha256(root),
  });
}

// `make sbom-licence-overlay` proposal: read node_modules right after `npm ci`, which verified
// it against the lockfile. A human reviews the proposal and commits it.
export function proposeOverlay(root = ROOT): Overlay {
  const lock = JSON.parse(readFileSync(join(root, "package-lock.json"), "utf8")) as {
    packages?: Record<string, LockEntry>;
  };
  const existing = readOverlay(join(root, "admission", "npm-licences.json"));
  const proposal: Overlay = {};
  for (const [path, entry] of Object.entries(lock.packages ?? {})) {
    if ((typeof entry.license === "string" && entry.license.trim().length > 0) || entry.link || !entry.version || !entry.integrity) continue;
    const manifest = join(root, path, "package.json");
    if (!existsSync(manifest)) continue;
    const declared = JSON.parse(readFileSync(manifest, "utf8")) as { license?: string };
    if (!declared.license) continue;
    const name = JSON.parse(readFileSync(join(root, path, "package.json"), "utf8")) as { name?: string };
    const key = `${name.name ?? npmName(path) ?? path}@${entry.version}`;
    if (existing[key]?.integrity === entry.integrity) continue;
    proposal[key] = {
      integrity: entry.integrity,
      expression: declared.license,
      evidence: "package.json#license of the tarball with this integrity",
    };
  }
  return proposal;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  if (process.argv.includes("--overlay")) {
    process.stdout.write(stableJson(proposeOverlay()));
  } else {
    mkdirSync(join(ADMISSION, "sbom"), { recursive: true });
    writeFileSync(join(ADMISSION, "sbom", "npm.cdx.json"), renderNpmSbom());
    writeFileSync(join(ADMISSION, "sbom", "cargo.cdx.json"), renderCargoSbom());
  }
}
