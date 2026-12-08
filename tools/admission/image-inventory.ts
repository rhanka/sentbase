// Admission inventory over a flattened Docker export (DESIGN-LOT-0.2.r2 §3.3, §5.2).
// Built on the visitor argument of `tools/cnpg-lab/tar.ts`: nothing from the image is executed.

import { createHash } from "node:crypto";
import type { Readable } from "node:stream";
import { posix } from "node:path";
import { MAX_BUFFER, MAX_DATABASE, scanTar, TarLimitError, type TarEntry, type TarOptions } from "../cnpg-lab/tar.js";

export interface IndexEntry {
  type: "file" | "hardlink" | "symlink" | "directory" | "other";
  mode: string;
  size: number;
  linkname: string;
}

export interface BinaryFact {
  resolved: string;
  type: "file";
  mode: string;
  size: number;
  sha256: string;
}

export interface PackageFact {
  origin: "dpkg" | "apk" | "spdx";
  name: string;
  version: string;
  licences: string[];
  licenceSource: "apk-L" | "dep5" | "prose" | "spdx" | "none";
  families: string[];
}

export interface OversizedEntryFact {
  path: string;
  size: number;
  limit: number;
}

export const SCANNER_VERSION = 2;

// Justified per-category buffer caps:
// - package databases (`dpkg/status`, `status.d/*`, `apk/db/installed`): 32 MiB (`MAX_DATABASE`);
// - Debian copyright files (`/usr/share/doc/<pkg>/copyright`): 8 MiB (real packages such as
//   `libboost-serialization1.74.0` in `postgis:16-3.4` reach 2.05 MiB);
// - dpkg `.list` ownership files: 4 MiB;
// - small metadata / licence files (`/etc/os-release`, `/usr/share/common-licenses/*`): 1 MiB (`MAX_BUFFER`).
export const MAX_DATABASE_BYTES = MAX_DATABASE;
export const MAX_COPYRIGHT_BYTES = 8 * 1024 * 1024;
export const MAX_INFO_LIST_BYTES = 4 * 1024 * 1024;
export const MAX_METADATA_BYTES = MAX_BUFFER;
// Aggregate cap over all buffered bodies: past this budget further candidates degrade to
// `oversizedEntries` (blocked) instead of exhausting scanner memory.
export const MAX_TOTAL_BUFFERED_BYTES = 256 * 1024 * 1024;

export interface Inventory {
  index: Record<string, IndexEntry>;
  /** Declared paths, and the regular file each one resolves to (through links) or null. */
  binaries: Record<string, BinaryFact | undefined>;
  resolved: Record<string, string | null>;
  inventoryBinaries: Record<string, string[]>;
  /** Regular executable files not owned by any dpkg `.list` or apk database entry. */
  unpackagedExecutables: string[];
  /** Buffered or tar-limited entries that exceeded their cap and could not be inspected (fail closed). */
  oversizedEntries: OversizedEntryFact[];
  /** True when a `TarLimitError` cut the archive scan short; facts then describe a prefix only. */
  truncated: boolean;
  bodies: Map<string, string>;
  postgres: {
    major: number | null;
    serverPackage: { name: string; version: string; ownsServer: boolean } | null;
    clientPackage: { name: string; version: string; owns: string[] } | null;
  };
  python: {
    interpreters: string[];
    libraries: string[];
    packages: string[];
    markers: string[];
    shebangs: string[];
  };
  osRelease: { id: string | null; versionId: string | null };
  packages: PackageFact[];
}

export interface InventoryOptions {
  requiredBinaries: string[];
  serverBinary: string;
  /** Additional operand server binary templates when scanning across multiple operands. */
  serverBinaries?: string[];
  inventoryBinaries: string[];
  /** `policy.commonLicenceFamilies`: maps a `/usr/share/common-licenses/<name>` reference to a family. */
  commonLicenceFamilies?: Record<string, string>;
  /** Optional low-level `scanTar` entry/archive byte caps (for tests). */
  tarLimits?: TarOptions["limits"];
  /** Optional aggregate buffered-bytes budget override (for tests; default 256 MiB). */
  maxTotalBufferedBytes?: number;
}

const PYTHON_INTERPRETER = /^(?:python(?:[23](?:\.\d+)?[a-z]?)?|pypy[0-9.]*|micropython[0-9.]*)$/;
const LIBPYTHON = /^libpython.*\.(?:so(?:\.[\d.]+)?|a)$/;
const PYTHON_PACKAGE = /^(?:python[23]?(?:[.-]|$)|libpython|py3-|pypy)/;
const PYTHON_MARKER = /(?:\.pyc|\.pyo)$|(?:^|\/)__pycache__\/|(?:^|\/)pyvenv\.cfg$|(?:^|\/)site-packages\/|(?:^|\/)dist-packages\//;
const SHEBANG = /^#!.*\b(?:python|pypy)/;
const MAX_LINK_DEPTH = 16;

// A declared path carries the operand major as `$1`; it is expanded from the package database
// (or the operand tag) before the path is resolved.
function expandDeclared(declared: string, major: number | null): string {
  return major === null ? declared : declared.replaceAll("$1", String(major));
}

function modeString(mode: number): string {
  return (mode & 0o7777).toString(8).padStart(4, "0");
}

/**
 * Resolves a path through symlinks and hardlinks to the final regular file.
 * Relative targets are read from the link's directory; an absolute target from the image root.
 * A dangling link, a target outside the root, a cycle or a depth above 16 resolves to null.
 */
function resolvePath(index: Record<string, IndexEntry>, path: string): string | null {
  let current = path;
  for (let depth = 0; depth < MAX_LINK_DEPTH; depth += 1) {
    const entry = index[current];
    if (!entry) return null;
    if (entry.type === "file") return current;
    if (entry.linkname.includes("\0")) return null;
    if (entry.type === "hardlink") {
      // A tar hardlink names its target from the archive root, with or without a leading slash.
      const joined = linkTarget("/", entry.linkname.replace(/^\/+/, ""));
      if (joined === null) return null;
      current = joined;
      continue;
    }
    if (entry.type === "symlink") {
      const joined = linkTarget(current, entry.linkname);
      if (joined === null) return null;
      current = joined;
      continue;
    }
    return null;
  }
  return null;
}

/**
 * Absolute image path a link points at, or null when it leaves the image root. `posix.normalize`
 * clamps `..` above the root instead of reporting it, so the escape is detected on the relative
 * path before the leading slash is added.
 */
function linkTarget(current: string, linkname: string): string | null {
  if (linkname.startsWith("/")) return posix.normalize(linkname);
  const joined = posix.normalize(posix.join(posix.dirname(current).slice(1), linkname));
  return joined === ".." || joined.startsWith("../") ? null : `/${joined.replace(/^\.\/?/, "")}`;
}

function parseOsRelease(text: string): { id: string | null; versionId: string | null } {
  const read = (key: string) => {
    const match = new RegExp(`^${key}=(.*)$`, "m").exec(text);
    return match ? match[1]!.trim().replace(/^["']|["']$/g, "") : null;
  };
  return { id: read("ID"), versionId: read("VERSION_ID") };
}

function isDep5(text: string): boolean {
  return /^Format:[ \t]*\S/m.test(text.split(/\r?\n\r?\n/)[0] ?? "");
}

/**
 * The licence expressions a DEP-5 copyright states, parsed paragraph by paragraph and deduplicated
 * in first-seen order. Every `Files:` paragraph must carry a `License:` field with a non-empty
 * first line; a missing or inline-only `License:` emits `NOASSERTION` so the package fails closed
 * as `licence-unknown` in addition to any recognised refusal.
 */
function dep5Licences(text: string): string[] {
  const expressions: string[] = [];
  for (const stanza of text.split(/\r?\n[ \t]*\r?\n/)) {
    if (!stanza.trim()) continue;
    const hasFiles = /^Files:[ \t]*\S/m.test(stanza);
    const matches = [...stanza.matchAll(/^License:[ \t]*(.*)$/gm)];
    if (hasFiles && matches.length === 0) {
      expressions.push("NOASSERTION");
      continue;
    }
    for (const match of matches) {
      const expression = match[1]!.trim().replace(/\s+/g, " ");
      expressions.push(expression || "NOASSERTION");
    }
  }
  // The caller joins the entries with AND: several stanzas of one copyright are the licences of
  // the same package, so they hold together.
  return [...new Set(expressions)];
}

// The licence references a prose copyright file names.
function proseReferences(text: string): string[] {
  const references = new Set<string>();
  for (const match of text.matchAll(/\/usr\/share\/common-licenses\/([\w.+-]+)/g)) references.add(match[1]!);
  return [...references].sort();
}

// A reference maps to a family only: the path never states a version clause.
function proseFamilies(references: string[], table: Record<string, string>): string[] {
  const families = new Set<string>();
  for (const name of references) {
    const family = commonLicenceFamily(name, table);
    if (family) families.add(family);
  }
  return [...families].sort();
}

// Maps `/usr/share/common-licenses/<name>` to a family only: a path never states a version clause.
function commonLicenceFamily(name: string, table: Record<string, string>): string | null {
  const exact = table[name];
  if (exact) return exact;
  const prefix = Object.keys(table)
    .filter((key) => name.startsWith(`${key}.`) || name.startsWith(`${key}-`))
    .sort((a, b) => b.length - a.length)[0];
  return prefix ? table[prefix]! : null;
}

interface DbPackage {
  name: string;
  version: string;
  apkLicence: string | null;
}

// A dpkg Status line carries three words: `<desired> <error> <state>`. Any package whose third
// word is `installed` (including `hold ok installed`, `unknown ok installed`) is physically on
// disk; stanzas with no Status (e.g. distroless `status.d` fragments) are enumerated too so licence
// evaluation fails closed on them rather than silently omitting them.
function dpkgStanzaInstalled(status: string | undefined): boolean {
  if (!status) return true;
  const words = status.trim().split(/\s+/);
  return words[2] === "installed";
}

function parseStatus(body: string, origin: "dpkg" | "apk"): DbPackage[] {
  const packages: DbPackage[] = [];
  for (const stanza of body.split(/\r?\n\r?\n/)) {
    const fields = Object.fromEntries([...stanza.matchAll(/^([\w-]+):[ \t]*(.*)$/gm)].map((m) => [m[1]!, m[2]!.trim()]));
    if (origin === "dpkg" && !dpkgStanzaInstalled(fields.Status)) continue;
    const name = origin === "dpkg" ? fields.Package : fields.P;
    const version = origin === "dpkg" ? fields.Version : fields.V;
    if (name && version) packages.push({ name, version, apkLicence: origin === "apk" ? fields.L ?? null : null });
  }
  return packages;
}

function parseApkOwnedFiles(body: string): string[] {
  const owned: string[] = [];
  for (const stanza of body.split(/\r?\n\r?\n/)) {
    let dir = "";
    for (const line of stanza.split(/\r?\n/)) {
      if (line.startsWith("F:")) dir = line.slice(2).replace(/^\/+|\/+$/g, "");
      else if (line.startsWith("R:")) {
        const name = line.slice(2).trim();
        if (name) owned.push(dir ? `/${dir}/${name}` : `/${name}`);
      }
    }
  }
  return owned;
}

const DPKG_STATUS = "/var/lib/dpkg/status";
const DPKG_STATUS_D = /^\/var\/lib\/dpkg\/status\.d\/([^/]+)$/;
const DPKG_INFO_LIST = /^\/var\/lib\/dpkg\/info\/[^/]+\.list$/;
const APK_DATABASES = ["/lib/apk/db/installed", "/usr/lib/apk/db/installed"];
const COPYRIGHT = /^\/usr\/share\/doc\/([^/]+)\/copyright$/;
// The licence texts a copyright may be, or point at.
const LICENCE_FILES = /^(?:\/usr\/share\/common-licenses\/[^/]+|\/usr\/share\/licenses\/.+)$/;

function isDpkgStatusD(path: string): boolean {
  return DPKG_STATUS_D.test(path) && !path.endsWith(".md5sums");
}

function bufferCapFor(path: string): number | null {
  if (path === DPKG_STATUS || isDpkgStatusD(path) || APK_DATABASES.includes(path)) return MAX_DATABASE_BYTES;
  if (COPYRIGHT.test(path)) return MAX_COPYRIGHT_BYTES;
  if (DPKG_INFO_LIST.test(path)) return MAX_INFO_LIST_BYTES;
  if (path === "/etc/os-release" || path === "/usr/lib/os-release" || LICENCE_FILES.test(path)) return MAX_METADATA_BYTES;
  return null;
}

/**
 * Reads a flattened image export once and returns the facts of §3.3.
 * `major` comes from the operand tag when the caller resolved a tag; otherwise it is read from
 * the package database.
 */
export async function buildImageInventory(
  input: Readable,
  options: Partial<InventoryOptions> = {},
): Promise<Inventory> {
  const index: Record<string, IndexEntry> = {};
  const required = options.requiredBinaries ?? [];
  const inventoryNames = options.inventoryBinaries ?? [];
  const serverDeclaredList = [
    ...new Set([
      ...(options.serverBinaries ?? []),
      ...(options.serverBinary ? [options.serverBinary] : []),
    ]),
  ];
  const wantedNames = new Set<string>(
    [
      ...required.map((path) => posix.basename(path)),
      ...serverDeclaredList.map((path) => posix.basename(path)),
      ...inventoryNames,
      "postgres",
    ],
  );
  const bodies = new Map<string, string>();
  const hashes = new Map<string, string>();
  const heads = new Map<string, string>();
  const oversizedMap = new Map<string, OversizedEntryFact>();
  let bufferedBytes = 0;
  const totalBudget = options.maxTotalBufferedBytes ?? MAX_TOTAL_BUFFERED_BYTES;
  let oversizedSkip = false;

  // Head, buffer and hash results are attached to the entry the visitor last announced.
  let pendingPath: string | null = null;
  const visitor = {
    visit(
      entry: TarEntry,
    ): { skip?: boolean; head?: boolean; buffer?: boolean; maxBufferBytes?: number; hash?: boolean } {
      pendingPath = entry.path;
      oversizedSkip = false;
      const type: IndexEntry["type"] =
        ["0", "\0", "7"].includes(entry.type)
          ? "file"
          : entry.type === "1"
            ? "hardlink"
            : entry.type === "2"
              ? "symlink"
              : entry.type === "5"
                ? "directory"
                : "other";
      index[entry.path] = { type, mode: modeString(entry.mode), size: entry.size, linkname: entry.linkname };
      const isRegular = type === "file";
      const bufferCap = isRegular ? bufferCapFor(entry.path) : null;
      let wantsBuffer = false;
      if (bufferCap !== null) {
        if (entry.size > bufferCap) {
          // Never crash the scan and never silently skip: record the oversized entry so verdicts fail closed.
          oversizedMap.set(entry.path, { path: entry.path, size: entry.size, limit: bufferCap });
          bodies.delete(entry.path);
          oversizedSkip = true;
        } else if (bufferedBytes + entry.size > totalBudget) {
          // Aggregate bound: degrade further buffered candidates to oversized instead of
          // exhausting scanner memory; the outcome stays blocked via `oversized-entry`.
          oversizedMap.set(entry.path, { path: entry.path, size: entry.size, limit: totalBudget });
          bodies.delete(entry.path);
          oversizedSkip = true;
        } else {
          wantsBuffer = true;
          bufferedBytes += entry.size;
          oversizedMap.delete(entry.path);
        }
      }
      const needsHead = isRegular && (entry.mode & 0o111) !== 0 && entry.size > 0;
      // Every executable regular file is hashed (streaming sha256, O(1) memory): a required binary
      // may symlink to a target under `/usr/share/...` or `/usr/libexec/...`, and an empty hash
      // must never slip past operand checks.
      const name = posix.basename(entry.path);
      const executable = (entry.mode & 0o111) !== 0 && entry.size > 0;
      const needsHash = isRegular && (wantedNames.has(name) || serverDeclaredList.includes(entry.path) || executable);
      return {
        ...(oversizedSkip ? { skip: true } : {}),
        head: needsHead,
        buffer: wantsBuffer,
        ...(wantsBuffer ? { maxBufferBytes: bufferCap! } : {}),
        hash: needsHash,
      };
    },
    data(chunk: { kind: "head" | "buffer" | "hash"; bytes?: Buffer; text?: string; hex?: string }) {
      if (!pendingPath) return;
      if (chunk.kind === "buffer" && chunk.text !== undefined) bodies.set(pendingPath, chunk.text);
      else if (chunk.kind === "head" && chunk.bytes) heads.set(pendingPath, chunk.bytes.toString("utf8"));
      else if (chunk.kind === "hash" && chunk.hex) hashes.set(pendingPath, chunk.hex);
    },
  };

  let truncated = false;
  try {
    await scanTar(input, visitor, options.tarLimits ? { limits: options.tarLimits } : {});
  } catch (error) {
    if (!(error instanceof TarLimitError)) throw error;
    oversizedMap.set(error.path, { path: error.path, size: error.size, limit: error.limit });
    truncated = true;
    // Drain the remaining stream so an upstream `docker export` pipe exits cleanly instead of SIGPIPE.
    for await (const _chunk of input) {
      // discard remaining bytes after limit error
    }
  }

  // Postgres major and package ownership come from the package databases.
  const dpkgPackages: DbPackage[] = [];
  for (const [path, body] of bodies) {
    if (path === DPKG_STATUS || isDpkgStatusD(path)) dpkgPackages.push(...parseStatus(body, "dpkg"));
  }
  const apkPackages: DbPackage[] = [];
  for (const path of APK_DATABASES) {
    const body = bodies.get(path);
    if (body) apkPackages.push(...parseStatus(body, "apk"));
  }
  const serverPackage = dpkgPackages.find((pkg) => /^postgresql-\d+$/.test(pkg.name)) ?? null;
  const clientPackage = dpkgPackages.find((pkg) => /^postgresql-client-\d+$/.test(pkg.name)) ?? null;
  const major = serverPackage ? Number(/\d+$/.exec(serverPackage.name)![0]) : null;

  const expand = (declared: string) => expandDeclared(declared, major);

  const listOwns = (clientName: string): string[] => {
    const body = bodies.get(`/var/lib/dpkg/info/${clientName}.list`) ?? "";
    return body
      .split("\n")
      .map((line) => line.trim())
      .filter(Boolean);
  };
  const clientOwns = clientPackage ? listOwns(clientPackage.name) : [];
  const serverOwns = serverPackage ? listOwns(serverPackage.name) : [];

  const resolved: Record<string, string | null> = {};
  const binaries: Record<string, BinaryFact | undefined> = {};
  const serverPaths = serverDeclaredList.map((raw) => expand(raw));
  for (const path of [...new Set([...required.map((raw) => expand(raw)), ...serverPaths])]) {
    const target = resolvePath(index, path);
    resolved[path] = target;
    if (!target) continue;
    const entry = index[target]!;
    binaries[path] = {
      resolved: target,
      type: "file",
      mode: entry.mode,
      size: entry.size,
      sha256: hashes.get(target) ?? "",
    };
  }

  const inventoryBinaries: Record<string, string[]> = {};
  for (const name of inventoryNames) {
    inventoryBinaries[name] = Object.keys(index)
      .filter((path) => index[path]!.type === "file" && posix.basename(path) === name)
      .filter((path) => (parseInt(index[path]!.mode, 8) & 0o111) !== 0)
      .sort();
  }

  // Python evidence: each category is kept separately so the report says why.
  const python = { interpreters: [], libraries: [], packages: [], markers: [], shebangs: [] } as Inventory["python"];
  for (const path of Object.keys(index)) {
    const name = posix.basename(path);
    // Interpreters and shared libraries may be links (Alpine links `python3`, Debian links
    // `/usr/libexec/platform-python`): resolve first, then read the mode of the real file.
    const target = resolvePath(index, path);
    const resolvedName = target === null ? name : posix.basename(target);
    const executable =
      target !== null && (parseInt(index[target]!.mode, 8) & 0o111) !== 0 && index[target]!.size > 0;
    if (executable && (PYTHON_INTERPRETER.test(name) || PYTHON_INTERPRETER.test(resolvedName))) {
      python.interpreters.push(target!);
    }
    if (target !== null && (LIBPYTHON.test(name) || LIBPYTHON.test(resolvedName))) python.libraries.push(target);
    if (PYTHON_MARKER.test(path)) python.markers.push(path);
  }
  for (const pkg of dpkgPackages) if (PYTHON_PACKAGE.test(pkg.name)) python.packages.push(`dpkg:${pkg.name}`);
  for (const pkg of apkPackages) if (PYTHON_PACKAGE.test(pkg.name)) python.packages.push(`apk:${pkg.name}`);
  for (const [path, head] of heads) if (SHEBANG.test(head)) python.shebangs.push(path);
  for (const key of Object.keys(python) as (keyof Inventory["python"])[]) {
    python[key] = [...new Set(python[key])].sort();
  }

  const packages = packageFacts(dpkgPackages, apkPackages, bodies, index, options.commonLicenceFamilies ?? {});

  // Every path owned by a dpkg `.list` file or apk database stanza (plus its resolved target, to
  // handle `/bin -> /usr/bin` merges without hiding copied application binaries).
  const ownedPaths = new Set<string>();
  const addOwned = (raw: string) => {
    const normalized = raw.startsWith("/") ? posix.normalize(raw) : `/${posix.normalize(raw)}`;
    ownedPaths.add(normalized);
    const resolvedOwned = resolvePath(index, normalized);
    if (resolvedOwned) ownedPaths.add(resolvedOwned);
  };
  for (const [path, body] of bodies) {
    if (DPKG_INFO_LIST.test(path)) {
      for (const line of body.split(/\r?\n/)) {
        const trimmed = line.trim();
        if (trimmed) addOwned(trimmed);
      }
    } else if (APK_DATABASES.includes(path)) {
      for (const owned of parseApkOwnedFiles(body)) addOwned(owned);
    }
  }
  const unpackagedExecutables = Object.keys(index)
    .filter((path) => {
      const entry = index[path]!;
      return entry.type === "file" && entry.size > 0 && (parseInt(entry.mode, 8) & 0o111) !== 0 && !ownedPaths.has(path);
    })
    .sort();

  const oversizedEntries = [...oversizedMap.values()].sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));

  return {
    index,
    binaries,
    resolved,
    inventoryBinaries,
    unpackagedExecutables,
    oversizedEntries,
    truncated,
    bodies,
    postgres: {
      major,
      serverPackage: serverPackage
        ? {
            name: serverPackage.name,
            version: serverPackage.version,
            ownsServer: serverPaths.some((path) => serverOwns.includes(path)),
          }
        : null,
      clientPackage: clientPackage
        ? {
            name: clientPackage.name,
            version: clientPackage.version,
            owns: required.map((raw) => expand(raw)).filter((path) => clientOwns.includes(path)),
          }
        : null,
    },
    python,
    osRelease: parseOsRelease(bodies.get("/etc/os-release") ?? bodies.get("/usr/lib/os-release") ?? ""),
    packages,
  };
}

function packageFacts(
  dpkgPackages: DbPackage[],
  apkPackages: DbPackage[],
  bodies: Map<string, string>,
  index: Record<string, IndexEntry>,
  commonLicenceFamilies: Record<string, string>,
): PackageFact[] {
  const facts: PackageFact[] = [];
  for (const pkg of dpkgPackages) {
    // The doc directory may be a symlink to another package's directory (Debian does this for
    // identical copyright files): follow it, then read the copyright file it points at.
    const docDir = `/usr/share/doc/${pkg.name}`;
    const dirEntry = index[docDir];
    const resolvedDir = dirEntry?.type === "symlink" ? linkTarget(docDir, dirEntry.linkname) : docDir;
    const copyrightPath = resolvedDir ? `${resolvedDir}/copyright` : null;
    // A copyright may itself be a symlink (Debian points some packages at a licence text), so the
    // body is read from the resolved file, falling back to the link path.
    const target = copyrightPath ? resolvePath(index, copyrightPath) ?? (bodies.has(copyrightPath) ? copyrightPath : null) : null;
    const body = (target ? bodies.get(target) : undefined) ?? (copyrightPath ? bodies.get(copyrightPath) : undefined);
    if (!body) {
      facts.push({ origin: "dpkg", name: pkg.name, version: pkg.version, licences: [], licenceSource: "none", families: [] });
    } else if (isDep5(body)) {
      // A DEP-5 file that states no `License:` field says nothing: it is `none`, which verdicts
      // refuse, never an empty list that could read as "no licence to check".
      const licences = dep5Licences(body);
      facts.push({
        origin: "dpkg",
        name: pkg.name,
        version: pkg.version,
        licences,
        licenceSource: licences.length === 0 ? "none" : "dep5",
        families: [],
      });
    } else {
      const references = proseReferences(body);
      facts.push({
        origin: "dpkg",
        name: pkg.name,
        version: pkg.version,
        licences: references,
        licenceSource: "prose",
        families: proseFamilies(references, commonLicenceFamilies),
      });
    }
  }
  for (const pkg of apkPackages) {
    facts.push({
      origin: "apk",
      name: pkg.name,
      version: pkg.version,
      licences: pkg.apkLicence ? [pkg.apkLicence] : [],
      licenceSource: pkg.apkLicence ? "apk-L" : "none",
      families: [],
    });
  }
  return facts.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
}

/**
 * Executables matching `predicate` on basename, resolved through links to an executable regular
 * file (never counting a dangling symlink or a non-executable target).
 */
function resolvedExecutables(index: Record<string, IndexEntry>, predicate: (name: string) => boolean): string[] {
  const found = new Set<string>();
  for (const path of Object.keys(index)) {
    const name = posix.basename(path);
    const target = resolvePath(index, path);
    if (target === null) continue;
    const entry = index[target]!;
    if ((parseInt(entry.mode, 8) & 0o111) === 0 || entry.size === 0) continue;
    if (predicate(name) || predicate(posix.basename(target))) found.add(target);
  }
  return [...found].sort();
}

/**
 * The shells of the image, resolved through their links: `/bin/sh -> busybox` is the Alpine case and
 * a hardlinked `dash` the Debian one, so a link that resolves to a real shell counts.
 */
function shells(index: Record<string, IndexEntry>): string[] {
  const found = new Set<string>();
  for (const path of Object.keys(index)) {
    if (!/^(sh|ash|bash|dash|zsh|ksh)$/.test(posix.basename(path))) continue;
    const target = resolvePath(index, path);
    if (target !== null) found.add(target);
  }
  return [...found].sort();
}

export interface EvidenceInput {
  pinnedDigest: string;
  platformManifestDigest: string;
  diffIds: string[];
  labels: Record<string, string>;
  env: Record<string, string>;
}

/**
 * The committed evidence object of §3.3: intrinsic facts only, no timestamp, no base computation
 * (matched-layers base detection runs in verdicts.ts across all evidence files).
 */
export function inventoryEvidence(inventory: Inventory, input: EvidenceInput) {
  return {
    pinnedDigest: input.pinnedDigest,
    platform: "linux/amd64",
    platformManifestDigest: input.platformManifestDigest,
    config: { diffIds: input.diffIds, labels: input.labels, env: input.env },
    osRelease: inventory.osRelease,
    python: inventory.python,
    barman: resolvedExecutables(inventory.index, (name) => name === "barman"),
    barmanCloud: resolvedExecutables(inventory.index, (name) => name.startsWith("barman-cloud-")),
    walG: resolvedExecutables(inventory.index, (name) => name === "wal-g"),
    shell: shells(inventory.index),
    binaries: inventory.binaries,
    inventoryBinaries: inventory.inventoryBinaries,
    unpackagedExecutables: inventory.unpackagedExecutables,
    oversizedEntries: inventory.oversizedEntries,
    truncated: inventory.truncated,
    postgres: inventory.postgres,
    packages: inventory.packages,
    upstreamSbom: { present: false, sha256: null, predicateType: null, packageCount: 0, applicationPackageCount: 0 },
    fileBytes: Object.values(inventory.index).reduce((total, entry) => total + entry.size, 0),
    scanner: { version: SCANNER_VERSION },
  };
}

// common-licence family table shipped in the policy; kept here as a default for the scanner only.
export function familyOfLicence(name: string, table: Record<string, string>): string | null {
  return commonLicenceFamily(name, table);
}

export function sha256Hex(value: string | Buffer): string {
  return createHash("sha256").update(value).digest("hex");
}
