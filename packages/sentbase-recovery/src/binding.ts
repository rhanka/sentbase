import { createHash, timingSafeEqual } from "node:crypto";
import { accessSync, constants, createReadStream, existsSync, lstatSync, readFileSync, realpathSync, statSync } from "node:fs";
import { isAbsolute, join, normalize, sep } from "node:path";

/**
 * Execution binding of the recovery runner (design §2, §8; branches `feat/recovery-binary-binding` and
 * `feat/recovery-runner-image`).
 *
 * The runner spawns `s5cmd` and `kubectl` as child processes. Resolving them by name on `PATH` proves only
 * that *some* file with that name is executable, never that it is the bytes the admission register admitted.
 * A `BinaryBinding` closes that gap: before every execution it hashes the file it is about to run and compares
 * the digest with the pin for the running platform. A mismatch, a missing pin or a file that cannot be read all
 * refuse the run, and the message names the binary, the resolved path and both digests.
 *
 * Two modes, and only two (`MODE_ENV`, `--lab`; BRANCH.md "Two modes, and only two"):
 *
 * - `image` (default, and the only mode inside the sentbase runner image) reads its pins *only* from the
 *   manifest the image baked at `RUNNER_IMAGE_MANIFEST`, requires that manifest to name exactly `s5cmd` and
 *   `kubectl` with canonical absolute paths for the running platform, and refuses everything else. Config pins,
 *   the cwd-relative register and `PATH` are not a weaker source — they are not a source.
 * - `lab` is explicit and is the only mode that honours a config pin, a register file and the `docker` client
 *   baseline.
 *
 * Immutability (image mode only, `assertImmutable`): hashing a pathname and executing it afterwards does not
 * bind the bytes, because the file — or a directory above it — could be replaced in between. Image mode
 * therefore requires storage the running user cannot modify: a non-root uid, a binary and every parent
 * directory owned by uid 0 and not writable by group, other or the running uid, on a read-only mount. Then the
 * bytes that were hashed are the bytes the kernel execs, because nothing the runner can do changes them. Lab
 * mode keeps the hash-before-spawn check and states that the guarantee does not hold there.
 *
 * Nothing here downloads, copies or writes: the binding hashes what the image (or the lab) already put on
 * disk. Where the bytes come from is an image question, not a runner question.
 */

/** The one binary mode, or the other one: `image` is the production contract, `lab` the explicit dev mode. */
export type BinaryMode = "image" | "lab";

/** The environment variable that selects the mode when no command-line flag does (`--lab`). */
export const MODE_ENV = "SENTBASE_RECOVERY_MODE";

/**
 * The baked production marker of the runner image: a root-owned, read-only file the image installs beside the
 * manifest. Its presence is what makes the packaged CLI a production CLI, so no argv flag or environment
 * variable a tenant controls can select `lab` inside it. A checkout has no such file, which is exactly where
 * `lab` remains available.
 */
export const RUNNER_IMAGE_PRODUCTION_MARKER = "/usr/local/lib/sentbase-recovery/production.json";

/** How a caller (a test) supplies the baked-marker check; production reads the real filesystem. */
export interface ProductionMarkerOptions {
  /** The marker path to look for; defaults to `RUNNER_IMAGE_PRODUCTION_MARKER`. */
  productionMarkerPath?: string;
  /** Whether the marker is present at a path; defaults to a filesystem existence check. */
  productionMarkerPresent?: (path: string) => boolean;
}

/** True when the baked production marker is present: this process runs in the packaged runner image. */
export function productionMarkerPresent(path: string = RUNNER_IMAGE_PRODUCTION_MARKER): boolean {
  return existsSync(path);
}

/**
 * The mode of this process. `--lab` and `SENTBASE_RECOVERY_MODE=lab` both select `lab`; an unknown value is an
 * error rather than a fallback, and a flag that contradicts the environment is an error rather than a guess.
 * An absent value is `image`, so a runner that nobody configured gets the strict contract.
 *
 * Under the baked production marker an explicit `lab` selection is a terminal integrity refusal, never a
 * downgrade: the packaged image cannot be talked into the weaker contract by its own invocation.
 */
export function parseMode(
  argv: readonly string[],
  env: NodeJS.ProcessEnv,
  marker: ProductionMarkerOptions = {},
): BinaryMode {
  const flag = argv.includes("--lab");
  const raw = env[MODE_ENV];
  const fromEnv = raw === undefined || raw === "" ? null : raw;
  if (fromEnv !== null && fromEnv !== "image" && fromEnv !== "lab") {
    throw new BinaryBindingError(`binary mode refused: ${MODE_ENV}=${fromEnv} is neither image nor lab`);
  }
  if (flag && fromEnv === "image") {
    throw new BinaryBindingError(`binary mode refused: --lab contradicts ${MODE_ENV}=image`);
  }
  const selected: BinaryMode = flag || fromEnv === "lab" ? "lab" : "image";
  const markerPath = marker.productionMarkerPath ?? RUNNER_IMAGE_PRODUCTION_MARKER;
  const present = marker.productionMarkerPresent ?? productionMarkerPresent;
  if (selected === "lab" && present(markerPath)) {
    throw new BinaryBindingError(
      `binary mode refused: lab mode is not available in the sentbase runner image, whose baked production marker at ${markerPath} fixes image mode`,
      "integrity",
    );
  }
  return selected;
}

/** The digest of one file, as the binding reports it. */
export interface FileDigest {
  sha256: string;
  bytes: number;
}

/** One entry of `tools/admission/binaries.json`, reduced to what the binding needs. */
export interface RegistryEntry {
  id: string;
  /** Digest of the release artefact the register scanned; an archive's digest for an archive. */
  sha256: string;
  /** The same digest when the artefact is the executable itself, `null` when it is an archive. */
  executableSha256: string | null;
  scope: string;
  url: string;
}

export interface BinaryRegistry {
  platform: string;
  entries: RegistryEntry[];
}

/** An absent register: every binary then needs its own configured digest. */
export const NO_REGISTRY: BinaryRegistry = { platform: "", entries: [] };

export class BindingRegistryError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "BindingRegistryError";
  }
}

/**
 * What kind of refusal this is. `integrity` is the one that must never be retried: the bytes on disk are not
 * the bytes that were admitted, so a later attempt either runs them or reports the same thing again. `config`
 * is the rest — no pin, no manifest, a mode that does not know itself — and a caller may treat it as a
 * precondition of its own.
 */
export type BindingErrorKind = "integrity" | "config";

export class BinaryBindingError extends Error {
  readonly kind: BindingErrorKind;
  constructor(message: string, kind: BindingErrorKind = "config") {
    super(message);
    this.name = "BinaryBindingError";
    this.kind = kind;
  }
}

/**
 * True for a binding refusal that is about the file itself, which no retry can repair. This is the one shared
 * predicate every phase checks before it may downgrade an error to a warning, a degraded target or an
 * availability finding: an integrity refusal is terminal everywhere.
 */
export function isIntegrityRefusal(error: unknown): boolean {
  return error instanceof BinaryBindingError && error.kind === "integrity";
}

/** The same predicate under its earlier name, kept for callers that already import it. */
export const isIntegrityFailure = isIntegrityRefusal;

/**
 * The `docker` transport is the lab baseline: the client is found on `PATH` and pinned by the digest found
 * there, which is not an admission provenance. Image mode therefore refuses it with an integrity-kind error
 * before anything spawns; only `lab` mode may use it.
 */
export function assertDockerTransportAllowed(mode: BinaryMode, transport: string): void {
  if (mode === "image" && transport === "docker") {
    throw new BinaryBindingError(
      "binary binding refused: the docker transport is refused in image mode, because its client would run unbound; only lab mode may use the docker transport",
      "integrity",
    );
  }
}

const HEX64 = /^[0-9a-f]{64}$/;
/** A release artefact that is not the executable itself: its digest covers the wrapper, not the bytes run. */
const ARCHIVE_URL = /\.(?:tar|tar\.gz|tgz|tar\.xz|txz|tar\.bz2|zip|gz|xz|bz2)$/i;

/** `process.platform` plus `process.arch` as the register writes it (`linux/amd64`, `linux/arm64`). */
export function runningPlatform(): string {
  const arch = process.arch === "x64" ? "amd64" : process.arch;
  return `${process.platform}/${arch}`;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Read `tools/admission/binaries.json` strictly. A missing, malformed or incomplete register is an error, not
 * an empty one: silently reading it as empty would turn every pin into "no pin for this binary" and hide the
 * broken file behind a plausible refusal.
 *
 * `executableSha256` is the digest of the file the runner executes, recorded next to the release artefact's
 * `sha256` (branch `feat/recovery-runner-image`). For an older register that predates the field, the release
 * URL still decides: an archive's digest is never an executable digest.
 */
export function readBinaryRegistry(path: string): BinaryRegistry {
  let raw: unknown;
  try {
    raw = JSON.parse(readFileSync(path, "utf8")) as unknown;
  } catch (error) {
    throw new BindingRegistryError(`${path}: ${error instanceof Error ? error.message : String(error)}`);
  }
  if (!isObject(raw)) throw new BindingRegistryError(`${path}: registry must be an object`);
  const platform = typeof raw.platform === "string" && raw.platform.length > 0 ? raw.platform : "";
  if (!platform) throw new BindingRegistryError(`${path}: platform is required`);
  if (!Array.isArray(raw.binaries) || raw.binaries.length === 0) {
    throw new BindingRegistryError(`${path}: binaries must be a non-empty array`);
  }
  const seen = new Set<string>();
  const entries: RegistryEntry[] = [];
  for (const [index, candidate] of raw.binaries.entries()) {
    if (!isObject(candidate)) throw new BindingRegistryError(`${path}: binaries[${index}] must be an object`);
    const id = candidate.id;
    const sha256 = candidate.sha256;
    const scope = candidate.scope;
    const url = candidate.url;
    if (typeof id !== "string" || id.length === 0) {
      throw new BindingRegistryError(`${path}: binaries[${index}].id is required`);
    }
    if (typeof sha256 !== "string" || !HEX64.test(sha256)) {
      throw new BindingRegistryError(`${path}: ${id}.sha256 must be 64 lowercase hex digits`);
    }
    if (typeof scope !== "string" || scope.length === 0) {
      throw new BindingRegistryError(`${path}: ${id}.scope is required`);
    }
    if (typeof url !== "string" || url.length === 0) {
      throw new BindingRegistryError(`${path}: ${id}.url is required`);
    }
    const executableSha256 = candidate.executableSha256;
    if (executableSha256 !== undefined && (typeof executableSha256 !== "string" || !HEX64.test(executableSha256))) {
      throw new BindingRegistryError(`${path}: ${id}.executableSha256 must be 64 lowercase hex digits`);
    }
    if (seen.has(id)) throw new BindingRegistryError(`${path}: duplicate binary id ${id}`);
    seen.add(id);
    entries.push({
      id,
      sha256,
      executableSha256: typeof executableSha256 === "string" ? executableSha256 : ARCHIVE_URL.test(url) ? null : sha256,
      scope,
      url,
    });
  }
  return { platform, entries };
}

/** Stream a file through SHA-256: a runner image's binary is read once in bounded memory, never buffered. */
export async function hashFile(path: string): Promise<FileDigest> {
  const hash = createHash("sha256");
  let bytes = 0;
  await new Promise<void>((resolve, reject) => {
    const stream = createReadStream(path, { highWaterMark: 1024 * 1024 });
    stream.on("data", (chunk) => {
      bytes += chunk.length;
      hash.update(chunk);
    });
    stream.on("error", reject);
    stream.on("end", resolve);
  });
  return { sha256: hash.digest("hex"), bytes };
}

/** One configured binary: where its bytes are, and the platform whose pin must cover them. */
export interface BinaryConfigEntry {
  /** Absolute path of the executable as the runner configures it; defaults to the binary name on `PATH`. */
  path?: string;
  /** Explicit pin, honoured before the register: the only pin source a tenant image has. */
  sha256?: string;
  /** Defaults to the running platform. */
  platform?: string;
}

/** What the binding proved about the file behind the path. */
export interface BoundBinary {
  name: string;
  path: string;
  sha256: string;
  bytes: number;
}

/**
 * The binary whose bytes were not the pinned ones, as the refusal reports it: the name, every path it was
 * tried at, and the two digests. `doctor` reports one instead of throwing, so a tampered binary appears in
 * the report next to the checks that did pass.
 */
export interface RefusedBinary {
  name: string;
  /** `pin-missing` when the resolver has no pin at all, `mismatch` when it hashed a file and refused it. */
  kind: "pin-missing" | "mismatch";
  paths: readonly string[];
  /** The digest the file hashed to; `null` when it could not be read. */
  actual: string | null;
  /** The pin the file was checked against; empty when the resolver has none. */
  pin: string;
  message: string;
}

/**
 * Hash a binary and compare it with its pin, without throwing. The binding throws on a wrong or unreadable
 * file, which is right for a command about to send bytes to a bucket; `doctor` wants every finding, so it
 * collects the refusals and reports them.
 */
export async function checkBinding(binding: BinaryBinding): Promise<RefusedBinary | null> {
  try {
    await binding.file();
    return null;
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    const paths = binding.candidates();
    const actual = /digest sha256:([0-9a-f]{64})/.exec(message)?.[1] ?? null;
    return { name: binding.name, kind: "mismatch", paths, actual, pin: binding.pin, message };
  }
}

/**
 * Resolve a binary and prove its bytes, without throwing: the resolver itself refuses when it has no pin at
 * all, and `doctor` must report that refusal rather than abort the report. A command that sends bytes still
 * refuses through the binding, so this is the reporting path only.
 */
export async function bindOrRefuse(
  resolver: FileBinaryResolver,
  name: string,
): Promise<{ binding: BinaryBinding; refusal: null } | { binding: null; refusal: RefusedBinary }> {
  let binding: BinaryBinding;
  try {
    binding = resolver.binding(name);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    // The path lookup must not run in image mode: there it re-reads the baked manifest (and re-judges its
    // storage), so a manifest that just refused the binding would refuse again here and abort the report
    // instead of becoming its level-3 finding. The refusal message already names the manifest, and `name`
    // survived above, so no path is reported in that mode. In lab mode the lookup is a config/baseline map
    // read only, which cannot re-read a manifest.
    const paths =
      resolver.mode === "image"
        ? []
        : (() => {
            const configured = resolver.configuredPath(name);
            return configured === name ? [] : [configured];
          })();
    return {
      binding: null,
      refusal: {
        name,
        kind: "pin-missing",
        paths,
        actual: null,
        pin: "",
        message,
      },
    };
  }
  const refusal = await checkBinding(binding);
  return refusal === null ? { binding, refusal: null } : { binding: null, refusal };
}

export interface BinaryBinding {
  readonly name: string;
  /** The configured path, before symlink resolution: the manifest's path or the operator's, never a bare name. */
  readonly configuredPath: string;
  readonly pin: string;
  readonly platform: string;
  /** The mode this binding was built in: `image` enforces immutability, `lab` does not claim to. */
  readonly mode: BinaryMode;
  /**
   * The file to execute. Resolves the path, checks the storage preconditions in image mode, hashes the file and
   * compares the digest with the pin — before every execution, with no metadata-only cache.
   */
  file(): Promise<string>;
  /** The path this binding executes: exactly one, because a second candidate is a second set of bytes. */
  candidates(): string[];
  /** The last successful binding, or `null` before the first check. */
  bound(): BoundBinary | null;
}

export interface BindingOptions {
  /** Observability hook for tests and `doctor`: called after each hash, with the digest. */
  afterHash?: (name: string, digest: FileDigest) => void;
}

function equalDigest(a: string, b: string): boolean {
  const left = Buffer.from(a, "utf8");
  const right = Buffer.from(b, "utf8");
  if (left.length !== right.length) return false;
  return timingSafeEqual(left, right);
}

/**
 * The pin that covers `name` on `platform`: the explicit configured digest first, then a `release` entry of
 * the register whose artefact is the executable itself. An archive digest and a `lab-only` entry never bind a
 * release execution, and an entry the register pins for another platform does not apply.
 */
export function pinFor(
  name: string,
  platform: string,
  entry: BinaryConfigEntry | undefined,
  registry: BinaryRegistry,
): string {
  const explicit = entry?.sha256;
  if (explicit !== undefined) {
    if (!HEX64.test(explicit)) {
      throw new BinaryBindingError(`binary ${name} refused: binaries.${name}.sha256 is not 64 lowercase hex digits`);
    }
    return explicit;
  }
  if (registry.platform !== platform) {
    throw new BinaryBindingError(
      `binary ${name} refused: no pin for platform ${platform}; ${registry.platform ? `the register pins ${registry.platform} only` : "no register is available"} — set binaries.${name}.sha256`,
    );
  }
  const candidates = registry.entries.filter((candidate) => candidate.id === name);
  if (candidates.length === 0) {
    throw new BinaryBindingError(
      `binary ${name} refused: no pin for platform ${platform} — set binaries.${name}.sha256`,
    );
  }
  const release = candidates.filter((candidate) => candidate.scope === "release");
  if (release.length === 0) {
    throw new BinaryBindingError(
      `binary ${name} refused: the register pins it as ${candidates[0]!.scope} only, never as a release binary — set binaries.${name}.sha256`,
    );
  }
  const executable = release.filter((candidate) => candidate.executableSha256 !== null);
  if (executable.length === 0) {
    throw new BinaryBindingError(
      `binary ${name} refused: the register pins the digest of an archive (${release[0]!.url}), not of an executable — set binaries.${name}.sha256 to the digest of the binary`,
    );
  }
  return executable[0]!.executableSha256!;
}

/**
 * The filesystem preconditions image mode requires before it will execute a file it hashed (BRANCH.md
 * "TOCTOU"). Hashing a pathname and executing it afterwards does not bind the bytes: the file, or a directory
 * above it, could be replaced in between. These preconditions make that impossible for the running user, so the
 * hash it computed is the hash of what the kernel will exec.
 *
 * Everything is injectable, so the rules can be tested without a container: the process reads the real
 * `/proc/self/mountinfo` and `process.getuid` by default.
 */
export interface ImmutabilityProbe {
  /** The uid this process runs as. */
  uid(): number;
  /** `mode`, `uid` and `gid` of one path; `uid: 0` and no group/other write bit is the requirement. */
  stat(path: string): { mode: number; uid: number };
  /** The mount table, as `/proc/self/mountinfo` lines. */
  mountinfo(): string[];
}

const S_IWGRP = 0o020;
const S_IWOTH = 0o002;
const S_IWUSR = 0o200;
const S_IFMT = 0o170000;
const S_IFLNK = 0o120000;

/**
 * The mount a path lives on and whether it is read-only, from `/proc/self/mountinfo`: the longest mount point
 * that contains the path, which is the mount the kernel resolves it through.
 *
 * The field layout is `36 35 98:0 /mnt1 /mnt2 rw,noatime master:1 - ext3 /dev/root rw,errors=continue`, that is
 * `<id> <parent> <major:minor> <root> <mount point> <per-mount options> [optional fields] - <fstype> <source>
 * <super options>`. Field 4 is the mount point and field 5 the per-mount options, the ones that carry the `ro`
 * flag `mount -o remount,ro` sets. A mount is read-only when that field has `ro`, or — for the container runtimes
 * that report an overlay's writability through the superblock options — when the super options have `ro` and no
 * writable `upperdir`.
 */
export function mountOf(mountinfo: readonly string[], path: string): { mount: string; readOnly: boolean } | null {
  let best: { mount: string; readOnly: boolean } | null = null;
  for (const line of mountinfo) {
    const fields = line.split(" ");
    const mount = fields[4];
    if (mount === undefined || mount === "") continue;
    const point = mount.replace(/\\040/g, " ");
    if (point !== "/" && point !== path && !path.startsWith(`${point.replace(/\/+$/, "")}/`)) continue;
    if (best !== null && point.length < best.mount.length) continue;
    const perMount = (fields[5] ?? "").split(",");
    const separator = fields.indexOf("-");
    const superOptions = separator === -1 ? [] : (fields[separator + 3] ?? "").split(",");
    const readOnly =
      perMount.includes("ro") ||
      (superOptions.includes("ro") && !superOptions.includes("upperdir") && !superOptions.includes("rw"));
    best = { mount: point, readOnly };
  }
  return best;
}

/** Every directory from the binary's own directory up to `/`, plus the file itself. */
export function ancestryOf(path: string): string[] {
  const chain: string[] = [path];
  let current = path;
  while (current !== "/" && current !== ".") {
    const parent = current.slice(0, current.lastIndexOf(sep));
    if (parent === current) break;
    current = parent === "" ? "/" : parent;
    chain.push(current);
  }
  return chain;
}

const defaultProbe: ImmutabilityProbe = {
  uid: () => process.getuid?.() ?? 0,
  stat: (path) => {
    // `lstat` on purpose: a symlink is a directory entry the running user could re-point, so its own mode and
    // owner are what matters here, not its target's.
    const stats = lstatSync(path);
    return { mode: stats.mode, uid: Number(stats.uid) };
  },
  mountinfo: () => readFileSync("/proc/self/mountinfo", "utf8").split("\n").filter((line) => line.length > 0),
};

/**
 * Refuse a file the running user could modify, or that lives on a writable mount. Every failure is an
 * integrity refusal: the storage does not match the contract under which the digest was accepted.
 *
 * The mode rule applies to the file and to every directory above it except `/`: an owner-write bit there is
 * unwritable by the owner only through the read-only mount, which is checked for the whole chain, and the root
 * directory of a container is materialised at run time, so no image can state its mode (BRANCH.md "TOCTOU").
 */
export function assertImmutable(path: string, probe: ImmutabilityProbe = defaultProbe): void {
  const uid = probe.uid();
  if (uid === 0) {
    throw new BinaryBindingError(
      `binary at ${path} refused: image mode requires a non-root uid, and this process runs as 0`,
      "integrity",
    );
  }
  for (const entry of ancestryOf(path)) {
    let stats: { mode: number; uid: number };
    try {
      stats = probe.stat(entry);
    } catch {
      throw new BinaryBindingError(`binary at ${entry} refused: the path cannot be inspected`, "integrity");
    }
    // A symlink at any component (the file itself checked through its configured path, or a directory above
    // it) is a directory entry the running user could re-point at other bytes, so the storage contract refuses
    // it outright — for the manifest exactly as for an executable.
    if ((stats.mode & S_IFMT) === S_IFLNK) {
      throw new BinaryBindingError(
        `${entry} refused: image mode requires real files and directories, and this path is a symbolic link`,
        "integrity",
      );
    }
    if (stats.uid !== 0) {
      throw new BinaryBindingError(
        `binary at ${entry} refused: image mode requires root-owned files, and this one is owned by uid ${stats.uid}`,
        "integrity",
      );
    }
    // `/` is the one directory a container cannot have fixed at build time: the storage driver materialises the
    // root directory at run time and discards a `chmod 0555 /`, so it is 0755 in every derived image. What makes
    // it unwritable by its owner there is the read-only mount, so `/` is asked of the mount only. A group or
    // other write bit is still refused, since neither the owner nor the mount controls who else may write.
    const modeRule = entry === "/" ? S_IWGRP | S_IWOTH : S_IWGRP | S_IWOTH | S_IWUSR;
    if ((stats.mode & modeRule) !== 0) {
      // `writable by root` and `writable by everyone` are different holes: name the bit that is set, so the
      // operator sees whether a chmod or a chown fixes it.
      const who =
        (stats.mode & S_IWOTH) !== 0
          ? "everyone (the other-write bit)"
          : (stats.mode & S_IWGRP) !== 0
            ? "its group (the group-write bit)"
            : "its owner (the owner-write bit)";
      throw new BinaryBindingError(
        `binary at ${entry} refused: image mode requires a file no one can write, and this one is writable by ${who}`,
        "integrity",
      );
    }
  }
  const mount = mountOf(probe.mountinfo(), path);
  if (mount === null) {
    throw new BinaryBindingError(`binary at ${path} refused: no mount contains the path`, "integrity");
  }
  if (!mount.readOnly) {
    throw new BinaryBindingError(
      `binary at ${path} refused: image mode requires a read-only mount, and ${mount.mount} is writable`,
      "integrity",
    );
  }
}

/** Build the binding for one binary. Nothing is read until `file()` is called. */
export function bindingFor(
  config: { name: string; path: string; mode?: BinaryMode; immutable?: ImmutabilityProbe } & Omit<BinaryConfigEntry, "path">,
  registry: BinaryRegistry = NO_REGISTRY,
  options: BindingOptions = {},
): BinaryBinding {
  const name = config.name;
  const configuredPath = config.path;
  const mode = config.mode ?? "image";
  const platform = config.platform ?? runningPlatform();
  const pin = pinFor(name, platform, config, registry);
  let bound: BoundBinary | null = null;

  /**
   * The file to execute, resolved: absolute, a regular file, executable. The configured path is the only
   * candidate. Image mode reads the manifest's canonical path and forbids anything that is not absolute; lab
   * mode lets the config name the file but still requires an absolute path, so a bare name is refused here
   * rather than looked up on `PATH` — the fallback this code once documented could never satisfy this rule.
   */
  const resolve = (): string => {
    if (!isAbsolute(configuredPath)) {
      throw new BinaryBindingError(
        `binary ${name} refused: ${configuredPath} must be an absolute path, and image mode takes it from the baked manifest`,
      );
    }
    // A missing, unreadable or non-executable bound file is an integrity refusal, never a config problem: the
    // bytes that were admitted are not there to run, so every terminal-error handler must see `kind: integrity`.
    let resolved: string;
    try {
      resolved = realpathSync(configuredPath);
    } catch {
      throw new BinaryBindingError(`binary ${name} at ${configuredPath} refused: the path cannot be read`, "integrity");
    }
    try {
      const stats = statSync(resolved);
      if (!stats.isFile()) {
        throw new BinaryBindingError(`binary ${name} at ${resolved} refused: the path is not a regular file`, "integrity");
      }
    } catch (error) {
      if (error instanceof BinaryBindingError) throw error;
      throw new BinaryBindingError(`binary ${name} at ${resolved} refused: the path cannot be read`, "integrity");
    }
    try {
      accessSync(resolved, constants.X_OK);
    } catch {
      throw new BinaryBindingError(`binary ${name} at ${resolved} refused: the file is not executable`, "integrity");
    }
    return resolved;
  };

  return {
    name,
    configuredPath,
    mode,
    pin,
    platform,
    candidates(): string[] {
      return [configuredPath];
    },
    async file(): Promise<string> {
      const current = resolve();
      if (mode === "image") {
        // Immutability is a precondition on the storage, so it is checked before the bytes are trusted. It runs
        // on the configured path, so a symlink at the file or at any directory above it is refused by its own
        // `lstat` instead of being resolved away first.
        assertImmutable(configuredPath, config.immutable ?? defaultProbe);
      }
      // Hashed before every spawn in both modes: image mode because the file is immutable and the hash is the
      // proof the bytes are the admitted ones, lab mode because nothing makes the file immutable there. A file
      // that vanishes or becomes unreadable between the resolve above and this read is the same integrity
      // refusal as a missing one, never a raw IO error a caller could retry.
      let digest: FileDigest;
      try {
        digest = await hashFile(current);
      } catch (error) {
        if (error instanceof BinaryBindingError) throw error;
        throw new BinaryBindingError(
          `binary ${name} at ${current} refused: the file cannot be read (${error instanceof Error ? error.message : String(error)})`,
          "integrity",
        );
      }
      options.afterHash?.(name, digest);
      if (!equalDigest(digest.sha256, pin)) {
        throw new BinaryBindingError(
          `binary ${name} at ${current} refused: digest sha256:${digest.sha256} does not match the pinned sha256:${pin}`,
          "integrity",
        );
      }
      bound = { name, path: current, sha256: digest.sha256, bytes: digest.bytes };
      return current;
    },
    bound(): BoundBinary | null {
      return bound;
    },
  };
}

/**
 * The register a *lab* run may read: a development checkout has one, a tenant image has none. Image mode never
 * reads it — its pins come from the manifest only — so this path is a lab input, not a fallback.
 */
export const REGISTRY_FROM_ROOT = join("tools", "admission", "binaries.json");

/** Where the image installs the two binaries it bakes; `RUNNER_IMAGE_MANIFEST` records the same paths. */
export const RUNNER_IMAGE_BIN_DIR = "/usr/local/bin";

/** The binaries the runner image bakes; the deployment-supplied ones (`docker`) are never expected there. */
export const RUNNER_IMAGE_BINARIES: readonly string[] = ["s5cmd", "kubectl"];

/**
 * The manifest the image bakes, at the fixed absolute path image mode reads and nowhere else. A tenant image
 * ships no `tools/admission/binaries.json`, so without this file a baked binary would have no pin; the digest is
 * the register's `executableSha256`, verified against the installed file at build time.
 */
export const RUNNER_IMAGE_MANIFEST = "/usr/local/lib/sentbase-recovery/baked-digests.json";

/** One binary of the manifest: the digest of the file the runner executes, and the path it is installed at. */
export interface ManifestEntry {
  sha256: string;
  path: string;
}

/**
 * The manifest as image mode reads it: exactly `s5cmd` and `kubectl`, each with the 64 lowercase hex digits of
 * its executable and the canonical absolute path the image installed it at, baked for one platform.
 *
 * The document is `{ "platform": "linux/amd64", "binaries": { "<name>": { "sha256", "path" } } }`, written by
 * `tools/admission/runner-image-inputs.ts --manifest` and baked unchanged by `Dockerfile.recovery-runner`: the
 * runner reads one shape and the register produces it, so no second writer can disagree about the format.
 *
 * Strict on purpose (cross review round 1, P0): a missing, incomplete, malformed or foreign-platform manifest is
 * a terminal refusal, never a reason to look for another source of pins. Anything a runner could read instead
 * (a config block, a register in the cwd) is exactly what a tenant would control.
 */
export interface BakedManifest {
  /** The platform the manifest was baked for, as `runningPlatform()` writes it. */
  platform: string;
  binaries: Readonly<Record<string, ManifestEntry>>;
}

function canonicalAbsolute(value: string): boolean {
  return isAbsolute(value) && normalize(value) === value && !value.endsWith(sep) && !value.includes("/./");
}

/**
 * Read the manifest an image baked. Every problem is named with the file and the field, so an operator sees
 * which of the six rules failed rather than "the binary could not be bound".
 *
 * When a probe is supplied, the manifest's own storage is held to the same contract as an executable's before
 * a single digest is accepted: root-owned, writable by no one, no symlink at any component, on a read-only
 * mount in image mode (`assertImmutable`). A manifest reached through a writable mount would otherwise be a
 * pin source a tenant can rewrite. `FileBinaryResolver` in image mode always supplies its probe (or the real
 * one); a probe-less call is the parse-only form.
 */
export function readBakedManifest(path: string = RUNNER_IMAGE_MANIFEST, probe?: ImmutabilityProbe): BakedManifest {
  if (probe !== undefined) assertImmutable(path, probe);
  let raw: unknown;
  try {
    raw = JSON.parse(readFileSync(path, "utf8")) as unknown;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      throw new BinaryBindingError(
        `binary binding refused: image mode reads its pins from ${path}, and no manifest is there — the runner is not running in the sentbase runner image, or its manifest is missing`,
      );
    }
    throw new BinaryBindingError(
      `binary binding refused: ${path} is not readable JSON (${error instanceof Error ? error.message : String(error)})`,
    );
  }
  if (!isObject(raw)) throw new BinaryBindingError(`binary binding refused: ${path} must be an object`);
  const platform = raw.platform;
  if (typeof platform !== "string" || platform.length === 0) {
    throw new BinaryBindingError(`binary binding refused: ${path} does not record the platform it was baked for`);
  }
  const authored = raw.binaries;
  if (!isObject(authored)) {
    throw new BinaryBindingError(`binary binding refused: ${path} does not record its binaries`);
  }
  const names = Object.keys(authored).sort();
  const expected = [...RUNNER_IMAGE_BINARIES].sort();
  if (names.length !== expected.length || names.some((name, index) => name !== expected[index])) {
    throw new BinaryBindingError(
      `binary binding refused: ${path} lists ${names.join(",") || "nothing"}, and the runner image bakes exactly ${expected.join(",")}`,
    );
  }
  const binaries: Record<string, ManifestEntry> = {};
  const seenPaths = new Set<string>();
  for (const name of names) {
    if (!RUNNER_IMAGE_BINARIES.includes(name)) {
      throw new BinaryBindingError(
        `binary binding refused: ${path} lists ${name}, and the runner image bakes exactly ${expected.join(",")}`,
      );
    }
    const value = authored[name];
    if (!isObject(value)) throw new BinaryBindingError(`binary binding refused: ${path}: ${name} must be an object`);
    const sha256 = value.sha256;
    if (typeof sha256 !== "string" || !HEX64.test(sha256)) {
      throw new BinaryBindingError(
        `binary binding refused: ${path}: ${name}.sha256 must be the 64 lowercase hex digits of its executable`,
      );
    }
    const binaryPath = value.path;
    if (typeof binaryPath !== "string" || !canonicalAbsolute(binaryPath)) {
      throw new BinaryBindingError(
        `binary binding refused: ${path}: ${name}.path must be the canonical absolute path the image installed it at, without a trailing slash or a . segment`,
      );
    }
    if (seenPaths.has(binaryPath)) {
      throw new BinaryBindingError(`binary binding refused: ${path}: two binaries record the path ${binaryPath}`);
    }
    seenPaths.add(binaryPath);
    binaries[name] = { sha256, path: binaryPath };
  }
  return { platform, binaries };
}

export interface ResolverOptions {
  /** `image` (default) reads the manifest only; `lab` is the explicit mode that accepts config and register pins. */
  mode?: BinaryMode;
  /** The config block; read in `lab` mode only. */
  binaries?: Record<string, BinaryConfigEntry>;
  /** The register, and why it could not be read; read in `lab` mode only, reported by `doctor`. */
  registry?: BinaryRegistry;
  registryError?: string;
  /** The manifest `image` mode reads. Tests point it at a temporary file; production leaves it unset. */
  manifestPath?: string;
  /** The `docker` client baseline of a lab run: the digest of the binary found on `PATH`. */
  baseline?: Record<string, BinaryConfigEntry>;
  /** The running platform. Tests inject one; production uses `runningPlatform()`. */
  platform?: string;
  options?: BindingOptions;
  /** Tests inject the filesystem preconditions; production reads `/proc/self/mountinfo` and the real uid. */
  immutable?: ImmutabilityProbe;
  /** The baked production marker path; defaults to `RUNNER_IMAGE_PRODUCTION_MARKER`. */
  productionMarkerPath?: string;
  /** Whether the baked production marker is present; defaults to the real filesystem check. */
  productionMarkerPresent?: (path: string) => boolean;
}

/**
 * Resolves every binary the runner executes to its binding. One instance per run, so an operator sees the same
 * decision for `doctor`, `archive` and `restore`, and the mode cannot change between a check and a spawn.
 */
export class FileBinaryResolver {
  readonly mode: BinaryMode;
  private readonly binaries: Record<string, BinaryConfigEntry>;
  private readonly baseline: Record<string, BinaryConfigEntry>;
  private readonly registry: BinaryRegistry;
  private readonly manifestPath: string | undefined;
  private readonly platform: string;
  private readonly immutable: ImmutabilityProbe | undefined;
  private readonly bindings = new Map<string, BinaryBinding>();
  private readonly manifestBindings = new Map<string, BinaryBinding>();
  readonly registryError: string | null;
  private readonly bindingOptions: BindingOptions;
  private manifest: BakedManifest | null = null;

  constructor(input: ResolverOptions) {
    this.mode = input.mode ?? "image";
    // The packaged image fixes the mode by its baked marker, not by what a caller asks for: a `lab` resolver
    // constructed under the marker is the same terminal refusal `parseMode` gives the CLI entry point.
    if (this.mode === "lab") {
      const markerPath = input.productionMarkerPath ?? RUNNER_IMAGE_PRODUCTION_MARKER;
      const present = input.productionMarkerPresent ?? productionMarkerPresent;
      if (present(markerPath)) {
        throw new BinaryBindingError(
          `binary mode refused: lab mode is not available in the sentbase runner image, whose baked production marker at ${markerPath} fixes image mode`,
          "integrity",
        );
      }
    }
    this.binaries = input.binaries ?? {};
    this.baseline = input.baseline ?? {};
    this.registry = input.registry ?? NO_REGISTRY;
    this.registryError = input.mode === "lab" ? (input.registryError ?? null) : null;
    this.manifestPath = input.manifestPath;
    this.platform = input.platform ?? runningPlatform();
    this.immutable = input.immutable;
    this.bindingOptions = input.options ?? {};
  }

  /**
   * The path a binding would execute. Image mode answers from the manifest, so a caller cannot even name a file
   * the manifest did not bake; lab mode answers the config, then a baseline, then the name (which the binding
   * then refuses, because a bare name is not an absolute path).
   */
  configuredPath(name: string): string {
    if (this.mode === "image") return this.manifestEntries()[name]?.path ?? name;
    return this.binaries[name]?.path ?? this.baseline[name]?.path ?? name;
  }

  /** The manifest, read once and refused as a whole: it is one document, not a per-binary lookup. */
  private manifestEntries(): Readonly<Record<string, ManifestEntry>> {
    if (this.manifest === null) this.manifest = readBakedManifest(this.manifestPath);
    if (this.manifest.platform !== this.platform) {
      throw new BinaryBindingError(
        `binary binding refused: ${this.manifestPath ?? RUNNER_IMAGE_MANIFEST} was baked for ${this.manifest.platform}, and this runner is ${this.platform}`,
      );
    }
    // The manifest carries the pins, so its storage gets the executables' contract before any digest from it
    // is accepted: root-owned, writable by no one, no symlink at any component, on a read-only mount. The
    // check runs after the parse and platform refusal above (so a missing or foreign manifest keeps its own
    // message) and on every lookup, so a manifest swapped in after the first read is re-judged.
    assertImmutable(this.manifestPath ?? RUNNER_IMAGE_MANIFEST, this.immutable ?? defaultProbe);
    return this.manifest.binaries;
  }

  /**
   * The binding of one binary. In image mode the manifest is the only source: the path, the digest and the
   * platform all come from it, and the config, the register and `PATH` are not consulted. In lab mode the config
   * pin wins, then the register; the `docker` client may also come from the baseline.
   */
  binding(name: string): BinaryBinding {
    const cached = this.bindings.get(name);
    if (cached) return cached;
    const binding =
      this.mode === "image" ? this.imageBinding(name) : this.labBinding(name);
    this.bindings.set(name, binding);
    return binding;
  }

  private imageBinding(name: string): BinaryBinding {
    const cached = this.manifestBindings.get(name);
    if (cached) return cached;
    const entry = this.manifestEntries()[name];
    if (entry === undefined) {
      throw new BinaryBindingError(
        `binary ${name} refused: the runner image bakes exactly ${[...RUNNER_IMAGE_BINARIES].join(",")}, and image mode binds nothing else`,
      );
    }
    const binding = bindingFor(
      {
        name,
        path: entry.path,
        mode: "image",
        platform: this.platform,
        sha256: entry.sha256,
        ...(this.immutable === undefined ? {} : { immutable: this.immutable }),
      },
      NO_REGISTRY,
      this.bindingOptions,
    );
    this.manifestBindings.set(name, binding);
    return binding;
  }

  private labBinding(name: string): BinaryBinding {
    const entry = this.binaries[name] ?? this.baseline[name];
    const configuredPath = entry?.path ?? name;
    const binding = bindingFor(
      {
        name,
        path: configuredPath,
        mode: "lab",
        platform: this.platform,
        ...(entry ?? {}),
      },
      this.registry,
      this.bindingOptions,
    );
    return binding;
  }

  /** Names the resolver can bind without an explicit configuration: the ones the image baked. */
  bakedNames(): string[] {
    return this.mode === "image" ? [...RUNNER_IMAGE_BINARIES] : [];
  }

  /** Names with an explicit configuration, for error messages and `doctor`. */
  configuredNames(): string[] {
    return this.mode === "image" ? [] : [...new Set([...Object.keys(this.binaries), ...Object.keys(this.baseline)])];
  }
}

/**
 * Read the register of a repository checkout, reporting a problem instead of throwing: a tenant image has no
 * register, and the config digest is then the only pin. The error text reaches `doctor`.
 */
export function loadRegistry(path: string): { registry: BinaryRegistry; error: string | null } {
  try {
    return { registry: readBinaryRegistry(path), error: null };
  } catch (error) {
    if (!isAbsentRegistry(error)) return { registry: NO_REGISTRY, error: error instanceof Error ? error.message : String(error) };
    return { registry: NO_REGISTRY, error: null };
  }
}

function isAbsentRegistry(error: unknown): boolean {
  return error instanceof BindingRegistryError && /ENOENT/.test(error.message);
}
