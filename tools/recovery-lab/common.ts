import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { accessSync, constants, readFileSync, realpathSync } from "node:fs";
import { mkdir, readFile, statfs, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import * as zlibModule from "node:zlib";
import { FileBinaryResolver, NO_REGISTRY, readBinaryRegistry } from "../../packages/sentbase-recovery/src/binding.js";
import {
  defaultExecFile,
  defaultExecFileBytes,
  defaultSpawn,
  type ExecFileImpl,
  type ExecFileImplBytes,
  type SpawnImpl,
} from "../../packages/sentbase-recovery/src/exec.js";

/**
 * Disposable recovery lab (design §9). Plain docker driven from the host: there is no runner container and
 * the docker socket is mounted nowhere. Everything here refuses to touch anything that is not local.
 */

export const root = fileURLToPath(new URL("../../", import.meta.url));
export const dir = join(root, "tmp/recovery-lab");
export const binDir = join(dir, "bin");
export const receiptsPath = join(dir, "receipts");
export const stateFile = join(dir, "state.json");
export const PINS_FILE = "tools/recovery-lab/versions.json";
/** The admission register the lab derives the `s5cmd` executable digest from at run time: no second copy. */
export const ADMISSION_BINARIES_FILE = "tools/admission/binaries.json";
export const cnpgVersionsFile = "tools/cnpg-lab/versions.json";

export const labPrefix = "sentbase-recovery-lab";
export const network = `${labPrefix}-net`;
export const primary = `${labPrefix}-primary`;
export const restore = `${labPrefix}-restore`;
export const s3Offsite = `${labPrefix}-s3-offsite`;
export const s3Second = `${labPrefix}-s3-second`;

export const primaryVolume = `${labPrefix}-primary-data`;
export const restoreVolume = `${labPrefix}-restore-data`;
export const s3OffsiteVolume = `${labPrefix}-s3-offsite-data`;
export const s3SecondVolume = `${labPrefix}-s3-second-data`;

export const S3_OFFSITE_PORT = 19100;
export const S3_OFFSITE_ADMIN_PORT = 19101;
export const S3_SECOND_PORT = 19110;
export const S3_SECOND_ADMIN_PORT = 19111;

export const OFFSITE_BUCKET = "lab-offsite";
export const SECOND_BUCKET = "lab-second";

/** The two data layouts of design §3.2, so both spool placements are exercised. */
export const PGDATA_SIBLING = "/var/lib/postgresql/data/pgdata";
export const SPOOL_SIBLING = "/var/lib/postgresql/data/sentbase-spool";
export const RESTORE_PGDATA = "/var/lib/postgresql/data/pgdata";
export const RESTORE_STAGING = "/var/lib/postgresql/data/staging";

export interface RecoveryPins {
  platform: string;
  imagesFrom: string;
  s5cmd: {
    version: string;
    url: string;
    sha256: string;
    license: string;
    admission: string;
  };
  versitygw: { image: string; tag: string; license: string; admission: string };
}

const ALLOWED_LICENCES = [
  "MIT",
  "Apache-2.0",
  "BSD-2-Clause",
  "BSD-3-Clause",
  "ISC",
  "CC0-1.0",
  "PostgreSQL",
  "Zlib",
  "CDLA-Permissive-2.0",
];
const ASSET_URL = /^https:\/\/github\.com\/[a-z0-9-]+\/[a-z0-9-]+\/releases\/download\/[^\s]+$/;

export function validateRecoveryPins(pins: RecoveryPins): RecoveryPins {
  if (pins.platform !== "linux/amd64") throw new Error("recovery lab pins must be linux/amd64");
  if (pins.imagesFrom !== cnpgVersionsFile) {
    throw new Error(`recovery lab reads image digests from ${cnpgVersionsFile}, not from its own file`);
  }
  if (!/^v\d+\.\d+\.\d+$/.test(pins.s5cmd.version)) throw new Error("s5cmd version must be a release tag");
  if (!ASSET_URL.test(pins.s5cmd.url)) throw new Error("s5cmd url must be a GitHub release asset");
  if (!/^[0-9a-f]{64}$/.test(pins.s5cmd.sha256)) throw new Error("s5cmd sha256 must be 64 lowercase hex digits");
  // No executable digest lives here: the runner hashes the file it spawns, and that digest is derived from
  // `tools/admission/binaries.json` at run time (`labResolver`), so the lab pin file holds the archive only
  // and a stale second copy cannot drift from the register.
  for (const [name, asset] of [["s5cmd", pins.s5cmd], ["versitygw", pins.versitygw]] as const) {
    if (!ALLOWED_LICENCES.includes(asset.license)) {
      throw new Error(`${name} licence ${asset.license} is outside the D-A policy`);
    }
  }
  if (pins.s5cmd.admission !== "pending-lot-0.2-closure") {
    throw new Error("s5cmd admission must remain pending-lot-0.2-closure until lot 0.2 closes D-A");
  }
  if (pins.versitygw.admission !== "lab-only") throw new Error("versitygw must be admitted as lab-only");
  return pins;
}

export async function pins(): Promise<RecoveryPins> {
  return validateRecoveryPins(JSON.parse(await readFile(join(root, PINS_FILE), "utf8")) as RecoveryPins);
}

export const hash = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");

export async function images(): Promise<{ postgres: string; versitygw: string }> {
  const versions = JSON.parse(await readFile(join(root, cnpgVersionsFile), "utf8")) as {
    images: { repository: string; tag: string; digest: string }[];
  };
  const find = (repository: string, tag: string) => {
    const pin = versions.images.find((image) => image.repository === repository && image.tag === tag);
    if (!pin) throw new Error(`${repository}:${tag} is not pinned in ${cnpgVersionsFile}`);
    return `${repository}@${pin.digest}`;
  };
  return {
    postgres: find("docker.io/library/postgres", "16-alpine"),
    versitygw: find("docker.io/versity/versitygw", "v1.11.0"),
  };
}

/**
 * The lab never runs against a cluster and never inherits an operator's kubeconfig (design §9). Both checks
 * run before any docker command, so a mistake fails before a container exists.
 */
export function guardEnvironment(env: NodeJS.ProcessEnv = process.env): void {
  if (env.KUBECONFIG) throw new Error("Refusing to start the recovery lab: KUBECONFIG is set");
  // The scenarios' transports inherited the operator's process env, so a remote daemon would receive the
  // `docker exec` calls while the lab's own management kept using the local one.
  if (env.DOCKER_HOST) throw new Error("Refusing to start the recovery lab: DOCKER_HOST is set");
  if (env.DOCKER_CONTEXT) throw new Error("Refusing to start the recovery lab: DOCKER_CONTEXT is set");
  if (env.SENTBASE_RECOVERY_TRANSPORT && env.SENTBASE_RECOVERY_TRANSPORT !== "docker") {
    throw new Error("Refusing to start the recovery lab: the transport is not docker");
  }
}

/** The repo's existing disk guard: the lab needs room for two volumes and a copy of the bucket. */
export function guardDisk(bytes: number, where = "workspace"): void {
  if (!Number.isSafeInteger(bytes) || bytes < 50_000_000_000) {
    throw new Error(`Refusing to start: ${where} requires 50 GB free, measured ${bytes} bytes`);
  }
}

export async function freeBytes(path: string): Promise<number> {
  const stats = await statfs(path);
  return stats.bavail * stats.bsize;
}

/** The lowest Node that ships `node:zlib` zstd support, which every archive and restore path uses. */
export const MIN_NODE = "22.15.0";

/**
 * The lab is the only place where a host Node runs the recovery code directly (every quality target uses
 * the pinned image). An older runtime would fail deep inside a scenario on the zstd imports, which reads
 * like a lab defect rather than an environment one, so the check runs before anything is provisioned.
 */
export function assertRuntime(nodeVersion: string, zlib: Partial<typeof import("node:zlib")> = zlibModule): void {
  if (typeof zlib.zstdCompressSync !== "function" || typeof zlib.zstdDecompressSync !== "function") {
    throw new Error(
      `Refusing to start the recovery lab: this Node has no zstd support in node:zlib (Node ${nodeVersion}); use Node ${MIN_NODE} or newer`,
    );
  }
  const parsed = /^(\d+)\.(\d+)(?:\.(\d+))?/.exec(nodeVersion);
  const version = parsed
    ? [Number.parseInt(parsed[1]!, 10), Number.parseInt(parsed[2]!, 10), Number.parseInt(parsed[3] ?? "0", 10)]
    : null;
  const minimum = MIN_NODE.split(".").map((part) => Number.parseInt(part, 10));
  if (version === null) {
    throw new Error(`Refusing to start the recovery lab: unrecognised Node version ${JSON.stringify(nodeVersion)}`);
  }
  for (let i = 0; i < 3; i++) {
    if (version[i]! > minimum[i]!) return;
    if (version[i]! < minimum[i]!) {
      throw new Error(
        `Refusing to start the recovery lab: Node ${nodeVersion} is older than ${MIN_NODE}, the first release with zstd in node:zlib`,
      );
    }
  }
}

export async function preflight(): Promise<void> {
  assertRuntime(process.versions.node);
  guardEnvironment();
  guardDisk(await freeBytes(root));
}

/**
 * The environment every child of the lab runs with: the lab's own `docker()` calls and the scenario
 * transports alike. It is the same clean `{PATH, HOME}` on purpose, so a scenario child cannot pick a
 * different docker daemon from the one the lab created its containers on.
 */
export const labEnv = { PATH: process.env.PATH, HOME: dir };

/**
 * The environment a lab child runs with: `labEnv` overlaid with the caller's environment. The caller wins
 * so an `S3Client` keeps its `AWS_*` credentials and the `binDir` `PATH` prefix that `buildLabEnv` adds for
 * `s5cmd`; a scenario transport that passes no environment keeps the clean `labEnv`. Only `DOCKER_HOST`,
 * `DOCKER_CONTEXT` and `KUBECONFIG` are stripped: `guardEnvironment` still refuses them at startup, so
 * stripping is defence in depth for one child, never a way to start the lab with them set.
 */
export function labChildEnv(callerEnv?: NodeJS.ProcessEnv): NodeJS.ProcessEnv {
  const merged: NodeJS.ProcessEnv = { ...labEnv, ...(callerEnv ?? {}) };
  delete merged.DOCKER_HOST;
  delete merged.DOCKER_CONTEXT;
  delete merged.KUBECONFIG;
  return merged;
}

/**
 * Lab-scoped implementations of the three child-process channels the recovery package exposes. Each one
 * merges the caller environment over `labEnv` via `labChildEnv`, so a scenario transport or an `S3Client`
 * keeps its own `PATH` and credentials while `DOCKER_HOST`, `DOCKER_CONTEXT` and `KUBECONFIG` never reach
 * a child.
 */
export const labExecFile: ExecFileImpl = (file, args, options = {}) =>
  defaultExecFile(file, args, { ...options, env: labChildEnv(options.env) });

export const labExecFileBytes: ExecFileImplBytes = (file, args, options = {}) =>
  defaultExecFileBytes(file, args, { ...options, env: labChildEnv(options.env) });

export const labSpawn: SpawnImpl = (file, args, options = {}) =>
  defaultSpawn(file, args, { ...options, env: labChildEnv(options.env) });

/**
 * The binding the lab hands to every recovery command, so a scenario runs the same bytes the runner would
 * run in a tenant: `s5cmd` is the file `downloadS5cmd` unpacked into `bin/`, pinned by its own executable
 * digest, and the container client is `docker` resolved once from `PATH` and pinned by the digest of the
 * binary found there. A script-based docker wrapper would carry the script's digest, which is exactly the
 * point: the lab proves what the binding refuses as well as what it accepts.
 */
export function labResolver(): FileBinaryResolver {
  const recorded = readFileSync(join(root, PINS_FILE), "utf8");
  const pins = validateRecoveryPins(JSON.parse(recorded) as RecoveryPins);
  // The executable digest comes from the admission register at run time, never from a second copy in the lab
  // pin file: an updated register therefore updates the lab binding in the same change.
  const registry = readBinaryRegistry(join(root, ADMISSION_BINARIES_FILE));
  const admitted = registry.entries.find((entry) => entry.id === "s5cmd" && entry.scope === "release");
  if (admitted === undefined || admitted.executableSha256 === null) {
    throw new Error(`the admission register ${ADMISSION_BINARIES_FILE} pins no s5cmd executable digest for the lab`);
  }
  if (admitted.url !== pins.s5cmd.url || admitted.sha256 !== pins.s5cmd.sha256) {
    throw new Error(
      "the lab s5cmd archive does not match the admission register: the lab downloads the registered release archive",
    );
  }
  const dockerPath = whichOnPath("docker");
  const binaries: Record<string, { path: string; sha256: string }> = {
    s5cmd: { path: join(binDir, "s5cmd"), sha256: admitted.executableSha256 },
    ...(dockerPath === null ? {} : { docker: { path: dockerPath, sha256: hash(readFileSync(dockerPath)) } }),
  };
  // The lab is the explicit mode: it honours the recorded config pins and the `docker` baseline, which image
  // mode does not read at all (BRANCH.md "Two modes, and only two").
  return new FileBinaryResolver({ mode: "lab", binaries, registry: NO_REGISTRY, platform: pins.platform });
}

function whichOnPath(name: string): string | null {
  for (const entry of (process.env.PATH ?? "").split(":")) {
    if (entry === "") continue;
    const candidate = join(entry, name);
    try {
      accessSync(candidate, constants.X_OK);
      return realpathSync(candidate);
    } catch {
      continue;
    }
  }
  return null;
}

export async function run(binary: string, args: string[], timeoutMs = 600_000, input?: string): Promise<string> {
  const result = await promisify(execFile)(binary, args, {
    env: labEnv,
    timeout: timeoutMs,
    maxBuffer: 64 * 1024 * 1024,
    ...(input === undefined ? {} : { input }),
  });
  return result.stdout.trim();
}

export async function docker(args: string[], timeoutMs?: number, input?: string): Promise<string> {
  return run("docker", args, timeoutMs, input);
}

export function receiptsDir(): string {
  return "tmp/recovery-lab/receipts";
}

/** Scenario ids of design §10; S10 is the timed drill and runs through `lab-recovery-drill`. */
const SCENARIOS = [
  "S1",
  "S2",
  "S3",
  "S4",
  "S5",
  "S6",
  "S7",
  "S8",
  "S9",
  "S11",
  "S12",
  "S13",
  "S14",
  "S15",
] as const;

export type ScenarioId = (typeof SCENARIOS)[number];

export function scenarioIds(): string[] {
  return [...SCENARIOS];
}

export interface ScenarioContext {
  run(id: ScenarioId): Promise<{ pass: boolean; detail: Record<string, unknown> }>;
  receipt(id: ScenarioId): Promise<void>;
}

export interface SuiteResult {
  passed: ScenarioId[];
  failed: { id: ScenarioId; reason: string }[];
  exitCode: 0 | 1;
}

/**
 * One receipt per scenario, in order, stopping at the first failure: a later scenario would build on a state
 * the previous one failed to establish.
 */
export async function runScenarios(context: ScenarioContext, ids: readonly ScenarioId[] = SCENARIOS): Promise<SuiteResult> {
  const passed: ScenarioId[] = [];
  const failed: { id: ScenarioId; reason: string }[] = [];
  for (const id of ids) {
    try {
      const outcome = await context.run(id);
      if (!outcome.pass) {
        failed.push({ id, reason: "condition not met" });
        break;
      }
      await context.receipt(id);
      passed.push(id);
    } catch (error) {
      failed.push({ id, reason: error instanceof Error ? error.message : String(error) });
      break;
    }
  }
  return { passed, failed, exitCode: failed.length ? 1 : 0 };
}

export async function writeReceipt(name: string, value: unknown): Promise<string> {
  await mkdir(receiptsPath, { recursive: true, mode: 0o700 });
  const path = join(receiptsPath, `${name}.json`);
  await writeFile(path, JSON.stringify(value, null, 2) + "\n", { mode: 0o600 });
  return path;
}
