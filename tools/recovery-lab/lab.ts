import { mkdir, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  binDir,
  dir,
  docker,
  images,
  network,
  pins,
  preflight,
  primary,
  primaryVolume,
  restore,
  restoreVolume,
  s3Offsite,
  s3Second,
  PGDATA_SIBLING,
  SPOOL_SIBLING,
  hash,
  root,
} from "./common.js";

/**
 * Start or destroy the disposable lab of design §9. Two PostgreSQL containers (source and restore target) and
 * two VersityGW instances standing for two failure domains, all on one local network. Nothing here touches a
 * cluster, and `down` removes every container, network and volume it created.
 */

const PG_USER = "postgres";
const S3_ROOT = { access: "sentbase-lab-root", secret: "sentbase-lab-root-secret-not-a-real-credential" };

async function exists(name: string): Promise<boolean> {
  try {
    await docker(["container", "inspect", name], 30_000);
    return true;
  } catch {
    return false;
  }
}

async function networkExists(name: string): Promise<boolean> {
  try {
    await docker(["network", "inspect", name], 30_000);
    return true;
  } catch {
    return false;
  }
}

/**
 * `lab-recovery-pin`: the s5cmd release is fetched once and verified against its recorded SHA-256, then
 * unpacked on the host. No image is added for this: the tarball is extracted with the host's own `tar`.
 */
export async function downloadS5cmd(): Promise<string> {
  const recorded = await pins();
  const target = join(binDir, "s5cmd");
  await mkdir(binDir, { recursive: true, mode: 0o700 });
  const archive = join(binDir, `s5cmd-${recorded.s5cmd.version}.tar.gz`);
  const response = await fetch(recorded.s5cmd.url, { signal: AbortSignal.timeout(180_000) });
  if (!response.ok) throw new Error(`s5cmd download failed: HTTP ${response.status}`);
  const bytes = Buffer.from(await response.arrayBuffer());
  if (hash(bytes) !== recorded.s5cmd.sha256) {
    throw new Error(`s5cmd archive does not match the recorded SHA-256 for ${recorded.s5cmd.version}`);
  }
  await writeFile(archive, bytes, { mode: 0o600 });
  await extract(archive, binDir);
  const stat = await import("node:fs/promises").then((fs) => fs.stat(target));
  if (stat.size < 1_000_000) throw new Error("s5cmd binary is implausibly small after extraction");
  return target;
}

async function extract(archive: string, into: string): Promise<void> {
  const { execFile } = await import("node:child_process");
  const { promisify } = await import("node:util");
  await promisify(execFile)("tar", ["-xzf", archive, "-C", into], { timeout: 120_000 });
}

async function startS3(name: string, port: number, image: string): Promise<void> {
  await docker([
    "run",
    "-d",
    "--name",
    name,
    "--network",
    network,
    "--network-alias",
    name,
    "-p",
    `127.0.0.1:${port}:7070`,
    "-e",
    `ROOT_ACCESS_KEY=${S3_ROOT.access}`,
    "-e",
    `ROOT_SECRET_KEY=${S3_ROOT.secret}`,
    image,
    "--port",
    ":7070",
    "--iam-dir",
    "/data/iam",
    "--iam-cache-disable",
    "posix",
    "/data/vgw",
  ], 600_000);
}

async function waitForPostgres(container: string): Promise<void> {
  for (let attempt = 0; attempt < 60; attempt++) {
    try {
      await docker(["exec", "-u", PG_USER, container, "pg_isready", "-q"], 30_000);
      return;
    } catch {
      await new Promise((resolve) => setTimeout(resolve, 1_000));
    }
  }
  throw new Error(`${container} did not accept connections`);
}

export async function up(): Promise<void> {
  await preflight();
  await mkdir(dir, { recursive: true, mode: 0o700 });
  const pinned = await images();
  if (!(await networkExists(network))) await docker(["network", "create", network], 60_000);
  for (const name of [primary, restore]) if (await exists(name)) await down();

  // The data volume is mounted one level above PGDATA so the spool is a sibling (design §3.2).
  await docker(["volume", "create", primaryVolume], 30_000);
  await docker(["volume", "create", restoreVolume], 30_000);

  await docker([
    "run",
    "-d",
    "--name",
    primary,
    "--network",
    network,
    "--network-alias",
    primary,
    "-v",
    `${primaryVolume}:/var/lib/postgresql/data`,
    "-e",
    `PGDATA=${PGDATA_SIBLING}`,
    pinned.postgres,
  ], 600_000);
  await waitForPostgres(primary);
  await docker(["exec", "-u", PG_USER, primary, "mkdir", "-p", SPOOL_SIBLING], 30_000);

  // The restore target runs a dormant entrypoint: `docker exec` needs a running container (design §7).
  await docker([
    "run",
    "-d",
    "--name",
    restore,
    "--network",
    network,
    "--network-alias",
    restore,
    "-v",
    `${restoreVolume}:/var/lib/postgresql/data`,
    "-e",
    `PGDATA=${PGDATA_SIBLING}`,
    "--entrypoint",
    "sleep",
    pinned.postgres,
    "infinity",
  ], 600_000);

  await startS3(s3Offsite, 9070, pinned.versitygw);
  await startS3(s3Second, 9071, pinned.versitygw);
  console.log(`recovery lab is up at ${root} (network ${network})`);
}

export async function down(): Promise<void> {
  for (const name of [primary, restore, s3Offsite, s3Second]) {
    if (await exists(name)) await docker(["rm", "-f", "-v", name], 120_000);
  }
  if (await networkExists(network)) await docker(["network", "rm", network], 60_000);
  for (const volume of [primaryVolume, restoreVolume]) {
    try {
      await docker(["volume", "rm", "-f", volume], 60_000);
    } catch {
      // A volume already removed is the desired end state.
    }
  }
  console.log("recovery lab is down");
}

// Only dispatch when this file is the entry point: `pin.ts` and the scenario tools import `downloadS5cmd`
// from here, and an import must never run a command, report usage, or set an exit code.
const entry = process.argv[1] === undefined ? null : resolve(process.argv[1]);
if (entry !== null && entry === fileURLToPath(import.meta.url)) {
  const command = process.argv[2];
  if (command === "up") await up();
  else if (command === "down") await down();
  else {
    console.error("usage: lab.ts <up|down>");
    process.exitCode = 64;
  }
}
