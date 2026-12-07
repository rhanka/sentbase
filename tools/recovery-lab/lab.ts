import { access, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { delimiter, join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { archiveCommand } from "../../packages/sentbase-recovery/src/render.js";
import {
  binDir,
  dir,
  docker,
  hash,
  images,
  network,
  OFFSITE_BUCKET,
  PGDATA_SIBLING,
  pins,
  preflight,
  primary,
  primaryVolume,
  restore,
  RESTORE_PGDATA,
  RESTORE_STAGING,
  restoreVolume,
  S3_OFFSITE_ADMIN_PORT,
  S3_OFFSITE_PORT,
  S3_SECOND_ADMIN_PORT,
  S3_SECOND_PORT,
  s3Offsite,
  s3OffsiteVolume,
  s3Second,
  s3SecondVolume,
  SECOND_BUCKET,
  SPOOL_SIBLING,
  stateFile,
} from "./common.js";
import {
  mintCredential,
  provisionVersityEndpoint,
  type EndpointCredentials,
  type VersityProbeSummary,
} from "./s3-admin.js";

/**
 * Disposable recovery lab entry points of design §9: plain local Docker driven from the host Node runtime
 * with no runner container and no mounted docker socket.
 */

export interface LabState {
  startedAt: string;
  s5cmdBin: string;
  images: { postgres: string; versitygw: string };
  offsite: {
    endpoint: string;
    adminEndpoint: string;
    bucket: string;
    creds: EndpointCredentials;
    probe: VersityProbeSummary;
  };
  second: {
    endpoint: string;
    adminEndpoint: string;
    bucket: string;
    creds: EndpointCredentials;
    probe: VersityProbeSummary;
  };
}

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

async function waitHttp(url: string, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(1000) });
      if (res.status > 0) return;
    } catch {
      // Wait for VersityGW listener to come up.
    }
    await sleep(250);
  }
  throw new Error(`timed out waiting for HTTP endpoint ${url}`);
}

async function waitPostgresReady(container: string, timeoutMs = 60_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let consecutive = 0;
  while (Date.now() < deadline) {
    try {
      const out = await docker(
        ["exec", "-u", "postgres", container, "psql", "-U", "postgres", "-d", "postgres", "-X", "-A", "-t", "-c", "SELECT 1"],
        10_000,
      );
      if (out.trim() === "1") {
        consecutive += 1;
        // Require two consecutive successes across 1.2s so docker-entrypoint's temporary initdb server cannot fool us.
        if (consecutive >= 2) return;
        await sleep(1200);
        continue;
      }
    } catch {
      consecutive = 0;
    }
    await sleep(400);
  }
  throw new Error(`timed out waiting for PostgreSQL readiness in ${container}`);
}

export async function execPgSql(
  container: string,
  sql: string,
  role = "sentbase_archive",
  timeoutMs = 60_000,
): Promise<string> {
  return docker(
    [
      "exec",
      "-u",
      "postgres",
      container,
      "psql",
      "-U",
      role,
      "-d",
      "postgres",
      "-X",
      "-A",
      "-t",
      "-v",
      "ON_ERROR_STOP=1",
      "-c",
      sql,
    ],
    timeoutMs,
  );
}

/**
 * `lab-recovery-pin`: fetch s5cmd once, verify its SHA-256, and unpack it into `tmp/recovery-lab/bin/`.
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

async function ensureS5cmd(): Promise<string> {
  const target = join(binDir, "s5cmd");
  try {
    await access(target);
    return target;
  } catch {
    return downloadS5cmd();
  }
}

async function extract(archive: string, into: string): Promise<void> {
  const { execFile } = await import("node:child_process");
  const { promisify } = await import("node:util");
  await promisify(execFile)("tar", ["-xzf", archive, "-C", into], { timeout: 120_000 });
}

async function startVersity(input: {
  name: string;
  volume: string;
  image: string;
  port: number;
  adminPort: number;
  rootCred: { accessKeyId: string; secretAccessKey: string };
}): Promise<void> {
  if (await exists(input.name)) await docker(["rm", "-f", "-v", input.name], 60_000);
  try {
    await docker(["volume", "rm", "-f", input.volume], 60_000);
  } catch {
    // Ignore absent volume.
  }
  await docker(["volume", "create", input.volume], 30_000);
  await docker(
    [
      "run",
      "-d",
      "--name",
      input.name,
      "--network",
      network,
      "-p",
      `127.0.0.1:${input.port}:9000`,
      "-p",
      `127.0.0.1:${input.adminPort}:9001`,
      "-e",
      `ROOT_ACCESS_KEY=${input.rootCred.accessKeyId}`,
      "-e",
      `ROOT_SECRET_KEY=${input.rootCred.secretAccessKey}`,
      "-v",
      `${input.volume}:/data`,
      "--entrypoint",
      "sh",
      input.image,
      "-ec",
      "mkdir -p /data/vgw /data/iam && exec /usr/local/bin/versitygw --port :9000 --admin-port :9001 --iam-cache-disable --iam-dir /data/iam posix /data/vgw",
    ],
    120_000,
  );
  await waitHttp(`http://127.0.0.1:${input.port}/`);
}

export async function recreatePrimary(archiveTimeoutSeconds = 10): Promise<void> {
  const imgs = await images();
  if (await exists(primary)) await docker(["rm", "-f", "-v", primary], 120_000);
  try {
    await docker(["volume", "rm", "-f", primaryVolume], 60_000);
  } catch {
    // Ignore absent volume.
  }
  await docker(["volume", "create", primaryVolume], 30_000);
  await docker(
    [
      "run",
      "-d",
      "--name",
      primary,
      "--network",
      network,
      "-e",
      "POSTGRES_USER=postgres",
      "-e",
      "POSTGRES_HOST_AUTH_METHOD=trust",
      "-e",
      "POSTGRES_INITDB_ARGS=--data-checksums",
      "-e",
      `PGDATA=${PGDATA_SIBLING}`,
      "-v",
      `${primaryVolume}:/var/lib/postgresql/data`,
      imgs.postgres,
    ],
    120_000,
  );
  await waitPostgresReady(primary, 90_000);

  // Create sibling spool owned by postgres (mode 0700), outside PGDATA (design §3.2).
  await docker(
    [
      "exec",
      primary,
      "sh",
      "-ec",
      `mkdir -p "${SPOOL_SIBLING}" && chown postgres:postgres "${SPOOL_SIBLING}" && chmod 0700 "${SPOOL_SIBLING}"`,
    ],
    30_000,
  );

  // Create dedicated roles (A13): archive/control role + replication role.
  await execPgSql(
    primary,
    "CREATE ROLE sentbase_archive LOGIN SUPERUSER; CREATE ROLE sentbase_backup LOGIN REPLICATION;",
    "postgres",
  );

  const cmd = archiveCommand(SPOOL_SIBLING).replaceAll("'", "''");
  for (const stmt of [
    "ALTER SYSTEM SET wal_level = 'replica'",
    "ALTER SYSTEM SET archive_mode = 'on'",
    `ALTER SYSTEM SET archive_timeout = '${archiveTimeoutSeconds}'`,
    `ALTER SYSTEM SET archive_command = '${cmd}'`,
  ]) {
    await execPgSql(primary, stmt, "postgres");
  }

  // One restart applies archive_mode = on (design §3.1).
  await docker(["restart", primary], 60_000);
  await waitPostgresReady(primary, 90_000);
}

export async function recreateRestore(): Promise<void> {
  const imgs = await images();
  if (await exists(restore)) await docker(["rm", "-f", "-v", restore], 120_000);
  try {
    await docker(["volume", "rm", "-f", restoreVolume], 60_000);
  } catch {
    // Ignore absent volume.
  }
  await docker(["volume", "create", restoreVolume], 30_000);
  await docker(
    [
      "run",
      "-d",
      "--name",
      restore,
      "--network",
      network,
      "-v",
      `${restoreVolume}:/var/lib/postgresql/data`,
      "--entrypoint",
      "sleep",
      imgs.postgres,
      "infinity",
    ],
    120_000,
  );
  // Ensure volume root and Unix socket directory are writable by postgres (dormant entrypoint bypasses docker-entrypoint.sh).
  await docker(
    [
      "exec",
      restore,
      "sh",
      "-ec",
      "mkdir -p /var/lib/postgresql/data /var/run/postgresql && chown postgres:postgres /var/lib/postgresql/data /var/run/postgresql && chmod 0755 /var/run/postgresql",
    ],
    30_000,
  );
}

export async function up(): Promise<LabState> {
  await preflight();
  const s5cmdBin = await ensureS5cmd();
  const imgs = await images();

  await down();
  await mkdir(dir, { recursive: true, mode: 0o700 });
  await docker(["network", "create", network], 60_000);

  const offsiteCreds: EndpointCredentials = {
    root: mintCredential(),
    writer: mintCredential(),
    reader: mintCredential(),
    pruner: mintCredential(),
  };
  const secondCreds: EndpointCredentials = {
    root: mintCredential(),
    writer: mintCredential(),
    reader: mintCredential(),
    pruner: mintCredential(),
  };

  await startVersity({
    name: s3Offsite,
    volume: s3OffsiteVolume,
    image: imgs.versitygw,
    port: S3_OFFSITE_PORT,
    adminPort: S3_OFFSITE_ADMIN_PORT,
    rootCred: offsiteCreds.root,
  });
  await startVersity({
    name: s3Second,
    volume: s3SecondVolume,
    image: imgs.versitygw,
    port: S3_SECOND_PORT,
    adminPort: S3_SECOND_ADMIN_PORT,
    rootCred: secondCreds.root,
  });

  const offsiteProbe = await provisionVersityEndpoint({
    host: `127.0.0.1:${S3_OFFSITE_PORT}`,
    adminHost: `127.0.0.1:${S3_OFFSITE_ADMIN_PORT}`,
    bucket: OFFSITE_BUCKET,
    creds: offsiteCreds,
  });
  const secondProbe = await provisionVersityEndpoint({
    host: `127.0.0.1:${S3_SECOND_PORT}`,
    adminHost: `127.0.0.1:${S3_SECOND_ADMIN_PORT}`,
    bucket: SECOND_BUCKET,
    creds: secondCreds,
  });

  await recreatePrimary(10);
  await recreateRestore();

  const state: LabState = {
    startedAt: new Date().toISOString(),
    s5cmdBin,
    images: imgs,
    offsite: {
      endpoint: `http://127.0.0.1:${S3_OFFSITE_PORT}`,
      adminEndpoint: `http://127.0.0.1:${S3_OFFSITE_ADMIN_PORT}`,
      bucket: OFFSITE_BUCKET,
      creds: offsiteCreds,
      probe: offsiteProbe,
    },
    second: {
      endpoint: `http://127.0.0.1:${S3_SECOND_PORT}`,
      adminEndpoint: `http://127.0.0.1:${S3_SECOND_ADMIN_PORT}`,
      bucket: SECOND_BUCKET,
      creds: secondCreds,
      probe: secondProbe,
    },
  };
  await writeFile(stateFile, JSON.stringify(state, null, 2) + "\n", { mode: 0o600 });
  console.log(
    JSON.stringify(
      {
        status: "up",
        primary,
        restore,
        offsite: { endpoint: state.offsite.endpoint, bucket: state.offsite.bucket, probe: offsiteProbe },
        second: { endpoint: state.second.endpoint, bucket: state.second.bucket, probe: secondProbe },
      },
      null,
      2,
    ),
  );
  return state;
}

export async function readLabState(): Promise<LabState> {
  return JSON.parse(await readFile(stateFile, "utf8")) as LabState;
}

export function buildLabEnv(state: LabState, extra: Record<string, string> = {}): NodeJS.ProcessEnv {
  return {
    PATH: `${binDir}${delimiter}${process.env.PATH ?? "/usr/bin:/bin"}`,
    HOME: dir,
    OFFSITE_W_AK: state.offsite.creds.writer.accessKeyId,
    OFFSITE_W_SK: state.offsite.creds.writer.secretAccessKey,
    OFFSITE_R_AK: state.offsite.creds.reader.accessKeyId,
    OFFSITE_R_SK: state.offsite.creds.reader.secretAccessKey,
    OFFSITE_P_AK: state.offsite.creds.pruner.accessKeyId,
    OFFSITE_P_SK: state.offsite.creds.pruner.secretAccessKey,
    SECOND_W_AK: state.second.creds.writer.accessKeyId,
    SECOND_W_SK: state.second.creds.writer.secretAccessKey,
    SECOND_R_AK: state.second.creds.reader.accessKeyId,
    SECOND_R_SK: state.second.creds.reader.secretAccessKey,
    SECOND_P_AK: state.second.creds.pruner.accessKeyId,
    SECOND_P_SK: state.second.creds.pruner.secretAccessKey,
    ...extra,
  };
}

export function buildLabConfig(
  state: LabState,
  opts: {
    cluster: string;
    publicKey?: string;
    includeSecond?: boolean;
    checks?: { name: string; sql: string }[];
    sourceContainer?: string;
    pollSeconds?: number;
    heartbeatSeconds?: number;
  },
) {
  const targets = [
    {
      name: "offsite",
      bucket: state.offsite.bucket,
      endpoint: state.offsite.endpoint,
      region: "us-east-1",
      failureDomain: "lab-offsite",
      required: true,
      credentialsEnv: {
        writer: { accessKey: "OFFSITE_W_AK", secretKey: "OFFSITE_W_SK" },
        reader: { accessKey: "OFFSITE_R_AK", secretKey: "OFFSITE_R_SK" },
        pruner: { accessKey: "OFFSITE_P_AK", secretKey: "OFFSITE_P_SK" },
      },
    },
  ];
  if (opts.includeSecond) {
    targets.push({
      name: "second",
      bucket: state.second.bucket,
      endpoint: state.second.endpoint,
      region: "us-east-1",
      failureDomain: "lab-second",
      required: false,
      credentialsEnv: {
        writer: { accessKey: "SECOND_W_AK", secretKey: "SECOND_W_SK" },
        reader: { accessKey: "SECOND_R_AK", secretKey: "SECOND_R_SK" },
        pruner: { accessKey: "SECOND_P_AK", secretKey: "SECOND_P_SK" },
      },
    });
  }
  return {
    tenant: "lab",
    cluster: opts.cluster,
    profile: "standard" as const,
    source: {
      transport: "docker" as const,
      container: opts.sourceContainer ?? primary,
      pgdata: PGDATA_SIBLING,
      spool: SPOOL_SIBLING,
      role: "sentbase_archive",
      replicationRole: "sentbase_backup",
      failureDomain: "lab-primary",
    },
    targets,
    encryption: opts.publicKey
      ? { mode: "sbenc1" as const, publicKey: opts.publicKey }
      : { mode: "none" as const },
    schedule: {
      pollSeconds: opts.pollSeconds ?? 2,
      heartbeatSeconds: opts.heartbeatSeconds ?? 10,
      baseBackup: "daily" as const,
    },
    retention: { baseBackups: 7 },
    checks: opts.checks ?? [],
  };
}

export function buildRestoreTargetConfig(container = restore) {
  return {
    transport: "docker" as const,
    container,
    pgdata: RESTORE_PGDATA,
    stagingDir: RESTORE_STAGING,
    postgresOptions: [],
  };
}

export async function down(): Promise<void> {
  for (const name of [primary, restore, s3Offsite, s3Second]) {
    if (await exists(name)) await docker(["rm", "-f", "-v", name], 120_000);
  }
  if (await networkExists(network)) await docker(["network", "rm", network], 60_000);
  for (const volume of [primaryVolume, restoreVolume, s3OffsiteVolume, s3SecondVolume]) {
    try {
      await docker(["volume", "rm", "-f", volume], 60_000);
    } catch {
      // A volume already removed is the desired end state.
    }
  }
  await rm(stateFile, { force: true });
  console.log("recovery lab is down");
}

// Only dispatch when this file is the entry point: `pin.ts` and the scenario tools import helpers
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
