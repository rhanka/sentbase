import { execFile as execFileCb } from "node:child_process";
import { mkdir, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import {
  checkReceipt,
  ExecTransport,
  generateKeyPair,
  makeRunCommand,
  parseConfig,
  parseTargetConfig,
  rtoMinutes,
  runArchive,
  runBackup,
  runRestore,
  S3Client,
  type CredentialRole,
  type TargetConfig,
} from "../../packages/sentbase-recovery/src/index.js";
import {
  dir,
  docker,
  labExecFile,
  labExecFileBytes,
  labResolver,
  labSpawn,
  preflight,
  primary,
  SPOOL_SIBLING,
  writeReceipt,
} from "./common.js";
import {
  buildLabConfig,
  buildLabEnv,
  buildRestoreTargetConfig,
  execPgSql,
  readLabState,
  recreatePrimary,
  recreateRestore,
} from "./lab.js";

/**
 * `lab-recovery-drill` (scenario S10 / receipt R2): timed restore of a synthetic database of the requested
 * size (`SIZE_GB`, default 1) on the disposable local Docker lab. Measures per-phase timings, plaintext and
 * ciphertext bytes, sustained MiB/s per phase, and the minimum link rate for the profile RTO.
 */

export interface DrillPlan {
  sizeGb: number;
  rows: number;
  /** Bytes the lab must be able to hold: the source volume, the bucket and the restore volume. */
  bytes: number;
}

const ROW_BYTES = 1024;

export function planDrill(sizeGb: number): DrillPlan {
  if (!Number.isFinite(sizeGb) || sizeGb <= 0 || sizeGb > 64) {
    throw new Error(`drill size must be between 0 and 64 GB, got ${sizeGb}`);
  }
  const bytes = Math.round(sizeGb * 1024 ** 3);
  return { sizeGb, rows: Math.ceil(bytes / ROW_BYTES), bytes };
}

export function drillReceipt(input: {
  plan: DrillPlan;
  receipt: {
    timings: Record<string, number>;
    rates: Record<string, number>;
    totals: { plaintextBytes: number; ciphertextBytes: number };
  };
  at: string;
}): Record<string, unknown> {
  const { plan, receipt } = input;
  const rtoSeconds = 2 * 60 * 60;
  return {
    scenario: "S10",
    synthetic: true,
    at: input.at,
    sizeGb: plan.sizeGb,
    rows: plan.rows,
    timings: receipt.timings,
    // Per-phase rates come from the restore receipt, which measures bytes where they move (base
    // download and WAL fetch in ciphertext, extract in plaintext tar bytes, 0 elsewhere) instead
    // of recomputing every phase from the planned database size.
    rates: receipt.rates,
    plaintextBytes: receipt.totals.plaintextBytes,
    ciphertextBytes: receipt.totals.ciphertextBytes,
    // The link that carries the restore moves ciphertext, not plaintext: size the operator-host
    // link from total ciphertext bytes inside the RTO budget, at 70 % usable throughput.
    minimumLinkMbps:
      Math.ceil(((receipt.totals.ciphertextBytes * 8) / (rtoSeconds * 0.7) / 1_000_000) * 10) / 10,
  };
}

async function gitSha(): Promise<string> {
  try {
    const { stdout } = await promisify(execFileCb)("git", ["rev-parse", "--short", "HEAD"], { timeout: 10_000 });
    return stdout.trim() || "unknown";
  } catch {
    return "unknown";
  }
}

async function runDrill(sizeGb: number): Promise<void> {
  await preflight();
  const plan = planDrill(sizeGb);
  const state = await readLabState();
  const sha = await gitSha();
  const env = buildLabEnv(state);
  // The drill runs the same bound bytes as a tenant: docker and s5cmd pinned by the files on disk.
  const resolver = labResolver();
  const makeS3 = (target: TargetConfig, role: CredentialRole, prefix: string) =>
    new S3Client({ target, role, prefix, env, execFile: labExecFile, binding: resolver.binding("s5cmd") });

  // Design §9: timed runs use archive_timeout = 300.
  await recreatePrimary(300);
  await recreateRestore();

  const keys = generateKeyPair();
  const rawCfg = buildLabConfig(state, {
    cluster: "s10-drill",
    publicKey: keys.publicKey,
    pollSeconds: 1,
    checks: [{ name: "drill-rows", sql: "SELECT count(*) FROM drill_data" }],
  });
  const config = parseConfig(rawCfg);
  const cfgDir = join(dir, "configs");
  await mkdir(cfgDir, { recursive: true, mode: 0o700 });
  const cfgPath = join(cfgDir, "s10.json");
  await writeFile(cfgPath, JSON.stringify(rawCfg, null, 2) + "\n", { mode: 0o600 });

  const cli = makeRunCommand({ env, resolver });
  const initRes = await cli({ command: ["init"], options: { config: cfgPath } });
  if (initRes.exitCode !== 0) throw new Error(`S10 init failed: ${initRes.stdout}`);

  // Generate synthetic database of ~sizeGb using ~1 KiB rows (832-byte payload + tuple overhead ≈ 1 KiB).
  await execPgSql(primary, "CREATE TABLE drill_data (id bigint primary key, payload text not null)");
  await execPgSql(
    primary,
    `INSERT INTO drill_data SELECT g, repeat(md5(g::text), 26) FROM generate_series(1, ${plan.rows}) AS g`,
    "sentbase_archive",
    300_000,
  );
  await execPgSql(primary, "CHECKPOINT", "sentbase_archive", 120_000);
  const dbSizeBytes = Number((await execPgSql(primary, "SELECT pg_database_size(current_database())")).trim());

  const transport = new ExecTransport({
    execFile: labExecFile,
    execFileBytes: labExecFileBytes,
    spawn: labSpawn,
    source: config.source,
    binding: resolver.binding("docker"),
  });

  const ac = new AbortController();
  const archiver = runArchive({ config, once: false, transport, makeS3, signal: ac.signal });
  let backupRes;
  try {
    backupRes = await runBackup({ config, transport, makeS3 });
    if (backupRes.exitCode !== 0 || !backupRes.record) {
      throw new Error(`S10 backup failed (${backupRes.exitCode}): ${backupRes.error}`);
    }
    const seg = (await execPgSql(primary, "SELECT pg_walfile_name(pg_current_wal_insert_lsn())")).trim();
    await execPgSql(primary, "SELECT pg_switch_wal()");
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const last = (await execPgSql(primary, "SELECT COALESCE(last_archived_wal, '') FROM pg_stat_archiver")).trim();
      if (last >= seg) break;
      await sleep(250);
    }
    const drainDeadline = Date.now() + 60_000;
    while (Date.now() < drainDeadline) {
      const out = await docker(["exec", "-u", "postgres", primary, "ls", "-1A", SPOOL_SIBLING], 30_000);
      const left = out
        .split(/\r?\n/)
        .map((s) => s.trim())
        .filter((s) => s.length > 0 && s !== "." && s !== ".." && !s.endsWith(".tmp"));
      if (left.length === 0) break;
      await sleep(300);
    }
  } finally {
    ac.abort();
    await archiver.catch(() => {});
  }

  const targetConfig = parseTargetConfig(buildRestoreTargetConfig(), config.source);
  const targetTransport = new ExecTransport({
    execFile: labExecFile,
    execFileBytes: labExecFileBytes,
    spawn: labSpawn,
    source: {
      ...config.source,
      transport: targetConfig.transport,
      container: targetConfig.container,
      pgdata: targetConfig.pgdata,
      spool: targetConfig.stagingDir,
    },
    binding: resolver.binding("docker"),
  });

  const restoreRes = await runRestore({
    config,
    targetConfig,
    targetTime: "latest",
    allowEarlier: false,
    privateKeys: [keys.privateKey],
    targetTransport,
    makeS3,
    toolGitSha: sha,
    imageDigests: { postgres: state.images.postgres, versitygw: state.images.versitygw },
    synthetic: true,
  });
  if (restoreRes.exitCode !== 0 || !restoreRes.receipt) {
    throw new Error(`S10 restore failed (${restoreRes.exitCode}): ${restoreRes.error} | ${restoreRes.logTail ?? ""}`);
  }
  const rc = checkReceipt(restoreRes.receipt, { rtoMinutes: rtoMinutes(config.profile) });
  if (!rc.pass) throw new Error(`S10 receipt check failed: ${rc.findings.join("; ")}`);

  const summary = {
    ...drillReceipt({
      plan,
      receipt: restoreRes.receipt,
      at: new Date().toISOString(),
    }),
    measured: true,
    archiveTimeoutSeconds: 300,
    databaseSizeBytes: dbSizeBytes,
    backupDurationMs: backupRes.durationMs,
    backupParts: backupRes.record.parts.length,
    restoredRows: Number(restoreRes.checkResults[0]?.row ?? "0"),
    receipt: restoreRes.receipt,
  };
  await writeReceipt("S10", summary);
  await writeReceipt("R2-drill", restoreRes.receipt);
  console.log(JSON.stringify(summary, null, 2));
}

const entry = process.argv[1] === undefined ? null : resolve(process.argv[1]);
if (entry !== null && entry === fileURLToPath(import.meta.url)) {
  const index = process.argv.indexOf("--size-gb");
  const sizeGb = index === -1 ? 1 : Number(process.argv[index + 1]);
  await runDrill(sizeGb);
}
