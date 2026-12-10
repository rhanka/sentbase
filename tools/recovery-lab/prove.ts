import { execFile as execFileCb } from "node:child_process";
import { mkdir, readFile, stat, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import {
  archiveCommand,
  checkReceipt,
  ExecTransport,
  generateKeyPair,
  kidOf,
  makeRunCommand,
  objectPrefix,
  parseConfig,
  parseRecord,
  parseTargetConfig,
  PROFILES,
  rtoMinutes,
  runArchive,
  runBackup,
  runRestore,
  S3Client,
  verifyTarget,
  type ArchiveRunResult,
  type BaseBackupRecord,
  type CredentialRole,
  type RecoveryConfig,
  type RestoreTarget,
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
  primaryVolume,
  restore,
  RESTORE_PGDATA,
  runScenarios,
  S3_OFFSITE_PORT,
  S3_SECOND_PORT,
  s3Second,
  scenarioIds,
  SPOOL_SIBLING,
  writeReceipt,
  type ScenarioContext,
  type ScenarioId,
} from "./common.js";
import {
  buildLabConfig,
  buildLabEnv,
  buildRestoreTargetConfig,
  execPgSql,
  readLabState,
  recreatePrimary,
  recreateRestore,
  type LabState,
} from "./lab.js";
import { s3Call } from "./s3-admin.js";

/**
 * `lab-recovery-prove`: the 14 functional scenarios of design §10 (S1–S9, S11–S15; S10 is `drill.ts`).
 * Each scenario writes its own receipt in `tmp/recovery-lab/receipts/<Id>.json` and the suite stops at the
 * first failure.
 */

export interface Scenario {
  id: ScenarioId;
  title: string;
  run(): Promise<{ pass: boolean; detail: Record<string, unknown> }>;
}

const TITLES: Record<ScenarioId, string> = {
  S1: "base backup, workload, PITR to an instant between two markers",
  S2: "delete one archived segment",
  S3: "stop the runner past the RPO with writes",
  S4: "docker kill and volume removal of the primary, restore latest",
  S5: "archive and backup without the key; restore in a separate process with the escrowed key",
  S6: "restore with no key then with a different key",
  S7: "corrupt one byte of a WAL object and of a base part",
  S8: "key rotation between two base backups",
  S9: "archive_command retried after a failed mv, same name with other content, spool missing",
  S11: "no writes for longer than the RPO, then PITR inside the idle period",
  S12: "archive and backup against the restored database hit the fence",
  S13: "second runner, pre-existing object with another size, doctor with the writer key",
  S14: "base backups stop while archiving continues",
  S15: "optional target down during archiving, then replicate",
};

export function scenarios(implementations: Partial<Record<ScenarioId, Scenario["run"]>> = {}): Scenario[] {
  return scenarioIds().map((id) => {
    const key = id as ScenarioId;
    return {
      id: key,
      title: TITLES[key],
      run:
        implementations[key] ??
        (async () => {
          throw new Error(`scenario ${key} is not implemented in this build; see design §10`);
        }),
    };
  });
}

export function makeContext(
  list: readonly Scenario[],
  write: (name: string, value: unknown) => Promise<string> = writeReceipt,
): ScenarioContext {
  const byId = new Map(list.map((scenario) => [scenario.id, scenario]));
  const outcomes = new Map<ScenarioId, { pass: boolean; detail: Record<string, unknown> }>();
  return {
    async run(id) {
      const scenario = byId.get(id);
      if (!scenario) throw new Error(`unknown scenario ${id}`);
      const outcome = await scenario.run();
      outcomes.set(id, outcome);
      return outcome;
    },
    async receipt(id) {
      await write(id, {
        scenario: id,
        title: byId.get(id)?.title ?? null,
        at: new Date().toISOString(),
        ...outcomes.get(id),
      });
    },
  };
}

// ----- Live scenario helpers ------------------------------------------------

const CLOCK_SQL = "SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')";

/** The binding every lab child runs under: the docker client and s5cmd pinned by the bytes on disk. */
const resolver = labResolver();

function makeTransport(config: RecoveryConfig): ExecTransport {
  return new ExecTransport({
    execFile: labExecFile,
    execFileBytes: labExecFileBytes,
    spawn: labSpawn,
    source: config.source,
    binding: resolver.binding("docker"),
  });
}

function makeTargetTransport(
  config: RecoveryConfig,
  target: RestoreTarget = buildRestoreTargetConfig(),
): ExecTransport {
  return new ExecTransport({
    execFile: labExecFile,
    execFileBytes: labExecFileBytes,
    spawn: labSpawn,
    source: {
      ...config.source,
      transport: target.transport,
      container: target.container,
      pgdata: target.pgdata,
      spool: target.stagingDir,
    },
    binding: resolver.binding("docker"),
  });
}

function makeS3Factory(env: NodeJS.ProcessEnv) {
  return (target: TargetConfig, role: CredentialRole, prefix: string) =>
    new S3Client({ target, role, prefix, env, execFile: labExecFile, binding: resolver.binding("s5cmd") });
}

async function listSpool(container = primary): Promise<string[]> {
  const out = await docker(["exec", "-u", "postgres", container, "ls", "-1A", SPOOL_SIBLING], 30_000);
  return out
    .split(/\r?\n/)
    .map((s) => s.trim())
    .filter((s) => s.length > 0 && s !== "." && s !== "..");
}

async function clearSpool(container = primary): Promise<void> {
  await docker(["exec", "-u", "postgres", container, "sh", "-ec", `rm -rf "${SPOOL_SIBLING}"/* "${SPOOL_SIBLING}"/.* 2>/dev/null || true`], 30_000);
}

async function switchAndWaitSpool(container = primary): Promise<string> {
  // pg_switch_wal() is a no-op when nothing was written since the last switch, so the segment would never
  // be archived; commit one row first so the current segment is never empty.
  await execPgSql(container, "CREATE TABLE IF NOT EXISTS lab_wal_tick(at timestamptz); INSERT INTO lab_wal_tick VALUES (now())");
  const seg = (await execPgSql(container, "SELECT pg_walfile_name(pg_current_wal_insert_lsn())")).trim();
  await execPgSql(container, "SELECT pg_switch_wal()");
  const deadline = Date.now() + 60_000;
  while (Date.now() < deadline) {
    const last = (await execPgSql(container, "SELECT COALESCE(last_archived_wal, '') FROM pg_stat_archiver")).trim();
    if (last >= seg && /^[0-9A-F]{24}$/.test(last)) return seg;
    await sleep(250);
  }
  throw new Error(`timed out waiting for PostgreSQL to spool segment ${seg}`);
}

async function waitSpoolEmpty(container = primary, timeoutMs = 45_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const items = (await listSpool(container)).filter((n) => !n.endsWith(".tmp"));
    if (items.length === 0) return;
    await sleep(300);
  }
  throw new Error(`spool was not drained within ${timeoutMs} ms`);
}

function startBackgroundArchiver(config: RecoveryConfig, env: NodeJS.ProcessEnv) {
  const ac = new AbortController();
  // P2-6: observe the runner immediately so a mid-run failure is recorded instead of escaping as
  // an uncaught rejection that kills the suite; one scenario failure stays one prove JSON failure.
  let observed: ArchiveRunResult | null = null;
  const promise: Promise<ArchiveRunResult> = runArchive({
    config,
    once: false,
    transport: makeTransport(config),
    makeS3: makeS3Factory(env),
    signal: ac.signal,
  }).then(
    (result) => {
      observed = result;
      return result;
    },
    (error) => {
      const detail = error instanceof Error ? error.message : String(error);
      observed = { exitCode: 1, lines: [], archived: [], degradedTargets: [], heartbeat: null, error: detail };
      return observed;
    },
  );
  return {
    stop: async () => {
      ac.abort();
      return promise;
    },
    promise,
    result: () => observed,
  };
}

async function writeConfigFile(name: string, obj: unknown): Promise<string> {
  const cfgDir = join(dir, "configs");
  await mkdir(cfgDir, { recursive: true, mode: 0o700 });
  const p = join(cfgDir, name);
  await writeFile(p, JSON.stringify(obj, null, 2) + "\n", { mode: 0o600 });
  return p;
}

async function gitSha(): Promise<string> {
  try {
    const { stdout } = await promisify(execFileCb)("git", ["rev-parse", "--short", "HEAD"], { timeout: 10_000 });
    return stdout.trim() || "unknown";
  } catch {
    return "unknown";
  }
}

async function runCliSubprocess(
  args: string[],
  env: NodeJS.ProcessEnv,
  timeoutMs = 180_000,
): Promise<{ code: number; stdout: string; stderr: string }> {
  const script =
    'import { main, runCommand } from "@sentropic/sentbase-recovery"; ' +
    "const r = await main(process.argv.slice(1), { run: runCommand }); " +
    "if (r.stdout) process.stdout.write(r.stdout); " +
    "if (r.stderr) process.stderr.write(r.stderr); " +
    "process.exitCode = r.exitCode;";
  try {
    const res = await promisify(execFileCb)(
      process.execPath,
      ["--conditions=@sentropic/source", "--import", "tsx", "-e", script, "--", ...args],
      { env, timeout: timeoutMs, maxBuffer: 64 * 1024 * 1024 },
    );
    return { code: 0, stdout: res.stdout, stderr: res.stderr };
  } catch (err) {
    const e = err as { code?: number; stdout?: string; stderr?: string };
    return {
      code: typeof e.code === "number" ? e.code : 1,
      stdout: e.stdout ?? "",
      stderr: e.stderr ?? "",
    };
  }
}

export function liveImplementations(state: LabState, sha: string): Record<ScenarioId, Scenario["run"]> {
  const env = buildLabEnv(state);
  const makeS3 = makeS3Factory(env);
  const imageDigests = { postgres: state.images.postgres, versitygw: state.images.versitygw };

  // Shared fixtures produced by S1 for S12/S14 and by S5 for S6.
  let s1Fixture: { config: RecoveryConfig; privateKey: string; backupRecord: BaseBackupRecord } | null = null;
  let s5Fixture: { config: RecoveryConfig; configPath: string; privateKey: string; kid: string } | null = null;

  return {
    async S1() {
      await clearSpool();
      const keys = generateKeyPair();
      const rawCfg = buildLabConfig(state, {
        cluster: "s1",
        publicKey: keys.publicKey,
        checks: [
          { name: "marker-a", sql: "SELECT count(*) FROM s1_markers WHERE tag = 'A'" },
          { name: "marker-b", sql: "SELECT count(*) FROM s1_markers WHERE tag = 'B'" },
        ],
      });
      const config = parseConfig(rawCfg);
      const cfgPath = await writeConfigFile("s1.json", rawCfg);
      const cli = makeRunCommand({ env, resolver });

      const doc = await cli({ command: ["doctor"], options: { config: cfgPath } });
      if (doc.exitCode !== 0) throw new Error(`S1 doctor failed (${doc.exitCode}): ${doc.stdout}`);

      const initRes = await cli({ command: ["init"], options: { config: cfgPath } });
      if (initRes.exitCode !== 0) throw new Error(`S1 init failed (${initRes.exitCode}): ${initRes.stdout}`);

      const archiver = startBackgroundArchiver(config, env);
      let backupRes;
      try {
        backupRes = await runBackup({ config, transport: makeTransport(config), makeS3 });
        if (backupRes.exitCode !== 0 || !backupRes.record) {
          throw new Error(`S1 backup run failed (${backupRes.exitCode}): ${backupRes.error}`);
        }
        await execPgSql(primary, "DROP TABLE IF EXISTS s1_markers; CREATE TABLE s1_markers (tag text primary key, ts timestamptz default clock_timestamp())");
        await execPgSql(primary, "INSERT INTO s1_markers(tag) VALUES ('A')");
        await sleep(500);
        const targetTime = (await execPgSql(primary, CLOCK_SQL)).trim();
        await sleep(500);
        await execPgSql(primary, "INSERT INTO s1_markers(tag) VALUES ('B')");
        await switchAndWaitSpool();
        await waitSpoolEmpty();
        await archiver.stop();

        // Confirm `.backup` object exists on S3 and spool is empty.
        const prefix = objectPrefix(config.tenant, config.cluster);
        const reader = makeS3(config.targets[0]!, "reader", prefix);
        const listed = await reader.ls(`${prefix}wal/`);
        const backupMeta = listed.filter((e) => e.key.endsWith(".backup.zst.sbenc"));
        const spoolLeft = (await listSpool()).filter((n) => !n.endsWith(".tmp"));
        if (backupMeta.length === 0) throw new Error("S1 expected .backup object in wal/");
        if (spoolLeft.length !== 0) throw new Error(`S1 expected empty spool, found ${spoolLeft.join(",")}`);

        await recreateRestore();
        const targetConfig = parseTargetConfig(buildRestoreTargetConfig(), config.source);
        const restoreRes = await runRestore({
          config,
          targetConfig,
          targetTime,
          allowEarlier: false,
          privateKeys: [keys.privateKey],
          targetTransport: makeTargetTransport(config, targetConfig),
          makeS3,
          toolGitSha: sha,
          imageDigests,
          synthetic: true,
        });
        if (restoreRes.exitCode !== 0 || !restoreRes.receipt) {
          throw new Error(`S1 restore failed (${restoreRes.exitCode}): ${restoreRes.error} | ${restoreRes.logTail ?? ""}`);
        }
        const checkA = restoreRes.checkResults.find((c) => c.name === "marker-a")?.row;
        const checkB = restoreRes.checkResults.find((c) => c.name === "marker-b")?.row;
        const rc = checkReceipt(restoreRes.receipt, { rtoMinutes: rtoMinutes(config.profile) });
        if (checkA !== "1" || checkB !== "0") {
          throw new Error(`S1 PITR markers mismatch: A=${checkA}, B=${checkB}`);
        }
        if (restoreRes.receipt.targetReached !== "instant" || !restoreRes.replayTimestamp) {
          throw new Error(`S1 did not capture paused replayTimestamp: ${JSON.stringify(restoreRes.receipt)}`);
        }
        if (!rc.pass) throw new Error(`S1 receipt check failed: ${rc.findings.join("; ")}`);

        s1Fixture = { config, privateKey: keys.privateKey, backupRecord: backupRes.record };
        return {
          pass: true,
          detail: {
            targetTime,
            replayTimestamp: restoreRes.replayTimestamp,
            backupObjectCount: backupMeta.length,
            spoolEmpty: true,
            markers: { A: checkA, B: checkB },
            receipt: restoreRes.receipt,
          },
        };
      } finally {
        await archiver.stop().catch(() => {});
      }
    },

    async S2() {
      await clearSpool();
      const keys = generateKeyPair();
      const rawCfg = buildLabConfig(state, {
        cluster: "s2",
        publicKey: keys.publicKey,
        checks: [
          { name: "m1", sql: "SELECT count(*) FROM s2_markers WHERE tag = 'M1'" },
          { name: "m2", sql: "SELECT count(*) FROM s2_markers WHERE tag = 'M2'" },
          { name: "m3", sql: "SELECT count(*) FROM s2_markers WHERE tag = 'M3'" },
        ],
      });
      const config = parseConfig(rawCfg);
      const cfgPath = await writeConfigFile("s2.json", rawCfg);
      const cli = makeRunCommand({ env, resolver });
      await cli({ command: ["init"], options: { config: cfgPath } });

      const archiver = startBackgroundArchiver(config, env);
      let deletedSeg: string;
      let targetPreM1: string;
      let targetAfter: string;
      try {
        const b = await runBackup({ config, transport: makeTransport(config), makeS3 });
        if (b.exitCode !== 0) throw new Error(`S2 backup failed: ${b.error}`);
        // Drain the base's own WAL range first, so every segment upload precedes the pre-M1
        // instant below and the P1-1 variant window is deterministic.
        await waitSpoolEmpty();
        // Instant after the backup drain, before M1's insert: M1's commit follows this target,
        // while the deleted middle segment lies beyond the staging window.
        // The table is created before the target so the before-gap restore can count markers (0, 0, 0).
        await execPgSql(primary, "DROP TABLE IF EXISTS s2_markers; CREATE TABLE s2_markers (tag text primary key)");
        targetPreM1 = (await execPgSql(primary, CLOCK_SQL)).trim();
        await execPgSql(primary, "INSERT INTO s2_markers(tag) VALUES ('M1')");
        await switchAndWaitSpool();
        await waitSpoolEmpty();
        await execPgSql(primary, "INSERT INTO s2_markers(tag) VALUES ('M2')");
        deletedSeg = await switchAndWaitSpool();
        await waitSpoolEmpty();
        await execPgSql(primary, "INSERT INTO s2_markers(tag) VALUES ('M3')");
        await switchAndWaitSpool();
        await waitSpoolEmpty();
        targetAfter = (await execPgSql(primary, CLOCK_SQL)).trim();
      } finally {
        await archiver.stop();
      }

      // Delete the middle archived segment using pruner role.
      const prefix = objectPrefix(config.tenant, config.cluster);
      const pruner = makeS3(config.targets[0]!, "pruner", prefix);
      const deletedKey = `${prefix}wal/00000001/${deletedSeg}.zst.sbenc`;
      await pruner.remove(deletedKey);

      const verifyRes = await cli({ command: ["verify"], options: { config: cfgPath, deep: false } });
      if (verifyRes.exitCode !== 3 || !verifyRes.stdout.includes(deletedSeg)) {
        throw new Error(`S2 verify expected exit 3 naming ${deletedSeg}, got ${verifyRes.exitCode}: ${verifyRes.stdout}`);
      }

      await recreateRestore();
      const targetConfig = parseTargetConfig(buildRestoreTargetConfig(), config.source);
      const refused = await runRestore({
        config,
        targetConfig,
        targetTime: targetAfter,
        allowEarlier: false,
        privateKeys: [keys.privateKey],
        targetTransport: makeTargetTransport(config, targetConfig),
        makeS3,
        toolGitSha: sha,
        imageDigests,
        synthetic: true,
      });
      if (refused.exitCode !== 3 || !(refused.error ?? "").includes(deletedSeg)) {
        throw new Error(`S2 restore without --allow-earlier should refuse naming ${deletedSeg}: ${refused.error}`);
      }

      await recreateRestore();
      const earlier = await runRestore({
        config,
        targetConfig,
        targetTime: targetAfter,
        allowEarlier: true,
        privateKeys: [keys.privateKey],
        targetTransport: makeTargetTransport(config, targetConfig),
        makeS3,
        toolGitSha: sha,
        imageDigests,
        synthetic: true,
      });
      if (earlier.exitCode !== 0) {
        throw new Error(`S2 restore --allow-earlier failed: ${earlier.error} | ${earlier.logTail ?? ""}`);
      }
      const m1 = earlier.checkResults.find((c) => c.name === "m1")?.row;
      const m2 = earlier.checkResults.find((c) => c.name === "m2")?.row;
      const m3 = earlier.checkResults.find((c) => c.name === "m3")?.row;
      if (m1 !== "1" || m2 !== "0" || m3 !== "0") {
        throw new Error(`S2 --allow-earlier did not land before the gap: m1=${m1}, m2=${m2}, m3=${m3}`);
      }
      // A gap-truncated restore never borrows `latest`: the receipt keeps the requested instant,
      // says `earlier`, and names the first missing segment.
      if (earlier.receipt!.targetTime !== targetAfter) {
        throw new Error(`S2 --allow-earlier receipt must preserve the requested target time, got ${earlier.receipt!.targetTime}`);
      }
      if (earlier.receipt!.targetReached !== "earlier") {
        throw new Error(`S2 --allow-earlier receipt targetReached should be "earlier", got ${earlier.receipt!.targetReached}`);
      }
      if (earlier.receipt!.allowEarlier !== true || earlier.receipt!.gapSegment !== deletedSeg) {
        throw new Error(`S2 --allow-earlier receipt must carry allowEarlier with gapSegment ${deletedSeg}`);
      }
      const earlierRc = checkReceipt(earlier.receipt!, { rtoMinutes: rtoMinutes(config.profile) });
      if (!earlierRc.pass) throw new Error(`S2 --allow-earlier receipt check failed: ${earlierRc.findings.join("; ")}`);

      // P1-1 variant: the deleted segment is after T, so the restore pauses at T with
      // targetReached `instant` and no --allow-earlier. M1's commit follows the pre-M1 instant
      // while the middle segment lies beyond the zero-slack staging window, so contiguity holds.
      await recreateRestore();
      const beforeGap = await runRestore({
        config,
        targetConfig,
        targetTime: targetPreM1,
        allowEarlier: false,
        privateKeys: [keys.privateKey],
        targetTransport: makeTargetTransport(config, targetConfig),
        makeS3,
        walWindowSlackMs: 0,
        toolGitSha: sha,
        imageDigests,
        synthetic: true,
      });
      if (beforeGap.exitCode !== 0 || !beforeGap.receipt) {
        throw new Error(`S2 before-gap restore failed (${beforeGap.exitCode}): ${beforeGap.error} | ${beforeGap.logTail ?? ""}`);
      }
      if (beforeGap.receipt.targetReached !== "instant" || beforeGap.receipt.targetTime !== targetPreM1) {
        throw new Error(`S2 before-gap restore should pause at T with instant, got ${JSON.stringify(beforeGap.receipt)}`);
      }
      if (beforeGap.receipt.allowEarlier !== undefined || beforeGap.receipt.gapSegment !== undefined) {
        throw new Error(`S2 before-gap receipt must not carry gap-truncation fields`);
      }
      const vm1 = beforeGap.checkResults.find((c) => c.name === "m1")?.row;
      const vm2 = beforeGap.checkResults.find((c) => c.name === "m2")?.row;
      const vm3 = beforeGap.checkResults.find((c) => c.name === "m3")?.row;
      if (vm1 !== "0" || vm2 !== "0" || vm3 !== "0") {
        throw new Error(`S2 before-gap markers mismatch: m1=${vm1}, m2=${vm2}, m3=${vm3}`);
      }
      const beforeRc = checkReceipt(beforeGap.receipt, { rtoMinutes: rtoMinutes(config.profile) });
      if (!beforeRc.pass) throw new Error(`S2 before-gap receipt check failed: ${beforeRc.findings.join("; ")}`);

      return {
        pass: true,
        detail: {
          deletedSeg,
          verifyExit: verifyRes.exitCode,
          refusedExit: refused.exitCode,
          lastContiguousSegment: refused.lastContiguousSegment,
          lastContiguousSegmentUploadedAt: refused.lastContiguousSegmentUploadedAt,
          allowEarlierMarkers: { m1, m2, m3 },
          allowEarlierReceipt: { targetReached: earlier.receipt!.targetReached, gapSegment: earlier.receipt!.gapSegment },
          beforeGapTarget: targetPreM1,
          beforeGapMarkers: { m1: vm1, m2: vm2, m3: vm3 },
          beforeGapTargetReached: beforeGap.receipt.targetReached,
        },
      };
    },

    async S3() {
      await clearSpool();
      const keys = generateKeyPair();
      const rawCfg = buildLabConfig(state, {
        cluster: "s3",
        publicKey: keys.publicKey,
        checks: [
          { name: "o2", sql: "SELECT count(*) FROM s3_markers WHERE tag = 'O2'" },
          { name: "o3", sql: "SELECT count(*) FROM s3_markers WHERE tag = 'O3'" },
        ],
      });
      const config = parseConfig(rawCfg);
      const cfgPath = await writeConfigFile("s3.json", rawCfg);
      const cli = makeRunCommand({ env, resolver });
      await cli({ command: ["init"], options: { config: cfgPath } });

      const archiver = startBackgroundArchiver(config, env);
      try {
        const b = await runBackup({ config, transport: makeTransport(config), makeS3 });
        if (b.exitCode !== 0) throw new Error(`S3 backup failed: ${b.error}`);
        await execPgSql(primary, "DROP TABLE IF EXISTS s3_markers; CREATE TABLE s3_markers (tag text primary key)");
        await waitSpoolEmpty();
      } finally {
        await archiver.stop();
      }

      // Runner is now STOPPED: perform writes across two switched segments so they accumulate in spool.
      await execPgSql(primary, "INSERT INTO s3_markers(tag) VALUES ('O1')");
      const segA = await switchAndWaitSpool();
      await execPgSql(primary, "INSERT INTO s3_markers(tag) VALUES ('O2')");
      await sleep(500);
      const targetOutage = (await execPgSql(primary, CLOCK_SQL)).trim();
      await sleep(500);
      await execPgSql(primary, "INSERT INTO s3_markers(tag) VALUES ('O3')");
      const segB = await switchAndWaitSpool();

      const spooled = await listSpool();
      if (!spooled.includes(segA) || !spooled.includes(segB)) {
        throw new Error(`S3 expected ${segA} and ${segB} intact in spool, found ${spooled.join(",")}`);
      }

      // Check freshness past RPO (15 min) while runner is stopped (clock advanced 20 min).
      const cliPastRpo = makeRunCommand({ env, resolver, now: () => Date.now() + 20 * 60_000 });
      const staleVerify = await cliPastRpo({ command: ["verify"], options: { config: cfgPath, deep: false } });
      if (staleVerify.exitCode !== 3 || !staleVerify.stdout.includes("freshness")) {
        throw new Error(`S3 verify past RPO expected exit 3 freshness, got ${staleVerify.exitCode}: ${staleVerify.stdout}`);
      }

      // Wait 2s so drained segments carry LastModified strictly after targetOutage (simulating post-outage upload skew).
      await sleep(2000);
      const drainRes = await runArchive({
        config,
        once: true,
        transport: makeTransport(config),
        makeS3,
      });
      if (drainRes.exitCode !== 0) throw new Error(`S3 restart drain failed: ${drainRes.error}`);

      const cleanVerify = await cli({ command: ["verify"], options: { config: cfgPath, deep: false } });
      if (cleanVerify.exitCode !== 0) {
        throw new Error(`S3 verify after drain expected exit 0, got ${cleanVerify.exitCode}: ${cleanVerify.stdout}`);
      }

      // Restore to targetOutage with slackMs=0 so initial window stops at segA (late LastModified > targetOutage)
      // and PostgreSQL genuinely exercises the widen-and-retry path to stage segB!
      await recreateRestore();
      const targetConfig = parseTargetConfig(buildRestoreTargetConfig(), config.source);
      const restoreRes = await runRestore({
        config,
        targetConfig,
        targetTime: targetOutage,
        allowEarlier: false,
        privateKeys: [keys.privateKey],
        targetTransport: makeTargetTransport(config, targetConfig),
        makeS3,
        walWindowSlackMs: 0,
        toolGitSha: sha,
        imageDigests,
        synthetic: true,
      });
      if (restoreRes.exitCode !== 0 || !restoreRes.receipt) {
        throw new Error(`S3 restore failed: ${restoreRes.error} | ${restoreRes.logTail ?? ""}`);
      }
      if (!restoreRes.widenedRetry) {
        throw new Error("S3 restore succeeded without exercising widen-and-retry path");
      }
      const o2 = restoreRes.checkResults.find((c) => c.name === "o2")?.row;
      const o3 = restoreRes.checkResults.find((c) => c.name === "o3")?.row;
      if (o2 !== "1" || o3 !== "0") throw new Error(`S3 markers mismatch: o2=${o2}, o3=${o3}`);
      const rc = checkReceipt(restoreRes.receipt, { rtoMinutes: rtoMinutes(config.profile) });
      if (!rc.pass) throw new Error(`S3 receipt check failed: ${rc.findings.join("; ")}`);

      return {
        pass: true,
        detail: {
          spooledDuringOutage: [segA, segB],
          staleVerifyExit: staleVerify.exitCode,
          recoveredVerifyExit: cleanVerify.exitCode,
          widenedRetry: restoreRes.widenedRetry,
          outageSimulatedSlackMs: 0,
          // The freshness leg reads a clock 20 minutes ahead of the lab's; nothing waits that long.
          simulatedClock: true,
          simulatedClockLegs: { staleVerifyPastRpoMinutes: 20 },
          targetOutage,
          markers: { o2, o3 },
        },
      };
    },

    async S4() {
      await clearSpool();
      const keys = generateKeyPair();
      const rawCfg = buildLabConfig(state, {
        cluster: "s4",
        publicKey: keys.publicKey,
        pollSeconds: 1,
        checks: [
          {
            name: "max-heartbeat",
            sql: "SELECT to_char(max(ts) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') FROM s4_heartbeat",
          },
          { name: "row-count", sql: "SELECT count(*) FROM s4_heartbeat" },
        ],
      });
      const config = parseConfig(rawCfg);
      const cfgPath = await writeConfigFile("s4.json", rawCfg);
      const cli = makeRunCommand({ env, resolver });
      await cli({ command: ["init"], options: { config: cfgPath } });

      const archiver = startBackgroundArchiver(config, env);
      let failureInstantMs = 0;
      try {
        const b = await runBackup({ config, transport: makeTransport(config), makeS3 });
        if (b.exitCode !== 0) throw new Error(`S4 backup failed: ${b.error}`);
        await execPgSql(
          primary,
          "DROP TABLE IF EXISTS s4_heartbeat; CREATE TABLE s4_heartbeat (seq serial primary key, ts timestamptz not null default clock_timestamp())",
        );
        // Write 1 heartbeat row/sec across 14s so archive_timeout=10 naturally triggers archival without manual pg_switch_wal.
        for (let i = 0; i < 14; i++) {
          await execPgSql(primary, "INSERT INTO s4_heartbeat DEFAULT VALUES");
          await sleep(1000);
        }
        // Record failure instant and immediately kill primary + delete its volume.
        failureInstantMs = Date.now();
        await docker(["kill", primary], 30_000);
        await docker(["rm", "-f", "-v", primary], 60_000);
        await docker(["volume", "rm", "-f", primaryVolume], 60_000);
      } finally {
        await archiver.stop().catch(() => {});
      }

      try {
        await recreateRestore();
        const targetConfig = parseTargetConfig(buildRestoreTargetConfig(), config.source);
        const restoreRes = await runRestore({
          config,
          targetConfig,
          targetTime: "latest",
          allowEarlier: false,
          privateKeys: [keys.privateKey],
          targetTransport: makeTargetTransport(config, targetConfig),
          makeS3,
          toolGitSha: sha,
          imageDigests,
          synthetic: true,
        });
        if (restoreRes.exitCode !== 0 || !restoreRes.receipt) {
          throw new Error(`S4 latest restore failed: ${restoreRes.error} | ${restoreRes.logTail ?? ""}`);
        }
        const maxHb = restoreRes.checkResults.find((c) => c.name === "max-heartbeat")?.row ?? "";
        const rowCount = restoreRes.checkResults.find((c) => c.name === "row-count")?.row ?? "0";
        const maxHbMs = Date.parse(maxHb);
        if (Number.isNaN(maxHbMs)) throw new Error(`S4 invalid max heartbeat timestamp: ${maxHb}`);
        const measuredRpoSeconds = Number(((failureInstantMs - maxHbMs) / 1000).toFixed(2));
        const rpoLimitSeconds = PROFILES[config.profile].rpoMinutes * 60;
        if (measuredRpoSeconds > rpoLimitSeconds) {
          throw new Error(`S4 measured RPO ${measuredRpoSeconds}s exceeds ${rpoLimitSeconds}s`);
        }
        const rc = checkReceipt(restoreRes.receipt, { rtoMinutes: rtoMinutes(config.profile) });
        if (!rc.pass) throw new Error(`S4 receipt check failed: ${rc.findings.join("; ")}`);

        return {
          pass: true,
          detail: {
            archiveTimeoutSeconds: 10,
            // Lab-only values: the runbook configures archive_timeout = 300 and a 30 s archiver poll, so
            // `measuredRpoSeconds` sizes nothing outside the lab.
            labParameters: { archiveTimeoutSeconds: 10, pollSeconds: 1, productionArchiveTimeoutSeconds: 300, productionPollSeconds: 30 },
            failureInstant: new Date(failureInstantMs).toISOString(),
            lastHeartbeatRow: maxHb,
            restoredRows: Number(rowCount),
            measuredRpoSeconds,
            rpoLimitSeconds,
            replayTimestamp: restoreRes.replayTimestamp,
            receipt: restoreRes.receipt,
          },
        };
      } finally {
        // Recreate primary cleanly for S5..S15!
        await recreatePrimary(10);
      }
    },

    async S5() {
      await clearSpool();
      const escrowFile = join(dir, "escrow-s5.key");
      await import("node:fs/promises").then((fs) => fs.rm(escrowFile, { force: true }));
      const keygenOut = await runCliSubprocess(["keygen", "--out", escrowFile], {
        PATH: env.PATH,
        HOME: env.HOME,
      });
      if (keygenOut.code !== 0) throw new Error(`S5 keygen failed: ${keygenOut.stderr}`);
      const keyInfo = JSON.parse(keygenOut.stdout) as { publicKey: string; kid: string };
      const escrowStat = await stat(escrowFile);
      const escrowMode = (escrowStat.mode & 0o777).toString(8).padStart(4, "0");
      if (escrowMode !== "0600") throw new Error(`S5 escrow key mode expected 0600, got ${escrowMode}`);

      const rawCfg = buildLabConfig(state, {
        cluster: "s5",
        publicKey: keyInfo.publicKey,
        checks: [{ name: "s5-marker", sql: "SELECT count(*) FROM s5_markers WHERE tag = 'ESCROW_OK'" }],
      });
      const config = parseConfig(rawCfg);
      const cfgPath = await writeConfigFile("s5.json", rawCfg);
      const targetPath = await writeConfigFile("s5-target.json", buildRestoreTargetConfig());

      // Writer-only environment: NO private key env var, NO reader/pruner credentials!
      const writerOnlyEnv: NodeJS.ProcessEnv = {
        PATH: env.PATH,
        HOME: env.HOME,
        OFFSITE_W_AK: state.offsite.creds.writer.accessKeyId,
        OFFSITE_W_SK: state.offsite.creds.writer.secretAccessKey,
      };
      const initSub = await runCliSubprocess(["init", "--config", cfgPath], writerOnlyEnv);
      if (initSub.code !== 0) throw new Error(`S5 init failed (${initSub.code}): ${initSub.stderr}`);

      const archiver = startBackgroundArchiver(config, writerOnlyEnv);
      try {
        const backupSub = await runCliSubprocess(["backup", "run", "--config", cfgPath], writerOnlyEnv);
        if (backupSub.code !== 0) throw new Error(`S5 backup run failed (${backupSub.code}): ${backupSub.stdout} ${backupSub.stderr}`);
        await execPgSql(primary, "DROP TABLE IF EXISTS s5_markers; CREATE TABLE s5_markers (tag text primary key)");
        await execPgSql(primary, "INSERT INTO s5_markers(tag) VALUES ('ESCROW_OK')");
        await switchAndWaitSpool();
        await waitSpoolEmpty();
      } finally {
        await archiver.stop();
      }

      // Separate restore process: ONLY config, target.json, reader credentials, and key loaded from 0600 escrow file!
      const privateKey = (await readFile(escrowFile, "utf8")).trim();
      const keyEnvName = `SENTBASE_RECOVERY_KEY_${keyInfo.kid.toUpperCase()}`;
      const restoreOnlyEnv: NodeJS.ProcessEnv = {
        PATH: env.PATH,
        HOME: env.HOME,
        SENTBASE_GIT_SHA: sha,
        OFFSITE_R_AK: state.offsite.creds.reader.accessKeyId,
        OFFSITE_R_SK: state.offsite.creds.reader.secretAccessKey,
        [keyEnvName]: privateKey,
      };
      await recreateRestore();
      const restoreSub = await runCliSubprocess(
        [
          "restore",
          "--config",
          cfgPath,
          "--into-config",
          targetPath,
          "--target-time",
          "latest",
          "--key-env",
          keyEnvName,
        ],
        restoreOnlyEnv,
      );
      if (restoreSub.code !== 0) {
        throw new Error(`S5 restore subprocess failed (${restoreSub.code}): ${restoreSub.stdout} ${restoreSub.stderr}`);
      }
      const parsed = JSON.parse(restoreSub.stdout) as {
        verdict: string;
        checkResults: { name: string; row: string }[];
      };
      if (parsed.verdict !== "pass" || parsed.checkResults[0]?.row !== "1") {
        throw new Error(`S5 restore check failed: ${restoreSub.stdout}`);
      }

      s5Fixture = { config, configPath: cfgPath, privateKey, kid: keyInfo.kid };
      return {
        pass: true,
        detail: {
          kid: keyInfo.kid,
          escrowMode,
          writerEnvHasKey: Object.keys(writerOnlyEnv).some((k) => k.startsWith("SENTBASE_RECOVERY_KEY_")),
          restoreExitCode: restoreSub.code,
          checkResults: parsed.checkResults,
        },
      };
    },

    async S6() {
      if (!s5Fixture) throw new Error("S6 requires S5 encrypted archive");
      const { config } = s5Fixture;
      const targetConfig = parseTargetConfig(buildRestoreTargetConfig(), config.source);

      // (1) No key
      await recreateRestore();
      const noKey = await runRestore({
        config,
        targetConfig,
        targetTime: "latest",
        allowEarlier: false,
        privateKeys: [],
        targetTransport: makeTargetTransport(config, targetConfig),
        makeS3,
      });
      const entriesAfterNoKey = await docker(
        ["exec", "-u", "postgres", restore, "sh", "-ec", `[ -d "${RESTORE_PGDATA}" ] && ls -A "${RESTORE_PGDATA}" || true`],
        30_000,
      );
      if (noKey.exitCode !== 3 || entriesAfterNoKey.trim() !== "") {
        throw new Error(`S6 no-key expected exit 3 and empty pgdata, got exit=${noKey.exitCode}, pgdata=${entriesAfterNoKey}`);
      }

      // (2) Different (wrong) key
      const wrong = generateKeyPair();
      await recreateRestore();
      const wrongKey = await runRestore({
        config,
        targetConfig,
        targetTime: "latest",
        allowEarlier: false,
        privateKeys: [wrong.privateKey],
        targetTransport: makeTargetTransport(config, targetConfig),
        makeS3,
      });
      const entriesAfterWrongKey = await docker(
        ["exec", "-u", "postgres", restore, "sh", "-ec", `[ -d "${RESTORE_PGDATA}" ] && ls -A "${RESTORE_PGDATA}" || true`],
        30_000,
      );
      if (wrongKey.exitCode !== 3 || entriesAfterWrongKey.trim() !== "") {
        throw new Error(
          `S6 wrong-key expected exit 3 and empty pgdata, got exit=${wrongKey.exitCode}, pgdata=${entriesAfterWrongKey}`,
        );
      }

      return {
        pass: true,
        detail: {
          noKeyExit: noKey.exitCode,
          noKeyPgdataEmpty: true,
          wrongKeyExit: wrongKey.exitCode,
          wrongKeyPgdataEmpty: true,
        },
      };
    },

    async S7() {
      await clearSpool();
      const keys = generateKeyPair();
      const rawCfg = buildLabConfig(state, { cluster: "s7", publicKey: keys.publicKey });
      const config = parseConfig(rawCfg);
      const cfgPath = await writeConfigFile("s7.json", rawCfg);
      const cli = makeRunCommand({ env: { ...env, S7_KEY: keys.privateKey }, resolver });
      await cli({ command: ["init"], options: { config: cfgPath } });

      const archiver = startBackgroundArchiver(config, env);
      let backupId = "";
      let walSeg = "";
      try {
        const b = await runBackup({ config, transport: makeTransport(config), makeS3 });
        if (b.exitCode !== 0 || !b.backupId) throw new Error(`S7 backup failed: ${b.error}`);
        backupId = b.backupId;
        await execPgSql(primary, "DROP TABLE IF EXISTS s7_t; CREATE TABLE s7_t (x int); INSERT INTO s7_t VALUES (1)");
        walSeg = await switchAndWaitSpool();
        await waitSpoolEmpty();
      } finally {
        await archiver.stop();
      }

      const prefix = objectPrefix(config.tenant, config.cluster);
      const reader = makeS3(config.targets[0]!, "reader", prefix);
      const walObjKey = `${prefix}wal/00000001/${walSeg}.zst.sbenc`;
      const partObjKey = `${prefix}base/${backupId}/part-00000.zst.sbenc`;
      const origWal = await reader.get(walObjKey);
      const origPart = await reader.get(partObjKey);
      const rootHost = `127.0.0.1:${S3_OFFSITE_PORT}`;
      const putRoot = async (key: string, body: Buffer) => {
        const res = await s3Call({
          host: rootHost,
          credentials: state.offsite.creds.root,
          method: "PUT",
          path: `/${state.offsite.bucket}/${key}`,
          body,
        });
        if (res.status >= 300) throw new Error(`root PUT ${key} failed: HTTP ${res.status}`);
      };

      // (1) Corrupt 1 byte of WAL object (same size)
      const badWal = Buffer.from(origWal);
      badWal[badWal.length - 1] = badWal[badWal.length - 1]! ^ 0xff;
      await putRoot(walObjKey, badWal);

      const shallowWal = await cli({ command: ["verify"], options: { config: cfgPath, deep: false } });
      const deepWal = await cli({ command: ["verify"], options: { config: cfgPath, deep: true, keyEnv: ["S7_KEY"] } });
      let deepNoKeyFailed = false;
      try {
        const res = await cli({ command: ["verify"], options: { config: cfgPath, deep: true } });
        deepNoKeyFailed = res.exitCode === 3;
      } catch {
        deepNoKeyFailed = true;
      }
      await recreateRestore();
      const targetConfig = parseTargetConfig(buildRestoreTargetConfig(), config.source);
      const restoreWal = await runRestore({
        config,
        targetConfig,
        targetTime: "latest",
        allowEarlier: false,
        privateKeys: [keys.privateKey],
        targetTransport: makeTargetTransport(config, targetConfig),
        makeS3,
      });
      if (shallowWal.exitCode !== 0 || deepWal.exitCode !== 3 || !deepNoKeyFailed || restoreWal.exitCode !== 3) {
        throw new Error(
          `S7 WAL corruption mismatch: shallow=${shallowWal.exitCode} deep=${deepWal.exitCode} noKey=${deepNoKeyFailed} restore=${restoreWal.exitCode}`,
        );
      }

      // Restore WAL, corrupt 1 byte of base part-00000 (same size)
      await putRoot(walObjKey, origWal);
      const badPart = Buffer.from(origPart);
      badPart[badPart.length - 1] = badPart[badPart.length - 1]! ^ 0xff;
      await putRoot(partObjKey, badPart);

      const shallowPart = await cli({ command: ["verify"], options: { config: cfgPath, deep: false } });
      const deepPart = await cli({ command: ["verify"], options: { config: cfgPath, deep: true, keyEnv: ["S7_KEY"] } });
      await recreateRestore();
      const restorePart = await runRestore({
        config,
        targetConfig,
        targetTime: "latest",
        allowEarlier: false,
        privateKeys: [keys.privateKey],
        targetTransport: makeTargetTransport(config, targetConfig),
        makeS3,
      });
      if (shallowPart.exitCode !== 0 || deepPart.exitCode !== 3 || restorePart.exitCode !== 3) {
        throw new Error(
          `S7 part corruption mismatch: shallow=${shallowPart.exitCode} deep=${deepPart.exitCode} restore=${restorePart.exitCode}`,
        );
      }

      // Restore part, truncate WAL object right after its sbenc1 header
      await putRoot(partObjKey, origPart);
      const headerLen = 8 + 16 + 32 + 7 + 2 + Buffer.byteLength(walObjKey, "utf8") + 32 + 16;
      await putRoot(walObjKey, origWal.subarray(0, headerLen));
      const deepTrunc = await cli({ command: ["verify"], options: { config: cfgPath, deep: true, keyEnv: ["S7_KEY"] } });
      await recreateRestore();
      const restoreTrunc = await runRestore({
        config,
        targetConfig,
        targetTime: "latest",
        allowEarlier: false,
        privateKeys: [keys.privateKey],
        targetTransport: makeTargetTransport(config, targetConfig),
        makeS3,
      });
      if (deepTrunc.exitCode !== 3 || restoreTrunc.exitCode !== 3) {
        throw new Error(`S7 truncation mismatch: deep=${deepTrunc.exitCode} restore=${restoreTrunc.exitCode}`);
      }

      return {
        pass: true,
        detail: {
          walBitFlip: { shallow: shallowWal.exitCode, deep: deepWal.exitCode, deepNoKeyFailed, restore: restoreWal.exitCode },
          partBitFlip: { shallow: shallowPart.exitCode, deep: deepPart.exitCode, restore: restorePart.exitCode },
          walTruncatedAfterHeader: { deep: deepTrunc.exitCode, restore: restoreTrunc.exitCode },
        },
      };
    },

    async S8() {
      await clearSpool();
      const k1 = generateKeyPair();
      const k2 = generateKeyPair();
      const checks = [
        { name: "r1", sql: "SELECT count(*) FROM s8_markers WHERE tag = 'R1'" },
        { name: "r2", sql: "SELECT count(*) FROM s8_markers WHERE tag = 'R2'" },
        { name: "r3", sql: "SELECT count(*) FROM s8_markers WHERE tag = 'R3'" },
      ];
      const rawCfg1 = buildLabConfig(state, { cluster: "s8", publicKey: k1.publicKey, checks });
      const cfg1 = parseConfig(rawCfg1);
      const cfg1Path = await writeConfigFile("s8-k1.json", rawCfg1);
      const cli = makeRunCommand({ env, resolver });
      await cli({ command: ["init"], options: { config: cfg1Path } });

      let tBetween = "";
      const arch1 = startBackgroundArchiver(cfg1, env);
      try {
        const b1 = await runBackup({ config: cfg1, transport: makeTransport(cfg1), makeS3 });
        if (b1.exitCode !== 0) throw new Error(`S8 base 1 failed: ${b1.error}`);
        await execPgSql(primary, "DROP TABLE IF EXISTS s8_markers; CREATE TABLE s8_markers (tag text primary key)");
        await execPgSql(primary, "INSERT INTO s8_markers(tag) VALUES ('R1')");
        await switchAndWaitSpool();
        await waitSpoolEmpty();
        await sleep(500);
        tBetween = (await execPgSql(primary, CLOCK_SQL)).trim();
        await sleep(500);
      } finally {
        await arch1.stop();
      }

      // Rotate public key to k2, archive WAL across rotation, take base 2 with k2!
      const rawCfg2 = buildLabConfig(state, { cluster: "s8", publicKey: k2.publicKey, checks });
      const cfg2 = parseConfig(rawCfg2);
      const arch2 = startBackgroundArchiver(cfg2, env);
      try {
        await execPgSql(primary, "INSERT INTO s8_markers(tag) VALUES ('R2')");
        await switchAndWaitSpool();
        await waitSpoolEmpty();
        const b2 = await runBackup({ config: cfg2, transport: makeTransport(cfg2), makeS3 });
        if (b2.exitCode !== 0) throw new Error(`S8 base 2 failed: ${b2.error}`);
        await execPgSql(primary, "INSERT INTO s8_markers(tag) VALUES ('R3')");
        await switchAndWaitSpool();
        await waitSpoolEmpty();
      } finally {
        await arch2.stop();
      }

      const targetConfig = parseTargetConfig(buildRestoreTargetConfig(), cfg2.source);

      // (1) Restore latest with both keys -> R1, R2, R3 present
      await recreateRestore();
      const latestBoth = await runRestore({
        config: cfg2,
        targetConfig,
        targetTime: "latest",
        allowEarlier: false,
        privateKeys: [k1.privateKey, k2.privateKey],
        targetTransport: makeTargetTransport(cfg2, targetConfig),
        makeS3,
        toolGitSha: sha,
        imageDigests,
        synthetic: true,
      });
      if (latestBoth.exitCode !== 0) throw new Error(`S8 latest with both keys failed: ${latestBoth.error}`);
      const latestMap = Object.fromEntries(latestBoth.checkResults.map((c) => [c.name, c.row]));
      if (latestMap.r1 !== "1" || latestMap.r2 !== "1" || latestMap.r3 !== "1") {
        throw new Error(`S8 latest markers mismatch: ${JSON.stringify(latestMap)}`);
      }

      // (2) Restore to tBetween (base 1 k1 + k1/k2 WAL) with both keys -> R1=1, R2=0, R3=0
      await recreateRestore();
      const acrossBoth = await runRestore({
        config: cfg2,
        targetConfig,
        targetTime: tBetween,
        allowEarlier: false,
        privateKeys: [k1.privateKey, k2.privateKey],
        targetTransport: makeTargetTransport(cfg2, targetConfig),
        makeS3,
        toolGitSha: sha,
        imageDigests,
        synthetic: true,
      });
      if (acrossBoth.exitCode !== 0) throw new Error(`S8 PITR across rotation failed: ${acrossBoth.error}`);
      const acrossMap = Object.fromEntries(acrossBoth.checkResults.map((c) => [c.name, c.row]));
      if (acrossMap.r1 !== "1" || acrossMap.r2 !== "0" || acrossMap.r3 !== "0") {
        throw new Error(`S8 across markers mismatch: ${JSON.stringify(acrossMap)}`);
      }

      // (3) Restore latest with ONLY old key k1 -> refused (exit 3)
      await recreateRestore();
      const oldKeyOnly = await runRestore({
        config: cfg2,
        targetConfig,
        targetTime: "latest",
        allowEarlier: false,
        privateKeys: [k1.privateKey],
        targetTransport: makeTargetTransport(cfg2, targetConfig),
        makeS3,
      });
      if (oldKeyOnly.exitCode !== 3) {
        throw new Error(`S8 restore with only old key expected exit 3, got ${oldKeyOnly.exitCode}`);
      }

      return {
        pass: true,
        detail: {
          kid1: kidOf(k1.publicKey),
          kid2: kidOf(k2.publicKey),
          latestWithBothKeys: latestMap,
          pitrAcrossRotation: acrossMap,
          oldKeyOnlyExit: oldKeyOnly.exitCode,
        },
      };
    },

    async S9() {
      const testSpool = "/var/lib/postgresql/data/sentbase-spool-s9";
      const srcA = "/var/lib/postgresql/data/s9-src-a";
      const srcB = "/var/lib/postgresql/data/s9-src-b";
      const rendered = archiveCommand(testSpool);
      const runArch = async (src: string, name: string): Promise<number> => {
        const script = rendered.replaceAll("%p", src).replaceAll("%f", name);
        try {
          await docker(["exec", "-u", "postgres", primary, "sh", "-c", script], 30_000);
          return 0;
        } catch {
          return 1;
        }
      };

      try {
        await docker(
          [
            "exec",
            "-u",
            "postgres",
            primary,
            "sh",
            "-ec",
            `rm -rf "${testSpool}" && mkdir -p "${testSpool}" && printf 'content-A' > "${srcA}" && printf 'content-B' > "${srcB}" && printf 'stale-tmp' > "${testSpool}/.TESTSEG.tmp"`,
          ],
          30_000,
        );
        // Case 1: retry after simulated failed mv (stale .tmp present), then idempotent rerun
        const retryCode = await runArch(srcA, "TESTSEG");
        const idemCode = await runArch(srcA, "TESTSEG");
        const after1 = await docker(["exec", "-u", "postgres", primary, "cat", `${testSpool}/TESTSEG`], 30_000);

        // Case 2: same name with different content -> must return non-zero and keep original bytes untouched
        const conflictCode = await runArch(srcB, "TESTSEG");
        const after2 = await docker(["exec", "-u", "postgres", primary, "cat", `${testSpool}/TESTSEG`], 30_000);

        // Case 3: spool directory missing -> must return non-zero
        await docker(["exec", "-u", "postgres", primary, "rm", "-rf", testSpool], 30_000);
        const missingCode = await runArch(srcA, "TESTSEG");

        if (
          retryCode !== 0 ||
          idemCode !== 0 ||
          after1 !== "content-A" ||
          conflictCode === 0 ||
          after2 !== "content-A" ||
          missingCode === 0
        ) {
          throw new Error(
            `S9 failed: retry=${retryCode} idem=${idemCode} conflict=${conflictCode} missing=${missingCode} after2=${after2}`,
          );
        }
        return {
          pass: true,
          detail: { retryCode, idemCode, conflictCode, missingCode, preservedOriginal: after2 === "content-A" },
        };
      } finally {
        await docker(
          ["exec", "-u", "postgres", primary, "rm", "-rf", testSpool, srcA, srcB],
          30_000,
        ).catch(() => {});
      }
    },

    async S11() {
      await clearSpool();
      const keys = generateKeyPair();
      const rawCfg = buildLabConfig(state, {
        cluster: "s11",
        publicKey: keys.publicKey,
        checks: [{ name: "idle-row", sql: "SELECT count(*) FROM s11_idle WHERE tag = 'BEFORE_IDLE'" }],
      });
      const config = parseConfig(rawCfg);
      const cfgPath = await writeConfigFile("s11.json", rawCfg);
      const cli = makeRunCommand({ env, resolver });
      await cli({ command: ["init"], options: { config: cfgPath } });

      const archiver = startBackgroundArchiver(config, env);
      try {
        const b = await runBackup({ config, transport: makeTransport(config), makeS3 });
        if (b.exitCode !== 0) throw new Error(`S11 backup failed: ${b.error}`);
        await execPgSql(primary, "DROP TABLE IF EXISTS s11_idle; CREATE TABLE s11_idle (tag text primary key)");
        await execPgSql(primary, "INSERT INTO s11_idle(tag) VALUES ('BEFORE_IDLE')");
        await switchAndWaitSpool();
        await waitSpoolEmpty();
      } finally {
        await archiver.stop();
      }

      // Idle DB: wait 1s, capture T_idle inside the idle period (zero writes after BEFORE_IDLE), wait 2s and emit fresh heartbeat.
      await sleep(1000);
      const tIdle = (await execPgSql(primary, CLOCK_SQL)).trim();
      await sleep(2000);
      const beatRes = await runArchive({
        config,
        once: true,
        transport: makeTransport(config),
        makeS3,
      });
      if (beatRes.exitCode !== 0 || !beatRes.heartbeat) {
        throw new Error(`S11 idle heartbeat failed: ${beatRes.error}`);
      }
      if (beatRes.heartbeat.unarchivedBytes !== 0 || beatRes.heartbeat.spoolDepth !== 0) {
        throw new Error(`S11 expected idle-clean heartbeat, got ${JSON.stringify(beatRes.heartbeat)}`);
      }

      // Simulate no writes for longer than the RPO (20 min > 15 min) while archiver heartbeat stays fresh (<5 min):
      // verifyTarget MUST stay 0 (idle-clean).
      const prefix = objectPrefix(config.tenant, config.cluster);
      const reader = makeS3(config.targets[0]!, "reader", prefix);
      const listed = await reader.ls(prefix);
      const futureNow = Date.now() + 20 * 60_000;
      const baseJson = listed.find((e) => e.key.endsWith("/backup.json"))!;
      const rec = parseRecord(await reader.get(baseJson.key));
      const idleReport = verifyTarget({
        target: {
          name: "offsite",
          required: true,
          objects: listed.map((e) => ({ name: e.key, bytes: e.size, lastModified: e.lastModified })),
          heartbeat: { ...beatRes.heartbeat, checkedAt: new Date(futureNow - 60_000).toISOString() },
        },
        tenant: config.tenant,
        cluster: config.cluster,
        systemIdentifier: rec.systemIdentifier,
        profileBaseIntervalMs: PROFILES.standard.baseIntervalMinutes * 60_000,
        rpoMinutes: PROFILES.standard.rpoMinutes,
        now: futureNow,
        bases: [{ backupId: rec.backupId, record: rec, hasCompletionMarker: true, oldestLastModified: baseJson.lastModified }],
      });
      if (idleReport.level !== 0) {
        throw new Error(`S11 idle-clean verify expected level 0, got ${idleReport.level}: ${JSON.stringify(idleReport.findings)}`);
      }

      // PITR to tIdle inside the idle period -> end-of-wal pass with valid evidence!
      await recreateRestore();
      const targetConfig = parseTargetConfig(buildRestoreTargetConfig(), config.source);
      const restoreRes = await runRestore({
        config,
        targetConfig,
        targetTime: tIdle,
        allowEarlier: false,
        privateKeys: [keys.privateKey],
        targetTransport: makeTargetTransport(config, targetConfig),
        makeS3,
        toolGitSha: sha,
        imageDigests,
        synthetic: true,
      });
      if (restoreRes.exitCode !== 0 || !restoreRes.receipt) {
        throw new Error(`S11 restore failed: ${restoreRes.error} | ${restoreRes.logTail ?? ""}`);
      }
      if (restoreRes.receipt.targetReached !== "end-of-wal") {
        throw new Error(`S11 expected targetReached=end-of-wal, got ${restoreRes.receipt.targetReached}`);
      }
      if (restoreRes.checkResults[0]?.row !== "1") {
        throw new Error(`S11 marker missing: ${JSON.stringify(restoreRes.checkResults)}`);
      }
      const rc = checkReceipt(restoreRes.receipt, { rtoMinutes: rtoMinutes(config.profile) });
      if (!rc.pass) throw new Error(`S11 receipt check failed: ${rc.findings.join("; ")}`);

      return {
        pass: true,
        detail: {
          idleVerifyLevelAfter20Min: idleReport.level,
          tIdle,
          targetReached: restoreRes.receipt.targetReached,
          endOfWalEvidence: restoreRes.receipt.endOfWalEvidence,
          // The idle leg does not wait 20 minutes: it calls `verifyTarget` with a future clock and a
          // heartbeat stamped in that future, so the level is a computed result, not a measured one.
          simulatedClock: true,
          simulatedClockLegs: { idleVerifyMinutes: 20, heartbeatAgeMinutes: 1 },
          receipt: restoreRes.receipt,
        },
      };
    },

    async S12() {
      if (!s1Fixture) throw new Error("S12 requires S1 archive");
      const { config: s1Config, privateKey } = s1Fixture;

      // Restore S1 into pg-restore so it promotes to timeline 2 (same system_identifier as S1 primary).
      await recreateRestore();
      const targetConfig = parseTargetConfig(buildRestoreTargetConfig(), s1Config.source);
      const restored = await runRestore({
        config: s1Config,
        targetConfig,
        targetTime: "latest",
        allowEarlier: false,
        privateKeys: [privateKey],
        targetTransport: makeTargetTransport(s1Config, targetConfig),
        makeS3,
      });
      if (restored.exitCode !== 0) throw new Error(`S12 prep restore failed: ${restored.error}`);

      // Start the restored database (timeline 2) inside pg-restore and prepare a dummy spool file.
      const restoreSpool = "/var/lib/postgresql/data/sentbase-spool";
      await docker(
        [
          "exec",
          "-u",
          "postgres",
          restore,
          "sh",
          "-ec",
          `mkdir -p "${restoreSpool}" && dd if=/dev/zero of="${restoreSpool}/000000020000000000000001" bs=1048576 count=16 2>/dev/null && pg_ctl -D "${RESTORE_PGDATA}" -l /var/lib/postgresql/data/s12.log -w start`,
        ],
        60_000,
      );

      try {
        const prefix = objectPrefix(s1Config.tenant, s1Config.cluster);
        const reader = makeS3(s1Config.targets[0]!, "reader", prefix);
        const beforeKeys = (await reader.ls(prefix)).map((e) => e.key).sort();

        // Point S1's production config (timeline 1 fence!) at the restored timeline-2 database.
        const fencedConfig = parseConfig({
          ...buildLabConfig(state, {
            cluster: "s1",
            publicKey: s1Config.encryption.publicKey,
            sourceContainer: restore,
          }),
          source: {
            ...s1Config.source,
            container: restore,
            pgdata: RESTORE_PGDATA,
            spool: restoreSpool,
          },
        });
        const transport = makeTransport(fencedConfig);

        const archRes = await runArchive({ config: fencedConfig, once: true, transport, makeS3 });
        const bkpRes = await runBackup({ config: fencedConfig, transport, makeS3 });
        const afterKeys = (await reader.ls(prefix)).map((e) => e.key).sort();

        if (archRes.exitCode !== 3 || bkpRes.exitCode !== 3) {
          throw new Error(`S12 expected exit 3 on fence for archive (${archRes.exitCode}) and backup (${bkpRes.exitCode})`);
        }
        if (JSON.stringify(beforeKeys) !== JSON.stringify(afterKeys)) {
          throw new Error("S12 uploaded object(s) despite fence mismatch");
        }
        return {
          pass: true,
          detail: {
            archiveExit: archRes.exitCode,
            archiveError: archRes.error,
            backupExit: bkpRes.exitCode,
            backupError: bkpRes.error,
            objectsBefore: beforeKeys.length,
            objectsAfter: afterKeys.length,
          },
        };
      } finally {
        await docker(
          ["exec", "-u", "postgres", restore, "pg_ctl", "-D", RESTORE_PGDATA, "-m", "fast", "stop"],
          30_000,
        ).catch(() => {});
      }
    },

    async S13() {
      await clearSpool();
      const keys = generateKeyPair();
      const rawCfg = buildLabConfig(state, { cluster: "s13", publicKey: keys.publicKey, pollSeconds: 5 });
      const config = parseConfig(rawCfg);
      const cfgPath = await writeConfigFile("s13.json", rawCfg);

      // (1) doctor with writer-only credentials (VersityGW denies GetObject and DeleteObject to writer!)
      const writerOnlyEnv: NodeJS.ProcessEnv = {
        PATH: env.PATH,
        HOME: env.HOME,
        OFFSITE_W_AK: state.offsite.creds.writer.accessKeyId,
        OFFSITE_W_SK: state.offsite.creds.writer.secretAccessKey,
      };
      const doc = await makeRunCommand({ env: writerOnlyEnv, resolver })({
        command: ["doctor"],
        options: { config: cfgPath },
      });
      if (doc.exitCode !== 0) throw new Error(`S13 writer-only doctor failed (${doc.exitCode}): ${doc.stdout}`);

      const initRes = await makeRunCommand({ env: writerOnlyEnv, resolver })({
        command: ["init"],
        options: { config: cfgPath },
      });
      if (initRes.exitCode !== 0) throw new Error(`S13 init failed: ${initRes.stdout}`);

      // (2) Second runner started while the first holds the advisory lock -> exits 1
      const runner1 = startBackgroundArchiver(config, writerOnlyEnv);
      await sleep(1500);
      const runner2 = await runArchive({
        config,
        once: true,
        transport: makeTransport(config),
        makeS3: makeS3Factory(writerOnlyEnv),
        lockTimeoutMs: 5000,
      });
      await runner1.stop();
      if (runner2.exitCode !== 1) {
        throw new Error(`S13 second runner expected exit 1 on lock, got ${runner2.exitCode}`);
      }

      // (3) Pre-existing object with another size -> stops with exit 1 without overwriting and keeps spool file
      const nextSeg = (await execPgSql(primary, "SELECT pg_walfile_name(pg_current_wal_insert_lsn())")).trim();
      const prefix = objectPrefix(config.tenant, config.cluster);
      const conflictKey = `${prefix}wal/00000001/${nextSeg}.zst.sbenc`;
      const writer = makeS3(config.targets[0]!, "writer", prefix);
      await writer.put(conflictKey, Buffer.from("wrong-size"));
      await switchAndWaitSpool();

      const conflictRes = await runArchive({
        config,
        once: true,
        transport: makeTransport(config),
        makeS3: makeS3Factory(writerOnlyEnv),
      });
      const reader = makeS3(config.targets[0]!, "reader", prefix);
      const storedAfter = (await reader.get(conflictKey)).toString("utf8");
      const spoolAfter = await listSpool();
      await clearSpool();

      if (conflictRes.exitCode !== 1 || storedAfter !== "wrong-size" || !spoolAfter.includes(nextSeg)) {
        throw new Error(
          `S13 size conflict mismatch: exit=${conflictRes.exitCode} stored=${storedAfter} inSpool=${spoolAfter.includes(nextSeg)}`,
        );
      }

      // (4) `archive once` through the real CLI (P2-3): every live command must have one end-to-end
      // subprocess proof, including privilege probing, `--key-env` loading and exit-code mapping.
      await switchAndWaitSpool();
      const spooledBeforeCli = await listSpool();
      if (spooledBeforeCli.length === 0) {
        throw new Error("S13 expected a spooled segment before archive once via CLI, spool was empty");
      }
      const archiveCli = await runCliSubprocess(
        ["archive", "once", "--config", cfgPath],
        writerOnlyEnv,
      );
      const spoolAfterCli = await listSpool();
      const archived = await reader.ls(`${prefix}wal/00000001/`);
      if (archiveCli.code !== 0) {
        throw new Error(`S13 archive once via CLI expected exit 0, got ${archiveCli.code}: ${archiveCli.stderr}`);
      }
      if (spoolAfterCli.length !== 0) {
        throw new Error(`S13 archive once via CLI left the spool undrained: ${spoolAfterCli.join(",")}`);
      }
      for (const seg of spooledBeforeCli) {
        if (!archived.some((entry) => entry.key.endsWith(`/${seg}.zst.sbenc`))) {
          throw new Error(`S13 archive once via CLI did not upload ${seg}`);
        }
      }

      return {
        pass: true,
        detail: {
          writerOnlyDoctorExit: doc.exitCode,
          secondRunnerExit: runner2.exitCode,
          sizeConflictExit: conflictRes.exitCode,
          archiveOnceCliExit: archiveCli.code,
          archiveOnceCliSpoolDrained: spoolAfterCli.length === 0,
          archiveOnceCliSegments: spooledBeforeCli,
          preservedExistingObject: storedAfter === "wrong-size",
          keptSpoolFile: true,
        },
      };
    },

    async S14() {
      if (!s1Fixture) throw new Error("S14 requires S1 archive");
      const { config, backupRecord } = s1Fixture;
      const prefix = objectPrefix(config.tenant, config.cluster);
      const reader = makeS3(config.targets[0]!, "reader", prefix);
      const listed = await reader.ls(prefix);
      const objects = listed.map((e) => ({ name: e.key, bytes: e.size, lastModified: e.lastModified }));
      const baseJson = listed.find((e) => e.key.endsWith(`/base/${backupRecord.backupId}/backup.json`))!;
      const stopMs = Date.parse(backupRecord.stopTime);

      const evalAt = (hoursPastStop: number) => {
        const fakeNow = stopMs + hoursPastStop * 3600_000;
        return verifyTarget({
          target: {
            name: "offsite",
            required: true,
            objects,
            heartbeat: {
              checkedAt: new Date(fakeNow - 30_000).toISOString(),
              timeline: backupRecord.timeline,
              currentInsertLsn: backupRecord.stopLsn,
              lastArchivedSeg: null,
              lastArchivedAt: null,
              unarchivedBytes: 0,
              spoolDepth: 0,
              oldestSpoolFileAgeSeconds: 0,
              spoolFreeBytes: 1_000_000_000,
              degradedTargets: [],
            },
          },
          tenant: config.tenant,
          cluster: config.cluster,
          systemIdentifier: backupRecord.systemIdentifier,
          profileBaseIntervalMs: PROFILES.standard.baseIntervalMinutes * 60_000,
          rpoMinutes: PROFILES.standard.rpoMinutes,
          now: fakeNow,
          bases: [
            {
              backupId: backupRecord.backupId,
              record: backupRecord,
              hasCompletionMarker: true,
              oldestLastModified: baseJson.lastModified,
            },
          ],
        });
      };

      const at27h = evalAt(27);
      const at49h = evalAt(49);
      if (at27h.level !== 2 || !at27h.findings.some((f) => f.check === "base-age" && f.level === 2)) {
        throw new Error(`S14 at 27h expected level 2 base-age, got ${JSON.stringify(at27h)}`);
      }
      if (at49h.level !== 3 || !at49h.findings.some((f) => f.check === "base-age" && f.level === 3)) {
        throw new Error(`S14 at 49h expected level 3 base-age, got ${JSON.stringify(at49h)}`);
      }
      return {
        pass: true,
        detail: {
          at27hLevel: at27h.level,
          at49hLevel: at49h.level,
          findings27h: at27h.findings,
          findings49h: at49h.findings,
        },
      };
    },

    async S15() {
      await clearSpool();
      const keys = generateKeyPair();
      const rawCfg = buildLabConfig(state, {
        cluster: "s15",
        publicKey: keys.publicKey,
        includeSecond: true,
      });
      const config = parseConfig(rawCfg);
      const cfgPath = await writeConfigFile("s15.json", rawCfg);
      const cli = makeRunCommand({ env, resolver });
      await cli({ command: ["init"], options: { config: cfgPath } });

      const archiver = startBackgroundArchiver(config, env);
      try {
        const b = await runBackup({ config, transport: makeTransport(config), makeS3 });
        if (b.exitCode !== 0) throw new Error(`S15 backup failed: ${b.error}`);
        await execPgSql(primary, "DROP TABLE IF EXISTS s15_m; CREATE TABLE s15_m (tag text primary key); INSERT INTO s15_m VALUES ('BEFORE_DOWN')");
        await switchAndWaitSpool();
        await waitSpoolEmpty();
      } finally {
        await archiver.stop();
      }

      // Take optional target `s3-second` down!
      await docker(["stop", s3Second], 30_000);
      let downVerifyExit = -1;
      let degradedTargets: string[] = [];
      try {
        await execPgSql(primary, "INSERT INTO s15_m VALUES ('WHILE_DOWN')");
        await switchAndWaitSpool();

        const archDuringDown = await runArchive({
          config,
          once: true,
          transport: makeTransport(config),
          makeS3,
        });
        if (archDuringDown.exitCode !== 0) {
          throw new Error(`S15 archive failed while optional target was down: ${archDuringDown.error}`);
        }
        degradedTargets = archDuringDown.degradedTargets;
        const spoolLeft = (await listSpool()).filter((n) => !n.endsWith(".tmp"));
        if (spoolLeft.length !== 0 || !degradedTargets.includes("second")) {
          throw new Error(`S15 expected empty spool and degraded second, got spool=${spoolLeft.length} degraded=${degradedTargets}`);
        }

        const verifyDown = await cli({ command: ["verify"], options: { config: cfgPath, deep: false } });
        downVerifyExit = verifyDown.exitCode;
        if (downVerifyExit !== 2) {
          throw new Error(`S15 verify while optional target down expected exit 2, got ${downVerifyExit}: ${verifyDown.stdout}`);
        }
      } finally {
        // Bring optional target back up cleanly!
        await docker(["start", s3Second], 30_000);
        const deadline = Date.now() + 30_000;
        while (Date.now() < deadline) {
          try {
            const r = await fetch(`http://127.0.0.1:${S3_SECOND_PORT}/`, { signal: AbortSignal.timeout(1000) });
            if (r.status > 0) break;
          } catch {
            await sleep(250);
          }
        }
      }

      // Catch up optional target via `replicate`, then emit a clean heartbeat and confirm verify returns 0!
      const repRes = await cli({
        command: ["replicate"],
        options: { config: cfgPath, from: "offsite", to: "second" },
      });
      if (repRes.exitCode !== 0) {
        throw new Error(`S15 replicate failed (${repRes.exitCode}): ${repRes.stdout}`);
      }
      const repParsed = JSON.parse(repRes.stdout) as { copied: string[] };

      const cleanBeat = await runArchive({
        config,
        once: true,
        transport: makeTransport(config),
        makeS3,
      });
      if (cleanBeat.exitCode !== 0 || cleanBeat.degradedTargets.length !== 0) {
        throw new Error(`S15 post-replicate archive pass failed: ${cleanBeat.error}`);
      }

      const verifyAfter = await cli({ command: ["verify"], options: { config: cfgPath, deep: false } });
      if (verifyAfter.exitCode !== 0) {
        throw new Error(`S15 verify after replicate expected exit 0, got ${verifyAfter.exitCode}: ${verifyAfter.stdout}`);
      }

      return {
        pass: true,
        detail: {
          degradedTargetsDuringOutage: degradedTargets,
          verifyExitDuringOutage: downVerifyExit,
          replicatedObjects: repParsed.copied.length,
          verifyExitAfterReplicate: verifyAfter.exitCode,
        },
      };
    },
  };
}

const entry = process.argv[1] === undefined ? null : resolve(process.argv[1]);
if (entry !== null && entry === fileURLToPath(import.meta.url)) {
  await preflight();
  const state = await readLabState();
  const sha = await gitSha();
  const list = scenarios(liveImplementations(state, sha));
  const result = await runScenarios(makeContext(list));
  await writeReceipt("R1-summary", {
    receipt: "R1",
    at: new Date().toISOString(),
    toolGitSha: sha,
    images: state.images,
    passed: result.passed,
    failed: result.failed,
    exitCode: result.exitCode,
  });
  console.log(JSON.stringify({ passed: result.passed, failed: result.failed, exitCode: result.exitCode }, null, 2));
  process.exitCode = result.exitCode;
}
