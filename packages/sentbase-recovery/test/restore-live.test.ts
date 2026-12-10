import { PassThrough } from "node:stream";
import { describe, expect, it } from "vitest";
import { zstdCompressSync } from "node:zlib";
import { serializeRecord, sha256 } from "../src/backup.js";
import { parseConfig, type RecoveryConfig } from "../src/config.js";
import type { ExecFileImpl, SpawnImpl, SpawnedProcess } from "../src/exec.js";
import { checkReceipt, rtoMinutes } from "../src/receipt.js";
import { parseTargetConfig } from "../src/restore.js";
import { runRestore } from "../src/restore-live.js";
import { S3Client } from "../src/s3.js";
import { BinaryBindingError } from "../src/binding.js";
import { stubBinding, stubPath, stubSha256 } from "./support/stub-binding.js";
import { encrypt, generateKeyPair, kidOf } from "../src/sbenc.js";
import { ExecTransport } from "../src/transport.js";
import type { BaseBackupRecord } from "../src/verify.js";

const SEG_SIZE = 1024 * 1024;
const ENV: NodeJS.ProcessEnv = {
  PATH: "/usr/bin",
  W_KEY: "w-ak",
  W_SECRET: "w-sk",
  R_KEY: "r-ak",
  R_SECRET: "r-sk",
  P_KEY: "p-ak",
  P_SECRET: "p-sk",
};

function makeConfig(publicKey: string): RecoveryConfig {
  return parseConfig({
    tenant: "acme",
    cluster: "prod",
    profile: "standard",
    source: {
      transport: "docker",
      container: "pg-primary",
      pgdata: "/var/lib/postgresql/data/pgdata",
      spool: "/var/lib/postgresql/data/sentbase-spool",
      role: "sentbase_archive",
      replicationRole: "sentbase_backup",
      failureDomain: "eu-west",
    },
    targets: [
      {
        name: "offsite",
        bucket: "acme-offsite",
        endpoint: "https://s3-offsite.example.invalid",
        region: "eu-west-1",
        failureDomain: "eu-north",
        required: true,
        credentialsEnv: {
          writer: { accessKey: "W_KEY", secretKey: "W_SECRET" },
          reader: { accessKey: "R_KEY", secretKey: "R_SECRET" },
          pruner: { accessKey: "P_KEY", secretKey: "P_SECRET" },
        },
      },
    ],
    encryption: { mode: "sbenc1", publicKey },
    schedule: { pollSeconds: 1, heartbeatSeconds: 10, baseBackup: "daily" },
    retention: { baseBackups: 7 },
    checks: [{ name: "heartbeat-count", sql: "SELECT count(*) FROM heartbeat" }],
  });
}

function seedArchive(keys: { publicKey: string }) {
  const prefix = "acme/prod/v1/";
  const backupId = "20261207T100000Z-1a2b";
  const partKey = `${prefix}base/${backupId}/part-00000.zst.sbenc`;
  const tarRaw = Buffer.from("synthetic-tar-bytes");
  const partSealed = encrypt({
    plaintext: zstdCompressSync(tarRaw),
    objectKey: partKey,
    publicKey: keys.publicKey,
  });
  const record: BaseBackupRecord = {
    backupId,
    systemIdentifier: "7411",
    timeline: 1,
    walSegmentSize: SEG_SIZE,
    startLsn: "0/100028",
    stopLsn: "0/100100",
    startSeg: "1",
    stopSeg: "1",
    startTime: "2026-12-07T10:00:00Z",
    stopTime: "2026-12-07T10:01:00Z",
    uncompressedBytes: tarRaw.length,
    parts: [
      {
        name: "part-00000.zst.sbenc",
        plaintextBytes: tarRaw.length,
        ciphertextBytes: partSealed.length,
        sha256: sha256(partSealed),
      },
    ],
    kid: kidOf(keys.publicKey),
    toolVersion: "0.1.0",
  };
  const recBytes = serializeRecord(record);
  const sealedRecKey = `${prefix}base/${backupId}/backup.json.sbenc`;
  const sealedRec = encrypt({
    plaintext: zstdCompressSync(recBytes),
    objectKey: sealedRecKey,
    publicKey: keys.publicKey,
  });

  const bucket = new Map<string, { body: Buffer; lastModified: string }>([
    [`${prefix}fence/7411-00000001`, { body: Buffer.from("ok"), lastModified: "2026-12-07T09:00:00Z" }],
    [`${prefix}base/${backupId}/backup.json`, { body: recBytes, lastModified: "2026-12-07T10:01:00Z" }],
    [sealedRecKey, { body: sealedRec, lastModified: "2026-12-07T10:01:01Z" }],
    [partKey, { body: partSealed, lastModified: "2026-12-07T10:00:30Z" }],
  ]);
  for (const [seg, ts] of [
    ["000000010000000000000001", "2026-12-07T10:01:00Z"],
    ["000000010000000000000002", "2026-12-07T10:05:00Z"],
  ] as const) {
    const key = `${prefix}wal/00000001/${seg}.zst.sbenc`;
    const sealed = encrypt({
      plaintext: zstdCompressSync(Buffer.alloc(SEG_SIZE, 0x33)),
      objectKey: key,
      publicKey: keys.publicKey,
    });
    bucket.set(key, { body: sealed, lastModified: ts });
  }
  bucket.set(`${prefix}status/archiver.json`, {
    body: Buffer.from(
      JSON.stringify({
        checkedAt: "2026-12-07T10:30:00Z",
        timeline: 1,
        currentInsertLsn: "0/300028",
        lastArchivedSeg: "000000010000000000000002",
        lastArchivedAt: "2026-12-07T10:05:00Z",
        unarchivedBytes: 0,
        spoolDepth: 0,
        oldestSpoolFileAgeSeconds: 0,
        spoolFreeBytes: 100_000_000,
        degradedTargets: [],
      }),
    ),
    lastModified: "2026-12-07T10:30:00Z",
  });
  return { bucket, record, tarRaw };
}

function seedGapArchive(keys: { publicKey: string }) {
  const prefix = "acme/prod/v1/";
  const backupId = "20261207T100000Z-1a2b";
  const partKey = `${prefix}base/${backupId}/part-00000.zst.sbenc`;
  const tarRaw = Buffer.from("synthetic-tar-bytes");
  const partSealed = encrypt({
    plaintext: zstdCompressSync(tarRaw),
    objectKey: partKey,
    publicKey: keys.publicKey,
  });
  const record: BaseBackupRecord = {
    backupId,
    systemIdentifier: "7411",
    timeline: 1,
    walSegmentSize: SEG_SIZE,
    startLsn: "0/100028",
    stopLsn: "0/100100",
    startSeg: "1",
    stopSeg: "1",
    startTime: "2026-12-07T10:00:00Z",
    stopTime: "2026-12-07T10:01:00Z",
    uncompressedBytes: tarRaw.length,
    parts: [
      {
        name: "part-00000.zst.sbenc",
        plaintextBytes: tarRaw.length,
        ciphertextBytes: partSealed.length,
        sha256: sha256(partSealed),
      },
    ],
    kid: kidOf(keys.publicKey),
    toolVersion: "0.1.0",
  };
  const recBytes = serializeRecord(record);
  const sealedRecKey = `${prefix}base/${backupId}/backup.json.sbenc`;
  const sealedRec = encrypt({
    plaintext: zstdCompressSync(recBytes),
    objectKey: sealedRecKey,
    publicKey: keys.publicKey,
  });

  const bucket = new Map<string, { body: Buffer; lastModified: string }>([
    [`${prefix}fence/7411-00000001`, { body: Buffer.from("ok"), lastModified: "2026-12-07T09:00:00Z" }],
    [`${prefix}base/${backupId}/backup.json`, { body: recBytes, lastModified: "2026-12-07T10:01:00Z" }],
    [sealedRecKey, { body: sealedRec, lastModified: "2026-12-07T10:01:01Z" }],
    [partKey, { body: partSealed, lastModified: "2026-12-07T10:00:30Z" }],
  ]);
  for (const [seg, ts] of [
    ["000000010000000000000001", "2026-12-07T10:01:00Z"],
    ["000000010000000000000002", "2026-12-07T10:05:00Z"],
    ["000000010000000000000004", "2026-12-07T10:20:00Z"],
  ] as const) {
    const key = `${prefix}wal/00000001/${seg}.zst.sbenc`;
    const sealed = encrypt({
      plaintext: zstdCompressSync(Buffer.alloc(SEG_SIZE, 0x33)),
      objectKey: key,
      publicKey: keys.publicKey,
    });
    bucket.set(key, { body: sealed, lastModified: ts });
  }
  return { bucket, record, tarRaw };
}

function makeTargetHarness(
  bucket: Map<string, { body: Buffer; lastModified: string }>,
  opts: {
    shortOfTargetFirst?: boolean;
    shortOfTargetAlways?: boolean;
    dieDuringReplayFirst?: boolean;
    /** First `pg_ctl -w start` times out while the postmaster keeps recovering (P0-2). */
    startTimeoutOnceThenRun?: boolean;
    /** Second `pg_ctl start` dies with an unrelated FATAL (P1-7 log isolation). */
    fatalSecondStart?: boolean;
    /** `pg_ctl stop` exits non-zero, so the shutdown can never be confirmed (P1-6). */
    stopFails?: boolean;
    /** `stagingDir` reports its own filesystem device, so the preflight must measure it separately (P2-7). */
    stagingOnSeparateDevice?: boolean;
    pgdataEntries?: string[];
  } = {},
) {
  const writtenFiles = new Map<string, Buffer>();
  const tarReceived: Buffer[] = [];
  let pgCtlStarts = 0;
  let resumed = false;
  let pgRunning = false;
  let crashed = false;
  let logText = "";
  let s3Calls: { env: NodeJS.ProcessEnv; sub: string }[] = [];

  const execFile: ExecFileImpl = async (file, args, options = {}) => {
    if (file === stubPath) {
      const sub = args.includes("--json") ? args[args.indexOf("--json") + 1]! : args[2]!;
      s3Calls.push({ env: options.env ?? {}, sub });
      const url = args[args.length - 1]!;
      const match = /^s3:\/\/([^/]+)\/(.*)$/.exec(url);
      if (!match) return { stdout: "", stderr: "bad url", code: 1 };
      const [, , rest] = match;
      if (sub === "ls") {
        const isGlob = rest!.endsWith("*");
        const prefix = isGlob ? rest!.slice(0, -1) : rest!;
        const lines: string[] = [];
        for (const [key, item] of bucket.entries()) {
          if (isGlob ? key.startsWith(prefix) : key === prefix) {
            lines.push(JSON.stringify({ key, size: item.body.length, last_modified: item.lastModified }));
          }
        }
        if (lines.length === 0) return { stdout: "", stderr: "ERROR no object found", code: 1 };
        return { stdout: lines.join("\n") + "\n", stderr: "", code: 0 };
      }
      if (sub === "cat") {
        const item = bucket.get(rest!);
        if (!item) return { stdout: "", stderr: "ERROR NoSuchKey", code: 1 };
        return { stdout: item.body.toString("binary"), stderr: "", code: 0 };
      }
    }
    if (file === "docker") {
      const sep = args.indexOf("--");
      const cmd = args.slice(sep + 2);
      if (cmd[0] === "mkdir" || cmd[0] === "chmod" || cmd[0] === "rm") {
        // The runner truncates postgres.log before every startPg: model per-attempt log isolation.
        if (cmd[0] === "rm" && typeof cmd[cmd.length - 1] === "string" && cmd[cmd.length - 1]!.endsWith("/postgres.log")) {
          logText = "";
        }
        return { stdout: "", stderr: "", code: 0 };
      }
      if (cmd[0] === "ls") {
        const entries = opts.pgdataEntries ?? [];
        return { stdout: entries.join("\n") + (entries.length ? "\n" : ""), stderr: "", code: 0 };
      }
      if (cmd[0] === "df") {
        // 10 GiB available
        return {
          stdout: "Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/vda 20971520 1048576 10485760 10% /data\n",
          stderr: "",
          code: 0,
        };
      }
      if (cmd[0] === "stat") {
        // Filesystem identity of the directory in `cmd[cmd.length - 1]`; P2-7 compares pgdata and staging.
        const path = cmd[cmd.length - 1]!;
        const device = opts.stagingOnSeparateDevice && path.includes("staging") ? "1793" : "64768";
        return { stdout: `${device}\n`, stderr: "", code: 0 };
      }
      if (cmd[0] === "pg_verifybackup") {
        return { stdout: "backup successfully verified\n", stderr: "", code: 0 };
      }
      if (cmd[0] === "cat") {
        const p = cmd[1]!;
        if (p.endsWith("postgres.log")) return { stdout: logText, stderr: "", code: 0 };
        const buf = writtenFiles.get(p);
        if (!buf) return { stdout: "", stderr: "No such file or directory", code: 1 };
        return { stdout: buf.toString("utf8"), stderr: "", code: 0 };
      }
      if (cmd[0] === "pg_ctl") {
        if (cmd.includes("status")) {
          return pgRunning
            ? { stdout: "pg_ctl: server is running\n", stderr: "", code: 0 }
            : { stdout: "pg_ctl: no server running\n", stderr: "", code: 3 };
        }
        if (cmd.includes("start")) {
          pgCtlStarts += 1;
          if (opts.startTimeoutOnceThenRun && pgCtlStarts === 1) {
            // `pg_ctl -w` timed out, but the postmaster keeps recovering: unknown state, not a refusal.
            pgRunning = true;
            crashed = false;
            logText = "LOG:  starting PostgreSQL 16.9, waiting for server to start\n";
            return { stdout: "", stderr: "pg_ctl: server did not start in time", code: 1 };
          }
          if (opts.fatalSecondStart && pgCtlStarts === 2) {
            pgRunning = false;
            crashed = true;
            logText = "FATAL:  password authentication failed for user \"sentbase_archive\"\n";
            return { stdout: "", stderr: "pg_ctl: could not start server", code: 1 };
          }
          const autoConf = writtenFiles.get("/var/lib/postgresql/restore/pgdata/postgresql.auto.conf")?.toString("utf8") ?? "";
          const hasTarget = autoConf.includes("recovery_target_time =");
          if (hasTarget && (opts.shortOfTargetAlways || (opts.shortOfTargetFirst && pgCtlStarts === 1))) {
            logText = "FATAL:  recovery ended before configured recovery target was reached\n";
            return { stdout: "", stderr: "pg_ctl: could not start server", code: 1 };
          }
          if (hasTarget && opts.dieDuringReplayFirst && pgCtlStarts === 1) {
            crashed = true;
            pgRunning = false;
            logText =
              "FATAL:  recovery ended before configured recovery target was reached\nLOG:  database system is shut down\n";
            return { stdout: "server started\n", stderr: "", code: 0 };
          }
          pgRunning = true;
          crashed = false;
          logText = "LOG:  last completed transaction was at log time 2026-12-07 10:04:00.000000+00\n";
          return { stdout: "server started\n", stderr: "", code: 0 };
        }
        if (cmd.includes("stop")) {
          if (opts.stopFails) {
            return { stdout: "", stderr: "pg_ctl: server did not stop in time", code: 1 };
          }
          pgRunning = false;
          return { stdout: "server stopped\n", stderr: "", code: 0 };
        }
      }
      if (cmd[0] === "psql") {
        if (crashed) {
          return { stdout: "", stderr: "psql: connection refused", code: 1 };
        }
        const sql = cmd[cmd.indexOf("-c") + 1]!;
        if (sql.includes("pg_get_wal_replay_pause_state")) {
          return { stdout: resumed ? "not paused\n" : "paused\n", stderr: "", code: 0 };
        }
        if (sql.includes("pg_wal_replay_resume")) {
          resumed = true;
          return { stdout: "\n", stderr: "", code: 0 };
        }
        if (sql.includes("pg_is_in_recovery")) {
          const autoConf = writtenFiles.get("/var/lib/postgresql/restore/pgdata/postgresql.auto.conf")?.toString("utf8") ?? "";
          const hasTarget = autoConf.includes("recovery_target_time =");
          return { stdout: hasTarget && !resumed ? "t\n" : "f\n", stderr: "", code: 0 };
        }
        if (sql.includes("pg_last_xact_replay_timestamp")) {
          return { stdout: "2026-12-07 10:02:59.500000+00\n", stderr: "", code: 0 };
        }
        if (sql.includes("SHOW server_version")) return { stdout: "16.9\n", stderr: "", code: 0 };
        if (sql.includes("CREATE TEMP TABLE")) return { stdout: "", stderr: "", code: 0 };
        if (sql.includes("SELECT count(*) FROM heartbeat")) return { stdout: "42\n", stderr: "", code: 0 };
      }
    }
    return { stdout: "", stderr: `unexpected ${file} ${args.join(" ")}`, code: 1 };
  };

  const spawn: SpawnImpl = (_file, args) => {
    const stdin = new PassThrough();
    const stdout = new PassThrough();
    const stderr = new PassThrough();
    const chunks: Buffer[] = [];
    stdin.on("data", (c: Buffer) => chunks.push(Buffer.from(c)));
    let resolveExit!: (res: { code: number; signal: NodeJS.Signals | null }) => void;
    const exit = new Promise<{ code: number; signal: NodeJS.Signals | null }>((r) => {
      resolveExit = r;
    });
    stdin.on("finish", () => {
      const body = Buffer.concat(chunks);
      if (args.includes("tar")) {
        tarReceived.push(body);
      } else {
        const dest = args[args.length - 1]!;
        writtenFiles.set(dest, body);
      }
      stdout.end();
      stderr.end();
      resolveExit({ code: 0, signal: null });
    });
    const proc: SpawnedProcess = {
      stdin,
      stdout,
      stderr,
      exit,
      kill(sig) {
        stdout.end();
        stderr.end();
        resolveExit({ code: 143, signal: sig ?? "SIGTERM" });
      },
    };
    return proc;
  };

  return {
    writtenFiles,
    tarReceived,
    get pgCtlStarts() {
      return pgCtlStarts;
    },
    get pgRunning() {
      return pgRunning;
    },
    s3Calls,
    execFile,
    spawn,
  };
}

describe("live restore end-to-end", () => {
  it("runs instant PITR with pause/resume, reader-only S3, permanent auto.conf, and valid receipt", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket, tarRaw } = seedArchive(keys);
    const h = makeTargetHarness(bucket);
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        transport: targetConfig.transport,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });

    const result = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:03:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      synthetic: true,
    });

    expect(result.exitCode).toBe(0);
    expect(result.receipt).not.toBeNull();
    expect(result.receipt!.targetReached).toBe("instant");
    expect(Buffer.concat(h.tarReceived)).toEqual(tarRaw);
    expect(h.pgRunning).toBe(false);
    // Final postgresql.auto.conf contains permanent archive_mode = off without recovery_target_time.
    const finalConf = h.writtenFiles.get(`${targetConfig.pgdata}/postgresql.auto.conf`)!.toString("utf8");
    expect(finalConf).toContain("archive_mode = off");
    expect(finalConf).not.toContain("recovery_target_time");
    // Reader credentials only!
    for (const call of h.s3Calls) {
      expect(call.env.AWS_ACCESS_KEY_ID).toBe("r-ak");
    }
    // Receipt passes receipt check!
    const checked = checkReceipt(result.receipt!, { rtoMinutes: rtoMinutes(config.profile) });
    expect(checked).toEqual({ pass: true, findings: [] });
  });

  it("refuses with exit 3 before writing any byte to PGDATA when no key or wrong key is supplied (S6)", async () => {
    const keys = generateKeyPair();
    const other = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);

    for (const suppliedKeys of [[], [other.privateKey]]) {
      const h = makeTargetHarness(bucket);
      const targetTransport = new ExecTransport({
        execFile: h.execFile,
        spawn: h.spawn,
        source: {
          ...config.source,
          container: targetConfig.container,
          pgdata: targetConfig.pgdata,
          spool: targetConfig.stagingDir,
        },
      });
      const res = await runRestore({
        config,
        targetConfig,
        targetTime: "latest",
        allowEarlier: false,
        privateKeys: suppliedKeys,
        targetTransport,
        makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
        pollIntervalMs: 1,
      });
      expect(res.exitCode).toBe(3);
      expect(h.tarReceived).toEqual([]);
      expect(h.writtenFiles.size).toBe(0);
    }
  });

  // P2-7: a part absent from the archive must refuse from the initial listing, before `tar` spawns, so no
  // partial PGDATA is left behind to block the retry.
  it("refuses before spawning tar when a recorded part is absent from the listing", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket, record } = seedArchive(keys);
    bucket.delete(`acme/prod/v1/base/${record.backupId}/part-00000.zst.sbenc`);
    const h = makeTargetHarness(bucket);
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "latest",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      synthetic: true,
    });
    expect(res.exitCode).toBe(3);
    expect(res.error).toMatch(/missing 1 part\(s\): part-00000\.zst\.sbenc/);
    expect(h.tarReceived).toEqual([]);
    expect(h.writtenFiles.size).toBe(0);
  });

  it("passes idle-period PITR with targetReached=end-of-wal and valid evidence (S11)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);
    const h = makeTargetHarness(bucket, { shortOfTargetAlways: true });
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:25:00Z", // covered by heartbeat checkedAt 10:30:00Z with unarchivedBytes=0!
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      synthetic: true,
    });
    expect(res.error).toBeUndefined();
    expect(res.exitCode).toBe(0);
    expect(res.receipt!.targetReached).toBe("end-of-wal");
    expect(h.pgCtlStarts).toBe(2);
    const checked = checkReceipt(res.receipt!, { rtoMinutes: rtoMinutes(config.profile) });
    expect(checked).toEqual({ pass: true, findings: [] });
  });

  it("detects a server stop during pause polling and routes to end-of-wal (S2 crash after pg_ctl -w start)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);
    const h = makeTargetHarness(bucket, { dieDuringReplayFirst: true });
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:25:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      replayTimeoutMs: 5_000,
      synthetic: true,
    });
    expect(res.error).toBeUndefined();
    expect(res.exitCode).toBe(0);
    expect(res.receipt!.targetReached).toBe("end-of-wal");
    expect(h.pgCtlStarts).toBe(2);
    const checked = checkReceipt(res.receipt!, { rtoMinutes: rtoMinutes(config.profile) });
    expect(checked).toEqual({ pass: true, findings: [] });
  });

  it("fails with the explicit end-of-wal message when the server stops during replay without cover (no --allow-earlier)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);
    bucket.delete("acme/prod/v1/status/archiver.json");
    const h = makeTargetHarness(bucket, { dieDuringReplayFirst: true });
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:25:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      replayTimeoutMs: 5_000,
      synthetic: true,
    });
    expect(res.exitCode).toBe(3);
    expect(res.error).toContain("pass --allow-earlier");
    expect(res.logTail).toContain("recovery ended before configured recovery target was reached");
    expect(res.error).not.toContain("did not pause");
  });

  it("records targetReached earlier with the requested targetTime and the missing segment for a gap-truncated instant restore under --allow-earlier (S2, P0-1)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedGapArchive(keys);
    const h = makeTargetHarness(bucket);
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:25:00Z",
      allowEarlier: true,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      synthetic: true,
    });
    expect(res.error).toBeUndefined();
    expect(res.exitCode).toBe(0);
    expect(h.pgCtlStarts).toBe(1);
    // The requested instant is preserved: a gap-truncated restore never borrows `latest`.
    expect(res.receipt!.targetTime).toBe("2026-12-07T10:25:00Z");
    expect(res.receipt!.targetReached).toBe("earlier");
    expect(res.receipt!.allowEarlier).toBe(true);
    expect(res.receipt!.gapSegment).toBe("000000010000000000000003");
    expect(res.receipt!.endOfWalEvidence).toBeUndefined();
    const checked = checkReceipt(res.receipt!, { rtoMinutes: rtoMinutes(config.profile) });
    expect(checked).toEqual({ pass: true, findings: [] });
  });

  it("records targetReached earlier for a latest request truncated at a gap under --allow-earlier (P0-1)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedGapArchive(keys);
    const h = makeTargetHarness(bucket);
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "latest",
      allowEarlier: true,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      synthetic: true,
    });
    expect(res.error).toBeUndefined();
    expect(res.exitCode).toBe(0);
    expect(res.receipt!.targetTime).toBe("latest");
    expect(res.receipt!.targetReached).toBe("earlier");
    expect(res.receipt!.allowEarlier).toBe(true);
    expect(res.receipt!.gapSegment).toBe("000000010000000000000003");
    expect(h.pgRunning).toBe(false);
    const checked = checkReceipt(res.receipt!, { rtoMinutes: rtoMinutes(config.profile) });
    expect(checked).toEqual({ pass: true, findings: [] });
  });

  it("pauses at the target without --allow-earlier when the gap is entirely after the target window (P1-1)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedGapArchive(keys);
    const h = makeTargetHarness(bucket);
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:04:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      walWindowSlackMs: 0,
      synthetic: true,
    });
    expect(res.error).toBeUndefined();
    expect(res.exitCode).toBe(0);
    expect(res.receipt!.targetReached).toBe("instant");
    expect(res.receipt!.targetTime).toBe("2026-12-07T10:04:00Z");
    expect(res.receipt!.allowEarlier).toBeUndefined();
    expect(res.receipt!.gapSegment).toBeUndefined();
    const checked = checkReceipt(res.receipt!, { rtoMinutes: rtoMinutes(config.profile) });
    expect(checked).toEqual({ pass: true, findings: [] });
  });

  // P2-2(a): the lab exercises this path with `walWindowSlackMs: 0`, an option the CLI never sets. With the
  // production 30-minute slack the initial window stops after the first segment whose upload exceeds T + 30
  // min, so a later over-slack segment is staged only by the widen.
  it("widens and retries once at the default 30-minute slack when a later segment lands far after the target", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);
    // T is 10:05. Segment 1 uploads before T + 30 min, segment 2 after it (so it closes the initial
    // window), and segment 3 lands two hours later: only the widen can stage segment 3.
    bucket.get("acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc")!.lastModified =
      "2026-12-07T10:10:00Z";
    bucket.get("acme/prod/v1/wal/00000001/000000010000000000000002.zst.sbenc")!.lastModified =
      "2026-12-07T10:40:00Z";
    const thirdKey = "acme/prod/v1/wal/00000001/000000010000000000000003.zst.sbenc";
    bucket.set(thirdKey, {
      body: encrypt({
        plaintext: zstdCompressSync(Buffer.alloc(SEG_SIZE, 0x44)),
        objectKey: thirdKey,
        publicKey: keys.publicKey,
      }),
      lastModified: "2026-12-07T12:30:00Z",
    });
    const h = makeTargetHarness(bucket, { shortOfTargetFirst: true });
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:05:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      synthetic: true,
    });
    expect(res.error).toBeUndefined();
    expect(res.exitCode).toBe(0);
    expect(res.widenedRetry).toBe(true);
    expect(h.pgCtlStarts).toBe(2);
    expect(res.receipt!.targetReached).toBe("instant");
    expect(res.receipt!.targetTime).toBe("2026-12-07T10:05:00Z");
  });

  it("widens and retries once when the first window stops short of the target (S3)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);
    // Post-outage drain skew: both segments land after T, so the zero-slack window
    // stages only the first segment and the retry must stage the second.
    bucket.get("acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc")!.lastModified =
      "2026-12-07T10:10:00Z";
    bucket.get("acme/prod/v1/wal/00000001/000000010000000000000002.zst.sbenc")!.lastModified =
      "2026-12-07T10:11:00Z";
    const h = makeTargetHarness(bucket, { shortOfTargetFirst: true });
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:05:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      walWindowSlackMs: 0,
      synthetic: true,
    });
    expect(res.error).toBeUndefined();
    expect(res.exitCode).toBe(0);
    expect(res.widenedRetry).toBe(true);
    expect(h.pgCtlStarts).toBe(2);
    expect(res.receipt!.targetReached).toBe("instant");
    expect(res.receipt!.targetTime).toBe("2026-12-07T10:05:00Z");
    const checked = checkReceipt(res.receipt!, { rtoMinutes: rtoMinutes(config.profile) });
    expect(checked).toEqual({ pass: true, findings: [] });
  });

  it("continues into pause/promotion when pg_ctl -w times out but the postmaster is up (P0-2)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);
    const h = makeTargetHarness(bucket, { startTimeoutOnceThenRun: true });
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:03:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      replayTimeoutMs: 5_000,
      synthetic: true,
    });
    expect(res.error).toBeUndefined();
    expect(res.exitCode).toBe(0);
    expect(res.receipt!.targetReached).toBe("instant");
    // No orphaned postmaster: the confirmed stop ran on the only exit path.
    expect(h.pgRunning).toBe(false);
    const checked = checkReceipt(res.receipt!, { rtoMinutes: rtoMinutes(config.profile) });
    expect(checked).toEqual({ pass: true, findings: [] });
  });

  it("refuses with exit 3 and no receipt when the postmaster cannot be confirmed stopped (P1-6)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);
    const h = makeTargetHarness(bucket, { stopFails: true });
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:03:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      replayTimeoutMs: 5_000,
      synthetic: true,
    });
    // Replay, probe and checks all passed, but the volume may still run the postmaster.
    expect(res.exitCode).toBe(3);
    expect(res.error).toMatch(/could not be confirmed stopped/);
    expect(res.receipt).toBeNull();
  });

  it("classifies only the current attempt's log: a first-attempt short-of-target line cannot route a second attempt that dies with FATAL (P1-7)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);
    const h = makeTargetHarness(bucket, { shortOfTargetFirst: true, fatalSecondStart: true });
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:25:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      replayTimeoutMs: 5_000,
      synthetic: true,
    });
    expect(res.exitCode).toBe(3);
    expect(res.error).toContain("password authentication failed");
    expect(res.receipt).toBeNull();
  });

  it("refuses before replay naming the missing segment when the chain has a gap without --allow-earlier (S2)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedGapArchive(keys);
    const h = makeTargetHarness(bucket);
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:25:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      synthetic: true,
    });
    expect(res.exitCode).toBe(3);
    expect(res.error).toContain("000000010000000000000003");
    // P2-1: the refusal names the segment and its upload time, and never an instant it cannot prove.
    expect(res.error).toMatch(/last contiguous segment 000000010000000000000002 was uploaded at /);
    expect(res.error).toContain("upload-time upper bound");
    expect(res.lastContiguousSegment).toBe("000000010000000000000002");
    expect(res.lastContiguousSegmentUploadedAt).toMatch(/^2026-12-07T/);
    expect(h.pgCtlStarts).toBe(0);
  });

  it("fails terminally when the heartbeat read is refused for integrity, instead of restoring without it", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);
    const h = makeTargetHarness(bucket);
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        transport: targetConfig.transport,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:03:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => {
        const client = new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() });
        const get = client.get.bind(client);
        client.get = async (key: string): Promise<Buffer> => {
          if (key.includes("archiver.json")) {
            throw new BinaryBindingError(
              `binary s5cmd at ${stubPath} refused: digest sha256:${"0".repeat(64)} does not match the pinned sha256:${stubSha256}`,
              "integrity",
            );
          }
          return get(key);
        };
        return client;
      },
      pollIntervalMs: 1,
      synthetic: true,
    });
    expect(res.exitCode).toBe(3);
    expect(res.error).toMatch(/does not match the pin/);
    expect(res.receipt).toBeNull();
    expect(h.tarReceived).toEqual([]);
  });

  it("fails terminally when a replay-phase transport call is refused for integrity", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const targetConfig = parseTargetConfig(
      {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
      config.source,
    );
    const { bucket } = seedArchive(keys);
    const h = makeTargetHarness(bucket);
    const targetTransport = new ExecTransport({
      execFile: h.execFile,
      spawn: h.spawn,
      source: {
        ...config.source,
        transport: targetConfig.transport,
        container: targetConfig.container,
        pgdata: targetConfig.pgdata,
        spool: targetConfig.stagingDir,
      },
    });
    const run = targetTransport.run.bind(targetTransport);
    targetTransport.run = async (
      argv: readonly string[],
      options: { input?: string; timeoutMs?: number } = {},
    ): Promise<{ stdout: string; stderr: string; code: number }> => {
      if (argv[0] === "rm" && argv.some((arg) => arg.endsWith("/postgres.log"))) {
        throw new BinaryBindingError(
          `binary docker at ${stubPath} refused: digest sha256:${"0".repeat(64)} does not match the pinned sha256:${stubSha256}`,
          "integrity",
        );
      }
      return run(argv, options);
    };
    const res = await runRestore({
      config,
      targetConfig,
      targetTime: "2026-12-07T10:03:00Z",
      allowEarlier: false,
      privateKeys: [keys.privateKey],
      targetTransport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      pollIntervalMs: 1,
      synthetic: true,
    });
    // The log-truncation refusal at the head of `startPg` is terminal: exit 3, no receipt, no continued replay.
    expect(res.exitCode).toBe(3);
    expect(res.error).toMatch(/does not match the pin/);
    expect(res.receipt).toBeNull();
    expect(h.pgCtlStarts).toBe(0);
  });
});
