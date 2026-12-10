import { PassThrough } from "node:stream";
import { describe, expect, it } from "vitest";
import { BinaryBindingError, type BinaryBinding } from "../src/binding.js";
import { parseRecord } from "../src/backup.js";
import { runBackup } from "../src/backup-run.js";
import { parseConfig, type RecoveryConfig } from "../src/config.js";
import type { ExecFileImpl, SpawnImpl, SpawnedProcess } from "../src/exec.js";
import { loadBase } from "../src/restore-run.js";
import { S3Client } from "../src/s3.js";
import { generateKeyPair, kidOf } from "../src/sbenc.js";
import { TAR_BLOCK } from "../src/tar.js";
import { ExecTransport } from "../src/transport.js";
import { stubBinding, stubPath, stubSha256 } from "./support/stub-binding.js";

function makeTar(entries: { name: string; body: Buffer }[]): Buffer {
  const chunks: Buffer[] = [];
  for (const entry of entries) {
    const header = Buffer.alloc(TAR_BLOCK, 0);
    header.write(entry.name, 0, Math.min(entry.name.length, 100), "utf8");
    header.write("0000600\0", 100, 8, "ascii");
    header.write("0000000\0", 108, 8, "ascii");
    header.write("0000000\0", 116, 8, "ascii");
    header.write(entry.body.length.toString(8).padStart(11, "0") + "\0", 124, 12, "ascii");
    header.write("00000000000\0", 136, 12, "ascii");
    header.fill(0x20, 148, 156);
    header[156] = "0".charCodeAt(0);
    header.write("ustar\0", 257, 6, "ascii");
    header.write("00", 263, 2, "ascii");
    let sum = 0;
    for (let i = 0; i < TAR_BLOCK; i++) sum += header[i]!;
    header.write(sum.toString(8).padStart(6, "0") + "\0 ", 148, 8, "ascii");
    chunks.push(header);
    chunks.push(entry.body);
    const pad = (TAR_BLOCK - (entry.body.length % TAR_BLOCK)) % TAR_BLOCK;
    if (pad > 0) chunks.push(Buffer.alloc(pad, 0));
  }
  chunks.push(Buffer.alloc(TAR_BLOCK * 2, 0));
  return Buffer.concat(chunks);
}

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
  });
}

function makeHarness(opts: {
  tarBytes: Buffer;
  walSegments?: string[];
  fenceTimeline?: number;
  liveTimeline?: number;
  lockResult?: "t" | "f";
  basebackupExitCode?: number;
}) {
  const liveTimeline = opts.liveTimeline ?? 1;
  const fenceTimeline = opts.fenceTimeline ?? liveTimeline;
  const bucket = new Map<string, { body: Buffer; lastModified: string }>([
    [
      `acme/prod/v1/fence/7411-${fenceTimeline.toString(16).padStart(8, "0")}`,
      { body: Buffer.from("ok"), lastModified: "2026-12-07T00:00:00Z" },
    ],
  ]);
  for (const seg of opts.walSegments ?? []) {
    bucket.set(`acme/prod/v1/wal/${liveTimeline.toString(16).toUpperCase().padStart(8, "0")}/${seg}.zst.sbenc`, {
      body: Buffer.from("wal"),
      lastModified: "2026-12-07T10:00:00Z",
    });
  }

  let clockCalls = 0;
  const execFile: ExecFileImpl = async (file, args, options = {}) => {
    if (file === stubPath) {
      const sub = args.includes("--json") ? args[args.indexOf("--json") + 1] : args[2];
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
      if (sub === "pipe") {
        bucket.set(rest!, {
          body: Buffer.from(options.input ?? "", "binary"),
          lastModified: "2026-12-07T10:05:00Z",
        });
        return { stdout: "", stderr: "", code: 0 };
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
      if (cmd[0] === "psql") {
        const sql = cmd[cmd.indexOf("-c") + 1]!;
        if (sql.includes("pg_control_system")) return { stdout: "7411\n", stderr: "", code: 0 };
        if (sql.includes("pg_control_checkpoint")) return { stdout: `${liveTimeline}\n`, stderr: "", code: 0 };
        if (sql.includes("wal_segment_size")) return { stdout: "16MB\n", stderr: "", code: 0 };
        if (sql.includes("pg_is_in_recovery")) return { stdout: "f\n", stderr: "", code: 0 };
        if (sql.includes("pg_current_wal_insert_lsn")) return { stdout: "0/3000100\n", stderr: "", code: 0 };
        if (sql.includes("clock_timestamp")) {
          clockCalls += 1;
          return {
            stdout: clockCalls === 1 ? "2026-12-07T10:00:00.123456Z\n" : "2026-12-07T10:01:00.654321Z\n",
            stderr: "",
            code: 0,
          };
        }
      }
    }
    return { stdout: "", stderr: `unexpected ${file} ${args.join(" ")}`, code: 1 };
  };

  const spawn: SpawnImpl = (_file, args) => {
    const stdin = new PassThrough();
    const stdout = new PassThrough();
    const stderr = new PassThrough();
    let resolveExit!: (res: { code: number; signal: NodeJS.Signals | null }) => void;
    const exit = new Promise<{ code: number; signal: NodeJS.Signals | null }>((r) => {
      resolveExit = r;
    });
    const finish = (code: number, signal: NodeJS.Signals | null = null) => {
      stdout.end();
      stderr.end();
      resolveExit({ code, signal });
    };

    if (args.includes("pg_basebackup")) {
      queueMicrotask(() => {
        const half = Math.floor(opts.tarBytes.length / 2);
        stdout.write(opts.tarBytes.subarray(0, half));
        stdout.write(opts.tarBytes.subarray(half));
        finish(opts.basebackupExitCode ?? 0);
      });
    } else {
      stdin.on("data", (chunk: Buffer) => {
        const text = chunk.toString("utf8");
        if (text.includes("pg_try_advisory_lock")) stdout.write(`${opts.lockResult ?? "t"}\n`);
        if (text.includes("\\q")) finish(0);
      });
    }

    const proc: SpawnedProcess = {
      stdin,
      stdout,
      stderr,
      exit,
      kill(sig) {
        finish(143, sig ?? "SIGTERM");
      },
    };
    return proc;
  };

  return { bucket, execFile, spawn };
}

describe("live backup run", () => {
  const manifestJson = JSON.stringify({
    "PostgreSQL-Backup-Manifest-Version": 1,
    "WAL-Ranges": [{ Timeline: 1, "Start-LSN": "0/2000028", "End-LSN": "0/3000100" }],
  });

  it("streams pg_basebackup, slices into parts, waits for WAL range, and writes backup.json + backup.json.sbenc", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const tarBytes = makeTar([
      { name: "PG_VERSION", body: Buffer.from("16\n") },
      { name: "base/1/1259", body: Buffer.alloc(4096, 0xab) },
      { name: "backup_manifest", body: Buffer.from(manifestJson, "utf8") },
    ]);
    const h = makeHarness({
      tarBytes,
      walSegments: ["000000010000000000000002", "000000010000000000000003"],
    });
    const transport = new ExecTransport({ execFile: h.execFile, spawn: h.spawn, source: config.source });
    const res = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      partBytes: 2048,
      now: () => Date.parse("2026-12-07T10:00:00Z"),
      walWaitTimeoutMs: 2000,
      walWaitPollMs: 10,
    });

    expect(res.exitCode).toBe(0);
    expect(res.record).not.toBeNull();
    const rec = res.record!;
    expect(rec.startSeg).toBe("2");
    expect(rec.stopSeg).toBe("3");
    expect(rec.kid).toBe(kidOf(keys.publicKey));
    expect(rec.uncompressedBytes).toBe(tarBytes.length);
    expect(rec.parts.length).toBe(Math.ceil(tarBytes.length / 2048));

    // Verify loadBase authenticates the written backup.json + backup.json.sbenc pair!
    const reader = new S3Client({
      target: config.targets[0]!,
      role: "reader",
      prefix: "acme/prod/v1/",
      env: ENV,
      execFile: h.execFile,
      binding: stubBinding(),
    });
    const loaded = await loadBase({
      source: reader,
      prefix: "acme/prod/v1/",
      backupId: rec.backupId,
      privateKeys: [keys.privateKey],
      mode: "sbenc1",
    });
    expect(loaded).toEqual(parseRecord(h.bucket.get(`acme/prod/v1/base/${rec.backupId}/backup.json`)!.body));
  });

  it("refuses with exit 3 on fence mismatch without spawning pg_basebackup (S12)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const h = makeHarness({
      tarBytes: makeTar([{ name: "backup_manifest", body: Buffer.from(manifestJson) }]),
      fenceTimeline: 1,
      liveTimeline: 2,
    });
    const transport = new ExecTransport({ execFile: h.execFile, spawn: h.spawn, source: config.source });
    const res = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
    });
    expect(res.exitCode).toBe(3);
    expect([...h.bucket.keys()].some((k) => k.includes("/base/"))).toBe(false);
  });

  it("exits 1 without writing completion markers when required WAL segments do not arrive in time", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const h = makeHarness({
      tarBytes: makeTar([{ name: "backup_manifest", body: Buffer.from(manifestJson) }]),
      walSegments: ["000000010000000000000002"], // missing segment 3!
    });
    const transport = new ExecTransport({ execFile: h.execFile, spawn: h.spawn, source: config.source });
    const res = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      walWaitTimeoutMs: 50,
      walWaitPollMs: 10,
    });
    expect(res.exitCode).toBe(1);
    expect(res.error).toMatch(/timed out waiting for WAL segments/i);
    expect([...h.bucket.keys()].some((k) => k.endsWith("backup.json.sbenc"))).toBe(false);
  });

  it("refuses with exit 3 and zero puts when an sbenc1 config reaches runBackup without a usable public key (P1-3)", async () => {
    const keys = generateKeyPair();
    const valid = makeConfig(keys.publicKey);
    const tarBytes = makeTar([{ name: "backup_manifest", body: Buffer.from(manifestJson) }]);
    for (const encryption of [{ mode: "sbenc1" }, { mode: "sbenc1", publicKey: "not-a-key" }] as const) {
      const config: RecoveryConfig = { ...valid, encryption };
      const h = makeHarness({ tarBytes });
      let puts = 0;
      const countingExecFile: ExecFileImpl = async (file, args, options = {}) => {
        if (file === stubPath && args.includes("pipe")) puts += 1;
        return h.execFile(file, args, options);
      };
      const transport = new ExecTransport({ execFile: countingExecFile, spawn: h.spawn, source: config.source });
      const res = await runBackup({
        config,
        transport,
        makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: countingExecFile, binding: stubBinding() }),
      });
      expect(res.exitCode).toBe(3);
      expect(res.error).toMatch(/public key/i);
      expect(puts).toBe(0);
      expect([...h.bucket.keys()].some((k) => k.includes("/base/"))).toBe(false);
    }
  });

  it("refuses with exit 1 when the backup id prefix already holds objects, without spawning the backup (P1-2)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const h = makeHarness({
      tarBytes: makeTar([{ name: "backup_manifest", body: Buffer.from(manifestJson) }]),
    });
    // Every id candidate collides: the guard must regenerate and then refuse, before pg_basebackup runs.
    const collidingExecFile: ExecFileImpl = async (file, args, options = {}) => {
      if (file === stubPath) {
        const url = args[args.length - 1]!;
        if (typeof url === "string" && /\/base\/[^/]+\/\*$/.test(url)) {
          return {
            stdout: `${JSON.stringify({ key: "acme/prod/v1/base/20261207T100000Z-ffff/part-00000.zst.sbenc", size: 10, last_modified: "2026-12-07T10:00:00Z" })}\n`,
            stderr: "",
            code: 0,
          };
        }
      }
      return h.execFile(file, args, options);
    };
    const transport = new ExecTransport({ execFile: collidingExecFile, spawn: h.spawn, source: config.source });
    const res = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: collidingExecFile, binding: stubBinding() }),
      walWaitTimeoutMs: 50,
      walWaitPollMs: 10,
    });
    expect(res.exitCode).toBe(1);
    expect(res.error).toMatch(/already holds|refusing to overwrite/);
    expect([...h.bucket.keys()].some((k) => k.includes("/base/"))).toBe(false);
  });

  it("aborts without overwriting a pre-seeded part of another size and writes no completion marker (P1-2)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const id = "20261207T100000Z-1a2b";
    const tarBytes = makeTar([
      { name: "PG_VERSION", body: Buffer.from("16\n") },
      { name: "base/1/1259", body: Buffer.alloc(4096, 0xab) },
      { name: "backup_manifest", body: Buffer.from(manifestJson, "utf8") },
    ]);
    const h = makeHarness({ tarBytes });
    const stale = Buffer.from("stale-bytes");
    const partKey = `acme/prod/v1/base/${id}/part-00000.zst.sbenc`;
    h.bucket.set(partKey, { body: stale, lastModified: "2026-12-07T09:00:00Z" });
    // The prefix guard is blind to the stale part (race simulation); the per-part head check must stop.
    const guardedExecFile: ExecFileImpl = async (file, args, options = {}) => {
      if (file === stubPath) {
        const url = args[args.length - 1]!;
        if (typeof url === "string" && url.endsWith(`/base/${id}/*`)) {
          return { stdout: "", stderr: "ERROR no object found", code: 1 };
        }
      }
      return h.execFile(file, args, options);
    };
    const transport = new ExecTransport({ execFile: guardedExecFile, spawn: h.spawn, source: config.source });
    const res = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: guardedExecFile, binding: stubBinding() }),
      partBytes: 2048,
      backupId: id,
      now: () => Date.parse("2026-12-07T10:00:00Z"),
      walWaitTimeoutMs: 50,
      walWaitPollMs: 10,
    });
    expect(res.exitCode).toBe(1);
    expect(res.error).toMatch(/refusing to overwrite|present with/);
    expect(h.bucket.get(partKey)?.body.equals(stale)).toBe(true);
    expect([...h.bucket.keys()].some((k) => k.endsWith("backup.json.sbenc"))).toBe(false);
  });

  it("returns exit 1 instead of rejecting when the live database read fails because the source is gone (P2-6)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const tarBytes = makeTar([{ name: "backup_manifest", body: Buffer.from(manifestJson) }]);
    const h = makeHarness({ tarBytes });
    const failingExecFile: ExecFileImpl = async (file, args, options = {}) => {
      if (file === "docker") {
        const sep = args.indexOf("--");
        const cmd = args.slice(sep + 2);
        if (cmd[0] === "psql") {
          return {
            stdout: "",
            stderr: "Error response from daemon: No such container: pg-primary",
            code: 128,
          };
        }
      }
      return h.execFile(file, args, options);
    };
    const transport = new ExecTransport({ execFile: failingExecFile, spawn: h.spawn, source: config.source });
    const res = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      walWaitTimeoutMs: 50,
      walWaitPollMs: 10,
    });
    expect(res.exitCode).toBe(1);
    expect(res.backupId).toBeNull();
    expect(res.record).toBeNull();
    expect(res.error).toMatch(/source container lost.*128/i);
  });

  it("returns exit 1 instead of rejecting when the backup id-prefix listing fails (P2-6)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const tarBytes = makeTar([{ name: "backup_manifest", body: Buffer.from(manifestJson) }]);
    const h = makeHarness({ tarBytes });
    const failingExecFile: ExecFileImpl = async (file, args, options = {}) => {
      if (file === stubPath) {
        const url = args[args.length - 1]!;
        if (typeof url === "string" && /\/base\//.test(url)) {
          return { stdout: "", stderr: "ERROR connection refused", code: 1 };
        }
      }
      return h.execFile(file, args, options);
    };
    const transport = new ExecTransport({ execFile: failingExecFile, spawn: h.spawn, source: config.source });
    const res = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) =>
        new S3Client({ target, role, prefix, env: ENV, execFile: failingExecFile, binding: stubBinding() }),
      walWaitTimeoutMs: 50,
      walWaitPollMs: 10,
    });
    expect(res.exitCode).toBe(1);
    expect(res.record).toBeNull();
    expect(res.error).toMatch(/\/base\//i);
    expect([...h.bucket.keys()].some((k) => k.includes("/base/"))).toBe(false);
  });

  it("returns exit 1 instead of rejecting when a required WAL-range listing fails while waiting (P2-6)", async () => {
    const keys = generateKeyPair();
    const config = makeConfig(keys.publicKey);
    const tarBytes = makeTar([
      { name: "PG_VERSION", body: Buffer.from("16\n") },
      { name: "backup_manifest", body: Buffer.from(manifestJson, "utf8") },
    ]);
    const h = makeHarness({
      tarBytes,
      walSegments: ["000000010000000000000002", "000000010000000000000003"],
    });
    const failingExecFile: ExecFileImpl = async (file, args, options = {}) => {
      if (file === stubPath) {
        const url = args[args.length - 1]!;
        if (typeof url === "string" && /\/wal\//.test(url)) {
          return { stdout: "", stderr: "ERROR connection refused", code: 1 };
        }
      }
      return h.execFile(file, args, options);
    };
    const transport = new ExecTransport({ execFile: failingExecFile, spawn: h.spawn, source: config.source });
    const res = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) =>
        new S3Client({ target, role, prefix, env: ENV, execFile: failingExecFile, binding: stubBinding() }),
      partBytes: 2048,
      walWaitTimeoutMs: 2000,
      walWaitPollMs: 10,
    });
    expect(res.exitCode).toBe(1);
    expect(res.record).toBeNull();
    expect(res.error).toMatch(/\/wal\//i);
    expect([...h.bucket.keys()].some((k) => k.endsWith("backup.json.sbenc"))).toBe(false);
  });
});

/**
 * Group D (BRANCH.md lot 10): an integrity refusal ends the backup run. On an optional target it must not be
 * folded into `degradedTargets` — the next part would spawn the same refused bytes — and the result reports 3
 * with the binding's own message, never a reformatted source-loss detail.
 */
describe("integrity refusal is terminal", () => {
  const manifestJson = JSON.stringify({
    "PostgreSQL-Backup-Manifest-Version": 1,
    "WAL-Ranges": [{ Timeline: 1, "Start-LSN": "0/2000028", "End-LSN": "0/3000100" }],
  });

  /** A binding over the stub that refuses once `allow` successful checks have happened. */
  function driftingBinding(allow: number, counter: { calls: number }): BinaryBinding {
    const real = stubBinding();
    return {
      ...real,
      get name() {
        return real.name;
      },
      get pin() {
        return real.pin;
      },
      get platform() {
        return real.platform;
      },
      get mode() {
        return real.mode;
      },
      get configuredPath() {
        return real.configuredPath;
      },
      candidates: () => real.candidates(),
      bound: () => real.bound(),
      async file() {
        counter.calls += 1;
        if (counter.calls > allow) {
          throw new BinaryBindingError(
            `binary s5cmd at ${stubPath} refused: digest sha256:${"0".repeat(64)} does not match the pinned sha256:${stubSha256}`,
            "integrity",
          );
        }
        return real.file();
      },
    };
  }

  it("does not degrade an optional target: the run ends with exit 3 and the binding's message", async () => {
    const keys = generateKeyPair();
    const valid = makeConfig(keys.publicKey);
    // A second, optional target: the path that used to swallow any error into `degradedTargets`.
    const config: RecoveryConfig = {
      ...valid,
      targets: [
        valid.targets[0]!,
        {
          name: "optional",
          bucket: "acme-optional",
          endpoint: "https://s3-optional.example.invalid",
          region: "eu-west-1",
          failureDomain: "eu-central",
          required: false,
          credentialsEnv: {
            writer: { accessKey: "W_KEY", secretKey: "W_SECRET" },
            reader: { accessKey: "R_KEY", secretKey: "R_SECRET" },
            pruner: { accessKey: "P_KEY", secretKey: "P_SECRET" },
          },
        },
      ],
    };
    const h = makeHarness({ tarBytes: makeTar([{ name: "backup_manifest", body: Buffer.from(manifestJson) }]) });
    const transport = new ExecTransport({ execFile: h.execFile, spawn: h.spawn, source: config.source });
    // Only the optional target is refused: the required one binds, so the run reaches the optional upload
    // path — the branch that used to fold any error into `degradedTargets` and carry on.
    const counter = { calls: 0 };
    const res = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) =>
        new S3Client({
          target,
          role,
          prefix,
          env: ENV,
          execFile: h.execFile,
          binding: target.name === "optional" ? driftingBinding(0, counter) : stubBinding(),
        }),
      walWaitTimeoutMs: 50,
      walWaitPollMs: 10,
    });
    process.stderr.write(`PROBE ${JSON.stringify({ exit: res.exitCode, err: res.error, degraded: res.degradedTargets })}\n`);
    expect(res.exitCode).toBe(3);
    expect(res.error).toMatch(/s5cmd/);
    expect(res.error).toMatch(/does not match the pin/);
    // Not degraded: the refusal is the run's own outcome, not a per-target warning to carry on past.
    expect(res.degradedTargets).toEqual([]);
  });

  it("does not degrade an optional target when the refusal happens publishing the completion marker", async () => {
    const keys = generateKeyPair();
    const valid = makeConfig(keys.publicKey);
    const config: RecoveryConfig = {
      ...valid,
      targets: [
        valid.targets[0]!,
        {
          name: "optional",
          bucket: "acme-optional",
          endpoint: "https://s3-optional.example.invalid",
          region: "eu-west-1",
          failureDomain: "eu-central",
          required: false,
          credentialsEnv: {
            writer: { accessKey: "W_KEY", secretKey: "W_SECRET" },
            reader: { accessKey: "R_KEY", secretKey: "R_SECRET" },
            pruner: { accessKey: "P_KEY", secretKey: "P_SECRET" },
          },
        },
      ],
    };
    const h = makeHarness({
      tarBytes: makeTar([{ name: "backup_manifest", body: Buffer.from(manifestJson) }]),
      walSegments: ["000000010000000000000002", "000000010000000000000003"],
    });
    const transport = new ExecTransport({ execFile: h.execFile, spawn: h.spawn, source: config.source });
    const res = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) => {
        const client = new S3Client({
          target,
          role,
          prefix,
          env: ENV,
          execFile: h.execFile,
          binding: stubBinding(),
        });
        if (target.name !== "optional") return client;
        // The harness shares one bucket between targets, so the required target's marker would make the
        // optional head decide "skip" and never reach `put`: report the marker keys absent on this target.
        const head = client.head.bind(client);
        client.head = async (key: string) => (key.includes("backup.json") ? null : head(key));
        const put = client.put.bind(client);
        client.put = async (key: string, bytes: Buffer): Promise<void> => {
          if (key.endsWith("backup.json.sbenc")) {
            throw new BinaryBindingError(
              `binary s5cmd at ${stubPath} refused: digest sha256:${"0".repeat(64)} does not match the pinned sha256:${stubSha256}`,
              "integrity",
            );
          }
          return put(key, bytes);
        };
        return client;
      },
      walWaitTimeoutMs: 2000,
      walWaitPollMs: 10,
    });
    // The marker phase must not fold the refusal into degradedTargets with exit 0.
    expect(res.exitCode).toBe(3);
    expect(res.error).toMatch(/does not match the pin/);
    expect(res.degradedTargets).toEqual([]);
    expect(res.record).toBeNull();
  });
});
