import { PassThrough } from "node:stream";
import { describe, expect, it } from "vitest";
import { runArchive } from "../src/archive-run.js";
import { BinaryBindingError, type BinaryBinding } from "../src/binding.js";
import { parseConfig, type RecoveryConfig } from "../src/config.js";
import type { ExecFileImpl, ExecFileImplBytes, SpawnImpl, SpawnedProcess } from "../src/exec.js";
import { planReplicate } from "../src/replicate.js";
import { S3Client } from "../src/s3.js";
import { generateKeyPair } from "../src/sbenc.js";
import { ExecTransport } from "../src/transport.js";
import { stubBinding, stubPath, stubSha256 } from "./support/stub-binding.js";

const SEG_SIZE = 1024 * 1024; // 1 MiB for fast unit tests (power of two)

function makeConfig(overrides: Partial<Record<string, unknown>> = {}): RecoveryConfig {
  const keys = generateKeyPair();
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
      {
        name: "second",
        bucket: "acme-second",
        endpoint: "https://s3-second.example.invalid",
        region: "eu-central-1",
        failureDomain: "eu-central",
        required: false,
        credentialsEnv: {
          writer: { accessKey: "W2_KEY", secretKey: "W2_SECRET" },
          reader: { accessKey: "R2_KEY", secretKey: "R2_SECRET" },
          pruner: { accessKey: "P2_KEY", secretKey: "P2_SECRET" },
        },
      },
    ],
    encryption: { mode: "sbenc1", publicKey: keys.publicKey },
    schedule: { pollSeconds: 1, heartbeatSeconds: 10, baseBackup: "daily" },
    retention: { baseBackups: 7 },
    ...overrides,
  });
}

const ENV: NodeJS.ProcessEnv = {
  PATH: "/usr/bin",
  W_KEY: "w-ak",
  W_SECRET: "w-sk",
  R_KEY: "r-ak",
  R_SECRET: "r-sk",
  P_KEY: "p-ak",
  P_SECRET: "p-sk",
  W2_KEY: "w2-ak",
  W2_SECRET: "w2-sk",
  R2_KEY: "r2-ak",
  R2_SECRET: "r2-sk",
  P2_KEY: "p2-ak",
  P2_SECRET: "p2-sk",
};

interface HarnessOptions {
  timeline?: number;
  systemId?: string;
  inRecovery?: boolean;
  insertLsn?: string;
  statLastArchivedWal?: string;
  lockResult?: "t" | "f";
  dropLockAfterAcquire?: boolean;
  downTargets?: Set<string>;
}

function makeHarness(opts: HarnessOptions = {}) {
  const spool = new Map<string, Buffer>();
  const buckets: Record<string, Map<string, { body: Buffer; lastModified: string }>> = {
    "acme-offsite": new Map([
      [
        `acme/prod/v1/fence/${opts.systemId ?? "7411"}-${(opts.timeline ?? 1).toString(16).padStart(8, "0")}`,
        { body: Buffer.from("ok"), lastModified: "2026-12-07T00:00:00Z" },
      ],
    ]),
    "acme-second": new Map([
      [
        `acme/prod/v1/fence/${opts.systemId ?? "7411"}-${(opts.timeline ?? 1).toString(16).padStart(8, "0")}`,
        { body: Buffer.from("ok"), lastModified: "2026-12-07T00:00:00Z" },
      ],
    ]),
  };
  const removed: string[] = [];
  const downTargets = opts.downTargets ?? new Set<string>();
  const timeline = opts.timeline ?? 1;
  const systemId = opts.systemId ?? "7411";

  const execFile: ExecFileImpl = async (file, args, options = {}) => {
    if (file === stubPath) {
      const sub = args.includes("--json") ? args[args.indexOf("--json") + 1] : args[2];
      const url = args[args.length - 1]!;
      const match = /^s3:\/\/([^/]+)\/(.*)$/.exec(url);
      if (!match) return { stdout: "", stderr: "bad url", code: 1 };
      const [, bucketName, rest] = match;
      if (downTargets.has(bucketName!)) {
        return { stdout: "", stderr: "ERROR connection refused", code: 1 };
      }
      const bucket = buckets[bucketName!];
      if (!bucket) return { stdout: "", stderr: "ERROR NoSuchBucket", code: 1 };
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
          lastModified: "2026-12-07T12:00:00Z",
        });
        return { stdout: "", stderr: "", code: 0 };
      }
      return { stdout: "", stderr: `unsupported ${sub}`, code: 1 };
    }
    if (file === "docker") {
      const sep = args.indexOf("--");
      const cmd = args.slice(sep + 2);
      if (cmd[0] === "ls") {
        return { stdout: [...spool.keys()].join("\n") + (spool.size ? "\n" : ""), stderr: "", code: 0 };
      }
      if (cmd[0] === "rm") {
        const path = cmd[cmd.length - 1]!;
        const name = path.slice(path.lastIndexOf("/") + 1);
        spool.delete(name);
        removed.push(name);
        return { stdout: "", stderr: "", code: 0 };
      }
      if (cmd[0] === "df") {
        return {
          stdout: "Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/vda 1048576 1024 1047552 1% /spool\n",
          stderr: "",
          code: 0,
        };
      }
      if (cmd[0] === "stat") {
        return { stdout: `${Math.floor(Date.parse("2026-12-07T11:59:50Z") / 1000)}\n`, stderr: "", code: 0 };
      }
      if (cmd[0] === "psql") {
        const sql = cmd[cmd.indexOf("-c") + 1]!;
        if (sql.includes("pg_control_system")) return { stdout: `${systemId}\n`, stderr: "", code: 0 };
        if (sql.includes("pg_control_checkpoint")) return { stdout: `${timeline}\n`, stderr: "", code: 0 };
        if (sql.includes("wal_segment_size")) return { stdout: "1MB\n", stderr: "", code: 0 };
        if (sql.includes("pg_is_in_recovery")) return { stdout: `${opts.inRecovery ? "t" : "f"}\n`, stderr: "", code: 0 };
        if (sql.includes("pg_current_wal_insert_lsn")) {
          return { stdout: `${opts.insertLsn ?? "0/200028"}\n`, stderr: "", code: 0 };
        }
        if (sql.includes("pg_stat_archiver")) {
          return { stdout: `${opts.statLastArchivedWal ?? "000000010000000000000001"}\n`, stderr: "", code: 0 };
        }
      }
    }
    return { stdout: "", stderr: `unexpected ${file} ${args.join(" ")}`, code: 1 };
  };

  const execFileBytes: ExecFileImplBytes = async (_file, args) => {
    const path = args[args.length - 1]!;
    const name = path.slice(path.lastIndexOf("/") + 1);
    const body = spool.get(name);
    if (!body) return { stdout: Buffer.alloc(0), stderr: "No such file", code: 1 };
    return { stdout: body, stderr: "", code: 0 };
  };

  const spawn: SpawnImpl = () => {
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
    stdin.on("data", (chunk: Buffer) => {
      const text = chunk.toString("utf8");
      if (text.includes("pg_try_advisory_lock")) {
        stdout.write(`${opts.lockResult ?? "t"}\n`);
        if (opts.dropLockAfterAcquire) {
          queueMicrotask(() => finish(1));
        }
      }
      if (text.includes("\\q")) finish(0);
    });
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

  return { spool, buckets, removed, execFile, execFileBytes, spawn };
}

describe("live archive once / archive run", () => {
  it("drains spool in order (.history, segments, .backup), seals, uploads, confirms, removes, and writes heartbeat", async () => {
    const config = makeConfig();
    const h = makeHarness({ insertLsn: "0/300028", statLastArchivedWal: "000000010000000000000002" });
    h.spool.set("000000010000000000000002", Buffer.alloc(SEG_SIZE, 0x22));
    h.spool.set("000000010000000000000001", Buffer.alloc(SEG_SIZE, 0x11));
    h.spool.set("000000010000000000000002.00000028.backup", Buffer.from("START WAL LOCATION\n"));
    h.spool.set(".000000010000000000000003.tmp", Buffer.from("partial"));
    h.spool.set("weird-note.txt", Buffer.from("leave me"));

    const transport = new ExecTransport({
      execFile: h.execFile,
      execFileBytes: h.execFileBytes,
      spawn: h.spawn,
      source: config.source,
    });
    const res = await runArchive({
      config,
      once: true,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      now: () => Date.parse("2026-12-07T12:00:00Z"),
    });

    expect(res.exitCode).toBe(0);
    expect(res.archived).toEqual([
      "000000010000000000000001",
      "000000010000000000000002",
      "000000010000000000000002.00000028.backup",
    ]);
    expect(h.removed).toEqual(res.archived);
    // Temp file and unknown file are left untouched in the spool.
    expect(h.spool.has(".000000010000000000000003.tmp")).toBe(true);
    expect(h.spool.has("weird-note.txt")).toBe(true);
    // Both targets received the sealed objects and the heartbeat.
    for (const bucketName of ["acme-offsite", "acme-second"]) {
      const b = h.buckets[bucketName]!;
      expect(b.has("acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc")).toBe(true);
      expect(b.has("acme/prod/v1/wal/00000001/000000010000000000000002.zst.sbenc")).toBe(true);
      expect(b.has("acme/prod/v1/wal/00000001/000000010000000000000002.00000028.backup.zst.sbenc")).toBe(true);
      expect(b.has("acme/prod/v1/status/archiver.json")).toBe(true);
    }
    expect(res.heartbeat?.unarchivedBytes).toBe(0);
    expect(res.heartbeat?.spoolDepth).toBe(0);
    expect(res.heartbeat?.degradedTargets).toEqual([]);
  });

  it("exits 1 when the advisory lock is already held by another runner (S13)", async () => {
    const config = makeConfig();
    const h = makeHarness({ lockResult: "f" });
    const transport = new ExecTransport({
      execFile: h.execFile,
      execFileBytes: h.execFileBytes,
      spawn: h.spawn,
      source: config.source,
    });
    const res = await runArchive({
      config,
      once: true,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
    });
    expect(res.exitCode).toBe(1);
    expect(res.error).toMatch(/advisory lock/i);
  });

  it("refuses with exit 3 and zero puts when an sbenc1 config reaches runArchive without a usable public key (P1-3)", async () => {
    const base = makeConfig();
    for (const encryption of [{ mode: "sbenc1" }, { mode: "sbenc1", publicKey: "not-a-key" }] as const) {
      const config: RecoveryConfig = { ...base, encryption };
      const h = makeHarness();
      h.spool.set("000000010000000000000001", Buffer.alloc(SEG_SIZE, 0x66));
      let puts = 0;
      const countingExecFile: ExecFileImpl = async (file, args, options = {}) => {
        if (file === stubPath && args.includes("pipe")) puts += 1;
        return h.execFile(file, args, options);
      };
      const transport = new ExecTransport({
        execFile: countingExecFile,
        execFileBytes: h.execFileBytes,
        spawn: h.spawn,
        source: config.source,
      });
      const res = await runArchive({
        config,
        once: true,
        transport,
        makeS3: (target, role, prefix) =>
          new S3Client({ target, role, prefix, env: ENV, execFile: countingExecFile, binding: stubBinding() }),
      });
      expect(res.exitCode).toBe(3);
      expect(res.error).toMatch(/public key/i);
      expect(puts).toBe(0);
      expect(h.spool.has("000000010000000000000001")).toBe(true);
    }
  });

  it("exits 3 on fence mismatch and neither uploads nor deletes from the spool (S12)", async () => {
    const config = makeConfig();
    const h = makeHarness({ timeline: 2 });
    // Overwrite fence to timeline 1 while live DB is on timeline 2.
    h.buckets["acme-offsite"]!.clear();
    h.buckets["acme-offsite"]!.set("acme/prod/v1/fence/7411-00000001", {
      body: Buffer.from("ok"),
      lastModified: "2026-12-07T00:00:00Z",
    });
    h.spool.set("000000020000000000000001", Buffer.alloc(SEG_SIZE, 0x33));

    const transport = new ExecTransport({
      execFile: h.execFile,
      execFileBytes: h.execFileBytes,
      spawn: h.spawn,
      source: config.source,
    });
    const res = await runArchive({
      config,
      once: true,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
    });
    expect(res.exitCode).toBe(3);
    expect(h.spool.has("000000020000000000000001")).toBe(true);
    expect(h.buckets["acme-offsite"]!.has("acme/prod/v1/wal/00000002/000000020000000000000001.zst.sbenc")).toBe(
      false,
    );
  });

  it("exits 1 without overwriting or removing the spool file on size conflict (S13)", async () => {
    const config = makeConfig();
    const h = makeHarness();
    const key = "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc";
    h.buckets["acme-offsite"]!.set(key, { body: Buffer.from("different-size"), lastModified: "2026-12-07T01:00:00Z" });
    h.spool.set("000000010000000000000001", Buffer.alloc(SEG_SIZE, 0x44));

    const transport = new ExecTransport({
      execFile: h.execFile,
      execFileBytes: h.execFileBytes,
      spawn: h.spawn,
      source: config.source,
    });
    const res = await runArchive({
      config,
      once: true,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
    });
    expect(res.exitCode).toBe(1);
    expect(h.spool.has("000000010000000000000001")).toBe(true);
    expect(h.buckets["acme-offsite"]!.get(key)?.body.toString()).toBe("different-size");
  });

  it("drains spool and records optional target as degraded when optional target is down (S15)", async () => {
    const config = makeConfig();
    const h = makeHarness({
      downTargets: new Set(["acme-second"]),
      insertLsn: "0/200028",
      statLastArchivedWal: "000000010000000000000001",
    });
    h.spool.set("000000010000000000000001", Buffer.alloc(SEG_SIZE, 0x55));

    const transport = new ExecTransport({
      execFile: h.execFile,
      execFileBytes: h.execFileBytes,
      spawn: h.spawn,
      source: config.source,
    });
    const res = await runArchive({
      config,
      once: true,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
      now: () => Date.parse("2026-12-07T12:00:00Z"),
    });
    expect(res.exitCode).toBe(0);
    expect(h.spool.size).toBe(0);
    expect(res.degradedTargets).toEqual(["second"]);
    expect(res.heartbeat?.degradedTargets).toEqual(["second"]);
  });

  it("returns exit 1 with a JSON error line instead of rejecting on a wrong-size segment (P2-6)", async () => {
    const config = makeConfig();
    const h = makeHarness();
    h.spool.set("000000010000000000000001", Buffer.alloc(SEG_SIZE - 1, 0x11));
    const transport = new ExecTransport({
      execFile: h.execFile,
      execFileBytes: h.execFileBytes,
      spawn: h.spawn,
      source: config.source,
    });
    const res = await runArchive({
      config,
      once: true,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
    });
    expect(res.exitCode).toBe(1);
    expect(res.error).toMatch(/bytes/i);
    expect(res.lines.some((line) => (JSON.parse(line) as { event?: string }).event === "error")).toBe(true);
    expect(h.spool.has("000000010000000000000001")).toBe(true);
  });

  it("returns exit 1 with a JSON error line when the spool listing fails because the source is gone (S4, P2-6)", async () => {
    const config = makeConfig();
    const h = makeHarness();
    h.spool.set("000000010000000000000001", Buffer.alloc(SEG_SIZE, 0x11));
    const failingExecFile: ExecFileImpl = async (file, args, options = {}) => {
      if (file === "docker") {
        const sep = args.indexOf("--");
        const cmd = args.slice(sep + 2);
        if (cmd[0] === "ls") {
          return {
            stdout: "",
            stderr: "Error response from daemon: No such container: pg-primary",
            code: 128,
          };
        }
      }
      return h.execFile(file, args, options);
    };
    const transport = new ExecTransport({
      execFile: failingExecFile,
      execFileBytes: h.execFileBytes,
      spawn: h.spawn,
      source: config.source,
    });
    const res = await runArchive({
      config,
      once: true,
      transport,
      makeS3: (target, role, prefix) =>
        new S3Client({ target, role, prefix, env: ENV, execFile: failingExecFile, binding: stubBinding() }),
    });
    expect(res.exitCode).toBe(1);
    expect(res.error).toMatch(/source container lost.*128/i);
    expect(res.lines.some((line) => (JSON.parse(line) as { event?: string }).event === "error")).toBe(true);
  });

  it("returns exit 1 with a JSON error line when the advisory lock session drops (P2-6)", async () => {
    const config = makeConfig();
    const h = makeHarness({ dropLockAfterAcquire: true });
    h.spool.set("000000010000000000000001", Buffer.alloc(SEG_SIZE, 0x11));
    const transport = new ExecTransport({
      execFile: h.execFile,
      execFileBytes: h.execFileBytes,
      spawn: h.spawn,
      source: config.source,
    });
    const res = await runArchive({
      config,
      once: true,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() }),
    });
    expect(res.exitCode).toBe(1);
    expect(res.error).toMatch(/advisory lock session/i);
    expect(res.lines.some((line) => (JSON.parse(line) as { event?: string }).event === "error")).toBe(true);
  });

  it("allows planReplicate to overwrite status/archiver.json while refusing conflicts on archive objects", () => {
    const plan = planReplicate({
      prefix: "acme/prod/v1/",
      source: [
        { name: "acme/prod/v1/status/archiver.json", bytes: 260, lastModified: "2026-12-07T12:00:00Z" },
        { name: "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc", bytes: 100, lastModified: "2026-12-07T12:00:00Z" },
      ],
      destination: [
        { name: "acme/prod/v1/status/archiver.json", bytes: 240, lastModified: "2026-12-07T11:00:00Z" },
      ],
    });
    expect(plan.conflicts).toEqual([]);
    expect(plan.copies).toContain("acme/prod/v1/status/archiver.json");
    expect(plan.copies).toContain("acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc");
  });
});

/**
 * Group D (BRANCH.md lot 10): an integrity refusal is terminal. The bytes on disk are not the pinned ones, so
 * every later spawn would execute them again — the run stops at once instead of degrading a target, retrying,
 * or continuing with the next spool file.
 */
describe("integrity refusal is terminal", () => {
  /** A binding over the stub that starts refusing once `failAfter` successful checks have happened. */
  function driftingBinding(failAfter: number, counter: { calls: number; refused: number }): BinaryBinding {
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
        if (counter.calls > failAfter) {
          counter.refused += 1;
          throw new BinaryBindingError(
            `binary s5cmd at ${stubPath} refused: digest sha256:${"0".repeat(64)} does not match the pinned sha256:${stubSha256}`,
            "integrity",
          );
        }
        return real.file();
      },
    };
  }

  it("stops the archive on the first integrity failure, without a retry or a second spawn", async () => {
    const config = makeConfig();
    const h = makeHarness();
    // Three spool files: a run that kept going would attempt all three.
    h.spool.set("000000010000000000000001", Buffer.alloc(SEG_SIZE, 0x11));
    h.spool.set("000000010000000000000002", Buffer.alloc(SEG_SIZE, 0x22));
    h.spool.set("000000010000000000000003", Buffer.alloc(SEG_SIZE, 0x33));
    const transport = new ExecTransport({
      execFile: h.execFile,
      execFileBytes: h.execFileBytes,
      spawn: h.spawn,
      source: config.source,
    });
    const counter = { calls: 0, refused: 0 };
    const binding = driftingBinding(1, counter);
    const res = await runArchive({
      config,
      once: false,
      maxLoops: 5,
      transport,
      makeS3: (target, role, prefix) => new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding }),
      now: () => Date.parse("2026-12-07T12:00:00Z"),
    });
    // Terminal: exit 3 (refused), not 1 (a target failure), and the message names the binary, not the bucket.
    expect(res.exitCode).toBe(3);
    expect(res.error).toMatch(/s5cmd/);
    expect(res.error).toMatch(/does not match the pin/);
    expect(res.error).not.toMatch(/target .*: /);
    // The refusals all come from the one failed head; no later loop or spool file re-attempted the binary.
    expect(counter.refused).toBeGreaterThan(0);
    // Nothing was archived or removed, and no loop beyond the failing one ran.
    expect(res.archived).toEqual([]);
    expect(h.removed).toEqual([]);
    const b = h.buckets["acme-offsite"]!;
    expect([...b.keys()].some((k) => k.includes("/wal/"))).toBe(false);
  });

  it("stops at once when the optional heartbeat write is refused for integrity, instead of degrading the target", async () => {
    const config = makeConfig();
    const h = makeHarness();
    h.spool.set("000000010000000000000001", Buffer.alloc(SEG_SIZE, 0x11));
    const transport = new ExecTransport({
      execFile: h.execFile,
      execFileBytes: h.execFileBytes,
      spawn: h.spawn,
      source: config.source,
    });
    const res = await runArchive({
      config,
      once: true,
      transport,
      makeS3: (target, role, prefix) => {
        const client = new S3Client({ target, role, prefix, env: ENV, execFile: h.execFile, binding: stubBinding() });
        if (target.name !== "second") return client;
        const put = client.put.bind(client);
        client.put = async (key: string, bytes: Buffer): Promise<void> => {
          if (key.includes("archiver.json")) {
            throw new BinaryBindingError(
              `binary s5cmd at ${stubPath} refused: digest sha256:${"0".repeat(64)} does not match the pinned sha256:${stubSha256}`,
              "integrity",
            );
          }
          return put(key, bytes);
        };
        return client;
      },
      now: () => Date.parse("2026-12-07T12:00:00Z"),
    });
    // Terminal: exit 3 with the binding's message; the optional target is not merely degraded past.
    expect(res.exitCode).toBe(3);
    expect(res.error).toMatch(/does not match the pin/);
    expect(res.degradedTargets).not.toContain("second");
  });
});
