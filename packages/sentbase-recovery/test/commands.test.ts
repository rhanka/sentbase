import { describe, expect, it } from "vitest";
import { createHash } from "node:crypto";
import { readFileSync, realpathSync } from "node:fs";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { makeRunCommand, runCommand } from "../src/commands.js";
import type { ExecFileImpl } from "../src/exec.js";
import { BinaryBindingError, FileBinaryResolver, isIntegrityRefusal, NO_REGISTRY } from "../src/binding.js";
import { RECEIPT_SCHEMA } from "../src/receipt.js";
import { encrypt, generateKeyPair } from "../src/sbenc.js";
import { serializeRecord, sha256 } from "../src/backup.js";
import type { BaseBackupRecord } from "../src/verify.js";

function workspace(files: Record<string, unknown>): string {
  const dir = mkdtempSync(join(tmpdir(), "sentbase-recovery-"));
  for (const [name, content] of Object.entries(files)) {
    writeFileSync(join(dir, name), JSON.stringify(content, null, 2));
  }
  return dir;
}

const config = {
  tenant: "acme",
  cluster: "prod",
  profile: "standard",
  source: {
    transport: "docker",
    container: "pg-primary",
    pgdata: "/var/lib/postgresql/data/pgdata",
    spool: "/var/lib/postgresql/data/sentbase-spool",
    role: "sentbase",
    replicationRole: "sentbase",
    failureDomain: "eu-west",
  },
  targets: [
    {
      name: "offsite",
      bucket: "acme-offsite",
      endpoint: "https://s3.example.invalid",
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
  encryption: { mode: "none" },
  schedule: { pollSeconds: 30, heartbeatSeconds: 60, baseBackup: "daily" },
  retention: { baseBackups: 7 },
};

/**
 * An executable this machine definitely has, pinned to its own digest: the binding suites are about which
 * path gets spawned, not about hashing a release binary. `/bin/true` may be a wrapper script or a symlink to
 * `gnutrue`, so the digest is always computed from the resolved file and never written as a literal.
 */
const stubBin = realpathSync("/bin/true");
const stubSha256 = createHash("sha256").update(readFileSync(stubBin)).digest("hex");
/** Binds both binaries of the runner to the stub: `s5cmd` and the container client. */
const stubResolver = (): FileBinaryResolver =>
  new FileBinaryResolver({
    mode: "lab",
    binaries: {
      s5cmd: { path: stubBin, sha256: stubSha256 },
      kubectl: { path: stubBin, sha256: stubSha256 },
    },
    registry: NO_REGISTRY,
    platform: "linux/amd64",
  });
/** True for the paths the fake answers whatever their basename: the bound stub, and the ad-hoc shims. */
const isBoundStub = (file: string): boolean => file === stubBin || file.endsWith("bound-s5cmd");

function makeFakeS3(buckets: Record<string, Map<string, { body: Buffer; lastModified: string }>>): {
  calls: { file: string; args: string[]; env: NodeJS.ProcessEnv }[];
  execFile: ExecFileImpl;
} {
  const calls: { file: string; args: string[]; env: NodeJS.ProcessEnv }[] = [];
  const execFile: ExecFileImpl = async (file, args, options = {}) => {
    calls.push({ file, args: [...args], env: options.env ?? {} });
    // The runner spawns the bound path, so the fake answers the pinned stub as well as the bare name.
    if (file === "s5cmd" || isBoundStub(file)) {
      const sub = args.includes("--json") ? args[args.indexOf("--json") + 1] : args[2];
      const url = args[args.length - 1]!;
      const match = /^s3:\/\/([^/]+)\/(.*)$/.exec(url);
      if (!match) return { stdout: "", stderr: `bad url ${url}`, code: 1 };
      const [, bucketName, rest] = match;
      const bucket = buckets[bucketName!];
      if (!bucket) return { stdout: "", stderr: "ERROR NoSuchBucket", code: 1 };
      if (sub === "ls") {
        const prefix = rest!.endsWith("*") ? rest!.slice(0, -1) : rest!;
        const lines: string[] = [];
        for (const [key, item] of bucket.entries()) {
          if (key.startsWith(prefix)) {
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
      if (sub === "pipe") {
        bucket.set(rest!, {
          body: Buffer.from(options.input ?? "", "binary"),
          lastModified: "2026-12-06T12:00:00Z",
        });
        return { stdout: "", stderr: "", code: 0 };
      }
      if (sub === "rm") {
        bucket.delete(rest!);
        return { stdout: "", stderr: "", code: 0 };
      }
    }
    if (file === "docker" || file === "kubectl") {
      const sep = args.indexOf("--");
      const inner = sep === -1 ? [] : args.slice(sep + 1);
      const cmd = file === "docker" ? inner.slice(1) : inner;
      if (cmd[0] === "id" && cmd[1] === "-u" && cmd.length === 2) return { stdout: "70\n", stderr: "", code: 0 };
      if (cmd[0] === "id" && cmd[1] === "-u" && cmd[2] === "postgres") return { stdout: "70\n", stderr: "", code: 0 };
      if (cmd[0] === "sh" && cmd[1] === "-c") return { stdout: "/usr/local/bin/gosu\n", stderr: "", code: 0 };
      if (cmd[0] === "df") {
        return {
          stdout: "Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/vda 1048576 1024 1047552 1% /spool\n",
          stderr: "",
          code: 0,
        };
      }
      if (cmd[0] === "psql") {
        const sql = cmd[cmd.indexOf("-c") + 1]!;
        if (sql.includes("pg_control_system")) return { stdout: "7716262232635494419\n", stderr: "", code: 0 };
        if (sql.includes("pg_control_checkpoint")) return { stdout: "1\n", stderr: "", code: 0 };
        if (sql.includes("wal_segment_size")) return { stdout: "16MB\n", stderr: "", code: 0 };
        if (sql.includes("pg_is_in_recovery")) return { stdout: "f\n", stderr: "", code: 0 };
        if (sql.includes("pg_current_wal_insert_lsn")) return { stdout: "0/3000000\n", stderr: "", code: 0 };
        if (sql.includes("pg_last_wal_replay_lsn")) return { stdout: "0/3000000\n", stderr: "", code: 0 };
        if (sql.includes("pg_tablespace")) return { stdout: "0\n", stderr: "", code: 0 };
        if (sql.includes("data_checksums")) return { stdout: "on\n", stderr: "", code: 0 };
        if (sql.includes("rolreplication")) return { stdout: "t\n", stderr: "", code: 0 };
      }
    }
    return { stdout: "", stderr: `unexpected call ${file} ${args.join(" ")}`, code: 1 };
  };
  return { calls, execFile };
}

describe("command dispatch", () => {
  it("refuses a command without its --config", async () => {
    await expect(runCommand({ command: ["verify"], options: {} })).rejects.toThrow(/--config/);
  });

  it("refuses a configuration that fails validation, listing every violation", async () => {
    const dir = workspace({
      "config.json": { ...config, source: { ...config.source, spool: config.source.pgdata } },
    });
    await expect(
      runCommand({ command: ["doctor"], options: { config: join(dir, "config.json") } }),
    ).rejects.toThrow(/spool must be outside/);
  });

  it("renders the configuration as text without touching the source", async () => {
    const dir = workspace({ "config.json": config });
    const result = await runCommand({
      command: ["config", "render"],
      options: { config: join(dir, "config.json") },
    });
    expect(result.exitCode).toBe(0);
    expect(result.stdout).toContain("archive_timeout = 300");
  });

  it("refuses restore without --target-time or when target matches source", async () => {
    const dir = workspace({
      "config.json": config,
      "same.json": {
        transport: "docker",
        container: config.source.container,
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
    });
    const cfgPath = join(dir, "config.json");
    const samePath = join(dir, "same.json");
    await expect(
      runCommand({ command: ["restore"], options: { config: cfgPath, intoConfig: samePath } }),
    ).rejects.toThrow(/--target-time is required/);
    await expect(
      runCommand({
        command: ["restore"],
        options: { config: cfgPath, intoConfig: samePath, targetTime: "latest" },
      }),
    ).rejects.toThrow(/same container as source/);
  });

  it("refuses restore with a non-positive --replay-timeout-minutes before touching the target (P0-2)", async () => {
    const dir = workspace({
      "config.json": config,
      "target.json": {
        transport: "docker",
        container: "pg-restore",
        pgdata: "/var/lib/postgresql/restore/pgdata",
        stagingDir: "/var/lib/postgresql/restore/staging",
      },
    });
    const cfgPath = join(dir, "config.json");
    const targetPath = join(dir, "target.json");
    await expect(
      runCommand({
        command: ["restore"],
        options: { config: cfgPath, intoConfig: targetPath, targetTime: "latest", replayTimeoutMinutes: "bogus" as unknown as number },
      }),
    ).rejects.toThrow(/--replay-timeout-minutes must be a positive number/);
    await expect(
      runCommand({
        command: ["restore"],
        options: { config: cfgPath, intoConfig: targetPath, targetTime: "latest", replayTimeoutMinutes: 0 },
      }),
    ).rejects.toThrow(/--replay-timeout-minutes must be a positive number/);
  });

  it("writes a key pair and prints the public key and kid", async () => {
    const dir = workspace({});
    const out = join(dir, "key.txt");
    const result = await runCommand({ command: ["keygen"], options: { out } });
    const parsed = JSON.parse(result.stdout) as { publicKey: string; kid: string; registerLine: string };
    expect(parsed.publicKey).toHaveLength(43);
    expect(parsed.kid).toMatch(/^[0-9a-f]{16}$/);
    expect(parsed.registerLine).toContain(`kid=${parsed.kid}`);
    expect(readFileSync(out, "utf8").trim()).toHaveLength(43);
  });

  it("checks a receipt and fails one that does not meet the RTO", async () => {
    const receipt = {
      schema: RECEIPT_SCHEMA,
      tenant: "acme",
      cluster: "prod",
      profile: "standard",
      toolGitSha: "abcdef0",
      imageDigests: {},
      postgresVersion: "16.9",
      databaseBytes: 1,
      base: { backupId: "20261205T100000Z-1a2b", ageMinutes: 60, bytes: 1 },
      wal: { segments: 1, bytes: 1 },
      targetTime: "2026-12-05T10:00:00Z",
      targetReached: "instant",
      kid: "none",
      bucket: "acme-offsite",
      failureDomain: "eu-north",
      timings: { resolve: 1000, baseDownload: 60_000, extract: 1, walFetch: 2, replay: 1, promote: 1, checks: 1 },
      rates: { resolve: 0, baseDownload: 0, extract: 0, walFetch: 0, replay: 0, promote: 0, checks: 0 },
      totals: { phaseMs: 61_006, bytes: 2, plaintextBytes: 0, ciphertextBytes: 0 },
      thresholds: { rpoMinutes: 15, rtoMinutes: 120 },
      verdict: "pass",
      synthetic: true,
      findings: [],
    };
    const dir = workspace({ "receipt.json": receipt });
    const pass = await runCommand({ command: ["receipt", "check"], options: { file: join(dir, "receipt.json") } });
    expect(pass.exitCode).toBe(0);

    // Recomputing the RTO from the timings: an inflated totals.phaseMs is a finding, not a slower run.
    const inflated = { ...receipt, totals: { ...receipt.totals, phaseMs: 3 * 60 * 60_000 } };
    writeFileSync(join(dir, "inflated.json"), JSON.stringify(inflated));
    const fail = await runCommand({ command: ["receipt", "check"], options: { file: join(dir, "inflated.json") } });
    expect(fail.exitCode).toBe(3);
    expect(fail.stdout).toMatch(/timings add up to 61006/);

    // The threshold comes from the profile pricing, never from the receipt's own `thresholds`.
    const slow = { ...receipt, timings: { ...receipt.timings, replay: 3 * 60 * 60_000 } };
    slow.totals = { ...receipt.totals, phaseMs: 3 * 60 * 60_000 + 7 };
    writeFileSync(join(dir, "slow.json"), JSON.stringify(slow));
    const tooSlow = await runCommand({ command: ["receipt", "check"], options: { file: join(dir, "slow.json") } });
    expect(tooSlow.exitCode).toBe(3);
    expect(tooSlow.stdout).toMatch(/RTO/);

    const generous = { ...slow, thresholds: { rpoMinutes: 15, rtoMinutes: 600 } };
    writeFileSync(join(dir, "generous.json"), JSON.stringify(generous));
    const refused = await runCommand({ command: ["receipt", "check"], options: { file: join(dir, "generous.json") } });
    expect(refused.exitCode).toBe(3);
    expect(refused.stdout).toMatch(/the standard profile allows 120/);
  });

  it("reports a receipt with a missing or unknown profile as a finding instead of crashing", async () => {
    const dir = workspace({
      "thresholds-only.json": { schema: RECEIPT_SCHEMA, profile: "standard" },
      "no-thresholds.json": { schema: RECEIPT_SCHEMA, profile: "standard", timings: {}, totals: {}, findings: [] },
      "unknown.json": { schema: RECEIPT_SCHEMA, profile: "turbo", timings: {}, totals: {}, findings: [], thresholds: {} },
    });
    for (const name of ["thresholds-only.json", "no-thresholds.json", "unknown.json"]) {
      const result = await runCommand({ command: ["receipt", "check"], options: { file: join(dir, name) } });
      expect(result.exitCode).toBe(3);
      const parsed = JSON.parse(result.stdout) as { pass: boolean; findings: string[] };
      expect(parsed.pass).toBe(false);
      expect(parsed.findings.length).toBeGreaterThan(0);
    }
    const unknown = await runCommand({ command: ["receipt", "check"], options: { file: join(dir, "unknown.json") } });
    expect(unknown.stdout).toMatch(/is not a known profile/);
  });

  it("refuses a receipt whose run recorded findings or lost the check phase", async () => {
    const base = {
      schema: RECEIPT_SCHEMA,
      tenant: "acme",
      cluster: "prod",
      profile: "geo",
      toolGitSha: "abcdef0",
      imageDigests: {},
      postgresVersion: "16.9",
      databaseBytes: 1,
      base: { backupId: "20261205T100000Z-1a2b", ageMinutes: 60, bytes: 1 },
      wal: { segments: 1, bytes: 1 },
      targetTime: "latest",
      targetReached: "latest",
      kid: "none",
      bucket: "acme-offsite",
      failureDomain: "eu-north",
      timings: { resolve: 1, baseDownload: 1, extract: 1, walFetch: 1, replay: 1, promote: 1, checks: 1 },
      rates: { resolve: 0, baseDownload: 0, extract: 0, walFetch: 0, replay: 0, promote: 0, checks: 0 },
      totals: { phaseMs: 7, bytes: 2, plaintextBytes: 0, ciphertextBytes: 0 },
      thresholds: { rpoMinutes: 60, rtoMinutes: 240 },
      verdict: "pass",
      synthetic: true,
      findings: [],
    };
    const dir = workspace({
      "pass.json": base,
      "findings.json": { ...base, findings: ["restore reached end-of-wal"] },
      "no-checks.json": { ...base, timings: { ...base.timings, checks: 0 } },
      "negative.json": { ...base, timings: { ...base.timings, replay: -1 } },
    });
    const pass = await runCommand({ command: ["receipt", "check"], options: { file: join(dir, "pass.json") } });
    expect(pass.exitCode).toBe(0);
    for (const name of ["findings.json", "no-checks.json", "negative.json"]) {
      const result = await runCommand({ command: ["receipt", "check"], options: { file: join(dir, name) } });
      expect(result.exitCode).toBe(3);
    }

    // S11 end-of-wal with valid evidence passes CLI receipt check; latest+instant mismatch fails.
    const s11 = {
      ...base,
      targetTime: "2026-12-05T10:00:00Z",
      targetReached: "end-of-wal",
      endOfWalEvidence: {
        baseTimeline: 1,
        heartbeat: { checkedAt: "2026-12-05T10:05:00Z", timeline: 1, unarchivedBytes: 0, spoolDepth: 0 },
      },
    };
    writeFileSync(join(dir, "s11.json"), JSON.stringify(s11));
    expect((await runCommand({ command: ["receipt", "check"], options: { file: join(dir, "s11.json") } })).exitCode).toBe(0);

    const mismatch = { ...base, targetTime: "latest", targetReached: "instant" };
    writeFileSync(join(dir, "mismatch.json"), JSON.stringify(mismatch));
    expect((await runCommand({ command: ["receipt", "check"], options: { file: join(dir, "mismatch.json") } })).exitCode).toBe(3);
  });
});

describe("default wired commands", () => {
  // Every child process here is stubbed, so both binaries are bound to the stub the fake layer answers.
  const resolver = stubResolver();
  const env: NodeJS.ProcessEnv = {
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

  const twoTargetConfig = {
    ...config,
    targets: [
      config.targets[0]!,
      {
        name: "second",
        bucket: "acme-second",
        endpoint: "https://s3-2.example.invalid",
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
  };


  it("wires doctor to ExecTransport and writer-only S3 probe", async () => {
    const dir = workspace({ "config.json": config });
    const buckets = { "acme-offsite": new Map<string, { body: Buffer; lastModified: string }>() };
    const { calls, execFile } = makeFakeS3(buckets);
    const run = makeRunCommand({
      resolver,
      execFile,
      env,
      now: () => Date.parse("2026-12-06T12:00:00Z"),
      nodeVersion: "22.15.0",
      hasBinary: () => true,
    });
    const result = await run({ command: ["doctor"], options: { config: join(dir, "config.json") } });
    expect(result.exitCode).toBe(0);
    // The two probe writes run through the bound shim, not through the name on PATH.
    const s3Calls = calls.filter((c) => isBoundStub(c.file));
    expect(calls.some((c) => c.file === "s5cmd")).toBe(false);
    expect(s3Calls.length).toBe(2);
    for (const call of s3Calls) {
      expect(call.env.AWS_ACCESS_KEY_ID).toBe("w-ak");
    }
    expect([...buckets["acme-offsite"]!.keys()][0]).toMatch(/^acme\/prod\/v1\/probes\//);

    // Doctor reports level 3 when the source is in recovery or replicationRole lacks REPLICATION.
    const standbyExec: ExecFileImpl = async (file, args, options) => {
      if ((file === "docker" || file === "kubectl") && args.some((a) => a.includes("pg_is_in_recovery"))) {
        return { stdout: "t\n", stderr: "", code: 0 };
      }
      if ((file === "docker" || file === "kubectl") && args.some((a) => a.includes("rolreplication"))) {
        return { stdout: "f\n", stderr: "", code: 0 };
      }
      return execFile(file, args, options);
    };
    const standbyDoctor = await makeRunCommand({
      resolver,
      execFile: standbyExec,
      env,
      now: () => Date.parse("2026-12-06T12:00:00Z"),
      nodeVersion: "22.15.0",
      hasBinary: () => true,
    })({ command: ["doctor"], options: { config: join(dir, "config.json") } });
    expect(standbyDoctor.exitCode).toBe(3);
    expect(standbyDoctor.stdout).toContain("recovery-state");
    expect(standbyDoctor.stdout).toContain("replication-role");

    // init also refuses when the database is in recovery.
    const freshBuckets = { "acme-offsite": new Map<string, { body: Buffer; lastModified: string }>() };
    const { execFile: baseInitExec } = makeFakeS3(freshBuckets);
    const standbyInitExec: ExecFileImpl = async (file, args, options) => {
      if ((file === "docker" || file === "kubectl") && args.some((a) => a.includes("pg_is_in_recovery"))) {
        return { stdout: "t\n", stderr: "", code: 0 };
      }
      return baseInitExec(file, args, options);
    };
    await expect(
      makeRunCommand({
      resolver,
      execFile: standbyInitExec, env })({ command: ["init"], options: { config: join(dir, "config.json") } }),
    ).rejects.toThrow(/in recovery/);
  });

  it("wires init to read the live database and write the fence with writer credentials only", async () => {
    const dir = workspace({ "config.json": config });
    const buckets = { "acme-offsite": new Map<string, { body: Buffer; lastModified: string }>() };
    const { calls, execFile } = makeFakeS3(buckets);
    const run = makeRunCommand({
      resolver,
      execFile, env });
    const result = await run({ command: ["init"], options: { config: join(dir, "config.json") } });
    expect(result.exitCode).toBe(0);
    const key = "acme/prod/v1/fence/7716262232635494419-00000001";
    expect(buckets["acme-offsite"]!.has(key)).toBe(true);
    for (const call of calls.filter((c) => c.file === "s5cmd")) {
      expect(call.env.AWS_ACCESS_KEY_ID).toBe("w-ak");
    }
    // Second init refuses because fence/ is no longer empty.
    await expect(run({ command: ["init"], options: { config: join(dir, "config.json") } })).rejects.toThrow(/fence\//);
  });

  it("uploads pg_wal/<timeline>.history during init when timeline > 1 and fails if history is unavailable", async () => {
    const keys = generateKeyPair();
    const encConfig = { ...config, encryption: { mode: "sbenc1" as const, publicKey: keys.publicKey } };
    const dir = workspace({ "config.json": encConfig });
    const buckets = { "acme-offsite": new Map<string, { body: Buffer; lastModified: string }>() };
    const { execFile: baseExec } = makeFakeS3(buckets);
    const execFile: ExecFileImpl = async (file, args, options) => {
      if ((file === "docker" || file === "kubectl") && args.some((a) => a.includes("pg_control_checkpoint"))) {
        return { stdout: "2\n", stderr: "", code: 0 };
      }
      return baseExec(file, args, options);
    };
    const histBody = Buffer.from("1\t0/3000000\tno recovery target specified\n");
    const execFileBytes = async (_file: string, args: readonly string[]) => {
      if (args.includes(`${config.source.pgdata}/pg_wal/00000002.history`)) {
        return { stdout: histBody, stderr: "", code: 0 };
      }
      return { stdout: Buffer.alloc(0), stderr: "No such file", code: 1 };
    };
    const run = makeRunCommand({
      resolver,
      execFile, execFileBytes, env });
    const res = await run({ command: ["init"], options: { config: join(dir, "config.json") } });
    expect(res.exitCode).toBe(0);
    const histKey = "acme/prod/v1/wal/00000002.history.zst.sbenc";
    expect(buckets["acme-offsite"]!.has(histKey)).toBe(true);
    expect(buckets["acme-offsite"]!.has("acme/prod/v1/fence/7716262232635494419-00000002")).toBe(true);

    // When history is missing on primary AND absent in archive, init fails BEFORE writing the fence.
    const emptyBuckets = { "acme-offsite": new Map<string, { body: Buffer; lastModified: string }>() };
    const { execFile: baseExec2 } = makeFakeS3(emptyBuckets);
    const execFile2: ExecFileImpl = async (file, args, options) => {
      if ((file === "docker" || file === "kubectl") && args.some((a) => a.includes("pg_control_checkpoint"))) {
        return { stdout: "2\n", stderr: "", code: 0 };
      }
      return baseExec2(file, args, options);
    };
    const missingHist = makeRunCommand({
      resolver,
      execFile: execFile2,
      execFileBytes: async () => ({ stdout: Buffer.alloc(0), stderr: "No such file", code: 1 }),
      env,
    });
    await expect(missingHist({ command: ["init"], options: { config: join(dir, "config.json") } })).rejects.toThrow(
      /00000002\.history/,
    );
    expect(emptyBuckets["acme-offsite"]!.size).toBe(0);
  });

  it("wires verify (shallow and --deep) with reader credentials only", async () => {
    const keys = generateKeyPair();
    const encConfig = { ...config, encryption: { mode: "sbenc1" as const, publicKey: keys.publicKey } };
    const dir = workspace({ "config.json": encConfig });
    const nowMs = Date.parse("2026-12-06T12:00:00Z");
    const partKey = "acme/prod/v1/base/20261206T100000Z-1a2b/part-00000.zst.sbenc";
    const partSealed = encrypt({ plaintext: zstdCompressSync(Buffer.from("tar")), objectKey: partKey, publicKey: keys.publicKey });
    const walKey = "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc";
    const walSealed = encrypt({ plaintext: zstdCompressSync(Buffer.from("wal")), objectKey: walKey, publicKey: keys.publicKey });
    const rec: BaseBackupRecord = {
      backupId: "20261206T100000Z-1a2b",
      systemIdentifier: "7716262232635494419",
      timeline: 1,
      walSegmentSize: 16 * 1024 ** 2,
      startLsn: "0/1000028",
      stopLsn: "0/1000100",
      startSeg: "1",
      stopSeg: "1",
      startTime: "2026-12-06T10:00:00Z",
      stopTime: "2026-12-06T10:05:00Z",
      uncompressedBytes: 3,
      parts: [{ name: "part-00000.zst.sbenc", plaintextBytes: 3, ciphertextBytes: partSealed.length, sha256: sha256(partSealed) }],
      kid: null,
      toolVersion: "0.1.0",
    };
    const recBytes = serializeRecord(rec);
    const sealedRecKey = "acme/prod/v1/base/20261206T100000Z-1a2b/backup.json.sbenc";
    const sealedRec = encrypt({ plaintext: zstdCompressSync(recBytes), objectKey: sealedRecKey, publicKey: keys.publicKey });
    const beat = Buffer.from(
      JSON.stringify({
        checkedAt: "2026-12-06T11:59:00Z",
        timeline: 1,
        currentInsertLsn: "0/1000100",
        lastArchivedSeg: "000000010000000000000001",
        lastArchivedAt: "2026-12-06T11:58:00Z",
        unarchivedBytes: 0,
        spoolDepth: 0,
        oldestSpoolFileAgeSeconds: 0,
        spoolFreeBytes: 1000,
        degradedTargets: [],
      }),
    );
    const buckets = {
      "acme-offsite": new Map([
        ["acme/prod/v1/fence/7716262232635494419-00000001", { body: Buffer.from("ok"), lastModified: "2026-12-06T09:00:00Z" }],
        ["acme/prod/v1/status/archiver.json", { body: beat, lastModified: "2026-12-06T11:59:00Z" }],
        ["acme/prod/v1/base/20261206T100000Z-1a2b/backup.json", { body: recBytes, lastModified: "2026-12-06T10:05:00Z" }],
        [sealedRecKey, { body: sealedRec, lastModified: "2026-12-06T10:05:01Z" }],
        [partKey, { body: partSealed, lastModified: "2026-12-06T10:04:00Z" }],
        [walKey, { body: walSealed, lastModified: "2026-12-06T11:58:00Z" }],
      ]),
    };
    const { calls, execFile } = makeFakeS3(buckets);
    const run = makeRunCommand({
      resolver,
      execFile, env: { ...env, RECOVERY_KEY: keys.privateKey }, now: () => nowMs });
    const shallow = await run({ command: ["verify"], options: { config: join(dir, "config.json"), deep: false } });
    expect(shallow.exitCode).toBe(0);
    const deep = await run({
      command: ["verify"],
      options: { config: join(dir, "config.json"), deep: true, keyEnv: ["RECOVERY_KEY"] },
    });
    expect(deep.exitCode).toBe(0);
    for (const call of calls.filter((c) => c.file === "s5cmd")) {
      expect(call.env.AWS_ACCESS_KEY_ID).toBe("r-ak");
    }
    // Deep without --key-env refuses instead of reporting pass.
    await expect(
      run({ command: ["verify"], options: { config: join(dir, "config.json"), deep: true } }),
    ).rejects.toThrow(/--key-env/);

    // Tamper ONLY cleartext backup.json (valid JSON with matching part sizes): shallow passes, deep MUST fail.
    const tamperedRec = serializeRecord({ ...rec, toolVersion: "9.9.9" });
    const tamperedBuckets = {
      "acme-offsite": new Map(buckets["acme-offsite"]),
    };
    tamperedBuckets["acme-offsite"]!.set("acme/prod/v1/base/20261206T100000Z-1a2b/backup.json", {
      body: tamperedRec,
      lastModified: "2026-12-06T10:05:00Z",
    });
    const runTampered = makeRunCommand({
      resolver,
      execFile: makeFakeS3(tamperedBuckets).execFile,
      env: { ...env, RECOVERY_KEY: keys.privateKey },
      now: () => nowMs,
    });
    expect(
      (await runTampered({ command: ["verify"], options: { config: join(dir, "config.json"), deep: false } })).exitCode,
    ).toBe(0);
    const tamperedDeep = await runTampered({
      command: ["verify"],
      options: { config: join(dir, "config.json"), deep: true, keyEnv: ["RECOVERY_KEY"] },
    });
    expect(tamperedDeep.exitCode).toBe(3);
    expect(tamperedDeep.stdout).toMatch(/manifest/);

    // Replace part-00000 with a different valid sbenc1 object of the EXACT same ciphertext size:
    // shallow passes, deep MUST fail on part sha256.
    const replacementSealed = encrypt({
      plaintext: zstdCompressSync(Buffer.from("ALT")),
      objectKey: partKey,
      publicKey: keys.publicKey,
    });
    expect(replacementSealed.length).toBe(partSealed.length);
    const swappedBuckets = {
      "acme-offsite": new Map(buckets["acme-offsite"]),
    };
    swappedBuckets["acme-offsite"]!.set(partKey, {
      body: replacementSealed,
      lastModified: "2026-12-06T10:04:00Z",
    });
    const runSwapped = makeRunCommand({
      resolver,
      execFile: makeFakeS3(swappedBuckets).execFile,
      env: { ...env, RECOVERY_KEY: keys.privateKey },
      now: () => nowMs,
    });
    expect(
      (await runSwapped({ command: ["verify"], options: { config: join(dir, "config.json"), deep: false } })).exitCode,
    ).toBe(0);
    const swappedDeep = await runSwapped({
      command: ["verify"],
      options: { config: join(dir, "config.json"), deep: true, keyEnv: ["RECOVERY_KEY"] },
    });
    expect(swappedDeep.exitCode).toBe(3);
    expect(swappedDeep.stdout).toMatch(/part sha256/);

    // A syntactically valid `{}` heartbeat must produce a level-3 JSON report instead of crashing.
    const badBeatBuckets = {
      "acme-offsite": new Map(buckets["acme-offsite"]),
    };
    badBeatBuckets["acme-offsite"]!.set("acme/prod/v1/status/archiver.json", {
      body: Buffer.from("{}"),
      lastModified: "2026-12-06T11:59:00Z",
    });
    const runBadBeat = makeRunCommand({
      resolver,
      execFile: makeFakeS3(badBeatBuckets).execFile,
      env,
      now: () => nowMs,
    });
    const badBeatRes = await runBadBeat({
      command: ["verify"],
      options: { config: join(dir, "config.json"), deep: false },
    });
    expect(badBeatRes.exitCode).toBe(3);
    const parsedBeatReport = JSON.parse(badBeatRes.stdout) as {
      targets: { findings: { check: string; level: number }[] }[];
    };
    expect(parsedBeatReport.targets[0]!.findings.some((f) => f.check === "heartbeat" && f.level === 3)).toBe(true);
  });

  it("does not downgrade an integrity refusal in verify to unreachable, heartbeat or manifest findings", async () => {
    // ChatGPT review round 2, P1: the refusal must be terminal in the listing, heartbeat and manifest reads
    // alike. `afterHash` counts the hashes: bind is one, the first listing is the second, and the read under
    // test is the third — with `allowHashes: 2` exactly that read refuses.
    const driftingResolver = (allowHashes: number): FileBinaryResolver => {
      let hashes = 0;
      return new FileBinaryResolver({
        mode: "lab",
        binaries: {
          s5cmd: { path: stubBin, sha256: stubSha256 },
          kubectl: { path: stubBin, sha256: stubSha256 },
        },
        registry: NO_REGISTRY,
        platform: "linux/amd64",
        options: {
          afterHash: () => {
            hashes += 1;
            if (hashes > allowHashes) {
              throw new BinaryBindingError(
                `binary s5cmd at ${stubBin} refused: digest sha256:${"0".repeat(64)} does not match the pinned sha256:${stubSha256}`,
                "integrity",
              );
            }
          },
        },
      });
    };
    const fence = { body: Buffer.from("ok"), lastModified: "2026-12-06T09:00:00Z" };
    const nowMs = Date.parse("2026-12-06T12:00:00Z");
    const expectTerminal = async (attempt: Promise<unknown>): Promise<void> => {
      await expect(attempt).rejects.toThrow(/does not match the pin/);
      await attempt.catch((error: unknown) => {
        if (!isIntegrityRefusal(error)) throw new Error("the refusal was downgraded");
      });
    };

    // Listing an absent optional target: before the fix this became a level-2 "unreachable" report.
    {
      const dir = workspace({ "config.json": twoTargetConfig });
      const buckets = {
        "acme-offsite": new Map([["acme/prod/v1/fence/7716262232635494419-00000001", fence]]),
        "acme-second": new Map([["acme/prod/v1/fence/7716262232635494419-00000001", fence]]),
      };
      const run = makeRunCommand({
        resolver: driftingResolver(2),
        execFile: makeFakeS3(buckets).execFile,
        env: { ...env, W2_KEY: "w2-ak", W2_SECRET: "w2-sk", R2_KEY: "r2-ak", R2_SECRET: "r2-sk", P2_KEY: "p2-ak", P2_SECRET: "p2-sk" },
        now: () => nowMs,
      });
      await expectTerminal(run({ command: ["verify"], options: { config: join(dir, "config.json"), deep: false } }));
    }

    // Heartbeat read: before the fix this became a heartbeat finding on a report.
    {
      const dir = workspace({ "config.json": config });
      const buckets = {
        "acme-offsite": new Map([
          ["acme/prod/v1/fence/7716262232635494419-00000001", fence],
          ["acme/prod/v1/status/archiver.json", { body: Buffer.from("{}"), lastModified: "2026-12-06T11:59:00Z" }],
        ]),
      };
      const run = makeRunCommand({
        resolver: driftingResolver(2),
        execFile: makeFakeS3(buckets).execFile,
        env,
        now: () => nowMs,
      });
      await expectTerminal(run({ command: ["verify"], options: { config: join(dir, "config.json"), deep: false } }));
    }

    // Cleartext manifest read: before the fix this became a missing-manifest finding.
    {
      const dir = workspace({ "config.json": config });
      const buckets = {
        "acme-offsite": new Map([
          ["acme/prod/v1/fence/7716262232635494419-00000001", fence],
          ["acme/prod/v1/base/20261206T100000Z-1a2b/backup.json", { body: Buffer.from("{}"), lastModified: "2026-12-06T10:05:00Z" }],
          ["acme/prod/v1/base/20261206T100000Z-1a2b/backup.json.sbenc", { body: Buffer.from("sealed"), lastModified: "2026-12-06T10:05:01Z" }],
        ]),
      };
      const run = makeRunCommand({
        resolver: driftingResolver(2),
        execFile: makeFakeS3(buckets).execFile,
        env,
        now: () => nowMs,
      });
      await expectTerminal(run({ command: ["verify"], options: { config: join(dir, "config.json"), deep: false } }));
    }
  });

  it("wires prune dry-run and --apply with pruner credentials for list/delete", async () => {
    const dir = workspace({ "config.json": config });
    const oldProbe = "acme/prod/v1/probes/2026-11-01-old";
    const freshProbe = "acme/prod/v1/probes/2026-12-06-fresh";
    const buckets = {
      "acme-offsite": new Map([
        [oldProbe, { body: Buffer.from("p"), lastModified: "2026-11-01T00:00:00Z" }],
        [freshProbe, { body: Buffer.from("p"), lastModified: "2026-12-06T11:00:00Z" }],
      ]),
    };
    const { calls, execFile } = makeFakeS3(buckets);
    const run = makeRunCommand({
      resolver,
      execFile, env, now: () => Date.parse("2026-12-06T12:00:00Z") });
    const dry = await run({ command: ["prune"], options: { config: join(dir, "config.json"), apply: false } });
    expect(dry.exitCode).toBe(0);
    expect(buckets["acme-offsite"]!.has(oldProbe)).toBe(true);
    const applied = await run({ command: ["prune"], options: { config: join(dir, "config.json"), apply: true } });
    expect(applied.exitCode).toBe(0);
    expect(buckets["acme-offsite"]!.has(oldProbe)).toBe(false);
    expect(buckets["acme-offsite"]!.has(freshProbe)).toBe(true);
    for (const call of calls.filter((c) => c.file === "s5cmd")) {
      expect(call.env.AWS_ACCESS_KEY_ID).toBe("p-ak");
    }
  });

  it("validates all targets before deleting anything in prune --apply and exits 3 on an invalid candidate", async () => {
    const dir = workspace({ "config.json": twoTargetConfig });
    const oldProbe = "acme/prod/v1/probes/2026-11-01-old";
    const brokenRec: BaseBackupRecord = {
      backupId: "20261206T100000Z-1a2b",
      systemIdentifier: "7716262232635494419",
      timeline: 1,
      walSegmentSize: 16 * 1024 ** 2,
      startLsn: "0/1000028",
      stopLsn: "0/1000100",
      startSeg: "1",
      stopSeg: "1",
      startTime: "2026-12-06T10:00:00Z",
      stopTime: "2026-12-06T10:05:00Z",
      uncompressedBytes: 3,
      parts: [
        {
          name: "part-00000.zst.sbenc",
          plaintextBytes: 3,
          ciphertextBytes: 99,
          sha256: "a".repeat(64),
        },
      ],
      kid: null,
      toolVersion: "0.1.0",
    };
    const buckets = {
      "acme-offsite": new Map([[oldProbe, { body: Buffer.from("p"), lastModified: "2026-11-01T00:00:00Z" }]]),
      "acme-second": new Map([
        ["acme/prod/v1/fence/7716262232635494419-00000001", { body: Buffer.from("ok"), lastModified: "2026-12-06T09:00:00Z" }],
        [
          "acme/prod/v1/base/20261206T100000Z-1a2b/backup.json",
          { body: serializeRecord(brokenRec), lastModified: "2026-12-06T10:05:00Z" },
        ],
        [
          "acme/prod/v1/base/20261206T100000Z-1a2b/backup.json.sbenc",
          { body: Buffer.from("marker"), lastModified: "2026-12-06T10:05:01Z" },
        ],
        // part-00000.zst.sbenc is intentionally missing on second target.
        [
          "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc",
          { body: Buffer.from("wal"), lastModified: "2026-12-06T10:05:00Z" },
        ],
      ]),
    };
    const { execFile } = makeFakeS3(buckets);
    const run = makeRunCommand({
      resolver,
      execFile, env, now: () => Date.parse("2026-12-06T12:00:00Z") });
    const result = await run({ command: ["prune"], options: { config: join(dir, "config.json"), apply: true } });
    expect(result.exitCode).toBe(3);
    // Nothing was deleted on the first target either, because all plans are validated before any deletion.
    expect(buckets["acme-offsite"]!.has(oldProbe)).toBe(true);
  });

  it("wires replicate using reader on --from and writer on --to, and refuses size conflicts", async () => {
    const dir = workspace({ "config.json": twoTargetConfig });
    const partKey = "acme/prod/v1/base/b1/part-00000.zst.sbenc";
    const markerKey = "acme/prod/v1/base/b1/backup.json.sbenc";
    const buckets = {
      "acme-offsite": new Map([
        [markerKey, { body: Buffer.from("marker"), lastModified: "2026-12-06T10:05:00Z" }],
        [partKey, { body: Buffer.from("part-bytes"), lastModified: "2026-12-06T10:04:00Z" }],
      ]),
      "acme-second": new Map<string, { body: Buffer; lastModified: string }>(),
    };
    const { calls, execFile } = makeFakeS3(buckets);
    const run = makeRunCommand({
      resolver,
      execFile, env });
    const res = await run({
      command: ["replicate"],
      options: { config: join(dir, "config.json"), from: "offsite", to: "second" },
    });
    expect(res.exitCode).toBe(0);
    const body = JSON.parse(res.stdout) as { copied: string[] };
    expect(body.copied).toEqual([partKey, markerKey]);
    expect(buckets["acme-second"]!.get(partKey)?.body.toString()).toBe("part-bytes");
    expect(buckets["acme-second"]!.get(markerKey)?.body.toString()).toBe("marker");
    // Reader credentials on offsite, writer credentials on second.
    const offsiteCalls = calls.filter((c) => c.args.some((a) => a.includes("acme-offsite")));
    const secondCalls = calls.filter((c) => c.args.some((a) => a.includes("acme-second")));
    for (const call of offsiteCalls) expect(call.env.AWS_ACCESS_KEY_ID).toBe("r-ak");
    for (const call of secondCalls) expect(call.env.AWS_ACCESS_KEY_ID).toBe("w2-ak");

    // Size conflict fails closed with exit 3 without overwriting destination.
    buckets["acme-second"]!.set(partKey, { body: Buffer.from("diff"), lastModified: "2026-12-06T10:04:00Z" });
    const conflict = await run({
      command: ["replicate"],
      options: { config: join(dir, "config.json"), from: "offsite", to: "second" },
    });
    expect(conflict.exitCode).toBe(3);
    expect(buckets["acme-second"]!.get(partKey)?.body.toString()).toBe("diff");
  });
});

describe("execution binding", () => {
  const env: NodeJS.ProcessEnv = {
    PATH: "/usr/bin",
    W_KEY: "w-ak",
    W_SECRET: "w-sk",
    R_KEY: "r-ak",
    R_SECRET: "r-sk",
    P_KEY: "p-ak",
    P_SECRET: "p-sk",
  };

  /** The resolver an injected binding test uses: the config pins, and no register on the machine. */
  const pinnedResolver = (binaries: Record<string, { path?: string; sha256?: string }>): FileBinaryResolver =>
    new FileBinaryResolver({ mode: "lab", binaries, registry: NO_REGISTRY, platform: "linux/amd64" });

  /** A real s5cmd-shaped file: the runner must spawn this exact path, not the name on PATH. */
  function boundBinaries(dir: string): { path: string; sha256: string } {
    const path = join(dir, "bound-s5cmd");
    const bytes = Buffer.from("#!/bin/sh\nexit 0\n", "utf8");
    writeFileSync(path, bytes, { mode: 0o755 });
    return { path, sha256: createHash("sha256").update(bytes).digest("hex") };
  }

  it("spawns the bound path, not the name on PATH, and reports it in doctor", async () => {
    const dir = workspace({ "config.json": config });
    const bound = boundBinaries(dir);
    const pinned = { ...config, binaries: { s5cmd: { path: bound.path, sha256: bound.sha256 } } };
    writeFileSync(join(dir, "config.json"), JSON.stringify(pinned, null, 2));
    const buckets = { "acme-offsite": new Map<string, { body: Buffer; lastModified: string }>() };
    const { calls, execFile } = makeFakeS3(buckets);
    const run = makeRunCommand({
      // The container probe answers on the docker transport; only the S3 side of the bind is under test here.
      execFile: async (file, args, options) =>
        file === "docker"
          ? { stdout: "70\n", stderr: "", code: 0 }
          : execFile(file, args, options),
      env,
      now: () => 0,
      nodeVersion: "22.15.0",
      hasBinary: () => true,
      resolver: pinnedResolver({ s5cmd: { path: bound.path, sha256: bound.sha256 } }),
    });
    const result = await run({ command: ["doctor"], options: { config: join(dir, "config.json") } });
    const s3Calls = calls.filter((call) => call.file === bound.path);
    expect(s3Calls.length).toBeGreaterThan(0);
    expect(calls.some((call) => call.file === "s5cmd")).toBe(false);
    const report = JSON.parse(result.stdout) as { findings: { check: string; level: number; detail: string }[] };
    const binding = report.findings.find((finding) => finding.check === "binary-binding");
    expect(binding?.level).toBe(0);
    expect(binding?.detail).toContain(bound.sha256);
  });

  it("reports a binary whose bytes do not match the pin as a finding, naming both digests", async () => {
    const dir = workspace({ "config.json": config });
    const bound = boundBinaries(dir);
    const wrong = { ...config, binaries: { s5cmd: { path: bound.path, sha256: "1".repeat(64) } } };
    writeFileSync(join(dir, "config.json"), JSON.stringify(wrong, null, 2));
    const run = makeRunCommand({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      env,
      resolver: pinnedResolver({ s5cmd: { path: bound.path, sha256: wrong.binaries.s5cmd.sha256! } }),
    });
    const result = await run({ command: ["doctor"], options: { config: join(dir, "config.json") } });
    // `doctor` reports every precondition in one pass: a tampered binary is a level-3 finding carrying both
    // digests, beside the checks that passed, and the report exits 3.
    const report = JSON.parse(result.stdout) as { findings: { check: string; level: number; detail: string }[] };
    const refusal = report.findings.find((finding) => finding.check === "binary-binding" && finding.level === 3);
    expect(result.exitCode).toBe(3);
    expect(refusal?.detail).toContain("s5cmd refused at");
    expect(refusal?.detail).toContain(bound.path);
    expect(refusal?.detail).toContain(`sha256:${bound.sha256}`);
    expect(refusal?.detail).toContain(`sha256:${"1".repeat(64)}`);
  });

  it("reports a binary with no pin at all as a finding, and spawns nothing for it", async () => {
    const dir = workspace({ "config.json": config });
    const bound = boundBinaries(dir);
    const unpinned = { ...config, binaries: { s5cmd: { path: bound.path } } };
    writeFileSync(join(dir, "config.json"), JSON.stringify(unpinned, null, 2));
    const spawned: string[] = [];
    const run = makeRunCommand({
      execFile: async (file) => {
        spawned.push(file);
        return { stdout: "", stderr: "", code: 0 };
      },
      env,
      resolver: pinnedResolver({ s5cmd: { path: bound.path } }),
    });
    const result = await run({ command: ["doctor"], options: { config: join(dir, "config.json") } });
    // `doctor` reports every refusal in one pass; a command that sends bytes still refuses through `bind`.
    const report = JSON.parse(result.stdout) as { findings: { check: string; level: number; detail: string }[] };
    expect(result.exitCode).toBe(3);
    const refusal = report.findings.find((finding) => finding.check === "binary-binding" && finding.level === 3);
    expect(refusal?.detail).toContain("no pin for platform");
    // The bound path is never spawned, and neither is the bare name it was configured under.
    expect(spawned).not.toContain(bound.path);
    expect(spawned).not.toContain("s5cmd");
  });

  it("refuses a swap of the bound file between two executions", async () => {    const dir = workspace({ "config.json": config });
    const bound = boundBinaries(dir);
    const pinned = { ...config, binaries: { s5cmd: { path: bound.path, sha256: bound.sha256 } } };
    writeFileSync(join(dir, "config.json"), JSON.stringify(pinned, null, 2));
    const buckets = { "acme-offsite": new Map<string, { body: Buffer; lastModified: string }>() };
    const { execFile } = makeFakeS3(buckets);
    const run = makeRunCommand({
      execFile,
      env,
      now: () => 0,
      nodeVersion: "22.15.0",
      resolver: pinnedResolver({ s5cmd: { path: bound.path, sha256: bound.sha256 } }),
    });
    await expect(run({ command: ["doctor"], options: { config: join(dir, "config.json") } })).resolves.toBeDefined();

    // Different bytes at the same path: the next report re-hashes, refuses, and says so with both digests.
    writeFileSync(bound.path, "#!/bin/sh\necho swapped\n", { mode: 0o755 });
    const result = await run({ command: ["doctor"], options: { config: join(dir, "config.json") } });
    const report = JSON.parse(result.stdout) as { findings: { check: string; level: number; detail: string }[] };
    const refusal = report.findings.find((finding) => finding.check === "binary-binding" && finding.level === 3);
    expect(result.exitCode).toBe(3);
    expect(refusal?.detail).toContain("does not match the pin");
  });

  it("refuses the docker transport in image mode: doctor reports it and never probes with it, backup spawns nothing", async () => {
    // ChatGPT review round 2, P0: `docker` is the lab baseline only. An image-mode resolver (manifest pins,
    // injected storage probe) over a docker-sourced config must refuse before any spawn.
    const dir = workspace({ "config.json": config });
    const manifestPath = join(dir, "baked-digests.json");
    const stubFile = (name: string): { path: string; sha256: string } => {
      const path = join(dir, name);
      writeFileSync(path, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
      return { path, sha256: createHash("sha256").update(readFileSync(path)).digest("hex") };
    };
    const boundS5cmd = stubFile("bound-s5cmd");
    const boundKubectl = stubFile("bound-kubectl");
    writeFileSync(
      manifestPath,
      JSON.stringify({
        platform: "linux/amd64",
        binaries: {
          s5cmd: { sha256: boundS5cmd.sha256, path: boundS5cmd.path },
          kubectl: { sha256: boundKubectl.sha256, path: boundKubectl.path },
        },
      }),
    );
    const imageResolver = new FileBinaryResolver({
      mode: "image",
      registry: NO_REGISTRY,
      platform: "linux/amd64",
      manifestPath,
      immutable: {
        uid: () => 1000,
        stat: () => ({ mode: 0o555, uid: 0 }),
        mountinfo: () => ["1 0 0:1 / / ro,relatime - overlay overlay ro,lowerdir=/lower"],
      },
    });
    const buckets = { "acme-offsite": new Map<string, { body: Buffer; lastModified: string }>() };
    const { calls, execFile } = makeFakeS3(buckets);
    const run = makeRunCommand({
      resolver: imageResolver,
      execFile,
      env,
      now: () => 0,
      nodeVersion: "22.15.0",
      hasBinary: () => true,
    });
    const doctorResult = await run({ command: ["doctor"], options: { config: join(dir, "config.json") } });
    expect(doctorResult.exitCode).toBe(3);
    expect(doctorResult.stdout).toContain("docker transport is refused in image mode");
    expect(calls.some((call) => call.file === "docker")).toBe(false);

    const spawned: string[] = [];
    const backupRun = makeRunCommand({
      resolver: imageResolver,
      execFile: async (file, args, options) => {
        spawned.push(file);
        return execFile(file, args, options);
      },
      env,
      now: () => 0,
    });
    const attempt = backupRun({ command: ["backup", "run"], options: { config: join(dir, "config.json") } });
    await expect(attempt).rejects.toThrow(/docker transport is refused in image mode/);
    await attempt.catch((error: unknown) => {
      if (!isIntegrityRefusal(error)) throw new Error("the docker refusal was not kind integrity");
    });
    expect(spawned).toEqual([]);
  });

  it("reports a group-writable baked manifest as a level-3 doctor finding instead of aborting", async () => {
    // Review round 3, P2: `bindOrRefuse` re-read the manifest in its catch through `configuredPath`, so
    // `doctor` threw on the first binary. It must now resolve with exit 3 and the refusal as a finding,
    // naming the manifest and the write bit (the image test proves the same in the built image).
    const dir = workspace({ "config.json": config });
    const manifestPath = join(dir, "baked-digests.json");
    const stubFile = (name: string): { path: string; sha256: string } => {
      const path = join(dir, name);
      writeFileSync(path, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
      return { path, sha256: createHash("sha256").update(readFileSync(path)).digest("hex") };
    };
    const boundS5cmd = stubFile("bound-s5cmd");
    const boundKubectl = stubFile("bound-kubectl");
    writeFileSync(
      manifestPath,
      JSON.stringify({
        platform: "linux/amd64",
        binaries: {
          s5cmd: { sha256: boundS5cmd.sha256, path: boundS5cmd.path },
          kubectl: { sha256: boundKubectl.sha256, path: boundKubectl.path },
        },
      }),
    );
    const isManifest = (path: string): boolean => path === manifestPath;
    const imageResolver = new FileBinaryResolver({
      mode: "image",
      registry: NO_REGISTRY,
      platform: "linux/amd64",
      manifestPath,
      immutable: {
        uid: () => 1000,
        stat: (path) => (isManifest(path) ? { mode: 0o575, uid: 0 } : { mode: 0o555, uid: 0 }),
        mountinfo: () => ["1 0 0:1 / / ro,relatime - overlay overlay ro,lowerdir=/lower"],
      },
    });
    const { execFile } = makeFakeS3({ "acme-offsite": new Map() });
    const run = makeRunCommand({
      resolver: imageResolver,
      execFile,
      env,
      now: () => 0,
      nodeVersion: "22.15.0",
      hasBinary: () => true,
    });
    const result = await run({ command: ["doctor"], options: { config: join(dir, "config.json") } });
    expect(result.exitCode).toBe(3);
    const report = JSON.parse(result.stdout) as { findings: { check: string; level: number; detail: string }[] };
    const finding = report.findings.find(
      (entry) => entry.check === "binary-binding" && entry.level === 3 && entry.detail.includes("baked-digests.json"),
    );
    expect(finding?.detail).toMatch(/writable by its group/);
  });
});

/**
 * Group C (BRANCH.md lot 9): the binding is mandatory, not best-effort. A binary the runner cannot hash is
 * never spawned — not by the bucket probe, not by the container probe — and the refusal is still reported.
 */
describe("mandatory binding", () => {
  const env: NodeJS.ProcessEnv = {
    PATH: "/usr/bin",
    W_KEY: "w-ak",
    W_SECRET: "w-sk",
    R_KEY: "r-ak",
    R_SECRET: "r-sk",
    P_KEY: "p-ak",
    P_SECRET: "p-sk",
  };

  /** A kubectl source: the one transport that must never fall back to the name on `PATH`. */
  const kubectlConfig = {
    ...config,
    source: {
      ...config.source,
      transport: "kubectl",
      namespace: "geo-prod",
      pod: "pg-primary-0",
      container: "postgres",
    },
  };

  it("spawns nothing at all when s5cmd is refused, and still reports the refusal", async () => {
    const dir = workspace({ "config.json": config });
    const spawned: string[] = [];
    const run = makeRunCommand({
      execFile: async (file) => {
        spawned.push(file);
        return { stdout: "", stderr: "", code: 0 };
      },
      env,
      nodeVersion: "22.15.0",
      // No `s5cmd` pin: the resolver refuses, so no client and no probe can exist.
      resolver: new FileBinaryResolver({ mode: "lab", binaries: {}, registry: NO_REGISTRY, platform: "linux/amd64" }),
    });
    const result = await run({ command: ["doctor"], options: { config: join(dir, "config.json") } });
    const report = JSON.parse(result.stdout) as { findings: { check: string; level: number; detail: string }[] };
    expect(result.exitCode).toBe(3);
    const refusal = report.findings.find((finding) => finding.check === "binary-binding" && finding.level === 3);
    expect(refusal?.detail).toContain("s5cmd");
    // The bucket is not probed either: the probe would have spawned the bytes the binding refused. The docker
    // probe still runs — the container runtime needs no binding — but `s5cmd` never reaches a child process.
    const probe = report.findings.find((finding) => finding.check === "writer-probe");
    expect(probe?.detail).toContain("not probed");
    expect(spawned).not.toContain("s5cmd");
  });

  it("does not probe the container when the kubectl binding is refused", async () => {
    const dir = workspace({ "config.json": kubectlConfig });
    // A real client file, pinned to a digest its bytes do not have: the refusal is the digest, not the path.
    const boundKubectl = join(dir, "bound-kubectl");
    writeFileSync(boundKubectl, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
    const spawned: string[] = [];
    const run = makeRunCommand({
      execFile: async (file) => {
        spawned.push(file);
        return { stdout: "", stderr: "", code: 0 };
      },
      env,
      nodeVersion: "22.15.0",
      // `s5cmd` binds; the container client is pinned to a digest its file does not have.
      resolver: new FileBinaryResolver({
        mode: "lab",
        binaries: {
          s5cmd: { path: stubBin, sha256: stubSha256 },
          kubectl: { path: boundKubectl, sha256: "2".repeat(64) },
        },
        registry: NO_REGISTRY,
        platform: "linux/amd64",
      }),
    });
    const result = await run({ command: ["doctor"], options: { config: join(dir, "config.json") } });
    const report = JSON.parse(result.stdout) as { findings: { check: string; level: number; detail: string }[] };
    expect(result.exitCode).toBe(3);
    const refusal = report.findings.find((finding) => finding.check === "binary-binding" && finding.level === 3);
    expect(refusal?.detail).toContain("kubectl refused at");
    // No `kubectl` exec probe and no live query: the transport was never built. `s5cmd` still binds, so its
    // own writer probe may run — it is the only binary allowed to reach a child process here.
    expect(spawned).not.toContain("kubectl");
    expect(spawned).not.toContain(boundKubectl);
  });
});
