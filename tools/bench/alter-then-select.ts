// ALTER TABLE + SELECT micro-benchmark.
//
// Stands up a fresh opendb-node, applies N `ALTER TABLE ADD COLUMN`
// statements in sequence, then runs M SELECT-by-PK probes, and emits a
// JSON line summarizing p50 / p95 latencies. Mirrors the jsonb script
// in structure; reuses the same opt-in `--with-pg` flag and the same pinned
// `pg` client.

import { execFile, spawn, type ChildProcessByStdio } from "node:child_process";
import { mkdtempSync, mkdirSync, rmSync } from "node:fs";
import net from "node:net";
import { dirname, join } from "node:path";
import type { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import { Client } from "pg";

import { preparePgwireRun } from "../pgwire-run.js";

const execFileAsync = promisify(execFile);
const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const nodeBin = join(repoRoot, "target", "debug", process.platform === "win32" ? "opendb-node.exe" : "opendb-node");
// One disposable login for the node this bench starts. The `--with-pg`
// comparison target keeps its own credentials from PGPASSWORD.
const pgwireRun = preparePgwireRun({ label: "bench-alter" });

type Options = {
  rows: number;
  withPg: boolean;
  pgHost: string;
  pgPort: number;
  pgUser: string;
  pgDatabase: string;
};

function parseOptions(argv: string[]): Options {
  const options: Options = {
    rows: 100,
    withPg: false,
    pgHost: process.env.PGHOST ?? "127.0.0.1",
    pgPort: Number.parseInt(process.env.PGPORT ?? "5432", 10),
    pgUser: process.env.PGUSER ?? "postgres",
    pgDatabase: process.env.PGDATABASE ?? "postgres"
  };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === "--rows") {
      const next = argv[index + 1];
      if (next === undefined) throw new Error("--rows requires a value");
      options.rows = Number.parseInt(next, 10);
      index += 1;
    } else if (arg === "--with-pg") {
      options.withPg = true;
    } else if (arg === "--help" || arg === "-h") {
      console.log("usage: bench/alter-then-select.ts [--rows N] [--with-pg]");
      process.exit(0);
    } else {
      throw new Error(`unknown bench flag: ${arg}`);
    }
  }
  return options;
}

function reserveFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (address === null || typeof address === "string") {
        reject(new Error("unexpected server address"));
        return;
      }
      const port = address.port;
      server.close((closeError) => {
        if (closeError === undefined) resolve(port);
        else reject(closeError);
      });
    });
  });
}

async function buildOpenDbNode(): Promise<void> {
  await execFileAsync("cargo", ["build", "-p", "opendb-node"], {
    cwd: repoRoot,
    encoding: "utf8",
    maxBuffer: 20 * 1024 * 1024,
    timeout: 180_000
  });
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForListener(host: string, port: number, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      await new Promise<void>((resolve, reject) => {
        const socket = new net.Socket();
        socket.setTimeout(500);
        socket.once("connect", () => {
          socket.end();
          resolve();
        });
        socket.once("error", reject);
        socket.once("timeout", () => {
          socket.destroy();
          reject(new Error("timeout"));
        });
        socket.connect({ host, port });
      });
      return;
    } catch {
      await delay(100);
    }
  }
  throw new Error(`listener ${host}:${port} did not come up`);
}

function percentile(samples: number[], p: number): number {
  if (samples.length === 0) return Number.NaN;
  const sorted = [...samples].sort((a, b) => a - b);
  const rank = Math.min(sorted.length - 1, Math.max(0, Math.floor(p * sorted.length)));
  return sorted[rank] ?? Number.NaN;
}

type EngineSummary = {
  engine: string;
  rows: number;
  alter_p50_ms: number;
  alter_p95_ms: number;
  alter_total_ms: number;
  select_p50_ms: number;
  select_p95_ms: number;
  select_total_ms: number;
};

async function runEngineBench(
  engine: string,
  host: string,
  port: number,
  user: string,
  password: string | undefined,
  database: string,
  rows: number
): Promise<EngineSummary> {
  const client = new Client({ database, host, password, port, user });
  await client.connect();
  try {
    const tableName = `bench_alter_${Date.now()}_${process.pid}`;
    await client.query(`DROP TABLE IF EXISTS ${tableName}`).catch(() => {});
    await client.query(`CREATE TABLE ${tableName} (id INT PRIMARY KEY, label TEXT)`);
    await client.query(`INSERT INTO ${tableName} (id, label) VALUES (1, 'seed')`);

    const alterSamples: number[] = [];
    const alterStart = performance.now();
    for (let i = 0; i < rows; i += 1) {
      const stmt = `ALTER TABLE ${tableName} ADD COLUMN col_${i} TEXT DEFAULT 'x'`;
      const t0 = performance.now();
      await client.query(stmt);
      alterSamples.push(performance.now() - t0);
    }
    const alterTotal = performance.now() - alterStart;

    const selectSamples: number[] = [];
    const selectStart = performance.now();
    for (let i = 0; i < rows; i += 1) {
      const stmt = `SELECT * FROM ${tableName} WHERE id = 1`;
      const t0 = performance.now();
      await client.query(stmt);
      selectSamples.push(performance.now() - t0);
    }
    const selectTotal = performance.now() - selectStart;

    return {
      engine,
      rows,
      alter_p50_ms: percentile(alterSamples, 0.5),
      alter_p95_ms: percentile(alterSamples, 0.95),
      alter_total_ms: alterTotal,
      select_p50_ms: percentile(selectSamples, 0.5),
      select_p95_ms: percentile(selectSamples, 0.95),
      select_total_ms: selectTotal
    };
  } finally {
    await client.end().catch(() => undefined);
  }
}

async function spawnOpenDbNode(): Promise<{
  child: ChildProcessByStdio<null, Readable, Readable>;
  port: number;
  cleanup: () => Promise<void>;
}> {
  await buildOpenDbNode();
  const pgwirePort = await reserveFreePort();
  const healthPort = await reserveFreePort();
  const dataDir = mkdtempSync(join(repoRoot, "tmp", "bench-alter-"));
  const child = spawn(
    nodeBin,
    [
      "--node-id",
      "1",
      "--data-dir",
      dataDir,
      "--pgwire-addr",
      `127.0.0.1:${pgwirePort}`,
      "--health-addr",
      `127.0.0.1:${healthPort}`,
      ...pgwireRun.nodeArgs()
    ],
    {
      cwd: repoRoot,
      env: { ...process.env, RUST_LOG: process.env.RUST_LOG ?? "warn" },
      stdio: ["ignore", "pipe", "pipe"]
    }
  );
  child.stderr.on("data", () => {});
  child.stdout.on("data", () => {});
  await waitForListener("127.0.0.1", pgwirePort, 15_000);
  return {
    child,
    port: pgwirePort,
    cleanup: async () => {
      child.kill("SIGTERM");
      await delay(300);
      if (child.exitCode === null) child.kill("SIGKILL");
      rmSync(dataDir, { recursive: true, force: true });
    }
  };
}

async function main(): Promise<void> {
  const options = parseOptions(process.argv.slice(2));
  mkdirSync(join(repoRoot, "tmp"), { recursive: true });

  const node = await spawnOpenDbNode();
  let openDbSummary: EngineSummary;
  try {
    openDbSummary = await runEngineBench(
      "opendb",
      "127.0.0.1",
      node.port,
      "bench",
      pgwireRun.password,
      "bench",
      options.rows
    );
  } finally {
    await node.cleanup();
  }

  const summaries: EngineSummary[] = [openDbSummary];

  if (options.withPg) {
    try {
      const pgSummary = await runEngineBench(
        "postgres",
        options.pgHost,
        options.pgPort,
        options.pgUser,
        process.env.PGPASSWORD,
        options.pgDatabase,
        options.rows
      );
      summaries.push(pgSummary);
    } catch (error) {
      process.stderr.write(
        `bench[--with-pg] skipped: ${(error as Error).message ?? String(error)}\n`
      );
    }
  }

  process.stdout.write(`${JSON.stringify({ run: "alter-then-select", summaries })}\n`);
}

main().catch((error) => {
  process.stderr.write(`${(error as Error).stack ?? String(error)}\n`);
  process.exit(1);
});
