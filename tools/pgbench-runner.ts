// Phase A: run pgbench against opendb-node (and optionally PG 16-alpine
// for the same-host comparison). Surfaces parser / protocol gaps so we
// can prioritize the Database-Mutex / MVCC / WAL-writer phases against
// real numbers. TypeScript port of the former tools/pgbench-runner.sh;
// Node 24 built-ins only, run through tsx.
//
// Env vars (each also accepted as a CLI flag, which wins over the env):
//   OPENDB_PORT       (default 15432)  -- pgwire port for opendb-node
//   PG_PORT           (default 15433)  -- pgwire port for PG container
//   SCALE             (default 1)      -- pgbench -s scale
//   CLIENTS           (default 1)      -- pgbench -c clients
//   THREADS           (default 1)      -- pgbench -j threads
//   DURATION          (default 20)     -- pgbench -T seconds
//   MODE              (default simple) -- pgbench -M simple|extended|prepared
//   SKIP_PG           (default 0)      -- if 1, only bench opendb
//   INIT_STEPS        (default dtGvp)  -- pgbench -I steps (G uses INSERT
//                                       instead of COPY which opendb has
//                                       not implemented yet)
//
// Output: writes opendb / pg run logs into docs/bench/, plus an
// overall report file. Exit code: 0 once the summary is printed (even
// when a pgbench phase failed, as in the Bash script), 2 on a usage
// error, 1 on a fatal startup failure.

import { spawn, type ChildProcess } from "node:child_process";
import { createWriteStream } from "node:fs";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import net from "node:net";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..");
const reportDir = "docs/bench";
const tempDir = ".worktrees/.tmp-claude";

export type CommandSpec = {
  command: string;
  args: string[];
};

export type BenchTarget = "opendb" | "pg";

export type PgbenchRunnerConfig = {
  opendbPort: number;
  pgPort: number;
  scale: number;
  clients: number;
  threads: number;
  duration: number;
  mode: string;
  skipPg: boolean;
  initSteps: string;
};

export type PgbenchRunnerResults = {
  opendbInitRc: number;
  opendbBenchRc: number;
  pgInitRc?: number;
  pgBenchRc?: number;
};

export type PgbenchLogPaths = {
  opendbLog: string;
  opendbInitLog: string;
  pgLog: string;
  pgInitLog: string;
};

export type PgbenchBenchResult = {
  transactionsProcessed?: number;
  tps?: number;
  latencyAverageMs?: number;
  scalingFactor?: number;
  clients?: number;
  threads?: number;
  durationSeconds?: number;
  queryMode?: string;
};

export type OpenDbProcess = {
  pid: number;
  terminate: () => Promise<void>;
};

export type PgbenchRunnerDeps = {
  ensureDirs: () => Promise<void>;
  makeDataDir: () => Promise<string>;
  removeDir: (path: string) => Promise<void>;
  startOpenDb: (config: PgbenchRunnerConfig, dataDir: string) => OpenDbProcess;
  waitForTcp: (port: number) => Promise<void>;
  runToLog: (spec: CommandSpec, logPath: string) => Promise<number>;
  runCommand: (spec: CommandSpec) => Promise<number>;
  waitForPgReady: (container: string) => Promise<void>;
  sleep: (ms: number) => Promise<void>;
  now: () => Date;
  pid: () => number;
  log: (line: string) => void;
};

export const USAGE = `Usage: tsx tools/pgbench-runner.ts [options]

Phase A pgbench runner: benches opendb-node and, unless skipped, a
PG 16-alpine container side-by-side. Logs land in docs/bench/.

Options (each overrides the matching env var):
  --opendb-port <n>   pgwire port for opendb-node (OPENDB_PORT, default 15432)
  --pg-port <n>       pgwire port for PG container (PG_PORT, default 15433)
  --scale <n>         pgbench -s scale (SCALE, default 1)
  --clients <n>       pgbench -c clients (CLIENTS, default 1)
  --threads <n>       pgbench -j threads (THREADS, default 1)
  --duration <n>      pgbench -T seconds (DURATION, default 20)
  --mode <mode>       pgbench -M mode (MODE, default simple)
  --init-steps <steps> pgbench -I steps (INIT_STEPS, default dtGvp)
  --skip-pg           only bench opendb (SKIP_PG=1)
  -h, --help          show this help`;

export function parsePgbenchArgs(
  args: string[],
  env: NodeJS.ProcessEnv = process.env
): { config: PgbenchRunnerConfig; printHelp: boolean } {
  const config: PgbenchRunnerConfig = {
    opendbPort: envPositiveInt(env, "OPENDB_PORT", 15432),
    pgPort: envPositiveInt(env, "PG_PORT", 15433),
    scale: envPositiveInt(env, "SCALE", 1),
    clients: envPositiveInt(env, "CLIENTS", 1),
    threads: envPositiveInt(env, "THREADS", 1),
    duration: envPositiveInt(env, "DURATION", 20),
    mode: envString(env, "MODE", "simple"),
    skipPg: envString(env, "SKIP_PG", "0") === "1",
    initSteps: envString(env, "INIT_STEPS", "dtGvp")
  };
  let printHelp = false;

  for (let index = 0; index < args.length; index += 1) {
    const rawArg = args[index] ?? "";
    const eq = rawArg.indexOf("=");
    const arg = eq >= 0 ? rawArg.slice(0, eq) : rawArg;
    const inlineValue = eq >= 0 ? rawArg.slice(eq + 1) : undefined;
    const value = (option: string): string => {
      if (inlineValue !== undefined && inlineValue.length > 0) {
        return inlineValue;
      }
      const next = args[index + 1];
      if (next === undefined) {
        throw new Error(`${option} requires a value`);
      }
      index += 1;
      return next;
    };
    switch (arg) {
      case "-h":
      case "--help":
        printHelp = true;
        break;
      case "--opendb-port":
        config.opendbPort = parsePositiveInt(value(arg), arg);
        break;
      case "--pg-port":
        config.pgPort = parsePositiveInt(value(arg), arg);
        break;
      case "--scale":
        config.scale = parsePositiveInt(value(arg), arg);
        break;
      case "--clients":
        config.clients = parsePositiveInt(value(arg), arg);
        break;
      case "--threads":
        config.threads = parsePositiveInt(value(arg), arg);
        break;
      case "--duration":
        config.duration = parsePositiveInt(value(arg), arg);
        break;
      case "--mode":
        config.mode = value(arg);
        break;
      case "--init-steps":
        config.initSteps = value(arg);
        break;
      case "--skip-pg":
        config.skipPg = true;
        break;
      default:
        throw new Error(`unknown argument: ${rawArg}`);
    }
  }

  return { config, printHelp };
}

export function formatDateStamp(date: Date): string {
  const month = String(date.getMonth() + 1).padStart(2, "0");
  const day = String(date.getDate()).padStart(2, "0");
  return `${date.getFullYear()}-${month}-${day}`;
}

export function pgbenchLogPaths(config: PgbenchRunnerConfig, dateStamp: string): PgbenchLogPaths {
  return {
    opendbLog: `${reportDir}/pgbench-${dateStamp}-opendb-c${config.clients}.log`,
    opendbInitLog: `${reportDir}/pgbench-${dateStamp}-opendb-init.log`,
    pgLog: `${reportDir}/pgbench-${dateStamp}-pg-c${config.clients}.log`,
    pgInitLog: `${reportDir}/pgbench-${dateStamp}-pg-init.log`
  };
}

export function buildOpenDbStartCommand(
  config: PgbenchRunnerConfig,
  dataDir: string
): CommandSpec {
  return {
    command: "target/release/opendb-node",
    args: [
      "--node-id",
      "1",
      "--data-dir",
      dataDir,
      "--pgwire-addr",
      `127.0.0.1:${config.opendbPort}`,
      "--health-addr",
      `127.0.0.1:${config.opendbPort + 1}`,
      "--admin-addr",
      `127.0.0.1:${config.opendbPort + 2}`,
      "--internal-addr",
      `127.0.0.1:${config.opendbPort + 3}`,
      "--advertise-addr",
      `127.0.0.1:${config.opendbPort + 3}`
    ]
  };
}

export function buildPgContainerName(pid: number): string {
  return `opendb-pgbench-pg-${pid}`;
}

export function buildPgContainerStartCommand(
  config: PgbenchRunnerConfig,
  container: string
): CommandSpec {
  return {
    command: "docker",
    args: [
      "run",
      "-d",
      "--rm",
      "--name",
      container,
      "-p",
      `${config.pgPort}:5432`,
      "-e",
      "POSTGRES_PASSWORD=bench",
      "-e",
      "POSTGRES_USER=opendb",
      "postgres:16-alpine",
      "-c",
      "synchronous_commit=on"
    ]
  };
}

export function buildPgIsReadyCommand(container: string): CommandSpec {
  return { command: "docker", args: ["exec", container, "pg_isready", "-q", "-U", "opendb"] };
}

export function buildPgContainerRemoveCommand(container: string): CommandSpec {
  return { command: "docker", args: ["rm", "-f", container] };
}

function pgbenchBaseArgs(target: BenchTarget, port: number): string[] {
  const args = ["run", "--rm", "--network", "host"];
  if (target === "pg") {
    args.push("-e", "PGPASSWORD=bench");
  }
  args.push(
    "postgres:16-alpine",
    "pgbench",
    "-h",
    "127.0.0.1",
    "-p",
    String(port),
    "-U",
    "opendb",
    "-d",
    "postgres"
  );
  return args;
}

export function buildPgbenchInitCommand(
  target: BenchTarget,
  config: PgbenchRunnerConfig
): CommandSpec {
  const port = target === "opendb" ? config.opendbPort : config.pgPort;
  const args = pgbenchBaseArgs(target, port);
  args.push("-i");
  if (target === "opendb") {
    args.push("-I", config.initSteps);
  }
  args.push("-s", String(config.scale));
  return { command: "docker", args };
}

export function buildPgbenchBenchCommand(
  target: BenchTarget,
  config: PgbenchRunnerConfig
): CommandSpec {
  const port = target === "opendb" ? config.opendbPort : config.pgPort;
  const args = pgbenchBaseArgs(target, port);
  args.push(
    "-c",
    String(config.clients),
    "-j",
    String(config.threads),
    "-T",
    String(config.duration),
    "-M",
    config.mode
  );
  return { command: "docker", args };
}

export function parsePgbenchLog(text: string): PgbenchBenchResult {
  const result: PgbenchBenchResult = {};
  const transactions = /number of transactions actually processed:\s*(\d+)/u.exec(text);
  if (transactions?.[1] !== undefined) {
    result.transactionsProcessed = Number.parseInt(transactions[1], 10);
  }
  const tps = /(?:^|\n)tps\s*=\s*([0-9]+(?:\.[0-9]+)?)/u.exec(text);
  if (tps?.[1] !== undefined) {
    result.tps = Number.parseFloat(tps[1]);
  }
  const latency = /latency average\s*=\s*([0-9]+(?:\.[0-9]+)?)\s*ms/u.exec(text);
  if (latency?.[1] !== undefined) {
    result.latencyAverageMs = Number.parseFloat(latency[1]);
  }
  const scaling = /scaling factor:\s*integer\s+(\d+)/u.exec(text);
  if (scaling?.[1] !== undefined) {
    result.scalingFactor = Number.parseInt(scaling[1], 10);
  }
  const clients = /number of clients:\s*(\d+)/u.exec(text);
  if (clients?.[1] !== undefined) {
    result.clients = Number.parseInt(clients[1], 10);
  }
  const threads = /number of threads:\s*(\d+)/u.exec(text);
  if (threads?.[1] !== undefined) {
    result.threads = Number.parseInt(threads[1], 10);
  }
  const duration = /duration:\s*(\d+)\s*s/u.exec(text);
  if (duration?.[1] !== undefined) {
    result.durationSeconds = Number.parseInt(duration[1], 10);
  }
  const mode = /query mode:\s*(\S+)/u.exec(text);
  if (mode?.[1] !== undefined) {
    result.queryMode = mode[1];
  }
  return result;
}

export function formatSummary(
  config: PgbenchRunnerConfig,
  results: PgbenchRunnerResults
): string[] {
  const lines = [
    "",
    "================ Phase A summary ================",
    `Scale=${config.scale}  Clients=${config.clients}  Threads=${config.threads}  Duration=${config.duration}s  Mode=${config.mode}`,
    `OpenDB init rc: ${results.opendbInitRc}`,
    `OpenDB bench rc: ${results.opendbBenchRc}`
  ];
  if (!config.skipPg) {
    lines.push(`PG     init rc: ${results.pgInitRc ?? "skipped"}`);
    lines.push(`PG     bench rc: ${results.pgBenchRc ?? "skipped"}`);
  }
  lines.push(`Logs in ${reportDir}`);
  return lines;
}

export async function runPgbenchRunner(
  config: PgbenchRunnerConfig,
  deps: PgbenchRunnerDeps = defaultDeps()
): Promise<PgbenchRunnerResults> {
  const paths = pgbenchLogPaths(config, formatDateStamp(deps.now()));
  await deps.ensureDirs();

  let openDbProcess: OpenDbProcess | undefined;
  let openDbData: string | undefined;
  let pgContainer: string | undefined;
  const cleanup = async (): Promise<void> => {
    if (openDbProcess !== undefined) {
      await openDbProcess.terminate().catch(() => undefined);
      openDbProcess = undefined;
    }
    if (pgContainer !== undefined) {
      await deps.runCommand(buildPgContainerRemoveCommand(pgContainer)).catch(() => undefined);
      pgContainer = undefined;
    }
    if (openDbData !== undefined) {
      await deps.removeDir(openDbData).catch(() => undefined);
      openDbData = undefined;
    }
  };

  try {
    openDbData = await deps.makeDataDir();
    deps.log(`[opendb] starting on ${config.opendbPort}, data=${openDbData}`);
    openDbProcess = deps.startOpenDb(config, openDbData);
    await deps.waitForTcp(config.opendbPort);
    deps.log(`[opendb] pid=${openDbProcess.pid} port=${config.opendbPort} ready`);

    deps.log(`[opendb] running pgbench -i -s ${config.scale} ...`);
    const opendbInitRc = await deps.runToLog(
      buildPgbenchInitCommand("opendb", config),
      paths.opendbInitLog
    );
    deps.log(`[opendb] pgbench -i rc=${opendbInitRc} (log: ${paths.opendbInitLog})`);

    let opendbBenchRc: number;
    if (opendbInitRc === 0) {
      deps.log(
        `[opendb] running pgbench -c ${config.clients} -j ${config.threads} -T ${config.duration} -M ${config.mode} ...`
      );
      opendbBenchRc = await deps.runToLog(
        buildPgbenchBenchCommand("opendb", config),
        paths.opendbLog
      );
      deps.log(`[opendb] pgbench bench rc=${opendbBenchRc} (log: ${paths.opendbLog})`);
    } else {
      deps.log("[opendb] init failed, skipping bench");
      opendbBenchRc = -1;
    }

    await openDbProcess.terminate().catch(() => undefined);
    openDbProcess = undefined;
    await deps.removeDir(openDbData).catch(() => undefined);
    openDbData = undefined;

    const results: PgbenchRunnerResults = { opendbInitRc, opendbBenchRc };

    if (!config.skipPg) {
      pgContainer = buildPgContainerName(deps.pid());
      deps.log(`[pg] starting postgres:16-alpine on ${config.pgPort} (container=${pgContainer})`);
      const startRc = await deps.runCommand(buildPgContainerStartCommand(config, pgContainer));
      if (startRc !== 0) {
        throw new Error(`${pgContainer} failed to start: docker run exited with ${startRc}`);
      }
      await deps.waitForPgReady(pgContainer);
      deps.log("[pg] ready");

      deps.log(`[pg] running pgbench -i -s ${config.scale} ...`);
      const pgInitRc = await deps.runToLog(buildPgbenchInitCommand("pg", config), paths.pgInitLog);
      results.pgInitRc = pgInitRc;

      if (pgInitRc === 0) {
        deps.log(
          `[pg] running pgbench -c ${config.clients} -j ${config.threads} -T ${config.duration} -M ${config.mode} ...`
        );
        const pgBenchRc = await deps.runToLog(buildPgbenchBenchCommand("pg", config), paths.pgLog);
        results.pgBenchRc = pgBenchRc;
        deps.log(`[pg] pgbench bench rc=${pgBenchRc} (log: ${paths.pgLog})`);
      } else {
        results.pgBenchRc = -1;
      }

      await deps.runCommand(buildPgContainerRemoveCommand(pgContainer)).catch(() => undefined);
      pgContainer = undefined;
    }

    for (const line of formatSummary(config, results)) {
      deps.log(line);
    }
    return results;
  } catch (error) {
    await cleanup();
    throw error;
  }
}

export function defaultDeps(): PgbenchRunnerDeps {
  return {
    ensureDirs: async () => {
      await mkdir(join(repoRoot, reportDir), { recursive: true });
      await mkdir(join(repoRoot, tempDir), { recursive: true });
    },
    makeDataDir: () => mkdtemp(join(repoRoot, tempDir, "pgbench-")),
    removeDir: (path: string) => rm(path, { recursive: true, force: true }),
    startOpenDb: (config, dataDir) => {
      const spec = buildOpenDbStartCommand(config, dataDir);
      const child = spawn(spec.command, spec.args, {
        cwd: repoRoot,
        stdio: ["ignore", "ignore", "ignore"]
      });
      return {
        pid: child.pid ?? -1,
        terminate: () => terminateChild(child)
      };
    },
    waitForTcp: (port) => waitForTcp(port),
    runToLog: (spec, logPath) => runToLog(spec, join(repoRoot, logPath)),
    runCommand: (spec) => runCommand(spec, { stdout: "ignore" }),
    waitForPgReady: async (container) => {
      for (let attempt = 0; attempt < 30; attempt += 1) {
        const rc = await runCommand(buildPgIsReadyCommand(container), {
          stdout: "ignore",
          stderr: "ignore"
        }).catch(() => 1);
        if (rc === 0) {
          return;
        }
        await delay(500);
      }
    },
    sleep: delay,
    now: () => new Date(),
    pid: () => process.pid,
    log: (line) => console.log(line)
  };
}

async function terminateChild(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  const exited = new Promise<void>((resolve) => {
    child.once("exit", () => resolve());
  });
  child.kill("SIGTERM");
  await Promise.race([exited, delay(1000)]);
  if (child.exitCode === null && child.signalCode === null) {
    child.kill("SIGKILL");
    await exited.catch(() => undefined);
  }
}

async function waitForTcp(port: number): Promise<void> {
  for (let attempt = 0; attempt < 30; attempt += 1) {
    const ready = await new Promise<boolean>((resolve) => {
      const socket = net.createConnection({ host: "127.0.0.1", port });
      socket.once("connect", () => {
        socket.end();
        resolve(true);
      });
      socket.once("error", () => resolve(false));
      socket.setTimeout(500, () => {
        socket.destroy();
        resolve(false);
      });
    });
    if (ready) {
      return;
    }
    await delay(200);
  }
}

function runToLog(spec: CommandSpec, absoluteLogPath: string): Promise<number> {
  return new Promise((resolve, reject) => {
    const stream = createWriteStream(absoluteLogPath);
    const child = spawn(spec.command, spec.args, {
      cwd: repoRoot,
      stdio: ["ignore", "pipe", "pipe"]
    });
    child.stdout.pipe(stream, { end: false });
    child.stderr.pipe(stream, { end: false });
    child.once("error", (error) => {
      stream.end();
      reject(error);
    });
    child.once("close", (code) => {
      stream.end();
      resolve(code ?? -1);
    });
  });
}

function runCommand(
  spec: CommandSpec,
  stdio: { stdout: "ignore" | "pipe"; stderr?: "ignore" | "pipe" }
): Promise<number> {
  return new Promise((resolve, reject) => {
    const child = spawn(spec.command, spec.args, {
      cwd: repoRoot,
      stdio: ["ignore", stdio.stdout, stdio.stderr ?? "inherit"]
    });
    child.once("error", reject);
    child.once("close", (code) => resolve(code ?? -1));
  });
}

function envString(env: NodeJS.ProcessEnv, name: string, fallback: string): string {
  const value = env[name];
  return value === undefined || value.length === 0 ? fallback : value;
}

function envPositiveInt(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const value = env[name];
  return value === undefined || value.length === 0 ? fallback : parsePositiveInt(value, name);
}

function parsePositiveInt(value: string, context: string): number {
  const parsed = Number.parseInt(value, 10);
  if (!Number.isInteger(parsed) || parsed <= 0 || String(parsed) !== value.trim()) {
    throw new Error(`${context} must be a positive integer, got ${JSON.stringify(value)}`);
  }
  return parsed;
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

async function main(): Promise<number> {
  let parsed: ReturnType<typeof parsePgbenchArgs>;
  try {
    parsed = parsePgbenchArgs(process.argv.slice(2));
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    console.error(USAGE);
    return 2;
  }
  if (parsed.printHelp) {
    console.log(USAGE);
    return 0;
  }
  await runPgbenchRunner(parsed.config);
  return 0;
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main()
    .then((code) => {
      process.exitCode = code;
    })
    .catch((error) => {
      console.error(error instanceof Error ? (error.stack ?? error.message) : String(error));
      process.exitCode = 1;
    });
}


