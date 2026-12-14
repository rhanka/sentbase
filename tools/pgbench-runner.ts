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
// error, 1 on a fatal startup failure, 130/143 on SIGINT/SIGTERM once
// the cleanup removed the PG container, the opendb-node child and its
// data dir (the former Bash `trap cleanup EXIT`).

import { spawn, type ChildProcess } from "node:child_process";
import { createWriteStream } from "node:fs";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import net from "node:net";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

import { preparePgwireRun, type PgwireRun } from "./pgwire-run.js";

const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..");
const reportDir = "docs/bench";
const tempDir = ".worktrees/.tmp-claude";
// The comparison container is disposable and local: its bootstrap credential
// is this constant, while the node's password comes from the run helper.
const pgContainerPassword = "bench";
const pgContainerUser = "opendb";

export type CommandSpec = {
  command: string;
  args: string[];
  /** Extra child environment, which is how the credential reaches docker. */
  env?: NodeJS.ProcessEnv;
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

export type OpenDbProcess = {
  pid: number;
  terminate: () => Promise<void>;
};

export type InterruptSignal = "SIGINT" | "SIGTERM";

export class InterruptedError extends Error {
  readonly signal: InterruptSignal;

  constructor(signal: InterruptSignal) {
    super(`interrupted by ${signal}`);
    this.name = "InterruptedError";
    this.signal = signal;
  }
}

export function signalExitCode(signal: InterruptSignal): number {
  return signal === "SIGTERM" ? 143 : 130;
}

export type PgbenchRunnerDeps = {
  ensureDirs: () => Promise<void>;
  makeDataDir: () => Promise<string>;
  removeDir: (path: string) => Promise<void>;
  prepareCredentials: () => PgwireRun;
  startOpenDb: (config: PgbenchRunnerConfig, dataDir: string, verifierFile: string) => OpenDbProcess;
  waitForTcp: (port: number) => Promise<void>;
  runToLog: (spec: CommandSpec, logPath: string) => Promise<number>;
  runCommand: (spec: CommandSpec) => Promise<number>;
  waitForPgReady: (container: string) => Promise<void>;
  sleep: (ms: number) => Promise<void>;
  now: () => Date;
  pid: () => number;
  log: (line: string) => void;
  onSignal: (handler: (signal: InterruptSignal) => void) => () => void;
  exit: (code: number) => void;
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
  --skip-pg[=0|1]     only bench opendb (SKIP_PG=1)
  -h, --help          show this help`;

export function parsePgbenchArgs(
  args: string[],
  env: NodeJS.ProcessEnv = process.env
): { config: PgbenchRunnerConfig; printHelp: boolean } {
  const config: PgbenchRunnerConfig = {
    opendbPort: envPositiveInt(env, "OPENDB_PORT", 15432),
    pgPort: envPositiveInt(env, "PG_PORT", 15433),
    scale: envPositiveNumber(env, "SCALE", 1),
    clients: envPositiveNumber(env, "CLIENTS", 1),
    threads: envPositiveNumber(env, "THREADS", 1),
    duration: envPositiveNumber(env, "DURATION", 20),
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
      if (inlineValue !== undefined) {
        // An explicit `--flag=` is a missing value, never the next token.
        if (inlineValue.length === 0) {
          throw new Error(`${option} requires a value`);
        }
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
        config.scale = parsePositiveNumber(value(arg), arg);
        break;
      case "--clients":
        config.clients = parsePositiveNumber(value(arg), arg);
        break;
      case "--threads":
        config.threads = parsePositiveNumber(value(arg), arg);
        break;
      case "--duration":
        config.duration = parsePositiveNumber(value(arg), arg);
        break;
      case "--mode":
        config.mode = value(arg);
        break;
      case "--init-steps":
        config.initSteps = value(arg);
        break;
      case "--skip-pg":
        config.skipPg = inlineValue === undefined ? true : parseBoolean(inlineValue, arg);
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
  dataDir: string,
  verifierFile: string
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
      `127.0.0.1:${config.opendbPort + 3}`,
      "--pgwire-verifier-file",
      verifierFile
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
      `POSTGRES_PASSWORD=${pgContainerPassword}`,
      "-e",
      `POSTGRES_USER=${pgContainerUser}`,
      "postgres:16-alpine",
      "-c",
      "synchronous_commit=on"
    ]
  };
}

export function buildPgIsReadyCommand(container: string): CommandSpec {
  return { command: "docker", args: ["exec", container, "pg_isready", "-q", "-U", pgContainerUser] };
}

export function buildPgContainerRemoveCommand(container: string): CommandSpec {
  return { command: "docker", args: ["rm", "-f", container] };
}

function pgbenchBaseArgs(target: BenchTarget, port: number): string[] {
  const args = ["run", "--rm", "--network", "host"];
  // Pass-through: docker copies PGPASSWORD from its own environment, so the
  // password itself never appears in the command line.
  args.push("-e", "PGPASSWORD");
  args.push(
    "postgres:16-alpine",
    "pgbench",
    "-h",
    "127.0.0.1",
    "-p",
    String(port),
    "-U",
    pgContainerUser,
    "-d",
    "postgres"
  );
  return args;
}

export function buildPgbenchInitCommand(
  target: BenchTarget,
  config: PgbenchRunnerConfig,
  password?: string
): CommandSpec {
  const port = target === "opendb" ? config.opendbPort : config.pgPort;
  const args = pgbenchBaseArgs(target, port);
  args.push("-i");
  if (target === "opendb") {
    args.push("-I", config.initSteps);
  }
  args.push("-s", String(config.scale));
  return withCredential({ command: "docker", args }, password);
}

export function buildPgbenchBenchCommand(
  target: BenchTarget,
  config: PgbenchRunnerConfig,
  password?: string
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
  return withCredential({ command: "docker", args }, password);
}

// Attaches the password as a child environment entry, which is the only place
// a credential reaches the docker command above.
function withCredential(spec: CommandSpec, password: string | undefined): CommandSpec {
  return password === undefined ? spec : { ...spec, env: { PGPASSWORD: password } };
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
  const credentials = deps.prepareCredentials();

  let openDbProcess: OpenDbProcess | undefined;
  let openDbData: string | undefined;
  let pgContainer: string | undefined;
  let interrupt: InterruptSignal | undefined;
  let cleaning: Promise<void> | undefined;

  // Runs once per resource, whichever path gets there first (signal or catch):
  // the resource field is cleared before the first await so a concurrent call
  // cannot act on it twice.
  const cleanup = (): Promise<void> => {
    cleaning ??= (async () => {
      if (openDbProcess !== undefined) {
        const process_ = openDbProcess;
        openDbProcess = undefined;
        await process_.terminate().catch(() => undefined);
      }
      if (pgContainer !== undefined) {
        const container = pgContainer;
        pgContainer = undefined;
        await deps.runCommand(buildPgContainerRemoveCommand(container)).catch(() => undefined);
      }
      if (openDbData !== undefined) {
        const dataDir = openDbData;
        openDbData = undefined;
        await deps.removeDir(dataDir).catch(() => undefined);
      }
      credentials.cleanup();
    })();
    return cleaning;
  };

  const throwIfInterrupted = (): void => {
    const signal = interrupt;
    if (signal !== undefined) {
      throw new InterruptedError(signal);
    }
  };
  const wait = async <T>(pending: Promise<T>): Promise<T> => {
    const value = await pending;
    throwIfInterrupted();
    return value;
  };

  // The former Bash script had `trap cleanup EXIT`: Ctrl-C during the PG phase
  // had to leave no container behind, or the next run died on docker run 125.
  const unregister = deps.onSignal((signal) => {
    if (interrupt !== undefined) {
      return;
    }
    interrupt = signal;
    void cleanup().then(() => {
      deps.exit(signalExitCode(signal));
    });
  });

  try {
    await wait(deps.ensureDirs());
    openDbData = await wait(deps.makeDataDir());
    deps.log(
      `[opendb] starting on ${config.opendbPort}, data=${openDbData}, user=${credentials.user}`
    );
    openDbProcess = deps.startOpenDb(config, openDbData, credentials.verifierFile);
    await wait(deps.waitForTcp(config.opendbPort));
    deps.log(`[opendb] pid=${openDbProcess.pid} port=${config.opendbPort} ready`);

    deps.log(`[opendb] running pgbench -i -s ${config.scale} ...`);
    const opendbInitRc = await wait(
      deps.runToLog(
        buildPgbenchInitCommand("opendb", config, credentials.password),
        paths.opendbInitLog
      )
    );
    deps.log(`[opendb] pgbench -i rc=${opendbInitRc} (log: ${paths.opendbInitLog})`);

    let opendbBenchRc: number;
    if (opendbInitRc === 0) {
      deps.log(
        `[opendb] running pgbench -c ${config.clients} -j ${config.threads} -T ${config.duration} -M ${config.mode} ...`
      );
      opendbBenchRc = await wait(
        deps.runToLog(
          buildPgbenchBenchCommand("opendb", config, credentials.password),
          paths.opendbLog
        )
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
    throwIfInterrupted();

    const results: PgbenchRunnerResults = { opendbInitRc, opendbBenchRc };

    if (!config.skipPg) {
      pgContainer = buildPgContainerName(deps.pid());
      deps.log(`[pg] starting postgres:16-alpine on ${config.pgPort} (container=${pgContainer})`);
      const startRc = await wait(deps.runCommand(buildPgContainerStartCommand(config, pgContainer)));
      if (startRc !== 0) {
        throw new Error(`${pgContainer} failed to start: docker run exited with ${startRc}`);
      }
      await wait(deps.waitForPgReady(pgContainer));
      deps.log("[pg] ready");

      deps.log(`[pg] running pgbench -i -s ${config.scale} ...`);
      const pgInitRc = await wait(
        deps.runToLog(
          buildPgbenchInitCommand("pg", config, pgContainerPassword),
          paths.pgInitLog
        )
      );
      results.pgInitRc = pgInitRc;

      if (pgInitRc === 0) {
        deps.log(
          `[pg] running pgbench -c ${config.clients} -j ${config.threads} -T ${config.duration} -M ${config.mode} ...`
        );
        const pgBenchRc = await wait(
          deps.runToLog(buildPgbenchBenchCommand("pg", config, pgContainerPassword), paths.pgLog)
        );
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
  } finally {
    // The verifier is useless once the node is down, and the happy path never
    // reaches `cleanup`, so the run directory goes here on both paths.
    credentials.cleanup();
    unregister();
  }
}

export function startOpenDbProcess(spec: CommandSpec, cwd: string): OpenDbProcess {
  const child = spawn(spec.command, spec.args, {
    cwd,
    stdio: ["ignore", "ignore", "ignore"]
  });
  // Without a listener a missing target/release/opendb-node is an unhandled
  // 'error' event that takes the runner down; the Bash script survived it and
  // printed the summary, with the pgbench phase failing instead.
  child.once("error", () => undefined);
  return {
    pid: child.pid ?? -1,
    terminate: () => terminateChild(child)
  };
}

export function defaultDeps(): PgbenchRunnerDeps {
  return {
    ensureDirs: async () => {
      await mkdir(join(repoRoot, reportDir), { recursive: true });
      await mkdir(join(repoRoot, tempDir), { recursive: true });
    },
    makeDataDir: () => mkdtemp(join(repoRoot, tempDir, "pgbench-")),
    removeDir: (path: string) => rm(path, { recursive: true, force: true }),
    prepareCredentials: () => preparePgwireRun({ label: "pgbench" }),
    startOpenDb: (config, dataDir, verifierFile) =>
      startOpenDbProcess(buildOpenDbStartCommand(config, dataDir, verifierFile), repoRoot),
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
    log: (line) => console.log(line),
    onSignal: (handler) => {
      const listeners: [InterruptSignal, () => void][] = [
        ["SIGINT", () => handler("SIGINT")],
        ["SIGTERM", () => handler("SIGTERM")]
      ];
      for (const [signal, listener] of listeners) {
        process.on(signal, listener);
      }
      return () => {
        for (const [signal, listener] of listeners) {
          process.off(signal, listener);
        }
      };
    },
    exit: (code) => {
      process.exit(code);
    }
  };
}

async function terminateChild(child: ChildProcess): Promise<void> {
  // A failed spawn has no pid and never emits 'exit'; there is nothing to kill.
  if (child.pid === undefined || child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  const exited = new Promise<void>((resolve) => {
    child.once("exit", () => resolve());
  });
  child.kill("SIGTERM");
  const graceful = await Promise.race([
    exited.then(() => true),
    delay(1000).then(() => false)
  ]);
  if (!graceful) {
    child.kill("SIGKILL");
    await Promise.race([exited, delay(1000)]);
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

export function runToLog(spec: CommandSpec, absoluteLogPath: string): Promise<number> {
  return new Promise((resolve) => {
    const stream = createWriteStream(absoluteLogPath);
    // rc is reported once the log is on disk, like the Bash redirect: a caller
    // that reads the log right after the rc would otherwise race the flush.
    const closeLog = (rc: number): void => {
      stream.end(() => resolve(rc));
    };
    // A log that cannot be opened must not surface as an unhandled 'error'
    // event, nor leave the caller waiting for an rc that never arrives.
    stream.on("error", () => resolve(COMMAND_NOT_FOUND_RC));
    const child = spawn(spec.command, spec.args, {
      cwd: repoRoot,
      env: childEnvironment(spec),
      stdio: ["ignore", "pipe", "pipe"]
    });
    child.stdout.pipe(stream, { end: false });
    child.stderr.pipe(stream, { end: false });
    // A command that cannot be spawned is rc 127 in a shell. The Bash runner
    // recorded that rc, kept going and printed the summary; throwing here left
    // a docker-less host with a stack and exit 1.
    child.once("error", (error) => {
      stream.write(`${spec.command}: ${error.message}\n`);
      closeLog(COMMAND_NOT_FOUND_RC);
    });
    child.once("close", (code) => {
      closeLog(code ?? -1);
    });
  });
}

export function runCommand(
  spec: CommandSpec,
  stdio: { stdout: "ignore" | "pipe"; stderr?: "ignore" | "pipe" }
): Promise<number> {
  return new Promise((resolve) => {
    const child = spawn(spec.command, spec.args, {
      cwd: repoRoot,
      env: childEnvironment(spec),
      stdio: ["ignore", stdio.stdout, stdio.stderr ?? "inherit"]
    });
    child.once("error", () => resolve(COMMAND_NOT_FOUND_RC));
    child.once("close", (code) => resolve(code ?? -1));
  });
}

const COMMAND_NOT_FOUND_RC = 127;

// One command environment: the caller's process environment plus the entries
// the command carries, which is where a password travels.
function childEnvironment(spec: CommandSpec): NodeJS.ProcessEnv {
  return spec.env === undefined ? process.env : { ...process.env, ...spec.env };
}

function envString(env: NodeJS.ProcessEnv, name: string, fallback: string): string {
  const value = env[name];
  return value === undefined || value.length === 0 ? fallback : value;
}

function envPositiveInt(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const value = env[name];
  return value === undefined || value.length === 0 ? fallback : parsePositiveInt(value, name);
}

function envPositiveNumber(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const value = env[name];
  return value === undefined || value.length === 0 ? fallback : parsePositiveNumber(value, name);
}

function parsePositiveInt(value: string, context: string): number {
  const parsed = Number.parseInt(value, 10);
  if (!/^[0-9]+$/u.test(value) || !Number.isSafeInteger(parsed) || parsed <= 0) {
    throw new Error(`${context} must be a positive integer, got ${JSON.stringify(value)}`);
  }
  return parsed;
}

// The Bash runner forwarded the numeric options unvalidated, so CLIENTS=01,
// DURATION=20.5 and SCALE=010 must not be a usage error here: pgbench parsed
// each of those spellings as the value kept below.
function parsePositiveNumber(value: string, context: string): number {
  if (!/^[0-9]+(?:\.[0-9]+)?$/u.test(value) || Number(value) <= 0) {
    throw new Error(`${context} must be a positive number, got ${JSON.stringify(value)}`);
  }
  return Number(value);
}

function parseBoolean(value: string, context: string): boolean {
  if (value === "1" || value === "true") {
    return true;
  }
  if (value === "0" || value === "false") {
    return false;
  }
  throw new Error(`${context} expects 1, 0, true or false, got ${JSON.stringify(value)}`);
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
  try {
    await runPgbenchRunner(parsed.config);
  } catch (error) {
    if (error instanceof InterruptedError) {
      return signalExitCode(error.signal);
    }
    throw error;
  }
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


