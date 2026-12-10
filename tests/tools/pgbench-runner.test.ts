import { describe, expect, it } from "vitest";
import {
  buildOpenDbStartCommand,
  buildPgContainerName,
  buildPgContainerRemoveCommand,
  buildPgContainerStartCommand,
  buildPgIsReadyCommand,
  buildPgbenchBenchCommand,
  buildPgbenchInitCommand,
  formatDateStamp,
  formatSummary,
  parsePgbenchArgs,
  parsePgbenchLog,
  pgbenchLogPaths,
  runPgbenchRunner,
  type CommandSpec,
  type PgbenchRunnerConfig,
  type PgbenchRunnerDeps
} from "../../tools/pgbench-runner.js";

const baseConfig: PgbenchRunnerConfig = {
  opendbPort: 15432,
  pgPort: 15433,
  scale: 1,
  clients: 1,
  threads: 1,
  duration: 20,
  mode: "simple",
  skipPg: false,
  initSteps: "dtGvp"
};

describe("argument parsing", () => {
  it("uses the Bash defaults when no env or flag is set", () => {
    expect(parsePgbenchArgs([], {})).toEqual({ config: baseConfig, printHelp: false });
  });

  it("reads every Bash env var, with empty values falling back like ${VAR:-default}", () => {
    const { config } = parsePgbenchArgs([], {
      OPENDB_PORT: "25432",
      PG_PORT: "25433",
      SCALE: "5",
      CLIENTS: "4",
      THREADS: "2",
      DURATION: "60",
      MODE: "prepared",
      SKIP_PG: "1",
      INIT_STEPS: "dt"
    });
    expect(config).toEqual({
      opendbPort: 25432,
      pgPort: 25433,
      scale: 5,
      clients: 4,
      threads: 2,
      duration: 60,
      mode: "prepared",
      skipPg: true,
      initSteps: "dt"
    });
    expect(parsePgbenchArgs([], { SCALE: "", SKIP_PG: "" }).config).toMatchObject({
      scale: 1,
      skipPg: false
    });
  });

  it("lets CLI flags override env vars, in both space and equals forms", () => {
    const { config } = parsePgbenchArgs(
      ["--scale", "9", "--clients=16", "--mode", "extended", "--skip-pg"],
      { SCALE: "5", CLIENTS: "4", MODE: "prepared" }
    );
    expect(config).toMatchObject({ scale: 9, clients: 16, mode: "extended", skipPg: true });
  });

  it("reports --help without changing the config", () => {
    expect(parsePgbenchArgs(["--help"], {})).toEqual({ config: baseConfig, printHelp: true });
    expect(parsePgbenchArgs(["-h"], {}).printHelp).toBe(true);
  });

  it("rejects unknown flags, missing values and non-positive numbers", () => {
    expect(() => parsePgbenchArgs(["--bogus"], {})).toThrow("unknown argument: --bogus");
    expect(() => parsePgbenchArgs(["--scale"], {})).toThrow("--scale requires a value");
    expect(() => parsePgbenchArgs(["--scale", "0"], {})).toThrow("must be a positive integer");
    expect(() => parsePgbenchArgs(["--clients", "abc"], {})).toThrow("must be a positive integer");
    expect(() => parsePgbenchArgs([], { DURATION: "-1" })).toThrow("must be a positive integer");
  });
});

describe("command construction", () => {
  it("builds the opendb-node start command with derived ports", () => {
    expect(buildOpenDbStartCommand(baseConfig, ".worktrees/.tmp-claude/pgbench-abc")).toEqual({
      command: "target/release/opendb-node",
      args: [
        "--node-id",
        "1",
        "--data-dir",
        ".worktrees/.tmp-claude/pgbench-abc",
        "--pgwire-addr",
        "127.0.0.1:15432",
        "--health-addr",
        "127.0.0.1:15433",
        "--admin-addr",
        "127.0.0.1:15434",
        "--internal-addr",
        "127.0.0.1:15435",
        "--advertise-addr",
        "127.0.0.1:15435"
      ]
    });
  });

  it("builds the opendb pgbench init command with the -I workaround, and the PG one without it", () => {
    expect(buildPgbenchInitCommand("opendb", baseConfig)).toEqual({
      command: "docker",
      args: [
        "run", "--rm", "--network", "host", "postgres:16-alpine", "pgbench",
        "-h", "127.0.0.1", "-p", "15432", "-U", "opendb", "-d", "postgres",
        "-i", "-I", "dtGvp", "-s", "1"
      ]
    });
    expect(buildPgbenchInitCommand("pg", baseConfig)).toEqual({
      command: "docker",
      args: [
        "run", "--rm", "--network", "host", "-e", "PGPASSWORD=bench",
        "postgres:16-alpine", "pgbench",
        "-h", "127.0.0.1", "-p", "15433", "-U", "opendb", "-d", "postgres",
        "-i", "-s", "1"
      ]
    });
  });

  it("builds bench commands and PG container commands exactly like the Bash script", () => {
    const config = { ...baseConfig, clients: 16, threads: 4, duration: 60, mode: "prepared" };
    expect(buildPgbenchBenchCommand("pg", config).args.slice(-8)).toEqual([
      "-c", "16", "-j", "4", "-T", "60", "-M", "prepared"
    ]);
    expect(buildPgContainerName(4242)).toBe("opendb-pgbench-pg-4242");
    expect(buildPgContainerStartCommand(baseConfig, "c1")).toEqual({
      command: "docker",
      args: [
        "run", "-d", "--rm", "--name", "c1", "-p", "15433:5432",
        "-e", "POSTGRES_PASSWORD=bench", "-e", "POSTGRES_USER=opendb",
        "postgres:16-alpine", "-c", "synchronous_commit=on"
      ]
    });
    expect(buildPgIsReadyCommand("c1")).toEqual({
      command: "docker",
      args: ["exec", "c1", "pg_isready", "-q", "-U", "opendb"]
    });
    expect(buildPgContainerRemoveCommand("c1")).toEqual({
      command: "docker",
      args: ["rm", "-f", "c1"]
    });
  });

  it("derives log paths and the date stamp like the Bash script", () => {
    expect(formatDateStamp(new Date(2026, 4, 22))).toBe("2026-05-22");
    expect(pgbenchLogPaths({ ...baseConfig, clients: 8 }, "2026-05-22")).toEqual({
      opendbLog: "docs/bench/pgbench-2026-05-22-opendb-c8.log",
      opendbInitLog: "docs/bench/pgbench-2026-05-22-opendb-init.log",
      pgLog: "docs/bench/pgbench-2026-05-22-pg-c8.log",
      pgInitLog: "docs/bench/pgbench-2026-05-22-pg-init.log"
    });
  });
});

describe("result parsing", () => {
  it("parses a pgbench bench log", () => {
    const log = [
      "pgbench (16.3)",
      "starting vacuum...end.",
      "transaction type: <builtin: select only>",
      "scaling factor: integer 1",
      "query mode: simple",
      "number of clients: 4",
      "number of threads: 2",
      "duration: 20 s",
      "number of transactions actually processed: 8123",
      "latency average = 9.876 ms",
      "initial connection time = 12.345 ms",
      "tps = 405.123456 (without initial connection time)"
    ].join("\n");
    expect(parsePgbenchLog(log)).toEqual({
      transactionsProcessed: 8123,
      tps: 405.123456,
      latencyAverageMs: 9.876,
      scalingFactor: 1,
      clients: 4,
      threads: 2,
      durationSeconds: 20,
      queryMode: "simple"
    });
  });

  it("returns an empty result for an init log or empty text", () => {
    expect(parsePgbenchLog("creating tables...\ndone.")).toEqual({});
    expect(parsePgbenchLog("")).toEqual({});
  });

  it("formats the summary block exactly like the Bash script", () => {
    expect(
      formatSummary(baseConfig, { opendbInitRc: 0, opendbBenchRc: 0, pgInitRc: 0, pgBenchRc: 1 })
    ).toEqual([
      "",
      "================ Phase A summary ================",
      "Scale=1  Clients=1  Threads=1  Duration=20s  Mode=simple",
      "OpenDB init rc: 0",
      "OpenDB bench rc: 0",
      "PG     init rc: 0",
      "PG     bench rc: 1",
      "Logs in docs/bench"
    ]);
    expect(
      formatSummary({ ...baseConfig, skipPg: true }, { opendbInitRc: 1, opendbBenchRc: -1 })
    ).not.toContain("PG     init rc: skipped");
  });
});

function fakeDeps(runToLogRcs: number[], runCommandRc = 0) {
  const calls: { ranToLog: { spec: CommandSpec; logPath: string }[]; commands: CommandSpec[]; lines: string[]; removed: string[]; terminated: number } = {
    ranToLog: [],
    commands: [],
    lines: [],
    removed: [],
    terminated: 0
  };
  let rcIndex = 0;
  const deps: PgbenchRunnerDeps = {
    ensureDirs: async () => undefined,
    makeDataDir: async () => ".worktrees/.tmp-claude/pgbench-test",
    removeDir: async (path) => {
      calls.removed.push(path);
    },
    startOpenDb: () => ({
      pid: 777,
      terminate: async () => {
        calls.terminated += 1;
      }
    }),
    waitForTcp: async () => undefined,
    runToLog: async (spec, logPath) => {
      calls.ranToLog.push({ spec, logPath });
      const rc = runToLogRcs[rcIndex] ?? 0;
      rcIndex += 1;
      return rc;
    },
    runCommand: async (spec) => {
      calls.commands.push(spec);
      return runCommandRc;
    },
    waitForPgReady: async () => undefined,
    sleep: async () => undefined,
    now: () => new Date(2026, 4, 22),
    pid: () => 4242,
    log: (line) => {
      calls.lines.push(line);
    }
  };
  return { calls, deps };
}

describe("orchestration with pgbench mocked", () => {
  it("runs init and bench against both targets and prints the summary", async () => {
    const { calls, deps } = fakeDeps([0, 0, 0, 0]);
    const results = await runPgbenchRunner(baseConfig, deps);
    expect(results).toEqual({ opendbInitRc: 0, opendbBenchRc: 0, pgInitRc: 0, pgBenchRc: 0 });
    expect(calls.ranToLog.map((c) => c.logPath)).toEqual([
      "docs/bench/pgbench-2026-05-22-opendb-init.log",
      "docs/bench/pgbench-2026-05-22-opendb-c1.log",
      "docs/bench/pgbench-2026-05-22-pg-init.log",
      "docs/bench/pgbench-2026-05-22-pg-c1.log"
    ]);
    expect(calls.commands.map((c) => c.args.slice(0, 3))).toEqual([
      ["run", "-d", "--rm"],
      ["rm", "-f", "opendb-pgbench-pg-4242"]
    ]);
    expect(calls.terminated).toBe(1);
    expect(calls.lines).toContain("[opendb] pid=777 port=15432 ready");
    expect(calls.lines).toContain("================ Phase A summary ================");
    expect(calls.lines).toContain("PG     bench rc: 0");
  });

  it("skips the bench (rc -1) when opendb init fails and still cleans up", async () => {
    const { calls, deps } = fakeDeps([1, 0, 0], 0);
    const results = await runPgbenchRunner(baseConfig, deps);
    expect(results).toEqual({ opendbInitRc: 1, opendbBenchRc: -1, pgInitRc: 0, pgBenchRc: 0 });
    expect(calls.ranToLog).toHaveLength(3);
    expect(calls.lines).toContain("[opendb] init failed, skipping bench");
    expect(calls.removed).toContain(".worktrees/.tmp-claude/pgbench-test");
  });

  it("sets pg bench rc -1 and prints skipped values when SKIP_PG", async () => {
    const { calls, deps } = fakeDeps([0, 3]);
    const results = await runPgbenchRunner({ ...baseConfig, skipPg: true }, deps);
    expect(results).toEqual({ opendbInitRc: 0, opendbBenchRc: 3 });
    expect(calls.commands).toEqual([]);
    expect(calls.lines).not.toContain("PG     init rc: skipped");

    const pgFail = fakeDeps([0, 0, 1]);
    const failed = await runPgbenchRunner(baseConfig, pgFail.deps);
    expect(failed.pgBenchRc).toBe(-1);
  });

  it("fails when the PG container cannot start, after cleaning up opendb", async () => {
    const { calls, deps } = fakeDeps([0, 0], 1);
    await expect(runPgbenchRunner(baseConfig, deps)).rejects.toThrow("failed to start");
    expect(calls.terminated).toBeGreaterThan(0);
    expect(calls.commands.at(-1)?.args.slice(0, 2)).toEqual(["rm", "-f"]);
  });
});
