import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  buildOpenDbStartCommand,
  buildPgContainerName,
  buildPgContainerRemoveCommand,
  buildPgContainerStartCommand,
  buildPgIsReadyCommand,
  buildPgbenchBenchCommand,
  buildPgbenchInitCommand,
  defaultDeps,
  formatDateStamp,
  formatSummary,
  InterruptedError,
  parsePgbenchArgs,
  pgbenchLogPaths,
  runCommand,
  runPgbenchRunner,
  runToLog,
  signalExitCode,
  startOpenDbProcess,
  type CommandSpec,
  type InterruptSignal,
  type PgbenchRunnerConfig,
  type PgbenchRunnerDeps
} from "../../tools/pgbench-runner.js";
import type { PgwireRun } from "../../tools/pgwire-run.js";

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

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 20));

const testVerifier = "tmp/pgwire-runs/pgbench-abc/verifiers.json";
const testPassword = "c29tZS1kaXNwb3NhYmxlLXBhc3N3b3Jk";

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

  it("forwards the numeric env values the Bash script accepted", () => {
    const { config } = parsePgbenchArgs([], { CLIENTS: "01", DURATION: "20.5", SCALE: "010" });
    expect(config).toMatchObject({ clients: 1, duration: 20.5, scale: 10 });
    expect(buildPgbenchBenchCommand("opendb", config).args.slice(-8)).toEqual([
      "-c", "1", "-j", "1", "-T", "20.5", "-M", "simple"
    ]);
    expect(parsePgbenchArgs(["--duration", "20.5", "--scale", "010"], {}).config).toMatchObject({
      duration: 20.5,
      scale: 10
    });
  });

  it("lets CLI flags override env vars, in both space and equals forms", () => {
    const { config } = parsePgbenchArgs(
      ["--scale", "9", "--clients=16", "--mode", "extended", "--skip-pg"],
      { SCALE: "5", CLIENTS: "4", MODE: "prepared" }
    );
    expect(config).toMatchObject({ scale: 9, clients: 16, mode: "extended", skipPg: true });
  });

  it("honours every port and pgbench flag in both forms", () => {
    const { config } = parsePgbenchArgs(
      [
        "--opendb-port", "16432",
        "--pg-port=16433",
        "--threads", "3",
        "--duration=45",
        "--init-steps", "dtG",
        "--scale=7",
        "--clients", "5"
      ],
      {}
    );
    expect(config).toMatchObject({
      opendbPort: 16432,
      pgPort: 16433,
      threads: 3,
      duration: 45,
      initSteps: "dtG",
      scale: 7,
      clients: 5
    });
    expect(buildOpenDbStartCommand(config, "d", testVerifier).args).toContain("127.0.0.1:16435");
    expect(buildPgContainerStartCommand(config, "c1").args).toContain("16433:5432");
  });

  it("treats an empty inline value as a missing value, never as the next token", () => {
    expect(() => parsePgbenchArgs(["--mode=", "--clients", "4"], {})).toThrow(
      "--mode requires a value"
    );
    expect(() => parsePgbenchArgs(["--init-steps="], {})).toThrow("--init-steps requires a value");
    expect(() => parsePgbenchArgs(["--scale=", "4"], {})).toThrow("--scale requires a value");
  });

  it("reads --skip-pg=1|0|true|false and rejects any other inline value", () => {
    expect(parsePgbenchArgs(["--skip-pg"], {}).config.skipPg).toBe(true);
    expect(parsePgbenchArgs(["--skip-pg=1"], {}).config.skipPg).toBe(true);
    expect(parsePgbenchArgs(["--skip-pg=true"], {}).config.skipPg).toBe(true);
    expect(parsePgbenchArgs(["--skip-pg=0"], { SKIP_PG: "1" }).config.skipPg).toBe(false);
    expect(parsePgbenchArgs(["--skip-pg=false"], { SKIP_PG: "1" }).config.skipPg).toBe(false);
    expect(() => parsePgbenchArgs(["--skip-pg=yes"], {})).toThrow(
      "--skip-pg expects 1, 0, true or false"
    );
    expect(() => parsePgbenchArgs(["--skip-pg="], {})).toThrow(
      "--skip-pg expects 1, 0, true or false"
    );
  });

  it("reports --help without changing the config", () => {
    expect(parsePgbenchArgs(["--help"], {})).toEqual({ config: baseConfig, printHelp: true });
    expect(parsePgbenchArgs(["-h"], {}).printHelp).toBe(true);
  });

  it("rejects unknown flags, missing values and non-positive numbers", () => {
    expect(() => parsePgbenchArgs(["--bogus"], {})).toThrow("unknown argument: --bogus");
    expect(() => parsePgbenchArgs(["--scale"], {})).toThrow("--scale requires a value");
    expect(() => parsePgbenchArgs(["--opendb-port", "0"], {})).toThrow(
      "must be a positive integer"
    );
    expect(() => parsePgbenchArgs([], { PG_PORT: "15433.5" })).toThrow(
      "must be a positive integer"
    );
    expect(() => parsePgbenchArgs(["--scale", "0"], {})).toThrow("must be a positive number");
    expect(() => parsePgbenchArgs(["--clients", "abc"], {})).toThrow("must be a positive number");
    expect(() => parsePgbenchArgs([], { DURATION: "-1" })).toThrow("must be a positive number");
  });
});

describe("command construction", () => {
  it("builds the opendb-node start command with derived ports", () => {
    expect(
      buildOpenDbStartCommand(baseConfig, ".worktrees/.tmp-claude/pgbench-abc", testVerifier)
    ).toEqual({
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
        "127.0.0.1:15435",
        "--pgwire-verifier-file",
        testVerifier
      ]
    });
  });

  it("builds the opendb pgbench init command with the -I workaround, and the PG one without it", () => {
    expect(buildPgbenchInitCommand("opendb", baseConfig)).toEqual({
      command: "docker",
      args: [
        "run", "--rm", "--network", "host", "-e", "PGPASSWORD", "postgres:16-alpine", "pgbench",
        "-h", "127.0.0.1", "-p", "15432", "-U", "opendb", "-d", "postgres",
        "-i", "-I", "dtGvp", "-s", "1"
      ]
    });
    expect(buildPgbenchInitCommand("pg", baseConfig)).toEqual({
      command: "docker",
      args: [
        "run", "--rm", "--network", "host", "-e", "PGPASSWORD", "postgres:16-alpine", "pgbench",
        "-h", "127.0.0.1", "-p", "15433", "-U", "opendb", "-d", "postgres",
        "-i", "-s", "1"
      ]
    });
  });

  it("hands the password to pgbench as a child environment entry, never as an argument", () => {
    const init = buildPgbenchInitCommand("opendb", baseConfig, testPassword);
    const bench = buildPgbenchBenchCommand("opendb", baseConfig, testPassword);
    expect(init.env).toEqual({ PGPASSWORD: testPassword });
    expect(bench.env).toEqual({ PGPASSWORD: testPassword });
    // `-e PGPASSWORD` is a pass-through: docker copies the value from its own
    // environment, so the argv never carries the credential.
    expect(init.args).toContain("PGPASSWORD");
    expect(init.args.join(" ")).not.toContain(testPassword);
    expect(bench.args.join(" ")).not.toContain(testPassword);
    expect(buildPgbenchInitCommand("opendb", baseConfig).env).toBeUndefined();
  });

  it("keeps a value that contains spaces as one argv element", () => {
    const { config } = parsePgbenchArgs(["--mode=prepared mode", "--init-steps", "dt G"], {});
    expect(config.mode).toBe("prepared mode");
    expect(buildPgbenchBenchCommand("pg", config).args.slice(-2)).toEqual(["-M", "prepared mode"]);
    expect(buildPgbenchInitCommand("opendb", config).args.slice(-5)).toEqual([
      "-i", "-I", "dt G", "-s", "1"
    ]);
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

describe("summaries and signals", () => {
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

  it("maps SIGINT/SIGTERM to the shell exit codes", () => {
    expect(signalExitCode("SIGINT")).toBe(130);
    expect(signalExitCode("SIGTERM")).toBe(143);
  });

  it("registers and removes the SIGINT/SIGTERM listeners in defaultDeps", () => {
    const before = {
      sigint: process.listenerCount("SIGINT"),
      sigterm: process.listenerCount("SIGTERM")
    };
    const unregister = defaultDeps().onSignal(() => undefined);
    expect(process.listenerCount("SIGINT")).toBe(before.sigint + 1);
    expect(process.listenerCount("SIGTERM")).toBe(before.sigterm + 1);
    unregister();
    expect(process.listenerCount("SIGINT")).toBe(before.sigint);
    expect(process.listenerCount("SIGTERM")).toBe(before.sigterm);
  });
});

describe("command spawning", () => {
  it("returns rc 127 and records why when the command cannot be spawned", async () => {
    const dir = await mkdtemp(join(tmpdir(), "pgbench-runner-"));
    try {
      await expect(
        runToLog({ command: "pgbench-does-not-exist", args: ["-i"] }, join(dir, "init.log"))
      ).resolves.toBe(127);
      expect(await readFile(join(dir, "init.log"), "utf8")).toContain("pgbench-does-not-exist");
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("returns rc 127 for a plain command that cannot be spawned", async () => {
    await expect(
      runCommand({ command: "docker-does-not-exist", args: ["run"] }, {
        stdout: "ignore",
        stderr: "ignore"
      })
    ).resolves.toBe(127);
  });

  it("survives a missing opendb-node and terminates without hanging", async () => {
    const process_ = startOpenDbProcess(
      { command: "opendb-node-does-not-exist", args: [] },
      process.cwd()
    );
    expect(process_.pid).toBe(-1);
    await tick();
    await expect(process_.terminate()).resolves.toBeUndefined();
  });
});

function fakeDeps(runToLogRcs: number[], runCommandRc = 0) {
  const calls: {
    ranToLog: { spec: CommandSpec; logPath: string }[];
    commands: CommandSpec[];
    lines: string[];
    removed: string[];
    started: string[];
    credentialsCleaned: number;
    terminated: number;
    exits: number[];
  } = {
    ranToLog: [],
    commands: [],
    lines: [],
    removed: [],
    started: [],
    credentialsCleaned: 0,
    terminated: 0,
    exits: []
  };
  let rcIndex = 0;
  const signalHandlers: ((signal: InterruptSignal) => void)[] = [];
  const fakeRun: PgwireRun = {
    cleanup: () => {
      calls.credentialsCleaned += 1;
    },
    clientEnv: () => ({ OPENDB_PGWIRE_PASSWORD: testPassword, OPENDB_PGWIRE_USER: "opendb" }),
    childEnv: (base = process.env) => ({ ...base, PGPASSWORD: testPassword }),
    directory: "tmp/pgwire-runs/pgbench-test",
    nodeArgs: () => ["--pgwire-verifier-file", testVerifier],
    password: testPassword,
    passwordFile: "tmp/pgwire-runs/pgbench-test/password",
    user: "opendb",
    verifierFile: testVerifier
  };
  const deps: PgbenchRunnerDeps = {
    ensureDirs: async () => undefined,
    makeDataDir: async () => ".worktrees/.tmp-claude/pgbench-test",
    removeDir: async (path) => {
      calls.removed.push(path);
    },
    prepareCredentials: () => fakeRun,
    startOpenDb: (_config, _dataDir, verifierFile) => {
      calls.started.push(verifierFile);
      return {
        pid: 777,
        terminate: async () => {
          calls.terminated += 1;
        }
      };
    },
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
    },
    onSignal: (handler) => {
      signalHandlers.push(handler);
      return () => {
        const index = signalHandlers.indexOf(handler);
        if (index >= 0) {
          signalHandlers.splice(index, 1);
        }
      };
    },
    exit: (code) => {
      calls.exits.push(code);
    }
  };
  const fireSignal = (signal: InterruptSignal): void => {
    for (const handler of [...signalHandlers]) {
      handler(signal);
    }
  };
  return { calls, deps, fireSignal };
}

const summaryOf = (lines: string[]): string[] =>
  lines.slice(lines.indexOf("================ Phase A summary ================"));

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
    // The node gets the verifier of this run, and both opendb phases carry the
    // matching password as an environment entry rather than an argument.
    expect(calls.started).toEqual([testVerifier]);
    expect(calls.ranToLog.slice(0, 2).map((c) => c.spec.env)).toEqual([
      { PGPASSWORD: testPassword },
      { PGPASSWORD: testPassword }
    ]);
    expect(calls.credentialsCleaned).toBe(1);
    expect(summaryOf(calls.lines)).toContain("================ Phase A summary ================");
    expect(summaryOf(calls.lines)).toContain("PG     bench rc: 0");
    expect(calls.exits).toEqual([]);
  });

  it("skips the bench (rc -1) when opendb init fails and still cleans up", async () => {
    const { calls, deps } = fakeDeps([1, 0, 0], 0);
    const results = await runPgbenchRunner(baseConfig, deps);
    expect(results).toEqual({ opendbInitRc: 1, opendbBenchRc: -1, pgInitRc: 0, pgBenchRc: 0 });
    expect(calls.ranToLog).toHaveLength(3);
    expect(calls.lines).toContain("[opendb] init failed, skipping bench");
    expect(calls.removed).toContain(".worktrees/.tmp-claude/pgbench-test");
  });

  it("keeps the PG lines out of the summary when SKIP_PG", async () => {
    const { calls, deps } = fakeDeps([0, 3]);
    const results = await runPgbenchRunner({ ...baseConfig, skipPg: true }, deps);
    expect(results).toEqual({ opendbInitRc: 0, opendbBenchRc: 3 });
    expect(calls.commands).toEqual([]);
    const summary = summaryOf(calls.lines);
    expect(summary).toContain("OpenDB bench rc: 3");
    expect(summary.some((line) => line.startsWith("PG"))).toBe(false);
  });

  it("keeps the PG lines in the summary and sets pg bench rc -1 when the pg init fails", async () => {
    const { calls, deps } = fakeDeps([0, 0, 1]);
    const results = await runPgbenchRunner(baseConfig, deps);
    expect(results).toMatchObject({ pgInitRc: 1, pgBenchRc: -1 });
    const summary = summaryOf(calls.lines);
    expect(summary).toContain("PG     init rc: 1");
    expect(summary).toContain("PG     bench rc: -1");
  });

  it("prints the summary and returns when docker cannot be spawned (rc 127)", async () => {
    const { calls, deps } = fakeDeps([127, 127]);
    const results = await runPgbenchRunner({ ...baseConfig, skipPg: true }, deps);
    expect(results).toEqual({ opendbInitRc: 127, opendbBenchRc: -1 });
    expect(calls.lines).toContain("[opendb] init failed, skipping bench");
    expect(summaryOf(calls.lines)).toContain("OpenDB init rc: 127");
    expect(calls.exits).toEqual([]);
  });

  it("cleans the opendb child and data dir when the opendb phase throws", async () => {
    const { calls, deps } = fakeDeps([]);
    deps.runToLog = async () => {
      throw new Error("pgbench exploded");
    };
    await expect(runPgbenchRunner(baseConfig, deps)).rejects.toThrow("pgbench exploded");
    expect(calls.terminated).toBe(1);
    expect(calls.removed).toContain(".worktrees/.tmp-claude/pgbench-test");
    expect(calls.exits).toEqual([]);
  });

  it("cleans the opendb child and data dir on SIGINT, then exits 130", async () => {
    const { calls, deps, fireSignal } = fakeDeps([0, 0, 0, 0]);
    const inner = deps.runToLog;
    let fired = false;
    deps.runToLog = async (spec, logPath) => {
      if (!fired) {
        fired = true;
        fireSignal("SIGINT");
        await tick();
      }
      return inner(spec, logPath);
    };
    await expect(runPgbenchRunner(baseConfig, deps)).rejects.toBeInstanceOf(InterruptedError);
    expect(calls.terminated).toBe(1);
    expect(calls.removed).toContain(".worktrees/.tmp-claude/pgbench-test");
    expect(calls.exits).toEqual([130]);
  });

  it("removes the PG container on SIGTERM, then exits 143 once", async () => {
    const { calls, deps, fireSignal } = fakeDeps([0, 0, 0, 0]);
    deps.waitForPgReady = async () => {
      fireSignal("SIGTERM");
      fireSignal("SIGTERM");
      await tick();
    };
    const failed = runPgbenchRunner(baseConfig, deps);
    await expect(failed).rejects.toThrow("interrupted by SIGTERM");
    expect(calls.commands.map((c) => c.args.slice(0, 3))).toContainEqual([
      "rm",
      "-f",
      "opendb-pgbench-pg-4242"
    ]);
    expect(calls.exits).toEqual([143]);
  });

  it("removes the PG container when the PG phase throws", async () => {
    const { calls, deps } = fakeDeps([0, 0, 0]);
    const inner = deps.runToLog;
    let seen = 0;
    deps.runToLog = async (spec, logPath) => {
      seen += 1;
      if (seen === 3) {
        throw new Error("pgbench init exploded");
      }
      return inner(spec, logPath);
    };
    await expect(runPgbenchRunner(baseConfig, deps)).rejects.toThrow("pgbench init exploded");
    expect(calls.commands.map((c) => c.args.slice(0, 3))).toContainEqual([
      "rm",
      "-f",
      "opendb-pgbench-pg-4242"
    ]);
    expect(calls.exits).toEqual([]);
  });

  it("unregisters its signal handlers once the run is over", async () => {
    const { calls, deps, fireSignal } = fakeDeps([0, 0, 0, 0]);
    await runPgbenchRunner(baseConfig, deps);
    fireSignal("SIGINT");
    await tick();
    expect(calls.exits).toEqual([]);
  });

  it("fails when the PG container cannot start, after cleaning up opendb", async () => {
    const { calls, deps } = fakeDeps([0, 0], 1);
    await expect(runPgbenchRunner(baseConfig, deps)).rejects.toThrow("failed to start");
    expect(calls.terminated).toBeGreaterThan(0);
    expect(calls.commands.at(-1)?.args.slice(0, 2)).toEqual(["rm", "-f"]);
  });
});
