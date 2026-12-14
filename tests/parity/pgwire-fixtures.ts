import { execFile, spawn, type ChildProcessByStdio } from "node:child_process";
import { chmodSync, copyFileSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import net from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import type { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import { generateVerifierFile, type ProvisionedUser } from "../../tools/pgwire-verifier.js";

// Bounded launch and provisioning helpers for pgwire parity fixtures. One
// launch reserves isolated pgwire, health and admin ports, keeps the data
// directory, the verifier file and the TLS pair under one private temporary
// root, waits for the health and pgwire listeners under a fixed deadline, and
// stops the child and removes the root on request. Captured node output stays
// bounded so a failing fixture reports the tail of the log instead of all of it.

const execFileAsync = promisify(execFile);
export const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const nodeBin = join(repoRoot, "target", "debug", process.platform === "win32" ? "opendb-node.exe" : "opendb-node");
// The committed disposable CA, leaf and key every TLS fixture stages from.
const tlsFixtures = join(repoRoot, "tests", "parity", "fixtures", "pgwire");
const pollIntervalMs = 100;
const readinessTimeoutMs = 10_000;
const childExitTimeoutMs = 2_000;
const maxCapturedOutputLength = 64 * 1024;

/** One running fixture node and the ports and files it was launched with. */
export type LaunchedNode = {
  adminPort: number;
  healthPort: number;
  outputText: () => string;
  pgwirePort: number;
  stop: () => Promise<void>;
  verifierFile?: string;
};

/** Launch settings: provisioned logins for the verifier file, plus raw args. */
export type LaunchOptions = {
  extraArgs?: readonly string[];
  /** Common iteration count for `users`; the generator's default otherwise. */
  iterations?: number;
  /** Presents the committed fixture pair, in the given policy (default allow). */
  tls?: { readonly mode?: "allow" | "require" };
  users?: readonly ProvisionedUser[];
  /** A verifier document written verbatim, for files the generator refuses. */
  verifierText?: string;
};

/** Builds the debug node binary the fixtures spawn. */
export async function buildOpenDbNode(): Promise<void> {
  try {
    await execFileAsync("cargo", ["build", "-p", "opendb-node"], {
      cwd: repoRoot,
      encoding: "utf8",
      maxBuffer: 20 * 1024 * 1024,
      timeout: 120_000
    });
  } catch (error) {
    throw new Error(`cargo build -p opendb-node failed\n${formatExecError(error)}`);
  }
}

/**
 * Writes one verifier document for the given logins, at a fresh owner-only
 * path inside an existing private directory, and returns that path. The
 * generator validates every password and the common count before a byte is
 * written, so the file a node loads is a file the loader accepts.
 */
export function provisionVerifierFile(
  directory: string,
  users: readonly ProvisionedUser[],
  iterations?: number
): string {
  const verifierFile = join(directory, "verifiers.json");
  writeFileSync(verifierFile, generateVerifierFile(users, iterations), {
    encoding: "utf8",
    flag: "wx",
    mode: 0o600
  });
  return verifierFile;
}

/** The three loopback ports one launch binds. */
type LaunchPorts = { admin: number; health: number; pgwire: number };

/** The files one launch staged inside its private root. */
type StagedLaunch = {
  dataDir: string;
  tls?: { certificate: string; key: string; mode: string };
  verifierFile?: string;
};

/**
 * Stages everything one launch hands the node under its private root: the
 * verifier document its logins derive, or the verbatim document a refusal
 * test needs, then the committed TLS pair as owner-only copies.
 */
function stageLaunch(options: LaunchOptions, root: string): StagedLaunch {
  const staged: StagedLaunch = { dataDir: join(root, "data") };
  if (options.verifierText !== undefined) {
    staged.verifierFile = join(root, "verifiers.json");
    writeFileSync(staged.verifierFile, options.verifierText, {
      encoding: "utf8",
      flag: "wx",
      mode: 0o600
    });
  } else if (options.users !== undefined) {
    staged.verifierFile = provisionVerifierFile(root, options.users, options.iterations);
  }
  if (options.tls !== undefined) {
    staged.tls = {
      certificate: stageTlsFile(root, "server-cert.pem"),
      key: stageTlsFile(root, "server-key.pem"),
      mode: options.tls.mode ?? "allow"
    };
  }
  return staged;
}

/**
 * Copies one committed fixture into the private root as an owner-only file: a
 * checkout does not preserve the key's mode, and the loader reads nothing
 * wider.
 */
function stageTlsFile(root: string, name: string): string {
  const target = join(root, name);
  copyFileSync(join(tlsFixtures, name), target);
  chmodSync(target, 0o600);
  return target;
}

/** The node command line for one launch, its staged files already in place. */
function launchArguments(
  options: LaunchOptions,
  staged: StagedLaunch,
  ports: LaunchPorts
): string[] {
  return [
    "--node-id",
    "1",
    "--data-dir",
    staged.dataDir,
    "--pgwire-addr",
    `127.0.0.1:${ports.pgwire}`,
    "--health-addr",
    `127.0.0.1:${ports.health}`,
    "--admin-addr",
    `127.0.0.1:${ports.admin}`,
    ...(staged.verifierFile !== undefined ? ["--pgwire-verifier-file", staged.verifierFile] : []),
    ...(staged.tls !== undefined
      ? [
          "--pgwire-tls-cert",
          staged.tls.certificate,
          "--pgwire-tls-key",
          staged.tls.key,
          "--pgwire-tls-mode",
          staged.tls.mode
        ]
      : []),
    ...(options.extraArgs ?? [])
  ];
}

/** Reserves the three loopback ports one launch binds. */
async function reservePorts(): Promise<LaunchPorts> {
  const [pgwire, health, admin] = await reserveFreeLocalPorts(3);
  if (pgwire === undefined || health === undefined || admin === undefined) {
    throw new Error("expected three reserved ports");
  }
  return { admin, health, pgwire };
}

/**
 * Launches one node on reserved loopback ports with its data directory under
 * a fresh private root. When logins, a verifier document or the TLS pair are
 * requested, they are staged in that root and passed to the node. A launch
 * that never becomes ready stops the child, removes the root and fails with
 * the node's captured output attached.
 */
export async function launchOpenDbNode(options: LaunchOptions = {}): Promise<LaunchedNode> {
  const ports = await reservePorts();
  const root = mkdtempSync(join(tmpdir(), "opendb-pgwire-fixture-"));
  const staged = stageLaunch(options, root);
  const child = spawn(nodeBin, launchArguments(options, staged, ports), {
    cwd: repoRoot,
    env: { ...process.env, RUST_LOG: process.env.RUST_LOG ?? "info" },
    stdio: ["ignore", "pipe", "pipe"]
  });
  const nodeOutput = captureOutput(child);
  const nodeExit = trackExit(child);

  try {
    await waitForReady("health endpoint", () => requestHealth(ports.health), nodeExit, nodeOutput);
    await waitForReady("pgwire listener", () => requestTcp(ports.pgwire), nodeExit, nodeOutput);
  } catch (error) {
    await stopChild(child, nodeExit);
    rmSync(root, { force: true, recursive: true });
    throw new Error(`${formatUnknownError(error)}\n\nopendb-node output:\n${nodeOutput.text()}`);
  }

  return {
    adminPort: ports.admin,
    healthPort: ports.health,
    outputText: () => nodeOutput.text(),
    pgwirePort: ports.pgwire,
    stop: async () => {
      await stopChild(child, nodeExit);
      rmSync(root, { force: true, recursive: true });
    },
    verifierFile: staged.verifierFile
  };
}

/**
 * Launches one node that must refuse to start and returns its bounded output.
 * The same staged root and command line as a normal launch, so the refusal is
 * the one a shipped invocation hits, and a node that stays up or exits
 * successfully fails the fixture.
 */
export async function launchRefusedNode(options: LaunchOptions = {}): Promise<string> {
  const ports = await reservePorts();
  const root = mkdtempSync(join(tmpdir(), "opendb-pgwire-refused-"));

  try {
    const staged = stageLaunch(options, root);
    const child = spawn(nodeBin, launchArguments(options, staged, ports), {
      cwd: repoRoot,
      env: { ...process.env },
      stdio: ["ignore", "pipe", "pipe"]
    });
    const nodeOutput = captureOutput(child);
    const nodeExit = trackExit(child);

    if (!(await waitForExit(nodeExit.promise, readinessTimeoutMs))) {
      await stopChild(child, nodeExit);
      throw new Error(`opendb-node kept running\n\nopendb-node output:\n${nodeOutput.text()}`);
    }
    const exit = nodeExit.result;
    if (exit === undefined || exit.code === 0) {
      throw new Error(
        `expected a refused start, got ${exit === undefined ? "no exit" : "code 0"}` +
          `\n\nopendb-node output:\n${nodeOutput.text()}`
      );
    }
    return nodeOutput.text();
  } finally {
    rmSync(root, { force: true, recursive: true });
  }
}

/** Reserves ephemeral loopback ports, released before the caller binds them. */
export async function reserveFreeLocalPorts(count: number): Promise<number[]> {
  const servers: net.Server[] = [];

  try {
    for (let index = 0; index < count; index += 1) {
      const server = net.createServer();
      await listenOnEphemeralLocalPort(server);
      servers.push(server);
    }

    return servers.map((server) => {
      const address = server.address();
      if (address === null || typeof address === "string") {
        throw new Error(`unexpected server address ${String(address)}`);
      }
      return address.port;
    });
  } finally {
    await Promise.all(servers.map(closeServer));
  }
}

function listenOnEphemeralLocalPort(server: net.Server): Promise<void> {
  return new Promise((resolve, reject) => {
    const cleanup = () => {
      server.off("error", onError);
      server.off("listening", onListening);
    };
    const onError = (error: Error) => {
      cleanup();
      reject(error);
    };
    const onListening = () => {
      cleanup();
      resolve();
    };

    server.once("error", onError);
    server.once("listening", onListening);
    server.listen(0, "127.0.0.1");
  });
}

function closeServer(server: net.Server): Promise<void> {
  return new Promise((resolve, reject) => {
    server.close((error) => {
      if (error === undefined) {
        resolve();
      } else {
        reject(error);
      }
    });
  });
}

async function waitForReady(
  name: string,
  probe: () => Promise<void>,
  nodeExit: ExitTracker,
  nodeOutput: CapturedOutput
): Promise<void> {
  const deadline = Date.now() + readinessTimeoutMs;
  let lastError: unknown;

  while (Date.now() < deadline) {
    if (nodeExit.result !== undefined) {
      throw new Error(`opendb-node exited before ${name} was ready: ${formatExit(nodeExit.result)}`);
    }

    try {
      await probe();
      return;
    } catch (error) {
      lastError = error;
    }

    await delay(pollIntervalMs);
  }

  throw new Error(
    `timed out waiting for ${name}: ${formatUnknownError(lastError)}\n\nlatest opendb-node output:\n${nodeOutput.text()}`
  );
}

function requestHealth(port: number): Promise<void> {
  return new Promise((resolve, reject) => {
    const request = http.request(
      {
        host: "127.0.0.1",
        method: "GET",
        path: "/healthz",
        port,
        timeout: 500
      },
      (response) => {
        const chunks: Buffer[] = [];

        response.on("data", (chunk: Buffer) => {
          chunks.push(chunk);
        });
        response.on("end", () => {
          const body = Buffer.concat(chunks).toString("utf8");
          if (response.statusCode === 200 && body === "ok\n") {
            resolve();
            return;
          }
          reject(new Error(`health returned ${response.statusCode ?? "unknown"} with body ${JSON.stringify(body)}`));
        });
      }
    );

    request.on("timeout", () => {
      request.destroy(new Error(`health request timed out on port ${port}`));
    });
    request.on("error", reject);
    request.end();
  });
}

function requestTcp(port: number): Promise<void> {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ host: "127.0.0.1", port });
    const cleanup = () => {
      socket.off("connect", onConnect);
      socket.off("error", onError);
      socket.off("timeout", onTimeout);
    };
    const onConnect = () => {
      cleanup();
      socket.end();
      resolve();
    };
    const onError = (error: Error) => {
      cleanup();
      reject(error);
    };
    const onTimeout = () => {
      cleanup();
      socket.destroy();
      reject(new Error(`tcp connection timed out on port ${port}`));
    };

    socket.setTimeout(500);
    socket.once("connect", onConnect);
    socket.once("error", onError);
    socket.once("timeout", onTimeout);
  });
}

function captureOutput(child: OpenDbNodeProcess): CapturedOutput {
  let stdout = "";
  let stderr = "";

  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk: string) => {
    stdout = appendCapturedOutput(stdout, chunk);
  });
  child.stderr.on("data", (chunk: string) => {
    stderr = appendCapturedOutput(stderr, chunk);
  });

  return {
    text: () => [section("stdout", stdout), section("stderr", stderr)].filter(Boolean).join("\n")
  };
}

function appendCapturedOutput(current: string, chunk: string): string {
  return (current + chunk).slice(-maxCapturedOutputLength);
}

function section(name: string, value: string): string {
  return value.length > 0 ? `${name}:\n${value}` : "";
}

function trackExit(child: OpenDbNodeProcess): ExitTracker {
  let result: ProcessExit | undefined;
  const promise = new Promise<ProcessExit>((resolve) => {
    child.once("exit", (code, signal) => {
      result = { code, signal };
      resolve(result);
    });
    child.once("error", (error) => {
      result = { code: null, error, signal: null };
      resolve(result);
    });
  });

  return {
    get result() {
      return result;
    },
    promise
  };
}

async function stopChild(child: OpenDbNodeProcess, exit: ExitTracker): Promise<void> {
  if (exit.result !== undefined) {
    return;
  }

  child.kill("SIGTERM");
  if (await waitForExit(exit.promise, childExitTimeoutMs)) {
    return;
  }

  child.kill("SIGKILL");
  await waitForExit(exit.promise, childExitTimeoutMs);
}

async function waitForExit(promise: Promise<ProcessExit>, timeoutMs: number): Promise<boolean> {
  const result = await Promise.race([promise, delay(timeoutMs).then(() => undefined)]);
  return result !== undefined;
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

/** Formats a failed child-process run with its captured streams. */
export function formatExecError(error: unknown): string {
  const execError = error as {
    code?: unknown;
    message?: string;
    signal?: unknown;
    stderr?: unknown;
    stdout?: unknown;
  };

  return [
    execError.message ?? String(error),
    execError.code !== undefined ? `exit code: ${String(execError.code)}` : "",
    execError.signal !== undefined ? `signal: ${String(execError.signal)}` : "",
    section("stdout", outputText(execError.stdout)),
    section("stderr", outputText(execError.stderr))
  ]
    .filter(Boolean)
    .join("\n");
}

/** Formats any thrown value as its stack when it has one. */
export function formatUnknownError(error: unknown): string {
  return error instanceof Error ? error.stack ?? error.message : String(error);
}

function outputText(value: unknown): string {
  if (typeof value === "string") {
    return value;
  }
  if (Buffer.isBuffer(value)) {
    return value.toString("utf8");
  }
  return "";
}

function formatExit(exit: ProcessExit): string {
  const details = [`code=${String(exit.code)}`, `signal=${String(exit.signal)}`];
  if (exit.error !== undefined) {
    details.push(`error=${exit.error.message}`);
  }
  return details.join(" ");
}

type CapturedOutput = {
  text: () => string;
};

type OpenDbNodeProcess = ChildProcessByStdio<null, Readable, Readable>;

type ProcessExit = {
  code: number | null;
  error?: Error;
  signal: NodeJS.Signals | null;
};

type ExitTracker = {
  readonly promise: Promise<ProcessExit>;
  readonly result: ProcessExit | undefined;
};
