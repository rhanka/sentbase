import { execFile, spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { expect, test } from "vitest";

import {
  buildOpenDbNode,
  formatExecError,
  formatUnknownError,
  launchOpenDbNode,
  repoRoot,
  reserveFreeLocalPorts
} from "./pgwire-fixtures.js";

const execFileAsync = promisify(execFile);
const tsxBin = join(repoRoot, "node_modules", ".bin", process.platform === "win32" ? "tsx.cmd" : "tsx");
const pgwireSmokePath = join(repoRoot, "tools", "pgwire-smoke.ts");

// The disposable login the fixture provisions and the smoke client matches:
// printable ASCII with boundary spaces and punctuation, kept exactly as given.
const SMOKE_USER = "opendb";
const SMOKE_PASSWORD = " smoke password! ";

test("opendb-node accepts typed primary-key schema over pgwire", async () => {
  const output = await runSqlSmokeParity();

  expect(output).toContain("pgwire smoke passed");
}, 180_000);

test("opendb-node refuses to start without a valid verifier file", async () => {
  await buildOpenDbNode();

  // No verifier setting at all, a path to a missing file, and a file whose
  // contents are not a verifier document: the shipping binary stops on the
  // load, before any listener binds, with the load named in its output.
  for (const { expected, name } of [
    { expected: "pgwire verifier file is required", name: "unset" },
    { expected: "open secret file", name: "missing" },
    { expected: "verifier file is not the documented JSON object", name: "invalid" }
  ]) {
    const output = await runNodeExpectingRefusal(name);
    expect(output, name).toContain("load pgwire verifier file");
    expect(output, name).toContain(expected);
  }
}, 180_000);

async function runSqlSmokeParity(): Promise<string> {
  await buildOpenDbNode();

  const fixture = await launchOpenDbNode({
    users: [{ password: Buffer.from(SMOKE_PASSWORD, "utf8"), user: SMOKE_USER }]
  });

  try {
    return await runPgwireSmoke(fixture.pgwirePort);
  } catch (error) {
    throw new Error(`${formatUnknownError(error)}\n\nopendb-node output:\n${fixture.outputText()}`);
  } finally {
    await fixture.stop();
  }
}

async function runPgwireSmoke(port: number): Promise<string> {
  try {
    const { stdout, stderr } = await execFileAsync(tsxBin, [pgwireSmokePath], {
      cwd: repoRoot,
      encoding: "utf8",
      env: {
        ...process.env,
        OPENDB_PGWIRE_HOST: "127.0.0.1",
        OPENDB_PGWIRE_PASSWORD: SMOKE_PASSWORD,
        OPENDB_PGWIRE_PORT: String(port),
        OPENDB_PGWIRE_USER: SMOKE_USER
      },
      maxBuffer: 1024 * 1024,
      timeout: 15_000
    });

    return [stdout, stderr].filter(Boolean).join("\n");
  } catch (error) {
    throw new Error(`pgwire smoke failed\n${formatExecError(error)}`);
  }
}

const nodeBin = join(
  repoRoot,
  "target",
  "debug",
  process.platform === "win32" ? "opendb-node.exe" : "opendb-node"
);

/** Spawns one node under a verifier setup that must refuse it at startup. */
async function runNodeExpectingRefusal(setup: string): Promise<string> {
  const [pgwirePort, healthPort, adminPort] = await reserveFreeLocalPorts(3);
  if (pgwirePort === undefined || healthPort === undefined || adminPort === undefined) {
    throw new Error("expected three reserved ports");
  }

  const root = mkdtempSync(join(tmpdir(), "opendb-pgwire-refusal-"));
  try {
    const verifierFile = join(root, "verifiers.json");
    if (setup === "invalid") {
      writeFileSync(verifierFile, "not a verifier document", {
        encoding: "utf8",
        flag: "wx",
        mode: 0o600
      });
    }

    const env = { ...process.env };
    for (const name of [
      "OPENDB_PGWIRE_TLS_CERT",
      "OPENDB_PGWIRE_TLS_KEY",
      "OPENDB_PGWIRE_TLS_MODE",
      "OPENDB_PGWIRE_VERIFIER_FILE"
    ]) {
      delete env[name];
    }

    return await spawnNodeExpectingExit(
      [
        "--node-id",
        "1",
        "--data-dir",
        join(root, "data"),
        "--pgwire-addr",
        `127.0.0.1:${pgwirePort}`,
        "--health-addr",
        `127.0.0.1:${healthPort}`,
        "--admin-addr",
        `127.0.0.1:${adminPort}`,
        ...(setup === "unset" ? [] : ["--pgwire-verifier-file", verifierFile])
      ],
      env
    );
  } finally {
    rmSync(root, { force: true, recursive: true });
  }
}

/** Runs one node binary and resolves with its bounded combined output when
 * the process exits nonzero, as a refused startup does. */
async function spawnNodeExpectingExit(
  args: readonly string[],
  env: NodeJS.ProcessEnv
): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = spawn(nodeBin, args, { cwd: repoRoot, env, stdio: ["ignore", "pipe", "pipe"] });
    let output = "";
    const capture = (chunk: string) => {
      output = `${output}${chunk}`.slice(-64 * 1024);
    };
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", capture);
    child.stderr.on("data", capture);
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`opendb-node did not refuse to start\n${output}`));
    }, 15_000);
    child.once("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.once("exit", (code, signal) => {
      clearTimeout(timer);
      if (code === 0 || code === null) {
        reject(
          new Error(
            `expected a refused start, got code=${String(code)} signal=${String(signal)}\n${output}`
          )
        );
      } else {
        resolve(output);
      }
    });
  });
}
