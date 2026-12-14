import { execFile } from "node:child_process";
import { join } from "node:path";
import { promisify } from "node:util";
import { expect, test } from "vitest";

import {
  buildOpenDbNode,
  formatExecError,
  formatUnknownError,
  launchOpenDbNode,
  repoRoot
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
