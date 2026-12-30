import { randomBytes } from "node:crypto";
import { realpathSync, renameSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { stopDetachedProcesses } from "./h6-process.mjs";

const repoRoot = realpathSync(resolve(dirname(fileURLToPath(import.meta.url)), "..", ".."));
const [runId, configuredRunDir] = process.argv.slice(2);

function publishFactory(runDir) {
  return async (result) => {
    const path = join(runDir, "stop.json");
    const temporary = join(runDir, `.${randomBytes(8).toString("hex")}.tmp`);
    writeFileSync(temporary, `${JSON.stringify(result, null, 2)}\n`, { mode: 0o600, flag: "wx" });
    renameSync(temporary, path);
  };
}

async function main() {
  if (!/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(runId ?? "") ||
      typeof configuredRunDir !== "string") {
    throw new Error("usage: h6-stop.mjs <dns-safe-run-id> <canonical-run-directory>");
  }
  const expectedRunDir = join(repoRoot, "tmp", "peer-tls-lab", "h6", runId);
  if (resolve(configuredRunDir) !== expectedRunDir || realpathSync(configuredRunDir) !== expectedRunDir) {
    throw new Error(`stop run directory must resolve exactly to ${expectedRunDir}`);
  }
  const result = await stopDetachedProcesses({
    runId,
    runDir: expectedRunDir,
    publish: publishFactory(expectedRunDir)
  });
  process.stdout.write(`${JSON.stringify({
    commandStatus: "completed",
    evidenceStatus: "not-applicable",
    pass: false,
    command: "stop",
    runId,
    runDir: expectedRunDir,
    result
  }, null, 2)}\n`);
}

main().catch((error) => {
  process.stderr.write(`${JSON.stringify({
    commandStatus: "failed",
    evidenceStatus: "not-applicable",
    pass: false,
    command: "stop",
    runId: runId ?? null,
    error: error instanceof Error ? error.message : String(error)
  }, null, 2)}\n`);
  process.exitCode = 1;
});
