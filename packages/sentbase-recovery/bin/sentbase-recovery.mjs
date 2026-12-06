#!/usr/bin/env node
// Entry point of `sentbase-recovery`. Registered as the `@sentropic/source` export, so `tsx` runs this file
// directly in the repo and a built `dist/` takes over for a packaged install.
import { main } from "../src/cli.js";
import { runCommand } from "../src/commands.js";

const result = await main(process.argv.slice(2), { run: runCommand });
if (result.stdout) process.stdout.write(result.stdout);
if (result.stderr) process.stderr.write(result.stderr);
process.exitCode = result.exitCode;
