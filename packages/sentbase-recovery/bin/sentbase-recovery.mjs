#!/usr/bin/env node
// Entry point of `sentbase-recovery` for packaged installs (`files: ["dist", "bin"]`).
import { main } from "../dist/cli.js";
import { runCommand } from "../dist/commands.js";

const result = await main(process.argv.slice(2), { run: runCommand });
if (result.stdout) process.stdout.write(result.stdout);
if (result.stderr) process.stderr.write(result.stderr);
process.exitCode = result.exitCode;
