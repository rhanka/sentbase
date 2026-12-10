#!/usr/bin/env node
// Entry point of `sentbase-recovery` for packaged installs (`files: ["dist", "bin"]`).
import { main } from "../dist/cli.js";
import { makeRunCommand } from "../dist/commands.js";
import { parseMode } from "../dist/binding.js";

// The binary mode is read here, once, from the argv and the environment (`--lab`, SENTBASE_RECOVERY_MODE): the
// image runs in `image` mode, and only an explicit `lab` selects the mode that honours config pins. A mode the
// process does not know refuses the run instead of quietly choosing the weaker contract.
const argv = process.argv.slice(2);
const result = await main(argv, { run: makeRunCommand({ mode: parseMode(argv, process.env) }) });
if (result.stdout) process.stdout.write(result.stdout);
if (result.stderr) process.stderr.write(result.stderr);
process.exitCode = result.exitCode;
