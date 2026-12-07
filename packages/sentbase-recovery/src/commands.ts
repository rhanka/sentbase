import { readFileSync } from "node:fs";
import { parseConfig, type RecoveryConfig } from "./config.js";
import { keygen } from "./keygen.js";
import { renderAll } from "./render.js";
import { rtoMinutes, checkReceipt, type Receipt } from "./receipt.js";
import type { Cli, CliResult, Invocation } from "./cli.js";

/**
 * The commands of design §8, wired for the real world: they read a configuration file and print JSON or text
 * the operator (or a lab scenario) consumes. The transport- and bucket-backed commands are supplied by the
 * caller, so this module stays free of docker, kubectl and s5cmd.
 */

export interface Sources {
  /** One credential role per call; the role a command may read is fixed by the command itself. */
  objectSources?: Record<string, { get(key: string): Promise<Buffer>; ls(prefix: string): Promise<{ key: string; size: number; lastModified: string }[]> }>;
  doctor?: (config: RecoveryConfig) => Promise<CliResult>;
  verify?: (invocation: Invocation, config: RecoveryConfig) => Promise<CliResult>;
  init?: (config: RecoveryConfig) => Promise<CliResult>;
  archive?: (once: boolean, config: RecoveryConfig) => Promise<CliResult>;
  backup?: (config: RecoveryConfig) => Promise<CliResult>;
  restore?: (invocation: Invocation, config: RecoveryConfig) => Promise<CliResult>;
  replicate?: (invocation: Invocation, config: RecoveryConfig) => Promise<CliResult>;
  prune?: (invocation: Invocation, config: RecoveryConfig) => Promise<CliResult>;
}

function loadConfig(path: string | undefined): RecoveryConfig {
  if (!path) throw new Error("--config is required");
  const raw = JSON.parse(readFileSync(path, "utf8")) as unknown;
  return parseConfig(raw);
}

function json(value: unknown): CliResult {
  return { exitCode: 0, stdout: JSON.stringify(value, null, 2) + "\n", stderr: "" };
}

function needed(value: string | undefined, name: string): string {
  if (!value) throw new Error(`${name} is required`);
  return value;
}

export function makeRunCommand(sources: Sources = {}): Cli["run"] {
  return async (invocation: Invocation): Promise<{ exitCode: number; stdout: string }> => {
    const command = invocation.command.join(" ");
    switch (command) {
      case "keygen": {
        const out = needed(invocation.options.out, "--out");
        const result = keygen({ out, now: new Date().toISOString() });
        return { exitCode: 0, stdout: JSON.stringify(result, null, 2) + "\n" };
      }
      case "receipt check": {
        const file = needed(invocation.options.file, "--file");
        // Parsed as `unknown` on purpose: the receipt is the thing under test, so its own `thresholds` may
        // never supply the threshold it is checked against, and a missing field must be a finding, not a crash.
        const receipt = JSON.parse(readFileSync(file, "utf8")) as Receipt;
        const profile = (receipt as { profile?: unknown }).profile;
        const expectedRto =
          profile === "geo" || profile === "standard" ? rtoMinutes(profile) : 0;
        const result = checkReceipt(receipt, {
          rtoMinutes: expectedRto,
          requireInstant: (receipt as { targetTime?: unknown }).targetTime !== "latest",
        });
        return {
          exitCode: result.pass ? 0 : 3,
          stdout: JSON.stringify({ ...result, schema: receipt.schema }, null, 2) + "\n",
        };
      }
      case "config render": {
        const config = loadConfig(invocation.options.config);
        return { exitCode: 0, stdout: renderAll(config) };
      }
      case "doctor": {
        const config = loadConfig(invocation.options.config);
        if (!sources.doctor) throw new Error("doctor needs a live source; none was configured");
        return sources.doctor(config);
      }
      case "init": {
        const config = loadConfig(invocation.options.config);
        if (!sources.init) throw new Error("init needs a live source; none was configured");
        return sources.init(config);
      }
      case "archive once":
      case "archive run": {
        const config = loadConfig(invocation.options.config);
        if (!sources.archive) throw new Error("archive needs a live source; none was configured");
        return sources.archive(command === "archive once", config);
      }
      case "backup run": {
        const config = loadConfig(invocation.options.config);
        if (!sources.backup) throw new Error("backup needs a live source; none was configured");
        return sources.backup(config);
      }
      case "verify": {
        const config = loadConfig(invocation.options.config);
        if (!sources.verify) throw new Error("verify needs a live source; none was configured");
        return sources.verify(invocation, config);
      }
      case "restore": {
        const config = loadConfig(invocation.options.config);
        needed(invocation.options.intoConfig, "--into-config");
        if (!sources.restore) throw new Error("restore needs a live source; none was configured");
        return sources.restore(invocation, config);
      }
      case "replicate": {
        const config = loadConfig(invocation.options.config);
        if (!sources.replicate) throw new Error("replicate needs a live source; none was configured");
        return sources.replicate(invocation, config);
      }
      case "prune": {
        const config = loadConfig(invocation.options.config);
        if (!sources.prune) throw new Error("prune needs a live source; none was configured");
        return sources.prune(invocation, config);
      }
      default:
        throw new Error(`unknown command: ${command}`);
    }
  };
}

/** The default command set: the commands that need no container, a bucket or a key. */
export const runCommand = makeRunCommand();
