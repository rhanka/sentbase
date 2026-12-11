/**
 * Command-line surface of design §8: parsing and dispatch only. Each command's behaviour lives in its own
 * module, so the argv contract is testable without a container, a bucket or a key.
 */
import { parseMode } from "./binding.js";

export interface Invocation {
  command: string[];
  options: {
    config?: string;
    intoConfig?: string;
    targetTime?: string;
    allowEarlier?: boolean;
    replayTimeoutMinutes?: number;
    keyEnv?: string[];
    deep?: boolean;
    apply?: boolean;
    /** Selects `lab` binary mode (see `parseMode`); refused under the runner image production marker. */
    lab?: boolean;
    out?: string;
    file?: string;
    from?: string;
    to?: string;
  };
}

export interface CliResult {
  exitCode: number;
  stdout: string;
  stderr: string;
}

export interface Cli {
  run(invocation: Invocation): Promise<{ exitCode: number; stdout: string }>;
}

export class UsageError extends Error {}

const TWO_WORD = ["archive run", "archive once", "config render", "backup run", "receipt check", "keygen?"];
const PLAIN = ["doctor", "init", "verify", "restore", "replicate", "prune", "keygen"];

const VALUE_OPTIONS: Record<string, keyof Invocation["options"]> = {
  "--config": "config",
  "--into-config": "intoConfig",
  "--target-time": "targetTime",
  "--key-env": "keyEnv",
  "--out": "out",
  "--file": "file",
  "--from": "from",
  "--to": "to",
  "--replay-timeout-minutes": "replayTimeoutMinutes",
};

const FLAGS: Record<string, keyof Invocation["options"]> = {
  "--allow-earlier": "allowEarlier",
  "--deep": "deep",
  "--apply": "apply",
  "--lab": "lab",
};

function knownCommand(words: string[]): string[] | null {
  const joined = words.join(" ");
  for (const candidate of TWO_WORD) {
    if (candidate !== "keygen?" && joined === candidate) return words.slice(0, words.length);
  }
  if (PLAIN.includes(words[0] ?? "")) return [words[0]!];
  return null;
}

export function parseArgs(argv: readonly string[]): Invocation {
  const words: string[] = [];
  // Prune is dry-run unless asked otherwise and verify is shallow unless asked otherwise: both defaults are
  // explicit so no caller has to distinguish "absent" from "false".
  const options: Invocation["options"] = { apply: false, deep: false, allowEarlier: false, lab: false };
  let index = 0;
  while (index < argv.length && !argv[index]!.startsWith("--")) {
    words.push(argv[index]!);
    index++;
  }
  const command = knownCommand(words);
  if (!command || command.length !== words.length) {
    throw new UsageError(`unknown command: ${words.join(" ") || "(none)"}`);
  }
  while (index < argv.length) {
    const arg = argv[index]!;
    const valueKey = VALUE_OPTIONS[arg];
    if (valueKey) {
      const value = argv[index + 1];
      if (value === undefined || value.startsWith("--")) throw new UsageError(`${arg} needs a value`);
      if (valueKey === "keyEnv") options.keyEnv = [...(options.keyEnv ?? []), value];
      else (options as Record<string, unknown>)[valueKey] = value;
      index += 2;
      continue;
    }
    const flagKey = FLAGS[arg];
    if (flagKey) {
      (options as Record<string, unknown>)[flagKey] = true;
      index++;
      continue;
    }
    throw new UsageError(`unknown option: ${arg}`);
  }
  return { command, options };
}

export function usage(): string {
  return [
    "sentbase-recovery <command> [options]",
    "",
    "  doctor            --config <file> [--lab]               preconditions of the runner",
    "  config render     --config <file>                       settings and objects, applied by the tenant",
    "  keygen            --out <file>                          X25519 pair, kid and register line",
    "  init              --config <file>                       write the prefix fence",
    "  archive run       --config <file>                       WAL archiver loop",
    "  archive once      --config <file>                       one archiver pass",
    "  backup run        --config <file>                       base backup and its record",
    "  verify            --config <file> [--deep] [--key-env NAME ...]",
    "  restore           --config <file> --into-config <file> --target-time <RFC3339|latest>",
    "                    [--key-env NAME ...] [--allow-earlier] [--replay-timeout-minutes N]",
    "  replicate         --config <file> --from <target> --to <target>",
    "  prune             --config <file> [--apply]",
    "  receipt check     --file <receipt.json>",
    "",
    "  --lab selects lab binary mode on any command (or set SENTBASE_RECOVERY_MODE=lab); refused in the",
    "  sentbase recovery runner image, whose baked production marker fixes image mode.",
    "",
  ].join("\n");
}

/** A usage error exits 64; a command that cannot proceed exits 3, like `verify`. */
export async function main(argv: readonly string[], cli: Cli): Promise<CliResult> {
  try {
    const invocation = parseArgs(argv);
    // The documented `--lab` selection is judged here, by the same `parseMode` the packaged entry point and
    // `makeRunCommand` use: a flag contradicting `SENTBASE_RECOVERY_MODE=image`, and any `lab` selection under
    // the runner image production marker, refuse before a command runs rather than parsing as a silent downgrade.
    if (invocation.options.lab) parseMode(argv, process.env);
    const result = await cli.run(invocation);
    return { exitCode: result.exitCode, stdout: result.stdout, stderr: "" };
  } catch (error) {
    if (error instanceof UsageError) {
      return { exitCode: 64, stdout: "", stderr: `${error.message}\n\n${usage()}` };
    }
    const message = error instanceof Error ? error.message : String(error);
    return { exitCode: 3, stdout: "", stderr: message.endsWith("\n") ? message : `${message}\n` };
  }
}
