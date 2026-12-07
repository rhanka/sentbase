/**
 * Command-line surface of design §8: parsing and dispatch only. Each command's behaviour lives in its own
 * module, so the argv contract is testable without a container, a bucket or a key.
 */

export interface Invocation {
  command: string[];
  options: {
    config?: string;
    intoConfig?: string;
    targetTime?: string;
    allowEarlier?: boolean;
    keyEnv?: string[];
    deep?: boolean;
    apply?: boolean;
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
};

const FLAGS: Record<string, keyof Invocation["options"]> = {
  "--allow-earlier": "allowEarlier",
  "--deep": "deep",
  "--apply": "apply",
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
  const options: Invocation["options"] = { apply: false, deep: false, allowEarlier: false };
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
    "Stage A scope: library + wired offline/control-plane CLI commands (no lab start, no R1/R2 receipts).",
    "Commands marked [deferred to stage B] refuse live execution fail-closed in this build.",
    "",
    "  doctor            --config <file>                       preconditions of the runner",
    "  config render     --config <file>                       settings and objects, applied by the tenant",
    "  keygen            --out <file>                          X25519 pair, kid and register line",
    "  init              --config <file>                       write the prefix fence",
    "  verify            --config <file> [--deep] [--key-env NAME ...]",
    "  replicate         --config <file> --from <target> --to <target>",
    "  prune             --config <file> [--apply]",
    "  receipt check     --file <receipt.json>",
    "  archive run       --config <file>                       [deferred to stage B] WAL archiver loop",
    "  archive once      --config <file>                       [deferred to stage B] one archiver pass",
    "  backup run        --config <file>                       [deferred to stage B] base backup and its record",
    "  restore           --config <file> --into-config <file> --target-time <RFC3339|latest>",
    "                    [--key-env NAME ...] [--allow-earlier] [deferred to stage B]",
    "",
  ].join("\n");
}

/** A usage error exits 64; a command that cannot proceed exits 3, like `verify`. */
export async function main(argv: readonly string[], cli: Cli): Promise<CliResult> {
  try {
    const invocation = parseArgs(argv);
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
