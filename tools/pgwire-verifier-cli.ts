import { randomBytes } from "node:crypto";
import { closeSync, fsyncSync, linkSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { basename, dirname, join } from "node:path";

import {
  ITERATIONS_DIAGNOSTIC,
  MIN_ITERATIONS,
  type ProvisionedUser,
  generateVerifierFile,
  validatePassword
} from "./pgwire-verifier.js";

// The operator entry point of the verifier generator: one JSON array of
// `{user, password_b64}` on private stdin, one verifier document on a fresh
// owner-only path. The output path arrives as `VERIFIER_OUT` and the common
// count as `VERIFIER_ITERATIONS`, so a password, a proof or a derived record
// never appears in the arguments of the command, and nothing derived is
// printed. A refusal writes one fixed diagnostic to stderr and exits non-zero
// without leaving a partial file behind.

/** The fixed diagnostic for a call without an output path. */
const OUTPUT_MISSING = "pgwire-verifier requires VERIFIER_OUT";
/** The fixed diagnostic for input that is not one array of login records. */
const INPUT_DIAGNOSTIC = "verifier input must be a JSON array of user and password_b64 records";
/** The fixed diagnostic for a path that is already taken. */
const EXCLUSIVE_DIAGNOSTIC = "verifier output file already exists";
/** The fixed diagnostic for a document that could not be published. */
const WRITE_DIAGNOSTIC = "could not write the verifier file";

/** One record of the private stdin document. */
type StdinRecord = { user: string; password_b64: string };

function main(): void {
  const output = process.env.VERIFIER_OUT ?? "";
  if (output.length === 0) {
    throw new Error(OUTPUT_MISSING);
  }
  const iterations = readIterations(process.env.VERIFIER_ITERATIONS ?? "");
  const users = readUsers(readFileSync(0, "utf8"));
  const document = generateVerifierFile(users, iterations);
  publish(output, document);
  process.stdout.write(
    `pgwire verifier written: users=${users.length} iterations=${iterations}\n`
  );
}

// Digits only, and the loader's own bounds are checked when the records are
// derived: a count this server could not advertise never reaches a file.
function readIterations(value: string): number {
  if (value.length === 0) {
    return MIN_ITERATIONS;
  }
  if (!/^\d+$/.test(value)) {
    throw new Error(ITERATIONS_DIAGNOSTIC);
  }
  return Number.parseInt(value, 10);
}

// The stdin document, decoded to the password bytes the derivations take. Every
// record is checked against the shared password contract here, so a file is
// only ever written from bytes this server can authenticate.
function readUsers(input: string): ProvisionedUser[] {
  return readRecords(input).map(({ user, password_b64: encoded }) => {
    const password = decodeBase64(encoded);
    if (password === undefined) {
      throw new Error(INPUT_DIAGNOSTIC);
    }
    return { password: validatePassword(password), user };
  });
}

function readRecords(input: string): StdinRecord[] {
  let parsed: unknown;
  try {
    parsed = JSON.parse(input);
  } catch {
    throw new Error(INPUT_DIAGNOSTIC);
  }
  if (!Array.isArray(parsed)) {
    throw new Error(INPUT_DIAGNOSTIC);
  }
  return parsed.map((entry: unknown) => {
    const record = entry as Partial<StdinRecord> | null;
    if (
      record === null ||
      typeof record !== "object" ||
      typeof record.user !== "string" ||
      typeof record.password_b64 !== "string"
    ) {
      throw new Error(INPUT_DIAGNOSTIC);
    }
    return { password_b64: record.password_b64, user: record.user };
  });
}

// Canonical base64 only: the decoder is lenient about stray bytes, so a record
// that does not re-encode to itself is refused instead of silently shortened.
function decodeBase64(value: string): Buffer | undefined {
  const bytes = Buffer.from(value, "base64");
  return bytes.toString("base64") === value ? bytes : undefined;
}

// Publishes the whole document at a fresh path with mode 0600: the bytes are
// written and synced under a temporary name in the same directory, then linked
// into place, which fails atomically when the path is already taken. The
// temporary name is removed on every exit, so a failure leaves no file behind.
function publish(output: string, document: string): void {
  const temporary = join(dirname(output), `.${basename(output)}.${randomBytes(8).toString("hex")}.tmp`);
  try {
    const descriptor = openSync(temporary, "wx", 0o600);
    try {
      writeFileSync(descriptor, document);
      fsyncSync(descriptor);
    } finally {
      closeSync(descriptor);
    }
    linkSync(temporary, output);
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    throw new Error(code === "EEXIST" ? EXCLUSIVE_DIAGNOSTIC : WRITE_DIAGNOSTIC);
  } finally {
    rmSync(temporary, { force: true });
  }
}

try {
  main();
} catch (error) {
  // The exit code is set instead of calling `process.exit`, so the diagnostic is
  // flushed before the process ends on a piped stderr.
  process.exitCode = 1;
  process.stderr.write(`${error instanceof Error ? error.message : WRITE_DIAGNOSTIC}\n`);
}
