import { spawnSync } from "node:child_process";
import { createHash, createHmac } from "node:crypto";
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, test } from "vitest";

import {
  DUPLICATE_DIAGNOSTIC,
  ITERATIONS_DIAGNOSTIC,
  MAX_ITERATIONS,
  MIN_ITERATIONS,
  PASSWORD_DIAGNOSTIC,
  USER_DIAGNOSTIC,
  USERS_DIAGNOSTIC,
  generateVerifierFile,
  validateIterations,
  validatePassword,
  verifierRecord
} from "../../tools/pgwire-verifier.js";

// A password the generator accepts, with boundary spaces and punctuation: the
// bytes a shell, a JSON secret and a client hand over unchanged.
const LITERAL_PASSWORD = "  pa ss:word!\"$%&'()*+,-./  ";

describe("password bytes", () => {
  test("keeps spaces and punctuation exactly as they arrive", () => {
    const bytes = Buffer.from(LITERAL_PASSWORD, "utf8");

    expect(validatePassword(bytes)).toBe(bytes);
    expect(Buffer.from(validatePassword(bytes)).toString("utf8")).toBe(LITERAL_PASSWORD);
  });

  test("accepts one byte and the whole printable range", () => {
    for (const password of ["a", " ", "~", '!"#$%&\'()*+,-./:;<=>?@[\\]^_`{|}~']) {
      const bytes = Buffer.from(password, "utf8");
      expect(Buffer.from(validatePassword(bytes)).toString("utf8")).toBe(password);
    }
  });

  test("refuses an empty password", () => {
    expect(() => validatePassword(Buffer.alloc(0))).toThrow(PASSWORD_DIAGNOSTIC);
  });

  test("refuses controls and DEL", () => {
    for (const byte of [0x00, 0x01, 0x09, 0x0a, 0x0d, 0x1f, 0x7f]) {
      expect(() => validatePassword(Buffer.from([0x70, byte]))).toThrow(PASSWORD_DIAGNOSTIC);
    }
  });

  test("refuses bytes that are not valid UTF-8", () => {
    // A lone continuation byte and two truncated multi-byte sequences.
    for (const bytes of [[0x80], [0xc3], [0xe2, 0x82], [0xf0, 0x9f]]) {
      expect(() => validatePassword(Buffer.from(bytes))).toThrow(PASSWORD_DIAGNOSTIC);
    }
  });

  test("refuses text SASLprep would normalize toward ASCII", () => {
    // The design's cases: a fullwidth A alone, and the bidi mix `pg` maps to `Aא`.
    for (const password of ["\uff21", "\uff21\u05d0", "p\u00e4ssword", "pa\u00a0ss", "pa\u200bss"]) {
      expect(() => validatePassword(Buffer.from(password, "utf8"))).toThrow(PASSWORD_DIAGNOSTIC);
    }
  });
});

describe("iteration count", () => {
  test("accepts both endpoints of the loader's range", () => {
    expect(validateIterations(MIN_ITERATIONS)).toBe(4_096);
    expect(validateIterations(MAX_ITERATIONS)).toBe(100_000);
  });

  test("refuses 4095 and 100001", () => {
    for (const iterations of [MIN_ITERATIONS - 1, MAX_ITERATIONS + 1, 0, -1, 4_096.5, Number.NaN]) {
      expect(() => validateIterations(iterations)).toThrow(ITERATIONS_DIAGNOSTIC);
    }
  });
});

// RFC 7677 section 3: the proof the client sent, the signature the server sent
// back and the exact transcript both were computed over.
const RFC_SALT = Buffer.from("W22ZaJ0SNY7soEsUEjb6gQ==", "base64");
const RFC_PROOF = Buffer.from("dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=", "base64");
const RFC_SERVER_SIGNATURE = "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";
const RFC_AUTH_MESSAGE = [
  "n=user,r=rOprNGfwEbeRWgbNEkqO",
  "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
  "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0"
].join(",");

describe("record derivation", () => {
  test("reproduces the RFC 7677 verifier for its fixed salt", () => {
    const record = verifierRecord(Buffer.from("pencil"), RFC_SALT, 4_096);
    const { salt, storedKey, serverKey } = recordParts(record);

    expect(record.startsWith("SCRAM-SHA-256$4096:")).toBe(true);
    expect(Buffer.compare(salt, RFC_SALT)).toBe(0);
    // ServerKey signs the server-final message: the RFC's signature is what an
    // independent derivation has to reproduce.
    expect(hmacBase64(serverKey, RFC_AUTH_MESSAGE)).toBe(RFC_SERVER_SIGNATURE);
    // The proof recovers ClientKey and StoredKey is its hash, so the record
    // keeps a hash of the client key and never the password itself.
    const clientKey = xor(RFC_PROOF, hmacTag(storedKey, RFC_AUTH_MESSAGE));
    expect(Buffer.compare(createHash("sha256").update(clientKey).digest(), storedKey)).toBe(0);
  });
});

describe("one verifier document", () => {
  test("carries the common count into every record", () => {
    const users = [
      { password: Buffer.from(LITERAL_PASSWORD), user: "alice" },
      { password: Buffer.from("bob"), user: "bob" }
    ];

    expect(documentOf(generateVerifierFile(users)).iterations).toBe(MIN_ITERATIONS);
    for (const iterations of [MIN_ITERATIONS, MAX_ITERATIONS]) {
      const document = documentOf(generateVerifierFile(users, iterations));
      expect(document.iterations).toBe(iterations);
      for (const entry of document.users) {
        expect(entry.verifier.startsWith(`SCRAM-SHA-256$${iterations}:`)).toBe(true);
      }
    }
  });

  test("gives every record a salt of its own", () => {
    const password = Buffer.from("one shared password");
    const document = documentOf(
      generateVerifierFile(
        ["alice", "bob", "carol"].map((user) => ({ password, user }))
      )
    );
    const salts = document.users.map((entry) => recordParts(entry.verifier).salt.toString("base64"));

    expect(new Set(salts).size).toBe(salts.length);
  });

  test("refuses a document the loader would not accept", () => {
    const alice = { password: Buffer.from("pencil"), user: "alice" };

    expect(() => generateVerifierFile([])).toThrow(USERS_DIAGNOSTIC);
    expect(() => generateVerifierFile([alice, alice])).toThrow(DUPLICATE_DIAGNOSTIC);
    expect(() => generateVerifierFile([{ ...alice, user: "" }])).toThrow(USER_DIAGNOSTIC);
    expect(() => generateVerifierFile([{ ...alice, password: Buffer.from("\n") }])).toThrow(
      PASSWORD_DIAGNOSTIC
    );
    expect(() => generateVerifierFile([alice], MAX_ITERATIONS + 1)).toThrow(ITERATIONS_DIAGNOSTIC);
  });
});

// One HMAC-SHA-256 tag over the transcript, as the SCRAM derivations take it.
function hmacTag(key: Uint8Array, data: string): Buffer {
  return createHmac("sha256", key).update(data).digest();
}

function hmacBase64(key: Uint8Array, data: string): string {
  return hmacTag(key, data).toString("base64");
}

// The three decoded parts of one record, as the loader reads them.
function recordParts(record: string): { salt: Buffer; serverKey: Buffer; storedKey: Buffer } {
  const match = /^SCRAM-SHA-256\$\d+:([^$]+)\$([^:]+):(.+)$/.exec(record);
  if (match === null) {
    throw new Error(`unexpected record ${record}`);
  }
  const [, salt = "", storedKey = "", serverKey = ""] = match;

  return {
    salt: Buffer.from(salt, "base64"),
    serverKey: Buffer.from(serverKey, "base64"),
    storedKey: Buffer.from(storedKey, "base64")
  };
}

// The document as a reader sees it, with the fields the loader requires.
function documentOf(text: string): { iterations: number; users: { user: string; verifier: string }[] } {
  return JSON.parse(text) as { iterations: number; users: { user: string; verifier: string }[] };
}

function xor(left: Buffer, right: Buffer): Buffer {
  return Buffer.from(left.map((byte, index) => byte ^ (right[index] ?? 0)));
}

// The repository root, and the CLI the recipe runs from it.
const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const cliPath = join(repoRoot, "tools", "pgwire-verifier-cli.ts");
// The CLI-only diagnostics, asserted as the operator reads them.
const EXISTING_OUTPUT_DIAGNOSTIC = "verifier output file already exists";
const OUTPUT_MISSING_DIAGNOSTIC = "pgwire-verifier requires VERIFIER_OUT";

describe("operator entry point", () => {
  test("publishes a fresh owner-only file that reads back as a verifier document", () => {
    const directory = mkdtempSync(join(tmpdir(), "pgwire-verifier-"));
    const output = join(directory, "verifiers.json");

    try {
      const run = runCli({ VERIFIER_OUT: output }, stdinOf("alice", LITERAL_PASSWORD));

      expect(run.status, run.stderr).toBe(0);
      expect(statSync(output).mode & 0o777).toBe(0o600);
      const document = documentOf(readFileSync(output, "utf8"));
      expect(document.iterations).toBe(MIN_ITERATIONS);
      expect(document.users).toHaveLength(1);
      expect(document.users[0]?.user).toBe("alice");
      // Nothing is left beside the published file, and no stream carries a
      // password or a derived record.
      expect(readdirSync(directory)).toEqual(["verifiers.json"]);
      expect(`${run.stdout}${run.stderr}`).not.toContain(LITERAL_PASSWORD);
      expect(`${run.stdout}${run.stderr}`).not.toContain("SCRAM-SHA-256$");
    } finally {
      rmSync(directory, { force: true, recursive: true });
    }
  });

  test("refuses a taken path, refused password bytes and a missing path", () => {
    const directory = mkdtempSync(join(tmpdir(), "pgwire-verifier-"));
    const taken = join(directory, "taken.json");
    const absent = join(directory, "absent.json");

    try {
      writeFileSync(taken, "kept\n", { mode: 0o600 });
      const overwrite = runCli({ VERIFIER_OUT: taken }, stdinOf("alice", "pencil"));
      expect(overwrite.status).toBe(1);
      expect(overwrite.stderr.trim()).toBe(EXISTING_OUTPUT_DIAGNOSTIC);
      expect(readFileSync(taken, "utf8")).toBe("kept\n");

      const control = Buffer.from([0x70, 0x07]).toString("base64");
      const refused = runCli(
        { VERIFIER_OUT: absent },
        JSON.stringify([{ password_b64: control, user: "alice" }])
      );
      expect(refused.status).toBe(1);
      expect(refused.stderr.trim()).toBe(PASSWORD_DIAGNOSTIC);

      const missing = runCli({ VERIFIER_OUT: "" }, stdinOf("alice", "pencil"));
      expect(missing.status).toBe(1);
      expect(missing.stderr.trim()).toBe(OUTPUT_MISSING_DIAGNOSTIC);
      // A refusal publishes nothing at all.
      expect(readdirSync(directory)).toEqual(["taken.json"]);
    } finally {
      rmSync(directory, { force: true, recursive: true });
    }
  });
});

// The CLI as the recipe runs it: records on private stdin, every setting in the
// environment and no argument beyond the script itself.
function runCli(
  environment: Record<string, string>,
  input: string
): { stderr: string; status: number | null; stdout: string } {
  const result = spawnSync(process.execPath, ["--import", "tsx", cliPath], {
    cwd: repoRoot,
    encoding: "utf8",
    env: { ...process.env, ...environment },
    input,
    timeout: 60_000
  });

  return { status: result.status, stderr: result.stderr ?? "", stdout: result.stdout ?? "" };
}

// One stdin record, with the password encoded the way the recipe expects.
function stdinOf(user: string, password: string): string {
  return JSON.stringify([{ password_b64: Buffer.from(password, "utf8").toString("base64"), user }]);
}
