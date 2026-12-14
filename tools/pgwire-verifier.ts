import { createHash, createHmac, pbkdf2Sync, randomBytes } from "node:crypto";

// The verifier generator's shared password contract and derivations.
//
// A verifier record is derived from a password, so the generator and the
// first-party Node clients must agree on the passwords this server can
// authenticate at all. The accepted domain is deliberately narrow: nonempty
// bytes that are all printable ASCII, kept exactly as they are given. SASLprep
// leaves those bytes unchanged, so nothing sits between what an operator
// provisions and what the proof check replays. Every other domain (controls,
// DEL, non-ASCII text, invalid UTF-8) is refused before a record is derived or
// a client connects, because the two sides would then disagree on the bytes.
//
// The record and document written here are the ones the loader in
// `crates/opendb-node/src/pgwire/verifiers.rs` accepts: one `StoredKey` and one
// `ServerKey` per login, a fresh salt per record, a fresh dummy key per file,
// and the loader's own bounds applied before anything is written.

/** Shortest accepted iteration count: the generator's default. */
export const MIN_ITERATIONS = 4_096;
/** Longest accepted count: the default limit of the pinned `pg` client. */
export const MAX_ITERATIONS = 100_000;

/** The fixed diagnostic for a password outside the accepted byte domain. */
export const PASSWORD_DIAGNOSTIC = "password must be nonempty printable ASCII";
/** The fixed diagnostic for a count outside the inclusive range. */
export const ITERATIONS_DIAGNOSTIC = "iterations must be 4096 to 100000";
/** The fixed diagnostic for a login name no startup packet could carry. */
export const USER_DIAGNOSTIC = "user must be 1 to 63 bytes";
/** The fixed diagnostic for a document that lists one login name twice. */
export const DUPLICATE_DIAGNOSTIC = "verifier file lists one user twice";
/** The fixed diagnostic for a document without a single record. */
export const USERS_DIAGNOSTIC = "verifier file must list at least one user";
/** The fixed diagnostic for a document past the loader's size bound. */
export const FILE_DIAGNOSTIC = "verifier file must not exceed 1048576 bytes";

// A space and a tilde: the inclusive printable ASCII range.
const FIRST_PRINTABLE = 0x20;
const LAST_PRINTABLE = 0x7e;
// The salt and key lengths the loader decodes exactly.
const SALT_LEN = 16;
const KEY_LEN = 32;
// The file-wide dummy key the unknown-login challenge derives from.
const DUMMY_KEY_LEN = 32;
// The startup packet's cap on a login name, and the loader's file bound.
const MAX_USER_LEN = 63;
const MAX_VERIFIER_FILE_LEN = 1_024 * 1_024;

/**
 * Checks one password's bytes and returns them unchanged, so every byte of an
 * accepted password is preserved, leading and trailing spaces included.
 */
export function validatePassword(password: Uint8Array): Uint8Array {
  const printable = password.every((byte) => byte >= FIRST_PRINTABLE && byte <= LAST_PRINTABLE);
  if (password.length === 0 || !printable) {
    throw new Error(PASSWORD_DIAGNOSTIC);
  }
  return password;
}

/**
 * Checks the common iteration count and returns it: one integer the loader
 * accepts, used for every record of the file.
 */
export function validateIterations(iterations: number): number {
  if (!Number.isInteger(iterations) || iterations < MIN_ITERATIONS || iterations > MAX_ITERATIONS) {
    throw new Error(ITERATIONS_DIAGNOSTIC);
  }
  return iterations;
}

/** One login name and the password bytes its record is derived from. */
export type ProvisionedUser = { user: string; password: Uint8Array };

/**
 * Derives one record in PostgreSQL's text form from the accepted password
 * bytes: the building blocks are the same ones the server's proof check
 * recomputes, so a record this function writes is a record that check accepts.
 */
export function verifierRecord(password: Uint8Array, salt: Uint8Array, iterations: number): string {
  const count = validateIterations(iterations);
  const salted = pbkdf2Sync(validatePassword(password), salt, count, KEY_LEN, "sha256");
  const clientKey = createHmac("sha256", salted).update("Client Key").digest();
  const storedKey = createHash("sha256").update(clientKey).digest();
  const serverKey = createHmac("sha256", salted).update("Server Key").digest();
  return [
    `SCRAM-SHA-256$${count}:${Buffer.from(salt).toString("base64")}`,
    `${storedKey.toString("base64")}:${serverKey.toString("base64")}`
  ].join("$");
}

/**
 * Derives one whole verifier document: the validated common count, a fresh
 * dummy key and one record per login at a salt of its own. Every refusal the
 * loader would apply to the file is applied here first, so a document this
 * function returns is a document a node can bind with.
 */
export function generateVerifierFile(
  users: readonly ProvisionedUser[],
  iterations: number = MIN_ITERATIONS
): string {
  const count = validateIterations(iterations);
  if (users.length === 0) {
    throw new Error(USERS_DIAGNOSTIC);
  }
  if (new Set(users.map((entry) => entry.user)).size !== users.length) {
    throw new Error(DUPLICATE_DIAGNOSTIC);
  }
  const records = users.map(({ user, password }) => ({
    user: checkUserName(user),
    verifier: verifierRecord(password, randomBytes(SALT_LEN), count)
  }));
  const document = `${JSON.stringify(
    { iterations: count, dummy_key: randomBytes(DUMMY_KEY_LEN).toString("base64"), users: records },
    null,
    2
  )}\n`;
  if (Buffer.byteLength(document) > MAX_VERIFIER_FILE_LEN) {
    throw new Error(FILE_DIAGNOSTIC);
  }
  return document;
}

/** Checks one login name against the loader's byte bound and returns it. */
function checkUserName(user: string): string {
  const length = Buffer.byteLength(user, "utf8");
  if (length === 0 || length > MAX_USER_LEN) {
    throw new Error(USER_DIAGNOSTIC);
  }
  return user;
}
