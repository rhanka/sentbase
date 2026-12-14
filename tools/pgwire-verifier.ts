// The verifier generator's shared password and iteration contract.
//
// A verifier record is derived from a password, so the generator and the
// first-party Node clients must agree on the passwords this server can
// authenticate at all. The accepted domain is deliberately narrow: nonempty
// bytes that are all printable ASCII, kept exactly as they are given. SASLprep
// leaves those bytes unchanged, so nothing sits between what an operator
// provisions and what the proof check replays. Every other domain (controls,
// DEL, non-ASCII text, invalid UTF-8) is refused before a record is derived or
// a client connects, because the two sides would then disagree on the bytes.

/** Shortest accepted iteration count: the generator's default. */
export const MIN_ITERATIONS = 4_096;
/** Longest accepted count: the default limit of the pinned `pg` client. */
export const MAX_ITERATIONS = 100_000;

/** The fixed diagnostic for a password outside the accepted byte domain. */
export const PASSWORD_DIAGNOSTIC = "password must be nonempty printable ASCII";
/** The fixed diagnostic for a count outside the inclusive range. */
export const ITERATIONS_DIAGNOSTIC = "iterations must be 4096 to 100000";

// A space and a tilde: the inclusive printable ASCII range.
const FIRST_PRINTABLE = 0x20;
const LAST_PRINTABLE = 0x7e;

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
