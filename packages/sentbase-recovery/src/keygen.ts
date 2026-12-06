import { chmodSync, openSync, writeSync, closeSync, existsSync } from "node:fs";
import { generateKeyPair, kidOf } from "./sbenc.js";

export interface KeygenResult {
  publicKey: string;
  kid: string;
  privateKeyPath: string;
  registerLine: string;
}

/**
 * Design §6 "Custody and rotation": prints the public key and kid, writes the private key to a file the
 * operator names with mode 0600, and emits the value-free register line.
 */
export function keygen(input: { out: string; now: string; custodian?: string }): KeygenResult {
  if (existsSync(input.out)) {
    throw new Error(`refusing to overwrite ${input.out}: a lost private key makes its archive unreadable`);
  }
  const keys = generateKeyPair();
  const kid = kidOf(keys.publicKey);
  // O_EXCL so a concurrent keygen cannot replace a key that may already protect objects.
  const fd = openSync(input.out, "wx", 0o600);
  try {
    writeSync(fd, keys.privateKey + "\n");
  } finally {
    closeSync(fd);
  }
  chmodSync(input.out, 0o600);
  const registerLine = [
    `kid=${kid}`,
    `created=${input.now}`,
    `custodian=${input.custodian ?? "<tenant>"}`,
    `escrow=<location>`,
    `rotates-by=<date>`,
    `last-restore-proof=<date>`,
  ].join(" ");
  return { publicKey: keys.publicKey, kid, privateKeyPath: input.out, registerLine };
}
