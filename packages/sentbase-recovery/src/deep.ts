import { decrypt, SbencError } from "./sbenc.js";
import type { VerifyLevel } from "./verify.js";

/**
 * `verify --deep` of design §5: the only check that authenticates ciphertext. It runs on the operator host,
 * never in the cluster, and discards plaintext as it goes. Without a key nothing can be authenticated, so the
 * command refuses rather than reporting a pass it cannot support.
 */

export interface DeepFinding {
  check: string;
  level: VerifyLevel;
  detail: string;
}

export interface DeepReport {
  authenticated: number;
  findings: DeepFinding[];
  exitCode: 0 | 3;
}

export function deepBlockedReason(input: { mode: "sbenc1" | "none"; keyCount: number }): string | null {
  if (input.mode === "none") return null;
  if (input.keyCount === 0) {
    return "verify --deep needs --key-env for an sbenc1 archive; without a key names and sizes prove nothing";
  }
  return null;
}

/** Header `kid` without decrypting, so a mismatch is named before any payload work. */
function kidOfSealed(sealed: Buffer): string | null {
  if (sealed.length < 24) return null;
  return sealed.subarray(8, 24).toString("ascii");
}

export function deepVerify(input: {
  objects: readonly { name: string; sealed: Buffer }[];
  privateKeys: readonly string[];
  /** `kid` of the configured public key; an object written under another key is a rotation the config missed. */
  expectedKid: string;
}): DeepReport {
  const findings: DeepFinding[] = [];
  let authenticated = 0;
  for (const object of input.objects) {
    if (kidOfSealed(object.sealed) !== input.expectedKid) {
      findings.push({
        check: "integrity",
        level: 3,
        detail: `${object.name}: kid ${kidOfSealed(object.sealed) ?? "absent"} does not match the configured key ${input.expectedKid}`,
      });
      continue;
    }
    try {
      decrypt({ sealed: object.sealed, objectKey: object.name, privateKeys: [...input.privateKeys] });
      authenticated++;
    } catch (error) {
      const detail = error instanceof SbencError ? error.message : String(error);
      findings.push({ check: "integrity", level: 3, detail: `${object.name}: ${detail}` });
    }
  }
  return { authenticated, findings, exitCode: findings.length ? 3 : 0 };
}
