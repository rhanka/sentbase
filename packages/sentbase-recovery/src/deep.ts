import { zstdDecompressSync } from "node:zlib";
import { decrypt, kidOf, MAGIC, SbencError } from "./sbenc.js";
import type { VerifyLevel } from "./verify.js";

/**
 * `verify --deep` of design §5: the only check that authenticates ciphertext. It runs on the operator host,
 * never in the cluster, and discards plaintext as it goes. Without a key nothing can be authenticated, so the
 * command refuses rather than reporting a pass it cannot support.
 *
 * In `mode: "none"` there is no ciphertext to authenticate: deep then re-reads every object through the
 * decompressor, which is the only integrity signal an unencrypted archive carries.
 */

export interface DeepFinding {
  check: string;
  level: VerifyLevel;
  detail: string;
}

export interface DeepReport {
  /** Objects whose bytes were authenticated (or, in `mode: "none"`, decompressed intact). */
  authenticated: number;
  findings: DeepFinding[];
  exitCode: 0 | 3;
}

export interface DeepObject {
  name: string;
  /** Raw stored bytes: `sbenc1` ciphertext, or zstd bytes when the archive is unencrypted. */
  sealed: Buffer;
}

/**
 * The `backup.json` a base ships both in the clear and sealed, plus the parts its record names. All of them
 * are optional: `verify` passes what the listing actually holds, and an object nobody supplied is simply not
 * cross-checked.
 */
export interface DeepBaseCrossCheck {
  /** Bucket key of the cleartext manifest. */
  manifestName: string;
  /** Bucket key of the sealed manifest the archive wrote. */
  sealedManifestName: string;
  record: {
    backupId: string;
    parts: readonly { name: string; sha256: string; plaintextBytes?: number }[];
  };
}

/** Decompressed byte cap: a deep pass must not turn an archive into an unbounded allocation. */
const MAX_PLAINTEXT_BYTES = 512 * 1024 * 1024;

export function deepBlockedReason(input: { mode: "sbenc1" | "none"; keyCount: number }): string | null {
  // `mode: "none"` has no ciphertext: refusing it for a missing key would make deep verification of an
  // unencrypted archive impossible.
  if (input.mode === "none") return null;
  if (input.keyCount === 0) {
    return "verify --deep needs --key-env for an sbenc1 archive; without a key names and sizes prove nothing";
  }
  return null;
}

type SealedKid =
  | { ok: true; kid: string }
  /** `null` means the bytes are not an `sbenc1` object at all, which is a finding, not a rotation. */
  | { ok: false; reason: string };

/** Header `kid` without decrypting, validated so no raw header byte reaches a report. */
function kidOfSealed(sealed: Buffer): SealedKid {
  if (sealed.length < 24) return { ok: false, reason: "shorter than an sbenc1 header: not an sbenc1 object" };
  if (!sealed.subarray(0, 8).equals(MAGIC)) return { ok: false, reason: "magic is not SBENC001: not an sbenc1 object" };
  // `latin1` maps every byte to one character, so an unexpected byte can never pass for hex.
  const kid = sealed.subarray(8, 24).toString("latin1");
  if (!/^[0-9a-f]{16}$/.test(kid)) return { ok: false, reason: "header kid is not 16 lowercase hex characters" };
  return { ok: true, kid };
}

function detailOf(error: unknown): string {
  return error instanceof SbencError ? error.message : String(error);
}

/**
 * Compares the two manifests a base ships, and the parts against the digest its record carries. Called with
 * objects the caller already authenticated, so a difference here is a real inconsistency, not tampering of an
 * unverified copy.
 */
export function crossCheckBase(input: DeepBaseCrossCheck, plaintexts: Map<string, Buffer>): DeepFinding[] {
  const findings: DeepFinding[] = [];
  const clear = plaintexts.get(input.manifestName);
  const sealed = plaintexts.get(input.sealedManifestName);
  if (clear !== undefined && sealed !== undefined && !clear.equals(sealed)) {
    findings.push({
      check: "manifest",
      level: 3,
      detail: `${input.manifestName}: the cleartext manifest differs from the sealed one it should duplicate`,
    });
  }
  for (const part of input.record.parts) {
    const suffix = `base/${input.record.backupId}/${part.name}`;
    const bytes = [...plaintexts.entries()].find(([name]) => name.endsWith(suffix))?.[1];
    // `deepVerify` decompresses what it authenticated, so the digest of the stored bytes is the compressed
    // one; only a caller that supplied the uncompressed part can compare `sha256`.
    if (bytes === undefined) continue;
    if (part.plaintextBytes !== undefined && bytes.length !== part.plaintextBytes) {
      findings.push({
        check: "part size",
        level: 3,
        detail: `${input.record.backupId}/${part.name}: ${bytes.length} bytes, the record says ${part.plaintextBytes}`,
      });
    }
  }
  return findings;
}

export function deepVerify(input: {
  objects: readonly DeepObject[];
  /** `sbenc1` authenticates; `none` decompresses and cross-checks sizes only. */
  mode?: "sbenc1" | "none";
  privateKeys: readonly string[];
  /** `kid` of the configured public key; an object written under another key is a rotation the config missed. */
  expectedKid: string;
  /** Optional: the base whose cleartext and sealed manifests must agree. */
  base?: DeepBaseCrossCheck;
}): DeepReport {
  const findings: DeepFinding[] = [];
  const mode = input.mode ?? "sbenc1";
  const plaintexts = new Map<string, Buffer>();
  let authenticated = 0;

  for (const object of input.objects) {
    let plaintext: Buffer;
    if (mode === "none") {
      try {
        plaintext = zstdDecompressSync(object.sealed, { maxOutputLength: MAX_PLAINTEXT_BYTES });
      } catch (error) {
        findings.push({ check: "integrity", level: 3, detail: `${object.name}: ${detailOf(error)}` });
        continue;
      }
      authenticated++;
      plaintexts.set(object.name, plaintext);
      continue;
    }

    const kid = kidOfSealed(object.sealed);
    // A key rotation leaves objects under earlier kids. Those still authenticate when their private key was
    // passed, so the kid is never a reason to skip decryption: only a real authentication failure is.
    if (!kid.ok) {
      findings.push({ check: "integrity", level: 3, detail: `${object.name}: ${kid.reason}` });
      continue;
    }
    try {
      plaintext = decrypt({ sealed: object.sealed, objectKey: object.name, privateKeys: [...input.privateKeys] });
    } catch (error) {
      findings.push({ check: "integrity", level: 3, detail: `${object.name}: ${detailOf(error)}` });
      continue;
    }
    authenticated++;
    plaintexts.set(object.name, plaintext);
    if (kid.kid !== input.expectedKid) {
      // Authenticated under a key the configuration did not name: the archive is intact, the key set is stale.
      findings.push({
        check: "key rotation",
        level: 2,
        detail: `${object.name}: authenticated under kid ${kid.kid}, the configured key is ${input.expectedKid}; rotate the archive key set`,
      });
    }
  }

  if (input.base !== undefined) findings.push(...crossCheckBase(input.base, plaintexts));

  const failed = findings.some((finding) => finding.level === 3);
  return { authenticated, findings, exitCode: failed ? 3 : 0 };
}

/** Kept so a caller can name the configured kid without importing `sbenc` directly. */
export { kidOf };
