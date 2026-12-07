import { zstdDecompressSync } from "node:zlib";
import { PART_BYTES, sha256 } from "./backup.js";
import { decrypt, kidOf, MAGIC, SbencError } from "./sbenc.js";
import type { VerifyLevel } from "./verify.js";

/**
 * `verify --deep` of design §5: the only check that authenticates ciphertext. It runs on the operator host,
 * never in the cluster, processes one object at a time, and discards plaintext as it goes (retaining only
 * the small manifest bytes needed for cross-checking). Without a key nothing can be authenticated, so the
 * command refuses rather than reporting a pass it cannot support.
 *
 * In `mode: "none"` there is no ciphertext to authenticate: deep then re-reads every object through the
 * decompressor and cross-checks manifests and part digests/sizes.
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

export interface VerifiedObjectSummary {
  storedBytes: number;
  sha256: string;
  plaintextBytes: number;
}

/**
 * A complete base whose cleartext `backup.json`, sealed `backup.json.sbenc`, directory `backupId`, and
 * listed parts must all agree after authentication and decompression.
 */
export interface DeepBaseCrossCheck {
  /** Directory name under `base/<backupId>/`. */
  backupId: string;
  /** Bucket key of the cleartext manifest. */
  manifestName: string;
  /** Cleartext `backup.json` bytes fetched separately. */
  cleartextManifest: Buffer;
  /** Bucket key of the sealed manifest (`backup.json.sbenc`). */
  sealedManifestName: string;
  record: {
    backupId: string;
    parts: readonly {
      name: string;
      sha256: string;
      plaintextBytes: number;
      ciphertextBytes: number;
    }[];
  };
}

/** Object-class decompression caps so a crafted object cannot inflate past bounded memory. */
const RECORD_MAX_BYTES = 16 * 1024 * 1024;
const SMALL_META_MAX_BYTES = 1024 * 1024;
const PART_MAX_BYTES = PART_BYTES * 2;
const WAL_MAX_BYTES = 1024 * 1024 * 1024;

function decompressionCapFor(name: string): number {
  if (name.endsWith("/backup.json.sbenc")) return RECORD_MAX_BYTES;
  if (/\.(?:history|backup)\.zst\.sbenc$/.test(name)) return SMALL_META_MAX_BYTES;
  if (/\/part-\d{5}\.zst\.sbenc$/.test(name)) return PART_MAX_BYTES;
  return WAL_MAX_BYTES;
}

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
 * Compares the cleartext `backup.json` against the authenticated, decompressed `backup.json.sbenc`, checks
 * `record.backupId` against its directory name, and verifies every listed part's stored size, SHA-256 over
 * stored bytes, and decompressed length.
 */
export function crossCheckBase(
  input: DeepBaseCrossCheck,
  summaries: ReadonlyMap<string, VerifiedObjectSummary>,
  manifests: ReadonlyMap<string, Buffer>,
): DeepFinding[] {
  const findings: DeepFinding[] = [];
  if (input.record.backupId !== input.backupId) {
    findings.push({
      check: "manifest",
      level: 3,
      detail: `${input.manifestName}: record.backupId ${input.record.backupId} does not match directory ${input.backupId}`,
    });
  }
  const sealed = manifests.get(input.sealedManifestName);
  if (sealed === undefined) {
    findings.push({
      check: "manifest",
      level: 3,
      detail: `${input.sealedManifestName}: sealed manifest was not authenticated`,
    });
  } else if (!input.cleartextManifest.equals(sealed)) {
    findings.push({
      check: "manifest",
      level: 3,
      detail: `${input.manifestName}: the cleartext manifest differs from the sealed one it should duplicate`,
    });
  }
  const dirPrefix = input.manifestName.slice(0, input.manifestName.lastIndexOf("/") + 1);
  for (const part of input.record.parts) {
    const partKey = `${dirPrefix}${part.name}`;
    const summary = summaries.get(partKey);
    if (summary === undefined) {
      findings.push({
        check: "part",
        level: 3,
        detail: `${partKey}: listed in backup.json but missing or unauthenticated`,
      });
      continue;
    }
    if (summary.storedBytes !== part.ciphertextBytes) {
      findings.push({
        check: "part size",
        level: 3,
        detail: `${input.backupId}/${part.name}: stored ${summary.storedBytes} bytes, record says ${part.ciphertextBytes}`,
      });
    }
    if (summary.sha256 !== part.sha256) {
      findings.push({
        check: "part sha256",
        level: 3,
        detail: `${input.backupId}/${part.name}: stored sha256 ${summary.sha256} does not match record ${part.sha256}`,
      });
    }
    if (summary.plaintextBytes !== part.plaintextBytes) {
      findings.push({
        check: "part size",
        level: 3,
        detail: `${input.backupId}/${part.name}: decompressed ${summary.plaintextBytes} bytes, record says ${part.plaintextBytes}`,
      });
    }
  }
  return findings;
}

export interface DeepVerifier {
  verifyObject(object: DeepObject): void;
  finish(): DeepReport;
}

/**
 * Incremental deep verifier so CLI callers can fetch and authenticate one object at a time without holding
 * all objects or plaintexts in memory.
 */
export function createDeepVerifier(input: {
  mode?: "sbenc1" | "none";
  privateKeys: readonly string[];
  expectedKid: string;
  bases?: readonly DeepBaseCrossCheck[];
}): DeepVerifier {
  const mode = input.mode ?? "sbenc1";
  const bases = input.bases ?? [];
  const manifestKeys = new Set(bases.map((base) => base.sealedManifestName));
  const findings: DeepFinding[] = [];
  const summaries = new Map<string, VerifiedObjectSummary>();
  const manifests = new Map<string, Buffer>();
  let authenticated = 0;

  return {
    verifyObject(object: DeepObject): void {
      const storedBytes = object.sealed.length;
      const storedHash = sha256(object.sealed);
      const maxOutputLength = decompressionCapFor(object.name);
      let plaintext: Buffer;

      if (mode === "none") {
        try {
          plaintext = zstdDecompressSync(object.sealed, { maxOutputLength });
        } catch (error) {
          findings.push({ check: "integrity", level: 3, detail: `${object.name}: ${detailOf(error)}` });
          return;
        }
        authenticated++;
        summaries.set(object.name, { storedBytes, sha256: storedHash, plaintextBytes: plaintext.length });
        if (manifestKeys.has(object.name)) manifests.set(object.name, plaintext);
        return;
      }

      const kid = kidOfSealed(object.sealed);
      if (!kid.ok) {
        findings.push({ check: "integrity", level: 3, detail: `${object.name}: ${kid.reason}` });
        return;
      }
      let compressed: Buffer;
      try {
        compressed = decrypt({ sealed: object.sealed, objectKey: object.name, privateKeys: [...input.privateKeys] });
      } catch (error) {
        findings.push({ check: "integrity", level: 3, detail: `${object.name}: ${detailOf(error)}` });
        return;
      }
      try {
        plaintext = zstdDecompressSync(compressed, { maxOutputLength });
      } catch (error) {
        findings.push({ check: "integrity", level: 3, detail: `${object.name}: zstd decompress failed: ${detailOf(error)}` });
        return;
      }
      authenticated++;
      summaries.set(object.name, { storedBytes, sha256: storedHash, plaintextBytes: plaintext.length });
      if (manifestKeys.has(object.name)) manifests.set(object.name, plaintext);
      if (kid.kid !== input.expectedKid) {
        findings.push({
          check: "key rotation",
          level: 2,
          detail: `${object.name}: authenticated under kid ${kid.kid}, the configured key is ${input.expectedKid}; rotate the archive key set`,
        });
      }
    },

    finish(): DeepReport {
      for (const base of bases) {
        findings.push(...crossCheckBase(base, summaries, manifests));
      }
      const failed = findings.some((finding) => finding.level === 3);
      return { authenticated, findings, exitCode: failed ? 3 : 0 };
    },
  };
}

export function deepVerify(input: {
  objects: readonly DeepObject[];
  /** `sbenc1` authenticates and decompresses; `none` decompresses and cross-checks digests/sizes. */
  mode?: "sbenc1" | "none";
  privateKeys: readonly string[];
  /** `kid` of the configured public key; an object written under another key is a rotation the config missed. */
  expectedKid: string;
  /** Optional list of complete bases whose cleartext manifests and parts must match authenticated data. */
  bases?: readonly DeepBaseCrossCheck[];
}): DeepReport {
  const verifier = createDeepVerifier({
    mode: input.mode,
    privateKeys: input.privateKeys,
    expectedKid: input.expectedKid,
    bases: input.bases,
  });
  for (const object of input.objects) {
    verifier.verifyObject(object);
  }
  return verifier.finish();
}

/** Kept so a caller can name the configured kid without importing `sbenc` directly. */
export { kidOf };
