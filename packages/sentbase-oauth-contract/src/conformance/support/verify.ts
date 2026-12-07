/**
 * Signature verification (§5.2 C5) and the JOSE encoding rules the suite needs.
 *
 * A signature is checked with `node:crypto` against the JWK the host published, so the check does
 * not trust the library to verify its own output. The JWK → `KeyObject` conversion is the
 * standard one: EC and OKP keys become plain JWKs, RSA keys carry their public members.
 */

import {
  constants,
  createPrivateKey,
  createPublicKey,
  sign as cryptoSign,
  verify as cryptoVerify,
  type KeyObject,
} from "node:crypto";

export const SUPPORTED_ALGS = ["ES256", "ES384", "EdDSA", "RS256", "PS256"] as const;
export type SupportedAlg = (typeof SUPPORTED_ALGS)[number];

interface AlgBinding {
  readonly kty: "EC" | "OKP" | "RSA";
  readonly crv?: "P-256" | "P-384" | "Ed25519";
  readonly keyType: "ec" | "ed25519" | "rsa";
  readonly namedCurve?: "prime256v1" | "secp384r1";
}

/**
 * Strict RFC 7518 algorithm-to-key binding table.
 * EdDSA is bound to OKP/Ed25519 only; Ed448 is refused until the design names it.
 */
const ALG_BINDING: Record<SupportedAlg, AlgBinding> = {
  ES256: { kty: "EC", crv: "P-256", keyType: "ec", namedCurve: "prime256v1" },
  ES384: { kty: "EC", crv: "P-384", keyType: "ec", namedCurve: "secp384r1" },
  EdDSA: { kty: "OKP", crv: "Ed25519", keyType: "ed25519" },
  RS256: { kty: "RSA", keyType: "rsa" },
  PS256: { kty: "RSA", keyType: "rsa" },
};

const CURVE_OF: Record<string, string> = { ES256: "P-256", ES384: "P-384", EdDSA: "Ed25519" };

function jwkMatchesAlg(alg: SupportedAlg, jwk: Record<string, string>): boolean {
  const binding = ALG_BINDING[alg];
  if (jwk.kty !== binding.kty) return false;
  if (binding.crv !== undefined) return jwk.crv === binding.crv;
  return jwk.crv === undefined;
}

function keyMatchesAlg(alg: SupportedAlg, key: KeyObject): boolean {
  const binding = ALG_BINDING[alg];
  if (key.asymmetricKeyType !== binding.keyType) return false;
  if (binding.namedCurve !== undefined) {
    return key.asymmetricKeyDetails?.namedCurve === binding.namedCurve;
  }
  return true;
}

function digestAlg(alg: SupportedAlg): string | null {
  if (alg === "EdDSA") return null;
  if (alg === "ES384") return "sha384";
  return "sha256";
}

function cryptoOptions(alg: SupportedAlg): Record<string, unknown> {
  if (alg === "ES256" || alg === "ES384") return { dsaEncoding: "ieee-p1363" };
  if (alg === "PS256") return { padding: constants.RSA_PKCS1_PSS_PADDING, saltLength: 32 };
  return {};
}

export function isSupportedAlg(alg: string): alg is SupportedAlg {
  return (SUPPORTED_ALGS as readonly string[]).includes(alg);
}

/** Converts a published JWK into a `KeyObject`; `null` when the document is not a public key. */
export function publicKeyOf(jwk: Record<string, string>): KeyObject | null {
  try {
    return createPublicKey({ key: jwk as unknown as Record<string, unknown>, format: "jwk" } as never);
  } catch {
    return null;
  }
}

/** Signs `data` into JOSE JWS signature bytes (RFC 7518 §3) from a PKCS#8 DER private key. */
export function signJws(alg: string, privateKeyPkcs8: Uint8Array, data: Uint8Array): Uint8Array {
  if (!isSupportedAlg(alg)) throw new Error("unsupported-alg:" + alg);
  const key = createPrivateKey({ key: Buffer.from(privateKeyPkcs8), format: "der", type: "pkcs8" });
  if (!keyMatchesAlg(alg, key)) throw new Error("alg-key-mismatch:" + alg);
  return new Uint8Array(cryptoSign(digestAlg(alg), data, { key, ...cryptoOptions(alg) } as never));
}

/**
 * Verifies a JWS signature (RFC 7518 §3) over `data`.
 *
 * `signature` is the JOSE form: the raw R||S concatenation for ECDSA, the raw signature for
 * EdDSA, the PKCS#1 v1.5 or PSS block for RSA. Enforces strict `alg` ↔ `kty`/`crv` binding.
 */
export function verifyJws(alg: string, jwk: Record<string, string>, data: Uint8Array, signature: Uint8Array): boolean {
  if (!isSupportedAlg(alg) || !jwkMatchesAlg(alg, jwk)) return false;
  const key = publicKeyOf(jwk);
  if (!key || !keyMatchesAlg(alg, key)) return false;
  try {
    return cryptoVerify(digestAlg(alg), data, { key, ...cryptoOptions(alg) } as never, signature);
  } catch {
    return false;
  }
}

/**
 * True when the published JWK is the public half of the recovered private key. A key whose
 * curve or algorithm the suite does not support makes the caller report `not-covered`.
 */
export function keyMatchesJwk(privateKeyPkcs8: Uint8Array, alg: string, jwk: Record<string, string>): boolean {
  try {
    const published = createPublicKey(createPrivateKey({ key: Buffer.from(privateKeyPkcs8), format: "der", type: "pkcs8" })).export({
      format: "jwk",
    }) as Record<string, string>;
    if (CURVE_OF[alg] && published.crv !== CURVE_OF[alg]) return false;
    return published.x === jwk.x && (jwk.y === undefined || published.y === jwk.y) && (jwk.n === undefined || published.n === jwk.n);
  } catch {
    return false;
  }
}

/** A probe payload the suite signs and immediately verifies. */
export function probePayload(label: string): Uint8Array {
  return new TextEncoder().encode("l0-3-probe:" + label);
}
