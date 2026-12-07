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
  verify as cryptoVerify,
  type KeyObject,
} from "node:crypto";

export const SUPPORTED_ALGS = ["ES256", "ES384", "EdDSA", "RS256", "PS256"] as const;
export type SupportedAlg = (typeof SUPPORTED_ALGS)[number];

const CURVE_OF: Record<string, string> = { ES256: "P-256", ES384: "P-384", EdDSA: "Ed25519" };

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

/**
 * Verifies a JWS signature (RFC 7518 §3) over `data`.
 *
 * `signature` is the JOSE form: the raw R||S concatenation for ECDSA, the raw signature for
 * EdDSA, the PKCS#1 v1.5 or PSS block for RSA.
 */
export function verifyJws(alg: string, jwk: Record<string, string>, data: Uint8Array, signature: Uint8Array): boolean {
  const key = publicKeyOf(jwk);
  if (!key || !isSupportedAlg(alg)) return false;
  const options: Record<string, unknown> = {};
  if (alg === "ES256" || alg === "ES384") {
    options.dsaEncoding = "ieee-p1363";
  } else if (alg === "PS256") {
    options.padding = constants.RSA_PKCS1_PSS_PADDING;
    options.saltLength = 32;
  }
  try {
    return cryptoVerify(null, data, { key, ...options } as never, signature);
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
