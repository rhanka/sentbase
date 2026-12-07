import { createPrivateKey, type KeyObject } from "node:crypto";

/**
 * Private-key decomposition (§4.2).
 *
 * A key stored in a JWK column, in a `bytea` column, or inside a wrapped envelope shares only
 * part of its bytes with the DER encoding of the same key. Rather than guess which form the
 * library keeps, the suite registers every form `node:crypto` can derive from the recovered
 * key: PKCS#8 DER, the algorithm-specific DER (SEC1 for EC, PKCS#1 for RSA), and the private
 * JWK members decoded back to bytes.
 */

const JWK_PRIVATE_MEMBERS = ["d", "p", "q", "dp", "dq", "qi"] as const;

function jwkBytes(key: KeyObject): Uint8Array[] {
  const out: Uint8Array[] = [];
  try {
    const jwk = key.export({ format: "jwk" }) as Record<string, unknown>;
    for (const member of JWK_PRIVATE_MEMBERS) {
      const value = jwk[member];
      if (typeof value === "string" && value.length > 0) out.push(new Uint8Array(Buffer.from(value, "base64url")));
    }
  } catch {
    // A key type whose JWK export is unavailable still contributes its DER forms.
  }
  return out;
}

function derForms(key: KeyObject): Uint8Array[] {
  const out: Uint8Array[] = [];
  const attempts: Array<{ type: "pkcs8" | "pkcs1" | "sec1"; format: "der" }> = [
    { type: "pkcs8", format: "der" },
    { type: "pkcs1", format: "der" },
    { type: "sec1", format: "der" },
  ];
  for (const attempt of attempts) {
    try {
      out.push(new Uint8Array(key.export(attempt)));
    } catch {
      // The type does not support this encoding; the next one may.
    }
  }
  return out;
}

/** Loads a private key from PEM text or DER bytes; `null` when the input is not a private key. */
function loadPrivateKey(input: Uint8Array | string): KeyObject | null {
  try {
    return createPrivateKey(typeof input === "string" ? input : { key: Buffer.from(input), format: "der", type: "pkcs8" });
  } catch {
    return null;
  }
}

/**
 * Every byte form of a private key that a haystack could carry.
 *
 * Accepts a `KeyObject`, a DER buffer or PEM text; returns an empty list for a public key, for
 * input that is not a key, and for anything a haystack holder may legitimately publish.
 */
export function keyForms(input: KeyObject | Uint8Array | string): Uint8Array[] {
  const key = typeof input === "object" && "type" in input && "export" in input ? (input as KeyObject) : loadPrivateKey(input);
  if (!key || key.type !== "private") return [];
  const seen = new Set<string>();
  const out: Uint8Array[] = [];
  for (const form of [...derForms(key), ...jwkBytes(key)]) {
    const id = Buffer.from(form).toString("hex");
    if (form.byteLength === 0 || seen.has(id)) continue;
    seen.add(id);
    out.push(form);
  }
  return out;
}
