import { describe, expect, it } from "vitest";
import { generateKeyPairSync } from "node:crypto";
import { keyForms } from "../src/conformance/support/keyforms.js";
import { probePayload, signJws, verifyJws } from "../src/conformance/support/verify.js";

function forms(pair: { publicKey: unknown; privateKey: unknown }): Uint8Array[] {
  return keyForms(pair.privateKey as Parameters<typeof keyForms>[0]);
}

describe("keyforms", () => {
  it("decomposes an EC PKCS#8 key into DER and private JWK member bytes", () => {
    const pair = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const out = forms(pair);
    expect(out.length).toBeGreaterThanOrEqual(3);
    // The raw private scalar `d` must be one of the registered forms.
    const jwk = pair.privateKey.export({ format: "jwk" }) as { d: string };
    const scalar = Buffer.from(jwk.d, "base64url");
    expect(out.some((form) => Buffer.from(form).equals(scalar))).toBe(true);
  });

  it("decomposes an OKP (Ed25519) key", () => {
    const pair = generateKeyPairSync("ed25519");
    const out = forms(pair);
    const jwk = pair.privateKey.export({ format: "jwk" }) as { d: string };
    const seed = Buffer.from(jwk.d, "base64url");
    expect(out.some((form) => Buffer.from(form).equals(seed))).toBe(true);
  });

  it("decomposes an RSA key into PKCS#1 DER and the CRT members", () => {
    const pair = generateKeyPairSync("rsa", { modulusLength: 2048 });
    const out = forms(pair);
    const jwk = pair.privateKey.export({ format: "jwk" }) as Record<string, string>;
    const pkcs1 = pair.privateKey.export({ type: "pkcs1", format: "der" });
    expect(out.some((form) => Buffer.from(form).equals(pkcs1))).toBe(true);
    for (const member of ["d", "p", "q", "dp", "dq", "qi"]) {
      const value = Buffer.from(jwk[member]!, "base64url");
      expect(out.some((form) => Buffer.from(form).equals(value)), member).toBe(true);
    }
  });

  it("returns an empty list for a public-only input instead of throwing", () => {
    const pair = generateKeyPairSync("ec", { namedCurve: "P-256" });
    expect(keyForms(pair.publicKey as Parameters<typeof keyForms>[0])).toEqual([]);
  });

  it("signs and verifies JWS across all five supported algorithms", () => {
    const cases = [
      { alg: "ES256", pair: generateKeyPairSync("ec", { namedCurve: "P-256" }) },
      { alg: "ES384", pair: generateKeyPairSync("ec", { namedCurve: "P-384" }) },
      { alg: "EdDSA", pair: generateKeyPairSync("ed25519") },
      { alg: "RS256", pair: generateKeyPairSync("rsa", { modulusLength: 2048 }) },
      { alg: "PS256", pair: generateKeyPairSync("rsa", { modulusLength: 2048 }) },
    ] as const;
    const data = probePayload("alg-matrix");
    for (const { alg, pair } of cases) {
      const pkcs8 = new Uint8Array(pair.privateKey.export({ format: "der", type: "pkcs8" }) as Buffer);
      const jwk = pair.publicKey.export({ format: "jwk" }) as Record<string, string>;
      const sig = signJws(alg, pkcs8, data);
      expect(verifyJws(alg, jwk, data, sig), alg).toBe(true);
      expect(verifyJws(alg, jwk, probePayload("other"), sig), alg + " tampered").toBe(false);
    }
  });

  it("refuses algorithm-to-key and algorithm-to-curve mismatches in signJws and verifyJws", () => {
    const p256 = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const p384 = generateKeyPairSync("ec", { namedCurve: "P-384" });
    const ed448 = generateKeyPairSync("ed448");
    const rsa = generateKeyPairSync("rsa", { modulusLength: 2048 });
    const data = probePayload("alg-binding");

    const p256Pkcs8 = new Uint8Array(p256.privateKey.export({ format: "der", type: "pkcs8" }) as Buffer);
    const p256Jwk = p256.publicKey.export({ format: "jwk" }) as Record<string, string>;
    const p256Sig = signJws("ES256", p256Pkcs8, data);
    expect(verifyJws("ES256", p256Jwk, data, p256Sig)).toBe(true);
    for (const wrongAlg of ["ES384", "RS256", "PS256", "EdDSA"]) {
      expect(verifyJws(wrongAlg, p256Jwk, data, p256Sig), "P-256 verify as " + wrongAlg).toBe(false);
      expect(() => signJws(wrongAlg, p256Pkcs8, data), "P-256 sign as " + wrongAlg).toThrow();
    }

    const p384Pkcs8 = new Uint8Array(p384.privateKey.export({ format: "der", type: "pkcs8" }) as Buffer);
    const p384Jwk = p384.publicKey.export({ format: "jwk" }) as Record<string, string>;
    const p384Sig = signJws("ES384", p384Pkcs8, data);
    expect(verifyJws("ES384", p384Jwk, data, p384Sig)).toBe(true);
    expect(verifyJws("ES256", p384Jwk, data, p384Sig)).toBe(false);
    expect(() => signJws("ES256", p384Pkcs8, data)).toThrow();

    const ed448Pkcs8 = new Uint8Array(ed448.privateKey.export({ format: "der", type: "pkcs8" }) as Buffer);
    const ed448Jwk = ed448.publicKey.export({ format: "jwk" }) as Record<string, string>;
    expect(() => signJws("EdDSA", ed448Pkcs8, data)).toThrow();
    expect(verifyJws("EdDSA", ed448Jwk, data, new Uint8Array(114))).toBe(false);

    const rsaPkcs8 = new Uint8Array(rsa.privateKey.export({ format: "der", type: "pkcs8" }) as Buffer);
    const rsaJwk = rsa.publicKey.export({ format: "jwk" }) as Record<string, string>;
    const rsaSig = signJws("RS256", rsaPkcs8, data);
    expect(verifyJws("ES256", rsaJwk, data, rsaSig)).toBe(false);
    expect(() => signJws("ES256", rsaPkcs8, data)).toThrow();
  });
});
