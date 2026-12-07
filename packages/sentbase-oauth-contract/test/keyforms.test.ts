import { describe, expect, it } from "vitest";
import { generateKeyPairSync } from "node:crypto";
import { keyForms } from "../src/conformance/support/keyforms.js";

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
});
