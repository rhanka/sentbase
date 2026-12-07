import { describe, expect, it } from "vitest";
import { SecretRegistry, encodings } from "../src/conformance/support/scan.js";

const secret = "sbcanary-Zm9vYmFyYmF6cXV1eDEyMzQ1Njc4OTA";

function bytes(text: string): Uint8Array {
  return new TextEncoder().encode(text);
}

describe("encodings", () => {
  it("covers raw bytes, both hex cases, base64, base64url and percent-encoding", () => {
    const forms = encodings(bytes("ab/+cd"));
    const rendered = forms.map((form) => Buffer.from(form).toString("latin1"));
    expect(rendered).toContain("ab/+cd");
    expect(rendered).toContain("61622f2b6364");
    expect(rendered).toContain("61622F2B6364");
    expect(rendered).toContain("ab%2F%2Bcd");
    expect(rendered.some((form) => form.includes("YWIvK2Nk"))).toBe(true);
  });

  it("trims the characters that depend on the filler at each alignment", () => {
    const secret = bytes("!!!!!!!!!!!!!!!!!!!!");
    const forms = encodings(secret).map((form) => Buffer.from(form).toString("latin1"));
    const aligned = forms.filter((form) => /^[A-Za-z0-9+/]+=*$/.test(form) && form.includes("ISEh"));
    const canonical = Buffer.from(secret).toString("base64");
    // The alignment-free form is kept whole; each filler drops the characters a neighbour decides.
    expect(aligned).toContain(canonical);
    const trimmed = aligned.filter((form) => form !== canonical && !form.endsWith("="));
    expect(trimmed.length).toBeGreaterThanOrEqual(2);
    for (const form of trimmed) expect(form.length).toBeLessThan(canonical.length);
  });

  it("finds a secret behind 1 and 2 filler bytes in both base64 and base64url", () => {
    const registry = new SecretRegistry();
    registry.add("data-key", bytes(secret));
    for (const filler of [1, 2]) {
      const wrapped = Buffer.concat([Buffer.alloc(filler, 0x7a), Buffer.from(secret), Buffer.alloc(3, 0x7a)]);
      for (const encoding of ["base64", "base64url"] as const) {
        const encoded = wrapped.toString(encoding);
        expect(registry.scanText("{\"wrapped\":\"" + encoded + "\"}").length, `${encoding} filler ${filler}`).toBeGreaterThan(0);
      }
    }
  });

  it("scans bytea values as both raw bytes and UTF-8 text (including PEM markers)", () => {
    const registry = new SecretRegistry();
    registry.add("data-key", bytes(secret));
    const pemBytes = Buffer.from("-----BEGIN PRIVATE KEY-----\nMFkw\n-----END PRIVATE KEY-----", "utf8");
    expect(registry.scanValue(pemBytes).map((hit) => hit.label)).toContain("private-key-marker");
  });

  it("finds a 0xFB secret in unpadded standard base64 and base64url, and lowercase percent escapes", () => {
    const fbSecret = new Uint8Array(32).fill(0xfb);
    const registry = new SecretRegistry();
    registry.add("data-key", fbSecret);
    const stdPadded = Buffer.from(fbSecret).toString("base64");
    const stdUnpadded = stdPadded.replace(/=+$/, "");
    const urlUnpadded = Buffer.from(fbSecret).toString("base64url");
    expect(stdUnpadded).toContain("+");
    expect(stdUnpadded).toContain("/");
    expect(registry.scanText(stdPadded).map((h) => h.label)).toContain("data-key");
    expect(registry.scanText(stdUnpadded).map((h) => h.label)).toContain("data-key");
    expect(registry.scanText(urlUnpadded).map((h) => h.label)).toContain("data-key");

    const slashSecret = "sbcanary-ab/+cd/+ef/+gh/+ij";
    registry.add("client-secret", slashSecret);
    const upper = slashSecret.replace(/\//g, "%2F").replace(/\+/g, "%2B");
    const lower = slashSecret.replace(/\//g, "%2f").replace(/\+/g, "%2b");
    expect(registry.scanText(upper).map((h) => h.label)).toContain("client-secret");
    expect(registry.scanText(lower).map((h) => h.label)).toContain("client-secret");
  });
});

describe("SecretRegistry", () => {
  it("refuses a secret shorter than 16 bytes", () => {
    const registry = new SecretRegistry();
    expect(() => registry.add("client-secret", bytes("sbcanary-abc"))).toThrow(/16/);
  });

  it("finds a secret in a longer text haystack", () => {
    const registry = new SecretRegistry();
    registry.add("client-secret", bytes(secret));
    const hits = registry.scanText("prefix " + secret + " suffix");
    expect(hits.map((hit) => hit.label)).toEqual(["client-secret"]);
  });

  it("finds a secret behind 1 and 2 filler bytes of a larger encoded structure", () => {
    const registry = new SecretRegistry();
    registry.add("data-key", bytes(secret));
    for (const filler of [1, 2]) {
      const wrapped = Buffer.concat([Buffer.alloc(filler, 0x7a), Buffer.from(secret), Buffer.alloc(3, 0x7a)]);
      // "==" belongs to the structure, not to the secret, so a haystack never carries it.
      const encoded = wrapped.toString("base64").replace(/=+$/, "");
      expect(registry.scanText("{\"wrapped\":\"" + encoded + "\"}").length, "filler " + filler).toBeGreaterThan(0);
    }
  });

  it("finds a secret in wrapped base64 once the whitespace is removed", () => {
    const registry = new SecretRegistry();
    registry.add("private-key", bytes(secret));
    const encoded = Buffer.from(secret).toString("base64");
    const wrapped = encoded.slice(0, 8) + "\n  " + encoded.slice(8);
    expect(registry.scanText(wrapped).length).toBeGreaterThan(0);
  });

  it("refuses a private-key PEM marker in rows and logs", () => {
    const registry = new SecretRegistry();
    const hits = registry.scanText("-----BEGIN EC PRIVATE KEY-----\nMFkw\n-----END EC PRIVATE KEY-----");
    expect(hits.map((hit) => hit.label)).toEqual(["private-key-marker"]);
  });

  it("reports the JSON pointer of the offending member for a receipt", () => {
    const registry = new SecretRegistry();
    registry.add("refresh-token", bytes(secret));
    const found = registry.scanReceipt({ cases: [{ id: "C1", note: "leaked " + secret }] });
    expect(found.pointers).toEqual(["/cases/0/note"]);
  });

  it("scans a buffer haystack without a text conversion", () => {
    const registry = new SecretRegistry();
    registry.add("data-key", bytes(secret));
    const haystack = Buffer.concat([Buffer.alloc(5, 0x01), Buffer.from(secret), Buffer.alloc(5, 0x02)]);
    expect(registry.scanBytes(haystack).map((hit) => hit.label)).toEqual(["data-key"]);
  });

  it("returns no hit for a clean haystack and stays within the scan budget", () => {
    const registry = new SecretRegistry();
    registry.add("client-secret", bytes(secret));
    const clean = "x".repeat(2_000_000);
    const started = process.hrtime.bigint();
    expect(registry.scanText(clean)).toEqual([]);
    const elapsedMs = Number(process.hrtime.bigint() - started) / 1e6;
    expect(elapsedMs).toBeLessThan(2000);
  });
});
