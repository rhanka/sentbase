import { mkdtempSync, readFileSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { keygen } from "../src/keygen.js";
import { decrypt, encrypt, kidOf } from "../src/sbenc.js";

const made: string[] = [];
function tempPath(name: string): string {
  const dir = mkdtempSync(join(tmpdir(), "sbenc-keygen-"));
  made.push(dir);
  return join(dir, name);
}

afterEach(() => {
  for (const dir of made.splice(0)) rmSync(dir, { recursive: true, force: true });
});

describe("keygen", () => {
  it("writes the private key with mode 0600 and prints the public key and kid", () => {
    const out = tempPath("tenant.key");
    const result = keygen({ out, now: "2026-12-06T00:00:00Z" });
    expect(statSync(out).mode & 0o777).toBe(0o600);
    // The private key never appears in the result: only the file holds it.
    expect(readFileSync(out, "utf8").trim()).toMatch(/^[A-Za-z0-9_-]{43}$/);
    expect(result.kid).toBe(kidOf(result.publicKey));
    expect(result.kid).toMatch(/^[0-9a-f]{16}$/);
  });

  it("emits a value-free register line", () => {
    const result = keygen({ out: tempPath("k.key"), now: "2026-12-06T00:00:00Z", custodian: "geo" });
    expect(result.registerLine).toContain(`kid=${result.kid}`);
    expect(result.registerLine).toContain("custodian=geo");
    expect(result.registerLine).not.toContain(result.publicKey);
  });

  it("refuses to overwrite an existing key file", () => {
    const out = tempPath("k.key");
    keygen({ out, now: "2026-12-06T00:00:00Z" });
    expect(() => keygen({ out, now: "2026-12-06T00:00:00Z" })).toThrow(/refusing to overwrite/);
  });

  it("produces a key that actually decrypts what the public key encrypted", () => {
    const out = tempPath("k.key");
    const result = keygen({ out, now: "2026-12-06T00:00:00Z" });
    const objectKey = "geo/geo-prod/v1/base/b1/part-00001.zst.sbenc";
    const sealed = encrypt({ plaintext: Buffer.from("base part"), objectKey, publicKey: result.publicKey });
    const privateKey = readFileSync(out, "utf8").trim();
    expect(decrypt({ sealed, objectKey, privateKey }).toString()).toBe("base part");
  });
});
