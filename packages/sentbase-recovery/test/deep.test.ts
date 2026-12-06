import { describe, expect, it } from "vitest";
import { deepVerify, deepBlockedReason } from "../src/deep.js";
import { encrypt, generateKeyPair, kidOf } from "../src/sbenc.js";
import { zstdCompressSync } from "node:zlib";

const keys = generateKeyPair();

function sealedObject(objectKey: string, plaintext: string): Buffer {
  return encrypt({ plaintext: zstdCompressSync(Buffer.from(plaintext)), objectKey, publicKey: keys.publicKey });
}

describe("verify --deep", () => {
  it("authenticates every object and reports the kid", () => {
    const objects = [
      { name: "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc", sealed: sealedObject("acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc", "segment") },
      { name: "acme/prod/v1/status/archiver.json.zst.sbenc", sealed: sealedObject("acme/prod/v1/status/archiver.json.zst.sbenc", "{}") },
    ];
    const report = deepVerify({ objects, privateKeys: [keys.privateKey], expectedKid: kidOf(keys.publicKey) });
    expect(report.findings).toEqual([]);
    expect(report.exitCode).toBe(0);
    expect(report.authenticated).toBe(2);
  });

  it("refuses when no key is supplied and encryption is enabled", () => {
    const reason = deepBlockedReason({ mode: "sbenc1", keyCount: 0 });
    expect(reason).toMatch(/--key-env/);
  });

  it("reports a substitution: one object's ciphertext under another key", () => {
    const bound = "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc";
    const other = "acme/prod/v1/wal/00000001/000000010000000000000002.zst.sbenc";
    const report = deepVerify({
      objects: [{ name: other, sealed: sealedObject(bound, "segment") }],
      privateKeys: [keys.privateKey],
      expectedKid: kidOf(keys.publicKey),
    });
    expect(report.exitCode).toBe(3);
    expect(report.findings[0]!.detail).toMatch(/object key mismatch/);
  });

  it("reports a wrong key and a corrupted byte", () => {
    const name = "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc";
    const sealed = sealedObject(name, "segment");
    const corrupted = Buffer.from(sealed);
    corrupted[corrupted.length - 20] = (corrupted[corrupted.length - 20] ?? 0) ^ 0xff;
    const otherKeys = generateKeyPair();
    const report = deepVerify({
      objects: [
        { name, sealed },
        { name: "acme/prod/v1/status/archiver.json.zst.sbenc", sealed: corrupted },
      ],
      privateKeys: [otherKeys.privateKey],
      expectedKid: kidOf(keys.publicKey),
    });
    expect(report.exitCode).toBe(3);
    expect(report.findings).toHaveLength(2);
  });

  it("flags an object whose kid differs from the configured public key", () => {
    const name = "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc";
    const report = deepVerify({
      objects: [{ name, sealed: sealedObject(name, "segment") }],
      privateKeys: [keys.privateKey],
      expectedKid: "0000000000000000",
    });
    expect(report.exitCode).toBe(3);
    expect(report.findings[0]!.detail).toMatch(/kid/);
  });
});
