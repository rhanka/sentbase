import { describe, expect, it } from "vitest";
import { deepVerify, deepBlockedReason, type DeepBaseCrossCheck } from "../src/deep.js";
import { encrypt, generateKeyPair, kidOf } from "../src/sbenc.js";
import { sha256 } from "../src/backup.js";
import { zstdCompressSync } from "node:zlib";

const keys = generateKeyPair();

function sealedObject(objectKey: string, plaintext: string, pair = keys): Buffer {
  return encrypt({ plaintext: zstdCompressSync(Buffer.from(plaintext)), objectKey, publicKey: pair.publicKey });
}

const WAL = "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc";

describe("verify --deep", () => {
  it("authenticates every object and reports the kid", () => {
    const objects = [
      { name: WAL, sealed: sealedObject(WAL, "segment") },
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
    const sealed = sealedObject(WAL, "segment");
    const corrupted = Buffer.from(sealed);
    corrupted[corrupted.length - 20] = (corrupted[corrupted.length - 20] ?? 0) ^ 0xff;
    const otherKeys = generateKeyPair();
    const report = deepVerify({
      objects: [
        { name: WAL, sealed },
        { name: "acme/prod/v1/status/archiver.json.zst.sbenc", sealed: corrupted },
      ],
      privateKeys: [otherKeys.privateKey],
      expectedKid: kidOf(keys.publicKey),
    });
    expect(report.exitCode).toBe(3);
    // Both objects fail on their own: the wrong key does not authenticate either, and the corrupted one is
    // reported for its own reason instead of inheriting the first failure.
    expect(report.findings).toHaveLength(2);
    expect(report.findings[0]!.detail).toMatch(/no key for kid/);
    expect(report.findings[1]!.detail).toMatch(/no key for kid/);
  });

  it("authenticates an object written under a retired key and warns instead of failing", () => {
    // Key rotation: the object is intact under the old key, the configuration only names the new one.
    const retired = generateKeyPair();
    const report = deepVerify({
      objects: [{ name: WAL, sealed: sealedObject(WAL, "segment", retired) }],
      privateKeys: [keys.privateKey, retired.privateKey],
      expectedKid: kidOf(keys.publicKey),
    });
    expect(report.authenticated).toBe(1);
    expect(report.exitCode).toBe(0);
    expect(report.findings).toHaveLength(1);
    expect(report.findings[0]!.level).toBe(2);
    expect(report.findings[0]!.detail).toMatch(/rotate the archive key set/);
  });

  it("fails when the object's kid has no supplied key at all", () => {
    const report = deepVerify({
      objects: [{ name: WAL, sealed: sealedObject(WAL, "segment") }],
      privateKeys: [generateKeyPair().privateKey],
      expectedKid: kidOf(keys.publicKey),
    });
    expect(report.exitCode).toBe(3);
    expect(report.findings[0]!.level).toBe(3);
  });

  it("never quotes raw header bytes: a non-hex kid and a foreign magic are reported, not interpolated", () => {
    const sealed = Buffer.from(sealedObject(WAL, "segment"));
    const badKid = Buffer.from(sealed);
    badKid.write("ZZZZZZZZZZZZZZZZ", 8, "latin1");
    const badMagic = Buffer.from(sealed);
    badMagic.write("EVILMAGI", 0, "latin1");
    const report = deepVerify({
      objects: [
        { name: WAL, sealed: badKid },
        { name: "acme/prod/v1/status/archiver.json.zst.sbenc", sealed: badMagic },
      ],
      privateKeys: [keys.privateKey],
      expectedKid: kidOf(keys.publicKey),
    });
    expect(report.exitCode).toBe(3);
    expect(report.findings.map((finding) => finding.detail)).toEqual([
      `${WAL}: header kid is not 16 lowercase hex characters`,
      "acme/prod/v1/status/archiver.json.zst.sbenc: magic is not SBENC001: not an sbenc1 object",
    ]);
    for (const finding of report.findings) expect(finding.detail).not.toMatch(/ZZZZ|EVIL/);
  });

  it("decompresses an unencrypted archive instead of demanding a key", () => {
    expect(deepBlockedReason({ mode: "none", keyCount: 0 })).toBeNull();
    const report = deepVerify({
      mode: "none",
      objects: [
        { name: WAL, sealed: zstdCompressSync(Buffer.from("segment")) },
        { name: "acme/prod/v1/status/archiver.json", sealed: Buffer.from("not zstd at all") },
      ],
      privateKeys: [],
      expectedKid: "",
    });
    expect(report.authenticated).toBe(1);
    expect(report.exitCode).toBe(3);
    expect(report.findings[0]!.detail).toMatch(/acme\/prod\/v1\/status\/archiver\.json/);
  });

  it("cross-checks the cleartext manifest against the decompressed sealed manifest and checks part sha256/sizes", () => {
    const backupId = "20261205T100000Z-1a2b";
    const manifest = `acme/prod/v1/base/${backupId}/backup.json`;
    const sealedManifest = `${manifest}.sbenc`;
    const partKey = `acme/prod/v1/base/${backupId}/part-00000.zst.sbenc`;
    const partPlain = Buffer.from("tar-payload-bytes-0001");
    const partSealed = encrypt({
      plaintext: zstdCompressSync(partPlain),
      objectKey: partKey,
      publicKey: keys.publicKey,
    });
    const clearBytes = Buffer.from('{"backupId":"20261205T100000Z-1a2b","v":1}');
    const base: DeepBaseCrossCheck = {
      backupId,
      manifestName: manifest,
      cleartextManifest: clearBytes,
      sealedManifestName: sealedManifest,
      record: {
        backupId,
        parts: [
          {
            name: "part-00000.zst.sbenc",
            sha256: sha256(partSealed),
            plaintextBytes: partPlain.length,
            ciphertextBytes: partSealed.length,
          },
        ],
      },
    };

    // Matching cleartext, decompressed sealed manifest, and part sha256/plaintextBytes/ciphertextBytes pass.
    const clean = deepVerify({
      objects: [
        { name: sealedManifest, sealed: sealedObject(sealedManifest, clearBytes.toString("utf8")) },
        { name: partKey, sealed: partSealed },
      ],
      bases: [base],
      privateKeys: [keys.privateKey],
      expectedKid: kidOf(keys.publicKey),
    });
    expect(clean.findings).toEqual([]);
    expect(clean.exitCode).toBe(0);

    // Cleartext differs from decompressed sealed manifest -> level 3 manifest finding.
    const mismatch = deepVerify({
      objects: [
        { name: sealedManifest, sealed: sealedObject(sealedManifest, '{"backupId":"20261205T100000Z-1a2b","v":2}') },
        { name: partKey, sealed: partSealed },
      ],
      bases: [base],
      privateKeys: [keys.privateKey],
      expectedKid: kidOf(keys.publicKey),
    });
    expect(mismatch.exitCode).toBe(3);
    expect(mismatch.findings.some((f) => f.check === "manifest")).toBe(true);

    // Same-size validly re-encrypted replacement part -> caught by part sha256.
    const replacementPlain = Buffer.from("tar-payload-bytes-9999");
    const replacementSealed = encrypt({
      plaintext: zstdCompressSync(replacementPlain),
      objectKey: partKey,
      publicKey: keys.publicKey,
    });
    expect(replacementSealed.length).toBe(partSealed.length);
    const swapped = deepVerify({
      objects: [
        { name: sealedManifest, sealed: sealedObject(sealedManifest, clearBytes.toString("utf8")) },
        { name: partKey, sealed: replacementSealed },
      ],
      bases: [base],
      privateKeys: [keys.privateKey],
      expectedKid: kidOf(keys.publicKey),
    });
    expect(swapped.exitCode).toBe(3);
    expect(swapped.findings.some((f) => f.check === "part sha256")).toBe(true);

    // record.backupId !== directory backupId -> level 3 manifest finding.
    const badId = deepVerify({
      objects: [
        { name: sealedManifest, sealed: sealedObject(sealedManifest, clearBytes.toString("utf8")) },
        { name: partKey, sealed: partSealed },
      ],
      bases: [{ ...base, record: { ...base.record, backupId: "20261205T100000Z-ffff" } }],
      privateKeys: [keys.privateKey],
      expectedKid: kidOf(keys.publicKey),
    });
    expect(badId.exitCode).toBe(3);
    expect(badId.findings.some((f) => f.check === "manifest")).toBe(true);
  });
});
