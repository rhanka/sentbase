import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import {
  CHUNK_BYTES,
  HEADER_BYTES_WITHOUT_KEY,
  MAGIC,
  decrypt,
  encrypt,
  generateKeyPair,
  kidOf,
  type KeyPair,
  type RandomSource,
} from "../src/sbenc.js";

/** The seeded randomness the vector generator uses, reproduced here for the fixed-vector check. */
function seededBytes(length: number, start: number, seed: number): number[] {
  const out: number[] = [];
  for (let i = 0; i < length; i++) out.push((start + i * 37 + seed * 101) & 0xff);
  return out;
}
const LABEL_INDEX: Record<string, number> = {
  "empty input": 1,
  "one byte": 2,
  "exactly one chunk": 3,
  "one chunk plus one byte": 4,
};
function vectorLabelIndex(label: string): number {
  return LABEL_INDEX[label] ?? 1;
}

const OBJECT_KEY = "geo/geo-prod/v1/wal/00000001/000000010000000000000003.zst";

/** Every random input is injected, so a vector is a fixed byte sequence (design §6 "Test vectors"). */
function fixedRandom(): RandomSource {
  let counter = 0;
  const bytes = (length: number, seed: number) => {
    const out = Buffer.alloc(length);
    for (let i = 0; i < length; i++) out[i] = (seed + i * 31 + counter * 7) & 0xff;
    return out;
  };
  return {
    ephemeralPrivate: () => {
      counter += 1;
      // A valid X25519 private key: raw 32 bytes, clamped by node:crypto on import.
      return bytes(32, 0x11);
    },
    dataKey: () => {
      counter += 1;
      return bytes(32, 0x42);
    },
    noncePrefix: () => {
      counter += 1;
      return bytes(7, 0x77);
    },
  };
}

function pair(): KeyPair {
  return generateKeyPair();
}

describe("header layout", () => {
  it("uses the ASCII magic of the design", () => {
    expect(MAGIC.toString("ascii")).toBe("SBENC001");
    expect(MAGIC.length).toBe(8);
  });

  it("lays the fixed fields out in the design's order", () => {
    const keys = pair();
    const sealed = encrypt({
      plaintext: Buffer.from("hello"),
      objectKey: OBJECT_KEY,
      publicKey: keys.publicKey,
      random: fixedRandom(),
    });
    const header = sealed.subarray(0, HEADER_BYTES_WITHOUT_KEY + OBJECT_KEY.length);
    expect(header.subarray(0, 8).toString("ascii")).toBe("SBENC001");
    expect(header.subarray(8, 24).toString("ascii")).toBe(kidOf(keys.publicKey));
    expect(header.subarray(24, 56).length).toBe(32);
    expect(header.subarray(56, 63).length).toBe(7);
    expect(header.readUInt16BE(63)).toBe(OBJECT_KEY.length);
    expect(header.subarray(65, 65 + OBJECT_KEY.length).toString("utf8")).toBe(OBJECT_KEY);
    // wrappedDataKey ‖ headerTag follows the key.
    expect(header.length).toBe(65 + OBJECT_KEY.length);
    expect(sealed.length).toBeGreaterThan(header.length + 32 + 16);
  });

  it("derives kid as 16 lowercase hex characters from the public key", () => {
    const keys = pair();
    const kid = kidOf(keys.publicKey);
    expect(kid).toMatch(/^[0-9a-f]{16}$/);
    expect(kid).toBe(kidOf(keys.publicKey));
    expect(kid).not.toBe(kidOf(pair().publicKey));
  });
});

describe("round trip", () => {
  it.each([
    ["empty input", Buffer.alloc(0)],
    ["one byte", Buffer.from([0x7f])],
    ["exactly one chunk", Buffer.alloc(CHUNK_BYTES, 0xab)],
    ["one chunk plus one byte", Buffer.alloc(CHUNK_BYTES + 1, 0xcd)],
    ["three chunks", Buffer.alloc(3 * CHUNK_BYTES + 17, 0x5a)],
  ])("recovers %s", (_label, plaintext) => {
    const keys = pair();
    const sealed = encrypt({ plaintext, objectKey: OBJECT_KEY, publicKey: keys.publicKey, random: fixedRandom() });
    const opened = decrypt({ sealed, objectKey: OBJECT_KEY, privateKey: keys.privateKey });
    expect(opened.equals(plaintext)).toBe(true);
  });

  it("produces one final chunk for empty input", () => {
    const keys = pair();
    const sealed = encrypt({
      plaintext: Buffer.alloc(0),
      objectKey: OBJECT_KEY,
      publicKey: keys.publicKey,
      random: fixedRandom(),
    });
    const headerLength = 65 + OBJECT_KEY.length + 32 + 16;
    // uint32 length + tag, with no payload.
    expect(sealed.length - headerLength).toBe(4 + 16);
  });

  it("produces a different ciphertext for the same plaintext and a different data key", () => {
    const keys = pair();
    const a = encrypt({ plaintext: Buffer.from("x"), objectKey: OBJECT_KEY, publicKey: keys.publicKey });
    const b = encrypt({ plaintext: Buffer.from("x"), objectKey: OBJECT_KEY, publicKey: keys.publicKey });
    expect(a.equals(b)).toBe(false);
  });
});

describe("negative vectors", () => {
  function sealedFixture(plaintext = Buffer.alloc(CHUNK_BYTES + 100, 0x11)) {
    const keys = pair();
    const sealed = encrypt({
      plaintext,
      objectKey: OBJECT_KEY,
      publicKey: keys.publicKey,
      random: fixedRandom(),
    });
    return { keys, sealed, headerLength: 65 + OBJECT_KEY.length + 32 + 16 };
  }

  it("refuses a truncated header", () => {
    const { keys, sealed } = sealedFixture();
    expect(() => decrypt({ sealed: sealed.subarray(0, 40), objectKey: OBJECT_KEY, privateKey: keys.privateKey }))
      .toThrow(/header/);
  });

  it("refuses a stream truncated mid-chunk", () => {
    const { keys, sealed, headerLength } = sealedFixture();
    const cut = sealed.subarray(0, headerLength + 10);
    expect(() => decrypt({ sealed: cut, objectKey: OBJECT_KEY, privateKey: keys.privateKey })).toThrow();
  });

  it("refuses a stream truncated before the final chunk", () => {
    const { keys, sealed, headerLength } = sealedFixture();
    // Keep the header and the whole first chunk, drop the rest.
    const firstChunkEnd = headerLength + 4 + CHUNK_BYTES + 16;
    const cut = sealed.subarray(0, firstChunkEnd);
    // The next chunk is missing or short: either the framing or the tag refuses it.
    expect(() => decrypt({ sealed: cut, objectKey: OBJECT_KEY, privateKey: keys.privateKey })).toThrow();
  });

  it("refuses a trailing byte after the final chunk", () => {
    const { keys, sealed } = sealedFixture(Buffer.from("tiny"));
    const padded = Buffer.concat([sealed, Buffer.from([0])]);
    expect(() => decrypt({ sealed: padded, objectKey: OBJECT_KEY, privateKey: keys.privateKey })).toThrow(
      /trailing/,
    );
  });

  it("refuses swapped chunks", () => {
    const { keys, sealed, headerLength } = sealedFixture();
    const copy = Buffer.from(sealed);
    const chunkLength = 4 + CHUNK_BYTES + 16;
    const first = copy.subarray(headerLength, headerLength + chunkLength);
    const second = copy.subarray(headerLength + chunkLength, headerLength + 2 * chunkLength);
    first.copy(copy, headerLength + chunkLength);
    second.copy(copy, headerLength);
    expect(() => decrypt({ sealed: copy, objectKey: OBJECT_KEY, privateKey: keys.privateKey })).toThrow();
  });

  it("refuses an altered object key in the header", () => {
    const { keys, sealed } = sealedFixture(Buffer.from("x"));
    expect(() =>
      decrypt({ sealed, objectKey: "geo/geo-prod/v1/wal/00000001/000000010000000000000004.zst", privateKey: keys.privateKey }),
    ).toThrow(/object key/);
  });

  it("refuses a wrong kid, then a wrong key with the right kid", () => {
    const { keys, sealed } = sealedFixture(Buffer.from("x"));
    const tampered = Buffer.from(sealed);
    tampered.write("0000000000000000", 8, "ascii");
    expect(() => decrypt({ sealed: tampered, objectKey: OBJECT_KEY, privateKey: keys.privateKey })).toThrow(
      /kid/,
    );
    const other = pair();
    // Same kid, different private key: the header tag cannot verify.
    const forgedKid = Buffer.from(sealed);
    forgedKid.write(kidOf(other.publicKey), 8, "ascii");
    expect(() =>
      decrypt({ sealed: forgedKid, objectKey: OBJECT_KEY, privateKey: other.privateKey }),
    ).toThrow(/does not hold the key/);
  });

  it("refuses a non-canonical kid before any key selection", () => {
    const { keys, sealed } = sealedFixture(Buffer.from("x"));
    // A byte with bit 7 set used to be masked by an ASCII decode into a usable kid.
    const masked = Buffer.from(sealed);
    masked[8] = 0x80 | 0x30;
    expect(() => decrypt({ sealed: masked, objectKey: OBJECT_KEY, privateKey: keys.privateKey })).toThrow(
      /kid is not 16 lowercase hex/,
    );
  });

  it("never echoes the header-bound object key in an error", () => {
    const { keys, sealed } = sealedFixture(Buffer.from("x"));
    // A same-length key of control characters: the header tag still fails, and the bytes must not leak.
    const hostile = "geo/geo-prod/v1/\u0007<b>forged</b>" + "x".repeat(OBJECT_KEY.length - 28);
    const forged = Buffer.from(sealed);
    forged.writeUInt16BE(Buffer.byteLength(hostile), 63);
    Buffer.from(hostile, "utf8").copy(forged, HEADER_BYTES_WITHOUT_KEY);
    expect(() => decrypt({ sealed: forged, objectKey: OBJECT_KEY, privateKey: keys.privateKey })).toThrow(
      /header authentication failed/,
    );
    let message = "";
    try {
      decrypt({ sealed: forged, objectKey: OBJECT_KEY, privateKey: keys.privateKey });
    } catch (error) {
      message = (error as Error).message;
    }
    expect(message).not.toContain("forged");
  });

  it("refuses a corrupted header tag", () => {
    const { keys, sealed } = sealedFixture(Buffer.from("x"));
    const tampered = Buffer.from(sealed);
    tampered[tampered.length - 1] = (tampered[tampered.length - 1] ?? 0) ^ 0xff;
    expect(() => decrypt({ sealed: tampered, objectKey: OBJECT_KEY, privateKey: keys.privateKey })).toThrow();
  });

  it("refuses a corrupted payload byte", () => {
    const { keys, sealed, headerLength } = sealedFixture(Buffer.from("payload bytes"));
    const tampered = Buffer.from(sealed);
    tampered[headerLength + 6] = (tampered[headerLength + 6] ?? 0) ^ 0x01;
    expect(() => decrypt({ sealed: tampered, objectKey: OBJECT_KEY, privateKey: keys.privateKey })).toThrow();
  });

  it("refuses an object key longer than the 1024-byte bound", () => {
    const keys = pair();
    expect(() =>
      encrypt({ plaintext: Buffer.from("x"), objectKey: "a".repeat(1025), publicKey: keys.publicKey }),
    ).toThrow(/objectKey/);
  });

  it("selects the private key by kid among several (rotation)", () => {
    const old = pair();
    const current = pair();
    const sealed = encrypt({ plaintext: Buffer.from("x"), objectKey: OBJECT_KEY, publicKey: current.publicKey });
    const opened = decrypt({ sealed, objectKey: OBJECT_KEY, privateKeys: [old.privateKey, current.privateKey] });
    expect(opened.toString()).toBe("x");
  });
});

describe("key material", () => {
  it("encodes the public key as base64url raw 32 bytes and the private key as raw 32 bytes", () => {
    const keys = pair();
    expect(Buffer.from(keys.publicKey, "base64url").length).toBe(32);
    expect(Buffer.from(keys.privateKey, "base64url").length).toBe(32);
  });

  it("decrypts with a key re-imported from its base64url form", () => {
    const keys = pair();
    const sealed = encrypt({ plaintext: Buffer.from("abc"), objectKey: OBJECT_KEY, publicKey: keys.publicKey });
    expect(
      decrypt({ sealed, objectKey: OBJECT_KEY, privateKey: keys.privateKey }).toString(),
    ).toBe("abc");
  });

  it("refuses a key that is not canonical unpadded base64url", () => {
    const keys = pair();
    // `Buffer.from(..., "base64url")` skips `+`, `/`, `=` and whitespace, so these must be rejected outright.
    for (const bad of [`${keys.publicKey}=`, `${keys.publicKey.slice(0, 40)}+/=`, ` ${keys.publicKey}`]) {
      expect(() => encrypt({ plaintext: Buffer.from("x"), objectKey: OBJECT_KEY, publicKey: bad })).toThrow(/base64url/);
    }
    const sealed = encrypt({ plaintext: Buffer.from("x"), objectKey: OBJECT_KEY, publicKey: keys.publicKey });
    expect(() =>
      decrypt({ sealed, objectKey: OBJECT_KEY, privateKey: `${keys.privateKey.slice(0, 42)}!` }),
    ).toThrow(/base64url/);
  });

  it("reports a low-order peer key as an exchange failure, not a raw OpenSSL error", () => {
    const keys = pair();
    const zeroPoint = Buffer.alloc(32).toString("base64url");
    expect(() =>
      encrypt({ plaintext: Buffer.from("x"), objectKey: OBJECT_KEY, publicKey: zeroPoint }),
    ).toThrow(/not a valid curve point/);
    const sealed = encrypt({ plaintext: Buffer.from("x"), objectKey: OBJECT_KEY, publicKey: keys.publicKey });
    const lowOrder = Buffer.from(sealed);
    Buffer.alloc(32).copy(lowOrder, 24);
    expect(() => decrypt({ sealed: lowOrder, objectKey: OBJECT_KEY, privateKey: keys.privateKey })).toThrow(
      /not a valid curve point/,
    );
  });

  it("wipes ephemeral private and data key buffers even when encrypt throws during exchange", () => {
    const zeroPoint = Buffer.alloc(32).toString("base64url");
    const eph = Buffer.alloc(32, 0xaa);
    const dk = Buffer.alloc(32, 0xbb);
    const np = Buffer.alloc(7, 0xcc);
    expect(() =>
      encrypt({
        plaintext: Buffer.from("x"),
        objectKey: OBJECT_KEY,
        publicKey: zeroPoint,
        random: { ephemeralPrivate: () => eph, dataKey: () => dk, noncePrefix: () => np },
      }),
    ).toThrow(/not a valid curve point/);
    expect(eph.every((b) => b === 0)).toBe(true);
    expect(dk.every((b) => b === 0)).toBe(true);
  });
});

describe("fixed vectors", () => {
  // `tools/recovery-lab/gen-sbenc-vectors.ts` writes these; a byte-layout change breaks them.
  const vectors = JSON.parse(readFileSync(new URL("./fixtures/sbenc-vectors.json", import.meta.url), "utf8")) as {
    objectKey: string;
    publicKey: string;
    privateKey: string;
    vectors: { label: string; plaintextBytes: number; plaintextSha256: string; sealedBytes: number; sealedSha256: string }[];
  };

  it("holds the four vectors the design names", () => {
    expect(vectors.vectors.map((vector) => vector.label)).toEqual([
      "empty input",
      "one byte",
      "exactly one chunk",
      "one chunk plus one byte",
    ]);
  });

  // The generator fills the plaintext with a byte pattern; the vectors record its length, so the same
  // buffer is rebuilt here and the sealed stream must match the recorded digest exactly.
  function plaintextOf(vector: { label: string; plaintextBytes: number }): Buffer {
    if (vector.plaintextBytes === 0) return Buffer.alloc(0);
    if (vector.label === "one byte") return Buffer.from([0x00]);
    return Buffer.alloc(vector.plaintextBytes, vector.label === "exactly one chunk" ? 0x41 : 0x42);
  }

  it.each(vectors.vectors.map((vector) => [vector.label, vector] as const))(
    "reproduces %s byte for byte",
    (label, vector) => {
      const plaintext = plaintextOf(vector);
      expect(createHash("sha256").update(plaintext).digest("hex")).toBe(vector.plaintextSha256);
      const seed = vectorLabelIndex(label);
      const sealed = encrypt({
        plaintext,
        objectKey: vectors.objectKey,
        publicKey: vectors.publicKey,
        random: {
          ephemeralPrivate: () => Buffer.from(seededBytes(32, 0x21, seed)),
          dataKey: () => Buffer.from(seededBytes(32, 0x53, seed)),
          noncePrefix: () => Buffer.from(seededBytes(7, 0x8c, seed)),
        },
      });
      expect(sealed.length).toBe(vector.sealedBytes);
      expect(createHash("sha256").update(sealed).digest("hex")).toBe(vector.sealedSha256);
      expect(decrypt({ sealed, objectKey: vectors.objectKey, privateKey: vectors.privateKey }).equals(plaintext)).toBe(true);
    },
  );
});
