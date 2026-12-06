// One-shot generator for packages/sentbase-recovery/test/fixtures/sbenc-vectors.json.
// Run through the repo toolchain: node --import tsx tools/recovery-lab/gen-sbenc-vectors.ts
import { createHash } from "node:crypto";
import { writeFileSync } from "node:fs";
import { encrypt, generateKeyPair, type RandomSource } from "../../packages/sentbase-recovery/src/sbenc.js";

const objectKey = "geo/geo-prod/v1/wal/00000001/000000010000000000000003.zst";
const keys = generateKeyPair();

function seeded(seed: number): RandomSource {
  const block = (length: number, start: number) => {
    const out = Buffer.alloc(length);
    for (let i = 0; i < length; i++) out[i] = (start + i * 37 + seed * 101) & 0xff;
    return out;
  };
  return {
    ephemeralPrivate: () => block(32, 0x21),
    dataKey: () => block(32, 0x53),
    noncePrefix: () => block(7, 0x8c),
  };
}

const inputs: { label: string; plaintext: Buffer }[] = [
  { label: "empty input", plaintext: Buffer.alloc(0) },
  { label: "one byte", plaintext: Buffer.from([0x00]) },
  { label: "exactly one chunk", plaintext: Buffer.alloc(1_048_576, 0x41) },
  { label: "one chunk plus one byte", plaintext: Buffer.alloc(1_048_577, 0x42) },
];

const vectors = inputs.map((input, index) => {
  const sealed = encrypt({
    plaintext: input.plaintext,
    objectKey,
    publicKey: keys.publicKey,
    random: seeded(index + 1),
  });
  return {
    label: input.label,
    plaintextBytes: input.plaintext.length,
    plaintextSha256: createHash("sha256").update(input.plaintext).digest("hex"),
    sealedBytes: sealed.length,
    sealedSha256: createHash("sha256").update(sealed).digest("hex"),
  };
});

writeFileSync(
  new URL("../../packages/sentbase-recovery/test/fixtures/sbenc-vectors.json", import.meta.url),
  JSON.stringify(
    {
      comment:
        "Fixed sbenc1 vectors (design §6): a change in the byte layout changes these digests. Test-only keys.",
      objectKey,
      publicKey: keys.publicKey,
      privateKey: keys.privateKey,
      vectors,
    },
    null,
    2,
  ) + "\n",
);
console.log("wrote", vectors.length, "vectors");
