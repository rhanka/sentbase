import {
  createCipheriv,
  createDecipheriv,
  createHash,
  createPrivateKey,
  createPublicKey,
  diffieHellman,
  generateKeyPairSync,
  hkdfSync,
  randomBytes,
} from "node:crypto";
import type { KeyObject } from "node:crypto";

/**
 * `sbenc1`: client-side container for every archived object (design §6).
 *
 * The archive runner holds only the tenant's public key, so it can write and cannot read what it wrote.
 * The per-object random data key is wrapped with a key derived from a fresh ephemeral X25519 exchange,
 * using the full header (including the bucket-relative object key) as AAD; each payload chunk binds
 * `uint32(index) || finalFlag` in its AAD per design §6.
 */

export const MAGIC = Buffer.from("SBENC001", "ascii");
export const CHUNK_BYTES = 1_048_576;
export const MAX_OBJECT_KEY = 1024;
/** magic 8 + kid 16 + ephPub 32 + noncePrefix 7 + objectKeyLen 2 */
export const HEADER_BYTES_WITHOUT_KEY = 65;
const WRAP_INFO = Buffer.from("sbenc1-wrap-v1", "ascii");
const ZERO_SALT = Buffer.alloc(32);
const ZERO_NONCE = Buffer.alloc(12);
const TAG_BYTES = 16;
const MAX_CHUNKS = 0xffff_fffe;

export interface KeyPair {
  /** base64url(raw 32 bytes) */
  publicKey: string;
  /** base64url(raw 32 bytes) */
  privateKey: string;
}

export interface RandomSource {
  ephemeralPrivate(): Buffer;
  dataKey(): Buffer;
  noncePrefix(): Buffer;
}

export const systemRandom: RandomSource = {
  ephemeralPrivate: () => randomBytes(32),
  dataKey: () => randomBytes(32),
  noncePrefix: () => randomBytes(7),
};

export class SbencError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SbencError";
  }
}

export function generateKeyPair(): KeyPair {
  const { publicKey, privateKey } = generateKeyPairSync("x25519");
  return {
    publicKey: rawPublic(publicKey).toString("base64url"),
    privateKey: rawPrivate(privateKey).toString("base64url"),
  };
}

function rawPublic(key: KeyObject): Buffer {
  const jwk = key.export({ format: "jwk" }) as { x?: string };
  if (!jwk.x) throw new SbencError("not an X25519 public key");
  return Buffer.from(jwk.x, "base64url");
}

function rawPrivate(key: KeyObject): Buffer {
  const jwk = key.export({ format: "jwk" }) as { d?: string };
  if (!jwk.d) throw new SbencError("not an X25519 private key");
  return Buffer.from(jwk.d, "base64url");
}

function importPublic(raw: Buffer): KeyObject {
  if (raw.length !== 32) throw new SbencError("X25519 public key must be 32 raw bytes");
  return createPublicKey({ key: { kty: "OKP", crv: "X25519", x: raw.toString("base64url") }, format: "jwk" });
}

function importPrivate(raw: Buffer): KeyObject {
  if (raw.length !== 32) throw new SbencError("X25519 private key must be 32 raw bytes");
  // A JWK private key carries `x` as well as `d`, and a placeholder `x` is rejected by the OpenSSL behind
  // Node 26 ("Invalid JWK OKP key"). The PKCS#8 encoding holds only the scalar, so the public key is always
  // derived from `d` and no caller has to supply it.
  const der = pkcs8Of(raw);
  try {
    return createPrivateKey({ key: der, format: "der", type: "pkcs8" });
  } finally {
    der.fill(0);
  }
}

/** PKCS#8 wrapper of a raw X25519 private key: a fixed prefix, the 32-byte scalar, and a fixed suffix. */
const PKCS8_PREFIX = Buffer.from("302e020100300506032b656e04220420", "hex");

function pkcs8Of(raw: Buffer): Buffer {
  return Buffer.concat([PKCS8_PREFIX, raw]);
}

export function decodePublicKey(publicKey: string): Buffer {
  return decodeRawKey(publicKey, "public");
}

export function decodePrivateKey(privateKey: string): Buffer {
  return decodeRawKey(privateKey, "private");
}

/** Canonical base64url only: `Buffer.from` silently skips `+`, `/`, `=` and whitespace, and ignores
 * non-zero padding bits, so a malformed key could otherwise decode to 32 bytes of something else. */
const RAW_KEY_RE = /^[A-Za-z0-9_-]{43}$/;

function decodeRawKey(key: string, kind: "public" | "private"): Buffer {
  if (!RAW_KEY_RE.test(key)) {
    throw new SbencError(`${kind} key must be 43 characters of unpadded base64url`);
  }
  const raw = Buffer.from(key, "base64url");
  if (raw.length !== 32 || raw.toString("base64url") !== key) {
    throw new SbencError(`${kind} key must decode to 32 raw bytes`);
  }
  return raw;
}

/** `kid` = lowercase hex of the first 8 bytes of SHA-256(raw public key), 16 ASCII characters. */
export function kidOf(publicKey: string): string {
  return kidOfRaw(decodePublicKey(publicKey));
}

export function kidOfRaw(rawPublicKey: Buffer): string {
  return createHash("sha256").update(rawPublicKey).digest("hex").slice(0, 16);
}

function deriveWrapKey(shared: Buffer, ephPublic: Buffer, tenantPublic: Buffer): Buffer {
  // Reject a low-order public key, whose shared secret is all zeroes.
  if (shared.every((byte) => byte === 0)) throw new SbencError("X25519 produced an all-zero shared secret");
  const info = Buffer.concat([WRAP_INFO, ephPublic, tenantPublic]);
  return Buffer.from(hkdfSync("sha256", shared, ZERO_SALT, info, 32));
}

/** OpenSSL rejects a low-order point before `diffieHellman` returns, so its raw text is re-labelled. */
function exchange(privateKey: KeyObject, publicKey: KeyObject): Buffer {
  try {
    return diffieHellman({ privateKey, publicKey });
  } catch {
    throw new SbencError("X25519 exchange failed: the peer public key is not a valid curve point");
  }
}

function importPublicOrFail(raw: Buffer): KeyObject {
  try {
    return importPublic(raw);
  } catch {
    throw new SbencError("X25519 exchange failed: the peer public key is not a valid curve point");
  }
}

function u32(value: number): Buffer {
  const out = Buffer.alloc(4);
  out.writeUInt32BE(value >>> 0, 0);
  return out;
}

function chunkAad(index: number, finalFlag: number): Buffer {
  return Buffer.concat([u32(index), Buffer.from([finalFlag])]);
}

function chunkNonce(prefix: Buffer, index: number, finalFlag: number): Buffer {
  return Buffer.concat([prefix, u32(index), Buffer.from([finalFlag])]);
}

export interface EncryptInput {
  plaintext: Buffer;
  /** Bucket-relative object key, `<tenant>/<cluster>/v1/…`, no leading slash. */
  objectKey: string;
  publicKey: string;
  /** Tests inject fixed randomness; production uses `systemRandom`. */
  random?: RandomSource;
}

export function encrypt(input: EncryptInput): Buffer {
  const { plaintext, objectKey, publicKey } = input;
  const tenantPublic = decodePublicKey(publicKey);
  const keyBytes = Buffer.from(objectKey, "utf8");
  if (keyBytes.length === 0 || keyBytes.length > MAX_OBJECT_KEY) {
    throw new SbencError(`objectKey must be 1..${MAX_OBJECT_KEY} bytes`);
  }
  if (keyBytes.includes(0)) throw new SbencError("objectKey must be UTF-8 without NUL");
  const random = input.random ?? systemRandom;

  const dataKey = random.dataKey();
  const noncePrefix = random.noncePrefix();
  let ephPrivateRaw: Buffer | null = null;
  let shared: Buffer | null = null;
  let wrapKey: Buffer | null = null;
  try {
    if (dataKey.length !== 32) throw new SbencError("data key must be 32 bytes");
    if (noncePrefix.length !== 7) throw new SbencError("nonce prefix must be 7 bytes");

    ephPrivateRaw = random.ephemeralPrivate();
    if (ephPrivateRaw.length !== 32) throw new SbencError("ephemeral private key must be 32 bytes");
    const ephPrivate = importPrivate(ephPrivateRaw);
    const ephPublic = rawPublic(createPublicKey(ephPrivate));
    shared = exchange(ephPrivate, importPublicOrFail(tenantPublic));
    wrapKey = deriveWrapKey(shared, ephPublic, tenantPublic);

    const fixed = Buffer.concat([
      MAGIC,
      Buffer.from(kidOf(publicKey), "ascii"),
      ephPublic,
      noncePrefix,
      u16(keyBytes.length),
      keyBytes,
    ]);
    const wrapCipher = createCipheriv("aes-256-gcm", wrapKey, ZERO_NONCE);
    wrapCipher.setAAD(fixed);
    const wrapped = Buffer.concat([wrapCipher.update(dataKey), wrapCipher.final(), wrapCipher.getAuthTag()]);

    const chunks: Buffer[] = [fixed, wrapped];
    const chunkCount = Math.max(1, Math.ceil(plaintext.length / CHUNK_BYTES));
    if (chunkCount > MAX_CHUNKS) throw new SbencError("input too large for the chunk index space");
    for (let index = 0; index < chunkCount; index++) {
      const start = index * CHUNK_BYTES;
      const slice = plaintext.subarray(start, Math.min(start + CHUNK_BYTES, plaintext.length));
      const finalFlag = index === chunkCount - 1 ? 1 : 0;
      const cipher = createCipheriv("aes-256-gcm", dataKey, chunkNonce(noncePrefix, index, finalFlag));
      cipher.setAAD(chunkAad(index, finalFlag));
      const body = Buffer.concat([cipher.update(slice), cipher.final(), cipher.getAuthTag()]);
      chunks.push(u32(slice.length), body);
    }
    return Buffer.concat(chunks);
  } finally {
    // Every secret this call derived lives in process memory only; wipe it on every exit path.
    dataKey.fill(0);
    if (ephPrivateRaw) ephPrivateRaw.fill(0);
    if (shared) shared.fill(0);
    if (wrapKey) wrapKey.fill(0);
  }
}

function u16(value: number): Buffer {
  const out = Buffer.alloc(2);
  out.writeUInt16BE(value, 0);
  return out;
}

export interface DecryptInput {
  sealed: Buffer;
  /** The key that was requested from the store; it must equal the key bound in the header. */
  objectKey: string;
  privateKey?: string;
  privateKeys?: string[];
}

/**
 * Design §6 "Decryption MUST": select by kid, verify the header tag first, require the bound key to
 * match, reject oversized chunks, require consecutive indexes, exactly one final chunk, no trailing byte.
 * No plaintext of a chunk is released before its tag verifies.
 */
export function decrypt(input: DecryptInput): Buffer {
  const { sealed, objectKey } = input;
  const candidates = [...(input.privateKeys ?? []), ...(input.privateKey ? [input.privateKey] : [])];
  if (candidates.length === 0) throw new SbencError("no private key supplied");

  if (sealed.length < HEADER_BYTES_WITHOUT_KEY + 4 + TAG_BYTES) {
    throw new SbencError("header truncated");
  }
  if (!sealed.subarray(0, 8).equals(MAGIC)) throw new SbencError("not an sbenc1 object");
  // `latin1` maps every byte to one character, so a non-ASCII kid cannot be masked into a valid one.
  const kid = sealed.subarray(8, 24).toString("latin1");
  if (!/^[0-9a-f]{16}$/.test(kid)) throw new SbencError("header kid is not 16 lowercase hex characters");
  const ephPublic = sealed.subarray(24, 56);
  const noncePrefix = sealed.subarray(56, 63);
  const objectKeyLength = sealed.readUInt16BE(63);
  if (objectKeyLength < 1 || objectKeyLength > MAX_OBJECT_KEY) {
    throw new SbencError("header object key length out of range");
  }
  const headerEnd = HEADER_BYTES_WITHOUT_KEY + objectKeyLength;
  if (sealed.length < headerEnd + 32 + TAG_BYTES) throw new SbencError("header truncated");

  // Candidates are private keys; the kid is computed on the public key each one derives, so a caller
  // never has to carry the public half next to the private one.
  let privateKey: KeyObject | null = null;
  let tenantPublic: Buffer | null = null;
  for (const candidate of candidates) {
    const rawCandidate = decodePrivateKey(candidate);
    let imported: KeyObject;
    try {
      imported = importPrivate(rawCandidate);
    } finally {
      rawCandidate.fill(0);
    }
    const publicRaw = rawPublic(createPublicKey(imported));
    if (kidOfRaw(publicRaw) !== kid) continue;
    privateKey = imported;
    tenantPublic = publicRaw;
    break;
  }
  if (!privateKey || !tenantPublic) {
    throw new SbencError(`no key for kid ${kid}: this host does not hold the key`);
  }

  const fixed = sealed.subarray(0, headerEnd);
  let shared: Buffer | null = null;
  let wrapKey: Buffer | null = null;
  let dataKey: Buffer;
  try {
    shared = exchange(privateKey, importPublicOrFail(ephPublic));
    wrapKey = deriveWrapKey(shared, ephPublic, tenantPublic);
    const wrapped = sealed.subarray(headerEnd, headerEnd + 32 + TAG_BYTES);
    const unwrap = createDecipheriv("aes-256-gcm", wrapKey, ZERO_NONCE);
    unwrap.setAAD(fixed);
    unwrap.setAuthTag(wrapped.subarray(32));
    try {
      dataKey = Buffer.concat([unwrap.update(wrapped.subarray(0, 32)), unwrap.final()]);
    } catch {
      throw new SbencError(`header authentication failed for kid ${kid}: this host does not hold the key`);
    }
  } finally {
    if (shared) shared.fill(0);
    if (wrapKey) wrapKey.fill(0);
  }

  try {
    // Only now, with the header authenticated, may the bound object key be trusted enough to compare — and
    // even then it is never quoted back: it comes from an object the archive did not necessarily write.
    const boundKey = fixed.subarray(HEADER_BYTES_WITHOUT_KEY).toString("utf8");
    if (boundKey !== objectKey) {
      throw new SbencError("object key mismatch: the header binds another bucket key");
    }

    const parts: Buffer[] = [];
    let offset = headerEnd + 32 + TAG_BYTES;
    let index = 0;
    let sawFinal = false;
    while (offset < sealed.length) {
      if (sawFinal) throw new SbencError("trailing byte after the final chunk");
      if (sealed.length - offset < 4 + TAG_BYTES) throw new SbencError("chunk truncated");
      const length = sealed.readUInt32BE(offset);
      if (length > CHUNK_BYTES) throw new SbencError(`chunk ${index} declares ${length} bytes`);
      if (index === MAX_CHUNKS) throw new SbencError("chunk index space exhausted");
      const remaining = sealed.length - offset;
      // A final chunk is followed by nothing; any byte after it is the stream being longer than it claims.
      if (length < CHUNK_BYTES && remaining > 4 + length + TAG_BYTES && remaining < 4 + CHUNK_BYTES + TAG_BYTES) {
        throw new SbencError(`chunk ${index} truncated before the end, or a trailing byte`);
      }
      // A chunk is final exactly when it is the last bytes in the stream; every other one is full.
      const finalFlag = remaining === 4 + length + TAG_BYTES ? 1 : 0;
      if (finalFlag === 0 && length !== CHUNK_BYTES) {
        throw new SbencError(`chunk ${index} truncated before a full chunk`);
      }
      if (remaining < 4 + length + TAG_BYTES) {
        throw new SbencError(`chunk ${index} truncated`);
      }
      const body = sealed.subarray(offset + 4, offset + 4 + length);
      const tag = sealed.subarray(offset + 4 + length, offset + 4 + length + TAG_BYTES);
      const decipher = createDecipheriv("aes-256-gcm", dataKey, chunkNonce(noncePrefix, index, finalFlag));
      decipher.setAAD(chunkAad(index, finalFlag));
      decipher.setAuthTag(tag);
      let plain: Buffer;
      try {
        plain = Buffer.concat([decipher.update(body), decipher.final()]);
      } catch {
        throw new SbencError(`chunk ${index} failed authentication`);
      }
      parts.push(plain);
      offset += 4 + length + TAG_BYTES;
      if (finalFlag === 1) sawFinal = true;
      index += 1;
    }
    if (!sawFinal) throw new SbencError("stream ended before the final chunk");
    return Buffer.concat(parts);
  } finally {
    dataKey.fill(0);
  }
}
