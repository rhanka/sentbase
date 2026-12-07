/**
 * Model signing keys (§3.4 `jwks`).
 *
 * The private key never touches the database: it is wrapped by the KEK into an envelope, and the
 * envelope is what a row holds. `create()` publishes an inactive key, `activate()` refuses while
 * the propagation window is open, `sign()` refuses when no key is active, and `rewrap()` walks the
 * unpublished-then-published keys in id order so a rewrap interrupted halfway resumes where it
 * stopped.
 *
 * The AAD of an envelope binds the kid, the algorithm and the public JWK: a row moved to another
 * kid, or a public document rewritten, fails to unwrap.
 */

import {
  createCipheriv,
  createDecipheriv,
  createPrivateKey,
  generateKeyPairSync,
  createPublicKey,
  randomBytes,
  sign as cryptoSign,
  type KeyObject,
} from "node:crypto";
import type {
  EnvelopeReference,
  InstrumentedKekProviderV1,
  KekRef,
  PublicJwk,
  Result,
  SignedData,
  Tx,
} from "../../src/ports/index.js";
import { ok, refuse, type ModelClient } from "./session.js";

export interface JwksStore {
  create(): Promise<{ kid: string; publishedAt: Date }>;
  activate(kid: string): Promise<Result<{ kid: string }, "key_not_propagated" | "unknown_key">>;
  activeKid(): Promise<string | null>;
  listPublic(): Promise<PublicJwk[]>;
  sign(data: Uint8Array): Promise<Result<SignedData, "no_active_key" | "envelope_invalid" | "kek_unavailable">>;
  prune(): Promise<{ removed: string[] }>;
  rewrap(opts?: { limit?: number }): Promise<{ rewrapped: number; remaining: number }>;
  envelopeRefs(): Promise<EnvelopeReference[]>;
}

/** Unqualified: the session sets `search_path` to the run's schema. */
const SIGNING_KEYS = "l03_signing_keys";
const ALG = "ES256";
const WRAP_ALG = "A256GCM";

interface KeyRow {
  kid: string;
  alg: string;
  public_jwk: Record<string, string>;
  wrapped_key: Buffer;
  wrapped_dek: Buffer;
  aad: string;
  kek_provider: string;
  kek_id: string;
  kek_version: string;
  published_at: Date;
  activated_at: Date | null;
  superseded_at: Date | null;
  pruned_at: Date | null;
}

export interface JwksStoreOptions {
  session: {
    withTransaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T>;
  };
  query: (tx: Tx) => ModelClient;
  now: () => Date;
  kek: InstrumentedKekProviderV1;
  jwksPropagationSeconds: number;
  /** The access-token lifetime a retired key must keep verifying (`c5.keep-old`). */
  accessTokenTtlSeconds: number;
  /** The skew the host accepts on a token that has just expired. */
  verificationSkewSeconds: number;
  /**
   * Whether the KEK harness can serve `ref` at all, so a failure is reported as `kek_unavailable`
   * (the KEK is gone) rather than `envelope_invalid` (the row is corrupt).
   */
  kekAvailable?: (ref: KekRef) => Promise<boolean>;
  /** The error log the fixture drains into `c10.errors`. */
  logs?: string[];
}

/** The AAD of an envelope: kid, algorithm and the public document, in a fixed order. */
export function envelopeAad(kid: string, alg: string, jwk: Record<string, string>): Uint8Array {
  const canonical = Object.keys(jwk)
    .sort()
    .map((name) => JSON.stringify(name) + ":" + JSON.stringify(jwk[name]))
    .join(",");
  return new TextEncoder().encode(`l03-envelope\u0000${kid}\u0000${alg}\u0000{${canonical}}`);
}

/** Encrypts a PKCS#8 private key under a random 32-byte DEK with AES-256-GCM and AAD. */
export function sealPrivateKey(pkcs8: Uint8Array, dataKey: Uint8Array, aad: Uint8Array): Uint8Array {
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", Buffer.from(dataKey), nonce);
  cipher.setAAD(Buffer.from(aad));
  const encrypted = Buffer.concat([cipher.update(Buffer.from(pkcs8)), cipher.final()]);
  return new Uint8Array(Buffer.concat([nonce, cipher.getAuthTag(), encrypted]));
}

/** Decrypts a sealed PKCS#8 private key using the unwrapped DEK and AAD. */
export function openPrivateKey(sealed: Uint8Array, dataKey: Uint8Array, aad: Uint8Array): Uint8Array {
  const buf = Buffer.from(sealed);
  const nonce = buf.subarray(0, 12);
  const tag = buf.subarray(12, 28);
  const body = buf.subarray(28);
  const decipher = createDecipheriv("aes-256-gcm", Buffer.from(dataKey), nonce);
  decipher.setAAD(Buffer.from(aad));
  decipher.setAuthTag(tag);
  return new Uint8Array(Buffer.concat([decipher.update(body), decipher.final()]));
}

function keyRef(row: KeyRow): KekRef {
  return { providerId: row.kek_provider, keyId: row.kek_id, version: row.kek_version };
}

export function modelJwks(options: JwksStoreOptions): JwksStore {
  const { query, now, kek } = options;

  const rows = async (sql: string, values: readonly unknown[] = []): Promise<KeyRow[]> =>
    (await options.session.withTransaction(async (tx) => query(tx).query(sql, values))) as unknown as KeyRow[];

  const unwrapPrivate = async (row: KeyRow): Promise<{ key: KeyObject; der: Uint8Array; dataKey: Uint8Array } | null> => {
    try {
      const aad = envelopeAad(row.kid, row.alg, row.public_jwk);
      const dataKey = await kek.unwrap(keyRef(row), new Uint8Array(row.wrapped_dek), aad);
      const der = openPrivateKey(new Uint8Array(row.wrapped_key), dataKey, aad);
      return { key: createPrivateKey({ key: Buffer.from(der), format: "der", type: "pkcs8" }), der, dataKey };
    } catch {
      return null;
    }
  };

  /**
   * Why an envelope would not open: `kek_unavailable` when the KEK harness itself refuses the
   * version (retired, or no active version), `envelope_invalid` when the provider opens the version
   * but the row does not authenticate (`c5.aad`). §3.4 gives `sign` and `recover` both codes, and
   * `c6.no-recovery-without-kek` asserts the first one.
   */
  const unwrapFailure = async (row: KeyRow): Promise<"kek_unavailable" | "envelope_invalid"> =>
    options.kekAvailable !== undefined && !(await options.kekAvailable(keyRef(row))) ? "kek_unavailable" : "envelope_invalid";

  return {
    async create(): Promise<{ kid: string; publishedAt: Date }> {
      return options.session.withTransaction(async (tx) => {
        const client = query(tx);
        const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
        const jwk = publicKey.export({ format: "jwk" }) as Record<string, string>;
        const kid = "l03-" + jwk.x!.slice(0, 12);
        const document = { kty: jwk.kty!, crv: jwk.crv!, x: jwk.x!, y: jwk.y! };
        const der = new Uint8Array(privateKey.export({ format: "der", type: "pkcs8" }) as Buffer);
        const ref = await kek.activeKeyRef();
        const aad = envelopeAad(kid, ALG, document);
        const dataKey = new Uint8Array(randomBytes(32));
        const wrappedKey = sealPrivateKey(der, dataKey, aad);
        const wrappedDek = await kek.wrap(ref, dataKey, aad);
        const publishedAt = now();
        await client.query(
          `INSERT INTO "${SIGNING_KEYS}" (kid, alg, public_jwk, wrapped_key, wrapped_dek, aad,
                                          kek_provider, kek_id, kek_version, published_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
          [
            kid,
            ALG,
            JSON.stringify(document),
            Buffer.from(wrappedKey),
            Buffer.from(wrappedDek),
            WRAP_ALG,
            ref.providerId,
            ref.keyId,
            ref.version,
            publishedAt,
          ],
        );
        return { kid, publishedAt };
      });
    },

    async activate(kid) {
      const found = await rows(`SELECT * FROM "${SIGNING_KEYS}" WHERE kid = $1 AND pruned_at IS NULL`, [kid]);
      const row = found[0];
      if (row === undefined) return refuse("unknown_key");
      const propagated = row.published_at.getTime() + options.jwksPropagationSeconds * 1000;
      if (now().getTime() < propagated) return refuse("key_not_propagated");
      const activatedAt = now();
      await options.session.withTransaction(async (tx) => {
        await query(tx).query(
          `UPDATE "${SIGNING_KEYS}" SET superseded_at = $2
            WHERE activated_at IS NOT NULL AND superseded_at IS NULL AND pruned_at IS NULL AND kid <> $1`,
          [kid, activatedAt],
        );
        await query(tx).query(
          `UPDATE "${SIGNING_KEYS}" SET activated_at = $2, superseded_at = NULL WHERE kid = $1`,
          [kid, activatedAt],
        );
      });
      return ok({ kid });
    },

    async activeKid() {
      const found = await rows(
        `SELECT kid FROM "${SIGNING_KEYS}" WHERE activated_at IS NOT NULL AND pruned_at IS NULL ORDER BY activated_at DESC, kid DESC LIMIT 1`,
      );
      return found[0]?.kid ?? null;
    },

    async listPublic() {
      const found = await rows(`SELECT kid, alg, public_jwk FROM "${SIGNING_KEYS}" WHERE pruned_at IS NULL ORDER BY published_at, kid`);
      return found.map((row) => ({ kid: row.kid, alg: row.alg, jwk: { ...row.public_jwk } }));
    },

    async sign(data) {
      const active = await this.activeKid();
      if (active === null) return refuse("no_active_key");
      const found = await rows(`SELECT * FROM "${SIGNING_KEYS}" WHERE kid = $1`, [active]);
      const row = found[0];
      if (row === undefined) return refuse("no_active_key");
      const opened = await unwrapPrivate(row);
      if (opened === null) return refuse(await unwrapFailure(row));
      const signature = new Uint8Array(cryptoSign("sha256", data, { key: opened.key, dsaEncoding: "ieee-p1363" }));
      return ok({ kid: row.kid, alg: row.alg, signature });
    },

    async prune() {
      return options.session.withTransaction(async (tx) => {
        const client = query(tx);
        const holdSeconds = options.accessTokenTtlSeconds + options.verificationSkewSeconds;
        const stale = (await client.query(
          `SELECT kid FROM "${SIGNING_KEYS}"
            WHERE pruned_at IS NULL
              AND kid <> COALESCE(
                    (SELECT k2.kid FROM "${SIGNING_KEYS}" k2
                      WHERE k2.activated_at IS NOT NULL AND k2.pruned_at IS NULL
                      ORDER BY k2.activated_at DESC, k2.kid DESC LIMIT 1), '')
              AND superseded_at IS NOT NULL
              AND superseded_at + make_interval(secs => $1::int) <= $2::timestamptz
            ORDER BY kid`,
          [holdSeconds, now()],
        )) as unknown as Array<{ kid: string }>;
        const removed = stale.map((row) => row.kid);
        for (const kid of removed) {
          await client.query(`DELETE FROM "${SIGNING_KEYS}" WHERE kid = $1`, [kid]);
        }
        return { removed };
      });
    },

    async rewrap(opts = {}) {
      const limit = opts.limit ?? 100;
      return options.session.withTransaction(async (tx) => {
        const client = query(tx);
        const ref = await kek.activeKeyRef();
        const pending = (await client.query(
          `SELECT * FROM "${SIGNING_KEYS}"
            WHERE pruned_at IS NULL AND (kek_provider, kek_id, kek_version) <> ($1, $2, $3)
            ORDER BY published_at, kid LIMIT $4`,
          [ref.providerId, ref.keyId, ref.version, limit],
        )) as unknown as KeyRow[];
        let rewrapped = 0;
        for (const row of pending) {
          const opened = await unwrapPrivate(row);
          if (opened === null) continue;
          const aad = envelopeAad(row.kid, row.alg, row.public_jwk);
          const wrappedDek = await kek.wrap(ref, opened.dataKey, aad);
          await client.query(
            `UPDATE "${SIGNING_KEYS}"
                SET wrapped_dek = $2, kek_provider = $3, kek_id = $4, kek_version = $5
              WHERE kid = $1`,
            [row.kid, Buffer.from(wrappedDek), ref.providerId, ref.keyId, ref.version],
          );
          rewrapped += 1;
        }
        const remaining = (await client.query(
          `SELECT count(*)::int AS count FROM "${SIGNING_KEYS}"
            WHERE pruned_at IS NULL AND (kek_provider, kek_id, kek_version) <> ($1, $2, $3)`,
          [ref.providerId, ref.keyId, ref.version],
        )) as unknown as Array<{ count: number }>;
        return { rewrapped, remaining: Number(remaining[0]?.count ?? 0) };
      });
    },

    async envelopeRefs() {
      const found = await rows(`SELECT * FROM "${SIGNING_KEYS}" WHERE pruned_at IS NULL ORDER BY kid`);
      return found.map((row) => ({ kid: row.kid, kek: keyRef(row) }));
    },
  };
}

/** The public half of a stored private key, for a recovery check that must not trust the row. */
export function publicJwkOf(pkcs8: Uint8Array): Record<string, string> {
  const privateKey = createPrivateKey({ key: Buffer.from(pkcs8), format: "der", type: "pkcs8" });
  return createPublicKey(privateKey).export({ format: "jwk" }) as Record<string, string>;
}
