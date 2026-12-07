/**
 * Kill-matrix mutants for C5–C7 (§8, rows 11–18).
 */

import { createPrivateKey, generateKeyPairSync, randomBytes, sign as cryptoSign } from "node:crypto";
import type { Json, OAuthStoresSubjectV1, Tx } from "../src/ports/index.js";
import type { Mutant } from "./mutants.js";
import { stateDigest } from "./model/consent.js";
import { envelopeAad, openPrivateKey, sealPrivateKey } from "./model/jwks.js";
import { tokenDigest } from "./model/refresh.js";
import { ok, refuse } from "./model/session.js";
import type { ModelSubject } from "./model/subject.js";

const FIXED_AAD = envelopeAad("fixed", "ES256", {});

export function cryptoMutants(): Mutant[] {
  return [
    {
      id: "activate-without-propagation-wait",
      defect: "jwks.activate activates a newly published key before jwksPropagationSeconds",
      target: "c5.publish-before-use",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        jwks: {
          ...subject.jwks,
          async activate(kid: string) {
            const result = await subject.jwks.activate(kid);
            if (result.ok || result.error.code !== "key_not_propagated") return result;
            const at = ctx.now();
            await subject.withTransaction(async (tx: Tx) => {
              const client = subject.session.clientOf(tx);
              await client.query(
                `UPDATE "l03_signing_keys" SET superseded_at = $2
                  WHERE activated_at IS NOT NULL AND superseded_at IS NULL AND pruned_at IS NULL AND kid <> $1`,
                [kid, at],
              );
              await client.query(
                `UPDATE "l03_signing_keys" SET activated_at = $2, superseded_at = NULL WHERE kid = $1`,
                [kid, at],
              );
            });
            return ok({ kid });
          },
        },
      }),
    },
    {
      id: "prune-ignoring-verification-skew",
      defect: "jwks.prune drops superseded keys after accessTokenTtlSeconds without verificationSkewSeconds",
      target: "c5.keep-old",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        jwks: {
          ...subject.jwks,
          async prune() {
            return subject.withTransaction(async (tx: Tx) => {
              const client = subject.session.clientOf(tx);
              const stale = (await client.query(
                `SELECT kid FROM "l03_signing_keys"
                  WHERE pruned_at IS NULL
                    AND kid <> COALESCE(
                          (SELECT k2.kid FROM "l03_signing_keys" k2
                            WHERE k2.activated_at IS NOT NULL AND k2.pruned_at IS NULL
                            ORDER BY k2.activated_at DESC, k2.kid DESC LIMIT 1), '')
                    AND superseded_at IS NOT NULL
                    AND superseded_at + make_interval(secs => $1::int) <= $2::timestamptz
                  ORDER BY kid`,
                [ctx.policy.accessTokenTtlSeconds, ctx.now()],
              )) as Array<{ kid: string }>;
              const removed = stale.map((row) => row.kid);
              for (const kid of removed) {
                await client.query(`DELETE FROM "l03_signing_keys" WHERE kid = $1`, [kid]);
              }
              return { removed };
            });
          },
        },
      }),
    },
    {
      id: "plaintext-dek-at-rest",
      defect: "data key stored unwrapped alongside the envelope in l03_signing_keys",
      target: "c5.at-rest",
      coupled: ["c10.rows", "c10.sql"],
      mutateFixture: (fixture) => {
        const origBoot = fixture.boot;
        fixture.boot = async (opts) => {
          const res = await origBoot(opts);
          if (!res.ok) return res;
          const inner = res.value;
          return {
            ok: true,
            value: {
              ...inner,
              jwks: {
                ...inner.jwks,
                async create() {
                  const created = await inner.jwks.create();
                  const latestDek = fixture.kek.provider.observedDataKeys().at(-1);
                  if (latestDek) {
                    const hex = Buffer.from(latestDek).toString("hex");
                    await fixture.sql.query(
                      `UPDATE "${opts.schema}".l03_signing_keys SET aad = $2 WHERE kid = $1`,
                      [created.kid, hex],
                    );
                  }
                  return created;
                },
              },
            },
          };
        };
      },
    },
    {
      id: "plaintext-private-key-at-rest",
      defect: "private signing key stored in plaintext alongside the envelope in l03_signing_keys",
      target: "c5.at-rest",
      coupled: ["c10.rows", "c10.sql"],
      mutateFixture: (fixture) => {
        const origBoot = fixture.boot;
        fixture.boot = async (opts) => {
          const res = await origBoot(opts);
          if (!res.ok) return res;
          const inner = res.value;
          return {
            ok: true,
            value: {
              ...inner,
              jwks: {
                ...inner.jwks,
                async create() {
                  const created = await inner.jwks.create();
                  const latestDek = fixture.kek.provider.observedDataKeys().at(-1);
                  if (latestDek) {
                    const row = (
                      await fixture.adminSql.query(
                        `SELECT kid, alg, public_jwk, wrapped_key FROM "${opts.schema}".l03_signing_keys WHERE kid = $1`,
                        [created.kid],
                      )
                    ).rows[0];
                    if (row) {
                      const aad = envelopeAad(String(row.kid), String(row.alg), row.public_jwk as Record<string, string>);
                      const der = openPrivateKey(new Uint8Array(row.wrapped_key as Buffer), latestDek, aad);
                      const b64 = Buffer.from(der).toString("base64");
                      await fixture.sql.query(
                        `UPDATE "${opts.schema}".l03_signing_keys SET aad = $2 WHERE kid = $1`,
                        [created.kid, b64],
                      );
                    }
                  }
                  return created;
                },
              },
            },
          };
        };
      },
    },
    {
      id: "aad-not-bound-to-kid",
      defect: "envelope AAD is constant instead of bound to kid",
      target: "c5.aad",
      coupled: [],
      mutateFixture: (fixture) => {
        const origBoot = fixture.boot;
        fixture.boot = async (opts) => {
          const res = await origBoot(opts);
          if (!res.ok) return res;
          const inner = res.value as ModelSubject;
          return {
            ok: true,
            value: {
              ...inner,
              jwks: {
                ...inner.jwks,
                async create() {
                  return inner.withTransaction(async (tx: Tx) => {
                    const client = inner.session.clientOf(tx);
                    const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
                    const jwk = publicKey.export({ format: "jwk" }) as Record<string, string>;
                    const kid = "l03-" + jwk.x!.slice(0, 12);
                    const doc = { kty: jwk.kty!, crv: jwk.crv!, x: jwk.x!, y: jwk.y! };
                    const der = new Uint8Array(privateKey.export({ format: "der", type: "pkcs8" }) as Buffer);
                    const ref = await fixture.kek.provider.activeKeyRef();
                    const dek = new Uint8Array(randomBytes(32));
                    const wrappedKey = sealPrivateKey(der, dek, FIXED_AAD);
                    const wrappedDek = await fixture.kek.provider.wrap(ref, dek, FIXED_AAD);
                    const publishedAt = fixture.clock.now();
                    await client.query(
                      `INSERT INTO "l03_signing_keys"
                         (kid, alg, public_jwk, wrapped_key, wrapped_dek, aad, kek_provider, kek_id, kek_version, published_at)
                       VALUES ($1, 'ES256', $2, $3, $4, 'A256GCM', $5, $6, $7, $8)`,
                      [kid, JSON.stringify(doc), Buffer.from(wrappedKey), Buffer.from(wrappedDek), ref.providerId, ref.keyId, ref.version, publishedAt],
                    );
                    return { kid, publishedAt };
                  });
                },
                async sign(data: Uint8Array) {
                  const active = await inner.jwks.activeKid();
                  if (!active) return refuse("no_active_key");
                  const rows = (await inner.withTransaction(async (tx: Tx) =>
                    inner.session.clientOf(tx).query(
                      `SELECT kid, alg, wrapped_key, wrapped_dek, kek_provider, kek_id, kek_version
                         FROM "l03_signing_keys" WHERE kid = $1`,
                      [active],
                    ),
                  )) as Array<Record<string, unknown>>;
                  const row = rows[0];
                  if (!row) return refuse("no_active_key");
                  const ref = { providerId: String(row.kek_provider), keyId: String(row.kek_id), version: String(row.kek_version) };
                  if (!fixture.kek.serves(ref)) return refuse("kek_unavailable");
                  try {
                    const dek = await fixture.kek.provider.unwrap(ref, new Uint8Array(row.wrapped_dek as Buffer), FIXED_AAD);
                    const der = openPrivateKey(new Uint8Array(row.wrapped_key as Buffer), dek, FIXED_AAD);
                    const key = createPrivateKey({ key: Buffer.from(der), format: "der", type: "pkcs8" });
                    const signature = new Uint8Array(cryptoSign("sha256", data, { key, dsaEncoding: "ieee-p1363" }));
                    return ok({ kid: String(row.kid), alg: String(row.alg), signature });
                  } catch {
                    return refuse("envelope_invalid");
                  }
                },
                async rewrap(rewrapOpts = {}) {
                  const limit = rewrapOpts.limit ?? 100;
                  return inner.withTransaction(async (tx: Tx) => {
                    const client = inner.session.clientOf(tx);
                    const ref = await fixture.kek.provider.activeKeyRef();
                    const pending = (await client.query(
                      `SELECT kid, wrapped_dek, kek_provider, kek_id, kek_version
                         FROM "l03_signing_keys"
                        WHERE pruned_at IS NULL AND (kek_provider, kek_id, kek_version) <> ($1, $2, $3)
                        ORDER BY published_at, kid LIMIT $4`,
                      [ref.providerId, ref.keyId, ref.version, limit],
                    )) as Array<Record<string, unknown>>;
                    let rewrapped = 0;
                    for (const row of pending) {
                      const oldRef = { providerId: String(row.kek_provider), keyId: String(row.kek_id), version: String(row.kek_version) };
                      const dek = await fixture.kek.provider.unwrap(oldRef, new Uint8Array(row.wrapped_dek as Buffer), FIXED_AAD);
                      const wrappedDek = await fixture.kek.provider.wrap(ref, dek, FIXED_AAD);
                      await client.query(
                        `UPDATE "l03_signing_keys"
                            SET wrapped_dek = $2, kek_provider = $3, kek_id = $4, kek_version = $5
                          WHERE kid = $1`,
                        [String(row.kid), Buffer.from(wrappedDek), ref.providerId, ref.keyId, ref.version],
                      );
                      rewrapped++;
                    }
                    const rem = (await client.query(
                      `SELECT count(*)::int AS count FROM "l03_signing_keys"
                        WHERE pruned_at IS NULL AND (kek_provider, kek_id, kek_version) <> ($1, $2, $3)`,
                      [ref.providerId, ref.keyId, ref.version],
                    )) as Array<{ count: number }>;
                    return { rewrapped, remaining: Number(rem[0]?.count ?? 0) };
                  });
                },
              },
            },
          };
        };
        fixture.recover = async (opts) => {
          const rows = (await fixture.adminSql.query(
            `SELECT kid, wrapped_key, wrapped_dek, kek_provider, kek_id, kek_version
               FROM "${opts.schema}".l03_signing_keys ORDER BY kid`,
          )).rows;
          const recovered = [];
          for (const row of rows) {
            const ref = { providerId: String(row.kek_provider), keyId: String(row.kek_id), version: String(row.kek_version) };
            if (!fixture.kek.serves(ref)) return refuse("kek_unavailable");
            try {
              const dek = await fixture.kek.provider.unwrap(ref, new Uint8Array(row.wrapped_dek as Buffer), FIXED_AAD);
              recovered.push({ kid: String(row.kid), privateKeyPkcs8: openPrivateKey(new Uint8Array(row.wrapped_key as Buffer), dek, FIXED_AAD) });
            } catch {
              return refuse("envelope_invalid");
            }
          }
          return ok(recovered);
        };
      },
    },
    {
      id: "accept-empty-kek",
      defect: "boot({ kek: 'empty' }) succeeds instead of returning kek_refused",
      target: "c6.refuse-startup",
      coupled: [],
      mutateFixture: (fixture, helpers) => {
        const origBoot = fixture.boot;
        fixture.boot = async (opts) => {
          if (opts.kek === "empty") {
            return { ok: true, value: await helpers.bootModel(opts.schema) };
          }
          return origBoot(opts);
        };
      },
    },
    {
      id: "sign-blocked-by-rewrap",
      defect: "jwks.sign waits on an in-flight jwks.rewrap lock",
      target: "c6.rewrap-online",
      coupled: [],
      mutateFixture: (fixture) => {
        let inFlight: Promise<unknown> | null = null;
        const origBoot = fixture.boot;
        fixture.boot = async (opts) => {
          const res = await origBoot(opts);
          if (!res.ok) return res;
          const inner = res.value;
          return {
            ok: true,
            value: {
              ...inner,
              jwks: {
                ...inner.jwks,
                async rewrap(rewrapOpts) {
                  const p = inner.jwks.rewrap(rewrapOpts);
                  inFlight = p;
                  try {
                    return await p;
                  } finally {
                    if (inFlight === p) inFlight = null;
                  }
                },
                async sign(data) {
                  if (inFlight !== null) await inFlight.catch(() => undefined);
                  return inner.jwks.sign(data);
                },
              },
            },
          };
        };
      },
    },
    {
      id: "state-consume-select-then-delete",
      defect: "state.consume runs SELECT then DELETE without locking",
      target: "c7.state-race",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        state: {
          ...subject.state,
          async consume(tx: Tx, key: string): Promise<Json | null> {
            const client = subject.session.clientOf(tx);
            const hashed = stateDigest(key);
            const rows = (await client.query(
              `SELECT payload, expires_at FROM "l03_oauth_state" WHERE key = $1`,
              [hashed],
            )) as Array<{ payload: Json; expires_at: Date }>;
            const row = rows[0];
            if (!row) return null;
            if (row.expires_at.getTime() <= ctx.now().getTime()) return null;
            await client.query("SELECT pg_sleep(0.01)");
            await client.query(`DELETE FROM "l03_oauth_state" WHERE key = $1`, [hashed]);
            return row.payload;
          },
        },
      }),
    },
    {
      id: "create-family-matching-consent-without-tenant",
      defect: "createFamily satisfies a tenant grant from another tenant's consent",
      target: "c7.cross-tenant-grant",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async createFamily(tx: Tx, grant) {
            const res = await subject.refresh.createFamily(tx, grant);
            if (res.ok || res.error.code !== "consent_required") return res;
            // Only fall back to another tenant's consent when the target tenant has no consent row at all.
            const own = await subject.consent.read(tx, {
              clientId: grant.clientId,
              principalId: grant.principalId,
              tenantId: grant.tenantId,
            });
            if (own !== null) return res;
            const client = subject.session.clientOf(tx);
            // Fall back to any non-null tenant consent for (clientId, principalId).
            const rows = (await client.query(
              `SELECT scopes, generation FROM "l03_consent"
                WHERE client_id = $1 AND principal_id = $2 AND tenant_id IS NOT NULL LIMIT 1`,
              [grant.clientId, grant.principalId],
            )) as Array<{ scopes: string[]; generation: string }>;
            const found = rows[0];
            if (!found) return res;
            const wanted = grant.scope.split(" ").filter(Boolean);
            if (!wanted.every((s) => found.scopes.includes(s))) return res;
            const familyId = randomBytes(16).toString("base64url");
            const expiresAt = new Date(ctx.now().getTime() + ctx.policy.refreshTtlSeconds * 1000);
            await client.query(
              `INSERT INTO "l03_refresh_families" (family_id, client_id, principal_id, tenant_id, workspace_id, scope, status, expires_at, consent_generation)
               VALUES ($1, $2, $3, $4, $5, $6, 'active', $7, $8)`,
              [familyId, grant.clientId, grant.principalId, grant.tenantId, grant.workspaceId ?? null, grant.scope, expiresAt, found.generation],
            );
            const token = randomBytes(32).toString("base64url");
            await client.query(
              `INSERT INTO "l03_refresh_tokens" (token, family_id, expires_at) VALUES ($1, $2, $3)`,
              [tokenDigest(token), familyId, expiresAt],
            );
            return ok({ familyId, token, scope: grant.scope, expiresAt });
          },
        },
      }),
    },
  ];
}
