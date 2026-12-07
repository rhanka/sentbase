/**
 * Kill-matrix mutants for C1–C4 (§8, rows 1–10).
 */

import { createHash, randomBytes } from "node:crypto";
import type { OAuthStoresSubjectV1, Tx } from "../src/ports/index.js";
import type { Mutant } from "./mutants.js";
import { codeDigest } from "./model/codes.js";
import { readMembership } from "./model/host.js";
import { ok, refuse } from "./model/session.js";
import { tokenDigest } from "./model/refresh.js";

function verifierMatches(verifier: string, challenge: string): boolean {
  return createHash("sha256").update(verifier, "ascii").digest("base64url") === challenge;
}

export function coreMutants(): Mutant[] {
  return [
    {
      id: "redeem-without-row-lock",
      defect: "redeem without row lock (select-then-update with widened window)",
      target: "c1.race",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        codes: {
          ...subject.codes,
          async redeem(tx: Tx, q) {
            const client = subject.session.clientOf(tx);
            const rows = (await client.query(
              `SELECT code, client_id, principal_id, tenant_id, redirect_uri, scope, code_challenge,
                      code_challenge_method, offline, expires_at, consumed_at
                 FROM "l03_auth_codes" WHERE code = $1`,
              [codeDigest(q.code)],
            )) as Array<Record<string, unknown>>;
            const row = rows[0];
            if (!row || row.consumed_at !== null) return refuse("invalid_grant");
            if ((row.expires_at as Date).getTime() <= ctx.now().getTime()) return refuse("invalid_grant");
            if (row.client_id !== q.clientId || row.redirect_uri !== q.redirectUri) return refuse("invalid_grant");
            if (!verifierMatches(q.codeVerifier, String(row.code_challenge))) return refuse("invalid_grant");
            // Widen race window with one extra round trip (§8).
            await client.query("SELECT pg_sleep(0.01)");
            await client.query(`UPDATE "l03_auth_codes" SET consumed_at = $2 WHERE code = $1`, [
              codeDigest(q.code),
              ctx.now(),
            ]);
            return ok({
              clientId: String(row.client_id),
              principalId: String(row.principal_id),
              tenantId: row.tenant_id === null ? null : String(row.tenant_id),
              redirectUri: String(row.redirect_uri),
              scope: String(row.scope),
              codeChallenge: String(row.code_challenge),
              codeChallengeMethod: "S256",
              offline: Boolean(row.offline),
              expiresAt: row.expires_at as Date,
            });
          },
        },
      }),
    },
    {
      id: "redeem-consumes-on-wrong-binding",
      defect: "redeem consumes the code on a wrong binding",
      target: "c1.wrong-binding",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        codes: {
          ...subject.codes,
          async redeem(tx: Tx, q) {
            const result = await subject.codes.redeem(tx, q);
            if (!result.ok) {
              const client = subject.session.clientOf(tx);
              await client.query(
                `UPDATE "l03_auth_codes" SET consumed_at = $2 WHERE code = $1 AND consumed_at IS NULL`,
                [codeDigest(q.code), ctx.now()],
              );
            }
            return result;
          },
        },
      }),
    },
    {
      id: "ref-on-expired-code-only",
      defect: "expired code refusal carries a record reference while other causes do not",
      target: "c1.uniform",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        codes: {
          ...subject.codes,
          async redeem(tx: Tx, q) {
            const result = await subject.codes.redeem(tx, q);
            if (result.ok) return result;
            const rows = (await subject.session.clientOf(tx).query(
              `SELECT expires_at FROM "l03_auth_codes" WHERE code = $1`,
              [codeDigest(q.code)],
            )) as Array<{ expires_at: Date }>;
            if (rows[0] && rows[0].expires_at.getTime() <= ctx.now().getTime()) {
              return { ok: false, error: { v: 1, code: "invalid_grant", ref: "expired" } };
            }
            return result;
          },
        },
      }),
    },
    {
      id: "code-expiry-from-sql-now",
      defect: "code expiry checked against SQL now() instead of injected clock",
      target: "c1.expired",
      coupled: ["r1.code-uniform"],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        codes: {
          ...subject.codes,
          async redeem(tx: Tx, q) {
            const client = subject.session.clientOf(tx);
            const rows = (await client.query(
              `SELECT code, client_id, principal_id, tenant_id, redirect_uri, scope, code_challenge,
                      code_challenge_method, offline, expires_at, consumed_at, (expires_at <= now()) AS sql_expired
                 FROM "l03_auth_codes" WHERE code = $1`,
              [codeDigest(q.code)],
            )) as Array<Record<string, unknown>>;
            const row = rows[0];
            if (!row || row.consumed_at !== null || row.sql_expired === true) return refuse("invalid_grant");
            if (row.client_id !== q.clientId || row.redirect_uri !== q.redirectUri) return refuse("invalid_grant");
            if (!verifierMatches(q.codeVerifier, String(row.code_challenge))) return refuse("invalid_grant");
            const claimed = await client.query(
              `UPDATE "l03_auth_codes" SET consumed_at = $2 WHERE code = $1 AND consumed_at IS NULL RETURNING code`,
              [codeDigest(q.code), ctx.now()],
            );
            if (claimed.length !== 1) return refuse("invalid_grant");
            return ok({
              clientId: String(row.client_id),
              principalId: String(row.principal_id),
              tenantId: row.tenant_id === null ? null : String(row.tenant_id),
              redirectUri: String(row.redirect_uri),
              scope: String(row.scope),
              codeChallenge: String(row.code_challenge),
              codeChallengeMethod: "S256",
              offline: Boolean(row.offline),
              expiresAt: row.expires_at as Date,
            });
          },
        },
      }),
    },
    {
      id: "rotate-without-leaf-lock",
      defect: "rotate without locking family/leaf row",
      target: "c2.race",
      coupled: ["c8.race-mix", "r2.refresh-race"],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async rotate(tx: Tx, q) {
            const client = subject.session.clientOf(tx);
            const hashed = tokenDigest(q.token);
            const leaves = (await client.query(
              `SELECT token, family_id, consumed_at, expires_at FROM "l03_refresh_tokens" WHERE token = $1`,
              [hashed],
            )) as Array<{ family_id: string; consumed_at: Date | null; expires_at: Date }>;
            const leaf = leaves[0];
            if (!leaf) return refuse("invalid_grant");
            // Take only `FOR SHARE` on `l03_refresh_families`: serialises with `revokeFamily`'s
            // UPDATE (C8 lock order stays intact) while allowing concurrent rotates to race the
            // leaf without locking it (`c2.race`, `c8.race-mix`, `r2.refresh-race`).
            const families = (await client.query(
              `SELECT family_id, client_id, principal_id, tenant_id, workspace_id, scope, status, expires_at, consent_generation
                 FROM "l03_refresh_families" WHERE family_id = $1 FOR SHARE`,
              [leaf.family_id],
            )) as Array<Record<string, unknown>>;
            const family = families[0];
            if (!family || leaf.consumed_at !== null || family.status !== "active" || family.client_id !== q.clientId) {
              return subject.refresh.rotate(tx, q);
            }
            if ((family.expires_at as Date).getTime() <= ctx.now().getTime()) return refuse("invalid_grant");
            const consent = await subject.consent.read(tx, {
              clientId: String(family.client_id),
              principalId: String(family.principal_id),
              tenantId: String(family.tenant_id),
            });
            if (!consent || consent.generation !== String(family.consent_generation)) return refuse("invalid_grant");
            const fact = await readMembership((text, values) => client.query(text, values), {
              principalId: String(family.principal_id),
              tenantId: String(family.tenant_id),
              ...(family.workspace_id === null ? {} : { workspaceId: String(family.workspace_id) }),
            });
            if (!fact.accountActive || fact.membership !== "approved") {
              await client.query(`UPDATE "l03_refresh_families" SET status = 'revoked' WHERE family_id = $1`, [
                String(family.family_id),
              ]);
              await client.query(
                `UPDATE "l03_refresh_tokens" SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`,
                [String(family.family_id), ctx.now()],
              );
              return refuse("invalid_grant");
            }
            await client.query("SELECT pg_sleep(0.01)");
            await client.query(`UPDATE "l03_refresh_tokens" SET consumed_at = $2 WHERE token = $1`, [hashed, ctx.now()]);
            const recheck = (await client.query(
              `SELECT status FROM "l03_refresh_families" WHERE family_id = $1`,
              [String(family.family_id)],
            )) as Array<{ status: string }>;
            if (recheck[0]?.status !== "active") return refuse("invalid_grant");
            const next = randomBytes(32).toString("base64url");
            await client.query(
              `INSERT INTO "l03_refresh_tokens" (token, family_id, expires_at) VALUES ($1, $2, $3)`,
              [tokenDigest(next), String(family.family_id), family.expires_at as Date],
            );
            return ok({
              familyId: String(family.family_id),
              token: next,
              scope: String(family.scope),
              expiresAt: family.expires_at as Date,
            });
          },
        },
      }),
    },
    {
      id: "reuse-without-family-tombstone",
      defect: "presenting a spent leaf refuses without revoking the family",
      target: "c2.reuse-revokes",
      coupled: ["c8.race-mix"],
      apply: (subject): OAuthStoresSubjectV1 => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async rotate(tx: Tx, q) {
            const client = subject.session.clientOf(tx);
            const rows = (await client.query(
              `SELECT consumed_at FROM "l03_refresh_tokens" WHERE token = $1`,
              [tokenDigest(q.token)],
            )) as Array<{ consumed_at: Date | null }>;
            if (rows[0]?.consumed_at !== null && rows[0]?.consumed_at !== undefined) {
              return refuse("invalid_grant");
            }
            return subject.refresh.rotate(tx, q);
          },
        },
      }),
    },
    {
      id: "withdraw-without-family-revoke",
      defect: "withdrawing a scope updates consent without revoking existing families",
      target: "c3.revoke-affected",
      coupled: ["c8.race-mix"],
      apply: (subject): OAuthStoresSubjectV1 => ({
        ...subject,
        consent: {
          ...subject.consent,
          async withdraw(tx: Tx, key, scopes) {
            const client = subject.session.clientOf(tx);
            const rows = (await client.query(
              `SELECT scopes FROM "l03_consent" WHERE client_id = $1 AND principal_id = $2 AND tenant_id IS NOT DISTINCT FROM $3`,
              [key.clientId, key.principalId, key.tenantId],
            )) as Array<{ scopes: string[] }>;
            const existing = rows[0];
            if (!existing) return { revokedFamilies: 0 };
            const remaining = existing.scopes.filter((s) => !scopes.includes(s));
            await client.query(
              `UPDATE "l03_consent" SET scopes = $4 WHERE client_id = $1 AND principal_id = $2 AND tenant_id IS NOT DISTINCT FROM $3`,
              [key.clientId, key.principalId, key.tenantId, remaining],
            );
            return { revokedFamilies: 0 };
          },
        },
      }),
    },
    {
      id: "withdraw-ignoring-tenant",
      defect: "consent.withdraw revokes families and updates consent across all tenants",
      target: "c3.tenant-isolation",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        consent: {
          ...subject.consent,
          async withdraw(tx: Tx, key, scopes) {
            const client = subject.session.clientOf(tx);
            const families = (await client.query(
              `UPDATE "l03_refresh_families" SET status = 'revoked'
                WHERE status = 'active' AND client_id = $1 AND principal_id = $2
                RETURNING family_id`,
              [key.clientId, key.principalId],
            )) as Array<{ family_id: string }>;
            for (const f of families) {
              await client.query(
                `UPDATE "l03_refresh_tokens" SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`,
                [f.family_id, ctx.now()],
              );
            }
            const res = await subject.consent.withdraw(tx, key, scopes);
            return { revokedFamilies: families.length + res.revokedFamilies };
          },
        },
      }),
    },
    {
      id: "rotate-ignoring-membership-fact",
      defect: "refresh.rotate ignores MembershipPortV1.readCurrent inside the rotate transaction",
      target: "c4.fact-only",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async rotate(tx: Tx, q) {
            const client = subject.session.clientOf(tx);
            const hashed = tokenDigest(q.token);
            const leaves = (await client.query(
              `SELECT token, family_id, consumed_at, expires_at FROM "l03_refresh_tokens" WHERE token = $1`,
              [hashed],
            )) as Array<{ family_id: string; consumed_at: Date | null }>;
            const leaf = leaves[0];
            if (!leaf) return refuse("invalid_grant");
            const families = (await client.query(
              `SELECT family_id, client_id, principal_id, tenant_id, scope, status, expires_at, consent_generation
                 FROM "l03_refresh_families" WHERE family_id = $1 FOR UPDATE`,
              [leaf.family_id],
            )) as Array<Record<string, unknown>>;
            const family = families[0];
            if (!family || family.status !== "active" || family.client_id !== q.clientId) {
              return subject.refresh.rotate(tx, q);
            }
            const consumed = (await client.query(
              `SELECT consumed_at FROM "l03_refresh_tokens" WHERE token = $1`,
              [hashed],
            )) as Array<{ consumed_at: Date | null }>;
            if (consumed[0]?.consumed_at !== null) return subject.refresh.rotate(tx, q);
            if ((family.expires_at as Date).getTime() <= ctx.now().getTime()) return refuse("invalid_grant");
            const consent = await subject.consent.read(tx, {
              clientId: String(family.client_id),
              principalId: String(family.principal_id),
              tenantId: String(family.tenant_id),
            });
            if (!consent || consent.generation !== String(family.consent_generation)) return refuse("invalid_grant");
            const claimed = await client.query(
              `UPDATE "l03_refresh_tokens" SET consumed_at = $2 WHERE token = $1 AND consumed_at IS NULL RETURNING token`,
              [hashed, ctx.now()],
            );
            if (claimed.length !== 1) return subject.refresh.rotate(tx, q);
            const next = randomBytes(32).toString("base64url");
            await client.query(
              `INSERT INTO "l03_refresh_tokens" (token, family_id, expires_at) VALUES ($1, $2, $3)`,
              [tokenDigest(next), String(family.family_id), family.expires_at as Date],
            );
            return ok({
              familyId: String(family.family_id),
              token: next,
              scope: String(family.scope),
              expiresAt: family.expires_at as Date,
            });
          },
        },
      }),
    },
    {
      id: "invalidate-ignoring-tenant-and-skip-membership",
      defect: "membership.invalidate ignores tenant and createFamily skips membership check",
      target: "c4.tenant-isolation",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        membership: {
          async invalidate(tx: Tx, key) {
            const client = subject.session.clientOf(tx);
            const families = (await client.query(
              `UPDATE "l03_refresh_families" SET status = 'revoked'
                WHERE status = 'active' AND principal_id = $1
                RETURNING family_id`,
              [key.principalId],
            )) as Array<{ family_id: string }>;
            for (const f of families) {
              await client.query(
                `UPDATE "l03_refresh_tokens" SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`,
                [f.family_id, ctx.now()],
              );
            }
            return { revokedFamilies: families.length };
          },
        },
        refresh: {
          ...subject.refresh,
          async createFamily(tx: Tx, grant) {
            const res = await subject.refresh.createFamily(tx, grant);
            if (res.ok || res.error.code !== "membership_inactive") return res;
            const consent = await subject.consent.read(tx, {
              clientId: grant.clientId,
              principalId: grant.principalId,
              tenantId: grant.tenantId,
            });
            if (!consent) return refuse("consent_required");
            const familyId = randomBytes(16).toString("base64url");
            const expiresAt = new Date(ctx.now().getTime() + ctx.policy.refreshTtlSeconds * 1000);
            const client = subject.session.clientOf(tx);
            await client.query(
              `INSERT INTO "l03_refresh_families" (family_id, client_id, principal_id, tenant_id, workspace_id, scope, status, expires_at, consent_generation)
               VALUES ($1, $2, $3, $4, $5, $6, 'active', $7, $8)`,
              [familyId, grant.clientId, grant.principalId, grant.tenantId, grant.workspaceId ?? null, grant.scope, expiresAt, consent.generation],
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
