/**
 * Model authorization codes (§3.4 `codes`).
 *
 * One-shot by construction: `redeem` claims the row with a single conditional `UPDATE … WHERE
 * consumed_at IS NULL`, so the row itself decides the race and two concurrent reclaims leave one
 * winner. A wrong binding refuses, and refuses *before* the claim, so a typo cannot burn the code;
 * an expired or already-consumed code refuses with the same `invalid_grant`, with no `ref`.
 */

import { createHash, timingSafeEqual } from "node:crypto";
import type { AuthCodeV1, RedeemQuery, Result, Tx } from "../../src/ports/index.js";
import { ok, refuse, type ModelClient } from "./session.js";

export interface CodeStore {
  save(tx: Tx, code: string, payload: AuthCodeV1): Promise<void>;
  redeem(tx: Tx, q: RedeemQuery): Promise<Result<AuthCodeV1, "invalid_grant">>;
}

/** Unqualified: the session sets `search_path` to the run's schema. */
const CODES = "l03_auth_codes";

interface CodeRow {
  code: string;
  client_id: string;
  principal_id: string;
  tenant_id: string | null;
  redirect_uri: string;
  scope: string;
  code_challenge: string;
  code_challenge_method: string;
  offline: boolean;
  expires_at: Date;
  consumed_at: Date | null;
}

export interface CodeStoreOptions {
  now: () => Date;
}

export function modelCodes(query: (tx: Tx) => ModelClient, options: CodeStoreOptions): CodeStore {
  // The row keeps a SHA-256 of the code, never the code itself: an authorization code is a bearer
  // credential for one redemption, and `c5.at-rest` / `c10.rows` refuse it at rest. Lookup hashes
  // the presented value, so the column still identifies a row uniquely.
  return {
    async save(tx: Tx, code: string, payload: AuthCodeV1): Promise<void> {
      await query(tx).query(
        `INSERT INTO "${CODES}" (code, client_id, principal_id, tenant_id, redirect_uri, scope,
                            code_challenge, code_challenge_method, offline, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
        [
          codeDigest(code),
          payload.clientId,
          payload.principalId,
          payload.tenantId,
          payload.redirectUri,
          payload.scope,
          payload.codeChallenge,
          payload.codeChallengeMethod,
          payload.offline,
          payload.expiresAt,
        ],
      );
    },

    async redeem(tx: Tx, q: RedeemQuery): Promise<Result<AuthCodeV1, "invalid_grant">> {
      const client = query(tx);
      const rows = await client.query(
        `SELECT code, client_id, principal_id, tenant_id, redirect_uri, scope, code_challenge,
                code_challenge_method, offline, expires_at, consumed_at
           FROM "${CODES}" WHERE code = $1`,
        [codeDigest(q.code)],
      );
      const row = rows[0] as CodeRow | undefined;
      if (row === undefined) return refuse("invalid_grant");
      if (row.consumed_at !== null) return refuse("invalid_grant");
      if (row.expires_at.getTime() <= options.now().getTime()) return refuse("invalid_grant");
      if (!sameText(row.client_id, q.clientId)) return refuse("invalid_grant");
      if (!sameText(row.redirect_uri, q.redirectUri)) return refuse("invalid_grant");
      if (!verifierMatches(q.codeVerifier, row.code_challenge)) return refuse("invalid_grant");
      const claimed = await client.query(
        `UPDATE "${CODES}" SET consumed_at = $2 WHERE code = $1 AND consumed_at IS NULL RETURNING code`,
        [codeDigest(q.code), options.now()],
      );
      if (claimed.length !== 1) return refuse("invalid_grant");
      return ok({
        clientId: row.client_id,
        principalId: row.principal_id,
        tenantId: row.tenant_id,
        redirectUri: row.redirect_uri,
        scope: row.scope,
        codeChallenge: row.code_challenge,
        codeChallengeMethod: "S256" as const,
        offline: row.offline,
        expiresAt: row.expires_at,
      });
    },
  };
}

/** The stored form of an authorization code: hex SHA-256, so the row never carries the secret. */
export function codeDigest(code: string): string {
  return createHash("sha256").update(code, "utf8").digest("hex");
}

function sameText(left: string, right: string): boolean {
  const a = Buffer.from(left, "utf8");
  const b = Buffer.from(right, "utf8");
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}

/** RFC 7636 §4.6: BASE64URL(SHA256(ASCII(verifier))) compared in constant time. */
export function verifierMatches(verifier: string, challenge: string): boolean {
  const computed = createHash("sha256").update(verifier, "ascii").digest("base64url");
  return sameText(computed, challenge);
}
