/**
 * Model consent and state (§3.4 `consent`, `state`).
 *
 * Consent is keyed by all three members — client, principal, tenant — because a key that omits the
 * tenant hands an alpha grant to a beta request (`c7.cross-tenant-grant`). A `null` tenant is a
 * distinct key, not a wildcard (`c7.tenantless`).
 *
 * State is consumed by `DELETE … RETURNING`: the row leaves the table in the same statement that
 * reads it, so a rollback puts it back and two racers cannot both see it.
 */

import type { ConsentKey, Json, Tx } from "../../src/ports/index.js";
import { createHash, randomBytes } from "node:crypto";
import type { ModelClient } from "./session.js";

/** State keys are hashed before touching SQL or storage so `c10.sql`/`c10.rows` stay clean. */
export function stateDigest(key: string): string {
  return createHash("sha256").update(key, "utf8").digest("hex");
}

export interface ConsentStore {
  grant(tx: Tx, key: ConsentKey, scopes: string[]): Promise<{ generation: string }>;
  withdraw(tx: Tx, key: ConsentKey, scopes: string[]): Promise<{ revokedFamilies: number }>;
  read(tx: Tx, key: ConsentKey): Promise<{ scopes: string[]; generation: string } | null>;
}

export interface StateStore {
  save(tx: Tx, key: string, payload: Json, ttlSec: number): Promise<void>;
  consume(tx: Tx, key: string): Promise<Json | null>;
}

/** Unqualified: the session sets `search_path` to the run's schema. */
const CONSENT = "l03_consent";
const STATE = "l03_oauth_state";

export function generation(): string {
  return randomBytes(9).toString("base64url");
}

export interface ConsentStoreOptions {
  query: (tx: Tx) => ModelClient;
  /** Revokes the families a withdrawn scope or a membership fact has invalidated. */
  revokeFamilies: (
    tx: Tx,
    selector: { clientId?: string; principalId?: string; tenantId?: string },
  ) => Promise<number>;
}

export function modelConsent(options: ConsentStoreOptions): ConsentStore {
  return {
    async grant(tx, key, scopes): Promise<{ generation: string }> {
      const next = generation();
      await options.query(tx).query(
        `INSERT INTO "${CONSENT}" (client_id, principal_id, tenant_id, scopes, generation)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (client_id, principal_id, COALESCE(tenant_id, ''))
         DO UPDATE SET scopes = EXCLUDED.scopes, generation = EXCLUDED.generation`,
        [key.clientId, key.principalId, key.tenantId, scopes, next],
      );
      return { generation: next };
    },

    async withdraw(tx, key, scopes): Promise<{ revokedFamilies: number }> {
      const client = options.query(tx);
      const rows = (await client.query(
        `SELECT scopes FROM "${CONSENT}" WHERE client_id = $1 AND principal_id = $2 AND tenant_id IS NOT DISTINCT FROM $3`,
        [key.clientId, key.principalId, key.tenantId],
      )) as unknown as Array<{ scopes: string[] }>;
      const existing = rows[0];
      if (existing === undefined) return { revokedFamilies: 0 };
      const remaining = existing.scopes.filter((name) => !scopes.includes(name));
      const revoked = await options.revokeFamilies(tx, where(key));
      if (remaining.length === 0) {
        await client.query(
          `DELETE FROM "${CONSENT}" WHERE client_id = $1 AND principal_id = $2 AND tenant_id IS NOT DISTINCT FROM $3`,
          [key.clientId, key.principalId, key.tenantId],
        );
      } else {
        await client.query(
          `UPDATE "${CONSENT}" SET scopes = $4, generation = $5
            WHERE client_id = $1 AND principal_id = $2 AND tenant_id IS NOT DISTINCT FROM $3`,
          [key.clientId, key.principalId, key.tenantId, remaining, generation()],
        );
      }
      return { revokedFamilies: revoked };
    },

    async read(tx, key) {
      const rows = (await options.query(tx).query(
        `SELECT scopes, generation FROM "${CONSENT}"
          WHERE client_id = $1 AND principal_id = $2 AND tenant_id IS NOT DISTINCT FROM $3`,
        [key.clientId, key.principalId, key.tenantId],
      )) as unknown as Array<{ scopes: string[]; generation: string }>;
      const row = rows[0];
      if (row === undefined) return null;
      return { scopes: [...row.scopes], generation: row.generation };
    },
  };
}

/** The tenant-less key must not match a tenant, and a tenant must not match the null key. */
function where(key: ConsentKey): { clientId: string; principalId: string; tenantId?: string } {
  return {
    clientId: key.clientId,
    principalId: key.principalId,
    ...(key.tenantId === null ? {} : { tenantId: key.tenantId }),
  };
}

export function modelState(options: { query: (tx: Tx) => ModelClient; now: () => Date }): StateStore {
  return {
    async save(tx, key, payload, ttlSec): Promise<void> {
      await options.query(tx).query(
        `INSERT INTO "${STATE}" (key, payload, expires_at) VALUES ($1, $2, $3)
         ON CONFLICT (key) DO UPDATE SET payload = EXCLUDED.payload, expires_at = EXCLUDED.expires_at`,
        [stateDigest(key), JSON.stringify(payload), new Date(options.now().getTime() + ttlSec * 1000)],
      );
    },

    async consume(tx, key): Promise<Json | null> {
      const client = options.query(tx);
      const rows = (await client.query(`DELETE FROM "${STATE}" WHERE key = $1 RETURNING payload, expires_at`, [
        stateDigest(key),
      ])) as unknown as Array<{ payload: Json; expires_at: Date }>;
      const row = rows[0];
      if (row === undefined) return null;
      if (row.expires_at.getTime() <= options.now().getTime()) return null;
      return row.payload;
    },
  };
}
