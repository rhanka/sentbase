/**
 * Model refresh families (§3.4 `refresh`).
 *
 * A family is a row; a leaf is a row whose `consumed_at` is null. `rotate` locks the family row
 * for the duration of the caller's transaction, so two racers serialise on `SELECT … FOR UPDATE`
 * and the loser sees the leaf it read as already consumed — that is the reuse detection
 * `c2.reuse-revokes` asks for, under the recommended `revoke-family` reading.
 *
 * `familyStatus` derives `liveLeaves` rather than trusting a counter, so a bug that forgets to
 * decrement it cannot hide.
 */

import { createHash, randomBytes } from "node:crypto";
import type { GrantV1, MembershipFactV1, MembershipKey, RefreshIssue, Result, Tx } from "../../src/ports/index.js";
import { ok, refuse, type ModelClient } from "./session.js";

/** Refresh tokens are hashed before touching SQL or storage so `c10.sql`/`c10.rows` stay clean. */
export function tokenDigest(token: string): string {
  return createHash("sha256").update(token, "utf8").digest("hex");
}

export interface RefreshStore {
  createFamily(tx: Tx, grant: GrantV1): Promise<Result<RefreshIssue, "consent_required" | "membership_inactive">>;
  rotate(tx: Tx, q: { token: string; clientId: string }): Promise<Result<RefreshIssue, "invalid_grant">>;
  revokeFamily(tx: Tx, familyId: string): Promise<void>;
  familyStatus(tx: Tx, familyId: string): Promise<{ status: "active" | "revoked"; liveLeaves: number }>;
}

/** Unqualified: the session sets `search_path` to the run's schema. */
const FAMILIES = "l03_refresh_families";
const REFRESH_TOKENS = "l03_refresh_tokens";

export interface ConsentSnapshot {
  scopes: string[];
  generation: string;
}

export interface RefreshStoreOptions {
  query: (tx: Tx) => ModelClient;
  now: () => Date;
  refreshTtlSeconds: number;
  /** Concurrent race loser handling (default: `revoke-family`). */
  c2RaceLoserPolicy?: "revoke-family" | "refuse-only";
  /** The consent of a key, or null; the consent key is exactly the grant's tenant. */
  readConsent: (tx: Tx, key: { clientId: string; principalId: string; tenantId: string }) => Promise<ConsentSnapshot | null>;
  readMembership: (tx: Tx, key: MembershipKey) => Promise<MembershipFactV1>;
  /** The generation a family is bound to, so a later consent change revokes it (C3). */
  onFamilyCreated?: (tx: Tx, family: { familyId: string; grant: GrantV1; consentGeneration: string }) => Promise<void>;
}

interface FamilyRow {
  family_id: string;
  client_id: string;
  principal_id: string;
  tenant_id: string;
  workspace_id: string | null;
  scope: string;
  status: string;
  expires_at: Date;
  consent_generation: string;
}

interface LeafRow {
  token: string;
  family_id: string;
  consumed_at: Date | null;
  expires_at: Date;
}

export function modelRefresh(options: RefreshStoreOptions): RefreshStore {
  const issue = (familyId: string, scope: string, expiresAt: Date): RefreshIssue => ({
    familyId,
    token: randomBytes(32).toString("base64url"),
    scope,
    expiresAt,
  });

  const insertLeaf = async (client: ModelClient, leaf: RefreshIssue): Promise<void> => {
    await client.query(`INSERT INTO "${REFRESH_TOKENS}" (token, family_id, expires_at) VALUES ($1, $2, $3)`, [
      tokenDigest(leaf.token),
      leaf.familyId,
      leaf.expiresAt,
    ]);
  };

  return {
    async createFamily(tx, grant) {
      const client = options.query(tx);
      const consent = await options.readConsent(tx, {
        clientId: grant.clientId,
        principalId: grant.principalId,
        tenantId: grant.tenantId,
      });
      if (consent === null) return refuse("consent_required");
      const wanted = grant.scope.split(" ").filter((name) => name.length > 0);
      if (!wanted.every((name) => consent.scopes.includes(name))) return refuse("consent_required");
      const fact = await options.readMembership(tx, {
        principalId: grant.principalId,
        tenantId: grant.tenantId,
        ...(grant.workspaceId === undefined ? {} : { workspaceId: grant.workspaceId }),
      });
      if (!fact.accountActive || fact.membership !== "approved") return refuse("membership_inactive");

      const familyId = randomBytes(16).toString("base64url");
      const expiresAt = new Date(options.now().getTime() + options.refreshTtlSeconds * 1000);
      await client.query(
        `INSERT INTO "${FAMILIES}" (family_id, client_id, principal_id, tenant_id, workspace_id, scope, status,
                                    expires_at, consent_generation)
         VALUES ($1, $2, $3, $4, $5, $6, 'active', $7, $8)`,
        [
          familyId,
          grant.clientId,
          grant.principalId,
          grant.tenantId,
          grant.workspaceId ?? null,
          grant.scope,
          expiresAt,
          consent.generation,
        ],
      );
      const leaf = issue(familyId, grant.scope, expiresAt);
      await insertLeaf(client, leaf);
      await options.onFamilyCreated?.(tx, { familyId, grant, consentGeneration: consent.generation });
      return ok(leaf);
    },

    async rotate(tx, q) {
      const client = options.query(tx);
      const hashed = tokenDigest(q.token);
      const leaves = (await client.query(`SELECT token, family_id, consumed_at, expires_at FROM "${REFRESH_TOKENS}" WHERE token = $1`, [
        hashed,
      ])) as unknown as LeafRow[];
      const leaf = leaves[0];
      if (leaf === undefined) return refuse("invalid_grant");
      const families = (await client.query(
        `SELECT family_id, client_id, principal_id, tenant_id, workspace_id, scope, status, expires_at, consent_generation
           FROM "${FAMILIES}" WHERE family_id = $1 FOR UPDATE`,
        [leaf.family_id],
      )) as unknown as FamilyRow[];
      const family = families[0];
      if (family === undefined) return refuse("invalid_grant");
      const consumed = (await client.query(
        `SELECT consumed_at FROM "${REFRESH_TOKENS}" WHERE token = $1`,
        [hashed],
      )) as unknown as Array<{ consumed_at: Date | null }>;
      const consumedAt = consumed[0]?.consumed_at ?? null;
      if (consumedAt !== null) {
        // Under `refuse-only`, a concurrent racer that observed the leaf live before losing the
        // lock is only refused; presenting an already-spent leaf still revokes the family.
        if (options.c2RaceLoserPolicy === "refuse-only" && leaf.consumed_at === null) {
          return refuse("invalid_grant");
        }
        await client.query(`UPDATE "${FAMILIES}" SET status = 'revoked' WHERE family_id = $1`, [family.family_id]);
        await client.query(`UPDATE "${REFRESH_TOKENS}" SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`, [
          family.family_id,
          options.now(),
        ]);
        return refuse("invalid_grant");
      }
      if (family.status !== "active") return refuse("invalid_grant");
      if (family.client_id !== q.clientId) return refuse("invalid_grant");
      if (family.expires_at.getTime() <= options.now().getTime()) return refuse("invalid_grant");
      const consent = await options.readConsent(tx, {
        clientId: family.client_id,
        principalId: family.principal_id,
        tenantId: family.tenant_id,
      });
      if (consent === null || consent.generation !== family.consent_generation) return refuse("invalid_grant");
      // The fact is read inside the rotate transaction, so a removal that skipped the host's
      // invalidate call still refuses (`c4.fact-only`). A workspace-bound family checks its own
      // key; a tenant-wide family checks the tenant-wide membership.
      const fact = await options.readMembership(tx, {
        principalId: family.principal_id,
        tenantId: family.tenant_id,
        ...(family.workspace_id === null ? {} : { workspaceId: family.workspace_id }),
      });
      if (!fact.accountActive || fact.membership !== "approved") {
        await client.query(`UPDATE "${FAMILIES}" SET status = 'revoked' WHERE family_id = $1`, [family.family_id]);
        await client.query(`UPDATE "${REFRESH_TOKENS}" SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`, [
          family.family_id,
          options.now(),
        ]);
        return refuse("invalid_grant");
      }
      const claimed = (await client.query(
        `UPDATE "${REFRESH_TOKENS}" SET consumed_at = $2 WHERE token = $1 AND consumed_at IS NULL RETURNING token`,
        [hashed, options.now()],
      )) as unknown as Array<{ token: string }>;
      if (claimed.length !== 1) {
        await client.query(`UPDATE "${FAMILIES}" SET status = 'revoked' WHERE family_id = $1`, [family.family_id]);
        return refuse("invalid_grant");
      }
      const successor = issue(family.family_id, family.scope, family.expires_at);
      await insertLeaf(client, successor);
      return ok(successor);
    },

    async revokeFamily(tx, familyId) {
      const client = options.query(tx);
      await client.query(`UPDATE "${FAMILIES}" SET status = 'revoked' WHERE family_id = $1`, [familyId]);
      await client.query(`UPDATE "${REFRESH_TOKENS}" SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`, [
        familyId,
        options.now(),
      ]);
    },

    async familyStatus(tx, familyId) {
      const client = options.query(tx);
      const rows = (await client.query(`SELECT status FROM "${FAMILIES}" WHERE family_id = $1`, [familyId])) as unknown as Array<{
        status: string;
      }>;
      const live = (await client.query(
        `SELECT count(*)::int AS live FROM "${REFRESH_TOKENS}" WHERE family_id = $1 AND consumed_at IS NULL`,
        [familyId],
      )) as unknown as Array<{ live: number }>;
      const status = rows[0]?.status === "active" ? "active" : "revoked";
      return { status, liveLeaves: Number(live[0]?.live ?? 0) };
    },
  };
}
