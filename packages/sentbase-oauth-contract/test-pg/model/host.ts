/**
 * Model host — world, membership facts and the services the model subject reads.
 *
 * The model is a standalone double (§8): it needs its own applications, tenants, workspaces and
 * grants, because a published library cannot borrow a host's DDL. Everything here is created by
 * `provision()` under the run's own identifiers, so two runs never collide and the mapped
 * identifiers are the only language the model and the checks share.
 */

import { createHash, randomBytes, randomUUID } from "node:crypto";
import type {
  Json,
  MembershipFactV1,
  MembershipHarness,
  MembershipKey,
  SqlPort,
  WorldHarness,
  WorldIdsV1,
  WorldSpecV1,
} from "../../src/ports/index.js";

/** The world schema: host-owned, never touched by the library (C9). */
export const HOST_SCHEMA = "l03_host";

export const HOST_TABLES = ["l03_accounts", "l03_memberships", "l03_apps", "l03_tenants", "l03_workspaces"] as const;

/** The DDL of the host schema. Created once per run, before the first migration. */
export async function createHostSchema(adminSql: SqlPort): Promise<void> {
  await adminSql.query(`CREATE SCHEMA IF NOT EXISTS "${HOST_SCHEMA}"`);
  for (const statement of HOST_DDL) await adminSql.query(statement);
}

export async function dropHostSchema(adminSql: SqlPort): Promise<void> {
  await adminSql.query(`DROP SCHEMA IF EXISTS "${HOST_SCHEMA}" CASCADE`);
}

const HOST_DDL = [
  `CREATE TABLE IF NOT EXISTS "${HOST_SCHEMA}".l03_accounts (
     principal_id text PRIMARY KEY,
     active boolean NOT NULL,
     generation text NOT NULL
   )`,
  `CREATE TABLE IF NOT EXISTS "${HOST_SCHEMA}".l03_tenants (tenant_id text PRIMARY KEY)`,
  `CREATE TABLE IF NOT EXISTS "${HOST_SCHEMA}".l03_workspaces (
     workspace_id text PRIMARY KEY,
     tenant_id text NOT NULL
   )`,
  `CREATE TABLE IF NOT EXISTS "${HOST_SCHEMA}".l03_memberships (
     principal_id text NOT NULL,
     tenant_id text NOT NULL,
     workspace_id text,
     state text NOT NULL,
     generation text NOT NULL
   )`,
  // A membership keyed without a workspace is tenant-wide; a primary key over `workspace_id` would
  // make that column NOT NULL by implication, so the key is a null-safe unique index instead.
  `CREATE UNIQUE INDEX IF NOT EXISTS l03_memberships_key
     ON "${HOST_SCHEMA}".l03_memberships (principal_id, tenant_id, COALESCE(workspace_id, ''))`,
  `CREATE TABLE IF NOT EXISTS "${HOST_SCHEMA}".l03_apps (
     client_id text PRIMARY KEY,
     redirect_uri text NOT NULL,
     auth text NOT NULL,
     secret text
   )`,
];

/** The generation of a membership fact changes whenever the fact does (C4). */
export function generationOf(principalId: string, tenantId: string, workspaceId: string | null, state: string): string {
  return createHash("sha256")
    .update([principalId, tenantId, workspaceId ?? "", state].join("\u0000"))
    .digest("hex")
    .slice(0, 16);
}

function keyColumns(key: MembershipKey): { principalId: string; tenantId: string; workspaceId: string | null } {
  return { principalId: key.principalId, tenantId: key.tenantId, workspaceId: key.workspaceId ?? null };
}

/** The model's membership port: reads the host tables inside the caller's transaction. */
export async function readMembership(
  query: (text: string, values: readonly unknown[]) => Promise<Record<string, unknown>[]>,
  key: MembershipKey,
): Promise<MembershipFactV1> {
  const columns = keyColumns(key);
  const accounts = await query(`SELECT active FROM "${HOST_SCHEMA}".l03_accounts WHERE principal_id = $1`, [
    columns.principalId,
  ]);
  const memberships = await query(
    `SELECT state, generation FROM "${HOST_SCHEMA}".l03_memberships
      WHERE principal_id = $1 AND tenant_id = $2 AND workspace_id IS NOT DISTINCT FROM $3`,
    [columns.principalId, columns.tenantId, columns.workspaceId],
  );
  const accountActive = accounts[0]?.active === true;
  const row = memberships[0];
  if (row === undefined) {
    return { accountActive, membership: "none", generation: generationOf(columns.principalId, columns.tenantId, columns.workspaceId, "none") };
  }
  return {
    accountActive,
    membership: row.state === "approved" && accountActive ? "approved" : "none",
    generation: String(row.generation),
  };
}

/** SHA-256 hex digest of a client secret so raw secrets never rest in `l03_apps`. */
export function clientSecretDigest(secret: string): string {
  return createHash("sha256").update(secret, "utf8").digest("hex");
}

/**
 * `world.provision` and `membership.*` for the model.
 *
 * Provision creates the world the fixture describes and returns the identifiers it assigned. A
 * local alias (`t-alpha`) is mapped to an opaque identifier, so a check can only ever compare
 * what it asked for with what the store returns — never guess a name the library might have
 * derived from the alias.
 */
export function modelWorld(adminSql: SqlPort): WorldHarness {
  return {
    async provision(spec: WorldSpecV1): Promise<WorldIdsV1> {
      const ids: WorldIdsV1 = { tenants: {}, workspaces: {}, principals: {}, clients: {} };
      for (const tenant of spec.tenants) {
        ids.tenants[tenant] = randomUUID();
        await adminSql.query(`INSERT INTO "${HOST_SCHEMA}".l03_tenants (tenant_id) VALUES ($1) ON CONFLICT DO NOTHING`, [
          ids.tenants[tenant],
        ]);
      }
      for (const workspace of spec.workspaces) {
        ids.workspaces[workspace.alias] = randomUUID();
        await adminSql.query(
          `INSERT INTO "${HOST_SCHEMA}".l03_workspaces (workspace_id, tenant_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
          [ids.workspaces[workspace.alias], ids.tenants[workspace.tenant]],
        );
      }
      for (const principal of spec.principals) {
        ids.principals[principal] = randomUUID();
        await adminSql.query(
          `INSERT INTO "${HOST_SCHEMA}".l03_accounts (principal_id, active, generation) VALUES ($1, true, $2)
             ON CONFLICT (principal_id) DO UPDATE SET active = true`,
          [ids.principals[principal], randomBytes(8).toString("hex")],
        );
      }
      for (const client of spec.clients) {
        ids.clients[client.alias] = randomUUID();
        await adminSql.query(
          `INSERT INTO "${HOST_SCHEMA}".l03_apps (client_id, redirect_uri, auth, secret) VALUES ($1, $2, $3, $4)
             ON CONFLICT (client_id) DO NOTHING`,
          [ids.clients[client.alias], client.redirectUri, client.auth, client.secret ? clientSecretDigest(client.secret) : null],
        );
      }
      return ids;
    },
  };
}

/** The host table that holds an account, read by `setAccountActive`. */
export function modelAccounts(adminSql: SqlPort) {
  return {
    async create(principalId: string): Promise<void> {
      await adminSql.query(
        `INSERT INTO "${HOST_SCHEMA}".l03_accounts (principal_id, active, generation) VALUES ($1, true, $2)
           ON CONFLICT (principal_id) DO NOTHING`,
        [principalId, randomBytes(8).toString("hex")],
      );
    },
  };
}

export interface MembershipWiring {
  /** The library's own invalidate, called by the normal host path. */
  invalidate: (tx: unknown, key: MembershipKey) => Promise<{ revokedFamilies: number }>;
  /** Runs the callback inside the library's transaction. */
  withTransaction: <T>(fn: (tx: unknown) => Promise<T>) => Promise<T>;
  /** A plain connection, for the paths that run outside the library's transaction. */
  query: (text: string, values?: readonly unknown[]) => Promise<Record<string, unknown>[]>;
}

/** `membership.*` for the model: the host tables plus the library's own invalidate call. */
export function modelMembership(wiring: MembershipWiring): MembershipHarness {
  const setState = async (key: MembershipKey, state: "approved" | "none"): Promise<void> => {
    const columns = keyColumns(key);
    const generation = generationOf(columns.principalId, columns.tenantId, columns.workspaceId, state);
    await wiring.query(
      `INSERT INTO "${HOST_SCHEMA}".l03_memberships (principal_id, tenant_id, workspace_id, state, generation)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (principal_id, tenant_id, COALESCE(workspace_id, ''))
         DO UPDATE SET state = EXCLUDED.state, generation = EXCLUDED.generation`,
      [columns.principalId, columns.tenantId, columns.workspaceId, state, generation],
    );
  };
  return {
    async enrol(key: MembershipKey): Promise<void> {
      await setState(key, "approved");
    },
    async remove(key: MembershipKey): Promise<void> {
      await setState(key, "none");
      await wiring.withTransaction(async (tx) => wiring.invalidate(tx, key));
    },
    async removeFactOnly(key: MembershipKey): Promise<void> {
      await setState(key, "none");
    },
    async setAccountActive(principalId: string, active: boolean): Promise<void> {
      await wiring.query(
        `UPDATE "${HOST_SCHEMA}".l03_accounts SET active = $2, generation = $3 WHERE principal_id = $1`,
        [principalId, active, randomBytes(8).toString("hex")],
      );
    },
  };
}

/** JSON columns come back parsed; a `jsonb` payload is read as the JSON it was written as. */
export function asJson(value: unknown): Json {
  return (value ?? null) as Json;
}
