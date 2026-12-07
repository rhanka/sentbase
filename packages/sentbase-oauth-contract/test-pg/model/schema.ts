/**
 * Model subject — schema, migrations and manifest.
 *
 * A minimal PostgreSQL-backed double that exists only so the suite can be tested before the
 * library is published (§8). It is never packed, never exported and is not a candidate
 * implementation: where a real library would make a choice, the model makes the simplest correct
 * one, and every place a mutant can later subvert it is a separate, named step.
 *
 * This module owns the DDL. Each migration is idempotent per step (an applied id is recorded in
 * the version marker table), so a replay applies nothing and two concurrent runs converge.
 */

import type { Pool, PoolClient } from "pg";
import type { Result, SchemaManifestV1 } from "../../src/ports/index.js";

/** Library-owned tables, in creation order. */
export const TABLES = [
  "l03_version",
  "l03_auth_codes",
  "l03_refresh_families",
  "l03_refresh_tokens",
  "l03_consent",
  "l03_oauth_state",
  "l03_signing_keys",
] as const;

export const VERSION_TABLE = "l03_version";
export const VERSION_COLUMN = "version";
export const SIGNING_KEYS = "l03_signing_keys";
export const REFRESH_TOKENS = "l03_refresh_tokens";
export const MIGRATION_HEAD = 5;

/** The statements of each migration, keyed by an ordered id. */
const MIGRATIONS: Array<{ id: string; statements: (schema: string) => string[] }> = [
  {
    id: "0001_version",
    statements: (schema) => [
      `CREATE TABLE IF NOT EXISTS "${schema}".${VERSION_TABLE} (${VERSION_COLUMN} integer NOT NULL)`,
      `INSERT INTO "${schema}".${VERSION_TABLE} (${VERSION_COLUMN})
         SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM "${schema}".${VERSION_TABLE})`,
    ],
  },
  {
    id: "0002_codes_state",
    statements: (schema) => [
      `CREATE TABLE IF NOT EXISTS "${schema}".l03_auth_codes (
         code text PRIMARY KEY,
         client_id text NOT NULL,
         principal_id text NOT NULL,
         tenant_id text,
         redirect_uri text NOT NULL,
         scope text NOT NULL,
         code_challenge text NOT NULL,
         code_challenge_method text NOT NULL,
         offline boolean NOT NULL,
         expires_at timestamptz NOT NULL,
         consumed_at timestamptz
       )`,
      `CREATE TABLE IF NOT EXISTS "${schema}".l03_oauth_state (
         key text PRIMARY KEY,
         payload jsonb NOT NULL,
         expires_at timestamptz NOT NULL
       )`,
    ],
  },
  {
    id: "0003_tokens_consent",
    statements: (schema) => [
      `CREATE TABLE IF NOT EXISTS "${schema}".l03_refresh_families (
         family_id text PRIMARY KEY,
         client_id text NOT NULL,
         principal_id text NOT NULL,
         tenant_id text NOT NULL,
         workspace_id text,
         scope text NOT NULL,
         status text NOT NULL,
         expires_at timestamptz NOT NULL,
         consent_generation text NOT NULL
       )`,
      `CREATE TABLE IF NOT EXISTS "${schema}".${REFRESH_TOKENS} (
         token text PRIMARY KEY,
         family_id text NOT NULL REFERENCES "${schema}".l03_refresh_families (family_id),
         consumed_at timestamptz,
         expires_at timestamptz NOT NULL
       )`,
      `CREATE TABLE IF NOT EXISTS "${schema}".l03_consent (
         client_id text NOT NULL,
         principal_id text NOT NULL,
         tenant_id text,
         scopes text[] NOT NULL,
         generation text NOT NULL
       )`,
      // A tenant-less consent is a distinct key, not a wildcard, so the key is a null-safe unique
      // index: a primary key over `tenant_id` would make it NOT NULL by implication.
      `CREATE UNIQUE INDEX IF NOT EXISTS l03_consent_key
         ON "${schema}".l03_consent (client_id, principal_id, COALESCE(tenant_id, ''))`,
    ],
  },
  {
    id: "0004_signing_keys",
    statements: (schema) => [
      `CREATE TABLE IF NOT EXISTS "${schema}".${SIGNING_KEYS} (
         kid text PRIMARY KEY,
         alg text NOT NULL,
         public_jwk jsonb NOT NULL,
         wrapped_key bytea NOT NULL,
         wrapped_dek bytea NOT NULL,
         aad text NOT NULL,
         kek_provider text NOT NULL,
         kek_id text NOT NULL,
         kek_version text NOT NULL,
         published_at timestamptz NOT NULL,
         activated_at timestamptz,
         superseded_at timestamptz,
         pruned_at timestamptz
       )`,
    ],
  },
  {
    // `rotate` and `revokeFamily` reach their leaves by `family_id`, and `familyStatus` counts the
    // live ones the same way. Without this index each of those statements scans every token the
    // schema has ever held, so a family that rotates repeatedly gets slower with every rotation —
    // which is what made `c2.race`'s later rounds cost seconds rather than milliseconds.
    id: "0005_refresh_token_family_idx",
    statements: (schema) => [
      `CREATE INDEX IF NOT EXISTS l03_refresh_tokens_family_id
         ON "${schema}".${REFRESH_TOKENS} (family_id)`,
    ],
  },
];

export const MIGRATION_IDS = MIGRATIONS.map((migration) => migration.id);

export interface ModelSchemaOptions {
  /** Serialises two concurrent migrate calls on one schema, as a host chain does. */
  advisoryLockMs?: number;
}

/** Applies the migrations a schema has not seen yet; returns the ids applied by this call. */
export async function migrate(
  pool: Pool,
  schema: string,
  options: ModelSchemaOptions = {},
): Promise<Result<{ applied: string[] }, "schema_ahead">> {
  const client = await pool.connect();
  const applied: string[] = [];
  try {
    await client.query("BEGIN");
    await client.query("SELECT pg_advisory_xact_lock(hashtext($1))", [schema]);
    // A schema the model has already migrated is not migrated again: the version marker says how
    // far it got, and a replay applies nothing. That is what `c9.replay-noop` observes, and it is
    // how a real chain avoids re-running DDL that would fail the second time. A schema with no
    // marker yet is fresh, and the first migration is what creates it.
    const done = (await markerExists(client, schema)) ? await readVersion(client, schema) : 0;
    if (done > MIGRATION_HEAD) {
      await client.query("ROLLBACK");
      return { ok: false, error: { v: 1, code: "schema_ahead" } };
    }
    for (const [index, migration] of MIGRATIONS.entries()) {
      if (index + 1 <= done) continue;
      for (const statement of migration.statements(schema)) await client.query(statement);
      applied.push(migration.id);
    }
    if (done < MIGRATION_HEAD) {
      await client.query(`UPDATE "${schema}".${VERSION_TABLE} SET ${VERSION_COLUMN} = $1`, [MIGRATION_HEAD]);
    }
    await client.query("COMMIT");
    return { ok: true, value: { applied } };
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
}

/** Whether the version marker table exists in `schema`: false on a schema never migrated. */
async function markerExists(client: PoolClient | Pool, schema: string): Promise<boolean> {
  const rows = (
    await client.query(
      `SELECT 1 AS present FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2`,
      [schema, VERSION_TABLE],
    )
  ).rows;
  return rows.length > 0;
}

export async function readVersion(client: PoolClient | Pool, schema: string): Promise<number> {
  const rows = (await client.query(`SELECT ${VERSION_COLUMN} AS value FROM "${schema}".${VERSION_TABLE} LIMIT 1`)).rows;
  return Number((rows[0] as { value?: unknown } | undefined)?.value ?? 0);
}

export function manifest(schema: string): SchemaManifestV1 {
  return {
    schema,
    tables: [...TABLES],
    versionMarker: { table: VERSION_TABLE, column: VERSION_COLUMN },
    // The columns a swap must move to poison a row: the wrapped private key and the two envelope
    // fields that authenticate it (`c5.aad`). The suite swaps exactly these.
    signingKeys: {
      table: SIGNING_KEYS,
      kidColumn: "kid",
      envelopeColumns: ["wrapped_key", "wrapped_dek", "aad"],
      kekRefColumns: ["kek_provider", "kek_id", "kek_version"],
    },
    refreshTokens: { table: REFRESH_TOKENS },
  };
}
