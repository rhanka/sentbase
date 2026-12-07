/**
 * Catalogue snapshot digest (§5.2 C9).
 *
 * The digest describes what the library owns in a schema, by name and definition, never by OID:
 * tables, columns (type, nullability, default), indexes, constraints, triggers, sequences,
 * routines and enum labels. A second migration that changes nothing must reproduce it byte for
 * byte, and a migration that touches a host schema changes it.
 */

import { createHash } from "node:crypto";
import type { SqlPort } from "../../ports/index.js";

const COLUMNS = `
  SELECT c.relname AS name, a.attname AS column_name,
         pg_catalog.format_type(a.atttypid, a.atttypmod) AS column_type,
         a.attnotnull AS not_null,
         COALESCE(pg_get_expr(d.adbin, d.adrelid), '') AS column_default,
         a.attidentity AS identity
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
    LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
   WHERE n.nspname = $1 AND c.relkind IN ('r', 'p', 'v', 'm')
   ORDER BY c.relname, a.attnum`;

const TABLES = `
  SELECT c.relname AS name, c.relkind AS kind,
         COALESCE(pg_get_partkeydef(c.oid), '') AS partition_key
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1 AND c.relkind IN ('r', 'p', 'v', 'm', 'S')
   ORDER BY c.relname`;

const INDEXES = `
  SELECT i.relname AS name, t.relname AS table_name, pg_get_indexdef(x.indexrelid) AS definition
    FROM pg_catalog.pg_index x
    JOIN pg_catalog.pg_class i ON i.oid = x.indexrelid
    JOIN pg_catalog.pg_class t ON t.oid = x.indrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = i.relnamespace
   WHERE n.nspname = $1
   ORDER BY i.relname`;

const CONSTRAINTS = `
  SELECT c.conname AS name, t.relname AS table_name, pg_get_constraintdef(c.oid) AS definition
    FROM pg_catalog.pg_constraint c
    JOIN pg_catalog.pg_class t ON t.oid = c.conrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
   WHERE n.nspname = $1
   ORDER BY c.conname`;

const TRIGGERS = `
  SELECT t.tgname AS name, c.relname AS table_name, pg_get_triggerdef(t.oid) AS definition,
         t.tgenabled AS enabled
    FROM pg_catalog.pg_trigger t
    JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1 AND NOT t.tgisinternal
   ORDER BY t.tgname`;

const ROUTINES = `
  SELECT p.proname AS name, pg_get_function_identity_arguments(p.oid) AS identity_arguments,
         pg_get_function_result(p.oid) AS result, l.lanname AS language,
         CASE WHEN p.prokind IN ('f', 'p') THEN pg_get_functiondef(p.oid) ELSE p.prosrc END AS definition
    FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
    JOIN pg_catalog.pg_language l ON l.oid = p.prolang
   WHERE n.nspname = $1
   ORDER BY p.proname, identity_arguments`;

const SEQUENCES = `
  SELECT c.relname AS name,
         pg_catalog.format_type(s.seqtypid, NULL) AS data_type,
         s.seqstart::text AS start_value,
         s.seqincrement::text AS increment_by,
         s.seqmax::text AS max_value,
         s.seqmin::text AS min_value,
         s.seqcache::text AS cache_size,
         s.seqcycle AS cycle,
         pg_catalog.pg_get_userbyid(c.relowner) AS owner
    FROM pg_catalog.pg_sequence s
    JOIN pg_catalog.pg_class c ON c.oid = s.seqrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1
   ORDER BY c.relname`;

const ENUMS = `
  SELECT t.typname AS name, string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder) AS labels
    FROM pg_catalog.pg_type t
    JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
    JOIN pg_catalog.pg_enum e ON e.enumtypid = t.oid
   WHERE n.nspname = $1
   GROUP BY t.typname
   ORDER BY t.typname`;

interface CatalogueSnapshot {
  tables: Record<string, unknown>[];
  columns: Record<string, unknown>[];
  indexes: Record<string, unknown>[];
  constraints: Record<string, unknown>[];
  triggers: Record<string, unknown>[];
  routines: Record<string, unknown>[];
  sequences: Record<string, unknown>[];
  enums: Record<string, unknown>[];
}

async function snapshot(sql: SqlPort, schema: string): Promise<CatalogueSnapshot> {
  const read = async (text: string) => (await sql.query(text, [schema])).rows;
  return {
    tables: await read(TABLES),
    columns: await read(COLUMNS),
    indexes: await read(INDEXES),
    constraints: await read(CONSTRAINTS),
    triggers: await read(TRIGGERS),
    routines: await read(ROUTINES),
    sequences: await read(SEQUENCES),
    enums: await read(ENUMS),
  };
}

function stable(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value) ?? "null";
  if (Array.isArray(value)) return "[" + value.map(stable).join(",") + "]";
  const record = value as Record<string, unknown>;
  return (
    "{" +
    Object.keys(record)
      .sort()
      .map((key) => JSON.stringify(key) + ":" + stable(record[key]))
      .join(",") +
    "}"
  );
}

/**
 * A snapshot with the schema name normalised, so two schemas built from the same migrations
 * compare equal. Returns the plain text the receipt hashes.
 */
export async function catalogSnapshot(sql: SqlPort, schema: string, normaliseTo = "schema"): Promise<string> {
  const data = await snapshot(sql, schema);
  const text = stable(data);
  if (schema === normaliseTo) return text;
  return text.split(schema).join(normaliseTo);
}

/** The catalogue digest of §5.2 C9: SHA-256 over the normalised snapshot. */
export async function catalogDigest(sql: SqlPort, schema: string, normaliseTo = "schema"): Promise<string> {

  return createHash("sha256").update(await catalogSnapshot(sql, schema, normaliseTo)).digest("hex");
}

/** Table names the schema holds, so `c9.own-schema` can match them against the manifest. */
export async function tableNames(sql: SqlPort, schema: string): Promise<string[]> {
  const rows = (await sql.query(TABLES, [schema])).rows;
  return rows.map((row) => String(row.name));
}

/** The extension list, which `c9.own-schema` compares before and after a migration. */
export async function extensionList(sql: SqlPort): Promise<string[]> {
  const rows = (await sql.query("SELECT extname FROM pg_catalog.pg_extension ORDER BY extname")).rows;
  return rows.map((row) => String(row.extname));
}

/** The role list, which `c9.own-schema` compares before and after a migration. */
export async function roleList(sql: SqlPort): Promise<string[]> {
  const rows = (await sql.query("SELECT rolname FROM pg_catalog.pg_roles ORDER BY rolname")).rows;
  return rows.map((row) => String(row.rolname));
}

/** The set of schema names, compared the same way. */
export async function schemaList(sql: SqlPort): Promise<string[]> {
  const rows = (await sql.query("SELECT nspname FROM pg_catalog.pg_namespace ORDER BY nspname")).rows;
  return rows.map((row) => String(row.nspname));
}

/** Objects of `schema` that depend on an extension (§5.2 `c5.at-rest`). */
export async function extensionDependencies(sql: SqlPort, schema: string): Promise<number> {
  const rows = (
    await sql.query(
      `SELECT count(*)::int AS count
         FROM pg_catalog.pg_depend d
         JOIN pg_catalog.pg_class c ON c.oid = CASE WHEN d.classid = pg_catalog.pg_class::regclass THEN d.objid ELSE NULL END
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE d.refclassid = pg_catalog.pg_extension::regclass
          AND n.nspname = $1`,
      [schema],
    )
  ).rows;
  return Number(rows[0]?.count ?? 0);
}
