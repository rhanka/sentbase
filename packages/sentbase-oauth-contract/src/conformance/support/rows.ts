/**
 * Row snapshots of the tables the manifest describes (§5.2 C8, C10).
 *
 * The suite does not know the DDL, so a row is rendered as the ordered list of its column values
 * by name, hashed. Two consequences the checks rely on: a rollback that leaves no trace produces
 * the same digest, and the same rendering is a haystack `c10.rows` can scan column by column.
 */

import { createHash } from "node:crypto";
import type { SchemaManifestV1, SqlPort } from "../../ports/index.js";

export interface RowValue {
  table: string;
  column: string;
  value: unknown;
}

const MAX_ROWS = 5_000;

/** Every column of every manifest table, as `RowValue`s, for one schema. */
export async function rowValues(adminSql: SqlPort, manifest: SchemaManifestV1): Promise<RowValue[]> {
  const out: RowValue[] = [];
  for (const table of manifest.tables) {
    let rows: Record<string, unknown>[];
    try {
      rows = (
        await adminSql.query(`SELECT * FROM "${manifest.schema}"."${table}" LIMIT ${MAX_ROWS}`)
      ).rows;
    } catch {
      // A view or a sequence has no rows to read; the manifest may list it.
      continue;
    }
    for (const row of rows) {
      for (const [column, value] of Object.entries(row)) out.push({ table, column, value });
    }
  }
  return out;
}

function render(value: unknown): string {
  if (value === null) return "null";
  if (value instanceof Date) return "date:" + value.toISOString();
  if (value instanceof Uint8Array) return "bytes:" + Buffer.from(value).toString("hex");
  if (typeof value === "object") {
    try {
      return "json:" + JSON.stringify(value);
    } catch {
      return "json:<unrenderable>";
    }
  }
  return typeof value + ":" + String(value);
}

/** SHA-256 over the ordered rendering of every column of every manifest table. */
export async function rowDigest(adminSql: SqlPort, manifest: SchemaManifestV1): Promise<string> {
  const values = await rowValues(adminSql, manifest);
  const hash = createHash("sha256");
  for (const entry of values) hash.update(entry.table + "\u0000" + entry.column + "\u0000" + render(entry.value) + "\n");
  return hash.digest("hex");
}
