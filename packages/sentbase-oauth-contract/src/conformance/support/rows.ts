/**
 * Row snapshots of the tables the manifest describes (§5.2 C8, C10).
 *
 * The suite does not know the DDL, so a row is rendered as the ordered list of its column values
 * by name, hashed. Two consequences the checks rely on: a rollback that leaves no trace produces
 * the same digest, and the same rendering is a haystack `c10.rows` can scan column by column.
 */

import { createHash } from "node:crypto";
import type { SchemaManifestV1, SqlPort } from "../../ports/index.js";
import { CheckFailure } from "./check-context.js";

export interface RowValue {
  table: string;
  column: string;
  value: unknown;
}

const PAGE_SIZE = 5_000;
const CTID_COL = "__l03_ctid";

/**
 * Every column of every manifest table, as `RowValue`s, for one schema.
 * Pages through heap tables in `ctid` order until exhausted so tables past `PAGE_SIZE` rows are
 * never silently truncated. For views or partitioned tables without `ctid`, fails closed with
 * `not-covered` if the row count exceeds `PAGE_SIZE`.
 */
export async function rowValues(adminSql: SqlPort, manifest: SchemaManifestV1): Promise<RowValue[]> {
  const out: RowValue[] = [];
  for (const table of manifest.tables) {
    const qualified = `"${manifest.schema}"."${table}"`;
    const rows = await readAllRows(adminSql, qualified, table);
    for (const row of rows) {
      // Ordered by column name, so two snapshots of the same rows render identically whatever
      // order the server returned the columns in.
      for (const column of Object.keys(row).sort()) {
        if (column === CTID_COL) continue;
        out.push({ table, column, value: row[column] });
      }
    }
  }
  return out;
}

async function readAllRows(adminSql: SqlPort, qualified: string, table: string): Promise<Record<string, unknown>[]> {
  let cursor: string | null = null;
  const all: Record<string, unknown>[] = [];
  try {
    for (;;) {
      const page: Record<string, unknown>[] =
        cursor === null
          ? (
              await adminSql.query(
                `SELECT ctid::text AS "${CTID_COL}", * FROM ${qualified} ORDER BY ctid LIMIT $1`,
                [PAGE_SIZE],
              )
            ).rows
          : (
              await adminSql.query(
                `SELECT ctid::text AS "${CTID_COL}", * FROM ${qualified} WHERE ctid > $1::tid ORDER BY ctid LIMIT $2`,
                [cursor, PAGE_SIZE],
              )
            ).rows;
      for (const row of page) all.push(row);
      if (page.length < PAGE_SIZE) return all;
      const last: unknown = page.at(-1)?.[CTID_COL];
      if (typeof last !== "string") throw new CheckFailure("not-covered", "row-cursor:" + table);
      cursor = last;
    }
  } catch (error) {
    if (error instanceof CheckFailure) throw error;
    let count: number;
    try {
      const counted = (await adminSql.query(`SELECT count(*)::int AS count FROM ${qualified}`)).rows;
      count = Number(counted[0]?.count ?? 0);
    } catch {
      // A sequence has no rows to read; the manifest may list it.
      return [];
    }
    if (count > PAGE_SIZE) throw new CheckFailure("not-covered", "row-limit:" + table);
    return (await adminSql.query(`SELECT * FROM ${qualified}`)).rows;
  }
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

/**
 * SHA-256 over the rendering of every column of every manifest table.
 *
 * The lines are sorted before hashing: the digest answers "does this schema hold the same set of
 * values as before", so the order the server happened to return rows in cannot change it.
 */
export async function rowDigest(adminSql: SqlPort, manifest: SchemaManifestV1): Promise<string> {
  const values = await rowValues(adminSql, manifest);
  const lines = values
    .map((entry) => entry.table + "\u0000" + entry.column + "\u0000" + render(entry.value))
    .sort();
  const hash = createHash("sha256");
  for (const line of lines) hash.update(line + "\n");
  return hash.digest("hex");
}
