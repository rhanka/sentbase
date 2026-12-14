import { Client, types } from "pg";

import { validatePassword } from "./pgwire-verifier.js";

const host = process.env.OPENDB_PGWIRE_HOST ?? "127.0.0.1";
const port = Number.parseInt(process.env.OPENDB_PGWIRE_PORT ?? "5432", 10);
const user = process.env.OPENDB_PGWIRE_USER ?? "opendb";
const configuredPassword = process.env.OPENDB_PGWIRE_PASSWORD;
const sqls = process.argv.slice(2);

if (sqls.length === 0) {
  throw new Error("pgwire-exec.ts requires at least one SQL argument");
}

// A configured password is checked against the shared byte domain before any
// connection, so a client never offers bytes the server cannot authenticate.
if (configuredPassword !== undefined) {
  validatePassword(Buffer.from(configuredPassword, "utf8"));
}

// The fixed diagnostic the missing-password callback fails with when the
// server asks for a password none was configured for. Supplying the callback
// in place of an absent password also keeps implicit password-file and
// environment fallbacks out of the pre-cutover gate.
const MISSING_PASSWORD_DIAGNOSTIC = "OPENDB_PGWIRE_PASSWORD is required";

// Keep every result value in the text form the wire carried, so each row below
// stays the list of strings the output contract has always carried.
for (const oid of [16, 20, 21, 23, 25, 700, 701, 1043, 1082, 1114, 1184, 3802]) {
  types.setTypeParser(oid, (value: string) => value);
}

const pgClient = new Client({
  connectionTimeoutMillis: 5_000,
  host,
  password:
    configuredPassword ??
    (() => {
      throw new Error(MISSING_PASSWORD_DIAGNOSTIC);
    }),
  port,
  user
});

async function exec(sql: string): Promise<string[][]> {
  const result = await pgClient.query({ rowMode: "array", text: sql });
  return (result.rows as unknown[][]).map((row) =>
    row.map((value) => (value === null ? "" : String(value)))
  );
}

await pgClient.connect();

try {
  const results: { sql: string; rows: string[][] }[] = [];
  for (const sql of sqls) {
    results.push({ sql, rows: await exec(sql) });
  }
  process.stdout.write(`${JSON.stringify(results)}\n`);
} finally {
  await pgClient.end().catch(() => undefined);
}
