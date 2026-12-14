import net from "node:net";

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

// Keep every result value in the text form the wire carried, so the JSON rows
// below stay the same list of strings the raw client printed.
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

const client = new net.Socket();
let buffer = Buffer.alloc(0);
client.setTimeout(5_000);

function connect(): Promise<void> {
  return new Promise((resolve, reject) => {
    const fail = (error: Error) => {
      cleanup();
      client.destroy();
      reject(error);
    };
    const cleanup = () => {
      client.off("connect", onConnect);
      client.off("error", onError);
      client.off("timeout", onTimeout);
      client.off("close", onClose);
    };
    const onConnect = () => {
      cleanup();
      resolve();
    };
    const onError = (error: Error) => fail(error);
    const onTimeout = () => fail(new Error(`timed out connecting to ${host}:${port}`));
    const onClose = () => fail(new Error(`connection closed before connecting to ${host}:${port}`));

    client.once("connect", onConnect);
    client.once("error", onError);
    client.once("timeout", onTimeout);
    client.once("close", onClose);
    client.connect({ host, port });
  });
}

function readExactly(length: number): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const onData = () => {
      if (buffer.length < length) {
        return;
      }
      cleanup();
      const chunk = buffer.subarray(0, length);
      buffer = buffer.subarray(length);
      resolve(chunk);
    };
    const onError = (error: Error) => {
      cleanup();
      reject(error);
    };
    const cleanup = () => {
      client.off("data", onChunk);
      client.off("error", onError);
      client.off("timeout", onTimeout);
      client.off("close", onClose);
    };
    const onChunk = (chunk: Buffer) => {
      buffer = Buffer.concat([buffer, chunk]);
      onData();
    };
    const onTimeout = () => onError(new Error("timed out waiting for pgwire data"));
    const onClose = () => onError(new Error("connection closed while waiting for pgwire data"));

    client.on("data", onChunk);
    client.once("error", onError);
    client.once("timeout", onTimeout);
    client.once("close", onClose);
    onData();
  });
}

async function readMessage(): Promise<{ tag: string; payload: Buffer }> {
  const header = await readExactly(5);
  const tag = String.fromCharCode(header.readUInt8(0));
  const length = header.readInt32BE(1);
  if (length < 4 || length > 1024 * 1024) {
    throw new Error(`invalid pgwire message length ${length}`);
  }
  return { tag, payload: await readExactly(length - 4) };
}

function startup(): Buffer {
  const params = Buffer.from("user\0opendb\0database\0opendb\0\0");
  const frame = Buffer.alloc(8 + params.length);
  frame.writeInt32BE(frame.length, 0);
  frame.writeInt32BE(196608, 4);
  params.copy(frame, 8);
  return frame;
}

function query(sql: string): Buffer {
  const payload = Buffer.from(`${sql}\0`);
  const frame = Buffer.alloc(1 + 4 + payload.length);
  frame.write("Q", 0);
  frame.writeInt32BE(payload.length + 4, 1);
  payload.copy(frame, 5);
  return frame;
}

async function waitForReady(): Promise<void> {
  for (;;) {
    const message = await readMessage();
    if (message.tag === "E") {
      throw new Error(`pgwire error: ${message.payload.toString("utf8")}`);
    }
    if (message.tag === "Z") {
      return;
    }
  }
}

async function exec(sql: string): Promise<string[][]> {
  const result = await pgClient.query({ rowMode: "array", text: sql });
  return (result.rows as unknown[][]).map((row) =>
    row.map((value) => (value === null ? "" : String(value)))
  );
}

function rowText(row: Buffer): string[] {
  const columns = row.readUInt16BE(0);
  const values: string[] = [];
  let offset = 2;
  for (let index = 0; index < columns; index += 1) {
    const length = row.readInt32BE(offset);
    offset += 4;
    values.push(row.subarray(offset, offset + length).toString("utf8"));
    offset += length;
  }
  return values;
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
