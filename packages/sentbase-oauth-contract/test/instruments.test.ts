import { describe, expect, it } from "vitest";
import { instrumentSql, instrumentSqlBranded } from "../src/conformance/support/instrument-sql.js";
import { instrumentKek, instrumentKekBranded } from "../src/conformance/support/instrument-kek.js";
import type { KekProviderV1, KekRef, SqlClientPort, SqlPort, SqlQueryInput } from "../src/ports/index.js";

interface FakeClient extends SqlClientPort {
  readonly pid: number;
  released: boolean;
}

function fakePool(pids: number[]): SqlPort & { clients: FakeClient[]; pool: unknown[] } {
  const clients: FakeClient[] = [];
  const pool: unknown[] = [];
  let next = 0;
  const run = (text: string): { rows: Record<string, unknown>[]; rowCount: number | null } => {
    if (/pg_backend_pid/i.test(text)) return { rows: [{ pid: pids[next++ % pids.length] }], rowCount: 1 };
    return { rows: [], rowCount: 0 };
  };
  const api = {
    clients,
    pool,
    async query(input: SqlQueryInput, values?: readonly unknown[]) {
      const text = typeof input === "string" ? input : input.text;
      pool.push({ text, values });
      return run(text);
    },
    async connect() {
      const client: FakeClient = {
        pid: pids[0]!,
        released: false,
        async query(input: SqlQueryInput, values?: readonly unknown[]) {
          return run(typeof input === "string" ? input : input.text);
        },
        release() {
          client.released = true;
        },
      };
      clients.push(client);
      return client;
    },
  };
  return api as unknown as SqlPort & { clients: FakeClient[]; pool: unknown[] };
}

describe("instrumentSql", () => {
  it("traces pool statements and checked-out client statements with a backend id", async () => {
    const pool = fakePool([4242]);
    const sql = instrumentSql(pool);
    await sql.query("SELECT 1");
    const client = await sql.connect();
    await client.query({ text: "SELECT $1", values: [1] });
    client.release();
    const trace = sql.trace();
    expect(trace.map((entry) => entry.text)).toEqual(["SELECT 1", "SELECT $1"]);
    expect(trace[0]!.connectionId).toBe(0);
    expect(trace[1]!.connectionId).toBe(4242);
    expect(trace.map((entry) => entry.seq)).toEqual([0, 1]);
    expect(trace[1]!.values).toEqual([1]);
    expect(pool.clients[0]!.released).toBe(true);
  });

  it("copies buffer bind values at capture time", async () => {
    const pool = fakePool([1]);
    const sql = instrumentSql(pool);
    const buffer = Buffer.from("secret");
    await sql.query("SELECT $1", [buffer]);
    buffer.fill(0);
    const captured = sql.trace()[0]!.values[0] as Buffer;
    expect(Buffer.from(captured).toString()).toBe("secret");
  });

  it("records an input it cannot normalise as opaque and preserves standard QueryConfig options", async () => {
    const pool = fakePool([1]);
    const sql = instrumentSql(pool);
    await sql.query({ text: "SELECT 1", values: [], rowMode: "array" } as unknown as SqlQueryInput);
    expect(sql.trace()[0]!.opaque).toBeUndefined();
    await sql.query({ text: "SELECT 1", values: [], callback: () => {} } as unknown as SqlQueryInput);
    expect(sql.trace()[1]!.opaque).toBe(true);
    await sql.query({ submit: () => {} } as unknown as SqlQueryInput);
    expect(sql.trace()[2]!.opaque).toBe(true);
  });

  it("passes non-instrumented pool members through unchanged", () => {
    const pool = Object.assign(fakePool([1]), { customTag: "drizzle-ready", ping: () => "pong" });
    const sql = instrumentSql(pool) as unknown as typeof pool;
    expect(sql.customTag).toBe("drizzle-ready");
    expect(sql.ping()).toBe("pong");
  });

  it("notifies listeners and unsubscribes them", async () => {
    const pool = fakePool([1]);
    const sql = instrumentSql(pool);
    const seen: string[] = [];
    const off = sql.onQuery((entry) => seen.push(entry.text));
    await sql.query("SELECT 1");
    off();
    await sql.query("SELECT 2");
    expect(seen).toEqual(["SELECT 1"]);
  });

  it("carries the instrument brand the preflight checks", () => {
    const sql = instrumentSql(fakePool([1]));
    expect(sql.trace()).toEqual([]);
    expect(instrumentSqlBranded(sql)).toBe(true);
    expect(instrumentSqlBranded(fakePool([1]))).toBe(false);
  });
});

function fakeProvider(): KekProviderV1 {
  return {
    v: 1,
    async activeKeyRef(): Promise<KekRef> {
      return { providerId: "test", keyId: "k", version: "v1" };
    },
    async wrap(): Promise<Uint8Array> {
      return new Uint8Array([9, 9]);
    },
    async unwrap(): Promise<Uint8Array> {
      return new Uint8Array([7, 7]);
    },
  };
}

describe("instrumentKek", () => {
  it("observes a copy of every data key and counts both operations", async () => {
    const kek = instrumentKek(fakeProvider());
    const dataKey = new Uint8Array([1, 2, 3]);
    const ref = await kek.activeKeyRef();
    await kek.wrap(ref, dataKey, new Uint8Array());
    dataKey.fill(0);
    await kek.unwrap(ref, new Uint8Array([0]), new Uint8Array());
    expect(kek.calls()).toEqual({ wrap: 1, unwrap: 1 });
    expect([...kek.observedDataKeys()[0]!]).toEqual([1, 2, 3]);
    expect([...kek.observedDataKeys()[1]!]).toEqual([7, 7]);
    expect(instrumentKekBranded(kek)).toBe(true);
    expect(instrumentKekBranded(fakeProvider())).toBe(false);
  });

  it("suspends the next call of a held operation until release", async () => {
    const kek = instrumentKek(fakeProvider());
    const ref = await kek.activeKeyRef();
    const gate = kek.hold("wrap");
    let settled = false;
    const pending = kek.wrap(ref, new Uint8Array([1]), new Uint8Array()).then(() => {
      settled = true;
    });
    await gate.reached;
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(settled).toBe(false);
    gate.release();
    await pending;
    expect(settled).toBe(true);
  });
});
