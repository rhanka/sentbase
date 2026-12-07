/**
 * SQL tracing instrument (§3.1).
 *
 * The host hands the suite the same object it hands the library, wrapped once. Pool statements
 * and statements on every checked-out client are captured, because a store that opens one
 * connection per operation and uses config-object queries is otherwise invisible. The first
 * time a client is seen its backend pid is read (untraced) and used as `connectionId`; that pid
 * is also what lets the C8 barrier look the backend up in `pg_stat_activity`.
 *
 * Everything else passes straight through, so a pool wrapper around the same object keeps
 * working. An input that cannot be normalised — callback style, a cursor, a stream — is
 * recorded as `opaque`, which makes `c10.sql` `not-covered`.
 */

import type {
  InstrumentedSqlPort,
  SqlClientPort,
  SqlPort,
  SqlQueryInput,
  SqlQueryResult,
  SqlTraceEntry,
} from "../../ports/index.js";

export const SQL_INSTRUMENT_BRAND = Symbol.for("sentbase.l0-3.instrument-sql");

interface Normalised {
  text: string;
  values: readonly unknown[];
  opaque: boolean;
}

function copyValues(values: readonly unknown[]): readonly unknown[] {
  return values.map((value) => {
    if (value instanceof Uint8Array) return new Uint8Array(value);
    if (Array.isArray(value)) return value.map((item) => (item instanceof Uint8Array ? new Uint8Array(item) : item));
    return value;
  });
}

/** Normalises `(text, values)` and `{ text, values, … }`; anything else is opaque. */
function normalise(input: SqlQueryInput | unknown, values: readonly unknown[] | undefined): Normalised {
  if (typeof input === "string") {
    return { text: input, values: copyValues(values ?? []), opaque: false };
  }
  if (input !== null && typeof input === "object") {
    const shape = input as { text?: unknown; values?: unknown };
    if (typeof shape.text === "string") {
      const extra = Object.keys(shape as Record<string, unknown>).filter(
        (key) => key !== "text" && key !== "values" && key !== "name",
      );
      const given = values ?? (Array.isArray(shape.values) ? shape.values : []);
      return { text: shape.text, values: copyValues(given as readonly unknown[]), opaque: extra.length > 0 };
    }
  }
  return { text: "", values: [], opaque: true };
}

export function instrumentSql(pool: SqlPort): InstrumentedSqlPort {
  const entries: SqlTraceEntry[] = [];
  const listeners = new Set<(entry: SqlTraceEntry) => void>();
  const connectionIds = new WeakMap<object, number>();
  let sequence = 0;

  const record = (entry: SqlTraceEntry): void => {
    entries.push(entry);
    for (const listener of [...listeners]) listener(entry);
  };

  const trace = (connectionId: number, normalised: Normalised): void => {
    const entry: SqlTraceEntry = {
      seq: sequence++,
      connectionId,
      text: normalised.text,
      values: normalised.values,
    };
    if (normalised.opaque) entry.opaque = true;
    record(entry);
  };

  async function clientConnectionId(client: SqlClientPort & object): Promise<number> {
    const known = connectionIds.get(client);
    if (known !== undefined) return known;
    const result = await client.query("SELECT pg_backend_pid() AS pid");
    const pid = Number(result.rows[0]?.pid);
    const id = Number.isInteger(pid) && pid > 0 ? pid : 0;
    connectionIds.set(client, id);
    return id;
  }

  const instrumented: InstrumentedSqlPort & Record<PropertyKey, unknown> = {
    async query(queryTextOrConfig: SqlQueryInput, values?: readonly unknown[]): Promise<SqlQueryResult> {
      trace(0, normalise(queryTextOrConfig, values));
      return pool.query(queryTextOrConfig, values);
    },
    async connect(): Promise<SqlClientPort> {
      const client = await pool.connect();
      const connectionId = await clientConnectionId(client as SqlClientPort & object);
      // Only `query` is replaced; `release` and every future member pass through untouched.
      const proxy = new Proxy(client as SqlClientPort, {
        get(target, property, receiver) {
          if (property === "query") {
            return async (queryTextOrConfig: SqlQueryInput, values?: readonly unknown[]) => {
              const normalised = normalise(queryTextOrConfig, values);
              trace(connectionId, normalised);
              return target.query(queryTextOrConfig, values);
            };
          }
          return Reflect.get(target, property, receiver);
        },
      });
      return proxy;
    },
    trace(): SqlTraceEntry[] {
      return entries.slice();
    },
    onQuery(listener: (entry: SqlTraceEntry) => void): () => void {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
  };
  instrumented[SQL_INSTRUMENT_BRAND] = true;
  return instrumented as InstrumentedSqlPort;
}

/** True when this object came out of `instrumentSql`. */
export function instrumentSqlBranded(port: unknown): boolean {
  return typeof port === "object" && port !== null && (port as Record<PropertyKey, unknown>)[SQL_INSTRUMENT_BRAND] === true;
}
