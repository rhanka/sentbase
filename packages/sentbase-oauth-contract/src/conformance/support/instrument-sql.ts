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
function normalise(input: SqlQueryInput | unknown, values: readonly unknown[] | undefined, extraArg?: unknown): Normalised {
  if (typeof extraArg === "function" || typeof values === "function") {
    const text = typeof input === "string" ? input : typeof (input as { text?: unknown } | null)?.text === "string" ? (input as { text: string }).text : "";
    return { text, values: [], opaque: true };
  }
  if (typeof input === "string") {
    return { text: input, values: copyValues(values ?? []), opaque: false };
  }
  if (input !== null && typeof input === "object") {
    const shape = input as { text?: unknown; values?: unknown; callback?: unknown; submit?: unknown };
    if (typeof shape.submit === "function" || typeof shape.callback === "function") {
      return { text: typeof shape.text === "string" ? shape.text : "", values: [], opaque: true };
    }
    if (typeof shape.text === "string") {
      const given = values ?? (Array.isArray(shape.values) ? shape.values : []);
      return { text: shape.text, values: copyValues(given as readonly unknown[]), opaque: false };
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

  const wrapClient = (client: SqlClientPort, connectionId: number): SqlClientPort =>
    new Proxy(client, {
      get(target, property, receiver) {
        if (property === "query") {
          return (queryTextOrConfig: SqlQueryInput, values?: readonly unknown[], callback?: unknown) => {
            trace(connectionId, normalise(queryTextOrConfig, values, callback));
            return (target.query as (...args: unknown[]) => Promise<SqlQueryResult>)(
              ...(callback !== undefined ? [queryTextOrConfig, values, callback] : values !== undefined ? [queryTextOrConfig, values] : [queryTextOrConfig]),
            );
          };
        }
        const value = Reflect.get(target, property, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });

  // Only `query` and `connect` are intercepted; all other members of the pool pass through unchanged.
  const instrumented = new Proxy(pool as SqlPort & Record<PropertyKey, unknown>, {
    get(target, property, receiver) {
      if (property === SQL_INSTRUMENT_BRAND) return true;
      if (property === "trace") return () => entries.slice();
      if (property === "onQuery") {
        return (listener: (entry: SqlTraceEntry) => void) => {
          listeners.add(listener);
          return () => {
            listeners.delete(listener);
          };
        };
      }
      if (property === "query") {
        return (queryTextOrConfig: SqlQueryInput, values?: readonly unknown[], callback?: unknown) => {
          trace(0, normalise(queryTextOrConfig, values, callback));
          return (target.query as (...args: unknown[]) => Promise<SqlQueryResult>)(
            ...(callback !== undefined ? [queryTextOrConfig, values, callback] : values !== undefined ? [queryTextOrConfig, values] : [queryTextOrConfig]),
          );
        };
      }
      if (property === "connect") {
        return async () => {
          const client = await target.connect();
          const connectionId = await clientConnectionId(client as SqlClientPort & object);
          return wrapClient(client, connectionId);
        };
      }
      const value = Reflect.get(target, property, receiver);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  return instrumented as unknown as InstrumentedSqlPort;
}

/** True when this object came out of `instrumentSql`. */
export function instrumentSqlBranded(port: unknown): boolean {
  return typeof port === "object" && port !== null && (port as Record<PropertyKey, unknown>)[SQL_INSTRUMENT_BRAND] === true;
}
