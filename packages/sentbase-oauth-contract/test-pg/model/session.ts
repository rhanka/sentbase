/**
 * The model connection: one pool, one transaction per `withTransaction`, concurrent on the server.
 *
 * `sentbase` allows one writer but many readers, and the C8 checks depend on two transactions
 * *overlapping* — one suspended on a gate while the other waits on a row lock. The model therefore
 * opens a real connection per transaction and lets PostgreSQL arbitrate, exactly as a host would.
 *
 * A store method that needs another operation's help (a rotate reading its consent) calls back into
 * the session while a transaction is already open: that call is *joined* to the open transaction,
 * because opening another would deadlock against the first.
 *
 * The pool is the *instrumented* port the fixture also gives the suite, so every statement the
 * model issues is in the trace and its backend pid is the `connectionId` the C8 barrier watches.
 */

import type { SqlClientPort, SqlPort, StoreFailureV1, Tx } from "../../src/ports/index.js";

export interface ModelSession {
  /** Runs `fn` inside a transaction, joining the open one when there is one. */
  withTransaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T>;
  /** The checked-out client behind a `Tx`. */
  clientOf(tx: Tx): ModelClient;
  close(): Promise<void>;
}

export interface ModelClient {
  query(text: string, values?: readonly unknown[]): Promise<Record<string, unknown>[]>;
}

export interface ModelSessionOptions {
  /** The instrumented pool the fixture also hands the suite. */
  sql: SqlPort;
  /** The run's schema, pinned first on the `search_path` of every checked-out client. */
  schema: string;
}

/** A storage failure, shaped exactly as §1.7 requires and carrying no driver text. */
export function storageFailure(ref: string): StoreFailureV1 {
  return { name: "OAuthStoreError", v: 1, code: "storage_failure", ref };
}

export function isStorageFailure(error: unknown): error is StoreFailureV1 {
  return (
    typeof error === "object" &&
    error !== null &&
    (error as StoreFailureV1).name === "OAuthStoreError" &&
    (error as StoreFailureV1).code === "storage_failure"
  );
}

export function modelSession(options: ModelSessionOptions): ModelSession {
  const clients = new WeakMap<object, ModelClient>();
  /**
   * Transactions this session has open, innermost last, each with the callback that opened it. A
   * store method that calls another one — `rotate` reading its consent — must join the transaction
   * it is already in, not open a second one on a second connection, which would lock itself out;
   * two calls from the same callback are two top-level transactions and must stay separate.
   */
  const stack: Array<{ handle: ModelClient; owner: object }> = [];

  const wrap = (client: SqlClientPort): ModelClient => {
    const wrapper: ModelClient = {
      async query(text, values) {
        // Use config-object queries on checked-out clients on purpose (§8) so the SQL instrument is
        // exercised on the same shape real libraries (pg, Drizzle) issue.
        return (await client.query(values === undefined ? { text } : { text, values })).rows;
      },
    };
    clients.set(wrapper as unknown as object, wrapper);
    return wrapper;
  };

  const open = async <T>(fn: (tx: Tx) => Promise<T>): Promise<T> => {
    const client = await options.sql.connect();
    const handle = wrap(client);
    stack.push({ handle, owner: fn });
    try {
      await client.query("BEGIN");
      // Pin the run's schema, then defer to the default chain. `SET LOCAL` keeps it to this
      // transaction, so a pooled client never carries one run's schema into another's.
      await client.query(`SET LOCAL search_path TO "${options.schema}", public`);
      const value = await fn(handle as unknown as Tx);
      await client.query("COMMIT");
      return value;
    } catch (error) {
      await client.query("ROLLBACK").catch(() => undefined);
      if (isStorageFailure(error)) throw error;
      throw storageFailure(codeOf(error));
    } finally {
      stack.pop();
      client.release();
    }
  };

  return {
    clientOf(tx: Tx): ModelClient {
      const client = clients.get(tx as object);
      if (!client) throw storageFailure("unknown-tx");
      return client;
    },
    async withTransaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
      // Two helper calls inside one transaction must share it; two top-level calls must not.
      const current = stack.at(-1);
      if (current !== undefined && current.owner !== fn) return fn(current.handle as unknown as Tx);
      return open(fn);
    },
    async close(): Promise<void> {
      // The pool belongs to the fixture; a subject only releases its own transactions.
    },
  };
}

/** The PostgreSQL `SQLSTATE` of a driver error, as the refusal code, never the message. */
export function codeOf(error: unknown): string {
  const code = (error as { code?: unknown }).code;
  return typeof code === "string" ? code : "driver_error";
}

/** The `Result` constructors the model uses; the library states the same two shapes. */
export function ok<T>(value: T): { ok: true; value: T } {
  return { ok: true, value };
}

export function refuse<C extends string>(code: C, ref?: string): { ok: false; error: { v: 1; code: C; ref?: string } } {
  return ref === undefined ? { ok: false, error: { v: 1, code } } : { ok: false, error: { v: 1, code, ref } };
}
