/**
 * The model connection: one pool, one transaction per `withTransaction`, one worker at a time.
 *
 * `sentbase` is single-writer and single-worker, so the model admits one transaction at a time and
 * queues the rest, exactly like the host it stands in for. A `Tx` handed to a store method is the
 * checked-out client; the store methods never commit or roll back on their own.
 *
 * The pool is the *instrumented* port the fixture also gives the suite, so every statement the
 * model issues is in the trace and its backend pid is the `connectionId` the C8 barrier watches.
 */

import type { SqlClientPort, SqlPort, StoreFailureV1, Tx } from "../../src/ports/index.js";

export interface ModelSession {
  /** Runs `fn` inside a transaction; rolls back when it rejects. */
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
  /** Error log lines the fixture drains into `c10.errors`. */
  logs?: string[];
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
  let queue: Promise<unknown> = Promise.resolve();

  const wrap = (client: SqlClientPort): ModelClient => {
    const wrapper: ModelClient = {
      async query(text, values) {
        try {
          const result = await client.query(text, values);
          return result.rows;
        } catch (error) {
          options.logs?.push("model.query: " + describe(error));
          throw error;
        }
      },
    };
    clients.set(wrapper as unknown as object, wrapper);
    return wrapper;
  };

  return {
    clientOf(tx: Tx): ModelClient {
      const client = clients.get(tx as object);
      if (!client) throw storageFailure("unknown-tx");
      return client;
    },
    async withTransaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
      const run = async (): Promise<T> => {
        const client = await options.sql.connect();
        const handle = wrap(client);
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
          client.release();
        }
      };
      const result = queue.then(run, run);
      queue = result.then(
        () => undefined,
        () => undefined,
      );
      return result;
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

function describe(error: unknown): string {
  if (isStorageFailure(error)) return "storage_failure";
  return "pg:" + codeOf(error);
}

/** The `Result` constructors the model uses; the library states the same two shapes. */
export function ok<T>(value: T): { ok: true; value: T } {
  return { ok: true, value };
}

export function refuse<C extends string>(code: C, ref?: string): { ok: false; error: { v: 1; code: C; ref?: string } } {
  return ref === undefined ? { ok: false, error: { v: 1, code } } : { ok: false, error: { v: 1, code, ref } };
}
