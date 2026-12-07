/**
 * SQL port (§3.1). Structural: `pg.Pool` and `pg.PoolClient` satisfy these shapes, and the
 * suite's own model subject implements them directly. The package never imports a driver.
 */

export type SqlQueryInput = string | { text: string; values?: readonly unknown[] };

export interface SqlQueryResult {
  rows: Record<string, unknown>[];
  rowCount: number | null;
}

export interface SqlClientPort {
  query(queryTextOrConfig: SqlQueryInput, values?: readonly unknown[]): Promise<SqlQueryResult>;
  release(err?: Error | boolean): void;
}

export interface SqlPort {
  query(queryTextOrConfig: SqlQueryInput, values?: readonly unknown[]): Promise<SqlQueryResult>;
  connect(): Promise<SqlClientPort>;
}

export interface SqlTraceEntry {
  /** Capture order across every connection of the instrumented pool. */
  seq: number;
  /** Backend pid of a checked-out client; 0 when the statement ran on the pool. */
  connectionId: number;
  text: string;
  /** Buffers are copied at capture time, so a caller that reuses its array cannot rewrite history. */
  values: readonly unknown[];
  /** Input that could not be normalised (callback style, a submittable). Makes `c10.sql` not-covered. */
  opaque?: true;
}

export interface InstrumentedSqlPort extends SqlPort {
  trace(): SqlTraceEntry[];
  onQuery(listener: (entry: SqlTraceEntry) => void): () => void;
}

export interface ClockPort {
  now(): Date;
}

export interface TestClockPort extends ClockPort {
  /** Cumulative advance in milliseconds; never negative. */
  advance(ms: number): void;
}
