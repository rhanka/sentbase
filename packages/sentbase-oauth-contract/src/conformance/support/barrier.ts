/**
 * Two-connection interleaving (§2, C8).
 *
 * A `Gate` suspends a transaction callback until the suite opens it. Waiting for the other side
 * never assumes a fixed delay: the barrier polls `pg_stat_activity` through `adminSql` and settles
 * as soon as the peer backend reports `wait_event_type = 'Lock'`, or as soon as the peer has
 * settled on its own. A library that refuses at once instead of waiting therefore passes; the
 * verdict always rests on the final state, never on the observation.
 */

import type { Result, SqlPort } from "../../ports/index.js";

export interface Gate {
  /** Resolves when the gated callback signals that it has reached the gate. */
  readonly entered: Promise<void>;
  /** Signals that the gated callback has reached the gate; idempotent. */
  enter(): void;
  /** Resolves when the suite opens the gate. */
  readonly opened: Promise<void>;
  /** Opens the gate once; idempotent. */
  open(): void;
}

export function createGate(): Gate {
  let markEntered!: () => void;
  const entered = new Promise<void>((resolve) => {
    markEntered = resolve;
  });
  let isEntered = false;
  let release!: () => void;
  const opened = new Promise<void>((resolve) => {
    release = resolve;
  });
  let isOpen = false;
  return {
    entered,
    enter(): void {
      if (isEntered) return;
      isEntered = true;
      markEntered();
    },
    opened,
    open(): void {
      if (isOpen) return;
      isOpen = true;
      release();
    },
  };
}

export type Settled<T> = { settled: true; result: Result<T, string> } | { settled: false };

/** Wraps a promise so a caller can ask whether it settled without awaiting it. */
export function track<T>(promise: Promise<T>): { promise: Promise<T>; state: () => Settled<T> } {
  let outcome: Settled<T> = { settled: false };
  const tracked = promise.then(
    (value) => {
      outcome = { settled: true, result: { ok: true, value } as Result<never, string> as Result<T, string> };
      return value;
    },
    (error: unknown) => {
      outcome = { settled: true, result: { ok: false, error: { v: 1, code: String(error) } } };
      throw error;
    },
  );
  return { promise: tracked, state: () => outcome };
}

export interface LockWaitOptions {
  adminSql: SqlPort;
  /** Backend pids to watch (either a fixed list or a getter evaluated on each poll). */
  pids: readonly number[] | (() => readonly number[]);
  /** The peer's promise; once it settles there is nothing left to wait for. */
  peerSettled: () => boolean;
  timeoutMs: number;
  pollMs?: number;
}

/** True when any watched backend is waiting on a lock. */
export async function isWaitingOnLock(adminSql: SqlPort, pids: readonly number[]): Promise<boolean> {
  const live = pids.filter((pid) => Number.isInteger(pid) && pid > 0);
  if (live.length === 0) return false;
  // The pid list is bound as an array, so one stray backend cannot answer for the peer the trace
  // named. Rows for a pid that is gone simply do not come back.
  const rows = (
    await adminSql.query(
      `SELECT pid, wait_event_type FROM pg_catalog.pg_stat_activity WHERE pid = ANY($1::int[])`,
      [live],
    )
  ).rows;
  return rows.some(
    (row) => live.includes(Number(row.pid)) && String(row.wait_event_type ?? "") === "Lock",
  );
}

/**
 * Waits until the peer backend shows a lock wait or the peer settles, whichever comes first.
 * Returns what it observed so the caller can record it; it never throws on timeout, because a
 * peer that neither waits nor settles is reported by the check's own timeout.
 */
export async function awaitLockWait(options: LockWaitOptions): Promise<"lock-wait" | "peer-settled" | "timeout"> {
  const deadline = Date.now() + options.timeoutMs;
  const pollMs = options.pollMs ?? 5;
  for (;;) {
    if (options.peerSettled()) return "peer-settled";
    const watched = typeof options.pids === "function" ? options.pids() : options.pids;
    if (await isWaitingOnLock(options.adminSql, watched)) return "lock-wait";
    if (Date.now() >= deadline) return "timeout";
    await new Promise((resolve) => setTimeout(resolve, pollMs));
  }
}
