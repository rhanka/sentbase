/**
 * The barrier (§2, C8) — the one place the suite synchronises on an observation instead of a
 * delay. These checks pin the three outcomes it can report, so a case that depends on it can tell
 * "the peer waited on our lock" from "the peer settled on its own" from "we gave up".
 */

import { describe, expect, it } from "vitest";
import { awaitLockWait, createGate, isWaitingOnLock, track } from "../src/conformance/support/barrier.js";
import type { SqlPort } from "../src/ports/index.js";

function statActivity(rows: Record<string, unknown>[]): SqlPort {
  return {
    async query() {
      return { rows, rowCount: rows.length };
    },
    async connect() {
      throw new Error("connect");
    },
  } as unknown as SqlPort;
}

describe("barrier", () => {
  it("opens a gate once and keeps it open", async () => {
    const gate = createGate();
    let seen = 0;
    const waiter = gate.opened.then(() => {
      seen++;
    });
    expect(seen).toBe(0);
    gate.open();
    gate.open();
    await waiter;
    await gate.opened;
    expect(seen).toBe(1);
  });

  it("reports a watched backend that is waiting on a lock", async () => {
    const adminSql = statActivity([
      { pid: 42, wait_event_type: "Lock" },
      { pid: 43, wait_event_type: "Client" },
    ]);
    expect(await isWaitingOnLock(adminSql, [43])).toBe(false);
    expect(await isWaitingOnLock(adminSql, [42])).toBe(true);
  });

  it("never reports a lock wait without a live backend id", async () => {
    const adminSql = statActivity([{ pid: 42, wait_event_type: "Lock" }]);
    expect(await isWaitingOnLock(adminSql, [0, -1])).toBe(false);
    const empty = statActivity([]);
    expect(await isWaitingOnLock(empty, [42])).toBe(false);
  });

  it("reports a peer that settles before it ever waits", async () => {
    const tracked = track(Promise.resolve("done"));
    await tracked.promise;
    expect(tracked.state()).toEqual({ settled: true, result: { ok: true, value: "done" } });
    const outcome = await awaitLockWait({
      adminSql: statActivity([{ pid: 7, wait_event_type: "Client" }]),
      pids: [7],
      peerSettled: () => tracked.state().settled,
      timeoutMs: 50,
    });
    expect(outcome).toBe("peer-settled");
  });

  it("reports a lock wait for a peer that is still blocked", async () => {
    const outcome = await awaitLockWait({
      adminSql: statActivity([{ pid: 7, wait_event_type: "Lock" }]),
      pids: [7],
      peerSettled: () => false,
      timeoutMs: 50,
    });
    expect(outcome).toBe("lock-wait");
  });

  it("gives up on a peer that neither waits nor settles", async () => {
    const started = Date.now();
    const outcome = await awaitLockWait({
      adminSql: statActivity([{ pid: 7, wait_event_type: "Client" }]),
      pids: [7],
      peerSettled: () => false,
      timeoutMs: 30,
      pollMs: 5,
    });
    expect(outcome).toBe("timeout");
    expect(Date.now() - started).toBeGreaterThanOrEqual(25);
  });

  it("records a rejection in the tracked state and keeps propagating it", async () => {
    const tracked = track(Promise.reject(new Error("boom")));
    await expect(tracked.promise).rejects.toThrow("boom");
    expect(tracked.state().settled).toBe(true);
  });

  it("signals gate entry idempotently and supports dynamic pid getters in awaitLockWait", async () => {
    const gate = createGate();
    let entered = 0;
    const waitEnter = gate.entered.then(() => {
      entered++;
    });
    expect(entered).toBe(0);
    gate.enter();
    gate.enter();
    await waitEnter;
    expect(entered).toBe(1);

    let polls = 0;
    const outcome = await awaitLockWait({
      adminSql: statActivity([{ pid: 99, wait_event_type: "Lock" }]),
      pids: () => {
        polls++;
        return polls >= 2 ? [99] : [];
      },
      peerSettled: () => false,
      timeoutMs: 100,
      pollMs: 5,
    });
    expect(outcome).toBe("lock-wait");
    expect(polls).toBeGreaterThanOrEqual(2);
  });
});
