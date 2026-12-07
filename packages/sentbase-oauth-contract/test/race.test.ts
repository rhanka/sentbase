/**
 * The race helper (§5.2 C1, C2, C7, and C8's `race-mix`).
 *
 * Every race check has the same shape: `racers` parallel calls, `raceRounds` rounds. What these
 * tests pin is the *cost* of that shape: the suite's fixtures budget `checkTimeoutMs` of 30 s, and
 * a racer that boots a whole subject and seeds its own row per round spends the budget on setup
 * instead of on the contention the check exists to create. The design fixes `racers` and
 * `raceRounds` in `policy.json`, so the cost has to come from somewhere else.
 */

import { describe, expect, it } from "vitest";
import { runCheck } from "../src/conformance/support/check-context.js";
import { runRace } from "../src/conformance/support/race.js";
import type { CaseRun } from "../src/conformance/support/case-run.js";
import type { OAuthStoresSubjectV1 } from "../src/ports/index.js";

/** Counts how many racers were in flight at the same time. */
function concurrency(): { enter: () => void; leave: () => void; peak: () => number } {
  let live = 0;
  let peak = 0;
  return {
    enter(): void {
      live++;
      peak = Math.max(peak, live);
    },
    leave(): void {
      live--;
    },
    peak: () => peak,
  };
}

const tick = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe("runRace", () => {
  it("keeps every racer in flight together, in every round", async () => {
    const gauge = concurrency();
    const rounds = await runRace({ racers: 4, rounds: 3, racer: async () => {
      gauge.enter();
      await tick(5);
      gauge.leave();
    } });
    expect(rounds).toHaveLength(3);
    expect(gauge.peak()).toBe(4);
  });

  it("prepares each round once, not once per racer", async () => {
    let seeded = 0;
    const racer = async () => {
      await tick(1);
      return "ok";
    };
    await runRace({ racers: 5, rounds: 4, prepare: async () => void seeded++, racer });
    expect(seeded).toBe(4);
  });

  it("boots the racer subjects once for the whole check, and passes each its own", async () => {
    let boots = 0;
    const handled = new Set<number>();
    await runRace({
      racers: 3,
      rounds: 2,
      openRacer: async (index) => {
        boots++;
        return index;
      },
      racer: async (handle) => {
        handled.add(handle);
        await tick(1);
      },
    });
    expect(boots).toBe(3);
    expect([...handled].sort()).toEqual([0, 1, 2]);
  });

  it("returns one result array per round, in round order", async () => {
    let round = 0;
    const rounds = await runRace({
      racers: 2,
      rounds: 3,
      prepare: async () => {
        round++;
      },
      racer: async () => round,
    });
    expect(rounds).toEqual([
      [1, 1],
      [2, 2],
      [3, 3],
    ]);
  });

  it("closes subjects opened by a timed-out check before returning", async () => {
    let closed = 0;
    const stubSubject = {
      async close() {
        closed++;
      },
    } as unknown as OAuthStoresSubjectV1;
    const run = { opened: [], errors: [] } as unknown as CaseRun;
    const outcome = await runCheck(
      run,
      {
        id: "c1.hang",
        async run(r) {
          r.opened.push(stubSubject);
          await new Promise(() => undefined);
        },
      },
      25,
    );
    expect(outcome.receipt).toEqual({ id: "c1.hang", result: "fail", code: "timeout" });
    expect(closed).toBe(1);
    expect(run.opened).toHaveLength(0);
  });
});
