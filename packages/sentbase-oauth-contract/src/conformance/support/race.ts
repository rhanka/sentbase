/**
 * The shared shape of a race check (§5.2 C1, C2, C7, and C8's `race-mix`).
 *
 * Every race check says the same thing: `racers` parallel calls, `raceRounds` rounds, exactly one
 * of them wins. Only the racers' work changes. The cost is what has to be watched: a racer that
 * boots a subject and seeds its own row spends the check's 30 s budget on setup rather than on the
 * contention the check exists to create, and then reports `timeout` — which says nothing about the
 * library. So the racer subjects are opened **once per check** and the round's state is prepared
 * **once per round**, while `racers` and `raceRounds` keep the values `policy.json` fixes.
 *
 * The racers of one round are all in flight together: each is started before the array is awaited,
 * which is what makes the round a race and not a sequence.
 */

export interface RaceOptions<R, H> {
  /** Parallel calls per round, from `policy.json`. */
  racers: number;
  /** How many rounds, from `policy.json`. */
  rounds: number;
  /** Opens one racer's handle; called `racers` times for the whole check. */
  openRacer?: (index: number) => Promise<H>;
  /** Per round, before the racers start: the row they will all contend for. */
  prepare?: (round: number) => Promise<void>;
  /** Per round, after every racer of the round settled: passes round results forward before the next prepare. */
  afterRound?: (round: number, results: R[]) => Promise<void> | void;
  /** One racer's call. Receives its handle and the round it belongs to. */
  racer: (handle: H, round: number) => Promise<R>;
}

/**
 * Runs `rounds` rounds of `racers` parallel calls and returns each round's results in round order.
 * Handles are opened before the first round and handed back afterwards, so a check closes them
 * once however many rounds ran.
 */
export async function runRace<R, H = number>(options: RaceOptions<R, H>): Promise<R[][]> {
  const handles = await Promise.all(
    Array.from({ length: options.racers }, async (_, index) =>
      options.openRacer === undefined ? (index as unknown as H) : options.openRacer(index),
    ),
  );
  const rounds: R[][] = [];
  for (let round = 0; round < options.rounds; round++) {
    if (options.prepare !== undefined) await options.prepare(round);
    // Started, not awaited, one by one: every racer of this round is in flight before any is joined.
    const pending = handles.map(async (handle) => options.racer(handle, round));
    const results = await Promise.all(pending);
    rounds.push(results);
    if (options.afterRound !== undefined) await options.afterRound(round, results);
  }
  return rounds;
}

/** Exactly one winner per round, as `c1.race`, `c2.race`, `c7.state-race` and `r2.refresh-race` read it. */
export function winnersPerRound<R>(rounds: R[][], won: (result: R) => boolean): number[] {
  return rounds.map((results) => results.filter(won).length);
}

/**
 * The element at `index`, or a thrown error naming the caller.
 *
 * The race arrays are built to a length the policy fixes, so an index the caller's own loop
 * produced is always in range; the repository compiles with `noUncheckedIndexedAccess`, and this
 * keeps the checks readable without an assertion on every line.
 */
export function at<T>(items: readonly T[], index: number): T {
  const item = items[index];
  if (item === undefined) throw new Error("race: no element at " + index);
  return item;
}
