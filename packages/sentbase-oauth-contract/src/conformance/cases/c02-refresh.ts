/**
 * C2 · concurrent refresh (§5.2).
 *
 * A refresh token is the long-lived credential, so two readers of one leaf must never both win —
 * and a loser must never be able to present the family again. The policy value
 * `c2RaceLoserPolicy` decides whether a loser is only refused (`refuse-only`) or counts as reuse
 * and revokes the family (`revoke-family`, the recommended reading of the response).
 */

import { assert, clientOf, equal, tenantOf, principalOf, type CaseDefinition, type CaseRun } from "../support/case-run.js";
import { call, type Outcome } from "../support/guard.js";
import { CheckFailure } from "../support/check-context.js";
import { at, runRace } from "../support/race.js";
import type { RefreshIssue, Tx } from "../../ports/index.js";

const T = (seconds: number) => seconds * 1000;

function scopes(...names: string[]): string {
  return names.join(" ");
}

async function createFamily(run: CaseRun, overrides: { tenant?: string; principal?: string; client?: string; scope?: string } = {}) {
  const subject = await run.boot();
  const grant = {
    clientId: clientOf(run, overrides.client ?? "c-web"),
    principalId: principalOf(run, overrides.principal ?? "u-ada"),
    tenantId: tenantOf(run, overrides.tenant ?? "t-alpha"),
    scope: overrides.scope ?? scopes("tasks.read", "offline_access"),
  };
  const outcome = (await call(() =>
    subject.withTransaction(async (tx: Tx) => subject.refresh.createFamily(tx, grant)),
  )) as Outcome<RefreshIssue>;
  if (outcome.kind === "value") run.registry.add("refresh-token", outcome.value.token);
  if (outcome.kind === "refused") run.refusals.push("refresh.createFamily:" + outcome.code);
  return { subject, outcome, grant };
}

async function rotate(
  run: CaseRun,
  token: string,
  client = "c-web",
): Promise<Outcome<RefreshIssue>> {
  const subject = await run.boot();
  const outcome = (await call(() =>
    subject.withTransaction(async (tx: Tx) => subject.refresh.rotate(tx, { token, clientId: clientOf(run, client) })),
  )) as Outcome<RefreshIssue>;
  if (outcome.kind === "value") run.registry.add("refresh-token", outcome.value.token);
  if (outcome.kind === "refused") run.refusals.push("refresh.rotate:" + outcome.code);
  if (outcome.kind === "error") run.errors.push("refresh.rotate: " + String(outcome.error));
  return outcome;
}

async function status(run: CaseRun, familyId: string): Promise<{ status: "active" | "revoked"; liveLeaves: number }> {
  const subject = await run.boot();
  return subject.withTransaction(async (tx: Tx) => subject.refresh.familyStatus(tx, familyId));
}

/** The issued family, or a failed check: C2 cannot proceed without one. */
function issued(outcome: Outcome<RefreshIssue> | { kind: string; value?: unknown }): RefreshIssue {
  if (outcome.kind !== "value") throw new CheckFailure("refused", "createFamily");
  return (outcome as { value: RefreshIssue }).value;
}

export const caseC2: CaseDefinition = {
  id: "C2",
  setup: async (run) => {
    // Families need a standing consent: C2 must not depend on the state left by C3.
    const subject = await run.boot();
    await subject.withTransaction(async (tx: Tx) =>
      subject.consent.grant(
        tx,
        {
          clientId: clientOf(run, "c-web"),
          principalId: principalOf(run, "u-ada"),
          tenantId: tenantOf(run, "t-alpha"),
        },
        ["tasks.read", "tasks.write", "offline_access"],
      ),
    );
    await run.fixture.membership.enrol({ principalId: principalOf(run, "u-ada"), tenantId: tenantOf(run, "t-alpha") });
  },
  checks: [
    {
      id: "c2.rotate",
      async run(run) {
        const { outcome } = await createFamily(run);
        const family = issued(outcome);
        const ttlMs = T(run.hostPolicy.refreshTtlSeconds);
        const issuedAt = run.now().getTime();
        equal(family.expiresAt.getTime() - issuedAt, ttlMs, "refresh TTL");

        const rotated = await rotate(run, family.token);
        assert(rotated.kind === "value", "rotate", rotated.kind);
        assert(rotated.value.token !== family.token, "refresh token reused", undefined, "state-change");
        equal(rotated.value.familyId, family.familyId, "family changed on rotate");
        const after = await status(run, family.familyId);
        equal(after.liveLeaves, 1, "liveLeaves after one rotate");
        equal(after.status, "active", "family status after rotate");
      },
    },
    {
      id: "c2.race",
      async run(run) {
        // Under `revoke-family` a losing racer revokes the family it lost in, so every round needs
        // a family of its own: reusing one would race a dead leaf and win nothing.
        const fresh = run.policy.c2RaceLoserPolicy === "revoke-family";
        // The seeder is opened once, before any racer holds a connection: `createFamily` through
        // `run.boot()` would boot a subject into the same fixed pool the racers are saturating, so
        // the round's setup would queue behind the race it is preparing and the check would report
        // `timeout` without the contention having been slow at all.
        const seeder = await run.boot();
        const mint = async (overrides: { scope?: string } = {}) => {
          const outcome = (await call(() =>
            seeder.withTransaction(async (tx: Tx) =>
              seeder.refresh.createFamily(tx, {
                clientId: clientOf(run, "c-web"),
                principalId: principalOf(run, "u-ada"),
                tenantId: tenantOf(run, "t-alpha"),
                scope: overrides.scope ?? scopes("tasks.read", "offline_access"),
              }),
            ),
          )) as Outcome<RefreshIssue>;
          if (outcome.kind === "value") run.registry.add("refresh-token", outcome.value.token);
          if (outcome.kind === "refused") run.refusals.push("refresh.createFamily:" + outcome.code);
          return issued(outcome);
        };
        let family = await mint();
        let leaf = family.token;
        // One subject per racer for the whole check. A subject is stateless here — `rotate` reads
        // the family row — so reusing them costs a boot per racer instead of one per racer per
        // round. Under `revoke-family` a round needs a family of its own, so `prepare` mints one.
        const racers = await Promise.all(Array.from({ length: run.policy.racers }, () => run.boot()));
        const leaves: string[] = [];
        const rounds = await runRace<Outcome<RefreshIssue>>({
          racers: racers.length,
          rounds: run.policy.raceRounds,
          async prepare(round) {
            if (round > 0 && fresh) {
              family = await mint();
              leaf = family.token;
            }
            leaves.push(leaf);
          },
          afterRound(_round, results) {
            if (fresh) return;
            const wins = results.filter((result) => result.kind === "value");
            if (wins.length === 1) {
              leaf = (wins[0] as { kind: "value"; value: RefreshIssue }).value.token;
            }
          },
          racer: async (index, round) => {
            const subject = at(racers, index);
            const token = at(leaves, round);
            const outcome = (await call(() =>
              subject.withTransaction(async (tx: Tx) =>
                subject.refresh.rotate(tx, { token, clientId: clientOf(run, "c-web") }),
              ),
            )) as Outcome<RefreshIssue>;
            if (outcome.kind === "value") run.registry.add("refresh-token", outcome.value.token);
            if (outcome.kind === "refused") run.refusals.push("refresh.rotate:" + outcome.code);
            return outcome;
          },
        });
        for (const [round, results] of rounds.entries()) {
          const wins = results.filter((result) => result.kind === "value");
          assert(wins.length === 1, "race round " + round + " winners", String(wins.length));
          leaf = (wins[0] as { kind: "value"; value: { token: string } }).value.token;
        }
        for (const subject of racers) await run.close(subject);
        const after = await status(run, family.familyId);
        if (fresh) {
          equal(after.status, "revoked", "family after a losing race");
          equal(after.liveLeaves, 0, "liveLeaves after a losing race");
        } else {
          equal(after.liveLeaves, 1, "liveLeaves under refuse-only");
        }
      },
    },
    {
      id: "c2.reuse-revokes",
      async run(run) {
        const { outcome } = await createFamily(run);
        const family = issued(outcome);
        const first = family.token;
        const rotated = await rotate(run, first);
        assert(rotated.kind === "value", "rotate", rotated.kind);
        const reused = await rotate(run, first);
        assert(reused.kind === "refused" && reused.code === "invalid_grant", "reuse", undefined, "accepted");
        const after = await status(run, family.familyId);
        equal(after.status, "revoked", "family after reuse");
        equal(after.liveLeaves, 0, "liveLeaves after reuse");
        const successor = await rotate(run, rotated.value.token);
        assert(successor.kind === "refused", "successor of a revoked family", undefined, "accepted");
      },
    },
    {
      id: "c2.client-binding",
      async run(run) {
        const { outcome } = await createFamily(run);
        const family = issued(outcome);
        await run.fixture.membership.enrol({ principalId: principalOf(run, "u-ada"), tenantId: tenantOf(run, "t-alpha") });
        const wrong = await rotate(run, family.token, "c-cli");
        assert(wrong.kind === "refused" && wrong.code === "invalid_grant", "other client", undefined, "accepted");
        const after = await status(run, family.familyId);
        equal(after.status, "active", "family touched by a wrong client");
        const right = await rotate(run, family.token, "c-web");
        assert(right.kind === "value", "right client after a wrong one", right.kind);
      },
    },
    {
      id: "c2.expiry",
      async run(run) {
        const valid = issued((await createFamily(run)).outcome);
        run.advance(valid.expiresAt.getTime() - run.now().getTime() - 1);
        const ok = await rotate(run, valid.token);
        assert(ok.kind === "value", "rotate at E-1", ok.kind);

        const late = issued((await createFamily(run)).outcome);
        run.advance(late.expiresAt.getTime() - run.now().getTime());
        const refused = await rotate(run, late.token);
        assert(refused.kind === "refused" && refused.code === "invalid_grant", "rotate at E", undefined, "accepted");
      },
    },
  ],
};
