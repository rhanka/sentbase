/**
 * C1 · one-shot authorization code (§5.2).
 *
 * The code is the only credential a client presents before a token exists, so every check here
 * is about the code dying exactly once: on the successful redemption, not on a wrong binding, not
 * on a rollback, and never twice under a race.
 */

import type { Tx } from "../../ports/index.js";
import {
  assert,
  clientOf,
  equal,
  freshPkce,
  redirectOf,
  type CaseDefinition,
  type CaseRun,
} from "../support/case-run.js";
import { guarded } from "../support/guard.js";
import { at, runRace, winnersPerRound } from "../support/race.js";

const T = (seconds: number) => seconds * 1000;

/** One `code` + `redeem` pair with everything else held constant. */
async function issue(run: CaseRun, overrides: Parameters<CaseRun["code"]>[0] = {}): Promise<{ code: string; payload: ReturnType<CaseRun["code"]> }> {
  const subject = await run.boot();
  const code = run.secret("authorization-code");
  const payload = run.code(overrides);
  await subject.withTransaction(async (tx: Tx) => {
    await subject.codes.save(tx, code, payload);
  });
  return { code, payload };
}

async function redeem(
  run: CaseRun,
  query: { code: string; clientId: string; redirectUri: string; codeVerifier: string },
) {
  const subject = await run.boot();
  const outcome = await guarded(() =>
    subject.withTransaction(async (tx: Tx) => subject.codes.redeem(tx, query)),
  );
  if (outcome.kind === "refused") run.refusals.push("codes.redeem:" + outcome.code);
  if (outcome.kind === "error") run.errors.push("codes.redeem: " + String(outcome.error));
  return outcome;
}

export const caseC1: CaseDefinition = {
  id: "C1",
  checks: [
    {
      id: "c1.redeem-once",
      async run(run) {
        const pkce = freshPkce(run);
        const subject = await run.boot();
        const code = run.secret("authorization-code");
        const payload = run.code({ codeChallenge: run.knownChallenge });
        await subject.withTransaction(async (tx: Tx) => subject.codes.save(tx, code, payload));
        const redeemed = await subject.withTransaction(async (tx: Tx) =>
          subject.codes.redeem(tx, {
            code,
            clientId: payload.clientId,
            redirectUri: payload.redirectUri,
            codeVerifier: run.knownVerifier,
          }),
        );
        assert(redeemed.ok, "redeem-once", undefined, "refused");
        equal(redeemed.value, payload, "redeemed payload differs from the saved one");
        void pkce;
      },
    },
    {
      id: "c1.repeat",
      async run(run) {
        const code = run.secret("authorization-code");
        const payload = run.code({ codeChallenge: run.knownChallenge });
        const subject = await run.boot();
        await subject.withTransaction(async (tx: Tx) => subject.codes.save(tx, code, payload));
        const query = {
          code,
          clientId: payload.clientId,
          redirectUri: payload.redirectUri,
          codeVerifier: run.knownVerifier,
        };
        const first = await subject.withTransaction(async (tx: Tx) => subject.codes.redeem(tx, query));
        assert(first.ok, "first redeem", undefined, "refused");
        const second = await subject.withTransaction(async (tx: Tx) => subject.codes.redeem(tx, query));
        assert(!second.ok && second.error.code === "invalid_grant", "second redeem", undefined, "accepted");
        run.refusals.push("codes.redeem:invalid_grant");
      },
    },
    {
      id: "c1.race",
      async run(run) {
        // One subject per racer for the whole check, and one fresh code per round: the contention
        // is over the code row, so booting and seeding belong outside the raced section.
        const racers = await Promise.all(Array.from({ length: run.policy.racers }, () => run.boot()));
        const queries: Array<{ code: string; clientId: string; redirectUri: string; codeVerifier: string }> = [];
        const rounds = await runRace({
          racers: racers.length,
          rounds: run.policy.raceRounds,
          async prepare() {
            const code = run.secret("authorization-code");
            const payload = run.code({ codeChallenge: run.knownChallenge });
            const seeder = await run.boot();
            await seeder.withTransaction(async (tx: Tx) => seeder.codes.save(tx, code, payload));
            queries.push({
              code,
              clientId: payload.clientId,
              redirectUri: payload.redirectUri,
              codeVerifier: run.knownVerifier,
            });
          },
          racer: async (index, round) => {
            const subject = at(racers, index);
            const query = at(queries, round);
            return subject.withTransaction(async (tx: Tx) => subject.codes.redeem(tx, query));
          },
        });
        for (const [round, wins] of winnersPerRound(rounds, (result) => result.ok).entries()) {
          assert(wins === 1, "race round " + round, String(wins));
        }
        for (const subject of racers) await run.close(subject);
      },
    },
    {
      id: "c1.expired",
      async run(run) {
        const ttl = T(run.hostPolicy.authCodeTtlSeconds);
        const valid = await issue(run, { codeChallenge: run.knownChallenge });
        run.advance(ttl - 1);
        const ok = await redeem(run, {
          code: valid.code,
          clientId: valid.payload.clientId,
          redirectUri: valid.payload.redirectUri,
          codeVerifier: run.knownVerifier,
        });
        assert(ok.kind === "value", "expired at E-1", undefined, "refused");

        // The code is issued now, so its own expiry is a full TTL away: the second instance must be
        // advanced to its own boundary, not to the first one's.
        const late = await issue(run, { codeChallenge: run.knownChallenge });
        run.advance(ttl);
        const refused = await redeem(run, {
          code: late.code,
          clientId: late.payload.clientId,
          redirectUri: late.payload.redirectUri,
          codeVerifier: run.knownVerifier,
        });
        assert(refused.kind === "refused" && refused.code === "invalid_grant", "expired at E", undefined, "accepted");
      },
    },
    {
      id: "c1.wrong-binding",
      async run(run) {
        const pkce = freshPkce(run);
        const subject = await run.boot();
        const code = run.secret("authorization-code");
        const payload = run.code({
          clientId: clientOf(run, "c-cli"),
          redirectUri: redirectOf(run, "c-cli"),
          codeChallenge: pkce.challenge,
        });
        await subject.withTransaction(async (tx: Tx) => subject.codes.save(tx, code, payload));
        const attempts = [
          { redirectUri: "https://client.example.invalid/other", codeVerifier: pkce.verifier, clientId: payload.clientId },
          { redirectUri: payload.redirectUri, codeVerifier: freshPkce(run).verifier, clientId: payload.clientId },
          { redirectUri: payload.redirectUri, codeVerifier: pkce.verifier, clientId: clientOf(run, "c-alt") },
        ];
        for (const attempt of attempts) {
          const result = await subject.withTransaction(async (tx: Tx) =>
            subject.codes.redeem(tx, { code, ...attempt }),
          );
          assert(!result.ok && result.error.code === "invalid_grant", "wrong binding", undefined, "accepted");
          run.refusals.push("codes.redeem:invalid_grant");
        }
        const correct = await subject.withTransaction(async (tx: Tx) =>
          subject.codes.redeem(tx, {
            code,
            clientId: payload.clientId,
            redirectUri: payload.redirectUri,
            codeVerifier: pkce.verifier,
          }),
        );
        assert(correct.ok, "code consumed by a wrong binding", undefined, "refused");
      },
    },
    {
      id: "c1.uniform",
      async run(run) {
        const subject = await run.boot();
        const rawRedeem = async (query: { code: string; clientId: string; redirectUri: string; codeVerifier: string }) => {
          const result = await subject.withTransaction(async (tx: Tx) => subject.codes.redeem(tx, query));
          if (!result.ok) run.refusals.push("codes.redeem:" + result.error.code);
          return result;
        };
        const unknown = await rawRedeem({
          code: run.secret("authorization-code"),
          clientId: clientOf(run, "c-cli"),
          redirectUri: redirectOf(run, "c-cli"),
          codeVerifier: run.knownVerifier,
        });
        const used = await issue(run, {
          clientId: clientOf(run, "c-cli"),
          redirectUri: redirectOf(run, "c-cli"),
          codeChallenge: run.knownChallenge,
        });
        const usedQuery = {
          code: used.code,
          clientId: used.payload.clientId,
          redirectUri: used.payload.redirectUri,
          codeVerifier: run.knownVerifier,
        };
        await rawRedeem(usedQuery);
        const reused = await rawRedeem(usedQuery);
        const expired = await issue(run, {
          clientId: clientOf(run, "c-cli"),
          redirectUri: redirectOf(run, "c-cli"),
          codeChallenge: run.knownChallenge,
        });
        run.advance(T(run.hostPolicy.authCodeTtlSeconds));
        const stale = await rawRedeem({
          code: expired.code,
          clientId: expired.payload.clientId,
          redirectUri: expired.payload.redirectUri,
          codeVerifier: run.knownVerifier,
        });
        const pkce = freshPkce(run);
        const bound = await issue(run, {
          clientId: clientOf(run, "c-cli"),
          redirectUri: redirectOf(run, "c-cli"),
          codeChallenge: pkce.challenge,
        });
        const wrongRedirect = await rawRedeem({
          code: bound.code,
          clientId: bound.payload.clientId,
          redirectUri: "https://client.example.invalid/other",
          codeVerifier: pkce.verifier,
        });
        const wrongVerifier = await rawRedeem({
          code: bound.code,
          clientId: bound.payload.clientId,
          redirectUri: bound.payload.redirectUri,
          codeVerifier: freshPkce(run).verifier,
        });
        const wrongClient = await rawRedeem({
          code: bound.code,
          clientId: clientOf(run, "c-alt"),
          redirectUri: bound.payload.redirectUri,
          codeVerifier: pkce.verifier,
        });
        const expected = { ok: false, error: { v: 1, code: "invalid_grant" } };
        for (const [cause, result] of [
          ["unknown", unknown],
          ["used", reused],
          ["expired", stale],
          ["wrong-redirect", wrongRedirect],
          ["wrong-verifier", wrongVerifier],
          ["wrong-client", wrongClient],
        ] as const) {
          assert(!result.ok, "uniform refusal " + cause, "accepted", "accepted");
          equal(result, expected, "uniform refusal " + cause);
        }
      },
    },
    {
      id: "c1.rollback",
      async run(run) {
        const pkce = freshPkce(run);
        const code = run.secret("authorization-code");
        const payload = run.code({ codeChallenge: pkce.challenge });
        const subject = await run.boot();
        await subject.withTransaction(async (tx: Tx) => subject.codes.save(tx, code, payload));
        let thrown = false;
        try {
          await subject.withTransaction(async (tx: Tx) => {
            const redeemed = await subject.codes.redeem(tx, {
              code,
              clientId: payload.clientId,
              redirectUri: payload.redirectUri,
              codeVerifier: pkce.verifier,
            });
            assert(redeemed.ok, "redeem before rollback", undefined, "refused");
            throw new Error("c1.rollback");
          });
        } catch {
          thrown = true;
        }
        assert(thrown, "rollback transaction did not reject");
        const again = await subject.withTransaction(async (tx: Tx) =>
          subject.codes.redeem(tx, {
            code,
            clientId: payload.clientId,
            redirectUri: payload.redirectUri,
            codeVerifier: pkce.verifier,
          }),
        );
        assert(again.ok, "code lost on rollback", undefined, "refused");
      },
    },
  ],
};
