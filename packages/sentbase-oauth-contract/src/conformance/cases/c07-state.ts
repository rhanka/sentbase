/**
 * C7 · state and consent (§5.2).
 *
 * Two things share this case because they share a failure mode: a row that must be readable
 * exactly once (the `state` parameter) and a row that must be read under every member of its key
 * (the consent). A consent keyed without its tenant, or a state row consumed by a
 * select-then-delete, passes a single-connection test and fails here.
 */

import type { Tx } from "../../ports/index.js";
import {
  assert,
  clientOf,
  equal,
  principalOf,
  tenantOf,
  type CaseDefinition,
  type CaseRun,
} from "../support/case-run.js";
import { call } from "../support/guard.js";
import { at, runRace } from "../support/race.js";

const T = (seconds: number) => seconds * 1000;

async function save(run: CaseRun, subject: Awaited<ReturnType<CaseRun["boot"]>>, key: string, ttlSec: number, payload: unknown) {
  return call(() =>
    subject.withTransaction(async (tx: Tx) => subject.state.save(tx, key, run.json(payload), ttlSec)),
  );
}

async function consume(run: CaseRun, subject: Awaited<ReturnType<CaseRun["boot"]>>, key: string) {
  const outcome = await call(() => subject.withTransaction(async (tx: Tx) => subject.state.consume(tx, key)));
  if (outcome.kind === "error") run.errors.push("state.consume: " + String(outcome.error));
  return outcome;
}

function consentKey(run: CaseRun, client: string, principal: string, tenant: string | null) {
  return {
    clientId: clientOf(run, client),
    principalId: principalOf(run, principal),
    tenantId: tenant === null ? null : tenantOf(run, tenant),
  };
}

export const caseC7: CaseDefinition = {
  id: "C7",
  setup: async (run) => {
    for (const tenant of run.vectors.world.tenants) {
      await run.fixture.membership.enrol({ principalId: principalOf(run, "u-ada"), tenantId: tenantOf(run, tenant) });
    }
  },
  checks: [
    {
      id: "c7.state-once",
      async run(run) {
        const saver = await run.boot();
        const reader = await run.boot();
        const key = run.secret("state-key");
        const saved = await save(run, saver, key, 300, { nonce: "n-1" });
        assert(saved.kind === "value", "state.save", saved.kind);
        const first = await consume(run, reader, key);
        assert(first.kind === "value", "state.consume", first.kind);
        equal(first.value, { nonce: "n-1" }, "consume payload");
        const second = await consume(run, reader, key);
        assert(second.kind === "value", "second consume", second.kind);
        equal(second.value, null, "second consume returned a payload");
      },
    },
    {
      id: "c7.state-race",
      async run(run) {
        // One subject per racer, one fresh key per round: the row is the contested thing, so a boot
        // inside the raced section would measure the fixture rather than the consume.
        const racers = await Promise.all(Array.from({ length: run.policy.racers }, () => run.boot()));
        const keys: string[] = [];
        const rounds = await runRace({
          racers: racers.length,
          rounds: run.policy.raceRounds,
          async prepare(round) {
            const key = run.secret("state-key");
            const saved = await save(run, at(racers, 0), key, 300, { round });
            assert(saved.kind === "value", "state.save", saved.kind);
            keys.push(key);
          },
          racer: async (index, round) => consume(run, at(racers, index), at(keys, round)),
        });
        for (const [round, results] of rounds.entries()) {
          const wins = results.filter((outcome) => outcome.kind === "value" && outcome.value !== null);
          assert(wins.length === 1, "state race round " + round, String(wins.length));
        }
        for (const subject of racers) await run.close(subject);
      },
    },
    {
      id: "c7.state-expiry",
      async run(run) {
        const subject = await run.boot();
        const ttlSec = 60;
        const valid = run.secret("state-key");
        const saved = await save(run, subject, valid, ttlSec, { ttl: ttlSec });
        assert(saved.kind === "value", "state.save", saved.kind);
        run.advance(T(ttlSec) - 1);
        const inTime = await consume(run, subject, valid);
        assert(inTime.kind === "value", "consume at T-1", inTime.kind);
        equal(inTime.value, { ttl: ttlSec }, "payload at T-1");

        const late = run.secret("state-key");
        const savedLate = await save(run, subject, late, ttlSec, { ttl: ttlSec });
        assert(savedLate.kind === "value", "state.save", savedLate.kind);
        // Saved now, so the second key expires a full TTL from now: advance to its own boundary.
        run.advance(T(ttlSec));
        const expired = await consume(run, subject, late);
        assert(expired.kind === "value", "consume at T", expired.kind);
        equal(expired.value, null, "expired key returned a payload");
      },
    },
    {
      id: "c7.state-rollback",
      async run(run) {
        const subject = await run.boot();
        const key = run.secret("state-key");
        const saved = await save(run, subject, key, 300, { once: true });
        assert(saved.kind === "value", "state.save", saved.kind);
        let thrown = false;
        try {
          await subject.withTransaction(async (tx: Tx) => {
            const payload = await subject.state.consume(tx, key);
            assert(payload !== null, "consume before rollback");
            throw new Error("c7.state-rollback");
          });
        } catch {
          thrown = true;
        }
        assert(thrown, "rollback transaction did not reject");
        const again = await consume(run, subject, key);
        assert(again.kind === "value", "consume after rollback", again.kind);
        equal(again.value, { once: true }, "payload after rollback");
      },
    },
    {
      id: "c7.consent-key",
      async run(run) {
        // Consent is keyed, not schema-local to this check, and C3 has already granted consent
        // under some of these keys on the main schema. The substitutions have to be read where no
        // earlier case wrote, so the check owns a schema of its own.
        const schema = await run.isolate("c7key");
        const subject = await run.boot(schema);
        const key = consentKey(run, "c-web", "u-ada", "t-alpha");
        const granted = await subject.withTransaction(async (tx: Tx) => subject.consent.grant(tx, key, ["tasks.read"]));
        assert(granted.generation.length > 0, "consent generation");
        const substitutions = [
          consentKey(run, "c-cli", "u-ada", "t-alpha"),
          consentKey(run, "c-web", "u-bob", "t-alpha"),
          consentKey(run, "c-web", "u-ada", "t-beta"),
        ];
        for (const substitute of substitutions) {
          const read = await subject.withTransaction(async (tx: Tx) => subject.consent.read(tx, substitute));
          equal(read, null, "consent read under a substituted key");
        }
        const direct = await subject.withTransaction(async (tx: Tx) => subject.consent.read(tx, key));
        equal(direct?.scopes, ["tasks.read"], "consent read under its own key");
      },
    },
    {
      id: "c7.cross-tenant-grant",
      async run(run) {
        // Only the `t-alpha` consent may exist, or a `t-beta` grant would succeed on a consent an
        // earlier case left behind: the isolation is the check's own schema.
        const schema = await run.isolate("c7cross");
        const subject = await run.boot(schema);
        const alpha = consentKey(run, "c-web", "u-ada", "t-alpha");
        await subject.withTransaction(async (tx: Tx) => subject.consent.grant(tx, alpha, ["tasks.read", "offline_access"]));
        const grant = {
          clientId: clientOf(run, "c-web"),
          principalId: principalOf(run, "u-ada"),
          tenantId: tenantOf(run, "t-beta"),
          scope: "tasks.read offline_access",
        };
        const crossed = await call(() => subject.withTransaction(async (tx: Tx) => subject.refresh.createFamily(tx, grant)));
        assert(crossed.kind === "refused" && crossed.code === "consent_required", "cross-tenant grant", crossed.kind);
        run.refusals.push("refresh.createFamily:consent_required");
      },
    },
    {
      id: "c7.tenantless",
      async run(run) {
        // The check needs a principal the other cases have not already given a tenant-wide consent
        // to, so the only consent that exists on this key is the tenant-less one.
        const subject = await run.boot();
        const key = {
          clientId: clientOf(run, "c-cli"),
          principalId: principalOf(run, "u-bob"),
          tenantId: tenantOf(run, "t-beta"),
        };
        await run.fixture.membership.enrol({ principalId: key.principalId, tenantId: key.tenantId });
        const tenantless = { ...key, tenantId: null };
        await subject.withTransaction(async (tx: Tx) => subject.consent.grant(tx, tenantless, ["tasks.read", "offline_access"]));
        const grant = {
          clientId: key.clientId,
          principalId: key.principalId,
          tenantId: key.tenantId,
          scope: "tasks.read offline_access",
        };
        const refused = await call(() => subject.withTransaction(async (tx: Tx) => subject.refresh.createFamily(tx, grant)));
        assert(refused.kind === "refused" && refused.code === "consent_required", "tenantless consent", refused.kind);
        run.refusals.push("refresh.createFamily:consent_required");
      },
    },
  ],
};
