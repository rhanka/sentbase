/**
 * C8 · transactions and locks (§5.2).
 *
 * Two properties the map states without qualification: every store mutation is transactional,
 * and a revoked family never hands out a successor. The first is checked by rolling every
 * `tx`-accepting operation back and comparing the schema's rows; the second by suspending one
 * transaction while the other runs, synchronised on an observed lock wait rather than a delay.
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
import { awaitLockWait, track } from "../support/barrier.js";
import { at, runRace } from "../support/race.js";
import { call, guarded, settle } from "../support/guard.js";
import { renderError } from "../support/check-context.js";
import { captureKeys } from "../support/keys.js";
import { rowDigest } from "../support/rows.js";

const T = (seconds: number) => seconds * 1000;

/**
 * A family for this check, with the consent it depends on re-granted first.
 *
 * C8's checks share one schema, and one of them withdraws a scope, which bumps the consent
 * generation and so revokes every family bound to the previous one. Re-granting here makes each
 * check own the state it asserts on, instead of inheriting a neighbour's withdrawal.
 */
async function ownFamily(run: CaseRun, subject: Awaited<ReturnType<CaseRun["boot"]>>) {
  const key = {
    clientId: clientOf(run, "c-web"),
    principalId: principalOf(run, "u-ada"),
    tenantId: tenantOf(run, "t-alpha"),
  };
  await subject.withTransaction(async (tx: Tx) =>
    subject.consent.grant(tx, key, ["tasks.read", "tasks.write", "offline_access"]),
  );
  const result = await subject.withTransaction(async (tx: Tx) =>
    subject.refresh.createFamily(tx, { ...key, scope: "tasks.read offline_access" }),
  );
  if (result.ok) run.registry.add("refresh-token", result.value.token);
  return result;
}

export const caseC8: CaseDefinition = {
  id: "C8",
  setup: async (run) => {
    await run.fixture.membership.setAccountActive(principalOf(run, "u-ada"), true);
    for (const tenant of run.vectors.world.tenants) {
      await run.fixture.membership.enrol({ principalId: principalOf(run, "u-ada"), tenantId: tenantOf(run, tenant) });
    }
    const subject = await run.boot();
    for (const tenant of run.vectors.world.tenants) {
      await subject.withTransaction(async (tx: Tx) =>
        subject.consent.grant(
          tx,
          {
            clientId: clientOf(run, "c-web"),
            principalId: principalOf(run, "u-ada"),
            tenantId: tenantOf(run, tenant),
          },
          ["tasks.read", "tasks.write", "offline_access"],
        ),
      );
    }
  },
  checks: [
    {
      id: "c8.atomic-each",
      async run(run) {
        const subject = await run.boot();
        const family = await ownFamily(run, subject);
        assert(family.ok, "createFamily for the mutation set", undefined, "refused");
        // The baseline is taken *after* every committed fixture step: it exists to catch a mutation
        // that survived its rollback, not the setup that preceded it.
        const before = await rowDigest(run.fixture.adminSql, run.manifest);
        const code = run.secret("authorization-code");
        const payload = run.code({ codeChallenge: run.knownChallenge });
        const stateKey = run.secret("state-key");
        const key = {
          clientId: clientOf(run, "c-web"),
          principalId: principalOf(run, "u-ada"),
          tenantId: tenantOf(run, "t-alpha"),
        };
        // Every `tx`-accepting mutating operation of §3.4, each rolled back on its own.
        const mutations: Array<[string, (tx: unknown) => Promise<unknown>]> = [
          ["codes.save", (tx) => subject.codes.save(tx as never, code, payload)],
          [
            "codes.redeem",
            async (tx: Tx) => {
              await subject.codes.save(tx as never, code, payload);
              return subject.codes.redeem(tx as never, {
                code,
                clientId: payload.clientId,
                redirectUri: payload.redirectUri,
                codeVerifier: run.knownVerifier,
              });
            },
          ],
          [
            "refresh.createFamily",
            (tx) =>
              subject.refresh.createFamily(tx as never, {
                clientId: key.clientId,
                principalId: key.principalId,
                tenantId: key.tenantId,
                scope: "tasks.read offline_access",
              }),
          ],
          ["refresh.rotate", (tx) => subject.refresh.rotate(tx as never, { token: family.value.token, clientId: key.clientId })],
          ["refresh.revokeFamily", (tx) => subject.refresh.revokeFamily(tx as never, family.value.familyId)],
          ["consent.grant", (tx) => subject.consent.grant(tx as never, key, ["tasks.read"])],
          ["consent.withdraw", (tx) => subject.consent.withdraw(tx as never, key, ["tasks.read"])],
          [
            "membership.invalidate",
            (tx) => subject.membership.invalidate(tx as never, { principalId: key.principalId, tenantId: key.tenantId }),
          ],
          ["state.save", (tx) => subject.state.save(tx as never, stateKey, run.json({ rolled: true }), 300)],
          [
            "state.consume",
            async (tx: Tx) => {
              await subject.state.save(tx as never, stateKey, run.json({ rolled: true }), 300);
              return subject.state.consume(tx as never, stateKey);
            },
          ],
        ];
        for (const [name, mutate] of mutations) {
          try {
            await subject.withTransaction(async (tx: Tx) => {
              await mutate(tx);
              throw new Error("c8.atomic-each " + name);
            });
          } catch {
            // The rollback is the point of the check.
          }
          const after = await rowDigest(run.fixture.adminSql, run.manifest);
          equal(after, before, "row digest changed by a rolled-back " + name);
        }
      },
    },
    {
      id: "c8.storage-failure",
      async run(run) {
        const subject = await run.boot();
        const family = await ownFamily(run, subject);
        assert(family.ok, "createFamily", undefined, "refused");
        const before = await rowDigest(run.fixture.adminSql, run.manifest);
        const trigger = `l03_c8_${run.identity.runId}`;
        const table = `"${run.manifest.schema}"."${run.manifest.refreshTokens.table}"`;
        await run.fixture.adminSql.query(
          `CREATE OR REPLACE FUNCTION "${run.manifest.schema}".${trigger}_fn() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN RAISE EXCEPTION 'l03 injected failure'; END $$`,
        );
        await run.fixture.adminSql.query(
          `CREATE TRIGGER ${trigger} BEFORE INSERT ON ${table} FOR EACH ROW EXECUTE FUNCTION "${run.manifest.schema}".${trigger}_fn()`,
        );
        try {
          const rotated = await guarded(() =>
            subject.withTransaction(async (tx: Tx) => subject.refresh.rotate(tx, { token: family.value.token, clientId: clientOf(run, "c-web") })),
          );
          assert(rotated.kind === "storage", "rotate under a failing insert", rotated.kind);
          equal(rotated.kind === "storage" ? rotated.failure.code : "", "storage_failure", "failure code");
          equal(renderError(rotated.kind === "storage" ? rotated.failure : null).includes("l03 injected failure"), false, "driver message leaked");
          const after = await rowDigest(run.fixture.adminSql, run.manifest);
          equal(after, before, "row digest changed by a failed rotate");
        } finally {
          await run.fixture.adminSql.query(`DROP TRIGGER ${trigger} ON ${table}`);
          await run.fixture.adminSql.query(`DROP FUNCTION "${run.manifest.schema}".${trigger}_fn()`);
        }
        const retried = await subject.withTransaction(async (tx: Tx) =>
          subject.refresh.rotate(tx, { token: family.value.token, clientId: clientOf(run, "c-web") }),
        );
        assert(retried.ok, "rotate after the trigger was dropped", undefined, "refused");
        run.registry.add("refresh-token", retried.value.token);
      },
    },
    {
      id: "c8.jwks-atomic",
      async run(run) {
        const schema = await run.isolate("c8jwks");
        const manifest = run.fixture.manifest({ schema });
        const trigger = `l03_c8j_${run.identity.runId}`;
        const table = `"${schema}"."${manifest.signingKeys.table}"`;
        const subject = await run.boot(schema);
        await subject.jwks.create();
        await subject.jwks.create();
        const published = await subject.jwks.listPublic();
        await captureKeys(run, schema, published);
        const before = await rowDigest(run.fixture.adminSql, manifest);
        await run.fixture.adminSql.query(
          `CREATE OR REPLACE FUNCTION "${schema}".${trigger}_fn() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN RAISE EXCEPTION 'l03 injected failure'; END $$`,
        );
        await run.fixture.adminSql.query(
          `CREATE TRIGGER ${trigger} BEFORE INSERT ON ${table} FOR EACH ROW EXECUTE FUNCTION "${schema}".${trigger}_fn()`,
        );
        try {
          const created = await guarded(() => subject.jwks.create());
          assert(created.kind === "storage", "jwks.create under a failing insert", created.kind);
          const after = await rowDigest(run.fixture.adminSql, manifest);
          equal(after, before, "signing key rows changed by a failed create");
          equal((await subject.jwks.listPublic()).length, published.length, "a failed create published a key");
        } finally {
          await run.fixture.adminSql.query(`DROP TRIGGER ${trigger} ON ${table}`);
          await run.fixture.adminSql.query(`DROP FUNCTION "${schema}".${trigger}_fn()`);
        }

        // Trigger raising on the second updated row during rewrap(): after it is dropped, rewrap()
        // completes and every envelope still recovers (§5.2 c8.jwks-atomic).
        await run.fixture.kek.rotate();
        for (const material of run.fixture.kek.testMaterial()) run.registry.add("kek", material);
        const seq = `l03_c8u_seq_${run.identity.runId}`;
        const upd = `l03_c8u_${run.identity.runId}`;
        await run.fixture.adminSql.query(`CREATE SEQUENCE "${schema}".${seq}`);
        await run.fixture.adminSql.query(
          `CREATE OR REPLACE FUNCTION "${schema}".${upd}_fn() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             IF nextval('"${schema}".${seq}') >= 2 THEN
               RAISE EXCEPTION 'l03 injected rewrap failure';
             END IF;
             RETURN NEW;
           END $$`,
        );
        await run.fixture.adminSql.query(
          `CREATE TRIGGER ${upd} BEFORE UPDATE ON ${table} FOR EACH ROW EXECUTE FUNCTION "${schema}".${upd}_fn()`,
        );
        try {
          const rewrapped = await guarded(() => subject.jwks.rewrap());
          assert(rewrapped.kind === "storage", "jwks.rewrap under a failing second update", rewrapped.kind);
        } finally {
          await run.fixture.adminSql.query(`DROP TRIGGER ${upd} ON ${table}`);
          await run.fixture.adminSql.query(`DROP FUNCTION "${schema}".${upd}_fn()`);
          await run.fixture.adminSql.query(`DROP SEQUENCE "${schema}".${seq}`);
        }
        const completed = await subject.jwks.rewrap();
        equal(completed.remaining, 0, "rewrap completed after trigger dropped");
        await run.close(subject);
        const recovered = await run.fixture.recover({ schema });
        assert(recovered.ok, "recover after a failed create and failed rewrap");
        equal(recovered.value.length, published.length, "every envelope still recovers");
      },
    },
    {
      id: "c8.revoke-then-refresh",
      async run(run) {
        const subject = await run.boot();
        const family = await ownFamily(run, subject);
        assert(family.ok, "createFamily", undefined, "refused");
        const gate = run.gate();
        // Wait for `revokeFamily` to finish and signal `gate.enter()` before starting the
        // competing rotate, so scheduling can never invert the start order.
        const revoker = await run.boot();
        const t1TraceStart = run.fixture.sql.trace().length;
        const t1 = track(
          revoker.withTransaction(async (tx: Tx) => {
            await revoker.refresh.revokeFamily(tx, family.value.familyId);
            gate.enter();
            await gate.opened;
          }),
        );
        try {
          await Promise.race([gate.entered, t1.promise]);
          const t1Pids = new Set(backendPidsSince(run, t1TraceStart));
          const rotateSubject = await run.boot();
          const t2TraceStart = run.fixture.sql.trace().length;
          const t2 = track(
            guarded(() =>
              rotateSubject.withTransaction(async (tx: Tx) =>
                rotateSubject.refresh.rotate(tx, { token: family.value.token, clientId: clientOf(run, "c-web") }),
              ),
            ),
          );
          await awaitLockWait({
            adminSql: run.fixture.adminSql,
            pids: () => backendPidsSince(run, t2TraceStart, t1Pids),
            peerSettled: () => t2.state().settled,
            timeoutMs: T(5),
          });
          gate.open();
          await t1.promise;
          const result = await t2.promise;
          assert(result.kind === "refused" && result.code === "invalid_grant", "rotate racing a revoke", result.kind);
          const after = await rotateSubject.withTransaction(async (tx: Tx) => rotateSubject.refresh.familyStatus(tx, family.value.familyId));
          equal(after.liveLeaves, 0, "liveLeaves after a racing revoke");
        } finally {
          gate.open();
        }
      },
    },
    {
      id: "c8.refresh-then-revoke",
      async run(run) {
        const subject = await run.boot();
        const family = await ownFamily(run, subject);
        assert(family.ok, "createFamily", undefined, "refused");
        const gate = run.gate();
        // T1 rotates, signals `gate.enter()` and then waits on the gate; T2 revokes. Which of the
        // two gets the family row first is the library's business: §5.2 says the verdict rests on
        // the final state, and a library that makes T1 refuse at once instead of waiting passes.
        const rotator = await run.boot();
        const t1TraceStart = run.fixture.sql.trace().length;
        const t1 = track(
          guarded(() =>
            rotator.withTransaction(async (tx: Tx) => {
              const rotated = await rotator.refresh.rotate(tx, { token: family.value.token, clientId: clientOf(run, "c-web") });
              gate.enter();
              await gate.opened;
              return rotated;
            }),
          ),
        );
        try {
          await Promise.race([gate.entered, t1.promise]);
          const t1Pids = new Set(backendPidsSince(run, t1TraceStart));
          const revoker = await run.boot();
          const t2TraceStart = run.fixture.sql.trace().length;
          const t2 = track(revoker.withTransaction(async (tx: Tx) => revoker.refresh.revokeFamily(tx, family.value.familyId)));
          await awaitLockWait({
            adminSql: run.fixture.adminSql,
            pids: () => backendPidsSince(run, t2TraceStart, t1Pids),
            peerSettled: () => t2.state().settled,
            timeoutMs: T(5),
          });
          gate.open();
          // `withTransaction` returns the callback's own `Result`, so the outcome the check sees has
          // two layers; `settle` is what unwraps both, exactly as C1 and C2 read a rotate.
          const rotated = await settle(await t1.promise);
          await t2.promise;
          const after = await subject.withTransaction(async (tx: Tx) => subject.refresh.familyStatus(tx, family.value.familyId));
          equal(after.status, "revoked", "family after rotate-then-revoke");
          equal(after.liveLeaves, 0, "liveLeaves after rotate-then-revoke");
          // A rotate that succeeded handed back a leaf which the revoke then killed: presenting it
          // must be refused. A rotate that was itself refused leaves nothing to present, and the
          // family is already revoked, which is the same verdict for the caller.
          if (rotated.kind === "value") {
            const nextToken = rotatedToken(rotated);
            run.registry.add("refresh-token", nextToken);
            const reuse = await call(() =>
              subject.withTransaction(async (tx: Tx) => subject.refresh.rotate(tx, { token: nextToken, clientId: clientOf(run, "c-web") })),
            );
            assert(reuse.kind === "refused", "successor of a revoked family", reuse.kind);
          } else {
            assert(rotated.kind === "refused", "rotate racing a revoke", rotated.kind);
          }
        } finally {
          gate.open();
        }
      },
    },
    {
      id: "c8.race-mix",
      async run(run) {
        // §5.2: parallel rotate ×4, consent.withdraw, membership.invalidate, revokeFamily.
        const key = {
          clientId: clientOf(run, "c-web"),
          principalId: principalOf(run, "u-ada"),
          tenantId: tenantOf(run, "t-alpha"),
        };
        const racers = await Promise.all(Array.from({ length: 7 }, () => run.boot()));
        const seeder = await run.boot();
        const prepared: Array<{ familyId: string; token: string }> = [];
        const seen: string[] = [];
        const rounds = await runRace({
          racers: racers.length,
          rounds: run.policy.raceRounds,
          async prepare() {
            await seeder.withTransaction(async (tx: Tx) =>
              seeder.consent.grant(tx, key, ["tasks.read", "tasks.write", "offline_access"]),
            );
            const family = await seeder.withTransaction(async (tx: Tx) =>
              seeder.refresh.createFamily(tx, { ...key, scope: "tasks.read offline_access" }),
            );
            assert(family.ok, "createFamily", undefined, "refused");
            run.registry.add("refresh-token", family.value.token);
            prepared.push({ familyId: family.value.familyId, token: family.value.token });
          },
          racer: async (index, round) => {
            const racer = at(racers, index);
            const { token, familyId } = at(prepared, round);
            const outcome = await guarded(() =>
              racer.withTransaction(async (tx: Tx) => {
                if (index < 4) return racer.refresh.rotate(tx, { token, clientId: key.clientId });
                if (index === 4) return racer.consent.withdraw(tx, key, ["tasks.write"]);
                if (index === 5) return racer.membership.invalidate(tx, key);
                return racer.refresh.revokeFamily(tx, familyId);
              }),
            );
            if (index < 4 && outcome.kind === "value") {
              const rotated = outcome.value as { token?: string } | undefined;
              if (rotated && typeof rotated.token === "string") run.registry.add("refresh-token", rotated.token);
            }
            if (outcome.kind === "error" || outcome.kind === "storage") seen.push(renderError(outcome.kind === "error" ? outcome.error : outcome.failure));
            if (outcome.kind === "refused") seen.push(outcome.code);
            return outcome;
          },
        });
        for (const [round, outcomes] of rounds.entries()) {
          for (const outcome of outcomes) {
            assert(outcome.kind === "value" || outcome.kind === "refused", "race-mix round " + round, outcome.kind);
            if (outcome.kind === "refused") assert(["invalid_grant", "consent_required"].includes(outcome.code), "race-mix refusal", outcome.code);
          }
          const { familyId } = at(prepared, round);
          const after = await seeder.withTransaction(async (tx: Tx) => seeder.refresh.familyStatus(tx, familyId));
          if (after.status === "revoked") equal(after.liveLeaves, 0, "revoked family with live leaves in round " + round);
        }
        for (const line of seen.filter((line) => line.includes("40P01") || line.includes("40001") || line.includes("storage_failure"))) {
          run.errors.push("race-mix: " + line);
        }
        for (const subject of [...racers, seeder]) await run.close(subject);
      },
    },
  ],
};

/** The successor token of a rotate outcome that the check has already asserted is a value. */
function rotatedToken(outcome: unknown): string {
  return (outcome as { value: { token: string } }).value.token;
}

/** Backend pids first traced at or after `fromIndex`, excluding any `exclude` pids (e.g. T1). */
function backendPidsSince(run: CaseRun, fromIndex: number, exclude: ReadonlySet<number> = new Set()): number[] {
  const trace = run.fixture.sql.trace().slice(fromIndex);
  return [...new Set(trace.map((entry) => entry.connectionId).filter((id) => id > 0 && !exclude.has(id)))];
}
