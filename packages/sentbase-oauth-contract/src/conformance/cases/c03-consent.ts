/**
 * C3 · consent withdrawal (§5.2).
 *
 * Withdrawing a scope is a statement about the past as much as the future: the families that were
 * minted under the withdrawn grant must stop rotating, and the ones that never held it must not be
 * touched. What a family *holding* the withdrawn scope becomes is a policy question —
 * `c3PartialWithdrawal` — so the check asserts the reading the fixture declares, not one of its own.
 */

import type { Tx } from "../../ports/index.js";
import { assert, equal, type CaseDefinition, type CaseRun } from "../support/case-run.js";
import {
  ALL_SCOPES,
  enrol,
  grantConsent,
  grantOf,
  issueFamily,
  requireFamily,
  rotateFamily,
  statusOf,
  withdrawConsent,
} from "../support/family.js";

async function readScopes(run: CaseRun, key: { clientId: string; principalId: string; tenantId: string | null }) {
  const subject = await run.boot();
  const read = await subject.withTransaction(async (tx: Tx) => subject.consent.read(tx, key));
  return read;
}

export const caseC3: CaseDefinition = {
  id: "C3",
  // No case-level enrolment: each check enrols the memberships its own families need, so a pass
  // never depends on what an earlier case left in the host's identity tables (`c4.tenant-isolation`
  // asks `createFamily` to refuse for a principal not enrolled in *that* tenant).
  checks: [
    {
      id: "c3.revoke-affected",
      async run(run) {
        await enrol(run, "u-ada", "t-alpha");
        await grantConsent(run, "c-web", "u-ada", "t-alpha", ALL_SCOPES);
        // F1 holds the scope that will be withdrawn, F3 does not, and F2 belongs to another client.
        const f1 = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read tasks.write offline_access")),
          "c3.revoke-affected F1",
        );
        const f3 = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access")),
          "c3.revoke-affected F3",
        );
        await grantConsent(run, "c-cli", "u-ada", "t-alpha", ALL_SCOPES);
        const f2 = requireFamily(
          await issueFamily(run, grantOf(run, "c-cli", "u-ada", "t-alpha", "tasks.read offline_access")),
          "c3.revoke-affected F2",
        );

        await withdrawConsent(run, "c-web", "u-ada", "t-alpha", ["tasks.write"]);

        const afterF1 = await statusOf(run, f1.familyId);
        equal(afterF1.status, "revoked", "F1 after the withdrawal");
        equal(afterF1.liveLeaves, 0, "F1 liveLeaves after the withdrawal");
        const refusedF1 = await rotateFamily(run, f1.token);
        assert(refusedF1.kind === "refused", "F1 rotated after the withdrawal", refusedF1.kind, "accepted");

        const rotatedF2 = await rotateFamily(run, f2.token, "c-cli");
        assert(rotatedF2.kind === "value", "F2 of another client after the withdrawal", rotatedF2.kind, "refused");

        const afterF3 = await statusOf(run, f3.familyId);
        if (run.policy.c3PartialWithdrawal === "revoke-key") {
          equal(afterF3.status, "revoked", "F3 under revoke-key");
          const refusedF3 = await rotateFamily(run, f3.token);
          assert(refusedF3.kind === "refused", "F3 rotated under revoke-key", refusedF3.kind, "accepted");
        } else {
          equal(afterF3.status, "active", "F3 under revoke-holders");
          const rotatedF3 = await rotateFamily(run, f3.token);
          assert(rotatedF3.kind === "value", "F3 rotated under revoke-holders", rotatedF3.kind, "refused");
        }
      },
    },
    {
      id: "c3.tenant-isolation",
      async run(run) {
        await enrol(run, "u-ada", "t-alpha");
        await enrol(run, "u-ada", "t-beta");
        await grantConsent(run, "c-web", "u-ada", "t-alpha", ALL_SCOPES);
        await grantConsent(run, "c-web", "u-ada", "t-beta", ALL_SCOPES);
        const alpha = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access")),
          "c3.tenant-isolation alpha",
        );
        const beta = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-beta", "tasks.read offline_access")),
          "c3.tenant-isolation beta",
        );

        await withdrawConsent(run, "c-web", "u-ada", "t-alpha", ["tasks.write"]);

        equal((await statusOf(run, alpha.familyId)).status, "revoked", "the withdrawn tenant's family");
        equal((await statusOf(run, beta.familyId)).status, "active", "the other tenant's family");
        const rotated = await rotateFamily(run, beta.token);
        assert(rotated.kind === "value", "the other tenant's family rotated", rotated.kind, "refused");

        const key = grantOf(run, "c-web", "u-ada", "t-beta", "");
        const read = await readScopes(run, { clientId: key.clientId, principalId: key.principalId, tenantId: key.tenantId });
        assert(read !== null, "consent.read for the untouched tenant");
        equal(read?.scopes.slice().sort(), [...ALL_SCOPES].sort(), "the other tenant's consent scopes");
      },
    },
    {
      id: "c3.refuse-new",
      async run(run) {
        await enrol(run, "u-ada", "t-alpha");
        await grantConsent(run, "c-web", "u-ada", "t-alpha", ["tasks.read", "offline_access"]);
        const refused = await issueFamily(
          run,
          grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read tasks.write offline_access"),
        );
        assert(
          refused.kind === "refused" && refused.code === "consent_required",
          "a family for an unconsented scope",
          refused.kind,
          "accepted",
        );
        const allowed = await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access"));
        assert(allowed.kind === "value", "a family for the consented scopes", allowed.kind, "refused");
      },
    },
    {
      id: "c3.return",
      async run(run) {
        await enrol(run, "u-ada", "t-alpha");
        const first = await grantConsent(run, "c-web", "u-ada", "t-alpha", ALL_SCOPES);
        const family = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access")),
          "c3.return family",
        );
        await withdrawConsent(run, "c-web", "u-ada", "t-alpha", ["tasks.write"]);

        const second = await grantConsent(run, "c-web", "u-ada", "t-alpha", ALL_SCOPES);
        assert(second !== first, "consent generation after a new grant", "unchanged", "state-change");
        const renewed = await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access"));
        assert(renewed.kind === "value", "a family after the grant returned", renewed.kind, "refused");
        const stale = await rotateFamily(run, family.token);
        assert(stale.kind === "refused", "the pre-withdrawal family rotated", stale.kind, "accepted");
      },
    },
  ],
};
