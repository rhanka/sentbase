/**
 * C4 · membership revocation (§5.2).
 *
 * A refresh token outlives the request that minted it, so a membership change must reach the
 * families that already exist, not only the next authorization. The host path calls
 * `membership.invalidate`; `removeFactOnly` does not, and a library that trusts the call instead of
 * reading the fact inside its own transaction passes one check and fails the other.
 */

import { assert, equal, principalOf, tenantOf, type CaseDefinition, type CaseRun } from "../support/case-run.js";
import {
  ALL_SCOPES,
  enrol,
  grantConsent,
  grantOf,
  issueFamily,
  requireFamily,
  rotateFamily,
  statusOf,
} from "../support/family.js";

export const caseC4: CaseDefinition = {
  id: "C4",
  checks: [
    {
      id: "c4.remove",
      async run(run) {
        await enrol(run, "u-ada", "t-alpha");
        await grantConsent(run, "c-web", "u-ada", "t-alpha", ALL_SCOPES);
        const family = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access")),
          "c4.remove family",
        );
        await run.fixture.membership.remove({ principalId: principalOf(run, "u-ada"), tenantId: tenantOf(run, "t-alpha") });
        const next = await rotateFamily(run, family.token);
        assert(next.kind === "refused" && next.code === "invalid_grant", "rotate after membership.remove", next.kind, "accepted");
        equal((await statusOf(run, family.familyId)).status, "revoked", "family after membership.remove");
        await enrol(run, "u-ada", "t-alpha");
      },
    },
    {
      id: "c4.fact-only",
      async run(run) {
        await enrol(run, "u-ada", "t-alpha");
        await grantConsent(run, "c-web", "u-ada", "t-alpha", ALL_SCOPES);
        const family = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access")),
          "c4.fact-only family",
        );
        // No invalidate call: only a rotate-time `readCurrent` inside the transaction can notice.
        await run.fixture.membership.removeFactOnly({
          principalId: principalOf(run, "u-ada"),
          tenantId: tenantOf(run, "t-alpha"),
        });
        const next = await rotateFamily(run, family.token);
        assert(
          next.kind === "refused" && next.code === "invalid_grant",
          "rotate after the fact was removed without an invalidate",
          next.kind,
          "accepted",
        );
        await enrol(run, "u-ada", "t-alpha");
      },
    },
    {
      id: "c4.tenant-isolation",
      async run(run) {
        // `u-bob` is the principal of this check, so it must start out with no membership in
        // either tenant: a fact left behind by an earlier check would make `createFamily` legitimately
        // succeed and the refusal below would prove nothing.
        for (const tenant of ["t-alpha", "t-beta"] as const) {
          await run.fixture.membership.removeFactOnly({ principalId: principalOf(run, "u-bob"), tenantId: tenantOf(run, tenant) });
        }
        await grantConsent(run, "c-web", "u-bob", "t-alpha", ALL_SCOPES);
        await grantConsent(run, "c-web", "u-bob", "t-beta", ALL_SCOPES);
        await enrol(run, "u-bob", "t-beta");
        const refused = await issueFamily(run, grantOf(run, "c-web", "u-bob", "t-alpha", "tasks.read offline_access"));
        assert(
          refused.kind === "refused" && refused.code === "membership_inactive",
          "a family in a tenant the principal is not enrolled in",
          refused.kind,
          "accepted",
        );

        await enrol(run, "u-bob", "t-alpha");
        const alpha = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-bob", "t-alpha", "tasks.read offline_access")),
          "c4.tenant-isolation alpha",
        );
        const beta = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-bob", "t-beta", "tasks.read offline_access")),
          "c4.tenant-isolation beta",
        );
        await run.fixture.membership.remove({ principalId: principalOf(run, "u-bob"), tenantId: tenantOf(run, "t-alpha") });
        equal((await statusOf(run, alpha.familyId)).status, "revoked", "the removed tenant's family");
        equal((await statusOf(run, beta.familyId)).status, "active", "the other tenant's family");
        const rotated = await rotateFamily(run, beta.token);
        assert(rotated.kind === "value", "the other tenant's family rotated", rotated.kind, "refused");
      },
    },
    {
      id: "c4.workspace",
      async run(run) {
        await enrol(run, "u-ada", "t-alpha");
        await grantConsent(run, "c-web", "u-ada", "t-alpha", ALL_SCOPES);
        await enrol(run, "u-ada", "t-alpha", "w-a1");
        const bound = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access", "w-a1")),
          "c4.workspace family",
        );
        const tenantWide = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access")),
          "c4.workspace tenant-level family",
        );

        await run.fixture.membership.removeFactOnly({
          principalId: principalOf(run, "u-ada"),
          tenantId: tenantOf(run, "t-alpha"),
          workspaceId: run.identity.workspaces["w-a1"] ?? "w-a1",
        });
        const refused = await rotateFamily(run, bound.token);
        assert(refused.kind === "refused", "the workspace family rotated", refused.kind, "accepted");
        const kept = await rotateFamily(run, tenantWide.token);
        assert(kept.kind === "value", "the tenant-level family after a workspace removal", kept.kind, "refused");
        await enrol(run, "u-ada", "t-alpha", "w-a1");
      },
    },
    {
      id: "c4.re-enrol",
      async run(run) {
        await enrol(run, "u-ada", "t-alpha");
        await grantConsent(run, "c-web", "u-ada", "t-alpha", ALL_SCOPES);
        const old = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access")),
          "c4.re-enrol old family",
        );
        await run.fixture.membership.remove({ principalId: principalOf(run, "u-ada"), tenantId: tenantOf(run, "t-alpha") });
        await enrol(run, "u-ada", "t-alpha");
        const stale = await rotateFamily(run, old.token);
        assert(stale.kind === "refused", "the pre-removal family rotated after re-enrolment", stale.kind, "accepted");
        const fresh = await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access"));
        assert(fresh.kind === "value", "a family after re-enrolment", fresh.kind, "refused");
      },
    },
    {
      id: "c4.account",
      async run(run) {
        await enrol(run, "u-ada", "t-alpha");
        await grantConsent(run, "c-web", "u-ada", "t-alpha", ALL_SCOPES);
        const family = requireFamily(
          await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access")),
          "c4.account family",
        );
        await run.fixture.membership.setAccountActive(principalOf(run, "u-ada"), false);
        try {
          const refused = await rotateFamily(run, family.token);
          assert(refused.kind === "refused", "rotate for an inactive account", refused.kind, "accepted");
          const created = await issueFamily(run, grantOf(run, "c-web", "u-ada", "t-alpha", "tasks.read offline_access"));
          assert(
            created.kind === "refused" && created.code === "membership_inactive",
            "createFamily for an inactive account",
            created.kind,
            "accepted",
          );
        } finally {
          await run.fixture.membership.setAccountActive(principalOf(run, "u-ada"), true);
        }
        const revived = await rotateFamily(run, family.token);
        assert(revived.kind === "refused", "the pre-deactivation family after reactivation", revived.kind, "accepted");
      },
    },
    {
      id: "c4.ttl-bound",
      async run(run) {
        const subject = await run.boot();
        const accessTokenTtlSeconds = run.hostPolicy.accessTokenTtlSeconds;
        const maxAccessTokenTtlSeconds = run.policy.maxAccessTokenTtlSeconds;
        assert(
          Number.isInteger(accessTokenTtlSeconds) && accessTokenTtlSeconds > 0 && accessTokenTtlSeconds <= maxAccessTokenTtlSeconds,
          "accessTokenTtlSeconds within maxAccessTokenTtlSeconds",
          accessTokenTtlSeconds + ">" + maxAccessTokenTtlSeconds,
        );
        // The value the receipt carries is the one the routes observe; C4 only proves a subject boots
        // and that both numbers are the integers §6 requires.
        assert(Array.isArray(await subject.jwks.listPublic()), "a booted subject lists public JWKs");
      },
    },
  ],
};
