/**
 * The two shapes C3 and C4 keep rebuilding: a consent, and a family bound to it.
 *
 * Both cases assert on what a withdrawal or a revocation leaves behind, so each check owns the
 * consent and the families it talks about; a helper that quietly reused a neighbour's consent
 * would make a pass depend on case order.
 */

import type { GrantV1, RefreshIssue, Tx } from "../../ports/index.js";
import { clientOf, principalOf, tenantOf, type CaseRun } from "./case-run.js";
import { fail } from "./check-context.js";
import { call, type Outcome } from "./guard.js";

const T = (seconds: number) => seconds * 1000;

export const ALL_SCOPES = ["tasks.read", "tasks.write", "offline_access"];

export function consentKeyOf(
  run: CaseRun,
  client: string,
  principal: string,
  tenant: string | null,
): { clientId: string; principalId: string; tenantId: string | null } {
  return {
    clientId: clientOf(run, client),
    principalId: principalOf(run, principal),
    tenantId: tenant === null ? null : tenantOf(run, tenant),
  };
}

export function grantOf(
  run: CaseRun,
  client: string,
  principal: string,
  tenant: string,
  scope: string,
  workspace?: string,
): GrantV1 {
  return {
    clientId: clientOf(run, client),
    principalId: principalOf(run, principal),
    tenantId: tenantOf(run, tenant),
    ...(workspace === undefined ? {} : { workspaceId: run.identity.workspaces[workspace] ?? workspace }),
    scope,
  };
}

export async function grantConsent(
  run: CaseRun,
  client: string,
  principal: string,
  tenant: string | null,
  scopes: readonly string[],
): Promise<string> {
  const subject = await run.boot();
  const granted = await subject.withTransaction(async (tx: Tx) =>
    subject.consent.grant(tx, consentKeyOf(run, client, principal, tenant), [...scopes]),
  );
  return granted.generation;
}

export async function withdrawConsent(
  run: CaseRun,
  client: string,
  principal: string,
  tenant: string | null,
  scopes: readonly string[],
): Promise<number> {
  const subject = await run.boot();
  return (await subject.withTransaction(async (tx: Tx) =>
    subject.consent.withdraw(tx, consentKeyOf(run, client, principal, tenant), [...scopes]),
  )).revokedFamilies;
}

/**
 * A family for a granted consent, or a failed check: a case cannot assert on the effect of a
 * withdrawal it never had a family to withdraw from.
 */
export async function issueFamily(
  run: CaseRun,
  grant: ReturnType<typeof grantOf>,
): Promise<Outcome<RefreshIssue>> {
  const subject = await run.boot();
  const outcome = (await call(() =>
    subject.withTransaction(async (tx: Tx) => subject.refresh.createFamily(tx, grant)),
  )) as Outcome<RefreshIssue>;
  if (outcome.kind === "value") run.registry.add("refresh-token", outcome.value.token);
  if (outcome.kind === "refused") run.refusals.push("refresh.createFamily:" + outcome.code);
  if (outcome.kind === "error") run.errors.push("refresh.createFamily: " + String(outcome.error));
  return outcome;
}

export async function rotateFamily(run: CaseRun, token: string, client = "c-web"): Promise<Outcome<RefreshIssue>> {
  const subject = await run.boot();
  const outcome = (await call(() =>
    subject.withTransaction(async (tx: Tx) => subject.refresh.rotate(tx, { token, clientId: clientOf(run, client) })),
  )) as Outcome<RefreshIssue>;
  if (outcome.kind === "value") run.registry.add("refresh-token", outcome.value.token);
  if (outcome.kind === "refused") run.refusals.push("refresh.rotate:" + outcome.code);
  if (outcome.kind === "error") run.errors.push("refresh.rotate: " + String(outcome.error));
  return outcome;
}

export async function statusOf(
  run: CaseRun,
  familyId: string,
): Promise<{ status: "active" | "revoked"; liveLeaves: number }> {
  const subject = await run.boot();
  return subject.withTransaction(async (tx: Tx) => subject.refresh.familyStatus(tx, familyId));
}

export function requireFamily(outcome: Outcome<RefreshIssue>, what: string): RefreshIssue {
  if (outcome.kind !== "value") {
    fail("refused", what + ":" + (outcome.kind === "refused" ? outcome.code : outcome.kind));
  }
  return outcome.value;
}

/** Enrols a principal in a tenant, or in a workspace of it. */
export async function enrol(run: CaseRun, principal: string, tenant: string, workspace?: string): Promise<void> {
  await run.fixture.membership.enrol({
    principalId: principalOf(run, principal),
    tenantId: tenantOf(run, tenant),
    ...(workspace === undefined ? {} : { workspaceId: run.identity.workspaces[workspace] ?? workspace }),
  });
}

export { T };
