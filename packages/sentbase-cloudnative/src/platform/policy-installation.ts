import { digest, namedRef } from "../contracts/outcome.js";
import { ConditionalWriteConflict } from "../contracts/ports.js";
import type { KubeReadPort, KubeWritePort, Operation, ScopedCallerContext, UidAndVersion } from "../contracts/ports.js";
import { hasClusterIsolation, policyPodLabels, targetPlanDigest, type InstalledPolicy } from "./isolation.js";
import { lifecyclePlanDigest, type LifecyclePlan } from "./lifecycle.js";
import type { plan as planTarget } from "./plan.js";

export interface PolicyInstallation {
  planDigest: string;
  policies: readonly InstalledPolicy[];
}

export interface PolicyInstallationJournal {
  read(planDigest: string, ref: InstalledPolicy["ref"]): Promise<UidAndVersion | undefined>;
  // Return only after persisting the confirmed revision in trusted durable storage.
  save(planDigest: string, ref: InstalledPolicy["ref"], revision: UidAndVersion): Promise<void>;
}

// Run on the trusted installer side. A write without a confirmed, durable
// receipt still needs reconciliation if its original precondition is lost.
export async function installNetworkPolicies(input: ReturnType<typeof planTarget> | LifecyclePlan, execution: ScopedCallerContext & Operation,
  installer: Pick<KubeWritePort, "apply"> & Pick<KubeReadPort, "observe"> & { journal: PolicyInstallationJournal }): Promise<PolicyInstallation> {
  const plan = structuredClone(input);
  const { planDigest, allowedNamespaces } = structuredClone(execution);
  const lifecycle = "steps" in plan;
  const computed = lifecycle ? lifecyclePlanDigest(plan.action, plan.steps, plan.evidenceHash)
    : targetPlanDigest(plan.requestDigest, plan.policyDigest, plan.changes, plan.secretIntents);
  if (plan.planDigest !== planDigest || computed !== planDigest)
    throw new Error("Expected an approved plan digest under current isolation rules; replan before installing policies");
  const changes = lifecycle ? plan.steps.flatMap(step => step.verb === "apply" ? [step.change] : []) : plan.changes;
  const namespaces = lifecycle ? plan.steps.map(step => step.verb === "apply"
    ? step.change.object.metadata.namespace : step.change.ref.namespace) : changes.map(change => change.object.metadata.namespace);
  if (!namespaces.every(namespace => allowedNamespaces.includes(namespace)) ||
      !hasClusterIsolation(changes, lifecycle && plan.action === "pitr-recovery"))
    throw new Error("Expected approved Cluster isolation in the authorized namespaces");
  const policies: PolicyInstallation["policies"][number][] = [];
  for (const change of changes) {
    if (change.object.kind !== "NetworkPolicy") continue;
    const ref = { ...namedRef({ ...change.object.metadata, kind: "NetworkPolicy" }), kind: "NetworkPolicy" as const };
    let revision = await installer.journal.read(planDigest, ref);
    if (revision) {
      const live = await installer.observe(ref);
      if (!live || live.uid !== revision.uid || live.resourceVersion !== revision.resourceVersion ||
          live.deletionTimestamp !== null || digest(live.ref) !== digest(ref) ||
          digest(live.networkPolicySpec ?? null) !== digest(change.object.spec)) throw new ConditionalWriteConflict();
    } else {
      const { uid, resourceVersion, disposition } = await installer.apply(structuredClone(change));
      if (!uid || !resourceVersion || (disposition !== "applied" && disposition !== "unchanged") ||
          (change.expected === "absent" ? disposition !== "applied" : change.expected.uid !== uid))
        throw new Error("Installer did not confirm the conditional NetworkPolicy write");
      revision = { uid, resourceVersion };
      await installer.journal.save(planDigest, ref, revision);
    }
    policies.push({ ref, ...revision, podLabels: policyPodLabels(change.object.spec)! });
  }
  return { planDigest, policies };
}
