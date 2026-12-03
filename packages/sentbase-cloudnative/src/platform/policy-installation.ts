import { digest, namedRef } from "../contracts/outcome.js";
import type { KubeWritePort, NamedRef, Operation, ScopedCallerContext, UidAndVersion } from "../contracts/ports.js";
import { hasClusterIsolation } from "./isolation.js";
import type { LifecyclePlan } from "./lifecycle.js";
import type { plan } from "./plan.js";

export interface PolicyInstallation {
  planDigest: string;
  policies: readonly (UidAndVersion & { ref: NamedRef & { kind: "NetworkPolicy" } })[];
}

// Run on the trusted installer side. A conflicted or uncertain write cannot
// produce a receipt. Re-observe and replan if the original preconditions are lost.
export async function installNetworkPolicies(input: ReturnType<typeof plan> | LifecyclePlan, execution: ScopedCallerContext & Operation,
  writer: Pick<KubeWritePort, "apply">): Promise<PolicyInstallation> {
  const plan = structuredClone(input);
  const { planDigest, allowedNamespaces } = structuredClone(execution);
  const lifecycle = "steps" in plan;
  const computed = lifecycle ? digest([plan.action, plan.steps, plan.evidenceHash])
    : digest([plan.requestDigest, plan.policyDigest, plan.changes, plan.secretIntents]);
  if (plan.planDigest !== planDigest || computed !== planDigest)
    throw new Error("Expected an approved plan digest");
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
    const { uid, resourceVersion, disposition } = await writer.apply(structuredClone(change));
    if (!uid || !resourceVersion || (disposition !== "applied" && disposition !== "unchanged") ||
        (change.expected === "absent" ? disposition !== "applied" : change.expected.uid !== uid))
      throw new Error("Installer did not confirm the conditional NetworkPolicy write");
    policies.push({ ref, uid, resourceVersion });
  }
  return { planDigest, policies };
}
