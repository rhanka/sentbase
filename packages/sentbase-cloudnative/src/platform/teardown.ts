import { digest } from "../contracts/outcome.js";
import { ConditionalWriteConflict } from "../contracts/ports.js";
import type {
  ConditionalObjectDelete, KubeReadPort, KubeWritePort, Operation, ProjectedResourceRef, ScopedCallerContext, WriteResult,
} from "../contracts/ports.js";
import type { LifecyclePlan } from "./lifecycle.js";

export interface PolicyCleanup {
  planDigest: string;
}

export function isTeardown(action: string) {
  return action === "retirement" || action === "scratch-teardown";
}

type Deletion = ConditionalObjectDelete & { ref: ProjectedResourceRef };
type TeardownContext = ScopedCallerContext & Operation;

export function approvedTeardown(plan: LifecyclePlan, context: TeardownContext) {
  if (!isTeardown(plan.action) || plan.planDigest !== context.planDigest ||
      plan.planDigest !== digest([plan.action, plan.steps, plan.evidenceHash])) return;
  const targets: Deletion[] = [];
  for (const step of plan.steps) {
    if (step.verb !== "delete" || step.change.propagationPolicy !== "Orphan" ||
        !["Cluster", "Database", "Backup", "ScheduledBackup", "NetworkPolicy"].includes(step.change.ref.kind) ||
        !context.allowedNamespaces.includes(step.change.ref.namespace)) return;
    targets.push(step.change as Deletion);
  }
  const clusters = targets.filter(target => target.ref.kind === "Cluster");
  const cluster = clusters[0]?.ref;
  if (clusters.length !== 1 || !cluster || targets.some(target => target.ref.namespace !== cluster.namespace)) return;
  return { cluster, targets, policies: targets.filter(target => target.ref.kind === "NetworkPolicy") };
}

export async function clusterQuiescent(kubeRead: KubeReadPort, cluster: ProjectedResourceRef) {
  if (await kubeRead.observe(cluster)) return false;
  const pods = await kubeRead.list({ kind: "Pod", namespace: cluster.namespace, labels: { "cnpg.io/cluster": cluster.name } });
  return pods.length === 0;
}

export async function teardownDelete(target: Deletion, kubeRead: KubeReadPort, writer: Pick<KubeWritePort, "delete">): Promise<WriteResult> {
  const live = await kubeRead.observe(target.ref);
  if (!live) return { ...target.expected, disposition: "unchanged" };
  if (live.uid !== target.expected.uid || digest(live.ref) !== digest(target.ref)) throw new ConditionalWriteConflict();
  if (live.deletionTimestamp) return { uid: live.uid, resourceVersion: live.resourceVersion, disposition: "pending" };
  if (live.resourceVersion !== target.expected.resourceVersion) throw new ConditionalWriteConflict();
  return writer.delete(target);
}

// Run with the trusted installer. A receipt acknowledges confirmed absence of
// every approved policy. A replacement or revision conflict requires replanning.
export async function cleanupNetworkPolicies(input: LifecyclePlan, context: TeardownContext, kubeRead: KubeReadPort,
  writer: Pick<KubeWritePort, "delete">): Promise<PolicyCleanup | undefined> {
  const plan = structuredClone(input);
  const teardown = approvedTeardown(plan, context);
  if (!teardown) throw new Error("Expected an approved teardown plan");
  for (const policy of teardown.policies) {
    if (!await clusterQuiescent(kubeRead, teardown.cluster)) return;
    const result = await teardownDelete(policy, kubeRead, writer);
    if (result.disposition === "pending" || await kubeRead.observe(policy.ref)) return;
  }
  return { planDigest: plan.planDigest };
}
