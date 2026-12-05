import { digest } from "../contracts/outcome.js";
import { ConditionalWriteConflict, podControllerKinds } from "../contracts/ports.js";
import type {
  ConditionalObjectDelete, KubeReadPort, KubeWritePort, Operation, ProjectedResourceRef, ScopedCallerContext, WriteResult,
} from "../contracts/ports.js";
import { matchesPolicyInventory, policyPodLabels, type InstalledPolicy } from "./isolation.js";
import { renderTeardownFence } from "./admission.js";
import { lifecyclePlanDigest, type LifecyclePlan } from "./lifecycle.js";
import { renderTeardownJobGrant, teardownGrantName } from "./rbac.js";

export interface PolicyCleanup {
  planDigest: string;
  inventoryDigest: string;
}

export function isTeardown(action: string) {
  return action === "retirement" || action === "scratch-teardown";
}

type Deletion = ConditionalObjectDelete & { ref: ProjectedResourceRef };
type TeardownContext = ScopedCallerContext & Operation;
type JobGrant = ReturnType<typeof renderTeardownJobGrant>;
type TeardownFence = ReturnType<typeof renderTeardownFence>;
export interface TeardownJobPort extends Pick<KubeWritePort, "delete"> {
  // Run Job deletes as this cleanup identity. The host manages RBAC with its trusted installer
  // and must bound this identity's credential lifetime to the grant's recorded expiry, e.g. a
  // TokenRequest duration, independently of the installer process.
  actor: string;
  grant(grant: JobGrant): Promise<void>;
  // Delete the binding first and tolerate absent objects, including after partial grant creation.
  revoke(grant: JobGrant): Promise<void>;
}
export interface TeardownFencePort {
  // Install the admission fence before producers are drained, before the final quiescence check,
  // and keep it until policy deletion is confirmed. Resolving without active enforcement is a
  // contract violation: implementations must confirm the rendered policy denies a dry-run
  // probe before they resolve. A cleanup without a fence port fails closed and keeps the policies.
  fence(fence: TeardownFence): Promise<void>;
  // Remove the fence after confirmed policy deletion; tolerate absent objects.
  unfence(fence: TeardownFence): Promise<void>;
}

export function approvedTeardown(plan: LifecyclePlan, context: TeardownContext) {
  if (!isTeardown(plan.action) || plan.planDigest !== context.planDigest ||
      plan.planDigest !== lifecyclePlanDigest(plan.action, plan.steps, plan.evidenceHash)) return;
  const targets: Deletion[] = [];
  const policies: (Deletion & { podLabels: InstalledPolicy["podLabels"] })[] = [];
  for (const step of plan.steps) {
    if (step.verb !== "delete" ||
        step.change.propagationPolicy !== (step.change.ref.kind === "Job" ? "Foreground" : "Orphan") ||
        !["Cluster", "Database", "Backup", "ScheduledBackup", "Job", "NetworkPolicy"].includes(step.change.ref.kind) ||
        !context.allowedNamespaces.includes(step.change.ref.namespace)) return;
    targets.push(step.change as Deletion);
    if (step.change.ref.kind === "NetworkPolicy" && step.podLabels)
      policies.push({ ...(step.change as Deletion), podLabels: step.podLabels });
  }
  const clusters = targets.filter(target => target.ref.kind === "Cluster");
  const cluster = clusters[0]?.ref;
  if (clusters.length !== 1 || !cluster || targets.some(target => target.ref.namespace !== cluster.namespace)) return;
  if (policies.length !== targets.filter(target => target.ref.kind === "NetworkPolicy").length ||
      !matchesPolicyInventory(cluster, plan.action === "scratch-teardown", policies.map(({ ref, expected, podLabels }) => ({
        ref: { ...ref, kind: "NetworkPolicy" }, ...expected, podLabels,
      })))) return;
  return { cluster, targets, policies };
}

type Teardown = NonNullable<ReturnType<typeof approvedTeardown>>;
const policySelectors = ({ policies }: Teardown) => [...new Map(policies.map(({ podLabels }) => [digest(podLabels), podLabels])).values()];
const selects = (labels: Readonly<Record<string, string>>, selector: Readonly<Record<string, string>>) =>
  Object.entries(selector).every(([key, value]) => labels[key] === value);

async function controllersQuiescent(kubeRead: KubeReadPort, teardown: Teardown, selectors = policySelectors(teardown)) {
  for (const kind of podControllerKinds) {
    for (const controller of await kubeRead.list({ kind, namespace: teardown.cluster.namespace, labels: {} })) {
      const labels = controller.podTemplateLabels;
      if (!labels || selectors.some(selector => selects(
        kind === "Cluster" ? { ...labels, "cnpg.io/cluster": controller.ref.name } : labels, selector,
      ))) return false;
    }
  }
  return true;
}

export async function teardownQuiescent(kubeRead: KubeReadPort, teardown: Teardown) {
  const { cluster, targets } = teardown;
  for (const { ref } of targets)
    if (ref.kind !== "NetworkPolicy" && ref.kind !== "Database" && await kubeRead.observe(ref)) return false;
  const selectors = policySelectors(teardown);
  if (!await controllersQuiescent(kubeRead, teardown, selectors)) return false;
  // Discover omitted or replacement Jobs from their pod templates even between pod attempts.
  for (const job of await kubeRead.list({ kind: "Job", namespace: cluster.namespace, labels: {} })) {
    if (job.conditions.some(c => c.status === "True" && (c.type === "Complete" || c.type === "Failed"))) continue;
    const template = job.podTemplateLabels ?? job.jobPodLabels;
    if (!template) return false;
    const labels: Record<string, string> = {
      ...template, "job-name": job.ref.name, "batch.kubernetes.io/job-name": job.ref.name,
    };
    if (job.labels?.["cnpg.io/cluster"] === cluster.name || selectors.some(selector => selects(labels, selector))) return false;
  }
  for (const labels of selectors)
    if ((await kubeRead.list({ kind: "Pod", namespace: cluster.namespace, labels })).length) return false;
  return true;
}

export async function teardownDelete(target: Deletion, kubeRead: KubeReadPort, writer: Pick<KubeWritePort, "delete">): Promise<WriteResult> {
  const live = await kubeRead.observe(target.ref);
  if (!live) return { ...target.expected, disposition: "unchanged" };
  if (live.uid !== target.expected.uid || digest(live.ref) !== digest(target.ref)) throw new ConditionalWriteConflict();
  if (live.deletionTimestamp) return { uid: live.uid, resourceVersion: live.resourceVersion, disposition: "pending" };
  if (live.resourceVersion !== target.expected.resourceVersion) throw new ConditionalWriteConflict();
  return writer.delete(target);
}

// Upper bound for the transient Job DELETE grant. The host must refuse a worker credential
// that would outlive the recorded expiry.
export const teardownGrantLifetimeMs = 15 * 60_000;

// Run with the trusted installer. A receipt acknowledges confirmed absence of
// every approved policy. A replacement or revision conflict requires replanning.
export async function cleanupNetworkPolicies(input: LifecyclePlan, context: TeardownContext, kubeRead: KubeReadPort,
  writer: Pick<KubeWritePort, "delete"> & { jobs?: TeardownJobPort; fence?: TeardownFencePort }): Promise<PolicyCleanup | undefined> {
  const plan = structuredClone(input);
  const teardown = approvedTeardown(plan, structuredClone(context));
  if (!teardown) throw new Error("Expected an approved teardown plan");
  const approvedJobs = teardown.targets.filter(({ ref }) => ref.kind === "Job").map(({ ref }) => ref.name);
  const retirement = { namespace: teardown.cluster.namespace, name: teardown.cluster.name };
  // A plan with approved Jobs requires the grant port: its transient grant must be
  // reconciled and revoked even when no Job is live anymore. A replanned teardown of the
  // same cluster approves no Job but must still revoke the grant its predecessor left.
  if (approvedJobs.length && !writer.jobs) return;
  const grantName = teardownGrantName(retirement);
  const record = {
    planDigest: plan.planDigest,
    expiresAt: new Date(Date.now() + teardownGrantLifetimeMs).toISOString(),
  };
  // Revoke a grant any interrupted run left behind before granting anew, including when the
  // Job is already gone and including a grant granted under an earlier plan of this cluster;
  // a receipt requires confirmed revocation. The grant rules name only Jobs this plan
  // approves, so a reconciliation revoke for a job-less plan authorizes nothing.
  if (writer.jobs)
    await writer.jobs.revoke(renderTeardownJobGrant(grantName, retirement, writer.jobs.actor,
      approvedJobs.length ? approvedJobs : [teardown.cluster.name + "-reconcile"], record));
  // Named distinctly so the Job port stays addressable in the drain block below.
  const drainTargets = [];
  for (const target of teardown.targets) {
    if (target.ref.kind === "Job" && await kubeRead.observe(target.ref)) drainTargets.push(target);
    else if (["Cluster", "Backup", "ScheduledBackup"].includes(target.ref.kind) && await kubeRead.observe(target.ref)) return;
  }
  // Freeze workload admission before producers are drained so no new workload can appear
  // between the final pod list and the policy deletions, and keep it installed across the
  // whole sequence. Without a fence port the cleanup fails closed.
  if (!writer.fence) return;
  const fence = renderTeardownFence(retirement, plan.planDigest);
  await writer.fence.fence(fence);
  // Once the first policy is deleted the namespace is partially unprotected: the fence is
  // retained until every policy is confirmed absent, including across a retry that finishes
  // the removal.
  let policyDeleteStarted = false;
  try {
    if (drainTargets.length) {
      // Matching controllers must be retired by their authorized owners before draining child Jobs.
      if (!await controllersQuiescent(kubeRead, teardown)) return;
      const grant = renderTeardownJobGrant(grantName, retirement,
        writer.jobs!.actor, drainTargets.map(({ ref }) => ref.name), record);
      try {
        await writer.jobs!.grant(grant);
        for (const job of drainTargets)
          if ((await teardownDelete(job, kubeRead, writer.jobs!)).disposition === "pending") return;
      } finally {
        await writer.jobs!.revoke(grant);
      }
    }
    if (!await teardownQuiescent(kubeRead, teardown)) return;
    // Every policy must still carry the approved selector before the fence is relied on.
    for (const policy of teardown.policies) {
      const live = await kubeRead.observe(policy.ref);
      if (live && digest(policyPodLabels(live.networkPolicySpec) ?? null) !== digest(policy.podLabels))
        throw new ConditionalWriteConflict();
    }
    for (const policy of teardown.policies) {
      if (!await teardownQuiescent(kubeRead, teardown)) return;
      policyDeleteStarted = true;
      const result = await teardownDelete(policy, kubeRead, writer);
      if (result.disposition === "pending" || await kubeRead.observe(policy.ref)) return;
    }
    // A receipt requires confirmed fence removal after the last policy deletion.
    await writer.fence.unfence(fence);
    return { planDigest: plan.planDigest, inventoryDigest: digest(teardown.policies) };
  } finally {
    // A cleanup that never deleted a policy leaves every isolation control in place, so its
    // fence is released. A partial deletion keeps the fence for the retry that completes it.
    if (!policyDeleteStarted) await writer.fence.unfence(fence);
  }
}
