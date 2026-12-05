import { randomUUID } from "node:crypto";
import { digest, namedRef } from "../contracts/outcome.js";
import { ConditionalWriteConflict } from "../contracts/ports.js";
import type { ConditionalObjectChange, KubeReadPort, KubeWritePort, Operation, ScopedCallerContext, UidAndVersion } from "../contracts/ports.js";
import { hasClusterIsolation, policyPodLabels, targetPlanDigest, type InstalledPolicy } from "./isolation.js";
import { lifecyclePlanDigest, type LifecyclePlan } from "./lifecycle.js";
import type { plan as planTarget } from "./plan.js";

export interface PolicyInstallation {
  planDigest: string;
  policies: readonly InstalledPolicy[];
}

export interface PendingPolicyWrite {
  state: "pending";
  id: string;
  expected: ConditionalObjectChange["expected"];
  // The API's persisted create response for a create whose confirmation is still pending:
  // installer-controlled identity evidence that a same-name replacement cannot forge.
  created?: UidAndVersion;
}
type JournalEntry = UidAndVersion | PendingPolicyWrite;
export interface PolicyInstallationJournal {
  read(planDigest: string, ref: InstalledPolicy["ref"]): Promise<JournalEntry | undefined>;
  // Atomically persist the pending entry if absent, or return the existing entry.
  begin(planDigest: string, ref: InstalledPolicy["ref"], pending: PendingPolicyWrite): Promise<JournalEntry>;
  // Durably persist the API's create response on the pending entry before final confirmation,
  // so a retry reconciles a fresh create against installer-controlled evidence.
  record(planDigest: string, ref: InstalledPolicy["ref"], revision: UidAndVersion, pendingId: string): Promise<void>;
  // Confirm only the matching pending id. Repeating the same confirmation is idempotent.
  save(planDigest: string, ref: InstalledPolicy["ref"], revision: UidAndVersion, pendingId: string): Promise<void>;
}

const operationAnnotation = "sentbase.io/policy-operation";
const planAnnotation = "sentbase.io/policy-plan-digest";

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
    const expected = change.expected;
    const entry = await installer.journal.read(planDigest, ref) ?? await installer.journal.begin(planDigest, ref, {
      state: "pending", id: randomUUID(), expected: structuredClone(expected),
    });
    const live = await installer.observe(ref);
    const matchesPolicy = live && live.uid && live.resourceVersion && live.deletionTimestamp === null &&
      digest(live.ref) === digest(ref) && digest(live.networkPolicySpec ?? null) === digest(change.object.spec);
    let revision: UidAndVersion;
    if (!("state" in entry)) {
      if (!matchesPolicy || live.uid !== entry.uid || live.resourceVersion !== entry.resourceVersion)
        throw new ConditionalWriteConflict();
      revision = entry;
    } else {
      if (!entry.id || digest(entry.expected) !== digest(expected)) throw new ConditionalWriteConflict();
      const owned = live?.annotations?.[operationAnnotation] === entry.id;
      if (expected === "absent" && !entry.created && live)
        // The create response was lost, so identity cannot be established: object content alone
        // never proves it, because a replacement can carry the same markers and spec. Keep the
        // operation pending for explicit reapproval instead of adopting the live UID.
        throw new ConditionalWriteConflict();
      if (entry.created) {
        // Reconcile the ambiguous create against the recorded create response, not object content.
        if (!owned || !matchesPolicy || live.uid !== entry.created.uid || live.resourceVersion !== entry.created.resourceVersion ||
            live.annotations?.[planAnnotation] !== planDigest ||
            Object.entries(change.object.metadata.labels ?? {}).some(([label, value]) => live.labels?.[label] !== value))
          throw new ConditionalWriteConflict();
        revision = { uid: live.uid, resourceVersion: live.resourceVersion };
      } else if (owned) {
        if (!matchesPolicy || live.annotations?.[planAnnotation] !== planDigest ||
            Object.entries(change.object.metadata.labels ?? {}).some(([key, value]) => live.labels?.[key] !== value) ||
            (expected !== "absent" && (live.uid !== expected.uid || live.resourceVersion === expected.resourceVersion)))
          throw new ConditionalWriteConflict();
        revision = { uid: live.uid, resourceVersion: live.resourceVersion };
      } else {
        if (live && (expected === "absent" || live.uid !== expected.uid || live.resourceVersion !== expected.resourceVersion ||
            live.deletionTimestamp !== null || digest(live.ref) !== digest(ref))) throw new ConditionalWriteConflict();
        const write = structuredClone(change);
        write.object.metadata.annotations = {
          ...write.object.metadata.annotations, [operationAnnotation]: entry.id, [planAnnotation]: planDigest,
        };
        const { uid, resourceVersion, disposition } = await installer.apply(write);
        if (!uid || !resourceVersion || disposition !== "applied" ||
            (expected !== "absent" && (uid !== expected.uid || resourceVersion === expected.resourceVersion)))
          throw new Error("Installer did not confirm the conditional NetworkPolicy write");
        revision = { uid, resourceVersion };
        if (expected === "absent")
          // Record the persisted create response before final confirmation.
          await installer.journal.record(planDigest, ref, revision, entry.id);
      }
      await installer.journal.save(planDigest, ref, revision, entry.id);
    }
    policies.push({ ref, ...revision, podLabels: policyPodLabels(change.object.spec)! });
  }
  return { planDigest, policies };
}
