import { digest, namedRef, outcome } from "../contracts/outcome.js";
import { ConditionalWriteConflict } from "../contracts/ports.js";
import type {
  ConditionalObjectChange, ExecutionOutcome, ExpectedSecretRef, KubeReadPort, KubeWritePort, NamedRef, Operation,
  ScopedCallerContext, UidAndVersion, WriteResult,
} from "../contracts/ports.js";
import { validateDatabaseRequest } from "../contracts/request.js";
import { readClusterStatus, readDatabaseStatus } from "../contracts/status.js";
import { plan } from "./plan.js";
import type { LifecycleChange, LifecyclePlan } from "./lifecycle.js";
import type { PolicyInstallation } from "./policy-installation.js";
import { approvedTeardown, clusterQuiescent, isTeardown, teardownDelete, type PolicyCleanup } from "./teardown.js";

export interface GatekeeperPorts {
  kubeRead: KubeReadPort;
  kubeWrite: KubeWritePort;
}
export interface LifecycleExecutionContext extends ScopedCallerContext, Operation {
  // Supplied by the trusted installer, never by the tenant requesting the Cluster.
  policyInstallation?: PolicyInstallation;
  policyCleanup?: PolicyCleanup;
}
export interface TargetExecutionContext extends LifecycleExecutionContext {
  expectedSecrets: readonly (ExpectedSecretRef & UidAndVersion)[];
}
export { ConditionalWriteConflict };

function resource(step: LifecycleChange): NamedRef {
  if (step.verb !== "apply") return namedRef(step.change.ref);
  const { kind, metadata } = step.change.object;
  return namedRef({ kind, ...metadata });
}
function hasClusterIsolation(changes: readonly ConditionalObjectChange[]) {
  return changes.every(({ object: cluster }) => {
    if (cluster.kind !== "Cluster") return true;
    const { namespace, name } = cluster.metadata;
    const selector = digest({ matchLabels: { "cnpg.io/cluster": name } });
    return (["Ingress", "Egress"] as const).every(direction => changes.some(({ object }) => {
      if (object.kind !== "NetworkPolicy" || object.metadata.namespace !== namespace ||
          object.metadata.name !== name + "-" + direction.toLowerCase()) return false;
      const spec = object.spec as { policyTypes?: string[]; podSelector?: object; ingress?: object[]; egress?: object[] };
      return spec.policyTypes?.includes(direction) && spec.podSelector && digest(spec.podSelector) === selector &&
        Array.isArray(spec[direction === "Ingress" ? "ingress" : "egress"]);
    }));
  });
}
async function execute(port: KubeWritePort, steps: LifecycleChange[], op: Operation, stepId: string) {
  const refs: NamedRef[] = [];
  const hashes: string[] = [];
  const writes: { ref: NamedRef; disposition: WriteResult["disposition"] }[] = [];
  const finish = (state: ExecutionOutcome["outcome"]) => ({ ...outcome(op, stepId, state, refs, hashes), writes });
  for (const step of steps) {
    try {
      let result: WriteResult;
      switch (step.verb) {
        case "apply":
          result = await port.apply(step.change);
          break;
        case "patch":
          result = await port.patch(step.change);
          break;
        case "delete":
          result = await port.delete(step.change);
          break;
      }
      const ref = resource(step);
      refs.push(ref);
      writes.push({ ref, disposition: result.disposition });
      if (!result.uid || !result.resourceVersion || !["applied", "unchanged", "pending"].includes(result.disposition))
        return finish("partial");
      hashes.push(digest([result.uid, result.resourceVersion]));
      if (result.disposition === "pending") return finish("partial");
    } catch (error) {
      if (writes.length) return finish("partial");
      return finish(error instanceof ConditionalWriteConflict ? "refused" : "failed");
    }
  }
  return finish(writes.some(w => w.disposition === "applied") ? "applied" : "unchanged");
}
export function createGatekeeperService({ kubeRead, kubeWrite }: GatekeeperPorts) {
  async function verifyPolicies(changes: readonly ConditionalObjectChange[], { planDigest, policyInstallation }: LifecycleExecutionContext) {
    const policies = changes.filter(({ object }) => object.kind === "NetworkPolicy");
    if (!policies.length) return;
    if (policyInstallation?.planDigest !== planDigest || policyInstallation.policies.length !== policies.length)
      return "refused";
    for (const { object, expected } of policies) {
      const { namespace, name } = object.metadata;
      const matches = policyInstallation.policies.filter(({ ref }) => ref.kind === "NetworkPolicy" &&
        ref.namespace === namespace && ref.name === name);
      const receipt = matches[0];
      if (matches.length !== 1 || !receipt?.uid || !receipt.resourceVersion ||
          (expected !== "absent" && receipt.uid !== expected.uid)) return "refused";
      try {
        const live = await kubeRead.observe({ kind: "NetworkPolicy", namespace, name });
        if (!live || live.uid !== receipt.uid || live.resourceVersion !== receipt.resourceVersion ||
            live.deletionTimestamp !== null || !live.networkPolicySpec ||
            live.ref.kind !== object.kind || live.ref.namespace !== namespace || live.ref.name !== name ||
            digest(live.networkPolicySpec) !== digest(object.spec)) return "refused";
      } catch {
        return "failed";
      }
    }
  }
  return {
    validate: validateDatabaseRequest,
    plan,
    readClusterStatus: (ref: Parameters<typeof readClusterStatus>[1], op?: Operation) => readClusterStatus(kubeRead, ref, op),
    readDatabaseStatus: (ref: Parameters<typeof readDatabaseStatus>[1], op?: Operation) => readDatabaseStatus(kubeRead, ref, op),
    async applyTarget(input: ReturnType<typeof plan>, context: TargetExecutionContext): Promise<ExecutionOutcome> {
      const { changes, requestDigest, policyDigest, planDigest, secretIntents } = structuredClone(input);
      const op = structuredClone(context);
      const refused = () => outcome(op, "apply-target", "refused");
      if (
        op.planDigest !== planDigest || digest([requestDigest, policyDigest, changes, secretIntents]) !== planDigest ||
        changes.some(c => !op.allowedNamespaces.includes(c.object.metadata.namespace)) ||
        !hasClusterIsolation(changes) ||
        secretIntents.length !== op.expectedSecrets.length ||
        (changes.some(c => c.object.kind === "ScheduledBackup") && !secretIntents.some(s => s.role === "archive"))
      ) return refused();
      const policyFailure = await verifyPolicies(changes, op);
      if (policyFailure) return outcome(op, "apply-target", policyFailure);
      for (const intent of secretIntents) {
        const expected = op.expectedSecrets.find(s => s.kind === "Secret" && s.name === intent.name && s.namespace === intent.namespace);
        if (!expected?.uid || !expected.resourceVersion || !op.allowedNamespaces.includes(intent.namespace)) return refused();
        try {
          const observed = await kubeRead.secretMetadata({ kind: "Secret", namespace: intent.namespace, name: intent.name });
          if (observed.uid !== expected.uid || observed.resourceVersion !== expected.resourceVersion) return refused();
        } catch {
          return outcome(op, "apply-target", "failed");
        }
      }
      // Stamp after validating the digest: a digest cannot include its own annotation.
      const owner = requestDigest.slice(0, 32);
      async function apply(change: ConditionalObjectChange): Promise<WriteResult> {
        const { object } = change;
        object.metadata.labels = { ...object.metadata.labels, "sentbase.io/owner": owner };
        object.metadata.annotations = { ...object.metadata.annotations, "sentbase.io/plan-digest": planDigest };
        try {
          return await kubeWrite.apply(change);
        } catch (error) {
          if (!(error instanceof ConditionalWriteConflict)) throw error;
          const { kind, metadata: { namespace, name } } = object;
          const live = await kubeRead.observe({ kind, namespace, name });
          if (!live || live.ref.kind !== kind || live.ref.namespace !== namespace || live.ref.name !== name ||
              !live.uid || !live.resourceVersion || (change.expected !== "absent" && live.uid !== change.expected.uid) ||
              live.labels?.["sentbase.io/owner"] !== owner ||
              live.annotations?.["sentbase.io/plan-digest"] !== planDigest) throw error;
          return { uid: live.uid, resourceVersion: live.resourceVersion, disposition: "unchanged" };
        }
      }
      const writes = changes.filter(c => c.object.kind !== "NetworkPolicy");
      return execute({ ...kubeWrite, apply }, writes.map(change => ({ verb: "apply", change })), op, "apply-target");
    },
    async applyLifecycle(input: LifecyclePlan, execution: LifecycleExecutionContext): Promise<ExecutionOutcome> {
      const context = structuredClone(execution);
      const plan = structuredClone(input);
      const { action, steps, planDigest, evidenceHash } = plan;
      if (planDigest !== context.planDigest || planDigest !== digest([action, steps, evidenceHash]) ||
          steps.some(s => !context.allowedNamespaces.includes(resource(s).namespace))) return outcome(context, action, "refused");
      if (isTeardown(action)) {
        const teardown = approvedTeardown(plan, context);
        if (!teardown) return outcome(context, action, "refused");
        const deletes = teardown.targets.filter(target => target.ref.kind !== "NetworkPolicy");
        const result = await execute({ ...kubeWrite, delete: target => teardownDelete(
          target as typeof deletes[number], kubeRead, kubeWrite,
        ) }, deletes.map(change => ({ verb: "delete", change })), context, action);
        if (result.outcome !== "applied" && result.outcome !== "unchanged") return result;
        try {
          if (!await clusterQuiescent(kubeRead, teardown.cluster)) return { ...result, outcome: "partial" };
          if (!teardown.policies.length) return result;
          if (context.policyCleanup?.planDigest !== planDigest) return { ...result, outcome: "partial" };
          for (const { ref } of teardown.policies)
            if (await kubeRead.observe(ref)) return { ...result, outcome: "partial" };
          return { ...result, outcome: "applied" };
        } catch {
          return { ...result, outcome: "partial" };
        }
      }
      if (steps.some(step => step.verb !== "apply" && resource(step).kind === "NetworkPolicy"))
        return outcome(context, action, "refused");
      const applies = steps.flatMap(step => step.verb === "apply" ? [step.change] : []);
      if (!hasClusterIsolation(applies)) return outcome(context, action, "refused");
      const policyFailure = await verifyPolicies(applies, context);
      if (policyFailure) return outcome(context, action, policyFailure);
      return execute(kubeWrite, steps.filter(step => resource(step).kind !== "NetworkPolicy"), context, action);
    },
  };
}
