import { digest } from "../contracts/outcome.js";
import type { ConditionalObjectChange } from "../contracts/ports.js";

// Bump when approvals rendered under older isolation rules must be replanned.
export const isolationPolicyVersion = "cnpg-isolation-v2";

export function targetPlanDigest(requestDigest: string, policyDigest: string, changes: readonly ConditionalObjectChange[],
  secretIntents: readonly object[]) {
  return digest([isolationPolicyVersion, requestDigest, policyDigest, changes, secretIntents]);
}

export function isolationPolicyNames(cluster: string, scratch: boolean) {
  return [cluster + "-ingress", cluster + "-egress", ...(scratch ? [cluster + "-drill-egress"] : [])];
}

export function policyPodLabels(spec: object | undefined): Record<string, string> | undefined {
  const selector = (spec as { podSelector?: { matchLabels?: Record<string, string> } } | undefined)?.podSelector;
  const labels = selector?.matchLabels;
  if (labels && Object.keys(labels).length && Object.values(labels).every(value => typeof value === "string") &&
      digest(selector) === digest({ matchLabels: labels })) return labels;
}

export function hasClusterIsolation(changes: readonly ConditionalObjectChange[], scratch = false) {
  const clusters = changes.filter(({ object }) => object.kind === "Cluster");
  const policies = changes.filter(({ object }) => object.kind === "NetworkPolicy");
  const unmatched = new Set(policies);
  for (const { object: { metadata: { name, namespace } } } of clusters) {
    for (const [index, policyName] of isolationPolicyNames(name, scratch).entries()) {
      const direction = index === 0 ? "Ingress" : "Egress";
      const change = policies.find(({ object }) => object.metadata.name === policyName && object.metadata.namespace === namespace);
      if (!change || !unmatched.delete(change) || change.object.apiVersion !== "networking.k8s.io/v1" ||
          (change.expected !== "absent" && (!change.expected?.uid || !change.expected.resourceVersion))) return false;
      const spec = change.object.spec as { policyTypes?: string[]; ingress?: object[]; egress?: object[] };
      const labels = policyPodLabels(spec);
      if (!labels || (index < 2 && digest(labels) !== digest({ "cnpg.io/cluster": name })) ||
          !Array.isArray(spec.policyTypes) || spec.policyTypes.length !== 1 || spec.policyTypes[0] !== direction ||
          !Array.isArray(spec[index === 0 ? "ingress" : "egress"])) return false;
    }
  }
  return unmatched.size === 0;
}
