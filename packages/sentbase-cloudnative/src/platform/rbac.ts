import { dnsLabel } from "../contracts/request.js";
import type { NamespacePolicy } from "./backup.js";

export interface ActorRbacConfig {
  actors: { gatekeeper: string; operator: string };
  // Prefix shared with the admission bundle (<prefix>-policy ConfigMap, <prefix>-writer VAP).
  namePrefix?: string;
  // Managed database namespaces. The ObjectStore rule is scoped per namespace to
  // its assigned (or recovery) store; logical-only namespaces get no store rule.
  policies: readonly NamespacePolicy[];
}

function parseServiceAccount(username: unknown): { namespace: string; name: string } {
  const match =
    typeof username === "string" &&
    /^system:serviceaccount:([a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?):([a-z0-9](?:[-a-z0-9_.]{0,61}[a-z0-9])?)$/.exec(
      username,
    );
  if (!match) throw new Error("Expected system:serviceaccount:<namespace>:<name> actor identities");
  return { namespace: match[1]!, name: match[2]! };
}

const crVerbs = ["get", "list", "watch", "create", "update", "patch", "delete"];
const readVerbs = ["get", "list", "watch"];

// Rendered objects k8s creates for the two VAP actors. Everything is namespaced:
// no ClusterRole or ClusterRoleBinding beyond what CNPG itself requires. The
// operator ServiceAccount (cnpg-manager in cnpg-system) already exists via the
// CNPG release; server-side apply keeps re-applying it idempotent.
export function renderActorRbac(config: ActorRbacConfig) {
  const prefix = config.namePrefix ?? "sentbase-cnpg";
  if (!dnsLabel.test(prefix)) throw new Error("Expected a DNS-label RBAC name prefix");
  const gatekeeper = parseServiceAccount(config.actors.gatekeeper);
  const operator = parseServiceAccount(config.actors.operator);
  if (config.actors.gatekeeper === config.actors.operator)
    throw new Error("Expected distinct gatekeeper and operator identities");
  const namespaces = [...new Set(config.policies.map((p) => p.namespace))].sort();
  if (!namespaces.length || !namespaces.every((n) => dnsLabel.test(n)))
    throw new Error("Expected managed database namespaces");
  const serviceAccounts = [gatekeeper, operator].filter(
    (sa, i, all) => all.findIndex((o) => o.namespace === sa.namespace && o.name === sa.name) === i,
  );
  const items: object[] = serviceAccounts.map((sa) => ({
    apiVersion: "v1",
    kind: "ServiceAccount",
    metadata: { name: sa.name, namespace: sa.namespace },
    automountServiceAccountToken: false,
  }));
  for (const policy of config.policies) {
    const store = policy.assignedStore ?? policy.recovery?.store;
    if (store !== undefined && !dnsLabel.test(store)) throw new Error("Expected a named assigned ObjectStore");
    const roles: Record<"gatekeeper" | "operator", object> = {
      gatekeeper: {
        apiVersion: "rbac.authorization.k8s.io/v1",
        kind: "Role",
        metadata: { name: prefix + "-gatekeeper", namespace: policy.namespace },
        rules: [
          { apiGroups: ["networking.k8s.io"], resources: ["networkpolicies"], verbs: ["get"] },
          { apiGroups: ["postgresql.cnpg.io"], resources: ["*"], verbs: [...crVerbs] },
          { apiGroups: [""], resources: ["secrets"], verbs: [...readVerbs] },
          {
            apiGroups: [""],
            resources: ["configmaps"],
            resourceNames: [prefix + "-policy"],
            verbs: [...crVerbs],
          },
          ...(store
            ? [
                {
                  apiGroups: ["barmancloud.cnpg.io"],
                  resources: ["objectstores"],
                  resourceNames: [store],
                  verbs: [...crVerbs],
                },
              ]
            : []),
        ],
      },
      operator: {
        apiVersion: "rbac.authorization.k8s.io/v1",
        kind: "Role",
        metadata: { name: prefix + "-operator", namespace: policy.namespace },
        rules: [{ apiGroups: ["postgresql.cnpg.io"], resources: ["*"], verbs: [...crVerbs] }],
      },
    };
    const subjects = { gatekeeper, operator } as const;
    for (const actor of ["gatekeeper", "operator"] as const) {
      items.push(roles[actor]);
      items.push({
        apiVersion: "rbac.authorization.k8s.io/v1",
        kind: "RoleBinding",
        metadata: { name: prefix + "-" + actor, namespace: policy.namespace },
        subjects: [{ kind: "ServiceAccount", name: subjects[actor].name, namespace: subjects[actor].namespace }],
        roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "Role", name: prefix + "-" + actor },
      });
    }
  }
  return { apiVersion: "v1", kind: "List", items };
}
