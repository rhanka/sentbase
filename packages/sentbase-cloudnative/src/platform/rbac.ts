import { dnsLabel } from "../contracts/request.js";
import type { NamespacePolicy } from "./backup.js";

export interface ActorRbacConfig {
  actors: { gatekeeper: string; operator: string };
  // Prefix shared with the admission bundle (<prefix>-policy ConfigMap, <prefix>-writer VAP).
  namePrefix?: string;
  // Managed database namespaces. The ObjectStore rule is scoped per namespace to
  // its assigned (or recovery) store; logical-only namespaces get no store rule.
  policies: readonly NamespacePolicy[];
  // Approved login, archive and recovery Secret intents from the active plans.
  // Reapply the Role whenever the installer changes this set.
  secretIntents: readonly { namespace: string; name: string }[];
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

const cnpgGroup = "postgresql.cnpg.io";
const targetVerbs = ["get", "create", "update", "patch", "delete"];
const namedVerbs = ["get", "update", "patch"];
const operandResources = ["clusters", "databases", "backups", "scheduledbackups"];

// Rendered objects k8s creates for the two VAP actors. Everything is namespaced:
// no ClusterRole or ClusterRoleBinding beyond what CNPG itself requires. The
// release's own permissions continue to cover its other controllers.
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
  const secrets = new Map(namespaces.map(namespace => [namespace, new Set<string>()]));
  for (const { namespace, name } of config.secretIntents) {
    const approved = secrets.get(namespace);
    if (!approved || name.length > 253 || !name.split(".").every(label => dnsLabel.test(label)))
      throw new Error("Expected a named Secret in a managed namespace");
    approved.add(name);
  }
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
    const secretNames = [...secrets.get(policy.namespace)!].sort();
    const store = policy.assignedStore ?? policy.recovery?.store;
    if (store !== undefined && !dnsLabel.test(store)) throw new Error("Expected a named assigned ObjectStore");
    const roles: Record<"gatekeeper" | "operator", object> = {
      gatekeeper: {
        apiVersion: "rbac.authorization.k8s.io/v1",
        kind: "Role",
        metadata: { name: prefix + "-gatekeeper", namespace: policy.namespace },
        rules: [
          { apiGroups: ["networking.k8s.io"], resources: ["networkpolicies"], verbs: ["get"] },
          { apiGroups: [cnpgGroup], resources: ["clusters", "databases"], verbs: [...targetVerbs] },
          { apiGroups: [cnpgGroup], resources: ["backups", "scheduledbackups"], verbs: [...targetVerbs, "list"] },
          { apiGroups: [""], resources: ["pods"], verbs: ["list"] },
          ...(secretNames.length ? [{ apiGroups: [""], resources: ["secrets"], resourceNames: secretNames, verbs: ["get"] }] : []),
          {
            apiGroups: [""],
            resources: ["configmaps"],
            resourceNames: [prefix + "-policy"],
            verbs: [...namedVerbs],
          },
          ...(store
            ? [
                {
                  apiGroups: ["barmancloud.cnpg.io"],
                  resources: ["objectstores"],
                  resourceNames: [store],
                  verbs: [...namedVerbs],
                },
              ]
            : []),
        ],
      },
      operator: {
        apiVersion: "rbac.authorization.k8s.io/v1",
        kind: "Role",
        metadata: { name: prefix + "-operator", namespace: policy.namespace },
        rules: [
          { apiGroups: [cnpgGroup], resources: [...operandResources], verbs: ["get", "list", "watch"] },
          { apiGroups: [cnpgGroup], resources: [...operandResources], verbs: ["update", "patch"] },
          { apiGroups: [cnpgGroup], resources: ["backups"], verbs: ["create", "delete"] },
          { apiGroups: [cnpgGroup], resources: operandResources.map(resource => resource + "/status"), verbs: ["update", "patch"] },
          { apiGroups: [cnpgGroup], resources: ["clusters/finalizers"], verbs: ["update"] },
        ],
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
