import { digest, isDigest } from "../contracts/outcome.js";
import { dnsLabel } from "../contracts/request.js";
import { namespaceParameters, type NamespacePolicy } from "./backup.js";

export interface ActorRbacConfig {
  // The optional installer is an existing account managed by the platform.
  actors: { gatekeeper: string; operator: string; installer?: string };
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
  const installer = config.actors.installer === undefined ? undefined : parseServiceAccount(config.actors.installer);
  const identities = Object.values(config.actors).filter(identity => identity !== undefined);
  if (new Set(identities).size !== identities.length) throw new Error("Expected distinct actor identities");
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
    const store = namespaceParameters(policy).assignedStore;
    const installerRules = [
      { apiGroups: [""], resources: ["configmaps"], verbs: ["create"] },
      { apiGroups: [""], resources: ["configmaps"], resourceNames: [prefix + "-policy"], verbs: ["delete"] },
      ...(store ? [
        { apiGroups: ["barmancloud.cnpg.io"], resources: ["objectstores"], verbs: ["create"] },
        { apiGroups: ["barmancloud.cnpg.io"], resources: ["objectstores"], resourceNames: [store], verbs: ["get", "delete"] },
      ] : []),
    ];
    const roles = {
      gatekeeper: {
        apiVersion: "rbac.authorization.k8s.io/v1",
        kind: "Role",
        metadata: { name: prefix + "-gatekeeper", namespace: policy.namespace },
        rules: [
          { apiGroups: ["networking.k8s.io"], resources: ["networkpolicies"], verbs: ["get"] },
          { apiGroups: [cnpgGroup], resources: ["clusters", "databases"], verbs: [...targetVerbs] },
          { apiGroups: [cnpgGroup], resources: ["backups", "scheduledbackups"], verbs: [...targetVerbs, "list"] },
          { apiGroups: [""], resources: ["pods"], verbs: ["list"] },
          { apiGroups: ["batch"], resources: ["jobs"], verbs: ["get", "list"] },
          { apiGroups: ["batch"], resources: ["cronjobs"], verbs: ["list"] },
          { apiGroups: ["apps"], resources: ["deployments", "statefulsets", "replicasets", "daemonsets"], verbs: ["list"] },
          { apiGroups: [""], resources: ["replicationcontrollers"], verbs: ["list"] },
          { apiGroups: [cnpgGroup], resources: ["clusters"], verbs: ["list"] },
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
      installer: {
        apiVersion: "rbac.authorization.k8s.io/v1",
        kind: "Role",
        metadata: { name: prefix + "-installer", namespace: policy.namespace },
        rules: installerRules,
      },
    };
    const subjects = { gatekeeper, operator, installer };
    for (const actor of ["gatekeeper", "operator", "installer"] as const) {
      const subject = subjects[actor];
      if (!subject) continue;
      items.push(roles[actor]);
      items.push({
        apiVersion: "rbac.authorization.k8s.io/v1",
        kind: "RoleBinding",
        metadata: { name: prefix + "-" + actor, namespace: policy.namespace },
        subjects: [{ kind: "ServiceAccount", ...subject }],
        roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "Role", name: prefix + "-" + actor },
      });
    }
  }
  return { apiVersion: "v1", kind: "List", items };
}

// Deterministic name for a retiring cluster's transient teardown grant. The name is keyed to
// the cluster identity, not the plan digest, so a replanning after an interrupted run finds the
// grant its predecessor left behind and revokes it, while concurrent teardowns of two clusters
// in one namespace never share an object.
export function teardownGrantName(retiring: { namespace: string; name: string }) {
  if (!dnsLabel.test(retiring.namespace) || !dnsLabel.test(retiring.name))
    throw new Error("Expected the retiring cluster identity");
  return "sentbase-teardown-" + digest(retiring).slice(0, 45);
}
export function renderTeardownJobGrant(name: string, retirement: { namespace: string; name: string }, actor: string,
  jobs: readonly string[], record: { planDigest: string; expiresAt: string }) {
  const { namespace, name: cluster } = retirement;
  if (![name, namespace, ...jobs].every(value => dnsLabel.test(value)))
    throw new Error("Expected named Jobs in one teardown namespace");
  if (!isDigest(record.planDigest) || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$/.test(record.expiresAt) ||
    !Number.isFinite(Date.parse(record.expiresAt)))
    throw new Error("Expected a plan digest and RFC3339 grant expiry");
  // The recorded expiry lets the host bound the worker credential independently of the
  // installer process: a leftover grant is also identifiable and revocable by these marks.
  const metadata = {
    name, namespace,
    labels: { "sentbase.io/teardown-namespace": namespace, "sentbase.io/teardown-cluster": cluster },
    annotations: {
      "sentbase.io/teardown-plan": record.planDigest,
      "sentbase.io/teardown-expires": record.expiresAt,
    },
  };
  const apiGroup = "rbac.authorization.k8s.io";
  const apiVersion = apiGroup + "/v1";
  return { apiVersion: "v1", kind: "List", items: [
    { apiVersion, kind: "Role", metadata, rules: [
      { apiGroups: ["batch"], resources: ["jobs"], verbs: ["delete"],
        resourceNames: [...new Set(jobs)].sort() },
    ] },
    { apiVersion, kind: "RoleBinding", metadata, roleRef: { apiGroup, kind: "Role", name },
      subjects: [{ kind: "ServiceAccount", ...parseServiceAccount(actor) }],
    },
  ] } as const;
}
