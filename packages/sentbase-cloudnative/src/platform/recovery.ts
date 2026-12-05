import { digest } from "../contracts/outcome.js";
import { quantityNanos } from "../contracts/quantities.js";
import { dnsLabel } from "../contracts/request.js";
import { namespaceParameters, pluginName, renderBackupFixtures, type NamespacePolicy } from "./backup.js";
import { lifecycle } from "./lifecycle.js";
import {
  renderCluster,
  renderClusterEgress,
  renderJobEgress,
  renderNetworkPolicy,
  type ClusterEgressConfig,
  type ClusterTarget,
  type SqlEgressPeer,
} from "./render.js";

export interface RecoveryInput {
  source: ClusterTarget;
  sourcePolicy: NamespacePolicy;
  scratch: NamespacePolicy;
  name: string;
  targetTime: string;
  parameterName: string;
  endpointURL?: string;
  pathStyle?: boolean;
  drillPodSelector?: Record<string, string>;
  // Scoped egress for the scratch Cluster and drill pods.
  egress: ClusterEgressConfig;
  // Trusted backend for the assigned S3 Service when policy is enforced after DNAT.
  s3ServiceBackend?: Extract<SqlEgressPeer, { namespace: string }>;
}

// The host binds a read-only S3 identity and materializes the returned ObjectStore before apply.
export function planRecovery({
  source, sourcePolicy, scratch, name, targetTime, parameterName, endpointURL, pathStyle, drillPodSelector, egress, s3ServiceBackend,
}: RecoveryInput) {
  if (!egress) throw new Error("PITR requires approved scratch egress inputs");
  const archive = namespaceParameters(sourcePolicy);
  const readSecret = scratch.credentialSecret;
  // The recovery identity is a mandatory drill label: two recoveries in one scratch namespace
  // select only their own drill pods, in both policy selectors and the cleanup receipt.
  const drillIdentity = "sentbase.io/recovery";
  const provided = drillPodSelector ?? { "sentbase.io/role": "recovery-drill" };
  const selector = { ...provided, [drillIdentity]: name };
  if (!dnsLabel.test(name) || !dnsLabel.test(source.name) || quantityNanos(source.size.storage) > quantityNanos(scratch.maxStorage) || source.namespace !== sourcePolicy.namespace || !source.assignedStore ||
      source.assignedStore !== archive.assignedStore || archive.requirePhysicalBackup !== "true" ||
      scratch.namespace === source.namespace || !scratch.recovery || scratch.requirePhysicalBackup !== false ||
      scratch.recovery.prefix !== archive.assignedBackupPrefix || !sourcePolicy.credentialSecret ||
      !readSecret || readSecret === sourcePolicy.credentialSecret ||
      !provided || typeof provided !== "object" || !Object.keys(provided).length ||
      Object.entries(provided).some(([k, v]) => !k.trim() || typeof v !== "string" || !v.trim()) ||
      !/^\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|[+-]\d\d:\d\d)$/.test(targetTime) ||
      !Number.isFinite(Date.parse(targetTime)) ||
      new Date(targetTime.slice(0, 10) + "T00:00:00Z").toISOString().slice(0, 10) !== targetTime.slice(0, 10))
    throw new Error("PITR requires a timestamp, isolated scratch and a separate reader for the assigned source prefix");
  const [parameter, objectStore] = renderBackupFixtures(scratch, { parameterName, credentialSecret: readSecret, endpointURL, pathStyle });
  const target = { ...source, name, namespace: scratch.namespace, instances: 1, assignedStore: undefined, retentionPolicy: undefined };
  const rendered = renderCluster(target);
  const { imageCatalogRef, storage, resources } = rendered.spec;
  const cluster = { ...rendered, spec: {
    instances: 1, enableSuperuserAccess: false, imageCatalogRef, storage, resources,
    // Pass the source cluster's archiving serverName explicitly so recovery into a renamed cluster finds the catalog.
    bootstrap: { recovery: { source: source.name, recoveryTarget: { targetTime } } },
    externalClusters: [{ name: source.name, plugin: { name: pluginName, parameters: { barmanObjectName: scratch.recovery.store, serverName: source.name } } }],
  } };
  const networkPolicy = renderNetworkPolicy(target);
  networkPolicy.spec.ingress = [
    networkPolicy.spec.ingress[0]!,
    { from: [{ podSelector: { matchLabels: { ...selector } } }], ports: [{ protocol: "TCP", port: 5432 }] },
  ];
  const clusterEgress = renderClusterEgress(target, egress, s3ServiceBackend);
  const drillEgress = renderJobEgress({
    namespace: target.namespace, name: name + "-drill", podSelector: selector, egress,
    sqlPeers: [{ namespace: target.namespace, podSelector: { "cnpg.io/cluster": target.name } }],
  });
  const steps = [networkPolicy, clusterEgress, drillEgress, cluster].map(object => ({ verb: "apply" as const, change: { object, expected: "absent" as const } }));
  const secretIntents = [{ namespace: scratch.namespace, name: readSecret, role: "restore-read-only" }];
  return { ...lifecycle("pitr-recovery", steps, digest([sourcePolicy, scratch, objectStore, secretIntents])), target, cluster, networkPolicy,
    clusterEgress, drillEgress, parameter, objectStore, secretIntents };
}
