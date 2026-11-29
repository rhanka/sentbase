import type { DatabaseRequestV1, PlacementMode } from "../contracts/request.js";
import { buildPgHbaRules, type LoginPair } from "../contracts/hba.js";
import { pluginName } from "./backup.js";

const group = "postgresql.cnpg.io";
export interface DatabaseSlot {
  request: DatabaseRequestV1;
  name: string;
  database: string;
  owner: string;
}
export interface ClusterTarget {
  name: string;
  namespace: string;
  placement: PlacementMode;
  instances: number;
  storageClass: string;
  size: DatabaseRequestV1["size"];
  imageCatalog: { name: string; major: number; image: string; resourceVersion?: string };
  assignedStore?: string;
  retentionPolicy?: string;
  operatorNamespace: string;
  slots: readonly DatabaseSlot[];
  retainedLogins?: readonly LoginPair[];
}

function roles(slot: DatabaseSlot) {
  return [slot.owner, slot.owner + "_ro", slot.owner + "_ops"].map((name) => ({
    name,
    login: true,
    superuser: false,
    passwordSecret: { name: name.replaceAll("_", "-") },
    ...(name === slot.owner + "_ops" && { inherit: false, inRoles: [slot.owner] }),
  }));
}
export function clusterPgHba(target: ClusterTarget) {
  return buildPgHbaRules(
    target.slots.flatMap((slot) => roles(slot).map(({ name: role }) => ({ database: slot.database, role }))),
    target.retainedLogins,
  );
}
export function renderCluster(target: ClusterTarget) {
  const { name, namespace, size } = target;
  const first = target.slots[0]!;
  return {
    apiVersion: group + "/v1",
    kind: "Cluster" as const,
    metadata: { name, namespace, labels: { "opendb.io/request": first.name } },
    spec: {
      instances: target.instances,
      enableSuperuserAccess: false,
      ...(target.placement === "dedicated" && {
        bootstrap: {
          initdb: {
            database: first.database,
            owner: first.owner,
            secret: { name: first.owner.replaceAll("_", "-") },
          },
        },
      }),
      imageCatalogRef: {
        apiGroup: group,
        kind: "ClusterImageCatalog",
        name: target.imageCatalog.name,
        major: target.imageCatalog.major,
      },
      storage: { size: size.storage, storageClass: target.storageClass },
      resources: {
        requests: { cpu: size.cpuRequest, memory: size.memoryRequest },
        limits: { cpu: size.cpuLimit ?? size.cpuRequest, memory: size.memoryLimit },
      },
      managed: { roles: target.slots.flatMap(roles) },
      postgresql: {
        pg_hba: clusterPgHba(target).rules,
      },
      ...(target.assignedStore && {
        ...(target.retentionPolicy && { backup: { retentionPolicy: target.retentionPolicy } }),
        plugins: [
          {
            name: pluginName,
            isWALArchiver: true,
            parameters: { barmanObjectName: target.assignedStore },
          },
        ],
      }),
    },
  };
}
export function renderDatabase(target: ClusterTarget, slot: DatabaseSlot) {
  return {
    apiVersion: group + "/v1",
    kind: "Database" as const,
    metadata: { namespace: target.namespace, name: slot.name, labels: { "opendb.io/request": slot.name } },
    spec: {
      name: slot.database,
      owner: slot.owner,
      cluster: { name: target.name },
      databaseReclaimPolicy: "retain",
      extensions: (slot.request.engine.extensions ?? []).map((name) => ({ name })),
    },
  };
}
const namespaceSelector = (name: string) => ({ matchLabels: { "kubernetes.io/metadata.name": name } });
const tcp = (port: number) => [{ protocol: "TCP", port }];
export function renderNetworkPolicy(target: ClusterTarget) {
  const instancePods: { matchLabels: Record<string, string> } = { matchLabels: { "cnpg.io/cluster": target.name } };
  const clients = target.slots.flatMap(({ request }) =>
    request.access.map((access) => ({
      namespaceSelector: namespaceSelector(access.namespace),
      podSelector: { matchLabels: access.podSelector },
    })),
  );
  return {
    apiVersion: "networking.k8s.io/v1",
    kind: "NetworkPolicy" as const,
    metadata: { name: target.name + "-ingress", namespace: target.namespace },
    spec: {
      podSelector: instancePods,
      policyTypes: ["Ingress"],
      ingress: [
        {
          from: [
            {
              namespaceSelector: namespaceSelector(target.operatorNamespace),
              podSelector: { matchLabels: { "app.kubernetes.io/name": "cloudnative-pg" } },
            },
          ],
          ports: tcp(8000),
        },
        { from: clients, ports: tcp(5432) },
        ...(target.instances > 1 ? [{ from: [{ podSelector: instancePods }], ports: tcp(5432) }] : []),
      ],
    },
  };
}
