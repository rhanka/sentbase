import { isIPv4 } from "node:net";
import { dnsLabel, type DatabaseRequestV1, type PlacementMode } from "../contracts/request.js";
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
// Scoped egress inputs for a managed database namespace. Every address is a render
// input; nothing defaults to 0.0.0.0/0 and every omission throws (fail closed).
export interface ClusterEgressConfig {
  // ClusterIP of kubernetes.default (rendered as a /32 on 443).
  apiService: string;
  // Apiserver endpoint IP reachable from pods (e.g. 10.3.0.1 on OVH MKS).
  apiEndpoint: string;
  // Apiserver endpoint port (default 6443).
  apiPort?: number;
  // Tenant-assigned S3 CIDR for WAL/base-backup traffic (never 0.0.0.0/0).
  s3CIDR: string;
  // S3 endpoint TCP port (default 443).
  s3Port?: number;
  // Exact endpoint CIDRs or provider ranges approved by the platform installer.
  approvedS3CIDRs: readonly string[];
  // Namespace hosting kube-dns (default kube-system).
  dnsNamespace?: string;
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
    metadata: { name, namespace, labels: { "sentbase.io/request": first.name } },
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
    metadata: { namespace: target.namespace, name: slot.name, labels: { "sentbase.io/request": slot.name } },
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
function validLabels(selector: unknown): selector is Record<string, string> {
  return (
    !!selector &&
    typeof selector === "object" &&
    Object.keys(selector).length > 0 &&
    Object.entries(selector).every(
      ([k, v]) =>
        /^[a-zA-Z0-9](?:[-_.a-zA-Z0-9]{0,61}[a-zA-Z0-9])?(?:\/[a-zA-Z0-9](?:[-_.a-zA-Z0-9]{0,61}[a-zA-Z0-9])?)?$/.test(k) &&
        typeof v === "string" &&
        /^([A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?)?$/.test(v) &&
        v.length > 0,
    )
  );
}
function checkCidr(cidr: string) {
  const match = typeof cidr === "string" && /^([^/]+)\/([1-9]|[12][0-9]|3[0-2])$/.exec(cidr);
  if (!match || !isIPv4(match[1]!)) throw new Error("Expected an IPv4 CIDR egress input with a nonzero prefix");
  const ip = match[1]!.split(".").reduce((value, octet) => value * 256 + Number(octet), 0);
  if (ip % 2 ** (32 - Number(match[2])) !== 0) throw new Error("Expected a canonical IPv4 CIDR egress input");
}
function egressInputs(config: ClusterEgressConfig) {
  if (!isIPv4(config.apiService) || !isIPv4(config.apiEndpoint))
    throw new Error("Expected the API Service ClusterIP and endpoint IPv4 inputs");
  const apiPort = config.apiPort ?? 6443;
  if (!Number.isSafeInteger(apiPort) || apiPort < 1 || apiPort > 65535)
    throw new Error("Expected a valid API endpoint port");
  const s3Port = config.s3Port ?? 443;
  if (!Number.isSafeInteger(s3Port) || s3Port < 1 || s3Port > 65535)
    throw new Error("Expected a valid S3 endpoint port");
  const dnsNamespace = config.dnsNamespace ?? "kube-system";
  if (!dnsLabel.test(dnsNamespace)) throw new Error("Expected a DNS namespace");
  const { s3CIDR, approvedS3CIDRs } = config;
  checkCidr(s3CIDR);
  if (!Array.isArray(approvedS3CIDRs) || !approvedS3CIDRs.includes(s3CIDR))
    throw new Error("Expected an approved S3 endpoint CIDR");
  return { apiPort, dnsNamespace, s3CIDR, s3Port };
}
function dnsEgress(dnsNamespace: string) {
  return {
    to: [
      {
        namespaceSelector: namespaceSelector(dnsNamespace),
        podSelector: { matchLabels: { "k8s-app": "kube-dns" } },
      },
    ],
    ports: [{ protocol: "UDP", port: 53 }, { protocol: "TCP", port: 53 }],
  };
}
function ipEgress(cidr: string, port: number) {
  return { to: [{ ipBlock: { cidr } }], ports: tcp(port) };
}
function apiEgress(apiService: string, apiEndpoint: string, apiPort: number) {
  return [ipEgress(apiService + "/32", 443), ipEgress(apiEndpoint + "/32", apiPort)];
}
export function renderClusterEgress(target: ClusterTarget, egress: ClusterEgressConfig,
  s3ServiceBackend?: Extract<SqlEgressPeer, { namespace: string }>) {
  const { apiPort, dnsNamespace, s3CIDR, s3Port } = egressInputs(egress);
  if (s3ServiceBackend && (!dnsLabel.test(s3ServiceBackend.namespace) || !validLabels(s3ServiceBackend.podSelector)))
    throw new Error("Expected a namespace and pod selector for the assigned S3 Service backend");
  // CNPG labels both instance pods and bootstrap Job pod templates with the Cluster name.
  const clusterPods = { matchLabels: { "cnpg.io/cluster": target.name } };
  return {
    apiVersion: "networking.k8s.io/v1",
    kind: "NetworkPolicy" as const,
    metadata: { name: target.name + "-egress", namespace: target.namespace },
    spec: {
      podSelector: clusterPods,
      policyTypes: ["Egress"],
      egress: [
        dnsEgress(dnsNamespace),
        ...apiEgress(egress.apiService, egress.apiEndpoint, apiPort),
        {
          to: [{ podSelector: clusterPods }],
          ports: [...tcp(5432), ...tcp(8000)],
        },
        ipEgress(s3CIDR, s3Port),
        // Service traffic can be evaluated by the CNI after DNAT to the backend pod.
        ...(s3ServiceBackend ? [{
          to: [{
            namespaceSelector: namespaceSelector(s3ServiceBackend.namespace),
            podSelector: { matchLabels: { ...s3ServiceBackend.podSelector } },
          }],
          ports: tcp(s3Port),
        }] : []),
      ],
    },
  };
}
export type SqlEgressPeer =
  | { namespace: string; podSelector: Record<string, string> }
  | { approvedLegacyIPv4: string };

export interface JobEgressInput {
  namespace: string;
  name: string;
  // Label selector of the move/dump Job pods. Must be non-empty: never namespace-wide.
  podSelector: Record<string, string>;
  // Supplied by the platform from the approved move endpoints.
  sqlPeers: readonly SqlEgressPeer[];
  egress?: ClusterEgressConfig;
}
export function renderJobEgress({ namespace, name, podSelector, sqlPeers, egress }: JobEgressInput) {
  if (!dnsLabel.test(namespace) || !dnsLabel.test(name))
    throw new Error("Expected named job egress and namespace");
  if (!validLabels(podSelector)) throw new Error("Expected a non-empty job podSelector");
  if (!sqlPeers?.length) throw new Error("Expected approved SQL peers");
  const to = sqlPeers.map(peer => {
    if ("approvedLegacyIPv4" in peer) {
      if (!isIPv4(peer.approvedLegacyIPv4) || peer.approvedLegacyIPv4 === "0.0.0.0")
        throw new Error("Expected a verified legacy SQL IPv4 endpoint");
      return { ipBlock: { cidr: peer.approvedLegacyIPv4 + "/32" } };
    }
    if (!dnsLabel.test(peer.namespace) || !validLabels(peer.podSelector))
      throw new Error("Expected a namespace and non-empty SQL podSelector");
    return { namespaceSelector: namespaceSelector(peer.namespace), podSelector: { matchLabels: { ...peer.podSelector } } };
  });
  const extra = egress && egressInputs(egress);
  return {
    apiVersion: "networking.k8s.io/v1",
    kind: "NetworkPolicy" as const,
    metadata: { name: name + "-egress", namespace },
    spec: {
      podSelector: { matchLabels: podSelector },
      policyTypes: ["Egress"],
      egress: [
        dnsEgress(extra?.dnsNamespace ?? "kube-system"),
        { to, ports: tcp(5432) },
        ...(egress && extra ? [
          ...apiEgress(egress.apiService, egress.apiEndpoint, extra.apiPort),
          ipEgress(extra.s3CIDR, extra.s3Port),
        ] : []),
      ],
    },
  };
}
export interface WebhookIngressInput {
  // Namespace hosting the CNPG webhook pods (default cnpg-system).
  operatorNamespace?: string;
  // Pod selector of the CNPG webhook pods.
  webhookPodSelector?: Record<string, string>;
  // Namespace hosting the konnectivity agent (default kube-system).
  konnectivityNamespace?: string;
  // Pod selector of the ovhcloud-konnectivity-agent Deployment (required render input).
  konnectivityPodSelector: Record<string, string>;
  // Webhook port (default 9443).
  port?: number;
}
// OVH MKS has no apiserver CIDR: the apiserver reaches webhooks through konnectivity,
// so ingress comes from the agent pods by selectors, never by IP.
export function renderWebhookIngress(input: WebhookIngressInput) {
  const operatorNamespace = input.operatorNamespace ?? "cnpg-system";
  const webhookPodSelector = input.webhookPodSelector ?? { "app.kubernetes.io/name": "cloudnative-pg" };
  const konnectivityNamespace = input.konnectivityNamespace ?? "kube-system";
  const port = input.port ?? 9443;
  if (!dnsLabel.test(operatorNamespace) || !dnsLabel.test(konnectivityNamespace))
    throw new Error("Expected webhook and konnectivity namespaces");
  if (!validLabels(webhookPodSelector) || !validLabels(input.konnectivityPodSelector))
    throw new Error("Expected non-empty webhook and konnectivity podSelectors");
  if (!Number.isSafeInteger(port) || port < 1 || port > 65535) throw new Error("Expected a valid webhook port");
  return {
    apiVersion: "networking.k8s.io/v1",
    kind: "NetworkPolicy" as const,
    metadata: { name: "cnpg-webhook-ingress", namespace: operatorNamespace },
    spec: {
      podSelector: { matchLabels: webhookPodSelector },
      policyTypes: ["Ingress"],
      ingress: [
        {
          from: [
            {
              namespaceSelector: namespaceSelector(konnectivityNamespace),
              podSelector: { matchLabels: input.konnectivityPodSelector },
            },
          ],
          ports: tcp(port),
        },
      ],
    },
  };
}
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
