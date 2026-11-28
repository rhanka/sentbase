import { isIPv4 } from "node:net";
import { pathToFileURL } from "node:url";
import { context, fail, pins, type Pins } from "./common.js";

export const nodes = { dedicated: "agent-1", postgis: "agent-0", pool: "server-0" } as const;
export type Placement = keyof typeof nodes;
const apiVersion = "postgresql.cnpg.io/v1";
export const tenants = ["a", "b"] as const;

export function imageRef(p: Pins, repository: string, tag: string) {
  const pin = p.images.find((i) => i.repository === repository && i.tag === tag);
  if (!pin) throw new Error("Image pin missing for " + repository + ":" + tag);
  if (
    !["standard-python-free", "d4-admitted-python"].includes(pin.admission) ||
    p.images.some((other) => other.digest === pin.digest && other.admission === "not-admitted")
  )
    throw new Error("Image digest is not admitted: " + pin.digest);
  if (
    repository === "ghcr.io/cloudnative-pg/postgresql" &&
    (pin.admission !== "standard-python-free" || !/^(16|17)-standard-/.test(tag))
  )
    throw new Error("Plain PostgreSQL requires a standard Python-free operand");
  return repository + ":" + tag + "@" + pin.digest;
}

export function render(p: Pins, name: Placement, apiService: string, apiEndpoint: string) {
  if (!Object.hasOwn(nodes, name) || ![apiService, apiEndpoint].every(isIPv4))
    throw new Error("Expected lab placement, API service IPv4 and server IPv4");
  const namespace = "lab-" + name;
  const metadata = { name, namespace };
  const postgis = name === "postgis";
  const pool = name === "pool";
  const image = imageRef(
    p,
    "ghcr.io/cloudnative-pg/" + (postgis ? "postgis" : "postgresql"),
    postgis ? "16-3.4" : pool ? "17-standard-bookworm" : "16-standard-bookworm",
  );
  const instances = { matchLabels: { "cnpg.io/cluster": name } };
  const policy = (id: string, spec: object) => ({
    apiVersion: "networking.k8s.io/v1",
    kind: "NetworkPolicy",
    metadata: { name: id, namespace },
    spec,
  });
  const tcp = (port: number) => ({ protocol: "TCP", port });
  const items: object[] = [
    { apiVersion: "v1", kind: "Namespace", metadata: { name: namespace } },
    // One prebound node-local PV per instance. Only the named node container holds this directory.
    {
      apiVersion: "v1",
      kind: "PersistentVolume",
      metadata: { name: namespace },
      spec: {
        capacity: { storage: "1Gi" },
        accessModes: ["ReadWriteOnce"],
        storageClassName: "lab-local",
        persistentVolumeReclaimPolicy: "Retain",
        claimRef: { namespace, name: name + "-1" },
        local: { path: "/var/lib/cnpg-lab/" + name },
        nodeAffinity: {
          required: {
            nodeSelectorTerms: [
              {
                matchExpressions: [
                  { key: "kubernetes.io/hostname", operator: "In", values: [context + "-" + nodes[name]] },
                ],
              },
            ],
          },
        },
      },
    },
  ];
  if (name === "dedicated")
    items.push(
      policy("default-deny", { podSelector: {}, policyTypes: ["Ingress", "Egress"] }),
      policy("instance", {
        podSelector: instances,
        policyTypes: ["Ingress", "Egress"],
        ingress: [
          {
            from: [
              {
                namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": "cnpg-system" } },
                podSelector: { matchLabels: { "app.kubernetes.io/name": "cloudnative-pg" } },
              },
            ],
            ports: [tcp(8000)],
          },
          { from: [{ podSelector: { matchLabels: { app: "lab-client" } } }], ports: [tcp(5432)] },
        ],
        egress: [
          { to: [{ ipBlock: { cidr: apiService + "/32" } }], ports: [tcp(443)] },
          { to: [{ ipBlock: { cidr: apiEndpoint + "/32" } }], ports: [tcp(6443)] },
        ],
      }),
      policy("app-to-db", {
        podSelector: { matchLabels: { app: "lab-client" } },
        policyTypes: ["Egress"],
        egress: [{ to: [{ podSelector: instances }], ports: [tcp(5432)] }],
      }),
    );
  items.push({
    apiVersion,
    kind: "Cluster",
    metadata,
    spec: {
      instances: 1,
      enableSuperuserAccess: false,
      imageName: image,
      storage: { storageClass: "lab-local", size: "1Gi" },
      resources: { requests: { cpu: "100m", memory: "256Mi" } },
      ...(postgis && {
        bootstrap: { initdb: { postInitApplicationSQL: ["CREATE EXTENSION IF NOT EXISTS postgis"] } },
      }),
      ...(pool && {
        managed: {
          roles: tenants.map((t) => ({
            name: "role_" + t,
            login: true,
            passwordSecret: { name: "role-" + t },
          })),
        },
        postgresql: {
          pg_hba: tenants.flatMap((t) => [
            "hostssl db_" + t + " role_" + t + " all scram-sha-256",
            "host all role_" + t + " all reject",
          ]),
        },
      }),
    },
  });
  if (pool)
    for (const t of tenants)
      items.push({
        apiVersion,
        kind: "Database",
        metadata: { namespace, name: "db-" + t },
        spec: { name: "db_" + t, owner: "role_" + t, cluster: { name } },
      });
  return { apiVersion: "v1", kind: "List", items };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  pins()
    .then((p) =>
      console.log(
        JSON.stringify(
          render(p, process.argv[2] as Placement, process.argv[3] ?? "", process.argv[4] ?? ""),
          null,
          2,
        ),
      ),
    )
    .catch(fail);
