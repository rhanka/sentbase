import { expect, it } from "vitest";
import {
  plan,
  renderClusterEgress,
  renderJobEgress,
  renderNetworkPolicy,
  renderWebhookIngress,
  type ClusterEgressConfig,
} from "@sentropic/sentbase-cloudnative/platform";
import { policy, quota, request } from "./fixtures.js";

const egress: ClusterEgressConfig = {
  apiService: "10.2.0.1",
  apiEndpoint: "10.3.0.1",
  apiPort: 8443,
  s3CIDR: "10.10.0.0/24",
  approvedS3CIDRs: ["10.10.0.0/24"],
};
function target() {
  return plan(request(), { ...policy(), egress }, quota()).target;
}

it("renders a pod-scoped cluster egress with DNS, API, replication and the assigned S3 endpoint only", () => {
  const policy = renderClusterEgress(target(), egress);
  expect(policy).toMatchObject({
    apiVersion: "networking.k8s.io/v1",
    kind: "NetworkPolicy",
    metadata: { name: expect.stringMatching(/^pg-db-/), namespace: "geo-preprod" },
    spec: { podSelector: { matchLabels: { "cnpg.io/cluster": expect.any(String) } }, policyTypes: ["Egress"] },
  });
  expect(policy.metadata.name.endsWith("-egress")).toBe(true);
  expect(policy.spec.podSelector).not.toEqual({});
  const dumped = JSON.stringify(policy);
  expect(dumped).not.toContain("0.0.0.0/0");
  const rules = policy.spec.egress as Record<string, unknown>[];
  expect(rules).toHaveLength(5);
  // DNS via kube-dns.
  expect(rules[0]).toMatchObject({
    to: [
      {
        namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": "kube-system" } },
        podSelector: { matchLabels: { "k8s-app": "kube-dns" } },
      },
    ],
    ports: [
      { protocol: "UDP", port: 53 },
      { protocol: "TCP", port: 53 },
    ],
  });
  expect(rules.slice(1, 3)).toEqual([
    { to: [{ ipBlock: { cidr: "10.2.0.1/32" } }], ports: [{ protocol: "TCP", port: 443 }] },
    { to: [{ ipBlock: { cidr: "10.3.0.1/32" } }], ports: [{ protocol: "TCP", port: 8443 }] },
  ]);
  // Intra-cluster replication.
  expect(rules[3]).toMatchObject({
    to: [{ podSelector: { matchLabels: { "cnpg.io/cluster": expect.any(String) } } }],
    ports: [{ protocol: "TCP", port: 5432 }, { protocol: "TCP", port: 8000 }],
  });
  // Assigned S3 endpoint only.
  expect(rules[4]).toMatchObject({
    to: [{ ipBlock: { cidr: "10.10.0.0/24" } }],
    ports: [{ protocol: "TCP", port: 443 }],
  });
});

it("refuses a valid S3 CIDR absent from the platform approval list", () => {
  expect(() => renderClusterEgress(target(), { ...egress, s3CIDR: "10.20.0.0/24" })).toThrow(/approved S3/i);
  expect(() => renderClusterEgress(target(), { ...egress, s3CIDR: "0.0.0.0/1" })).toThrow(/approved S3/i);
});

it("fails closed when S3 or API inputs are missing or open", () => {
  const t = target();
  for (const bad of [
    { ...egress, apiService: "" },
    { ...egress, apiService: "not-an-ip" },
    { ...egress, apiEndpoint: "" },
    { ...egress, apiEndpoint: "10.3.0.1/32" },
    { ...egress, s3CIDR: "" },
    { ...egress, s3CIDR: "0.0.0.0/0" },
    { ...egress, s3CIDR: "example.com" },
  ]) {
    expect(() => renderClusterEgress(t, bad)).toThrow();
  }
});

it("renders a pod-scoped job egress for move/dump jobs without a namespace-wide deny", () => {
  const t = target();
  const job = renderJobEgress({
    namespace: "geo-preprod",
    name: "move-dump-01",
    podSelector: { "sentbase.io/task": "move-dump-01" },
    sqlPeers: [
      { namespace: "geo-preprod", podSelector: { "cnpg.io/cluster": t.name } },
      { namespace: "pg-shared-nonprod", podSelector: { "cnpg.io/cluster": "nonprod-pool" } },
      { approvedLegacyIPv4: "192.0.2.5" },
    ],
    egress,
  });
  expect(job).toMatchObject({
    kind: "NetworkPolicy",
    metadata: { name: "move-dump-01-egress", namespace: "geo-preprod" },
    spec: { podSelector: { matchLabels: { "sentbase.io/task": "move-dump-01" } }, policyTypes: ["Egress"] },
  });
  const dumped = JSON.stringify(job.spec.egress);
  expect(dumped).toContain("10.10.0.0/24");
  expect(job.spec.egress.filter(rule => rule.ports.some(p => p.port === 5432))).toEqual([{
    to: [
      { namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": "geo-preprod" } },
        podSelector: { matchLabels: { "cnpg.io/cluster": t.name } } },
      { namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": "pg-shared-nonprod" } },
        podSelector: { matchLabels: { "cnpg.io/cluster": "nonprod-pool" } } },
      { ipBlock: { cidr: "192.0.2.5/32" } },
    ],
    ports: [{ protocol: "TCP", port: 5432 }],
  }]);
  expect(dumped).not.toContain("0.0.0.0/0");
  expect(job.spec.egress.slice(2, 4)).toEqual([
    { to: [{ ipBlock: { cidr: "10.2.0.1/32" } }], ports: [{ protocol: "TCP", port: 443 }] },
    { to: [{ ipBlock: { cidr: "10.3.0.1/32" } }], ports: [{ protocol: "TCP", port: 8443 }] },
  ]);
  expect(() =>
    renderJobEgress({ namespace: "geo-preprod", name: "x", podSelector: {}, sqlPeers: [], egress }),
  ).toThrow(/podSelector/);
});

it("includes the required cluster egress before provisioning", () => {
  const result = plan(request(), { ...policy(), egress }, quota());
  const kinds = result.changes.map((c) => [c.object.kind, c.object.metadata.name]);
  expect(kinds[0]).toEqual(["NetworkPolicy", expect.stringMatching(/-ingress$/)]);
  expect(kinds[1]).toEqual(["NetworkPolicy", expect.stringMatching(/-egress$/)]);
  expect(kinds[2]?.[0]).toBe("Cluster");
});

it("refuses a managed target when the entire egress block is omitted", () => {
  const { egress: _omitted, ...withoutEgress } = policy();
  expect(() => plan(request(), withoutEgress as ReturnType<typeof policy>, quota())).toThrow(/egress inputs/i);
});

it("never renders a namespace-wide Egress deny in tenant namespaces", () => {
  const result = plan(request(), { ...policy(), egress }, quota());
  for (const change of result.changes) {
    if (change.object.kind !== "NetworkPolicy") continue;
    const spec = change.object.spec as { podSelector: unknown; policyTypes: string[] };
    if (spec.policyTypes.includes("Egress")) expect(spec.podSelector).not.toEqual({});
  }
  expect(renderNetworkPolicy(target()).spec.policyTypes).toEqual(["Ingress"]);
});

it("renders webhook ingress from the konnectivity agent by namespace and pod selectors, never by IP", () => {
  const ingress = renderWebhookIngress({
    konnectivityPodSelector: { "app.kubernetes.io/name": "ovhcloud-konnectivity-agent" },
  });
  expect(ingress).toMatchObject({
    apiVersion: "networking.k8s.io/v1",
    kind: "NetworkPolicy",
    metadata: { name: "cnpg-webhook-ingress", namespace: "cnpg-system" },
    spec: {
      podSelector: { matchLabels: { "app.kubernetes.io/name": "cloudnative-pg" } },
      policyTypes: ["Ingress"],
      ingress: [
        {
          from: [
            {
              namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": "kube-system" } },
              podSelector: { matchLabels: { "app.kubernetes.io/name": "ovhcloud-konnectivity-agent" } },
            },
          ],
          ports: [{ protocol: "TCP", port: 9443 }],
        },
      ],
    },
  });
  expect(JSON.stringify(ingress)).not.toMatch(/\d+\.\d+\.\d+\.\d+/);
  expect(() => renderWebhookIngress({ konnectivityPodSelector: {} })).toThrow(/podSelector/);
});
