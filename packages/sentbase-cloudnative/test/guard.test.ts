import { createHash } from "node:crypto";
import { expect, it } from "vitest";
import { guardKubeTarget } from "@sentropic/sentbase-cloudnative/platform";

const server = "https://db-api.example.test:6443";
const target = {
  kubeconfig: "/scoped/governed.yaml",
  context: "stage",
  expectedServerFingerprint: createHash("sha256").update(server).digest("hex"),
};
const document = () => ({
  kind: "Config",
  apiVersion: "v1",
  "current-context": "stage",
  contexts: [{ name: "stage", context: { cluster: "primary", user: "identity" } }],
  clusters: [{ name: "primary", cluster: { server, "certificate-authority-data": "fixture" } }],
  users: [
    {
      name: "identity",
      user: { "client-certificate-data": "fixture", "client-key-data": "CREDENTIAL_CANARY" },
    },
  ],
});
it("checks the exact configured endpoint without returning kube credentials", () => {
  expect(guardKubeTarget(target, JSON.stringify(document()))).toEqual({
    kubeconfig: target.kubeconfig,
    context: target.context,
    serverFingerprint: target.expectedServerFingerprint,
  });
});
it.each([
  { kubeconfig: "" },
  { kubeconfig: "relative" },
  { kubeconfig: "/one:/two" },
  { context: "" },
  { context: "another" },
  { expectedServerFingerprint: "" },
  { expectedServerFingerprint: "a".repeat(64) },
])("refuses a missing or incorrect explicit target %j", (change) => {
  expect(() => guardKubeTarget({ ...target, ...change }, JSON.stringify(document()))).toThrow();
});
it("refuses ambiguous contexts, redirected transports, alternate auth and a different API", () => {
  const d = document();
  const user = (fields: object) => [{ name: "identity", user: fields }];
  const cluster = (fields: object) => [{ name: "primary", cluster: { server, ...fields } }];
  for (const document of [
    { ...d, "current-context": "foreign" },
    { ...d, contexts: [...d.contexts, ...d.contexts] },
    { ...d, clusters: [] },
    { ...d, contexts: [{ name: "stage", context: { cluster: "other", user: "identity" } }] },
    { ...d, users: [{ name: "wrong-user", user: {} }] },
    { ...d, clusters: cluster({ server: server + "/other" }) },
    { ...d, clusters: cluster({ "proxy-url": "https://proxy.test" }) },
    { ...d, clusters: cluster({ "insecure-skip-tls-verify": true }) },
    { ...d, clusters: cluster({ "certificate-authority": "/external" }) },
    { ...d, users: user({ exec: { command: "example" } }) },
    { ...d, users: user({ tokenFile: "/external" }) },
  ])
    expect(() => guardKubeTarget(target, JSON.stringify(document))).toThrow();
  expect(() => guardKubeTarget(target, "{invalid: [")).toThrow("Invalid kubeconfig YAML");
  const truncated = JSON.stringify(d).slice(0, -1);
  expect(() => guardKubeTarget(target, truncated)).toThrow("Invalid kubeconfig YAML");
});
it.each(["http://api.example.test", "https://user:CREDENTIAL_CANARY@api.example.test"])(
  "requires HTTPS without URL credentials even for a matching fingerprint",
  (url) => {
    const d = document();
    d.clusters[0]!.cluster.server = url;
    expect(() =>
      guardKubeTarget(
        { ...target, expectedServerFingerprint: createHash("sha256").update(url).digest("hex") },
        JSON.stringify(d),
      ),
    ).toThrow("API server fingerprint or HTTPS endpoint mismatch");
  },
);
