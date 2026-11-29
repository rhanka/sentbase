import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";
import { parseDocument } from "yaml";

export interface KubeTarget {
  kubeconfig: string;
  context: string;
  expectedServerFingerprint: string;
}
export function guardKubectlCommand(args: readonly string[]) {
  for (const arg of args) {
    if (arg === "--") break; // The remaining argv belongs to the remote process.
    if (
      arg.startsWith("--as") ||
      /^--(?:proxy-url|server|kubeconfig|context|token|cluster|user|username|password|client-certificate|client-key|certificate-authority|tls-server-name|insecure-skip-tls-verify)(?:=|$)/.test(
        arg,
      ) ||
      /^-[AaiqtwhRfps]*s/.test(arg)
    )
      throw new Error("Kubectl connection override refused");
  }
}
function record(input: unknown): input is Record<string, unknown> {
  return !!input && typeof input === "object" && !Array.isArray(input);
}
function singleton(input: unknown): Record<string, unknown> {
  if (!Array.isArray(input) || input.length !== 1 || !record(input[0]))
    throw new Error("Expected a single scoped kube identity");
  return input[0];
}
// The caller supplies the contents of the explicit path. The fingerprint is SHA-256 of the exact server URL.
export function guardKubeTarget(target: KubeTarget, kubeconfigContents: string) {
  if (
    !target.kubeconfig ||
    !isAbsolute(target.kubeconfig) ||
    /[:\r\n\0]/.test(target.kubeconfig) ||
    !target.context?.trim() ||
    !/^[0-9a-f]{64}$/.test(target.expectedServerFingerprint)
  )
    throw new Error("Explicit kubeconfig path, context and API server fingerprint required");
  let config: unknown;
  try {
    const document = parseDocument(kubeconfigContents, { logLevel: "silent", prettyErrors: false });
    if (document.errors.length || document.warnings.length) throw new Error();
    config = document.toJS();
  } catch {
    throw new Error("Invalid kubeconfig YAML");
  }
  if (
    !record(config) ||
    config.kind !== "Config" ||
    config.apiVersion !== "v1" ||
    config["current-context"] !== target.context
  )
    throw new Error("Kube context mismatch");
  const selected = singleton(config.contexts),
    cluster = singleton(config.clusters),
    user = singleton(config.users);
  if (
    selected.name !== target.context ||
    !record(selected.context) ||
    typeof cluster.name !== "string" ||
    !cluster.name ||
    selected.context.cluster !== cluster.name ||
    typeof user.name !== "string" ||
    !user.name ||
    selected.context.user !== user.name
  )
    throw new Error("Kube identity mismatch");
  if (
    !record(cluster.cluster) ||
    Object.keys(cluster.cluster).some((k) => !["server", "certificate-authority-data"].includes(k)) ||
    !record(user.user) ||
    Object.keys(user.user).some((k) => !["client-certificate-data", "client-key-data", "token"].includes(k))
  )
    throw new Error("Expected a self-contained kubeconfig without transport overrides");
  const server = cluster.cluster.server;
  let url: URL;
  try {
    if (typeof server !== "string") throw new Error();
    url = new URL(server);
  } catch {
    throw new Error("Invalid API server URL");
  }
  if (
    url.protocol !== "https:" ||
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    createHash("sha256").update(server).digest("hex") !== target.expectedServerFingerprint
  )
    throw new Error("API server fingerprint or HTTPS endpoint mismatch");
  return {
    kubeconfig: target.kubeconfig,
    context: target.context,
    serverFingerprint: target.expectedServerFingerprint,
  };
}
