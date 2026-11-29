import { dnsLabel } from "../contracts/request.js";
import { quantityBytes } from "../contracts/quantities.js";

export const pluginName = "barman-cloud.cloudnative-pg.io";
export interface NamespacePolicy {
  namespace: string;
  maxInstances: number;
  maxStorage: string;
  requirePhysicalBackup?: boolean;
  assignedStore?: string;
  assignedBackupPrefix?: string;
  // Read-only physical recovery in a scratch namespace without an archiver.
  recovery?: { store: string; prefix: string };
}
export function namespaceParameters(policy: NamespacePolicy) {
  const physical = policy.requirePhysicalBackup ?? true;
  if (
    !dnsLabel.test(policy.namespace) ||
    !Number.isSafeInteger(policy.maxInstances) ||
    policy.maxInstances < 1
  )
    throw new Error("Invalid namespace or instance cap");
  quantityBytes(policy.maxStorage);
  if (typeof physical !== "boolean" || (physical && policy.namespace.startsWith("pg-shared-")))
    throw new Error("Shared namespaces require logical-only backups");
  const data: Record<string, string> = {
    maxInstances: String(policy.maxInstances),
    maxStorage: policy.maxStorage,
    requirePhysicalBackup: String(physical),
  };
  if (policy.recovery && (physical || policy.namespace.startsWith("pg-shared-")))
    throw new Error("Recovery-only assignment requires a logical scratch namespace");
  if (physical || policy.recovery) {
    const store = policy.recovery?.store ?? policy.assignedStore;
    const prefix = policy.recovery?.prefix ?? policy.assignedBackupPrefix;
    if (!store || !dnsLabel.test(store) || !prefix || !/^s3:\/\/[a-z0-9.-]+\/[a-zA-Z0-9/_-]+$/.test(prefix))
      throw new Error("Physical backups require the assigned ObjectStore and S3 prefix");
    data.assignedStore = store;
    data.assignedBackupPrefix = prefix;
  }
  return data;
}

export function renderBackupFixtures(
  policy: NamespacePolicy,
  options: {
    parameterName: string;
    credentialSecret: string;
    endpointURL?: string;
    pathStyle?: boolean;
  },
) {
  const data = namespaceParameters(policy);
  if (
    !data.assignedStore ||
    !dnsLabel.test(options.parameterName) ||
    !dnsLabel.test(options.credentialSecret)
  )
    throw new Error("Expected an assigned backup store and named credential");
  if (options.endpointURL) {
    const endpoint = new URL(options.endpointURL);
    if (
      !["https:", "http:"].includes(endpoint.protocol) ||
      endpoint.username ||
      endpoint.password ||
      endpoint.search ||
      endpoint.hash
    )
      throw new Error("Expected a credential-free backup endpoint");
  }
  const namespace = policy.namespace;
  const selector = (key: string) => ({ name: options.credentialSecret, key });
  return [
    { apiVersion: "v1", kind: "ConfigMap", metadata: { name: options.parameterName, namespace }, data },
    {
      apiVersion: "barmancloud.cnpg.io/v1",
      kind: "ObjectStore",
      metadata: { name: data.assignedStore, namespace },
      spec: {
        configuration: {
          destinationPath: data.assignedBackupPrefix,
          ...(options.endpointURL && { endpointURL: options.endpointURL }),
          ...(options.pathStyle && { s3AddressingStyle: "path" }),
          s3Credentials: {
            accessKeyId: selector("accessKeyId"),
            secretAccessKey: selector("secretAccessKey"),
          },
          wal: { compression: "gzip" },
        },
      },
    },
  ];
}
