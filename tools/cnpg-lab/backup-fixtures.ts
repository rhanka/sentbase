import { isIPv4 } from "node:net";
import { pathToFileURL } from "node:url";
import { catalog } from "./admission.js";
import { fail, pins, type Pins } from "./common.js";

// Render the trusted namespace parameter and its ObjectStore together. CEL cannot read
// the referenced ObjectStore. Its write permissions belong to the platform administrator.
export function backupFixtures(p: Pins, serviceIP: string) {
  if (!isIPv4(serviceIP)) throw new Error("Expected the lab S3 Service IPv4 address");
  const store = "tenant-a";
  const prefix = "s3://cnpg-lab/" + store;
  const items: object[] = [catalog(p), catalog(p, "postgis")];
  for (const [namespace, credential, physical] of [
    ["lab-dedicated", "archive-auth", "true"],
    ["lab-recovery", "restore-auth", "false"],
  ] as const) {
    items.push(
      {
        apiVersion: "v1",
        kind: "ConfigMap",
        metadata: { name: "cnpg-lab-policy", namespace },
        data: {
          maxInstances: "1",
          maxStorage: "1Gi",
          requirePhysicalBackup: physical,
          assignedStore: store,
          assignedBackupPrefix: prefix,
        },
      },
      {
        apiVersion: "barmancloud.cnpg.io/v1",
        kind: "ObjectStore",
        metadata: { name: store, namespace },
        spec: {
          configuration: {
            destinationPath: prefix,
            endpointURL: "http://" + serviceIP + ":9000",
            s3AddressingStyle: "path",
            s3Credentials: {
              accessKeyId: { name: credential, key: "accessKeyId" },
              secretAccessKey: { name: credential, key: "secretAccessKey" },
            },
            wal: { compression: "gzip" },
          },
        },
      },
    );
  }
  return { apiVersion: "v1", kind: "List", items };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  pins()
    .then((p) => console.log(JSON.stringify(backupFixtures(p, process.argv[2] ?? ""), null, 2)))
    .catch(fail);
