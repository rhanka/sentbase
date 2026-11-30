import { renderBackupFixtures } from "@sentropic/sentbase-cloudnative/platform";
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
      ...renderBackupFixtures(
        {
          namespace,
          maxInstances: 1,
          maxStorage: "1Gi",
          requirePhysicalBackup: physical === "true",
          ...(physical === "true"
            ? { assignedStore: store, assignedBackupPrefix: prefix }
            : { recovery: { store, prefix } }),
        },
        {
          parameterName: "cnpg-lab-policy",
          credentialSecret: credential,
          endpointURL: "http://" + serviceIP + ":9000",
          pathStyle: true,
          ...(physical === "true" && { retentionPolicy: "7d" }),
        },
      ),
    );
  }
  return { apiVersion: "v1", kind: "List", items };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  pins()
    .then((p) => console.log(JSON.stringify(backupFixtures(p, process.argv[2] ?? ""), null, 2)))
    .catch(fail);
