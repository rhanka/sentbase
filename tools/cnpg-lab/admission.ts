import {
  renderAdmission,
  renderCatalog,
  type CatalogDefinition,
} from "@sentropic/sentbase-cloudnative/platform";
import { pathToFileURL } from "node:url";
import { fail, pins, type Pins } from "./common.js";
import { sharedNamespace } from "./move-endpoints.js";

export const pluginName = "barman-cloud.cloudnative-pg.io";
export const actors = {
  gatekeeper: "system:serviceaccount:lab-control:gatekeeper",
  operator: "system:serviceaccount:cnpg-system:cnpg-manager",
  tenant: "system:serviceaccount:lab-control:tenant",
};
export const catalogName = "lab-standard";
export const admissionJobsNamespace = "lab-admission-jobs";
export const logicalPoolNamespaces = ["lab-pool", sharedNamespace] as const;

function definition(flavor: "standard" | "postgis"): CatalogDefinition {
  return {
    name: flavor === "standard" ? catalogName : "lab-postgis",
    flavor,
    images:
      flavor === "postgis"
        ? [{ major: 16, repository: "ghcr.io/cloudnative-pg/postgis", tag: "16-3.4" }]
        : [18].map((major) => ({
            major,
            repository: "ghcr.io/cloudnative-pg/postgresql",
            tag: major + "-standard-trixie",
          })),
  };
}
export function catalog(p: Pins, flavor: "standard" | "postgis" = "standard") {
  // The lab is the operator surface: it renders both families, including operator-only PostGIS.
  return renderCatalog(definition(flavor), p.images, "operator");
}
export function admission(p: Pins, stage: "warn" | "deny", operatorProbe?: string) {
  if (stage !== "warn" && stage !== "deny") throw new Error("Expected warn or deny");
  return renderAdmission({
    actors,
    stage,
    namePrefix: "cnpg-lab",
    images: p.images,
    catalogs: [definition("standard"), definition("postgis")],
    // Physical and recovery parameters match backupFixtures.
    namespaces: [
      {
        namespace: "lab-dedicated",
        maxInstances: 1,
        maxStorage: "1Gi",
        assignedStore: "tenant-a",
        assignedBackupPrefix: "s3://cnpg-lab/tenant-a",
        credentialSecret: "archive-auth",
      },
      ...logicalPoolNamespaces.map(namespace => ({
        namespace,
        maxInstances: 1,
        maxStorage: "1Gi",
        requirePhysicalBackup: false,
      })),
      {
        namespace: "lab-recovery",
        maxInstances: 1,
        maxStorage: "1Gi",
        requirePhysicalBackup: false,
        recovery: { store: "tenant-a", prefix: "s3://cnpg-lab/tenant-a" },
        credentialSecret: "restore-auth",
      },
    ],
    storageClasses: ["lab-local"],
    managedJobNamespaces: ["lab-dedicated", "lab-recovery", "lab-pool", "lab-moves", admissionJobsNamespace],
    ...(operatorProbe ? { jobImageProbe: { username: operatorProbe, namespace: admissionJobsNamespace } } : {}),
    imageScope: "lab",
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  pins()
    .then((p) => console.log(JSON.stringify(admission(p, process.argv[2] as "warn" | "deny"), null, 2)))
    .catch(fail);
