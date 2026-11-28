import { pathToFileURL } from "node:url";
import { fail, pins, type Pins } from "./common.js";
import { imageRef } from "./render.js";

const group = "postgresql.cnpg.io";
const apiVersion = "admissionregistration.k8s.io/v1";
export const pluginName = "barman-cloud.cloudnative-pg.io";
export const actors = {
  gatekeeper: "system:serviceaccount:lab-control:gatekeeper",
  operator: "system:serviceaccount:cnpg-system:cnpg-manager",
  tenant: "system:serviceaccount:lab-control:tenant",
};
export const catalogName = "lab-standard";

export function catalog(p: Pins, flavor: "standard" | "postgis" = "standard") {
  const images =
    flavor === "postgis"
      ? [{ major: 16, image: imageRef(p, "ghcr.io/cloudnative-pg/postgis", "16-3.4") }]
      : [16, 17].map((major) => ({
          major,
          image: imageRef(p, "ghcr.io/cloudnative-pg/postgresql", major + "-standard-bookworm"),
        }));
  return {
    apiVersion: group + "/v1",
    kind: "ClusterImageCatalog",
    metadata: { name: flavor === "standard" ? catalogName : "lab-postgis" },
    spec: { images },
  };
}

export function admission(p: Pins, stage: "warn" | "deny") {
  if (!["warn", "deny"].includes(stage)) throw new Error("Expected warn or deny");
  const actions = stage === "warn" ? ["Warn", "Audit"] : ["Deny", "Audit"];
  const rules = (resources: string[], operations: string[]) => ({
    resourceRules: [{ apiGroups: [group], apiVersions: ["*"], resources, operations }],
  });
  const policy = (name: string, spec: object, parameter = false) => [
    {
      apiVersion,
      kind: "ValidatingAdmissionPolicy",
      metadata: { name },
      spec: { failurePolicy: "Fail", ...spec },
    },
    {
      apiVersion,
      kind: "ValidatingAdmissionPolicyBinding",
      metadata: { name },
      spec: {
        policyName: name,
        validationActions: actions,
        ...(parameter && { paramRef: { name: "cnpg-lab-policy", parameterNotFoundAction: "Deny" } }),
      },
    },
  ];
  const check = (expression: string, message: string) => ({ expression, message });
  const catalogs = [catalog(p), catalog(p, "postgis")];
  const catalogRules = catalogs.map(({ metadata, spec }) => {
    const entries = spec.images.map(
      (i) => "(i.major == " + i.major + " && i.image == " + JSON.stringify(i.image) + ")",
    );
    return (
      "(object.metadata.name == '" +
      metadata.name +
      "' && object.spec.images.all(i, " +
      entries.join(" || ") +
      "))"
    );
  });
  const refRules = catalogs.map(
    ({ metadata, spec }) =>
      "(variables.s.imageCatalogRef.name == '" +
      metadata.name +
      "' && variables.s.imageCatalogRef.major in " +
      JSON.stringify(spec.images.map((i) => i.major)) +
      ")",
  );
  const writer = policy("cnpg-lab-writer", {
    // Main resources only. CNPG instances report via separately RBAC-controlled status subresources.
    matchConstraints: rules(["*"], ["CREATE", "UPDATE", "DELETE"]),
    validations: [
      check(
        "request.userInfo.username in " + JSON.stringify([actors.gatekeeper, actors.operator]),
        "CNPG writer identity required",
      ),
      check(
        "request.operation == 'DELETE' || request.resource.resource != 'imagecatalogs'",
        "Namespaced catalogs are disabled",
      ),
      check(
        "request.operation == 'DELETE' || request.resource.resource != 'clusterimagecatalogs' || " +
          "(object.spec.images.size() > 0 && (" +
          catalogRules.join(" || ") +
          "))",
        "Catalog entries require approved major and digest",
      ),
    ],
  });
  const shape = policy(
    "cnpg-lab-shape",
    {
      matchConstraints: rules(["clusters"], ["CREATE", "UPDATE"]),
      paramKind: { apiVersion: "v1", kind: "ConfigMap" },
      variables: [
        { name: "s", expression: "object.spec" },
        {
          name: "physical",
          expression:
            "!('requirePhysicalBackup' in params.data) || params.data.requirePhysicalBackup == 'true'",
        },
        {
          name: "archivers",
          expression:
            "has(variables.s.plugins) ? variables.s.plugins.filter(p, has(p.isWALArchiver) && p.isWALArchiver) : []",
        },
      ],
      validations: [
        check(
          "!('requirePhysicalBackup' in params.data) || params.data.requirePhysicalBackup in ['true','false']",
          "Invalid backup mode",
        ),
        check("variables.s.instances <= int(params.data.maxInstances)", "Instance cap exceeded"),
        check(
          "quantity(variables.s.storage.size).compareTo(quantity(params.data.maxStorage)) <= 0 && !has(variables.s.walStorage) && !has(variables.s.tablespaces) && !has(variables.s.storage.pvcTemplate)",
          "Storage outside lab cap",
        ),
        check(
          "has(variables.s.resources.requests) && ['cpu','memory'].all(k, k in variables.s.resources.requests && quantity(variables.s.resources.requests[k]).isGreaterThan(quantity('0')))",
          "Positive CPU and memory requests required",
        ),
        check(
          "has(variables.s.enableSuperuserAccess) && !variables.s.enableSuperuserAccess",
          "Superuser access must be disabled",
        ),
        check(
          "has(object.metadata.labels) && 'opendb.io/request' in object.metadata.labels && object.metadata.labels['opendb.io/request'] != ''",
          "Request label required",
        ),
        check(
          "!has(variables.s.imageName) && has(variables.s.imageCatalogRef) && variables.s.imageCatalogRef.apiGroup == '" +
            group +
            "' && variables.s.imageCatalogRef.kind == 'ClusterImageCatalog' && (" +
            refRules.join(" || ") +
            ")",
          "Use the admitted cluster image catalog",
        ),
        // The plugin refers to a platform-owned, namespaced ObjectStore. Only the platform
        // can change its destinationPath. Limit the selector and forbid serverName overrides.
        check(
          "!has(variables.s.plugins) || variables.s.plugins.all(p, p.name == '" +
            pluginName +
            "' && has(p.isWALArchiver) && p.isWALArchiver && p.parameters.size() == 1 && p.parameters.barmanObjectName == params.data.assignedStore)",
          "Unexpected archive plugin or ObjectStore",
        ),
        check(
          "variables.physical ? ((has(variables.s.backup) && has(variables.s.backup.barmanObjectStore) && variables.s.backup.barmanObjectStore.destinationPath == params.data.assignedBackupPrefix && variables.archivers.size() == 0) || (!has(variables.s.backup) && variables.archivers.size() == 1)) : (!has(variables.s.backup) && variables.archivers.size() == 0)",
          "Namespace backup mode or assigned prefix mismatch",
        ),
      ],
    },
    true,
  );
  return { apiVersion: "v1", kind: "List", items: [...writer, ...shape] };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  pins()
    .then((p) => console.log(JSON.stringify(admission(p, process.argv[2] as "warn" | "deny"), null, 2)))
    .catch(fail);
