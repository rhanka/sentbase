import { digest, isDigest } from "../contracts/outcome.js";
import { dnsLabel } from "../contracts/request.js";
import { approvedJobDigests, renderCatalog, type CatalogDefinition, type ImagePin } from "./catalog.js";
import { namespaceParameters, pluginName, type NamespacePolicy } from "./backup.js";
import { retainStorageClasses } from "./storage.js";

const group = "postgresql.cnpg.io";
const apiVersion = "admissionregistration.k8s.io/v1";
export interface AdmissionConfig {
  // The existing platform installer may bootstrap named parameters and stores after admission is enabled.
  actors: { gatekeeper: string; operator: string; installer?: string };
  images: readonly ImagePin[];
  catalogs: readonly CatalogDefinition[];
  namespaces: readonly NamespacePolicy[];
  // poc-ca Retain allow-list enforced on every Cluster storageClass.
  storageClasses?: readonly string[];
  managedJobNamespaces?: readonly string[];
  jobImageProbe?: { username: string; namespace: string };
  imageScope?: "lab";
  stage?: "warn" | "deny";
  namePrefix?: string;
}
export function renderAdmission(config: AdmissionConfig) {
  const { actors, stage = "deny", namePrefix: prefix = "sentbase-cnpg" } = config;
  if (
    !actors.gatekeeper.trim() ||
    !actors.operator.trim() ||
    (actors.installer !== undefined && (!actors.installer.trim() || [actors.gatekeeper, actors.operator].includes(actors.installer))) ||
    !dnsLabel.test(prefix) ||
    !config.catalogs.length ||
    new Set(config.catalogs.map((c) => c.name)).size !== config.catalogs.length ||
    new Set(config.namespaces.map((p) => p.namespace)).size !== config.namespaces.length
  )
    throw new Error("Expected writer identities, distinct catalogs and namespace policies");
  if (!["warn", "deny"].includes(stage)) throw new Error("Expected warn or deny");
  const actions = stage === "warn" ? ["Warn", "Audit"] : ["Deny", "Audit"];
  const mutations = ["CREATE", "UPDATE", "DELETE"];
  const writes = ["CREATE", "UPDATE"];
  const rule = (apiGroup: string, resources: string[], operations = writes) => ({
    apiGroups: [apiGroup],
    apiVersions: ["*"],
    resources,
    operations,
  });
  const paramKind = { apiVersion: "v1", kind: "ConfigMap" };
  const storeGroup = "barmancloud.cnpg.io";
  const parameterName = prefix + "-policy";
  const assignedParameter = "(has(object.metadata.name) && object.metadata.name == " + JSON.stringify(parameterName) + ")";
  const installerIdentity = actors.installer && "request.userInfo.username == " + JSON.stringify(actors.installer);
  const parameters = config.namespaces.map(policy => ({
    apiVersion: "v1",
    kind: "ConfigMap" as const,
    metadata: { name: parameterName, namespace: policy.namespace },
    data: namespaceParameters(policy),
  }));
  const assignedStoreDeletes = parameters.filter(parameter => parameter.data.assignedStore)
    .map(({ metadata, data }) => "(request.namespace == " + JSON.stringify(metadata.namespace) +
      " && oldObject.metadata.name == " + JSON.stringify(data.assignedStore) + ")");
  const assignedDelete = "(request.resource.resource == 'configmaps' ? oldObject.metadata.name == " +
    JSON.stringify(parameterName) + " : (" + (assignedStoreDeletes.join(" || ") || "false") + "))";
  type NamedExpression = { name: string; expression: string };
  const policy = (
    name: string,
    spec: {
      matchConstraints: {
        resourceRules: ReturnType<typeof rule>[];
        namespaceSelector?: { matchExpressions: { key: string; operator: string; values: string[] }[] };
      };
      matchConditions?: NamedExpression[];
      variables?: NamedExpression[];
      paramKind?: typeof paramKind;
      validations: { expression: string; message: string }[];
    },
    parameterRules?: ReturnType<typeof rule>[],
  ) => [
    {
      apiVersion,
      kind: "ValidatingAdmissionPolicy" as const,
      metadata: { name },
      spec: { failurePolicy: "Fail", ...spec },
    },
    {
      apiVersion,
      kind: "ValidatingAdmissionPolicyBinding" as const,
      metadata: { name },
      spec: {
        policyName: name,
        validationActions: actions,
        ...(parameterRules && {
          matchResources: { resourceRules: parameterRules },
          paramRef: { name: parameterName, parameterNotFoundAction: "Deny" },
        }),
        ...(spec.matchConstraints.namespaceSelector && { matchResources: spec.matchConstraints }),
      },
    },
  ];
  const check = (expression: string, message: string) => ({ expression, message });
  // Admission renders the platform's own catalogs, so it sees every family the operator admits,
  // including the operator-only PostGIS operand (EX-20261208-03); tenants never get this far.
  const catalogs = config.catalogs.map((c) => renderCatalog(c, config.images, "operator"));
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
  const jobNames = [...new Set([...config.namespaces.map(n => n.namespace), ...(config.managedJobNamespaces ?? [])])].sort();
  if (!jobNames.length || !jobNames.every(n => dnsLabel.test(n)))
    throw new Error("Expected named managed job namespaces");
  if (jobNames.some(n => n.startsWith("pg-shared-")) &&
      !config.managedJobNamespaces?.some(n => !n.startsWith("pg-shared-")))
    throw new Error("Shared pools require explicit consuming tenant job namespaces");
  const dbNamespaces = [...new Set(config.namespaces.map((p) => p.namespace))].sort();
  if (!dbNamespaces.length || !dbNamespaces.every((n) => dnsLabel.test(n)))
    throw new Error("Expected managed database namespaces");
  const allowedStorage = config.storageClasses ?? retainStorageClasses;
  if (
    !allowedStorage.length ||
    !allowedStorage.every(
      (c) => typeof c === "string" && /^[a-z0-9](?:[a-z0-9-.]{0,61}[a-z0-9])?$/.test(c),
    )
  )
    throw new Error("Expected approved storage classes");
  // Writer and shape stay scoped to managed database namespaces: a CEL error must
  // never be able to block kube-system or any unmanaged namespace.
  const dbSelector = {
    namespaceSelector: {
      matchExpressions: [{ key: "kubernetes.io/metadata.name", operator: "In", values: dbNamespaces }],
    },
  };
  const writer = policy(prefix + "-writer", {
    // Main resources only. CNPG instances report via separately RBAC-controlled status subresources.
    matchConstraints: {
      ...dbSelector,
      resourceRules: [
        rule(group, ["*"], mutations),
        rule("", ["configmaps"], mutations),
        rule(storeGroup, ["objectstores"], mutations),
      ],
    },
    matchConditions: [
      {
        name: "cnpg-or-policy-parameter",
        expression:
          "request.resource.resource != 'configmaps' || (request.operation == 'DELETE' ? oldObject.metadata.name == " +
          JSON.stringify(parameterName) + " : " + assignedParameter + ")" +
          (installerIdentity ? " || (request.operation == 'CREATE' && " + installerIdentity + ")" : ""),
      },
    ],
    validations: [
      check(
        "request.resource.group == '" + group + "' ? request.userInfo.username in " +
          JSON.stringify([actors.gatekeeper, actors.operator]) +
          " : ((request.operation == 'UPDATE' && request.userInfo.username == " +
          JSON.stringify(actors.gatekeeper) + ")" +
          (installerIdentity ? " || (" + installerIdentity +
            " && ((request.operation == 'CREATE' && (request.resource.resource != 'configmaps' || " + assignedParameter +
            ")) || (request.operation == 'DELETE' && " + assignedDelete + ")))" : "") + ")",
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
  const assigned = "'assignedBackupPrefix' in params.data && 'assignedStore' in params.data";
  const destination = (config: string) =>
    "(" +
    assigned +
    " && " +
    config +
    ".destinationPath == params.data.assignedBackupPrefix && !has(" +
    config +
    ".serverName))";
  const pluginStore = (p: string, sourceName?: string) =>
    "(" +
    assigned +
    " && " +
    p +
    ".name == '" +
    pluginName +
    "' && has(" +
    p +
    ".parameters) && (" +
    p +
    ".parameters.size() == 1" +
    (sourceName
      ? " || (" +
        p +
        ".parameters.size() == 2 && has(" +
        p +
        ".parameters.serverName) && " +
        p +
        ".parameters.serverName == " +
        sourceName +
        " && " +
        p +
        ".parameters.serverName.matches('^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$'))"
      : "") +
    ") && has(" +
    p +
    ".parameters.barmanObjectName) && " +
    p +
    ".parameters.barmanObjectName == params.data.assignedStore)";
  const clusterChecks = [
    check(
      "!('requirePhysicalBackup' in params.data) || params.data.requirePhysicalBackup in ['true','false']",
      "Invalid backup mode",
    ),
    check("variables.s.instances <= int(params.data.maxInstances)", "Instance cap exceeded"),
    check(
      "quantity(variables.s.storage.size).compareTo(quantity(params.data.maxStorage)) <= 0 && !has(variables.s.walStorage) && !has(variables.s.tablespaces) && !has(variables.s.storage.pvcTemplate)",
      "Storage outside namespace cap",
    ),
    check(
      "has(variables.s.storage) && has(variables.s.storage.storageClass) && variables.s.storage.storageClass in " +
        JSON.stringify(allowedStorage),
      "Storage class must be an approved Retain class",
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
      "has(object.metadata.labels) && 'sentbase.io/request' in object.metadata.labels && object.metadata.labels['sentbase.io/request'] != ''",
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
      "!has(variables.s.plugins) || variables.s.plugins.all(p, has(p.isWALArchiver) && p.isWALArchiver && " +
        pluginStore("p") +
        ")",
      "Unexpected archive plugin or ObjectStore",
    ),
    check(
      "variables.physical ? ((has(variables.s.backup) && has(variables.s.backup.barmanObjectStore) && " +
        destination("variables.s.backup.barmanObjectStore") +
        " && variables.archivers.size() == 0) || ((!has(variables.s.backup) || (has(variables.s.backup.retentionPolicy) && !has(variables.s.backup.barmanObjectStore) && !has(variables.s.backup.volumeSnapshot))) && variables.archivers.size() == 1)) : (!has(variables.s.backup) && variables.archivers.size() == 0)",
      "Namespace backup mode or assigned prefix mismatch",
    ),
    check(
      "!has(variables.s.externalClusters) || variables.s.externalClusters.all(e, !has(e.connectionParameters) && " +
        "((has(e.barmanObjectStore) && !has(e.plugin) && " +
        destination("e.barmanObjectStore") +
        ") || " +
        "(has(e.plugin) && !has(e.barmanObjectStore) && " +
        pluginStore("e.plugin", "e.name") +
        ")))",
      "External clusters require an assigned archive source",
    ),
    check(
      "!has(variables.s.bootstrap) || !has(variables.s.bootstrap.recovery) || " +
        "(has(variables.s.bootstrap.recovery.source) && !has(variables.s.bootstrap.recovery.backup) && " +
        "!has(variables.s.bootstrap.recovery.volumeSnapshots) && has(variables.s.externalClusters) && " +
        "variables.s.externalClusters.exists(e, e.name == variables.s.bootstrap.recovery.source))",
      "Recovery requires a named, validated external archive",
    ),
  ];
  const databaseRules = [rule(group, ["clusters", "backups", "scheduledbackups"]), rule(storeGroup, ["objectstores"])];
  const jobRules = [rule("batch", ["jobs", "cronjobs"])];
  const shape = policy(
    prefix + "-shape",
    {
      matchConstraints: { ...dbSelector, resourceRules: databaseRules },
      paramKind,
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
        ...clusterChecks.map(({ expression, message }) =>
          check("request.resource.resource != 'clusters' || (" + expression + ")", message),
        ),
        check(
          "request.resource.resource != 'objectstores' || (has(object.spec.configuration) && " +
            destination("object.spec.configuration") +
            " && object.metadata.name == params.data.assignedStore)",
          "ObjectStore requires the assigned name and destination",
        ),
        check(
          "!(request.resource.resource in ['backups','scheduledbackups']) || (variables.physical && " +
            assigned + " && has(variables.s.cluster.name) && variables.s.cluster.name != '' && " +
            "(((!has(variables.s.method) || variables.s.method == 'barmanObjectStore') && !has(variables.s.pluginConfiguration)) || " +
            "(variables.s.method == 'plugin' && has(variables.s.pluginConfiguration) && variables.s.pluginConfiguration.name == '" +
            pluginName + "' && (!has(variables.s.pluginConfiguration.parameters) || variables.s.pluginConfiguration.parameters.size() == 0))))",
          "Physical backups require the assigned cluster archive backend",
        ),
      ],
    },
    databaseRules,
  );
  const names = jobNames;
  const probe = config.jobImageProbe;
  if (probe && (config.imageScope !== "lab" || !probe.username.trim() || !names.includes(probe.namespace)))
    throw new Error("Expected a Job image probe in a managed lab namespace");
  const digests = approvedJobDigests(config.images, config.imageScope ?? "platform");
  const operatorDigests = approvedJobDigests(config.images, config.imageScope ?? "platform", "operator")
    .filter(d => !digests.includes(d));
  const endsIn = (list: string[]) => JSON.stringify(list) + ".exists(d, c.image.endsWith('@' + d))";
  const operatorJob = "(request.userInfo.username == " + JSON.stringify(actors.operator) +
    (probe ? " || (request.dryRun == true && request.namespace == " + JSON.stringify(probe.namespace) +
      " && request.userInfo.username == " + JSON.stringify(probe.username) + ")" : "") + ")";
  const pinned = "has(c.image) && c.image.matches('^[^@[:space:]]+@sha256:[a-f0-9]{64}$') && " +
    "(" + endsIn(digests) + " || (" + operatorJob + " && " + endsIn(operatorDigests) + "))";
  const jobs = policy(prefix + "-job-images", {
    matchConstraints: {
      resourceRules: jobRules,
      namespaceSelector: { matchExpressions: [{ key: "kubernetes.io/metadata.name", operator: "In", values: names }] },
    },
    variables: [{
      name: "pod",
      expression: "request.resource.resource == 'cronjobs' ? object.spec.jobTemplate.spec.template.spec : object.spec.template.spec",
    }],
    validations: [check(
      "has(variables.pod.containers) && variables.pod.containers.size() > 0 && variables.pod.containers.all(c, " +
      pinned + ") && (!has(variables.pod.initContainers) || variables.pod.initContainers.all(c, " + pinned + "))",
      "Every container and init container requires an approved image digest",
    )],
  });
  const physicalPrefixes = config.namespaces
    .filter((p) => !p.recovery && (p.requirePhysicalBackup ?? true))
    .map((p) => p.assignedBackupPrefix!);
  for (let i = 0; i < physicalPrefixes.length; i++) {
    const a = physicalPrefixes[i]!;
    for (let j = i + 1; j < physicalPrefixes.length; j++) {
      const b = physicalPrefixes[j]!;
      if (a === b || a.startsWith(b + "/") || b.startsWith(a + "/")) {
        throw new Error("Non-recovery physical namespaces require disjoint assignedBackupPrefix values");
      }
    }
  }
  return { apiVersion: "v1", kind: "List", items: [...writer, ...shape, ...jobs, ...parameters] };
}

// Teardown admission fence: deny every pod-producing create in the retiring namespace and every
// pod relabel into the retiring selector for the lifetime of one approved teardown. The fence is
// keyed to the retiring cluster, so a replanning after an interrupted run removes the fence its
// predecessor left behind, and no two concurrent teardowns of one cluster share a fence.
export function teardownFenceName(retiring: { namespace: string; name: string }) {
  if (!dnsLabel.test(retiring.namespace) || !dnsLabel.test(retiring.name))
    throw new Error("Expected the retiring cluster identity");
  return "sentbase-teardown-fence-" + digest(retiring).slice(0, 39);
}
export function renderTeardownFence(retiring: { namespace: string; name: string }, planDigest: string) {
  const { namespace } = retiring;
  if (!dnsLabel.test(namespace)) throw new Error("Expected a DNS-label teardown namespace");
  if (!isDigest(planDigest)) throw new Error("Expected the approved teardown plan digest");
  const name = teardownFenceName(retiring);
  const creates = (apiGroup: string, resources: string[]) => ({
    apiGroups: [apiGroup], apiVersions: ["*"], resources, operations: ["CREATE" as const],
  });
  const updates = (apiGroup: string, resources: string[]) => ({
    apiGroups: [apiGroup], apiVersions: ["*"], resources, operations: ["CREATE" as const, "UPDATE" as const],
  });
  // The labels and the recorded plan let the host find a fence left by any earlier plan.
  const metadata = {
    name,
    labels: { "sentbase.io/teardown-namespace": namespace, "sentbase.io/teardown-cluster": retiring.name },
    annotations: { "sentbase.io/teardown-plan": planDigest },
  };
  return { apiVersion: "v1", kind: "List" as const, items: [
    {
      apiVersion,
      kind: "ValidatingAdmissionPolicy" as const,
      metadata,
      spec: {
        failurePolicy: "Fail",
        matchConstraints: {
          namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": namespace } },
          resourceRules: [
            creates("", ["replicationcontrollers"]),
            // Pod UPDATE covers relabeling an existing pod into the retiring selector; REST
            // PATCH is admitted as UPDATE. The request and object are never null for it.
            updates("", ["pods", "pods/status"]),
            creates("batch", ["jobs", "cronjobs"]),
            creates("apps", ["deployments", "statefulsets", "replicasets", "daemonsets"]),
            creates(group, ["clusters"]),
          ],
        },
        validations: [
          { expression: "false", message: "Workload admission is frozen during teardown" },
          {
            // Status, finalizer and sibling-cluster updates keep the labels and stay admitted.
            expression:
              "request.operation != 'CREATE' && has(object.metadata.labels) == has(oldObject.metadata.labels) && (!has(object.metadata.labels) || object.metadata.labels == oldObject.metadata.labels)",
            message: "Pod labels are frozen during teardown",
          },
        ],
      },
    },
    {
      apiVersion,
      kind: "ValidatingAdmissionPolicyBinding" as const,
      metadata,
      spec: { policyName: name, validationActions: ["Deny", "Audit"] },
    },
  ] } as const;
}
