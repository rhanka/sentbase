import { readFile } from "node:fs/promises";
import { expect, it, vi } from "vitest";
import { evaluate } from "../../packages/sentbase-cloudnative/test/cel.js";
import { actors, admission } from "../../tools/cnpg-lab/admission.js";
import * as admissionLab from "../../tools/cnpg-lab/admission-lab.js";
import {
  admissionCases,
  buildActorKubeconfig,
  evaluateCaseOutcome,
  runAdmissionMatrix,
} from "../../tools/cnpg-lab/admission-lab.js";
import { config, context, pins, server } from "../../tools/cnpg-lab/common.js";
import { prepareNodeLocalDir } from "../../tools/cnpg-lab/identity.js";
import * as footprintLab from "../../tools/cnpg-lab/footprint-lab.js";
import * as pitrLab from "../../tools/cnpg-lab/pitr-lab.js";
import {
  collectBackupSamples,
  defaultIntervalMs,
  defaultSampleCount,
  footprintMarginPolicy,
  parseTopContainers,
  percentile,
  proposeMinimalRequest,
  renderFootprintClusters,
  runFootprintStudy,
} from "../../tools/cnpg-lab/footprint-lab.js";
import {
  buildBucketPolicy,
  collectBackupFailureDiag,
  renderPitrManifests,
  renderVersityGw,
  runPitrFlow,
  signS3Request,
} from "../../tools/cnpg-lab/pitr-lab.js";

it("builds a guard-validated token kubeconfig for lab admission actors without --as overrides", () => {
  const baseRaw = JSON.stringify({
    apiVersion: "v1",
    kind: "Config",
    "current-context": "k3d-sentbase-cnpg-lab",
    clusters: [{ name: "k3d-sentbase-cnpg-lab", cluster: { server, "certificate-authority-data": "LS0tLS1CRUdJTi==" } }],
    contexts: [{ name: "k3d-sentbase-cnpg-lab", context: { cluster: "k3d-sentbase-cnpg-lab", user: "admin" } }],
    users: [{ name: "admin", user: { "client-certificate-data": "Y2VydA==", "client-key-data": "a2V5" } }],
  });
  const yaml = buildActorKubeconfig(baseRaw, config + "-gatekeeper", "eyJhbGciOiJSUzI1NiJ9.token");
  expect(yaml).toContain("token: eyJhbGciOiJSUzI1NiJ9.token");
  expect(() => buildActorKubeconfig(baseRaw, config + "-gatekeeper", "bad token\nwith-newline")).toThrow();
  expect(() => buildActorKubeconfig("{}", config + "-gatekeeper", "token")).toThrow();
});

it("runs both admission stages including denied tenant writes and physical backups in the logical pool", async () => {
  const versions = await pins();
  const cases = admissionCases(versions);
  expect(cases.map((c) => c.id)).toEqual([
    "valid-gatekeeper-write",
    "tenant-direct-write",
    "pool-shape-gatekeeper",
    "pool-tenant-direct-write",
    "pool-physical-backup",
    "shared-pool-shape-gatekeeper",
    "shared-pool-tenant-direct-write",
    "shared-pool-physical-backup",
    "gatekeeper-bad-shape",
    "tenant-policy-configmap-edit",
    "tenant-objectstore-edit",
    "servername-override",
    "recovery-servername-source",
    "foreign-prefix-recovery",
    "job-unapproved-digest",
    "operator-reconciliation",
  ]);
  const tenantPool = cases.find(c => c.id === "pool-tenant-direct-write")!;
  expect(tenantPool).toMatchObject({
    actor: "tenant", namespace: "lab-pool", expectAllow: false, expectedPolicy: "cnpg-lab-writer",
    object: { metadata: { labels: { "sentbase.io/request": "req-probe-01" } } },
  });
  expect(cases.find(c => c.id === "pool-shape-gatekeeper")).toMatchObject({
    actor: "gatekeeper", namespace: "lab-pool", expectAllow: true, object: tenantPool.object,
  });
  expect(cases.find(c => c.id === "pool-physical-backup")).toMatchObject({
    actor: "gatekeeper", namespace: "lab-pool", expectAllow: false,
    object: { kind: "Backup" }, expectedPolicy: "cnpg-lab-shape",
  });
  const sharedPool = cases.find(c => c.id === "shared-pool-tenant-direct-write")!;
  expect(sharedPool).toMatchObject({ namespace: "pg-shared-lab", actor: "tenant", expectedPolicy: "cnpg-lab-writer" });
  expect(cases.find(c => c.id === "shared-pool-shape-gatekeeper")).toMatchObject({
    namespace: "pg-shared-lab", actor: "gatekeeper", expectAllow: true, object: sharedPool.object,
  });
  expect(cases.find(c => c.id === "shared-pool-physical-backup")).toMatchObject({
    namespace: "pg-shared-lab", actor: "gatekeeper", expectedPolicy: "cnpg-lab-shape",
  });
  const recoveryCase = cases.find((c) => c.id === "recovery-servername-source");
  expect(recoveryCase).toMatchObject({
    description: "Recovery serverName equal to source accepted",
    actor: "gatekeeper",
    namespace: "lab-recovery",
    expectAllow: true,
    expectedPolicy: null,
    expectedMessage: null,
    object: {
      spec: {
        bootstrap: { recovery: { source: "dedicated" } },
        externalClusters: [
          {
            name: "dedicated",
            plugin: {
              name: "barman-cloud.cloudnative-pg.io",
              parameters: { barmanObjectName: "tenant-a", serverName: "dedicated" },
            },
          },
        ],
      },
    },
  });
  const denyBundle = admission(versions, "deny");
  const policiesByName = new Map(
    denyBundle.items
      .filter((i): i is Extract<(typeof denyBundle.items)[number], { kind: "ValidatingAdmissionPolicy" }> => i.kind === "ValidatingAdmissionPolicy")
      .map((p) => [p.metadata.name, p.spec.validations.map((v) => v.message)]),
  );
  for (const c of cases) {
    if (c.expectedPolicy !== null) {
      const messages = policiesByName.get(c.expectedPolicy) ?? [];
      expect(messages).toContain(c.expectedMessage);
    }
  }
  const appliedStages: string[] = [];
  const written = new Map<string, any>();
  const summary = await runAdmissionMatrix(versions, {
    now: () => "2026-11-29T22:00:00.000Z",
    async applyStage(stage, bundle) {
      appliedStages.push(stage);
      expect(bundle.items.filter((i) => i.kind === "ValidatingAdmissionPolicy")).toHaveLength(3);
      const images = bundle.items.find(i => i.kind === "ValidatingAdmissionPolicy" && i.metadata.name === "cnpg-lab-job-images");
      if (images?.kind !== "ValidatingAdmissionPolicy") throw Error("Missing Job image policy");
      const imageCheck = images.spec.validations[0]!.expression;
      const reconcile = cases.find(c => c.id === "operator-reconciliation")!.object as { spec?: { template: { spec: object } } };
      const acceptsOperatorImage = (username: string, namespace: string, dryRun: boolean) =>
        evaluate(imageCheck, {
          request: { userInfo: { username }, namespace, dryRun },
          variables: { pod: reconcile.spec!.template.spec },
        });
      const probe = "system:serviceaccount:lab-control:admission-operator";
      expect(acceptsOperatorImage(actors.operator, "lab-dedicated", false)).toBe(true);
      expect(acceptsOperatorImage(probe, "lab-admission-jobs", true)).toBe(true);
      expect(acceptsOperatorImage(probe, "lab-dedicated", true)).toBe(false);
      expect(acceptsOperatorImage(probe, "lab-admission-jobs", false)).toBe(false);
    },
    async executeCase(testCase, stage) {
      if (testCase.expectAllow) return { status: 0, stderr: "" };
      const msg = `ValidatingAdmissionPolicy '${testCase.expectedPolicy}' with binding '${testCase.expectedPolicy}' denied request: ${testCase.expectedMessage}`;
      return stage === "warn"
        ? { status: 0, stderr: "Warning: " + msg }
        : { status: 1, stderr: "Error from server (Invalid): " + msg };
    },
    async writeReceipt(filename, receipt) {
      written.set(filename, receipt);
    },
  });
  expect(appliedStages).toEqual(["warn", "deny"]);
  expect(summary.totalCases).toBe(32);
  expect(summary.passedCases).toBe(32);
  expect(written.size).toBe(33);
  for (const c of cases) {
    const warnReceipt = written.get(`admission-warn-${c.id}.json`);
    const denyReceipt = written.get(`admission-deny-${c.id}.json`);
    expect(warnReceipt.decision).toBe(c.expectAllow ? "accepted" : "warned");
    expect(denyReceipt.decision).toBe(c.expectAllow ? "accepted" : "denied");
    expect(warnReceipt.matchedPolicy).toBe(c.expectedPolicy);
    expect(denyReceipt.matchedPolicy).toBe(c.expectedPolicy);
  }
  expect(() =>
    evaluateCaseOutcome("deny", cases.find((c) => c.id === "tenant-direct-write")!, 0, ""),
  ).toThrow(/failed/);
});
it("rejects a pool denial that mentions both writer and shape policies", async () => {
  const tenantPool = admissionCases(await pins()).find(c => c.id === "pool-tenant-direct-write")!;
  expect(() => evaluateCaseOutcome("deny", tenantPool, 1,
    "ValidatingAdmissionPolicy 'cnpg-lab-writer': CNPG writer identity required\n" +
    "ValidatingAdmissionPolicy 'cnpg-lab-shape': Request label required",
  )).toThrow(/failed/);
});

it("scopes the lab writer/shape bindings to the lab database namespaces with the lab storage class", async () => {
  const versions = await pins();
  const { items } = admission(versions, "deny");
  type Vap = Extract<(typeof items)[number], { kind: "ValidatingAdmissionPolicy" }>;
  type Binding = Extract<(typeof items)[number], { kind: "ValidatingAdmissionPolicyBinding" }>;
  const binding = (name: string) =>
    items.find((i): i is Binding => i.kind === "ValidatingAdmissionPolicyBinding" && i.metadata.name === name);
  for (const name of ["cnpg-lab-writer", "cnpg-lab-shape"]) {
    expect(binding(name)).toMatchObject({
      spec: {
        matchResources: {
          namespaceSelector: {
            matchExpressions: [
              {
                key: "kubernetes.io/metadata.name",
                operator: "In",
                values: ["lab-dedicated", "lab-pool", "lab-recovery", "pg-shared-lab"],
              },
            ],
          },
        },
      },
    });
  }
  const shape = items.find((i): i is Vap => i.kind === "ValidatingAdmissionPolicy" && i.metadata.name === "cnpg-lab-shape");
  const storage = shape?.spec.validations.find((v: { message: string }) => v.message.includes("Retain"))?.expression ?? "";
  expect(storage).toContain("lab-local");
  expect(storage).not.toContain("block-standard");
  for (const namespace of ["lab-pool", "pg-shared-lab"]) {
    expect(items).toContainEqual(expect.objectContaining({
      kind: "ConfigMap", metadata: { name: "cnpg-lab-policy", namespace },
      data: expect.objectContaining({ requirePhysicalBackup: "false" }),
    }));
  }
});
it("scopes admission exercise permissions to the actor and namespace used by each case", async () => {
  const items = admissionLab.labRbacManifests() as {
    kind: string; metadata: { name: string; namespace?: string }; subjects?: { name: string }[];
    rules?: { resources: string[]; verbs: string[] }[];
  }[];
  expect(items.some(i => i.kind.startsWith("ClusterRole"))).toBe(false);
  const tenantBindings = items.filter(i => i.subjects?.some(s => s.name === "tenant"));
  expect(tenantBindings.map(i => i.metadata.namespace).sort()).toEqual(["lab-admission-jobs", "lab-dedicated", "lab-pool", "pg-shared-lab"]);
  const jobRoles = items.filter(i => i.rules?.some(r => r.resources.includes("jobs")));
  expect(jobRoles.map(i => i.metadata.namespace)).toEqual(["lab-admission-jobs", "lab-admission-jobs"]);
  const versions = await pins();
  expect(admissionCases(versions).filter(c => c.object.kind === "Job").map(c => c.namespace))
    .toEqual(["lab-admission-jobs", "lab-admission-jobs"]);
  expect(admission(versions, "deny").items.find(
    item => item.kind === "ValidatingAdmissionPolicyBinding" && item.metadata.name === "cnpg-lab-job-images",
  )).toMatchObject({ spec: { matchResources: { namespaceSelector: { matchExpressions: [
    { values: expect.arrayContaining(["lab-admission-jobs"]) },
  ] } } } });
  const poolGatekeeper = items.find(i => i.kind === "Role" && i.metadata.namespace === "lab-pool" &&
    i.metadata.name.endsWith("-gatekeeper"));
  expect(poolGatekeeper?.rules?.flatMap(rule => rule.resources)).toEqual(["clusters", "backups"]);
});
it("waits for the active dry-run guard before granting sensitive exercise bindings", async () => {
  const applied: (readonly any[])[] = [];
  const apply = async (items: readonly object[]) => { applied.push(items); };
  let delayed = true;
  const probe = vi.fn(async (_actor: admissionLab.ActorKey) => {
    expect(applied).toHaveLength(1);
    const spec = applied[0]![0].spec;
    if (delayed) {
      delayed = false;
      return { status: 0, stderr: "" };
    }
    return { status: 1, stderr: "ValidatingAdmissionPolicy 'cnpg-lab-exercise-dry-run' with binding 'cnpg-lab-exercise-dry-run' denied request: " +
      spec.validations[0].message };
  });
  await admissionLab.provisionAdmissionExerciseGuard(apply);
  await admissionLab.installAdmissionExerciseRbac(apply, probe, async () => {});
  expect(probe.mock.calls.map(call => call[0])).toEqual(["gatekeeper", "operator", "tenant", "gatekeeper"]);
  const prerequisites = admissionLab.admissionExercisePrerequisites();
  expect(prerequisites.filter(item => item.kind === "Role")).toEqual([expect.objectContaining({
    metadata: { namespace: "lab-admission-canary", name: "cnpg-lab-exercise-canary" },
    rules: [{ apiGroups: [""], resources: ["configmaps"], resourceNames: ["cnpg-lab-exercise-canary"], verbs: ["get", "patch"] }],
  })]);
  const [guardItems, grants] = applied;
  const guard = guardItems!.find(item => item.kind === "ValidatingAdmissionPolicy");
  const binding = guardItems!.find(item => item.kind === "ValidatingAdmissionPolicyBinding");
  expect(guard?.metadata.name).toBe("cnpg-lab-exercise-dry-run");
  expect(guard.spec.failurePolicy).toBe("Fail");
  expect(binding.spec).toMatchObject({ policyName: guard.metadata.name, validationActions: ["Deny"] });
  expect(guardItems!.some(item => item.kind === "RoleBinding")).toBe(false);
  expect(grants!.filter(item => item.kind === "RoleBinding")).toHaveLength(9);

  const usernames = { ...actors, operator: "system:serviceaccount:lab-control:admission-operator" };
  const resources = { Cluster: "clusters", Backup: "backups", ConfigMap: "configmaps", ObjectStore: "objectstores", Job: "jobs" };
  for (const testCase of admissionCases(await pins())) {
    const { object, namespace, actor } = testCase;
    const group = object.apiVersion.includes("/") ? object.apiVersion.split("/")[0] : "";
    const resource = resources[object.kind as keyof typeof resources];
    for (const operation of ["CREATE", "UPDATE", "DELETE"]) {
      const request = { operation, namespace, resource: { group, resource }, userInfo: { username: usernames[actor] }, dryRun: false };
      const matches = () => guard.spec.matchConditions.every(({ expression }: { expression: string }) => evaluate(expression, { request }));
      const permits = () => guard.spec.validations.every(({ expression }: { expression: string }) => evaluate(expression, { request }));
      expect(guard.spec.matchConstraints.resourceRules).toContainEqual(expect.objectContaining({
        apiGroups: [group], resources: expect.arrayContaining([resource]), operations: expect.arrayContaining([operation]),
      }));
      expect(matches()).toBe(true);
      expect(permits()).toBe(false);
      request.dryRun = true;
      expect(permits()).toBe(true);
      request.userInfo.username = actors.operator;
      expect(matches()).toBe(false);
    }
  }
  expect(grants!.flatMap(item => item.subjects ?? [])).toContainEqual({
    kind: "ServiceAccount", namespace: "lab-control", name: "admission-operator",
  });
  expect(grants!.flatMap(item => item.subjects ?? []).some(subject => subject.name === "cnpg-manager")).toBe(false);
  const refused = vi.fn(async () => { throw Error("guard rejected"); });
  await expect(admissionLab.provisionAdmissionExerciseGuard(refused)).rejects.toThrow("guard rejected");
  expect(refused).toHaveBeenCalledTimes(1);
});

it.each([
  { status: 0, stderr: "" },
  { status: 1, stderr: "Forbidden by RBAC" },
  { status: 1, stderr: "ValidatingAdmissionPolicy 'cnpg-lab-exercise-dry-run' with binding 'cnpg-lab-exercise-dry-run' denied request: Admission exercise mutations require dry-run" },
])("grants no sensitive exercise binding when the current guard is unverified (%j)", async result => {
  const apply = vi.fn(async () => {});
  await expect(admissionLab.installAdmissionExerciseRbac(apply, async () => result, async () => {}))
    .rejects.toThrow(/guard.*unverified/i);
  expect(apply).not.toHaveBeenCalled();
});
it.each([false, true])("revokes all exercise bindings before admission on startup and cleanup (case failed: %s)", async failed => {
  const calls: string[][] = [];
  const kube = async (...args: string[]) => { calls.push(args); return ""; };
  const result = admissionLab.withAdmissionExercise(kube, async () => {
    calls.push(["exercise"]);
    if (failed) throw Error("case failed");
  });
  if (failed) await expect(result).rejects.toThrow("case failed");
  else await result;
  const run = calls.findIndex(([verb]) => verb === "exercise");
  expect(run).toBeGreaterThan(0);
  for (const phase of [calls.slice(0, run), calls.slice(run + 1)]) {
    const kinds = phase.map(args => args[args.indexOf("delete") + 1]);
    const firstPolicy = kinds.indexOf("validatingadmissionpolicybinding");
    expect(kinds.slice(0, firstPolicy)).toContain("clusterrolebinding");
    const revoked = phase.slice(0, firstPolicy).filter(args => args.includes("rolebinding"));
    expect(revoked.map(args => args[args.indexOf("-n") + 1]).sort())
      .toEqual(["lab-admission-jobs", "lab-dedicated", "lab-pool", "lab-recovery", "pg-shared-lab"]);
    expect(kinds[firstPolicy + 1]).toBe("validatingadmissionpolicy");
    expect(phase.flat()).not.toContain("cnpg-lab-exercise-dry-run");
    expect(kinds.slice(firstPolicy + 2)).toEqual(["role", "role", "role", "role", "role", "clusterrole"]);
  }
});
it("preserves exercise admission if a binding revocation fails", async () => {
  const kube = vi.fn(async (...args: string[]) => {
    if (args.includes("rolebinding")) throw Error("revocation failed");
    return "";
  });
  await expect(admissionLab.withAdmissionExercise(kube, async () => {})).rejects.toThrow("revocation failed");
  expect(kube.mock.calls.flat()).not.toContain("validatingadmissionpolicy");
});
it.each(["pitr", "footprint"] as const)("reports fixed readiness codes for a timed-out %s bootstrap", async runner => {
  const canary = "sensitive-diagnostic-marker";
  const run = vi.fn(async (cmd: string[], _processTimeoutMs?: number) => {
    if (cmd[0] === "wait") throw Error(canary);
    if (cmd.includes("cluster/dedicated")) return JSON.stringify({
      status: { phase: "Setting up primary", phaseReason: "Creating primary instance " + canary },
    });
    return JSON.stringify({ items: [
      { metadata: { name: canary }, status: { phase: "Pending", initContainerStatuses: [
        { name: canary, state: { waiting: { reason: "ImagePullBackOff", message: canary } } },
      ] } },
      { status: { phase: canary, containerStatuses: [
        { state: { terminated: { reason: canary, message: canary } } },
      ] } },
    ] });
  });
  const result = await pitrLab.waitDedicatedClusterReady(run, runner).catch((error: Error) => error.message);
  expect(result).toContain(runner + " dedicated-readiness-failed");
  expect(result).toContain('"phase":"primary-setup","phaseReason":"creating-primary"');
  expect(result).toContain('"phase":"Pending","init":[{"state":"waiting","reason":"ImagePullBackOff"}]');
  expect(result).toContain('"state":"terminated","reason":"unknown"');
  expect(result).not.toContain(canary);
  expect(run.mock.calls[0]).toEqual([
    ["wait", "-n", "lab-dedicated", "--for=condition=Ready", "cluster/dedicated", "--timeout=900s"], 960_000,
  ]);
  expect(run.mock.calls.slice(1).map(([cmd]) => cmd.slice(0, 4))).toEqual([
    ["-n", "lab-dedicated", "get", "cluster/dedicated"],
    ["-n", "lab-dedicated", "get", "pods"],
  ]);
});
it("signs SigV4 requests, renders digest-pinned VersityGW and PITR scratch recovery, and records rotation receipts", async () => {
  const versions = await pins();
  const signed = signS3Request({
    method: "PUT",
    host: "127.0.0.1:19000",
    path: "/cnpg-lab?policy=",
    body: '{"Version":"2012-10-17"}',
    credentials: { accessKeyId: "AKIAIOSFODNN7EXAMPLE", secretAccessKey: "SECRET_CANARY_VALUE" },
    now: new Date("2026-11-29T12:00:00Z"),
  });
  expect(signed.headers.authorization).toMatch(
    /^AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE\/20261129\/us-east-1\/s3\/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=[a-f0-9]{64}$/,
  );
  expect(JSON.stringify(signed)).not.toContain("SECRET_CANARY_VALUE");

  const vgw = renderVersityGw(versions);
  const pod = vgw.find((o: any) => o.kind === "Pod") as any;
  expect(pod.spec.containers[0].image).toMatch(/^docker\.io\/versity\/versitygw:v1\.11\.0@sha256:[a-f0-9]{64}$/);
  expect(pod.spec.volumes[0].secret).toEqual({ secretName: "s3-root", defaultMode: 0o600 });

  const policy = buildBucketPolicy("cnpg-lab", "tenant-a", ["writer-1", "writer-2"], "reader-1");
  const readerObjectStmt = policy.Statement.find(
    (s: any) => s.Principal.AWS === "reader-1" && Array.isArray(s.Action) && s.Action.includes("s3:GetObject"),
  ) as any;
  expect(readerObjectStmt.Action).toEqual(["s3:GetObject"]);

  const manifests = renderPitrManifests(versions, "10.43.0.9", "10.43.0.1", "172.22.0.2", "2026-11-28T20:52:57.377790Z");
  expect(manifests.recoveryPlan.clusterEgress?.spec.egress).toContainEqual({
    to: [{ ipBlock: { cidr: "10.43.0.9/32" } }], ports: [{ protocol: "TCP", port: 9000 }],
  });
  const applied: (readonly object[])[] = [];
  await pitrLab.applyPitrRecovery(manifests.recoveryPlan, async items => { applied.push(items); });
  expect(applied.map(items => items.map(object => Reflect.get(object, "kind")))).toEqual([
    ["ConfigMap", "ObjectStore", "NetworkPolicy", "NetworkPolicy", "NetworkPolicy"], ["Cluster"],
  ]);
  expect(manifests.scheduledBackup.spec.immediate).toBe(true);
  expect(manifests.sourceCluster.spec.backup).toEqual({ retentionPolicy: "7d" });
  const dedicatedStore = manifests.fixtures.find(
    (o: any) => o.kind === "ObjectStore" && o.metadata?.namespace === "lab-dedicated",
  ) as any;
  const recoveryStore = manifests.fixtures.find(
    (o: any) => o.kind === "ObjectStore" && o.metadata?.namespace === "lab-recovery",
  ) as any;
  expect(dedicatedStore.spec.retentionPolicy).toBe("7d");
  expect(recoveryStore.spec).not.toHaveProperty("retentionPolicy");
  expect(manifests.recoveryPlan.cluster.metadata).toMatchObject({ name: "recovered", namespace: "lab-recovery" });
  expect(manifests.recoveryPlan.cluster.spec.externalClusters).toEqual([
    {
      name: "dedicated",
      plugin: {
        name: "barman-cloud.cloudnative-pg.io",
        parameters: { barmanObjectName: "tenant-a", serverName: "dedicated" },
      },
    },
  ]);
  expect(manifests.recoveryPlan.objectStore.spec.configuration).toMatchObject({
    destinationPath: "s3://cnpg-lab/tenant-a",
    endpointURL: "http://10.43.0.9:9000",
    s3AddressingStyle: "path",
    s3Credentials: {
      accessKeyId: { name: "restore-auth", key: "accessKeyId" },
      secretAccessKey: { name: "restore-auth", key: "secretAccessKey" },
    },
  });

  const receipts = new Map<string, any>();
  const baseDeps = {
    async setupS3AndTestIdentities() {
      return {
        writer1KeySha256: "a".repeat(64),
        writer2KeySha256: "b".repeat(64),
        readerKeySha256: "c".repeat(64),
        writerPutAssigned: 200,
        readerGetAssigned: 200,
        readerPutAssigned: { status: 403, code: "AccessDenied" },
        readerGetForeign: { status: 403, code: "AccessDenied" },
        readerListForeign: { status: 403, code: "AccessDenied" },
        secretMountMode: "600",
      };
    },
    async runBaseBackupAndMarkers() {
      return {
        scheduledBackupName: "dedicated",
        scheduledBackupId: "20261129T115900",
        onDemandBackupId: "20261129T120000",
        markerAInsertedAt: "2026-11-29T12:01:00.100000Z",
        targetTime: "2026-11-29T12:01:02.000000Z",
        markerBInsertedAt: "2026-11-29T12:01:03.500000Z",
        archivedWalAfterB: "000000010000000000000007",
      };
    },
    async recoverInScratchAndVerify(targetTime: string) {
      expect(targetTime).toBe("2026-11-29T12:01:02.000000Z");
      return {
        namespace: "lab-recovery",
        clusterName: "recovered",
        credentialSecret: "restore-auth",
        markerACount: 1,
        markerBCount: 0,
      };
    },
    async rotateAndRevokeWriteKey() {
      return {
        newKeyPutStatus: 200,
        readerVerifyStatus: 200,
        revokedOldKeyStatus: 403,
        walArchivedAfterRevoke: "000000010000000000000008",
        sourcePodUidBefore: "e81a6dc2-17b9-411d-b0d0-dd8f77753046",
        sourcePodUidAfter: "e81a6dc2-17b9-411d-b0d0-dd8f77753046",
        restartsBefore: 0,
        restartsAfter: 0,
      };
    },
    async writeReceipt(filename: string, receipt: unknown) {
      receipts.set(filename, receipt);
    },
  };
  const result = await runPitrFlow(baseDeps);
  expect(result.passed).toBe(true);
  expect([...receipts.keys()].sort()).toEqual([
    "pitr-recovery.json",
    "pitr-rotation.json",
    "pitr-s3-isolation.json",
    "pitr-summary.json",
  ]);
  await expect(
    runPitrFlow({
      ...baseDeps,
      recoverInScratchAndVerify: async () => ({
        namespace: "lab-recovery",
        clusterName: "recovered",
        credentialSecret: "restore-auth",
        markerACount: 1,
        markerBCount: 1,
      }),
    }),
  ).rejects.toThrow(/marker verification failed/);
  await expect(
    runPitrFlow({
      ...baseDeps,
      rotateAndRevokeWriteKey: async () => ({
        ...(await baseDeps.rotateAndRevokeWriteKey()),
        revokedOldKeyStatus: 200,
      }),
    }),
  ).rejects.toThrow(/rotation/);
});

it("installs S3 egress for CNPG instance and full-recovery Job pods before creating the scratch Cluster", async () => {
  const { recoveryPlan } = renderPitrManifests(await pins(), "10.43.0.9", "10.43.0.1", "172.22.0.2");
  const s3Rules = recoveryPlan.clusterEgress.spec.egress.filter(rule => rule.ports.some(port => port.port === 9000));
  expect(s3Rules).toEqual([
    { to: [{ ipBlock: { cidr: "10.43.0.9/32" } }], ports: [{ protocol: "TCP", port: 9000 }] },
    { to: [{
      namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": "lab-s3" } },
      podSelector: { matchLabels: { app: "s3" } },
    }], ports: [{ protocol: "TCP", port: 9000 }] },
  ]);
  const labels = Object.entries(recoveryPlan.clusterEgress.spec.podSelector.matchLabels);
  const selects = (podLabels: Record<string, string>) => labels.every(([key, value]) => podLabels[key] === value);
  expect(selects({ "cnpg.io/cluster": "recovered", "cnpg.io/instanceName": "recovered-1" })).toBe(true);
  expect(selects({ "cnpg.io/cluster": "recovered", "cnpg.io/jobRole": "full-recovery" })).toBe(true);
  expect(selects({ "cnpg.io/cluster": "other", "cnpg.io/jobRole": "full-recovery" })).toBe(false);
  expect(recoveryPlan.clusterEgress.metadata.namespace).toBe("lab-recovery");
  const apply = vi.fn(async (_items: readonly object[]) => {});
  await pitrLab.applyPitrRecovery(recoveryPlan, apply);
  expect(apply.mock.calls[0]?.[0]).toContain(recoveryPlan.clusterEgress);
  expect(apply.mock.calls[1]?.[0]).toEqual([recoveryPlan.cluster]);
});

it("samples kubectl top --containers, computes p50/p95/max and proposes minimal requests for 78%/90% reserved nodes", async () => {
  const versions = await pins();
  expect(defaultIntervalMs).toBe(15_000);
  expect(defaultSampleCount).toBe(40);
  expect((defaultIntervalMs * defaultSampleCount) / 1000).toBe(600); // 10 minutes
  const clusters = renderFootprintClusters(versions);
  expect(clusters.pg16Namespace.metadata.name).toBe("lab-dedicated");
  expect(clusters.pg16Pv.spec.local.path).toBe("/var/lib/cnpg-lab/dedicated");
  // Both footprint clusters draw from the standard catalog, which now carries PostgreSQL 18 alone.
  expect(clusters.pg16Cluster.spec.imageCatalogRef.major).toBe(18);
  expect(clusters.pg17Namespace.metadata.name).toBe("lab-footprint-pg17");
  expect(clusters.pg17Pv.spec.local.path).toBe("/var/lib/cnpg-lab/pool");
  expect(clusters.pg17Cluster.spec.imageCatalogRef.major).toBe(18);

  const dockerCalls: string[][] = [];
  const runId = "12345678-1234-1234-1234-123456789abc";
  await prepareNodeLocalDir(context + "-agent-1", "/var/lib/cnpg-lab/dedicated", {
    getSavedId: async () => runId,
    exec: async (...args) => {
      dockerCalls.push(args);
      return args[0] === "inspect" ? runId : "";
    },
  });
  expect(dockerCalls).toEqual([
    ["inspect", "--format", '{{index .Config.Labels "sentbase.cnpg-lab.id"}}', context + "-agent-1"],
    ["exec", context + "-agent-1", "rm", "-rf", "/var/lib/cnpg-lab/dedicated"],
    ["exec", context + "-agent-1", "mkdir", "-p", "/var/lib/cnpg-lab/dedicated"],
    ["exec", context + "-agent-1", "chown", "26:26", "/var/lib/cnpg-lab/dedicated"],
  ]);
  await expect(
    prepareNodeLocalDir("foreign-node", "/var/lib/cnpg-lab/dedicated", {
      getSavedId: async () => runId,
      exec: async () => runId,
    }),
  ).rejects.toThrow(/Invalid lab storage node/);
  await expect(
    prepareNodeLocalDir(context + "-agent-1", "/etc/passwd", {
      getSavedId: async () => runId,
      exec: async () => runId,
    }),
  ).rejects.toThrow(/Invalid lab node-local path/);
  await expect(
    prepareNodeLocalDir(context + "-agent-1", "/var/lib/cnpg-lab/dedicated", {
      getSavedId: async () => runId,
      exec: async () => "different-id",
    }),
  ).rejects.toThrow(/ownership mismatch/);

  const sampleOutput = [
    "NAMESPACE          POD               NAME                  CPU(cores)   MEMORY(bytes)",
    "lab-dedicated      dedicated-1       postgres              12m          52Mi",
    "lab-dedicated      dedicated-1       plugin-barman-cloud   2m           23Mi",
    "lab-footprint-pg17 pg17-standard-1   postgres              14m          54Mi",
  ].join("\n");
  const parsed = parseTopContainers(sampleOutput);
  expect(parsed).toHaveLength(3);
  expect(percentile([10, 20, 30, 40, 100], 50)).toBe(30);
  expect(percentile([10, 20, 30, 40, 100], 95)).toBe(100);
  expect(proposeMinimalRequest("postgres", 16, 56)).toEqual({
    cpuRequest: "20m",
    memoryRequest: "80Mi",
    cpuMillis: 20,
    memoryMiB: 80,
    marginFactor: 1.25,
    cpuRoundStepMillis: 5,
    memoryRoundStepMiB: 16,
    marginPolicy: footprintMarginPolicy,
  });

  const written = new Map<string, any>();
  const callOrder: string[] = [];
  let tick = 0;
  const report = await runFootprintStudy({
    sampleCount: 4,
    intervalMs: 15_000,
    sleepFn: async () => {},
    async runBackupWithSampling() {
      callOrder.push("backup");
      return [
        "lab-dedicated dedicated-1 postgres 190m 65Mi\nlab-dedicated dedicated-1 plugin-barman-cloud 410m 66Mi",
        "lab-dedicated dedicated-1 postgres 199m 65Mi\nlab-dedicated dedicated-1 plugin-barman-cloud 433m 68Mi",
      ];
    },
    async sampleTop() {
      tick++;
      callOrder.push(`idle-${tick}`);
      return [
        `lab-dedicated dedicated-1 postgres ${10 + tick}m ${50 + tick}Mi`,
        `lab-dedicated dedicated-1 plugin-barman-cloud ${tick === 4 ? 3 : 1}m 23Mi`,
        `lab-footprint-pg17 pg17-standard-1 postgres ${11 + tick}m ${52 + tick}Mi`,
      ].join("\n");
    },
    async writeReceipt(filename, r) {
      written.set(filename, r);
    },
  });
  expect(callOrder).toEqual(["idle-1", "idle-2", "idle-3", "idle-4", "backup"]);
  expect(written.has("footprint-report.json")).toBe(true);
  expect(report.nodeCapacityContext.existingNodeCpuReservationPct).toEqual([78, 90]);
  expect(report.highlights.pg16StandardIdle.cpuMillis).toEqual({ p50: 12, p95: 14, max: 14 });
  expect(report.highlights.pg17StandardIdle.cpuMillis).toEqual({ p50: 13, p95: 15, max: 15 });
  expect(report.highlights.barmanSidecarIdle.cpuMillis).toEqual({ p50: 1, p95: 3, max: 3 });
  expect(report.highlights.barmanSidecarDuringBackup.cpuMillis).toEqual({ p50: 410, p95: 433, max: 433 });
  expect(report.highlights.pg16StandardIdle.proposedMinimalRequest.cpuRequest).toBe("20m");
  expect(report.highlights.barmanSidecarIdle.proposedMinimalRequest.cpuRequest).toBe("10m");

  const scripts = JSON.parse(await readFile(new URL("../../package.json", import.meta.url), "utf8")).scripts;
  expect(scripts["lab:cnpg:admission"]).toContain("tools/cnpg-lab/admission-lab.ts");
  expect(scripts["lab:cnpg:pitr"]).toContain("tools/cnpg-lab/pitr-lab.ts");
  expect(scripts["lab:cnpg:footprint"]).toContain("tools/cnpg-lab/footprint-lab.ts");

  // Fast 4s backup completion still samples across >= 2 metrics-server 15s scrapes (30s) so delayed sidecar CPU is captured.
  let elapsed = 0;
  const sleeps: number[] = [];
  const backupSamples = await collectBackupSamples({
    sleepFn: async (ms) => {
      sleeps.push(ms);
      elapsed += ms;
    },
    async getBackupPhase() {
      return elapsed >= 4000 ? "completed" : "running";
    },
    async sampleTop() {
      const sidecarCpu = elapsed < 15_000 ? "0m" : elapsed < 30_000 ? "410m" : "433m";
      return `lab-dedicated dedicated-1 postgres 190m 65Mi\nlab-dedicated dedicated-1 plugin-barman-cloud ${sidecarCpu} 68Mi`;
    },
  });
  expect(elapsed).toBeGreaterThanOrEqual(2 * defaultIntervalMs);
  expect(sleeps).toEqual([2000, 2000, 10_000, 10_000, 10_000]);
  expect(backupSamples).toHaveLength(6);
  const parsedSidecarMax = Math.max(
    ...backupSamples.flatMap((raw) =>
      parseTopContainers(raw)
        .filter((s) => s.container === "plugin-barman-cloud")
        .map((s) => s.cpuMillis),
    ),
  );
  expect(parsedSidecarMax).toBe(433);
});

it("classifies sidecar failures and reports only the names of selecting NetworkPolicies", async () => {
  const secret = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";
  const pod = {
    metadata: { labels: { "cnpg.io/cluster": "dedicated" } },
    status: {
      containerStatuses: [
        { name: "postgres", ready: true, restartCount: 0, state: { running: {} } },
        {
          name: "plugin-barman-cloud",
          ready: false,
          restartCount: 2,
          state: { waiting: { reason: "CrashLoopBackOff" } },
          lastState: { terminated: { reason: "OOMKilled", exitCode: 137 } },
        },
      ],
    },
  };
  const netpols = {
    items: [
      {
        metadata: { name: "instance", namespace: "lab-dedicated" },
        spec: {
          podSelector: { matchLabels: { "cnpg.io/cluster": "dedicated" } },
          policyTypes: ["Ingress", "Egress"],
        },
      },
      {
        metadata: { name: "default-deny", namespace: "lab-dedicated" },
        spec: { podSelector: {}, policyTypes: ["Ingress", "Egress"] },
      },
      {
        metadata: { name: "app-to-db", namespace: "lab-dedicated" },
        spec: {
          podSelector: { matchLabels: { app: "lab-client" } },
          policyTypes: ["Egress"],
        },
      },
    ],
  };
  const kube = async (...args: string[]) => {
    if (args.includes("networkpolicy")) return JSON.stringify(netpols);
    if (args.includes("logs")) return `backup failed with token ${secret}\nretrying archive`;
    if (args.includes("dedicated-1")) return JSON.stringify(pod);
    throw new Error("unexpected kubectl call " + args.join(" "));
  };
  const diag = await collectBackupFailureDiag(kube, { namespace: "lab-dedicated", pod: "dedicated-1" });
  expect(diag.sidecarStatus).toMatchObject({
    name: "plugin-barman-cloud",
    restartCount: 2,
    lastReason: "OOMKilled",
    lastExitCode: 137,
  });
  expect(diag.logFailureCodes).toEqual(["archive-retry"]);
  expect(diag.networkPolicies?.sort()).toEqual([
    "default-deny",
    "instance",
  ]);

  // A missing previous container must not lose the status and policy evidence.
  const withoutPrevious = async (...args: string[]) => {
    if (args.includes("logs")) throw new Error("previous terminated container not found");
    return kube(...args);
  };
  const degraded = await collectBackupFailureDiag(withoutPrevious, {
    namespace: "lab-dedicated",
    pod: "dedicated-1",
  });
  expect(degraded.sidecarStatus).toMatchObject({ lastReason: "OOMKilled" });
  expect(degraded.sidecarPreviousLogError).toBe("previous-log-unavailable");
  expect(degraded.networkPolicies).toHaveLength(2);
});

it.each(["PITR", "footprint"])("keeps short canaries out of the serialized %s backup error", async runner => {
  const kube = async (...args: string[]) => {
    if (args.includes("logs")) return "connection refused x7Log\nother message";
    if (args.includes("networkpolicy")) return JSON.stringify({ items: [{
      metadata: { name: "instance" },
      spec: { podSelector: { matchExpressions: [{ key: "selection", operator: "In", values: ["sel9"] }] } },
    }, {
      metadata: { name: "wrong-peer" },
      spec: { podSelector: { matchExpressions: [{ key: "selection", operator: "In", values: ["sel8"] }] } },
    }] });
    return JSON.stringify({
      metadata: { labels: { selection: "sel9", payload: "lbl8" } },
      status: { containerStatuses: [{
        name: "plugin-barman-cloud", ready: false, restartCount: 2,
        state: { waiting: { reason: "why5" } },
        lastState: { terminated: { reason: "OOMKilled", exitCode: 137 } },
      }] },
    });
  };
  const failRead = async () => { throw new Error("raw error err6"); };
  const run = runner === "PITR"
    ? () => pitrLab.waitPitrBackup(kube, failRead)
    : () => footprintLab.sampleFootprintBackup(kube, { sampleTop: failRead, getBackupPhase: failRead });
  const serialized = await run().catch((error: Error) => error.message);
  expect(serialized).toContain('"networkPolicies":["instance"]');
  expect(serialized).toContain('"logFailureCodes":["connection-refused"]');
  expect(serialized).toContain('"lastReason":"OOMKilled"');
  for (const canary of ["sel9", "sel8", "lbl8", "x7Log", "why5", "err6"]) expect(serialized).not.toContain(canary);
});
