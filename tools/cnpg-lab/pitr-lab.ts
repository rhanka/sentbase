import { spawn } from "node:child_process";
import { createHash, createHmac, randomBytes } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { isIPv4 } from "node:net";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import {
  plan,
  planBackupTrigger,
  planRecovery,
  renderScheduledBackup,
} from "@sentropic/sentbase-cloudnative/platform";
import { catalog, catalogName, pluginName } from "./admission.js";
import { backupFixtures } from "./backup-fixtures.js";
import {
  atomic,
  childEnv,
  context,
  dir,
  exclusive,
  fail,
  hash,
  pins,
  preflight,
  type Pins,
} from "./common.js";
import { explicitTarget, readGuard, runLabKubectl } from "./guard.js";
import { liveIdentity, prepareNodeLocalDir } from "./identity.js";
import { installReleases } from "./install.js";
import { withDefaultConfigStamp } from "./k3d.js";
import { imageRef, render } from "./render.js";

export type S3Credential = {
  accessKeyId: string;
  secretAccessKey: string;
};

function hmac(key: Buffer | string, data: string): Buffer {
  return createHmac("sha256", key).update(data, "utf8").digest();
}

function sha256Hex(data: string): string {
  return createHash("sha256").update(data, "utf8").digest("hex");
}

export function signS3Request(input: {
  method: string;
  host: string;
  path: string;
  body?: string;
  credentials: S3Credential;
  now?: Date;
  region?: string;
}) {
  const method = input.method.toUpperCase();
  const body = input.body ?? "";
  const region = input.region ?? "us-east-1";
  const date = input.now ?? new Date();
  const amzDate = date.toISOString().replace(/[:-]|\.\d{3}/g, "");
  const dateStamp = amzDate.slice(0, 8);
  const url = new URL("http://" + input.host + input.path);
  const canonicalUri = url.pathname || "/";
  const params = [...url.searchParams.entries()].sort(([a, av], [b, bv]) =>
    a.localeCompare(b) || av.localeCompare(bv),
  );
  const canonicalQuery = params
    .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v)}`)
    .join("&");
  const payloadHash = sha256Hex(body);
  const canonicalHeaders =
    `host:${input.host}\n` +
    `x-amz-content-sha256:${payloadHash}\n` +
    `x-amz-date:${amzDate}\n`;
  const signedHeaders = "host;x-amz-content-sha256;x-amz-date";
  const canonicalRequest = [
    method,
    canonicalUri,
    canonicalQuery,
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join("\n");
  const credentialScope = `${dateStamp}/${region}/s3/aws4_request`;
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate,
    credentialScope,
    sha256Hex(canonicalRequest),
  ].join("\n");
  const kDate = hmac("AWS4" + input.credentials.secretAccessKey, dateStamp);
  const kRegion = hmac(kDate, region);
  const kService = hmac(kRegion, "s3");
  const kSigning = hmac(kService, "aws4_request");
  const signature = createHmac("sha256", kSigning).update(stringToSign, "utf8").digest("hex");
  const authorization =
    `AWS4-HMAC-SHA256 Credential=${input.credentials.accessKeyId}/${credentialScope}, ` +
    `SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return {
    url: url.toString(),
    method,
    headers: {
      host: input.host,
      "x-amz-content-sha256": payloadHash,
      "x-amz-date": amzDate,
      authorization,
    },
    body,
  };
}

export function buildBucketPolicy(
  bucket: string,
  prefix: string,
  writers: readonly string[],
  reader: string,
) {
  const resource = "arn:aws:s3:::" + bucket;
  const statements: object[] = [];
  for (const accessKeyId of [...writers, reader]) {
    const Principal = { AWS: accessKeyId };
    const isReader = accessKeyId === reader;
    statements.push(
      {
        Effect: "Allow",
        Principal,
        Action: ["s3:ListBucket"],
        Resource: resource,
        Condition: { StringLike: { "s3:prefix": [prefix + "/*"] } },
      },
      {
        Effect: "Allow",
        Principal,
        Action: ["s3:ListBucket"],
        Resource: resource,
        Condition: { Null: { "s3:prefix": "true" } },
      },
      {
        Effect: "Allow",
        Principal,
        Action: isReader
          ? ["s3:GetObject"]
          : ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
        Resource: `${resource}/${prefix}/*`,
      },
    );
  }
  return { Version: "2012-10-17", Statement: statements };
}

const s3ServiceBackend = { namespace: "lab-s3", podSelector: { app: "s3" } };

export function renderVersityGw(versions: Pins) {
  const { namespace, podSelector } = s3ServiceBackend;
  const name = "s3";
  const image = imageRef(versions, "docker.io/versity/versitygw", "v1.11.0");
  return [
    { apiVersion: "v1", kind: "Namespace", metadata: { name: namespace, labels: { "kubernetes.io/metadata.name": namespace } } },
    {
      apiVersion: "v1",
      kind: "Service",
      metadata: { name, namespace },
      spec: { selector: podSelector, ports: [{ port: 9000, targetPort: 9000 }] },
    },
    {
      apiVersion: "v1",
      kind: "Pod",
      metadata: { name, namespace, labels: podSelector },
      spec: {
        automountServiceAccountToken: false,
        volumes: [
          { name: "root-secret", secret: { secretName: "s3-root", defaultMode: 0o600 } },
          // VersityGW posix needs both directories to exist before start (it chdirs into them).
          { name: "s3-objects", emptyDir: {} },
          { name: "s3-iam", emptyDir: {} },
        ],
        containers: [
          {
            name,
            image,
            command: ["/usr/local/bin/versitygw"],
            args: [
              "--port",
              ":9000",
              "--admin-port",
              "127.0.0.1:9001",
              "--iam-cache-disable",
              "--iam-dir",
              "/data/iam",
              "posix",
              "/data/vgw",
            ],
            envFrom: [{ secretRef: { name: "s3-root" } }],
            volumeMounts: [
              { name: "root-secret", mountPath: "/run/s3-root", readOnly: true },
              { name: "s3-objects", mountPath: "/data/vgw" },
              { name: "s3-iam", mountPath: "/data/iam" },
            ],
            readinessProbe: { tcpSocket: { port: 9000 }, periodSeconds: 2 },
          },
        ],
      },
    },
  ];
}

export function renderPitrManifests(
  versions: Pins,
  serviceIP: string,
  apiService: string,
  apiEndpoint: string,
  targetTime = "2026-11-28T20:52:57.377790Z",
) {
  if (![serviceIP, apiService, apiEndpoint].every(isIPv4))
    throw new Error("Expected IPv4 addresses for S3 Service, Kubernetes Service and API endpoint");
  const sourcePolicy = {
    namespace: "lab-dedicated",
    maxInstances: 1,
    maxStorage: "1Gi",
    requirePhysicalBackup: true,
    assignedStore: "tenant-a",
    credentialSecret: "archive-auth",
    assignedBackupPrefix: "s3://cnpg-lab/tenant-a",
  } as const;
  const scratchPolicy = {
    namespace: "lab-recovery",
    maxInstances: 1,
    maxStorage: "1Gi",
    requirePhysicalBackup: false,
    credentialSecret: "restore-auth",
    recovery: { store: "tenant-a", prefix: sourcePolicy.assignedBackupPrefix },
  } as const;
  const endpointURL = `http://${serviceIP}:9000`;
  const fixtures = backupFixtures(versions, serviceIP).items;
  const baseItems = render(versions, "dedicated", apiService, apiEndpoint).items as Record<string, any>[];
  const sourcePv = baseItems.find((o) => o.kind === "PersistentVolume")!;
  const recoveryPv = JSON.parse(
    JSON.stringify(sourcePv).replaceAll("lab-dedicated", "lab-recovery").replaceAll("dedicated", "recovered"),
  );
  const netpols = baseItems.filter((o) => o.kind === "NetworkPolicy");
  const instanceNetpol = netpols.find((o) => o.metadata.name === "instance")!;
  instanceNetpol.spec.egress.push(
    {
      to: [
        {
          namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": s3ServiceBackend.namespace } },
          podSelector: { matchLabels: s3ServiceBackend.podSelector },
        },
      ],
      ports: [{ protocol: "TCP", port: 9000 }],
    },
    {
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
    },
  );
  const planned = plan(
    {
      version: "v1",
      tenant: "tenant-a",
      environment: "preprod",
      app: "app",
      name: "app",
      engine: { major: 16, flavor: "standard", extensions: [] },
      placement: "dedicated",
      size: { storage: "1Gi", cpuRequest: "100m", memoryRequest: "256Mi", memoryLimit: "512Mi" },
      access: [{ namespace: "lab-dedicated", podSelector: { app: "lab-client" }, role: "app" }],
      backup: { operator: "ops", schedule: "daily", pitrDays: 7 },
      rpo: "1h",
      rto: "1h",
    },
    {
      defaultPlacement: "dedicated",
      tenantNamespace: "lab-dedicated",
      namespacePolicy: sourcePolicy,
      storageClass: "lab-local",
      retainedStorageClasses: ["lab-local"],
      egress: { apiService, apiEndpoint, s3CIDR: serviceIP + "/32", approvedS3CIDRs: [serviceIP + "/32"] },
      catalog: {
        name: catalogName,
        flavor: "standard",
        images: [{ major: 16, repository: "ghcr.io/cloudnative-pg/postgresql", tag: "16-standard-bookworm" }],
      },
      images: versions.images,
    },
    {
      namespace: "lab-dedicated",
      used: { pvcs: 0, pods: 0, cpuMillis: 0, memoryBytes: 0, storageBytes: 0, cpuLimitMillis: 0, memoryLimitBytes: 0 },
      hard: {},
    },
  );
  const sourceTarget = { ...planned.target, name: "dedicated" };
  const sourceCluster = {
    apiVersion: "postgresql.cnpg.io/v1",
    kind: "Cluster" as const,
    metadata: { name: "dedicated", namespace: "lab-dedicated", labels: { "sentbase.io/request": "phase0-pitr" } },
    spec: {
      instances: 1,
      enableSuperuserAccess: false,
      imageCatalogRef: { apiGroup: "postgresql.cnpg.io", kind: "ClusterImageCatalog", name: catalogName, major: 16 },
      storage: { storageClass: "lab-local", size: "1Gi" },
      resources: { requests: { cpu: "100m", memory: "256Mi" }, limits: { cpu: "100m", memory: "512Mi" } },
      backup: { retentionPolicy: "7d" },
      plugins: [{ name: pluginName, isWALArchiver: true, parameters: { barmanObjectName: "tenant-a" } }],
    },
  };
  const scheduledBackup = renderScheduledBackup(sourceTarget);
  const onDemandBackup = planBackupTrigger(sourceTarget, "on-demand").steps[0]!;
  const recoveryPlan = planRecovery({
    source: sourceTarget,
    sourcePolicy,
    scratch: scratchPolicy,
    name: "recovered",
    targetTime,
    parameterName: "cnpg-lab-policy",
    endpointURL,
    pathStyle: true,
    egress: { apiService, apiEndpoint, s3CIDR: serviceIP + "/32", approvedS3CIDRs: [serviceIP + "/32"], s3Port: 9000 },
    s3ServiceBackend,
  });
  return {
    fixtures,
    sourcePv,
    recoveryPv,
    netpols,
    sourceTarget,
    sourceCluster,
    scheduledBackup,
    onDemandBackup: onDemandBackup.verb === "apply" ? onDemandBackup.change.object : undefined,
    recoveryPlan,
  };
}

export async function applyPitrRecovery(plan: ReturnType<typeof planRecovery>, apply: (items: readonly object[]) => Promise<void>) {
  await apply([plan.parameter, plan.objectStore, plan.networkPolicy, plan.clusterEgress, plan.drillEgress]);
  await apply([plan.cluster]);
}

export interface BackupFailureDiagOptions {
  namespace: string;
  pod: string;
  container?: string;
  logTailLines?: number;
}

export interface SidecarContainerDiag {
  name: string;
  ready?: boolean;
  restartCount?: number;
  stateReason?: string;
  lastReason?: string;
  lastExitCode?: number;
}

export interface BackupFailureDiag {
  namespace: string;
  pod: string;
  container: string;
  podError?: "pod-unavailable";
  sidecarStatus?: SidecarContainerDiag | { missing: true };
  logFailureCodes?: string[];
  sidecarPreviousLogError?: "previous-log-unavailable";
  networkPolicies?: string[];
  networkPolicyError?: "network-policies-unavailable";
}

interface PodSelector {
  matchLabels?: Record<string, string>;
  matchExpressions?: { key: string; operator: string; values?: string[] }[];
}
function policySelectsPod(selector: PodSelector | undefined, labels: Record<string, string>): boolean {
  return !!selector &&
    Object.entries(selector.matchLabels ?? {}).every(([k, v]) => labels[k] === v) &&
    (selector.matchExpressions ?? []).every(({ key, operator, values = [] }) => {
      const present = Object.hasOwn(labels, key);
      switch (operator) {
        case "In": return present && values.includes(labels[key]!);
        case "NotIn": return !present || !values.includes(labels[key]!);
        case "Exists": return present;
        case "DoesNotExist": return !present;
        default: return false;
      }
    });
}

const knownReasons = new Set([
  "OOMKilled", "CrashLoopBackOff", "Error", "Completed", "ContainerCannotRun",
  "CreateContainerConfigError", "CreateContainerError", "ContainerStatusUnknown",
  "ErrImagePull", "ImagePullBackOff", "RunContainerError", "PodInitializing", "ContainerCreating",
]);
const safeReason = (value: unknown) => typeof value === "string" && knownReasons.has(value) ? value : undefined;
const safeCount = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : undefined;

const readyBudgetSeconds = 900;
const clusterPhases = new Map([
  ["Setting up primary", "primary-setup"],
  ["Creating a new replica", "replica-setup"],
  ["Waiting for the instances to become active", "waiting-for-instances"],
  ["Cluster in healthy state", "healthy"],
  ["Unrecoverable", "unrecoverable"],
]);
const clusterReasons = [
  ["creating-primary", /^(?:Creating|Setting up) (?:the )?primary\b|^Please wait while the primary instance is being created\b/i],
  ["waiting-for-instances", /^Waiting for (?:the )?instances\b/i],
  ["recovery-in-progress", /^(?:Recovery in progress|Recovering from|Restoring from)\b/i],
  ["job-failed", /^(?:Bootstrap|Recovery|Initdb) [Jj]ob .*failed\b/i],
] as const;
const podPhases = new Set(["Pending", "Running", "Succeeded", "Failed", "Unknown"]);

async function dedicatedReadinessDiagnostics(run: (args: string[]) => Promise<string>) {
  async function read(name: string) {
    return JSON.parse(await run(["-n", "lab-dedicated", "get", name, "-o", "json", "--request-timeout=10s"]));
  }
  const [cluster, pods] = await Promise.allSettled([read("cluster/dedicated"), read("pods")]);
  const status = cluster.status === "fulfilled" ? cluster.value?.status : undefined;
  const phaseReason = status?.phaseReason;
  const containers = (entries: unknown) => Array.isArray(entries) ? entries.slice(0, 12).map(({ state, ready, restartCount }) => {
    const code = state?.waiting ? "waiting" : state?.running ? "running" : state?.terminated ? "terminated" : "unknown";
    return {
      state: code, reason: code === "waiting" || code === "terminated" ? safeReason(state[code]?.reason) ?? "unknown" : undefined,
      ready: typeof ready === "boolean" ? ready : undefined, restarts: safeCount(restartCount),
    };
  }) : undefined;
  const items = pods.status === "fulfilled" ? pods.value?.items : undefined;
  return {
    cluster: cluster.status === "rejected" ? "cluster-unavailable" : {
      phase: clusterPhases.get(status?.phase) ?? "unknown",
      phaseReason: typeof phaseReason === "string" ? clusterReasons.find(([, pattern]) => pattern.test(phaseReason))?.[0] ?? "unknown" : "unknown",
    },
    pods: Array.isArray(items) ? items.slice(0, 20).map(pod => {
      const status = pod?.status;
      return {
        phase: podPhases.has(status?.phase) ? status.phase : "unknown",
        init: containers(status?.initContainerStatuses),
        containers: containers(status?.containerStatuses),
      };
    }) : "pods-unavailable",
  };
}

export async function waitDedicatedClusterReady(run: (args: string[], timeoutMs?: number) => Promise<string>,
  runner: "pitr" | "footprint") {
  try {
    // Allow cold image pulls on any of the three lab nodes plus time for the wait process to return.
    await run(["wait", "-n", "lab-dedicated", "--for=condition=Ready", "cluster/dedicated", `--timeout=${readyBudgetSeconds}s`],
      (readyBudgetSeconds + 60) * 1000);
  } catch {
    const diag = await dedicatedReadinessDiagnostics(run);
    throw Error(runner + " dedicated-readiness-failed diag=" + JSON.stringify(diag));
  }
}

const logFailures = [
  ["archive-retry", /retrying archive/i],
  ["s3-access-denied", /\b(?:AccessDenied|Forbidden)\b/i],
  ["connection-refused", /connection refused/i],
  ["connection-timeout", /i\/o timeout|context deadline exceeded/i],
  ["dns-failure", /no such host/i],
  ["unexpected-eof", /\bEOF\b/],
] as const;

// Project fixed fields and failure codes. Labels and log lines stay local.
export async function collectBackupFailureDiag(
  kube: (...args: string[]) => Promise<string>,
  options: BackupFailureDiagOptions,
): Promise<BackupFailureDiag> {
  const container = options.container ?? "plugin-barman-cloud";
  const tail = options.logTailLines ?? 30;
  const diag: BackupFailureDiag = { namespace: options.namespace, pod: options.pod, container };
  let podLabels: Record<string, string> | undefined;
  try {
    const pod = JSON.parse(await kube("-n", options.namespace, "get", "pod", options.pod, "-o", "json"));
    podLabels = pod?.metadata?.labels ?? {};
    const statuses = [
      ...(Array.isArray(pod?.status?.initContainerStatuses) ? pod.status.initContainerStatuses : []),
      ...(Array.isArray(pod?.status?.containerStatuses) ? pod.status.containerStatuses : []),
    ];
    const entry = statuses.find((c: { name?: string }) => c?.name === container);
    if (!entry) {
      diag.sidecarStatus = { missing: true };
    } else {
      diag.sidecarStatus = {
        name: container,
        ready: typeof entry.ready === "boolean" ? entry.ready : undefined,
        restartCount: safeCount(entry.restartCount),
        stateReason: safeReason(entry.state?.waiting?.reason ?? entry.state?.terminated?.reason),
        lastReason: safeReason(entry.lastState?.terminated?.reason ?? entry.lastState?.waiting?.reason),
        lastExitCode: safeCount(entry.lastState?.terminated?.exitCode),
      };
    }
  } catch {
    diag.podError = "pod-unavailable";
  }
  try {
    const logs = await kube(
      "-n",
      options.namespace,
      "logs",
      options.pod,
      "-c",
      container,
      "--previous",
      `--tail=${tail}`,
    );
    const lines = logs.split("\n").slice(-tail);
    diag.logFailureCodes = logFailures.filter(([, pattern]) => lines.some(line => pattern.test(line))).map(([code]) => code);
  } catch {
    diag.sidecarPreviousLogError = "previous-log-unavailable";
  }
  try {
    const list = JSON.parse(await kube("-n", options.namespace, "get", "networkpolicy", "-o", "json"));
    const items = Array.isArray(list?.items) ? list.items : [];
    const labels = podLabels;
    if (labels) {
      diag.networkPolicies = items.flatMap((policy: { metadata?: { name?: string }; spec?: { podSelector?: PodSelector } }) => {
        const name = policy.metadata?.name;
        return typeof name === "string" && /^[a-z0-9][a-z0-9.-]{0,252}$/.test(name) &&
          policySelectsPod(policy.spec?.podSelector, labels) ? [name] : [];
      }).slice(0, 20);
    }
  } catch {
    diag.networkPolicyError = "network-policies-unavailable";
  }
  return diag;
}

export class BackupWaitFailure extends Error {
  constructor(readonly code: "backup-failed" | "backup-timeout") {
    super(code);
  }
}

export async function withBackupDiagnostics<T>(
  kube: (...args: string[]) => Promise<string>, runner: "pitr" | "footprint", work: () => Promise<T>,
): Promise<T> {
  try {
    return await work();
  } catch (error) {
    const diag = await collectBackupFailureDiag(kube, { namespace: "lab-dedicated", pod: "dedicated-1" });
    const code = error instanceof BackupWaitFailure ? error.code : "backup-check-failed";
    throw new Error(runner + " " + code + " diag=" + JSON.stringify(diag));
  }
}

export function waitPitrBackup<T extends { phase?: string }>(
  kube: (...args: string[]) => Promise<string>, getStatus: () => Promise<T | undefined>,
): Promise<T> {
  return withBackupDiagnostics(kube, "pitr", async () => {
    const deadline = Date.now() + 240_000;
    while (Date.now() < deadline) {
      const status = await getStatus();
      if (status?.phase === "completed") return status;
      if (status?.phase === "failed") throw new BackupWaitFailure("backup-failed");
      await sleep(2000);
    }
    throw new BackupWaitFailure("backup-timeout");
  });
}

export interface PitrFlowDeps {
  setupS3AndTestIdentities(): Promise<{
    writer1KeySha256: string;
    writer2KeySha256: string;
    readerKeySha256: string;
    writerPutAssigned: number;
    readerGetAssigned: number;
    readerPutAssigned: { status: number; code?: string };
    readerGetForeign: { status: number; code?: string };
    readerListForeign: { status: number; code?: string };
    secretMountMode: string;
  }>;
  runBaseBackupAndMarkers(): Promise<{
    scheduledBackupName: string;
    scheduledBackupId: string;
    onDemandBackupId: string;
    markerAInsertedAt: string;
    targetTime: string;
    markerBInsertedAt: string;
    archivedWalAfterB: string;
  }>;
  recoverInScratchAndVerify(targetTime: string): Promise<{
    namespace: string;
    clusterName: string;
    credentialSecret: string;
    markerACount: number;
    markerBCount: number;
  }>;
  rotateAndRevokeWriteKey(): Promise<{
    newKeyPutStatus: number;
    readerVerifyStatus: number;
    revokedOldKeyStatus: number;
    walArchivedAfterRevoke: string;
    sourcePodUidBefore: string;
    sourcePodUidAfter: string;
    restartsBefore: number;
    restartsAfter: number;
  }>;
  writeReceipt(filename: string, receipt: unknown): Promise<void>;
}

export async function runPitrFlow(deps: PitrFlowDeps) {
  const s3 = await deps.setupS3AndTestIdentities();
  if (
    s3.writerPutAssigned !== 200 ||
    s3.readerGetAssigned !== 200 ||
    s3.readerPutAssigned.status !== 403 ||
    s3.readerGetForeign.status !== 403 ||
    s3.readerListForeign.status !== 403 ||
    s3.secretMountMode !== "600"
  ) {
    throw new Error("S3 identity scoping or 0600 Secret mount verification failed");
  }
  await deps.writeReceipt("pitr-s3-isolation.json", s3);

  const backupAndMarkers = await deps.runBaseBackupAndMarkers();
  const recovery = await deps.recoverInScratchAndVerify(backupAndMarkers.targetTime);
  if (recovery.markerACount !== 1 || recovery.markerBCount !== 0) {
    throw new Error(`PITR marker verification failed: A=${recovery.markerACount}, B=${recovery.markerBCount}`);
  }
  const recoveryReceipt = { ...backupAndMarkers, recovery, passed: true };
  await deps.writeReceipt("pitr-recovery.json", recoveryReceipt);

  const rotation = await deps.rotateAndRevokeWriteKey();
  if (
    rotation.newKeyPutStatus !== 200 ||
    rotation.readerVerifyStatus !== 200 ||
    rotation.revokedOldKeyStatus !== 403 ||
    rotation.sourcePodUidBefore !== rotation.sourcePodUidAfter ||
    rotation.restartsAfter !== rotation.restartsBefore ||
    !/^[0-9A-F]{24}$/.test(rotation.walArchivedAfterRevoke)
  ) {
    throw new Error("S3 write-key rotation or post-revocation WAL archiving verification failed");
  }
  const rotationReceipt = {
    writer1KeySha256: s3.writer1KeySha256,
    writer2KeySha256: s3.writer2KeySha256,
    ...rotation,
    passed: true,
  };
  await deps.writeReceipt("pitr-rotation.json", rotationReceipt);

  const summary = {
    s3,
    recovery: recoveryReceipt,
    rotation: rotationReceipt,
    passed: true,
  };
  await deps.writeReceipt("pitr-summary.json", summary);
  return summary;
}

async function create0600Secret(
  target: string[],
  scratch: string,
  namespace: string,
  name: string,
  entries: Record<string, string>,
) {
  const secretDir = await mkdtemp(join(scratch, "secret-"));
  try {
    const fileArgs: string[] = [];
    for (const [k, v] of Object.entries(entries)) {
      const p = join(secretDir, k);
      await writeFile(p, v, { mode: 0o600, flag: "wx" });
      fileArgs.push(`--from-file=${k}=${p}`);
    }
    await runLabKubectl(target, [
      "-n",
      namespace,
      " delete",
      "secret",
      name,
      "--ignore-not-found",
    ].map((s) => s.trim()));
    await runLabKubectl(target, ["-n", namespace, "create", "secret", "generic", name, ...fileArgs]);
  } finally {
    await rm(secretDir, { recursive: true, force: true });
  }
}

async function withS3PortForward<T>(target: string[], action: () => Promise<T>): Promise<T> {
  await readGuard(target);
  await liveIdentity();
  const child = spawn(
    "kubectl",
    [...target, "-n", "lab-s3", "port-forward", "pod/s3", "19000:9000", "19001:9001"],
    { env: childEnv, stdio: ["ignore", "pipe", "ignore"] },
  );
  try {
    let ready = false;
    for (let i = 0; i < 30; i++) {
      try {
        const r = await fetch("http://127.0.0.1:19000/", { signal: AbortSignal.timeout(1000) });
        if (r.status > 0) {
          ready = true;
          break;
        }
      } catch {
        await sleep(300);
      }
    }
    if (!ready) throw new Error("Timed out waiting for lab-s3 port-forward");
    return await action();
  } finally {
    child.kill("SIGTERM");
  }
}

async function s3Call(
  credentials: S3Credential,
  method: string,
  path: string,
  body = "",
  admin = false,
) {
  const host = admin ? "127.0.0.1:19001" : "127.0.0.1:19000";
  const req = signS3Request({ method, host, path, body, credentials });
  const r = await fetch(req.url, {
    method: req.method,
    headers: req.headers,
    ...(body ? { body } : {}),
    signal: AbortSignal.timeout(15_000),
  });
  const text = await r.text();
  return { status: r.status, code: text.match(/<Code>([^<]+)<\/Code>/)?.[1], body: text };
}

async function main() {
  const target = explicitTarget(process.argv.slice(2));
  await readGuard(target);
  await liveIdentity();
  await preflight();
  const versions = await pins();
  await installReleases(target, false);

  const scratch = await mkdtemp(join(dir, "pitr-lab-"));
  const guardedKube = async (args: string[], timeoutMs?: number) => {
    await preflight();
    return runLabKubectl(target, args, undefined, timeoutMs);
  };
  const kube = (...args: string[]) => guardedKube(args);
  const applyList = async (items: readonly object[]) => {
    const p = join(scratch, "apply.json");
    await atomic(p, JSON.stringify({ apiVersion: "v1", kind: "List", items }));
    await kube("apply", "--server-side", "--force-conflicts", "-f", p);
  };
  const mint = (): S3Credential => ({
    accessKeyId: randomBytes(12).toString("hex"),
    secretAccessKey: randomBytes(32).toString("hex"),
  });
  const ids = {
    root: mint(),
    writer1: mint(),
    writer2: mint(),
    reader: mint(),
  };

  try {
    for (const ns of ["lab-s3", "lab-dedicated", "lab-recovery", "lab-control"]) {
      await applyList([
        { apiVersion: "v1", kind: "Namespace", metadata: { name: ns, labels: { "kubernetes.io/metadata.name": ns } } },
      ]);
    }
    await kube("-n", "lab-s3", "delete", "pod", "s3", "--wait=true", "--ignore-not-found");
    await create0600Secret(target, scratch, "lab-s3", "s3-root", {
      ROOT_ACCESS_KEY: ids.root.accessKeyId,
      ROOT_SECRET_KEY: ids.root.secretAccessKey,
    });
    await applyList(renderVersityGw(versions));
    await kube("wait", "-n", "lab-s3", "--for=condition=Ready", "pod/s3", "--timeout=180s");

    const serviceIP = (await kube("-n", "lab-s3", "get", "service", "s3", "-o", "jsonpath={.spec.clusterIP}")).trim();
    const apiService = (await kube("get", "service", "kubernetes", "-o", "jsonpath={.spec.clusterIP}")).trim();
    const apiEndpoint = (
      await kube(
        "get",
        "node",
        context + "-server-0",
        "-o",
        'jsonpath={.status.addresses[?(@.type=="InternalIP")].address}',
      )
    ).trim();

    const sql = (ns: string, pod: string, query: string) =>
      kube(
        "-n",
        ns,
        "exec",
        pod,
        "-c",
        "postgres",
        "--",
        "psql",
        "-d",
        "app",
        "-XqAt",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        query,
      );
    type BackupStatus = { phase?: string; backupId?: string };
    const waitBackup = (name: string) => waitPitrBackup<BackupStatus>(kube, async () => {
      const raw = JSON.parse(await kube("-n", "lab-dedicated", "get", "backup", name, "-o", "json"));
      return raw.status;
    });
    const waitScheduledBackup = (scheduledName: string) => waitPitrBackup<BackupStatus>(kube, async () => {
      const list = JSON.parse(await kube("-n", "lab-dedicated", "get", "backup", "-o", "json"));
      const owned = (list.items ?? []).find(
        (b: { metadata?: { name?: string; ownerReferences?: { kind?: string; name?: string }[] }; status?: BackupStatus }) =>
          b.metadata?.name !== "on-demand" &&
          (b.metadata?.ownerReferences?.some((o) => o.kind === "ScheduledBackup" && o.name === scheduledName) ||
            b.metadata?.name?.startsWith(scheduledName + "-")),
      );
      return owned?.status;
    });
    const switchAndWait = async () => {
      const seg = (await sql("lab-dedicated", "dedicated-1", "SELECT pg_walfile_name(pg_current_wal_insert_lsn())")).trim();
      await sql("lab-dedicated", "dedicated-1", "SELECT pg_switch_wal()");
      for (let i = 0; i < 100; i++) {
        const last = (await sql("lab-dedicated", "dedicated-1", "SELECT last_archived_wal FROM pg_stat_archiver")).trim();
        if (last >= seg && /^[0-9A-F]{24}$/.test(last)) return last;
        await sleep(1500);
      }
      throw new Error("WAL archive timed out: " + seg);
    };

    await runPitrFlow({
      async setupS3AndTestIdentities() {
        await create0600Secret(target, scratch, "lab-dedicated", "archive-auth", ids.writer1);
        await create0600Secret(target, scratch, "lab-recovery", "restore-auth", ids.reader);
        const secretMountMode = (
          await kube("-n", "lab-s3", "exec", "s3", "--", "stat", "-Lc", "%a", "/run/s3-root/ROOT_ACCESS_KEY")
        ).trim();
        return withS3PortForward(target, async () => {
          for (const cred of [ids.writer1, ids.writer2, ids.reader]) {
            const xml = `<Account><Access>${cred.accessKeyId}</Access><Secret>${cred.secretAccessKey}</Secret><Role>user</Role></Account>`;
            const res = await s3Call(ids.root, "PATCH", "/create-user", xml, true);
            if (res.status >= 300) throw new Error("VersityGW create-user failed: " + res.status);
          }
          const mkBucket = await s3Call(ids.root, "PUT", "/cnpg-lab");
          if (mkBucket.status >= 300) throw new Error("VersityGW bucket create failed: " + mkBucket.status);
          const policy = buildBucketPolicy(
            "cnpg-lab",
            "tenant-a",
            [ids.writer1.accessKeyId, ids.writer2.accessKeyId],
            ids.reader.accessKeyId,
          );
          const setPolicy = await s3Call(ids.root, "PUT", "/cnpg-lab?policy", JSON.stringify(policy));
          if (setPolicy.status >= 300) throw new Error("VersityGW bucket policy failed: " + setPolicy.status);
          await s3Call(ids.root, "PUT", "/cnpg-lab/tenant-b/control", "foreign");
          const writerPut = await s3Call(ids.writer1, "PUT", "/cnpg-lab/tenant-a/control", "assigned");
          const readerGet = await s3Call(ids.reader, "GET", "/cnpg-lab/tenant-a/control");
          const readerPut = await s3Call(ids.reader, "PUT", "/cnpg-lab/tenant-a/forbidden", "write-attempt");
          const readerForeignGet = await s3Call(ids.reader, "GET", "/cnpg-lab/tenant-b/control");
          const readerForeignList = await s3Call(ids.reader, "GET", "/cnpg-lab?list-type=2&prefix=tenant-b%2F");
          return {
            writer1KeySha256: hash(ids.writer1.accessKeyId),
            writer2KeySha256: hash(ids.writer2.accessKeyId),
            readerKeySha256: hash(ids.reader.accessKeyId),
            writerPutAssigned: writerPut.status,
            readerGetAssigned: readerGet.status,
            readerPutAssigned: { status: readerPut.status, code: readerPut.code },
            readerGetForeign: { status: readerForeignGet.status, code: readerForeignGet.code },
            readerListForeign: { status: readerForeignList.status, code: readerForeignList.code },
            secretMountMode,
          };
        });
      },
      async runBaseBackupAndMarkers() {
        const manifests = renderPitrManifests(versions, serviceIP, apiService, apiEndpoint);
        await kube("-n", "lab-dedicated", "delete", "scheduledbackup", "dedicated", "--ignore-not-found");
        await kube("-n", "lab-dedicated", "delete", "backup", "--all", "--ignore-not-found");
        await kube("-n", "lab-dedicated", "delete", "cluster", "dedicated", "--wait=true", "--ignore-not-found");
        await kube("-n", "lab-recovery", "delete", "cluster", "recovered", "--wait=true", "--ignore-not-found");
        await kube("-n", "lab-dedicated", "delete", "pvc", "dedicated-1", "--wait=true", "--ignore-not-found");
        await kube("-n", "lab-recovery", "delete", "pvc", "recovered-1", "--wait=true", "--ignore-not-found");
        await kube("delete", "pv", "lab-dedicated", "lab-recovery", "--ignore-not-found");
        await prepareNodeLocalDir(context + "-agent-1", "/var/lib/cnpg-lab/dedicated", { clean: true });
        await prepareNodeLocalDir(context + "-agent-1", "/var/lib/cnpg-lab/recovered", { clean: true });
        await applyList([
          ...manifests.fixtures,
          manifests.sourcePv,
          manifests.recoveryPv,
          ...manifests.netpols,
          manifests.sourceCluster,
        ]);
        await waitDedicatedClusterReady(guardedKube, "pitr");
        await applyList([manifests.scheduledBackup]);
        const scheduledStatus = await waitScheduledBackup(manifests.scheduledBackup.metadata.name);
        await applyList([manifests.onDemandBackup!]);
        const status = await waitBackup("on-demand");
        await sql(
          "lab-dedicated",
          "dedicated-1",
          "CREATE TABLE IF NOT EXISTS drill_markers (marker text primary key, inserted_at timestamptz default clock_timestamp())",
        );
        const markerAInsertedAt = (
          await sql("lab-dedicated", "dedicated-1", "INSERT INTO drill_markers(marker) VALUES ('A') RETURNING inserted_at")
        ).trim();
        await sleep(500);
        const targetTime = (
          await sql(
            "lab-dedicated",
            "dedicated-1",
            "SELECT to_char(clock_timestamp() at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')",
          )
        ).trim();
        await sleep(500);
        const markerBInsertedAt = (
          await sql("lab-dedicated", "dedicated-1", "INSERT INTO drill_markers(marker) VALUES ('B') RETURNING inserted_at")
        ).trim();
        const archivedWalAfterB = await switchAndWait();
        return {
          scheduledBackupName: manifests.scheduledBackup.metadata.name,
          scheduledBackupId: String(scheduledStatus.backupId ?? manifests.scheduledBackup.metadata.name),
          onDemandBackupId: String(status.backupId ?? "on-demand"),
          markerAInsertedAt,
          targetTime,
          markerBInsertedAt,
          archivedWalAfterB,
        };
      },
      async recoverInScratchAndVerify(targetTime) {
        const manifests = renderPitrManifests(versions, serviceIP, apiService, apiEndpoint, targetTime);
        await applyPitrRecovery(manifests.recoveryPlan, applyList);
        await kube("wait", "-n", "lab-recovery", "--for=condition=Ready", "cluster/recovered", "--timeout=300s");
        const counts = (
          await sql(
            "lab-recovery",
            "recovered-1",
            "SELECT count(*) FILTER (WHERE marker='A'), count(*) FILTER (WHERE marker='B') FROM drill_markers",
          )
        ).trim();
        const [a, b] = counts.split("|").map(Number);
        return {
          namespace: "lab-recovery",
          clusterName: "recovered",
          credentialSecret: "restore-auth",
          markerACount: a ?? -1,
          markerBCount: b ?? -1,
        };
      },
      async rotateAndRevokeWriteKey() {
        const podBefore = JSON.parse(await kube("-n", "lab-dedicated", "get", "pod", "dedicated-1", "-o", "json"));
        const sourcePodUidBefore = String(podBefore.metadata.uid);
        const restartsBefore = [...(podBefore.status?.initContainerStatuses ?? []), ...(podBefore.status?.containerStatuses ?? [])].reduce(
          (sum: number, c: { restartCount?: number }) => sum + (c.restartCount ?? 0),
          0,
        );
        await create0600Secret(target, scratch, "lab-dedicated", "archive-auth", ids.writer2);
        const { newKeyPutStatus, readerVerifyStatus, revokedOldKeyStatus } = await withS3PortForward(
          target,
          async () => {
            const put = await s3Call(ids.writer2, "PUT", "/cnpg-lab/tenant-a/rotation-check", "rotated");
            const get = await s3Call(ids.reader, "GET", "/cnpg-lab/tenant-a/rotation-check");
            const del = await s3Call(
              ids.root,
              "PATCH",
              `/delete-user?access=${encodeURIComponent(ids.writer1.accessKeyId)}`,
              "",
              true,
            );
            if (del.status >= 300) throw new Error("Failed to revoke old writer key: " + del.status);
            const oldGet = await s3Call(ids.writer1, "GET", "/cnpg-lab/tenant-a/control");
            return {
              newKeyPutStatus: put.status,
              readerVerifyStatus: get.status,
              revokedOldKeyStatus: oldGet.status,
            };
          },
        );
        await sql(
          "lab-dedicated",
          "dedicated-1",
          "INSERT INTO drill_markers(marker) VALUES ('after-rotation') ON CONFLICT DO NOTHING",
        );
        const walArchivedAfterRevoke = await switchAndWait();
        const podAfter = JSON.parse(await kube("-n", "lab-dedicated", "get", "pod", "dedicated-1", "-o", "json"));
        const sourcePodUidAfter = String(podAfter.metadata.uid);
        const restartsAfter = [...(podAfter.status?.initContainerStatuses ?? []), ...(podAfter.status?.containerStatuses ?? [])].reduce(
          (sum: number, c: { restartCount?: number }) => sum + (c.restartCount ?? 0),
          0,
        );
        return {
          newKeyPutStatus,
          readerVerifyStatus,
          revokedOldKeyStatus,
          walArchivedAfterRevoke,
          sourcePodUidBefore,
          sourcePodUidAfter,
          restartsBefore,
          restartsAfter,
        };
      },
      async writeReceipt(filename, receipt) {
        await atomic(join(dir, filename), JSON.stringify(receipt, null, 2));
      },
    });
  } finally {
    await rm(scratch, { recursive: true, force: true });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  exclusive(() => withDefaultConfigStamp(main)).catch(fail);
