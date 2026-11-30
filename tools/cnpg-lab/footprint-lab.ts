import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { planBackupTrigger } from "@sentropic/sentbase-cloudnative/platform";
import { catalog, catalogName, pluginName } from "./admission.js";
import { backupFixtures } from "./backup-fixtures.js";
import {
  atomic,
  childEnv,
  context,
  dir,
  exclusive,
  fail,
  pins,
  preflight,
  type Pins,
} from "./common.js";
import { explicitTarget, readGuard, runLabKubectl } from "./guard.js";
import { liveIdentity, prepareNodeLocalDir } from "./identity.js";
import { installReleases } from "./install.js";
import { withDefaultConfigStamp } from "./k3d.js";
import { collectBackupFailureDiag, renderVersityGw, signS3Request, type S3Credential } from "./pitr-lab.js";

export const defaultIntervalMs = 15_000;
export const defaultSampleCount = 40; // 40 * 15s = 600s (10 min)
export const footprintMarginPolicy =
  "p95 * 1.25 (+25% headroom above p95) rounded up to the next 5m CPU (floor 15m for postgres, 10m for plugin-barman-cloud) and the next 16Mi memory (floor 64Mi for postgres, 32Mi for plugin-barman-cloud), sized for k8s lane nodes already reserved at 78% and 90% CPU.";

export interface ContainerSample {
  namespace: string;
  pod: string;
  container: string;
  cpuMillis: number;
  memoryBytes: number;
  memoryMiB: number;
}

export interface MetricDistribution {
  p50: number;
  p95: number;
  max: number;
}

export interface ProposedRequest {
  cpuRequest: string;
  memoryRequest: string;
  cpuMillis: number;
  memoryMiB: number;
  marginFactor: 1.25;
  cpuRoundStepMillis: 5;
  memoryRoundStepMiB: 16;
  marginPolicy: string;
}

export interface ContainerFootprintSummary {
  key: string;
  namespace: string;
  pod: string;
  container: string;
  sampleCount: number;
  cpuMillis: MetricDistribution;
  memoryMiB: MetricDistribution;
  memoryBytes: MetricDistribution;
  proposedMinimalRequest: ProposedRequest;
}

function parseCpuToken(token: string): number {
  if (/^\d+m$/.test(token)) return Number.parseInt(token.slice(0, -1), 10);
  if (/^\d+$/.test(token)) return Number.parseInt(token, 10) * 1000;
  throw new Error("Invalid kubectl top CPU token: " + token);
}

function parseMemoryToken(token: string): number {
  const match = token.match(/^(\d+)(Ki|Mi|Gi|Ti)?$/);
  if (!match) throw new Error("Invalid kubectl top memory token: " + token);
  const value = Number.parseInt(match[1]!, 10);
  const unit = match[2];
  const scale =
    unit === "Ki"
      ? 1024
      : unit === "Mi"
        ? 1024 ** 2
        : unit === "Gi"
          ? 1024 ** 3
          : unit === "Ti"
            ? 1024 ** 4
            : 1;
  return value * scale;
}

export function parseTopContainers(output: string, defaultNamespace = "default"): ContainerSample[] {
  const rows: ContainerSample[] = [];
  for (const rawLine of output.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || /^NAMESPACE\s+POD\b|^POD\s+NAME\b/i.test(line)) continue;
    const parts = line.split(/\s+/);
    let namespace: string, pod: string, container: string, cpuToken: string, memToken: string;
    if (parts.length === 5) {
      [namespace, pod, container, cpuToken, memToken] = parts as [string, string, string, string, string];
    } else if (parts.length === 4) {
      namespace = defaultNamespace;
      [pod, container, cpuToken, memToken] = parts as [string, string, string, string];
    } else {
      throw new Error("Malformed kubectl top --containers row: " + line);
    }
    const cpuMillis = parseCpuToken(cpuToken);
    const memoryBytes = parseMemoryToken(memToken);
    const memoryMiB = Math.ceil(memoryBytes / 1024 ** 2);
    rows.push({ namespace, pod, container, cpuMillis, memoryBytes, memoryMiB });
  }
  return rows;
}

export function percentile(values: readonly number[], p: number): number {
  if (!values.length) throw new Error("Cannot compute percentile of empty sample set");
  if (p <= 0 || p > 100) throw new Error("Percentile must be in (0, 100]");
  const sorted = [...values].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[index]!;
}

function roundUp(value: number, step: number, floor: number): number {
  const scaled = Math.max(floor, Math.ceil(value));
  return Math.ceil(scaled / step) * step;
}

export function proposeMinimalRequest(
  container: string,
  p95CpuMillis: number,
  p95MemoryMiB: number,
): ProposedRequest {
  if (!Number.isFinite(p95CpuMillis) || p95CpuMillis < 0 || !Number.isFinite(p95MemoryMiB) || p95MemoryMiB < 0)
    throw new Error("Expected non-negative p95 CPU and memory observations");
  const isPostgres = container === "postgres";
  const cpuFloor = isPostgres ? 15 : 10;
  const memFloor = isPostgres ? 64 : 32;
  const cpuMillis = roundUp(p95CpuMillis * 1.25, 5, cpuFloor);
  const memoryMiB = roundUp(p95MemoryMiB * 1.25, 16, memFloor);
  return {
    cpuRequest: `${cpuMillis}m`,
    memoryRequest: `${memoryMiB}Mi`,
    cpuMillis,
    memoryMiB,
    marginFactor: 1.25,
    cpuRoundStepMillis: 5,
    memoryRoundStepMiB: 16,
    marginPolicy: footprintMarginPolicy,
  };
}

function distribution(values: readonly number[]): MetricDistribution {
  return {
    p50: percentile(values, 50),
    p95: percentile(values, 95),
    max: Math.max(...values),
  };
}

export function summarizeContainerSamples(
  snapshots: readonly (readonly ContainerSample[])[],
): ContainerFootprintSummary[] {
  const grouped = new Map<string, ContainerSample[]>();
  for (const snapshot of snapshots) {
    for (const sample of snapshot) {
      const key = `${sample.namespace}/${sample.pod}/${sample.container}`;
      const list = grouped.get(key) ?? [];
      list.push(sample);
      grouped.set(key, list);
    }
  }
  return [...grouped.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([key, list]) => {
      const first = list[0]!;
      const cpu = distribution(list.map((s) => s.cpuMillis));
      const memMiB = distribution(list.map((s) => s.memoryMiB));
      const memBytes = distribution(list.map((s) => s.memoryBytes));
      return {
        key,
        namespace: first.namespace,
        pod: first.pod,
        container: first.container,
        sampleCount: list.length,
        cpuMillis: cpu,
        memoryMiB: memMiB,
        memoryBytes: memBytes,
        proposedMinimalRequest: proposeMinimalRequest(first.container, cpu.p95, memMiB.p95),
      };
    });
}

export function renderFootprintClusters(versions: Pins) {
  const group = "postgresql.cnpg.io";
  const apiVersion = group + "/v1";
  const pg17Namespace = "lab-footprint-pg17";
  const pg16Namespace = "lab-dedicated";
  return {
    catalog: catalog(versions, "standard"),
    pg16Namespace: {
      apiVersion: "v1",
      kind: "Namespace",
      metadata: { name: pg16Namespace, labels: { "kubernetes.io/metadata.name": pg16Namespace } },
    },
    pg16Pv: {
      apiVersion: "v1",
      kind: "PersistentVolume",
      metadata: { name: pg16Namespace },
      spec: {
        capacity: { storage: "1Gi" },
        accessModes: ["ReadWriteOnce"],
        storageClassName: "lab-local",
        persistentVolumeReclaimPolicy: "Retain",
        claimRef: { namespace: pg16Namespace, name: "dedicated-1" },
        local: { path: "/var/lib/cnpg-lab/dedicated" },
        nodeAffinity: {
          required: {
            nodeSelectorTerms: [
              {
                matchExpressions: [
                  { key: "kubernetes.io/hostname", operator: "In", values: [context + "-agent-1"] },
                ],
              },
            ],
          },
        },
      },
    },
    pg17Namespace: {
      apiVersion: "v1",
      kind: "Namespace",
      metadata: { name: pg17Namespace, labels: { "kubernetes.io/metadata.name": pg17Namespace } },
    },
    pg17Pv: {
      apiVersion: "v1",
      kind: "PersistentVolume",
      metadata: { name: "lab-footprint-pg17" },
      spec: {
        capacity: { storage: "1Gi" },
        accessModes: ["ReadWriteOnce"],
        storageClassName: "lab-local",
        persistentVolumeReclaimPolicy: "Retain",
        claimRef: { namespace: pg17Namespace, name: "pg17-standard-1" },
        local: { path: "/var/lib/cnpg-lab/pool" },
        nodeAffinity: {
          required: {
            nodeSelectorTerms: [
              {
                matchExpressions: [
                  { key: "kubernetes.io/hostname", operator: "In", values: [context + "-server-0"] },
                ],
              },
            ],
          },
        },
      },
    },
    pg17Cluster: {
      apiVersion,
      kind: "Cluster",
      metadata: { name: "pg17-standard", namespace: pg17Namespace, labels: { "sentbase.io/request": "footprint-pg17" } },
      spec: {
        instances: 1,
        enableSuperuserAccess: false,
        imageCatalogRef: { apiGroup: group, kind: "ClusterImageCatalog", name: catalogName, major: 17 },
        storage: { storageClass: "lab-local", size: "1Gi" },
        resources: { requests: { cpu: "50m", memory: "128Mi" }, limits: { cpu: "500m", memory: "512Mi" } },
      },
    },
    pg16Cluster: {
      apiVersion,
      kind: "Cluster",
      metadata: { name: "dedicated", namespace: pg16Namespace, labels: { "sentbase.io/request": "footprint-pg16" } },
      spec: {
        instances: 1,
        enableSuperuserAccess: false,
        imageCatalogRef: { apiGroup: group, kind: "ClusterImageCatalog", name: catalogName, major: 16 },
        storage: { storageClass: "lab-local", size: "1Gi" },
        resources: { requests: { cpu: "50m", memory: "128Mi" }, limits: { cpu: "500m", memory: "512Mi" } },
        plugins: [{ name: pluginName, isWALArchiver: true, parameters: { barmanObjectName: "tenant-a" } }],
      },
    },
  };
}

export interface BackupSamplingDeps {
  sampleTop(): Promise<string>;
  getBackupPhase(): Promise<string | undefined>;
  sleepFn?: (ms: number) => Promise<void>;
  pollIntervalMs?: number;
  postCompletionSamples?: number;
  postCompletionIntervalMs?: number;
  minScrapeCount?: number;
  scrapeIntervalMs?: number;
}

export async function collectBackupSamples(deps: BackupSamplingDeps): Promise<string[]> {
  const sleepFn = deps.sleepFn ?? ((ms: number) => sleep(ms));
  const pollIntervalMs = deps.pollIntervalMs ?? 2000;
  const postCompletionSamples = deps.postCompletionSamples ?? 2;
  const postCompletionIntervalMs = deps.postCompletionIntervalMs ?? 10_000;
  const minScrapeCount = deps.minScrapeCount ?? 2;
  const scrapeIntervalMs = deps.scrapeIntervalMs ?? defaultIntervalMs;
  const minElapsedMs = minScrapeCount * scrapeIntervalMs;

  const samples: string[] = [];
  let completed = false;
  let elapsedMs = 0;
  for (let i = 0; i < 120; i++) {
    samples.push(await deps.sampleTop());
    const phase = await deps.getBackupPhase();
    if (phase === "completed") {
      completed = true;
      break;
    }
    if (phase === "failed") throw new Error("Footprint backup failed");
    await sleepFn(pollIntervalMs);
    elapsedMs += pollIntervalMs;
  }
  if (!completed) throw new Error("Footprint backup timed out");

  let postCount = 0;
  while (postCount < postCompletionSamples || elapsedMs < minElapsedMs) {
    await sleepFn(postCompletionIntervalMs);
    elapsedMs += postCompletionIntervalMs;
    samples.push(await deps.sampleTop());
    postCount++;
  }
  return samples;
}

export interface FootprintStudyDeps {
  sampleTop(): Promise<string>;
  runBackupWithSampling(): Promise<readonly string[]>;
  writeReceipt(filename: string, report: unknown): Promise<void>;
  sleepFn?: (ms: number) => Promise<void>;
  sampleCount?: number;
  intervalMs?: number;
}

export async function runFootprintStudy(deps: FootprintStudyDeps) {
  const sampleCount = deps.sampleCount ?? defaultSampleCount;
  const intervalMs = deps.intervalMs ?? defaultIntervalMs;
  const sleepFn = deps.sleepFn ?? ((ms: number) => sleep(ms));
  if (!Number.isSafeInteger(sampleCount) || sampleCount < 1 || !Number.isSafeInteger(intervalMs) || intervalMs < 0)
    throw new Error("Invalid footprint sampling cadence");

  const idleSnapshots: ContainerSample[][] = [];
  for (let i = 0; i < sampleCount; i++) {
    if (i > 0 && intervalMs > 0) await sleepFn(intervalMs);
    const raw = await deps.sampleTop();
    idleSnapshots.push(parseTopContainers(raw));
  }
  const idleContainers = summarizeContainerSamples(idleSnapshots);

  const backupRawSamples = await deps.runBackupWithSampling();
  const backupSnapshots = backupRawSamples.map((raw) => parseTopContainers(raw));
  const duringBackupContainers = summarizeContainerSamples(backupSnapshots);

  const pg16Idle = idleContainers.find((c) => c.namespace === "lab-dedicated" && c.container === "postgres");
  const pg17Idle = idleContainers.find((c) => c.pod.startsWith("pg17-standard") && c.container === "postgres");
  const sidecarIdle = idleContainers.find(
    (c) => c.namespace === "lab-dedicated" && c.container === "plugin-barman-cloud",
  );
  const sidecarBackup = duringBackupContainers.find(
    (c) => c.namespace === "lab-dedicated" && c.container === "plugin-barman-cloud",
  );
  if (!pg16Idle || !pg17Idle || !sidecarIdle || !sidecarBackup) {
    throw new Error("Missing required PG16, PG17 or Barman sidecar container metrics in footprint study");
  }

  const report = {
    cadence: {
      intervalSeconds: intervalMs / 1000,
      sampleCount,
      totalDurationSeconds: (sampleCount * intervalMs) / 1000,
    },
    nodeCapacityContext: {
      targetCluster: "poc-ca",
      existingNodeCpuReservationPct: [78, 90],
      marginPolicy: footprintMarginPolicy,
    },
    highlights: {
      pg16StandardIdle: pg16Idle,
      pg17StandardIdle: pg17Idle,
      barmanSidecarIdle: sidecarIdle,
      barmanSidecarDuringBackup: sidecarBackup,
    },
    idleContainers,
    duringBackupContainers,
  };
  await deps.writeReceipt("footprint-report.json", report);
  return report;
}

async function ensureFootprintS3(
  target: string[],
  scratch: string,
  versions: Pins,
  kube: (...args: string[]) => Promise<string>,
  applyList: (items: readonly object[]) => Promise<void>,
) {
  await applyList([
    { apiVersion: "v1", kind: "Namespace", metadata: { name: "lab-s3", labels: { "kubernetes.io/metadata.name": "lab-s3" } } },
    { apiVersion: "v1", kind: "Namespace", metadata: { name: "lab-dedicated", labels: { "kubernetes.io/metadata.name": "lab-dedicated" } } },
    { apiVersion: "v1", kind: "Namespace", metadata: { name: "lab-recovery", labels: { "kubernetes.io/metadata.name": "lab-recovery" } } },
  ]);
  let hasS3 = false;
  try {
    await kube("-n", "lab-s3", "get", "pod", "s3");
    await kube("-n", "lab-dedicated", "get", "secret", "archive-auth");
    await kube("-n", "lab-dedicated", "get", "objectstore", "tenant-a");
    hasS3 = true;
  } catch {
    hasS3 = false;
  }
  if (!hasS3) {
    const rootCred: S3Credential = {
      accessKeyId: randomBytes(12).toString("hex"),
      secretAccessKey: randomBytes(32).toString("hex"),
    };
    const createSecret = async (ns: string, name: string, entries: Record<string, string>) => {
      const secretDir = await mkdtemp(join(scratch, "secret-"));
      try {
        const fileArgs: string[] = [];
        for (const [k, v] of Object.entries(entries)) {
          const p = join(secretDir, k);
          await writeFile(p, v, { mode: 0o600, flag: "wx" });
          fileArgs.push(`--from-file=${k}=${p}`);
        }
        await kube("-n", ns, "delete", "secret", name, "--ignore-not-found");
        await kube("-n", ns, "create", "secret", "generic", name, ...fileArgs);
      } finally {
        await rm(secretDir, { recursive: true, force: true });
      }
    };
    await kube("-n", "lab-s3", "delete", "pod", "s3", "--wait=true", "--ignore-not-found");
    await createSecret("lab-s3", "s3-root", {
      ROOT_ACCESS_KEY: rootCred.accessKeyId,
      ROOT_SECRET_KEY: rootCred.secretAccessKey,
    });
    await createSecret("lab-dedicated", "archive-auth", rootCred);
    await createSecret("lab-recovery", "restore-auth", rootCred);
    await applyList(renderVersityGw(versions));
    await kube("wait", "-n", "lab-s3", "--for=condition=Ready", "pod/s3", "--timeout=180s");
    await readGuard(target);
    await liveIdentity();
    const child = spawn(
      "kubectl",
      [...target, "-n", "lab-s3", "port-forward", "pod/s3", "19000:9000"],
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
      const req = signS3Request({
        method: "PUT",
        host: "127.0.0.1:19000",
        path: "/cnpg-lab",
        credentials: rootCred,
      });
      const res = await fetch(req.url, {
        method: req.method,
        headers: req.headers,
        signal: AbortSignal.timeout(15_000),
      });
      if (res.status >= 300 && res.status !== 409)
        throw new Error("VersityGW bucket create failed: " + res.status);
    } finally {
      child.kill("SIGTERM");
    }
    const serviceIP = (await kube("-n", "lab-s3", "get", "service", "s3", "-o", "jsonpath={.spec.clusterIP}")).trim();
    await applyList(backupFixtures(versions, serviceIP).items);
  }
}

async function main() {
  const target = explicitTarget(process.argv.slice(2));
  await readGuard(target);
  await liveIdentity();
  await preflight();
  const versions = await pins();
  try {
    await runLabKubectl(target, ["get", "crd", "clusters.postgresql.cnpg.io", "objectstores.barmancloud.cnpg.io"]);
  } catch {
    await installReleases(target, false);
  }
  const scratch = await mkdtemp(join(dir, "footprint-lab-"));
  const kube = async (...args: string[]) => {
    await preflight();
    return runLabKubectl(target, args);
  };
  const applyList = async (items: readonly object[]) => {
    const p = join(scratch, "apply.json");
    await atomic(p, JSON.stringify({ apiVersion: "v1", kind: "List", items }));
    await kube("apply", "--server-side", "--force-conflicts", "-f", p);
  };

  try {
    const fixtures = renderFootprintClusters(versions);
    await kube("-n", "lab-recovery", "delete", "cluster", "recovered", "--wait=true", "--ignore-not-found");
    await ensureFootprintS3(target, scratch, versions, kube, applyList);

    let hasPg16 = false;
    try {
      await kube("-n", "lab-dedicated", "get", "cluster", "dedicated");
      hasPg16 = true;
    } catch {
      hasPg16 = false;
    }
    if (!hasPg16) {
      await kube("-n", "lab-dedicated", "delete", "pvc", "dedicated-1", "--wait=true", "--ignore-not-found");
      await kube("delete", "pv", "lab-dedicated", "--ignore-not-found");
      await prepareNodeLocalDir(context + "-agent-1", "/var/lib/cnpg-lab/dedicated", { clean: true });
      await applyList([fixtures.pg16Namespace, fixtures.pg16Pv]);
    }

    let hasPg17 = false;
    try {
      await kube("-n", "lab-footprint-pg17", "get", "cluster", "pg17-standard");
      hasPg17 = true;
    } catch {
      hasPg17 = false;
    }
    if (!hasPg17) {
      await applyList([fixtures.pg17Namespace]);
      await kube("-n", "lab-footprint-pg17", "delete", "pvc", "pg17-standard-1", "--wait=true", "--ignore-not-found");
      await kube("delete", "pv", "lab-footprint-pg17", "--ignore-not-found");
      await prepareNodeLocalDir(context + "-server-0", "/var/lib/cnpg-lab/pool", { clean: true });
      await applyList([fixtures.pg17Pv]);
    }

    await applyList([
      fixtures.catalog,
      fixtures.pg16Namespace,
      fixtures.pg16Cluster,
      fixtures.pg17Namespace,
      fixtures.pg17Cluster,
    ]);
    for (let i = 0; i < 60; i++) {
      try {
        const cpuReq = (
          await kube(
            "-n",
            "lab-dedicated",
            "get",
            "pod",
            "dedicated-1",
            "-o",
            "jsonpath={.spec.containers[0].resources.requests.cpu}",
          )
        ).trim();
        if (cpuReq === "50m") break;
      } catch {
        // pod rolling
      }
      await sleep(2000);
    }
    await kube("wait", "-n", "lab-dedicated", "--for=condition=Ready", "cluster/dedicated", "--timeout=240s");
    await kube(
      "wait",
      "-n",
      "lab-footprint-pg17",
      "--for=condition=Ready",
      "cluster/pg17-standard",
      "--timeout=240s",
    );

    // Wait until metrics-server reports both clusters' pods and the Barman sidecar.
    let warmedUp = false;
    for (let i = 0; i < 40; i++) {
      try {
        const out = await kube("top", "pod", "-A", "--containers", "--no-headers");
        const parsed = parseTopContainers(out);
        if (
          parsed.some((s) => s.namespace === "lab-dedicated" && s.container === "postgres") &&
          parsed.some((s) => s.namespace === "lab-dedicated" && s.container === "plugin-barman-cloud") &&
          parsed.some((s) => s.pod.startsWith("pg17-standard") && s.container === "postgres")
        ) {
          warmedUp = true;
          break;
        }
      } catch {
        // metrics-server warm-up
      }
      await sleep(3000);
    }
    if (!warmedUp) throw new Error("Timed out waiting for metrics-server container metrics");
    await sleep(20_000);

    await runFootprintStudy({
      sampleTop: () => kube("top", "pod", "-A", "--containers", "--no-headers"),
      async runBackupWithSampling() {
        const backupName = "footprint-backup";
        const trigger = planBackupTrigger(
          {
            name: "dedicated",
            namespace: "lab-dedicated",
            assignedStore: "tenant-a",
          },
          backupName,
        );
        const step = trigger.steps[0]!;
        if (step.verb === "apply") {
          await kube("-n", "lab-dedicated", "delete", "backup", backupName, "--ignore-not-found");
          await applyList([step.change.object]);
        }
        try {
          return await collectBackupSamples({
            sampleTop: () => kube("top", "pod", "-A", "--containers", "--no-headers"),
            async getBackupPhase() {
              const raw = JSON.parse(await kube("-n", "lab-dedicated", "get", "backup", backupName, "-o", "json"));
              return raw.status?.phase;
            },
          });
        } catch (e) {
          let suffix = "";
          try {
            const diag = await collectBackupFailureDiag(kube, {
              namespace: "lab-dedicated",
              pod: "dedicated-1",
            });
            suffix = " diag=" + JSON.stringify(diag).slice(0, 4000);
          } catch {
            suffix = "";
          }
          throw new Error((e instanceof Error ? e.message : String(e)) + suffix);
        }
      },
      async writeReceipt(filename, report) {
        await atomic(join(dir, filename), JSON.stringify(report, null, 2));
      },
    });
  } finally {
    await rm(scratch, { recursive: true, force: true });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  exclusive(() => withDefaultConfigStamp(main)).catch(fail);
