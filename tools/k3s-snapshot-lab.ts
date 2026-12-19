import { execFile, spawn, type ChildProcessByStdio } from "node:child_process";
import { createHash } from "node:crypto";
import { access, chmod, copyFile, mkdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import { dirname, join, relative, resolve } from "node:path";
import type { Readable } from "node:stream";
import { fileURLToPath, pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { Client } from "pg";

import { kubeContextIsAllowed, portForwardOutputShowsReady } from "./k3s-smoke.js";
import {
  PGWIRE_CLIENT_SECRET,
  PGWIRE_VERIFIER_SECRET,
  preparePgwireRun
} from "./pgwire-run.js";

const execFileAsync = promisify(execFile);
const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");

export const LAB_NAMESPACE = "opendb-snap-lab";
export const LAB_CLUSTER_PREFIX = "opendb-snap-lab-";
export const LAB_IMAGE_TAG = "opendb-node:raft09g-lab";
export const LAB_DEFAULT_REPLICAS = 3;

export type KubeConfigStamp = {
  exists: boolean;
  mtimeNs: string | null;
  sha256: string | null;
};

export type SnapshotLabManifestOptions = {
  namespace: string;
  image: string;
  replicas: number;
  logThreshold: number;
  keepLogs: number;
  minFreeBytes: number;
};

export type PvcGrowthCheck = {
  baselineBytes: number;
  afterCyclesBytes: number;
  maxMultiplier: number;
  overheadAllowanceBytes: number;
};

export type NodeStatusPayload = {
  walHealthy?: boolean;
  rootDescriptorKnown?: boolean;
  snapshotTestMode?: boolean;
  snapshot?: {
    lastLogId: string | null;
    generationIndex: number | null;
    bytes: number;
    purgedLogId: string | null;
    retainedLogEntries: number;
    walSuffixBytes: number;
    buildFailures: number;
    rotationFailures: number;
    transferBytesSent: number;
    transferBytesReceived: number;
  };
  snapshotCluster?: {
    receiveVersion: number;
    finalized: boolean;
    confirmedVoters: number[];
    buildActive: boolean;
    buildInactiveReason: string | null;
    latchError: string | null;
    peers: Array<{
      nodeId: number;
      state: string;
    }>;
  };
};

/**
 * KUBE SAFETY (absolute): every lab kubeconfig MUST live strictly inside the
 * current worktree and MUST NEVER point at `~/.kube` or any path outside the
 * worktree.
 */
export function assertIsolatedKubeconfigPath(
  kubeconfigPath: string,
  worktreeRoot: string = repoRoot,
  homeDir: string = os.homedir()
): string {
  if (!kubeconfigPath || kubeconfigPath.trim().length === 0) {
    throw new Error("lab kubeconfig path must not be empty");
  }
  const resolvedRoot = resolve(worktreeRoot);
  const resolvedPath = resolve(kubeconfigPath);
  const resolvedKubeDir = resolve(homeDir, ".kube");

  const relToKube = relative(resolvedKubeDir, resolvedPath);
  if (
    resolvedPath === resolvedKubeDir ||
    (!relToKube.startsWith("..") && !relToKube.startsWith("/"))
  ) {
    throw new Error(
      `refusing kubeconfig path ${resolvedPath}: lab must never touch ${resolvedKubeDir}`
    );
  }

  const relToRoot = relative(resolvedRoot, resolvedPath);
  if (
    relToRoot.length === 0 ||
    relToRoot.startsWith("..") ||
    relToRoot.startsWith("/")
  ) {
    throw new Error(
      `refusing kubeconfig path ${resolvedPath}: lab kubeconfig must reside inside worktree ${resolvedRoot}`
    );
  }

  return resolvedPath;
}

/**
 * Build k3d cluster create arguments that NEVER mutate `~/.kube/config` or
 * switch the host kube context.
 */
export function buildDisposableK3dCreateArgs(
  clusterName: string,
  apiPort: number
): string[] {
  if (!clusterName.startsWith(LAB_CLUSTER_PREFIX)) {
    throw new Error(
      `disposable lab cluster name must start with ${JSON.stringify(LAB_CLUSTER_PREFIX)}, got ${JSON.stringify(clusterName)}`
    );
  }
  if (!Number.isInteger(apiPort) || apiPort <= 0 || apiPort > 65535) {
    throw new Error(`invalid ephemeral API port: ${String(apiPort)}`);
  }
  return [
    "cluster",
    "create",
    clusterName,
    "--servers",
    "1",
    "--no-lb",
    "--k3s-arg",
    "--disable=traefik,servicelb@server:0",
    "--api-port",
    `127.0.0.1:${apiPort}`,
    "--kubeconfig-update-default=false",
    "--kubeconfig-switch-context=false",
    "--wait",
    "--timeout",
    "3m"
  ];
}

/**
 * Snapshot mtime + SHA-256 of `~/.kube/config` so the lab proves the real host
 * kubeconfig was never created, modified, or deleted.
 */
export async function defaultKubeConfigStamp(
  homeDir: string = os.homedir()
): Promise<KubeConfigStamp> {
  const path = join(homeDir, ".kube", "config");
  try {
    const info = await stat(path, { bigint: true });
    const bytes = await readFile(path);
    const sha256 = createHash("sha256").update(bytes).digest("hex");
    return {
      exists: true,
      mtimeNs: info.mtimeNs.toString(),
      sha256
    };
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      return { exists: false, mtimeNs: null, sha256: null };
    }
    throw error;
  }
}

export function isPvcGrowthBounded(check: PvcGrowthCheck): boolean {
  if (check.baselineBytes <= 0 || check.afterCyclesBytes <= 0) {
    return false;
  }
  const limit =
    Math.ceil(check.baselineBytes * check.maxMultiplier) +
    check.overheadAllowanceBytes;
  return check.afterCyclesBytes <= limit;
}

/**
 * Render self-contained manifests for the disposable 3-node snapshot lab
 * without modifying `deploy/k8s/base/**`.
 */
export function renderLabManifests(options: SnapshotLabManifestOptions): string {
  const peers = Array.from({ length: options.replicas }, (_, id) =>
    `${id}=opendb-${id}.opendb-peer.${options.namespace}.svc.cluster.local:7000`
  ).join(",");

  return `apiVersion: v1
kind: Namespace
metadata:
  name: ${options.namespace}
---
apiVersion: v1
kind: Service
metadata:
  name: opendb-peer
  namespace: ${options.namespace}
  labels:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb
  ports:
    - name: internal
      port: 7000
      targetPort: internal
---
apiVersion: v1
kind: Service
metadata:
  name: opendb-pgwire
  namespace: ${options.namespace}
  labels:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb
spec:
  selector:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb
  ports:
    - name: pgwire
      port: 5432
      targetPort: pgwire
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: opendb
  namespace: ${options.namespace}
  labels:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb
spec:
  serviceName: opendb-peer
  podManagementPolicy: Parallel
  replicas: ${options.replicas}
  selector:
    matchLabels:
      app.kubernetes.io/name: opendb
      app.kubernetes.io/instance: opendb
  template:
    metadata:
      labels:
        app.kubernetes.io/name: opendb
        app.kubernetes.io/instance: opendb
    spec:
      terminationGracePeriodSeconds: 15
      securityContext:
        fsGroup: 65532
        fsGroupChangePolicy: OnRootMismatch
        runAsGroup: 65532
        runAsNonRoot: true
        runAsUser: 65532
      initContainers:
        - name: pgwire-verifier
          image: ${options.image}
          imagePullPolicy: IfNotPresent
          command:
            - /bin/sh
            - -ec
            - cp /run/opendb/pgwire-secret/verifiers.json /run/opendb/pgwire/verifiers.json && chmod 0400 /run/opendb/pgwire/verifiers.json
          volumeMounts:
            - name: pgwire-verifier-secret
              mountPath: /run/opendb/pgwire-secret
              readOnly: true
            - name: pgwire-verifier
              mountPath: /run/opendb/pgwire
      containers:
        - name: opendb-node
          image: ${options.image}
          imagePullPolicy: IfNotPresent
          args:
            - "--node-id=$(OPENDB_POD_NAME)"
            - "--internal-addr=$(OPENDB_INTERNAL_ADDR)"
            - "--advertise-addr=$(OPENDB_ADVERTISE_ADDR)"
            - "--initial-peers=$(OPENDB_INITIAL_PEERS)"
            - "--bootstrap-node-id=0"
          env:
            - name: OPENDB_POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: OPENDB_POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
            - name: OPENDB_INTERNAL_ADDR
              value: "0.0.0.0:7000"
            - name: OPENDB_ADVERTISE_ADDR
              value: "$(OPENDB_POD_NAME).opendb-peer.$(OPENDB_POD_NAMESPACE).svc.cluster.local:7000"
            - name: OPENDB_INITIAL_PEERS
              value: "${peers}"
            - name: OPENDB_DATA_DIR
              value: /var/lib/opendb
            - name: OPENDB_PGWIRE_VERIFIER_FILE
              value: /run/opendb/pgwire/verifiers.json
            - name: OPENDB_TEST_RAFT_SNAPSHOTS
              value: "on"
            - name: OPENDB_RAFT_SNAPSHOTS
              value: "on"
            - name: OPENDB_RAFT_SNAPSHOT_LOG_THRESHOLD
              value: "${options.logThreshold}"
            - name: OPENDB_RAFT_SNAPSHOT_KEEP_LOGS
              value: "${options.keepLogs}"
            - name: OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES
              value: "${options.minFreeBytes}"
            - name: RUST_LOG
              value: "info"
          ports:
            - name: pgwire
              containerPort: 5432
            - name: health
              containerPort: 8080
            - name: internal
              containerPort: 7000
          readinessProbe:
            httpGet:
              path: /ready
              port: health
            initialDelaySeconds: 1
            periodSeconds: 1
            failureThreshold: 1
          livenessProbe:
            httpGet:
              path: /live
              port: health
            initialDelaySeconds: 5
            periodSeconds: 5
          volumeMounts:
            - name: data
              mountPath: /var/lib/opendb
            - name: pgwire-verifier
              mountPath: /run/opendb/pgwire
              readOnly: true
      volumes:
        - name: pgwire-verifier-secret
          secret:
            secretName: ${PGWIRE_VERIFIER_SECRET.name}
            defaultMode: 256
            items:
              - key: ${PGWIRE_VERIFIER_SECRET.key}
                path: verifiers.json
        - name: pgwire-verifier
          emptyDir:
            medium: Memory
            sizeLimit: 1Mi
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes:
          - ReadWriteOnce
        storageClassName: local-path
        resources:
          requests:
            storage: 1Gi
`;
}

export async function allocateEphemeralPort(): Promise<number> {
  return await new Promise<number>((resolvePort, reject) => {
    const server = net.createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (address === null || typeof address === "string") {
        server.close(() => reject(new Error("failed to allocate loopback port")));
        return;
      }
      const port = address.port;
      server.close((closeErr) => {
        if (closeErr !== undefined) {
          reject(closeErr);
          return;
        }
        resolvePort(port);
      });
    });
  });
}

async function resolveBinary(name: string): Promise<string> {
  const localCandidate = join(os.homedir(), ".local", "bin", name);
  try {
    await access(localCandidate);
    return localCandidate;
  } catch {
    const result = await execFileAsync("which", [name], { encoding: "utf8" });
    const found = result.stdout.trim().split(/\r?\n/u)[0];
    if (!found) {
      throw new Error(`required binary ${name} not found in PATH or ~/.local/bin`);
    }
    return found;
  }
}

async function readNodedevBaseImage(): Promise<string> {
  const pins = await readFile(join(repoRoot, "tools", "Dockerfile.pins"), "utf8");
  const match = pins.match(/^FROM\s+(\S+)\s+AS\s+nodedev$/mu);
  if (!match?.[1]) {
    throw new Error("failed to read nodedev base image from tools/Dockerfile.pins");
  }
  return match[1];
}

async function runCmd(
  command: string,
  args: string[],
  options: { env?: NodeJS.ProcessEnv; input?: string; timeoutMs?: number } = {}
): Promise<{ stdout: string; stderr: string }> {
  if (options.input !== undefined) {
    return await new Promise((resolveOut, reject) => {
      const child = spawn(command, args, {
        cwd: repoRoot,
        env: options.env ?? process.env,
        stdio: ["pipe", "pipe", "pipe"]
      });
      let stdout = "";
      let stderr = "";
      const timer = setTimeout(() => {
        child.kill("SIGKILL");
        reject(new Error(`${command} ${args.join(" ")} timed out`));
      }, options.timeoutMs ?? 120_000);
      child.stdout.setEncoding("utf8");
      child.stderr.setEncoding("utf8");
      child.stdout.on("data", (d: string) => {
        stdout += d;
      });
      child.stderr.on("data", (d: string) => {
        stderr += d;
      });
      child.once("error", (err) => {
        clearTimeout(timer);
        reject(err);
      });
      child.once("close", (code) => {
        clearTimeout(timer);
        if (code === 0) {
          resolveOut({ stdout, stderr });
        } else {
          reject(
            new Error(
              `${command} ${args.join(" ")} failed (exit ${String(code)})\nstdout:\n${stdout}\nstderr:\n${stderr}`
            )
          );
        }
      });
      child.stdin.write(options.input);
      child.stdin.end();
    });
  }
  const result = await execFileAsync(command, args, {
    cwd: repoRoot,
    encoding: "utf8",
    env: options.env ?? process.env,
    maxBuffer: 20 * 1024 * 1024,
    timeout: options.timeoutMs ?? 120_000
  });
  return { stdout: result.stdout, stderr: result.stderr };
}

type PortForwardHandle = {
  child: ChildProcessByStdio<null, Readable, Readable>;
  port: number;
};

async function startLabPortForward(
  kubectl: string,
  kubeEnv: NodeJS.ProcessEnv,
  namespace: string,
  target: string,
  remotePort: number
): Promise<PortForwardHandle> {
  const localPort = await allocateEphemeralPort();
  const child = spawn(
    kubectl,
    ["port-forward", target, `${localPort}:${remotePort}`, "-n", namespace],
    { cwd: repoRoot, env: kubeEnv, stdio: ["ignore", "pipe", "pipe"] }
  );
  let output = "";
  await new Promise<void>((resolveReady, reject) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`port-forward ${target} timed out:\n${output}`));
    }, 30_000);
    const cleanup = () => {
      clearTimeout(timer);
      child.stdout.off("data", onData);
      child.stderr.off("data", onData);
      child.off("exit", onExit);
      child.off("error", onErr);
    };
    const onData = (chunk: Buffer | string) => {
      output += chunk.toString();
      if (portForwardOutputShowsReady(output, localPort)) {
        cleanup();
        resolveReady();
      }
    };
    const onExit = (code: number | null) => {
      cleanup();
      reject(new Error(`port-forward ${target} exited (${String(code)}):\n${output}`));
    };
    const onErr = (err: Error) => {
      cleanup();
      reject(err);
    };
    child.stdout.on("data", onData);
    child.stderr.on("data", onData);
    child.once("exit", onExit);
    child.once("error", onErr);
  });
  return { child, port: localPort };
}

async function stopLabPortForward(handle: PortForwardHandle): Promise<void> {
  if (handle.child.exitCode !== null || handle.child.signalCode !== null) {
    return;
  }
  handle.child.kill("SIGTERM");
  await new Promise<void>((resolveStop) => {
    const timer = setTimeout(() => {
      handle.child.kill("SIGKILL");
      resolveStop();
    }, 2_000);
    handle.child.once("exit", () => {
      clearTimeout(timer);
      resolveStop();
    });
  });
}

async function fetchPodStatus(
  kubectl: string,
  kubeEnv: NodeJS.ProcessEnv,
  namespace: string,
  podName: string
): Promise<NodeStatusPayload> {
  const pf = await startLabPortForward(kubectl, kubeEnv, namespace, `pod/${podName}`, 8080);
  try {
    const response = await fetch(`http://127.0.0.1:${pf.port}/status`);
    if (!response.ok) {
      throw new Error(`GET /status on ${podName} returned HTTP ${response.status}`);
    }
    return (await response.json()) as NodeStatusPayload;
  } finally {
    await stopLabPortForward(pf);
  }
}

async function measureRootRangeBytes(
  kubectl: string,
  kubeEnv: NodeJS.ProcessEnv,
  namespace: string,
  podName: string
): Promise<number> {
  const { stdout } = await runCmd(
    kubectl,
    [
      "exec",
      podName,
      "-n",
      namespace,
      "-c",
      "opendb-node",
      "--",
      "/bin/sh",
      "-ec",
      "du -sb /var/lib/opendb/root-range 2>/dev/null | awk '{print $1}' || du -sk /var/lib/opendb/root-range | awk '{print $1 * 1024}'"
    ],
    { env: kubeEnv, timeoutMs: 30_000 }
  );
  const parsed = Number.parseInt(stdout.trim(), 10);
  if (!Number.isFinite(parsed) || parsed <= 0) {
    throw new Error(`unexpected du output on ${podName}: ${JSON.stringify(stdout)}`);
  }
  return parsed;
}

async function pollUntil<T>(
  label: string,
  timeoutMs: number,
  intervalMs: number,
  probe: () => Promise<T>
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown;
  while (Date.now() < deadline) {
    try {
      return await probe();
    } catch (error) {
      lastError = error;
      await new Promise((r) => setTimeout(r, intervalMs));
    }
  }
  throw new Error(
    `timed out waiting for ${label}: ${lastError instanceof Error ? lastError.message : String(lastError)}`
  );
}

async function findReadyLeaderPod(
  kubectl: string,
  kubeEnv: NodeJS.ProcessEnv,
  namespace: string
): Promise<string> {
  return await pollUntil("a Ready leader pod", 60_000, 1_000, async () => {
    const podsJson = await runCmd(
      kubectl,
      ["get", "pods", "-n", namespace, "-l", "app.kubernetes.io/name=opendb", "-o", "json"],
      { env: kubeEnv }
    );
    const list = JSON.parse(podsJson.stdout) as {
      items: Array<{
        metadata?: { name?: string };
        status?: { conditions?: Array<{ type?: string; status?: string }> };
      }>;
    };
    const leader = list.items.find((p) =>
      p.status?.conditions?.some((c) => c.type === "Ready" && c.status === "True")
    )?.metadata?.name;
    if (!leader) {
      throw new Error("no Ready leader pod yet");
    }
    return leader;
  });
}

/**
 * Execute an ordered list of idempotent SQL statements against the current
 * Ready leader pod over an ephemeral port-forward, automatically reconnecting
 * to the new Ready leader if a Raft election occurs mid-batch.
 */
async function execSqlOnLeaderWithRetry(
  kubectl: string,
  kubeEnv: NodeJS.ProcessEnv,
  namespace: string,
  user: string,
  password: string,
  statements: string[]
): Promise<Array<{ rows: Record<string, unknown>[] }>> {
  const results: Array<{ rows: Record<string, unknown>[] }> = [];
  let index = 0;
  const deadline = Date.now() + 180_000;

  while (index < statements.length) {
    if (Date.now() >= deadline) {
      throw new Error(`timed out executing SQL statements (completed ${index}/${statements.length})`);
    }
    const leaderPod = await findReadyLeaderPod(kubectl, kubeEnv, namespace);
    const pf = await startLabPortForward(kubectl, kubeEnv, namespace, `pod/${leaderPod}`, 5432);
    const client = new Client({
      host: "127.0.0.1",
      port: pf.port,
      user,
      password,
      database: "postgres",
      connectionTimeoutMillis: 10_000,
      query_timeout: 20_000
    });
    try {
      await client.connect();
      while (index < statements.length) {
        const res = await client.query(statements[index]!);
        results.push({ rows: res.rows as Record<string, unknown>[] });
        index += 1;
      }
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      const code = (error as { code?: string }).code ?? "";
      const retryable =
        code === "57P03" ||
        code === "08007" ||
        code === "08006" ||
        code === "57P01" ||
        msg.includes("leader") ||
        msg.includes("outcome unknown") ||
        msg.includes("Connection terminated") ||
        msg.includes("ECONNRESET") ||
        msg.includes("ECONNREFUSED") ||
        msg.includes("already exists") ||
        msg.includes("duplicate key");
      if (msg.includes("already exists") || msg.includes("duplicate key")) {
        // Statement committed before an `outcome unknown` leader step-down.
        results.push({ rows: [] });
        index += 1;
        continue;
      }
      if (!retryable) {
        throw error;
      }
      console.log(
        `k3s-snapshot-lab: retrying SQL at statement ${index}/${statements.length} after leader/conn transition (${code || msg.slice(0, 80)})`
      );
      await new Promise((r) => setTimeout(r, 1_000));
    } finally {
      await client.end().catch(() => {});
      await stopLabPortForward(pf);
    }
  }
  return results;
}

export async function runK3sSnapshotLab(): Promise<void> {
  const stampBefore = await defaultKubeConfigStamp();
  const labDir = join(repoRoot, "tmp", `raft09g-lab-${process.pid}`);
  const kubeconfigPath = assertIsolatedKubeconfigPath(join(labDir, "kubeconfig"), repoRoot);
  const clusterName = `${LAB_CLUSTER_PREFIX}${process.pid}`;
  const expectedContext = `k3d-${clusterName}`;
  const binaryPath = join(repoRoot, "target", "debug", "opendb-node");
  await access(binaryPath);

  const k3d = await resolveBinary("k3d");
  const kubectl = await resolveBinary("kubectl");
  const baseImage = await readNodedevBaseImage();

  await mkdir(labDir, { recursive: true, mode: 0o700 });
  let clusterCreated = false;
  let imageBuilt = false;

  try {
    // Build disposable lab container image from the pre-built `test-forward-auth`
    // debug binary on top of the pinned Wolfi nodedev image (exact glibc match).
    // Stage only the binary inside `labDir` and point `BUILDX_CONFIG` into
    // `labDir` so the build context stays small and never touches `~/.docker`.
    const stagedBin = join(labDir, "opendb-node");
    await copyFile(binaryPath, stagedBin);
    const labDockerfile = [
      `FROM ${baseImage}`,
      "COPY opendb-node /usr/local/bin/opendb-node",
      "USER 65532:65532",
      "EXPOSE 5432 8080 7000",
      'ENTRYPOINT ["/usr/local/bin/opendb-node"]'
    ].join("\n");
    const dockerfilePath = join(labDir, "Dockerfile.lab");
    await writeFile(dockerfilePath, `${labDockerfile}\n`, "utf8");
    const buildxDir = join(labDir, "buildx");
    await mkdir(buildxDir, { recursive: true });
    console.log(`k3s-snapshot-lab: building disposable image ${LAB_IMAGE_TAG} from ${baseImage}`);
    await runCmd(
      "docker",
      ["build", "-t", LAB_IMAGE_TAG, "-f", dockerfilePath, labDir],
      {
        env: {
          ...process.env,
          BUILDX_CONFIG: buildxDir
        },
        timeoutMs: 180_000
      }
    );
    imageBuilt = true;

    const apiPort = await allocateEphemeralPort();
    const createArgs = buildDisposableK3dCreateArgs(clusterName, apiPort);
    console.log(`k3s-snapshot-lab: creating disposable k3d cluster ${clusterName} on 127.0.0.1:${apiPort}`);
    await runCmd(k3d, createArgs, { timeoutMs: 240_000 });
    clusterCreated = true;

    const kubeYaml = await runCmd(k3d, ["kubeconfig", "get", clusterName], { timeoutMs: 30_000 });
    await writeFile(kubeconfigPath, kubeYaml.stdout, { mode: 0o600 });
    await chmod(kubeconfigPath, 0o600);

    const kubeEnv: NodeJS.ProcessEnv = {
      ...process.env,
      KUBECONFIG: kubeconfigPath
    };

    // Enforce the existing `kubeContextIsAllowed` guard against the isolated kubeconfig.
    const ctxOut = await runCmd(kubectl, ["config", "current-context"], {
      env: kubeEnv,
      timeoutMs: 15_000
    });
    const currentContext = ctxOut.stdout.trim();
    if (!kubeContextIsAllowed(currentContext, false) || currentContext !== expectedContext) {
      throw new Error(
        `refusing lab run: context ${JSON.stringify(currentContext)} did not match allowed disposable context ${JSON.stringify(expectedContext)}`
      );
    }
    console.log(`k3s-snapshot-lab: verified isolated kube context ${currentContext} (${kubeconfigPath})`);

    // Save to a local tarball inside `labDir` and import the archive so
    // `k3d-tools` does not need direct access to an alternate Docker socket
    // (such as Kiri's `/run/kiri/docker.sock`).
    const imageTar = join(labDir, "opendb-node-lab.tar");
    await runCmd("docker", ["save", "-o", imageTar, LAB_IMAGE_TAG], {
      timeoutMs: 120_000
    });
    await runCmd(k3d, ["image", "import", imageTar, "-c", clusterName], {
      timeoutMs: 180_000
    });

    // Apply namespace, disposable SCRAM Secrets, and 3-node StatefulSet.
    const manifests = renderLabManifests({
      namespace: LAB_NAMESPACE,
      image: LAB_IMAGE_TAG,
      replicas: LAB_DEFAULT_REPLICAS,
      logThreshold: 8,
      keepLogs: 2,
      minFreeBytes: 1_048_576
    });
    await runCmd(
      kubectl,
      ["create", "namespace", LAB_NAMESPACE, "--dry-run=client", "-o", "yaml"],
      { env: kubeEnv }
    ).then(async ({ stdout }) => {
      await runCmd(kubectl, ["apply", "-f", "-"], { env: kubeEnv, input: stdout });
    });

    const pgRun = preparePgwireRun({ label: "k3s-snap-lab" });
    try {
      const verifierYaml = await runCmd(
        kubectl,
        [
          "create",
          "secret",
          "generic",
          PGWIRE_VERIFIER_SECRET.name,
          `--from-file=${PGWIRE_VERIFIER_SECRET.key}=${pgRun.verifierFile}`,
          "-n",
          LAB_NAMESPACE,
          "--dry-run=client",
          "-o",
          "yaml"
        ],
        { env: kubeEnv }
      );
      await runCmd(kubectl, ["apply", "-f", "-"], {
        env: kubeEnv,
        input: verifierYaml.stdout
      });

      const clientYaml = await runCmd(
        kubectl,
        [
          "create",
          "secret",
          "generic",
          PGWIRE_CLIENT_SECRET.name,
          `--from-literal=${PGWIRE_CLIENT_SECRET.userKey}=${pgRun.user}`,
          `--from-file=${PGWIRE_CLIENT_SECRET.passwordKey}=${pgRun.passwordFile}`,
          "-n",
          LAB_NAMESPACE,
          "--dry-run=client",
          "-o",
          "yaml"
        ],
        { env: kubeEnv }
      );
      await runCmd(kubectl, ["apply", "-f", "-"], {
        env: kubeEnv,
        input: clientYaml.stdout
      });

      await runCmd(kubectl, ["apply", "-f", "-"], { env: kubeEnv, input: manifests });

      // Wait for all 3 pods running and a Ready leader + D-9 finalized cluster.
      const podNames = ["opendb-0", "opendb-1", "opendb-2"];
      await pollUntil("all 3 opendb pods running and D-9 finalized", 180_000, 2_000, async () => {
        const podsJson = await runCmd(
          kubectl,
          ["get", "pods", "-n", LAB_NAMESPACE, "-l", "app.kubernetes.io/name=opendb", "-o", "json"],
          { env: kubeEnv }
        );
        const list = JSON.parse(podsJson.stdout) as {
          items: Array<{
            metadata?: { name?: string };
            status?: {
              phase?: string;
              containerStatuses?: Array<{ name?: string; state?: { running?: unknown } }>;
              conditions?: Array<{ type?: string; status?: string }>;
            };
          }>;
        };
        const running = list.items.filter(
          (p) =>
            p.status?.phase === "Running" &&
            p.status?.containerStatuses?.some(
              (c) => c.name === "opendb-node" && c.state?.running !== undefined
            )
        );
        if (running.length !== LAB_DEFAULT_REPLICAS) {
          throw new Error(`only ${running.length}/${LAB_DEFAULT_REPLICAS} pods running`);
        }
        const readyLeaders = list.items.filter((p) =>
          p.status?.conditions?.some((c) => c.type === "Ready" && c.status === "True")
        );
        if (readyLeaders.length !== 1) {
          throw new Error(`expected 1 ready leader, found ${readyLeaders.length}`);
        }
        for (const pod of podNames) {
          const st = await fetchPodStatus(kubectl, kubeEnv, LAB_NAMESPACE, pod);
          if (
            !st.snapshotCluster?.finalized ||
            !st.snapshotCluster?.buildActive ||
            st.snapshotCluster.confirmedVoters.join(",") !== "0,1,2"
          ) {
            throw new Error(
              `${pod} not finalized/active yet: ${JSON.stringify(st.snapshotCluster ?? null)}`
            );
          }
        }
        return readyLeaders[0]!.metadata!.name!;
      });
      console.log("k3s-snapshot-lab: all 3 pods finalized and buildActive=true");

      // Write Cycle 1 through pgwire to trigger initial snapshots & purge.
      const payloadA = "A".repeat(4096);
      const payloadB = "B".repeat(4096);
      const cycle1Statements = [
        "CREATE TABLE snap_lab (id INT PRIMARY KEY, payload TEXT)",
        ...Array.from({ length: 24 }, (_, idx) => {
          const id = idx + 1;
          return `INSERT INTO snap_lab VALUES (${id}, '${payloadA}-${id}')`;
        })
      ];
      await execSqlOnLeaderWithRetry(
        kubectl,
        kubeEnv,
        LAB_NAMESPACE,
        pgRun.user,
        pgRun.password,
        cycle1Statements
      );

      // Wait for Cycle 1 snapshot + purge on all 3 pods and record baseline PVC bytes.
      const cycle1Gens: Record<string, number> = {};
      await pollUntil("cycle 1 snapshot + purge on all 3 pods", 90_000, 1_500, async () => {
        for (const pod of podNames) {
          const st = await fetchPodStatus(kubectl, kubeEnv, LAB_NAMESPACE, pod);
          const gen = st.snapshot?.generationIndex ?? 0;
          if (gen <= 0 || st.snapshot?.purgedLogId === null) {
            throw new Error(
              `${pod} awaiting first snapshot+purge: ${JSON.stringify(st.snapshot ?? null)}`
            );
          }
          cycle1Gens[pod] = gen;
        }
      });
      const baselineBytes: Record<string, number> = {};
      for (const pod of podNames) {
        baselineBytes[pod] = await measureRootRangeBytes(kubectl, kubeEnv, LAB_NAMESPACE, pod);
      }
      console.log("k3s-snapshot-lab: cycle 1 gens/bytes", { cycle1Gens, baselineBytes });

      // Write Cycles 2..4 (60 overwrites = ~240 KiB of WAL across ~7+ snapshot cycles
      // while live table state remains bounded at 24 rows).
      const cycle2to4Statements: string[] = [];
      for (let round = 0; round < 3; round += 1) {
        for (let i = 1; i <= 20; i += 1) {
          cycle2to4Statements.push(
            `UPDATE snap_lab SET payload = '${payloadB}-r${round}-${i}' WHERE id = ${i}`
          );
        }
      }
      await execSqlOnLeaderWithRetry(
        kubectl,
        kubeEnv,
        LAB_NAMESPACE,
        pgRun.user,
        pgRun.password,
        cycle2to4Statements
      );

      // Assert multiple snapshot cycles completed and PVC usage stayed bounded.
      const cycle4Gens: Record<string, number> = {};
      await pollUntil("cycle 4 snapshots advance on all 3 pods", 90_000, 1_500, async () => {
        for (const pod of podNames) {
          const st = await fetchPodStatus(kubectl, kubeEnv, LAB_NAMESPACE, pod);
          const gen = st.snapshot?.generationIndex ?? 0;
          if (gen <= cycle1Gens[pod]! + 16) {
            throw new Error(
              `${pod} generation ${gen} did not advance past cycle1 ${cycle1Gens[pod]}`
            );
          }
          cycle4Gens[pod] = gen;
        }
      });
      const afterCyclesBytes: Record<string, number> = {};
      for (const pod of podNames) {
        afterCyclesBytes[pod] = await measureRootRangeBytes(kubectl, kubeEnv, LAB_NAMESPACE, pod);
        const bounded = isPvcGrowthBounded({
          baselineBytes: baselineBytes[pod]!,
          afterCyclesBytes: afterCyclesBytes[pod]!,
          maxMultiplier: 4,
          overheadAllowanceBytes: 2 * 1024 * 1024
        });
        if (!bounded) {
          throw new Error(
            `PVC usage grew unbounded on ${pod}: baseline=${baselineBytes[pod]} after=${afterCyclesBytes[pod]}`
          );
        }
      }
      console.log("k3s-snapshot-lab: cycle 4 gens/bytes (bounded)", {
        cycle4Gens,
        afterCyclesBytes
      });

      // Pick a follower pod, wipe its PVC data dir, delete the pod, and assert
      // snapshot catch-up (transferBytesReceived > 0, purgedLogId set, data intact).
      const podsJson = await runCmd(
        kubectl,
        ["get", "pods", "-n", LAB_NAMESPACE, "-l", "app.kubernetes.io/name=opendb", "-o", "json"],
        { env: kubeEnv }
      );
      const podList = JSON.parse(podsJson.stdout) as {
        items: Array<{
          metadata?: { name?: string };
          status?: { conditions?: Array<{ type?: string; status?: string }> };
        }>;
      };
      const followerPod = podList.items.find(
        (p) => !p.status?.conditions?.some((c) => c.type === "Ready" && c.status === "True")
      )?.metadata?.name;
      if (!followerPod) {
        throw new Error("could not identify a follower pod to wipe");
      }
      const targetGenBeforeWipe = Math.min(...Object.values(cycle4Gens));
      console.log(
        `k3s-snapshot-lab: wiping PVC data on follower ${followerPod} (targetGen >= ${targetGenBeforeWipe})`
      );
      await runCmd(
        kubectl,
        [
          "exec",
          followerPod,
          "-n",
          LAB_NAMESPACE,
          "-c",
          "opendb-node",
          "--",
          "/bin/sh",
          "-ec",
          "rm -rf /var/lib/opendb/root-range"
        ],
        { env: kubeEnv, timeoutMs: 30_000 }
      );
      await runCmd(kubectl, ["delete", "pod", followerPod, "-n", LAB_NAMESPACE], {
        env: kubeEnv,
        timeoutMs: 60_000
      });

      const wipedStatus = await pollUntil(
        `wiped follower ${followerPod} snapshot catch-up`,
        180_000,
        2_000,
        async () => {
          const st = await fetchPodStatus(kubectl, kubeEnv, LAB_NAMESPACE, followerPod);
          const gen = st.snapshot?.generationIndex ?? 0;
          const rx = st.snapshot?.transferBytesReceived ?? 0;
          if (
            rx <= 0 ||
            gen < targetGenBeforeWipe ||
            st.snapshot?.purgedLogId === null ||
            !st.rootDescriptorKnown
          ) {
            throw new Error(
              `${followerPod} catching up: rx=${rx} gen=${gen} purged=${String(st.snapshot?.purgedLogId)} root=${String(st.rootDescriptorKnown)}`
            );
          }
          return st;
        }
      );
      const wipedBytes = await measureRootRangeBytes(
        kubectl,
        kubeEnv,
        LAB_NAMESPACE,
        followerPod
      );
      console.log("k3s-snapshot-lab: wiped follower caught up via snapshot", {
        followerPod,
        transferBytesReceived: wipedStatus.snapshot?.transferBytesReceived,
        generationIndex: wipedStatus.snapshot?.generationIndex,
        purgedLogId: wipedStatus.snapshot?.purgedLogId,
        wipedBytes
      });

      // Verify post-catchup writes and row count through pgwire.
      const queryOut = await execSqlOnLeaderWithRetry(
        kubectl,
        kubeEnv,
        LAB_NAMESPACE,
        pgRun.user,
        pgRun.password,
        [
          "INSERT INTO snap_lab VALUES (25, 'post-wipe-ok')",
          "SELECT COUNT(*) AS cnt FROM snap_lab"
        ]
      );
      const rowCount = Number(queryOut[1]?.rows[0]?.cnt ?? 0);
      if (rowCount !== 25) {
        throw new Error(`expected 25 rows in snap_lab after wipe catch-up, got ${rowCount}`);
      }
      console.log("k3s-snapshot-lab: post-catchup SQL verification passed", { rowCount });
    } finally {
      pgRun.cleanup();
    }
  } finally {
    if (clusterCreated) {
      console.log(`k3s-snapshot-lab: deleting disposable k3d cluster ${clusterName}`);
      await runCmd(k3d, ["cluster", "delete", clusterName], { timeoutMs: 120_000 }).catch(
        (err) => {
          console.error(`failed to delete lab cluster ${clusterName}:`, err);
        }
      );
    }
    if (imageBuilt) {
      await runCmd("docker", ["rmi", "-f", LAB_IMAGE_TAG], { timeoutMs: 30_000 }).catch(() => {});
    }
    await rm(labDir, { recursive: true, force: true }).catch(() => {});
    const stampAfter = await defaultKubeConfigStamp();
    if (JSON.stringify(stampBefore) !== JSON.stringify(stampAfter)) {
      throw new Error(
        `KUBE SAFETY VIOLATION: ~/.kube/config changed during lab run (before=${JSON.stringify(stampBefore)}, after=${JSON.stringify(stampAfter)})`
      );
    }
    console.log("k3s-snapshot-lab: verified ~/.kube/config unchanged");
  }
}

if (
  process.argv[1] !== undefined &&
  import.meta.url === pathToFileURL(process.argv[1]).href
) {
  runK3sSnapshotLab().catch((error) => {
    console.error(error instanceof Error ? error.stack ?? error.message : String(error));
    process.exit(1);
  });
}
