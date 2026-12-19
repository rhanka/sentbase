import { spawn, type ChildProcessByStdio } from "node:child_process";
import { createHash } from "node:crypto";
import { access, chmod, copyFile, mkdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import { dirname, isAbsolute, join, relative, resolve } from "node:path";
import type { Readable } from "node:stream";
import { fileURLToPath, pathToFileURL } from "node:url";
import { Client } from "pg";

import {
  captureCommand,
  kubeContextIsAllowed,
  portForwardOutputShowsReady,
  summarizeOpenDbPods,
  type ExecOptions
} from "./k3s-smoke.js";
import {
  PGWIRE_CLIENT_SECRET,
  PGWIRE_VERIFIER_SECRET,
  preparePgwireRun,
  type PgwireRun
} from "./pgwire-run.js";

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");

export const LAB_NAMESPACE = "opendb-snap-lab";
export const LAB_CLUSTER_PREFIX = "opendb-snap-lab-";
export const LAB_IMAGE_TAG = "opendb-node:raft09g-lab";
export const LAB_DEFAULT_REPLICAS = 3;
export const LAB_WIPE_POD_NAME = "opendb-wipe-helper";
export const LAB_CLEANUP_SIGNALS: readonly NodeJS.Signals[] = ["SIGINT", "SIGTERM", "SIGHUP"];

export type KubeConfigStamp = {
  exists: boolean;
  mtimeNs: string | null;
  sha256: string | null;
};

export type LabCommandSpec = {
  command: string;
  args: string[];
  env: NodeJS.ProcessEnv;
};

export type LabCleanupPlanOptions = {
  k3d: string;
  clusterName: string;
  clusterNameReserved: boolean;
  imageTag: string;
  imageBuildAttempted: boolean;
  labDir: string;
  kubeconfigPath: string;
  baseEnv?: NodeJS.ProcessEnv;
  worktreeRoot?: string;
  homeDir?: string;
};

export type LabCleanupPlan = {
  k3dDelete: LabCommandSpec | null;
  dockerRmi: { command: string; args: string[] } | null;
  removeLabDir: string;
};

export type CleanupController = {
  runOnce: (reason: string) => Promise<void>;
  hasStarted: () => boolean;
};

export type SignalTarget = {
  on: (signal: NodeJS.Signals, listener: () => void) => unknown;
  off: (signal: NodeJS.Signals, listener: () => void) => unknown;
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

function isOutsideBase(rel: string): boolean {
  return rel === ".." || rel.startsWith("../") || rel.startsWith("..\\") || isAbsolute(rel);
}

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
  if (resolvedPath === resolvedKubeDir || !isOutsideBase(relToKube)) {
    throw new Error(
      `refusing kubeconfig path ${resolvedPath}: lab must never touch ${resolvedKubeDir}`
    );
  }

  const relToRoot = relative(resolvedRoot, resolvedPath);
  if (relToRoot.length === 0 || isOutsideBase(relToRoot)) {
    throw new Error(
      `refusing kubeconfig path ${resolvedPath}: lab kubeconfig must reside inside worktree ${resolvedRoot}`
    );
  }

  return resolvedPath;
}

/**
 * Ensure a disposable lab cluster name carries the unique lab prefix so
 * creation and deletion can never target a non-lab cluster.
 */
export function assertLabClusterName(clusterName: string): string {
  if (
    !clusterName.startsWith(LAB_CLUSTER_PREFIX) ||
    clusterName.length <= LAB_CLUSTER_PREFIX.length ||
    !/^opendb-snap-lab-[A-Za-z0-9-]+$/u.test(clusterName)
  ) {
    throw new Error(
      `disposable lab cluster name must start with ${JSON.stringify(LAB_CLUSTER_PREFIX)}, got ${JSON.stringify(clusterName)}`
    );
  }
  return clusterName;
}

/**
 * Build an explicit child-process environment whose `KUBECONFIG` is always
 * pinned to the validated worktree-local file and never inherits the caller's
 * `KUBECONFIG` or `~/.kube/config`.
 */
export function buildIsolatedKubeEnv(
  kubeconfigPath: string,
  baseEnv: NodeJS.ProcessEnv = process.env,
  worktreeRoot: string = repoRoot,
  homeDir: string = os.homedir()
): NodeJS.ProcessEnv {
  const safePath = assertIsolatedKubeconfigPath(kubeconfigPath, worktreeRoot, homeDir);
  return {
    ...baseEnv,
    KUBECONFIG: safePath
  };
}

/**
 * Build k3d cluster create arguments that NEVER mutate `~/.kube/config` or
 * switch the host kube context.
 */
export function buildDisposableK3dCreateArgs(
  clusterName: string,
  apiPort: number
): string[] {
  assertLabClusterName(clusterName);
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

export function buildK3dCommand(
  k3d: string,
  args: string[],
  kubeconfigPath: string,
  baseEnv: NodeJS.ProcessEnv = process.env,
  worktreeRoot: string = repoRoot,
  homeDir: string = os.homedir()
): LabCommandSpec {
  const env = buildIsolatedKubeEnv(kubeconfigPath, baseEnv, worktreeRoot, homeDir);
  return { command: k3d, args: [...args], env };
}

export function buildK3dClusterCreateCommand(
  k3d: string,
  clusterName: string,
  apiPort: number,
  kubeconfigPath: string,
  baseEnv: NodeJS.ProcessEnv = process.env,
  worktreeRoot: string = repoRoot,
  homeDir: string = os.homedir()
): LabCommandSpec {
  return buildK3dCommand(
    k3d,
    buildDisposableK3dCreateArgs(clusterName, apiPort),
    kubeconfigPath,
    baseEnv,
    worktreeRoot,
    homeDir
  );
}

export function buildK3dKubeconfigGetCommand(
  k3d: string,
  clusterName: string,
  kubeconfigPath: string,
  baseEnv: NodeJS.ProcessEnv = process.env,
  worktreeRoot: string = repoRoot,
  homeDir: string = os.homedir()
): LabCommandSpec {
  assertLabClusterName(clusterName);
  return buildK3dCommand(
    k3d,
    ["kubeconfig", "get", clusterName],
    kubeconfigPath,
    baseEnv,
    worktreeRoot,
    homeDir
  );
}

export function buildK3dImageImportCommand(
  k3d: string,
  imageTar: string,
  clusterName: string,
  kubeconfigPath: string,
  baseEnv: NodeJS.ProcessEnv = process.env,
  worktreeRoot: string = repoRoot,
  homeDir: string = os.homedir()
): LabCommandSpec {
  assertLabClusterName(clusterName);
  return buildK3dCommand(
    k3d,
    ["image", "import", imageTar, "-c", clusterName],
    kubeconfigPath,
    baseEnv,
    worktreeRoot,
    homeDir
  );
}

export function buildK3dClusterDeleteCommand(
  k3d: string,
  clusterName: string,
  kubeconfigPath: string,
  baseEnv: NodeJS.ProcessEnv = process.env,
  worktreeRoot: string = repoRoot,
  homeDir: string = os.homedir()
): LabCommandSpec {
  assertLabClusterName(clusterName);
  return buildK3dCommand(
    k3d,
    ["cluster", "delete", clusterName],
    kubeconfigPath,
    baseEnv,
    worktreeRoot,
    homeDir
  );
}

/**
 * Build a kubectl invocation that carries BOTH an isolated `KUBECONFIG`
 * environment variable AND an explicit `--kubeconfig` CLI flag as defense in
 * depth.
 */
export function buildKubectlCommand(
  kubectl: string,
  args: string[],
  kubeconfigPath: string,
  baseEnv: NodeJS.ProcessEnv = process.env,
  worktreeRoot: string = repoRoot,
  homeDir: string = os.homedir()
): LabCommandSpec {
  const safePath = assertIsolatedKubeconfigPath(kubeconfigPath, worktreeRoot, homeDir);
  const env = buildIsolatedKubeEnv(safePath, baseEnv, worktreeRoot, homeDir);
  return {
    command: kubectl,
    args: ["--kubeconfig", safePath, ...args],
    env
  };
}

/**
 * Construct the ordered cleanup plan for normal exit or signal interruption.
 * Always deletes the prefix-guarded k3d cluster whenever `clusterNameReserved`
 * is set (even if `k3d cluster create` was interrupted mid-flight), keeping
 * `kubeconfigPath` intact until `k3d cluster delete` completes.
 */
export function buildLabCleanupPlan(options: LabCleanupPlanOptions): LabCleanupPlan {
  const worktreeRoot = options.worktreeRoot ?? repoRoot;
  const homeDir = options.homeDir ?? os.homedir();
  const safeKubeconfig = assertIsolatedKubeconfigPath(
    options.kubeconfigPath,
    worktreeRoot,
    homeDir
  );
  const safeLabDir = assertIsolatedKubeconfigPath(options.labDir, worktreeRoot, homeDir);

  const k3dDelete = options.clusterNameReserved
    ? buildK3dClusterDeleteCommand(
        options.k3d,
        options.clusterName,
        safeKubeconfig,
        options.baseEnv ?? process.env,
        worktreeRoot,
        homeDir
      )
    : null;

  const dockerRmi = options.imageBuildAttempted
    ? { command: "docker", args: ["rmi", "-f", options.imageTag] }
    : null;

  return {
    k3dDelete,
    dockerRmi,
    removeLabDir: safeLabDir
  };
}

/**
 * Wrap an async cleanup routine so concurrent or repeated invocations (e.g.,
 * SIGINT arriving while `finally` is already cleaning up, or repeated signals)
 * execute the cleanup strictly once and share the same promise.
 */
export function createIdempotentCleanupController(
  cleanupFn: (reason: string) => Promise<void>
): CleanupController {
  let pending: Promise<void> | null = null;
  return {
    runOnce(reason: string): Promise<void> {
      if (pending === null) {
        pending = cleanupFn(reason);
      }
      return pending;
    },
    hasStarted(): boolean {
      return pending !== null;
    }
  };
}

/**
 * Register cleanup listeners for SIGINT, SIGTERM, and SIGHUP and return an
 * idempotent unregister function.
 */
export function registerLabSignalHandlers(
  onSignal: (signal: NodeJS.Signals) => void,
  signals: readonly NodeJS.Signals[] = LAB_CLEANUP_SIGNALS,
  target: SignalTarget = process
): () => void {
  const entries = signals.map((signal) => {
    const listener = () => {
      onSignal(signal);
    };
    target.on(signal, listener);
    return { signal, listener };
  });
  let unregistered = false;
  return () => {
    if (unregistered) {
      return;
    }
    unregistered = true;
    for (const { signal, listener } of entries) {
      target.off(signal, listener);
    }
  };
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

/**
 * Verify `~/.kube/config` matches `expected` both as a precondition (before
 * invoking any k3d/kubectl binary) and as a postcondition (after cleanup).
 */
export async function assertDefaultKubeConfigUnchanged(
  expected: KubeConfigStamp,
  phase: string,
  homeDir: string = os.homedir()
): Promise<KubeConfigStamp> {
  const actual = await defaultKubeConfigStamp(homeDir);
  if (JSON.stringify(expected) !== JSON.stringify(actual)) {
    throw new Error(
      `KUBE SAFETY VIOLATION (${phase}): ~/.kube/config changed (expected=${JSON.stringify(expected)}, actual=${JSON.stringify(actual)})`
    );
  }
  return actual;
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

/**
 * Render a one-shot helper Pod that wipes a stopped StatefulSet pod's PVC
 * cleanly after the StatefulSet has been scaled down so no live `opendb-node`
 * process can race to rewrite or fsync state during removal.
 */
export function renderWipeHelperPodManifest(
  namespace: string,
  image: string,
  pvcName: string
): string {
  return `apiVersion: v1
kind: Pod
metadata:
  name: ${LAB_WIPE_POD_NAME}
  namespace: ${namespace}
spec:
  restartPolicy: Never
  securityContext:
    fsGroup: 65532
    fsGroupChangePolicy: OnRootMismatch
    runAsGroup: 65532
    runAsNonRoot: true
    runAsUser: 65532
  containers:
    - name: wiper
      image: ${image}
      imagePullPolicy: IfNotPresent
      command:
        - /bin/sh
        - -ec
        - rm -rf /var/lib/opendb/root-range && test ! -e /var/lib/opendb/root-range
      volumeMounts:
        - name: data
          mountPath: /var/lib/opendb
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: ${pvcName}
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

export async function pollUntil<T>(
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

async function resolveBinary(name: string): Promise<string> {
  const localCandidate = join(os.homedir(), ".local", "bin", name);
  try {
    await access(localCandidate);
    return localCandidate;
  } catch {
    const result = await captureCommand("which", [name], { timeoutMs: 10_000 });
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

async function runLabCommand(
  spec: LabCommandSpec,
  options: Omit<ExecOptions, "env"> = {}
): Promise<{ stdout: string; stderr: string }> {
  return await captureCommand(spec.command, spec.args, {
    ...options,
    env: spec.env
  });
}

type PortForwardHandle = {
  child: ChildProcessByStdio<null, Readable, Readable>;
  port: number;
};

async function startLabPortForward(
  kubectl: string,
  kubeconfigPath: string,
  namespace: string,
  target: string,
  remotePort: number,
  activeHandles: Set<PortForwardHandle>
): Promise<PortForwardHandle> {
  const localPort = await allocateEphemeralPort();
  const spec = buildKubectlCommand(
    kubectl,
    ["port-forward", target, `${localPort}:${remotePort}`, "-n", namespace],
    kubeconfigPath
  );
  const child = spawn(spec.command, spec.args, {
    cwd: repoRoot,
    env: spec.env,
    stdio: ["ignore", "pipe", "pipe"]
  });
  const handle: PortForwardHandle = { child, port: localPort };
  activeHandles.add(handle);
  let output = "";
  try {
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
  } catch (error) {
    activeHandles.delete(handle);
    throw error;
  }
  return handle;
}

async function stopLabPortForward(
  handle: PortForwardHandle,
  activeHandles: Set<PortForwardHandle>
): Promise<void> {
  activeHandles.delete(handle);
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
  kubeconfigPath: string,
  namespace: string,
  podName: string,
  activeHandles: Set<PortForwardHandle>
): Promise<NodeStatusPayload> {
  const pf = await startLabPortForward(
    kubectl,
    kubeconfigPath,
    namespace,
    `pod/${podName}`,
    8080,
    activeHandles
  );
  try {
    const response = await fetch(`http://127.0.0.1:${pf.port}/status`);
    if (!response.ok) {
      throw new Error(`GET /status on ${podName} returned HTTP ${response.status}`);
    }
    return (await response.json()) as NodeStatusPayload;
  } finally {
    await stopLabPortForward(pf, activeHandles);
  }
}

async function measureRootRangeBytes(
  kubectl: string,
  kubeconfigPath: string,
  namespace: string,
  podName: string
): Promise<number> {
  const { stdout } = await runLabCommand(
    buildKubectlCommand(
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
      kubeconfigPath
    ),
    { timeoutMs: 30_000 }
  );
  const parsed = Number.parseInt(stdout.trim(), 10);
  if (!Number.isFinite(parsed) || parsed <= 0) {
    throw new Error(`unexpected du output on ${podName}: ${JSON.stringify(stdout)}`);
  }
  return parsed;
}

async function findReadyLeaderPod(
  kubectl: string,
  kubeconfigPath: string,
  namespace: string
): Promise<string> {
  return await pollUntil("a Ready leader pod", 60_000, 1_000, async () => {
    const podsJson = await runLabCommand(
      buildKubectlCommand(
        kubectl,
        ["get", "pods", "-n", namespace, "-l", "app.kubernetes.io/name=opendb", "-o", "json"],
        kubeconfigPath
      )
    );
    const summary = summarizeOpenDbPods(JSON.parse(podsJson.stdout));
    const leader = summary.leaderReadyNames[0];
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
  kubeconfigPath: string,
  namespace: string,
  user: string,
  password: string,
  statements: string[],
  activeHandles: Set<PortForwardHandle>
): Promise<Array<{ rows: Record<string, unknown>[] }>> {
  const results: Array<{ rows: Record<string, unknown>[] }> = [];
  let index = 0;
  const deadline = Date.now() + 180_000;

  while (index < statements.length) {
    if (Date.now() >= deadline) {
      throw new Error(`timed out executing SQL statements (completed ${index}/${statements.length})`);
    }
    const leaderPod = await findReadyLeaderPod(kubectl, kubeconfigPath, namespace);
    const pf = await startLabPortForward(
      kubectl,
      kubeconfigPath,
      namespace,
      `pod/${leaderPod}`,
      5432,
      activeHandles
    );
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
      await stopLabPortForward(pf, activeHandles);
    }
  }
  return results;
}

export async function runK3sSnapshotLab(): Promise<void> {
  const stampBefore = await defaultKubeConfigStamp();
  const labDir = join(repoRoot, "tmp", `raft09g-lab-${process.pid}`);
  const kubeconfigPath = assertIsolatedKubeconfigPath(join(labDir, "kubeconfig"), repoRoot);
  const clusterName = assertLabClusterName(`${LAB_CLUSTER_PREFIX}${process.pid}`);
  const expectedContext = `k3d-${clusterName}`;
  const binaryPath = join(repoRoot, "target", "debug", "opendb-node");
  await access(binaryPath);

  const k3d = await resolveBinary("k3d");
  const kubectl = await resolveBinary("kubectl");
  const baseImage = await readNodedevBaseImage();

  await mkdir(labDir, { recursive: true, mode: 0o700 });
  // Create the worktree-local kubeconfig file BEFORE invoking any k3d or
  // kubectl command so every child process receives an existing, isolated
  // `KUBECONFIG` path and never falls back to `~/.kube/config`.
  await writeFile(kubeconfigPath, "", { mode: 0o600 });
  await chmod(kubeconfigPath, 0o600);

  let clusterNameReserved = false;
  let imageBuildAttempted = false;
  let pgRun: PgwireRun | null = null;
  const activePortForwards = new Set<PortForwardHandle>();

  const cleanupController = createIdempotentCleanupController(async (reason: string) => {
    for (const handle of Array.from(activePortForwards)) {
      await stopLabPortForward(handle, activePortForwards).catch(() => {});
    }
    if (pgRun !== null) {
      pgRun.cleanup();
      pgRun = null;
    }

    const plan = buildLabCleanupPlan({
      k3d,
      clusterName,
      clusterNameReserved,
      imageTag: LAB_IMAGE_TAG,
      imageBuildAttempted,
      labDir,
      kubeconfigPath
    });

    if (plan.k3dDelete !== null) {
      console.log(`k3s-snapshot-lab: deleting disposable k3d cluster ${clusterName} (${reason})`);
      await runLabCommand(plan.k3dDelete, { timeoutMs: 120_000 }).catch((err) => {
        console.error(`failed to delete lab cluster ${clusterName}:`, err);
      });
    }
    if (plan.dockerRmi !== null) {
      await captureCommand(plan.dockerRmi.command, plan.dockerRmi.args, {
        timeoutMs: 30_000
      }).catch(() => {});
    }
    await rm(plan.removeLabDir, { recursive: true, force: true }).catch(() => {});
    await assertDefaultKubeConfigUnchanged(stampBefore, `postcondition (${reason})`);
    console.log("k3s-snapshot-lab: verified ~/.kube/config unchanged");
  });

  const unregisterSignals = registerLabSignalHandlers((signal) => {
    console.error(`k3s-snapshot-lab: received ${signal}, running isolated cleanup`);
    const exitCode = signal === "SIGINT" ? 130 : signal === "SIGTERM" ? 143 : 129;
    void cleanupController
      .runOnce(signal)
      .catch((err) => {
        console.error(`k3s-snapshot-lab: cleanup error during ${signal}:`, err);
      })
      .finally(() => {
        process.exit(exitCode);
      });
  });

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
    imageBuildAttempted = true;
    await captureCommand(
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

    // Precondition check: confirm ~/.kube/config is intact before any k3d call.
    await assertDefaultKubeConfigUnchanged(stampBefore, "precondition before k3d cluster create");

    const apiPort = await allocateEphemeralPort();
    const createCmd = buildK3dClusterCreateCommand(k3d, clusterName, apiPort, kubeconfigPath);
    console.log(`k3s-snapshot-lab: creating disposable k3d cluster ${clusterName} on 127.0.0.1:${apiPort}`);
    // Reserve the prefix-guarded name BEFORE invoking create so even a signal
    // arriving mid-create runs `k3d cluster delete <clusterName>`.
    clusterNameReserved = true;
    await runLabCommand(createCmd, { timeoutMs: 240_000 });

    const kubeYaml = await runLabCommand(
      buildK3dKubeconfigGetCommand(k3d, clusterName, kubeconfigPath),
      { timeoutMs: 30_000 }
    );
    await writeFile(kubeconfigPath, kubeYaml.stdout, { mode: 0o600 });
    await chmod(kubeconfigPath, 0o600);

    // Enforce the existing `kubeContextIsAllowed` guard against the isolated kubeconfig.
    const ctxOut = await runLabCommand(
      buildKubectlCommand(kubectl, ["config", "current-context"], kubeconfigPath),
      { timeoutMs: 15_000 }
    );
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
    await captureCommand("docker", ["save", "-o", imageTar, LAB_IMAGE_TAG], {
      timeoutMs: 120_000
    });
    await runLabCommand(
      buildK3dImageImportCommand(k3d, imageTar, clusterName, kubeconfigPath),
      { timeoutMs: 180_000 }
    );

    // Apply namespace, disposable SCRAM Secrets, and 3-node StatefulSet.
    const manifests = renderLabManifests({
      namespace: LAB_NAMESPACE,
      image: LAB_IMAGE_TAG,
      replicas: LAB_DEFAULT_REPLICAS,
      logThreshold: 8,
      keepLogs: 2,
      minFreeBytes: 1_048_576
    });
    const nsOut = await runLabCommand(
      buildKubectlCommand(
        kubectl,
        ["create", "namespace", LAB_NAMESPACE, "--dry-run=client", "-o", "yaml"],
        kubeconfigPath
      )
    );
    await runLabCommand(buildKubectlCommand(kubectl, ["apply", "-f", "-"], kubeconfigPath), {
      input: nsOut.stdout
    });

    pgRun = preparePgwireRun({ label: "k3s-snap-lab" });
    const verifierYaml = await runLabCommand(
      buildKubectlCommand(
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
        kubeconfigPath
      ),
      { credentialLabel: `k3s snapshot lab: render Secret ${PGWIRE_VERIFIER_SECRET.name}` }
    );
    await runLabCommand(buildKubectlCommand(kubectl, ["apply", "-f", "-"], kubeconfigPath), {
      credentialLabel: `k3s snapshot lab: apply Secret ${PGWIRE_VERIFIER_SECRET.name}`,
      input: verifierYaml.stdout
    });

    const clientYaml = await runLabCommand(
      buildKubectlCommand(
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
        kubeconfigPath
      ),
      { credentialLabel: `k3s snapshot lab: render Secret ${PGWIRE_CLIENT_SECRET.name}` }
    );
    await runLabCommand(buildKubectlCommand(kubectl, ["apply", "-f", "-"], kubeconfigPath), {
      credentialLabel: `k3s snapshot lab: apply Secret ${PGWIRE_CLIENT_SECRET.name}`,
      input: clientYaml.stdout
    });

    await runLabCommand(buildKubectlCommand(kubectl, ["apply", "-f", "-"], kubeconfigPath), {
      input: manifests
    });

    // Wait for all 3 pods running and a Ready leader + D-9 finalized cluster.
    const podNames = ["opendb-0", "opendb-1", "opendb-2"];
    await pollUntil("all 3 opendb pods running and D-9 finalized", 180_000, 2_000, async () => {
      const podsJson = await runLabCommand(
        buildKubectlCommand(
          kubectl,
          ["get", "pods", "-n", LAB_NAMESPACE, "-l", "app.kubernetes.io/name=opendb", "-o", "json"],
          kubeconfigPath
        )
      );
      const summary = summarizeOpenDbPods(JSON.parse(podsJson.stdout));
      if (summary.runningCount !== LAB_DEFAULT_REPLICAS) {
        throw new Error(`only ${summary.runningCount}/${LAB_DEFAULT_REPLICAS} pods running`);
      }
      if (summary.leaderReadyNames.length !== 1) {
        throw new Error(`expected 1 ready leader, found ${summary.leaderReadyNames.length}`);
      }
      for (const pod of podNames) {
        const st = await fetchPodStatus(
          kubectl,
          kubeconfigPath,
          LAB_NAMESPACE,
          pod,
          activePortForwards
        );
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
      return summary.leaderReadyNames[0]!;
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
      kubeconfigPath,
      LAB_NAMESPACE,
      pgRun.user,
      pgRun.password,
      cycle1Statements,
      activePortForwards
    );

    // Wait for Cycle 1 snapshot + purge on all 3 pods and record baseline PVC bytes.
    const cycle1Gens: Record<string, number> = {};
    await pollUntil("cycle 1 snapshot + purge on all 3 pods", 90_000, 1_500, async () => {
      for (const pod of podNames) {
        const st = await fetchPodStatus(
          kubectl,
          kubeconfigPath,
          LAB_NAMESPACE,
          pod,
          activePortForwards
        );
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
      baselineBytes[pod] = await measureRootRangeBytes(kubectl, kubeconfigPath, LAB_NAMESPACE, pod);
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
      kubeconfigPath,
      LAB_NAMESPACE,
      pgRun.user,
      pgRun.password,
      cycle2to4Statements,
      activePortForwards
    );

    // Assert multiple snapshot cycles completed and PVC usage stayed bounded.
    const cycle4Gens: Record<string, number> = {};
    await pollUntil("cycle 4 snapshots advance on all 3 pods", 90_000, 1_500, async () => {
      for (const pod of podNames) {
        const st = await fetchPodStatus(
          kubectl,
          kubeconfigPath,
          LAB_NAMESPACE,
          pod,
          activePortForwards
        );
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
      afterCyclesBytes[pod] = await measureRootRangeBytes(
        kubectl,
        kubeconfigPath,
        LAB_NAMESPACE,
        pod
      );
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

    // Scale StatefulSet to 2 so `opendb-2` is completely stopped before wiping
    // its PVC (`data-opendb-2`) from a short-lived helper pod, preventing any
    // live process from rewriting or fsyncing state during the wipe.
    const wipedPod = "opendb-2";
    const wipedPvc = "data-opendb-2";
    const targetGenBeforeWipe = Math.min(...Object.values(cycle4Gens));
    console.log(
      `k3s-snapshot-lab: scaling StatefulSet to 2 to stop ${wipedPod} before wiping ${wipedPvc} (targetGen >= ${targetGenBeforeWipe})`
    );
    await runLabCommand(
      buildKubectlCommand(
        kubectl,
        ["scale", "statefulset/opendb", "--replicas=2", "-n", LAB_NAMESPACE],
        kubeconfigPath
      ),
      { timeoutMs: 60_000 }
    );
    await pollUntil(`${wipedPod} terminated`, 90_000, 1_000, async () => {
      const podsJson = await runLabCommand(
        buildKubectlCommand(
          kubectl,
          ["get", "pods", "-n", LAB_NAMESPACE, "-l", "app.kubernetes.io/name=opendb", "-o", "json"],
          kubeconfigPath
        )
      );
      const list = JSON.parse(podsJson.stdout) as {
        items?: Array<{ metadata?: { name?: string } }>;
      };
      if (list.items?.some((p) => p.metadata?.name === wipedPod)) {
        throw new Error(`${wipedPod} still terminating`);
      }
    });
    // Ensure remaining 2-of-3 quorum has a Ready leader.
    await findReadyLeaderPod(kubectl, kubeconfigPath, LAB_NAMESPACE);

    const wipeManifest = renderWipeHelperPodManifest(LAB_NAMESPACE, LAB_IMAGE_TAG, wipedPvc);
    await runLabCommand(buildKubectlCommand(kubectl, ["apply", "-f", "-"], kubeconfigPath), {
      input: wipeManifest,
      timeoutMs: 30_000
    });
    try {
      await pollUntil(`${LAB_WIPE_POD_NAME} completes PVC wipe`, 90_000, 1_000, async () => {
        const podJson = await runLabCommand(
          buildKubectlCommand(
            kubectl,
            ["get", "pod", LAB_WIPE_POD_NAME, "-n", LAB_NAMESPACE, "-o", "json"],
            kubeconfigPath
          )
        );
        const pod = JSON.parse(podJson.stdout) as { status?: { phase?: string } };
        if (pod.status?.phase === "Failed") {
          throw new Error(`${LAB_WIPE_POD_NAME} failed to wipe ${wipedPvc}`);
        }
        if (pod.status?.phase !== "Succeeded") {
          throw new Error(`${LAB_WIPE_POD_NAME} phase=${String(pod.status?.phase)}`);
        }
      });
    } finally {
      await runLabCommand(
        buildKubectlCommand(
          kubectl,
          ["delete", "pod", LAB_WIPE_POD_NAME, "-n", LAB_NAMESPACE, "--ignore-not-found=true", "--wait=true"],
          kubeconfigPath
        ),
        { timeoutMs: 60_000 }
      ).catch(() => {});
    }

    await runLabCommand(
      buildKubectlCommand(
        kubectl,
        ["scale", "statefulset/opendb", `--replicas=${LAB_DEFAULT_REPLICAS}`, "-n", LAB_NAMESPACE],
        kubeconfigPath
      ),
      { timeoutMs: 60_000 }
    );

    const wipedStatus = await pollUntil(
      `wiped pod ${wipedPod} snapshot catch-up`,
      180_000,
      2_000,
      async () => {
        const st = await fetchPodStatus(
          kubectl,
          kubeconfigPath,
          LAB_NAMESPACE,
          wipedPod,
          activePortForwards
        );
        const gen = st.snapshot?.generationIndex ?? 0;
        const rx = st.snapshot?.transferBytesReceived ?? 0;
        if (
          rx <= 0 ||
          gen < targetGenBeforeWipe ||
          st.snapshot?.purgedLogId === null ||
          !st.rootDescriptorKnown
        ) {
          throw new Error(
            `${wipedPod} catching up: rx=${rx} gen=${gen} purged=${String(st.snapshot?.purgedLogId)} root=${String(st.rootDescriptorKnown)}`
          );
        }
        return st;
      }
    );
    const wipedBytes = await measureRootRangeBytes(
      kubectl,
      kubeconfigPath,
      LAB_NAMESPACE,
      wipedPod
    );
    console.log("k3s-snapshot-lab: wiped pod caught up via snapshot", {
      wipedPod,
      transferBytesReceived: wipedStatus.snapshot?.transferBytesReceived,
      generationIndex: wipedStatus.snapshot?.generationIndex,
      purgedLogId: wipedStatus.snapshot?.purgedLogId,
      wipedBytes
    });

    // Verify post-catchup writes and row count through pgwire.
    const queryOut = await execSqlOnLeaderWithRetry(
      kubectl,
      kubeconfigPath,
      LAB_NAMESPACE,
      pgRun.user,
      pgRun.password,
      [
        "INSERT INTO snap_lab VALUES (25, 'post-wipe-ok')",
        "SELECT COUNT(*) AS cnt FROM snap_lab"
      ],
      activePortForwards
    );
    const rowCount = Number(queryOut[1]?.rows[0]?.cnt ?? 0);
    if (rowCount !== 25) {
      throw new Error(`expected 25 rows in snap_lab after wipe catch-up, got ${rowCount}`);
    }
    console.log("k3s-snapshot-lab: post-catchup SQL verification passed", { rowCount });
  } finally {
    try {
      await cleanupController.runOnce("finally");
    } finally {
      unregisterSignals();
    }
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
