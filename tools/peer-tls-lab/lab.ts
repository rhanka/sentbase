#!/usr/bin/env node --import tsx
/**
 * Peer TLS lab (ODB-RAFT-11j, spec §14 lot 11j).
 *
 * Runs the shipping image and the base stager on an isolated, disposable
 * k3d cluster under the fleet rule, with features off (§11.3). This
 * session's scenario, in order:
 *
 *   1. Recreate the k3d cluster with a volume mount for the PKI directory
 *      (the §12.3 source layout is one directory per generation plus a
 *      symlink switched by rename; real symlinks survive a volume mount,
 *      not a Secret, whose keys the kubelet materializes as regular files).
 *   2. Import the shipping image (built out of band with
 *      `make poc-image IMAGE_TAG=opendb-node:peer-tls-lab`).
 *   3. Issue the CA and one certificate per node (90 days, §12.3 profile)
 *      and build the source layout with real symlinks, one directory per
 *      pod so each pod presents its own identity (§12.2 per-pod identity).
 *   4. Deploy the base StatefulSet rendered for the lab: shipping image,
 *      peer-TLS source as a hostPath volume into the mounted PKI directory
 *      with a per-pod subPathExpr, updateStrategy OnDelete (§12.2: /ready is
 *      true only on the leader, so the migration is an OnDelete rollout),
 *      mode `off`, features off.
 *   5. Verify the stager gates node start: with the per-pod source
 *      directories empty the pods stay in init and the node container is
 *      never created; after the first generation is published the pods
 *      start.
 *   6. Verify /status shows peerTls mode `off` on every pod.
 *   7. Attempt the permissive OnDelete migration on one non-leader pod
 *      (§10.5 step 2, first replacement of an all-old fleet) and record
 *      what completes and what does not.
 *   8. Write a structured result file (tmp/peer-tls-lab/result.json).
 *
 * Not covered by this session's scenario (recorded as not run in
 * .h2a/RAFT11J-REPORT.md): the full §10.5 roll to fleet confirmation under
 * write load, leader replacement, full CA overlap rotation with no pod
 * restart, a pod with another cluster's certificate refused, and the
 * retained-state lagging follower that needs a snapshot.
 *
 * KUBERNETES SAFETY (absolute):
 *   - The tool refuses to run unless KUBECONFIG is set, points inside this
 *     worktree, and the current context name matches the lab's own cluster
 *     name. It never reads or writes ~/.kube/config.
 *   - The cluster is a disposable k3d cluster created through the ambient
 *     docker context and torn down at the end. There is no fallback to any
 *     existing cluster: if an isolated cluster cannot be created, the tool
 *     reports "not run: no isolated cluster" and exits.
 *
 * Usage:
 *   node --import tsx tools/peer-tls-lab/lab.ts up      # create cluster + run
 *   node --import tsx tools/peer-tls-lab/lab.ts down    # tear down
 *   node --import tsx tools/peer-tls-lab/lab.ts run     # run against the lab cluster
 *   node --import tsx tools/peer-tls-lab/lab.ts status # print guard state
 */

import { execFile, spawn } from "node:child_process";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
  symlinkSync,
  writeFileSync
} from "node:fs";
import { dirname, isAbsolute, join, relative, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { parseDocument, stringify } from "yaml";

import { preparePgwireRun } from "../pgwire-run.js";

const execFileAsync = promisify(execFile);
const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");

// ----- Lab identity ------------------------------------------------------

const LAB_CLUSTER_NAME = "opendb-peer-tls-lab";
const LAB_CONTEXT_NAME = `k3d-${LAB_CLUSTER_NAME}`;
const LAB_NAMESPACE = "opendb-system";
// The TLS cluster name encoded in the certificate URI SAN identities
// (§6.2). Distinct from the k3d cluster name on purpose: the two name
// spaces are unrelated and sharing one string would hide a mix-up.
const TLS_CLUSTER_NAME = "opendb-peer-tls";
const LAB_DIR = join(repoRoot, "tmp", "peer-tls-lab");
const LAB_KUBECONFIG = join(LAB_DIR, "kubeconfig");
const LAB_IMAGE_TAG = "opendb-node:peer-tls-lab";
// The PKI directory the k3d nodes mount at /pki (k3d --volume). The
// private half (CA key, node keys, CSRs) stays outside the mount; only the
// per-pod source layout is mounted into the cluster.
const PKI_MOUNT_HOST = join(LAB_DIR, "pki");
const PKI_MOUNT_NODE = "/pki";
const PKI_PRIVATE = join(LAB_DIR, "pki-private");
const POD_NAMES = ["opendb-0", "opendb-1", "opendb-2"];
const RESULT_FILE = join(LAB_DIR, "result.json");

// ----- KUBECONFIG safety guards (absolute) -------------------------------

class KubeSafetyError extends Error {}

/**
 * Verify the KUBECONFIG guards. Returns the resolved kubeconfig path and
 * context name when all guards pass; throws KubeSafetyError otherwise.
 *
 * Guards (each refuses with a clear error):
 *   1. KUBECONFIG must be set.
 *   2. KUBECONFIG must point inside this worktree — canonicalized with
 *      realpathSync so a symlink inside the worktree pointing outside is
 *      refused too (review P2-1).
 *   3. The kubeconfig file must exist (the lab created it).
 *   4. The current context name must match the lab's own cluster name.
 */
async function verifyKubeSafety(): Promise<{ kubeconfig: string; context: string }> {
  const kubeconfigEnv = process.env.KUBECONFIG;
  if (kubeconfigEnv === undefined || kubeconfigEnv.trim() === "") {
    throw new KubeSafetyError(
      "KUBECONFIG is unset. The peer-TLS lab refuses to run without an explicit " +
        `KUBECONFIG pointing inside this worktree (expected: ${LAB_KUBECONFIG}). ` +
        "It never reads ~/.kube/config and never falls back to an existing cluster."
    );
  }

  const kubeconfig = resolve(kubeconfigEnv);
  // Canonicalize before the containment check: resolve() alone lets a
  // symlink placed inside tmp/peer-tls-lab/ that points outside the
  // worktree pass the relative() test (review P2-1). The file must exist
  // (guard 3 below), so realpathSync resolves the whole chain.
  let canonical: string;
  try {
    canonical = realpathSync(kubeconfig);
  } catch {
    throw new KubeSafetyError(
      `KUBECONFIG file does not exist: ${kubeconfig}. ` +
        "Run the lab with 'up' first so it creates its own isolated cluster and kubeconfig."
    );
  }
  const rel = relative(repoRoot, canonical);
  if (rel.startsWith("..") || isAbsolute(rel)) {
    throw new KubeSafetyError(
      `KUBECONFIG points outside this worktree: ${kubeconfig} (resolves to ${canonical}). ` +
        `The lab only runs against a kubeconfig it created itself inside ${repoRoot} ` +
        `(expected: ${LAB_KUBECONFIG}). Refusing to touch any other cluster.`
    );
  }

  // Read the current context from the lab's own kubeconfig only. We never
  // invoke kubectl without --kubeconfig pointing at this file and
  // --context naming the lab's own context (review P2-1: the explicit
  // --context closes the TOCTOU window if the file changes after this
  // check).
  let context: string;
  try {
    const { stdout } = await execFileAsync(
      "kubectl",
      ["--kubeconfig", canonical, "--context", LAB_CONTEXT_NAME, "config", "current-context"],
      { timeout: 10_000 }
    );
    context = stdout.trim();
  } catch (error) {
    throw new KubeSafetyError(
      `cannot read the current context from ${canonical}: ${formatError(error)}`
    );
  }

  if (context !== LAB_CONTEXT_NAME) {
    throw new KubeSafetyError(
      `current context is ${JSON.stringify(context)}, expected ${JSON.stringify(LAB_CONTEXT_NAME)}. ` +
        "The lab only runs against its own disposable cluster; refusing to touch any other context."
    );
  }

  return { kubeconfig: canonical, context };
}

// ----- Result recording ---------------------------------------------------

type StepStatus = "ok" | "failed" | "not-run";

interface StepResult {
  step: string;
  status: StepStatus;
  detail: string;
}

const results: StepResult[] = [];

function record(step: string, status: StepStatus, detail: string): void {
  results.push({ step, status, detail });
  const mark = status === "ok" ? "OK" : status === "failed" ? "FAILED" : "NOT RUN";
  console.log(`lab: [${mark}] ${step}: ${detail}`);
}

function writeResults(): void {
  mkdirSync(LAB_DIR, { recursive: true });
  writeFileSync(RESULT_FILE, JSON.stringify({ results }, null, 2) + "\n");
  console.log(`lab: results written to ${RESULT_FILE}`);
}

// ----- Cluster lifecycle -------------------------------------------------

async function clusterExists(): Promise<boolean> {
  try {
    const { stdout } = await execFileAsync("k3d", ["cluster", "list", "-o", "json"], {
      timeout: 15_000
    });
    const clusters = JSON.parse(stdout) as Array<{ name: string }>;
    return clusters.some((c) => c.name === LAB_CLUSTER_NAME);
  } catch {
    return false;
  }
}

async function clusterUp(): Promise<void> {
  // If KUBECONFIG is set, it must already point at the lab's own
  // kubeconfig path (review P2-2): silently accepting an unrelated
  // kubeconfig inside the worktree (another lab's cluster) would surprise
  // callers by overwriting LAB_KUBECONFIG and reassigning the env var.
  const kubeconfigEnv = process.env.KUBECONFIG;
  if (kubeconfigEnv !== undefined && kubeconfigEnv.trim() !== "") {
    const pointed = resolve(kubeconfigEnv);
    if (pointed !== LAB_KUBECONFIG) {
      throw new KubeSafetyError(
        `KUBECONFIG is set to ${pointed}, but the lab only runs against its own ` +
          `kubeconfig ${LAB_KUBECONFIG}. Unset KUBECONFIG or point it at the lab's ` +
          "own file; refusing to create the lab cluster while KUBECONFIG names another one."
      );
    }
  }

  // Reset the PKI directories so every `up` starts from a clean slate: a
  // previous run's published generations would otherwise violate the
  // gate-closed precondition (empty source) in phase A.
  rmSync(PKI_MOUNT_HOST, { recursive: true, force: true });
  rmSync(PKI_PRIVATE, { recursive: true, force: true });
  mkdirSync(PKI_MOUNT_HOST, { recursive: true });
  mkdirSync(PKI_PRIVATE, { recursive: true, mode: 0o700 });

  const exists = await clusterExists();
  if (exists) {
    console.log(`lab: cluster ${LAB_CLUSTER_NAME} already exists; reusing`);
  } else {
    console.log(`lab: creating disposable k3d cluster ${LAB_CLUSTER_NAME}`);
    console.log(`lab: mounting ${PKI_MOUNT_HOST} at ${PKI_MOUNT_NODE} on every node`);
    await execFileAsync(
      "k3d",
      [
        "cluster",
        "create",
        LAB_CLUSTER_NAME,
        "--servers",
        "1",
        "--agents",
        "3",
        "--volume",
        `${PKI_MOUNT_HOST}:${PKI_MOUNT_NODE}@all`,
        "--kubeconfig-update-default=false",
        "--kubeconfig-switch-context=false",
        "--wait",
        "--timeout",
        "4m"
      ],
      { timeout: 300_000, maxBuffer: 16 * 1024 * 1024 }
    );
  }

  // Write the kubeconfig to the lab's own path inside the worktree. k3d
  // writes to ~/.kube/config by default; we redirect it explicitly and
  // never read that default file.
  console.log(`lab: writing kubeconfig to ${LAB_KUBECONFIG}`);
  const { stdout } = await execFileAsync("k3d", ["kubeconfig", "get", LAB_CLUSTER_NAME], {
    timeout: 30_000
  });
  writeFileSync(LAB_KUBECONFIG, stdout, { mode: 0o600 });

  // Verify the guards pass against the kubeconfig we just wrote.
  process.env.KUBECONFIG = LAB_KUBECONFIG;
  const { context } = await verifyKubeSafety();
  console.log(`lab: kubeconfig=${LAB_KUBECONFIG} context=${context}`);
}

async function clusterDown(): Promise<void> {
  console.log(`lab: tearing down cluster ${LAB_CLUSTER_NAME}`);
  try {
    await execFileAsync("k3d", ["cluster", "delete", LAB_CLUSTER_NAME], {
      timeout: 120_000,
      maxBuffer: 16 * 1024 * 1024
    });
  } catch (error) {
    console.warn(`lab: cluster delete failed (may not exist): ${formatError(error)}`);
  }
  rmSync(LAB_KUBECONFIG, { force: true });
  console.log("lab: torn down");
}

// ----- Shipping image ------------------------------------------------------

/**
 * The lab runs the shipping image, built out of band through make
 * (`make poc-image IMAGE_TAG=opendb-node:peer-tls-lab`, which compiles the
 * static musl binary with OPENDB_SHIPPING_BUILD=1 and packs Dockerfile.alpine).
 * The tool refuses to run without it rather than building outside make.
 */
async function importShippingImage(): Promise<void> {
  try {
    await execFileAsync("docker", ["image", "inspect", LAB_IMAGE_TAG], { timeout: 30_000 });
  } catch {
    throw new Error(
      `shipping image ${LAB_IMAGE_TAG} is not present in the ambient docker context. ` +
        `Build it through make first: make poc-image IMAGE_TAG=${LAB_IMAGE_TAG} ` +
        "(check df -BG / first; at most 2 builds). The lab never builds outside make."
    );
  }

  // k3d image import mounts /var/run/docker.sock into its tools container
  // unconditionally (k3d issues #762, #1272): on a host whose docker daemon
  // lives at a non-standard socket (this one: the kiri context at
  // /run/kiri/docker.sock) the tools container talks to the wrong daemon and
  // the import fails with "No such image". The lab therefore imports the
  // image the way k3d does internally, but through the ambient docker
  // context: `docker save` on the host piped to `ctr -n k8s.io image import`
  // inside each k3s node container. Both sides use the same ambient context,
  // so the image always comes from the daemon that has it.
  const { stdout } = await execFileAsync(
    "docker",
    ["ps", "--filter", `label=k3d.cluster=${LAB_CLUSTER_NAME}`, "--format", "{{.Names}}"],
    { timeout: 30_000 }
  );
  const nodes = stdout
    .split("\n")
    .map((n) => n.trim())
    .filter((n) => /-server-\d+$|-agent-\d+$/.test(n));
  if (nodes.length === 0) {
    throw new Error(`no k3s node containers found for cluster ${LAB_CLUSTER_NAME}`);
  }

  console.log(`lab: importing ${LAB_IMAGE_TAG} into ${nodes.length} k3s nodes of ${LAB_CLUSTER_NAME}`);
  for (const node of nodes) {
    await new Promise<void>((resolvePromise, reject) => {
      const save = spawn("docker", ["save", LAB_IMAGE_TAG], { stdio: ["ignore", "pipe", "pipe"] });
      const load = spawn("docker", ["exec", "-i", node, "ctr", "-n", "k8s.io", "image", "import", "-"], {
        stdio: ["pipe", "pipe", "pipe"]
      });
      let stderr = "";
      load.stderr.setEncoding("utf8");
      load.stderr.on("data", (chunk: string) => {
        stderr += chunk;
      });
      save.stdout.pipe(load.stdin);
      save.once("error", (error) => reject(new Error(`docker save failed: ${formatError(error)}`)));
      save.once("close", (code) => {
        if (code !== 0) reject(new Error(`docker save exited ${String(code)}`));
      });
      load.once("error", (error) => reject(new Error(`docker exec on ${node} failed: ${formatError(error)}`)));
      load.once("close", (code) => {
        if (code === 0) {
          resolvePromise();
          return;
        }
        reject(new Error(`ctr import on ${node} exited ${String(code)}: ${stderr.trim()}`));
      });
    });
    console.log(`lab:   imported into ${node}`);
  }
  record("import shipping image", "ok", `${LAB_IMAGE_TAG} imported into ${nodes.length} k3s nodes via docker save | ctr import`);
}

// ----- Certificate issuance (§12.3, owner decisions) ----------------------

/**
 * Issue the CA and one certificate per node per §12.3 and the owner
 * decisions: EC P-256, 90 days, SAN URI:opendb://<cluster>/node/<id>,
 * extendedKeyUsage = serverAuth, clientAuth, keyUsage = digitalSignature.
 *
 * Layout (real symlinks, §12.3 "one directory per generation and a symlink
 * switched by rename"):
 *
 *   pki-private/                     not mounted into the cluster
 *     ca.key, ca.crt, node-<id>.key, node-<id>.csr, node-<id>.ext
 *   pki/<tls-cluster>/nodes/<pod>/   mounted at /pki on every k3d node
 *     current -> gen-1               the single atomic pointer (§12.1)
 *     gen-1/tls.crt                  the leaf (chain of one)
 *     gen-1/tls.key                  one unencrypted PEM block
 *     gen-1/ca.crt                   the trust bundle (one anchor)
 *
 * The mounted files are mode 0644 so the stager (the pod's UID 10001) can
 * read them through the bind mount, which preserves the host ownership and
 * applies no fsGroup widening to a hostPath volume. The stager re-copies
 * each file with install -m 0400 into the memory-backed staging volume,
 * where the node's owner-only check passes. This relaxation is lab-only:
 * production uses per-workload key issuance whose policy binds each pod to
 * its own identity (§12.2), and the CA key never enters the mount.
 */
async function issueCertificates(): Promise<void> {
  const openssl = (args: string[]) => execFileAsync("openssl", args, { timeout: 30_000 });

  const caKey = join(PKI_PRIVATE, "ca.key");
  const caCrt = join(PKI_PRIVATE, "ca.crt");
  await openssl(["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", caKey]);
  await openssl([
    "req", "-x509", "-new", "-key", caKey, "-sha256", "-days", "3650",
    "-subj", `/CN=${TLS_CLUSTER_NAME}-ca`,
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign",
    "-out", caCrt
  ]);

  const nodesRoot = join(PKI_MOUNT_HOST, TLS_CLUSTER_NAME, "nodes");
  for (const podName of POD_NAMES) {
    const nodeId = podName.slice(podName.lastIndexOf("-") + 1);
    const identity = `opendb://${TLS_CLUSTER_NAME}/node/${nodeId}`;
    const nodeKey = join(PKI_PRIVATE, `node-${nodeId}.key`);
    const nodeCsr = join(PKI_PRIVATE, `node-${nodeId}.csr`);
    const nodeCrt = join(PKI_PRIVATE, `node-${nodeId}.crt`);

    await openssl(["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", nodeKey]);
    await openssl([
      "req", "-new", "-key", nodeKey,
      "-subj", `/CN=${TLS_CLUSTER_NAME}-node-${nodeId}`,
      "-out", nodeCsr
    ]);

    const extfile = join(PKI_PRIVATE, `node-${nodeId}.ext`);
    writeFileSync(
      extfile,
      [
        "basicConstraints=critical,CA:FALSE",
        "keyUsage=critical,digitalSignature",
        "extendedKeyUsage=serverAuth,clientAuth",
        `subjectAltName=URI:${identity}`
      ].join("\n") + "\n"
    );

    await openssl([
      "x509", "-req", "-in", nodeCsr,
      "-CA", caCrt, "-CAkey", caKey, "-CAcreateserial",
      "-days", "90", "-sha256",
      "-extfile", extfile,
      "-out", nodeCrt
    ]);

    // The per-pod source directory. Created empty first (the gate-closed
    // phase); publishSourceGeneration fills it.
    mkdirSync(join(nodesRoot, podName), { recursive: true });
  }

  // Private material stays owner-only on the host.
  chmodSync(caKey, 0o600);
  chmodSync(caCrt, 0o600);
  for (const podName of POD_NAMES) {
    const nodeId = podName.slice(podName.lastIndexOf("-") + 1);
    chmodSync(join(PKI_PRIVATE, `node-${nodeId}.key`), 0o600);
  }

  record(
    "issue certificates",
    "ok",
    `CA + one 90-day EC P-256 leaf per node (identity opendb://${TLS_CLUSTER_NAME}/node/<id>) in ${PKI_PRIVATE}`
  );
}

/**
 * Publish one generation into every pod's source directory and switch the
 * `current` symlink by rename (§12.1 one atomic source). The generation
 * directory is built beside the pointer and the symlink is created last, so
 * a reader never sees a pointer at an incomplete generation.
 */
function publishSourceGeneration(generation: string): void {
  const nodesRoot = join(PKI_MOUNT_HOST, TLS_CLUSTER_NAME, "nodes");
  for (const podName of POD_NAMES) {
    const nodeId = podName.slice(podName.lastIndexOf("-") + 1);
    const podDir = join(nodesRoot, podName);
    const genDir = join(podDir, generation);
    mkdirSync(genDir, { recursive: true });
    // 0644 on the mounted copy: the stager (UID 10001) reads through the
    // bind mount, which applies no fsGroup widening to a hostPath volume.
    // The stager's install -m 0400 copy is what the node accepts.
    writeFileSync(join(genDir, "tls.crt"), readFileSync(join(PKI_PRIVATE, `node-${nodeId}.crt`)), { mode: 0o644 });
    writeFileSync(join(genDir, "tls.key"), readFileSync(join(PKI_PRIVATE, `node-${nodeId}.key`)), { mode: 0o644 });
    writeFileSync(join(genDir, "ca.crt"), readFileSync(join(PKI_PRIVATE, "ca.crt")), { mode: 0o644 });
    // Switch the pointer by rename: create the new symlink beside the old
    // one, then rename it over. POSIX rename(2) replaces an existing
    // symlink atomically — removing the old one first (the pre-review
    // code) opened a window where `current` did not exist at all (P1-7).
    const tmp = join(podDir, `.current.tmp.${process.pid}`);
    rmSync(tmp, { force: true });
    symlinkSync(generation, tmp);
    renameSync(tmp, join(podDir, "current"));
  }
}

// ----- kubectl helpers (always with the lab kubeconfig and context) -------

let labKubeconfig: string = LAB_KUBECONFIG;

async function kubectl(args: string[], options: { timeout?: number } = {}): Promise<string> {
  const { stdout } = await execFileAsync(
    "kubectl",
    ["--kubeconfig", labKubeconfig, "--context", LAB_CONTEXT_NAME, ...args],
    { timeout: options.timeout ?? 30_000, maxBuffer: 16 * 1024 * 1024 }
  );
  return stdout;
}

/**
 * kubectl with a stdin payload (apply -f -). The payload can carry
 * credential material (a rendered Secret), so a failure reports the step
 * label and the exit code only, never the streams.
 */
async function kubectlWithStdin(
  label: string,
  args: string[],
  input: string,
  options: { timeout?: number } = {}
): Promise<string> {
  return await new Promise<string>((resolvePromise, reject) => {
    const child = spawn(
      "kubectl",
      ["--kubeconfig", labKubeconfig, "--context", LAB_CONTEXT_NAME, ...args],
      {
        stdio: ["pipe", "pipe", "pipe"]
      }
    );
    const timeoutMs = options.timeout ?? 30_000;
    let stdout = "";
    let stderr = "";
    let finished = false;
    const timer = setTimeout(() => {
      if (finished) return;
      finished = true;
      child.kill("SIGKILL");
      reject(new Error(`${label} timed out after ${timeoutMs}ms; output withheld`));
    }, timeoutMs);
    const finish = (result: () => void): void => {
      if (finished) return;
      finished = true;
      clearTimeout(timer);
      result();
    };
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => {
      stdout += chunk;
    });
    child.stderr.on("data", (chunk: string) => {
      stderr += chunk;
    });
    child.once("error", (error) => {
      finish(() => reject(new Error(`${label} failed: ${formatError(error)}; output withheld`)));
    });
    child.once("close", (code) => {
      if (code === 0) {
        finish(() => resolvePromise(stdout));
        return;
      }
      finish(() =>
        reject(new Error(`${label} failed (exit code ${String(code)}); output withheld`))
      );
    });
    child.stdin.write(input);
    child.stdin.end();
  });
}

async function kubectlOrFail(args: string[], options: { timeout?: number } = {}): Promise<string> {
  try {
    return await kubectl(args, options);
  } catch (error) {
    throw new Error(`kubectl ${args.join(" ")} failed: ${formatError(error)}`);
  }
}

// ----- /status reading ----------------------------------------------------

interface PeerTlsPeerStatus {
  nodeId?: number;
  role?: string;
  outbound?: string;
  inbound?: string;
  outboundAgeMs?: number | null;
  inboundAgeMs?: number | null;
  peerMode?: string | null;
  lastError?: string | null;
}

interface PeerTlsStatus {
  mode?: string;
  enforced?: boolean;
  enforcementBlockedReason?: string | null;
  fleetState?: string;
  cluster?: string;
  nodeId?: number;
  certificate?: { identity?: string; fingerprintSha256?: string; state?: string } | null;
  peers?: PeerTlsPeerStatus[];
}

interface RaftStatus {
  leaderId?: number | null;
  membershipLogId?: string | null;
  voters?: number[];
  learners?: number[];
  clusterCommittedIndex?: number | null;
  localCommittedIndex?: number | null;
  lastAppliedIndex?: number | null;
}

interface PodStatus {
  raft?: RaftStatus;
  peerTls?: PeerTlsStatus;
}

// Port allocator: distinct local ports for concurrent port-forwards.
let nextLocalPort = 18080;

async function readPodStatus(podName: string): Promise<PodStatus> {
  const localPort = nextLocalPort++;
  const pf = spawn(
    "kubectl",
    [
      "--kubeconfig", labKubeconfig,
      "--context", LAB_CONTEXT_NAME,
      "-n", LAB_NAMESPACE, "port-forward", `pod/${podName}`, `${localPort}:8080`
    ],
    { stdio: ["ignore", "pipe", "pipe"] }
  );

  try {
    await waitForPort(localPort, 15_000);
    const response = await fetch(`http://127.0.0.1:${localPort}/status`, {
      signal: AbortSignal.timeout(5000)
    });
    if (!response.ok) {
      throw new Error(`GET /status on ${podName} returned ${response.status}`);
    }
    return (await response.json()) as PodStatus;
  } finally {
    pf.kill("SIGTERM");
  }
}

async function waitForPort(port: number, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(`http://127.0.0.1:${port}/live`, {
        signal: AbortSignal.timeout(1000)
      });
      if (response.ok || response.status === 404) return;
    } catch {
      // Not ready yet.
    }
    await delay(200);
  }
  throw new Error(`port ${port} did not open within ${timeoutMs}ms`);
}

// ----- Pod state reading ---------------------------------------------------

interface ContainerState {
  running?: { startedAt?: string };
  waiting?: { reason?: string; message?: string };
  terminated?: { exitCode?: number; reason?: string; message?: string; finishedAt?: string };
}

interface PodState {
  phase?: string;
  initContainerStatuses?: Array<{ name?: string; state?: ContainerState; lastState?: ContainerState }>;
  containerStatuses?: Array<{ name?: string; state?: ContainerState; ready?: boolean }>;
}

async function readPodState(podName: string): Promise<PodState> {
  const output = await kubectlOrFail([
    "-n", LAB_NAMESPACE, "get", "pod", podName, "-o", "json"
  ]);
  const pod = JSON.parse(output) as { status?: PodState };
  return pod.status ?? {};
}

function nodeContainerStarted(state: PodState): boolean {
  return (state.containerStatuses ?? []).some((c) => c.name === "opendb-node" && c.state?.running !== undefined);
}

function initContainerState(state: PodState, name: string): ContainerState | undefined {
  return (state.initContainerStatuses ?? []).find((c) => c.name === name)?.state;
}

async function waitForPodCondition(
  description: string,
  podNames: string[],
  predicate: (state: PodState) => boolean,
  timeoutMs: number
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let last = "";
  while (Date.now() < deadline) {
    const states = await Promise.all(
      podNames.map((p) => readPodState(p).catch(() => ({}) as PodState))
    );
    if (states.every((s) => predicate(s))) return;
    last = states
      .map((s, i) => `${podNames[i]}:${s.phase ?? "?"}`)
      .join(" ");
    await delay(2000);
  }
  throw new Error(`${description} not reached within ${timeoutMs}ms (last: ${last})`);
}

// ----- Lab manifest rendering ----------------------------------------------

/**
 * Render the base StatefulSet for the lab. The base file stays the shipping
 * default; the lab transform is explicit and logged:
 *
 *   1. every image becomes the shipping image tag;
 *   2. the peer-tls-stager init container gains the OPENDB_POD_NAME env
 *      (downward API) and a subPathExpr on its source mount, so each pod
 *      reads its own per-pod source directory (§12.2 per-pod identity);
 *   3. the peer-tls-secret volume becomes a hostPath volume into the PKI
 *      directory the k3d nodes mount at /pki — the §12.3 source layout is
 *      real symlinks, which a Secret volume cannot carry;
 *   4. updateStrategy becomes OnDelete (§12.2: /ready is true only on the
 *      leader, so the migration is an OnDelete rollout).
 *
 * Everything else — the stager command, the probes, the security context,
 * the features-off env — stays byte-identical to the base.
 */
export function renderLabStatefulset(): string {
  const basePath = join(repoRoot, "deploy", "k8s", "base", "statefulset.yaml");
  // toJS() returns a deep copy: mutate the copy and stringify it. The
  // rendered file is a derived lab artifact (tmp/, gitignored); the base
  // file keeps its comments and stays the shipping default.
  const doc = parseDocument(readFileSync(basePath, "utf8"));
  const docBody = doc.toJS() as Record<string, unknown>;
  const spec = docBody.spec as Record<string, unknown>;
  const template = spec.template as Record<string, unknown>;
  const podSpec = template.spec as Record<string, unknown>;

  const initContainers = podSpec.initContainers as Array<Record<string, unknown>>;
  const containers = podSpec.containers as Array<Record<string, unknown>>;
  for (const container of [...initContainers, ...containers]) {
    container.image = LAB_IMAGE_TAG;
  }

  const stager = initContainers.find((c) => c.name === "peer-tls-stager");
  if (stager === undefined) throw new Error("base statefulset has no peer-tls-stager init container");
  const stagerEnv = stager.env as Array<Record<string, unknown>> | undefined;
  stager.env = [
    ...(stagerEnv ?? []),
    {
      name: "OPENDB_POD_NAME",
      valueFrom: { fieldRef: { fieldPath: "metadata.name" } }
    }
  ];
  const stagerMounts = stager.volumeMounts as Array<Record<string, unknown>>;
  const sourceMount = stagerMounts.find((m) => m.name === "peer-tls-secret");
  if (sourceMount === undefined) throw new Error("peer-tls-stager has no peer-tls-secret mount");
  sourceMount.subPathExpr = "$(OPENDB_POD_NAME)";

  const volumes = podSpec.volumes as Array<Record<string, unknown>>;
  const sourceVolume = volumes.find((v) => v.name === "peer-tls-secret");
  if (sourceVolume === undefined) throw new Error("base statefulset has no peer-tls-secret volume");
  delete sourceVolume.secret;
  sourceVolume.hostPath = {
    path: `${PKI_MOUNT_NODE}/${TLS_CLUSTER_NAME}/nodes`,
    type: "Directory"
  };

  spec.updateStrategy = { type: "OnDelete" };

  // QUOTE_DOUBLE on string values: the yaml library otherwise emits strings
  // like "off" unquoted, and Kubernetes' YAML 1.1 parser reads `off` as the
  // boolean false — which the API server rejects for EnvVar.value (a string
  // field). Quoting every string value keeps the round-trip lossless.
  return stringify(docBody, { defaultStringType: "QUOTE_DOUBLE", defaultKeyType: "PLAIN" });
}

// ----- Deploy ---------------------------------------------------------------

async function applyNamespace(): Promise<void> {
  await kubectlWithStdin(
    "lab: apply namespace",
    ["apply", "-f", "-"],
    ["apiVersion: v1", "kind: Namespace", "metadata:", `  name: ${LAB_NAMESPACE}`, ""].join("\n")
  );
}

async function applyPgwireVerifierSecret(): Promise<void> {
  // The verifier document is a credential: it is generated in this process,
  // written owner-only inside the worktree, and applied through a dry-run
  // render. It never appears on a command line.
  const run = preparePgwireRun({ label: "peer-tls-lab" });
  try {
    const rendered = await kubectl([
      "create", "secret", "generic", "opendb-pgwire-verifiers",
      "-n", LAB_NAMESPACE,
      `--from-file=verifiers.json=${run.verifierFile}`,
      "--dry-run=client", "-o", "yaml"
    ]);
    await kubectlWithStdin("lab: apply Secret opendb-pgwire-verifiers", ["apply", "-f", "-"], rendered);
  } finally {
    run.cleanup();
  }
  console.log("lab: applied Secret opendb-pgwire-verifiers");
}

async function applyLabManifests(): Promise<void> {
  await applyNamespace();
  await applyPgwireVerifierSecret();
  for (const name of ["services.yaml", "networkpolicy.yaml"]) {
    await kubectlOrFail(["apply", "-f", join(repoRoot, "deploy", "k8s", "base", name)]);
  }
  const rendered = renderLabStatefulset();
  const renderedPath = join(LAB_DIR, "statefulset.rendered.yaml");
  writeFileSync(renderedPath, rendered);
  await kubectlOrFail(["apply", "-f", renderedPath]);
  console.log(`lab: applied rendered statefulset (${renderedPath})`);
}

// ----- Scenario steps ---------------------------------------------------------

/**
 * Step 5a (gate closed): with the per-pod source directories empty, the
 * stager init container cannot read a `current` pointer, so it fails and
 * the kubelet retries it; the node container is never created. This is the
 * first-publication gate of §12.2 holding node start.
 */
async function verifyGateClosed(): Promise<void> {
  console.log("lab: phase A — source directories empty, the gate must hold node start");
  await applyLabManifests();

  await waitForPodCondition(
    "pods reach the peer-tls-stager init failure",
    POD_NAMES,
    (state) => {
      const stager = initContainerState(state, "peer-tls-stager");
      const last = (state.initContainerStatuses ?? []).find((c) => c.name === "peer-tls-stager")?.lastState;
      return (
        stager?.waiting?.reason === "CrashLoopBackOff" ||
        stager?.terminated?.exitCode !== undefined ||
        last?.terminated?.exitCode !== undefined
      );
    },
    120_000
  ).catch((error) => {
    record("gate closed: stager init fails on empty source", "failed", formatError(error));
    throw error;
  });

  const states = await Promise.all(POD_NAMES.map((p) => readPodState(p)));
  const anyNodeStarted = states.some((s) => nodeContainerStarted(s));
  const details = states
    .map((s, i) => {
      const stager = initContainerState(s, "peer-tls-stager");
      const verifier = initContainerState(s, "pgwire-verifier");
      return (
        `${POD_NAMES[i]} phase=${s.phase ?? "?"} ` +
        `verifier=${verifier?.terminated?.exitCode ?? verifier?.waiting?.reason ?? "?"} ` +
        `stager=${stager?.waiting?.reason ?? stager?.terminated?.exitCode ?? "?"} ` +
        `nodeContainer=${nodeContainerStarted(s) ? "started" : "absent"}`
      );
    })
    .join("; ");

  if (anyNodeStarted) {
    record("gate closed: node container absent while source is empty", "failed", details);
    throw new Error("a node container started while the peer-TLS source was empty; the gate did not hold");
  }
  record("gate closed: node container absent while source is empty", "ok", details);
}

/**
 * Step 5b (gate open): publish the first generation into every pod's source
 * directory, recreate the pods (OnDelete semantics), and verify the stager
 * publishes, the startup probe passes and the node containers start.
 */
async function verifyGateOpen(): Promise<void> {
  console.log("lab: phase B — publish gen-1 with real symlinks, recreate the pods");
  publishSourceGeneration("gen-1");
  record("publish source generation", "ok", "gen-1 published under each pod's `current` symlink");

  await kubectlOrFail(["-n", LAB_NAMESPACE, "delete", "pod", ...POD_NAMES, "--wait=false"]);

  await waitForPodCondition(
    "node containers running on all pods",
    POD_NAMES,
    (state) => nodeContainerStarted(state),
    180_000
  ).catch((error) => {
    record("gate open: node containers start after first publication", "failed", formatError(error));
    throw error;
  });

  const states = await Promise.all(POD_NAMES.map((p) => readPodState(p)));
  const details = states
    .map((s, i) => {
      const stager = initContainerState(s, "peer-tls-stager");
      const node = (s.containerStatuses ?? []).find((c) => c.name === "opendb-node");
      return (
        `${POD_NAMES[i]} stagerExit=${stager?.terminated?.exitCode ?? "?"} ` +
        `node=${node?.state?.running ? "running" : "?"} ready=${node?.ready ?? false}`
      );
    })
    .join("; ");
  record("gate open: node containers start after first publication", "ok", details);
}

/** Step 6: /status shows peerTls mode `off` on every pod. */
async function verifyStatusModeOff(): Promise<PodStatus[]> {
  console.log("lab: phase C — read /status on every pod");
  const statuses = await Promise.all(
    POD_NAMES.map((p) =>
      readPodStatus(p).catch((error) => {
        record(`status on ${p}`, "failed", formatError(error));
        throw error;
      })
    )
  );

  const details = statuses
    .map((s, i) => {
      const peerTls = s.peerTls;
      const raft = s.raft;
      return (
        `${POD_NAMES[i]} peerTls.mode=${peerTls?.mode ?? "absent"} ` +
        `fleetState=${peerTls?.fleetState ?? "?"} ` +
        `leaderId=${raft?.leaderId ?? "?"} voters=${JSON.stringify(raft?.voters ?? [])}`
      );
    })
    .join("; ");

  const allOff = statuses.every((s) => s.peerTls?.mode === "off");
  record(
    "status shows peerTls mode off",
    allOff ? "ok" : "failed",
    allOff ? details : `expected mode off on every pod; ${details}`
  );
  if (!allOff) throw new Error("not every pod reports peerTls mode off");
  return statuses;
}

/**
 * Step 7: attempt the permissive OnDelete migration on one non-leader pod
 * (§10.5 step 2, first replacement of an all-old fleet). The template gains
 * mode `permissive` and the cluster name; under OnDelete only the deleted
 * pod picks them up. Whatever the attempt completes is recorded as data;
 * this step does not fail the lab when the migration itself does not
 * complete — that outcome is the finding.
 */
async function attemptPermissiveMigration(statuses: PodStatus[]): Promise<void> {
  console.log("lab: phase D — permissive OnDelete attempt on one non-leader pod");

  const leaderId = statuses.find((s) => s.raft?.leaderId !== undefined && s.raft?.leaderId !== null)?.raft?.leaderId;
  if (leaderId === undefined || leaderId === null) {
    record("permissive OnDelete attempt", "not-run", "no leader id in any /status raft block; cannot pick a non-leader");
    return;
  }
  const targetIndex = POD_NAMES.findIndex((name) => Number(name.slice(name.lastIndexOf("-") + 1)) !== leaderId);
  if (targetIndex < 0) {
    record("permissive OnDelete attempt", "not-run", "every pod is the leader; cannot pick a non-leader");
    return;
  }
  const target = POD_NAMES[targetIndex] as string;
  console.log(`lab: leader is node ${leaderId}; attempting the first replacement on ${target}`);

  // The template change: mode permissive + the cluster name, on the node
  // container only. Under OnDelete the running pods keep mode off.
  await kubectlOrFail([
    "-n", LAB_NAMESPACE, "set", "env", "statefulset/opendb", "-c", "opendb-node",
    "OPENDB_PEER_TLS_MODE=permissive",
    `OPENDB_CLUSTER_NAME=${TLS_CLUSTER_NAME}`
  ]);
  record(
    "template patched to permissive (OnDelete)",
    "ok",
    `statefulset/opendb node container now templates OPENDB_PEER_TLS_MODE=permissive OPENDB_CLUSTER_NAME=${TLS_CLUSTER_NAME}`
  );

  // The pods that were not deleted must still report mode off.
  const bystanders = POD_NAMES.filter((p) => p !== target);
  const bystanderStatuses = await Promise.all(
    bystanders.map((p) => readPodStatus(p).catch(() => null))
  );
  const bystandersStillOff = bystanderStatuses.every((s) => s?.peerTls?.mode === "off");
  record(
    "bystander pods keep mode off under OnDelete",
    bystandersStillOff ? "ok" : "failed",
    bystanders
      .map((p, i) => `${p} mode=${bystanderStatuses[i]?.peerTls?.mode ?? "unreadable"}`)
      .join("; ")
  );

  // Delete the one pod; the statefulset recreates it from the new template.
  await kubectlOrFail(["-n", LAB_NAMESPACE, "delete", "pod", target, "--wait=false"]);
  console.log(`lab: deleted ${target}; waiting for the replacement`);

  let replacementState: PodState | null = null;
  const startDeadline = Date.now() + 180_000;
  while (Date.now() < startDeadline) {
    replacementState = await readPodState(target).catch(() => null);
    if (replacementState !== null && nodeContainerStarted(replacementState)) break;
    await delay(2000);
  }

  if (replacementState === null || !nodeContainerStarted(replacementState)) {
    const stager = replacementState === null ? undefined : initContainerState(replacementState, "peer-tls-stager");
    const node = replacementState === null ? undefined : (replacementState.containerStatuses ?? [])[0];
    record(
      "permissive replacement pod starts",
      "failed",
      `${target} did not come back within 180s: phase=${replacementState?.phase ?? "?"} ` +
        `stager=${stager?.waiting?.reason ?? stager?.terminated?.exitCode ?? "?"} ` +
        `node=${node?.state?.waiting?.reason ?? node?.state?.terminated?.reason ?? "absent"} ` +
        `${node?.state?.waiting?.message ?? node?.state?.terminated?.message ?? ""}`
    );
    return;
  }

  // The node's /status refresh interval means the peerTls block can lag the
  // actual mode. Poll until the mode changes to permissive (or the timeout
  // expires) and record whatever the node actually reports — an early read
  // showing the old mode is not the migration's outcome.
  let replacement: PodStatus | null = null;
  const modeDeadline = Date.now() + 90_000;
  while (Date.now() < modeDeadline) {
    replacement = await readPodStatus(target).catch(() => null);
    if (replacement !== null && replacement.peerTls?.mode === "permissive") break;
    await delay(3000);
  }

  if (replacement === null) {
    record(
      "permissive replacement pod starts",
      "failed",
      `${target} node container is running but /status stayed unreadable for 90s`
    );
    return;
  }

  const peerTls = replacement.peerTls;
  const modeReached = peerTls?.mode === "permissive";
  record(
    "permissive replacement pod starts",
    modeReached ? "ok" : "failed",
    `${target} running; peerTls.mode=${peerTls?.mode ?? "absent"} ` +
      `fleetState=${peerTls?.fleetState ?? "?"} ` +
      `identity=${peerTls?.certificate?.identity ?? "none"} certState=${peerTls?.certificate?.state ?? "?"} ` +
      `enforced=${peerTls?.enforced ?? "?"} blockedReason=${peerTls?.enforcementBlockedReason ?? "none"}` +
      (modeReached ? "" : " — mode never reached permissive within 90s")
  );

  // The fleet view from every pod after the first replacement: the §10.5
  // step-2 edge states (legacy connectivity toward not-yet-restarted nodes,
  // mutual TLS toward already-restarted ones) and the catch-up positions.
  // Peer edge states take a few seconds to populate after the replacement
  // starts, so poll briefly and keep the last reading.
  let fleetViews: Array<PodStatus | null> = [];
  const fleetDeadline = Date.now() + 30_000;
  while (Date.now() < fleetDeadline) {
    fleetViews = await Promise.all(
      POD_NAMES.map((p) => readPodStatus(p).catch(() => null))
    );
    const anyEdges = fleetViews.some(
      (s) => (s?.peerTls?.peers ?? []).some((peer) => peer.outbound !== undefined && peer.outbound !== null)
    );
    if (anyEdges) break;
    await delay(3000);
  }
  const viewDetails = fleetViews
    .map((s, i) => {
      if (s === null) return `${POD_NAMES[i]}=unreadable`;
      const peers = (s.peerTls?.peers ?? [])
        .map((peer) => `${peer.nodeId ?? "?"}:${peer.outbound ?? "?"}/${peer.inbound ?? "?"}`)
        .join(",");
      return (
        `${POD_NAMES[i]} mode=${s.peerTls?.mode ?? "?"} fleet=${s.peerTls?.fleetState ?? "?"} ` +
        `applied=${s.raft?.lastAppliedIndex ?? "?"} peers=[${peers}]`
      );
    })
    .join("; ");
  record("fleet view after the first replacement", "ok", viewDetails);

  const confirmed = fleetViews.every((s) => s?.peerTls?.fleetState === "confirmed");
  record(
    "fleet confirmation after one replacement",
    confirmed ? "ok" : "not-run",
    confirmed
      ? "every pod reports fleetState confirmed"
      : "not reached: confirmation requires the whole fleet through the §10.5 roll (all nodes permissive, then strict); one replacement of an all-old fleet cannot confirm"
  );
}

// ----- Lab scenario -------------------------------------------------------

async function runLab(): Promise<void> {
  console.log("lab: verifying KUBECONFIG safety guards");
  // The guard refusal throws before any result file is written: a refused
  // run leaves no trace in the lab directory.
  const { kubeconfig, context } = await verifyKubeSafety();
  labKubeconfig = kubeconfig;
  console.log(`lab: KUBECONFIG=${kubeconfig} context=${context}`);

  try {
    await importShippingImage();
    await issueCertificates();
    await verifyGateClosed();
    await verifyGateOpen();
    const statuses = await verifyStatusModeOff();
    await attemptPermissiveMigration(statuses);

    const failed = results.filter((r) => r.status === "failed");
    console.log(
      failed.length === 0
        ? "lab: scenario complete; every verification passed (migration outcome recorded above)"
        : `lab: scenario complete with ${failed.length} failed verification(s); see ${RESULT_FILE}`
    );
    if (failed.length > 0) process.exitCode = 1;
  } finally {
    writeResults();
  }
}

// ----- Entry point ----------------------------------------------------------

function formatError(error: unknown): string {
  if (error instanceof Error) return error.message;
  return String(error);
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main(): Promise<void> {
  const command = process.argv[2] ?? "status";

  switch (command) {
    case "up": {
      await clusterUp();
      await runLab();
      break;
    }
    case "down": {
      await clusterDown();
      break;
    }
    case "run": {
      // Run against an existing lab cluster (guards still enforced).
      await runLab();
      break;
    }
    case "status": {
      try {
        const { kubeconfig, context } = await verifyKubeSafety();
        console.log(`KUBECONFIG=${kubeconfig}`);
        console.log(`context=${context}`);
        console.log("guards: OK");
      } catch (error) {
        if (error instanceof KubeSafetyError) {
          console.log(`guards: REFUSED: ${error.message}`);
          process.exitCode = 1;
        } else {
          throw error;
        }
      }
      break;
    }
    default:
      console.error(`unknown command: ${command} (expected: up|down|run|status)`);
      process.exitCode = 1;
  }
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error) => {
    if (error instanceof KubeSafetyError) {
      console.error(`KUBERNETES SAFETY REFUSAL: ${error.message}`);
    } else {
      console.error(formatError(error));
    }
    process.exit(1);
  });
}
