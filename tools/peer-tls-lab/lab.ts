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
 *      and publish them as flat files (tls.crt, tls.key, ca.crt) into each
 *      pod's source directory — the layout the sidecar stager's inline
 *      command expects (review P1-3: a Secret cannot carry symlinks, so
 *      the stager builds the generation directories and the `current`
 *      pointer itself).
 *   4. Deploy the base StatefulSet rendered for the lab: shipping image,
 *      peer-TLS source as a hostPath volume into the mounted PKI directory
 *      with a per-pod subPathExpr, updateStrategy OnDelete (§12.2: /ready is
 *      true only on the leader, so the migration is an OnDelete rollout),
 *      mode `off`, features off.
 *   5. Verify the stager gates node start: with the per-pod source
 *      directories empty the pods stay in init and the node container is
 *      never created; after the first publication the pods start.
 *   6. Verify /status shows peerTls mode `off` on every pod.
 *   7. Scenario (a): the full §10.5 nonleader-first OnDelete roll from the
 *      all-off fleet to fleetState confirmed, under write load.
 *   8. Scenario (b): leader replacement during the roll.
 *   9. Scenario (c): full CA overlap rotation with no pod restart.
 *  10. Scenario (d): a pod with another cluster's certificate is refused.
 *  11. Scenario (e): the retained-state lagging follower scaffolding.
 *  12. Write a structured result file (tmp/peer-tls-lab/result.json).
 *
 * The positive snapshot install of scenario (e) is deferred to lot 11k per
 * the spec's split (§14 lot 11j vs 11k); the scaffolding (stop follower,
 * write past the threshold, restart retaining the PVC) runs here.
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
import { createConnection } from "node:net";
import {
  chmodSync,
  lstatSync,
  mkdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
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

/**
 * Canonicalize the lab directory BEFORE any side effect in clusterUp
 * (review R2-P1-4): walk up to the nearest existing ancestor, realpath
 * it, and re-join the remaining segments; refuse when the result escapes
 * the worktree, and refuse when the kubeconfig path exists as a symlink.
 * A symlinked tmp/peer-tls-lab must be refused before the rmSync calls,
 * the k3d create, and the kubeconfig write can follow it outside.
 * Returns the canonical lab directory.
 */
function canonicalLabDirOrRefuse(): string {
  const canonicalRoot = realpathSync(repoRoot);
  const segments: string[] = [];
  let cursor = LAB_DIR;
  let canonicalLabDir: string | null = null;
  while (canonicalLabDir === null) {
    try {
      canonicalLabDir = realpathSync(cursor);
      for (const segment of segments.reverse()) {
        canonicalLabDir = join(canonicalLabDir as string, segment);
      }
    } catch {
      const parent = dirname(cursor);
      if (parent === cursor) {
        throw new KubeSafetyError(`cannot canonicalize the lab directory ${LAB_DIR}; refusing to continue`);
      }
      segments.push(cursor.slice(parent.length + 1));
      cursor = parent;
    }
  }
  const rel = relative(canonicalRoot, canonicalLabDir);
  if (rel.startsWith("..") || isAbsolute(rel)) {
    throw new KubeSafetyError(
      `lab directory ${LAB_DIR} resolves to ${canonicalLabDir}, outside this worktree (${canonicalRoot}). ` +
        "Refusing to delete, create, or write anything through a path outside the worktree."
    );
  }
  try {
    if (lstatSync(LAB_KUBECONFIG).isSymbolicLink()) {
      throw new KubeSafetyError(
        `kubeconfig path ${LAB_KUBECONFIG} is a symlink; refusing to write through it. ` +
          "Remove the symlink and let the lab create its own kubeconfig file."
      );
    }
  } catch (error) {
    if (error instanceof KubeSafetyError) throw error;
    // ENOENT: no kubeconfig yet — the normal first-`up` path.
  }
  return canonicalLabDir;
}

async function clusterUp(): Promise<void> {
  // Containment first (R2-P1-4): no rmSync, k3d call, or kubeconfig write
  // may run before the canonical lab-dir check passes.
  const expectedKubeconfig = join(canonicalLabDirOrRefuse(), "kubeconfig");

  // If KUBECONFIG is set, it must already point at the lab's own
  // kubeconfig path (review P2-2), compared canonically: silently
  // accepting an unrelated kubeconfig inside the worktree (another lab's
  // cluster) would surprise callers by overwriting LAB_KUBECONFIG and
  // reassigning the env var.
  const kubeconfigEnv = process.env.KUBECONFIG;
  if (kubeconfigEnv !== undefined && kubeconfigEnv.trim() !== "") {
    const pointed = resolve(kubeconfigEnv);
    let pointedCanonical: string;
    try {
      pointedCanonical = realpathSync(pointed);
    } catch {
      pointedCanonical = pointed === LAB_KUBECONFIG ? expectedKubeconfig : pointed;
    }
    if (pointedCanonical !== expectedKubeconfig) {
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
 * Layout (flat files, review P1-3 — the sidecar stager builds the
 * generation directories and the `current` pointer itself):
 *
 *   pki-private/                     not mounted into the cluster
 *     ca.key, ca.crt, node-<id>.key, node-<id>.csr, node-<id>.ext
 *   pki/<tls-cluster>/nodes/<pod>/   mounted at /pki on every k3d node
 *     tls.crt                        the leaf (chain of one)
 *     tls.key                        one unencrypted PEM block
 *     ca.crt                         the trust bundle (one anchor)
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
 * Publish the current certificate material as FLAT files into every pod's
 * source directory. The sidecar stager's inline command (byte-identical to
 * the base manifest) expects the flat Secret layout — tls.crt, tls.key,
 * ca.crt at the mount root — and builds the generation directories and the
 * `current` pointer itself in the staging volume (review P1-3). The lab's
 * hostPath per-pod directory plays the role of the Secret: publishing new
 * flat files is the rotation signal the sidecar detects by content hash.
 *
 * The files are written to a temp name and renamed into place so a reader
 * never sees a partial set; the sidecar re-checks the source token after
 * copying and discards on change, so an in-flight rotation is safe.
 */
function publishSourceGeneration(): void {
  const nodesRoot = join(PKI_MOUNT_HOST, TLS_CLUSTER_NAME, "nodes");
  for (const podName of POD_NAMES) {
    const nodeId = podName.slice(podName.lastIndexOf("-") + 1);
    const podDir = join(nodesRoot, podName);
    mkdirSync(podDir, { recursive: true });
    // 0644 on the mounted copy: the stager (UID 10001) reads through the
    // bind mount, which applies no fsGroup widening to a hostPath volume.
    // The stager's install -m 0400 copy is what the node accepts.
    const files: Array<[string, string]> = [
      ["tls.crt", join(PKI_PRIVATE, `node-${nodeId}.crt`)],
      ["tls.key", join(PKI_PRIVATE, `node-${nodeId}.key`)],
      ["ca.crt", join(PKI_PRIVATE, "ca.crt")]
    ];
    for (const [name, src] of files) {
      const tmp = join(podDir, `.${name}.tmp.${process.pid}`);
      writeFileSync(tmp, readFileSync(src), { mode: 0o644 });
      renameSync(tmp, join(podDir, name));
    }
  }
}

// ----- kubectl helpers (always with the lab kubeconfig and context) -------

let labKubeconfig: string = LAB_KUBECONFIG;

/**
 * The one argv prefix every kubectl invocation carries (review R2-P2-3):
 * `--kubeconfig <lab file> --context <lab context>`, always, on every
 * helper. Exported so the guard tests pin the prefix — deleting either
 * flag from this function fails the suite.
 */
export function labKubectlArgs(args: string[]): string[] {
  return ["--kubeconfig", labKubeconfig, "--context", LAB_CONTEXT_NAME, ...args];
}

async function kubectl(args: string[], options: { timeout?: number } = {}): Promise<string> {
  const { stdout } = await execFileAsync("kubectl", labKubectlArgs(args), {
    timeout: options.timeout ?? 30_000,
    maxBuffer: 16 * 1024 * 1024
  });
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
    const child = spawn("kubectl", labKubectlArgs(args), {
      stdio: ["pipe", "pipe", "pipe"]
    });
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
  peerEnforced?: boolean | null;
  peerProcessGeneration?: number | null;
  binaryVersion?: string | null;
  certNotAfterUnixMs?: number | null;
  lastError?: string | null;
}

interface PeerTlsCertificateStatus {
  identity?: string;
  fingerprintSha256?: string;
  notBeforeUnixMs?: number;
  notAfterUnixMs?: number;
  state?: string;
}

interface PeerTlsTrustAnchorStatus {
  fingerprintSha256?: string;
  notAfterUnixMs?: number;
  state?: string;
  inUse?: boolean;
}

interface PeerTlsIntermediateStatus {
  fingerprintSha256?: string;
  notAfterUnixMs?: number;
  state?: string;
}

interface PeerTlsReloadStatus {
  lastSuccessUnixMs?: number | null;
  lastAttemptUnixMs?: number | null;
  lastError?: string | null;
  failures?: number;
}

interface PeerTlsInboundStatus {
  tlsAccepted?: number;
  plaintextAccepted?: number;
  plaintextRejected?: number;
  plaintextQuiesced?: number;
  handshakeFailures?: number;
  authFailures?: number;
  deadlineExpired?: number;
}

interface PeerTlsOutboundStatus {
  tlsConnected?: number;
  plaintextRetries?: number;
  handshakeFailures?: number;
  authFailures?: number;
}

interface PeerTlsStatus {
  mode?: string;
  enforced?: boolean;
  enforcementEpoch?: string | null;
  enforcedAtUnixMs?: number | null;
  enforcementBlockedReason?: string | null;
  enforcementBlockedBy?: number[];
  latchError?: string | null;
  fleetState?: string;
  fleetPendingMembers?: number[];
  fleetWriteError?: string | null;
  cluster?: string;
  nodeId?: number;
  materialGeneration?: number;
  processGeneration?: number;
  certificate?: PeerTlsCertificateStatus | null;
  intermediates?: PeerTlsIntermediateStatus[];
  trustAnchors?: PeerTlsTrustAnchorStatus[];
  reload?: PeerTlsReloadStatus;
  inbound?: PeerTlsInboundStatus;
  outbound?: PeerTlsOutboundStatus;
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
    labKubectlArgs(["-n", LAB_NAMESPACE, "port-forward", `pod/${podName}`, `${localPort}:8080`]),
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

/**
 * Wait for a TCP listener on a local port (used for the pgwire port-forward,
 * which speaks the PostgreSQL wire protocol, not HTTP — the HTTP /live check
 * in waitForPort cannot work there).
 */
async function waitForTcpPort(port: number, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown;
  while (Date.now() < deadline) {
    try {
      await new Promise<void>((resolvePromise, rejectPromise) => {
        const socket = createConnection({ host: "127.0.0.1", port });
        const cleanup = () => {
          socket.off("connect", onConnect);
          socket.off("error", onError);
          socket.off("timeout", onTimeout);
        };
        const onConnect = () => {
          cleanup();
          socket.end();
          resolvePromise();
        };
        const onError = (error: Error) => {
          cleanup();
          rejectPromise(error);
        };
        const onTimeout = () => {
          cleanup();
          socket.destroy();
          rejectPromise(new Error(`tcp connection timed out on port ${port}`));
        };
        socket.setTimeout(500);
        socket.once("connect", onConnect);
        socket.once("error", onError);
        socket.once("timeout", onTimeout);
      });
      return;
    } catch (error) {
      lastError = error;
    }
    await delay(200);
  }
  throw new Error(`port ${port} did not accept TCP within ${timeoutMs}ms: ${formatError(lastError)}`);
}

// ----- Pod state reading ---------------------------------------------------

interface ContainerState {
  running?: { startedAt?: string };
  waiting?: { reason?: string; message?: string };
  terminated?: { exitCode?: number; reason?: string; message?: string; finishedAt?: string };
}

interface ContainerStatus {
  name?: string;
  state?: ContainerState;
  lastState?: ContainerState;
  ready?: boolean;
  started?: boolean;
  restartCount?: number;
}

interface PodState {
  phase?: string;
  initContainerStatuses?: ContainerStatus[];
  containerStatuses?: ContainerStatus[];
}

async function readPodState(podName: string): Promise<PodState> {
  const output = await kubectlOrFail([
    "-n", LAB_NAMESPACE, "get", "pod", podName, "-o", "json"
  ]);
  const pod = JSON.parse(output) as { status?: PodState };
  return pod.status ?? {};
}

/**
 * The node container has successfully started: it is in the running state
 * AND the kubelet has marked it started. With the startup probe on the
 * peer-tls-stager native sidecar (review r2 P1-B, §12.2), the kubelet
 * holds opendb-node in PodInitializing until the sidecar's probe passes;
 * once the node container exists and is running, `started: true` is the
 * authoritative signal that the first-publication gate opened.
 */
function nodeContainerStarted(state: PodState): boolean {
  return (state.containerStatuses ?? []).some(
    (c) => c.name === "opendb-node" && c.state?.running !== undefined && c.started === true
  );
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

// ----- Shared pgwire credentials -------------------------------------------

/**
 * The lab's single pgwire run: the verifier document the nodes load AND the
 * client credentials the write load authenticates with must come from the
 * same run, or the password authentication fails (28P01). Created lazily on
 * first use; cleaned up when the process exits (preparePgwireRun registers
 * an exit handler).
 */
let labPgwireRun: ReturnType<typeof preparePgwireRun> | undefined;

function pgwireRun(): ReturnType<typeof preparePgwireRun> {
  labPgwireRun ??= preparePgwireRun({ label: "peer-tls-lab" });
  return labPgwireRun;
}

// ----- Write load generator (pgwire) ---------------------------------------

/**
 * A background write load through the pgwire service. The load supplies the
 * Raft entries that §10.5 step 2's catch-up rule reads (the cluster commit
 * position must advance under an unchanged leader), so it must keep landing
 * writes across every pod replacement of the roll.
 *
 * `kubectl port-forward service/...` pins to ONE backing pod for its whole
 * lifetime; when that pod is deleted mid-roll every later write fails and
 * the commit index freezes. The load therefore re-resolves a ready pod and
 * re-establishes the port-forward whenever a write fails (a replaced pod,
 * a leader step-down, a starting-up backend are all transient), instead of
 * pinning one pod for the whole run.
 *
 * The password stays in the child environment, never on a command line.
 */
interface WriteLoad {
  stop: () => Promise<void>;
  inserted: () => number;
}

/** Ready pod names behind the pgwire service, best first (leader first). */
async function readyPgwirePods(): Promise<string[]> {
  const output = await kubectlOrFail([
    "-n", LAB_NAMESPACE, "get", "pods",
    "-l", "app.kubernetes.io/name=opendb,app.kubernetes.io/instance=opendb",
    "-o", "json"
  ]);
  const list = JSON.parse(output) as {
    items?: { metadata?: { name?: string }; status?: PodState }[];
  };
  const ready = (list.items ?? [])
    .filter((item) => {
      const name = item.metadata?.name ?? "";
      return POD_NAMES.includes(name) && nodeContainerStarted(item.status ?? {});
    })
    .map((item) => item.metadata?.name ?? "");
  // Writes must land on the leader: a follower's pgwire layer refuses them
  // (57P03 with a "leader at ..." hint), it does not proxy them. Prefer the
  // current leader; on any write failure the load drops the forward and
  // re-resolves, which tracks leader changes across the roll.
  const leaderId = await readLeaderId().catch(() => null);
  return ready.sort((a, b) => {
    const la = leaderId !== null && nodeIdForPodName(a) === leaderId ? 0 : 1;
    const lb = leaderId !== null && nodeIdForPodName(b) === leaderId ? 0 : 1;
    return la - lb;
  });
}

async function startWriteLoad(tableName: string): Promise<WriteLoad> {
  let pf: ReturnType<typeof spawn> | null = null;
  let pfPort = 0;
  let stopped = false;

  const stopPortForward = (): void => {
    if (pf !== null) {
      pf.kill("SIGTERM");
      pf = null;
    }
  };

  // (Re-)establish the port-forward to a backend that actually accepts
  // writes. A TCP listener is not enough: a follower's pgwire layer opens
  // the port but refuses writes (57P03, "leader at ..." hint), and a
  // starting-up leader refuses them too. Probe each candidate with a real
  // statement and keep the first that answers; throws when none does.
  const connect = async (probeSql: string): Promise<void> => {
    stopPortForward();
    const candidates = await readyPgwirePods();
    let lastError: unknown = null;
    for (const podName of candidates) {
      const localPort = nextLocalPort++;
      const child = spawn(
        "kubectl",
        labKubectlArgs(["-n", LAB_NAMESPACE, "port-forward", `pod/${podName}`, `${localPort}:5432`]),
        { stdio: ["ignore", "pipe", "pipe"] }
      );
      try {
        await waitForTcpPort(localPort, 15_000);
        pf = child;
        pfPort = localPort;
        await execSql(probeSql);
        return;
      } catch (error) {
        lastError = error;
        stopPortForward();
      }
    }
    throw new Error(
      `no pgwire backend accepted a write (candidates=${candidates.join(",") || "none"}): ` +
        formatError(lastError)
    );
  };

  // Use the SAME pgwire run that provisioned the verifier Secret — a
  // fresh run would have a different password and authentication would
  // fail (28P01).
  const run = pgwireRun();
  const tsxBin = join(repoRoot, "node_modules", ".bin", process.platform === "win32" ? "tsx.cmd" : "tsx");
  const pgwireExecPath = join(repoRoot, "tools", "pgwire-exec.ts");

  const env = (): NodeJS.ProcessEnv => ({
    ...process.env,
    ...run.clientEnv(),
    OPENDB_PGWIRE_HOST: "127.0.0.1",
    OPENDB_PGWIRE_PORT: String(pfPort)
  });

  const execSql = (sql: string): Promise<void> =>
    execFileAsync(tsxBin, [pgwireExecPath, sql], { env: env(), timeout: 10_000 }).then(() => undefined);

  let count = 0;
  let loopError: Error | null = null;
  let reconnects = 0;

  // Create the table first; a failure here is a lab bug, not a load outcome.
  // The CREATE TABLE itself is the probe: connect() tries each ready backend
  // until one accepts it (the leader, once it has finished starting up).
  {
    const deadline = Date.now() + 120_000;
    let created = false;
    let lastError: unknown = null;
    while (Date.now() < deadline && !created) {
      try {
        await connect(`CREATE TABLE IF NOT EXISTS ${tableName} (id INT PRIMARY KEY, note TEXT)`);
        created = true;
      } catch (error) {
        lastError = error;
        stopPortForward();
        await delay(1000);
      }
    }
    if (!created) {
      stopPortForward();
      throw new Error(`write load could not create ${tableName}: ${formatError(lastError)}`);
    }
  }

  const loop = (async () => {
    while (!stopped) {
      try {
        if (pf === null) {
          // The probe is the next INSERT itself: connect() tries each ready
          // backend until one accepts the write (tracks leader changes).
          await connect(
            `INSERT INTO ${tableName} VALUES (${count}, 'load-${count}') ON CONFLICT (id) DO NOTHING`
          );
          reconnects++;
          count++;
          await delay(200);
          continue;
        }
        await execSql(
          `INSERT INTO ${tableName} VALUES (${count}, 'load-${count}') ON CONFLICT (id) DO NOTHING`
        );
        count++;
      } catch (error) {
        // A transient failure during a pod replacement is expected: drop
        // the pinned forward, re-resolve a ready backend, and keep going.
        // Only a stopped loop ends the load.
        if (!stopped) {
          loopError = error instanceof Error ? error : new Error(String(error));
          stopPortForward();
        }
        await delay(500);
      }
      await delay(200);
    }
  })();

  return {
    inserted: () => count,
    stop: async () => {
      stopped = true;
      await loop.catch(() => undefined);
      stopPortForward();
      // Do NOT call run.cleanup() here: the run is shared with the
      // verifier Secret and cleaned up on process exit.
      if (loopError !== null && count === 0) {
        throw new Error(`write load never inserted a row: ${formatError(loopError)}`);
      }
      if (reconnects > 0) {
        console.log(`lab: write load re-established its port-forward ${reconnects} time(s) across pod replacements`);
      }
    }
  };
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
  // render. It never appears on a command line. The SAME run supplies the
  // write load's client credentials (a fresh run would have a different
  // password and authentication would fail).
  const run = pgwireRun();
  const rendered = await kubectl([
    "create", "secret", "generic", "opendb-pgwire-verifiers",
    "-n", LAB_NAMESPACE,
    `--from-file=verifiers.json=${run.verifierFile}`,
    "--dry-run=client", "-o", "yaml"
  ]);
  await kubectlWithStdin("lab: apply Secret opendb-pgwire-verifiers", ["apply", "-f", "-"], rendered);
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
 * sidecar stager cannot stage any generation, so the `published` marker
 * never exists and the STAGER's startup probe keeps failing. Because the
 * stager is a native sidecar (restartPolicy: Always), the kubelet holds
 * every regular container — opendb-node included — in PodInitializing
 * until all sidecar init containers have started (§12.2 Staging, review
 * r2 P1-B). The kubelet reports the node container in
 * `state.waiting.reason = "PodInitializing"` — the container status entry
 * exists but the container has not been created or started. The node
 * container never reaches `running` or `started: true`, and the pod phase
 * stays Pending.
 *
 * With a native sidecar the stager does NOT crash on an empty source —
 * its watch loop keeps retrying (`stage_once || true; sleep`). The gate
 * is the stager's startup probe, not the stager's exit code.
 */
async function verifyGateClosed(): Promise<void> {
  console.log("lab: phase A — source directories empty, the gate must hold node start");
  await applyLabManifests();

  // Wait for the pods to be scheduled and the stager sidecar to attempt
  // starting (and fail its startup probe). The node container must stay
  // in PodInitializing — never created, never started — while the source
  // is empty.
  await waitForPodCondition(
    "pods scheduled with the stager sidecar attempting start",
    POD_NAMES,
    (state) => {
      const stager = (state.initContainerStatuses ?? []).find((c) => c.name === "peer-tls-stager");
      // The stager exists in some state — the kubelet has tried to start it.
      return stager !== undefined && stager.state !== undefined;
    },
    120_000
  ).catch((error) => {
    record("gate closed: stager sidecar attempts start on empty source", "failed", formatError(error));
    throw error;
  });

  // Give the startup probe time to fail at least once (failureThreshold 60
  // at periodSeconds 1, but the first failure is visible within seconds).
  await delay(10_000);

  const states = await Promise.all(POD_NAMES.map((p) => readPodState(p)));
  const anyNodeStarted = states.some((s) => nodeContainerStarted(s));
  const details = states
    .map((s, i) => {
      const node = (s.containerStatuses ?? []).find((c) => c.name === "opendb-node");
      const stager = initContainerState(s, "peer-tls-stager");
      return (
        `${POD_NAMES[i]} phase=${s.phase ?? "?"} ` +
        `node=${node === undefined ? "absent(PodInitializing)" : node.state?.running ? "running" : node.state?.waiting?.reason ?? node.state?.terminated?.reason ?? "?"}` +
        ` started=${node?.started ?? false} restarts=${node?.restartCount ?? 0} ` +
        `stager=${stager?.running ? "running(sidecar)" : stager?.waiting?.reason ?? stager?.terminated?.exitCode ?? "?"}`
      );
    })
    .join("; ");

  // Review r2 P1-B: the node container must stay in PodInitializing while
  // the source is empty — the stager's startup probe holds it there. The
  // kubelet reports a containerStatuses entry with state.waiting.reason =
  // "PodInitializing" (the container status exists but the container has
  // not been created or started). The gate holds when the node container
  // is NOT running and NOT started; a running or started node container
  // means the gate did not hold.
  const anyNodeRunning = states.some((s) =>
    (s.containerStatuses ?? []).some(
      (c) => c.name === "opendb-node" && c.state?.running !== undefined
    )
  );
  if (anyNodeStarted || anyNodeRunning) {
    record("gate closed: node container held in PodInitializing while source is empty", "failed", details);
    throw new Error("a node container is running while the peer-TLS source was empty; the gate did not hold");
  }
  record("gate closed: node container held in PodInitializing while source is empty", "ok", details);
}

/**
 * Step 5b (gate open): publish the first generation into every pod's source
 * directory, recreate the pods (OnDelete semantics), and verify the stager
 * publishes, the STAGER's startup probe passes (releasing opendb-node from
 * PodInitializing) and the node containers start.
 */
async function verifyGateOpen(): Promise<void> {
  console.log("lab: phase B — publish the first flat generation, recreate the pods");
  publishSourceGeneration();
  record("publish source generation", "ok", "flat tls.crt/tls.key/ca.crt published into each pod's source directory");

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

// ----- Scenario helpers ------------------------------------------------------

/** Read the current leader node ID from any pod's /status raft block. */
async function readLeaderId(): Promise<number | null> {
  for (const podName of POD_NAMES) {
    const status = await readPodStatus(podName).catch(() => null);
    const leaderId = status?.raft?.leaderId;
    if (leaderId !== undefined && leaderId !== null) return leaderId;
  }
  return null;
}

/** Pod name for a node ID. */
function podNameForNodeId(nodeId: number): string {
  return `opendb-${nodeId}`;
}

/** Node ID for a pod name. */
function nodeIdForPodName(podName: string): number {
  return Number(podName.slice(podName.lastIndexOf("-") + 1));
}

/**
 * Patch the statefulset template's node container env and delete one pod,
 * then wait for the replacement to report the expected peer TLS mode.
 * Returns the replacement's /status.
 */
async function replacePodWithMode(
  podName: string,
  mode: "permissive" | "strict",
  timeoutMs = 240_000
): Promise<PodStatus> {
  await kubectlOrFail([
    "-n", LAB_NAMESPACE, "set", "env", "statefulset/opendb", "-c", "opendb-node",
    `OPENDB_PEER_TLS_MODE=${mode}`,
    `OPENDB_CLUSTER_NAME=${TLS_CLUSTER_NAME}`
  ]);

  await kubectlOrFail(["-n", LAB_NAMESPACE, "delete", "pod", podName, "--wait=false"]);
  console.log(`lab: deleted ${podName} for mode ${mode}; waiting for the replacement`);

  // Wait for the node container to start.
  const startDeadline = Date.now() + timeoutMs;
  let started = false;
  while (Date.now() < startDeadline) {
    const state = await readPodState(podName).catch(() => null);
    if (state !== null && nodeContainerStarted(state)) {
      started = true;
      break;
    }
    await delay(2000);
  }
  if (!started) {
    const state = await readPodState(podName).catch(() => null);
    const stager = state === null ? undefined : initContainerState(state, "peer-tls-stager");
    const node = state === null ? undefined : (state.containerStatuses ?? []).find((c) => c.name === "opendb-node");
    throw new Error(
      `${podName} did not come back within ${timeoutMs}ms: phase=${state?.phase ?? "?"} ` +
      `stager=${stager?.waiting?.reason ?? stager?.terminated?.exitCode ?? "?"} ` +
      `node=${node?.state?.waiting?.reason ?? node?.state?.terminated?.reason ?? "absent"} ` +
      `${node?.state?.waiting?.message ?? node?.state?.terminated?.message ?? ""}`
    );
  }

  // Poll /status until the mode is reported (the status refresh can lag).
  const modeDeadline = Date.now() + 120_000;
  while (Date.now() < modeDeadline) {
    const status = await readPodStatus(podName).catch(() => null);
    if (status !== null && status.peerTls?.mode === mode) return status;
    await delay(3000);
  }
  const status = await readPodStatus(podName).catch(() => null);
  throw new Error(
    `${podName} running but peerTls.mode never reached ${mode} within 120s ` +
    `(last: mode=${status?.peerTls?.mode ?? "unreadable"})`
  );
}

/**
 * Wait until every pod reports a predicate on its /status peerTls block.
 * Returns the last fleet view.
 */
async function waitForFleetCondition(
  description: string,
  predicate: (s: PodStatus) => boolean,
  timeoutMs: number
): Promise<PodStatus[]> {
  const deadline = Date.now() + timeoutMs;
  let last: PodStatus[] = [];
  while (Date.now() < deadline) {
    last = await Promise.all(POD_NAMES.map((p) => readPodStatus(p).catch(() => ({}) as PodStatus)));
    if (last.every((s) => predicate(s))) return last;
    await delay(3000);
  }
  const details = last
    .map((s, i) => `${POD_NAMES[i]} mode=${s.peerTls?.mode ?? "?"} fleet=${s.peerTls?.fleetState ?? "?"}`)
    .join("; ");
  throw new Error(`${description} not reached within ${timeoutMs}ms (last: ${details})`);
}

// ----- Scenario (a) helpers: §10.5 catch-up and edge rules ----------------

interface LeaderSample {
  leaderId: number | null;
  commit: number | null;
  membershipLogId: string | null;
}

/**
 * Sample the leader's committed position and the membership log ID
 * BEFORE a restart (§10.5 step 2, exposed-`raft` branch: the lab leader
 * is the current binary and exposes the `raft` block).
 */
async function sampleLeaderCommit(): Promise<LeaderSample> {
  const leaderId = await readLeaderId();
  if (leaderId === null) return { leaderId: null, commit: null, membershipLogId: null };
  const leaderStatus = await readPodStatus(podNameForNodeId(leaderId)).catch(() => null);
  return {
    leaderId,
    commit: leaderStatus?.raft?.clusterCommittedIndex ?? leaderStatus?.raft?.lastAppliedIndex ?? null,
    membershipLogId: leaderStatus?.raft?.membershipLogId ?? null
  };
}

/**
 * The §10.5 catch-up rule, fail-closed (review R2-P1-1): exactly one
 * record per replacement, never skipped. Pass requires all of:
 *   - applied >= the leader commit sampled before the restart (when the
 *     leader exposes one; the legacy-leader shape below still applies);
 *   - the restarted node's cluster commit advanced since its first
 *     post-restart read, then advanced again, with applied through the
 *     final commit (advance-then-advance-again);
 *   - the membership log ID unchanged (membership is frozen);
 *   - the leader ID unchanged — a leader change re-samples the leader
 *     commit and restarts the wait per §10.5 (counted in the record),
 *     it does not skip the check.
 * Null samples keep polling until the deadline, then fail loudly.
 */
async function verifyCatchUp(
  target: string,
  mode: "permissive" | "strict",
  sampleBefore: LeaderSample
): Promise<void> {
  const step = mode === "permissive" ? `legacy-leader catch-up ${target}` : `strict catch-up ${target}`;
  let sample = sampleBefore;
  let waitsRestarted = 0;
  let firstCommit: number | null = null;
  let secondCommit: number | null = null;
  let finalCommit: number | null = null;
  let finalApplied: number | null = null;
  let failure: string | null = null;
  const deadline = Date.now() + 120_000;
  while (Date.now() < deadline) {
    const status = await readPodStatus(target).catch(() => null);
    const raft = status?.raft;
    const membership = raft?.membershipLogId ?? null;
    if (membership !== null && sample.membershipLogId !== null && membership !== sample.membershipLogId) {
      failure =
        `membership log ID changed ${sample.membershipLogId} -> ${membership} during the roll ` +
        "(membership must stay frozen)";
      break;
    }
    if (sample.membershipLogId === null && membership !== null) {
      sample = { ...sample, membershipLogId: membership };
    }
    const leaderNow = raft?.leaderId ?? null;
    if (leaderNow !== null && sample.leaderId !== null && leaderNow !== sample.leaderId) {
      waitsRestarted++;
      sample = await sampleLeaderCommit();
      firstCommit = null;
      secondCommit = null;
      continue;
    }
    if (sample.leaderId === null && leaderNow !== null) sample = { ...sample, leaderId: leaderNow };
    const commit = raft?.clusterCommittedIndex ?? null;
    const applied = raft?.lastAppliedIndex ?? null;
    if (commit !== null) finalCommit = commit;
    if (applied !== null) finalApplied = applied;
    if (commit !== null && firstCommit === null) {
      firstCommit = commit;
    } else if (commit !== null && firstCommit !== null && secondCommit === null && commit > firstCommit) {
      secondCommit = commit;
    }
    const sampledOk = sample.commit === null || (applied !== null && applied >= sample.commit);
    const advanceOk =
      secondCommit !== null && commit !== null && applied !== null && commit > secondCommit && applied >= commit;
    if (sampledOk && advanceOk) {
      record(
        step,
        "ok",
        `sampled leader commit=${sample.commit ?? "none exposed"} (leader ${sample.leaderId ?? "?"}) ` +
          `applied=${finalApplied ?? "?"}; commit advanced ${firstCommit} -> ${secondCommit} -> ${finalCommit} ` +
          `(advance-then-advance-again, applied through it); membership=${sample.membershipLogId ?? "?"} unchanged; ` +
          `leader-change wait restarts=${waitsRestarted}`
      );
      return;
    }
    await delay(2000);
  }
  record(
    step,
    "failed",
    failure ??
      `catch-up not proven within 120s: sampledCommit=${sample.commit ?? "null"} leader=${sample.leaderId ?? "null"} ` +
        `firstCommit=${firstCommit ?? "null"} secondCommit=${secondCommit ?? "null"} ` +
        `finalCommit=${finalCommit ?? "null"} applied=${finalApplied ?? "null"} ` +
        `membership=${sample.membershipLogId ?? "null"} leader-change wait restarts=${waitsRestarted}`
  );
}

/**
 * §10.5 step-2 edges after a permissive restart: mutual TLS in both
 * directions toward already-restarted peers (peers[] outbound+inbound
 * `tls-ok`), legacy plaintext connectivity toward peers not yet
 * restarted (fresh process: plaintextAccepted/plaintextRetries moved).
 */
async function verifyStep2Edges(target: string, restartedMutualTls: ReadonlySet<string>): Promise<void> {
  const step = `step-2 edges ${target}`;
  const deadline = Date.now() + 90_000;
  let lastDetail = "no /status read";
  while (Date.now() < deadline) {
    const status = await readPodStatus(target).catch(() => null);
    const byId = new Map((status?.peerTls?.peers ?? []).map((p) => [p.nodeId, p]));
    const mutual: string[] = [];
    const mutualBad: string[] = [];
    for (const peer of POD_NAMES) {
      if (peer === target || !restartedMutualTls.has(peer)) continue;
      const edge = byId.get(nodeIdForPodName(peer));
      (edge?.outbound === "tls-ok" && edge?.inbound === "tls-ok" ? mutual : mutualBad).push(peer);
    }
    const legacyPeers = POD_NAMES.filter((p) => p !== target && !restartedMutualTls.has(p));
    const plaintext =
      (status?.peerTls?.inbound?.plaintextAccepted ?? 0) + (status?.peerTls?.outbound?.plaintextRetries ?? 0);
    const legacyOk = legacyPeers.length === 0 || plaintext > 0;
    lastDetail =
      `mutual-TLS peers=${mutual.join(",") || "none"} not-yet-tls=${mutualBad.join(",") || "none"} ` +
      `legacyPeers=${legacyPeers.join(",") || "none"} plaintextAccepted+Retries=${plaintext}`;
    if (mutualBad.length === 0 && legacyOk) {
      record(step, "ok", lastDetail);
      return;
    }
    await delay(3000);
  }
  record(step, "failed", `step-2 edges not in the expected state within 90s: ${lastDetail}`);
}

/** §10.5 step-4 edges after a strict restart: every peer edge is mutual TLS. */
async function verifyStrictEdges(target: string): Promise<void> {
  const step = `strict edges ${target}`;
  const deadline = Date.now() + 90_000;
  let lastDetail = "no /status read";
  while (Date.now() < deadline) {
    const status = await readPodStatus(target).catch(() => null);
    const peers = status?.peerTls?.peers ?? [];
    const bad = peers
      .filter((p) => !(p.outbound === "tls-ok" && p.inbound === "tls-ok"))
      .map((p) => String(p.nodeId));
    lastDetail = `peers=${peers.length} not-mutual-TLS=${bad.join(",") || "none"}`;
    if (peers.length >= POD_NAMES.length - 1 && bad.length === 0) {
      record(step, "ok", lastDetail);
      return;
    }
    await delay(3000);
  }
  record(step, "failed", `strict edges not mutual TLS within 90s: ${lastDetail}`);
}

/** §10.5 step 3: after the last permissive restart, every edge is mutual TLS both ways on every node. */
async function verifyStep3Gate(): Promise<void> {
  const deadline = Date.now() + 180_000;
  let lastDetail = "no /status read";
  while (Date.now() < deadline) {
    const statuses = await Promise.all(POD_NAMES.map((p) => readPodStatus(p).catch(() => null)));
    const badPods: string[] = [];
    for (const [index, status] of statuses.entries()) {
      const peers = status?.peerTls?.peers ?? [];
      const others = POD_NAMES.filter((p) => p !== POD_NAMES[index]);
      const covered = new Set(peers.map((p) => p.nodeId));
      const allTls = peers.every((p) => p.outbound === "tls-ok" && p.inbound === "tls-ok");
      const complete = others.every((p) => covered.has(nodeIdForPodName(p)));
      if (!complete || !allTls) badPods.push(POD_NAMES[index] as string);
    }
    lastDetail = `nodes without complete bidirectional tls-ok edges: ${badPods.join(",") || "none"}`;
    if (badPods.length === 0) {
      record("step-3 all-mutual-TLS gate", "ok", "every node reports every peer edge outbound+inbound tls-ok");
      return;
    }
    await delay(3000);
  }
  record("step-3 all-mutual-TLS gate", "failed", `not every edge was mutual TLS within 180s: ${lastDetail}`);
  throw new Error("step-3 all-mutual-TLS gate not reached");
}

// ----- Scenario (a): full §10.5 nonleader-first roll to fleet confirmed -----

/**
 * The full rolling migration of §10.5 from the all-off fleet to
 * `fleetState: confirmed`, under write load:
 *
 *   1. Start the write load (supplies the Raft entries the catch-up rule
 *      reads).
 *   2. Patch the template to `permissive`; replace each non-leader one at a
 *      time, re-evaluating the leader before each restart (§10.5 step 2).
 *      Every replacement proves the catch-up rule fail-closed: the leader
 *      commit sampled before the restart is applied, and the commit
 *      advances again afterwards, under an unchanged leader ID (a change
 *      re-samples) and membership log ID. Step-2 edges are asserted per
 *      replacement (mutual TLS toward already-restarted peers, legacy
 *      plaintext toward the rest).
 *   3. Replace the leader last (still permissive); assert every edge is
 *      mutual TLS in both directions on every node (§10.5 step 3).
 *   4. Patch the template to `strict`; replace each node one at a time
 *      under the same catch-up rule (§10.5 step 4).
 *   5. Wait for `enforced: true` and `fleetState: confirmed` on every node
 *      (§10.5 step 5).
 *   6. Stop the write load and verify the inserted rows survived.
 */
async function scenarioFullRoll(): Promise<void> {
  console.log("lab: scenario (a) — full §10.5 nonleader-first roll to fleet confirmed");
  const table = `roll_load_${Date.now()}_${process.pid}`;
  const load = await startWriteLoad(table);
  console.log(`lab: write load started on table ${table}`);

  try {
    // Phase 1: permissive, non-leaders first.
    await kubectlOrFail([
      "-n", LAB_NAMESPACE, "set", "env", "statefulset/opendb", "-c", "opendb-node",
      "OPENDB_PEER_TLS_MODE=permissive",
      `OPENDB_CLUSTER_NAME=${TLS_CLUSTER_NAME}`
    ]);
    record("template patched to permissive", "ok", "OPENDB_PEER_TLS_MODE=permissive on the node container");

    // Phase 1: non-leaders first, re-evaluating the leader before each
    // restart (§10.5 step 2). Every replacement gets a fail-closed
    // catch-up record and a step-2 edge record (R2-P1-1/R2-P1-3): a
    // leader change re-samples, a null sample polls to a loud failure,
    // and the exact replacement count is asserted below.
    const permissiveReplaced = new Set<string>();
    for (let i = 0; i < POD_NAMES.length; i++) {
      const leaderId = await readLeaderId();
      if (leaderId === null) {
        record("permissive roll order", "failed", "no leader id readable before a permissive replacement; §10.5 step 2 unverified");
        throw new Error("no leader id readable before a permissive replacement");
      }
      let target: string | null = null;
      for (const candidate of POD_NAMES) {
        if (nodeIdForPodName(candidate) === leaderId || permissiveReplaced.has(candidate)) continue;
        const status = await readPodStatus(candidate).catch(() => null);
        if (status?.peerTls?.mode === "off") {
          target = candidate;
          break;
        }
      }
      if (target === null) break; // all non-leaders already replaced

      const sample = await sampleLeaderCommit();
      console.log(`lab: replacing ${target} (leader=${sample.leaderId ?? "?"}) to permissive`);
      const status = await replacePodWithMode(target, "permissive");
      permissiveReplaced.add(target);
      record(
        `permissive replacement ${target}`,
        "ok",
        `mode=${status.peerTls?.mode} fleet=${status.peerTls?.fleetState ?? "?"} ` +
        `identity=${status.peerTls?.certificate?.identity ?? "none"} ` +
        `applied=${status.raft?.lastAppliedIndex ?? "?"}`
      );
      await verifyCatchUp(target, "permissive", sample);
      await verifyStep2Edges(target, permissiveReplaced);
    }

    // Replace the leader last (still permissive) — never silently
    // skipped: either it still needs the replacement, or it was already
    // replaced above, which gets its own explicit ok record.
    const leaderId = await readLeaderId();
    if (leaderId === null) {
      record("permissive leader replacement", "failed", "no leader id readable for the leader-last replacement; §10.5 step 2 unverified");
      throw new Error("no leader id readable for the leader-last replacement");
    }
    const leaderPod = podNameForNodeId(leaderId);
    if (permissiveReplaced.has(leaderPod)) {
      record(
        `permissive replacement ${leaderPod} (leader)`,
        "ok",
        "leader was already replaced earlier in the roll while it was a non-leader; counted in the replaced set"
      );
    } else {
      const sample = await sampleLeaderCommit();
      console.log(`lab: replacing leader ${leaderPod} to permissive`);
      const status = await replacePodWithMode(leaderPod, "permissive");
      permissiveReplaced.add(leaderPod);
      record(
        `permissive replacement ${leaderPod} (leader)`,
        "ok",
        `mode=${status.peerTls?.mode} fleet=${status.peerTls?.fleetState ?? "?"}`
      );
      await verifyCatchUp(leaderPod, "permissive", sample);
      await verifyStep2Edges(leaderPod, permissiveReplaced);
    }
    record(
      "permissive roll replacement count",
      permissiveReplaced.size === POD_NAMES.length ? "ok" : "failed",
      `expected ${POD_NAMES.length} replacements, got ${permissiveReplaced.size}: ${[...permissiveReplaced].sort().join(", ") || "none"}`
    );
    if (permissiveReplaced.size !== POD_NAMES.length) {
      throw new Error(`permissive roll replaced ${permissiveReplaced.size}/${POD_NAMES.length} pods; refusing to continue`);
    }

    // Verify all pods are now permissive.
    await waitForFleetCondition(
      "all pods permissive",
      (s) => s.peerTls?.mode === "permissive",
      120_000
    );
    record("all pods permissive", "ok", "every pod reports peerTls.mode=permissive");

    // §10.5 step 3: before any strict restart, every edge must be mutual
    // TLS in both directions on every node.
    await verifyStep3Gate();

    // Phase 2: strict, one at a time.
    await kubectlOrFail([
      "-n", LAB_NAMESPACE, "set", "env", "statefulset/opendb", "-c", "opendb-node",
      "OPENDB_PEER_TLS_MODE=strict",
      `OPENDB_CLUSTER_NAME=${TLS_CLUSTER_NAME}`
    ]);
    record("template patched to strict", "ok", "OPENDB_PEER_TLS_MODE=strict on the node container");

    // §10.5 step 4: strict one at a time under the same catch-up rule,
    // non-leaders first with the leader re-evaluated before each restart.
    // Every replacement gets a strict catch-up record and a strict-edge
    // record; the exact count is asserted (R2-P1-1/R2-P1-3).
    const strictReplaced = new Set<string>();
    for (let i = 0; i < POD_NAMES.length; i++) {
      const leaderId = await readLeaderId();
      if (leaderId === null) {
        record("strict roll order", "failed", "no leader id readable before a strict replacement; §10.5 step 4 unverified");
        throw new Error("no leader id readable before a strict replacement");
      }
      let target: string | null = null;
      for (const candidate of POD_NAMES) {
        if (strictReplaced.has(candidate) || nodeIdForPodName(candidate) === leaderId) continue;
        const status = await readPodStatus(candidate).catch(() => null);
        if (status?.peerTls?.mode !== "strict") {
          target = candidate;
          break;
        }
      }
      if (target === null) {
        const leaderPod = podNameForNodeId(leaderId);
        if (!strictReplaced.has(leaderPod)) {
          const leaderStatus = await readPodStatus(leaderPod).catch(() => null);
          if (leaderStatus?.peerTls?.mode !== "strict") target = leaderPod;
        }
      }
      if (target === null) break;
      const sample = await sampleLeaderCommit();
      console.log(`lab: replacing ${target} to strict`);
      const strictStatus = await replacePodWithMode(target, "strict");
      strictReplaced.add(target);
      record(
        `strict replacement ${target}`,
        "ok",
        `mode=${strictStatus.peerTls?.mode} enforced=${strictStatus.peerTls?.enforced ?? "?"} ` +
        `fleet=${strictStatus.peerTls?.fleetState ?? "?"}`
      );
      await verifyCatchUp(target, "strict", sample);
      await verifyStrictEdges(target);
    }
    record(
      "strict roll replacement count",
      strictReplaced.size === POD_NAMES.length ? "ok" : "failed",
      `expected ${POD_NAMES.length} replacements, got ${strictReplaced.size}: ${[...strictReplaced].sort().join(", ") || "none"}`
    );
    if (strictReplaced.size !== POD_NAMES.length) {
      throw new Error(`strict roll replaced ${strictReplaced.size}/${POD_NAMES.length} pods; refusing to continue`);
    }

    // Wait for fleet confirmation (§10.5 step 5).
    const confirmed = await waitForFleetCondition(
      "fleetState confirmed on all pods",
      (s) => s.peerTls?.fleetState === "confirmed" && s.peerTls?.enforced === true,
      300_000
    );
    const confirmDetails = confirmed
      .map((s, i) => `${POD_NAMES[i]} enforced=${s.peerTls?.enforced} fleet=${s.peerTls?.fleetState} epoch=${s.peerTls?.enforcementEpoch ?? "?"}`)
      .join("; ");
    record("fleetState confirmed under write load", "ok", confirmDetails);
  } finally {
    const inserted = load.inserted();
    await load.stop();
    record("write load during the roll", inserted > 0 ? "ok" : "failed", `${inserted} rows inserted into ${table}`);
  }
}

// ----- Scenario (b): leader replacement --------------------------------------

/**
 * Delete the current leader pod and verify a new leader is elected and the
 * fleet stays confirmed. Runs after scenario (a) when the fleet is already
 * strict and confirmed.
 */
async function scenarioLeaderReplacement(): Promise<void> {
  console.log("lab: scenario (b) — leader replacement");
  const leaderId = await readLeaderId();
  if (leaderId === null) {
    // R2-P1-3: a required scenario that cannot execute is a failure, not
    // a not-run that still lets the lab exit 0.
    record("leader replacement", "failed", "no leader id in any /status raft block; scenario (b) unverified");
    return;
  }
  const leaderPod = podNameForNodeId(leaderId);
  console.log(`lab: deleting leader ${leaderPod} (node ${leaderId})`);

  await kubectlOrFail(["-n", LAB_NAMESPACE, "delete", "pod", leaderPod, "--wait=false"]);

  // Wait for a new leader to be elected (different node ID).
  const electionDeadline = Date.now() + 120_000;
  let newLeaderId: number | null = null;
  while (Date.now() < electionDeadline) {
    const id = await readLeaderId();
    if (id !== null && id !== leaderId) {
      newLeaderId = id;
      break;
    }
    await delay(2000);
  }

  if (newLeaderId === null) {
    record("leader replacement", "failed", `no new leader elected within 120s after deleting ${leaderPod}`);
    return;
  }

  // Wait for the replaced pod to come back and the fleet to stay confirmed.
  await waitForPodCondition(
    "replaced leader pod back",
    [leaderPod],
    (state) => nodeContainerStarted(state),
    180_000
  ).catch((error) => {
    record("leader replacement", "failed", formatError(error));
    throw error;
  });

  const fleet = await waitForFleetCondition(
    "fleet still confirmed after leader replacement",
    (s) => s.peerTls?.fleetState === "confirmed",
    120_000
  ).catch(() => null);

  record(
    "leader replacement",
    fleet !== null ? "ok" : "failed",
    `new leader node ${newLeaderId} elected after deleting node ${leaderId}; ` +
    (fleet !== null ? "fleet stays confirmed" : "fleet confirmation not re-established within 120s")
  );
}

// ----- Scenario (c): CA overlap rotation with no pod restart -----------------

/**
 * Full CA overlap rotation (§12.3 / F-3) with NO pod restart:
 *
 *   1. Issue a new CA (ca2) beside the existing one (ca1).
 *   2. Publish a trust bundle containing BOTH anchors (ca1 + ca2) and
 *      reissue every leaf under ca2. The sidecar stager detects the changed
 *      flat files by content hash, stages a new generation, and the node's
 *      reload poll (default 30s) picks it up — no pod restart.
 *   3. Verify every pod's /status trustAnchors shows both fingerprints and
 *      the certificate fingerprint changed to the ca2-issued leaf.
 *   4. Publish a bundle with ONLY ca2 (old CA removed).
 *   5. Verify every pod's /status trustAnchors shows only the ca2
 *      fingerprint and reload.lastError is null.
 *
 * All steps read /status fingerprints before and after; the pod's
 * processGeneration must NOT change (no restart).
 */
async function scenarioCaRotation(): Promise<void> {
  console.log("lab: scenario (c) — full CA overlap rotation with no pod restart");
  const openssl = (args: string[]) => execFileAsync("openssl", args, { timeout: 30_000 });
  // Anchor evidence by VALUE (R2-P2-1): openssl SHA-256 fingerprints of
  // the CA certificates, normalized to the node's lowercase unseparated
  // hex form, compared as exact sets — never by anchor count alone.
  const certFingerprintSha256 = async (path: string): Promise<string> => {
    const { stdout } = await openssl(["x509", "-in", path, "-noout", "-fingerprint", "-sha256"]);
    const match = stdout.match(/Fingerprint=([0-9A-Fa-f:]+)/);
    if (match === null) throw new Error(`cannot parse openssl fingerprint for ${path}: ${stdout.trim()}`);
    return (match[1] as string).replaceAll(":", "").toLowerCase();
  };
  const sameFingerprintSet = (actual: string[], expected: string[]): boolean => {
    const a = actual.map((f) => f.replaceAll(":", "").toLowerCase()).sort();
    const e = [...expected].sort();
    return a.length === e.length && a.every((value, i) => value === e[i]);
  };
  const anchorFingerprints = (s: PodStatus | null): string[] =>
    (s?.peerTls?.trustAnchors ?? []).map((a) => a.fingerprintSha256 ?? "");

  // Capture the pre-rotation state: process generation and fingerprints.
  const before = await Promise.all(POD_NAMES.map((p) => readPodStatus(p).catch(() => null)));
  const beforeProcessGen = before.map((s) => s?.peerTls?.processGeneration ?? null);
  const ca1Fingerprint = await certFingerprintSha256(join(PKI_PRIVATE, "ca.crt"));

  // Step 1: issue a new CA (ca2).
  const ca2Key = join(PKI_PRIVATE, "ca2.key");
  const ca2Crt = join(PKI_PRIVATE, "ca2.crt");
  await openssl(["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", ca2Key]);
  await openssl([
    "req", "-x509", "-new", "-key", ca2Key, "-sha256", "-days", "3650",
    "-subj", `/CN=${TLS_CLUSTER_NAME}-ca2`,
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign",
    "-out", ca2Crt
  ]);
  chmodSync(ca2Key, 0o600);
  chmodSync(ca2Crt, 0o600);
  const ca2Fingerprint = await certFingerprintSha256(ca2Crt);
  console.log("lab: issued second CA (ca2)");

  // Step 2: reissue every leaf under ca2, publish bundle = ca1 + ca2.
  for (const podName of POD_NAMES) {
    const nodeId = nodeIdForPodName(podName);
    const nodeKey = join(PKI_PRIVATE, `node-${nodeId}.key`);
    const nodeCsr = join(PKI_PRIVATE, `node-${nodeId}.csr`);
    const nodeCrt = join(PKI_PRIVATE, `node-${nodeId}.crt`);
    const extfile = join(PKI_PRIVATE, `node-${nodeId}.ext`);
    const identity = `opendb://${TLS_CLUSTER_NAME}/node/${nodeId}`;

    // Reuse the existing key and CSR; re-sign under ca2.
    await openssl([
      "x509", "-req", "-in", nodeCsr,
      "-CA", ca2Crt, "-CAkey", ca2Key, "-CAcreateserial",
      "-days", "90", "-sha256",
      "-extfile", extfile,
      "-out", nodeCrt
    ]);
  }
  // Expected post-rotation leaf fingerprints (the files just reissued).
  const expectedLeafFingerprint: string[] = [];
  for (const podName of POD_NAMES) {
    expectedLeafFingerprint.push(
      await certFingerprintSha256(join(PKI_PRIVATE, `node-${nodeIdForPodName(podName)}.crt`))
    );
  }
  // Overlap bundle: ca1 + ca2 concatenated.
  const ca1Crt = readFileSync(join(PKI_PRIVATE, "ca.crt"));
  const ca2CrtBytes = readFileSync(ca2Crt);
  writeFileSync(join(PKI_PRIVATE, "ca.crt"), Buffer.concat([ca1Crt, ca2CrtBytes]));
  console.log("lab: reissued leaves under ca2; published overlap bundle (ca1+ca2)");

  publishSourceGeneration();
  record("CA rotation step 1: overlap bundle published", "ok", "ca1+ca2 bundle and ca2-issued leaves published as flat files");

  // Wait for the sidecar stager to stage the new generation and the node to
  // reload (default poll 30s). Poll /status until the certificate
  // fingerprint changes on every pod.
  const overlapDeadline = Date.now() + 180_000;
  let overlapOk = false;
  let overlapDetail = "";
  while (Date.now() < overlapDeadline) {
    const now = await Promise.all(POD_NAMES.map((p) => readPodStatus(p).catch(() => null)));
    const leavesMatch = now.every(
      (s, i) =>
        (s?.peerTls?.certificate?.fingerprintSha256 ?? "").replaceAll(":", "").toLowerCase() ===
        expectedLeafFingerprint[i]
    );
    const anchorsExact = now.every((s) =>
      sameFingerprintSet(anchorFingerprints(s), [ca1Fingerprint, ca2Fingerprint])
    );
    overlapDetail = `leavesMatchCa2Issued=${leavesMatch} anchorSetExactlyCa1Ca2=${anchorsExact} ` +
      `anchors=${JSON.stringify(now.map((s) => anchorFingerprints(s).map((f) => f.slice(0, 8))))}`;
    if (leavesMatch && anchorsExact) {
      overlapOk = true;
      break;
    }
    await delay(5000);
  }

  const midStatus = await Promise.all(POD_NAMES.map((p) => readPodStatus(p).catch(() => null)));
  const midProcessGen = midStatus.map((s) => s?.peerTls?.processGeneration ?? null);
  const noRestart = midProcessGen.every((gen, i) => gen !== null && gen === beforeProcessGen[i]);
  record(
    "CA rotation step 2: overlap active without pod restart",
    overlapOk && noRestart ? "ok" : "failed",
    `${overlapDetail} processGeneration unchanged=${noRestart} ` +
    `ca1=${ca1Fingerprint.slice(0, 8)} ca2=${ca2Fingerprint.slice(0, 8)}`
  );

  // Step 3: remove the old CA — publish a bundle with ONLY ca2.
  writeFileSync(join(PKI_PRIVATE, "ca.crt"), ca2CrtBytes);
  publishSourceGeneration();
  record("CA rotation step 3: old CA removed", "ok", "bundle now contains only ca2");

  // Wait for every pod to show exactly the ca2 anchor (by fingerprint),
  // a PRESENT reload block with lastError === null (a missing block is
  // not "no error"), and fleetState confirmed (R2-P2-1).
  const finalDeadline = Date.now() + 180_000;
  let finalOk = false;
  let finalDetail = "";
  while (Date.now() < finalDeadline) {
    const now = await Promise.all(POD_NAMES.map((p) => readPodStatus(p).catch(() => null)));
    const anchorsExactlyCa2 = now.every((s) => sameFingerprintSet(anchorFingerprints(s), [ca2Fingerprint]));
    const reloadOk = now.every((s) => s?.peerTls?.reload !== undefined && s.peerTls.reload.lastError === null);
    const fleetConfirmed = now.every((s) => s?.peerTls?.fleetState === "confirmed");
    finalDetail =
      `anchorSetExactlyCa2=${anchorsExactlyCa2} reloadPresentNoError=${reloadOk} fleetConfirmed=${fleetConfirmed} ` +
      `anchors=${JSON.stringify(now.map((s) => anchorFingerprints(s).map((f) => f.slice(0, 8))))} ` +
      `reloadErrors=${JSON.stringify(now.map((s) => s?.peerTls?.reload?.lastError ?? "absent"))}`;
    if (anchorsExactlyCa2 && reloadOk && fleetConfirmed) {
      finalOk = true;
      break;
    }
    await delay(5000);
  }

  const finalStatus = await Promise.all(POD_NAMES.map((p) => readPodStatus(p).catch(() => null)));
  const finalProcessGen = finalStatus.map((s) => s?.peerTls?.processGeneration ?? null);
  const stillNoRestart = finalProcessGen.every((gen, i) => gen !== null && gen === beforeProcessGen[i]);
  record(
    "CA rotation step 4: old CA removed, fleet healthy, no pod restart",
    finalOk && stillNoRestart ? "ok" : "failed",
    `${finalDetail} processGeneration unchanged=${stillNoRestart} ca2=${ca2Fingerprint.slice(0, 8)}`
  );

  // Promote ca2 to be THE ca pair in PKI_PRIVATE, so subsequent scenarios
  // (d: foreign cert) sign with the current CA. Without this, ca.crt would
  // hold ca2 while ca.key still holds ca1's key — a mismatch that fails
  // openssl signing with "CA certificate and CA private key do not match".
  rmSync(join(PKI_PRIVATE, "ca.key"), { force: true });
  rmSync(join(PKI_PRIVATE, "ca.crt"), { force: true });
  renameSync(ca2Key, join(PKI_PRIVATE, "ca.key"));
  renameSync(ca2Crt, join(PKI_PRIVATE, "ca.crt"));
  chmodSync(join(PKI_PRIVATE, "ca.key"), 0o600);
  chmodSync(join(PKI_PRIVATE, "ca.crt"), 0o600);
  console.log("lab: ca2 promoted to the current CA pair in PKI_PRIVATE");
}

// ----- Scenario (d): foreign-cluster certificate refused ---------------------

/**
 * Issue a certificate whose URI SAN identity names a DIFFERENT cluster,
 * publish it into one pod's source directory, delete that pod, and verify
 * the replacement refuses to start (the node validates the leaf identity
 * against OPENDB_CLUSTER_NAME at startup, §6.2/§7).
 *
 * After the refusal is recorded, restore the correct certificate and
 * delete the pod again so the fleet returns to healthy for scenario (e).
 */
async function scenarioForeignCertificate(): Promise<void> {
  console.log("lab: scenario (d) — pod with another cluster's certificate refused");
  const openssl = (args: string[]) => execFileAsync("openssl", args, { timeout: 30_000 });

  const target = POD_NAMES[0] as string;
  const nodeId = nodeIdForPodName(target);
  const foreignCluster = "opendb-foreign-cluster";

  // Issue a leaf under the SAME CA but with a foreign cluster identity.
  const foreignKey = join(PKI_PRIVATE, `foreign-${nodeId}.key`);
  const foreignCsr = join(PKI_PRIVATE, `foreign-${nodeId}.csr`);
  const foreignCrt = join(PKI_PRIVATE, `foreign-${nodeId}.crt`);
  const foreignExt = join(PKI_PRIVATE, `foreign-${nodeId}.ext`);

  await openssl(["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", foreignKey]);
  await openssl([
    "req", "-new", "-key", foreignKey,
    "-subj", `/CN=${foreignCluster}-node-${nodeId}`,
    "-out", foreignCsr
  ]);
  writeFileSync(foreignExt, [
    "basicConstraints=critical,CA:FALSE",
    "keyUsage=critical,digitalSignature",
    "extendedKeyUsage=serverAuth,clientAuth",
    `subjectAltName=URI:opendb://${foreignCluster}/node/${nodeId}`
  ].join("\n") + "\n");
  await openssl([
    "x509", "-req", "-in", foreignCsr,
    "-CA", join(PKI_PRIVATE, "ca.crt"), "-CAkey", join(PKI_PRIVATE, "ca.key"), "-CAcreateserial",
    "-days", "90", "-sha256",
    "-extfile", foreignExt,
    "-out", foreignCrt
  ]);
  console.log(`lab: issued foreign-cluster leaf for ${target} (identity opendb://${foreignCluster}/node/${nodeId})`);

  // Save the correct material, then publish the foreign leaf into the
  // target pod's source directory only — atomically (temp file + rename,
  // as in publishSourceGeneration) so the sidecar never stages a torn
  // cert/key pair from this pod's still-running predecessor (R2-P2-2).
  const nodesRoot = join(PKI_MOUNT_HOST, TLS_CLUSTER_NAME, "nodes");
  const podDir = join(nodesRoot, target);
  const savedCrt = readFileSync(join(podDir, "tls.crt"));
  const savedKey = readFileSync(join(podDir, "tls.key"));
  const publishAtomically = (name: string, bytes: Buffer): void => {
    const tmp = join(podDir, `.${name}.tmp.${process.pid}`);
    writeFileSync(tmp, bytes, { mode: 0o644 });
    renameSync(tmp, join(podDir, name));
  };
  publishAtomically("tls.crt", readFileSync(foreignCrt));
  publishAtomically("tls.key", readFileSync(foreignKey));

  // Delete the pod; the replacement must refuse to start BECAUSE the leaf
  // identity names another cluster — any other crash does not count.
  await kubectlOrFail(["-n", LAB_NAMESPACE, "delete", "pod", target, "--wait=false"]);
  console.log(`lab: deleted ${target} with foreign certificate; waiting for the identity refusal`);

  const isIdentityRefusal = (text: string): boolean =>
    /does not match local cluster|ClusterMismatch|cluster name does not match|cluster mismatch/i.test(text) ||
    (/identity/i.test(text) && /cluster/i.test(text));
  const refusalExcerpt = (text: string): string => {
    const line = text
      .split("\n")
      .find((l) => isIdentityRefusal(l) && /does not match local cluster|ClusterMismatch/i.test(l)) ??
      text.split("\n").find((l) => /identity/i.test(l) && /cluster/i.test(l)) ??
      "";
    return line.trim().slice(0, 240);
  };
  const nodeLogText = async (): Promise<string> => {
    let text = "";
    for (const previous of [false, true]) {
      try {
        text +=
          (await kubectl(
            ["-n", LAB_NAMESPACE, "logs", `pod/${target}`, "-c", "opendb-node", ...(previous ? ["--previous"] : [])],
            { timeout: 15_000 }
          )) + "\n";
      } catch {
        // No logs yet / no previous container: keep polling.
      }
    }
    return text;
  };

  const refuseDeadline = Date.now() + 180_000;
  let refused = false;
  let refuseDetail = "";
  let lastCrashDetail = "no terminated/crashlooping node container observed";
  while (Date.now() < refuseDeadline) {
    const state = await readPodState(target).catch(() => null);
    const node = state === null ? undefined : (state.containerStatuses ?? []).find((c) => c.name === "opendb-node");
    const terminated = node?.state?.terminated;
    const waiting = node?.state?.waiting;
    const crashed =
      (terminated !== undefined && terminated.exitCode !== 0) ||
      waiting?.reason === "CrashLoopBackOff" ||
      waiting?.reason === "Error";
    if (crashed) {
      lastCrashDetail =
        `node crash observed (terminated exitCode=${terminated?.exitCode ?? "?"} reason=${terminated?.reason ?? waiting?.reason ?? "?"}) ` +
        `waitingMessage=${(waiting?.message ?? "").slice(0, 160)}`;
      const evidence = `${waiting?.message ?? ""}\n${terminated?.message ?? ""}\n${await nodeLogText()}`;
      if (isIdentityRefusal(evidence)) {
        refused = true;
        refuseDetail = `${lastCrashDetail}; identity refusal in log: ${refusalExcerpt(evidence) || "(matched cluster/identity text)"}`;
        break;
      }
    }
    await delay(3000);
  }

  record(
    "foreign-cluster certificate refused",
    refused ? "ok" : "failed",
    refused
      ? refuseDetail
      : `${target} identity refusal not proven within 180s: ${lastCrashDetail}; a refusal without the cluster-identity text does not count`
  );

  // Restore the correct material atomically and delete the pod again;
  // recovery is verified through /status, not container start alone.
  publishAtomically("tls.crt", savedCrt);
  publishAtomically("tls.key", savedKey);
  await kubectlOrFail(["-n", LAB_NAMESPACE, "delete", "pod", target, "--wait=false"]);
  await waitForPodCondition(
    "pod recovered with correct certificate",
    [target],
    (state) => nodeContainerStarted(state),
    180_000
  ).catch((error) => {
    record("foreign-cert recovery", "failed", formatError(error));
    throw error;
  });
  const expectedIdentity = `opendb://${TLS_CLUSTER_NAME}/node/${nodeId}`;
  const recoveryDeadline = Date.now() + 180_000;
  let recovered = false;
  let recoveryDetail = "no /status read";
  while (Date.now() < recoveryDeadline) {
    const status = await readPodStatus(target).catch(() => null);
    const identity = status?.peerTls?.certificate?.identity ?? null;
    const mode = status?.peerTls?.mode ?? null;
    const fleetState = status?.peerTls?.fleetState ?? null;
    recoveryDetail = `identity=${identity ?? "null"} mode=${mode ?? "?"} fleetState=${fleetState ?? "?"}`;
    if (identity === expectedIdentity && mode === "strict" && fleetState === "confirmed") {
      recovered = true;
      break;
    }
    await delay(3000);
  }
  record(
    "foreign-cert recovery",
    recovered ? "ok" : "failed",
    recovered
      ? `${target} restarted with the correct certificate (${recoveryDetail})`
      : `${target} did not recover to the correct identity/strict/confirmed /status within 180s (${recoveryDetail})`
  );
  if (!recovered) throw new Error("foreign-cert recovery not proven via /status");
}

/** PVC identity bound to a pod (claim name, PVC uid, volume name) for retention checks. */
async function readPodPvcIdentity(
  podName: string
): Promise<{ claim: string; uid: string; volumeName: string } | null> {
  try {
    const pod = JSON.parse(
      await kubectlOrFail(["-n", LAB_NAMESPACE, "get", "pod", podName, "-o", "json"])
    ) as { spec?: { volumes?: Array<{ persistentVolumeClaim?: { claimName?: string } }> } };
    const claim = pod.spec?.volumes?.find((v) => v.persistentVolumeClaim?.claimName)?.persistentVolumeClaim?.claimName;
    if (claim === undefined) return null;
    const pvc = JSON.parse(
      await kubectlOrFail(["-n", LAB_NAMESPACE, "get", "pvc", claim, "-o", "json"])
    ) as { metadata?: { uid?: string }; spec?: { volumeName?: string } };
    return { claim, uid: pvc.metadata?.uid ?? "?", volumeName: pvc.spec?.volumeName ?? "?" };
  } catch {
    return null;
  }
}

// ----- Scenario (e): retained-state lagging follower --------------------------

/**
 * The retained-state lagging follower scaffolding (§14 lot 11j scope, r2
 * N2): stop one follower, write past the leader's log compaction threshold
 * while it is down, restart it retaining its PVC, and verify it catches up.
 *
 * The positive snapshot install (the leader purging past the follower's
 * prefix and transferring a snapshot over TLS) is deferred to lot 11k per
 * the spec's split — the shipping binary refuses OPENDB_RAFT_SNAPSHOTS=on
 * (§11.3), so no snapshot can be built or sent in this lot. What runs here
 * is the scaffolding: the follower falls behind, retains its state across
 * the restart, and re-joins.
 */
async function scenarioLaggingFollower(): Promise<void> {
  console.log("lab: scenario (e) — retained-state lagging follower scaffolding");

  const leaderId = await readLeaderId();
  if (leaderId === null) {
    record("lagging follower scaffolding", "failed", "no leader id; cannot pick a follower; scenario (e) unverified");
    return;
  }
  const followerPod = POD_NAMES.find((p) => nodeIdForPodName(p) !== leaderId);
  if (followerPod === undefined) {
    record("lagging follower scaffolding", "failed", "no follower pod found; scenario (e) unverified");
    return;
  }
  console.log(`lab: leader is node ${leaderId}; lagging follower is ${followerPod}`);

  // Pre-stop evidence. A null applied index or an unreadable PVC identity
  // makes lag unprovable — fail loudly instead of passing (R2-P1-2).
  const beforeStatus = await readPodStatus(followerPod).catch(() => null);
  const beforeApplied = beforeStatus?.raft?.lastAppliedIndex ?? null;
  const beforeProcessGen = beforeStatus?.peerTls?.processGeneration ?? null;
  const pvcBefore = await readPodPvcIdentity(followerPod);
  if (beforeApplied === null || pvcBefore === null) {
    record(
      "lagging follower scaffolding",
      "failed",
      `cannot prove lag: beforeApplied=${beforeApplied ?? "null"} pvcIdentity=${pvcBefore?.claim ?? "null"}; scenario (e) unverified`
    );
    return;
  }

  // Hold the follower down for a measured interval: empty its peer-TLS
  // source, then delete the pod. The recreated pod's stager cannot publish
  // a generation from an empty source, so the STAGER's startup probe
  // holds the node container in PodInitializing (gate closed) until we
  // republish. The PVC (volumeClaimTemplates) is retained across the
  // recreation.
  const podDir = join(PKI_MOUNT_HOST, TLS_CLUSTER_NAME, "nodes", followerPod);
  for (const name of ["tls.crt", "tls.key", "ca.crt"]) rmSync(join(podDir, name), { force: true });
  const table = `lag_load_${Date.now()}_${process.pid}`;
  await kubectlOrFail(["-n", LAB_NAMESPACE, "delete", "pod", followerPod, "--wait=false"]);
  console.log(`lab: deleted follower ${followerPod} with empty peer-TLS source; PVC retained`);
  const load = await startWriteLoad(table);
  try {
    // Observe the downtime interval: pod absent, or recreated with the
    // node container not started (gate closed).
    let downAt: number | null = null;
    let writesAtDownStart = 0;
    const downDeadline = Date.now() + 90_000;
    while (Date.now() < downDeadline) {
      const state = await readPodState(followerPod).catch(() => null);
      if (state === null || !nodeContainerStarted(state)) {
        downAt = Date.now();
        writesAtDownStart = load.inserted();
        break;
      }
      await delay(1000);
    }
    if (downAt === null) {
      publishSourceGeneration();
      record(
        "lagging follower scaffolding",
        "failed",
        `${followerPod} was never observed down (pod absent / node not started) within 90s of the delete; ` +
          "downtime unproven, scenario (e) unverified"
      );
      return;
    }

    // Writes must land INSIDE the downtime interval past the threshold.
    const writeDeadline = Date.now() + 120_000;
    while (Date.now() < writeDeadline && load.inserted() < writesAtDownStart + 20) {
      await delay(1000);
    }
    const writtenDuringDowntime = load.inserted() - writesAtDownStart;

    // Sample the real lag at restore: leader commit vs the follower's
    // pre-stop applied index.
    const leaderSample = await sampleLeaderCommit();
    const leaderCommitAtRestore = leaderSample.commit;
    const lag = leaderCommitAtRestore === null ? null : leaderCommitAtRestore - beforeApplied;

    // Restore the source: the gate opens and the retained PVC re-joins.
    publishSourceGeneration();
    const restoreAt = Date.now();
    console.log(
      `lab: ${writtenDuringDowntime} writes landed during ${followerPod} downtime ` +
        `(${(restoreAt - downAt) / 1000}s); lag at restore=${lag ?? "unknown"}; republishing source`
    );
    await waitForPodCondition(
      "follower pod recreated",
      [followerPod],
      (state) => nodeContainerStarted(state),
      180_000
    ).catch((error) => {
      record("lagging follower scaffolding", "failed", `${formatError(error)}; source republication may need a fresh lab run`);
      throw error;
    });

    // Catch-up must close the sampled gap: applied reaches the leader
    // commit sampled at restore (and advances past the pre-stop index).
    const catchupDeadline = Date.now() + 120_000;
    let caughtUp = false;
    let finalApplied: number | null = null;
    let finalStatus: PodStatus | null = null;
    while (Date.now() < catchupDeadline) {
      const status = await readPodStatus(followerPod).catch(() => null);
      const applied = status?.raft?.lastAppliedIndex ?? null;
      if (applied !== null) {
        finalApplied = applied;
        finalStatus = status;
        if (leaderCommitAtRestore !== null && applied >= leaderCommitAtRestore && applied > beforeApplied) {
          caughtUp = true;
          break;
        }
      }
      await delay(3000);
    }

    const pvcAfter = await readPodPvcIdentity(followerPod);
    const afterProcessGen = finalStatus?.peerTls?.processGeneration ?? null;
    const problems: string[] = [];
    if (writtenDuringDowntime < 20) problems.push(`only ${writtenDuringDowntime} writes landed during downtime (< 20)`);
    if (lag === null || lag < 10) problems.push(`lag at restore not proven real: lag=${lag ?? "unreadable"} (< 10)`);
    if (!caughtUp) {
      problems.push(
        `catch-up to sampled leader commit ${leaderCommitAtRestore ?? "null"} not reached (finalApplied=${finalApplied ?? "null"})`
      );
    }
    if (
      pvcAfter === null ||
      pvcAfter.claim !== pvcBefore.claim ||
      pvcAfter.uid !== pvcBefore.uid ||
      pvcAfter.volumeName !== pvcBefore.volumeName
    ) {
      problems.push(
        `PVC identity not retained: before=${pvcBefore.claim}/${pvcBefore.uid}/${pvcBefore.volumeName} ` +
          `after=${pvcAfter ? `${pvcAfter.claim}/${pvcAfter.uid}/${pvcAfter.volumeName}` : "unreadable"}`
      );
    }
    if (beforeProcessGen === null || afterProcessGen === null || afterProcessGen === beforeProcessGen) {
      problems.push(`restart not proven: processGeneration ${beforeProcessGen ?? "null"} -> ${afterProcessGen ?? "null"}`);
    }

    record(
      "lagging follower scaffolding",
      problems.length === 0 ? "ok" : "failed",
      `${followerPod} down for ${((restoreAt - downAt) / 1000).toFixed(1)}s (gate-closed interval), ` +
        `${writtenDuringDowntime} writes during downtime, lag at restore=${lag ?? "?"} ` +
        `(leaderCommit=${leaderCommitAtRestore ?? "?"} appliedBefore=${beforeApplied}), ` +
        `applied ${beforeApplied} -> ${finalApplied ?? "?"} (caughtUp=${caughtUp}), ` +
        `PVC ${pvcBefore.claim} uid=${pvcBefore.uid} volume=${pvcBefore.volumeName} retained=${pvcAfter?.uid === pvcBefore.uid}, ` +
        `processGeneration ${beforeProcessGen ?? "?"} -> ${afterProcessGen ?? "?"}` +
        (problems.length > 0 ? `; FAILURES: ${problems.join("; ")}` : "") +
        `; positive snapshot install deferred to lot 11k (shipping binary refuses OPENDB_RAFT_SNAPSHOTS=on)`
    );
  } finally {
    await load.stop();
  }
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
    await verifyStatusModeOff();
    await scenarioFullRoll();
    await scenarioLeaderReplacement();
    await scenarioCaRotation();
    await scenarioForeignCertificate();
    await scenarioLaggingFollower();

    // R2-P1-3: only a fully verified scenario may record success. A
    // `not-run` result (or any non-ok step) fails the whole lab run —
    // "every verification passed" must never print over a scenario that
    // never executed.
    const failed = results.filter((r) => r.status === "failed");
    const notRun = results.filter((r) => r.status === "not-run");
    const ok = results.length - failed.length - notRun.length;
    console.log(
      failed.length === 0 && notRun.length === 0
        ? `lab: scenario complete; every verification passed (${ok} ok steps)`
        : `lab: scenario complete with ${failed.length} failed and ${notRun.length} not-run verification(s) ` +
          `(${ok} ok steps); see ${RESULT_FILE}`
    );
    if (failed.length > 0 || notRun.length > 0) process.exitCode = 1;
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
