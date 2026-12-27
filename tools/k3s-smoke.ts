import { execFile, spawn, type ChildProcessByStdio } from "node:child_process";
import net from "node:net";
import { dirname, join } from "node:path";
import type { Readable } from "node:stream";
import { fileURLToPath, pathToFileURL } from "node:url";
import { promisify } from "node:util";

import {
  PGWIRE_CLIENT_SECRET,
  PGWIRE_VERIFIER_SECRET,
  preparePgwireRun,
  type PgwireRun
} from "./pgwire-run.js";

const execFileAsync = promisify(execFile);
const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..");
const tsxBin = join(repoRoot, "node_modules", ".bin", process.platform === "win32" ? "tsx.cmd" : "tsx");
const pgwireSmokePath = join(repoRoot, "tools", "pgwire-smoke.ts");
const pgwireExecPath = join(repoRoot, "tools", "pgwire-exec.ts");
const defaultNamespace = "opendb-system";
const defaultClusterName = "opendb";
const defaultExpectedReplicas = 3;
const defaultTimeoutMs = 120_000;
const pollIntervalMs = 1_000;
const maxCapturedOutputLength = 64 * 1024;

export type CommandSpec = {
  command: string;
  args: string[];
};

export type K3sSmokePlanStep = {
  command?: CommandSpec;
  description: string;
};

export type K3sSmokePlanOptions = {
  clusterName: string;
  expectedReplicas: number;
  kubectl: string;
  localPgwirePort: number;
  namespace: string;
  withRestartRecovery: boolean;
  withRangeSplit: boolean;
};

export type PodSummary = {
  leaderReadyNames: string[];
  runningCount: number;
  runningNames: string[];
};

type SmokeOptions = {
  allowNonLocalContext: boolean;
  clusterName: string;
  expectedReplicas: number;
  kubectl: string;
  localPgwirePort: number;
  localAdminPort: number;
  namespace: string;
  printPlan: boolean;
  timeoutMs: number;
  withRestartRecovery: boolean;
  withRangeSplit: boolean;
};

type PortForwardProcess = ChildProcessByStdio<null, Readable, Readable>;

export type ExecOptions = {
  env?: NodeJS.ProcessEnv;
  input?: string;
  timeoutMs?: number;
  /**
   * Fixed step label for a subprocess that carries credential material in its
   * output or on its stdin. A failure then reports that label and the exit code
   * only: the command line, the captured stdout and stderr and the submitted
   * patch stay out of the error, so a rejected Secret update cannot echo the
   * Secret it carried.
   */
  credentialLabel?: string;
};

export function buildK3sSmokePlan(options: K3sSmokePlanOptions): K3sSmokePlanStep[] {
  const selector = openDbPodSelector(options.clusterName);
  const restart = options.withRestartRecovery;

  return [
    {
      description: "Verify kube context is explicitly local or allowed",
      command: { command: options.kubectl, args: ["config", "current-context"] }
    },
    {
      description: "Ensure namespace exists",
      command: { command: options.kubectl, args: ["apply", "-f", "-"] }
    },
    {
      description: "Generate OpenDbCluster CRD from Rust",
      command: { command: "cargo", args: ["run", "-p", "opendb-operator", "--", "print-crd"] }
    },
    {
      description: "Apply generated CRD",
      command: { command: options.kubectl, args: ["apply", "-f", "-"] }
    },
    {
      description: "Wait for OpenDbCluster CRD establishment",
      command: {
        command: options.kubectl,
        args: ["wait", "--for=condition=Established", "crd/opendbclusters.db.opendb.dev", "--timeout=120s"]
      }
    },
    {
      description: `Create the ${PGWIRE_VERIFIER_SECRET.name} Secret from this run's generated verifier`,
      command: {
        command: options.kubectl,
        args: [
          "create",
          "secret",
          "generic",
          PGWIRE_VERIFIER_SECRET.name,
          `--from-file=${PGWIRE_VERIFIER_SECRET.key}=<run>/verifiers.json`,
          "-n",
          options.namespace,
          "--dry-run=client",
          "-o",
          "yaml"
        ]
      }
    },
    {
      description: `Create the ${PGWIRE_CLIENT_SECRET.name} Secret with the matching login`,
      command: {
        command: options.kubectl,
        args: [
          "create",
          "secret",
          "generic",
          PGWIRE_CLIENT_SECRET.name,
          `--from-literal=${PGWIRE_CLIENT_SECRET.userKey}=opendb`,
          `--from-file=${PGWIRE_CLIENT_SECRET.passwordKey}=<run>/password`,
          "-n",
          options.namespace,
          "--dry-run=client",
          "-o",
          "yaml"
        ]
      }
    },
    {
      // Documentation only, no command: the smoke provisions its namespace
      // and pgwire Secrets, never the peer-TLS Secret the base mounts
      // unconditionally (see the matching comment in runK3sSmoke).
      description:
        "Seed the out-of-band opendb-peer-tls Secret at the per-ordinal schema before any pod starts (required even with peer TLS off; fresh namespace: seed it first; supported rerun requires the new base already in place — on an existing 1Gi StatefulSet the apply below of the 10Gi template is rejected before any pod deletion, so use a fresh smoke environment or a separate StatefulSet migration, and retain the legacy pair until the old template is retired, Q4-A)"
    },
    {
      description: "Apply k3s base manifests",
      command: { command: options.kubectl, args: ["apply", "-f", "deploy/k8s/base/"] }
    },
    {
      description: "Delete the opendb pods so the OnDelete StatefulSet recreates them staging the newly applied pgwire Secrets",
      command: {
        command: options.kubectl,
        args: ["delete", "pods", "-n", options.namespace, "-l", selector, "--ignore-not-found"]
      }
    },
    {
      description: "Wait for operator Deployment availability",
      command: {
        command: options.kubectl,
        args: [
          "wait",
          "--for=condition=Available",
          "deployment/opendb-operator",
          "-n",
          options.namespace,
          "--timeout=120s"
        ]
      }
    },
    {
      description: `Poll until ${options.expectedReplicas} OpenDB node processes are running`,
      command: { command: options.kubectl, args: ["get", "pods", "-n", options.namespace, "-l", selector, "-o", "json"] }
    },
    {
      description: "Poll until OpenDbCluster status is Ready with a leader pod",
      command: {
        command: options.kubectl,
        args: ["get", "opendbcluster", options.clusterName, "-n", options.namespace, "-o", "json"]
      }
    },
    {
      description: "Port-forward pgwire Service",
      command: {
        command: options.kubectl,
        args: ["port-forward", "service/opendb-pgwire", `${options.localPgwirePort}:5432`, "-n", options.namespace]
      }
    },
    {
      description: "Run pgwire SQL smoke through the Kubernetes Service",
      command: { command: "tsx", args: ["tools/pgwire-smoke.ts"] }
    },
    {
      description: restart
        ? "create table and insert recovery smoke row through pgwire"
        : "create table and insert recovery smoke row through pgwire (non-destructive default: documentation only, pass --with-restart-recovery to execute)"
    },
    {
      description: "delete the current leader pod",
      command: restart
        ? {
            command: options.kubectl,
            args: ["delete", "pod", "<leader>", "-n", options.namespace]
          }
        : undefined
    },
    {
      description: restart
        ? "wait for OpenDbCluster.status.conditions[type=Recovered].status=True with a leader pod"
        : "wait for OpenDbCluster/status Ready with a leader pod"
    },
    {
      description: "query the recovery smoke row through pgwire"
    },
    {
      description: "no object storage service is required"
    },
    {
      description: options.withRangeSplit
        ? "split the root range through the leader admin endpoint and verify RangeCatalogStable"
        : "skip range split exercise (pass --with-range-split to execute)"
    }
  ];
}

export function recoveryConditionIsTrue(value: unknown): boolean {
  if (!isRecord(value) || !isRecord(value.status)) {
    return false;
  }
  const conditions = optionalArray(value.status.conditions);
  return conditions.some((conditionValue) => {
    if (!isRecord(conditionValue)) {
      return false;
    }
    return conditionValue.type === "Recovered" && conditionValue.status === "True";
  });
}

export function commandText(command: CommandSpec): string {
  return [command.command, ...command.args].join(" ");
}

export function summarizeOpenDbPods(value: unknown): PodSummary {
  const root = requireRecord(value, "pod list");
  const items = requireArray(root.items, "pod list.items");
  const runningNames: string[] = [];
  const leaderReadyNames: string[] = [];

  for (const item of items) {
    const pod = requireRecord(item, "pod list.items[]");
    const metadata = requireRecord(pod.metadata, "pod.metadata");
    if (metadata.deletionTimestamp !== undefined) {
      continue;
    }

    const name = requireString(metadata.name, "pod.metadata.name");
    const status = requireRecord(pod.status, "pod.status");
    const containerStatuses = optionalArray(status.containerStatuses);
    const conditions = optionalArray(status.conditions);
    const nodeRunning =
      status.phase === "Running" &&
      containerStatuses.some((containerValue) => {
        const container = requireRecord(containerValue, "pod.status.containerStatuses[]");
        const state = requireRecord(container.state, "pod.status.containerStatuses[].state");
        return container.name === "opendb-node" && isRecord(state.running);
      });
    const leaderReady = conditions.some((conditionValue) => {
      const condition = requireRecord(conditionValue, "pod.status.conditions[]");
      return condition.type === "Ready" && condition.status === "True";
    });

    if (nodeRunning) {
      runningNames.push(name);
    }
    if (leaderReady) {
      leaderReadyNames.push(name);
    }
  }

  return {
    leaderReadyNames,
    runningCount: runningNames.length,
    runningNames
  };
}

export function clusterStatusIsReady(value: unknown, expectedReplicas: number): boolean {
  if (!isRecord(value) || !isRecord(value.status)) {
    return false;
  }
  const status = value.status;
  return (
    status.phase === "Ready" &&
    typeof status.readyReplicas === "number" &&
    status.readyReplicas === expectedReplicas &&
    typeof status.leaderPod === "string" &&
    status.leaderPod.trim().length > 0
  );
}

async function main(): Promise<void> {
  const options = parseArgs(process.argv.slice(2));
  const plan = buildK3sSmokePlan(options);

  if (options.printPlan) {
    printPlan(plan);
    return;
  }

  await runK3sSmoke(options);
}

async function runK3sSmoke(options: SmokeOptions): Promise<void> {
  await ensureSafeKubeContext(options);
  await ensureNamespace(options);
  const crdYaml = await captureCommand("cargo", ["run", "-p", "opendb-operator", "--", "print-crd"], {
    timeoutMs: options.timeoutMs
  });
  await run(options.kubectl, ["apply", "-f", "-"], { input: crdYaml.stdout, timeoutMs: options.timeoutMs });
  await run(
    options.kubectl,
    ["wait", "--for=condition=Established", "crd/opendbclusters.db.opendb.dev", "--timeout=120s"],
    { timeoutMs: options.timeoutMs }
  );
  await applyPgwireSecrets(options);
  // Prerequisite this smoke does not satisfy: the base mounts the
  // opendb-peer-tls Secret unconditionally (per-ordinal schema, required
  // even with peer TLS off), and the smoke provisions only the namespace
  // and its pgwire Secrets above. A fresh namespace must have that Secret
  // seeded before any pod starts. A supported rerun requires the new
  // base already in place: this apply runs before any pod deletion, so
  // on an existing 1Gi StatefulSet Kubernetes rejects the immutable
  // 10Gi template change (Q4-A) and the smoke stops here — migrate
  // separately or start fresh, and retain the legacy pair until the
  // old template is retired.
  await run(options.kubectl, ["apply", "-f", "deploy/k8s/base/"], { timeoutMs: options.timeoutMs });
  // The init container stages the verifier once per pod start and the node
  // loads it once, before binding: pods from an earlier run would keep the
  // previous run's verifier while this run's clients present the new
  // password. The StatefulSet updateStrategy is OnDelete, so neither
  // `rollout restart` (which deletes no pod) nor `rollout status` applies:
  // deleting the pods is this smoke's planned recreation step, and the
  // StatefulSet recreates each one staging the Secrets this run just
  // applied, so a second smoke run works. `--ignore-not-found` makes the
  // delete a no-op on a fresh run before any pod exists. This is the only
  // pod deletion in the default flow; the leader delete in restart
  // recovery stays opt-in. The pod and cluster-status polls below confirm
  // the recreated pods are running and Ready.
  await run(
    options.kubectl,
    ["delete", "pods", "-n", options.namespace, "-l", openDbPodSelector(options.clusterName), "--ignore-not-found"],
    { timeoutMs: options.timeoutMs }
  );
  await run(
    options.kubectl,
    [
      "wait",
      "--for=condition=Available",
      "deployment/opendb-operator",
      "-n",
      options.namespace,
      "--timeout=120s"
    ],
    { timeoutMs: options.timeoutMs }
  );
  await waitForOpenDbPods(options);
  await waitForClusterStatus(options);

  const portForward = startPortForward(options);
  try {
    await waitForPortForwardReady(portForward, options.localPgwirePort, options.timeoutMs);
    await waitForTcp(options.localPgwirePort, options.timeoutMs);
    await run(tsxBin, [pgwireSmokePath], {
      env: pgwireClientEnv(options),
      timeoutMs: options.timeoutMs
    });
  } finally {
    await stopPortForward(portForward);
  }

  if (options.withRestartRecovery) {
    await runRestartRecovery(options);
  }

  if (options.withRangeSplit) {
    await runRangeSplit(options);
  }

  console.log("k3s smoke passed");
}

async function runRestartRecovery(options: SmokeOptions): Promise<void> {
  const table = `recovery_smoke_${Date.now()}_${process.pid}`;
  const expectedName = "restart-recovery";
  console.log(`restart-recovery: using table ${table}`);

  await withPgwirePortForward(options, async () => {
    const results = await pgwireExec(options, [
      `CREATE TABLE ${table} (id INT PRIMARY KEY, name TEXT)`,
      `INSERT INTO ${table} VALUES (1, '${expectedName}')`
    ]);
    if (results.length !== 2) {
      throw new Error(`pgwire-exec returned ${results.length} results, expected 2`);
    }
  });

  const leaderBefore = await readLeaderPod(options);
  if (leaderBefore === undefined) {
    throw new Error("restart-recovery: no leader pod observed before delete");
  }
  console.log(`restart-recovery: deleting leader pod ${leaderBefore}`);
  await run(options.kubectl, ["delete", "pod", leaderBefore, "-n", options.namespace], {
    timeoutMs: options.timeoutMs
  });

  await waitForRecoveredCondition(options, leaderBefore);

  await poll(
    `restart-recovery SELECT after leader switch from ${leaderBefore}`,
    options.timeoutMs,
    async () => {
      await withPgwirePortForward(options, async () => {
        const results = await pgwireExec(options, [`SELECT * FROM ${table} WHERE id = 1`]);
        const select = results[0];
        if (select === undefined || select.rows.length !== 1) {
          throw new Error(
            `expected 1 row from ${table}, got ${JSON.stringify(results)}`
          );
        }
        const row = select.rows[0];
        if (row === undefined || !row.includes(expectedName)) {
          throw new Error(
            `expected row to contain ${JSON.stringify(expectedName)}, got ${JSON.stringify(row)}`
          );
        }
      });
    }
  );

  console.log("restart-recovery passed");
}

async function runRangeSplit(options: SmokeOptions): Promise<void> {
  console.log("range-split: waiting for RangeCatalogStable=True before split");
  await waitForRangeCatalogCondition(options, (summary) => {
    return summary.active_range_count === 1;
  });

  const leaderPod = await readLeaderPod(options);
  if (leaderPod === undefined) {
    throw new Error("range-split: no leader pod observed");
  }
  console.log(`range-split: posting split to ${leaderPod}`);

  const table = `range_split_smoke_${Date.now()}_${process.pid}`;
  await withPgwirePortForward(options, async () => {
    await pgwireExec(options, [
      `CREATE TABLE ${table} (id INT PRIMARY KEY, name TEXT)`,
      `INSERT INTO ${table} VALUES (1, 'pre-split')`
    ]);
  });

  const splitResponse = await postAdminToLeader(options, leaderPod, "/admin/ranges/split", {
    sourceRangeId: 1,
    splitKey: `${table}/2`
  });
  const rangeIds = arrayField(splitResponse, "rangeIds");
  if (rangeIds.length !== 2) {
    throw new Error(`expected rangeIds length 2, got ${JSON.stringify(splitResponse)}`);
  }
  const txId = numberField(splitResponse, "txId");
  console.log(`range-split: split committed at txId=${txId} into ranges ${JSON.stringify(rangeIds)}`);

  console.log("range-split: waiting for RangeCatalogStable=True with active_range_count=2");
  await waitForRangeCatalogCondition(options, (summary) => {
    return summary.active_range_count === 2 && summary.last_split_tx_id !== null;
  });

  await withPgwirePortForward(options, async () => {
    const inserts = await pgwireExec(options, [
      `INSERT INTO ${table} VALUES (2, 'post-split-left')`,
      `INSERT INTO ${table} VALUES (9, 'post-split-right')`,
      `SELECT * FROM ${table}`
    ]);
    if (inserts.length !== 3) {
      throw new Error(`range-split: pgwire-exec returned ${inserts.length} results, expected 3`);
    }
    const select = inserts[2];
    if (select === undefined || select.rows.length !== 3) {
      throw new Error(`range-split: expected 3 rows after split, got ${JSON.stringify(select?.rows)}`);
    }
  });

  console.log("range-split passed");
}

type RangeCatalogSummary = {
  reporting_replicas: number;
  active_range_count: number | null;
  last_split_tx_id: number | null;
  last_merge_tx_id: number | null;
};

async function waitForRangeCatalogCondition(
  options: SmokeOptions,
  predicate: (summary: RangeCatalogSummary) => boolean
): Promise<void> {
  await poll("RangeCatalogStable summary", options.timeoutMs, async () => {
    const output = await captureCommand(
      options.kubectl,
      ["get", "opendbcluster", options.clusterName, "-n", options.namespace, "-o", "json"],
      { timeoutMs: options.timeoutMs }
    );
    const value = JSON.parse(output.stdout) as unknown;
    if (!isRecord(value) || !isRecord(value.status)) {
      throw new Error("opendbcluster missing status");
    }
    const conditions = optionalArray(value.status.conditions);
    const stable = conditions.find((c) => isRecord(c) && c.type === "RangeCatalogStable");
    if (!isRecord(stable) || stable.status !== "True") {
      throw new Error(`RangeCatalogStable not True yet: ${JSON.stringify(stable)}`);
    }
    const recovery = value.status.recovery;
    if (!isRecord(recovery) || !isRecord(recovery.rangeCatalog)) {
      throw new Error("recovery.rangeCatalog missing");
    }
    const summary: RangeCatalogSummary = {
      reporting_replicas:
        typeof recovery.rangeCatalog.reportingReplicas === "number"
          ? recovery.rangeCatalog.reportingReplicas
          : 0,
      active_range_count:
        typeof recovery.rangeCatalog.activeRangeCount === "number"
          ? recovery.rangeCatalog.activeRangeCount
          : null,
      last_split_tx_id:
        typeof recovery.rangeCatalog.lastSplitTxId === "number"
          ? recovery.rangeCatalog.lastSplitTxId
          : null,
      last_merge_tx_id:
        typeof recovery.rangeCatalog.lastMergeTxId === "number"
          ? recovery.rangeCatalog.lastMergeTxId
          : null
    };
    if (!predicate(summary)) {
      throw new Error(`RangeCatalogStable summary did not match predicate yet: ${JSON.stringify(summary)}`);
    }
  });
}

async function postAdminToLeader(
  options: SmokeOptions,
  leaderPod: string,
  path: string,
  body: unknown
): Promise<unknown> {
  const child = spawn(
    options.kubectl,
    ["port-forward", `pod/${leaderPod}`, `${options.localAdminPort}:7300`, "-n", options.namespace],
    { cwd: repoRoot, env: process.env, stdio: ["ignore", "pipe", "pipe"] }
  );
  try {
    await waitForPortForwardReady(child, options.localAdminPort, options.timeoutMs);
    const payload = JSON.stringify(body);
    const result = await captureCommand(
      "curl",
      [
        "-sS",
        "-X",
        "POST",
        "-H",
        "content-type: application/json",
        "-d",
        payload,
        "-w",
        "\\n%{http_code}",
        `http://127.0.0.1:${options.localAdminPort}${path}`
      ],
      { timeoutMs: options.timeoutMs }
    );
    const trimmed = result.stdout.trimEnd();
    const lastNewline = trimmed.lastIndexOf("\n");
    const statusText = lastNewline >= 0 ? trimmed.slice(lastNewline + 1) : trimmed;
    const bodyText = lastNewline >= 0 ? trimmed.slice(0, lastNewline) : "";
    const status = Number.parseInt(statusText, 10);
    if (status !== 202) {
      throw new Error(`admin POST ${path} returned ${status}: ${bodyText}`);
    }
    return JSON.parse(bodyText) as unknown;
  } finally {
    await stopPortForward(child);
  }
}

function arrayField(value: unknown, key: string): unknown[] {
  if (!isRecord(value)) {
    throw new Error(`expected object, got ${typeof value}`);
  }
  const inner = value[key];
  if (!Array.isArray(inner)) {
    throw new Error(`expected array at .${key}`);
  }
  return inner;
}

function numberField(value: unknown, key: string): number {
  if (!isRecord(value)) {
    throw new Error(`expected object, got ${typeof value}`);
  }
  const inner = value[key];
  if (typeof inner !== "number") {
    throw new Error(`expected number at .${key}`);
  }
  return inner;
}

async function withPgwirePortForward(
  options: SmokeOptions,
  body: () => Promise<void>
): Promise<void> {
  const portForward = startPortForward(options);
  try {
    await waitForPortForwardReady(portForward, options.localPgwirePort, options.timeoutMs);
    await waitForTcp(options.localPgwirePort, options.timeoutMs);
    await body();
  } finally {
    await stopPortForward(portForward);
  }
}

async function pgwireExec(
  options: SmokeOptions,
  sqls: string[]
): Promise<{ sql: string; rows: string[][] }[]> {
  const output = await captureCommand(tsxBin, [pgwireExecPath, ...sqls], {
    env: pgwireClientEnv(options),
    timeoutMs: options.timeoutMs
  });
  const lastLine = output.stdout.trim().split("\n").pop() ?? "";
  return JSON.parse(lastLine);
}

async function readLeaderPod(options: SmokeOptions): Promise<string | undefined> {
  const output = await captureCommand(
    options.kubectl,
    ["get", "opendbcluster", options.clusterName, "-n", options.namespace, "-o", "json"],
    { timeoutMs: options.timeoutMs }
  );
  const cluster = JSON.parse(output.stdout);
  if (!isRecord(cluster) || !isRecord(cluster.status)) {
    return undefined;
  }
  const leader = cluster.status.leaderPod;
  return typeof leader === "string" && leader.trim().length > 0 ? leader.trim() : undefined;
}

async function waitForRecoveredCondition(
  options: SmokeOptions,
  previousLeader: string
): Promise<void> {
  await poll(
    `OpenDbCluster/${options.clusterName} Recovered=True after leader ${previousLeader} delete`,
    options.timeoutMs,
    async () => {
      const output = await captureCommand(
        options.kubectl,
        ["get", "opendbcluster", options.clusterName, "-n", options.namespace, "-o", "json"],
        { timeoutMs: options.timeoutMs }
      );
      const cluster = JSON.parse(output.stdout);
      if (!clusterStatusIsReady(cluster, options.expectedReplicas)) {
        throw new Error(
          `cluster not Ready yet: ${JSON.stringify((cluster as { status?: unknown }).status ?? null)}`
        );
      }
      if (!recoveryConditionIsTrue(cluster)) {
        throw new Error(
          `Recovered condition not True yet: ${JSON.stringify((cluster as { status?: unknown }).status ?? null)}`
        );
      }
      const currentLeader =
        isRecord(cluster) && isRecord(cluster.status) && typeof cluster.status.leaderPod === "string"
          ? cluster.status.leaderPod
          : "";
      if (currentLeader === previousLeader) {
        throw new Error(
          `leader pod has not yet been replaced; still ${previousLeader}`
        );
      }
    }
  );
}

// Provisioned on first use: `--print-plan` documents the steps without writing
// any credential material.
let pgwireRun: PgwireRun | undefined;

function pgwireCredentials(): PgwireRun {
  pgwireRun ??= preparePgwireRun({ label: "k3s-smoke" });
  return pgwireRun;
}

// The node pods read their verifier from a Secret, so the smoke provisions both
// Secrets from this run's own material: the document the node loads, and the
// login its clients authenticate with. `--from-file` keeps the password off the
// kubectl command line, and both kubectl calls carry a fixed credential label,
// so a failure reports the step and the exit code instead of the rendered
// Secret or the patch this run submitted.
async function applyPgwireSecrets(options: SmokeOptions): Promise<void> {
  const credentials = pgwireCredentials();
  const secrets = [
    {
      args: [
        "create",
        "secret",
        "generic",
        PGWIRE_VERIFIER_SECRET.name,
        `--from-file=${PGWIRE_VERIFIER_SECRET.key}=${credentials.verifierFile}`
      ],
      name: PGWIRE_VERIFIER_SECRET.name
    },
    {
      args: [
        "create",
        "secret",
        "generic",
        PGWIRE_CLIENT_SECRET.name,
        `--from-literal=${PGWIRE_CLIENT_SECRET.userKey}=${credentials.user}`,
        `--from-file=${PGWIRE_CLIENT_SECRET.passwordKey}=${credentials.passwordFile}`
      ],
      name: PGWIRE_CLIENT_SECRET.name
    }
  ];

  for (const secret of secrets) {
    const yaml = await captureCommand(
      options.kubectl,
      [...secret.args, "-n", options.namespace, "--dry-run=client", "-o", "yaml"],
      {
        credentialLabel: `k3s smoke: render Secret ${secret.name}`,
        timeoutMs: options.timeoutMs
      }
    );
    await run(options.kubectl, ["apply", "-f", "-"], {
      credentialLabel: `k3s smoke: apply Secret ${secret.name}`,
      input: yaml.stdout,
      timeoutMs: options.timeoutMs
    });
    console.log(`pgwire: applied Secret ${secret.name}`);
  }
}

// The pgwire clients read the same login from the environment they are spawned
// with, which never puts the password on a command line.
function pgwireClientEnv(options: SmokeOptions): NodeJS.ProcessEnv {
  return pgwireCredentials().childEnv({
    ...process.env,
    OPENDB_PGWIRE_HOST: "127.0.0.1",
    OPENDB_PGWIRE_PORT: String(options.localPgwirePort)
  });
}

async function ensureNamespace(options: SmokeOptions): Promise<void> {
  const manifest = [
    "apiVersion: v1",
    "kind: Namespace",
    "metadata:",
    `  name: ${options.namespace}`,
    ""
  ].join("\n");

  await run(options.kubectl, ["apply", "-f", "-"], { input: manifest, timeoutMs: options.timeoutMs });
}

async function waitForOpenDbPods(options: SmokeOptions): Promise<void> {
  await poll(`OpenDB node processes running in namespace ${options.namespace}`, options.timeoutMs, async () => {
    const output = await captureCommand(
      options.kubectl,
      [
        "get",
        "pods",
        "-n",
        options.namespace,
        "-l",
        openDbPodSelector(options.clusterName),
        "-o",
        "json"
      ],
      { timeoutMs: options.timeoutMs }
    );
    const summary = summarizeOpenDbPods(JSON.parse(output.stdout));
    if (summary.runningCount < options.expectedReplicas) {
      throw new Error(
        `expected ${options.expectedReplicas} running OpenDB pods, got ${summary.runningCount}: ${summary.runningNames.join(",")}`
      );
    }
    if (summary.leaderReadyNames.length !== 1) {
      throw new Error(`expected exactly one leader-ready pod, got ${summary.leaderReadyNames.join(",")}`);
    }
  });
}

async function waitForClusterStatus(options: SmokeOptions): Promise<void> {
  await poll(`OpenDbCluster/${options.clusterName} Ready status`, options.timeoutMs, async () => {
    const output = await captureCommand(
      options.kubectl,
      ["get", "opendbcluster", options.clusterName, "-n", options.namespace, "-o", "json"],
      { timeoutMs: options.timeoutMs }
    );
    const cluster = JSON.parse(output.stdout);
    if (!clusterStatusIsReady(cluster, options.expectedReplicas)) {
      throw new Error(`OpenDbCluster is not Ready: ${JSON.stringify(cluster.status ?? null)}`);
    }
  });
}

function startPortForward(options: SmokeOptions): PortForwardProcess {
  return spawn(
    options.kubectl,
    ["port-forward", "service/opendb-pgwire", `${options.localPgwirePort}:5432`, "-n", options.namespace],
    { cwd: repoRoot, env: process.env, stdio: ["ignore", "pipe", "pipe"] }
  );
}

async function stopPortForward(child: PortForwardProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  child.kill("SIGTERM");
  await new Promise<void>((resolve) => {
    const timeout = setTimeout(() => {
      child.kill("SIGKILL");
      resolve();
    }, 2_000);
    child.once("exit", () => {
      clearTimeout(timeout);
      resolve();
    });
  });
}

async function waitForPortForwardReady(child: PortForwardProcess, port: number, timeoutMs: number): Promise<void> {
  let output = "";

  await new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => {
      cleanup();
      reject(new Error(`timed out waiting for kubectl port-forward to expose local port ${port}\n${output}`));
    }, timeoutMs);
    const cleanup = () => {
      clearTimeout(timeout);
      child.stdout.off("data", onData);
      child.stderr.off("data", onData);
      child.off("exit", onExit);
      child.off("error", onError);
    };
    const onData = (chunk: Buffer | string) => {
      output = appendCapturedOutput(output, chunk.toString());
      if (portForwardOutputShowsReady(output, port)) {
        cleanup();
        resolve();
      }
    };
    const onExit = (code: number | null, signal: NodeJS.Signals | null) => {
      cleanup();
      reject(
        new Error(
          `kubectl port-forward exited before exposing local port ${port}: code=${String(code)} signal=${String(signal)}\n${output}`
        )
      );
    };
    const onError = (error: Error) => {
      cleanup();
      reject(error);
    };

    child.stdout.on("data", onData);
    child.stderr.on("data", onData);
    child.once("exit", onExit);
    child.once("error", onError);
  });
}

export function portForwardOutputShowsReady(output: string, port: number): boolean {
  const escapedPort = String(port).replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
  const forwardingPattern = new RegExp(`Forwarding from (?:127\\.0\\.0\\.1|localhost|\\[::1\\]):${escapedPort} ->`, "u");
  return forwardingPattern.test(output);
}

async function waitForTcp(port: number, timeoutMs: number): Promise<void> {
  await poll(`local pgwire port ${port}`, timeoutMs, async () => {
    await new Promise<void>((resolve, reject) => {
      const socket = net.createConnection({ host: "127.0.0.1", port });
      const cleanup = () => {
        socket.off("connect", onConnect);
        socket.off("error", onError);
        socket.off("timeout", onTimeout);
      };
      const onConnect = () => {
        cleanup();
        socket.end();
        resolve();
      };
      const onError = (error: Error) => {
        cleanup();
        reject(error);
      };
      const onTimeout = () => {
        cleanup();
        socket.destroy();
        reject(new Error(`tcp connection timed out on port ${port}`));
      };
      socket.setTimeout(500);
      socket.once("connect", onConnect);
      socket.once("error", onError);
      socket.once("timeout", onTimeout);
    });
  });
}

async function poll(name: string, timeoutMs: number, probe: () => Promise<void>): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown;
  while (Date.now() < deadline) {
    try {
      await probe();
      return;
    } catch (error) {
      lastError = error;
      await delay(pollIntervalMs);
    }
  }
  throw new Error(`timed out waiting for ${name}: ${formatUnknownError(lastError)}`);
}

export async function captureCommand(
  command: string,
  args: string[],
  options: ExecOptions = {}
): Promise<{ stdout: string; stderr: string }> {
  if (options.input !== undefined) {
    return await captureWithStdin(command, args, options);
  }

  try {
    return await execFileAsync(command, args, {
      cwd: repoRoot,
      encoding: "utf8",
      env: options.env ?? process.env,
      maxBuffer: 20 * 1024 * 1024,
      timeout: options.timeoutMs ?? defaultTimeoutMs
    });
  } catch (error) {
    if (options.credentialLabel !== undefined) {
      throw credentialCommandFailure(
        options.credentialLabel,
        (error as { code?: unknown }).code
      );
    }
    throw new Error(`${commandText({ command, args })} failed\n${formatExecError(error)}`);
  }
}

/// The tail every withheld-diagnostic failure ends with.
const CREDENTIALS_WITHHELD = "output withheld to keep the Secret material out of the log";

/**
 * The failure of one credential-bearing subprocess: the fixed step label and the
 * exit code, and nothing the child wrote. A rejected Secret update can return
 * the patch it was given on stderr, and a rendered Secret arrives on stdout, so
 * neither stream — nor the command line that named the credential files — is
 * reported.
 */
export function credentialCommandFailure(label: string, code: unknown): Error {
  const exit = typeof code === "number" ? ` (exit code ${code})` : "";
  return new Error(`${label} failed${exit}; ${CREDENTIALS_WITHHELD}`);
}

async function run(command: string, args: string[], options: ExecOptions = {}): Promise<void> {
  await captureCommand(command, args, options);
}

function captureWithStdin(
  command: string,
  args: string[],
  options: ExecOptions
): Promise<{ stdout: string; stderr: string }> {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, {
      cwd: repoRoot,
      env: options.env ?? process.env,
      stdio: ["pipe", "pipe", "pipe"]
    });
    const label = options.credentialLabel;
    let stdout = "";
    let stderr = "";
    let finished = false;
    const timeout = setTimeout(() => {
      if (finished) {
        return;
      }
      finished = true;
      child.kill("SIGKILL");
      reject(
        label === undefined
          ? new Error(
              `${commandText({ command, args })} timed out after ${options.timeoutMs ?? defaultTimeoutMs}ms`
            )
          : new Error(`${label} timed out after ${options.timeoutMs ?? defaultTimeoutMs}ms; ${CREDENTIALS_WITHHELD}`)
      );
    }, options.timeoutMs ?? defaultTimeoutMs);
    const finish = (result: () => void) => {
      if (finished) {
        return;
      }
      finished = true;
      clearTimeout(timeout);
      result();
    };

    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => {
      stdout = appendCapturedOutput(stdout, chunk);
    });
    child.stderr.on("data", (chunk: string) => {
      stderr = appendCapturedOutput(stderr, chunk);
    });
    child.once("error", (error) => {
      finish(() =>
        reject(
          label === undefined
            ? error
            : credentialCommandFailure(label, (error as { code?: unknown }).code)
        )
      );
    });
    child.once("close", (code, signal) => {
      if (code === 0) {
        finish(() => resolve({ stdout, stderr }));
        return;
      }
      if (label !== undefined) {
        finish(() => reject(credentialCommandFailure(label, code)));
        return;
      }
      finish(() =>
        reject(
          new Error(
            `${commandText({ command, args })} failed\n${[
              `exit code: ${String(code)}`,
              `signal: ${String(signal)}`,
              section("stdout", stdout),
              section("stderr", stderr)
            ]
              .filter(Boolean)
              .join("\n")}`
          )
        )
      );
    });
    child.stdin.write(options.input);
    child.stdin.end();
  });
}

export function parseSmokeOptions(args: string[]): SmokeOptions {
  const options: SmokeOptions = {
    allowNonLocalContext: process.env.OPENDB_K3S_ALLOW_NONLOCAL_CONTEXT === "1",
    clusterName: defaultClusterName,
    expectedReplicas: defaultExpectedReplicas,
    kubectl: envString("KUBECTL", "kubectl"),
    localPgwirePort: envNumber("OPENDB_LOCAL_PGWIRE_PORT", 15432),
    localAdminPort: envNumber("OPENDB_LOCAL_ADMIN_PORT", 17300),
    namespace: defaultNamespace,
    printPlan: false,
    timeoutMs: envNumber("OPENDB_K3S_SMOKE_TIMEOUT_MS", defaultTimeoutMs),
    withRestartRecovery: process.env.OPENDB_K3S_WITH_RESTART_RECOVERY === "1",
    withRangeSplit: process.env.OPENDB_K3S_WITH_RANGE_SPLIT === "1"
  };
  rejectStaticManifestEnvOverride("OPENDB_CLUSTER_NAME", defaultClusterName);
  rejectStaticManifestEnvOverride("OPENDB_NAMESPACE", defaultNamespace);
  rejectStaticManifestEnvOverride("OPENDB_EXPECTED_REPLICAS", String(defaultExpectedReplicas));

  for (let index = 0; index < args.length; index += 1) {
    const arg = args[index];
    switch (arg) {
      case "--allow-nonlocal-context":
        options.allowNonLocalContext = true;
        break;
      case "--cluster-name":
        throw new Error("cluster-name override is not supported while deploy/k8s/base manifests are static");
      case "--expected-replicas":
        throw new Error("expected-replicas override is not supported while deploy/k8s/base manifests are static");
      case "--kubectl":
        options.kubectl = requireArgValue(args, ++index, arg);
        break;
      case "--local-pgwire-port":
        options.localPgwirePort = parsePositiveInt(requireArgValue(args, ++index, arg), arg);
        break;
      case "--namespace":
        throw new Error("namespace override is not supported while deploy/k8s/base manifests are static");
      case "--print-plan":
        options.printPlan = true;
        break;
      case "--timeout-ms":
        options.timeoutMs = parsePositiveInt(requireArgValue(args, ++index, arg), arg);
        break;
      case "--with-restart-recovery":
        options.withRestartRecovery = true;
        break;
      case "--with-range-split":
        options.withRangeSplit = true;
        break;
      default:
        throw new Error(`unknown argument: ${arg}`);
    }
  }

  return options;
}

function rejectStaticManifestEnvOverride(name: string, expectedValue: string): void {
  const value = process.env[name];
  if (value !== undefined && value !== expectedValue) {
    throw new Error(`${name} override is not supported while deploy/k8s/base manifests are static`);
  }
}

function parseArgs(args: string[]): SmokeOptions {
  return parseSmokeOptions(args);
}

async function ensureSafeKubeContext(options: SmokeOptions): Promise<void> {
  const output = await captureCommand(options.kubectl, ["config", "current-context"], {
    timeoutMs: options.timeoutMs
  });
  const context = output.stdout.trim();
  if (!kubeContextIsAllowed(context, options.allowNonLocalContext)) {
    throw new Error(
      [
        `refusing to run k3s smoke against kube context ${JSON.stringify(context)}.`,
        "Use a local k3s/k3d/kind/minikube/docker-desktop/rancher-desktop context,",
        "or set OPENDB_K3S_ALLOW_NONLOCAL_CONTEXT=1 / pass --allow-nonlocal-context explicitly."
      ].join(" ")
    );
  }
}

export function kubeContextIsAllowed(context: string, allowNonLocalContext: boolean): boolean {
  if (allowNonLocalContext) {
    return true;
  }
  const normalized = context.toLowerCase();
  if (["k3s", "minikube", "docker-desktop", "rancher-desktop"].includes(normalized)) {
    return true;
  }
  return normalized === "k3d" || normalized === "kind" || normalized.startsWith("k3d-") || normalized.startsWith("kind-");
}

function printPlan(plan: K3sSmokePlanStep[]): void {
  for (const [index, step] of plan.entries()) {
    const command = step.command === undefined ? "" : `: ${commandText(step.command)}`;
    console.log(`${index + 1}. ${step.description}${command}`);
  }
}

function openDbPodSelector(clusterName: string): string {
  return `app.kubernetes.io/name=opendb,app.kubernetes.io/instance=${clusterName}`;
}

function envString(name: string, fallback: string): string {
  return process.env[name] ?? fallback;
}

function envNumber(name: string, fallback: number): number {
  const value = process.env[name];
  return value === undefined ? fallback : parsePositiveInt(value, name);
}

function parsePositiveInt(value: string, context: string): number {
  const parsed = Number.parseInt(value, 10);
  if (!Number.isInteger(parsed) || parsed <= 0) {
    throw new Error(`${context} must be a positive integer, got ${JSON.stringify(value)}`);
  }
  return parsed;
}

function requireArgValue(args: string[], index: number, option: string): string {
  const value = args[index];
  if (value === undefined) {
    throw new Error(`${option} requires a value`);
  }
  return value;
}

function requireRecord(value: unknown, context: string): Record<string, unknown> {
  if (!isRecord(value)) {
    throw new Error(`${context} must be an object`);
  }
  return value;
}

function requireArray(value: unknown, context: string): unknown[] {
  if (!Array.isArray(value)) {
    throw new Error(`${context} must be an array`);
  }
  return value;
}

function optionalArray(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function requireString(value: unknown, context: string): string {
  if (typeof value !== "string" || value.length === 0) {
    throw new Error(`${context} must be a non-empty string`);
  }
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

function formatExecError(error: unknown): string {
  const execError = error as {
    code?: unknown;
    message?: string;
    signal?: unknown;
    stderr?: unknown;
    stdout?: unknown;
  };

  return [
    execError.message ?? String(error),
    execError.code !== undefined ? `exit code: ${String(execError.code)}` : "",
    execError.signal !== undefined ? `signal: ${String(execError.signal)}` : "",
    section("stdout", outputText(execError.stdout)),
    section("stderr", outputText(execError.stderr))
  ]
    .filter(Boolean)
    .join("\n");
}

function formatUnknownError(error: unknown): string {
  return error instanceof Error ? error.stack ?? error.message : String(error);
}

function outputText(value: unknown): string {
  if (typeof value === "string") {
    return value;
  }
  if (Buffer.isBuffer(value)) {
    return value.toString("utf8");
  }
  return "";
}

function appendCapturedOutput(current: string, chunk: string): string {
  return (current + chunk).slice(-maxCapturedOutputLength);
}

function section(name: string, value: string): string {
  return value.length > 0 ? `${name}:\n${value}` : "";
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error) => {
    console.error(formatUnknownError(error));
    process.exit(1);
  });
}
