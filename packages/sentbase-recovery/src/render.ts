import type { RecoveryConfig, SourceConfig } from "./config.js";
import { PROFILES } from "./config.js";

/**
 * `config render` of design §3.1, §2 and §8: the tenant applies these, the tool applies nothing. The
 * rendered text is derived only from the configuration, so a diff of the output is a reviewable change.
 */

export const SA_NAME = "sentbase-recovery";
export const RUNNER_NAME = "sentbase-recovery";

/**
 * Design §3.1: idempotent, never overwrites a different file of the same name, fails when the spool is
 * missing, and makes the copy durable before returning 0 so PostgreSQL may recycle the segment.
 */
export function archiveCommand(spool: string): string {
  return [
    `d=${spool}`,
    '[ -d "$d" ] || exit 1',
    'if [ -f "$d/%f" ]; then cmp -s "%p" "$d/%f"',
    'else cp "%p" "$d/.%f.tmp" && sync "$d/.%f.tmp" && mv "$d/.%f.tmp" "$d/%f" && sync "$d"; fi',
  ].join("; ");
}

export function postgresqlConf(spool: string): string {
  return [
    "# rendered by sentbase-recovery; applied by the tenant, one restart at activation",
    "wal_level = replica",
    "archive_mode = on",
    "archive_timeout = 300",
    `archive_command = '${archiveCommand(spool)}'`,
    "",
  ].join("\n");
}

interface Rule {
  apiGroups: string[];
  resources: string[];
  verbs: string[];
  resourceNames?: string[];
}

interface Namespaced {
  apiVersion: string;
  kind: string;
  metadata: { name: string; namespace: string; labels: Record<string, string> };
}

export interface RoleDocument extends Namespaced {
  rules: Rule[];
}

function namespaceOf(source: SourceConfig): string {
  if (!source.namespace) throw new Error("a kubectl source needs a namespace to render RBAC");
  if (!source.pod) throw new Error("a kubectl source needs a pod name to render RBAC");
  return source.namespace;
}

function labels(config: Pick<RecoveryConfig, "tenant" | "cluster">): Record<string, string> {
  return { "app.kubernetes.io/name": RUNNER_NAME, tenant: config.tenant, cluster: config.cluster };
}

/**
 * `pods/exec` into the database container is equivalent to database superuser and to full access to
 * its files, so both verbs are restricted to the one pod.
 */
export function renderRole(source: SourceConfig): RoleDocument {
  const namespace = namespaceOf(source);
  const pod = source.pod!;
  return {
    apiVersion: "rbac.authorization.k8s.io/v1",
    kind: "Role",
    metadata: { name: `${namespace}-${RUNNER_NAME}`, namespace, labels: { "app.kubernetes.io/name": RUNNER_NAME } },
    rules: [
      { apiGroups: [""], resources: ["pods"], verbs: ["get"], resourceNames: [pod] },
      { apiGroups: [""], resources: ["pods/exec"], verbs: ["create"], resourceNames: [pod] },
    ],
  };
}

export function renderRoleBinding(source: SourceConfig): Namespaced & {
  subjects: { kind: string; name: string; namespace: string }[];
  roleRef: { apiGroup: string; kind: string; name: string };
} {
  const namespace = namespaceOf(source);
  return {
    apiVersion: "rbac.authorization.k8s.io/v1",
    kind: "RoleBinding",
    metadata: { name: `${namespace}-${RUNNER_NAME}`, namespace, labels: { "app.kubernetes.io/name": RUNNER_NAME } },
    subjects: [{ kind: "ServiceAccount", name: SA_NAME, namespace }],
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "Role", name: `${namespace}-${RUNNER_NAME}` },
  };
}

export function renderServiceAccount(config: RecoveryConfig): Namespaced {
  const namespace = namespaceOf(config.source);
  return {
    apiVersion: "v1",
    kind: "ServiceAccount",
    metadata: { name: SA_NAME, namespace, labels: labels(config) },
  };
}

interface Container {
  name: string;
  image: string;
  args: string[];
  env: { name: string; valueFrom?: unknown; value?: string }[];
}

export interface DeploymentDocument extends Namespaced {
  spec: {
    replicas: number;
    strategy: { type: string };
    template: {
      metadata: { labels: Record<string, string> };
      spec: {
        serviceAccountName: string;
        automountServiceAccountToken: boolean;
        containers: Container[];
        restartPolicy: string;
      };
    };
  };
}

const TENANT_IMAGE = "<tenant runner image: Node >= 22.15.0 with s5cmd and kubectl>";

function credentialEnv(config: RecoveryConfig): Container["env"] {
  const env: Container["env"] = [];
  for (const target of config.targets) {
    for (const role of ["writer", "reader", "pruner"] as const) {
      const names = target.credentialsEnv[role];
      env.push({ name: names.accessKey, valueFrom: { secretKeyRef: { name: `${target.name}-${role}` } } });
      env.push({ name: names.secretKey, valueFrom: { secretKeyRef: { name: `${target.name}-${role}` } } });
    }
  }
  return env;
}

/** One runner pod, `Recreate` so two runners never overlap the advisory lock across a rollout. */
export function renderDeployment(config: RecoveryConfig): DeploymentDocument {
  const namespace = namespaceOf(config.source);
  return {
    apiVersion: "apps/v1",
    kind: "Deployment",
    metadata: { name: RUNNER_NAME, namespace, labels: labels(config) },
    spec: {
      replicas: 1,
      strategy: { type: "Recreate" },
      template: {
        metadata: { labels: { "app.kubernetes.io/name": RUNNER_NAME, tenant: config.tenant } },
        spec: {
          serviceAccountName: SA_NAME,
          automountServiceAccountToken: true,
          restartPolicy: "Always",
          containers: [
            {
              name: RUNNER_NAME,
              image: TENANT_IMAGE,
              args: ["archive", "run", "--config", "/etc/sentbase-recovery/config.json"],
              env: credentialEnv(config),
            },
          ],
        },
      },
    },
  };
}

export interface CronJobDocument extends Namespaced {
  spec: {
    schedule: string;
    concurrencyPolicy: string;
    jobTemplate: { spec: { template: { spec: { serviceAccountName: string; containers: Container[] } } } };
  };
}

export function renderCronJob(config: RecoveryConfig): CronJobDocument {
  const namespace = namespaceOf(config.source);
  return {
    apiVersion: "batch/v1",
    kind: "CronJob",
    metadata: { name: `${RUNNER_NAME}-base`, namespace, labels: labels(config) },
    spec: {
      schedule: "0 3 * * *",
      concurrencyPolicy: "Forbid",
      jobTemplate: {
        spec: {
          template: {
            spec: {
              serviceAccountName: SA_NAME,
              containers: [
                {
                  name: `${RUNNER_NAME}-base`,
                  image: TENANT_IMAGE,
                  args: ["backup", "run", "--config", "/etc/sentbase-recovery/config.json"],
                  env: credentialEnv(config),
                },
              ],
            },
          },
        },
      },
    },
  };
}

function yaml(value: unknown, indent = 0): string[] {
  const pad = "  ".repeat(indent);
  if (value === null || value === undefined) return [`${pad}null`];
  if (typeof value === "string") return [`${pad}${value === "" ? '""' : value}`];
  if (typeof value !== "object") return [`${pad}${String(value)}`];
  if (Array.isArray(value)) {
    if (value.length === 0) return [`${pad}[]`];
    return value.flatMap((item) => {
      if (typeof item === "object" && item !== null) return [`${pad}-`, ...yaml(item, indent + 1)];
      if (typeof item === "string") return [`${pad}- ${item === "" ? '""' : item}`];
      return [`${pad}- ${String(item)}`];
    });
  }
  const entries = Object.entries(value as Record<string, unknown>);
  if (entries.length === 0) return [`${pad}{}`];
  return entries.flatMap(([key, child]) => {
    const rendered = yaml(child, indent + 1);
    const scalar =
      typeof child !== "object" || child === null || (Array.isArray(child) && child.length === 0);
    return scalar ? [`${pad}${key}: ${rendered[0]!.trim()}`] : [`${pad}${key}:`, ...rendered];
  });
}

/**
 * The whole fragment as one text document: settings first, then the four objects. A docker source is the
 * disposable lab, which has no cluster to grant anything in, so only the settings are rendered there.
 */
export function renderAll(config: RecoveryConfig): string {
  const heading = `# sentbase-recovery configuration for ${config.tenant}/${config.cluster} (${config.profile} profile: RPO ${PROFILES[config.profile].rpoMinutes} min)`;
  const settings = postgresqlConf(config.source.spool).trimEnd();
  if (config.source.transport !== "kubectl") {
    return [heading, settings, ""].join("\n");
  }
  return [
    heading,
    settings,
    "",
    yaml(renderServiceAccount(config)).join("\n"),
    "---",
    yaml(renderRole(config.source)).join("\n"),
    "---",
    yaml(renderRoleBinding(config.source)).join("\n"),
    "---",
    yaml(renderDeployment(config)).join("\n"),
    "---",
    yaml(renderCronJob(config)).join("\n"),
    "",
  ].join("\n");
}
