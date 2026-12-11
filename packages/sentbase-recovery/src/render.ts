import type { RecoveryConfig, SourceConfig } from "./config.js";
import { isRunnerImageReference, PROFILES } from "./config.js";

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
  // The spool is interpolated into `archive_command = '…'`, which PostgreSQL hands to `/bin/sh -c`: it is
  // quoted so a path can never split the assignment or reach the shell as a command.
  return [
    `d="${spool}"`,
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
 * Every rendered object carries the cluster name: two database clusters in one tenant namespace would
 * otherwise overwrite each other's ServiceAccount, Role, RoleBinding, Deployment and CronJob.
 */
function objectName(config: Pick<RecoveryConfig, "cluster">, suffix: string): string {
  return `${RUNNER_NAME}-${config.cluster}${suffix}`;
}

/**
 * `pods/exec` into the database container is equivalent to database superuser and to full access to
 * its files, so both verbs are restricted to the one pod.
 */
export function renderRole(config: RecoveryConfig): RoleDocument {
  const namespace = namespaceOf(config.source);
  const pod = config.source.pod!;
  return {
    apiVersion: "rbac.authorization.k8s.io/v1",
    kind: "Role",
    metadata: { name: objectName(config, ""), namespace, labels: labels(config) },
    rules: [
      { apiGroups: [""], resources: ["pods"], verbs: ["get"], resourceNames: [pod] },
      { apiGroups: [""], resources: ["pods/exec"], verbs: ["create"], resourceNames: [pod] },
    ],
  };
}

export function renderRoleBinding(config: RecoveryConfig): Namespaced & {
  subjects: { kind: string; name: string; namespace: string }[];
  roleRef: { apiGroup: string; kind: string; name: string };
} {
  const namespace = namespaceOf(config.source);
  return {
    apiVersion: "rbac.authorization.k8s.io/v1",
    kind: "RoleBinding",
    metadata: { name: objectName(config, ""), namespace, labels: labels(config) },
    subjects: [{ kind: "ServiceAccount", name: objectName(config, ""), namespace }],
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "Role", name: objectName(config, "") },
  };
}

export function renderServiceAccount(config: RecoveryConfig): Namespaced {
  const namespace = namespaceOf(config.source);
  return {
    apiVersion: "v1",
    kind: "ServiceAccount",
    metadata: { name: objectName(config, ""), namespace, labels: labels(config) },
  };
}

interface VolumeMount {
  name: string;
  mountPath: string;
  readOnly: boolean;
}

interface Volume {
  name: string;
  configMap: { name: string };
}

interface ContainerSecurityContext {
  allowPrivilegeEscalation: boolean;
  readOnlyRootFilesystem: boolean;
  capabilities: { drop: string[] };
}

interface PodSecurityContext {
  runAsNonRoot: boolean;
  seccompProfile: { type: string };
}

interface Container {
  name: string;
  image: string;
  command: string[];
  args: string[];
  env: { name: string; valueFrom?: unknown; value?: string }[];
  volumeMounts: VolumeMount[];
  securityContext: ContainerSecurityContext;
}

const POD_SECURITY_CONTEXT: PodSecurityContext = {
  runAsNonRoot: true,
  seccompProfile: { type: "RuntimeDefault" },
};

const CONTAINER_SECURITY_CONTEXT: ContainerSecurityContext = {
  allowPrivilegeEscalation: false,
  readOnlyRootFilesystem: true,
  capabilities: { drop: ["ALL"] },
};

const CONFIG_MOUNT_PATH = "/etc/sentbase-recovery";

function configVolume(config: RecoveryConfig): Volume[] {
  return [{ name: "config", configMap: { name: objectName(config, "-config") } }];
}

function configVolumeMount(): VolumeMount[] {
  return [{ name: "config", mountPath: CONFIG_MOUNT_PATH, readOnly: true }];
}

export interface DeploymentDocument extends Namespaced {
  spec: {
    replicas: number;
    strategy: { type: string };
    selector: { matchLabels: Record<string, string> };
    template: {
      metadata: { labels: Record<string, string> };
      spec: {
        serviceAccountName: string;
        automountServiceAccountToken: boolean;
        securityContext: PodSecurityContext;
        volumes: Volume[];
        containers: Container[];
        restartPolicy: string;
      };
    };
  };
}

/**
 * The image a rendered runner pod runs: the sentbase recovery runner image named by digest in the
 * configuration. There is no placeholder and no default — a pod rendered without it would run an image whose
 * baked manifest the binding mode read at start-up refuses, so the render itself refuses, with the field and
 * the expected form named.
 */
export function runnerImageFor(config: RecoveryConfig): string {
  const image = config.runnerImage;
  if (image === undefined || !isRunnerImageReference(image)) {
    throw new Error(
      "config render refused: runnerImage must name the sentbase recovery runner image by digest (for example ghcr.io/<owner>/sentbase-recovery-runner@sha256:<64 lowercase hex>), because the rendered pod runs that image and its baked binary manifest; set runnerImage in the configuration",
    );
  }
  return image;
}

/**
 * A runner pod archives and takes base backups, so it gets the writer role only: the reader (read every
 * archive) and pruner (`s3:DeleteObject`) credentials stay out of the cluster, where a compromised pod
 * could use them to exfiltrate history or destroy the backups.
 */
function credentialEnv(config: RecoveryConfig): Container["env"] {
  const env: Container["env"] = [];
  for (const target of config.targets) {
    const names = target.credentialsEnv.writer;
    const secretName = `${config.cluster}-${target.name}-writer`;
    env.push({
      name: names.accessKey,
      valueFrom: { secretKeyRef: { name: secretName, key: "accessKey" } },
    });
    env.push({
      name: names.secretKey,
      valueFrom: { secretKeyRef: { name: secretName, key: "secretKey" } },
    });
    if (names.sessionToken) {
      env.push({
        name: names.sessionToken,
        valueFrom: { secretKeyRef: { name: secretName, key: "sessionToken" } },
      });
    }
  }
  return env;
}

/** One runner pod, `Recreate` so two runners never overlap the advisory lock across a rollout. */
export function renderDeployment(config: RecoveryConfig): DeploymentDocument {
  const image = runnerImageFor(config);
  const namespace = namespaceOf(config.source);
  return {
    apiVersion: "apps/v1",
    kind: "Deployment",
    metadata: { name: objectName(config, ""), namespace, labels: labels(config) },
    spec: {
      replicas: 1,
      strategy: { type: "Recreate" },
      selector: { matchLabels: labels(config) },
      template: {
        metadata: { labels: labels(config) },
        spec: {
          serviceAccountName: objectName(config, ""),
          automountServiceAccountToken: true,
          securityContext: POD_SECURITY_CONTEXT,
          restartPolicy: "Always",
          volumes: configVolume(config),
          containers: [
            {
              name: RUNNER_NAME,
              image,
              command: ["sentbase-recovery"],
              args: ["archive", "run", "--config", `${CONFIG_MOUNT_PATH}/config.json`],
              env: credentialEnv(config),
              volumeMounts: configVolumeMount(),
              securityContext: CONTAINER_SECURITY_CONTEXT,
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
    jobTemplate: {
      spec: {
        template: {
          spec: {
            serviceAccountName: string;
            automountServiceAccountToken: boolean;
            securityContext: PodSecurityContext;
            restartPolicy: string;
            volumes: Volume[];
            containers: Container[];
          };
        };
      };
    };
  };
}

export function renderCronJob(config: RecoveryConfig): CronJobDocument {
  const image = runnerImageFor(config);
  const namespace = namespaceOf(config.source);
  return {
    apiVersion: "batch/v1",
    kind: "CronJob",
    metadata: { name: objectName(config, "-base"), namespace, labels: labels(config) },
    spec: {
      schedule: "0 3 * * *",
      concurrencyPolicy: "Forbid",
      jobTemplate: {
        spec: {
          template: {
            spec: {
              serviceAccountName: objectName(config, ""),
              automountServiceAccountToken: true,
              securityContext: POD_SECURITY_CONTEXT,
              // `batch/v1` refuses `Always`: a job pod has to terminate.
              restartPolicy: "OnFailure",
              volumes: configVolume(config),
              containers: [
                {
                  name: `${RUNNER_NAME}-base`,
                  image,
                  command: ["sentbase-recovery"],
                  args: ["backup", "run", "--config", `${CONFIG_MOUNT_PATH}/config.json`],
                  env: credentialEnv(config),
                  volumeMounts: configVolumeMount(),
                  securityContext: CONTAINER_SECURITY_CONTEXT,
                },
              ],
            },
          },
        },
      },
    },
  };
}

/**
 * A quote-double YAML 1.2 scalar for every string: `JSON.stringify` escapes what YAML would otherwise read
 * as a mapping (`: `), a comment (`#`) or a block indicator, and the digest-pinned image reference alone
 * carries a colon.
 */
function scalar(value: string): string {
  return JSON.stringify(value);
}

function yaml(value: unknown, indent = 0): string[] {
  const pad = "  ".repeat(indent);
  if (value === null || value === undefined) return [`${pad}null`];
  if (typeof value === "string") return [`${pad}${scalar(value)}`];
  if (typeof value !== "object") return [`${pad}${String(value)}`];
  if (Array.isArray(value)) {
    if (value.length === 0) return [`${pad}[]`];
    return value.flatMap((item) => {
      if (typeof item === "object" && item !== null) return [`${pad}-`, ...yaml(item, indent + 1)];
      if (typeof item === "string") return [`${pad}- ${scalar(item)}`];
      return [`${pad}- ${String(item)}`];
    });
  }
  const entries = Object.entries(value as Record<string, unknown>);
  if (entries.length === 0) return [`${pad}{}`];
  return entries.flatMap(([key, child]) => {
    const rendered = yaml(child, indent + 1);
    const scalarChild =
      typeof child !== "object" || child === null || (Array.isArray(child) && child.length === 0);
    return scalarChild ? [`${pad}${key}: ${rendered[0]!.trim()}`] : [`${pad}${key}:`, ...rendered];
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
    yaml(renderRole(config)).join("\n"),
    "---",
    yaml(renderRoleBinding(config)).join("\n"),
    "---",
    yaml(renderDeployment(config)).join("\n"),
    "---",
    yaml(renderCronJob(config)).join("\n"),
    "",
  ].join("\n");
}
