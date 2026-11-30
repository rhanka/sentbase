import { dnsLabel } from "../contracts/request.js";
import { quantityBytes } from "../contracts/quantities.js";
import { tenantJobRequests, tenantJobLimits } from "../contracts/job-resources.js";
import type { PgCommand } from "./transfer.js";

export { tenantJobRequests, tenantJobLimits };
export const tenantWork = "/work/private";
export const stagedPassfile = "/run/pgpass/pgpass";
const credentials = /postgres(?:ql)?:\/\/|\b(?:PGPASSWORD|PGSSLPASSWORD|POSTGRES_PASSWORD|AWS_SECRET_ACCESS_KEY|AWS_SESSION_TOKEN)\b|\b(?:ssl)?password\s*=|--password(?:\s|=|$)/i;

export interface TenantJob {
  name: string;
  namespace: string;
  image: string;
  secretName: string;
  workSize?: string;
  // Labels applied to the Job and its pod template so scoped egress policies can
  // select move/dump pods without ever matching a whole namespace.
  labels?: Record<string, string>;
  command: readonly [string, ...string[]] | PgCommand;
}
const labelValue = /^([A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?)?$/;
export function renderTenantJob({ name, namespace, image, secretName, command, workSize = "16Gi", labels = {} }: TenantJob) {
  const pg = "executable" in command ? command : undefined;
  const argv = "executable" in command ? [command.executable, ...command.argv] : command;
  if (
    ![name, namespace, secretName].every((n) => dnsLabel.test(n)) ||
    !/^[^\s@]+@sha256:[a-f0-9]{64}$/.test(image) ||
    !argv[0]
  )
    throw new Error("Expected a named tenant job, one credential and a digest-pinned executable image");
  if (quantityBytes(workSize) <= 0) throw new Error("Expected a positive work volume size");
  if (
    Object.entries(labels).some(
      ([k, v]) =>
        !/^[a-zA-Z0-9](?:[-_.a-zA-Z0-9]{0,61}[a-zA-Z0-9])?(?:\/[a-zA-Z0-9](?:[-_.a-zA-Z0-9]{0,61}[a-zA-Z0-9])?)?$/.test(k) ||
        typeof v !== "string" ||
        !labelValue.test(v),
    )
  )
    throw new Error("Expected valid job label keys and values");
  if (argv.some(arg => credentials.test(arg)))
    throw new Error("Credential-bearing job argument refused");
  const securityContext = {
    runAsNonRoot: true,
    runAsUser: 65532,
    runAsGroup: 65532,
    allowPrivilegeEscalation: false,
    readOnlyRootFilesystem: true,
    capabilities: { drop: ["ALL"] },
  };
  const work = { name: "work", mountPath: "/work" };
  const pass = { name: "pgpass", mountPath: "/run/pgpass" };
  const base = { image, securityContext, resources: { requests: { ...tenantJobRequests }, limits: { ...tenantJobLimits } } };
  const env = [
    { name: "PGPASSFILE", value: stagedPassfile },
    { name: "TMPDIR", value: tenantWork },
  ];
  for (const key of ["PGHOST", "PGUSER", "PGDATABASE", "PGSSLMODE", "PGCONNECT_TIMEOUT", "LC_ALL"]) {
    const value = pg?.env[key];
    if (value && credentials.test(value)) throw new Error("Credential-bearing job environment refused");
    if (value) env.push({ name: key, value });
  }
  return {
    apiVersion: "batch/v1",
    kind: "Job",
    metadata: { name, namespace, ...(Object.keys(labels).length && { labels: { ...labels } }) },
    spec: {
      backoffLimit: 0,
      template: {
        metadata: { ...(Object.keys(labels).length && { labels: { ...labels } }) },
        spec: {
          restartPolicy: "Never",
          automountServiceAccountToken: false,
          securityContext: {
            runAsNonRoot: true,
            runAsUser: 65532,
            runAsGroup: 65532,
            fsGroup: 65532,
            seccompProfile: { type: "RuntimeDefault" },
          },
          volumes: [
            {
              name: "source",
              secret: { secretName, defaultMode: 0o440, items: [{ key: "pgpass", path: "pgpass" }] },
            },
            { name: "pgpass", emptyDir: { medium: "Memory", sizeLimit: "1Mi" } },
            { name: "work", emptyDir: { sizeLimit: workSize } },
          ],
          initContainers: [
            {
              ...base,
              name: "stage",
              command: [
                "sh",
                "-ec",
                [
                  "umask 077",
                  "trap 'rm -rf /work/private /run/pgpass/pgpass' EXIT",
                  "mkdir -p /work/private",
                  "chmod 0700 /work/private",
                  "chmod g-s /work/private",
                  "cp /source/pgpass /run/pgpass/pgpass",
                  "chmod 0600 /run/pgpass/pgpass",
                  "trap - EXIT",
                ].join("; "),
              ],
              volumeMounts: [work, pass, { name: "source", mountPath: "/source", readOnly: true }],
            },
          ],
          containers: [
            {
              ...base,
              name: "client",
              workingDir: tenantWork,
              env,
              command: [
                "sh",
                "-ec",
                "trap 'rm -rf /work/private /run/pgpass/pgpass' EXIT; trap 'exit 143' TERM; trap 'exit 130' INT; umask 077; \"$@\"",
                "tenant-job",
                ...argv,
              ],
              volumeMounts: [work, pass],
            },
          ],
        },
      },
    },
  };
}

export interface TenantCronJob extends TenantJob {
  task: "checkBackupFreshness" | "dump";
  schedule: string;
}
export function renderTenantCronJob({ schedule, task, ...job }: TenantCronJob) {
  if (!/^(?:[\d*,/-]+\s+){4}[\d*,/-]+$/.test(schedule) || job.name.length > 52 ||
      (task !== "checkBackupFreshness" && task !== "dump"))
    throw new Error("Expected a scheduled tenant dump or freshness check and a five-field cron schedule");
  const { metadata, spec } = renderTenantJob(job);
  return { apiVersion: "batch/v1", kind: "CronJob", metadata: { ...metadata, labels: { ...job.labels, "sentbase.io/task": task } },
    spec: { schedule, timeZone: "Etc/UTC", concurrencyPolicy: "Forbid", jobTemplate: { spec } } };
}
