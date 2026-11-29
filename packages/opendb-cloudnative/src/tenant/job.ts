import { dnsLabel } from "../contracts/request.js";
import type { PgCommand } from "./transfer.js";

export const tenantJobRequests = { cpu: "50m", memory: "64Mi" } as const;
export const tenantWork = "/work/private";
export const stagedPassfile = tenantWork + "/pgpass";

export interface TenantJob {
  name: string;
  namespace: string;
  image: string;
  secretName: string;
  command: readonly [string, ...string[]] | PgCommand;
}
export function renderTenantJob({ name, namespace, image, secretName, command }: TenantJob) {
  const pg = "executable" in command ? command : undefined;
  const argv = "executable" in command ? [command.executable, ...command.argv] : command;
  if (
    ![name, namespace, secretName].every((n) => dnsLabel.test(n)) ||
    !/^[^\s@]+@sha256:[a-f0-9]{64}$/.test(image) ||
    !argv[0]
  )
    throw new Error("Expected a named tenant job, one credential and a digest-pinned executable image");
  const securityContext = {
    runAsNonRoot: true,
    runAsUser: 65532,
    runAsGroup: 65532,
    allowPrivilegeEscalation: false,
    readOnlyRootFilesystem: true,
    capabilities: { drop: ["ALL"] },
  };
  const work = { name: "work", mountPath: "/work" };
  const base = { image, securityContext, resources: { requests: { ...tenantJobRequests } } };
  const env = [
    { name: "PGPASSFILE", value: stagedPassfile },
    { name: "TMPDIR", value: tenantWork },
  ];
  for (const key of ["PGHOST", "PGUSER", "PGDATABASE", "PGSSLMODE", "PGCONNECT_TIMEOUT", "LC_ALL"]) {
    if (pg?.env[key]) env.push({ name: key, value: pg.env[key] });
  }
  return {
    apiVersion: "batch/v1",
    kind: "Job",
    metadata: { name, namespace },
    spec: {
      backoffLimit: 0,
      template: {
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
            { name: "work", emptyDir: { medium: "Memory", sizeLimit: "128Mi" } },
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
                  "trap 'rm -rf /work/private' EXIT",
                  "mkdir -p /work/private",
                  "chmod 0700 /work/private",
                  "chmod g-s /work/private",
                  "cp /source/pgpass /work/private/pgpass",
                  "chmod 0600 /work/private/pgpass",
                  "trap - EXIT",
                ].join("; "),
              ],
              volumeMounts: [work, { name: "source", mountPath: "/source", readOnly: true }],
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
                "trap 'rm -rf /work/private' EXIT; trap 'exit 143' TERM; trap 'exit 130' INT; umask 077; \"$@\"",
                "tenant-job",
                ...argv,
              ],
              volumeMounts: [work],
            },
          ],
        },
      },
    },
  };
}
