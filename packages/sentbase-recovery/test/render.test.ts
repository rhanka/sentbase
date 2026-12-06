import { describe, expect, it } from "vitest";
import {
  archiveCommand,
  postgresqlConf,
  renderRole,
  renderRoleBinding,
  renderDeployment,
  renderCronJob,
  renderAll,
  SA_NAME,
  RUNNER_NAME,
} from "../src/render.js";
import type { RecoveryConfig } from "../src/config.js";

const config: RecoveryConfig = {
  tenant: "acme",
  cluster: "prod",
  profile: "standard",
  source: {
    transport: "kubectl",
    namespace: "acme-prod",
    pod: "acme-pg-0",
    container: "postgres",
    pgdata: "/var/lib/postgresql/data/pgdata",
    spool: "/var/lib/postgresql/sentbase-spool",
    role: "sentbase",
    replicationRole: "sentbase",
    failureDomain: "eu-west",
  },
  targets: [
    {
      name: "offsite",
      bucket: "acme-offsite",
      endpoint: "https://s3.example.invalid",
      region: "eu-west-1",
      failureDomain: "eu-north",
      required: true,
      credentialsEnv: {
        writer: { accessKey: "WRITER_KEY", secretKey: "WRITER_SECRET" },
        reader: { accessKey: "READER_KEY", secretKey: "READER_SECRET" },
        pruner: { accessKey: "PRUNER_KEY", secretKey: "PRUNER_SECRET" },
      },
    },
  ],
  encryption: { mode: "none" },
  schedule: { pollSeconds: 30, heartbeatSeconds: 60, baseBackup: "daily" },
  retention: { baseBackups: 7 },
  checks: [],
};

describe("postgresql settings", () => {
  it("renders the idempotent archive command of the design", () => {
    const command = archiveCommand("/var/lib/postgresql/sentbase-spool");
    expect(command).toBe(
      'd=/var/lib/postgresql/sentbase-spool; [ -d "$d" ] || exit 1; if [ -f "$d/%f" ]; then cmp -s "%p" "$d/%f"; else cp "%p" "$d/.%f.tmp" && sync "$d/.%f.tmp" && mv "$d/.%f.tmp" "$d/%f" && sync "$d"; fi',
    );
  });

  it("renders wal_level, archive_mode and archive_timeout", () => {
    const conf = postgresqlConf(config.source.spool);
    expect(conf).toContain("wal_level = replica");
    expect(conf).toContain("archive_mode = on");
    expect(conf).toContain("archive_timeout = 300");
    expect(conf).toContain(`archive_command = '${archiveCommand(config.source.spool)}'`);
  });
});

describe("RBAC", () => {
  it("grants get on pods and create on pods/exec restricted by resourceNames", () => {
    const role = renderRole(config.source);
    expect(role.kind).toBe("Role");
    expect(role.metadata.namespace).toBe("acme-prod");
    const rules = role.rules;
    const pods = rules.find((rule) => rule.resources.includes("pods"))!;
    expect(pods.verbs).toContain("get");
    expect(pods.resourceNames).toEqual(["acme-pg-0"]);
    const exec = rules.find((rule) => rule.resources.includes("pods/exec"))!;
    expect(exec.verbs).toEqual(["create"]);
    expect(exec.resourceNames).toEqual(["acme-pg-0"]);
    // No delete, no list, no watch: the runner reads one pod and opens one stream.
    const commands = rules.flatMap((rule) => [...rule.verbs, ...rule.resources]);
    expect(commands).not.toContain("delete");
    expect(commands).not.toContain("list");
  });

  it("binds the role to a dedicated service account", () => {
    const binding = renderRoleBinding(config.source);
    expect(binding.subjects).toEqual([{ kind: "ServiceAccount", name: SA_NAME, namespace: "acme-prod" }]);
    expect(binding.roleRef.name).toBe("acme-prod-sentbase-recovery");
  });

  it("renders a lone replica with the Recreate strategy", () => {
    const deployment = renderDeployment(config);
    expect(deployment.spec.replicas).toBe(1);
    expect(deployment.spec.strategy.type).toBe("Recreate");
    expect(deployment.spec.template.spec.serviceAccountName).toBe(SA_NAME);
    expect(deployment.metadata.name).toBe(RUNNER_NAME);
  });

  it("renders a Forbid CronJob for the base backup", () => {
    const job = renderCronJob(config);
    expect(job.spec.concurrencyPolicy).toBe("Forbid");
    expect(job.spec.schedule).toBe("0 3 * * *");
    expect(job.spec.jobTemplate.spec.template.spec.containers[0]!.args).toContain("backup");
  });

  it("renders every object as one text document and applies nothing", () => {
    const text = renderAll(config);
    expect(text).toContain("kind: ServiceAccount");
    expect(text).toContain("kind: Role");
    expect(text).toContain("kind: RoleBinding");
    expect(text).toContain("kind: Deployment");
    expect(text).toContain("kind: CronJob");
    expect(text).toContain("archive_timeout = 300");
    expect(text).not.toMatch(/kubectl apply|--apply/);
  });

  it("renders the empty API group as a quoted empty string, not an empty list entry", () => {
    const text = renderAll(config);
    expect(text).toContain('apiGroups:\n      - ""');
  });

  it("renders only the settings for a docker source, which has no cluster to grant in", () => {
    const text = renderAll({
      ...config,
      source: { ...config.source, transport: "docker", namespace: undefined, pod: undefined },
    });
    expect(text).toContain("archive_timeout = 300");
    expect(text).not.toContain("kind: Role");
  });

  it("refuses to render RBAC for a docker source", () => {
    expect(() =>
      renderRole({ ...config.source, transport: "docker", namespace: undefined, pod: undefined }),
    ).toThrow(/namespace/);
  });
});
