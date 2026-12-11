import { describe, expect, it } from "vitest";
import {
  archiveCommand,
  postgresqlConf,
  renderRole,
  renderRoleBinding,
  renderServiceAccount,
  renderDeployment,
  renderCronJob,
  renderAll,
  RUNNER_NAME,
} from "../src/render.js";
import type { RecoveryConfig } from "../src/config.js";

const RUNNER_IMAGE = `ghcr.io/sentropic/sentbase-recovery-runner@sha256:${"a".repeat(64)}`;

const config: RecoveryConfig = {
  tenant: "acme",
  cluster: "prod",
  profile: "standard",
  runnerImage: RUNNER_IMAGE,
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
  binaries: {},
};

describe("postgresql settings", () => {
  it("renders the idempotent archive command of the design", () => {
    const command = archiveCommand("/var/lib/postgresql/sentbase-spool");
    expect(command).toBe(
      'd="/var/lib/postgresql/sentbase-spool"; [ -d "$d" ] || exit 1; if [ -f "$d/%f" ]; then cmp -s "%p" "$d/%f"; else cp "%p" "$d/.%f.tmp" && sync "$d/.%f.tmp" && mv "$d/.%f.tmp" "$d/%f" && sync "$d"; fi',
    );
  });

  it("quotes the spool so a path can never split the archive_command assignment", () => {
    // `archive_command` is parsed as a single-quoted config value and then handed to `/bin/sh -c`.
    expect(archiveCommand("/var/lib/pg spool")).toContain('d="/var/lib/pg spool"');
    const conf = postgresqlConf("/var/lib/sentbase-spool");
    expect(conf.split("archive_command = '")[1]!.split("'\n")[0]).toBe(archiveCommand("/var/lib/sentbase-spool"));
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
    const role = renderRole(config);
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
    const binding = renderRoleBinding(config);
    expect(binding.subjects).toEqual([
      { kind: "ServiceAccount", name: `${RUNNER_NAME}-prod`, namespace: "acme-prod" },
    ]);
    expect(binding.roleRef.name).toBe(`${RUNNER_NAME}-prod`);
  });

  it("names every object after the cluster so two clusters never overwrite each other", () => {
    const other = { ...config, cluster: "staging" };
    expect(renderServiceAccount(config).metadata.name).not.toBe(renderServiceAccount(other).metadata.name);
    expect(renderRole(config).metadata.name).not.toBe(renderRole(other).metadata.name);
    expect(renderRoleBinding(config).metadata.name).not.toBe(renderRoleBinding(other).metadata.name);
    expect(renderDeployment(config).metadata.name).not.toBe(renderDeployment(other).metadata.name);
    expect(renderCronJob(config).metadata.name).not.toBe(renderCronJob(other).metadata.name);
    const deployment = renderDeployment(config);
    expect(deployment.spec.template.spec.serviceAccountName).toBe(renderServiceAccount(config).metadata.name);
  });

  it("renders a lone replica with the Recreate strategy and a pod selector", () => {
    const deployment = renderDeployment(config);
    expect(deployment.spec.replicas).toBe(1);
    expect(deployment.spec.strategy.type).toBe("Recreate");
    expect(deployment.metadata.name).toBe(`${RUNNER_NAME}-prod`);
    // `apps/v1` requires selector.matchLabels to equal the pod template labels.
    expect(deployment.spec.selector.matchLabels).toEqual(deployment.spec.template.metadata.labels);
  });

  it("renders a Forbid CronJob with a terminating restart policy", () => {
    const job = renderCronJob(config);
    expect(job.spec.concurrencyPolicy).toBe("Forbid");
    expect(job.spec.schedule).toBe("0 3 * * *");
    expect(job.spec.jobTemplate.spec.template.spec.containers[0]!.args).toContain("backup");
    // `batch/v1` rejects `Always` on a job pod spec.
    expect(job.spec.jobTemplate.spec.template.spec.restartPolicy).toBe("OnFailure");
  });

  it("renders command, read-only config volume mount, CronJob SA token mount, and restrictive securityContext", () => {
    const deploySpec = renderDeployment(config).spec.template.spec;
    const cronSpec = renderCronJob(config).spec.jobTemplate.spec.template.spec;
    for (const spec of [deploySpec, cronSpec]) {
      expect(spec.automountServiceAccountToken).toBe(true);
      expect(spec.securityContext).toEqual({
        runAsNonRoot: true,
        seccompProfile: { type: "RuntimeDefault" },
      });
      expect(spec.volumes).toEqual([
        { name: "config", configMap: { name: `${RUNNER_NAME}-prod-config` } },
      ]);
      const container = spec.containers[0]!;
      expect(container.command).toEqual(["sentbase-recovery"]);
      expect(container.volumeMounts).toEqual([
        { name: "config", mountPath: "/etc/sentbase-recovery", readOnly: true },
      ]);
      expect(container.securityContext).toEqual({
        allowPrivilegeEscalation: false,
        readOnlyRootFilesystem: true,
        capabilities: { drop: ["ALL"] },
      });
    }
  });

  it("gives runner pods the writer credential only", () => {
    const env = renderDeployment(config).spec.template.spec.containers[0]!.env;
    const names = env.map((entry) => entry.name);
    expect(names).toEqual(["WRITER_KEY", "WRITER_SECRET"]);
    // The reader and pruner roles never enter the cluster.
    expect(names).not.toContain("PRUNER_KEY");
    expect(names).not.toContain("READER_KEY");
    for (const entry of env) {
      const ref = (entry.valueFrom as { secretKeyRef: { name: string; key: string } }).secretKeyRef;
      expect(ref.name).toBe("prod-offsite-writer");
      expect(["accessKey", "secretKey"]).toContain(ref.key);
    }
  });

  it("mounts the writer sessionToken secretKeyRef when configured", () => {
    const withSts: RecoveryConfig = {
      ...config,
      targets: [
        {
          ...config.targets[0]!,
          credentialsEnv: {
            ...config.targets[0]!.credentialsEnv,
            writer: { accessKey: "WRITER_KEY", secretKey: "WRITER_SECRET", sessionToken: "CUSTOM_STS_TOK" },
          },
        },
      ],
    };
    const deployEnv = renderDeployment(withSts).spec.template.spec.containers[0]!.env;
    const cronEnv = renderCronJob(withSts).spec.jobTemplate.spec.template.spec.containers[0]!.env;
    for (const env of [deployEnv, cronEnv]) {
      expect(env.map((e) => e.name)).toEqual(["WRITER_KEY", "WRITER_SECRET", "CUSTOM_STS_TOK"]);
      const tokenEntry = env.find((e) => e.name === "CUSTOM_STS_TOK");
      expect(tokenEntry?.valueFrom).toEqual({
        secretKeyRef: { name: "prod-offsite-writer", key: "sessionToken" },
      });
    }
  });

  it("renders every object as one text document and applies nothing", () => {
    const text = renderAll(config);
    expect(text).toContain('kind: "ServiceAccount"');
    expect(text).toContain('kind: "Role"');
    expect(text).toContain('kind: "RoleBinding"');
    expect(text).toContain('kind: "Deployment"');
    expect(text).toContain('kind: "CronJob"');
    expect(text).toContain("archive_timeout = 300");
    expect(text).not.toMatch(/kubectl apply|--apply/);
  });

  it("quotes every string so a value carrying a colon stays one scalar", () => {
    const text = renderAll(config);
    expect(text).toContain('apiGroups:\n      - ""');
    // The digest-pinned image reference itself carries a colon, which unquoted YAML could misread.
    expect(text).toContain(`image: "${RUNNER_IMAGE}"`);
    expect(text).not.toMatch(/^\s*image: </m);
  });

  it("renders the runner image named by digest into both pod specs, and nothing else", () => {
    // Review round 3, P1: the rendered tenant pod runs the sentbase recovery runner image by digest. The
    // old `<tenant runner image: ...>` placeholder is gone: it named no image, and image mode would have
    // refused every command the pod started with.
    const deployment = renderDeployment(config);
    const job = renderCronJob(config);
    expect(deployment.spec.template.spec.containers[0]!.image).toBe(RUNNER_IMAGE);
    expect(job.spec.jobTemplate.spec.template.spec.containers[0]!.image).toBe(RUNNER_IMAGE);
    expect(renderAll(config)).toContain(`image: "${RUNNER_IMAGE}"`);
    expect(JSON.stringify(deployment)).not.toContain("<tenant runner image");
    expect(JSON.stringify(job)).not.toContain("<tenant runner image");
  });

  it("refuses to render a pod without a digest-pinned runnerImage", () => {
    const without: RecoveryConfig = { ...config, runnerImage: undefined };
    expect(() => renderDeployment(without)).toThrow(/runnerImage must name the sentbase recovery runner image by digest/);
    expect(() => renderCronJob(without)).toThrow(/runnerImage/);
    expect(() => renderAll(without)).toThrow(/runnerImage/);
    // A tag alone can be re-pointed after review, the placeholder names nothing, and a short or upper-case
    // digest is not a digest: all three refuse at render, before anything is applied.
    for (const image of [
      "ghcr.io/sentropic/sentbase-recovery-runner:latest",
      "sentbase-recovery-runner",
      "<tenant runner image: Node >= 22.15.0 with s5cmd and kubectl>",
      `ghcr.io/sentropic/sentbase-recovery-runner@sha256:${"a".repeat(63)}`,
      `ghcr.io/sentropic/sentbase-recovery-runner@sha256:${"A".repeat(64)}`,
    ]) {
      expect(() => renderDeployment({ ...config, runnerImage: image })).toThrow(/runnerImage/);
    }
  });

  it("renders only the settings for a docker source, which needs no runner image", () => {
    const docker: RecoveryConfig = {
      ...config,
      runnerImage: undefined,
      source: { ...config.source, transport: "docker", namespace: undefined, pod: undefined },
    };
    const text = renderAll(docker);
    expect(text).toContain("archive_timeout = 300");
    expect(text).not.toContain("kind: Deployment");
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
      renderRole({ ...config, source: { ...config.source, transport: "docker", namespace: undefined, pod: undefined } }),
    ).toThrow(/namespace/);
  });
});
