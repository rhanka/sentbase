import { expect, test } from "vitest";
import {
  buildK3sSmokePlan,
  clusterStatusIsReady,
  commandText,
  captureCommand,
  kubeContextIsAllowed,
  parseSmokeOptions,
  portForwardOutputShowsReady,
  summarizeOpenDbPods
} from "../../tools/k3s-smoke.js";

test("k3s smoke plan recreates the OnDelete pods after applying the pgwire Secrets", () => {
  const plan = buildK3sSmokePlan(parseSmokeOptions([]));
  const commands = plan.map((step) => step.command === undefined ? step.description : commandText(step.command));

  expect(commands).toContain("cargo run -p opendb-operator -- print-crd");
  expect(commands).toContain("kubectl wait --for=condition=Available deployment/opendb-operator -n opendb-system --timeout=120s");
  expect(commands).toContain("kubectl get pods -n opendb-system -l app.kubernetes.io/name=opendb,app.kubernetes.io/instance=opendb -o json");
  expect(commands).toContain("kubectl get opendbcluster opendb -n opendb-system -o json");
  expect(commands).toContain("kubectl port-forward service/opendb-pgwire 15432:5432 -n opendb-system");
  // The pods stage and load their verifier once at start, so the plan
  // deletes them after the fresh Secrets land: the StatefulSet is
  // OnDelete, so `rollout restart` deletes no pod and `rollout status`
  // does not apply. The StatefulSet recreates the deleted pods, and the
  // pod/cluster polls below confirm they run and are Ready.
  expect(commands).toContain(
    "kubectl delete pods -n opendb-system -l app.kubernetes.io/name=opendb,app.kubernetes.io/instance=opendb --ignore-not-found"
  );
  expect(commands).not.toContain("kubectl rollout restart statefulset/opendb -n opendb-system");
  expect(commands).not.toContain("kubectl rollout status statefulset/opendb -n opendb-system --timeout=120s");
});

test("k3s smoke plan uses the configured kubectl command and static milestone manifests", () => {
  const plan = buildK3sSmokePlan(parseSmokeOptions(["--kubectl", "/tmp/kubectl-custom", "--local-pgwire-port", "15433"]));
  const commands = plan.map((step) => step.command === undefined ? step.description : commandText(step.command));

  expect(commands).toContain("/tmp/kubectl-custom config current-context");
  expect(commands).toContain("/tmp/kubectl-custom get pods -n opendb-system -l app.kubernetes.io/name=opendb,app.kubernetes.io/instance=opendb -o json");
  expect(commands).toContain("/tmp/kubectl-custom get opendbcluster opendb -n opendb-system -o json");
  expect(commands).toContain("/tmp/kubectl-custom port-forward service/opendb-pgwire 15433:5432 -n opendb-system");
});

test("k3s smoke plan provisions both pgwire Secrets before the base manifests", () => {
  const plan = buildK3sSmokePlan(parseSmokeOptions([]));
  const commands = plan.map((step) =>
    step.command === undefined ? step.description : commandText(step.command)
  );
  const verifier = "kubectl create secret generic opendb-pgwire-verifiers --from-file=verifiers.json=<run>/verifiers.json -n opendb-system --dry-run=client -o yaml";
  const client = "kubectl create secret generic opendb-pgwire-client --from-literal=user=opendb --from-file=password=<run>/password -n opendb-system --dry-run=client -o yaml";

  expect(commands).toContain(verifier);
  expect(commands).toContain(client);
  // The node pods mount the verifier at startup, so both Secrets have to exist
  // before the StatefulSet is applied.
  expect(commands.indexOf(verifier)).toBeLessThan(
    commands.indexOf("kubectl apply -f deploy/k8s/base/")
  );
  expect(commands.indexOf(client)).toBeLessThan(
    commands.indexOf("kubectl apply -f deploy/k8s/base/")
  );
  // And the pods are recreated only after both Secrets and the base
  // manifests are applied, so a rerun stages this run's credentials
  // instead of the last.
  const recreate = commands.indexOf(
    "kubectl delete pods -n opendb-system -l app.kubernetes.io/name=opendb,app.kubernetes.io/instance=opendb --ignore-not-found"
  );
  expect(recreate).toBeGreaterThan(-1);
  expect(recreate).toBeGreaterThan(commands.indexOf("kubectl apply -f deploy/k8s/base/"));
  expect(recreate).toBeGreaterThan(commands.indexOf(client));
});

test("k3s smoke plan documents the out-of-band peer-TLS Secret prerequisite", () => {
  const plan = buildK3sSmokePlan(parseSmokeOptions([]));
  const commands = plan.map((step) => step.command === undefined ? step.description : commandText(step.command));
  const prerequisite = plan.findIndex((step) => step.description.includes("opendb-peer-tls"));

  // The base mounts opendb-peer-tls even with peer TLS off, and the smoke
  // provisions only its pgwire Secrets: the plan must say the Secret is
  // seeded out of band (fresh namespace first; a supported rerun requires
  // the new base already in place, since the apply of the 10Gi template
  // on an existing 1Gi StatefulSet is rejected before pod deletion, Q4-A;
  // retain the legacy pair until the old template is retired) before the
  // base is applied and before any pod is recreated — as documentation
  // only, so the default flow gains no new command.
  expect(prerequisite).toBeGreaterThan(-1);
  expect(plan[prerequisite]?.description).toContain("per-ordinal");
  expect(plan[prerequisite]?.description).toContain("even with peer TLS off");
  expect(plan[prerequisite]?.description).toContain("1Gi");
  expect(plan[prerequisite]?.description).toContain("new base already in place");
  expect(plan[prerequisite]?.description).toContain("retain the legacy pair");
  expect(plan[prerequisite]?.command).toBeUndefined();
  expect(prerequisite).toBeLessThan(commands.indexOf("kubectl apply -f deploy/k8s/base/"));
  expect(prerequisite).toBeLessThan(commands.indexOf(
    "kubectl delete pods -n opendb-system -l app.kubernetes.io/name=opendb,app.kubernetes.io/instance=opendb --ignore-not-found"
  ));
});

test("k3s smoke plan documents restart recovery without destructive default commands", () => {
  const plan = buildK3sSmokePlan(parseSmokeOptions([]));
  const output = plan
    .map((step, index) => `${index + 1}. ${step.description}${step.command === undefined ? "" : `: ${commandText(step.command)}`}`)
    .join("\n");
  const deleteStep = plan.find((step) => step.description === "delete the current leader pod");

  expect(output).toContain("delete the current leader pod");
  expect(output).toContain("query the recovery smoke row through pgwire");
  expect(output).toContain("no object storage service is required");
  expect(output).toContain("non-destructive default");
  // The planned OnDelete recreation (`delete pods`) is part of the smoke
  // flow; the leader delete for restart recovery is not in the default.
  expect(output).toContain("kubectl delete pods -n opendb-system");
  expect(output).not.toContain("kubectl delete pod <leader>");
  expect(deleteStep?.command).toBeUndefined();
});

test("k3s smoke plan with --with-restart-recovery attaches kubectl delete pod and Recovered wait", () => {
  const plan = buildK3sSmokePlan(parseSmokeOptions(["--with-restart-recovery"]));
  const output = plan
    .map((step, index) => `${index + 1}. ${step.description}${step.command === undefined ? "" : `: ${commandText(step.command)}`}`)
    .join("\n");
  const deleteStep = plan.find((step) => step.description === "delete the current leader pod");

  expect(output).toContain("kubectl delete pod");
  expect(output).toContain("Recovered");
  expect(deleteStep?.command).toBeDefined();
  expect(deleteStep?.command?.command).toBe("kubectl");
  expect(deleteStep?.command?.args).toEqual(["delete", "pod", "<leader>", "-n", "opendb-system"]);
});

test("k3s smoke plan default does not exercise the admin range split endpoint", () => {
  const plan = buildK3sSmokePlan(parseSmokeOptions([]));
  const output = plan
    .map((step, index) => `${index + 1}. ${step.description}${step.command === undefined ? "" : `: ${commandText(step.command)}`}`)
    .join("\n");

  expect(output).toContain("skip range split exercise");
  expect(output).not.toContain("/admin/ranges/split");
});

test("k3s smoke plan with --with-range-split documents the split exercise without inlining curl", () => {
  const plan = buildK3sSmokePlan(parseSmokeOptions(["--with-range-split"]));
  const output = plan
    .map((step, index) => `${index + 1}. ${step.description}${step.command === undefined ? "" : `: ${commandText(step.command)}`}`)
    .join("\n");

  expect(output).toContain("split the root range through the leader admin endpoint");
  expect(output).toContain("RangeCatalogStable");
  expect(output).not.toContain("kubectl delete pod <leader>");
});

test("pod summary counts running DB containers and ignores terminating pods", () => {
  const summary = summarizeOpenDbPods({
    items: [
      pod("opendb-0", true, true),
      pod("opendb-1", true, false),
      pod("opendb-2", true, false),
      { ...pod("opendb-3", true, true), metadata: { name: "opendb-3", deletionTimestamp: "2026-05-06T00:00:00Z" } }
    ]
  });

  expect(summary.runningNames).toEqual(["opendb-0", "opendb-1", "opendb-2"]);
  expect(summary.leaderReadyNames).toEqual(["opendb-0"]);
  expect(summary.runningCount).toBe(3);
});

test("cluster status readiness requires phase, replica count, and leader pod", () => {
  expect(
    clusterStatusIsReady(
      {
        status: {
          phase: "Ready",
          readyReplicas: 3,
          leaderPod: "opendb-0"
        }
      },
      3
    )
  ).toBe(true);

  expect(
    clusterStatusIsReady(
      {
        status: {
          phase: "Ready",
          readyReplicas: 4,
          leaderPod: "opendb-0"
        }
      },
      3
    )
  ).toBe(false);
});

test("capture command writes stdin to child processes", async () => {
  const output = await captureCommand("cat", [], {
    input: "stdin-payload",
    timeoutMs: 5_000
  });

  expect(output.stdout).toBe("stdin-payload");
});

test("a failing credential command withholds the patch it submitted and the child output", async () => {
  const patch = [
    "apiVersion: v1",
    "kind: Secret",
    "stringData:",
    "  verifiers.json: verifier-material",
    ""
  ].join("\n");
  const error = await rejection(
    captureCommand("/bin/sh", ["-c", "cat; echo verifier-material >&2; exit 3"], {
      credentialLabel: "k3s smoke: apply Secret opendb-pgwire-verifiers",
      input: patch,
      timeoutMs: 5_000
    })
  );

  // The step and the exit code are the whole diagnostic.
  expect(error.message).toContain("k3s smoke: apply Secret opendb-pgwire-verifiers");
  expect(error.message).toContain("exit code 3");
  // Neither the patch echoed back on stdout nor the material on stderr, and no
  // command line naming the credential file, reaches the error.
  expect(error.message).not.toContain("verifier-material");
  expect(error.message).not.toContain("stringData");
  expect(error.message).not.toContain("/bin/sh");
});

test("a failing credential command without stdin reports its step instead of the child output", async () => {
  const error = await rejection(
    captureCommand("/bin/sh", ["-c", "echo verifier-material; echo password-material >&2; exit 7"], {
      credentialLabel: "k3s smoke: render Secret opendb-pgwire-client",
      timeoutMs: 5_000
    })
  );

  expect(error.message).toContain("k3s smoke: render Secret opendb-pgwire-client");
  expect(error.message).toContain("exit code 7");
  expect(error.message).not.toContain("verifier-material");
  expect(error.message).not.toContain("password-material");
  expect(error.message).not.toContain("/bin/sh");
});

test("an unlabelled failing command still reports its diagnostics", async () => {
  // Redaction is opt-in per credential-bearing call: an ordinary command keeps
  // the stdout and stderr that make a failed smoke run diagnosable.
  const error = await rejection(
    captureCommand("/bin/sh", ["-c", "echo plain-output; echo plain-error >&2; exit 9"], {
      timeoutMs: 5_000
    })
  );

  expect(error.message).toContain("plain-output");
  expect(error.message).toContain("plain-error");
  expect(error.message).toContain("exit code: 9");
});

test("k3s smoke refuses non-local kube contexts unless explicitly allowed", () => {
  expect(kubeContextIsAllowed("k3d", false)).toBe(true);
  expect(kubeContextIsAllowed("k3d-opendb", false)).toBe(true);
  expect(kubeContextIsAllowed("kind", false)).toBe(true);
  expect(kubeContextIsAllowed("kind-opendb", false)).toBe(true);
  expect(kubeContextIsAllowed("prod-kind-admin", false)).toBe(false);
  expect(kubeContextIsAllowed("company-k3s-prod", false)).toBe(false);
  expect(kubeContextIsAllowed("admin@k8s-dataiku", false)).toBe(false);
  expect(kubeContextIsAllowed("admin@k8s-dataiku", true)).toBe(true);
});

test("k3s smoke rejects namespace and cluster overrides while manifests are static", () => {
  expect(() => parseSmokeOptions(["--namespace", "analytics-system"])).toThrow(
    "namespace override is not supported"
  );
  expect(() => parseSmokeOptions(["--cluster-name", "analytics"])).toThrow(
    "cluster-name override is not supported"
  );
  expect(() => parseSmokeOptions(["--expected-replicas", "5"])).toThrow(
    "expected-replicas override is not supported"
  );
});

test("k3s smoke rejects namespace and cluster env overrides while manifests are static", () => {
  withEnv("OPENDB_NAMESPACE", "analytics-system", () => {
    expect(() => parseSmokeOptions([])).toThrow("OPENDB_NAMESPACE override is not supported");
  });
  withEnv("OPENDB_CLUSTER_NAME", "analytics", () => {
    expect(() => parseSmokeOptions([])).toThrow("OPENDB_CLUSTER_NAME override is not supported");
  });
  withEnv("OPENDB_EXPECTED_REPLICAS", "5", () => {
    expect(() => parseSmokeOptions([])).toThrow("OPENDB_EXPECTED_REPLICAS override is not supported");
  });
});

test("port-forward readiness is tied to the launched kubectl output and expected port", () => {
  expect(portForwardOutputShowsReady("Forwarding from 127.0.0.1:15432 -> 5432\n", 15432)).toBe(true);
  expect(portForwardOutputShowsReady("Forwarding from [::1]:15432 -> 5432\n", 15432)).toBe(true);
  expect(portForwardOutputShowsReady("Forwarding from 127.0.0.1:15433 -> 5432\n", 15432)).toBe(false);
  expect(portForwardOutputShowsReady("error: unable to listen on any requested ports\n", 15432)).toBe(false);
});

/// The error one rejected capture fails with, so a test can assert on what a
/// failure reports without a try/catch of its own.
async function rejection(captured: Promise<unknown>): Promise<Error> {
  try {
    await captured;
  } catch (error) {
    if (error instanceof Error) {
      return error;
    }
    throw error;
  }
  throw new Error("the command was expected to fail");
}

function pod(name: string, nodeRunning: boolean, podReady: boolean): Record<string, unknown> {
  return {
    metadata: { name },
    status: {
      phase: nodeRunning ? "Running" : "Pending",
      containerStatuses: [
        {
          name: "opendb-node",
          state: nodeRunning ? { running: {} } : { waiting: {} }
        }
      ],
      conditions: [
        {
          type: "Ready",
          status: podReady ? "True" : "False"
        }
      ]
    }
  };
}

function withEnv(name: string, value: string, testFn: () => void): void {
  const previous = process.env[name];
  process.env[name] = value;
  try {
    testFn();
  } finally {
    if (previous === undefined) {
      delete process.env[name];
    } else {
      process.env[name] = previous;
    }
  }
}
