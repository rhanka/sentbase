import { readFileSync } from "node:fs";
import { join } from "node:path";
import { dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { parseDocument } from "yaml";
import { describe, expect, test } from "vitest";

import { renderLabStatefulset } from "../../tools/peer-tls-lab/lab.js";

const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");

interface RenderedContainer {
  name?: string;
  image?: string;
  env?: Array<{ name?: string; valueFrom?: unknown }>;
  volumeMounts?: Array<{ name?: string; subPathExpr?: string; mountPath?: string }>;
}

interface RenderedStatefulSet {
  spec?: {
    updateStrategy?: { type?: string };
    template?: {
      spec?: {
        initContainers?: RenderedContainer[];
        containers?: RenderedContainer[];
        volumes?: Array<{ name?: string; secret?: unknown; hostPath?: { path?: string; type?: string } }>;
      };
    };
  };
}

function render(): RenderedStatefulSet {
  const doc = parseDocument(renderLabStatefulset());
  return doc.toJS() as RenderedStatefulSet;
}

describe("peer TLS lab statefulset render", () => {
  test("every container image becomes the shipping image tag", () => {
    const rendered = render();
    const podSpec = rendered.spec?.template?.spec;
    const all = [...(podSpec?.initContainers ?? []), ...(podSpec?.containers ?? [])];
    expect(all.length).toBeGreaterThan(0);
    for (const container of all) {
      expect(container.image).toBe("opendb-node:peer-tls-lab");
    }
  });

  test("the peer-tls-stager init container gains OPENDB_POD_NAME and a per-pod subPathExpr", () => {
    const rendered = render();
    const stager = rendered.spec?.template?.spec?.initContainers?.find(
      (c) => c.name === "peer-tls-stager"
    );
    expect(stager).toBeDefined();
    const envNames = (stager?.env ?? []).map((e) => e.name);
    expect(envNames).toContain("OPENDB_POD_NAME");
    const sourceMount = stager?.volumeMounts?.find((m) => m.name === "peer-tls-secret");
    expect(sourceMount?.subPathExpr).toBe("$(OPENDB_POD_NAME)");
  });

  test("the peer-tls-secret volume becomes a hostPath into the mounted PKI directory", () => {
    const rendered = render();
    const volume = rendered.spec?.template?.spec?.volumes?.find((v) => v.name === "peer-tls-secret");
    expect(volume).toBeDefined();
    expect(volume?.secret).toBeUndefined();
    expect(volume?.hostPath?.path).toBe("/pki/opendb-peer-tls/nodes");
    expect(volume?.hostPath?.type).toBe("Directory");
  });

  test("updateStrategy becomes OnDelete", () => {
    const rendered = render();
    expect(rendered.spec?.updateStrategy?.type).toBe("OnDelete");
  });

  test("the features-off env and the stager command stay identical to the base", () => {
    const base = parseDocument(
      readFileSync(join(repoRoot, "deploy", "k8s", "base", "statefulset.yaml"), "utf8")
    ).toJS() as RenderedStatefulSet;
    const rendered = render();

    const baseNode = base.spec?.template?.spec?.containers?.find((c) => c.name === "opendb-node");
    const renderedNode = rendered.spec?.template?.spec?.containers?.find((c) => c.name === "opendb-node");
    expect(renderedNode).toBeDefined();

    // The node container env is unchanged: mode off, features off, same paths.
    expect(renderedNode?.env).toEqual(baseNode?.env);

    // The stager command is byte-identical to the base.
    const baseStager = base.spec?.template?.spec?.initContainers?.find((c) => c.name === "peer-tls-stager");
    const renderedStager = rendered.spec?.template?.spec?.initContainers?.find(
      (c) => c.name === "peer-tls-stager"
    );
    expect((renderedStager as unknown as { command?: unknown })?.command).toEqual(
      (baseStager as unknown as { command?: unknown })?.command
    );
  });

  test("the node container keeps its read-only staging mount; the startup probe stays on the stager sidecar", () => {
    // Review r2 P1-B (§12.2): the startup probe sits on the peer-tls-stager
    // native sidecar, not on opendb-node. The render must preserve that
    // placement byte-identically: the node carries no startupProbe, the
    // stager carries it.
    const base = parseDocument(
      readFileSync(join(repoRoot, "deploy", "k8s", "base", "statefulset.yaml"), "utf8")
    ).toJS() as RenderedStatefulSet;
    const rendered = render();

    const baseNode = base.spec?.template?.spec?.containers?.find((c) => c.name === "opendb-node") as unknown as {
      startupProbe?: unknown;
      volumeMounts?: Array<{ name?: string; readOnly?: boolean }>;
    };
    const renderedNode = rendered.spec?.template?.spec?.containers?.find((c) => c.name === "opendb-node") as unknown as {
      startupProbe?: unknown;
      volumeMounts?: Array<{ name?: string; readOnly?: boolean }>;
    };

    expect(renderedNode.startupProbe).toEqual(baseNode.startupProbe);
    expect(renderedNode.startupProbe).toBeUndefined();
    const stagingMount = renderedNode.volumeMounts?.find((m) => m.name === "peer-tls-staging");
    expect(stagingMount?.readOnly).toBe(true);

    const baseStager = base.spec?.template?.spec?.initContainers?.find((c) => c.name === "peer-tls-stager") as unknown as {
      startupProbe?: unknown;
    };
    const renderedStager = rendered.spec?.template?.spec?.initContainers?.find(
      (c) => c.name === "peer-tls-stager"
    ) as unknown as { startupProbe?: unknown };
    expect(renderedStager.startupProbe).toEqual(baseStager.startupProbe);
    expect(renderedStager.startupProbe).toBeDefined();
  });

  test("string env values stay quoted in the raw YAML (Kubernetes reads YAML 1.1 booleans)", () => {
    // Regression: the yaml library's default stringify emits the string
    // "off" unquoted, and the Kubernetes API server parses YAML 1.1, where
    // `off` is the boolean false — rejected for EnvVar.value (a string
    // field). The render must quote string values.
    const raw = renderLabStatefulset();
    // The mode env entry must appear as a quoted string, not a bare `off`.
    expect(raw).toContain('value: "off"');
    // No bare YAML 1.1 boolean words as env values.
    expect(raw).not.toMatch(/value: (off|on|yes|no)\n/);
  });
});
