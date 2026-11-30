import { admittedImage, type ImagePin } from "./catalog.js";

export function pinImageReference(ledger: readonly ImagePin[], ref: string) {
  const candidate = ledger.find((i) =>
    [
      i.repository + ":" + i.tag,
      i.repository + "@" + i.digest,
      i.repository + ":" + i.tag + "@" + i.digest,
    ].includes(ref),
  );
  if (!candidate) throw new Error("Release image missing from ledger");
  return admittedImage(ledger, candidate.repository, candidate.tag);
}

interface ContainerSpec {
  image: string;
  env?: { name: string; value: string }[];
  args?: string[];
}
interface PodSpec {
  containers?: ContainerSpec[];
  initContainers?: ContainerSpec[];
  ephemeralContainers?: ContainerSpec[];
}
interface ReleaseObject {
  kind: string;
  spec?: PodSpec & {
    template?: { spec?: PodSpec };
    jobTemplate?: { spec?: { template?: { spec?: PodSpec } } };
    [key: string]: unknown;
  };
  template?: { spec?: PodSpec };
  items?: ReleaseObject[];
}
const controllers = new Set([
  "Job",
  "Deployment",
  "DaemonSet",
  "StatefulSet",
  "ReplicaSet",
  "ReplicationController",
]);

export function pinWorkloadImages<T extends ReleaseObject>(ledger: readonly ImagePin[], original: T): T {
  function pinPod(pod: PodSpec | undefined) {
    if (!Array.isArray(pod?.containers) || !pod.containers.length) throw new Error("Missing pod containers");
    for (const c of [...pod.containers, ...(pod.initContainers ?? []), ...(pod.ephemeralContainers ?? [])]) {
      c.image = pinImageReference(ledger, c.image);
      for (const env of c.env ?? [])
        if (env.name === "OPERATOR_IMAGE_NAME") env.value = pinImageReference(ledger, env.value);
      const solver = "--acme-http01-solver-image=";
      if (c.args)
        c.args = c.args.map((arg) =>
          arg.startsWith(solver) ? solver + pinImageReference(ledger, arg.slice(solver.length)) : arg,
        );
    }
  }
  function visitCustomSpec(value: unknown) {
    if (!value || typeof value !== "object") return;
    if ("containers" in value || "initContainers" in value || "ephemeralContainers" in value) {
      pinPod(value as PodSpec);
      return;
    }
    if ("image" in value && typeof value.image === "string")
      value.image = pinImageReference(ledger, value.image);
    if ("imageName" in value && typeof value.imageName === "string")
      value.imageName = pinImageReference(ledger, value.imageName);
    for (const child of Object.values(value)) visitCustomSpec(child);
  }
  function visit(resource: ReleaseObject) {
    if (resource.kind === "List") {
      if (!Array.isArray(resource.items)) throw new Error("Missing release list items");
      resource.items.forEach(visit);
    } else if (controllers.has(resource.kind)) pinPod(resource.spec?.template?.spec);
    else if (resource.kind === "Pod") pinPod(resource.spec);
    else if (resource.kind === "PodTemplate") pinPod(resource.template?.spec);
    else if (resource.kind === "CronJob") pinPod(resource.spec?.jobTemplate?.spec?.template?.spec);
    else if (resource.kind !== "CustomResourceDefinition") visitCustomSpec(resource.spec);
  }
  const object = structuredClone(original);
  visit(object);
  return object;
}
