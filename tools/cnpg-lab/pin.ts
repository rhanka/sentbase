import {
  atomic,
  digestRE,
  k3sMinor,
  k3sTag,
  download,
  fail,
  hash,
  preflight,
  config,
  context,
  validatePins,
  versionsFile,
  pins,
  type ImagePin,
  type Pins,
} from "./common.js";

import { parseAllDocuments } from "yaml";
import { bootstrapGuard } from "./guard.js";
const accept = [
  "application/vnd.oci.image.index.v1+json",
  "application/vnd.docker.distribution.manifest.list.v2+json",
  "application/vnd.oci.image.manifest.v1+json",
  "application/vnd.docker.distribution.manifest.v2+json",
].join(", ");

async function registry(repo: string) {
  const github = repo.startsWith("ghcr.io/");
  const quay = repo.startsWith("quay.io/");
  const path = repo.slice(repo.indexOf("/") + 1);
  const origin = quay ? "https://quay.io" : github ? "https://ghcr.io" : "https://registry-1.docker.io";
  const auth = github ? "https://ghcr.io/token?" : "https://auth.docker.io/token?service=registry.docker.io&";
  const token = quay
    ? undefined
    : JSON.parse((await download(auth + "scope=repository:" + path + ":pull")).toString()).token;
  const base = origin + "/v2/" + path;
  async function get(url: string) {
    if (new URL(url).origin !== origin) throw new Error("Unexpected registry origin");
    const headers: Record<string, string> = { Accept: accept };
    if (token) headers.Authorization = "Bearer " + token;
    const r = await fetch(url, { headers, signal: AbortSignal.timeout(180_000) });
    if (!r.ok) throw new Error(repo + " " + new URL(url).pathname + " HTTP " + r.status);
    return r;
  }
  return {
    async tags() {
      const tags: string[] = [];
      let url = base + "/tags/list?n=1000";
      while (url) {
        const r = await get(url);
        tags.push(...(await r.json()).tags);
        const next = r.headers.get("link")?.match(/<([^>]+)>/);
        url = next ? new URL(next[1]!, url).href : "";
      }
      return tags;
    },
    async pin(tag: string): Promise<ImagePin> {
      const r = await get(base + "/manifests/" + tag);
      const bytes = Buffer.from(await r.arrayBuffer());
      const manifest = JSON.parse(bytes.toString());
      let digest = "sha256:" + hash(bytes);
      if (digest !== r.headers.get("docker-content-digest"))
        throw new Error(repo + " manifest checksum mismatch");
      if (manifest.manifests) {
        const amd = manifest.manifests.find(
          (m: { platform?: { os: string; architecture: string } }) =>
            m.platform?.os === "linux" && m.platform.architecture === "amd64",
        );
        digest = amd?.digest;
      } else {
        const cfg = await (await get(base + "/blobs/" + manifest.config.digest)).json();
        if (cfg.os !== "linux" || cfg.architecture !== "amd64") throw new Error("Missing linux/amd64 config");
      }
      if (!digestRE.test(digest)) throw new Error(repo + ":" + tag + " lacks linux/amd64 manifest");
      return { repository: repo, tag, digest, admission: "not-admitted" };
    },
  };
}
const release = (repo: string, version: string, asset: string) =>
  "https://github.com/" + repo + "/releases/download/" + version + "/" + asset;
async function manifest(repo: string, version: string, file: string) {
  const url = release("cloudnative-pg/" + repo, version, file);
  const bytes = await download(url);
  const images = [...bytes.toString().matchAll(/^\s*image:\s+(ghcr\.io\/[\w./:-]+)\s*$/gm)].map((m) => m[1]!);
  if (repo === "plugin-barman-cloud") {
    const objects = parseAllDocuments(bytes.toString()).map((d) => d.toJS());
    const encoded = objects.find((o) => o?.kind === "Secret" && typeof o.data?.SIDECAR_IMAGE === "string")
      ?.data.SIDECAR_IMAGE;
    const sidecar = Buffer.from(encoded ?? "", "base64")
      .toString()
      .trim();
    if (!/^ghcr\.io\/cloudnative-pg\/plugin-barman-cloud-sidecar:v[0-9.]+$/.test(sidecar))
      throw new Error("Missing plugin sidecar image");
    images.push(sidecar);
  }
  if (!images.length) throw new Error("No deployment images in " + file);
  return { asset: { version, url, sha256: hash(bytes) }, images: [...new Set(images)] };
}
async function main() {
  await bootstrapGuard(["--kubeconfig", config, "--context", context]);
  await preflight();
  const previous = await pins();
  const operator = await manifest("cloudnative-pg", "v1.30.2", "cnpg-1.30.2.yaml");
  const plugin = await manifest("plugin-barman-cloud", "v0.16.0", "manifest.yaml");
  const binary = "k3d-linux-amd64";
  const checks = await download(release("k3d-io/k3d", "v5.9.0", "checksums.txt"));
  const sha256 = checks.toString().match(/^([\da-f]{64})\s+(?:_dist\/)?k3d-linux-amd64$/m)?.[1];
  if (!sha256) throw new Error("Release checksum missing");
  const images: ImagePin[] = [];
  for (const ref of new Set([
    ...operator.images,
    ...plugin.images,
    "ghcr.io/k3d-io/k3d-tools:5.9.0",
    "docker.io/library/postgres:16-alpine",
    "docker.io/library/postgres:17-alpine",
    "docker.io/postgis/postgis:16-3.4",
    ...previous.images
      .filter((i) => (i.scope === "lab-only" && i.repository !== "docker.io/rancher/k3s") || i.repository.startsWith("quay.io/jetstack/"))
      .map((i) => i.repository + ":" + i.tag),
  ])) {
    const [repo, tag] = ref.split(":") as [string, string];
    images.push(await (await registry(repo)).pin(tag));
  }
  const k3s = await registry("docker.io/rancher/k3s");
  const latest = (await k3s.tags())
    .filter((t) => k3sTag.test(t))
    .sort((a, b) => b.localeCompare(a, "en", { numeric: true }))[0];
  if (!latest) throw new Error("No stable K3s " + k3sMinor + " release");
  images.push(await k3s.pin(latest));
  for (const family of ["postgresql", "postgis"]) {
    const r = await registry("ghcr.io/cloudnative-pg/" + family);
    const tags = await r.tags();
    const minor = tags
      .filter((t) => /^16-3\.\d+$/.test(t))
      .map((t) => Number(t.slice(5)))
      .sort((a, b) => Math.abs(a - 4) - Math.abs(b - 4))[0];
    const pattern =
      family === "postgresql"
        ? /^(16|17)(-[a-z][a-z-]*)?$/
        : new RegExp("^16-3\\." + minor + "(-[a-z][a-z-]*)?$");
    const selected = tags.filter((t) => pattern.test(t)).sort();
    if (!selected.length) throw new Error("No variants for " + family);
    for (const tag of selected) images.push(await r.pin(tag));
  }
  const p: Pins = {
    platform: "linux/amd64",
    operator: operator.asset,
    plugin: plugin.asset,
    k3d: { version: "v5.9.0", url: release("k3d-io/k3d", "v5.9.0", binary), sha256 },
    kubernetesSupport: previous.kubernetesSupport,
    legacy: previous.legacy,
    certManager: previous.certManager,
    images: images.map((i) => {
      const old = previous.images.find((o) => o.repository === i.repository && o.tag === i.tag);
      return {
        ...i,
        ...((old?.scope || i.repository === "docker.io/rancher/k3s") && { scope: "lab-only" as const }),
        admission: old?.digest === i.digest ? old.admission : "not-admitted",
      };
    }),
  };
  await atomic(versionsFile, JSON.stringify(validatePins(p), null, 2) + "\n");
  console.log("Pinned", images.length, "image references");
}
main().catch(fail);
