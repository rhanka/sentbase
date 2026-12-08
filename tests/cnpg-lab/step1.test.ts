import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import {
  config,
  context,
  digestRE,
  guardDisk,
  hash,
  pins,
  server,
  validatePins,
} from "../../tools/cnpg-lab/common.js";
import { bootstrap, explicitTarget, validateConfig } from "../../tools/cnpg-lab/guard.js";
import { parsePackages, scanTar } from "../../tools/cnpg-lab/tar.js";

describe("lab target", () => {
  it("requires both explicit arguments", () => {
    const args = ["--kubeconfig", config, "--context", context];
    expect(explicitTarget(args)).toEqual(args);
    for (const bad of [
      [],
      args.slice(0, 2),
      ["--context", context],
      ["--kubeconfig", "/outside/kubeconfig", "--context", context],
      [...args.slice(0, 3), "other"],
      [...args, "--server", "elsewhere"],
    ])
      expect(() => explicitTarget(bad)).toThrow();
  });
  it("fingerprints the lab server", () => expect(validateConfig(bootstrap)).toBe(hash(server)));
  it.each([
    "https://192.0.2.1:16443",
    "https://127.0.0.1.example:16443",
    "https://127.0.0.1@remote:16443",
    "http://127.0.0.1:16443",
    "https://127.0.0.1:6443",
  ])("refuses %s", (url) => {
    expect(() => validateConfig(bootstrap.replace(server, url))).toThrow();
  });
  it("rejects foreign context, proxies and external auth", () => {
    for (const mutate of [
      (c: any) => (c["current-context"] = "foreign"),
      (c: any) => (c.contexts[0].context.cluster = "foreign"),
      (c: any) => (c.clusters[0].cluster["proxy-url"] = "https://example.org"),
      (c: any) => (c.users[0].user.exec = { command: "other" }),
      (c: any) => (c.clusters[0].cluster["certificate-authority"] = "/outside"),
    ]) {
      const c = JSON.parse(bootstrap);
      mutate(c);
      expect(() => validateConfig(JSON.stringify(c))).toThrow();
    }
  });
});
it("requires 50 decimal GB on Docker's filesystem", () => {
  for (const n of [49_999_999_999, NaN, Infinity, -1]) expect(() => guardDisk(n)).toThrow();
  expect(() => guardDisk(50_000_000_000)).not.toThrow();
});
it("pins linux/amd64 manifests, release checksums and all expected image families", async () => {
  const p = await pins();
  expect(p.images.every((i) => digestRE.test(i.digest))).toBe(true);
  for (const major of [16, 17])
    for (const variant of ["minimal", "system"])
      for (const os of ["bullseye", "bookworm", "trixie"]) {
        expect(p.images).toContainEqual(
          expect.objectContaining({
            repository: "ghcr.io/cloudnative-pg/postgresql",
            tag: [major, variant, os].join("-"),
          }),
        );
      }
  for (const major of [18, 19])
    expect(p.images).toContainEqual(
      expect.objectContaining({
        repository: "ghcr.io/cloudnative-pg/postgresql",
        tag: [major, "standard", "trixie"].join("-"),
        admission: "standard-python-free",
      }),
    );
  for (const repository of [
    "docker.io/library/postgres",
    "docker.io/postgis/postgis",
    "docker.io/rancher/k3s",
    "ghcr.io/cloudnative-pg/cloudnative-pg",
    "ghcr.io/cloudnative-pg/postgis",
    "ghcr.io/cloudnative-pg/plugin-barman-cloud",
    "ghcr.io/cloudnative-pg/plugin-barman-cloud-sidecar",
    "ghcr.io/k3d-io/k3d-tools",
  ])
    expect(p.images.some((i) => i.repository === repository)).toBe(true);
  expect(() => validatePins({ ...p, images: [{ ...p.images[0]!, digest: "latest" }] })).toThrow();
});
const dpkg =
  "Package: barman-cli-cloud\nStatus: install ok installed\nVersion: 3.9\nArchitecture: all\n\nPackage: removed\nStatus: deinstall ok config-files\nVersion: 1\n";
it("reads installed packages from both databases", () => {
  expect(parsePackages(dpkg, "dpkg")).toEqual([
    { name: "barman-cli-cloud", version: "3.9", architecture: "all" },
  ]);
  expect(parsePackages("P:busybox\nV:1.2-r1\nA:x86_64\n", "apk")).toEqual([
    { name: "busybox", version: "1.2-r1", architecture: "x86_64" },
  ]);
});
function entry(name: string, mode: number, contents = "", type = "0") {
  const h = Buffer.alloc(512);
  h.write(name);
  h.write(mode.toString(8).padStart(7, "0"), 100);
  h.write(Buffer.byteLength(contents).toString(8).padStart(11, "0"), 124);
  h.fill(32, 148, 156);
  h.write(type, 156);
  const sum = h.reduce((a, b) => a + b, 0);
  h.write(sum.toString(8).padStart(6, "0") + "\0", 148);
  return Buffer.concat([
    h,
    Buffer.from(contents),
    Buffer.alloc((512 - (Buffer.byteLength(contents) % 512)) % 512),
  ]);
}
it("scans a fragmented synthetic tar without executing image contents", async () => {
  const paths = [
    "usr/bin/python3.11",
    "usr/local/bin/barman-cloud-backup",
    "usr/bin/barman",
    "opt/bin/wal-g",
    "opt/bin/pg_basebackup",
    "bin/sh",
  ];
  const tar = Buffer.concat([
    ...paths.map((p) => entry(p, 0o755)),
    entry("usr/lib/libpython3.11.so", 0o644),
    entry("sample/wal-g", 0o644),
    entry("var/lib/dpkg/status", 0o644, dpkg),
    Buffer.alloc(1024),
  ]);
  const chunks = Array.from({ length: Math.ceil(tar.length / 93) }, (_, i) =>
    tar.subarray(i * 93, (i + 1) * 93),
  );
  const r = await scanTar(Readable.from(chunks));
  expect(r).toMatchObject({
    python: ["/usr/bin/python3.11"],
    barmanCloud: ["/usr/local/bin/barman-cloud-backup"],
    barman: ["/usr/bin/barman"],
    walG: ["/opt/bin/wal-g"],
    pgBasebackup: ["/opt/bin/pg_basebackup"],
    shell: ["/bin/sh"],
    libpython: ["/usr/lib/libpython3.11.so"],
    packages: parsePackages(dpkg, "dpkg"),
    fileBytes: Buffer.byteLength(dpkg),
  });
  await expect(scanTar(Readable.from([tar.subarray(0, tar.length - 512)]))).rejects.toThrow("Truncated");
});
