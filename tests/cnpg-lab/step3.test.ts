import { expect, it } from "vitest";
import { pins } from "../../tools/cnpg-lab/common.js";
import { catalog } from "../../tools/cnpg-lab/admission.js";
import { imageRef, render } from "../../tools/cnpg-lab/render.js";

it("refuses a withdrawn digest for both the plain cluster and catalog", async () => {
  const p = await pins();
  p.images.find((i) => i.tag === "16-standard-bookworm")!.admission = "not-admitted";
  expect(() => render(p, "dedicated", "10.43.0.1", "172.22.0.2")).toThrow(/not admitted/);
  expect(() => catalog(p)).toThrow(/not admitted/);
});

it("accepts the D4 PostGIS and sidecar digests and refuses other plain variants", async () => {
  const p = await pins();
  const admitted = p.images.filter((i) => i.admission === "d4-admitted-python");
  expect(admitted.map((i) => i.repository + ":" + i.tag).sort()).toEqual([
    "ghcr.io/cloudnative-pg/plugin-barman-cloud-sidecar:v0.16.0",
    "ghcr.io/cloudnative-pg/postgis:16-3.4",
  ]);
  for (const pin of admitted)
    expect(imageRef(p, pin.repository, pin.tag)).toContain(pin.digest);
  const minimal = p.images.find((i) => i.tag === "16-minimal-bookworm")!;
  minimal.admission = "standard-python-free";
  expect(() => imageRef(p, minimal.repository, minimal.tag)).toThrow(/standard Python-free/);
});
