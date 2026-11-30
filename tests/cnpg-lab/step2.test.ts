import { expect, it } from "vitest";
import { childEnv, config, pins } from "../../tools/cnpg-lab/common.js";
import { createArgs } from "../../tools/cnpg-lab/k3d.js";
import { render } from "../../tools/cnpg-lab/render.js";

it("targets the named k3d cluster and prevents default kubeconfig updates", () => {
  const args = createArgs("image@digest", "identity=lab");
  expect(args.slice(0, 3)).toEqual(["cluster", "create", "sentbase-cnpg-lab"]);
  for (const [flag, value] of Object.entries({
    "--servers": "1",
    "--agents": "2",
    "--api-port": "127.0.0.1:16443",
    "--image": "image@digest",
    "--runtime-label": "identity=lab@all",
  }))
    expect(args.slice(args.indexOf(flag), args.indexOf(flag) + 2)).toEqual([flag, value]);
  expect(args.filter((arg) => arg.includes("kubeconfig"))).toEqual([
    "--kubeconfig-update-default=false",
    "--kubeconfig-switch-context=false",
  ]);
  expect(args).not.toContain("--context");
  expect(childEnv.KUBECONFIG).toBe(config);
});

it("renders each tenant's allow before its catch-all reject", async () => {
  const { items } = render(await pins(), "pool", "10.43.0.1", "172.22.0.2");
  expect(items).toContainEqual(
    expect.objectContaining({
      kind: "Cluster",
      spec: expect.objectContaining({
        imageName: expect.stringMatching(/:17-standard-bookworm@sha256:[0-9a-f]{64}$/),
        enableSuperuserAccess: false,
        postgresql: {
          pg_hba: [
            "hostssl db_a role_a all scram-sha-256",
            "host all role_a all reject",
            "hostssl db_b role_b all scram-sha-256",
            "host all role_b all reject",
            "host all all all reject",
          ],
        },
      }),
    }),
  );
  for (const t of ["a", "b"])
    expect(items).toContainEqual(
      expect.objectContaining({
        kind: "Database",
        spec: { name: "db_" + t, owner: "role_" + t, cluster: { name: "pool" } },
      }),
    );
});

it("rejects broad API egress in the dedicated render", async () => {
  const p = await pins();
  expect(() => render(p, "dedicated", "0.0.0.0/0", "172.22.0.2")).toThrow();
});
