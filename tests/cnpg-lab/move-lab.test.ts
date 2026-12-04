import { setTimeout as sleep } from "node:timers/promises";
import { expect, it, vi } from "vitest";
import * as lab from "../../tools/cnpg-lab/common.js";
import * as fixtures from "../../tools/cnpg-lab/move-fixtures.js";
import { runMoveLab } from "../../tools/cnpg-lab/move-lab.js";
import { sites } from "../../tools/cnpg-lab/move.js";

vi.mock("node:timers/promises", () => ({ setTimeout: vi.fn(async () => {}) }));

it("records move measurements using the same sibling session for load and activity", async () => {
  const kube = vi.fn(async (...args: string[]) => args.join(" "));
  const exec = vi.fn(async (...args: string[]) => args.includes("psql") ? "1" : "");
  const session = { exec, upload: vi.fn(), download: vi.fn() };
  const sessions = vi.fn();
  const unexpectedFixture = async () => { throw Error("Measurement attempted to modify a database fixture"); };
  vi.spyOn(fixtures, "fixtures").mockReturnValue({
    kube, init: unexpectedFixture, releaseLegacy: unexpectedFixture, legacy: unexpectedFixture,
    cluster: unexpectedFixture, database: unexpectedFixture, fence: unexpectedFixture,
    hba: unexpectedFixture, addMergeRoles: unexpectedFixture,
  });
  vi.spyOn(fixtures, "grantMovePod").mockReturnValue(vi.fn());
  vi.spyOn(fixtures, "moveClients").mockImplementation((_installer, _grant, _major, approved) =>
    async (role, action, endpoints) => {
      if (approved[0] !== sites.sibling) throw Error("Endpoint outside the approved move");
      sessions(role, endpoints);
      return action(session);
    });
  const write = vi.spyOn(lab, "atomic").mockResolvedValue(undefined);
  try {
    await runMoveLab(["measure", "--kubeconfig", lab.config, "--context", lab.context]);
    expect(sessions).toHaveBeenCalledExactlyOnceWith("sibling", [sites.sibling]);
    expect(vi.mocked(sleep)).toHaveBeenCalledExactlyOnceWith(35000);
    expect(exec.mock.calls).toEqual([
      expect.arrayContaining(["PGUSER=sibling", "sh", expect.stringContaining("pgbench")]),
      expect.arrayContaining(["PGUSER=sibling", "psql", expect.stringContaining("application_name='measure-load'")]),
    ]);
    expect(kube.mock.calls.filter(([verb, kind]) => verb === "top" && kind === "pods")).toHaveLength(2);
    expect(write).toHaveBeenCalledTimes(1);
    const [path, receipt] = write.mock.calls[0]!;
    expect(path).toMatch(/\/move-metrics\.json$/);
    expect(JSON.parse(String(receipt))).toMatchObject({
      active: "1", baseline: "top pods -A --containers", loaded: "top pods -A --containers",
      requests: expect.stringContaining("CPU:.spec.containers"), nodeUsage: "top nodes",
      footprint: { pods: [expect.stringContaining("get pods -A")], pvc: [expect.stringContaining("get pvc -A")] },
    });
  } finally {
    vi.restoreAllMocks();
  }
});
