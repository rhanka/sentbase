import { describe, expect, it, vi } from "vitest";
import { writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { withArchiveDirectory } from "@sentropic/opendb-cloudnative/tenant";
import { filterToc, sites, TenantMove, verifySeal, type Seal } from "../../tools/cnpg-lab/move.js";
import { run } from "../../tools/cnpg-lab/common.js";

describe("tenant move gates", () => {
  const before: Seal = {
    lsn: "A/FFFFFFFE",
    commits: "9",
    tuples: "15/2/0",
    reset: null,
    limit: 0,
    writers: 0,
    prepared: 0,
    maxPrepared: "0",
    ddl: "d".repeat(64),
    sequences: "e".repeat(64),
  };
  it("keeps user ACLs and removes pre-created extension data and ACLs", () => {
    const entries = [
      "6; 3079 12 EXTENSION - postgis",
      "88; 0 0 COMMENT - EXTENSION postgis",
      "9; 1259 29 TABLE public extension_events app",
      "22; 0 2 TABLE DATA public spatial_ref_sys postgres",
      "97; 0 0 ACL public TABLE extension_events app",
      "98; 0 0 ACL - EXTENSION postgis app",
      "99; 0 0 ACL public TABLE spatial_ref_sys postgres",
    ];
    expect(filterToc(entries.join("\n"))).toBe([entries[2], entries[4]].join("\n"));
    expect(() => filterToc("; header only")).toThrow();
  });
  it("accepts sibling WAL and read transactions across a WAL segment boundary", () => {
    expect(() => verifySeal(before, { ...before, lsn: "B/1", commits: "12" })).not.toThrow();
  });
  it.each([
    { writers: 1 },
    { limit: -1 },
    { prepared: 1 },
    { maxPrepared: "1" },
    { reset: "new epoch" },
    { tuples: "16/2/0" },
    { ddl: "b".repeat(64) },
    { lsn: "bad" },
    { lsn: "A/12" },
    { commits: "8" },
  ])("rejects ambiguous or changed source samples %j", (delta) => {
    expect(() => verifySeal(before, { ...before, ...delta })).toThrow();
  });
  it("refuses an existing user table before starting a restore", async () => {
    const kube = vi.fn(async () => "3; 1259 42 TABLE public previous_copy moving");
    const tenant = new TenantMove((_role, use) => use({ exec: kube, download: vi.fn(), upload: vi.fn() }));
    await expect(tenant.empty(sites.single)).rejects.toThrow("Occupied target refused: single-rw/moving");
    expect(kube).toHaveBeenCalledTimes(1);
  });
  it("rejects prepared transactions at precheck", async () => {
    const tenant = new TenantMove((_role, use) =>
      use({ exec: async () => "2|1", download: vi.fn(), upload: vi.fn() }),
    );
    await expect(tenant.precheck(sites.pool)).rejects.toThrow("Prepared transactions prevent fencing");
  });
  it("rejects a mismatched target before updating the route", async () => {
    const tenant = new TenantMove(async () => {
      throw Error("Unexpected Kubernetes operation");
    });
    vi.spyOn(tenant, "routed").mockResolvedValue(sites.pool);
    vi.spyOn(tenant, "snapshot").mockResolvedValue("different synthetic contents");
    await expect(tenant.switch("moving", sites.pool, sites.single, { after: before, sourceContent: "a".repeat(64) })).rejects.toThrow(
      "Post-restore comparison failed",
    );
  });
  it("scans each endpoint once and holds the source seal through a switch to a renamed owner", async () => {
    await withArchiveDirectory(tmpdir(), async scratch => {
      const hash = "a".repeat(64);
      const source = sites.pool, target = { ...sites.single, owner: "app_fresh_slot" };
      await writeFile(join(scratch, source.owner + "-route.json"), JSON.stringify(source));
      const tenant = new TenantMove((_role, use) => use({
        exec: async (command, ...args) => {
          if (command === "sha256sum") return hash + "  db.dump";
          if (command === "stat") return "10";
          if (command === "pg_restore") return "9; 1259 29 TABLE public app_data moving";
          if (args.includes("pg_dump")) return "";
          throw Error("Unexpected client call");
        },
        download: async () => "", upload: async () => "",
      }), scratch);
      const snapshot = vi.spyOn(tenant, "snapshot").mockResolvedValue(hash);
      const seal = vi.spyOn(tenant, "seal").mockResolvedValue(before);
      await tenant.withDump(source, target, async archive => {
        expect(archive.sourceContent).toBe(hash);
        expect(await tenant.switch(source.owner, source, target, archive)).toBe(hash);
      });
      expect(await tenant.routed(source.owner)).toEqual(target);
      expect(snapshot.mock.calls).toEqual([[source], [target]]);
      expect(seal.mock.calls).toEqual([[source], [source], [source]]);
    });
  });
  it("suppresses subprocess output, even when a failing command echoes a credential canary", async () => {
    const error = await run("sh", ["-c", "echo CREDENTIAL_CANARY >&2; exit 3"]).catch((e: Error) => e);
    expect(String(error)).toContain("failed");
    expect(String(error)).not.toContain("CREDENTIAL_CANARY");
  });
});
