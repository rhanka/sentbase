import { describe, expect, it } from "vitest";
import {
  validateRecoveryPins,
  type RecoveryPins,
  PINS_FILE,
  receiptsDir,
  scenarioIds,
  runScenarios,
  type ScenarioContext,
} from "../../tools/recovery-lab/common.js";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../../", import.meta.url));

describe("recovery lab pins", () => {
  it("records s5cmd as a release asset with a real sha256", () => {
    const pins = JSON.parse(readFileSync(join(root, PINS_FILE), "utf8")) as RecoveryPins;
    expect(pins.s5cmd.version).toMatch(/^v\d+\.\d+\.\d+$/);
    expect(pins.s5cmd.url).toMatch(/^https:\/\/github\.com\/peak\/s5cmd\/releases\/download\//);
    expect(pins.s5cmd.sha256).toMatch(/^[0-9a-f]{64}$/);
    expect(pins.s5cmd.license).toBe("MIT");
    expect(pins.s5cmd.admission).toBe("pending-lot-0.2-closure");
  });

  it("does not duplicate the image digests it reads from the CNPG lab", () => {
    const pins = JSON.parse(readFileSync(join(root, PINS_FILE), "utf8")) as RecoveryPins;
    expect(pins.imagesFrom).toBe("tools/cnpg-lab/versions.json");
    expect(pins).not.toHaveProperty("images");
  });

  it("refuses an asset without an allowed licence or a full digest", () => {
    const bad = {
      ...JSON.parse(readFileSync(join(root, PINS_FILE), "utf8")),
      s5cmd: { version: "v2.2.2", url: "https://example.invalid/x", sha256: "abc", license: "GPL-3.0", admission: "lab-only" },
    } as RecoveryPins;
    expect(() => validateRecoveryPins(bad)).toThrow();
  });
});

describe("scenario suite", () => {
  it("lists the scenarios of the design, including the optional-target one", () => {
    const ids = scenarioIds();
    for (const id of ["S1", "S2", "S3", "S4", "S5", "S6", "S7", "S8", "S9", "S11", "S12", "S13", "S14", "S15"]) {
      expect(ids).toContain(id);
    }
    expect(ids).not.toContain("S10");
  });

  it("writes one receipt per scenario and stops after a failure", async () => {
    const written: string[] = [];
    const context: ScenarioContext = {
      async run(id) {
        if (id === "S3") throw new Error("freshness did not degrade");
        return { pass: true, detail: {} };
      },
      async receipt(id) {
        written.push(id);
      },
    };
    const result = await runScenarios(context);
    expect(result.passed).toEqual(["S1", "S2"]);
    expect(result.failed).toEqual([{ id: "S3", reason: "freshness did not degrade" }]);
    expect(written).toEqual(["S1", "S2"]);
    expect(result.exitCode).toBe(1);
  });

  it("puts receipts in tmp/recovery-lab so they stay out of the repo", () => {
    expect(receiptsDir()).toMatch(/^tmp\/recovery-lab\/receipts$/);
  });
});

describe("lab entry point", () => {
  it("does not dispatch, report usage or set an exit code when imported", async () => {
    const before = process.exitCode;
    const lab = await import("../../tools/recovery-lab/lab.js");
    expect(typeof lab.downloadS5cmd).toBe("function");
    expect(process.exitCode).toBe(before);
  });

  it("refuses lab-recovery-up fail-closed in stage A without touching docker", async () => {
    const lab = await import("../../tools/recovery-lab/lab.js");
    await expect(lab.up()).rejects.toThrow(/deferred to stage B/i);
  });
});
