import { execFileSync } from "node:child_process";
import { copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { parseArgs, usage, type Cli } from "../src/cli.js";

const cli: Cli = {
  async run(invocation) {
    return { exitCode: 0, stdout: JSON.stringify(invocation) };
  },
};

describe("argument parsing", () => {
  it("parses doctor with a config file", () => {
    const parsed = parseArgs(["doctor", "--config", "/etc/sentbase-recovery/config.json"]);
    expect(parsed.command).toEqual(["doctor"]);
    expect(parsed.options.config).toBe("/etc/sentbase-recovery/config.json");
  });

  it("parses the two-word commands", () => {
    expect(parseArgs(["archive", "run"]).command).toEqual(["archive", "run"]);
    expect(parseArgs(["archive", "once"]).command).toEqual(["archive", "once"]);
    expect(parseArgs(["config", "render"]).command).toEqual(["config", "render"]);
    expect(parseArgs(["receipt", "check", "--file", "/r.json"]).command).toEqual(["receipt", "check"]);
  });

  it("collects repeated --key-env values", () => {
    const parsed = parseArgs(["verify", "--deep", "--key-env", "K1", "--key-env", "K2"]);
    expect(parsed.options.keyEnv).toEqual(["K1", "K2"]);
    expect(parsed.options.deep).toBe(true);
  });

  it("parses the restore options", () => {
    const parsed = parseArgs([
      "restore",
      "--config",
      "c.json",
      "--into-config",
      "t.json",
      "--target-time",
      "2026-12-05T10:00:00Z",
      "--allow-earlier",
    ]);
    expect(parsed.options.intoConfig).toBe("t.json");
    expect(parsed.options.targetTime).toBe("2026-12-05T10:00:00Z");
    expect(parsed.options.allowEarlier).toBe(true);
  });

  it("parses the replay budget override", () => {
    const parsed = parseArgs(["restore", "--replay-timeout-minutes", "180"]);
    expect(String(parsed.options.replayTimeoutMinutes)).toBe("180");
  });

  it("parses replicate endpoints and a prune apply", () => {
    const replicate = parseArgs(["replicate", "--from", "offsite", "--to", "second"]);
    expect(replicate.options.from).toBe("offsite");
    expect(replicate.options.to).toBe("second");
    expect(parseArgs(["prune", "--apply"]).options.apply).toBe(true);
    expect(parseArgs(["prune"]).options.apply).toBe(false);
  });

  it("parses the documented --lab flag, and defaults lab to false", () => {
    // Review round 3, P1: RUNBOOK documents `doctor --config c --lab` as the lab selection; the parser
    // refused it with `unknown option: --lab` (exit 64), so the documented two-mode contract had no flag.
    const parsed = parseArgs(["doctor", "--config", "c", "--lab"]);
    expect(parsed.command).toEqual(["doctor"]);
    expect(parsed.options.config).toBe("c");
    expect(parsed.options.lab).toBe(true);
    expect(parseArgs(["doctor", "--config", "c"]).options.lab).toBe(false);
  });

  it("refuses an unknown command and an unknown option", () => {
    expect(() => parseArgs(["frobnicate"])).toThrow(/unknown command/);
    expect(() => parseArgs(["verify", "--verbose"])).toThrow(/unknown option/);
  });

  it("refuses a command that needs a value without one", () => {
    expect(() => parseArgs(["keygen", "--out"])).toThrow(/--out needs a value/);
  });

  it("prints usage that lists every documented command", () => {
    const text = usage();
    for (const command of [
      "doctor",
      "config render",
      "keygen",
      "init",
      "archive run",
      "archive once",
      "backup run",
      "verify",
      "restore",
      "replicate",
      "prune",
      "receipt check",
    ]) {
      expect(text).toContain(command);
    }
    expect(text).not.toMatch(/deferred to stage B/i);
  });
});

describe("dispatch", () => {
  it("passes the parsed invocation through and returns its output", async () => {
    const { main } = await import("../src/cli.js");
    const result = await main(["verify", "--config", "c.json"], cli);
    expect(result.exitCode).toBe(0);
    expect(JSON.parse(result.stdout)).toMatchObject({ command: ["verify"], options: { config: "c.json" } });
  });

  it("runs the documented `doctor --config c --lab` line instead of exiting 64", async () => {
    const { main } = await import("../src/cli.js");
    const saved = process.env.SENTBASE_RECOVERY_MODE;
    delete process.env.SENTBASE_RECOVERY_MODE;
    try {
      const result = await main(["doctor", "--config", "c", "--lab"], cli);
      expect(result.exitCode).toBe(0);
      expect(JSON.parse(result.stdout)).toMatchObject({ command: ["doctor"], options: { config: "c", lab: true } });
    } finally {
      if (saved === undefined) delete process.env.SENTBASE_RECOVERY_MODE;
      else process.env.SENTBASE_RECOVERY_MODE = saved;
    }
  });

  it("refuses --lab contradicting SENTBASE_RECOVERY_MODE=image before the command runs", async () => {
    // The flag is judged by the same `parseMode` the packaged entry point uses, so the production-marker
    // refusal (covered in binding.test through `parseMode`, and in the image test inside the image) and
    // this contradiction share one code path at the CLI layer.
    const { main } = await import("../src/cli.js");
    const saved = process.env.SENTBASE_RECOVERY_MODE;
    process.env.SENTBASE_RECOVERY_MODE = "image";
    let ran = false;
    try {
      const result = await main(["doctor", "--config", "c", "--lab"], {
        async run() {
          ran = true;
          return { exitCode: 0, stdout: "" };
        },
      });
      expect(result.exitCode).toBe(3);
      expect(result.stderr).toMatch(/--lab contradicts SENTBASE_RECOVERY_MODE=image/);
      expect(ran).toBe(false);
    } finally {
      if (saved === undefined) delete process.env.SENTBASE_RECOVERY_MODE;
      else process.env.SENTBASE_RECOVERY_MODE = saved;
    }
  });

  it("maps a usage error to exit 64 without a stack trace", async () => {
    const { main } = await import("../src/cli.js");
    const result = await main(["nope"], cli);
    expect(result.exitCode).toBe(64);
    expect(result.stderr).toMatch(/unknown command/);
  });

  it("maps a thrown command error to exit 3 and terminates stderr with a newline", async () => {
    const { main } = await import("../src/cli.js");
    const result = await main(["verify"], {
      async run() {
        throw new Error("no target is reachable");
      },
    });
    expect(result.exitCode).toBe(3);
    expect(result.stderr).toBe("no target is reachable\n");
  });

  it("runs the packaged bin/sentbase-recovery.mjs under plain Node with only dist and bin present", () => {
    const pkgRoot = resolve(fileURLToPath(new URL("..", import.meta.url)));
    const repoRoot = resolve(pkgRoot, "../..");
    const stage = mkdtempSync(join(tmpdir(), "sentbase-recovery-dist-"));
    try {
      mkdirSync(join(stage, "bin"), { recursive: true });
      copyFileSync(join(pkgRoot, "bin/sentbase-recovery.mjs"), join(stage, "bin/sentbase-recovery.mjs"));
      writeFileSync(join(stage, "package.json"), JSON.stringify({ type: "module" }));
      execFileSync(
        join(repoRoot, "node_modules/.bin/tsc"),
        ["-p", join(pkgRoot, "tsconfig.json"), "--outDir", join(stage, "dist")],
        { stdio: "pipe" },
      );
      const outKey = join(stage, "key.txt");
      const stdout = execFileSync(
        process.execPath,
        [join(stage, "bin/sentbase-recovery.mjs"), "keygen", "--out", outKey],
        { encoding: "utf8" },
      );
      const parsed = JSON.parse(stdout) as { kid: string; publicKey: string };
      expect(parsed.kid).toMatch(/^[0-9a-f]{16}$/);
      expect(parsed.publicKey).toHaveLength(43);
    } finally {
      rmSync(stage, { recursive: true, force: true });
    }
  });
});
