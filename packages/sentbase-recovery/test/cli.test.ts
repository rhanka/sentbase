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

  it("parses replicate endpoints and a prune apply", () => {
    const replicate = parseArgs(["replicate", "--from", "offsite", "--to", "second"]);
    expect(replicate.options.from).toBe("offsite");
    expect(replicate.options.to).toBe("second");
    expect(parseArgs(["prune", "--apply"]).options.apply).toBe(true);
    expect(parseArgs(["prune"]).options.apply).toBe(false);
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
    expect(text).toMatch(/stage A/i);
    expect(text).toMatch(/deferred to stage B/i);
  });
});

describe("dispatch", () => {
  it("passes the parsed invocation through and returns its output", async () => {
    const { main } = await import("../src/cli.js");
    const result = await main(["verify", "--config", "c.json"], cli);
    expect(result.exitCode).toBe(0);
    expect(JSON.parse(result.stdout)).toMatchObject({ command: ["verify"], options: { config: "c.json" } });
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
});
