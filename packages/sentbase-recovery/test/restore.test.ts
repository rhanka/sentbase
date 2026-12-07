import { describe, expect, it } from "vitest";
import {
  parseTargetConfig,
  managedBlock,
  renderAutoConf,
  permanentAutoConf,
  restoreCommandLine,
  lostFoundArg,
  walWindowsToStage,
  classifyReplayOutcome,
  endOfWalPasses,
  historyFileFor,
  TargetConfigError,
} from "../src/restore.js";

const spool = "/var/lib/postgresql/sentbase-spool";

describe("target config", () => {
  const source = { transport: "docker" as const, container: "pg-primary", namespace: undefined, pod: undefined };
  const base = {
    transport: "docker",
    container: "pg-restore",
    pgdata: "/var/lib/postgresql/data/pgdata",
    stagingDir: "/var/lib/postgresql/staging",
  };

  it("accepts a docker target and defaults postgresOptions to an empty list", () => {
    const target = parseTargetConfig(base, source);
    expect(target.postgresOptions).toEqual([]);
    expect(target.container).toBe("pg-restore");
  });

  it("requires namespace and pod for a kubectl target", () => {
    expect(() => parseTargetConfig({ ...base, transport: "kubectl" }, source)).toThrow(TargetConfigError);
    const target = parseTargetConfig({ ...base, transport: "kubectl", namespace: "ns", pod: "pg-restore-0" }, source);
    expect(target.pod).toBe("pg-restore-0");
  });

  it("refuses a staging directory inside pgdata", () => {
    expect(() =>
      parseTargetConfig({ ...base, stagingDir: "/var/lib/postgresql/data/pgdata/staging" }, source),
    ).toThrow(/stagingDir must be outside pgdata/);
  });

  it("refuses a relative pgdata", () => {
    expect(() => parseTargetConfig({ ...base, pgdata: "data/pgdata" }, source)).toThrow(/absolute/);
  });

  it("refuses a staging path that could inject into restore_command or auto.conf", () => {
    for (const stagingDir of [
      "/var/lib/postgresql/st; rm -rf /",
      "/var/lib/postgresql/st'$()",
      "/var/lib/postgresql/st age",
      "/var/lib/postgresql/%f/st",
      "/var/lib/postgresql/../../etc",
      "/var/lib/postgresql/st\nage",
    ]) {
      expect(() => parseTargetConfig({ ...base, stagingDir }, source)).toThrow(TargetConfigError);
    }
    expect(() => restoreCommandLine("/var/lib/postgresql/st; touch /x")).toThrow(/plain absolute path/);
  });

  it("refuses a pgdata that nests the staging directory", () => {
    expect(() =>
      parseTargetConfig({ ...base, pgdata: "/var/lib/postgresql/staging/pgdata" }, source),
    ).toThrow(/pgdata must be outside stagingDir/);
  });

  it("refuses the source itself, by container or by pod, and requires source to be supplied", () => {
    expect(() => parseTargetConfig(base, undefined as unknown as typeof source)).toThrow(/source is required/);
    expect(() => parseTargetConfig(base, source)).not.toThrow();
    expect(() => parseTargetConfig({ ...base, container: "pg-primary" }, source)).toThrow(
      /same container as source/,
    );
    const kube = { transport: "kubectl" as const, container: "postgres", namespace: "ns", pod: "pg-primary-0" };
    expect(() =>
      parseTargetConfig(
        { ...base, transport: "kubectl", namespace: "ns", pod: "pg-primary-0" },
        kube,
      ),
    ).toThrow(/same pod as source/);
  });

  it("accepts server option entries without -o and refuses -o wrapping or shell metacharacters", () => {
    expect(() => parseTargetConfig({ ...base, postgresOptions: ["-o -F; rm -rf /"] }, source)).toThrow(/postgresOptions/);
    expect(() => parseTargetConfig({ ...base, postgresOptions: ["-o -F"] }, source)).toThrow(/postgresOptions/);
    expect(
      parseTargetConfig({ ...base, postgresOptions: ["-F", "-c max_connections=100", "--work_mem=4MB"] }, source)
        .postgresOptions,
    ).toEqual(["-F", "-c max_connections=100", "--work_mem=4MB"]);
  });
});

describe("lost+found", () => {
  it("passes -i lost+found only when the entry exists", () => {
    expect(lostFoundArg(["base", "lost+found", "global"])).toEqual(["-i", "lost+found"]);
    expect(lostFoundArg(["base", "global"])).toEqual([]);
  });
});

describe("recovery configuration", () => {
  it("renders the restore_command and the pinned timeline", () => {
    const block = managedBlock({
      timeline: 3,
      stagingDir: "/var/lib/postgresql/staging",
      targetTime: null,
    });
    expect(restoreCommandLine("/var/lib/postgresql/staging")).toBe(
      "restore_command = 'cp /var/lib/postgresql/staging/%f %p'",
    );
    expect(block).toContain("restore_command = 'cp /var/lib/postgresql/staging/%f %p'");
    expect(block).toContain("recovery_target_timeline = '3'");
    expect(block).toContain("hot_standby = on");
    expect(block).toContain("archive_mode = off");
    expect(block).toContain("archive_command = '/bin/false'");
    expect(block).not.toMatch(/^recovery_target_time =/m);
    expect(block).not.toMatch(/^recovery_target_action =/m);
  });

  it("adds the instant target and pause action for a target time", () => {
    const block = managedBlock({
      timeline: 1,
      stagingDir: "/s",
      targetTime: "2026-12-05T10:00:00Z",
    });
    expect(block).toContain("recovery_target_time = '2026-12-05T10:00:00+00:00'");
    expect(block).toContain("recovery_target_action = 'pause'");
  });

  it("keeps the microseconds of a PITR target instead of truncating to milliseconds", () => {
    const block = managedBlock({
      timeline: 1,
      stagingDir: "/s",
      // Two commits inside the same millisecond: the microsecond digits are what separates them.
      targetTime: "2026-12-05T10:00:00.123456Z",
    });
    expect(block).toContain("recovery_target_time = '2026-12-05T10:00:00.123456+00:00'");
    const offset = managedBlock({ timeline: 1, stagingDir: "/s", targetTime: "2026-12-05T11:00:00.5+01:00" });
    expect(offset).toContain("recovery_target_time = '2026-12-05T11:00:00.5+01:00'");
  });

  it("refuses a target time that is not an RFC 3339 instant or has too many fraction digits", () => {
    for (const bad of ["2026-12-05", "2026-12-05 10:00:00Z", "2026-12-05T10:00:00.1234567Z", "yesterday"]) {
      expect(() => managedBlock({ timeline: 1, stagingDir: "/s", targetTime: bad })).toThrow(
        /invalid recovery target time/,
      );
    }
  });

  it("keeps existing lines and replaces only the managed block", () => {
    const existing = [
      "shared_buffers = '256MB'",
      "# managed by sentbase-recovery (restore)",
      "recovery_target_time = '2026-01-01T00:00:00Z'",
      "# end sentbase-recovery (restore)",
      "work_mem = '4MB'",
    ].join("\n");
    const block = managedBlock({ timeline: 1, stagingDir: "/s", targetTime: null });
    const rendered = renderAutoConf(existing, block);
    expect(rendered).toContain("shared_buffers = '256MB'");
    expect(rendered).toContain("work_mem = '4MB'");
    expect(rendered).not.toContain("2026-01-01T00:00:00Z");
    expect(rendered.indexOf("restore_command")).toBeGreaterThan(rendered.indexOf("shared_buffers"));
    expect(rendered.split("\n").filter((line) => line.includes("# managed by sentbase-recovery (restore)"))).toHaveLength(1);
  });

  it("leaves the permanent part only, so cut-over keeps archiving off", () => {
    const permanent = permanentAutoConf(managedBlock({ timeline: 2, stagingDir: "/s", targetTime: null }));
    expect(permanent).not.toContain("restore_command");
    expect(permanent).not.toContain("recovery_target_timeline");
    expect(permanent).toContain("archive_mode = off");
    expect(permanent).toContain("archive_command = '/bin/false'");
  });

  it("keeps the settings ALTER SYSTEM had written around the managed block", () => {
    const existing = [
      "shared_preload_libraries = 'pg_stat_statements'",
      "max_connections = '200'",
      managedBlock({ timeline: 2, stagingDir: "/s", targetTime: null }),
      "ssl = 'on'",
    ].join("\n");
    const permanent = permanentAutoConf(existing);
    expect(permanent).toContain("shared_preload_libraries = 'pg_stat_statements'");
    expect(permanent).toContain("max_connections = '200'");
    expect(permanent).toContain("ssl = 'on'");
    expect(permanent.match(/archive_mode = off/g)).toHaveLength(1);
    expect(permanent.trimEnd().endsWith("# end sentbase-recovery (restore)")).toBe(true);
  });
});

describe("WAL staging window", () => {
  const segments = (indexes: number[], timeline = 1) =>
    indexes.map((index) => ({
      name: `${timeline.toString(16).toUpperCase().padStart(8, "0")}0000000${index
        .toString(16)
        .toUpperCase()
        .padStart(2, "0")}`,
      lastModified: `2026-12-05T10:${String(index).padStart(2, "0")}:00Z`,
    }));

  it("stages up to the first segment modified after the target plus thirty minutes", () => {
    const names = walWindowsToStage({
      segments: [
        { name: "000000010000000000000001", lastModified: "2026-12-05T09:50:00Z" },
        { name: "000000010000000000000002", lastModified: "2026-12-05T10:05:00Z" },
        { name: "000000010000000000000003", lastModified: "2026-12-05T10:40:00Z" },
        { name: "000000010000000000000004", lastModified: "2026-12-05T11:00:00Z" },
      ],
      targetTime: "2026-12-05T10:00:00Z",
      latest: false,
    });
    expect(names).toEqual(["000000010000000000000001", "000000010000000000000002", "000000010000000000000003"]);
  });

  it("stages every segment for latest", () => {
    const names = walWindowsToStage({
      segments: segments([1, 2, 3]),
      targetTime: null,
      latest: true,
    });
    expect(names).toHaveLength(3);
  });

  it("stages the timeline history only when the timeline is above one", () => {
    expect(historyFileFor(1)).toBeNull();
    expect(historyFileFor(3)).toBe("00000003.history");
  });

  it("never stages a segment older than the base's startSeg", () => {
    const names = walWindowsToStage({
      segments: segments([1, 2, 3]),
      targetTime: null,
      latest: true,
      startSeg: segments([2])[0]!.name,
    });
    expect(names).toEqual([segments([2])[0]!.name, segments([3])[0]!.name]);
  });

  it("refuses to compute a window with neither a target time nor latest", () => {
    expect(() => walWindowsToStage({ segments: segments([1]), targetTime: null, latest: false })).toThrow(
      /needs a recovery target time or latest/,
    );
  });

  it("refuses unparsable target and listing timestamps instead of staging everything", () => {
    const segments = [{ name: "000000010000000000000001", lastModified: "2026-12-05T09:50:00Z" }];
    expect(() => walWindowsToStage({ segments, targetTime: "not-a-time", latest: false })).toThrow(
      /invalid recovery target time/,
    );
    expect(() =>
      walWindowsToStage({
        segments: [{ name: "000000010000000000000001", lastModified: "whenever" }],
        targetTime: "2026-12-05T10:00:00Z",
        latest: false,
      }),
    ).toThrow(/invalid lastModified/);
  });
});

describe("replay outcome classification", () => {
  it("passes when the pause state was reached", () => {
    const outcome = classifyReplayOutcome({
      paused: true,
      fatal: null,
      stagedThroughTarget: true,
      hasNewerSegments: false,
    });
    expect(outcome).toEqual({ action: "promote", targetReached: "instant" });
  });

  it("widens and retries once when the window fell short and newer segments exist", () => {
    const outcome = classifyReplayOutcome({
      paused: false,
      fatal: "recovery ended before configured recovery target was reached",
      stagedThroughTarget: false,
      hasNewerSegments: true,
      alreadyWidened: false,
    });
    expect(outcome.action).toBe("widen-and-retry");
  });

  it("still widens once when a backlog made the window look complete", () => {
    // An offline archiver flushes old segments whose LastModified lands after T + 30 min.
    const outcome = classifyReplayOutcome({
      paused: false,
      fatal: "recovery ended before configured recovery target was reached",
      stagedThroughTarget: true,
      hasNewerSegments: true,
      alreadyWidened: false,
    });
    expect(outcome.action).toBe("widen-and-retry");
  });

  it("refuses to widen twice", () => {
    const outcome = classifyReplayOutcome({
      paused: false,
      fatal: "recovery ended before configured recovery target was reached",
      stagedThroughTarget: true,
      hasNewerSegments: true,
      alreadyWidened: true,
    });
    expect(outcome.action).toBe("end-of-wal");
  });

  it("replays without the target when everything was already staged", () => {
    const outcome = classifyReplayOutcome({
      paused: false,
      fatal: "recovery ended before configured recovery target was reached",
      stagedThroughTarget: true,
      hasNewerSegments: false,
      alreadyWidened: true,
    });
    expect(outcome.action).toBe("end-of-wal");
  });

  it("refuses on any other fatal message", () => {
    const outcome = classifyReplayOutcome({
      paused: false,
      fatal: "FATAL: archive contains no such file",
      stagedThroughTarget: true,
      hasNewerSegments: false,
    });
    expect(outcome.action).toBe("refuse");
  });

  it("classifies end-of-wal as a pass only when the archive reaches the target", () => {
    expect(
      endOfWalPasses({
        targetTime: "2026-12-05T10:00:00Z",
        newestSegmentAt: "2026-12-05T10:05:00Z",
        heartbeat: null,
        timeline: 1,
      }),
    ).toBe(true);
    expect(
      endOfWalPasses({ targetTime: "2026-12-05T10:00:00Z", newestSegmentAt: null, heartbeat: null, timeline: 1 }),
    ).toBe(false);
    expect(
      endOfWalPasses({
        targetTime: "2026-12-05T10:00:00Z",
        newestSegmentAt: "2026-12-05T09:00:00Z",
        heartbeat: { checkedAt: "2026-12-05T10:01:00Z", unarchivedBytes: 0, timeline: 1 },
        timeline: 1,
      }),
    ).toBe(true);
    expect(
      endOfWalPasses({
        targetTime: "2026-12-05T10:00:00Z",
        newestSegmentAt: "2026-12-05T09:00:00Z",
        heartbeat: { checkedAt: "2026-12-05T10:01:00Z", unarchivedBytes: 4096, timeline: 1 },
        timeline: 1,
      }),
    ).toBe(false);
  });

  it("refuses an end-of-wal pass while segments wait in the spool", () => {
    expect(
      endOfWalPasses({
        targetTime: "2026-12-05T10:00:00Z",
        newestSegmentAt: "2026-12-05T09:00:00Z",
        heartbeat: { checkedAt: "2026-12-05T10:01:00Z", unarchivedBytes: 0, spoolDepth: 3, timeline: 1 },
        timeline: 1,
      }),
    ).toBe(false);
  });

  it("refuses an end-of-wal pass on a degraded target or another timeline", () => {
    expect(
      endOfWalPasses({
        targetTime: "2026-12-05T10:00:00Z",
        newestSegmentAt: null,
        heartbeat: {
          checkedAt: "2026-12-05T10:01:00Z",
          unarchivedBytes: 0,
          degradedTargets: ["offsite"],
          timeline: 1,
        },
        timeline: 1,
      }),
    ).toBe(false);
    expect(
      endOfWalPasses({
        targetTime: "2026-12-05T10:00:00Z",
        newestSegmentAt: null,
        heartbeat: { checkedAt: "2026-12-05T10:01:00Z", unarchivedBytes: 0, timeline: 1 },
        timeline: 2,
      }),
    ).toBe(false);
    // Missing timeline at runtime must fail closed.
    expect(
      endOfWalPasses({
        targetTime: "2026-12-05T10:00:00Z",
        newestSegmentAt: null,
        heartbeat: {
          checkedAt: "2026-12-05T10:01:00Z",
          unarchivedBytes: 0,
          timeline: undefined as unknown as number,
        },
        timeline: 1,
      }),
    ).toBe(false);
  });

  it("refuses to judge an end-of-wal pass against an unparsable target", () => {
    expect(() =>
      endOfWalPasses({ targetTime: "not-a-time", newestSegmentAt: null, heartbeat: null, timeline: 1 }),
    ).toThrow(/invalid recovery target time/);
  });
});
