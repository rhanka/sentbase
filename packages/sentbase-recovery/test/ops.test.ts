import { describe, expect, it } from "vitest";
import { doctor, type DoctorInput } from "../src/doctor.js";
import { planPrune, pruneCandidates } from "../src/prune.js";
import { planReplicate } from "../src/replicate.js";
import type { BaseBackupRecord, ListEntry } from "../src/verify.js";

const base: BaseBackupRecord = {
  backupId: "20261205T100000Z-1a2b",
  systemIdentifier: "7411",
  timeline: 1,
  walSegmentSize: 16 * 1024 ** 2,
  startLsn: "0/3000028",
  stopLsn: "0/3000100",
  startSeg: "0",
  stopSeg: "1",
  startTime: "2026-12-05T10:00:00Z",
  stopTime: "2026-12-05T10:05:00Z",
  uncompressedBytes: 1024,
  parts: [{ name: "part-00000.zst.sbenc", plaintextBytes: 1024, ciphertextBytes: 1100, sha256: "abc" }],
  kid: null,
  toolVersion: "0.1.0",
};

function doctorInput(overrides: Partial<DoctorInput> = {}): DoctorInput {
  return {
    nodeVersion: "22.15.0",
    hasZstd: true,
    binaries: { s5cmd: true, kubectl: true, pgBasebackup: true },
    execUid: 0,
    privilegeHelpers: ["su-exec", "gosu"],
    walSegmentSize: 16 * 1024 ** 2,
    tablespaces: 0,
    spoolInsidePgdata: false,
    spoolFreeBytes: 40 * 16 * 1024 ** 2,
    dataChecksums: true,
    failureDomainOk: true,
    ...overrides,
  };
}

describe("doctor", () => {
  it("passes a complete environment", () => {
    const report = doctor(doctorInput());
    expect(report.findings.filter((f) => f.level !== 0)).toEqual([]);
    expect(report.exitCode).toBe(0);
  });

  it("warns as a structured finding when data_checksums is off", () => {
    const report = doctor(doctorInput({ dataChecksums: false }));
    const finding = report.findings.find((f) => f.check === "data_checksums");
    expect(finding?.level).toBe(2);
    expect(finding?.detail).toMatch(/silent/);
    expect(report.exitCode).toBe(2);
  });

  it("refuses an old Node, a missing zstd, a missing binary and an unprivileged failure-domain rule", () => {
    const report = doctor(
      doctorInput({
        nodeVersion: "22.14.0",
        hasZstd: false,
        binaries: { s5cmd: false, kubectl: false, pgBasebackup: true },
        failureDomainOk: false,
      }),
    );
    expect(report.exitCode).toBe(3);
    const checks = report.findings.map((f) => f.check);
    expect(checks).toContain("node");
    expect(checks).toContain("zstd");
    expect(checks).toContain("binaries");
    expect(checks).toContain("failure-domain");
  });

  it("refuses a spool inside pgdata, several tablespaces and an unknown uid", () => {
    const report = doctor(
      doctorInput({ spoolInsidePgdata: true, tablespaces: 2, execUid: 1000, privilegeHelpers: [] }),
    );
    expect(report.exitCode).toBe(3);
    const checks = report.findings.map((f) => f.check);
    expect(checks).toContain("spool");
    expect(checks).toContain("tablespaces");
    expect(checks).toContain("privilege");
  });

  it("prints the spool free space as a number of segments", () => {
    const report = doctor(doctorInput({ spoolFreeBytes: 40 * 16 * 1024 ** 2 }));
    const finding = report.findings.find((f) => f.check === "spool-space");
    expect(finding?.detail).toMatch(/40 segments/);
  });

  it("accepts the postgres uid of a Debian or CloudNativePG image", () => {
    for (const postgresUid of [999, 26]) {
      const report = doctor(doctorInput({ execUid: postgresUid, postgresUid, privilegeHelpers: [] }));
      expect(report.findings.map((f) => f.check)).not.toContain("privilege");
    }
  });

  it("reads user tablespaces only, so a default cluster passes", () => {
    // The query already counts user tablespaces; a default cluster reports 0 and passes.
    const report = doctor(doctorInput({ tablespaces: 0 }));
    expect(report.findings.map((f) => f.check)).not.toContain("tablespaces");
  });
});

describe("prune", () => {
  const objects: ListEntry[] = [
    { name: "acme/prod/v1/base/a/backup.json", bytes: 1, lastModified: "2026-12-01T00:00:00Z" },
    { name: "acme/prod/v1/base/b/backup.json", bytes: 1, lastModified: "2026-12-05T00:00:00Z" },
    { name: "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc", bytes: 1, lastModified: "2026-12-01T00:00:00Z" },
    { name: "acme/prod/v1/wal/00000001/000000010000000000000009.zst.sbenc", bytes: 1, lastModified: "2026-12-05T00:00:00Z" },
    { name: "acme/prod/v1/probes/2026-11-01-old", bytes: 1, lastModified: "2026-11-01T00:00:00Z" },
    { name: "acme/prod/v1/status/archiver.json", bytes: 1, lastModified: "2026-12-05T00:00:00Z" },
  ];

  it("never removes WAL at or after the oldest retained base's startSeg", () => {
    const plan = planPrune({
      prefix: "acme/prod/v1/",
      objects,
      records: [{ ...base, startSeg: "5" }],
      retention: 1,
      now: Date.parse("2026-12-05T12:00:00Z"),
    });
    const wal = plan.removals.filter((name) => name.includes("/wal/"));
    expect(wal).toEqual(["acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc"]);
    expect(plan.kept).toContain("acme/prod/v1/wal/00000001/000000010000000000000009.zst.sbenc");
    expect(plan.removals).not.toContain("acme/prod/v1/status/archiver.json");
  });

  it("plans without applying by default", () => {
    const plan = planPrune({
      prefix: "acme/prod/v1/",
      objects,
      records: [base],
      retention: 7,
      now: Date.parse("2026-12-05T12:00:00Z"),
    });
    expect(plan.apply).toBe(false);
  });

  it("removes a stale incomplete base but keeps a fresh one", () => {
    const fresh: ListEntry[] = [
      { name: "acme/prod/v1/base/c/part-00000.zst.sbenc", bytes: 1, lastModified: "2026-12-05T11:00:00Z" },
      { name: "acme/prod/v1/base/d/part-00000.zst.sbenc", bytes: 1, lastModified: "2026-12-01T00:00:00Z" },
    ];
    const plan = planPrune({
      prefix: "acme/prod/v1/",
      objects: fresh,
      records: [],
      retention: 7,
      now: Date.parse("2026-12-05T12:00:00Z"),
    });
    expect(plan.removals.some((name) => name.includes("/base/d/"))).toBe(true);
    expect(plan.removals.some((name) => name.includes("/base/c/"))).toBe(false);
  });

  it("removes probes older than 24 h only", () => {
    const plan = planPrune({
      prefix: "acme/prod/v1/",
      objects,
      records: [base],
      retention: 7,
      now: Date.parse("2026-12-05T12:00:00Z"),
    });
    expect(plan.removals).toContain("acme/prod/v1/probes/2026-11-01-old");
  });

  it("splits a listing into the objects a prune decision needs", () => {
    const candidate = pruneCandidates("acme/prod/v1/", objects);
    expect(candidate.bases.map((entry) => entry.backupId).sort()).toEqual(["a", "b"]);
    expect(candidate.probes).toHaveLength(1);
  });

  it("reads the log-file rollover with the cluster's own segment size", () => {
    // 16 MiB segments put 256 per 4 GiB log file, so log 0 seg 0xff is index 255 (below startSeg 256)
    // and log 1 seg 0x00 / 0x01 are indices 256 / 257 (inside the recovery window).
    const rollover: ListEntry[] = [
      { name: "acme/prod/v1/wal/00000001/0000000100000000000000FF.zst.sbenc", bytes: 1, lastModified: "2026-11-01T00:00:00Z" },
      { name: "acme/prod/v1/wal/00000001/000000010000000100000000.zst.sbenc", bytes: 1, lastModified: "2026-12-05T00:00:00Z" },
      { name: "acme/prod/v1/wal/00000001/000000010000000100000001.zst.sbenc", bytes: 1, lastModified: "2026-12-05T00:00:00Z" },
    ];
    const plan = planPrune({
      prefix: "acme/prod/v1/",
      objects: rollover,
      records: [{ ...base, startSeg: "256" }],
      retention: 1,
      now: Date.parse("2026-12-05T12:00:00Z"),
    });
    expect(plan.removals).toEqual(["acme/prod/v1/wal/00000001/0000000100000000000000FF.zst.sbenc"]);
    expect(plan.kept).toEqual([
      "acme/prod/v1/wal/00000001/000000010000000100000000.zst.sbenc",
      "acme/prod/v1/wal/00000001/000000010000000100000001.zst.sbenc",
    ]);
  });

  it("keeps a .history file instead of throwing on its non-numeric name", () => {
    const history: ListEntry[] = [
      { name: "acme/prod/v1/wal/00000002/00000002.history.zst.sbenc", bytes: 1, lastModified: "2026-11-01T00:00:00Z" },
    ];
    const plan = planPrune({
      prefix: "acme/prod/v1/",
      objects: history,
      records: [base],
      retention: 1,
      now: Date.parse("2026-12-05T12:00:00Z"),
    });
    expect(plan.kept).toEqual(["acme/prod/v1/wal/00000002/00000002.history.zst.sbenc"]);
    expect(plan.reasons["acme/prod/v1/wal/00000002/00000002.history.zst.sbenc"]).toMatch(/no position/);
  });
});

describe("replicate", () => {
  const source: ListEntry[] = [
    { name: "acme/prod/v1/base/a/part-00000.zst.sbenc", bytes: 10, lastModified: "2026-12-05T00:00:00Z" },
    { name: "acme/prod/v1/wal/00000001/000000010000000000000001.zst.sbenc", bytes: 20, lastModified: "2026-12-05T00:00:00Z" },
    { name: "acme/prod/v1/status/archiver.json", bytes: 30, lastModified: "2026-12-05T00:00:00Z" },
  ];

  it("copies what the destination lacks, as ciphertext", () => {
    const plan = planReplicate({ source, destination: [], prefix: "acme/prod/v1/" });
    expect(plan.copies).toHaveLength(3);
    expect(plan.conflicts).toEqual([]);
  });

  it("skips what is already there with the same size", () => {
    const plan = planReplicate({ source, destination: [source[0]!], prefix: "acme/prod/v1/" });
    expect(plan.skips).toEqual(["acme/prod/v1/base/a/part-00000.zst.sbenc"]);
  });

  it("never overwrites an object present with another size", () => {
    const plan = planReplicate({
      source,
      destination: [{ ...source[0]!, bytes: 11 }],
      prefix: "acme/prod/v1/",
    });
    expect(plan.conflicts[0]).toMatchObject({ name: source[0]!.name, sourceBytes: 10, destinationBytes: 11 });
    expect(plan.copies).not.toContain(source[0]!.name);
  });

  it("copies the completion marker last so a partial replication never looks complete", () => {
    const ordered: ListEntry[] = [
      { name: "acme/prod/v1/base/a/backup.json.sbenc", bytes: 5, lastModified: "2026-12-05T00:00:00Z" },
      { name: "acme/prod/v1/base/a/backup.json", bytes: 5, lastModified: "2026-12-05T00:00:00Z" },
      { name: "acme/prod/v1/base/a/part-00001.zst.sbenc", bytes: 11, lastModified: "2026-12-05T00:00:00Z" },
      { name: "acme/prod/v1/base/a/part-00000.zst.sbenc", bytes: 10, lastModified: "2026-12-05T00:00:00Z" },
      {
        name: "acme/prod/v1/wal/00000001/000000010000000000000001.00000028.backup.zst.sbenc",
        bytes: 7,
        lastModified: "2026-12-05T00:00:00Z",
      },
    ];
    const plan = planReplicate({ source: ordered, destination: [], prefix: "acme/prod/v1/" });
    expect(plan.copies).toEqual([
      "acme/prod/v1/base/a/backup.json",
      "acme/prod/v1/base/a/part-00000.zst.sbenc",
      "acme/prod/v1/base/a/part-00001.zst.sbenc",
      "acme/prod/v1/wal/00000001/000000010000000000000001.00000028.backup.zst.sbenc",
      "acme/prod/v1/base/a/backup.json.sbenc",
    ]);
  });
});
