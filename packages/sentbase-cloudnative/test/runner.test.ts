import { createHash } from "node:crypto";
import { expect, it, vi } from "vitest";
import type {
  CheckResult, DrillEvidence, EvidenceManifest, ObjectMetadata, ObjectStorePort, SecretHandle, SqlPort, TenantJobPort,
} from "@sentropic/sentbase-cloudnative/contracts";
import { createTenantOpsRunner, type Seal } from "@sentropic/sentbase-cloudnative/tenant";

const sha = (s: string) => createHash("sha256").update(s).digest("hex");
const hash = sha("dump bytes");
const op = { operationId: "move-381", planDigest: sha("approved plan") };
const handle = (purpose: string) => ({ purpose, canary: "CREDENTIAL_CANARY" }) as unknown as SecretHandle;
const db = { host: "db-rw.geo.svc", database: "maps" };
const act = { ...op, db, credential: handle("read") };
const prefix = { bucket: "archives", prefix: "geo/maps/" };
const remote = { ...prefix, key: "geo/maps/001.dump" };
const manifestKey = { ...prefix, key: "geo/maps/drills/001.json" };
const archive = { localFile: "/work/001.dump", remote, storageCredential: handle("upload") };
const storage = { ...op, prefix, credential: handle("restore") };
const seal: Seal = {
  lsn: "A/10", commits: "100", tuples: "8/0/0", reset: null, limit: 0, writers: 0, prepared: 0, maxPrepared: "0",
  ddl: sha("DDL"), sequences: sha("sequences"),
};
const probe = { databaseBytes: 500, connections: 4, oldestTransactionSeconds: null, extensions: ["postgis"] };

function memoryTenant() {
  let time = Date.parse("2026-11-30T02:00:00Z");
  const clock = { now: () => new Date(time) };
  const sql = {
    read: vi.fn<SqlPort["read"]>(async (_db, check): Promise<CheckResult> => ({
      passed: true, evidenceHash: hash, ...(check === "probe" && { probe }), ...(check === "seal" && { seal }),
    })),
    terminateSessions: vi.fn<SqlPort["terminateSessions"]>(async () => ({ terminated: 1, remaining: 0 })),
    setDatabaseParameters: vi.fn<SqlPort["setDatabaseParameters"]>(async () => ({ passed: true, evidenceHash: hash })),
  };
  const jobs = { run: vi.fn<TenantJobPort["run"]>(async () => ({ exitCode: 0, durationMs: 5, artifactSha256: hash })) };
  const objects = new Map<string, ObjectMetadata>();
  const documents = new Map<string, EvidenceManifest>();
  const objectStore = {
    transfer: vi.fn<ObjectStorePort["transfer"]>(async copy => {
      const { remote } = copy;
      if (copy.direction === "upload") {
        const manifest = "manifest" in copy ? copy.manifest : undefined;
        const body = manifest ? JSON.stringify(manifest) : "dump bytes";
        if (manifest) documents.set(remote.key, manifest);
        objects.set(remote.key, {
          key: remote,
          bytes: Buffer.byteLength(body),
          sha256: "sha256" in copy && copy.sha256 ? copy.sha256 : sha(body),
          lastModified: clock.now().toISOString(),
        });
      }
      const saved = objects.get(remote.key)!;
      return { bytes: saved.bytes, sha256: saved.sha256!, durationMs: 1 };
    }),
    list: vi.fn<ObjectStorePort["list"]>(async p => [...objects.values()].filter(o =>
      o.key.bucket === p.bucket && o.key.key.startsWith(p.prefix) && (!p.suffix || o.key.key.endsWith(p.suffix)))),
    head: vi.fn<ObjectStorePort["head"]>(async k => objects.get(k.key) ?? null),
    readManifest: vi.fn<ObjectStorePort["readManifest"]>(async k => documents.get(k.key) ?? null),
  };
  return { runner: createTenantOpsRunner({ sql, jobs, clock, objectStore }), sql, jobs, objectStore, objects, documents,
    advance: (ms: number) => { time += ms; } };
}
it("returns typed private SQL observations and keeps only hashes in step outcomes", async () => {
  const { runner, sql } = memoryTenant();
  expect((await runner.probe(act)).observation?.probe).toEqual(probe);
  expect((await runner.precheck(act)).execution.outcome).toBe("observed");
  const result = await runner.seal(act);
  expect(result.observation?.seal).toEqual(seal);
  expect(result.execution).toEqual({ ...op, stepId: "seal", outcome: "observed", metadataHashes: [hash], observedRefs: [] });
  expect(() => runner.verifyFreezeUnbroken(result.observation!.seal!, { ...seal, commits: "101" })).not.toThrow();
  expect(() => runner.verifyFreezeUnbroken(seal, { ...seal, tuples: "8/1/0" })).toThrow();
  expect((await runner.postcheck(act, hash)).execution.outcome).toBe("observed");
  expect((await runner.postcheck(act, sha("other"))).execution.outcome).toBe("refused");
  expect(sql.read.mock.calls.map(args => args[1])).toEqual(["probe", "precheck", "seal", "postcheck", "postcheck"]);
  expect(sql.read.mock.calls.every(args => args[0] === db && args[2] === act.credential)).toBe(true);
  sql.read.mockResolvedValueOnce({ passed: true, evidenceHash: hash, seal: { ...seal, writers: 1 } });
  expect((await runner.seal(act)).execution.outcome).not.toBe("observed");
  sql.read.mockRejectedValueOnce(new Error("CREDENTIAL_CANARY"));
  const failure = await runner.probe(act);
  expect(failure.execution.outcome).toBe("failed");
  expect(JSON.stringify(failure)).not.toContain("CANARY");
});
it("can bind only a SQL probe or only the permitted physical-backup projection", async () => {
  const { sql } = memoryTenant();
  const probeOnly = createTenantOpsRunner({ sql: { read: sql.read } });
  expect((await probeOnly.probe(act)).observation?.probe).toEqual(probe);
  expect((await probeOnly.dump(act, archive)).outcome).toBe("refused");
  const cluster = { kind: "Cluster" as const, namespace: "geo-preprod", name: "geo" };
  let archived = true;
  const time = new Date("2026-11-28T12:00:00Z");
  const reader = createTenantOpsRunner({
    clock: { now: () => time },
    kubeRead: {
      list: async () => [],
      observe: async () => ({ ref: cluster, uid: "c", resourceVersion: "3", lastSuccessfulBackup: time.toISOString(),
        conditions: [{ type: "ContinuousArchiving", status: archived ? "True" : "False" }] }),
    },
  });
  expect((await reader.checkBackupFreshness({ ...op, cluster }, 3600000)).reason).toBeNull();
  archived = false;
  expect((await reader.checkBackupFreshness({ ...op, cluster }, 3600000)).reason).toBe("ARCHIVE_STALLED");
  expect((await probeOnly.checkBackupFreshness({ ...op, cluster }, 3600000)).reason).toBe("UNKNOWN");
});
it("passes the act's credential to drain and the allow-listed database settings", async () => {
  const { runner, sql } = memoryTenant();
  const ops = { ...act, credential: handle("ops") };
  expect((await runner.terminateSessions(ops, "maps")).outcome).toBe("applied");
  expect(sql.terminateSessions).toHaveBeenCalledWith(db, "maps", ops.credential);
  expect((await runner.setDatabaseParameters(act, { search_path: "public" })).outcome).toBe("applied");
  expect(sql.setDatabaseParameters).toHaveBeenCalledWith(db, { search_path: "public" }, act.credential);
  expect((await runner.setDatabaseParameters(act, {})).outcome).toBe("refused");
});
it("uploads a verified dump and manifest, checks freshness, restores into an empty target and analyzes", async () => {
  const { runner, jobs, objectStore, sql, documents, advance } = memoryTenant();
  const result = await runner.dump(act, archive);
  expect(result).toMatchObject({ ...op, stepId: "dump", outcome: "applied", metadataHashes: [hash, expect.stringMatching(/^[a-f0-9]{64}$/)] });
  expect(jobs.run).toHaveBeenCalledWith({ kind: "dump", db, artifact: archive.localFile }, act.credential);
  expect(objectStore.transfer.mock.calls.every(args => args[1] === archive.storageCredential)).toBe(true);
  expect(documents.get(remote.key + ".manifest.json")).toMatchObject({ kind: "dump", artifact: remote, artifactSha256: hash, succeeded: true });
  expect((await runner.checkBackupFreshness(storage, 3600000)).reason).toBeNull();
  advance(3600001);
  expect((await runner.checkBackupFreshness(storage, 3600000)).reason).toBe("BACKUP_STALE");
  expect(objectStore.list).toHaveBeenCalledWith({ ...prefix, suffix: ".manifest.json" }, storage.credential);
  await runner.checkBackupFreshness({ ...storage, prefix: { ...prefix, prefix: "geo/maps" } }, 3600000);
  expect(objectStore.list).toHaveBeenLastCalledWith({ ...prefix, suffix: ".manifest.json" }, storage.credential);
  const owner = { ...act, db: { ...db, host: "new.geo.svc" }, credential: handle("owner") };
  expect((await runner.restore(owner, { ...archive, storageCredential: storage.credential }, hash)).outcome).toBe("applied");
  expect(sql.read).toHaveBeenCalledWith(owner.db, "empty", owner.credential);
  expect(objectStore.transfer).toHaveBeenLastCalledWith({ direction: "download", localFile: archive.localFile, remote }, storage.credential);
  expect(jobs.run).toHaveBeenLastCalledWith({ kind: "restore", db: owner.db, artifact: archive.localFile }, owner.credential);
  expect((await runner.analyze(owner)).outcome).toBe("applied");
  expect(jobs.run).toHaveBeenLastCalledWith({ kind: "analyze", db: owner.db }, owner.credential);
  expect(JSON.stringify(result)).not.toContain("CANARY");
});
it("stops before restore on a bad digest or occupied target and records uncertain writes as partial", async () => {
  const { runner, sql, jobs, objectStore, documents } = memoryTenant();
  objectStore.transfer.mockResolvedValue({ sha256: sha("wrong"), bytes: 20, durationMs: 1 });
  expect((await runner.restore(act, archive, hash)).outcome).toBe("refused");
  expect(jobs.run).not.toHaveBeenCalled();
  sql.read.mockResolvedValueOnce({ passed: false, evidenceHash: hash });
  expect((await runner.restore(act, archive, hash)).outcome).toBe("refused");
  expect(objectStore.transfer).toHaveBeenCalledTimes(1);
  expect((await runner.dump(act, archive)).outcome).toBe("partial");
  expect(documents.size).toBe(0);
  objectStore.transfer.mockResolvedValue({ sha256: hash, bytes: 20, durationMs: 1 });
  jobs.run.mockRejectedValueOnce(new Error("CREDENTIAL_CANARY"));
  const interrupted = await runner.restore(act, archive, hash);
  expect(interrupted.outcome).toBe("partial");
  expect(JSON.stringify(interrupted)).not.toContain("CANARY");
});
it("does not treat a recent failed manifest, absent artifact or foreign prefix as a fresh backup, and ignores unrelated or expiring keys", async () => {
  const { runner, objectStore, objects, documents, advance } = memoryTenant();
  expect((await runner.checkBackupFreshness(storage, 1000)).reason).toBe("UNKNOWN");
  await runner.dump(act, archive);
  // Add an unrelated 0-byte marker and a newer manifest whose archive concurrently expired (null on head).
  const unrelatedKey = { ...prefix, key: "geo/maps/unrelated.tmp" };
  objects.set(unrelatedKey.key, { key: unrelatedKey, bytes: 0, lastModified: "2026-11-30T02:00:00.000Z" });
  advance(100);
  const expiredRemote = { ...prefix, key: "geo/maps/002.dump" };
  await runner.dump(act, { ...archive, remote: expiredRemote });
  objects.delete(expiredRemote.key); // Concurrently expired archive!
  expect((await runner.checkBackupFreshness(storage, 1000)).reason).toBeNull();
  expect(objectStore.head).not.toHaveBeenCalledWith(unrelatedKey, expect.anything());
  const manifest = documents.get(remote.key + ".manifest.json")!;
  if (manifest.kind !== "dump") throw new Error("Expected dump manifest");
  manifest.succeeded = false;
  expect((await runner.checkBackupFreshness(storage, 1000)).reason).toBe("UNKNOWN");
  manifest.succeeded = true;
  objects.delete(remote.key);
  expect((await runner.checkBackupFreshness(storage, 1000)).reason).toBe("UNKNOWN");
  objectStore.head.mockClear();
  objectStore.list.mockResolvedValueOnce([{ key: { ...remote, key: "geo/maps-foreign/001.manifest.json" }, bytes: 12, lastModified: manifest.completedAt }]);
  expect((await runner.checkBackupFreshness(storage, 1000)).reason).toBe("UNKNOWN");
  expect(objectStore.head).not.toHaveBeenCalled();
  manifest.artifact = { ...remote, bucket: "other" };
  expect((await runner.checkBackupFreshness(storage, 1000)).reason).toBe("UNKNOWN");
  expect(objectStore.head.mock.calls.some(([k]) => k.bucket === "other")).toBe(false);
});
it.each([
  ["logical", true, undefined, 500, true], ["pitr", true, false, 500, true],
  ["pitr", true, true, 500, false], ["logical", false, undefined, 500, false], ["pitr", true, false, 501, false],
] as const)("records measured %s drill evidence and reports the objective result", async (mode, earlier, later, elapsed, passed) => {
  const { runner, documents } = memoryTenant();
  const evidence: DrillEvidence = { mode, earlierMarkerPresent: earlier, laterMarkerPresent: later, backup: remote,
    target: db, recoveryMs: elapsed, dataLossMs: 20, rpoMs: 50, rtoMs: 500 };
  const result = await runner.recordDrill(storage, manifestKey, evidence);
  expect(result.outcome).toBe(passed ? "applied" : "refused");
  expect(documents.get(manifestKey.key)).toMatchObject({ kind: "drill", backup: remote, target: db, passed, recoveryMs: elapsed });
  expect(JSON.stringify(result)).not.toContain("CANARY");
  const invalid = await runner.recordDrill(storage, { ...manifestKey, key: "geo/other/1" }, evidence);
  expect(invalid.outcome).not.toBe("applied");
  expect(documents.size).toBe(1);
});
