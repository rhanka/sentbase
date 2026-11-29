import type {
  AllowedDatabaseParameters, CheckId, CheckResult, ClockPort, DbRef, DrillEvidence, ExecutionOutcome,
  EvidenceManifest, KubeReadPort, NamedRef, ObjectMetadata, ObjectStorePort, Operation, SecretHandle,
  SqlPort, TenantJobPort, TenantObjectKey, TenantPrefix,
} from "../contracts/index.js";
import { createHash } from "node:crypto";
import { digest, isDigest, outcome } from "../contracts/outcome.js";
import { dnsLabel } from "../contracts/request.js";
import { readClusterStatus } from "../contracts/status.js";
import { verifySeal } from "./checks.js";
import { archivePath } from "./transfer.js";

export interface TenantPorts {
  sql?: Partial<SqlPort>;
  jobs?: TenantJobPort;
  objectStore?: Partial<ObjectStorePort>;
  clock?: ClockPort;
  kubeRead?: Pick<KubeReadPort, "observe" | "list">;
}
export interface DatabaseAct extends Operation {
  db: DbRef;
  credential: SecretHandle;
}
export interface ArchiveBinding {
  localFile: string;
  remote: TenantObjectKey;
  storageCredential: SecretHandle;
  manifestKey?: TenantObjectKey;
}
export interface StorageAct extends Operation {
  prefix: TenantPrefix;
  credential: SecretHandle;
}
export interface PhysicalBackupAct extends Operation {
  cluster: NamedRef & { kind: "Cluster" };
}

function validDb(db: DbRef) {
  return db.host.length <= 253 && db.host.split(".").every(p => dnsLabel.test(p)) &&
    /^[a-z][a-z0-9_]{0,62}$/.test(db.database);
}
function cleanPrefix({ bucket, prefix }: TenantPrefix) {
  if (!bucket || !/^[a-z0-9.-]+$/.test(bucket) || !prefix.replace(/\/$/, "").split("/").every(
    part => part && part !== "." && part !== ".." && !/[\x00-\x1f\\]/.test(part)))
    throw new Error("Expected a scoped tenant prefix");
  return prefix.replace(/\/$/, "") + "/";
}
function scoped(key: TenantObjectKey, prefix: TenantPrefix): TenantObjectKey {
  const base = cleanPrefix(prefix);
  if (key.bucket !== prefix.bucket || cleanPrefix(key) !== base || !key.key.startsWith(base) ||
      !key.key.slice(base.length).split("/").every(part => part && part !== "." && part !== ".." && !/[\x00-\x1f\\]/.test(part)))
    throw new Error("Unexpected tenant object key");
  return { bucket: key.bucket, prefix: key.prefix, key: key.key };
}
function exactObject(meta: ObjectMetadata, key: TenantObjectKey) {
  return scoped(meta.key, key).key === key.key && Number.isSafeInteger(meta.bytes) && meta.bytes > 0;
}

export function createTenantOpsRunner({ sql, jobs, objectStore, clock, kubeRead }: TenantPorts) {
  async function check(act: DatabaseAct, id: CheckId, expected?: string) {
    if (!sql?.read || (id === "postcheck" && !isDigest(expected)))
      return { observation: null, execution: outcome(act, id, "refused") };
    let observation: CheckResult | null = null;
    let state: ExecutionOutcome["outcome"] = "failed";
    try {
      if (!validDb(act.db)) throw new Error();
      const result = await sql.read(act.db, id, act.credential);
      if (typeof result.passed !== "boolean" || !isDigest(result.evidenceHash)) throw new Error();
      observation = { passed: result.passed, evidenceHash: result.evidenceHash };
      state = result.passed && (expected === undefined || result.evidenceHash === expected) ? "observed" : "refused";
      if (id === "seal" && result.passed) {
        if (!result.seal) throw new Error();
        const { lsn, commits, tuples, reset, limit, writers, prepared, maxPrepared, ddl, sequences } = result.seal;
        observation.seal = { lsn, commits, tuples, reset, limit, writers, prepared, maxPrepared, ddl, sequences };
        verifySeal(observation.seal, observation.seal);
      }
      if (id === "probe" && result.probe) {
        const { databaseBytes, connections, oldestTransactionSeconds, extensions } = result.probe;
        if (![databaseBytes, connections].every(n => Number.isSafeInteger(n) && n >= 0) ||
            !(oldestTransactionSeconds === null || Number.isFinite(oldestTransactionSeconds) && oldestTransactionSeconds >= 0) ||
            !extensions.every(name => /^[a-z][a-z0-9_-]*$/.test(name))) throw new Error();
        observation.probe = { databaseBytes, connections, oldestTransactionSeconds, extensions: [...extensions] };
      }
    } catch {
      observation = null;
      state = "failed";
    }
    return { observation, execution: outcome(act, id, state, [], observation ? [observation.evidenceHash] : []) };
  }

  async function storeManifest(key: TenantObjectKey, manifest: EvidenceManifest, credential: SecretHandle) {
    if (!objectStore?.transfer) throw new Error("Missing manifest writer");
    const body = JSON.stringify(manifest);
    const result = await objectStore.transfer({ direction: "upload", remote: key, manifest }, credential);
    if (result.bytes !== Buffer.byteLength(body) || result.sha256 !== createHash("sha256").update(body).digest("hex"))
      throw new Error("Evidence manifest transfer mismatch");
    return result.sha256;
  }

  async function dump(act: DatabaseAct, binding: ArchiveBinding) {
    const finish = (state: ExecutionOutcome["outcome"], hashes: string[] = []) => outcome(act, "dump", state, [], hashes);
    let uploading = false;
    try {
      if (!validDb(act.db) || !jobs || !objectStore?.transfer || !clock) return finish("refused");
      const localFile = archivePath(binding.localFile);
      const remote = scoped(binding.remote, binding.remote);
      const manifestKey = scoped(binding.manifestKey ?? { ...remote, key: remote.key + ".manifest.json" }, remote);
      if (!manifestKey.key.endsWith(".manifest.json") || remote.key.endsWith(".manifest.json") || manifestKey.key === remote.key) return finish("refused");
      const job = await jobs.run({ kind: "dump", db: act.db, artifact: localFile }, act.credential);
      if (job.exitCode !== 0 || !isDigest(job.artifactSha256)) return finish("failed");
      uploading = true;
      const sent = await objectStore.transfer({ direction: "upload", localFile, remote, sha256: job.artifactSha256 }, binding.storageCredential);
      if (sent.sha256 !== job.artifactSha256 || !(sent.bytes > 0)) return finish("partial");
      const manifest: EvidenceManifest = {
        kind: "dump", succeeded: true, completedAt: clock.now().toISOString(), artifact: remote, artifactSha256: sent.sha256,
      };
      const manifestHash = await storeManifest(manifestKey, manifest, binding.storageCredential);
      return finish("applied", [sent.sha256, manifestHash]);
    } catch {
      return finish(uploading ? "partial" : "failed");
    }
  }

  async function restore(act: DatabaseAct, binding: ArchiveBinding, expectedDigest: string) {
    const finish = (state: ExecutionOutcome["outcome"], hashes: string[] = []) => outcome(act, "restore", state, [], hashes);
    if (!validDb(act.db) || !isDigest(expectedDigest) || !jobs || !objectStore?.transfer) return finish("refused");
    let restoring = false;
    try {
      const localFile = archivePath(binding.localFile);
      const remote = scoped(binding.remote, binding.remote);
      const empty = await check(act, "empty");
      if (empty.execution.outcome !== "observed") return finish(empty.execution.outcome);
      const received = await objectStore.transfer({ direction: "download", localFile, remote }, binding.storageCredential);
      if (received.sha256 !== expectedDigest || !(received.bytes > 0)) return finish("refused");
      restoring = true;
      const job = await jobs.run({ kind: "restore", db: act.db, artifact: localFile }, act.credential);
      return job.exitCode === 0 ? finish("applied", [expectedDigest]) : finish("partial");
    } catch {
      return finish(restoring ? "partial" : "failed");
    }
  }

  return {
    probe: (act: DatabaseAct) => check(act, "probe"),
    precheck: (act: DatabaseAct) => check(act, "precheck"),
    seal: (act: DatabaseAct) => check(act, "seal"),
    verifyFreezeUnbroken: verifySeal,
    async terminateSessions(act: DatabaseAct, role: string) {
      try {
        if (!sql?.terminateSessions || !validDb(act.db) || !/^[a-z][a-z0-9_]{0,62}$/.test(role))
          return outcome(act, "drain", "refused");
        const { remaining, terminated } = await sql.terminateSessions(act.db, role, act.credential);
        return outcome(act, "drain", remaining === 0 ? "applied" : "partial", [], [digest({ remaining, terminated })]);
      } catch { return outcome(act, "drain", "failed"); }
    },
    async setDatabaseParameters(act: DatabaseAct, settings: AllowedDatabaseParameters) {
      if (!sql?.setDatabaseParameters || !validDb(act.db) || settings.search_path !== "public" || Object.keys(settings).length !== 1)
        return outcome(act, "set-parameters", "refused");
      try {
        const result = await sql.setDatabaseParameters(act.db, { search_path: "public" }, act.credential);
        if (!result.passed || !isDigest(result.evidenceHash)) return outcome(act, "set-parameters", "failed");
        return outcome(act, "set-parameters", "applied", [], [result.evidenceHash]);
      } catch { return outcome(act, "set-parameters", "failed"); }
    },
    dump,
    restore,
    async analyze(act: DatabaseAct) {
      try {
        if (!jobs || !validDb(act.db)) return outcome(act, "analyze", "refused");
        const job = await jobs.run({ kind: "analyze", db: act.db }, act.credential);
        return outcome(act, "analyze", job.exitCode === 0 ? "applied" : "failed");
      } catch { return outcome(act, "analyze", "failed"); }
    },
    postcheck: (act: DatabaseAct, expectedContent: string) => check(act, "postcheck", expectedContent),
    async checkBackupFreshness(act: StorageAct | PhysicalBackupAct, maxAgeMs: number) {
      function finish(reason: "BACKUP_STALE" | "ARCHIVE_STALLED" | "UNKNOWN" | null, completedAt: string | null = null,
        hashes: readonly string[] = [], refs: readonly NamedRef[] = []) {
        const state = reason === null ? "observed" : reason === "UNKNOWN" ? "failed" : "refused";
        return { reason, completedAt, execution: outcome(act, "backup-freshness", state, refs, hashes) };
      }
      try {
        if (!clock) return finish("UNKNOWN");
        const now = clock.now().getTime();
        if (!Number.isSafeInteger(maxAgeMs) || maxAgeMs <= 0 || !Number.isFinite(now)) return finish("UNKNOWN");
        if ("cluster" in act) {
          if (!kubeRead) return finish("UNKNOWN");
          const { observation, execution } = await readClusterStatus(kubeRead, act.cluster, act);
          if (!observation) return finish("UNKNOWN");
          const { lastSuccessfulBackup, archiveHealthy } = observation;
          const age = now - Date.parse(lastSuccessfulBackup ?? "");
          let reason: "ARCHIVE_STALLED" | "UNKNOWN" | "BACKUP_STALE" | null = null;
          if (archiveHealthy === false) reason = "ARCHIVE_STALLED";
          else if (archiveHealthy === null || !Number.isFinite(age) || age < 0) reason = "UNKNOWN";
          else if (age > maxAgeMs) reason = "BACKUP_STALE";
          return finish(reason, lastSuccessfulBackup, execution.metadataHashes, execution.observedRefs);
        }
        if (!objectStore?.list || !objectStore.readManifest || !objectStore.head) return finish("UNKNOWN");
        const prefix = { bucket: act.prefix.bucket, prefix: cleanPrefix(act.prefix), suffix: ".manifest.json" as const };
        const candidates = [];
        for (const entry of await objectStore.list(prefix, act.credential)) {
          if (!entry.key.key.endsWith(prefix.suffix) || entry.bytes === 0) continue;
          const manifest = await objectStore.readManifest(scoped(entry.key, prefix), act.credential);
          if (!manifest || manifest.kind !== "dump" || !manifest.succeeded) continue;
          const time = Date.parse(manifest.completedAt);
          if (!Number.isFinite(time) || time > now || !isDigest(manifest.artifactSha256)) return finish("UNKNOWN");
          candidates.push({ time, key: scoped(manifest.artifact, prefix), manifest });
        }
        for (const { time, key, manifest } of candidates.sort((a, b) => b.time - a.time)) {
          const artifact = await objectStore.head(key, act.credential);
          if (!artifact || !artifact.bytes) continue;
          if (!exactObject(artifact, key) || (artifact.sha256 !== undefined && artifact.sha256 !== manifest.artifactSha256))
            return finish("UNKNOWN");
          return finish(now - time > maxAgeMs ? "BACKUP_STALE" : null, manifest.completedAt, [manifest.artifactSha256]);
        }
        return finish("UNKNOWN");
      } catch { return finish("UNKNOWN"); }
    },
    async recordDrill(act: StorageAct, manifestKey: TenantObjectKey, evidence: DrillEvidence) {
      try {
        if (!objectStore?.transfer || !clock) return outcome(act, "record-drill", "refused");
        const key = scoped(manifestKey, act.prefix);
        const backup = scoped(evidence.backup, act.prefix);
        const { mode, earlierMarkerPresent, laterMarkerPresent, dataLossMs, recoveryMs, rpoMs, rtoMs } = evidence;
        if (key.key === backup.key || !validDb(evidence.target) || !["logical", "pitr"].includes(mode) ||
            ![dataLossMs, recoveryMs, rpoMs, rtoMs].every(n => Number.isSafeInteger(n) && n >= 0) ||
            typeof earlierMarkerPresent !== "boolean" || (mode === "pitr" && typeof laterMarkerPresent !== "boolean"))
          return outcome(act, "record-drill", "refused");
        const passed = earlierMarkerPresent && (mode === "logical" || laterMarkerPresent === false) &&
          dataLossMs <= rpoMs && recoveryMs <= rtoMs;
        const target = { host: evidence.target.host, database: evidence.target.database };
        const manifest = { kind: "drill" as const, mode, backup, target, earlierMarkerPresent, ...(mode === "pitr" && { laterMarkerPresent }),
          dataLossMs, recoveryMs, rpoMs, rtoMs, passed, recordedAt: clock.now().toISOString() };
        const hash = await storeManifest(key, manifest, act.credential);
        return outcome(act, "record-drill", passed ? "applied" : "refused", [], [hash]);
      } catch { return outcome(act, "record-drill", "failed"); }
    },
  };
}
