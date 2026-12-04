import type { AllowedDatabaseParameters, Environment } from "./request.js";

export interface ScopedCallerContext {
  readonly tenantId: string;
  readonly environment: Environment;
  readonly allowedNamespaces: readonly string[];
}
export interface NamedRef {
  kind: string;
  namespace: string;
  name: string;
}
export interface ExecutionOutcome {
  operationId: string;
  stepId: string;
  planDigest: string;
  outcome: "observed" | "applied" | "unchanged" | "refused" | "partial" | "failed";
  observedRefs: readonly NamedRef[];
  metadataHashes: readonly string[];
  writes?: readonly { ref: NamedRef; disposition: WriteResult["disposition"] }[];
}
export type Operation = Pick<ExecutionOutcome, "operationId" | "planDigest">;

// The host binds the handle to an identity and a purpose. Its contents are opaque to the library.
declare const secretHandle: unique symbol;
export interface SecretHandle {
  readonly [secretHandle]: true;
}
export interface UidAndVersion {
  uid: string;
  resourceVersion: string;
}
export const podControllerKinds = [
  "CronJob", "Deployment", "StatefulSet", "ReplicaSet", "DaemonSet", "ReplicationController", "Cluster",
] as const;
export type ProjectedResourceRef = NamedRef & {
  kind: typeof podControllerKinds[number] | "Database" | "Backup" | "ScheduledBackup" | "Job" | "Pod" | "NetworkPolicy";
};
export interface ScopedLabelQuery {
  namespace: string;
  kind: ProjectedResourceRef["kind"];
  labels: Readonly<Record<string, string>>;
}
export type ExpectedSecretRef = NamedRef & { kind: "Secret" };
export interface SafeObservation extends UidAndVersion {
  ref: ProjectedResourceRef;
  conditions: readonly { type: string; status: "True" | "False" | "Unknown" }[];
  // An explicit null records a missing map. An omitted field was not observed.
  annotations?: Readonly<Record<string, string>> | null;
  labels?: Readonly<Record<string, string>>;
  // Project the Job's pod-template labels, including an empty map when observed.
  jobPodLabels?: Readonly<Record<string, string>>;
  // Include an empty map for an observed unlabeled template. For CronJobs use
  // spec.jobTemplate.spec.template, and for CNPG Clusters project inherited pod labels.
  podTemplateLabels?: Readonly<Record<string, string>>;
  // For NetworkPolicy observations, project the complete live spec for verification.
  networkPolicySpec?: object;
  // Project deletionTimestamp for NetworkPolicy verification and teardown, with null for a live object.
  deletionTimestamp?: string | null;
  managedRoles?: readonly { name: string; connectionLimit?: number }[];
  instances?: number;
  enablePDB?: boolean;
  clusterName?: string;
  applied?: boolean;
  lastSuccessfulBackup?: string;
  firstRecoverabilityPoint?: string;
  phase?: string;
  stoppedAt?: string;
  suspended?: boolean;
}
export interface KubeReadPort {
  // Resolve undefined only when the API confirms the named object is absent.
  observe(ref: ProjectedResourceRef): Promise<SafeObservation | undefined>;
  list(query: ScopedLabelQuery): Promise<readonly SafeObservation[]>;
  secretMetadata(ref: ExpectedSecretRef): Promise<UidAndVersion>;
}
export interface TargetManifest {
  apiVersion: string;
  kind: "Cluster" | "Database" | "NetworkPolicy" | "Backup" | "ScheduledBackup";
  metadata: { name: string; namespace: string; labels?: Record<string, string>; annotations?: Record<string, string> };
  spec: object;
}
export interface ConditionalObjectChange {
  object: TargetManifest;
  expected: "absent" | UidAndVersion;
}
export interface ConditionalObjectDelete {
  ref: NamedRef;
  expected: UidAndVersion;
  propagationPolicy: "Orphan" | "Foreground";
}
export type PatchTest = { op: "test"; path: string; value: unknown };
export type PatchOperation = PatchTest | { op: "add" | "replace"; path: string; value: unknown } | { op: "remove"; path: string };
export interface ConditionalObjectPatch {
  ref: NamedRef;
  // Submit the identity and revision (or ownership marker) tests and mutations in one JSON Patch.
  patch: readonly [{ op: "test"; path: "/metadata/uid"; value: string }, PatchTest, ...PatchOperation[]];
}
export interface WriteResult extends UidAndVersion {
  disposition: "applied" | "unchanged" | "pending";
}
// An adapter can distinguish a rejected precondition from an uncertain transport failure.
export class ConditionalWriteConflict extends Error {}
export interface KubeWritePort {
  // Enforce expected atomically: create only on absence, otherwise compare both UID and resourceVersion.
  apply(change: ConditionalObjectChange): Promise<WriteResult>;
  patch(change: ConditionalObjectPatch): Promise<WriteResult>;
  // Send both UID and resourceVersion as Kubernetes DeleteOptions preconditions.
  delete(target: ConditionalObjectDelete): Promise<WriteResult>;
}

export interface DbRef {
  host: string;
  database: string;
}
export type AppLoginRef = string;
export type CheckId = "probe" | "precheck" | "seal" | "postcheck" | "empty" | "settings";
export interface Seal {
  lsn: string;
  commits: string;
  tuples: string;
  reset: string | null;
  limit: number;
  writers: number;
  prepared: number;
  maxPrepared: string;
  ddl: string;
  sequences: string;
}
export interface ProbeObservation {
  databaseBytes: number;
  connections: number;
  oldestTransactionSeconds: number | null;
  extensions: readonly string[];
}
export interface CheckResult {
  passed: boolean;
  evidenceHash: string;
  probe?: ProbeObservation;
  seal?: Seal;
}
export interface DrainResult {
  terminated: number;
  remaining: number;
}
export interface SqlPort {
  read(db: DbRef, check: CheckId, credential: SecretHandle): Promise<CheckResult>;
  terminateSessions(db: DbRef, role: AppLoginRef, opsCredential: SecretHandle): Promise<DrainResult>;
  setDatabaseParameters(
    db: DbRef,
    settings: AllowedDatabaseParameters,
    ownerCredential: SecretHandle,
  ): Promise<CheckResult>;
}
export interface TenantJobPort {
  run(
    task: { kind: "dump" | "restore"; db: DbRef; artifact: string } | { kind: "analyze"; db: DbRef },
    credential: SecretHandle,
  ): Promise<{ exitCode: number; durationMs: number; artifactSha256?: string }>;
}
export interface TenantPrefix {
  bucket: string;
  prefix: string;
}
export interface TenantObjectKey extends TenantPrefix {
  // Full object key, including the scoped prefix.
  key: string;
}
export interface DumpManifest {
  succeeded: boolean;
  completedAt: string;
  artifact: TenantObjectKey;
  artifactSha256: string;
}
export interface ObjectMetadata {
  key: TenantObjectKey;
  bytes: number;
  lastModified: string;
  sha256?: string;
}
export interface DrillEvidence {
  mode: "logical" | "pitr";
  backup: TenantObjectKey;
  target: DbRef;
  earlierMarkerPresent: boolean;
  laterMarkerPresent?: boolean;
  dataLossMs: number;
  recoveryMs: number;
  rpoMs: number;
  rtoMs: number;
}
export type EvidenceManifest = ({ kind: "dump" } & DumpManifest)
  | ({ kind: "drill"; passed: boolean; recordedAt: string } & DrillEvidence);
export type ScopedCopy = {
  direction: "upload" | "download";
  // Persist as S3 user metadata on archive upload.
  sha256?: string;
  localFile: string;
  remote: TenantObjectKey;
} | {
  direction: "upload";
  remote: TenantObjectKey;
  // Upload the UTF-8 JSON representation.
  manifest: EvidenceManifest;
};
export interface TransferResult {
  bytes: number;
  durationMs: number;
  sha256: string;
}
export interface ObjectStorePort {
  transfer(copy: ScopedCopy, credential: SecretHandle): Promise<TransferResult>;
  list(prefix: TenantPrefix & { suffix?: ".manifest.json" }, credential: SecretHandle): Promise<readonly ObjectMetadata[]>;
  head(key: TenantObjectKey, credential: SecretHandle): Promise<ObjectMetadata | null>;
  // GET and parse a small JSON object. A concurrent NoSuchKey is returned as null, as for head.
  readManifest(key: TenantObjectKey, credential: SecretHandle): Promise<EvidenceManifest | null>;
}
export interface ClockPort {
  now(): Date;
}
export interface AuditPort {
  record(outcome: ExecutionOutcome): Promise<void>;
}
