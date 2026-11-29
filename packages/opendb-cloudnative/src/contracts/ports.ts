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
}

// The host binds the handle to an identity and a purpose. Its contents are opaque to the library.
declare const secretHandle: unique symbol;
export interface SecretHandle {
  readonly [secretHandle]: true;
}
export interface UidAndVersion {
  uid: string;
  resourceVersion: string;
}
export type ProjectedResourceRef = NamedRef & { kind: "Cluster" | "Database" | "Backup" | "ScheduledBackup" };
export interface ScopedLabelQuery {
  namespace: string;
  kind: ProjectedResourceRef["kind"];
  labels: Readonly<Record<string, string>>;
}
export type ExpectedSecretRef = NamedRef & { kind: "Secret" };
export interface SafeObservation extends UidAndVersion {
  ref: ProjectedResourceRef;
  conditions: readonly { type: string; status: "True" | "False" | "Unknown" }[];
}
export interface KubeReadPort {
  observe(ref: ProjectedResourceRef): Promise<SafeObservation>;
  list(query: ScopedLabelQuery): Promise<readonly SafeObservation[]>;
  secretMetadata(ref: ExpectedSecretRef): Promise<UidAndVersion>;
}
export interface TargetManifest {
  apiVersion: string;
  kind: "Cluster" | "Database" | "NetworkPolicy";
  metadata: { name: string; namespace: string };
  spec: object;
}
export interface ConditionalObjectChange {
  object: TargetManifest;
  expected: "absent" | UidAndVersion;
}
export interface ConditionalObjectDelete {
  ref: NamedRef;
  expected: UidAndVersion;
  propagationPolicy: "Orphan";
}
export interface WriteResult extends UidAndVersion {
  disposition: "applied" | "unchanged" | "pending";
}
export interface KubeWritePort {
  apply(change: ConditionalObjectChange): Promise<WriteResult>;
  delete(target: ConditionalObjectDelete): Promise<WriteResult>;
}

export interface DbRef {
  host: string;
  database: string;
}
export type AppLoginRef = string;
export type CheckId = "precheck" | "seal" | "postcheck" | "empty" | "settings";
export interface CheckResult {
  passed: boolean;
  evidenceHash: string;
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
    task: { kind: "dump" | "restore" | "analyze"; db: DbRef; artifact: string },
    credential: SecretHandle,
  ): Promise<{ exitCode: number; durationMs: number; artifactSha256?: string }>;
}
export interface TenantPrefix {
  bucket: string;
  prefix: string;
}
export interface TenantObjectKey extends TenantPrefix {
  key: string;
}
export interface ObjectMetadata {
  key: TenantObjectKey;
  bytes: number;
  lastModified: string;
}
export interface ScopedCopy {
  direction: "upload" | "download";
  localFile: string;
  remote: TenantObjectKey;
}
export interface TransferResult {
  bytes: number;
  durationMs: number;
  sha256: string;
}
export interface ObjectStorePort {
  transfer(copy: ScopedCopy, credential: SecretHandle): Promise<TransferResult>;
  list(prefix: TenantPrefix, credential: SecretHandle): Promise<readonly ObjectMetadata[]>;
  head(key: TenantObjectKey, credential: SecretHandle): Promise<ObjectMetadata>;
}
export interface ClockPort {
  now(): Date;
}
export interface AuditPort {
  record(outcome: ExecutionOutcome): Promise<void>;
}
