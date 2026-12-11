/**
 * `@sentropic/sentbase-recovery`: WAL archiving, base backups, gap detection and point-in-time restore for a
 * plain PostgreSQL primary (design LOT-1.0). No runtime dependency: Node builtins only.
 */

export {
  parseConfig,
  credentialsFor,
  ConfigError,
  PROFILES,
  isInside,
  isRunnerImageReference,
  type RecoveryConfig,
  type SourceConfig,
  type TargetConfig,
  type CredentialRole,
  type Profile,
} from "./config.js";

export {
  defaultExecFile,
  defaultExecFileBytes,
  defaultSpawn,
  type ExecFileImpl,
  type ExecFileImplBytes,
  type ExecResult,
  type SpawnImpl,
  type SpawnedProcess,
} from "./exec.js";

export {
  acquireAdvisoryLock,
  AdvisoryLockError,
  ARCHIVE_LOCK_KEY,
  BACKUP_LOCK_KEY,
  type AdvisoryLock,
} from "./lock.js";

export {
  ExecTransport,
  commandArgv,
  privilegeDropPrefix,
  type PrivilegeProbe,
} from "./transport.js";

export {
  classifySpoolName,
  segmentsPerLogFile,
  parseSegment,
  formatSegment,
  stopSegmentOf,
  parseLsn,
  formatLsn,
  isExactSegment,
  contiguity,
  lastContiguousSegmentName,
  type ContiguityResult,
  type ParsedSegment,
  type SpoolKind,
} from "./analysis.js";

export {
  freshnessLevel,
  baseAgeLevel,
  parseHeartbeat,
  verifyTarget,
  worstLevel,
  objectPrefix,
  fenceKey,
  walKey,
  type BaseBackupRecord,
  type BasePrefix,
  type Finding,
  type Heartbeat,
  type ListEntry,
  type PartRecord,
  type TargetListing,
  type TargetReport,
  type VerifyLevel,
} from "./verify.js";

export {
  generateKeyPair,
  kidOf,
  encrypt,
  decrypt,
  systemRandom,
  SbencError,
  CHUNK_BYTES,
  MAGIC,
  type KeyPair,
  type RandomSource,
} from "./sbenc.js";

export { keygen, type KeygenResult } from "./keygen.js";

export {
  S3Client,
  toUrl,
  parseLsJson,
  type ListEntryS3,
  type S5Exec,
} from "./s3.js";

export {
  prefixFor,
  fenceKeyFor,
  fenceEntryName,
  parseFence,
  verifyFence,
  assertFenceEmpty,
  type FencePair,
  type FenceResult,
} from "./fence.js";

export {
  runArchive,
  type ArchiveRunOptions,
  type ArchiveRunResult,
} from "./archive-run.js";

export {
  orderSpool,
  checkSegmentSize,
  decideUpload,
  sealObject,
  planArchive,
  removableAfter,
  buildHeartbeat,
  unarchivedBytes,
  heartbeatKey,
  probeKey,
  type ArchiveStep,
  type SpoolFile,
  type SpoolListing,
} from "./archive.js";

export {
  readLiveDatabase,
  parseSegmentSize,
  tablespaceCount,
  hasReplicationAttribute,
  dataChecksums,
  type LiveDatabase,
} from "./live.js";

export {
  TarReader,
  readManifestWalRanges,
  lsnValue,
  TAR_BLOCK,
  type TarEntry,
  type WalRange,
} from "./tar.js";

export {
  runBackup,
  type BackupRunOptions,
  type BackupRunResult,
} from "./backup-run.js";

export {
  PART_BYTES,
  newBackupId,
  partName,
  baseKey,
  buildBackupRecord,
  serializeRecord,
  parseRecord,
  selectBase,
  requiredBytes,
  sha256,
  type BaseCandidate,
  type SelectRefusal,
  type SelectResult,
} from "./backup.js";

export {
  parseTargetConfig,
  managedBlock,
  renderAutoConf,
  permanentAutoConf,
  restoreCommandLine,
  lostFoundArg,
  walWindowsToStage,
  historyFileFor,
  classifyReplayOutcome,
  endOfWalPasses,
  TargetConfigError,
  MANAGED_BEGIN,
  MANAGED_END,
  type TargetConfig as RestoreTarget,
  type ReplayOutcome,
} from "./restore.js";

export {
  runRestore,
  type RestoreLiveOptions,
  type RestoreLiveResult,
} from "./restore-live.js";

export {
  loadBase,
  stageWal,
  diskPreflight,
  fetchPart,
  RestoreError,
  type ObjectSource,
  type StagedSegment,
} from "./restore-run.js";

export {
  RECEIPT_SCHEMA,
  RECEIPT_FIELDS,
  PHASES,
  buildReceipt,
  checkReceipt,
  emptyTimings,
  rateMiB,
  rtoMinutes,
  type Receipt,
  type ReceiptInput,
  type EndOfWalEvidence,
  type CheckResult,
  type PhaseName,
  type TargetReached,
} from "./receipt.js";

export {
  archiveCommand,
  postgresqlConf,
  renderAll,
  renderRole,
  renderRoleBinding,
  renderDeployment,
  renderCronJob,
  renderServiceAccount,
  runnerImageFor,
  SA_NAME,
  RUNNER_NAME,
} from "./render.js";

export { doctor, MIN_NODE, type DoctorBinding, type DoctorFinding, type DoctorInput, type DoctorReport } from "./doctor.js";

export {
  BinaryBindingError,
  BindingRegistryError,
  FileBinaryResolver,
  MODE_ENV,
  NO_REGISTRY,
  REGISTRY_FROM_ROOT,
  RUNNER_IMAGE_BINARIES,
  RUNNER_IMAGE_BIN_DIR,
  RUNNER_IMAGE_MANIFEST,
  RUNNER_IMAGE_PRODUCTION_MARKER,
  assertDockerTransportAllowed,
  assertImmutable,
  bindingFor,
  hashFile,
  isIntegrityFailure,
  isIntegrityRefusal,
  productionMarkerPresent,
  loadRegistry,
  mountOf,
  parseMode,
  pinFor,
  readBakedManifest,
  readBinaryRegistry,
  checkBinding,
  bindOrRefuse,
  runningPlatform,
  type BakedManifest,
  type BinaryBinding,
  type BinaryConfigEntry,
  type BinaryMode,
  type BinaryRegistry,
  type BindingErrorKind,
  type BoundBinary,
  type FileDigest,
  type ImmutabilityProbe,
  type ManifestEntry,
  type ProductionMarkerOptions,
  type RefusedBinary,
  type RegistryEntry,
} from "./binding.js";

export { planPrune, pruneCandidates, type PrunePlan } from "./prune.js";

export { planReplicate, type ReplicatePlan } from "./replicate.js";

export {
  crossCheckBase,
  createDeepVerifier,
  deepVerify,
  deepBlockedReason,
  type DeepBaseCrossCheck,
  type DeepFinding,
  type DeepObject,
  type DeepReport,
  type DeepVerifier,
  type VerifiedObjectSummary,
} from "./deep.js";

export { parseArgs, usage, main, UsageError, type Cli, type CliResult, type Invocation } from "./cli.js";
export { makeRunCommand, runCommand, type Sources } from "./commands.js";
