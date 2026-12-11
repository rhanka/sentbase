import { randomBytes } from "node:crypto";
import { accessSync, constants, readFileSync } from "node:fs";
import { delimiter, join } from "node:path";
import { zstdCompressSync, zstdDecompressSync } from "node:zlib";
import { runArchive } from "./archive-run.js";
import { heartbeatKey, probeKey, sealObject } from "./archive.js";
import { runBackup } from "./backup-run.js";
import { parseRecord } from "./backup.js";
import {
  assertDockerTransportAllowed,
  bindOrRefuse,
  FileBinaryResolver,
  isIntegrityRefusal,
  loadRegistry,
  parseMode,
  REGISTRY_FROM_ROOT,
  type BinaryBinding,
  type BinaryMode,
  type RefusedBinary,
} from "./binding.js";
import {
  isInside,
  parseConfig,
  PROFILES,
  type CredentialRole,
  type RecoveryConfig,
  type TargetConfig,
} from "./config.js";
import {
  createDeepVerifier,
  deepBlockedReason,
  kidOf,
  type DeepBaseCrossCheck,
} from "./deep.js";
import { doctor, type DoctorBinding, type DoctorFinding } from "./doctor.js";
import {
  defaultExecFile,
  defaultExecFileBytes,
  defaultSpawn,
  type ExecFileImpl,
  type ExecFileImplBytes,
  type SpawnImpl,
} from "./exec.js";
import { assertFenceEmpty, fenceEntryName, fenceKeyFor, parseFence } from "./fence.js";
import { keygen } from "./keygen.js";
import {
  dataChecksums,
  hasReplicationAttribute,
  probeExecUser,
  readLiveDatabase,
  tablespaceCount,
} from "./live.js";
import { planPrune, pruneCandidates, type PruneRecordEntry } from "./prune.js";
import { rtoMinutes, checkReceipt, type Receipt } from "./receipt.js";
import { renderAll } from "./render.js";
import { planReplicate } from "./replicate.js";
import { historyFileFor, parseTargetConfig } from "./restore.js";
import { runRestore } from "./restore-live.js";
import { S3Client, type ListEntryS3 } from "./s3.js";
import { encrypt } from "./sbenc.js";
import { ExecTransport } from "./transport.js";
import {
  fenceKey,
  objectPrefix,
  parseHeartbeat,
  verifyTarget,
  walKey,
  worstLevel,
  type BaseBackupRecord,
  type BasePrefix,
  type Heartbeat,
  type ListEntry,
  type TargetReport,
  type VerifyLevel,
} from "./verify.js";
import type { Cli, CliResult, Invocation } from "./cli.js";

/**
 * The commands of design §8, wired for the real world: they read a configuration file, construct scoped
 * `S3Client` and `ExecTransport` instances with one credential role per command, and print JSON or text
 * the operator (or a lab scenario) consumes. Callers may override `execFile`, `env`, or individual commands
 * in tests so every command is exercised without a container or bucket.
 */

export interface Sources {
  /** One credential role per call; the role a command may read is fixed by the command itself. */
  objectSources?: Record<string, { get(key: string): Promise<Buffer>; ls(prefix: string): Promise<ListEntryS3[]> }>;
  execFile?: ExecFileImpl;
  execFileBytes?: ExecFileImplBytes;
  spawn?: SpawnImpl;
  env?: NodeJS.ProcessEnv;
  now?: () => number;
  signal?: AbortSignal;
  onLine?: (line: string) => void;
  nodeVersion?: string;
  hasBinary?: (name: string) => boolean;
  /**
   * `image` (default) or `lab` (BRANCH.md "Two modes"). The entry point passes the mode its argv and environment
   * select, so the decision is made once; a test passes it directly.
   */
  mode?: BinaryMode;
  /**
   * The execution binding of `s5cmd` and the container client (branches `feat/recovery-binary-binding` and
   * `feat/recovery-runner-image`). An injected resolver wins and is the only source; otherwise the run builds one
   * from the mode. There is no unbound path: a command that needs a binary refuses when its binding refuses.
   */
  resolver?: FileBinaryResolver;
  doctor?: (config: RecoveryConfig) => Promise<CliResult>;
  verify?: (invocation: Invocation, config: RecoveryConfig) => Promise<CliResult>;
  init?: (config: RecoveryConfig) => Promise<CliResult>;
  archive?: (once: boolean, config: RecoveryConfig) => Promise<CliResult>;
  backup?: (config: RecoveryConfig) => Promise<CliResult>;
  restore?: (invocation: Invocation, config: RecoveryConfig) => Promise<CliResult>;
  replicate?: (invocation: Invocation, config: RecoveryConfig) => Promise<CliResult>;
  prune?: (invocation: Invocation, config: RecoveryConfig) => Promise<CliResult>;
}

function loadConfig(path: string | undefined): RecoveryConfig {
  if (!path) throw new Error("--config is required");
  const raw = JSON.parse(readFileSync(path, "utf8")) as unknown;
  return parseConfig(raw);
}

function json(value: unknown, exitCode = 0): CliResult {
  return { exitCode, stdout: JSON.stringify(value, null, 2) + "\n", stderr: "" };
}

function needed(value: string | undefined, name: string): string {
  if (!value) throw new Error(`${name} is required`);
  return value;
}

function binaryOnPath(name: string, env: NodeJS.ProcessEnv): boolean {
  const pathValue = env.PATH ?? "";
  for (const dir of pathValue.split(delimiter)) {
    if (!dir) continue;
    try {
      accessSync(join(dir, name), constants.X_OK);
      return true;
    } catch {
      continue;
    }
  }
  return false;
}

function parseDfAvailableBytes(stdout: string): number {
  const lines = stdout
    .split("\n")
    .map((line) => line.trim())
    .filter((line) => line.length > 0);
  if (lines.length < 2) return 0;
  const columns = lines[lines.length - 1]!.split(/\s+/);
  const availKb = Number.parseInt(columns[3] ?? "", 10);
  if (!Number.isFinite(availKb) || availKb < 0) return 0;
  return availKb * 1024;
}

function toListEntry(entry: ListEntryS3): ListEntry {
  return { name: entry.key, bytes: entry.size, lastModified: entry.lastModified };
}

export function makeRunCommand(sources: Sources = {}): Cli["run"] {
  const execFile = sources.execFile ?? defaultExecFile;
  const execFileBytes = sources.execFileBytes ?? defaultExecFileBytes;
  const spawn = sources.spawn ?? defaultSpawn;
  const env = sources.env ?? process.env;
  const now = sources.now ?? (() => Date.now());
  const nodeVersion = sources.nodeVersion ?? process.versions.node;
  const hasBinary = sources.hasBinary ?? ((name: string) => binaryOnPath(name, env));
  // The mode is decided once, when the command set is built: it cannot change between a check and a spawn.
  const mode = sources.mode ?? parseMode(process.argv.slice(2), env);

  /**
   * The binding of one command's binaries, in the mode the process runs in (BRANCH.md "Two modes").
   *
   * `image` is the production contract: the resolver reads the manifest the image baked and nothing else, so a
   * tenant's config, the register at `cwd` and `PATH` cannot re-point a baked binary. `lab` is the explicit mode
   * whose config pins and register this command still honours, for a checkout that runs the CLI directly.
   */
  const resolverFor = (config: RecoveryConfig): FileBinaryResolver => {
    if (sources.resolver) return sources.resolver;
    if (mode === "image") return new FileBinaryResolver({ mode: "image" });
    const loaded = loadRegistry(REGISTRY_FROM_ROOT);
    return new FileBinaryResolver({
      mode: "lab",
      binaries: config.binaries,
      registry: loaded.registry,
      registryError: loaded.error ?? undefined,
    });
  };

  /**
   * The binding of a binary a command is about to spawn, checked before anything else runs: a missing pin
   * refuses at construction, a wrong digest refuses here, so no container probe or child process happens
   * before the runner knows which bytes it will execute.
   */
  const bind = async (resolver: FileBinaryResolver, name: string): Promise<BinaryBinding> => {
    const binding = resolver.binding(name);
    await binding.file();
    return binding;
  };

  /**
   * The container-client binding of one transport, or `null` for the lab's `docker` baseline. In image mode
   * the `docker` transport itself is refused (integrity-kind) before any binding is looked up: its client
   * would run unbound from `PATH`, which is exactly what image mode exists to prevent.
   */
  const bindContainerClient = async (
    resolver: FileBinaryResolver,
    transport: string,
  ): Promise<BinaryBinding | null> => {
    assertDockerTransportAllowed(resolver.mode, transport);
    return transport === "docker" ? null : await bind(resolver, transport);
  };

  const makeS3 = (target: TargetConfig, role: CredentialRole, prefix: string, binding: BinaryBinding): S3Client =>
    new S3Client({ target, role, prefix, env, execFile, binding });

  /**
   * A transport over the container client's binding. `docker` needs none (the runtime is the lab baseline);
   * every other transport spawns `kubectl`, so a caller without its binding gets no transport at all and
   * nothing can fall back to `PATH`.
   */
  const makeTransport = (
    config: RecoveryConfig,
    privilegePrefix?: string[],
    binding: BinaryBinding | null = null,
    resolver?: FileBinaryResolver,
  ): ExecTransport =>
    new ExecTransport({
      execFile,
      execFileBytes,
      spawn,
      source: config.source,
      ...(privilegePrefix === undefined ? {} : { privilegePrefix }),
      ...(binding === null ? {} : { binding }),
      // The resolver's mode, not the process mode: an injected lab resolver keeps the lab baseline, and a
      // real image resolver refuses a `docker` transport at construction too.
      ...(resolver === undefined ? {} : { mode: resolver.mode }),
    });

  const defaultDoctor = async (config: RecoveryConfig): Promise<CliResult> => {
    const resolver = resolverFor(config);
    // A binary that does not hash to its pin is a finding, not a throw: `doctor` exists to report every
    // precondition in one pass, and an image test reads the binding of each binary beside the live checks.
    // A command that sends bytes to a bucket still refuses through `bind`, before anything runs.
    const refused: RefusedBinary[] = [];
    const boundBinary = async (name: string): Promise<BinaryBinding | null> => {
      const outcome = await bindOrRefuse(resolver, name);
      if (outcome.refusal !== null) {
        refused.push(outcome.refusal);
        return null;
      }
      return outcome.binding;
    };
    const s5cmd = await boundBinary("s5cmd");
    // In image mode the `docker` transport is itself the refusal: its client would run unbound, so it is
    // reported as an integrity refusal finding and the live side is not probed. In `lab` mode it stays the
    // baseline client and needs no binding.
    let dockerRefused = false;
    if (config.source.transport === "docker" && resolver.mode === "image") {
      dockerRefused = true;
      try {
        assertDockerTransportAllowed(resolver.mode, config.source.transport);
      } catch (error) {
        refused.push({
          name: "docker",
          kind: "pin-missing",
          paths: [],
          actual: null,
          pin: "",
          message: error instanceof Error ? error.message : String(error),
        });
      }
    }
    const containerClient =
      config.source.transport === "docker" ? null : await boundBinary(config.source.transport);
    // A refused container client means there is no binding to spawn with, so no transport is built and the
    // live side is not probed at all: `doctor` reports the refusal as its own finding instead of running a
    // client it could not hash. Group C (BRANCH.md lot 9): the binding is mandatory, not best-effort.
    const transportRefused =
      dockerRefused || (config.source.transport !== "docker" && containerClient === null);
    const unreachable: string[] = [];
    let probe: { uid: number; postgresUid: number | null; available: string[] } = { uid: -1, postgresUid: null, available: [] };
    let transport: ExecTransport | null = null;
    if (!transportRefused) {
      const probeTransport = makeTransport(config, [], containerClient, resolver);
      // A transport the operator configured but that cannot be reached — a cluster no one started, a container
      // that is not running — is a finding, not a throw: `doctor` is the command that reports it, and the
      // binding above is what an image test reads, whatever the live side answers.
      try {
        probe = await probeExecUser(probeTransport);
      } catch (error) {
        if (isIntegrityRefusal(error)) throw error;
        unreachable.push((error instanceof Error ? error.message : String(error)).split("\n")[0] ?? "the source transport failed");
      }
      transport = makeTransport(config, undefined, containerClient, resolver);
    }
    let walSegmentSize = 16 * 1024 ** 2;
    let tablespaces = 0;
    let checksums = false;
    let spoolFreeBytes = 0;
    let inRecovery = false;
    let replicationRoleOk = false;
    const canDrop =
      transport !== null &&
      (config.source.transport === "docker" ||
        probe.uid === (probe.postgresUid ?? 70) ||
        (probe.uid === 0 && probe.available.length > 0));
    if (transport !== null && canDrop) {
      transport.setPrivilegePrefix(probe);
      // The live queries are the same kind of answer as the probe: a database that cannot be read is a
      // finding, so one failed query does not stop the report before the bucket probes and the binding.
      try {
        const live = await readLiveDatabase(transport, config.source.role);
        walSegmentSize = live.walSegmentSize;
        inRecovery = live.inRecovery;
        tablespaces = await tablespaceCount(transport, config.source.role);
        checksums = await dataChecksums(transport, config.source.role);
        replicationRoleOk = await hasReplicationAttribute(transport, config.source.replicationRole);
        const df = await transport.run(["df", "-Pk", config.source.spool]);
        spoolFreeBytes = df.code === 0 ? parseDfAvailableBytes(df.stdout) : 0;
      } catch (error) {
        if (isIntegrityRefusal(error)) throw error;
        unreachable.push((error instanceof Error ? error.message : String(error)).split("\n")[0] ?? "a live query failed");
      }
    }
    const bindings: DoctorBinding[] = [];
    for (const binding of [s5cmd, containerClient]) {
      if (binding === null) continue;
      const proof = binding.bound();
      if (proof !== null) bindings.push({ ...proof, pin: binding.pin });
    }
    const baseReport = doctor({
      nodeVersion,
      hasZstd: typeof zstdCompressSync === "function" && typeof zstdDecompressSync === "function",
      binaries: {
        s5cmd: hasBinary("s5cmd"),
        [config.source.transport]: hasBinary(config.source.transport),
      },
      mode: resolver.mode,
      bindings,
      refused,
      immutability: resolver.mode === "image",
      registerError: resolver.registryError,
      execUid: probe.uid,
      postgresUid: probe.postgresUid,
      privilegeHelpers: probe.available,
      walSegmentSize,
      tablespaces,
      spoolInsidePgdata: isInside(config.source.spool, config.source.pgdata),
      spoolFreeBytes,
      dataChecksums: checksums,
      failureDomainOk: config.targets.some(
        (target) => target.required && target.failureDomain !== config.source.failureDomain,
      ),
      inRecovery,
      replicationRoleOk: canDrop ? replicationRoleOk : undefined,
    });

    const findings: DoctorFinding[] = [...baseReport.findings];
    for (const detail of unreachable) {
      findings.push({ check: "source-transport", level: 3, detail: `the live source could not be reached: ${detail}` });
    }
    const prefix = objectPrefix(config.tenant, config.cluster);
    const payload = Buffer.from("sentbase-recovery-probe\n", "utf8");
    for (const target of config.targets) {
      const level: VerifyLevel = target.required ? 3 : 2;
      // Without a bound `s5cmd` there is no client to probe with: the refusal is already a finding, and a
      // writer probe would mean spawning the bytes the binding just refused.
      if (s5cmd === null) {
        findings.push({
          check: "writer-probe",
          level,
          detail: `target ${target.name}: not probed, s5cmd is refused and cannot be spawned`,
        });
        continue;
      }
      try {
        const writer = makeS3(target, "writer", prefix, s5cmd);
        const key = probeKey(prefix, randomBytes(4).toString("hex"), now());
        await writer.put(key, payload);
        const entries = await writer.ls(`${prefix}probes/`);
        const found = entries.find((entry) => entry.key === key);
        if (!found || found.size !== payload.length) {
          findings.push({
            check: "writer-probe",
            level,
            detail: `target ${target.name}: probe ${key} did not list back with ${payload.length} bytes`,
          });
        }
      } catch (error) {
        if (isIntegrityRefusal(error)) throw error;
        findings.push({
          check: "writer-probe",
          level,
          detail: `target ${target.name}: ${error instanceof Error ? error.message : String(error)}`,
        });
      }
    }
    const worst = Math.max(0, ...findings.map((finding) => finding.level));
    const exitCode = (worst >= 3 ? 3 : worst === 2 ? 2 : 0) as 0 | 2 | 3;
    return json({ findings, exitCode }, exitCode);
  };

  const defaultInit = async (config: RecoveryConfig): Promise<CliResult> => {
    // Fail closed before touching the database or the bucket: an sbenc1 config without a usable
    // public key must never write a fence that later archives cannot match.
    if (config.encryption.mode === "sbenc1") {
      const key = config.encryption.publicKey ?? null;
      if (key === null) throw new Error("refusing init: encryption mode sbenc1 requires a public key");
      try {
        kidOf(key);
      } catch (error) {
        throw new Error(`refusing init: ${error instanceof Error ? error.message : String(error)}`);
      }
    }
    const resolver = resolverFor(config);
    const s5cmd = await bind(resolver, "s5cmd");
    const containerClient = await bindContainerClient(resolver, config.source.transport);
    const probeTransport = makeTransport(config, [], containerClient, resolver);
    const probe = await probeExecUser(probeTransport);
    const transport = makeTransport(config, undefined, containerClient, resolver);
    transport.setPrivilegePrefix(probe);
    const live = await readLiveDatabase(transport, config.source.role);
    if (live.inRecovery) {
      throw new Error("refusing init: database is in recovery (standby), not a primary");
    }
    const prefix = objectPrefix(config.tenant, config.cluster);
    const fenceDir = fenceKeyFor(prefix);
    const entryKey = `${fenceDir}${fenceEntryName(live.systemIdentifier, live.timeline)}`;
    const writers = config.targets.map((target) => ({ target, client: makeS3(target, "writer", prefix, s5cmd) }));
    for (const { client } of writers) {
      const existing = (await client.ls(fenceDir)).map((entry) => entry.key);
      assertFenceEmpty(existing);
    }
    let uploadedHistoryKey: string | null = null;
    const historyName = historyFileFor(live.timeline);
    if (historyName !== null) {
      const historyObjectKey = walKey(prefix, historyName);
      let historyBytes: Buffer | null = null;
      let readError: unknown = null;
      try {
        historyBytes = await transport.catHistory(live.timeline);
      } catch (error) {
        if (isIntegrityRefusal(error)) throw error;
        readError = error;
      }
      if (historyBytes !== null) {
        const publicKey =
          config.encryption.mode === "sbenc1" ? (config.encryption.publicKey ?? null) : null;
        const sealed = sealObject({
          plaintext: historyBytes,
          objectKey: historyObjectKey,
          publicKey,
          encrypt: (plaintext, objectKey) => encrypt({ plaintext, objectKey, publicKey: publicKey! }),
        });
        for (const { target, client } of writers) {
          const existing = (await client.ls(historyObjectKey)).find((e) => e.key === historyObjectKey);
          if (existing && existing.size !== sealed.ciphertextBytes) {
            throw new Error(
              `target ${target.name}: ${historyObjectKey} exists with ${existing.size} bytes, expected ${sealed.ciphertextBytes}`,
            );
          }
          if (!existing) {
            await client.put(historyObjectKey, sealed.sealed);
          }
        }
        uploadedHistoryKey = historyObjectKey;
      } else {
        // Primary history read failed: proceed only if every target already holds a non-empty history object.
        for (const { target, client } of writers) {
          const existing = (await client.ls(historyObjectKey)).find((e) => e.key === historyObjectKey);
          if (!existing || existing.size <= 0) {
            const detail = readError instanceof Error ? readError.message : String(readError);
            throw new Error(
              `timeline ${live.timeline} requires ${historyName}: could not read pg_wal/${historyName} (${detail}) and target ${target.name} does not hold ${historyObjectKey}`,
            );
          }
        }
        uploadedHistoryKey = historyObjectKey;
      }
    }
    const body = Buffer.from(`${live.systemIdentifier}-${live.timeline}\n`, "utf8");
    for (const { client } of writers) {
      await client.put(entryKey, body);
    }
    return json({
      fence: entryKey,
      history: uploadedHistoryKey,
      systemIdentifier: live.systemIdentifier,
      timeline: live.timeline,
      targets: config.targets.map((target) => target.name),
    });
  };

  const defaultVerify = async (invocation: Invocation, config: RecoveryConfig): Promise<CliResult> => {
    const s5cmd = await bind(resolverFor(config), "s5cmd");
    const prefix = objectPrefix(config.tenant, config.cluster);
    const deep = invocation.options.deep === true;
    const privateKeys: string[] = [];
    if (deep) {
      for (const name of invocation.options.keyEnv ?? []) {
        const value = env[name];
        if (!value) throw new Error(`private key environment variable ${name} is not set`);
        privateKeys.push(value.trim());
      }
      const blocked = deepBlockedReason({ mode: config.encryption.mode, keyCount: privateKeys.length });
      if (blocked !== null) throw new Error(blocked);
    }

    const expectedKid = config.encryption.publicKey ? kidOf(config.encryption.publicKey) : "";
    const profile = PROFILES[config.profile];
    const reports: TargetReport[] = [];

    for (const target of config.targets) {
      const reader = makeS3(target, "reader", prefix, s5cmd);
      let s3Entries: ListEntryS3[];
      try {
        s3Entries = await reader.ls(prefix);
      } catch (error) {
        // An integrity refusal is not an unreachable target: it is terminal even on an optional one.
        if (isIntegrityRefusal(error)) throw error;
        if (!target.required) {
          reports.push({
            target: target.name,
            required: false,
            level: 2,
            findings: [
              {
                check: "unreachable",
                level: 2,
                detail: error instanceof Error ? error.message : String(error),
              },
            ],
            lastContiguousSegment: null,
            lastContiguousSegmentUploadedAt: null,
            newestBase: null,
          });
          continue;
        }
        throw error;
      }
      const objects = s3Entries.map(toListEntry);

      let heartbeat: Heartbeat | null = null;
      let heartbeatError: string | null = null;
      const beatKey = heartbeatKey(prefix);
      if (objects.some((entry) => entry.name === beatKey)) {
        try {
          heartbeat = parseHeartbeat(JSON.parse((await reader.get(beatKey)).toString("utf8")));
        } catch (error) {
          if (isIntegrityRefusal(error)) throw error;
          heartbeat = null;
          heartbeatError = error instanceof Error ? error.message : String(error);
        }
      }

      const basePrefix = `${prefix}base/`;
      const baseGroups = new Map<string, ListEntry[]>();
      for (const entry of objects) {
        if (!entry.name.startsWith(basePrefix)) continue;
        const rest = entry.name.slice(basePrefix.length);
        const slash = rest.indexOf("/");
        if (slash <= 0) continue;
        const backupId = rest.slice(0, slash);
        const group = baseGroups.get(backupId) ?? [];
        group.push(entry);
        baseGroups.set(backupId, group);
      }
      const bases: BasePrefix[] = [];
      const deepBases: DeepBaseCrossCheck[] = [];
      const deepManifestErrors: string[] = [];
      for (const [backupId, entries] of baseGroups) {
        const jsonKey = `${basePrefix}${backupId}/backup.json`;
        const sealedKey = `${jsonKey}.sbenc`;
        const hasCompletionMarker = entries.some((entry) => entry.name === sealedKey);
        const oldestLastModified =
          entries.map((entry) => entry.lastModified).filter(Boolean).sort()[0] ?? null;
        let record: BaseBackupRecord | null = null;
        let cleartextManifest: Buffer | null = null;
        if (entries.some((entry) => entry.name === jsonKey)) {
          try {
            cleartextManifest = await reader.get(jsonKey);
            record = parseRecord(cleartextManifest);
          } catch (error) {
            // A refused binary is not a missing manifest: rethrow before it becomes a manifest finding.
            if (isIntegrityRefusal(error)) throw error;
            record = null;
          }
        }
        bases.push({ backupId, record, hasCompletionMarker, oldestLastModified });
        if (hasCompletionMarker) {
          if (cleartextManifest !== null && record !== null) {
            deepBases.push({
              backupId,
              manifestName: jsonKey,
              cleartextManifest,
              sealedManifestName: sealedKey,
              record,
            });
          } else {
            deepManifestErrors.push(
              `${jsonKey}: marker-bearing base has missing or unparseable cleartext backup.json`,
            );
          }
        }
      }

      const fencePrefix = fenceKey(prefix);
      const fenceEntries = objects.filter((entry) => entry.name.startsWith(fencePrefix));
      const fenceRel = fenceEntries.length === 1 ? fenceEntries[0]!.name.slice(fencePrefix.length) : "";
      const parsedFence = fenceEntries.length === 1 && !fenceRel.includes("/") ? parseFence(fenceRel) : null;
      const systemIdentifier = parsedFence?.systemIdentifier ?? "<missing>";

      const report = verifyTarget({
        target: { name: target.name, required: target.required, objects, heartbeat, heartbeatError },
        tenant: config.tenant,
        cluster: config.cluster,
        systemIdentifier,
        profileBaseIntervalMs: profile.baseIntervalMinutes * 60_000,
        rpoMinutes: profile.rpoMinutes,
        now: now(),
        bases,
      });

      if (deep) {
        const sealedKeys = s3Entries
          .filter((entry) => entry.key.endsWith(".sbenc"))
          .map((entry) => entry.key);
        const verifier = createDeepVerifier({
          mode: config.encryption.mode,
          privateKeys,
          expectedKid,
          bases: deepBases,
        });
        for (const key of sealedKeys) {
          verifier.verifyObject({ name: key, sealed: await reader.get(key) });
        }
        const deepReport = verifier.finish();
        const cap = (level: VerifyLevel): VerifyLevel =>
          target.required ? level : (Math.min(level, 2) as VerifyLevel);
        for (const detail of deepManifestErrors) {
          report.findings.push({ check: "manifest", level: cap(3), detail });
        }
        for (const finding of deepReport.findings) {
          report.findings.push({ ...finding, level: cap(finding.level) });
        }
        report.level = cap(Math.max(report.level, ...report.findings.map((f) => f.level)) as VerifyLevel);
      }

      reports.push(report);
    }

    const exitCode = worstLevel(reports);
    return json({ exitCode, targets: reports }, exitCode);
  };

  const defaultPrune = async (invocation: Invocation, config: RecoveryConfig): Promise<CliResult> => {
    const s5cmd = await bind(resolverFor(config), "s5cmd");
    const prefix = objectPrefix(config.tenant, config.cluster);
    const apply = invocation.options.apply === true;
    const planned: { target: TargetConfig; pruner: S3Client; plan: ReturnType<typeof planPrune> }[] = [];

    // Build and validate plans for every target before applying deletions to any target.
    for (const target of config.targets) {
      const pruner = makeS3(target, "pruner", prefix, s5cmd);
      const objects = (await pruner.ls(prefix)).map(toListEntry);
      const markerBases = pruneCandidates(prefix, objects).bases.filter((base) => base.hasMarker);
      const recordEntries: PruneRecordEntry[] = [];
      if (markerBases.length > 0) {
        const reader = makeS3(target, "reader", prefix, s5cmd);
        for (const base of markerBases) {
          if (!base.hasJson) {
            recordEntries.push({
              backupId: base.backupId,
              record: null,
              error: "backup.json is missing next to backup.json.sbenc",
            });
            continue;
          }
          const jsonKey = `${prefix}base/${base.backupId}/backup.json`;
          try {
            recordEntries.push({
              backupId: base.backupId,
              record: parseRecord(await reader.get(jsonKey)),
            });
          } catch (error) {
            if (isIntegrityRefusal(error)) throw error;
            recordEntries.push({
              backupId: base.backupId,
              record: null,
              error: error instanceof Error ? error.message : String(error),
            });
          }
        }
      }
      const plan = planPrune({
        prefix,
        objects,
        records: [],
        recordEntries,
        retention: config.retention.baseBackups,
        now: now(),
      });
      planned.push({ target, pruner, plan });
    }

    const hasErrors = planned.some((item) => item.plan.errors.length > 0);
    if (hasErrors) {
      return json(
        {
          apply: false,
          targets: planned.map(({ target, plan }) => ({ target: target.name, ...plan })),
        },
        3,
      );
    }

    if (apply) {
      for (const { pruner, plan } of planned) {
        for (const key of plan.removals) {
          await pruner.remove(key);
        }
        plan.apply = true;
      }
    }

    return json({
      apply,
      targets: planned.map(({ target, plan }) => ({ target: target.name, ...plan })),
    });
  };

  const defaultReplicate = async (invocation: Invocation, config: RecoveryConfig): Promise<CliResult> => {
    const fromName = needed(invocation.options.from, "--from");
    const toName = needed(invocation.options.to, "--to");
    if (fromName === toName) throw new Error("--from and --to must name different targets");
    const fromTarget = config.targets.find((target) => target.name === fromName);
    if (!fromTarget) throw new Error(`unknown --from target: ${fromName}`);
    const toTarget = config.targets.find((target) => target.name === toName);
    if (!toTarget) throw new Error(`unknown --to target: ${toName}`);

    const s5cmd = await bind(resolverFor(config), "s5cmd");
    const prefix = objectPrefix(config.tenant, config.cluster);
    const reader = makeS3(fromTarget, "reader", prefix, s5cmd);
    const writer = makeS3(toTarget, "writer", prefix, s5cmd);
    const source = (await reader.ls(prefix)).map(toListEntry);
    const destination = (await writer.ls(prefix)).map(toListEntry);
    const plan = planReplicate({ source, destination, prefix });
    if (plan.conflicts.length > 0) {
      return json({ from: fromName, to: toName, copied: [], ...plan }, 3);
    }
    for (const key of plan.copies) {
      const bytes = await reader.get(key);
      await writer.put(key, bytes);
    }
    return json({
      from: fromName,
      to: toName,
      copied: plan.copies,
      skips: plan.skips,
      conflicts: [],
    });
  };

  const defaultArchive = async (once: boolean, config: RecoveryConfig): Promise<CliResult> => {
    const resolver = resolverFor(config);
    const s5cmd = await bind(resolver, "s5cmd");
    const containerClient = await bindContainerClient(resolver, config.source.transport);
    const probeTransport = makeTransport(config, [], containerClient, resolver);
    const probe = await probeExecUser(probeTransport);
    const transport = makeTransport(config, undefined, containerClient, resolver);
    transport.setPrivilegePrefix(probe);
    const controller = sources.signal ? null : new AbortController();
    const onSig = () => controller?.abort();
    if (!once && controller) {
      process.once("SIGINT", onSig);
      process.once("SIGTERM", onSig);
    }
    try {
      const result = await runArchive({
        config,
        once,
        transport,
        makeS3: (target, role, prefix) => makeS3(target, role, prefix, s5cmd),
        now,
        signal: sources.signal ?? controller?.signal,
        onLine: sources.onLine ?? (once ? undefined : (line) => process.stdout.write(`${line}\n`)),
      });
      const stdout = once
        ? result.lines.map((line) => `${line}\n`).join("")
        : sources.onLine
          ? ""
          : "";
      return { exitCode: result.exitCode, stdout, stderr: "" };
    } finally {
      if (!once && controller) {
        process.off("SIGINT", onSig);
        process.off("SIGTERM", onSig);
      }
    }
  };

  const defaultBackup = async (config: RecoveryConfig): Promise<CliResult> => {
    const resolver = resolverFor(config);
    const s5cmd = await bind(resolver, "s5cmd");
    const containerClient = await bindContainerClient(resolver, config.source.transport);
    const probeTransport = makeTransport(config, [], containerClient, resolver);
    const probe = await probeExecUser(probeTransport);
    const transport = makeTransport(config, undefined, containerClient, resolver);
    transport.setPrivilegePrefix(probe);
    const result = await runBackup({
      config,
      transport,
      makeS3: (target, role, prefix) => makeS3(target, role, prefix, s5cmd),
      now,
    });
    return json(
      {
        backupId: result.backupId,
        uncompressedBytes: result.record?.uncompressedBytes ?? 0,
        ciphertextBytes: result.ciphertextBytes,
        parts: result.record?.parts.length ?? 0,
        startSeg: result.record?.startSeg ?? null,
        stopSeg: result.record?.stopSeg ?? null,
        durationMs: result.durationMs,
        degradedTargets: result.degradedTargets,
        ...(result.error ? { error: result.error } : {}),
        ...(result.record ? { record: result.record } : {}),
      },
      result.exitCode,
    );
  };

  const defaultRestore = async (invocation: Invocation, config: RecoveryConfig): Promise<CliResult> => {
    const intoPath = needed(invocation.options.intoConfig, "--into-config");
    const targetTime = needed(invocation.options.targetTime, "--target-time");
    const rawReplayMinutes = invocation.options.replayTimeoutMinutes;
    let replayTimeoutMinutes: number | undefined;
    if (rawReplayMinutes !== undefined) {
      const parsed = typeof rawReplayMinutes === "string" ? Number(rawReplayMinutes) : rawReplayMinutes;
      if (!Number.isFinite(parsed) || parsed <= 0) {
        throw new Error(`--replay-timeout-minutes must be a positive number of minutes, got ${rawReplayMinutes}`);
      }
      replayTimeoutMinutes = parsed;
    }
    const rawTarget = JSON.parse(readFileSync(intoPath, "utf8")) as unknown;
    const targetConfig = parseTargetConfig(rawTarget, config.source);

    const privateKeys: string[] = [];
    for (const name of invocation.options.keyEnv ?? []) {
      const value = env[name];
      if (!value) throw new Error(`private key environment variable ${name} is not set`);
      privateKeys.push(value.trim());
    }

    const targetSource = {
      ...config.source,
      transport: targetConfig.transport,
      namespace: targetConfig.namespace,
      pod: targetConfig.pod,
      container: targetConfig.container,
      pgdata: targetConfig.pgdata,
      spool: targetConfig.stagingDir,
    };
    // The restore reads with `s5cmd` and drives the target with the container client of its own transport.
    const resolver = resolverFor(config);
    const s5cmd = await bind(resolver, "s5cmd");
    const containerClient = await bindContainerClient(resolver, targetSource.transport);
    const probeTransport = new ExecTransport({
      execFile,
      execFileBytes,
      spawn,
      source: targetSource,
      privilegePrefix: [],
      mode: resolver.mode,
      ...(containerClient === null ? {} : { binding: containerClient }),
    });
    const probe = await probeExecUser(probeTransport);
    const targetTransport = new ExecTransport({
      execFile,
      execFileBytes,
      spawn,
      source: targetSource,
      mode: resolver.mode,
      ...(containerClient === null ? {} : { binding: containerClient }),
    });
    targetTransport.setPrivilegePrefix(probe);

    const result = await runRestore({
      config,
      targetConfig,
      targetTime,
      allowEarlier: invocation.options.allowEarlier === true,
      ...(replayTimeoutMinutes !== undefined ? { replayTimeoutMinutes } : {}),
      privateKeys,
      targetTransport,
      makeS3: (target, role, prefix) => makeS3(target, role, prefix, s5cmd),
      now,
      toolGitSha: env.SENTBASE_GIT_SHA ?? "unknown",
    });

    if (result.exitCode === 0 && result.receipt) {
      return json(
        {
          ...result.receipt,
          replayTimestamp: result.replayTimestamp,
          checkResults: result.checkResults,
          widenedRetry: result.widenedRetry,
        },
        0,
      );
    }
    return json(
      {
        verdict: "fail",
        error: result.error ?? "restore failed",
        ...(result.lastBaseStopTime !== undefined ? { lastBaseStopTime: result.lastBaseStopTime } : {}),
        ...(result.lastContiguousSegment !== undefined
          ? { lastContiguousSegment: result.lastContiguousSegment }
          : {}),
        ...(result.lastContiguousSegmentUploadedAt !== undefined
          ? { lastContiguousSegmentUploadedAt: result.lastContiguousSegmentUploadedAt }
          : {}),
        ...(result.diskPreflight ? { diskPreflight: result.diskPreflight } : {}),
        ...(result.logTail ? { logTail: result.logTail } : {}),
      },
      3,
    );
  };

  return async (invocation: Invocation): Promise<{ exitCode: number; stdout: string }> => {
    const command = invocation.command.join(" ");
    switch (command) {
      case "keygen": {
        const out = needed(invocation.options.out, "--out");
        const result = keygen({ out, now: new Date(now()).toISOString() });
        return { exitCode: 0, stdout: JSON.stringify(result, null, 2) + "\n" };
      }
      case "receipt check": {
        const file = needed(invocation.options.file, "--file");
        // Parsed as `unknown` on purpose: the receipt is the thing under test, so its own `thresholds` may
        // never supply the threshold it is checked against, and a missing field must be a finding, not a crash.
        const receipt = JSON.parse(readFileSync(file, "utf8")) as unknown;
        const obj = typeof receipt === "object" && receipt !== null ? (receipt as Partial<Receipt>) : {};
        const profile = obj.profile;
        const expectedRto =
          profile === "geo" || profile === "standard" ? rtoMinutes(profile) : 0;
        const result = checkReceipt(receipt as Receipt, {
          rtoMinutes: expectedRto,
        });
        return {
          exitCode: result.pass ? 0 : 3,
          stdout: JSON.stringify({ ...result, schema: obj.schema }, null, 2) + "\n",
        };
      }
      case "config render": {
        const config = loadConfig(invocation.options.config);
        return { exitCode: 0, stdout: renderAll(config) };
      }
      case "doctor": {
        const config = loadConfig(invocation.options.config);
        return (sources.doctor ?? defaultDoctor)(config);
      }
      case "init": {
        const config = loadConfig(invocation.options.config);
        return (sources.init ?? defaultInit)(config);
      }
      case "archive once":
      case "archive run": {
        const config = loadConfig(invocation.options.config);
        return (sources.archive ?? defaultArchive)(command === "archive once", config);
      }
      case "backup run": {
        const config = loadConfig(invocation.options.config);
        return (sources.backup ?? defaultBackup)(config);
      }
      case "verify": {
        const config = loadConfig(invocation.options.config);
        return (sources.verify ?? defaultVerify)(invocation, config);
      }
      case "restore": {
        const config = loadConfig(invocation.options.config);
        needed(invocation.options.intoConfig, "--into-config");
        return (sources.restore ?? defaultRestore)(invocation, config);
      }
      case "replicate": {
        const config = loadConfig(invocation.options.config);
        return (sources.replicate ?? defaultReplicate)(invocation, config);
      }
      case "prune": {
        const config = loadConfig(invocation.options.config);
        return (sources.prune ?? defaultPrune)(invocation, config);
      }
      default:
        throw new Error(`unknown command: ${command}`);
    }
  };
}

/** The default command set wired to `ExecTransport` and role-scoped `S3Client` factories. */
export const runCommand = makeRunCommand();
