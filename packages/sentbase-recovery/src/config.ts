import { isAbsolute, posix } from "node:path";
import { kidOf } from "./sbenc.js";

export type TransportKind = "kubectl" | "docker";
export type Profile = "standard" | "geo";

/** Where the database lives and how the runner reaches it (design §2, §8). */
export interface SourceConfig {
  transport: TransportKind;
  namespace?: string;
  pod?: string;
  container: string;
  pgdata: string;
  spool: string;
  role: string;
  replicationRole: string;
  failureDomain: string;
}

export interface CredentialEnv {
  accessKey: string;
  secretKey: string;
  sessionToken?: string;
}

export interface CredentialsEnv {
  writer: CredentialEnv;
  reader: CredentialEnv;
  pruner: CredentialEnv;
}

export type CredentialRole = keyof CredentialsEnv;

export interface TargetConfig {
  name: string;
  bucket: string;
  endpoint: string;
  region: string;
  failureDomain: string;
  required: boolean;
  credentialsEnv: CredentialsEnv;
}

export interface EncryptionConfig {
  mode: "sbenc1" | "none";
  publicKey?: string;
}

export interface ScheduleConfig {
  pollSeconds: number;
  heartbeatSeconds: number;
  baseBackup: "daily";
}

export interface CheckConfig {
  name: string;
  sql: string;
}

/**
 * One binary the runner executes: where its bytes are and the digest they must have (branch
 * `feat/recovery-binary-binding`). `sha256` is the pin an image needs, since a tenant image ships no
 * `tools/admission/binaries.json`; `platform` defaults to the running one.
 */
export interface BinaryConfig {
  path?: string;
  sha256?: string;
  platform?: string;
}

export type BinariesConfig = Record<string, BinaryConfig>;

export interface RecoveryConfig {
  tenant: string;
  cluster: string;
  profile: Profile;
  /**
   * The sentbase recovery runner image the rendered tenant pod runs, by digest
   * (`<name>[:<tag>]@sha256:<64 hex>`). Optional in the file — a `lab` checkout and the pod runtime itself do
   * not need it — but `renderDeployment`/`renderCronJob` refuse to render a pod without it: there is no
   * placeholder image a tenant could apply by mistake. Validated whenever present.
   */
  runnerImage?: string;
  source: SourceConfig;
  targets: TargetConfig[];
  encryption: EncryptionConfig;
  schedule: ScheduleConfig;
  retention: { baseBackups: number };
  checks: CheckConfig[];
  /** Empty unless the operator pins the binaries the runner spawns. */
  binaries: BinariesConfig;
}

/** Thresholds per profile: RPO and base-backup interval in minutes (design §5, §8). */
export const PROFILES: Record<Profile, { rpoMinutes: number; baseIntervalMinutes: number }> = {
  standard: { rpoMinutes: 15, baseIntervalMinutes: 24 * 60 },
  geo: { rpoMinutes: 60, baseIntervalMinutes: 24 * 60 },
};

export class ConfigError extends Error {
  readonly messages: string[];
  constructor(messages: string[]) {
    super(messages.join("; "));
    this.name = "ConfigError";
    this.messages = messages;
  }
}

const ENV_NAME = /^[A-Z][A-Z0-9_]*$/;
const NAME = /^[a-z0-9][a-z0-9-]{0,62}$/;
const BUCKET = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/;
/** A container, role or region name: no leading `-`, so it can never be read as a flag by docker or kubectl. */
const IDENTIFIER = /^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/;
/** A Kubernetes object name as the API server accepts it (RFC 1123 label or subdomain). */
const OBJECT_NAME = /^[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?$/;
/**
 * `source.spool` reaches `archive_command = '…'`, which PostgreSQL hands to `/bin/sh -c`, and
 * `source.pgdata` reaches `pg_ctl`/`tar`. Both are interpolated into a single-quoted config value, so only a
 * plain absolute path may appear there: no quote, no `%` placeholder, no shell metacharacter, no `..`.
 */
const SHELL_PATH = /^\/(?!.*(?:^|\/)\.\.(?:\/|$))[A-Za-z0-9/_.-]+$/;
/** An executable name the runner is allowed to bind: no separator, so a config entry names a binary. */
const BINARY_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const HEX64 = /^[0-9a-f]{64}$/;
const PLATFORM = /^[a-z0-9]+\/[a-z0-9]+$/;
/**
 * A digest-pinned image reference: a name (an optional tag is part of it) and an `@sha256:` digest of exactly
 * 64 lowercase hex digits, nothing else. A bare name, a tag alone and a `<placeholder>` all fail: a tag can be
 * re-pointed after review, a digest is the bytes that were reviewed.
 */
const RUNNER_IMAGE_REFERENCE = /^[A-Za-z0-9][A-Za-z0-9._\-/:]*@sha256:[0-9a-f]{64}$/;

/** True when `value` names an image by digest, the only form `config render` puts into a pod spec. */
export function isRunnerImageReference(value: string): boolean {
  return RUNNER_IMAGE_REFERENCE.test(value);
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** True when `inner` equals `outer` or sits below it, after resolving `.` and `..`. */
export function isInside(inner: string, outer: string): boolean {
  const a = posix.resolve(inner);
  const b = posix.resolve(outer);
  if (a === b) return true;
  return a.startsWith(b.endsWith("/") ? b : b + "/");
}

function requireString(
  errors: string[],
  path: string,
  values: Record<string, unknown>,
  key: string,
  pattern?: RegExp,
): string {
  const value = values[key];
  if (typeof value !== "string" || value.length === 0) {
    errors.push(`${path}.${key} is required`);
    return "";
  }
  if (pattern && !pattern.test(value)) {
    errors.push(`${path}.${key} is invalid`);
    return "";
  }
  return value;
}

function requireAbsolute(errors: string[], path: string, values: Record<string, unknown>, key: string): string {
  const value = requireString(errors, path, values, key);
  if (value && !isAbsolute(value)) {
    errors.push(`${path}.${key} must be an absolute path`);
    return "";
  }
  // Absolute is not enough: the path is interpolated into a shell command and a config value.
  if (value && !SHELL_PATH.test(value)) {
    errors.push(`${path}.${key} must be a plain absolute path`);
    return "";
  }
  return value;
}

/**
 * `endpoint` reaches `s5cmd --endpoint-url`, so it must be an https (or http) URL with no credentials in
 * it: inline userinfo would put a secret in a configuration file and in the process list.
 */
function requireEndpoint(errors: string[], path: string, values: Record<string, unknown>, key: string): string {
  const value = requireString(errors, path, values, key);
  if (!value) return "";
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    errors.push(`${path}.${key} must be an http(s) URL`);
    return "";
  }
  if (url.protocol !== "https:" && url.protocol !== "http:") {
    errors.push(`${path}.${key} must be an http(s) URL`);
    return "";
  }
  if (url.username !== "" || url.password !== "") {
    errors.push(`${path}.${key} must not carry credentials`);
    return "";
  }
  return value;
}

function credentialEnv(errors: string[], path: string, value: unknown): CredentialEnv {
  if (!isObject(value)) {
    errors.push(`${path} is required`);
    return { accessKey: "", secretKey: "" };
  }
  const accessKey = requireString(errors, path, value, "accessKey");
  const secretKey = requireString(errors, path, value, "secretKey");
  // Credentials are referenced by variable name only: a configuration file holds no secret value.
  for (const [field, name] of [["accessKey", accessKey], ["secretKey", secretKey]] as const) {
    if (name && !ENV_NAME.test(name)) {
      errors.push(`${path}.${field} must be an environment variable name`);
    }
  }
  let sessionToken: string | undefined;
  if (value.sessionToken !== undefined) {
    if (typeof value.sessionToken !== "string" || !ENV_NAME.test(value.sessionToken)) {
      errors.push(`${path}.sessionToken must be an environment variable name`);
    } else {
      sessionToken = value.sessionToken;
    }
  }
  return sessionToken !== undefined ? { accessKey, secretKey, sessionToken } : { accessKey, secretKey };
}

/**
 * Validate a parsed configuration object. Every violation is reported at once so an operator fixes one
 * file in one pass; the design's refusals (spool inside PGDATA, failure-domain rule) are enforced here.
 */
export function parseConfig(input: unknown): RecoveryConfig {
  const errors: string[] = [];
  if (!isObject(input)) throw new ConfigError(["config must be a JSON object"]);

  const tenant = requireString(errors, "config", input, "tenant", NAME);
  const cluster = requireString(errors, "config", input, "cluster", NAME);
  const profile = input.profile;
  if (profile !== "standard" && profile !== "geo") errors.push("profile must be standard or geo");

  const rawSource = input.source;
  const source: SourceConfig = {
    transport: "docker",
    container: "",
    pgdata: "",
    spool: "",
    role: "",
    replicationRole: "",
    failureDomain: "",
  };
  if (!isObject(rawSource)) {
    errors.push("source is required");
  } else {
    const transport = rawSource.transport;
    if (transport !== "kubectl" && transport !== "docker") {
      errors.push("source.transport must be kubectl or docker");
    } else {
      source.transport = transport;
    }
    source.container = requireString(errors, "source", rawSource, "container", IDENTIFIER);
    if (transport === "kubectl") {
      source.namespace = requireString(errors, "source", rawSource, "namespace", OBJECT_NAME);
      source.pod = requireString(errors, "source", rawSource, "pod", OBJECT_NAME);
    }
    source.pgdata = requireAbsolute(errors, "source", rawSource, "pgdata");
    source.spool = requireAbsolute(errors, "source", rawSource, "spool");
    source.role = requireString(errors, "source", rawSource, "role", IDENTIFIER);
    source.replicationRole = requireString(errors, "source", rawSource, "replicationRole", IDENTIFIER);
    source.failureDomain = requireString(errors, "source", rawSource, "failureDomain");
    if (source.pgdata && source.spool && isInside(source.spool, source.pgdata)) {
      errors.push("source.spool must be outside source.pgdata");
    }
  }

  const targets: TargetConfig[] = [];
  if (!Array.isArray(input.targets) || input.targets.length === 0) {
    errors.push("targets is required");
  } else {
    input.targets.forEach((raw, index) => {
      const path = `targets[${index}]`;
      if (!isObject(raw)) {
        errors.push(`${path} must be an object`);
        return;
      }
      const credentials = isObject(raw.credentialsEnv) ? raw.credentialsEnv : {};
      if (!isObject(raw.credentialsEnv)) errors.push(`${path}.credentialsEnv is required`);
      const target: TargetConfig = {
        name: requireString(errors, path, raw, "name", NAME),
        bucket: requireString(errors, path, raw, "bucket", BUCKET),
        endpoint: requireEndpoint(errors, path, raw, "endpoint"),
        region: requireString(errors, path, raw, "region", IDENTIFIER),
        failureDomain: requireString(errors, path, raw, "failureDomain"),
        required: raw.required === true,
        credentialsEnv: {
          writer: credentialEnv(errors, `${path}.credentialsEnv.writer`, credentials.writer),
          reader: credentialEnv(errors, `${path}.credentialsEnv.reader`, credentials.reader),
          pruner: credentialEnv(errors, `${path}.credentialsEnv.pruner`, credentials.pruner),
        },
      };
      if (typeof raw.required !== "boolean") errors.push(`${path}.required must be a boolean`);
      targets.push(target);
    });
    if (targets.length && source.failureDomain) {
      const leaves = targets.filter((t) => t.required && t.failureDomain !== source.failureDomain);
      if (leaves.length === 0) {
        errors.push(`targets: no required target leaves the source failure domain ${source.failureDomain}`);
      }
      const names = new Set(targets.map((t) => t.name));
      if (names.size !== targets.length) errors.push("targets: names must be unique");
    }
  }

  const encryption: EncryptionConfig = { mode: "none" };
  if (!isObject(input.encryption)) {
    errors.push("encryption is required");
  } else {
    const mode = input.encryption.mode;
    if (mode !== "sbenc1" && mode !== "none") {
      errors.push("encryption.mode must be sbenc1 or none");
    } else {
      encryption.mode = mode;
    }
    const publicKey = input.encryption.publicKey;
    if (mode === "sbenc1") {
      if (typeof publicKey !== "string" || publicKey.length === 0) {
        errors.push("encryption.publicKey is required when encryption.mode is sbenc1");
      } else {
        // A key that cannot be decoded names no kid, so `init` would write a fence no archive can match.
        try {
          kidOf(publicKey);
          encryption.publicKey = publicKey;
        } catch (error) {
          errors.push(`encryption.publicKey is not a valid sbenc1 public key: ${(error as Error).message}`);
        }
      }
    } else if (publicKey !== undefined) {
      errors.push("encryption.publicKey must be absent when encryption.mode is none");
    }
  }

  const schedule: ScheduleConfig = { pollSeconds: 30, heartbeatSeconds: 60, baseBackup: "daily" };
  if (!isObject(input.schedule)) {
    errors.push("schedule is required");
  } else {
    const poll = input.schedule.pollSeconds;
    const heartbeat = input.schedule.heartbeatSeconds;
    if (!Number.isInteger(poll) || (poll as number) < 1 || (poll as number) > 3600) {
      errors.push("schedule.pollSeconds must be an integer between 1 and 3600");
    } else {
      schedule.pollSeconds = poll as number;
    }
    if (!Number.isInteger(heartbeat) || (heartbeat as number) < 10 || (heartbeat as number) > 3600) {
      errors.push("schedule.heartbeatSeconds must be an integer between 10 and 3600");
    } else {
      schedule.heartbeatSeconds = heartbeat as number;
    }
    if (input.schedule.baseBackup !== "daily") errors.push("schedule.baseBackup must be daily");
  }

  const retention = { baseBackups: 0 };
  if (!isObject(input.retention)) {
    errors.push("retention is required");
  } else {
    const count = input.retention.baseBackups;
    if (!Number.isInteger(count) || (count as number) < 1 || (count as number) > 365) {
      errors.push("retention.baseBackups must be an integer between 1 and 365");
    } else {
      retention.baseBackups = count as number;
    }
  }

  const checks: CheckConfig[] = [];
  if (input.checks !== undefined) {
    if (!Array.isArray(input.checks)) {
      errors.push("checks must be an array");
    } else {
      input.checks.forEach((raw, index) => {
        const path = `checks[${index}]`;
        if (!isObject(raw)) {
          errors.push(`${path} must be an object`);
          return;
        }
        checks.push({
          name: requireString(errors, path, raw, "name"),
          sql: requireString(errors, path, raw, "sql"),
        });
      });
    }
  }

  const binaries = parseBinaries(errors, input.binaries);

  let runnerImage: string | undefined;
  if (input.runnerImage !== undefined) {
    if (typeof input.runnerImage !== "string" || !isRunnerImageReference(input.runnerImage)) {
      errors.push(
        "runnerImage must name the sentbase recovery runner image by digest, for example ghcr.io/<owner>/sentbase-recovery-runner@sha256:<64 lowercase hex>",
      );
    } else {
      runnerImage = input.runnerImage;
    }
  }

  if (errors.length) throw new ConfigError(errors);

  return {
    tenant,
    cluster,
    profile: profile as Profile,
    ...(runnerImage === undefined ? {} : { runnerImage }),
    source,
    targets,
    encryption,
    schedule,
    retention,
    checks,
    binaries,
  };
}

/**
 * Validate `binaries`. The block is optional (the register then supplies the pins), but an entry is strict:
 * a path that is not absolute, a digest that is not 64 lower-case hex, a platform that is not `os/arch` or a
 * field this build does not read are all refused, so a typo cannot silently weaken the binding.
 */
function parseBinaries(errors: string[], value: unknown): BinariesConfig {
  const binaries: BinariesConfig = {};
  if (value === undefined) return binaries;
  if (!isObject(value)) {
    errors.push("binaries must be an object");
    return binaries;
  }
  for (const [name, raw] of Object.entries(value)) {
    const path = `binaries.${name}`;
    if (!BINARY_NAME.test(name)) {
      errors.push(`binaries: ${name} is not a valid binary name`);
      continue;
    }
    if (!isObject(raw)) {
      errors.push(`${path} must be an object`);
      continue;
    }
    for (const field of Object.keys(raw)) {
      if (field !== "path" && field !== "sha256" && field !== "platform") {
        errors.push(`${path}.${field} is not a recognised field`);
      }
    }
    const entry: BinaryConfig = {};
    if (raw.path !== undefined) {
      if (typeof raw.path !== "string" || raw.path.length === 0) {
        errors.push(`${path}.path is required`);
      } else if (!isAbsolute(raw.path)) {
        errors.push(`${path}.path must be an absolute path`);
      } else {
        entry.path = raw.path;
      }
    }
    if (raw.sha256 !== undefined) {
      if (typeof raw.sha256 !== "string" || !HEX64.test(raw.sha256)) {
        errors.push(`${path}.sha256 must be 64 lowercase hex digits`);
      } else {
        entry.sha256 = raw.sha256;
      }
    }
    if (raw.platform !== undefined) {
      if (typeof raw.platform !== "string" || !PLATFORM.test(raw.platform)) {
        errors.push(`${path}.platform must be written os/arch, for example linux/amd64`);
      } else {
        entry.platform = raw.platform;
      }
    }
    binaries[name] = entry;
  }
  return binaries;
}

/** The credential role a command is allowed to read; a command reads only its own role (design §3.5). */
export function credentialsFor(
  target: TargetConfig,
  role: CredentialRole,
  env: NodeJS.ProcessEnv = process.env,
): { accessKeyId: string; secretAccessKey: string; sessionToken?: string } {
  const names = target.credentialsEnv[role];
  const accessKeyId = env[names.accessKey];
  const secretAccessKey = env[names.secretKey];
  if (!accessKeyId || !secretAccessKey) {
    throw new Error(
      `target ${target.name}: environment variables ${names.accessKey} and ${names.secretKey} are required for the ${role} role`,
    );
  }
  let sessionToken: string | undefined;
  if (names.sessionToken !== undefined) {
    const value = env[names.sessionToken];
    if (!value) {
      throw new Error(
        `target ${target.name}: environment variable ${names.sessionToken} is required for the ${role} role`,
      );
    }
    sessionToken = value;
  }
  return { accessKeyId, secretAccessKey, sessionToken };
}
