import type { CredentialRole, TargetConfig } from "./config.js";
import { credentialsFor } from "./config.js";
import type { BinaryBinding } from "./binding.js";
import type { ExecFileImpl, ExecResult } from "./exec.js";

/**
 * The S3 port: one module between the runner and `s5cmd` (design §8). The design keeps `s5cmd` behind a
 * single port so its licence closure and version stay a lot 0.2 question; nothing else in the package
 * spawns it. One credential role per instance, and each role may only do what its name says.
 */

export type S5Exec = ExecFileImpl;

export interface ListEntryS3 {
  key: string;
  size: number;
  lastModified: string;
}

const ALLOWED: Record<CredentialRole, readonly ("put" | "get" | "list" | "delete")[]> = {
  writer: ["put", "list"],
  reader: ["get", "list"],
  pruner: ["list", "delete"],
};

const VERB_FOR: Record<"put" | "get" | "list" | "delete", string> = {
  put: "write",
  get: "read",
  list: "list",
  delete: "delete",
};

/** Bucket-relative key to `s3://` url; refuses anything that could escape the bucket or be read as a glob. */
export function toUrl(target: TargetConfig, key: string): string {
  assertInsideBucket(key);
  // `s5cmd` reads `*`, `?` and `[...]` as globs; single-object operations must address one literal key.
  if (/[*?[\]]/.test(key)) throw new Error("object key must not contain glob characters");
  return `s3://${target.bucket}/${key}`;
}

/** Prefix listing url: same confinement, with the one recursive wildcard `s5cmd ls` needs. */
export function prefixUrl(target: TargetConfig, prefix: string): string {
  assertInsideBucket(prefix);
  if (/[*?[\]]/.test(prefix)) throw new Error("listing prefix must not contain glob characters");
  return `s3://${target.bucket}/${prefix.endsWith("/") ? `${prefix}*` : `${prefix}/*`}`;
}

function assertInsideBucket(key: string): void {
  if (key.startsWith("/")) throw new Error("object key must not start with a slash");
  if (key.split("/").some((segment) => segment === ".." || segment === ".")) {
    throw new Error("object key must not contain . or .. segments");
  }
}

export class S3Client {
  private readonly target: TargetConfig;
  private readonly role: CredentialRole;
  private readonly env: NodeJS.ProcessEnv;
  private readonly execFile: S5Exec;
  /** The only source of the executable: the pinned bytes, never the name on `PATH`. */
  private readonly binding: BinaryBinding;
  readonly prefix: string;
  readonly timeoutMs: number;

  constructor(options: {
    target: TargetConfig;
    role: CredentialRole;
    env: NodeJS.ProcessEnv;
    execFile: S5Exec;
    prefix: string;
    /** Required: a client that cannot name the bytes it will spawn does not exist. */
    binding: BinaryBinding;
    timeoutMs?: number;
  }) {
    this.target = options.target;
    this.role = options.role;
    this.env = options.env;
    this.execFile = options.execFile;
    this.binding = options.binding;
    if (typeof options.prefix !== "string" || options.prefix.length === 0 || !options.prefix.endsWith("/")) {
      throw new Error("S3Client requires a non-empty tenant prefix ending with /");
    }
    assertInsideBucket(options.prefix);
    if (/[*?[\]]/.test(options.prefix)) throw new Error("client prefix must not contain glob characters");
    this.prefix = options.prefix;
    this.timeoutMs = options.timeoutMs ?? 15 * 60_000;
  }

  get name(): string {
    return this.target.name;
  }

  private assertPrefix(key: string): void {
    if (!key.startsWith(this.prefix)) {
      throw new Error(`key ${key} lies outside the configured prefix ${this.prefix}`);
    }
  }

  private assertAllowed(verb: "put" | "get" | "list" | "delete"): void {
    if (!ALLOWED[this.role].includes(verb)) {
      throw new Error(`the ${this.role} role may not ${VERB_FOR[verb]} on target ${this.target.name}`);
    }
  }

  /**
   * Only the active role's variables reach the child environment (design §3.5). The shared config and
   * credential files are neutralised so a host `~/.aws` profile cannot silently override the role.
   */
  private childEnv(): NodeJS.ProcessEnv {
    const credentials = credentialsFor(this.target, this.role, this.env);
    const env: NodeJS.ProcessEnv = {
      PATH: this.env.PATH,
      HOME: this.env.HOME,
      AWS_CONFIG_FILE: "/dev/null",
      AWS_SHARED_CREDENTIALS_FILE: "/dev/null",
      AWS_EC2_METADATA_DISABLED: "true",
      AWS_ACCESS_KEY_ID: credentials.accessKeyId,
      AWS_SECRET_ACCESS_KEY: credentials.secretAccessKey,
      AWS_REGION: this.target.region,
      AWS_DEFAULT_REGION: this.target.region,
    };
    if (credentials.sessionToken) env.AWS_SESSION_TOKEN = credentials.sessionToken;
    return env;
  }

  private async run(args: string[], input?: string): Promise<ExecResult> {
    // The binding decides the bytes: its `file()` re-checks the pin before every spawn and refuses on drift.
    const file = await this.binding.file();
    return this.execFile(
      file,
      ["--endpoint-url", this.target.endpoint, ...args],
      { input, env: this.childEnv(), timeoutMs: this.timeoutMs },
    );
  }

  async put(key: string, sealed: Buffer): Promise<void> {
    this.assertAllowed("put");
    this.assertPrefix(key);
    const result = await this.run(["pipe", toUrl(this.target, key)], sealed.toString("binary"));
    if (result.code !== 0) {
      throw new Error(`put ${key} on ${this.target.name} failed (${result.code}): ${result.stderr.trim()}`);
    }
  }

  async get(key: string): Promise<Buffer> {
    this.assertAllowed("get");
    this.assertPrefix(key);
    const result = await this.run(["cat", "--raw", toUrl(this.target, key)]);
    if (result.code !== 0) {
      throw new Error(`get ${key} on ${this.target.name} failed (${result.code}): ${result.stderr.trim()}`);
    }
    return Buffer.from(result.stdout, "binary");
  }

  /**
   * `ls` of a prefix or one object; a missing key is an empty listing, any other error is raised. A prefix
   * ending in `/` gets a trailing `*` because `s5cmd ls` without it lists one delimiter level and returns
   * directories rather than the objects below them. An exact object key is listed without a wildcard, which
   * `s5cmd` still resolves as a prefix, so every caller must filter the result for the exact key.
   */
  async ls(prefixOrKey: string): Promise<ListEntryS3[]> {
    this.assertAllowed("list");
    this.assertPrefix(prefixOrKey);
    const lsArgs = prefixOrKey.endsWith("/")
      ? ["--json", "ls", prefixUrl(this.target, prefixOrKey)]
      : ["--json", "ls", toUrl(this.target, prefixOrKey)];
    const result = await this.run(lsArgs);
    if (result.code !== 0) {
      const output = `${result.stderr}\n${result.stdout}`;
      // A missing bucket is a configuration error, never an empty archive: it must fail closed.
      if (/NoSuchBucket/i.test(output)) {
        throw new Error(`bucket ${this.target.bucket} does not exist on ${this.target.name}`);
      }
      if (/NoSuchKey|no object found|not exist/i.test(output)) return [];
      throw new Error(`ls ${prefixOrKey} on ${this.target.name} failed (${result.code}): ${result.stderr.trim()}`);
    }
    return parseLsJson(result.stdout, this.target.bucket);
  }

  /** Size of one object, or null when it is absent. */
  async head(key: string): Promise<ListEntryS3 | null> {
    if (key.endsWith("/")) throw new Error("head requires an object key, not a prefix");
    const entries = await this.ls(key);
    return entries.find((entry) => entry.key === key) ?? null;
  }

  async remove(key: string): Promise<void> {
    this.assertAllowed("delete");
    this.assertPrefix(key);
    const result = await this.run(["rm", "--raw", toUrl(this.target, key)]);
    if (result.code !== 0) {
      throw new Error(`rm ${key} on ${this.target.name} failed (${result.code}): ${result.stderr.trim()}`);
    }
  }
}

/** `s5cmd --json ls` emits one JSON object per line, without the bucket in `key`. */
export function parseLsJson(stdout: string, bucket: string): ListEntryS3[] {
  const entries: ListEntryS3[] = [];
  for (const line of stdout.split("\n")) {
    const trimmed = line.trim();
    if (!trimmed.startsWith("{")) continue;
    let parsed: Record<string, unknown>;
    try {
      parsed = JSON.parse(trimmed) as Record<string, unknown>;
    } catch {
      continue;
    }
    // A non-recursive listing reports directories; they are not objects and must not become entries.
    if (parsed.type === "directory") continue;
    const rawKey = typeof parsed.key === "string" ? parsed.key : typeof parsed.name === "string" ? parsed.name : "";
    if (!rawKey) continue;
    const key = rawKey.startsWith(`s3://${bucket}/`) ? rawKey.slice(`s3://${bucket}/`.length) : rawKey;
    entries.push({
      key,
      size: typeof parsed.size === "number" ? parsed.size : 0,
      lastModified: typeof parsed.last_modified === "string" ? parsed.last_modified : "",
    });
  }
  return entries;
}
