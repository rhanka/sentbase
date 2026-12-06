import type { CredentialRole, TargetConfig } from "./config.js";
import { credentialsFor } from "./config.js";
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

/** Bucket-relative key to `s3://` url; refuses anything that could escape the bucket. */
export function toUrl(target: TargetConfig, key: string): string {
  if (key.startsWith("/")) throw new Error("object key must not start with a slash");
  if (key.split("/").some((segment) => segment === ".." || segment === ".")) {
    throw new Error("object key must not contain . or .. segments");
  }
  return `s3://${target.bucket}/${key}`;
}

export class S3Client {
  private readonly target: TargetConfig;
  private readonly role: CredentialRole;
  private readonly env: NodeJS.ProcessEnv;
  private readonly execFile: S5Exec;
  private readonly binary: string;
  readonly timeoutMs: number;

  constructor(options: {
    target: TargetConfig;
    role: CredentialRole;
    env: NodeJS.ProcessEnv;
    execFile: S5Exec;
    binary?: string;
    timeoutMs?: number;
  }) {
    this.target = options.target;
    this.role = options.role;
    this.env = options.env;
    this.execFile = options.execFile;
    this.binary = options.binary ?? "s5cmd";
    this.timeoutMs = options.timeoutMs ?? 15 * 60_000;
  }

  get name(): string {
    return this.target.name;
  }

  private assertAllowed(verb: "put" | "get" | "list" | "delete"): void {
    if (!ALLOWED[this.role].includes(verb)) {
      throw new Error(`the ${this.role} role may not ${VERB_FOR[verb]} on target ${this.target.name}`);
    }
  }

  /** Only the active role's variables reach the child environment (design §3.5). */
  private childEnv(): NodeJS.ProcessEnv {
    const credentials = credentialsFor(this.target, this.role, this.env);
    const env: NodeJS.ProcessEnv = {
      PATH: this.env.PATH,
      HOME: this.env.HOME,
      AWS_ACCESS_KEY_ID: credentials.accessKeyId,
      AWS_SECRET_ACCESS_KEY: credentials.secretAccessKey,
      AWS_REGION: this.target.region,
      AWS_DEFAULT_REGION: this.target.region,
    };
    if (credentials.sessionToken) env.AWS_SESSION_TOKEN = credentials.sessionToken;
    return env;
  }

  private async run(args: string[], input?: string): Promise<ExecResult> {
    return this.execFile(
      this.binary,
      ["--endpoint-url", this.target.endpoint, "--region", this.target.region, ...args],
      { input, env: this.childEnv() },
    );
  }

  async put(key: string, sealed: Buffer): Promise<void> {
    this.assertAllowed("put");
    const result = await this.run(["pipe", toUrl(this.target, key)], sealed.toString("binary"));
    if (result.code !== 0) {
      throw new Error(`put ${key} on ${this.target.name} failed (${result.code}): ${result.stderr.trim()}`);
    }
  }

  async get(key: string): Promise<Buffer> {
    this.assertAllowed("get");
    const result = await this.run(["cat", toUrl(this.target, key)]);
    if (result.code !== 0) {
      throw new Error(`get ${key} on ${this.target.name} failed (${result.code}): ${result.stderr.trim()}`);
    }
    return Buffer.from(result.stdout, "binary");
  }

  /** `ls` of a prefix or one object; a missing key is an empty listing, any other error is raised. */
  async ls(prefixOrKey: string): Promise<ListEntryS3[]> {
    this.assertAllowed("list");
    const result = await this.run(["--json", "ls", toUrl(this.target, prefixOrKey)]);
    if (result.code !== 0) {
      if (/NoSuchKey|NoSuchBucket|not exist/i.test(result.stderr)) return [];
      throw new Error(`ls ${prefixOrKey} on ${this.target.name} failed (${result.code}): ${result.stderr.trim()}`);
    }
    return parseLsJson(result.stdout, this.target.bucket);
  }

  /** Size of one object, or null when it is absent. */
  async head(key: string): Promise<ListEntryS3 | null> {
    const entries = await this.ls(key);
    return entries.find((entry) => entry.key === key) ?? null;
  }

  async remove(key: string): Promise<void> {
    this.assertAllowed("delete");
    const result = await this.run(["rm", toUrl(this.target, key)]);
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
