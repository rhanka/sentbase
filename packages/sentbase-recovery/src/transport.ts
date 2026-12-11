import type { SourceConfig } from "./config.js";
import { assertDockerTransportAllowed, type BinaryBinding, type BinaryMode } from "./binding.js";
import { isValidPostgresOptionsString, POSTGRES_OPTION_RE } from "./restore.js";

export type { ExecFileImpl, ExecFileImplBytes, ExecResult, SpawnImpl, SpawnedProcess } from "./exec.js";
import { defaultSpawn, type ExecFileImpl, type ExecFileImplBytes, type ExecResult, type SpawnImpl, type SpawnedProcess } from "./exec.js";

export interface PrivilegeProbe {
  uid: number;
  /** `id -u postgres` in the container: Alpine 70, Debian 999, CloudNativePG 26. */
  postgresUid?: number | null;
  available: string[];
}

/**
 * Every argument the transport will accept: a fixed binary name, a path under a declared root, a spool
 * file name, or a plain flag/value. Anything else is refused before the child process exists, so a file
 * name read from a listing can never become a shell fragment (design §2).
 *
 * `SAFE_ARG` carries no `/`, so an absolute path always goes through the root checks below: a path-shaped
 * argument is never accepted on its shape alone.
 */
const SPOOL_NAME = /^(?:[0-9A-F]{24}|[0-9A-F]{8}\.history|[0-9A-F]{24}\.[0-9A-F]{8}\.backup)$/;
const TEMP_NAME = /^\.?(?:[0-9A-F]{24}|[0-9A-F]{8}\.history|[0-9A-F]{24}\.[0-9A-F]{8}\.backup)\.tmp$/;
const SAFE_ARG = /^(?!.*\.\.)[A-Za-z0-9_@%+=:.-]+$/;
/** One `psql -c` statement: a single SELECT/SHOW/SET/BEGIN/COMMIT or CREATE TEMP TABLE, never a second statement. */
const SQL_TEXT = /^(?:SELECT|SHOW|SET|BEGIN|COMMIT|CREATE\s+TEMP(?:ORARY)?\s+TABLE)\b[^;]*$/i;
const PGDATA_WRITABLE_FILES = new Set(["postgresql.auto.conf", "recovery.signal"]);
const PGDATA_READABLE_FILES = new Set(["postgresql.auto.conf"]);

export class ExecTransport {
  private readonly execFile: ExecFileImpl;
  /** Binary channel for `cat`: never decoded, bounded by the caller's cap while it streams. */
  private readonly execFileBytes: ExecFileImplBytes;
  /** Streaming channel for `pg_basebackup`, `tar -xf -`, long-lived `psql` lock sessions, and file writes. */
  private readonly spawnImpl: SpawnImpl;
  private readonly source: SourceConfig;
  /**
   * The binding of the container client (`kubectl`), when the caller configured one. It is the only source of
   * that executable; the docker transport keeps the container runtime from `PATH`.
   */
  private readonly binding: BinaryBinding | null;
  /** null means "not probed yet": a kubectl exec must be probed once, a docker exec already drops. */
  private prefix: string[] | null;
  readonly defaultTimeoutMs: number;
  readonly transferTimeoutMs: number;

  constructor(options: {
    execFile: ExecFileImpl;
    execFileBytes?: ExecFileImplBytes;
    spawn?: SpawnImpl;
    source: SourceConfig;
    privilegePrefix?: string[];
    /** `kubectl`'s binding; required for every transport but `docker`, whose runtime is the lab baseline. */
    binding?: BinaryBinding | null;
    /**
     * The run's binary mode. In `image` mode a `docker` transport is refused here with an integrity-kind
     * error, because the client it would spawn from `PATH` is unbound; omitted (the lab callers) keeps the
     * lab baseline. The commands pass their resolver's mode, so the refusal cannot be bypassed by building
     * a transport directly.
     */
    mode?: BinaryMode;
    /** Short default deadline for probes and control queries (default: 30 s). */
    defaultTimeoutMs?: number;
    /** Longer budget for WAL/backup transfers (default: 15 min). */
    transferTimeoutMs?: number;
  }) {
    this.execFile = options.execFile;
    this.execFileBytes = options.execFileBytes ?? (options.execFile as unknown as ExecFileImplBytes);
    this.spawnImpl = options.spawn ?? defaultSpawn;
    this.source = options.source;
    this.binding = options.binding ?? null;
    if (options.mode !== undefined) assertDockerTransportAllowed(options.mode, options.source.transport);
    if (options.source.transport !== "docker" && this.binding === null) {
      throw new Error(
        `refusing a ${options.source.transport} transport without a binary binding: the runner will not spawn a client it cannot hash`,
      );
    }
    this.prefix =
      options.privilegePrefix ?? (options.source.transport === "docker" ? [] : null);
    this.defaultTimeoutMs = options.defaultTimeoutMs ?? 30_000;
    this.transferTimeoutMs = options.transferTimeoutMs ?? 15 * 60_000;
  }

  get pgdata(): string {
    return this.source.pgdata;
  }

  get spool(): string {
    return this.source.spool;
  }

  /** True once the transport knows which user it will run as inside the container. */
  get probed(): boolean {
    return this.prefix !== null;
  }

  /** Set once `doctor` has read the container's uid (design §2). */
  setPrivilegePrefix(probe: PrivilegeProbe): void {
    const source = this.source;
    if (source.transport === "docker") {
      // `docker exec -u postgres` already runs unprivileged: stacking su-exec/gosu on top fails.
      this.prefix = [];
      return;
    }
    this.prefix = privilegeDropPrefix(probe);
  }

  /**
   * True when the argv may carry a statement in its `-c` slot: only `psql`, and only the argument that
   * follows the `-c` flag. Any other slot is a value of a fixed shape.
   */
  private isSqlSlot(argv: readonly string[], index: number): boolean {
    if (argv[0] !== "psql") return false;
    const flag = argv[index - 1];
    return flag === "-c" && SQL_TEXT.test(argv[index]!.trim());
  }

  private isOptionSlot(argv: readonly string[], index: number): boolean {
    // `pg_ctl -o "<server options>"`: the `-o` value is handed to postgres, not to a shell.
    return argv[0] === "pg_ctl" && argv[index - 1] === "-o" && isValidPostgresOptionsString(argv[index]!);
  }

  /**
   * The one shell script the runner uses: `sh -c 'command -v "$1"' sh <helper>`. `command` is a builtin, so
   * the probe cannot run it directly; the helper name is the only interpolated value and it is a constant.
   */
  private isPresenceProbe(argv: readonly string[], index: number): boolean {
    if (argv[0] !== "sh" || argv[1] !== "-c" || argv[2] !== 'command -v "$1"') return false;
    // Trailing positions: `sh`, `-c`, script, `$0`, helper.
    return (index === 2 || index === 3 || index === 4) && argv.length === 5;
  }

  /**
   * The executable that carries the database-side commands: the pinned file, hashed before the spawn.
   *
   * A `docker` transport may run without one — the container runtime is the lab baseline, not an admitted
   * binary. Any other transport spawns `kubectl`, so a transport without its binding refuses to exist rather
   * than fall back to the name on `PATH`: the constructor is where that refusal belongs, before any child.
   */
  private async executable(): Promise<string> {
    if (this.binding !== null) return this.binding.file();
    return "docker";
  }

  /** Run one argv inside the database container; never builds a shell string. */
  async run(argv: readonly string[], options: { input?: string; timeoutMs?: number } = {}): Promise<ExecResult> {
    if (argv.length === 0) throw new Error("empty argv");
    if (this.prefix === null) {
      throw new Error("transport has no privilege decision yet: probe the container user first");
    }
    for (let index = 0; index < argv.length; index++) this.assertArgument(argv, index);
    const source = this.source;
    const inner = [...this.prefix, ...argv];
    const timeoutMs = options.timeoutMs ?? this.defaultTimeoutMs;
    if (source.transport === "docker") {
      return this.execFile(
        await this.executable(),
        ["exec", "-i", "-u", "postgres", "--", source.container, ...inner],
        { input: options.input, timeoutMs },
      );
    }
    return this.execFile(
      await this.executable(),
      [
        "exec",
        "-i",
        "-n",
        source.namespace ?? "",
        source.pod ?? "",
        "-c",
        source.container,
        "--",
        ...inner,
      ],
      { input: options.input, timeoutMs },
    );
  }

  /** Wrap an already validated argv in the container transport for the binary channel. */
  private reserve(argv: readonly string[]): string[] {
    const source = this.source;
    if (source.transport === "docker") {
      return ["exec", "-i", "-u", "postgres", "--", source.container, ...argv];
    }
    return [
      "exec",
      "-i",
      "-n",
      source.namespace ?? "",
      source.pod ?? "",
      "-c",
      source.container,
      "--",
      ...argv,
    ];
  }

  /** Read a spool file as bytes through the exec, capped so a hostile listing cannot exhaust memory. */
  async cat(name: string, cap: number, options: { timeoutMs?: number } = {}): Promise<Buffer> {
    if (!SPOOL_NAME.test(name)) throw new Error(`refusing to cat ${name}: not a spool file name`);
    if (!Number.isInteger(cap) || cap <= 0) throw new Error(`cat needs a positive byte cap, got ${cap}`);
    if (this.prefix === null) {
      throw new Error("transport has no privilege decision yet: probe the container user first");
    }
    const binary = await this.executable();
    const inside = this.reserve([...this.prefix, "cat", `${this.source.spool}/${name}`]);
    const result = await this.execFileBytes(binary, inside, {
      maxBuffer: cap,
      timeoutMs: options.timeoutMs ?? this.transferTimeoutMs,
    });
    if (result.code !== 0) throw new Error(`cat ${name} exited ${result.code}: ${result.stderr.trim()}`);
    // The child is killed at `cap`, so a bigger buffer means the cap was exceeded, not silently truncated.
    if (result.stdout.length > cap) {
      throw new Error(`cat ${name} produced ${result.stdout.length} bytes, above the ${cap} cap`);
    }
    return result.stdout;
  }

  /**
   * Constrained privileged read for a direct `pg_wal/<8-hex>.history` file (design §3.6). The name is
   * formatted strictly from a validated 32-bit timeline integer and capped at 1 MiB.
   */
  async catHistory(timeline: number, cap = 1024 * 1024, options: { timeoutMs?: number } = {}): Promise<Buffer> {
    if (!Number.isInteger(timeline) || timeline < 2 || timeline > 0xffff_ffff) {
      throw new Error(`refusing to read history for invalid timeline ${timeline}`);
    }
    if (!Number.isInteger(cap) || cap <= 0 || cap > 1024 * 1024) {
      throw new Error(`catHistory needs a byte cap in 1..1048576, got ${cap}`);
    }
    if (this.prefix === null) {
      throw new Error("transport has no privilege decision yet: probe the container user first");
    }
    const name = `${timeline.toString(16).toUpperCase().padStart(8, "0")}.history`;
    const binary = await this.executable();
    const inside = this.reserve([...this.prefix, "cat", `${this.source.pgdata}/pg_wal/${name}`]);
    const result = await this.execFileBytes(binary, inside, {
      maxBuffer: cap,
      timeoutMs: options.timeoutMs ?? this.defaultTimeoutMs,
    });
    if (result.code !== 0) {
      throw new Error(`cat pg_wal/${name} exited ${result.code}: ${result.stderr.trim()}`);
    }
    if (result.stdout.length > cap) {
      throw new Error(`cat pg_wal/${name} produced ${result.stdout.length} bytes, above the ${cap} cap`);
    }
    return result.stdout;
  }

  /** Spawn a streaming child process inside the database container with an explicit validated argv. */
  async spawn(argv: readonly string[]): Promise<SpawnedProcess> {
    if (argv.length === 0) throw new Error("empty argv");
    if (this.prefix === null) {
      throw new Error("transport has no privilege decision yet: probe the container user first");
    }
    for (let index = 0; index < argv.length; index++) this.assertArgument(argv, index);
    const binary = await this.executable();
    const inside = this.reserve([...this.prefix, ...argv]);
    return this.spawnImpl(binary, inside);
  }

  private async streamWriteToValidatedPath(targetPath: string, bytes: Buffer): Promise<void> {
    if (this.prefix === null) {
      throw new Error("transport has no privilege decision yet: probe the container user first");
    }
    const binary = await this.executable();
    // Constant POSIX sh redirection script: the destination path is passed strictly as $1 after validation.
    const inside = this.reserve([...this.prefix, "sh", "-c", 'cat > "$1"', "sh", targetPath]);
    const proc = this.spawnImpl(binary, inside);
    const errChunks: Buffer[] = [];
    proc.stderr.on("data", (chunk: Buffer) => errChunks.push(Buffer.from(chunk)));
    proc.stdout.resume();
    await new Promise<void>((resolve, reject) => {
      proc.stdin.once("error", reject);
      proc.stdin.end(bytes, () => resolve());
    }).catch(() => {
      // Wait for exit below to report the child stderr cleanly.
    });
    const res = await proc.exit;
    if (res.code !== 0) {
      throw new Error(`write ${targetPath} exited ${res.code}: ${Buffer.concat(errChunks).toString("utf8").trim()}`);
    }
  }

  /** Write a validated WAL/history file into `spool` (used as `stagingDir` during restore). */
  async writeSpoolFile(name: string, bytes: Buffer): Promise<void> {
    if (!SPOOL_NAME.test(name)) throw new Error(`refusing to write ${name}: not a spool file name`);
    await this.streamWriteToValidatedPath(`${this.source.spool}/${name}`, bytes);
  }

  /** Write an allowlisted recovery control file inside `pgdata` (`postgresql.auto.conf` or `recovery.signal`). */
  async writePgdataFile(name: "postgresql.auto.conf" | "recovery.signal", content: string): Promise<void> {
    if (!PGDATA_WRITABLE_FILES.has(name)) throw new Error(`refusing to write ${name} inside pgdata`);
    await this.streamWriteToValidatedPath(`${this.source.pgdata}/${name}`, Buffer.from(content, "utf8"));
  }

  /** Read an allowlisted control file inside `pgdata`, returning null when absent. */
  async readPgdataFile(name: "postgresql.auto.conf", cap = 1024 * 1024): Promise<string | null> {
    if (!PGDATA_READABLE_FILES.has(name)) throw new Error(`refusing to read ${name} inside pgdata`);
    if (this.prefix === null) {
      throw new Error("transport has no privilege decision yet: probe the container user first");
    }
    const result = await this.run(["cat", `${this.source.pgdata}/${name}`]);
    if (result.code !== 0) {
      if (/No such file|not found/i.test(result.stderr)) return null;
      throw new Error(`cat ${name} exited ${result.code}: ${result.stderr.trim()}`);
    }
    if (Buffer.byteLength(result.stdout, "utf8") > cap) {
      throw new Error(`${name} exceeds the ${cap}-byte cap`);
    }
    return result.stdout;
  }

  /** Read `postgres.log` from the staging directory (`spool`), returning empty string when absent. */
  async readLogTail(maxBytes = 64 * 1024): Promise<string> {
    const result = await this.run(["cat", `${this.source.spool}/postgres.log`]);
    if (result.code !== 0) return "";
    if (result.stdout.length <= maxBytes) return result.stdout;
    return result.stdout.slice(-maxBytes);
  }

  /** Path-shaped arguments are checked against their declared root before any other rule applies. */
  private assertArgument(argv: readonly string[], index: number): void {
    const arg = argv[index]!;
    if (this.isSqlSlot(argv, index) || this.isOptionSlot(argv, index) || this.isPresenceProbe(argv, index)) {
      return;
    }
    if (arg.includes("/") || arg === "..") {
      // `-C <pgdata>` / `pg_verifybackup -n <pgdata>` address the root itself; both roots are declared.
      if (arg === this.source.spool || arg === this.source.pgdata) return;
      if (
        this.underRoot(
          arg,
          this.source.spool,
          (name) => SPOOL_NAME.test(name) || TEMP_NAME.test(name) || name === "postgres.log",
        )
      ) {
        return;
      }
      if (this.underRoot(arg, this.source.pgdata, (rest) => /^[A-Za-z0-9_.-]+$/.test(rest))) return;
      throw new Error(`refusing path argument at position ${index}: outside the declared roots`);
    }
    if (SAFE_ARG.test(arg)) return;
    // The value is never echoed: a SQL statement or a credential-like token must not reach a log.
    throw new Error(`refusing argument at position ${index}: outside the allowed shapes`);
  }

  private underRoot(arg: string, root: string, accept: (rest: string) => boolean): boolean {
    const prefix = `${root}/`;
    if (!arg.startsWith(prefix)) return false;
    const rest = arg.slice(prefix.length);
    if (rest === "" || rest.split("/").some((segment) => segment === ".." || segment === ".")) return false;
    return accept(rest);
  }
}

/**
 * Design §2: every database-side command runs as `postgres`. The official image's entrypoint moved to
 * `gosu` while older builds ship `su-exec`, so the uid decides and both are probed. The postgres uid is
 * distribution specific (70 Alpine, 999 Debian, 26 CloudNativePG), so it comes from the container.
 */
export function privilegeDropPrefix(probe: PrivilegeProbe): string[] {
  const postgresUid = probe.postgresUid ?? 70;
  if (probe.uid === postgresUid) return [];
  if (probe.uid !== 0) throw new Error(`exec runs as uid ${probe.uid}; refusing to run database commands`);
  for (const helper of ["su-exec", "gosu"]) {
    if (probe.available.includes(helper)) return [helper, "postgres"];
  }
  throw new Error("no privilege drop available for uid 0");
}

/** Argv shapes the runner uses; kept here so both transports render the same command. */
export const commandArgv = {
  psql: (role: string, sql: string, database = "postgres"): string[] => [
    "psql",
    "-U",
    role,
    "-d",
    database,
    "-X",
    "-A",
    "-t",
    "-v",
    "ON_ERROR_STOP=1",
    "-c",
    sql,
  ],
  psqlSession: (role: string, database = "postgres"): string[] => [
    "psql",
    "-U",
    role,
    "-d",
    database,
    "-X",
    "-A",
    "-t",
    "-v",
    "ON_ERROR_STOP=1",
  ],
  pgBasebackup: (role: string, backupId: string): string[] => [
    "pg_basebackup",
    "-U",
    role,
    "-D",
    "-",
    "-Ft",
    "-X",
    "none",
    "-c",
    "fast",
    "--manifest-checksums=SHA256",
    "-l",
    backupId,
  ],
  pgVerifybackup: (pgdata: string, extra: string[] = []): string[] => [
    "pg_verifybackup",
    "-n",
    pgdata,
    ...extra,
  ],
  pgCtl: (pgdata: string, ...rest: (string | readonly string[])[]): string[] => {
    const out = ["pg_ctl", "-D", pgdata];
    for (const item of rest) {
      if (typeof item === "string") {
        out.push(item);
      } else if (item.length > 0) {
        for (const opt of item) {
          if (!POSTGRES_OPTION_RE.test(opt)) {
            throw new Error(`refusing invalid postgresOptions entry for pg_ctl -o`);
          }
        }
        out.push("-o", item.join(" "));
      }
    }
    return out;
  },
  tarExtract: (pgdata: string): string[] => [
    "tar",
    "-xf",
    "-",
    "-C",
    pgdata,
    // The restored tree belongs to the database user, not to whoever wrote the archive.
    "--no-same-owner",
    "--no-same-permissions",
  ],
  rm: (path: string): string[] => ["rm", "-f", path],
};
