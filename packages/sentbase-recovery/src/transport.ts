import type { SourceConfig } from "./config.js";
import { isValidPostgresOptionsString, POSTGRES_OPTION_RE } from "./restore.js";

export type { ExecFileImpl, ExecFileImplBytes, ExecResult } from "./exec.js";
import type { ExecFileImpl, ExecFileImplBytes, ExecResult } from "./exec.js";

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
/** One `psql -c` statement: a single SELECT/SHOW/SET/BEGIN/COMMIT, never a second statement. */
const SQL_TEXT = /^(?:SELECT|SHOW|SET|BEGIN|COMMIT)\b[^;]*$/i;

export class ExecTransport {
  private readonly execFile: ExecFileImpl;
  /** Binary channel for `cat`: never decoded, bounded by the caller's cap while it streams. */
  private readonly execFileBytes: ExecFileImplBytes;
  private readonly source: SourceConfig;
  /** null means "not probed yet": a kubectl exec must be probed once, a docker exec already drops. */
  private prefix: string[] | null;
  readonly defaultTimeoutMs: number;
  readonly transferTimeoutMs: number;

  constructor(options: {
    execFile: ExecFileImpl;
    execFileBytes?: ExecFileImplBytes;
    source: SourceConfig;
    privilegePrefix?: string[];
    /** Short default deadline for probes and control queries (default: 30 s). */
    defaultTimeoutMs?: number;
    /** Longer budget for WAL/backup transfers (default: 15 min). */
    transferTimeoutMs?: number;
  }) {
    this.execFile = options.execFile;
    this.execFileBytes = options.execFileBytes ?? (options.execFile as unknown as ExecFileImplBytes);
    this.source = options.source;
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
      return this.execFile("docker", ["exec", "-i", "-u", "postgres", "--", source.container, ...inner], {
        input: options.input,
        timeoutMs,
      });
    }
    return this.execFile(
      "kubectl",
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
    const binary = this.source.transport === "docker" ? "docker" : "kubectl";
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
    const binary = this.source.transport === "docker" ? "docker" : "kubectl";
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

  /** Path-shaped arguments are checked against their declared root before any other rule applies. */
  private assertArgument(argv: readonly string[], index: number): void {
    const arg = argv[index]!;
    if (this.isSqlSlot(argv, index) || this.isOptionSlot(argv, index) || this.isPresenceProbe(argv, index)) {
      return;
    }
    if (arg.includes("/") || arg === "..") {
      // `-C <pgdata>` / `pg_verifybackup -n <pgdata>` address the root itself; both roots are declared.
      if (arg === this.source.spool || arg === this.source.pgdata) return;
      if (this.underRoot(arg, this.source.spool, (name) => SPOOL_NAME.test(name) || TEMP_NAME.test(name))) return;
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
  psql: (role: string, sql: string): string[] => [
    "psql",
    "-U",
    role,
    "-X",
    "-A",
    "-t",
    "-v",
    "ON_ERROR_STOP=1",
    "-c",
    sql,
  ],
  psqlSession: (role: string): string[] => ["psql", "-U", role, "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1"],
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
