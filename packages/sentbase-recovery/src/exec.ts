import { execFile as execFileCallback, spawn as spawnChild } from "node:child_process";
import type { Readable, Writable } from "node:stream";

export interface ExecResult {
  stdout: string;
  stderr: string;
  code: number;
}

/** Bytes straight from the child, so binary payloads never pass through a text decoding. */
export interface ExecBytesResult {
  stdout: Buffer;
  stderr: string;
  code: number;
}

export type ExecFileImpl = (
  file: string,
  args: readonly string[],
  options?: {
    input?: string;
    env?: NodeJS.ProcessEnv;
    encoding?: "utf8";
    timeoutMs?: number;
    /** Bound the child's stdout while it is being read, not after it is buffered. */
    maxBuffer?: number;
  },
) => Promise<ExecResult>;

/** The production implementation: `execFile` with an explicit argv, never a shell. */
export const defaultExecFile: ExecFileImpl = (file, args, options = {}) =>
  new Promise((resolve, reject) => {
    const child = execFileCallback(
      file,
      [...args],
      {
        encoding: "buffer",
        maxBuffer: options.maxBuffer ?? 512 * 1024 * 1024,
        env: options.env ?? process.env,
        // Without a deadline a hung socket stalls the archiver while it holds the advisory lock.
        ...(options.timeoutMs === undefined ? {} : { timeout: options.timeoutMs }),
      },
      (error, stdout, stderr) => {
        const code = error ? (typeof error.code === "number" ? error.code : 1) : 0;
        const result: ExecResult = {
          stdout: Buffer.from(stdout as Buffer).toString("binary"),
          stderr: Buffer.from(stderr as Buffer).toString("utf8"),
          code,
        };
        if (error && typeof error.code !== "number") reject(error);
        else resolve(result);
      },
    );
    // A child that exits before reading its stdin (a 403 on `pipe`) raises EPIPE on the write side; without
    // a listener that EPIPE is an uncaught event that takes the whole process down.
    child.stdin?.on("error", () => {});
    if (options.input !== undefined) child.stdin?.end(Buffer.from(options.input, "binary"));
    else child.stdin?.end();
  });

/**
 * Same spawn, but stdout stays a `Buffer`. A text decoding would turn every non-UTF-8 byte into U+FFFD,
 * which silently corrupts a compressed segment read back through `cat`.
 */
export const defaultExecFileBytes: ExecFileImplBytes = (file, args, options = {}) =>
  new Promise((resolve, reject) => {
    const child = execFileCallback(
      file,
      [...args],
      {
        encoding: "buffer",
        // `maxBuffer` is the streaming bound: the child is killed once it has written more than this.
        maxBuffer: options.maxBuffer ?? 512 * 1024 * 1024,
        env: options.env ?? process.env,
        ...(options.timeoutMs === undefined ? {} : { timeout: options.timeoutMs }),
      },
      (error, stdout, stderr) => {
        const code = error ? (typeof error.code === "number" ? error.code : 1) : 0;
        if (error && typeof error.code !== "number") {
          reject(error);
          return;
        }
        resolve({
          stdout: Buffer.from(stdout as Buffer),
          stderr: Buffer.from(stderr as Buffer).toString("utf8"),
          code,
        });
      },
    );
    child.stdin?.on("error", () => {});
    if (options.input !== undefined) child.stdin?.end(Buffer.from(options.input, "binary"));
    else child.stdin?.end();
  });

export type ExecFileImplBytes = (
  file: string,
  args: readonly string[],
  options?: { input?: string; env?: NodeJS.ProcessEnv; timeoutMs?: number; maxBuffer?: number },
) => Promise<ExecBytesResult>;

/** Streaming child-process channel for long-lived sessions (`psql`), `pg_basebackup`, and `tar -xf -`. */
export interface SpawnedProcess {
  stdin: Writable;
  stdout: Readable;
  stderr: Readable;
  exit: Promise<{ code: number; signal: NodeJS.Signals | null }>;
  kill(signal?: NodeJS.Signals): void;
}

export type SpawnImpl = (
  file: string,
  args: readonly string[],
  options?: { env?: NodeJS.ProcessEnv },
) => SpawnedProcess;

export const defaultSpawn: SpawnImpl = (file, args, options = {}) => {
  const child = spawnChild(file, [...args], {
    env: options.env ?? process.env,
    stdio: ["pipe", "pipe", "pipe"],
    shell: false,
  });
  child.stdin.on("error", () => {});
  const exit = new Promise<{ code: number; signal: NodeJS.Signals | null }>((resolve, reject) => {
    let settled = false;
    child.once("error", (error) => {
      if (settled) return;
      settled = true;
      reject(error);
    });
    child.once("close", (code, signal) => {
      if (settled) return;
      settled = true;
      resolve({ code: code ?? (signal ? 128 : 1), signal });
    });
  });
  return {
    stdin: child.stdin,
    stdout: child.stdout,
    stderr: child.stderr,
    exit,
    kill(signal: NodeJS.Signals = "SIGTERM") {
      try {
        child.kill(signal);
      } catch {
        // Already exited.
      }
    },
  };
};
