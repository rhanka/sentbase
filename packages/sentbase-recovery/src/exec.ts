import { execFile as execFileCallback } from "node:child_process";

export interface ExecResult {
  stdout: string;
  stderr: string;
  code: number;
}

export type ExecFileImpl = (
  file: string,
  args: readonly string[],
  options?: { input?: string; env?: NodeJS.ProcessEnv; encoding?: "utf8"; timeoutMs?: number },
) => Promise<ExecResult>;

/** The production implementation: `execFile` with an explicit argv, never a shell. */
export const defaultExecFile: ExecFileImpl = (file, args, options = {}) =>
  new Promise((resolve, reject) => {
    const child = execFileCallback(
      file,
      [...args],
      {
        encoding: "buffer",
        maxBuffer: 512 * 1024 * 1024,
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
