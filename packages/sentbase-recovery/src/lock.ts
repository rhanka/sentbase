import { commandArgv, type ExecTransport } from "./transport.js";

/**
 * Long-lived `psql` session holding a PostgreSQL advisory lock (design §3.4, §4). A one-shot `psql -c`
 * releases its session lock on exit, so `archive run` and `backup run` keep this process alive for their
 * entire duration and exit 1 immediately if the lock cannot be obtained or the session drops.
 */

export const ARCHIVE_LOCK_KEY = "7428193051042101";
export const BACKUP_LOCK_KEY = "7428193051042102";

export class AdvisoryLockError extends Error {
  readonly exitCode: number;
  constructor(message: string, exitCode = 1) {
    super(message);
    this.name = "AdvisoryLockError";
    this.exitCode = exitCode;
  }
}

export interface AdvisoryLock {
  readonly alive: boolean;
  readonly closed: Promise<{ code: number; signal: NodeJS.Signals | null }>;
  release(): Promise<void>;
}

const VALID_LOCK_KEY = /^\d{1,18}$/;

export async function acquireAdvisoryLock(
  transport: ExecTransport,
  role: string,
  lockKey: string,
  timeoutMs = 15_000,
): Promise<AdvisoryLock> {
  if (!VALID_LOCK_KEY.test(lockKey)) {
    throw new AdvisoryLockError(`invalid advisory lock key ${lockKey}`, 1);
  }
  const proc = await transport.spawn(commandArgv.psqlSession(role));
  let isAlive = true;
  const stderrChunks: Buffer[] = [];
  proc.stderr.on("data", (chunk: Buffer) => stderrChunks.push(Buffer.from(chunk)));

  const closed = proc.exit.then((res) => {
    isAlive = false;
    return res;
  });

  const acquired = await new Promise<string>((resolve, reject) => {
    let buffer = "";
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      proc.kill("SIGTERM");
      reject(new AdvisoryLockError(`timed out waiting for pg_try_advisory_lock(${lockKey})`, 1));
    }, timeoutMs);

    const onData = (chunk: Buffer) => {
      if (settled) return;
      buffer += chunk.toString("utf8");
      const lines = buffer.split(/\r?\n/);
      buffer = lines.pop() ?? "";
      for (const line of lines) {
        const trimmed = line.trim();
        if (trimmed === "t" || trimmed === "f") {
          settled = true;
          clearTimeout(timer);
          proc.stdout.off("data", onData);
          proc.stdout.resume();
          resolve(trimmed);
          return;
        }
      }
    };

    proc.stdout.on("data", onData);
    void closed.then(
      (res) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        proc.stdout.off("data", onData);
        const errText = Buffer.concat(stderrChunks).toString("utf8").trim();
        reject(
          new AdvisoryLockError(
            `advisory lock session exited (${res.code}) before acquiring lock: ${errText || "no output"}`,
            1,
          ),
        );
      },
      (err) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        reject(new AdvisoryLockError(`advisory lock session failed: ${err instanceof Error ? err.message : String(err)}`, 1));
      },
    );

    proc.stdin.write(`SELECT pg_try_advisory_lock(${lockKey});\n`);
  });

  if (acquired !== "t") {
    proc.kill("SIGTERM");
    await closed.catch(() => {});
    throw new AdvisoryLockError(`advisory lock ${lockKey} is already held by another runner`, 1);
  }

  return {
    get alive() {
      return isAlive;
    },
    closed,
    async release() {
      if (!isAlive) {
        await closed.catch(() => {});
        return;
      }
      try {
        proc.stdin.write("\\q\n");
        proc.stdin.end();
      } catch {
        // Stdin already closed.
      }
      const releaseTimer = setTimeout(() => {
        if (isAlive) proc.kill("SIGTERM");
      }, 3000);
      try {
        await closed;
      } finally {
        clearTimeout(releaseTimer);
      }
    },
  };
}
