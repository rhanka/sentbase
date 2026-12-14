import { randomBytes } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { generateVerifierFile, validatePassword } from "./pgwire-verifier.js";

// Disposable pgwire credentials for the local launchers and for the cluster
// smoke: one login, one password, and the verifier document the shared
// generator derives from them.
//
// The verifier file is the one setting a node cannot start without, so every
// launcher that spawns a node has to provision one. They all come here instead
// of deriving their own: the password is generated in this process, written to
// an owner-only file under the run's own directory inside the worktree (never a
// shared `/tmp`) and handed to clients as an environment value, never on a
// command line.
//
// The two Secret names and keys below are the deployment contract the k8s base
// manifests carry, so the manifest checker and the cluster smoke name the same
// objects as the node it provisions.

const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..");
// Inside the worktree: a run directory is disposable, and a shared `/tmp` is not
// where a secret belongs.
const runRoot = join(repoRoot, "tmp", "pgwire-runs");
const defaultUser = "opendb";
// 24 random bytes in base64url: 32 characters of the printable ASCII every
// derivation here accepts, with no byte SASLprep or normalization would rewrite.
const passwordBytes = 24;

/** The Secret the node pods mount, and the key holding the verifier document. */
export const PGWIRE_VERIFIER_SECRET = { key: "verifiers.json", name: "opendb-pgwire-verifiers" } as const;
/** The Secret clients read their login from, with one key per field. */
export const PGWIRE_CLIENT_SECRET = {
  name: "opendb-pgwire-client",
  passwordKey: "password",
  userKey: "user"
} as const;
/** The directory the node reads its verifier file from. */
export const PGWIRE_VERIFIER_MOUNT = "/run/opendb/pgwire";
/** The environment variable naming that file for the node. */
export const PGWIRE_VERIFIER_ENV = "OPENDB_PGWIRE_VERIFIER_FILE";

/** One disposable run: its directory, its login, and what was derived from it. */
export type PgwireRun = {
  /** The run's own directory inside the worktree, removed by `cleanup`. */
  directory: string;
  /** The printable ASCII password every client of this run authenticates with. */
  password: string;
  /** The login name the verifier document records. */
  user: string;
  /** The owner-only verifier document the node loads. */
  verifierFile: string;
  /**
   * The password alone, at `0400`, for the clients that cannot read an
   * environment entry: the k3s smoke uploads it as the Secret key.
   */
  passwordFile: string;
  /** `--pgwire-verifier-file` and its path, for one node invocation. */
  nodeArgs: () => string[];
  /** Login values for a first-party client, as environment entries. */
  clientEnv: () => Record<string, string>;
  /** A child environment for `psql`, `pgbench` or a `pg` client, extended from `base`. */
  childEnv: (base?: NodeJS.ProcessEnv) => NodeJS.ProcessEnv;
  /** Removes the run directory; registered on process exit and safe to repeat. */
  cleanup: () => void;
};

/** Run settings: the login name to record, and a prefix for the directory. */
export type PgwireRunOptions = {
  label?: string;
  user?: string;
};

/**
 * Provisions one disposable run: a fresh password, a fresh directory under the
 * worktree, and the verifier document derived from both. Both files are written
 * at `0400`, the only mode the node's owner-only check reads, and the directory
 * is removed when the process exits even if the launcher throws.
 */
export function preparePgwireRun(options: PgwireRunOptions = {}): PgwireRun {
  const user = options.user ?? defaultUser;
  const password = randomPassword();
  const directory = mkdtempSync(join(preparedRunRoot(), `${runLabel(options.label)}-`));
  const verifierFile = join(directory, "verifiers.json");
  const passwordFile = join(directory, "password");

  writeFileSync(verifierFile, generateVerifierFile([{ password: Buffer.from(password, "utf8"), user }]), {
    encoding: "utf8",
    flag: "wx",
    mode: 0o400
  });
  // No trailing newline: `--from-file` uploads the bytes verbatim, and kubectl
  // keeps a trailing newline a client would then have to strip.
  writeFileSync(passwordFile, password, { encoding: "utf8", flag: "wx", mode: 0o400 });

  let removed = false;
  const cleanup = (): void => {
    if (removed) {
      return;
    }
    removed = true;
    rmSync(directory, { force: true, recursive: true });
  };
  process.once("exit", cleanup);

  return {
    cleanup,
    clientEnv: () => ({ OPENDB_PGWIRE_PASSWORD: password, OPENDB_PGWIRE_USER: user }),
    childEnv: (base = process.env) => ({
      ...base,
      OPENDB_PGWIRE_PASSWORD: password,
      OPENDB_PGWIRE_USER: user,
      // libpq clients read the same credential from these names.
      PGPASSWORD: password,
      PGUSER: user
    }),
    directory,
    nodeArgs: () => ["--pgwire-verifier-file", verifierFile],
    password,
    passwordFile,
    user,
    verifierFile
  };
}

/** Creates the shared parent directory and returns it. */
function preparedRunRoot(): string {
  mkdirSync(runRoot, { recursive: true });
  return runRoot;
}

/** Keeps a run label usable as a directory prefix on every platform. */
function runLabel(label: string | undefined): string {
  const cleaned = (label ?? "run").toLowerCase().replace(/[^a-z0-9-]+/gu, "-");
  return cleaned.replace(/^-+|-+$/gu, "") || "run";
}

// The generator's own byte checks run before a file is written, so a password
// this process could not authenticate never reaches a verifier document.
function randomPassword(): string {
  const password = randomBytes(passwordBytes).toString("base64url");
  validatePassword(Buffer.from(password, "utf8"));
  return password;
}
