import { execFile } from "node:child_process";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { promisify } from "node:util";

import { Client, type ClientConfig } from "pg";
import { expect, test } from "vitest";

import {
  ITERATIONS_DIAGNOSTIC,
  MAX_ITERATIONS,
  MIN_ITERATIONS,
  PASSWORD_DIAGNOSTIC,
  generateVerifierFile
} from "../../tools/pgwire-verifier.js";
import {
  buildOpenDbNode,
  formatExecError,
  launchOpenDbNode,
  launchRefusedNode,
  repoRoot,
  type LaunchedNode
} from "./pgwire-fixtures.js";

// The authenticated Node matrix: the transports, the two credential refusals,
// the TLS checks a real driver performs, and the iteration and password
// boundaries of the provisioning contract. Every test starts its own node
// through the fixtures module, so no port, key file or verifier document is
// shared between them.

const LOGIN = "alice";
// The literal fixture password: printable ASCII with boundary spaces and
// punctuation, kept exactly as written.
const PASSWORD = "  pa ss:word!\"$%&'()*+,-./  ";
const LOGIN_RECORD = { password: Buffer.from(PASSWORD, "utf8"), user: LOGIN };
const TEST_TIMEOUT = 180_000;
const CA_PATH = join(repoRoot, "tests", "parity", "fixtures", "pgwire", "ca.pem");
// The TLS settings of a client that verifies the committed disposable CA and
// the leaf's hostname, as the driver's defaults do.
const VERIFYING_TLS = {
  ca: readFileSync(CA_PATH, "utf8"),
  rejectUnauthorized: true
};
// The two cases full SASLprep and the driver's partial one disagree on: a
// fullwidth A alone, and the fullwidth A plus Hebrew alef mix the driver maps
// to `Aא`.
const NORMALIZING_PASSWORDS = ["\uff21", "\uff21\u05d0"];
const execFileAsync = promisify(execFile);
const tsxBin = join(repoRoot, "node_modules", ".bin", process.platform === "win32" ? "tsx.cmd" : "tsx");

test(
  "plaintext and TLS both authenticate and answer a parameterized query",
  async () => {
    await buildOpenDbNode();
    const node = await launchOpenDbNode({ tls: { mode: "allow" }, users: [LOGIN_RECORD] });

    try {
      // No ssl setting: the driver sends its startup packet on the raw socket
      // and SCRAM runs there.
      expect(
        await rowsOf(node, "SELECT $1 AS label, $2 AS amount", ["Ada", "7"])
      ).toEqual([{ amount: "7", label: "Ada" }]);
      // The same login inside TLS, with the leaf verified against the CA.
      expect(
        await rowsOf(node, "SELECT $1 AS label", ["Ada"], { ssl: VERIFYING_TLS })
      ).toEqual([{ label: "Ada" }]);
    } finally {
      await node.stop();
    }
  },
  TEST_TIMEOUT
);

test(
  "a pg client with enableChannelBinding authenticates over TLS without PLUS",
  async () => {
    await buildOpenDbNode();
    const node = await launchOpenDbNode({ tls: { mode: "allow" }, users: [LOGIN_RECORD] });

    try {
      // With channel binding enabled the driver prefers SCRAM-SHA-256-PLUS;
      // this server advertises only SCRAM-SHA-256, so over TLS the driver
      // falls back to GS2 `y,,` (binding `c=eSws`), which the server accepts
      // because it never offered PLUS.
      expect(
        await rowsOf(node, "SELECT $1 AS label", ["Ada"], {
          enableChannelBinding: true,
          ssl: VERIFYING_TLS
        })
      ).toEqual([{ label: "Ada" }]);
    } finally {
      await node.stop();
    }
  },
  TEST_TIMEOUT
);

test(
  "a wrong password and an unknown login earn 28P01",
  async () => {
    await buildOpenDbNode();
    const node = await launchOpenDbNode({ users: [LOGIN_RECORD] });

    try {
      const wrongPassword = await refusalOf(node, { password: "wrong" });
      expect(wrongPassword.code).toBe("28P01");
      expect(wrongPassword.message).toBe('password authentication failed for user "alice"');
      // An unknown login is refused with the same code and text: the challenge
      // it received was derived from the dummy key, so nothing earlier tells
      // the two cases apart.
      const unknownLogin = await refusalOf(node, { user: "mallory" });
      expect(unknownLogin.code).toBe("28P01");
      expect(unknownLogin.message).toBe('password authentication failed for user "mallory"');
    } finally {
      await node.stop();
    }
  },
  TEST_TIMEOUT
);

test(
  "a required listener refuses plaintext with 28000",
  async () => {
    await buildOpenDbNode();
    const node = await launchOpenDbNode({ tls: { mode: "require" }, users: [LOGIN_RECORD] });

    try {
      const plaintext = await refusalOf(node);
      expect(plaintext.code).toBe("28000");
      expect(plaintext.message).toBe(
        'pgwire access rejected for user "alice", database "alice", no encryption'
      );
      // The TLS side of the same listener still authenticates.
      expect(await rowsOf(node, "SELECT $1 AS label", ["Ada"], { ssl: VERIFYING_TLS })).toEqual([
        { label: "Ada" }
      ]);
    } finally {
      await node.stop();
    }
  },
  TEST_TIMEOUT
);

test(
  "a listener without a pair answers the SSL request with N",
  async () => {
    await buildOpenDbNode();
    const node = await launchOpenDbNode({ users: [LOGIN_RECORD] });

    try {
      // The refusal is the driver's own, after the server's `N`: no TLS and no
      // retry, so the session never starts.
      const refused = await refusalOf(node, { ssl: VERIFYING_TLS });
      expect(refused.message).toBe("The server does not support SSL connections");
    } finally {
      await node.stop();
    }
  },
  TEST_TIMEOUT
);

test(
  "the client checks the CA and the certificate hostname",
  async () => {
    await buildOpenDbNode();
    const node = await launchOpenDbNode({ tls: { mode: "require" }, users: [LOGIN_RECORD] });

    try {
      // The default store knows nothing about the disposable CA, so the leaf
      // fails verification before any credential is offered.
      const untrusted = await refusalOf(node, { ssl: { rejectUnauthorized: true } });
      expect(untrusted.code).toMatch(/CERT|SELF_SIGNED|VERIFY/u);
      // With the CA trusted, a name the leaf does not carry is refused too.
      const mismatched = await refusalOf(node, {
        ssl: { ...VERIFYING_TLS, servername: "elsewhere.invalid" }
      });
      expect(mismatched.code).toBe("ERR_TLS_CERT_ALTNAME_INVALID");
      expect(mismatched.message).toContain("altnames");
    } finally {
      await node.stop();
    }
  },
  TEST_TIMEOUT
);

test(
  "a verifier at exactly 100000 iterations authenticates and 100001 is refused",
  async () => {
    // The loader's upper bound is checked by the generator before any file is
    // written, so a 100001 record cannot even be provisioned.
    expect(() => generateVerifierFile([LOGIN_RECORD], MAX_ITERATIONS + 1)).toThrow(
      ITERATIONS_DIAGNOSTIC
    );

    await buildOpenDbNode();
    const node = await launchOpenDbNode({ iterations: MAX_ITERATIONS, users: [LOGIN_RECORD] });

    try {
      // Pinned driver defaults, only the count at its supported maximum.
      expect(await rowsOf(node, "SELECT $1 AS label", ["Ada"])).toEqual([{ label: "Ada" }]);
    } finally {
      await node.stop();
    }
  },
  TEST_TIMEOUT
);

test(
  "a verifier file carrying 100001 in both places stops the node before bind",
  async () => {
    await buildOpenDbNode();
    // Both counts agree and both are past the range: the file is refused for
    // the count itself, not for a count that disagrees with its records.
    const document = JSON.parse(generateVerifierFile([LOGIN_RECORD])) as VerifierDocument;
    document.iterations = MAX_ITERATIONS + 1;
    for (const user of document.users) {
      user.verifier = user.verifier.replace(
        `SCRAM-SHA-256$${MIN_ITERATIONS}:`,
        `SCRAM-SHA-256$${MAX_ITERATIONS + 1}:`
      );
    }

    const output = await launchRefusedNode({ verifierText: JSON.stringify(document) });
    expect(output).toContain("load pgwire verifier file");
    expect(output).toContain("verifier iterations must be 4096 to 100000");
  },
  TEST_TIMEOUT
);

test("generation and both first-party clients refuse Unicode that normalizes", async () => {
  for (const password of NORMALIZING_PASSWORDS) {
    expect(() =>
      generateVerifierFile([{ password: Buffer.from(password, "utf8"), user: LOGIN }])
    ).toThrow(PASSWORD_DIAGNOSTIC);
  }

  // Both clients validate the configured password before connecting: no
  // listener is on the port below, so a client that dialled first would report
  // a refused connection instead of the password diagnostic.
  for (const script of ["tools/pgwire-smoke.ts", "tools/pgwire-exec.ts"]) {
    for (const password of NORMALIZING_PASSWORDS) {
      const output = await runClientExpectingFailure(script, password);
      expect(output, `${script} ${password}`).toContain(PASSWORD_DIAGNOSTIC);
      expect(output, `${script} ${password}`).not.toContain("ECONNREFUSED");
    }
  }
}, TEST_TIMEOUT);

/** The fields of a verifier document this test rewrites by hand. */
type VerifierDocument = {
  iterations: number;
  users: { verifier: string; user: string }[];
};

/** One connection to `node` with the fixture login, overridden as needed. */
function clientOf(node: LaunchedNode, overrides: ClientConfig = {}): Client {
  return new Client({
    connectionTimeoutMillis: 5_000,
    host: "127.0.0.1",
    password: PASSWORD,
    port: node.pgwirePort,
    user: LOGIN,
    ...overrides
  });
}

/** Runs one query on a fresh connection and returns its rows as objects. */
async function rowsOf(
  node: LaunchedNode,
  text: string,
  values: readonly unknown[],
  overrides: ClientConfig = {}
): Promise<Record<string, unknown>[]> {
  const connection = clientOf(node, overrides);
  await connection.connect();
  try {
    return (await connection.query(text, values as unknown[])).rows as Record<string, unknown>[];
  } finally {
    await connection.end().catch(() => undefined);
  }
}

/** Connects and returns the error that refused the attempt. */
async function refusalOf(
  node: LaunchedNode,
  overrides: ClientConfig = {}
): Promise<{ code: string; message: string }> {
  const connection = clientOf(node, overrides);
  try {
    await connection.connect();
  } catch (error) {
    const failure = error as { code?: unknown; message?: unknown };
    return {
      code: typeof failure.code === "string" ? failure.code : "",
      message: String(failure.message ?? failure.code ?? error)
    };
  } finally {
    await connection.end().catch(() => undefined);
  }
  throw new Error("expected the connection to be refused");
}

/** Runs one first-party client that must refuse its configured password. */
async function runClientExpectingFailure(script: string, password: string): Promise<string> {
  try {
    await execFileAsync(tsxBin, [join(repoRoot, script), "SELECT 1"], {
      cwd: repoRoot,
      encoding: "utf8",
      env: {
        ...process.env,
        OPENDB_PGWIRE_HOST: "127.0.0.1",
        OPENDB_PGWIRE_PASSWORD: password,
        OPENDB_PGWIRE_PORT: "1"
      },
      timeout: 15_000
    });
  } catch (error) {
    return formatExecError(error);
  }
  throw new Error(`${script} accepted a password outside the shared domain`);
}
