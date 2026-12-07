import { createHash, createHmac, randomBytes } from "node:crypto";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { resolveEndpoint, runProbe, sign, type ProbeOptions } from "../../tools/admission/protection-probe.js";

const PROVIDERS = {
  providers: [
    { id: "ovh", endpointTemplate: "s3.{region}.io.cloud.ovh.net", regions: ["gra", "ca-east-bhs"] },
    { id: "scaleway", endpointTemplate: "s3.{region}.scw.cloud", regions: ["fr-par"] },
    { id: "versitygw", endpointTemplate: null, regions: [] },
  ],
};

describe("endpoint resolution", () => {
  it("expands the template for a listed region", () => {
    expect(resolveEndpoint(PROVIDERS, { provider: "ovh", region: "gra" })).toEqual({ ok: true, endpoint: "s3.gra.io.cloud.ovh.net" });
    expect(resolveEndpoint(PROVIDERS, { provider: "scaleway", region: "fr-par" })).toEqual({
      ok: true,
      endpoint: "s3.fr-par.scw.cloud",
    });
  });

  it("refuses a region absent from providers.json", () => {
    expect(resolveEndpoint(PROVIDERS, { provider: "ovh", region: "nowhere" })).toEqual({
      ok: false,
      error: "region-unknown:nowhere",
    });
  });

  it("requires ENDPOINT for versitygw and refuses a different one for the others", () => {
    expect(resolveEndpoint(PROVIDERS, { provider: "versitygw" })).toEqual({ ok: false, error: "endpoint-required" });
    expect(resolveEndpoint(PROVIDERS, { provider: "versitygw", endpoint: "http://127.0.0.1:9" })).toEqual({
      ok: true,
      endpoint: "http://127.0.0.1:9",
    });
    expect(resolveEndpoint(PROVIDERS, { provider: "ovh", region: "gra", endpoint: "other.example" })).toEqual({
      ok: false,
      error: "endpoint-mismatch",
    });
  });
});

interface Stub {
  server: Server;
  endpoint: string;
  requests: { method: string; url: string; headers: IncomingMessage["headers"]; body: Buffer }[];
  setMode: (mode: Partial<Mode>) => void;
}

interface Mode {
  versioning: number;
  lockConfiguration: number;
  bucketEncryption: number;
  lifecycle: number;
  defaultRetention: boolean;
  denyVersionDelete: boolean;
  denyVersionRead: boolean;
  denyPut: boolean;
  denyHead: boolean;
  rejectSse: boolean;
  echoSecretInError: boolean;
  ignoreVersionId: boolean;
  omitVersionId: boolean;
  dropOnSecondPut: boolean;
}

const BASE_MODE: Mode = {
  versioning: 200,
  lockConfiguration: 404,
  bucketEncryption: 200,
  lifecycle: 200,
  defaultRetention: false,
  denyVersionDelete: false,
  denyVersionRead: false,
  denyPut: false,
  denyHead: false,
  rejectSse: false,
  echoSecretInError: false,
  ignoreVersionId: false,
  omitVersionId: false,
  dropOnSecondPut: false,
};

function startStub(): Promise<Stub> {
  const requests: Stub["requests"] = [];
  let mode: Mode = { ...BASE_MODE };
  const versionOf = new Map<string, string[]>();
  // Every version keeps its own bytes: a GET must return what the PUT uploaded.
  const bodies = new Map<string, Map<string, Buffer>>();

  const server = createServer((request: IncomingMessage, response: ServerResponse) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => {
      const body = Buffer.concat(chunks);
      const url = request.url ?? "/";
      requests.push({ method: request.method ?? "GET", url, headers: request.headers, body });
      const parsed = new URL(`http://stub${url}`);
      const key = parsed.pathname.replace(/^\/[^/]+\//, "");
      const send = (status: number, payload = "", headers: Record<string, string> = {}) => {
        response.writeHead(status, { "content-type": "application/xml", ...headers });
        response.end(payload);
      };
      const secret = request.headers["x-amz-security-token"] ?? "none";

      if (parsed.searchParams.has("versioning")) {
        return mode.versioning === 200
          ? send(200, "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
          : send(mode.versioning, "<Error><Code>AccessDenied</Code></Error>");
      }
      if (parsed.searchParams.has("object-lock")) {
        if (mode.lockConfiguration !== 200) return send(mode.lockConfiguration, "<Error><Code>NoSuchObjectLockConfiguration</Code></Error>");
        return send(
          200,
          mode.defaultRetention
            ? "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>30</Days></DefaultRetention></Rule></ObjectLockConfiguration>"
            : "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
        );
      }
      if (parsed.searchParams.has("encryption")) {
        return mode.bucketEncryption === 200
          ? send(200, "<ServerSideEncryptionConfiguration/>", { "x-amz-server-side-encryption": "AES256" })
          : send(mode.bucketEncryption, "<Error><Code>ServerSideEncryptionConfigurationNotFoundError</Code></Error>");
      }
      if (parsed.searchParams.has("lifecycle")) {
        return mode.lifecycle === 200 ? send(200, "<LifecycleConfiguration/>") : send(mode.lifecycle, "<Error><Code>NoSuchLifecycleConfiguration</Code></Error>");
      }

      if (request.method === "PUT") {
        if (mode.denyPut) {
          return send(403, "<Error><Code>AccessDenied</Code></Error>");
        }
        if (mode.dropOnSecondPut && (versionOf.get(key)?.length ?? 0) >= 1) {
          request.socket.destroy();
          return;
        }
        if (request.headers["x-amz-server-side-encryption"] && mode.rejectSse) {
          return send(400, "<Error><Code>InvalidRequest</Code></Error>");
        }
        versionOf.set(key, [...(versionOf.get(key) ?? []), `v${(versionOf.get(key)?.length ?? 0) + 1}`]);
        const current = bodies.get(key) ?? new Map<string, Buffer>();
        current.set(versionOf.get(key)!.at(-1)!, body);
        bodies.set(key, current);
        return send(200, "", {
          ...(mode.omitVersionId ? {} : { "x-amz-version-id": versionOf.get(key)!.at(-1)! }),
          ...(request.headers["x-amz-server-side-encryption"]
            ? { "x-amz-server-side-encryption": String(request.headers["x-amz-server-side-encryption"]) }
            : {}),
        });
      }
      if (request.method === "HEAD") {
        if (mode.denyHead) {
          response.writeHead(403, { "content-type": "application/xml", "content-length": "0" });
          return response.end();
        }
        const current = versionOf.get(key)?.at(-1);
        if (!current) {
          response.writeHead(404, { "content-type": "application/xml", "content-length": "0" });
          return response.end();
        }
        response.writeHead(200, {
          "content-type": "application/xml",
          "content-length": "0",
          ...(mode.omitVersionId ? {} : { "x-amz-version-id": current }),
          ...(mode.rejectSse ? {} : { "x-amz-server-side-encryption": "AES256" }),
        });
        return response.end();
      }
      if (request.method === "GET" && parsed.searchParams.has("versionId")) {
        if (mode.denyVersionRead) return send(403, "<Error><Code>AccessDenied</Code></Error>");
        const requested = parsed.searchParams.get("versionId")!;
        const targetVersion = mode.ignoreVersionId ? versionOf.get(key)?.at(-1) : requested;
        const stored = targetVersion ? bodies.get(key)?.get(targetVersion) : undefined;
        if (!stored) return send(404, "<Error><Code>NoSuchVersion</Code></Error>");
        response.writeHead(200, {
          "content-type": "application/octet-stream",
          "content-length": String(stored.length),
          "x-amz-version-id": targetVersion!,
        });
        return response.end(stored);
      }
      if (request.method === "GET") {
        const current = versionOf.get(key)?.at(-1);
        const stored = current ? bodies.get(key)?.get(current) : undefined;
        if (!stored) return send(404, "<Error><Code>NoSuchVersion</Code></Error>");
        response.writeHead(200, { "content-type": "application/octet-stream", "content-length": String(stored.length), "x-amz-version-id": current! });
        return response.end(stored);
      }
      if (request.method === "DELETE") {
        if (parsed.searchParams.has("versionId")) {
          if (mode.denyVersionDelete) {
            return send(403, `<Error><Code>AccessDenied</Code><Token>${secret}</Token></Error>`);
          }
          return send(204);
        }
        return send(204);
      }
      return send(404, `<Error><Code>NoSuchKey</Code><Secret>${mode.echoSecretInError ? secret : ""}</Secret></Error>`);
    });
  });

  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address() as AddressInfo;
      resolve({
        server,
        endpoint: `http://127.0.0.1:${port}`,
        requests,
        setMode: (patch) => {
          mode = { ...BASE_MODE, ...patch };
        },
      });
    });
  });
}

describe("probe against a stub", () => {
  let stub: Stub;
  let outDir: string;

  beforeAll(async () => {
    stub = await startStub();
    outDir = mkdtempSync(join(tmpdir(), "sentbase-probe-"));
  });

  afterAll(() => {
    stub.server.close();
  });

  const options = (overrides: Partial<ProbeOptions> = {}): ProbeOptions => ({
    provider: "versitygw",
    endpoint: stub.endpoint,
    bucket: "sentbase-test",
    role: "writer",
    out: join(outDir, `receipt-${randomBytes(4).toString("hex")}.json`),
    env: {
      SENTBASE_PROBE_ACCESS_KEY_ID: "AKIAEXAMPLE",
      SENTBASE_PROBE_SECRET_ACCESS_KEY: "secret-value",
      SENTBASE_PROBE_SESSION_TOKEN: "token-value",
    },
    providers: PROVIDERS,
    commit: "abc1234",
    now: "2026-12-06T10:00:00Z",
    ...overrides,
  });

  it("runs phase 1 before any write and reports r4 pass when version deletion is denied", async () => {
    stub.requests.length = 0;
    stub.setMode({ denyVersionDelete: true, lockConfiguration: 200, defaultRetention: false, versioning: 200 });
    const result = await runProbe(options());
    expect(result.exitCode).toBe(0);
    expect(result.receipt.r4).toBe("pass");
    const firstWrite = stub.requests.findIndex((request) => request.method === "PUT" || request.method === "DELETE");
    const lastRead = stub.requests.map((request) => request.url).lastIndexOf(stub.requests.filter((r) => r.url.includes("object-lock")).at(-1)!.url);
    expect(firstWrite).toBeGreaterThan(lastRead);
    expect(stub.requests.some((request) => request.url.includes("versionId=") && request.method === "DELETE")).toBe(true);
  });

  // A 404 on the lock configuration means "unreadable" for the guard, so anything that needs the write
  // phase opens the lock configuration or sets the documented override.
  it("reports r4 fail when the writer key can delete an earlier version", async () => {
    stub.setMode({ denyVersionDelete: false, lockConfiguration: 200 });
    const result = await runProbe(options());
    expect(result.exitCode).toBe(1);
    expect(result.receipt.r4).toBe("fail");
  });

  it("reports r4 pass when the earlier version stays readable and undeletable", async () => {
    stub.setMode({ denyVersionDelete: true, lockConfiguration: 200 });
    const result = await runProbe(options({ providers: PROVIDERS, bucket: "sentbase-test" }));
    expect(result.receipt.r4).toBe("pass");
    expect(result.receipt.steps.some((step) => step.name === "guarded-read-of-first-version")).toBe(true);
  });

  it("reports r4 unverified and fails closed when the earlier version cannot be read", async () => {
    stub.setMode({ denyVersionDelete: true, denyVersionRead: true, lockConfiguration: 200 });
    const result = await runProbe(options());
    expect(result.receipt.r4).toBe("unverified");
    expect(result.exitCode).toBe(1);
  });

  it("reports r4 fail and exits 1 when a write-only writer cannot read yet succeeds in deleting an earlier version", async () => {
    stub.setMode({ denyVersionDelete: false, denyVersionRead: true, lockConfiguration: 200 });
    const result = await runProbe(options());
    expect(result.receipt.r4).toBe("fail");
    expect(result.exitCode).toBe(1);
  });

  it("exits 1 fail-closed when PUT fails during the write phase", async () => {
    stub.setMode({ denyPut: true, lockConfiguration: 200 });
    const result = await runProbe(options());
    expect(result.receipt.writePhase).toBe("ran");
    expect(result.receipt.r4).toBe("unverified");
    expect(result.exitCode).toBe(1);
  });

  it("exits 1 fail-closed when a write-phase PUT/HEAD/GET returns HTTP >= 300 even without REQUIRE_SSE", async () => {
    stub.setMode({ versioning: 200, lockConfiguration: 200, denyVersionDelete: true, denyHead: true });
    const result = await runProbe(options());
    expect(result.receipt.writePhase).toBe("ran");
    expect(result.receipt.r4).toBe("pass");
    expect(result.exitCode).toBe(1);
  });

  it("rejects an invalid ROLE with exit code 3", async () => {
    const result = await runProbe(options({ role: "viewer" as never }));
    expect(result.exitCode).toBe(3);
    expect(result.error).toContain("role-invalid");
  });

  it("skips the write phase under a default retention unless ALLOW_RETAINED_WRITE=1", async () => {
    stub.setMode({ lockConfiguration: 200, defaultRetention: true });
    stub.requests.length = 0;
    const skipped = await runProbe(options());
    expect(skipped.receipt.writePhase).toBe("skipped-retention-guard");
    expect(stub.requests.some((request) => request.method === "PUT")).toBe(false);

    stub.requests.length = 0;
    const forced = await runProbe(options({ env: { ...options().env, ALLOW_RETAINED_WRITE: "1" } }));
    expect(forced.receipt.writePhase).toBe("ran");
    expect(stub.requests.some((request) => request.method === "PUT")).toBe(true);
  });

  it("skips the write phase when the lock configuration cannot be read", async () => {
    stub.setMode({ lockConfiguration: 403, defaultRetention: false });
    stub.requests.length = 0;
    const result = await runProbe(options());
    expect(result.receipt.writePhase).toBe("skipped-retention-guard");
    expect(stub.requests.some((request) => request.method === "PUT")).toBe(false);
  });

  it("records a denied discovery call without stopping the run", async () => {
    stub.setMode({ versioning: 403, lockConfiguration: 200 });
    const result = await runProbe(options());
    expect(result.receipt.discovery.find((step) => step.name === "GetBucketVersioning")?.outcome).toBe("denied-to-this-role");
    expect(result.exitCode).toBe(1);
  });

  it("requires server-side encryption when REQUIRE_SSE=1", async () => {
    stub.setMode({ versioning: 200, lockConfiguration: 200, denyVersionDelete: true, rejectSse: true });
    const result = await runProbe(options({ env: { ...options().env, REQUIRE_SSE: "1" } }));
    expect(result.exitCode).toBe(1);
    expect(result.receipt.sseObserved).toBe(false);
  });

  it("refuses an OUT under the working directory", async () => {
    const result = await runProbe(options({ out: join(process.cwd(), "receipt.json") }));
    expect(result.exitCode).toBe(3);
    expect(result.error).toContain("out-inside-working-directory");
  });

  it("fails an integrity check when the body differs", async () => {
    stub.setMode({ rejectSse: false, lockConfiguration: 200, denyVersionDelete: true });
    const result = await runProbe(options({ tamperDigest: true }));
    expect(result.exitCode).toBe(1);
    expect(result.receipt.steps.some((step) => step.name === "sse-put-get" && step.integrity === "mismatch")).toBe(true);
  });

  it("never writes a credential, a token or a query string into the receipt", async () => {
    stub.setMode({ denyVersionDelete: true, echoSecretInError: true, lockConfiguration: 200 });
    const result = await runProbe(options({ bucket: "sentbase-test" }));
    const text = readFileSync(result.out, "utf8");
    expect(text).not.toContain("secret-value");
    expect(text).not.toContain("token-value");
    expect(text).not.toContain("Authorization");
    expect(text).not.toContain("X-Amz-Signature");
    expect(text).not.toContain("?");
    expect(result.receipt.provider).toBe("versitygw");
  });

  it("signs with a session token when one is present", async () => {
    stub.requests.length = 0;
    await runProbe(options());
    const discovery = stub.requests.find((request) => request.url.includes("versioning"))!;
    expect(String(discovery.headers["x-amz-security-token"])).toBe("token-value");
    expect(String(discovery.headers.authorization)).toContain("Credential=AKIAEXAMPLE/");
  });

  it("uses distinct payloads for the two PUTs of a and rejects an endpoint that ignores versionId", async () => {
    stub.setMode({ versioning: 200, lockConfiguration: 200, denyVersionDelete: true, ignoreVersionId: true });
    const result = await runProbe(options());
    expect(result.receipt.r4).toBe("unverified");
    expect(result.exitCode).toBe(1);
    expect(result.receipt.steps.find((s) => s.name === "guarded-read-of-first-version")?.integrity).toBe("mismatch");
  });

  it("cleans up keyB by explicit versionId and reports leftovers when versionId is omitted in a versioned bucket", async () => {
    stub.requests.length = 0;
    stub.setMode({ versioning: 200, lockConfiguration: 200, denyVersionDelete: true });
    const ok = await runProbe(options());
    const cleanupB = ok.receipt.steps.find((s) => s.name === "cleanup-b");
    expect(cleanupB?.versionId).toBe("v1");
    expect(stub.requests.some((r) => r.method === "DELETE" && r.url.includes("/b?versionId=v1"))).toBe(true);

    stub.setMode({ versioning: 200, lockConfiguration: 200, omitVersionId: true });
    const omitted = await runProbe(options());
    expect(omitted.receipt.leftovers.keys.length).toBeGreaterThan(0);
    expect(omitted.receipt.leftovers.note).not.toBe("nothing left behind");
  });

  it("applies versioning and REQUIRE_SSE exit criteria even when retention guard skips writes", async () => {
    stub.setMode({ versioning: 403, lockConfiguration: 200, defaultRetention: true });
    const noVer = await runProbe(options());
    expect(noVer.receipt.writePhase).toBe("skipped-retention-guard");
    expect(noVer.exitCode).toBe(1);

    stub.setMode({ versioning: 200, lockConfiguration: 200, defaultRetention: true });
    const reqSse = await runProbe(options({ env: { ...options().env, REQUIRE_SSE: "1" } }));
    expect(reqSse.receipt.writePhase).toBe("skipped-retention-guard");
    expect(reqSse.exitCode).toBe(1);
  });

  it("writes the receipt with probe prefix and r4 unverified (exit 3) on a write-phase transport error", async () => {
    stub.setMode({ versioning: 200, lockConfiguration: 200, dropOnSecondPut: true });
    const out = join(outDir, `transport-err-${randomBytes(4).toString("hex")}.json`);
    const result = await runProbe(options({ out }));
    expect(result.exitCode).toBe(3);
    expect(result.receipt.r4).toBe("unverified");
    expect(result.receipt.steps.length).toBeGreaterThan(0);
    expect(result.receipt.leftovers.keys.some((k) => k.startsWith("sentbase-probe/"))).toBe(true);
    const written = JSON.parse(readFileSync(out, "utf8")) as { r4: string; leftovers: { keys: string[] } };
    expect(written.r4).toBe("unverified");
    expect(written.leftovers.keys.some((k) => k.startsWith("sentbase-probe/"))).toBe(true);
  });
});

describe("receipt shape", () => {
  it("keeps the documented top-level keys", async () => {
    const stub = await startStub();
    const outDir = mkdtempSync(join(tmpdir(), "sentbase-probe-"));
    const result = await runProbe({
      provider: "versitygw",
      endpoint: stub.endpoint,
      bucket: "b",
      role: "admin",
      out: join(outDir, "r.json"),
      env: { SENTBASE_PROBE_ACCESS_KEY_ID: "a", SENTBASE_PROBE_SECRET_ACCESS_KEY: "b" },
      providers: PROVIDERS,
      commit: "abc1234",
      now: "2026-12-06T10:00:00Z",
    });
    stub.server.close();
    expect(Object.keys(result.receipt).sort()).toEqual(
      ["bucket", "commit", "discovery", "endpointHost", "leftovers", "now", "provider", "r4", "region", "role", "sseObserved", "steps", "writePhase"].sort(),
    );
    const written = JSON.parse(readFileSync(result.out, "utf8")) as Record<string, unknown>;
    expect(written.r4).toBe(result.receipt.r4);
  });
});

describe("SigV4 RFC 3986 encoding", () => {
  it("encodes path segments and RFC 3986 sub-delims [!'()*] in canonical path and query", () => {
    const now = new Date("2026-12-06T10:00:00Z");
    const body = Buffer.alloc(0);
    const headers = sign({
      method: "GET",
      endpoint: "https://s3.gra.io.cloud.ovh.net",
      path: "/my-bucket/dir/a!b'c(d)e*f g",
      query: { versionId: "v!1'2(3)4*5" },
      headers: {},
      body,
      region: "gra",
      accessKeyId: "AKIAEXAMPLE",
      secretAccessKey: "secret-value",
      now,
    });
    const sha = (v: string | Buffer) => createHash("sha256").update(v).digest("hex");
    const hmac = (k: string | Buffer, v: string) => createHmac("sha256", k).update(v).digest();
    const payloadHash = sha(body);
    const canonicalRequest = [
      "GET",
      "/my-bucket/dir/a%21b%27c%28d%29e%2Af%20g",
      "versionId=v%211%272%283%294%2A5",
      `host:s3.gra.io.cloud.ovh.net\nx-amz-content-sha256:${payloadHash}\nx-amz-date:20261206T100000Z\n`,
      "host;x-amz-content-sha256;x-amz-date",
      payloadHash,
    ].join("\n");
    const scope = "20261206/gra/s3/aws4_request";
    const stringToSign = ["AWS4-HMAC-SHA256", "20261206T100000Z", scope, sha(canonicalRequest)].join("\n");
    const key = hmac(hmac(hmac(hmac("AWS4secret-value", "20261206"), "gra"), "s3"), "aws4_request");
    const expectedSig = createHmac("sha256", key).update(stringToSign).digest("hex");
    expect(headers.authorization).toContain(`Signature=${expectedSig}`);
  });
});
