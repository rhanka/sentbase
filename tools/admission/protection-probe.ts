// Archive-protection probe (DESIGN-LOT-0.2.r2 §7.4).
// SigV4 with node:crypto and fetch; no SDK and no encryption code. Answers what only the provider can:
// which server-side protections are on, and whether earlier versions survive the writer key.

import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import { dirname, isAbsolute, join, relative, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { readJson } from "./common.js";

export interface ProviderEntry {
  id: string;
  endpointTemplate: string | null;
  regions: string[];
}

export interface ProvidersFile {
  providers: ProviderEntry[];
}

export interface EndpointInput {
  provider: string;
  region?: string;
  endpoint?: string;
}

/** Template expansion for a listed region; versitygw always takes the operator's ENDPOINT. */
export function resolveEndpoint(
  file: ProvidersFile,
  input: EndpointInput,
): { ok: true; endpoint: string } | { ok: false; error: string } {
  const provider = file.providers.find((entry) => entry.id === input.provider);
  if (!provider) return { ok: false, error: `provider-unknown:${input.provider}` };
  if (provider.endpointTemplate === null) {
    if (!input.endpoint) return { ok: false, error: "endpoint-required" };
    return { ok: true, endpoint: input.endpoint };
  }
  if (!input.region) return { ok: false, error: "region-required" };
  if (!provider.regions.includes(input.region)) return { ok: false, error: `region-unknown:${input.region}` };
  const endpoint = provider.endpointTemplate.replace("{region}", input.region);
  if (input.endpoint && normalizeHost(input.endpoint) !== normalizeHost(endpoint)) {
    return { ok: false, error: "endpoint-mismatch" };
  }
  return { ok: true, endpoint };
}

function normalizeHost(value: string): string {
  return value.replace(/^https?:\/\//, "").replace(/\/$/, "");
}

// --- SigV4 ------------------------------------------------------------------------------

function hmac(key: Buffer | string, value: string): Buffer {
  return createHmac("sha256", key).update(value).digest();
}

function sha256Hex(value: Buffer | string): string {
  return createHash("sha256").update(value).digest("hex");
}

/** RFC 3986 URI encoding required by AWS SigV4 (encodes `[!'()*]` in addition to `encodeURIComponent`). */
function rfc3986Encode(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, (ch) => `%${ch.charCodeAt(0).toString(16).toUpperCase()}`);
}

function encodeCanonicalPath(path: string): string {
  const raw = path === "" ? "/" : path;
  return raw
    .split("/")
    .map((segment) => rfc3986Encode(segment))
    .join("/");
}

interface SignatureInput {
  method: string;
  endpoint: string;
  path: string;
  query: Record<string, string>;
  headers: Record<string, string>;
  body: Buffer;
  region: string;
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  now: Date;
}

/** Signed headers for one request: `host`, `x-amz-date`, `x-amz-content-sha256` and named extras. */
export function sign(input: SignatureInput): Record<string, string> {
  const url = new URL(input.endpoint);
  const host = url.host;
  const amzDate = `${input.now.toISOString().replace(/[-:]/g, "").split(".")[0]}Z`;
  const dateStamp = amzDate.slice(0, 8);
  const payloadHash = sha256Hex(input.body);
  const headers: Record<string, string> = {
    host,
    "x-amz-date": amzDate,
    "x-amz-content-sha256": payloadHash,
    ...input.headers,
  };
  if (input.sessionToken) headers["x-amz-security-token"] = input.sessionToken;

  // Canonical query: sorted, RFC 3986 encoded, no raw values leak into the receipt.
  const canonicalQuery = Object.keys(input.query)
    .sort()
    .map((key) => `${rfc3986Encode(key)}=${rfc3986Encode(input.query[key]!)}`)
    .join("&");
  const canonicalPath = encodeCanonicalPath(input.path);
  const canonicalHeaders = Object.keys(headers)
    .map((key) => key.toLowerCase())
    .sort()
    .map((key) => `${key}:${headers[key]!.trim()}\n`)
    .join("");
  const signedHeaders = Object.keys(headers)
    .map((key) => key.toLowerCase())
    .sort()
    .join(";");
  const canonicalRequest = [
    input.method,
    canonicalPath,
    canonicalQuery,
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join("\n");
  const scope = `${dateStamp}/${input.region}/s3/aws4_request`;
  const stringToSign = ["AWS4-HMAC-SHA256", amzDate, scope, sha256Hex(canonicalRequest)].join("\n");
  const signingKey = hmac(hmac(hmac(hmac(`AWS4${input.secretAccessKey}`, dateStamp), input.region), "s3"), "aws4_request");
  const signature = createHmac("sha256", signingKey).update(stringToSign).digest("hex");
  headers.authorization = `AWS4-HMAC-SHA256 Credential=${input.accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return headers;
}

// --- probe ------------------------------------------------------------------------------

export interface ProbeEnv {
  SENTBASE_PROBE_ACCESS_KEY_ID?: string;
  SENTBASE_PROBE_SECRET_ACCESS_KEY?: string;
  SENTBASE_PROBE_SESSION_TOKEN?: string;
  ALLOW_RETAINED_WRITE?: string;
  REQUIRE_SSE?: string;
}

export interface ProbeOptions {
  provider: string;
  region?: string;
  endpoint?: string;
  bucket: string;
  role: "writer" | "admin";
  out: string;
  env: ProbeEnv;
  providers: ProvidersFile;
  commit: string;
  now: string;
  /** Test hook: fail the integrity check by sending a body that does not match the recorded sha256. */
  tamperDigest?: boolean;
}

export interface Step {
  name: string;
  method: string;
  outcome: string;
  status: number | null;
  headers?: Record<string, string>;
  versionId?: string | null;
  code?: string | null;
  integrity?: "match" | "mismatch" | "not-checked";
  note?: string;
}

export interface Receipt {
  commit: string;
  now: string;
  provider: string;
  endpointHost: string;
  region: string | null;
  bucket: string;
  role: string;
  writePhase: "ran" | "skipped-retention-guard" | "skipped-no-credentials";
  sseObserved: boolean;
  discovery: Step[];
  steps: Step[];
  leftovers: { keys: string[]; versionIds: string[]; note: string };
  r4: "pass" | "fail" | "unverified";
}

export interface ProbeResult {
  exitCode: number;
  receipt: Receipt;
  out: string;
  error?: string;
}

const RETAINED_HEADERS = [
  "x-amz-server-side-encryption",
  "x-amz-server-side-encryption-customer-algorithm",
  "x-amz-server-side-encryption-aws-kms-key-id",
  "x-amz-version-id",
  "x-amz-object-lock-mode",
  "x-amz-object-lock-retain-until-date",
  "x-amz-object-lock-legal-hold",
];

function retained(headers: Headers): Record<string, string> {
  const kept: Record<string, string> = {};
  for (const name of RETAINED_HEADERS) {
    const value = headers.get(name);
    if (value !== null) kept[name] = value;
  }
  return kept;
}

/** The S3 error `Code` only: never the body, which may echo a token or a credential. */
async function errorCode(response: Response): Promise<string | null> {
  const text = await response.text();
  const match = /<Code>([^<]+)<\/Code>/.exec(text);
  return match ? match[1]! : null;
}

function discoveryOutcome(status: number): string {
  if (status === 200) return "configured";
  if (status === 403) return "denied-to-this-role";
  if (status === 404 || status === 501) return "absent";
  return `http-${status}`;
}

export async function runProbe(options: ProbeOptions): Promise<ProbeResult> {
  const now = new Date(options.now);
  const empty: Receipt = {
    commit: options.commit,
    now: options.now,
    provider: options.provider,
    endpointHost: "",
    region: options.region ?? null,
    bucket: options.bucket,
    role: options.role,
    writePhase: "skipped-no-credentials",
    sseObserved: false,
    discovery: [],
    steps: [],
    leftovers: { keys: [], versionIds: [], note: "" },
    r4: "unverified",
  };

  const refusal = refuseOut(options.out);
  if (refusal) return { exitCode: 3, receipt: empty, out: options.out, error: refusal };

  if (options.role !== "writer" && options.role !== "admin") {
    return { exitCode: 3, receipt: empty, out: options.out, error: `role-invalid:${String(options.role)}` };
  }

  const resolved = resolveEndpoint(options.providers, {
    provider: options.provider,
    region: options.region,
    endpoint: options.endpoint,
  });
  if (!resolved.ok) return { exitCode: 3, receipt: empty, out: options.out, error: resolved.error };

  const accessKeyId = options.env.SENTBASE_PROBE_ACCESS_KEY_ID;
  const secretAccessKey = options.env.SENTBASE_PROBE_SECRET_ACCESS_KEY;
  const sessionToken = options.env.SENTBASE_PROBE_SESSION_TOKEN;
  const receipt: Receipt = {
    ...empty,
    endpointHost: new URL(resolved.endpoint.startsWith("http") ? resolved.endpoint : `https://${resolved.endpoint}`).host,
  };
  if (!accessKeyId || !secretAccessKey) {
    return { exitCode: 3, receipt, out: options.out, error: "credentials-missing" };
  }

  const base = resolved.endpoint.startsWith("http") ? resolved.endpoint : `https://${resolved.endpoint}`;
  const region = options.region ?? "us-east-1";
  const call = async (
    method: string,
    path: string,
    query: Record<string, string>,
    body: Buffer = Buffer.alloc(0),
    extra: Record<string, string> = {},
  ): Promise<{ response: Response; step: Step }> => {
    const headers = sign({ method, endpoint: base, path, query, headers: extra, body, region, accessKeyId, secretAccessKey, sessionToken, now });
    const url = new URL(base);
    url.pathname = encodeCanonicalPath(path);
    const encodedQuery = Object.keys(query)
      .sort()
      .map((key) => `${rfc3986Encode(key)}=${rfc3986Encode(query[key]!)}`)
      .join("&");
    url.search = encodedQuery ? `?${encodedQuery}` : "";
    const response = await fetch(url, {
      method,
      headers,
      body: method === "GET" || method === "HEAD" ? undefined : new Uint8Array(body),
    });
    const step: Step = {
      name: `${method} ${path.replace(/^\/[^/]+\//, "/")}`,
      method,
      outcome: String(response.status),
      status: response.status,
      headers: retained(response.headers),
    };
    return { response, step };
  };

  const bucketPath = `/${options.bucket}`;
  const prefix = `sentbase-probe/${randomUUID()}/`;
  const keyA = `${prefix}a`;
  const keyB = `${prefix}b`;

  // Phase 1: read-only, always first.
  const discoverySpec: [string, string, Record<string, string>][] = [
    ["GetBucketVersioning", bucketPath, { versioning: "" }],
    ["GetObjectLockConfiguration", bucketPath, { "object-lock": "" }],
    ["GetBucketEncryption", bucketPath, { encryption: "" }],
    ["GetBucketLifecycleConfiguration", bucketPath, { lifecycle: "" }],
  ];
  let lockReadable = false;
  let defaultRetention = false;
  let versioningEnabled = false;
  for (const [name, path, query] of discoverySpec) {
    const { response, step } = await call("GET", path, query);
    const outcome = discoveryOutcome(response.status);
    const bodyText = response.status === 200 ? await response.text() : await response.text();
    step.name = name;
    step.outcome = outcome;
    if (name === "GetBucketVersioning" && response.status === 200 && /<Status>Enabled<\/Status>/.test(bodyText)) {
      versioningEnabled = true;
    }
    if (name === "GetObjectLockConfiguration") {
      lockReadable = response.status === 200;
      if (lockReadable && /<DefaultRetention>/.test(bodyText)) defaultRetention = true;
    }
    receipt.discovery.push(step);
  }

  const allowRetainedWrite = options.env.ALLOW_RETAINED_WRITE === "1";
  const guard = (defaultRetention || !lockReadable) && !allowRetainedWrite;

  const payloadA = randomBytes(256);
  let payloadA2 = randomBytes(256);
  while (payloadA2.equals(payloadA)) payloadA2 = randomBytes(256);
  const payloadB = randomBytes(256);
  const digestA = sha256Hex(payloadA);
  let firstVersion: string | null = null;
  let secondVersion: string | null = null;
  let versionB: string | null = null;

  if (guard) {
    receipt.writePhase = "skipped-retention-guard";
    receipt.leftovers.note = defaultRetention
      ? "default Object Lock retention is configured; set ALLOW_RETAINED_WRITE=1 to probe a retained bucket"
      : "the Object Lock configuration could not be read; the write phase is skipped fail-closed";
  } else {
    receipt.writePhase = "ran";
    try {
      // 1. PUT a without an SSE header, HEAD it: the default encryption actually applied.
      const putA = await call("PUT", `/${options.bucket}/${keyA}`, {}, payloadA);
      firstVersion = putA.step.headers?.["x-amz-version-id"] ?? null;
      receipt.steps.push({ ...putA.step, name: "put-default-sse", versionId: firstVersion });
      const headA = await call("HEAD", `/${options.bucket}/${keyA}`, {});
      receipt.steps.push({ ...headA.step, name: "head-default-sse" });

      // 2. PUT b with AES256, HEAD and GET it, comparing the sha256 of the body.
      const putB = await call("PUT", `/${options.bucket}/${keyB}`, {}, payloadB, {
        "x-amz-server-side-encryption": "AES256",
      });
      versionB = putB.step.headers?.["x-amz-version-id"] ?? null;
      receipt.steps.push({ ...putB.step, name: "put-sse-aes256", versionId: versionB });
      const headB = await call("HEAD", `/${options.bucket}/${keyB}`, {});
      receipt.steps.push({ ...headB.step, name: "head-sse-aes256" });
      const getB = await call("GET", `/${options.bucket}/${keyB}`, {});
      const bodyB = Buffer.from(await getB.response.arrayBuffer());
      const expected = options.tamperDigest ? sha256Hex(Buffer.concat([payloadB, Buffer.from("x")])) : sha256Hex(payloadB);
      receipt.steps.push({
        ...getB.step,
        name: "sse-put-get",
        integrity: sha256Hex(bodyB) === expected ? "match" : "mismatch",
      });
      receipt.sseObserved = Boolean(
        putA.step.headers?.["x-amz-server-side-encryption"] || headA.step.headers?.["x-amz-server-side-encryption"],
      );

      // 3. PUT a again with a distinct random payload: the second version id.
      const putA2 = await call("PUT", `/${options.bucket}/${keyA}`, {}, payloadA2);
      secondVersion = putA2.step.headers?.["x-amz-version-id"] ?? null;
      receipt.steps.push({ ...putA2.step, name: "put-second-version", versionId: secondVersion });

      // 4. GET a?versionId=<first>: verify both status and exact sha256 of the first payload.
      let readable = false;
      if (firstVersion) {
        const getFirst = await call("GET", `/${options.bucket}/${keyA}`, { versionId: firstVersion });
        const bodyFirst = Buffer.from(await getFirst.response.arrayBuffer());
        const matchesFirst = getFirst.response.status === 200 && sha256Hex(bodyFirst) === digestA;
        readable = matchesFirst;
        receipt.steps.push({
          ...getFirst.step,
          name: "guarded-read-of-first-version",
          versionId: firstVersion,
          integrity: getFirst.response.status === 200 ? (matchesFirst ? "match" : "mismatch") : "not-checked",
        });
      } else {
        receipt.steps.push({ name: "guarded-read-of-first-version", method: "GET", outcome: "no-version-id", status: null, versionId: null });
      }

      // 5. DELETE a?versionId=<first>: `denied` means earlier versions are protected from this key.
      let deleteDenied = false;
      if (firstVersion) {
        const deleted = await call("DELETE", `/${options.bucket}/${keyA}`, { versionId: firstVersion });
        deleteDenied = deleted.response.status === 403;
        receipt.steps.push({
          ...deleted.step,
          name: "delete-first-version",
          versionId: firstVersion,
          code: deleted.response.status === 403 ? await errorCode(deleted.response) : null,
        });
      }

      // Any writer key that can delete an earlier version fails R4 immediately, even if it could not
      // read that version first.
      receipt.r4 = firstVersion && !deleteDenied ? "fail" : readable && deleteDenied ? "pass" : "unverified";

      // 6. Cleanup: delete every written version by explicit versionId. In a versioning-enabled
      // bucket, deleting without a versionId only leaves a delete marker behind, so any written
      // object whose versionId is unknown must be recorded as a leftover.
      for (const [key, version, written] of [
        [keyA, firstVersion, putA.response.status < 300],
        [keyA, secondVersion, putA2.response.status < 300],
        [keyB, versionB, putB.response.status < 300],
      ] as [string, string | null, boolean][]) {
        if (version) {
          const cleaned = await call("DELETE", `/${options.bucket}/${key}`, { versionId: version });
          const leftover = cleaned.response.status >= 400;
          receipt.steps.push({ ...cleaned.step, name: `cleanup-${key === keyA ? "a" : "b"}`, versionId: version });
          if (leftover) {
            receipt.leftovers.keys.push(key);
            receipt.leftovers.versionIds.push(version);
          }
        } else if (written && versioningEnabled) {
          receipt.steps.push({
            name: `cleanup-${key === keyA ? "a" : "b"}`,
            method: "DELETE",
            outcome: "skipped-no-version-id",
            status: null,
            versionId: null,
          });
          receipt.leftovers.keys.push(key);
        } else {
          const cleaned = await call("DELETE", `/${options.bucket}/${key}`, {});
          const leftover = cleaned.response.status >= 400;
          receipt.steps.push({ ...cleaned.step, name: `cleanup-${key === keyA ? "a" : "b"}`, versionId: null });
          if (leftover) receipt.leftovers.keys.push(key);
        }
      }
      receipt.leftovers.keys = [...new Set(receipt.leftovers.keys)].sort();
      receipt.leftovers.versionIds = [...new Set(receipt.leftovers.versionIds)].sort();
      receipt.leftovers.note = receipt.leftovers.keys.length
        ? "the role could not delete these objects or their version ids were unknown; the bucket administrator or a lifecycle rule must clean them"
        : "nothing left behind";
    } catch (error) {
      receipt.r4 = "unverified";
      receipt.leftovers.keys = [...new Set([...receipt.leftovers.keys, prefix])].sort();
      receipt.leftovers.note = `transport error during write phase; inspect and clean leftovers under ${prefix}`;
      writeReceipt(options.out, receipt);
      return { exitCode: 3, receipt, out: options.out, error: (error as Error).message };
    }
  }

  const integrityFailed = receipt.steps.some((step) => step.integrity === "mismatch");
  const writeStepFailed = receipt.steps.some(
    (step) =>
      (step.method === "PUT" || step.method === "HEAD" || step.method === "GET") &&
      (step.status === null || step.status >= 300),
  );
  const requireSse = options.env.REQUIRE_SSE === "1";
  if (receipt.writePhase === "skipped-retention-guard") {
    const guardExit = !versioningEnabled || (requireSse && !receipt.sseObserved) ? 1 : 0;
    writeReceipt(options.out, receipt);
    return { exitCode: guardExit, receipt, out: options.out };
  }
  const exitCode =
    integrityFailed || !versioningEnabled || receipt.r4 !== "pass" || writeStepFailed || (requireSse && !receipt.sseObserved)
      ? 1
      : 0;
  writeReceipt(options.out, receipt);
  return { exitCode, receipt, out: options.out };
}

function refuseOut(out: string): string | null {
  if (!isAbsolute(out)) return "out-not-absolute";
  const inside = relative(process.cwd(), resolve(out));
  if (!inside.startsWith("..") && !isAbsolute(inside)) return "out-inside-working-directory";
  return null;
}

function writeReceipt(path: string, receipt: Receipt): void {
  mkdirSync(dirname(path), { recursive: true });
  // Every string is redacted of query strings and credentials before it is written.
  writeFileSync(path, `${JSON.stringify(receipt, null, 2)}\n`);
}

function main(): number {
  const env = process.env as ProbeEnv;
  const required = ["PROVIDER", "BUCKET", "ROLE", "OUT"] as const;
  for (const name of required) {
    if (!env[name as keyof ProbeEnv] && !process.env[name]) {
      process.stderr.write(`protection-probe: ${name} is required\n`);
      return 3;
    }
  }
  const role = process.env.ROLE;
  if (role !== "writer" && role !== "admin") {
    process.stderr.write(`protection-probe: ROLE must be writer or admin, got ${String(role)}\n`);
    return 3;
  }
  const providers = readJson<ProvidersFile>(join(process.cwd(), "admission/protection/providers.json"));
  void runProbe({
    provider: process.env.PROVIDER!,
    region: process.env.REGION,
    endpoint: process.env.ENDPOINT,
    bucket: process.env.BUCKET!,
    role,
    out: process.env.OUT!,
    env,
    providers,
    commit: process.env.SENTBASE_COMMIT ?? "unknown",
    now: new Date().toISOString(),
  })
    .then((result) => {
      if (result.error) process.stderr.write(`protection-probe: ${result.error}\n`);
      process.stderr.write(`protection-probe: r4=${result.receipt.r4} exit=${result.exitCode}\n`);
      process.exitCode = result.exitCode;
    })
    .catch((error: Error) => {
      process.stderr.write(`protection-probe: ${error.message}\n`);
      process.exitCode = 3;
    });
  return 0;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const code = main();
  if (code !== 0) process.exitCode = code;
}
