import { createHash, createHmac, randomBytes } from "node:crypto";

/**
 * Minimal SigV4 signer and VersityGW v1.11.0 admin/bucket-policy helper for the disposable recovery lab
 * (design §3.5, §9). Mirrors `tools/cnpg-lab/pitr-lab.ts` with three least-privilege roles per bucket:
 * writer (put+list, no get/delete), reader (get+list), pruner (list+delete).
 */

export interface S3Credential {
  accessKeyId: string;
  secretAccessKey: string;
}

export interface EndpointCredentials {
  root: S3Credential;
  writer: S3Credential;
  reader: S3Credential;
  pruner: S3Credential;
}

export function mintCredential(): S3Credential {
  return {
    accessKeyId: randomBytes(12).toString("hex"),
    secretAccessKey: randomBytes(32).toString("hex"),
  };
}

function hmac(key: Buffer | string, data: string): Buffer {
  return createHmac("sha256", key).update(data, "utf8").digest();
}

function sha256Hex(data: string | Buffer): string {
  return createHash("sha256").update(data).digest("hex");
}

export function signS3Request(input: {
  method: string;
  host: string;
  path: string;
  body?: string | Buffer;
  credentials: S3Credential;
  now?: Date;
  region?: string;
}) {
  const method = input.method.toUpperCase();
  const body = input.body ?? "";
  const region = input.region ?? "us-east-1";
  const date = input.now ?? new Date();
  const amzDate = date.toISOString().replace(/[:-]|\.\d{3}/g, "");
  const dateStamp = amzDate.slice(0, 8);
  const url = new URL(`http://${input.host}${input.path}`);
  const canonicalUri = url.pathname || "/";
  const params = [...url.searchParams.entries()].sort(
    ([a, av], [b, bv]) => a.localeCompare(b) || av.localeCompare(bv),
  );
  const canonicalQuery = params
    .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v)}`)
    .join("&");
  const payloadHash = sha256Hex(body);
  const canonicalHeaders =
    `host:${input.host}\n` + `x-amz-content-sha256:${payloadHash}\n` + `x-amz-date:${amzDate}\n`;
  const signedHeaders = "host;x-amz-content-sha256;x-amz-date";
  const canonicalRequest = [
    method,
    canonicalUri,
    canonicalQuery,
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join("\n");
  const credentialScope = `${dateStamp}/${region}/s3/aws4_request`;
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate,
    credentialScope,
    sha256Hex(canonicalRequest),
  ].join("\n");
  const kDate = hmac(`AWS4${input.credentials.secretAccessKey}`, dateStamp);
  const kRegion = hmac(kDate, region);
  const kService = hmac(kRegion, "s3");
  const kSigning = hmac(kService, "aws4_request");
  const signature = createHmac("sha256", kSigning).update(stringToSign, "utf8").digest("hex");
  const authorization =
    `AWS4-HMAC-SHA256 Credential=${input.credentials.accessKeyId}/${credentialScope}, ` +
    `SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return {
    url: url.toString(),
    method,
    headers: {
      host: input.host,
      "x-amz-content-sha256": payloadHash,
      "x-amz-date": amzDate,
      authorization,
    },
    body,
  };
}

export function buildRecoveryBucketPolicy(bucket: string, creds: Pick<EndpointCredentials, "writer" | "reader" | "pruner">) {
  const bucketArn = `arn:aws:s3:::${bucket}`;
  const objectArn = `${bucketArn}/*`;
  return {
    Version: "2012-10-17",
    Statement: [
      {
        Effect: "Allow",
        Principal: { AWS: creds.writer.accessKeyId },
        Action: ["s3:ListBucket"],
        Resource: bucketArn,
      },
      {
        Effect: "Allow",
        Principal: { AWS: creds.writer.accessKeyId },
        Action: ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
        Resource: objectArn,
      },
      {
        Effect: "Allow",
        Principal: { AWS: creds.reader.accessKeyId },
        Action: ["s3:ListBucket"],
        Resource: bucketArn,
      },
      {
        Effect: "Allow",
        Principal: { AWS: creds.reader.accessKeyId },
        Action: ["s3:GetObject"],
        Resource: objectArn,
      },
      {
        Effect: "Allow",
        Principal: { AWS: creds.pruner.accessKeyId },
        Action: ["s3:ListBucket"],
        Resource: bucketArn,
      },
      {
        Effect: "Allow",
        Principal: { AWS: creds.pruner.accessKeyId },
        Action: ["s3:DeleteObject"],
        Resource: objectArn,
      },
    ],
  };
}

export async function s3Call(input: {
  host: string;
  credentials: S3Credential;
  method: string;
  path: string;
  body?: string | Buffer;
  region?: string;
}): Promise<{ status: number; code?: string; body: string }> {
  const req = signS3Request(input);
  const fetchBody =
    req.body === "" || (Buffer.isBuffer(req.body) && req.body.length === 0)
      ? undefined
      : typeof req.body === "string"
        ? req.body
        : new Uint8Array(req.body);
  const response = await fetch(req.url, {
    method: req.method,
    headers: req.headers,
    ...(fetchBody !== undefined ? { body: fetchBody } : {}),
    signal: AbortSignal.timeout(15_000),
  });
  const text = await response.text();
  return { status: response.status, code: text.match(/<Code>([^<]+)<\/Code>/)?.[1], body: text };
}

export interface VersityProbeSummary {
  bucket: string;
  iamSeparation: {
    writerPut: number;
    writerGetDenied: number;
    writerDeleteDenied: number;
    readerGet: number;
    readerPutDenied: number;
    readerDeleteDenied: number;
    prunerDelete: number;
    prunerGetDenied: number;
    prunerPutDenied: number;
  };
  versioningProbe: { status: number; code?: string; supported: boolean };
}

export async function provisionVersityEndpoint(input: {
  host: string;
  adminHost: string;
  bucket: string;
  creds: EndpointCredentials;
}): Promise<VersityProbeSummary> {
  const { host, adminHost, bucket, creds } = input;
  for (const cred of [creds.writer, creds.reader, creds.pruner]) {
    const xml = `<Account><Access>${cred.accessKeyId}</Access><Secret>${cred.secretAccessKey}</Secret><Role>user</Role></Account>`;
    const res = await s3Call({ host: adminHost, credentials: creds.root, method: "PATCH", path: "/create-user", body: xml });
    if (res.status >= 300) {
      throw new Error(`VersityGW create-user failed on ${adminHost}: HTTP ${res.status} ${res.body}`);
    }
  }
  const mk = await s3Call({ host, credentials: creds.root, method: "PUT", path: `/${bucket}` });
  if (mk.status >= 300 && mk.code !== "BucketAlreadyOwnedByYou") {
    throw new Error(`VersityGW create bucket ${bucket} failed: HTTP ${mk.status} ${mk.body}`);
  }
  const policy = buildRecoveryBucketPolicy(bucket, creds);
  const putPol = await s3Call({
    host,
    credentials: creds.root,
    method: "PUT",
    path: `/${bucket}?policy`,
    body: JSON.stringify(policy),
  });
  if (putPol.status >= 300) {
    throw new Error(`VersityGW put bucket policy on ${bucket} failed: HTTP ${putPol.status} ${putPol.body}`);
  }

  // Probe IAM separation (U3 / design §3.5) and clean up the probe key using pruner.
  const probePath = `/${bucket}/iam-probe/check`;
  const writerPut = (await s3Call({ host, credentials: creds.writer, method: "PUT", path: probePath, body: "ok" })).status;
  const writerGetDenied = (await s3Call({ host, credentials: creds.writer, method: "GET", path: probePath })).status;
  const writerDeleteDenied = (await s3Call({ host, credentials: creds.writer, method: "DELETE", path: probePath })).status;
  const readerGet = (await s3Call({ host, credentials: creds.reader, method: "GET", path: probePath })).status;
  const readerPutDenied = (await s3Call({ host, credentials: creds.reader, method: "PUT", path: `${probePath}-r`, body: "no" })).status;
  const readerDeleteDenied = (await s3Call({ host, credentials: creds.reader, method: "DELETE", path: probePath })).status;
  const prunerGetDenied = (await s3Call({ host, credentials: creds.pruner, method: "GET", path: probePath })).status;
  const prunerPutDenied = (await s3Call({ host, credentials: creds.pruner, method: "PUT", path: `${probePath}-p`, body: "no" })).status;
  const prunerDelete = (await s3Call({ host, credentials: creds.pruner, method: "DELETE", path: probePath })).status;

  if (
    writerPut >= 300 ||
    writerGetDenied !== 403 ||
    writerDeleteDenied !== 403 ||
    readerGet >= 300 ||
    readerPutDenied !== 403 ||
    readerDeleteDenied !== 403 ||
    prunerGetDenied !== 403 ||
    prunerPutDenied !== 403 ||
    prunerDelete >= 300
  ) {
    throw new Error(
      `VersityGW IAM role separation check failed on ${bucket}: ${JSON.stringify({
        writerPut,
        writerGetDenied,
        writerDeleteDenied,
        readerGet,
        readerPutDenied,
        readerDeleteDenied,
        prunerGetDenied,
        prunerPutDenied,
        prunerDelete,
      })}`,
    );
  }

  // Probe versioning support on VersityGW posix backend (U3).
  const verXml = `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`;
  const verRes = await s3Call({
    host,
    credentials: creds.root,
    method: "PUT",
    path: `/${bucket}?versioning`,
    body: verXml,
  });

  return {
    bucket,
    iamSeparation: {
      writerPut,
      writerGetDenied,
      writerDeleteDenied,
      readerGet,
      readerPutDenied,
      readerDeleteDenied,
      prunerDelete,
      prunerGetDenied,
      prunerPutDenied,
    },
    versioningProbe: {
      status: verRes.status,
      code: verRes.code,
      supported: verRes.status >= 200 && verRes.status < 300,
    },
  };
}
