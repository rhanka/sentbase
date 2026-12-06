# Archive protection per provider

Scope: this page records what the object-storage providers offer, compares server-side and client-side
protection, states the retained mechanism and the requirements any archive container must meet, and
describes the probe a tenant runs to produce its own receipt. It binds lot 1.0, which implements the
container.

Nothing here was measured against a real bucket. The provider cells carry a URL and a date; a cell that
could not be read at the provider source says `unverified`, and the probe is what settles it per bucket.

## 1. Provider facts

Source of record: `admission/protection/providers.json`. Each capability is one cell with
`status` (`verified`, `unverified`, `absent`), a `source` URL and a `checkedAt` date.

| Capability | OVH (`s3.{region}.io.cloud.ovh.net`) | Scaleway (`s3.{region}.scw.cloud`) |
|---|---|---|
| SSE, provider-managed key | `verified` — SSE-OMK | `verified` — SSE-ONE |
| SSE-KMS | `unverified` | `unverified` |
| SSE-C | `verified` | `unverified` |
| Versioning | `verified` | `verified` |
| Object Lock | `verified` (region-dependent) | `verified` (Governance and Compliance) |
| Expiry of non-current versions | `unverified` | `unverified` |
| Bucket policy denying version deletion to the writer key | `unverified` — open feature request for a distinct `s3:DeleteObjectVersion` | `unverified` |
| Residency | Canadian and EU regions (`ca-east-bhs` is Beauharnois) | EU regions only (`fr-par`, `nl-ams`, `pl-waw`) |

`versitygw` is the standalone-S3 candidate. Its endpoint is always supplied by the operator and no
capability is verified for this lot.

The two `unverified` rows that matter operationally are the last two: a WAL archive written every 60
seconds creates about 1 440 versions a day, so an expiry rule for non-current versions and a bucket
policy that denies `s3:DeleteObjectVersion` to the writer key are both required. Neither is established
at either provider today. The probe measures both per bucket instead of assuming them.

## 2. Server-side against client-side

| Criterion | Server-side (provider key) | Client-side (tenant key outside S3) |
|---|---|---|
| Who can read an object | the provider; any holder of a bucket read credential | the holder of the tenant private key only |
| New binary to admit | none | none (`node:crypto`); `age` would be a new native binary and is not retained |
| Restore dependency | a credential | a credential **and** the key; key loss means the archive is unreadable |
| Parquet read by DuckDB | transparent | only DuckLake `ENCRYPTED` (lot 2.1), not the archive container |
| Rotation | provider-side | new key for new objects; old keys kept until their objects expire |
| Protects against a leaked bucket credential | no | yes, for confidentiality; integrity of earlier versions still needs versioning and Object Lock |

What the provider can always see, in either case: object names, sizes and timing.

## 3. Retained mechanism

**Client-side encryption of WAL and base backups with a tenant-held key, provider SSE left on as a
second layer, versioning plus a deletion guard against the writer key.**

The r1 container `SBA1` is withdrawn. One container exists: `sbenc1`, specified in
`DESIGN-LOT-1.0.r2.md` §6 and implemented by lot 1.0. This page states the requirements that bind it.

Requirements on the container:

| Id | Requirement | Reason |
|---|---|---|
| CR1 | The object's logical identity (tenant, cluster, stream, key) is authenticated in the header, and decryption refuses an object whose authenticated identity differs from the key that was requested. | Stops swapping two WAL segments or backup parts, replay under another name, and cross-tenant substitution by anyone who can write to the bucket. |
| CR2 | No long-lived key is used directly as an AES-GCM key with random nonces. The key that wraps the data key is derived per object (HKDF or an ephemeral key agreement). | A static GCM key with random 96-bit nonces has a collision bound that a WAL archive reaches; one collision breaks authentication under that key. |
| CR3 | Every frame authenticates its index and a final-frame flag; non-final frames have a fixed size. | Reordering, dropping and early truncation must be detectable. |
| CR4 | Every stream ends with exactly one final frame, including an empty input; end of input before it, or any byte after it, is an error. | An empty object and a truncated object must be distinguishable. |
| CR5 | No plaintext of a frame is released before its tag verifies; nothing is written into `PGDATA` before the header authenticates. | No use of unauthenticated bytes. |
| CR6 | Objects are immutable. Rotation means new objects use the new key; retired keys are kept until every object under them has expired; there is no in-place re-wrap. | An S3 object cannot be edited in place, and an Object Lock bucket forbids rewriting it. Destroying a retired key also erases that epoch's data. |
| CR7 | Keys are referenced by name only, live in the tenant `.env`, and are listed in a value-free register with their rotation cycle. | Credential governance. |
| CR8 | Fixed test vectors are committed, including the negative cases: wrong key, altered identity, swapped frames, truncation at each boundary, trailing byte. | Reception evidence for lot 1.0. |

`sbenc1` is asymmetric: the archiver holds a public key and cannot read what it wrote.

Provider-side requirements that are not met by default at either provider today: an expiry rule for
non-current versions, and a bucket policy that denies version deletion to the writer key. Both are
measured by the probe (§4) and neither is assumed.

## 4. The probe

`make protection-probe PROVIDER= REGION= BUCKET= ROLE=writer|admin OUT=<absolute path>`, implemented in
`tools/admission/protection-probe.ts`. SigV4 with `node:crypto`, no SDK, no encryption code.

- **Credentials** come from the process environment by name: `SENTBASE_PROBE_ACCESS_KEY_ID`,
  `SENTBASE_PROBE_SECRET_ACCESS_KEY`, optionally `SENTBASE_PROBE_SESSION_TOKEN`. The Make recipe forwards
  the names with `-e NAME`, so no value appears on a command line, and no `.env` file is read.
- **The receipt** goes to `OUT`, which is mandatory and absolute. The recipe refuses a path inside the
  main checkout or any of its worktrees, and the tool also refuses an output under its working directory.
  There is no bypass flag.
- **Phase 1, read-only, always first:** `GetBucketVersioning`, `GetObjectLockConfiguration`,
  `GetBucketEncryption`, `GetBucketLifecycleConfiguration`. A `403` is recorded as
  `denied-to-this-role`, a `404`/`501` as `absent`; neither stops the run.
- **Guard.** If a default Object Lock retention is configured, or the lock configuration cannot be read,
  the write phase is skipped unless `ALLOW_RETAINED_WRITE=1`: a probe object under retention cannot be
  removed before its term.
- **Phase 2, writes** (256 random bytes per object, under `sentbase-probe/<uuid>/`): a default-SSE PUT
  and HEAD; an `AES256` PUT, HEAD and GET with a sha256 comparison; a second PUT for a second version; a
  GET of the first version; a DELETE of the first version. A denied DELETE means earlier versions are
  protected from this writer key — that is receipt R4 of lot 1.0. Everything the role cannot delete is
  listed under `leftovers`.
- **Receipt** (JSON): commit, UTC time, provider, region, endpoint host, bucket, role, each step with
  HTTP status and the retained `x-amz-*` headers, `r4: pass|fail|unverified`, `leftovers`. Never written:
  `Authorization`, `x-amz-security-token`, any query string, any credential value, raw error bodies (only
  the S3 error `Code`).
- **Exit 1** when an integrity check fails, versioning is not enabled, step 5 succeeded (`r4: fail`), or
  `REQUIRE_SSE=1` and no server-side encryption was observed. The write phase being skipped by the guard
  is exit 0 with `writePhase: skipped-retention-guard`.

Reception of this part is, for each provider a tenant actually uses, one `admin` receipt and one `writer`
receipt, produced and kept by that tenant. Until those exist, lot 1.0 runs on synthetic data only.
