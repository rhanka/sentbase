# Recovery register (template)

Copy this file to a location your tenant controls and fill it in. It holds **no secret value**: only
identifiers, dates, custodians and locations. The keys and credentials themselves stay in your `.env` and in
your escrow.

A lost private key makes everything it protects unreadable, and a lost register makes rotation unsafe.
Review this file at every rotation and at every restore drill.

## Private recovery keys

| `kid` | Created | Public key held in | Private key location (`.env` entry) | Escrow location | Custodian | Rotates by | Last restore proof | Retire after |
|---|---|---|---|---|---|---|---|---|
|  |  |  | `SENTBASE_RECOVERY_KEY_<KID>` |  |  |  |  |  |

Notes:
- `kid` is the 16-hex prefix `keygen` prints; it is also the ASCII field in every object header, so an object
  written under a key that is no longer configured fails `verify --deep` by name.
- Retire an old key only once every object it protects has expired under your retention.
- The private key never enters the cluster. Its location column records **where** it lives, never the value.

## S3 credentials

| Target name | Failure domain | Role | Access key id (not the secret) | Minted | Rotates by | Held by | Notes |
|---|---|---|---|---|---|---|---|
|  |  | `writer` |  |  |  | runner Secret | put, list |
|  |  | `reader` |  |  |  | verify runner, operator host | get, list |
|  |  | `pruner` |  |  |  | operator host only | list, delete |

## Buckets

| Target name | Bucket | Endpoint | Region | Provider | Versioning | Object lock | R4 receipt |
|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  |  |

`R4 receipt` is the lot 0.2 evidence that the provider protects earlier versions from the `writer` key.
Without it, only synthetic data may be archived.

## Runner binaries

In **`image` mode** — the default, and the only mode in the sentbase runner image — the runner executes the two
binaries the image bakes, at the paths its manifest records, and takes their digests from that manifest only.
The pinned values below are then exactly what the built image contains, which `make runner-image-test` proves;
nothing in this table is read by a production runner. In **`lab` mode** (`--lab`), the same table is what
`config.binaries.<name>` supplies, and the runner hashes the file before every spawn and refuses a digest that
differs from the pin.

| Binary | `config.binaries.<name>.path` | SHA-256 of the **executable** | Platform | Version | Admitted by | Reviewed on | Next review |
|---|---|---|---|---|---|---|---|
| `s5cmd` |  |  | `linux/amd64` |  |  |  |  |
| `kubectl` |  |  | `linux/amd64` |  |  |  |  |

Notes:
- Record the digest of the file that runs. A release archive has a different SHA-256 from the executable
  inside it; `tools/recovery-lab/versions.json` carries both for the version this branch was proven against
  and is the place to copy an executable digest from.
- Leaving the digest empty is only meaningful in `lab` mode, where the runner falls back to
  `tools/admission/binaries.json`. That file pins archives for some entries, so a `s5cmd` downloaded from a
  release must be pinned here: the runner refuses rather than guess. In `image` mode an empty column changes
  nothing — the manifest is the only source, and the runner refuses when it is absent.
- Rotate by re-running `doctor` after the update: the `binary-binding` finding carries both digests, which is
  the evidence to record above.

## Drill and proof log

| Date | Receipt | Profile | Size | RTO measured | RPO measured | `targetReached` | Run by |
|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  |  |

## Cluster renames after a promotion

| Date | Old cluster name | New cluster name | New `kid` | Reason |
|---|---|---|---|---|
|  |  |  |  | promoted timeline |
