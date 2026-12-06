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

## Drill and proof log

| Date | Receipt | Profile | Size | RTO measured | RPO measured | `targetReached` | Run by |
|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  |  |

## Cluster renames after a promotion

| Date | Old cluster name | New cluster name | New `kid` | Reason |
|---|---|---|---|---|
|  |  |  |  | promoted timeline |
