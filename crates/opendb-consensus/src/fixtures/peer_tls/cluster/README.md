# Peer TLS 3-Node Cluster Test Fixtures (ODB-RAFT-11c)

Disposable ECDSA P-256 test certificates and keys used by `opendb-consensus` and `opendb-node`
lot 11c tests. Never use any of these keys or certificates outside automated tests.

Validity windows (matching lot 11a fixtures so tests evaluate against a deterministic `TimeProvider`):
- Root CAs (`ca.pem`, `other-ca.pem`): `2026-01-01T00:00:00Z` to `2046-01-01T00:00:00Z` (20 years)
- All leaves: `2026-01-01T00:00:00Z` to `2026-04-01T00:00:00Z` (exactly 90 days = 7,776,000 s)

Generated with: `OpenSSL 3.5.5 27 Jan 2026`. CA private keys were discarded immediately.

## Inventory

| File | Purpose |
|---|---|
| `ca.pem` | Cluster root CA (`CA:TRUE`, `keyCertSign`) |
| `other-ca.pem` | Unrelated root CA (untrusted chain refusal) |
| `node-0.pem`, `node-0-key.pem` | Valid leaf for `opendb://prod-cluster/node/0` |
| `node-1.pem`, `node-1-key.pem` | Valid leaf for `opendb://prod-cluster/node/1` |
| `node-2.pem`, `node-2-key.pem` | Valid leaf for `opendb://prod-cluster/node/2` |
| `node-99.pem`, `node-99-key.pem` | Same-CA leaf for `opendb://prod-cluster/node/99` (T-3 node mismatch) |
| `wrong-cluster-node-0.pem`, `wrong-cluster-node-0-key.pem` | Same-CA leaf for `opendb://other-cluster/node/0` (T-3 cluster mismatch) |
| `other-ca-node-0.pem`, `other-ca-node-0-key.pem` | Untrusted-CA leaf for `opendb://prod-cluster/node/0` (chain refusal) |

## Exact `openssl` commands

```text
OUT="crates/opendb-consensus/src/fixtures/peer_tls/cluster"
mkdir -p "$OUT"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/ca-key.pem"
openssl req -new -key "$WORK/ca-key.pem" -subj "/CN=opendb-11c-cluster-ca" -out "$WORK/ca.csr"
openssl x509 -req -in "$WORK/ca.csr" -signkey "$WORK/ca-key.pem" \
  -not_before 20260101000000Z -not_after 20460101000000Z -set_serial 0x100 \
  -extfile <(printf 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\nsubjectKeyIdentifier=hash\n') \
  -out "$OUT/ca.pem"

openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/other-ca-key.pem"
openssl req -new -key "$WORK/other-ca-key.pem" -subj "/CN=opendb-11c-other-ca" -out "$WORK/other-ca.csr"
openssl x509 -req -in "$WORK/other-ca.csr" -signkey "$WORK/other-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20460101000000Z -set_serial 0x101 \
  -extfile <(printf 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\nsubjectKeyIdentifier=hash\n') \
  -out "$OUT/other-ca.pem"

for id in 0 1 2; do
  openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/node-${id}-ec.pem"
  openssl pkcs8 -topk8 -nocrypt -in "$WORK/node-${id}-ec.pem" -out "$OUT/node-${id}-key.pem"
  openssl req -new -key "$OUT/node-${id}-key.pem" -subj "/CN=node-${id}" -out "$WORK/node-${id}.csr"
  openssl x509 -req -in "$WORK/node-${id}.csr" -CA "$OUT/ca.pem" -CAkey "$WORK/ca-key.pem" \
    -not_before 20260101000000Z -not_after 20260401000000Z -set_serial "0x11${id}" \
    -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/%s\n' "$id") \
    -out "$OUT/node-${id}.pem"
done

openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/wc-ec.pem"
openssl pkcs8 -topk8 -nocrypt -in "$WORK/wc-ec.pem" -out "$OUT/wrong-cluster-node-0-key.pem"
openssl req -new -key "$OUT/wrong-cluster-node-0-key.pem" -subj "/CN=wrong-cluster-0" -out "$WORK/wc.csr"
openssl x509 -req -in "$WORK/wc.csr" -CA "$OUT/ca.pem" -CAkey "$WORK/ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x120 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://other-cluster/node/0\n') \
  -out "$OUT/wrong-cluster-node-0.pem"

openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/oc-ec.pem"
openssl pkcs8 -topk8 -nocrypt -in "$WORK/oc-ec.pem" -out "$OUT/other-ca-node-0-key.pem"
openssl req -new -key "$OUT/other-ca-node-0-key.pem" -subj "/CN=other-ca-0" -out "$WORK/oc.csr"
openssl x509 -req -in "$WORK/oc.csr" -CA "$OUT/other-ca.pem" -CAkey "$WORK/other-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x121 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/0\n') \
  -out "$OUT/other-ca-node-0.pem"

openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/n99-ec.pem"
openssl pkcs8 -topk8 -nocrypt -in "$WORK/n99-ec.pem" -out "$OUT/node-99-key.pem"
openssl req -new -key "$OUT/node-99-key.pem" -subj "/CN=node-99" -out "$WORK/n99.csr"
openssl x509 -req -in "$WORK/n99.csr" -CA "$OUT/ca.pem" -CAkey "$WORK/ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x122 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/99\n') \
  -out "$OUT/node-99.pem"
```
