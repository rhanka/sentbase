# Peer TLS Test Fixtures (ODB-RAFT-11a)

Disposable ECDSA P-256 test certificates and keys used by `crates/opendb-consensus/src/peer_tls.rs`.
Never use any of these keys or certificates outside automated tests.

All validation functions accept the evaluation time as a parameter, so these fixtures use a fixed validity window:
- Root CAs: `2026-01-01T00:00:00Z` to `2046-01-01T00:00:00Z` (20 years)
- Intermediate CAs: `2026-01-01T00:00:00Z` to `2036-01-01T00:00:00Z` (10 years)
- Valid leaves: `2026-01-01T00:00:00Z` to `2026-04-01T00:00:00Z` (exactly 90 days = 7,776,000 s)
- Over-90-day leaf (`leaf-over-90d.pem`): `2026-01-01T00:00:00Z` to `2026-04-01T00:00:01Z` (90 days + 1 s = 7,776,001 s)

Generated with: `OpenSSL 3.5.5 27 Jan 2026`.

## Fixture inventory

| File | Purpose |
|---|---|
| `root-ca.pem` | Valid cluster root CA (`CA:TRUE`, `keyCertSign`) |
| `other-root-ca.pem` | Unrelated valid root CA (untrusted chain refusal) |
| `non-ca-anchor.pem` | Invalid anchor with `CA:FALSE` |
| `ca-no-keycertsign.pem` | Invalid anchor with `CA:TRUE` but without `keyCertSign` |
| `intermediate-no-eku.pem` | Valid intermediate CA signed by `root-ca.pem` with no EKU extension |
| `intermediate-server-only.pem` | Role-restricted intermediate CA signed by `root-ca.pem` (`extendedKeyUsage=serverAuth` only) |
| `ca-uri-name-constraint.pem` | Root CA carrying `nameConstraints=critical,permitted;URI:prod-cluster` (refused by `rustls-webpki`) |
| `node-1.pem`, `node-1-key.pem` | Valid direct-root leaf for `opendb://prod-cluster/node/1` |
| `node-2.pem`, `node-2-key.pem` | Valid direct-root leaf for `opendb://prod-cluster/node/2` with ignored DNS/IP SANs and CN |
| `node-1-prefix.pem`, `node-1-prefix-key.pem` | Valid leaf using pod-name prefix `opendb://prod-cluster/node/opendb-1` |
| `node-1-via-int-no-eku.pem`, `node-1-via-int-no-eku-key.pem` | Valid leaf signed by `intermediate-no-eku.pem` |
| `node-1-via-int-server-only.pem` | Valid leaf (dual EKU, shares `node-1-key.pem`) signed by `intermediate-server-only.pem` |
| `node-1-via-uri-nc-ca.pem` | Valid leaf (shares `node-1-key.pem`) signed by `ca-uri-name-constraint.pem` |
| `leaf-server-only-eku.pem` | Leaf with `serverAuth` EKU only (refused) |
| `leaf-client-only-eku.pem` | Leaf with `clientAuth` EKU only (refused) |
| `leaf-no-eku.pem` | Leaf without EKU extension (refused) |
| `leaf-no-digital-signature.pem` | Leaf with `keyEncipherment` only, missing `digitalSignature` (refused) |
| `leaf-over-90d.pem` | Leaf valid for 90 days + 1 second (refused) |
| `leaf-wrong-cluster.pem`, `leaf-wrong-cluster-key.pem` | Valid leaf for `opendb://other-cluster/node/1` (cluster mismatch refusal) |
| `leaf-duplicate-san.pem` | Leaf carrying two `opendb://` URI SANs (refused) |
| `leaf-malformed-second-san.pem` | Leaf carrying one valid and one malformed second `opendb://` URI SAN (refused) |
| `leaf-no-san.pem` | Leaf with no SAN extension (refused) |

## Exact `openssl` commands

CA private keys live only in the ephemeral `$WORK` directory and are discarded after generation.

```text
OUT="crates/opendb-consensus/src/fixtures/peer_tls"
WORK="$(mktemp -d)"

# 1. Root CA (valid 2026-01-01 to 2046-01-01)
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/root-ca-key.pem"
openssl req -new -key "$WORK/root-ca-key.pem" -subj "/CN=opendb-fixture-root-ca" -out "$WORK/root-ca.csr"
openssl x509 -req -in "$WORK/root-ca.csr" -signkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20460101000000Z -set_serial 0x01 \
  -extfile <(printf 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\nsubjectKeyIdentifier=hash\n') \
  -out "$OUT/root-ca.pem"

# 2. Other unrelated Root CA
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/other-root-ca-key.pem"
openssl req -new -key "$WORK/other-root-ca-key.pem" -subj "/CN=opendb-fixture-other-root-ca" -out "$WORK/other-root-ca.csr"
openssl x509 -req -in "$WORK/other-root-ca.csr" -signkey "$WORK/other-root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20460101000000Z -set_serial 0x02 \
  -extfile <(printf 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\nsubjectKeyIdentifier=hash\n') \
  -out "$OUT/other-root-ca.pem"

# 3. Non-CA anchor (CA:FALSE)
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/non-ca-key.pem"
openssl req -new -key "$WORK/non-ca-key.pem" -subj "/CN=opendb-fixture-non-ca" -out "$WORK/non-ca.csr"
openssl x509 -req -in "$WORK/non-ca.csr" -signkey "$WORK/non-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20460101000000Z -set_serial 0x03 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n') \
  -out "$OUT/non-ca-anchor.pem"

# 4. CA without keyCertSign
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/ca-no-kcs-key.pem"
openssl req -new -key "$WORK/ca-no-kcs-key.pem" -subj "/CN=opendb-fixture-ca-no-kcs" -out "$WORK/ca-no-kcs.csr"
openssl x509 -req -in "$WORK/ca-no-kcs.csr" -signkey "$WORK/ca-no-kcs-key.pem" \
  -not_before 20260101000000Z -not_after 20460101000000Z -set_serial 0x04 \
  -extfile <(printf 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,digitalSignature\n') \
  -out "$OUT/ca-no-keycertsign.pem"

# 5. Intermediate CA without EKU (valid 2026-01-01 to 2036-01-01)
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/int-no-eku-key.pem"
openssl req -new -key "$WORK/int-no-eku-key.pem" -subj "/CN=opendb-fixture-int-no-eku" -out "$WORK/int-no-eku.csr"
openssl x509 -req -in "$WORK/int-no-eku.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20360101000000Z -set_serial 0x05 \
  -extfile <(printf 'basicConstraints=critical,CA:TRUE,pathlen:0\nkeyUsage=critical,keyCertSign\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid\n') \
  -out "$OUT/intermediate-no-eku.pem"

# 6. Role-restricted Intermediate CA (serverAuth EKU only)
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/int-srv-key.pem"
openssl req -new -key "$WORK/int-srv-key.pem" -subj "/CN=opendb-fixture-int-server-only" -out "$WORK/int-srv.csr"
openssl x509 -req -in "$WORK/int-srv.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20360101000000Z -set_serial 0x06 \
  -extfile <(printf 'basicConstraints=critical,CA:TRUE,pathlen:0\nkeyUsage=critical,keyCertSign\nextendedKeyUsage=serverAuth\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid\n') \
  -out "$OUT/intermediate-server-only.pem"

# 7. Root CA with URI name constraint
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/ca-uri-nc-key.pem"
openssl req -new -key "$WORK/ca-uri-nc-key.pem" -subj "/CN=opendb-fixture-ca-uri-nc" -out "$WORK/ca-uri-nc.csr"
openssl x509 -req -in "$WORK/ca-uri-nc.csr" -signkey "$WORK/ca-uri-nc-key.pem" \
  -not_before 20260101000000Z -not_after 20460101000000Z -set_serial 0x07 \
  -extfile <(printf 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\nnameConstraints=critical,permitted;URI:prod-cluster\nsubjectKeyIdentifier=hash\n') \
  -out "$OUT/ca-uri-name-constraint.pem"

# 8. Leaf node-1 (direct root, canonical URI, exact 90 days)
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/node-1-ec.pem"
openssl pkcs8 -topk8 -nocrypt -in "$WORK/node-1-ec.pem" -out "$OUT/node-1-key.pem"
openssl req -new -key "$OUT/node-1-key.pem" -subj "/CN=node-1" -out "$WORK/node-1.csr"
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x10 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/1\n') \
  -out "$OUT/node-1.pem"

# 9. Leaf node-2 (direct root, canonical URI + ignored DNS/IP SANs + CN)
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/node-2-ec.pem"
openssl pkcs8 -topk8 -nocrypt -in "$WORK/node-2-ec.pem" -out "$OUT/node-2-key.pem"
openssl req -new -key "$OUT/node-2-key.pem" -subj "/CN=ignored-common-name" -out "$WORK/node-2.csr"
openssl x509 -req -in "$WORK/node-2.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x11 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/2,DNS:node-2.internal,IP:127.0.0.1\n') \
  -out "$OUT/node-2.pem"

# 10. Leaf node-1 with pod-name prefix
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/node-1-prefix-ec.pem"
openssl pkcs8 -topk8 -nocrypt -in "$WORK/node-1-prefix-ec.pem" -out "$OUT/node-1-prefix-key.pem"
openssl req -new -key "$OUT/node-1-prefix-key.pem" -subj "/CN=opendb-1" -out "$WORK/node-1-prefix.csr"
openssl x509 -req -in "$WORK/node-1-prefix.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x12 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/opendb-1\n') \
  -out "$OUT/node-1-prefix.pem"

# 11. Leaf node-1 signed by intermediate-no-eku
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/node-1-int-ec.pem"
openssl pkcs8 -topk8 -nocrypt -in "$WORK/node-1-int-ec.pem" -out "$OUT/node-1-via-int-no-eku-key.pem"
openssl req -new -key "$OUT/node-1-via-int-no-eku-key.pem" -subj "/CN=node-1-int" -out "$WORK/node-1-int.csr"
openssl x509 -req -in "$WORK/node-1-int.csr" -CA "$OUT/intermediate-no-eku.pem" -CAkey "$WORK/int-no-eku-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x13 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/1\n') \
  -out "$OUT/node-1-via-int-no-eku.pem"

# 12. Leaf node-1 signed by intermediate-server-only (reuses node-1.csr)
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/intermediate-server-only.pem" -CAkey "$WORK/int-srv-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x14 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/1\n') \
  -out "$OUT/node-1-via-int-server-only.pem"

# 13. Leaf node-1 signed by ca-uri-name-constraint (reuses node-1.csr)
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/ca-uri-name-constraint.pem" -CAkey "$WORK/ca-uri-nc-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x15 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/1\n') \
  -out "$OUT/node-1-via-uri-nc-ca.pem"

# 14. Leaf with serverAuth EKU only
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x16 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=URI:opendb://prod-cluster/node/1\n') \
  -out "$OUT/leaf-server-only-eku.pem"

# 15. Leaf with clientAuth EKU only
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x17 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/1\n') \
  -out "$OUT/leaf-client-only-eku.pem"

# 16. Leaf with no EKU
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x18 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nsubjectAltName=URI:opendb://prod-cluster/node/1\n') \
  -out "$OUT/leaf-no-eku.pem"

# 17. Leaf without digitalSignature keyUsage
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x19 \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/1\n') \
  -out "$OUT/leaf-no-digital-signature.pem"

# 18. Leaf over 90 days (90 days + 1 second = 7,776,001 s)
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000001Z -set_serial 0x1a \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/1\n') \
  -out "$OUT/leaf-over-90d.pem"

# 19. Leaf for another cluster
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/wrong-cluster-ec.pem"
openssl pkcs8 -topk8 -nocrypt -in "$WORK/wrong-cluster-ec.pem" -out "$OUT/leaf-wrong-cluster-key.pem"
openssl req -new -key "$OUT/leaf-wrong-cluster-key.pem" -subj "/CN=other-cluster-node-1" -out "$WORK/wrong-cluster.csr"
openssl x509 -req -in "$WORK/wrong-cluster.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x1b \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://other-cluster/node/1\n') \
  -out "$OUT/leaf-wrong-cluster.pem"

# 20. Leaf with duplicate opendb URI SANs
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x1c \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/1,URI:opendb://prod-cluster/node/2\n') \
  -out "$OUT/leaf-duplicate-san.pem"

# 21. Leaf with a valid identity plus a malformed second opendb identity
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x1d \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:opendb://prod-cluster/node/1,URI:opendb://prod-cluster/node/01\n') \
  -out "$OUT/leaf-malformed-second-san.pem"

# 22. Leaf with no SAN extension
openssl x509 -req -in "$WORK/node-1.csr" -CA "$OUT/root-ca.pem" -CAkey "$WORK/root-ca-key.pem" \
  -not_before 20260101000000Z -not_after 20260401000000Z -set_serial 0x1e \
  -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\n') \
  -out "$OUT/leaf-no-san.pem"
```
