# Feat: ODB-RAFT-11a parser admission, peer TLS identity, profile and verifiers

## Objective
Build lot 11a of `docs/specs/2026-12-19-raft-peer-mtls-design.md` (ODB-RAFT-11, r5): admit `x509-parser` with its full dependency tree and licenses recorded, wire the locked rustls/webpki/ring dependencies into `opendb-consensus`, implement the canonical peer identity grammar (§6.2), strict certificate profile and `authorize_peer()` (§6.3), custom TLS 1.3-only verifiers and stream records (§6.4, §8.1, T-10), committed long-lived fixtures with recorded `openssl` commands, and full unit and loopback mutual TLS 1.3 handshake tests. No network wiring of peer channels (that is 11b onwards).

## Scope / Guardrails
- Scope limited to ODB-RAFT-11a per `docs/specs/2026-12-19-raft-peer-mtls-design.md` §3, §6, §6.3, §8.1, §14 ("11a — Parser admission, identity and profile") and §17.
- Make-only workflow; branch work in worktree `tmp/raft11a` on `feat/raft-peer-tls-identity`.
- Commits via `export DOCKER_CONTEXT=kiri; make commit MSG="..."`; selective `git add`; no AI/agent attribution (hook + CI).
- Zero Python. Clean-room (never read pgrust). Never read `.env` files or touch the real kube context. All new text in English.
- Do not rebase, do not push.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-consensus/src/peer_tls.rs`
  - `crates/opendb-consensus/src/fixtures/peer_tls/**`
  - `.h2a/RAFT11A-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `Cargo.toml`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `docs/specs/2026-12-19-raft-peer-mtls-design.md`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-consensus/Cargo.toml`
  - `Cargo.lock`
  - `admission/sbom/cargo.cdx.json`
  - `admission/verdicts.json`
  - `admission/REPORT.md`
- **Exception process**:
  - Declare exception ID `BR11a-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- **Exceptions declared**:
  - `BR11a-EX1` — `crates/opendb-consensus/Cargo.toml` and `Cargo.lock`: add dependency edges from `opendb-consensus` to already-locked TLS crates `tokio-rustls` (`0.26.4`, `default-features = false`, `features = ["ring"]`), `rustls-pki-types` (`1.14.1`, `default-features = false`, `features = ["std"]`), and `rustls-webpki` (`0.103.17`, `default-features = false`, `features = ["ring", "std"]`) (`ring 0.17.14` is pulled transitively through the `ring` features rather than declared as an unused direct edge). Reason: spec §8.1 mandates that `peer_tls.rs` lives in `opendb-consensus` and uses rustls 0.23 with the explicit `ring` provider and TLS 1.3 only, reusing the exact crates already locked in `Cargo.lock`. Impact: adds edges only in `crates/opendb-consensus/Cargo.toml` and `Cargo.lock` to already-locked permissive crates (`MIT OR Apache-2.0`, `ISC`); no version bumps. Rollback: remove the three dependency lines from `crates/opendb-consensus/Cargo.toml` and restore `Cargo.lock`.
  - `BR11a-EX2` — `crates/opendb-consensus/Cargo.toml` and `Cargo.lock`: add the owner-admitted `x509-parser` crate (`default-features = false`) for strict X.509 certificate decoding (§6.3 D-17, §17 owner decision 2026-12-19). Reason: `rustls-webpki` filters unparseable URI SANs, does not enforce dual EKU on the leaf only, does not validate anchor CA constraints/validity, and hides `notAfter`; `x509-parser` provides strict DER parsing of every field required by §6.3 under MIT/Apache-2.0 permissive licensing. Impact: adds `x509-parser` and its MIT/Apache-2.0/permissive transitive tree to `crates/opendb-consensus/Cargo.toml` and `Cargo.lock`, with full tree and license table recorded in the first commit. Rollback: remove `x509-parser` from `crates/opendb-consensus/Cargo.toml` and restore `Cargo.lock`.
  - `BR11a-EX3` — `admission/sbom/cargo.cdx.json`, `admission/verdicts.json`, and `admission/REPORT.md`: regenerate the Cargo SBOM (`make sbom`) and admission verdicts/report (`make admission-verdicts`) so `make check-admission` passes after modifying `crates/opendb-consensus/Cargo.toml` and `Cargo.lock`. Reason: `tools/admission/check.ts` verifies byte-for-byte equality of `admission/sbom/cargo.cdx.json`, `admission/verdicts.json`, and `admission/REPORT.md` against `cargo metadata` and the manifests. Impact: additive entries for the new edges and `x509-parser` dependency tree in the admission register, all passing the MIT-compatible allowlist. Rollback: revert the three admission files together with `BR11a-EX1`/`BR11a-EX2`.

## Dependency & License Admission Record (`x509-parser 0.18.1`, resolves UNVERIFIED-7)

### Direct edges added to `crates/opendb-consensus/Cargo.toml`
| Crate | Version | License | Status |
|---|---|---|---|
| `rustls-pki-types` | `1.14.1` | `MIT OR Apache-2.0` | already locked |
| `rustls-webpki` | `0.103.17` | `ISC` | already locked |
| `tokio-rustls` | `0.26.4` | `MIT OR Apache-2.0` | already locked |
| `x509-parser` | `0.18.1` | `MIT OR Apache-2.0` | NEW (owner-admitted) |

### Full `x509-parser 0.18.1` dependency closure (32 crates: 20 new, 12 already locked)
| Crate | Version | License | Scope | Status |
|---|---|---|---|---|
| `asn1-rs` | `0.7.2` | `MIT OR Apache-2.0` | `release` | NEW |
| `asn1-rs-derive` | `0.6.0` | `MIT OR Apache-2.0` | `release` | NEW |
| `asn1-rs-impl` | `0.2.0` | `MIT/Apache-2.0` | `release` | NEW |
| `autocfg` | `1.5.0` | `Apache-2.0 OR MIT` | `release` | already locked |
| `data-encoding` | `2.11.1` | `MIT` | `release` | NEW |
| `der-parser` | `10.0.0` | `MIT OR Apache-2.0` | `release` | NEW |
| `deranged` | `0.5.9` | `MIT OR Apache-2.0` | `release` | NEW |
| `displaydoc` | `0.2.7` | `MIT OR Apache-2.0` | `release` | NEW |
| `lazy_static` | `1.5.0` | `MIT OR Apache-2.0` | `release` | already locked |
| `memchr` | `2.8.0` | `Unlicense OR MIT` | `release` | already locked |
| `minimal-lexical` | `0.2.1` | `MIT/Apache-2.0` | `release` | NEW |
| `nom` | `7.1.3` | `MIT` | `release` | NEW |
| `num-bigint` | `0.4.8` | `MIT OR Apache-2.0` | `release` | NEW |
| `num-conv` | `0.2.2` | `MIT OR Apache-2.0` | `release` | NEW |
| `num-integer` | `0.1.47` | `MIT OR Apache-2.0` | `release` | NEW |
| `num-traits` | `0.2.19` | `MIT OR Apache-2.0` | `release` | already locked |
| `oid-registry` | `0.8.1` | `MIT OR Apache-2.0` | `release` | NEW |
| `powerfmt` | `0.2.1` | `MIT OR Apache-2.0` | `release` | NEW |
| `proc-macro2` | `1.0.106` | `MIT OR Apache-2.0` | `release` | already locked |
| `quote` | `1.0.45` | `MIT OR Apache-2.0` | `release` | already locked |
| `rusticata-macros` | `4.1.0` | `MIT/Apache-2.0` | `release` | NEW |
| `serde_core` | `1.0.229` | `MIT OR Apache-2.0` | `release` | already locked |
| `syn` | `2.0.117` | `MIT OR Apache-2.0` | `release` | already locked |
| `syn` | `3.0.10` | `MIT OR Apache-2.0` | `release` | already locked |
| `synstructure` | `0.13.2` | `MIT` | `release` | NEW |
| `thiserror` | `2.0.21` | `MIT OR Apache-2.0` | `release` | already locked |
| `thiserror-impl` | `2.0.21` | `MIT OR Apache-2.0` | `release` | already locked |
| `time` | `0.3.55` | `MIT OR Apache-2.0` | `release` | NEW |
| `time-core` | `0.1.9` | `MIT OR Apache-2.0` | `release` | NEW |
| `time-macros` | `0.2.32` | `MIT OR Apache-2.0` | `release` | NEW |
| `unicode-ident` | `1.0.24` | `(MIT OR Apache-2.0) AND Unicode-3.0` | `release` | already locked |
| `x509-parser` | `0.18.1` | `MIT OR Apache-2.0` | `release` | NEW |

### Spec §6.3 field coverage verified in `x509-parser 0.18.1`
- Leaf EKU (`serverAuth` and `clientAuth`): `X509Certificate::extended_key_usage()` -> `ExtendedKeyUsage { server_auth, client_auth, .. }` (fails on duplicate or malformed extension).
- Strict SAN decoding: `X509Certificate::subject_alternative_name()` -> `SubjectAlternativeName.general_names` (`GeneralName::URI(&str)`, `GeneralName::Invalid(Tag, &[u8])`; caller explicitly rejects `Invalid` and non-ASCII bytes because `x509-parser`'s `ia5str` allows UTF-8).
- Leaf `keyUsage` (`digitalSignature`) and anchor `keyUsage` (`keyCertSign`): `X509Certificate::key_usage()` -> `KeyUsage::digital_signature()`, `KeyUsage::key_cert_sign()` (fails on duplicate or malformed extension).
- Anchor `basicConstraints` (`cA == true`): `X509Certificate::basic_constraints()` -> `BasicConstraints { ca, .. }` (required present and `ca == true`).
- Leaf validity period (<= 90 days), anchor validity at `now`, and intermediate `notAfter`: `X509Certificate::validity()` -> `Validity { not_before: ASN1Time, not_after: ASN1Time }` (`timestamp()`).
- Trailing DER bytes rejected via `X509Certificate::from_der()` remainder check.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11a` (`feat/raft-peer-tls-identity`) and hooks.
  - [x] Declare `BRANCH.md` scope boundaries and `BR11a-EX1`..`BR11a-EX3`.
- [x] **Lot 1 — Parser admission & dependency edges (first commit)**
  - [x] Add `x509-parser` and the locked TLS edges (`tokio-rustls`, `rustls-pki-types`, `rustls-webpki`) to `crates/opendb-consensus/Cargo.toml`.
  - [x] Lock `Cargo.lock`, regenerate `admission/sbom/cargo.cdx.json`, `admission/verdicts.json`, and `admission/REPORT.md`.
  - [x] Verify full `x509-parser` dependency tree, licenses, and §6.3 field coverage; pass `make check-admission` and record the dependency/license table in the first commit.
- [x] **Lot 2 — Committed certificate fixtures**
  - [x] Generate long-lived fixture certificates covering direct root, intermediate without EKU, role-restricted intermediate, URI name-constraint CA, leaf EKU variants, >90-day leaf, wrong-cluster, wrong-node, prefix identity, and mismatched key.
  - [x] Commit fixtures under `crates/opendb-consensus/src/fixtures/peer_tls/` with exact `openssl` commands in `README.md` (no script, no Python).
- [x] **Lot 3 — Identity, profile, verifiers and TLS 1.3 config builders**
  - [x] Implement canonical identity parser (`opendb://<cluster>/node/<n>` and exact configured prefix) and all refusal classes in `crates/opendb-consensus/src/peer_tls.rs`.
  - [x] Implement strict §6.3 certificate profile (dual leaf EKU, keyUsage digitalSignature, <=90-day lifetime, strict SAN, anchor cA+keyCertSign+validity at `now`, intermediate `notAfter`, positive `keys_match()` treating unknown as refusal, local material check in both roles).
  - [x] Implement custom `ServerCertVerifier` (no hostname verification, SNI disabled), mutual client verifier, TLS 1.3-only `ring` provider builders with explicit ALPN (`opendb-peer/1`, `opendb-forward/1`), resumption/tickets/early-data disabled, `authorize_peer()`, and T-10 stream records.
- [x] **Lot 4 — Unit and loopback mutual TLS 1.3 handshake tests**
  - [x] Unit tests for identity canonical forms and every refusal case, chain cases, leaf EKU and 90-day refusal, `keys_match()` (including unknown -> refusal), local material dual-role validation, malformed DER fuzz/negative inputs (never panics).
  - [x] Loopback mutual TLS 1.3 handshake tests: happy path with ALPN asserted on both ends; refusals for missing/wrong ALPN, TLS 1.2 only, no client certificate, forged `CertificateVerify` (both directions); rejecting side dispatches nothing; resumption, tickets, and early data disabled.
- [x] **Lot 5 — Final validation & report**
  - [x] Run locked gates sequentially: `make lint`, `make test`, `make check`, `make sbom`, `make check-admission`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [x] Write `.h2a/RAFT11A-REPORT.md` (copy to `/home/antoinefa/src/sentbase/tmp/packets/RAFT11A-REPORT.md` blocked by sandbox read-only filesystem outside worktree; noted in report).
  - [x] Run `make clean-target`.
- [ ] **Lot 6 — Review r1 fixes (Sonnet cross-family review)**
  - [x] Remove unused direct `ring` edge from `crates/opendb-consensus/Cargo.toml` and refresh `Cargo.lock` + `admission/sbom/cargo.cdx.json`.
  - [ ] Add P1-1 loopback handshake tests exercising `PeerServerCertVerifier::verify_server_cert`, server `WebPkiClientVerifier`, expired leaves on both sides (`AFTER_LEAF_WINDOW_SECS`), and identity mismatch (dialed node N vs presented node M); verify each fails when its verifier is temporarily stubbed to `Ok`.
  - [ ] Wire loopback dispatch counters to the real post-handshake dispatch harness with a positive control; add positive control for URI name-constraint refusal; document non-`opendb` malformed URI SAN refusal against spec §6.2/§6.3 with tests; clarify fixture recipe non-byte-identical regeneration in `README.md` and wall-clock comment on `build_*_config`.
  - [ ] Re-run all locked gates sequentially, append "Review r1 fixes" to `.h2a/RAFT11A-REPORT.md`, copy to packets, and run `make clean-target`.
