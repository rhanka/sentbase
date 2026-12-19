//! Authenticated, encrypted peer transport primitives (ODB-RAFT-11a).
//!
//! This module implements the canonical node identity grammar (§6.2), strict X.509
//! leaf/anchor/intermediate profile validation (§6.3), custom TLS 1.3-only verifiers
//! and config builders using the explicit `ring` provider (§6.4, §8.1), and immutable
//! stream authorization records (Rule T-10).
//!
//! Validation functions accept the evaluation time (`UnixTime`) as an explicit
//! parameter so negative and boundary cases are tested deterministically against
//! committed fixtures.

use std::fmt;
use std::sync::Arc;

use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use tokio_rustls::rustls;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::WebPkiSupportedAlgorithms;
use tokio_rustls::rustls::server::{NoServerSessionStorage, ProducesTickets, WebPkiClientVerifier};
use tokio_rustls::rustls::sign::{CertifiedKey, SigningKey, SingleCertAndKey};
use tokio_rustls::rustls::time_provider::{DefaultTimeProvider, TimeProvider};
use tokio_rustls::rustls::{
    ClientConfig, CommonState, DigitallySignedStruct, ProtocolVersion, RootCertStore, ServerConfig,
    SignatureScheme,
};
use x509_parser::extensions::GeneralName;
use x509_parser::prelude::{FromDer, X509Certificate};

/// Maximum permitted leaf certificate validity period: 90 days (owner decision, §6.3, §12.1).
pub const MAX_LEAF_LIFETIME_SECS: u64 = 90 * 24 * 60 * 60;

/// Maximum number of trust anchors allowed in a peer CA bundle (§6.1).
pub const MAX_TRUST_ANCHORS: usize = 16;

/// ALPN protocol identifier for Raft peer RPCs, snapshots and probes (§8.1).
pub const ALPN_PEER_V1: &[u8] = b"opendb-peer/1";

/// ALPN protocol identifier for follower write forwarding (§8.1).
pub const ALPN_FORWARD_V1: &[u8] = b"opendb-forward/1";

/// Logical peer transport channel bound to an explicit ALPN token (§8.1, T-10).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PeerChannel {
    /// Raft peer RPC, binary snapshot transfer, SnapshotCapability, PeerHello.
    Peer,
    /// Follower write forwarding channel.
    Forward,
}

impl PeerChannel {
    /// Returns the wire ALPN protocol identifier required for this channel.
    pub const fn alpn(self) -> &'static [u8] {
        match self {
            Self::Peer => ALPN_PEER_V1,
            Self::Forward => ALPN_FORWARD_V1,
        }
    }
}

/// Role in which a certificate chain is verified against trust anchors.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PeerCertRole {
    /// Server authentication role (`id-kp-serverAuth`).
    Server,
    /// Client authentication role (`id-kp-clientAuth`).
    Client,
}

/// Canonical peer identity derived from a verified leaf certificate (§6.2 D-2).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PeerIdentity {
    /// Cluster name (`OPENDB_CLUSTER_NAME`), validated as a lowercase DNS-1123 subdomain.
    pub cluster: String,
    /// Numeric Raft node ID (`u64`).
    pub node_id: u64,
}

impl fmt::Display for PeerIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "opendb://{}/node/{}", self.cluster, self.node_id)
    }
}

/// Expected peer identity policy evaluated by `authorize_peer()` (§6.2, T-3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerAuthExpectation {
    /// Local cluster name; peer leaf must match byte-for-byte.
    pub cluster: String,
    /// Expected numeric node ID on client connections (`Some(target)`), or `None` on
    /// server connections (where any node of the same cluster is authenticated and its ID
    /// is subsequently bound by Rule T-4).
    pub expected_node_id: Option<u64>,
    /// Optional exact configured pod-name prefix (`OPENDB_PEER_TLS_NODE_NAME_PREFIX`).
    pub allowed_prefix: Option<String>,
}

impl PeerAuthExpectation {
    /// Server-side expectation: peer must belong to `cluster`.
    pub fn same_cluster(
        cluster: impl Into<String>,
        allowed_prefix: Option<String>,
    ) -> Result<Self, PeerTlsError> {
        let cluster = cluster.into();
        if !is_valid_dns1123_subdomain(&cluster) {
            return Err(PeerTlsError::InvalidClusterName);
        }
        if let Some(prefix) = allowed_prefix.as_deref()
            && !is_valid_dns1123_label(prefix)
        {
            return Err(PeerTlsError::InvalidNodeNamePrefix);
        }
        Ok(Self {
            cluster,
            expected_node_id: None,
            allowed_prefix,
        })
    }

    /// Client-side / local expectation: peer must be `node_id` in `cluster`.
    pub fn exact_node(
        cluster: impl Into<String>,
        node_id: u64,
        allowed_prefix: Option<String>,
    ) -> Result<Self, PeerTlsError> {
        let mut exp = Self::same_cluster(cluster, allowed_prefix)?;
        exp.expected_node_id = Some(node_id);
        Ok(exp)
    }
}

/// Immutable authorization record attached to an authenticated TLS stream (Rule T-10).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsStreamAuth {
    /// Verified peer identity `(cluster, node_id)`.
    pub peer: PeerIdentity,
    /// Channel whose ALPN was negotiated and asserted.
    pub channel: PeerChannel,
    /// Local TLS material generation active when the stream was authorized.
    pub material_generation: u64,
    /// Earliest `notAfter` across the verified remote chain (leaf + intermediates)
    /// and local leaf, in Unix timestamp seconds (§12.1).
    pub earliest_not_after_unix_secs: i64,
}

/// Immutable per-stream transport authorization record carried through wrappers (Rule T-10).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamAuth {
    /// Unauthenticated plaintext stream.
    Plaintext,
    /// Mutually authenticated TLS 1.3 stream authorized under T-1 and T-3.
    Tls(TlsStreamAuth),
}

/// Validity bounds extracted from a validated trust anchor (§6.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValidatedAnchor {
    pub not_before_unix_secs: i64,
    pub not_after_unix_secs: i64,
}

/// Identity and validity bounds extracted from a validated leaf certificate (§6.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedLeaf {
    pub identity: PeerIdentity,
    pub not_before_unix_secs: i64,
    pub not_after_unix_secs: i64,
}

/// Result of `authorize_peer()` over a presented certificate chain (§6.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthorizedPeer {
    pub identity: PeerIdentity,
    pub leaf_not_before_unix_secs: i64,
    pub leaf_not_after_unix_secs: i64,
    /// Earliest `notAfter` across the leaf and all presented intermediates.
    pub earliest_not_after_unix_secs: i64,
}

/// Validated local TLS material ready to build TLS 1.3 client and server configs.
#[derive(Clone, Debug)]
pub struct ValidatedLocalMaterial {
    pub identity: PeerIdentity,
    pub leaf_not_before_unix_secs: i64,
    pub leaf_not_after_unix_secs: i64,
    pub earliest_not_after_unix_secs: i64,
    pub roots: Arc<RootCertStore>,
    pub certified_key: Arc<CertifiedKey>,
}

/// Fixed refusal classes for peer TLS identity, profile, verifier, and handshake checks.
///
/// Messages never include peer-supplied text (§13).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PeerTlsError {
    InvalidClusterName,
    InvalidNodeNamePrefix,
    InvalidIdentityUri,
    PrefixNotConfigured,
    WrongNodeNamePrefix,
    InvalidNodeId,
    MissingIdentity,
    DuplicateIdentity,
    MalformedSan,
    MalformedCertificate,
    MalformedExtension,
    LeafIsCa,
    MissingExtendedKeyUsage,
    MissingRequiredExtendedKeyUsage,
    MissingDigitalSignatureKeyUsage,
    InvalidValidityPeriod,
    LeafLifetimeExceedsLimit,
    LeafNotYetValid,
    LeafExpired,
    EmptyTrustBundle,
    TooManyTrustAnchors,
    InvalidTrustAnchor,
    AnchorNotYetValid,
    AnchorExpired,
    EmptyCertificateChain,
    InvalidPrivateKey,
    KeyMismatch,
    KeyMatchUnknown,
    ChainVerificationFailed,
    NoPeerCertificate,
    ClusterMismatch,
    NodeIdMismatch,
    UnsupportedProtocolVersion,
    MissingAlpn,
    AlpnMismatch,
    InvalidTime,
    TlsConfigError,
}

impl fmt::Display for PeerTlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let msg = match self {
            Self::InvalidClusterName => "cluster name is not a valid lowercase DNS-1123 subdomain",
            Self::InvalidNodeNamePrefix => {
                "node name prefix is not a valid lowercase DNS-1123 label"
            }
            Self::InvalidIdentityUri => "peer identity URI is malformed or non-canonical",
            Self::PrefixNotConfigured => "prefixed peer identity used without configured prefix",
            Self::WrongNodeNamePrefix => "peer identity prefix does not match configured prefix",
            Self::InvalidNodeId => "peer identity node ID is not a canonical u64 decimal",
            Self::MissingIdentity => "leaf certificate carries no opendb URI SAN identity",
            Self::DuplicateIdentity => "leaf certificate carries multiple opendb URI SANs",
            Self::MalformedSan => "leaf certificate SAN extension contains an unparseable entry",
            Self::MalformedCertificate => "certificate DER failed strict X.509 decoding",
            Self::MalformedExtension => "certificate contains a duplicate or malformed extension",
            Self::LeafIsCa => "leaf certificate must not set basicConstraints cA=true",
            Self::MissingExtendedKeyUsage => "leaf certificate is missing extendedKeyUsage",
            Self::MissingRequiredExtendedKeyUsage => {
                "leaf certificate extendedKeyUsage must list both serverAuth and clientAuth"
            }
            Self::MissingDigitalSignatureKeyUsage => {
                "leaf certificate keyUsage must allow digitalSignature"
            }
            Self::InvalidValidityPeriod => "certificate notAfter precedes notBefore",
            Self::LeafLifetimeExceedsLimit => {
                "leaf certificate validity period exceeds the 90-day maximum"
            }
            Self::LeafNotYetValid => "leaf certificate is not yet valid at evaluation time",
            Self::LeafExpired => "leaf certificate is expired at evaluation time",
            Self::EmptyTrustBundle => "trust anchor bundle is empty",
            Self::TooManyTrustAnchors => "trust anchor bundle exceeds 16 certificates",
            Self::InvalidTrustAnchor => "trust anchor must set cA=true and keyCertSign",
            Self::AnchorNotYetValid => "trust anchor is not yet valid at evaluation time",
            Self::AnchorExpired => "trust anchor is expired at evaluation time",
            Self::EmptyCertificateChain => "local certificate chain is empty",
            Self::InvalidPrivateKey => "private key could not be loaded by the ring provider",
            Self::KeyMismatch => "private key does not match the leaf certificate public key",
            Self::KeyMatchUnknown => {
                "private key consistency with leaf certificate could not be proven"
            }
            Self::ChainVerificationFailed => {
                "certificate chain failed webpki verification against trust anchors"
            }
            Self::NoPeerCertificate => "peer presented no certificate",
            Self::ClusterMismatch => "peer certificate cluster name does not match local cluster",
            Self::NodeIdMismatch => "peer certificate node ID does not match expected target",
            Self::UnsupportedProtocolVersion => "negotiated TLS version is not TLS 1.3",
            Self::MissingAlpn => "TLS handshake negotiated no ALPN protocol",
            Self::AlpnMismatch => "TLS handshake negotiated an unexpected ALPN protocol",
            Self::InvalidTime => "evaluation timestamp is out of supported range",
            Self::TlsConfigError => "failed to construct rustls configuration",
        };
        f.write_str(msg)
    }
}

impl std::error::Error for PeerTlsError {}

/// Returns `true` if `label` is a valid lowercase RFC 1123 DNS label (1..=63 bytes,
/// `[a-z0-9]`, internal `'-'` allowed, must start and end with `[a-z0-9]`).
pub fn is_valid_dns1123_label(label: &str) -> bool {
    let bytes = label.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 {
        return false;
    }
    let is_alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    if !is_alnum(bytes[0]) || !is_alnum(bytes[bytes.len() - 1]) {
        return false;
    }
    bytes.iter().all(|&b| is_alnum(b) || b == b'-')
}

/// Returns `true` if `name` is a valid lowercase RFC 1123 DNS subdomain (1..=253 bytes,
/// dot-separated lowercase DNS-1123 labels).
pub fn is_valid_dns1123_subdomain(name: &str) -> bool {
    if name.is_empty() || name.len() > 253 {
        return false;
    }
    name.split('.').all(is_valid_dns1123_label)
}

/// Returns `true` if `scheme` satisfies RFC 3986 `scheme = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )`.
fn is_valid_uri_scheme(scheme: &str) -> bool {
    let bytes = scheme.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_alphabetic() {
        return false;
    }
    bytes
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
}

/// Parses a canonical decimal `u64`: non-empty ASCII digits, no sign, no leading zero
/// (except `"0"` itself), no overflow.
fn parse_canonical_u64(segment: &str) -> Result<u64, PeerTlsError> {
    let bytes = segment.as_bytes();
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return Err(PeerTlsError::InvalidNodeId);
    }
    if bytes.len() > 1 && bytes[0] == b'0' {
        return Err(PeerTlsError::InvalidNodeId);
    }
    segment
        .parse::<u64>()
        .map_err(|_| PeerTlsError::InvalidNodeId)
}

/// Parses a canonical peer identity URI (§6.2 D-2).
///
/// Accepted forms:
/// - `opendb://<cluster-name>/node/<decimal>`
/// - `opendb://<cluster-name>/node/<prefix>-<decimal>` (only when `allowed_prefix == Some(prefix)`)
pub fn parse_peer_identity_uri(
    uri: &str,
    allowed_prefix: Option<&str>,
) -> Result<PeerIdentity, PeerTlsError> {
    if let Some(prefix) = allowed_prefix
        && !is_valid_dns1123_label(prefix)
    {
        return Err(PeerTlsError::InvalidNodeNamePrefix);
    }
    if !uri.is_ascii()
        || uri
            .bytes()
            .any(|b| b.is_ascii_control() || matches!(b, b'%' | b'?' | b'#' | b'@' | b' '))
    {
        return Err(PeerTlsError::InvalidIdentityUri);
    }
    let Some(without_scheme) = uri.strip_prefix("opendb://") else {
        return Err(PeerTlsError::InvalidIdentityUri);
    };
    let Some((cluster, path)) = without_scheme.split_once('/') else {
        return Err(PeerTlsError::InvalidIdentityUri);
    };
    if !is_valid_dns1123_subdomain(cluster) {
        return Err(PeerTlsError::InvalidIdentityUri);
    }
    let Some(node_segment) = path.strip_prefix("node/") else {
        return Err(PeerTlsError::InvalidIdentityUri);
    };
    if node_segment.is_empty() || node_segment.contains('/') {
        return Err(PeerTlsError::InvalidIdentityUri);
    }

    let node_id = if node_segment.contains('-') {
        let Some(prefix) = allowed_prefix else {
            return Err(PeerTlsError::PrefixNotConfigured);
        };
        let Some(rest) = node_segment
            .strip_prefix(prefix)
            .and_then(|s| s.strip_prefix('-'))
        else {
            return Err(PeerTlsError::WrongNodeNamePrefix);
        };
        parse_canonical_u64(rest)?
    } else {
        parse_canonical_u64(node_segment)?
    };

    Ok(PeerIdentity {
        cluster: cluster.to_owned(),
        node_id,
    })
}

fn unix_time_to_i64(now: UnixTime) -> Result<i64, PeerTlsError> {
    i64::try_from(now.as_secs()).map_err(|_| PeerTlsError::InvalidTime)
}

fn parse_x509_strict(der: &[u8]) -> Result<X509Certificate<'_>, PeerTlsError> {
    let (rem, cert) =
        X509Certificate::from_der(der).map_err(|_| PeerTlsError::MalformedCertificate)?;
    if !rem.is_empty() {
        return Err(PeerTlsError::MalformedCertificate);
    }
    Ok(cert)
}

/// Strictly validates a single trust anchor at `now` (§6.3):
/// `cA == true`, `keyCertSign`, valid at `now`, and accepted by `rustls-webpki`.
pub fn validate_trust_anchor(
    der: &CertificateDer<'_>,
    now: UnixTime,
) -> Result<ValidatedAnchor, PeerTlsError> {
    let now_secs = unix_time_to_i64(now)?;
    let cert = parse_x509_strict(der.as_ref())?;

    let bc = cert
        .basic_constraints()
        .map_err(|_| PeerTlsError::MalformedExtension)?
        .ok_or(PeerTlsError::InvalidTrustAnchor)?;
    if !bc.value.ca {
        return Err(PeerTlsError::InvalidTrustAnchor);
    }

    let ku = cert
        .key_usage()
        .map_err(|_| PeerTlsError::MalformedExtension)?
        .ok_or(PeerTlsError::InvalidTrustAnchor)?;
    if !ku.value.key_cert_sign() {
        return Err(PeerTlsError::InvalidTrustAnchor);
    }

    let not_before = cert.validity().not_before.timestamp();
    let not_after = cert.validity().not_after.timestamp();
    if not_after < not_before {
        return Err(PeerTlsError::InvalidValidityPeriod);
    }
    if now_secs < not_before {
        return Err(PeerTlsError::AnchorNotYetValid);
    }
    if now_secs > not_after {
        return Err(PeerTlsError::AnchorExpired);
    }

    webpki::anchor_from_trusted_cert(der).map_err(|_| PeerTlsError::InvalidTrustAnchor)?;

    Ok(ValidatedAnchor {
        not_before_unix_secs: not_before,
        not_after_unix_secs: not_after,
    })
}

/// Validates 1..=16 trust anchors at `now` and constructs a `RootCertStore` (§6.1, §6.3).
pub fn build_root_cert_store(
    anchors: &[CertificateDer<'_>],
    now: UnixTime,
) -> Result<Arc<RootCertStore>, PeerTlsError> {
    if anchors.is_empty() {
        return Err(PeerTlsError::EmptyTrustBundle);
    }
    if anchors.len() > MAX_TRUST_ANCHORS {
        return Err(PeerTlsError::TooManyTrustAnchors);
    }
    let mut store = RootCertStore::empty();
    for anchor in anchors {
        validate_trust_anchor(anchor, now)?;
        let ta = webpki::anchor_from_trusted_cert(anchor)
            .map_err(|_| PeerTlsError::InvalidTrustAnchor)?
            .to_owned();
        store.roots.push(ta);
    }
    Ok(Arc::new(store))
}

/// Strictly validates a leaf certificate against the §6.2 and §6.3 peer profile at `now`.
pub fn validate_leaf_profile(
    der: &CertificateDer<'_>,
    allowed_prefix: Option<&str>,
    now: UnixTime,
) -> Result<ValidatedLeaf, PeerTlsError> {
    if let Some(prefix) = allowed_prefix
        && !is_valid_dns1123_label(prefix)
    {
        return Err(PeerTlsError::InvalidNodeNamePrefix);
    }
    let now_secs = unix_time_to_i64(now)?;
    let cert = parse_x509_strict(der.as_ref())?;

    if let Some(bc) = cert
        .basic_constraints()
        .map_err(|_| PeerTlsError::MalformedExtension)?
        && bc.value.ca
    {
        return Err(PeerTlsError::LeafIsCa);
    }

    let eku = cert
        .extended_key_usage()
        .map_err(|_| PeerTlsError::MalformedExtension)?
        .ok_or(PeerTlsError::MissingExtendedKeyUsage)?;
    if !(eku.value.server_auth && eku.value.client_auth) {
        return Err(PeerTlsError::MissingRequiredExtendedKeyUsage);
    }

    let ku = cert
        .key_usage()
        .map_err(|_| PeerTlsError::MalformedExtension)?
        .ok_or(PeerTlsError::MissingDigitalSignatureKeyUsage)?;
    if !ku.value.digital_signature() {
        return Err(PeerTlsError::MissingDigitalSignatureKeyUsage);
    }

    let not_before = cert.validity().not_before.timestamp();
    let not_after = cert.validity().not_after.timestamp();
    let lifetime = i128::from(not_after) - i128::from(not_before);
    if lifetime < 0 {
        return Err(PeerTlsError::InvalidValidityPeriod);
    }
    if lifetime > i128::from(MAX_LEAF_LIFETIME_SECS) {
        return Err(PeerTlsError::LeafLifetimeExceedsLimit);
    }
    if now_secs < not_before {
        return Err(PeerTlsError::LeafNotYetValid);
    }
    if now_secs > not_after {
        return Err(PeerTlsError::LeafExpired);
    }

    let san = cert
        .subject_alternative_name()
        .map_err(|_| PeerTlsError::MalformedExtension)?
        .ok_or(PeerTlsError::MissingIdentity)?;

    let mut identity: Option<PeerIdentity> = None;
    for name in &san.value.general_names {
        match name {
            GeneralName::Invalid(_, _) => {
                return Err(PeerTlsError::MalformedSan);
            }
            GeneralName::URI(raw) => {
                if !raw.is_ascii() || raw.bytes().any(|b| b.is_ascii_control()) {
                    return Err(PeerTlsError::InvalidIdentityUri);
                }
                let Some((scheme, _)) = raw.split_once(':') else {
                    return Err(PeerTlsError::InvalidIdentityUri);
                };
                if !is_valid_uri_scheme(scheme) {
                    return Err(PeerTlsError::InvalidIdentityUri);
                }
                if scheme.eq_ignore_ascii_case("opendb") {
                    let parsed = parse_peer_identity_uri(raw, allowed_prefix)?;
                    if identity.is_some() {
                        return Err(PeerTlsError::DuplicateIdentity);
                    }
                    identity = Some(parsed);
                }
            }
            // Other SAN types (DNS, IP, RFC822, DirectoryName, etc.) and CN are ignored (§6.2).
            _ => {}
        }
    }

    let identity = identity.ok_or(PeerTlsError::MissingIdentity)?;

    Ok(ValidatedLeaf {
        identity,
        not_before_unix_secs: not_before,
        not_after_unix_secs: not_after,
    })
}

/// Strictly decodes an intermediate certificate for its `notAfter` timestamp only (§6.3).
pub fn parse_intermediate_not_after(der: &CertificateDer<'_>) -> Result<i64, PeerTlsError> {
    let cert = parse_x509_strict(der.as_ref())?;
    let not_before = cert.validity().not_before.timestamp();
    let not_after = cert.validity().not_after.timestamp();
    if not_after < not_before {
        return Err(PeerTlsError::InvalidValidityPeriod);
    }
    Ok(not_after)
}

/// Positive private-key consistency check via `CertifiedKey::keys_match()` (§6.3).
///
/// Treats `InconsistentKeys::Unknown` as a hard refusal (lot 11a requirement).
pub fn verify_keys_match(certified_key: &CertifiedKey) -> Result<(), PeerTlsError> {
    match certified_key.keys_match() {
        Ok(()) => Ok(()),
        Err(rustls::Error::InconsistentKeys(rustls::InconsistentKeys::KeyMismatch)) => {
            Err(PeerTlsError::KeyMismatch)
        }
        Err(rustls::Error::InconsistentKeys(rustls::InconsistentKeys::Unknown)) => {
            Err(PeerTlsError::KeyMatchUnknown)
        }
        Err(_) => Err(PeerTlsError::KeyMismatch),
    }
}

/// Verifies a presented certificate chain against validated trust anchors in one role
/// (`Server` or `Client`) using `rustls-webpki` and the `ring` signature algorithms at `now`.
pub fn verify_chain_for_role(
    cert_chain: &[CertificateDer<'_>],
    anchors: &[CertificateDer<'_>],
    role: PeerCertRole,
    now: UnixTime,
) -> Result<(), PeerTlsError> {
    if cert_chain.is_empty() {
        return Err(PeerTlsError::EmptyCertificateChain);
    }
    let roots = build_root_cert_store(anchors, now)?;
    let end_entity = webpki::EndEntityCert::try_from(&cert_chain[0])
        .map_err(|_| PeerTlsError::MalformedCertificate)?;
    let supported_algs = rustls::crypto::ring::default_provider().signature_verification_algorithms;
    let usage = match role {
        PeerCertRole::Server => webpki::KeyUsage::server_auth(),
        PeerCertRole::Client => webpki::KeyUsage::client_auth(),
    };
    end_entity
        .verify_for_usage(
            supported_algs.all,
            &roots.roots,
            &cert_chain[1..],
            now,
            usage,
            None,
            None,
        )
        .map_err(|_| PeerTlsError::ChainVerificationFailed)?;
    Ok(())
}

/// Post-handshake peer authorization (§6.2, §6.3, T-3).
///
/// Runs on both sides after webpki chain verification: enforces the strict leaf profile,
/// same-cluster check, optional exact node ID check, and intermediate `notAfter` extraction.
pub fn authorize_peer(
    presented_chain: &[CertificateDer<'_>],
    expectation: &PeerAuthExpectation,
    now: UnixTime,
) -> Result<AuthorizedPeer, PeerTlsError> {
    if !is_valid_dns1123_subdomain(&expectation.cluster) {
        return Err(PeerTlsError::InvalidClusterName);
    }
    if let Some(prefix) = expectation.allowed_prefix.as_deref()
        && !is_valid_dns1123_label(prefix)
    {
        return Err(PeerTlsError::InvalidNodeNamePrefix);
    }
    let [leaf_der, intermediates @ ..] = presented_chain else {
        return Err(PeerTlsError::NoPeerCertificate);
    };

    let leaf = validate_leaf_profile(leaf_der, expectation.allowed_prefix.as_deref(), now)?;
    if leaf.identity.cluster != expectation.cluster {
        return Err(PeerTlsError::ClusterMismatch);
    }
    if let Some(expected_id) = expectation.expected_node_id
        && leaf.identity.node_id != expected_id
    {
        return Err(PeerTlsError::NodeIdMismatch);
    }

    let mut earliest_not_after = leaf.not_after_unix_secs;
    for intermediate in intermediates {
        let int_not_after = parse_intermediate_not_after(intermediate)?;
        earliest_not_after = earliest_not_after.min(int_not_after);
    }

    Ok(AuthorizedPeer {
        identity: leaf.identity,
        leaf_not_before_unix_secs: leaf.not_before_unix_secs,
        leaf_not_after_unix_secs: leaf.not_after_unix_secs,
        earliest_not_after_unix_secs: earliest_not_after,
    })
}

/// Verifies that the negotiated ALPN matches `expected_channel` (§8.1).
pub fn verify_negotiated_alpn(
    negotiated: Option<&[u8]>,
    expected_channel: PeerChannel,
) -> Result<(), PeerTlsError> {
    let Some(actual) = negotiated else {
        return Err(PeerTlsError::MissingAlpn);
    };
    if actual != expected_channel.alpn() {
        return Err(PeerTlsError::AlpnMismatch);
    }
    Ok(())
}

/// Full post-handshake authorization on a completed rustls connection (T-1, T-3, T-10, §8.1).
///
/// Asserts TLS 1.3, expected ALPN, peer certificate presence, `authorize_peer()`, and
/// computes the stream's `earliest_not_after_unix_secs` (minimum of peer chain and local leaf).
pub fn authorize_tls_connection(
    conn: &CommonState,
    channel: PeerChannel,
    expectation: &PeerAuthExpectation,
    material_generation: u64,
    local_leaf_not_after_unix_secs: i64,
    now: UnixTime,
) -> Result<TlsStreamAuth, PeerTlsError> {
    if conn.protocol_version() != Some(ProtocolVersion::TLSv1_3) {
        return Err(PeerTlsError::UnsupportedProtocolVersion);
    }
    verify_negotiated_alpn(conn.alpn_protocol(), channel)?;
    let peer_certs = conn
        .peer_certificates()
        .ok_or(PeerTlsError::NoPeerCertificate)?;
    let peer = authorize_peer(peer_certs, expectation, now)?;
    Ok(TlsStreamAuth {
        peer: peer.identity,
        channel,
        material_generation,
        earliest_not_after_unix_secs: peer
            .earliest_not_after_unix_secs
            .min(local_leaf_not_after_unix_secs),
    })
}

/// Validates local TLS material at load/reload time (§6.3):
/// - Validates 1..=16 trust anchors at `now`
/// - Proves private key matches leaf positively via `verify_keys_match()`
/// - Verifies the chain in **both** `Server` and `Client` roles against the trust anchors
/// - Enforces strict leaf profile and exact `(expected_cluster, expected_node_id)` match
pub fn validate_local_material(
    cert_chain: Vec<CertificateDer<'static>>,
    private_key: PrivateKeyDer<'static>,
    anchors: &[CertificateDer<'_>],
    expected_cluster: &str,
    expected_node_id: u64,
    allowed_prefix: Option<&str>,
    now: UnixTime,
) -> Result<ValidatedLocalMaterial, PeerTlsError> {
    let provider = rustls::crypto::ring::default_provider();
    let signing_key = provider
        .key_provider
        .load_private_key(private_key)
        .map_err(|_| PeerTlsError::InvalidPrivateKey)?;
    validate_local_material_with_signing_key(
        cert_chain,
        signing_key,
        anchors,
        expected_cluster,
        expected_node_id,
        allowed_prefix,
        now,
    )
}

/// Same as `validate_local_material`, taking a pre-loaded `Arc<dyn SigningKey>`.
pub fn validate_local_material_with_signing_key(
    cert_chain: Vec<CertificateDer<'static>>,
    signing_key: Arc<dyn SigningKey>,
    anchors: &[CertificateDer<'_>],
    expected_cluster: &str,
    expected_node_id: u64,
    allowed_prefix: Option<&str>,
    now: UnixTime,
) -> Result<ValidatedLocalMaterial, PeerTlsError> {
    if cert_chain.is_empty() {
        return Err(PeerTlsError::EmptyCertificateChain);
    }
    let expectation = PeerAuthExpectation::exact_node(
        expected_cluster,
        expected_node_id,
        allowed_prefix.map(str::to_owned),
    )?;
    let roots = build_root_cert_store(anchors, now)?;

    let certified_key = CertifiedKey::new(cert_chain.clone(), signing_key);
    verify_keys_match(&certified_key)?;

    verify_chain_for_role(&cert_chain, anchors, PeerCertRole::Server, now)?;
    verify_chain_for_role(&cert_chain, anchors, PeerCertRole::Client, now)?;

    let authorized = authorize_peer(&cert_chain, &expectation, now)?;

    Ok(ValidatedLocalMaterial {
        identity: authorized.identity,
        leaf_not_before_unix_secs: authorized.leaf_not_before_unix_secs,
        leaf_not_after_unix_secs: authorized.leaf_not_after_unix_secs,
        earliest_not_after_unix_secs: authorized.earliest_not_after_unix_secs,
        roots,
        certified_key: Arc::new(certified_key),
    })
}

/// Custom rustls `ServerCertVerifier` that verifies the chain against peer trust anchors
/// without hostname/IP SAN checks (D-3, §6.4). Identity and profile are enforced after
/// the handshake by `authorize_peer()`.
#[derive(Debug)]
pub struct PeerServerCertVerifier {
    roots: Arc<RootCertStore>,
    supported_algs: WebPkiSupportedAlgorithms,
}

impl PeerServerCertVerifier {
    /// Creates a new peer server verifier bound to `roots` and the `ring` provider algorithms.
    pub fn new(roots: Arc<RootCertStore>) -> Self {
        Self {
            roots,
            supported_algs: rustls::crypto::ring::default_provider()
                .signature_verification_algorithms,
        }
    }
}

impl ServerCertVerifier for PeerServerCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let cert = rustls::server::ParsedCertificate::try_from(end_entity)?;
        rustls::client::verify_server_cert_signed_by_trust_anchor(
            &cert,
            &self.roots,
            intermediates,
            now,
            self.supported_algs.all,
        )?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.supported_algs)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.supported_algs)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported_algs.supported_schemes()
    }
}

/// Ticketer that permanently disables TLS session ticket issuance and decryption (§8.1, D-12).
#[derive(Debug)]
pub struct DisabledTicketer;

impl ProducesTickets for DisabledTicketer {
    fn enabled(&self) -> bool {
        false
    }

    fn lifetime(&self) -> u32 {
        0
    }

    fn encrypt(&self, _plain: &[u8]) -> Option<Vec<u8>> {
        None
    }

    fn decrypt(&self, _cipher: &[u8]) -> Option<Vec<u8>> {
        None
    }
}

/// Placeholder `ServerName` passed to `tokio_rustls::TlsConnector::connect`.
///
/// SNI is explicitly disabled (`enable_sni = false`) and `PeerServerCertVerifier` performs
/// no hostname check, so this value is never sent on the wire or compared against any cert.
pub fn dummy_server_name() -> ServerName<'static> {
    ServerName::try_from("peer.opendb.invalid").expect("static ASCII domain name is valid")
}

/// Builds a mutual-TLS 1.3-only `ClientConfig` using the explicit `ring` provider and
/// the system wall-clock `DefaultTimeProvider` (§6.4, §8.1, D-11, D-12).
pub fn build_client_config(
    material: &ValidatedLocalMaterial,
    channel: PeerChannel,
) -> Result<Arc<ClientConfig>, PeerTlsError> {
    build_client_config_with_time_provider(material, channel, Arc::new(DefaultTimeProvider))
}

/// Builds a mutual-TLS 1.3-only `ClientConfig` with an explicit `TimeProvider` so tests
/// can validate committed fixtures at a deterministic time.
pub fn build_client_config_with_time_provider(
    material: &ValidatedLocalMaterial,
    channel: PeerChannel,
    time_provider: Arc<dyn TimeProvider>,
) -> Result<Arc<ClientConfig>, PeerTlsError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = Arc::new(PeerServerCertVerifier::new(Arc::clone(&material.roots)));
    let resolver = Arc::new(SingleCertAndKey::from(Arc::clone(&material.certified_key)));

    let mut config = ClientConfig::builder_with_details(provider, time_provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| PeerTlsError::TlsConfigError)?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_client_cert_resolver(resolver);

    config.resumption = rustls::client::Resumption::disabled();
    config.enable_sni = false;
    config.enable_early_data = false;
    config.alpn_protocols = vec![channel.alpn().to_vec()];
    Ok(Arc::new(config))
}

/// Builds a mutual-TLS 1.3-only `ServerConfig` using the explicit `ring` provider and
/// the system wall-clock `DefaultTimeProvider` (§6.4, §8.1, D-11, D-12).
pub fn build_server_config(
    material: &ValidatedLocalMaterial,
    channel: PeerChannel,
) -> Result<Arc<ServerConfig>, PeerTlsError> {
    build_server_config_with_time_provider(material, channel, Arc::new(DefaultTimeProvider))
}

/// Builds a mutual-TLS 1.3-only `ServerConfig` with an explicit `TimeProvider` so tests
/// can validate committed fixtures at a deterministic time.
pub fn build_server_config_with_time_provider(
    material: &ValidatedLocalMaterial,
    channel: PeerChannel,
    time_provider: Arc<dyn TimeProvider>,
) -> Result<Arc<ServerConfig>, PeerTlsError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let client_verifier = WebPkiClientVerifier::builder_with_provider(
        Arc::clone(&material.roots),
        Arc::clone(&provider),
    )
    .build()
    .map_err(|_| PeerTlsError::TlsConfigError)?;
    let resolver = Arc::new(SingleCertAndKey::from(Arc::clone(&material.certified_key)));

    let mut config = ServerConfig::builder_with_details(provider, time_provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| PeerTlsError::TlsConfigError)?
        .with_client_cert_verifier(client_verifier)
        .with_cert_resolver(resolver);

    config.session_storage = Arc::new(NoServerSessionStorage {});
    config.ticketer = Arc::new(DisabledTicketer);
    config.send_tls13_tickets = 0;
    config.max_early_data_size = 0;
    config.alpn_protocols = vec![channel.alpn().to_vec()];
    Ok(Arc::new(config))
}
