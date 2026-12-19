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
use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::Instant;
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
///
/// Strict SAN decoding (§6.3 D-17: "`valid_uri_names()` drops entries that fail to parse";
/// "Strict decoding of the SAN extension, errors reported") and §6.2 D-2 ("Other SAN types
/// and the CN are ignored"):
/// - Non-URI SAN types (DNS, IP, RFC822, DirectoryName, etc.) and CN are ignored.
/// - Well-formed foreign-scheme URI SANs (7-bit ASCII IA5String, no control bytes, valid
///   RFC 3986 scheme other than `opendb`) are ignored.
/// - Any malformed URI SAN entry (invalid UTF-8 / `GeneralName::Invalid`, non-ASCII bytes
///   violating ASN.1 IA5String, ASCII control bytes, or missing/invalid RFC 3986 scheme) is
///   refused fail-closed regardless of scheme so unparseable SAN entries are never silently
///   dropped.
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
///
/// Note for tests: the committed fixture leaves under `src/fixtures/peer_tls/` expire on
/// `2026-04-01T00:00:00Z`, so fixture handshakes must use
/// [`build_client_config_with_time_provider`] with a deterministic `TimeProvider` rather than
/// running a wall-clock handshake through this constructor.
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
///
/// Note for tests: the committed fixture leaves under `src/fixtures/peer_tls/` expire on
/// `2026-04-01T00:00:00Z`, so fixture handshakes must use
/// [`build_server_config_with_time_provider`] with a deterministic `TimeProvider` rather than
/// running a wall-clock handshake through this constructor.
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

// ---------------------------------------------------------------------------
// Exchange budget, stall-aware bounded I/O and admission pools (ODB-RAFT-11b)
// ---------------------------------------------------------------------------

/// Minimum sustained application throughput `B_min` on a supported peer link
/// (>= 100 Mbit/s): 8 MiB/s (owner decision OQ-4, §8.4).
pub const PEER_MIN_THROUGHPUT_BYTES_PER_SEC: u64 = 8 * 1024 * 1024;

/// Fixed production default for the bounded pending admission pool (§8.2, 11b).
pub const DEFAULT_PEER_MAX_PENDING: usize = 64;

/// Fixed production default for the bounded serving admission pool (§8.2, 11b).
pub const DEFAULT_PEER_MAX_SERVING: usize = 64;

/// Fixed production default for aggregate frame bytes retained from read
/// through dispatch (64 MiB: accommodates four max-size 16 MiB frames; §8.2, 11b).
pub const DEFAULT_PEER_MAX_RETAINED_BYTES: usize = 64 * 1024 * 1024;

/// Fixed production default deadline from `accept` through first-byte
/// classification (and handshake/authorization in 11c; §8.2, T-2).
pub const DEFAULT_PEER_ADMISSION_TIMEOUT: Duration = Duration::from_secs(5);

/// Fixed production default bound for receiving the first frame header after
/// admission to serving (§8.2).
pub const DEFAULT_PEER_FIRST_FRAME_IDLE_TIMEOUT: Duration = Duration::from_secs(5);

/// Fixed production default base bound for server response writes and flushes (T-11).
pub const DEFAULT_PEER_SERVER_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// Computes `ceil(request_bytes / B_min)` at nanosecond precision (§8.4, OQ-4).
///
/// A zero-byte transfer adds `0`; a 16 MiB batch adds exactly `2 s` at `8 MiB/s`.
pub fn exchange_transfer_allowance(request_bytes: usize) -> Duration {
    if request_bytes == 0 {
        return Duration::ZERO;
    }
    let bytes = request_bytes as u128;
    let b_min = PEER_MIN_THROUGHPUT_BYTES_PER_SEC as u128;
    let nanos = bytes.saturating_mul(1_000_000_000).div_ceil(b_min);
    Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
}

/// One absolute deadline and stall limit for a peer RPC exchange (§8.4, Rule T-11).
///
/// Taken once at call entry so batch measurement, encoding, resolve, connect,
/// write, flush, read and decode all share the single bound:
/// `deadline = entry + soft_ttl + ceil(request_bytes / B_min)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerExchangeBudget {
    entry: Instant,
    soft_ttl: Duration,
    request_bytes: usize,
    deadline: Instant,
}

impl PeerExchangeBudget {
    /// Builds an exchange budget anchored at `entry` for `request_bytes`.
    pub fn from_entry(entry: Instant, soft_ttl: Duration, request_bytes: usize) -> Self {
        let total = soft_ttl.saturating_add(exchange_transfer_allowance(request_bytes));
        let deadline = entry
            .checked_add(total)
            .unwrap_or_else(|| entry + Duration::from_secs(3_600));
        Self {
            entry,
            soft_ttl,
            request_bytes,
            deadline,
        }
    }

    /// Instant at which the exchange began.
    pub const fn entry(&self) -> Instant {
        self.entry
    }

    /// Base openraft `soft_ttl` (also the per-step stall bound).
    pub const fn soft_ttl(&self) -> Duration {
        self.soft_ttl
    }

    /// Maximum interval with zero bytes moved before an active transfer stalls (§8.4).
    pub const fn stall_limit(&self) -> Duration {
        self.soft_ttl
    }

    /// Encoded request byte count used to derive the transfer allowance.
    pub const fn request_bytes(&self) -> usize {
        self.request_bytes
    }

    /// Absolute exchange deadline.
    pub const fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Returns `true` if `now` has reached or passed the exchange deadline.
    pub fn is_expired_at(&self, now: Instant) -> bool {
        now >= self.deadline
    }

    /// Returns the tighter of `now + stall_limit` and `self.deadline`.
    pub fn step_deadline_at(&self, now: Instant) -> Instant {
        bounded_step_deadline(now, self.deadline, self.soft_ttl)
    }
}

fn bounded_step_deadline(now: Instant, deadline: Instant, stall_limit: Duration) -> Instant {
    match now.checked_add(stall_limit) {
        Some(stall_at) => stall_at.min(deadline),
        None => deadline,
    }
}

fn timeout_error(deadline: Instant, phase: &str) -> std::io::Error {
    if Instant::now() >= deadline {
        std::io::Error::new(
            ErrorKind::TimedOut,
            format!("peer {phase} exchange deadline expired"),
        )
    } else {
        std::io::Error::new(
            ErrorKind::TimedOut,
            format!("peer {phase} stalled without progress"),
        )
    }
}

/// Writes every byte of `buf` to `stream`, aborting if either the absolute
/// `deadline` expires or a write step makes no progress for `stall_limit`
/// (§8.4, Rule T-11).
pub async fn write_all_bounded<S>(
    stream: &mut S,
    buf: &[u8],
    deadline: Instant,
    stall_limit: Duration,
) -> std::io::Result<()>
where
    S: AsyncWrite + Unpin + ?Sized,
{
    let mut offset = 0usize;
    while offset < buf.len() {
        let now = Instant::now();
        if now >= deadline {
            return Err(std::io::Error::new(
                ErrorKind::TimedOut,
                "peer write exchange deadline expired",
            ));
        }
        let step_deadline = bounded_step_deadline(now, deadline, stall_limit);
        let written = tokio::time::timeout_at(step_deadline, stream.write(&buf[offset..]))
            .await
            .map_err(|_| timeout_error(deadline, "write"))??;
        if written == 0 {
            return Err(std::io::Error::new(
                ErrorKind::WriteZero,
                "peer stream wrote zero bytes",
            ));
        }
        offset += written;
    }
    Ok(())
}

/// Flushes `stream` under both the absolute `deadline` and `stall_limit`
/// (Rule T-11).
pub async fn flush_bounded<S>(
    stream: &mut S,
    deadline: Instant,
    stall_limit: Duration,
) -> std::io::Result<()>
where
    S: AsyncWrite + Unpin + ?Sized,
{
    let now = Instant::now();
    if now >= deadline {
        return Err(std::io::Error::new(
            ErrorKind::TimedOut,
            "peer flush exchange deadline expired",
        ));
    }
    let step_deadline = bounded_step_deadline(now, deadline, stall_limit);
    tokio::time::timeout_at(step_deadline, stream.flush())
        .await
        .map_err(|_| timeout_error(deadline, "flush"))?
}

/// Reads exactly `buf.len()` bytes from `stream`, aborting if either the
/// absolute `deadline` expires or a read step moves zero bytes for `stall_limit`
/// (§8.4, Rule T-11).
pub async fn read_exact_bounded<S>(
    stream: &mut S,
    buf: &mut [u8],
    deadline: Instant,
    stall_limit: Duration,
) -> std::io::Result<()>
where
    S: AsyncRead + Unpin + ?Sized,
{
    let mut offset = 0usize;
    while offset < buf.len() {
        let now = Instant::now();
        if now >= deadline {
            return Err(std::io::Error::new(
                ErrorKind::TimedOut,
                "peer read exchange deadline expired",
            ));
        }
        let step_deadline = bounded_step_deadline(now, deadline, stall_limit);
        let read = tokio::time::timeout_at(step_deadline, stream.read(&mut buf[offset..]))
            .await
            .map_err(|_| timeout_error(deadline, "read"))??;
        if read == 0 {
            return Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "unexpected EOF while reading peer frame",
            ));
        }
        offset += read;
    }
    Ok(())
}

/// Reads the first chunk of `buf` under `first_byte_deadline` (clamped by
/// `total_deadline`), then completes any remaining bytes of `buf` under
/// `stall_limit` and `total_deadline`.
///
/// On a client waiting for a reply to a large request, `first_byte_deadline`
/// equals the exchange `total_deadline` (covering the peer's decode + disk
/// sync budgeted by `request_bytes / B_min`), while any partial reply that
/// stops moving bytes after the first byte stalls out at `stall_limit`.
pub async fn read_first_byte_then_exact_bounded<S>(
    stream: &mut S,
    buf: &mut [u8],
    first_byte_deadline: Instant,
    total_deadline: Instant,
    stall_limit: Duration,
) -> std::io::Result<()>
where
    S: AsyncRead + Unpin + ?Sized,
{
    if buf.is_empty() {
        return Ok(());
    }
    let first_deadline = first_byte_deadline.min(total_deadline);
    if Instant::now() >= first_deadline {
        return Err(timeout_error(total_deadline, "read"));
    }
    let first_read = tokio::time::timeout_at(first_deadline, stream.read(buf))
        .await
        .map_err(|_| timeout_error(total_deadline, "read"))??;
    if first_read == 0 {
        return Err(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            "unexpected EOF before first byte of peer frame",
        ));
    }
    if first_read < buf.len() {
        read_exact_bounded(stream, &mut buf[first_read..], total_deadline, stall_limit).await?;
    }
    Ok(())
}

/// Peeks the first byte of a peer TCP stream without consuming it, bounded by
/// `deadline` (§8.2, Rule T-2).
pub async fn peek_first_byte_bounded(stream: &TcpStream, deadline: Instant) -> std::io::Result<u8> {
    if Instant::now() >= deadline {
        return Err(std::io::Error::new(
            ErrorKind::TimedOut,
            "peer admission deadline expired before first byte",
        ));
    }
    let mut byte = [0_u8; 1];
    let n = tokio::time::timeout_at(deadline, stream.peek(&mut byte))
        .await
        .map_err(|_| {
            std::io::Error::new(
                ErrorKind::TimedOut,
                "peer admission deadline expired before first byte",
            )
        })??;
    if n == 0 {
        return Err(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            "peer closed connection before first byte",
        ));
    }
    Ok(byte[0])
}

/// Protocol classification of the first peer byte without consuming it (§8.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerFirstByteClass {
    /// TLS ClientHello record (`0x16`).
    TlsHandshake,
    /// Length-prefixed JSON RPC frame (`0x00` or `0x01`, length <= 16 MiB).
    JsonRpc,
    /// Binary snapshot transfer prologue (`0x53` = `'S'`).
    BinarySnapshot,
    /// Any other leading byte (closed immediately).
    Invalid(u8),
}

/// Classifies the leading byte of an incoming peer connection per §8.2.
pub const fn classify_peer_first_byte(first: u8) -> PeerFirstByteClass {
    match first {
        0x16 => PeerFirstByteClass::TlsHandshake,
        0x00 | 0x01 => PeerFirstByteClass::JsonRpc,
        0x53 => PeerFirstByteClass::BinarySnapshot,
        other => PeerFirstByteClass::Invalid(other),
    }
}

/// Fixed resource bounds and timeouts for the Raft peer listener (§8.2, T-2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerAdmissionConfig {
    /// Maximum concurrent connections awaiting classification/handshake.
    pub pending_max: usize,
    /// Maximum concurrent admitted connections serving requests.
    pub serving_max: usize,
    /// Maximum aggregate frame bytes retained across all serving connections
    /// from frame read through dispatch.
    pub max_retained_bytes: usize,
    /// Single deadline from `accept` through first-byte classification
    /// (and handshake/authorization in 11c).
    pub admission_timeout: Duration,
    /// Idle bound for receiving the first frame header after entering serving.
    pub first_frame_idle_timeout: Duration,
    /// Base bound for server response writes and flushes.
    pub server_write_timeout: Duration,
}

impl Default for PeerAdmissionConfig {
    fn default() -> Self {
        Self {
            pending_max: DEFAULT_PEER_MAX_PENDING,
            serving_max: DEFAULT_PEER_MAX_SERVING,
            max_retained_bytes: DEFAULT_PEER_MAX_RETAINED_BYTES,
            admission_timeout: DEFAULT_PEER_ADMISSION_TIMEOUT,
            first_frame_idle_timeout: DEFAULT_PEER_FIRST_FRAME_IDLE_TIMEOUT,
            server_write_timeout: DEFAULT_PEER_SERVER_WRITE_TIMEOUT,
        }
    }
}

/// Point-in-time snapshot of peer listener admission counters and high-water marks (§13).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PeerAdmissionSnapshot {
    pub pending_in_use: usize,
    pub pending_max: usize,
    pub pending_high_water: usize,
    pub serving_in_use: usize,
    pub serving_max: usize,
    pub serving_high_water: usize,
    pub bytes_in_use: usize,
    pub bytes_max: usize,
    pub bytes_high_water: usize,
    pub rejected: u64,
    pub pending_rejected: u64,
    pub serving_rejected: u64,
    pub bytes_rejected: u64,
    pub deadline_expired: u64,
}

/// Lock-free bounded admission controller for the Raft peer listener (§8.2, T-2).
///
/// Tracks pending connections, serving connections, and aggregate retained
/// frame bytes with RAII permits that always release on normal return, error,
/// or task cancellation.
#[derive(Debug)]
pub struct PeerAdmission {
    config: PeerAdmissionConfig,
    pending_in_use: AtomicUsize,
    pending_high_water: AtomicUsize,
    serving_in_use: AtomicUsize,
    serving_high_water: AtomicUsize,
    bytes_in_use: AtomicUsize,
    bytes_high_water: AtomicUsize,
    rejected: AtomicU64,
    pending_rejected: AtomicU64,
    serving_rejected: AtomicU64,
    bytes_rejected: AtomicU64,
    deadline_expired: AtomicU64,
    event_seq: AtomicU64,
    event_tx: watch::Sender<u64>,
}

impl PeerAdmission {
    /// Creates an admission controller with the provided bounds.
    pub fn new(config: PeerAdmissionConfig) -> Arc<Self> {
        let (event_tx, _rx) = watch::channel(0_u64);
        Arc::new(Self {
            config,
            pending_in_use: AtomicUsize::new(0),
            pending_high_water: AtomicUsize::new(0),
            serving_in_use: AtomicUsize::new(0),
            serving_high_water: AtomicUsize::new(0),
            bytes_in_use: AtomicUsize::new(0),
            bytes_high_water: AtomicUsize::new(0),
            rejected: AtomicU64::new(0),
            pending_rejected: AtomicU64::new(0),
            serving_rejected: AtomicU64::new(0),
            bytes_rejected: AtomicU64::new(0),
            deadline_expired: AtomicU64::new(0),
            event_seq: AtomicU64::new(0),
            event_tx,
        })
    }

    /// Creates an admission controller with the fixed production defaults.
    pub fn with_defaults() -> Arc<Self> {
        Self::new(PeerAdmissionConfig::default())
    }

    /// Returns the configured limits and timeouts.
    pub const fn config(&self) -> PeerAdmissionConfig {
        self.config
    }

    /// Returns a point-in-time snapshot of live usage, high-water marks, and rejections.
    pub fn snapshot(&self) -> PeerAdmissionSnapshot {
        PeerAdmissionSnapshot {
            pending_in_use: self.pending_in_use.load(Ordering::Acquire),
            pending_max: self.config.pending_max,
            pending_high_water: self.pending_high_water.load(Ordering::Acquire),
            serving_in_use: self.serving_in_use.load(Ordering::Acquire),
            serving_max: self.config.serving_max,
            serving_high_water: self.serving_high_water.load(Ordering::Acquire),
            bytes_in_use: self.bytes_in_use.load(Ordering::Acquire),
            bytes_max: self.config.max_retained_bytes,
            bytes_high_water: self.bytes_high_water.load(Ordering::Acquire),
            rejected: self.rejected.load(Ordering::Acquire),
            pending_rejected: self.pending_rejected.load(Ordering::Acquire),
            serving_rejected: self.serving_rejected.load(Ordering::Acquire),
            bytes_rejected: self.bytes_rejected.load(Ordering::Acquire),
            deadline_expired: self.deadline_expired.load(Ordering::Acquire),
        }
    }

    /// Subscribes to admission state-change notifications (for event-driven waits).
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.event_tx.subscribe()
    }

    /// Event-driven wait until `predicate` holds on `self.snapshot()` or `timeout` elapses.
    pub async fn wait_until(
        &self,
        predicate: impl Fn(PeerAdmissionSnapshot) -> bool,
        timeout: Duration,
    ) -> Result<PeerAdmissionSnapshot, PeerAdmissionSnapshot> {
        let mut rx = self.subscribe();
        let deadline = Instant::now() + timeout;
        loop {
            rx.borrow_and_update();
            let snap = self.snapshot();
            if predicate(snap) {
                return Ok(snap);
            }
            match tokio::time::timeout_at(deadline, rx.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) | Err(_) => {
                    let final_snap = self.snapshot();
                    return if predicate(final_snap) {
                        Ok(final_snap)
                    } else {
                        Err(final_snap)
                    };
                }
            }
        }
    }

    fn notify_change(&self) {
        let seq = self.event_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let _ = self.event_tx.send(seq);
    }

    fn try_reserve(
        in_use: &AtomicUsize,
        high_water: &AtomicUsize,
        max: usize,
        amount: usize,
    ) -> bool {
        if amount == 0 {
            return true;
        }
        let mut current = in_use.load(Ordering::Acquire);
        loop {
            let Some(next) = current.checked_add(amount) else {
                return false;
            };
            if next > max {
                return false;
            }
            match in_use.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    high_water.fetch_max(next, Ordering::AcqRel);
                    return true;
                }
                Err(observed) => current = observed,
            }
        }
    }

    /// Tries to acquire one permit from the pending pool before spawning a task (§8.2).
    pub fn try_acquire_pending(self: &Arc<Self>) -> Option<PendingPermit> {
        if Self::try_reserve(
            &self.pending_in_use,
            &self.pending_high_water,
            self.config.pending_max,
            1,
        ) {
            self.notify_change();
            Some(PendingPermit {
                admission: Arc::clone(self),
            })
        } else {
            self.pending_rejected.fetch_add(1, Ordering::AcqRel);
            self.rejected.fetch_add(1, Ordering::AcqRel);
            self.notify_change();
            None
        }
    }

    /// Tries to acquire one permit from the serving pool directly.
    pub fn try_acquire_serving(self: &Arc<Self>) -> Option<ServingPermit> {
        if Self::try_reserve(
            &self.serving_in_use,
            &self.serving_high_water,
            self.config.serving_max,
            1,
        ) {
            self.notify_change();
            Some(ServingPermit {
                admission: Arc::clone(self),
            })
        } else {
            self.serving_rejected.fetch_add(1, Ordering::AcqRel);
            self.rejected.fetch_add(1, Ordering::AcqRel);
            self.notify_change();
            None
        }
    }

    /// Atomically transitions a connection from pending to serving: acquires a
    /// serving permit before dropping the pending permit (§8.2).
    pub fn transition_to_serving(
        self: &Arc<Self>,
        pending: PendingPermit,
    ) -> Option<ServingPermit> {
        let serving = self.try_acquire_serving();
        drop(pending);
        serving
    }

    /// Tries to reserve `bytes` from the aggregate retained-frame byte budget
    /// before allocating a frame buffer (§8.2).
    pub fn try_acquire_bytes(self: &Arc<Self>, bytes: usize) -> Option<BytePermit> {
        if Self::try_reserve(
            &self.bytes_in_use,
            &self.bytes_high_water,
            self.config.max_retained_bytes,
            bytes,
        ) {
            self.notify_change();
            Some(BytePermit {
                admission: Arc::clone(self),
                bytes,
            })
        } else {
            self.bytes_rejected.fetch_add(1, Ordering::AcqRel);
            self.rejected.fetch_add(1, Ordering::AcqRel);
            self.notify_change();
            None
        }
    }

    /// Records that a connection closed because an admission or first-frame deadline expired.
    pub fn record_deadline_expired(&self) {
        self.deadline_expired.fetch_add(1, Ordering::AcqRel);
        self.notify_change();
    }
}

/// RAII permit for one slot in the pending pool; releases automatically on drop.
#[derive(Debug)]
pub struct PendingPermit {
    admission: Arc<PeerAdmission>,
}

impl Drop for PendingPermit {
    fn drop(&mut self) {
        self.admission.pending_in_use.fetch_sub(1, Ordering::AcqRel);
        self.admission.notify_change();
    }
}

/// RAII permit for one slot in the serving pool; releases automatically on drop.
#[derive(Debug)]
pub struct ServingPermit {
    admission: Arc<PeerAdmission>,
}

impl Drop for ServingPermit {
    fn drop(&mut self) {
        self.admission.serving_in_use.fetch_sub(1, Ordering::AcqRel);
        self.admission.notify_change();
    }
}

/// RAII permit for `bytes` of aggregate retained frame memory held from read
/// through dispatch; releases automatically on drop.
#[derive(Debug)]
pub struct BytePermit {
    admission: Arc<PeerAdmission>,
    bytes: usize,
}

impl BytePermit {
    /// Returns the number of retained bytes charged to this permit.
    pub const fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for BytePermit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.admission
                .bytes_in_use
                .fetch_sub(self.bytes, Ordering::AcqRel);
            self.admission.notify_change();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use rustls_pki_types::pem::PemObject;
    use rustls_pki_types::{
        CertificateDer, PrivateKeyDer, ServerName, SubjectPublicKeyInfoDer, UnixTime,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::rustls::client::{
        ClientSessionStore, Tls12ClientSessionValue, Tls13ClientSessionValue,
    };
    use tokio_rustls::rustls::sign::{CertifiedKey, Signer, SigningKey};
    use tokio_rustls::rustls::time_provider::TimeProvider;
    use tokio_rustls::rustls::{
        ClientConfig, HandshakeKind, NamedGroup, ServerConfig, SignatureAlgorithm, SignatureScheme,
    };
    use tokio_rustls::{TlsAcceptor, TlsConnector};

    use super::*;

    /// 2026-02-01T00:00:00Z — inside the 2026-01-01..2026-04-01 fixture leaf window.
    const FIXTURE_NOW_SECS: u64 = 1_769_904_000;
    /// 2025-12-31T23:59:59Z — 1 second before fixture notBefore (2026-01-01T00:00:00Z).
    const BEFORE_FIXTURE_WINDOW_SECS: u64 = 1_767_225_599;
    /// 2026-04-01T00:00:01Z — 1 second after fixture leaf notAfter (2026-04-01T00:00:00Z).
    const AFTER_LEAF_WINDOW_SECS: u64 = 1_775_001_601;
    /// 2046-01-01T00:00:01Z — 1 second after fixture root CA notAfter (2046-01-01T00:00:00Z).
    const AFTER_ROOT_WINDOW_SECS: u64 = 2_398_377_601;

    const FIXTURES_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/fixtures/peer_tls");

    fn fixture_now() -> UnixTime {
        UnixTime::since_unix_epoch(Duration::from_secs(FIXTURE_NOW_SECS))
    }

    #[derive(Debug)]
    struct FixedTimeProvider(UnixTime);

    impl TimeProvider for FixedTimeProvider {
        fn current_time(&self) -> Option<UnixTime> {
            Some(self.0)
        }
    }

    fn fixed_time_provider() -> Arc<dyn TimeProvider> {
        Arc::new(FixedTimeProvider(fixture_now()))
    }

    fn load_cert(name: &str) -> CertificateDer<'static> {
        let path = Path::new(FIXTURES_DIR).join(name);
        CertificateDer::from_pem_file(&path)
            .unwrap_or_else(|e| panic!("failed to load cert {}: {e}", path.display()))
    }

    fn load_key(name: &str) -> PrivateKeyDer<'static> {
        let path = Path::new(FIXTURES_DIR).join(name);
        PrivateKeyDer::from_pem_file(&path)
            .unwrap_or_else(|e| panic!("failed to load key {}: {e}", path.display()))
    }

    fn load_material(
        chain_files: &[&str],
        key_file: &str,
        cluster: &str,
        node_id: u64,
        prefix: Option<&str>,
    ) -> ValidatedLocalMaterial {
        let chain: Vec<_> = chain_files.iter().map(|f| load_cert(f)).collect();
        let key = load_key(key_file);
        let root = load_cert("root-ca.pem");
        validate_local_material(chain, key, &[root], cluster, node_id, prefix, fixture_now())
            .expect("fixture material should validate")
    }

    // -------------------------------------------------------------------------
    // Identity grammar tests (§6.2 D-2)
    // -------------------------------------------------------------------------

    #[test]
    fn identity_canonical_forms_accepted() {
        assert_eq!(
            parse_peer_identity_uri("opendb://prod-cluster/node/0", None),
            Ok(PeerIdentity {
                cluster: "prod-cluster".to_owned(),
                node_id: 0,
            })
        );
        assert_eq!(
            parse_peer_identity_uri("opendb://prod-cluster/node/1", None),
            Ok(PeerIdentity {
                cluster: "prod-cluster".to_owned(),
                node_id: 1,
            })
        );
        assert_eq!(
            parse_peer_identity_uri("opendb://a.b-c.d0/node/18446744073709551615", None),
            Ok(PeerIdentity {
                cluster: "a.b-c.d0".to_owned(),
                node_id: u64::MAX,
            })
        );
        // Prefixed form accepted only with exact configured prefix.
        assert_eq!(
            parse_peer_identity_uri("opendb://prod-cluster/node/opendb-1", Some("opendb")),
            Ok(PeerIdentity {
                cluster: "prod-cluster".to_owned(),
                node_id: 1,
            })
        );
        assert_eq!(
            parse_peer_identity_uri("opendb://prod-cluster/node/my-pod-0", Some("my-pod")),
            Ok(PeerIdentity {
                cluster: "prod-cluster".to_owned(),
                node_id: 0,
            })
        );
        // Canonical unprefixed form remains valid when a prefix is configured.
        assert_eq!(
            parse_peer_identity_uri("opendb://prod-cluster/node/42", Some("opendb")),
            Ok(PeerIdentity {
                cluster: "prod-cluster".to_owned(),
                node_id: 42,
            })
        );
    }

    #[test]
    fn identity_refusal_cases() {
        // Leading zero and overflow
        for uri in [
            "opendb://prod-cluster/node/01",
            "opendb://prod-cluster/node/00",
            "opendb://prod-cluster/node/18446744073709551616",
            "opendb://prod-cluster/node/+1",
            "opendb://prod-cluster/node/*",
            "opendb://prod-cluster/node/1a",
        ] {
            assert_eq!(
                parse_peer_identity_uri(uri, None),
                Err(PeerTlsError::InvalidNodeId),
                "expected InvalidNodeId for {uri}"
            );
        }
        assert_eq!(
            parse_peer_identity_uri("opendb://prod-cluster/node/opendb-01", Some("opendb")),
            Err(PeerTlsError::InvalidNodeId)
        );
        assert_eq!(
            parse_peer_identity_uri(
                "opendb://prod-cluster/node/opendb-18446744073709551616",
                Some("opendb")
            ),
            Err(PeerTlsError::InvalidNodeId)
        );

        // Scheme case, escapes, port, user info, query, fragment, trailing slash, non-ASCII,
        // wildcards, invalid cluster labels
        let long_label = "a".repeat(64);
        let long_label_uri = format!("opendb://{long_label}/node/1");
        let long_sub = format!(
            "{}.{}.{}.{}.{}",
            "a".repeat(60),
            "b".repeat(60),
            "c".repeat(60),
            "d".repeat(60),
            "e".repeat(20)
        );
        let long_sub_uri = format!("opendb://{long_sub}/node/1");

        for uri in [
            "OPENDB://prod-cluster/node/1",
            "OpenDb://prod-cluster/node/1",
            "https://prod-cluster/node/1",
            "opendb:/prod-cluster/node/1",
            "opendb://prod-cluster/node/%31",
            "opendb://prod%2dcluster/node/1",
            "opendb://prod-cluster:443/node/1",
            "opendb://user@prod-cluster/node/1",
            "opendb://prod-cluster/node/1?foo=bar",
            "opendb://prod-cluster/node/1#frag",
            "opendb://prod-cluster/node/1/",
            "opendb://prod-cluster/node/1/extra",
            "opendb://prod-cluster/nodes/1",
            "opendb://prod-cluster/node/",
            "opendb://prod-cl\u{00fc}ster/node/1",
            "opendb://prod-cluster/node/\u{0661}",
            "opendb://*/node/1",
            "opendb://*.prod-cluster/node/1",
            "opendb://-bad/node/1",
            "opendb://bad-/node/1",
            "opendb://Prod/node/1",
            "opendb://a..b/node/1",
            "opendb://a_b/node/1",
            "opendb:///node/1",
            long_label_uri.as_str(),
            long_sub_uri.as_str(),
        ] {
            assert_eq!(
                parse_peer_identity_uri(uri, None),
                Err(PeerTlsError::InvalidIdentityUri),
                "expected InvalidIdentityUri for {uri}"
            );
        }

        // Prefix without setting
        assert_eq!(
            parse_peer_identity_uri("opendb://prod-cluster/node/opendb-1", None),
            Err(PeerTlsError::PrefixNotConfigured)
        );
        // Negative sign without prefix setting
        assert_eq!(
            parse_peer_identity_uri("opendb://prod-cluster/node/-1", None),
            Err(PeerTlsError::PrefixNotConfigured)
        );

        // Wrong prefix
        assert_eq!(
            parse_peer_identity_uri("opendb://prod-cluster/node/other-1", Some("opendb")),
            Err(PeerTlsError::WrongNodeNamePrefix)
        );
        assert_eq!(
            parse_peer_identity_uri("opendb://prod-cluster/node/opendb-extra-1", Some("opendb")),
            Err(PeerTlsError::InvalidNodeId)
        );

        // Invalid configured prefix labels
        let long_prefix = "p".repeat(64);
        for bad_prefix in [
            "",
            "-bad",
            "bad-",
            "Bad",
            "a.b",
            "a_b",
            long_prefix.as_str(),
        ] {
            assert_eq!(
                parse_peer_identity_uri("opendb://prod-cluster/node/1", Some(bad_prefix)),
                Err(PeerTlsError::InvalidNodeNamePrefix),
                "expected InvalidNodeNamePrefix for {bad_prefix}"
            );
        }
    }

    #[test]
    fn leaf_san_duplicate_malformed_prefix_and_ignored_other_sans() {
        // node-2 carries DNS, IP SANs and CN in addition to its canonical URI SAN.
        let valid2 = validate_leaf_profile(&load_cert("node-2.pem"), None, fixture_now())
            .expect("node-2 leaf with extra DNS/IP SAN and CN must pass");
        assert_eq!(
            valid2.identity,
            PeerIdentity {
                cluster: "prod-cluster".to_owned(),
                node_id: 2,
            }
        );

        // Prefixed leaf fixture.
        assert_eq!(
            validate_leaf_profile(&load_cert("node-1-prefix.pem"), None, fixture_now()),
            Err(PeerTlsError::PrefixNotConfigured)
        );
        assert_eq!(
            validate_leaf_profile(
                &load_cert("node-1-prefix.pem"),
                Some("other"),
                fixture_now()
            ),
            Err(PeerTlsError::WrongNodeNamePrefix)
        );
        assert_eq!(
            validate_leaf_profile(
                &load_cert("node-1-prefix.pem"),
                Some("opendb"),
                fixture_now()
            )
            .expect("matching prefix accepted")
            .identity,
            PeerIdentity {
                cluster: "prod-cluster".to_owned(),
                node_id: 1,
            }
        );

        // Duplicate opendb URI SAN refused.
        assert_eq!(
            validate_leaf_profile(&load_cert("leaf-duplicate-san.pem"), None, fixture_now()),
            Err(PeerTlsError::DuplicateIdentity)
        );
        // Valid first identity + malformed second opendb identity refused.
        assert_eq!(
            validate_leaf_profile(
                &load_cert("leaf-malformed-second-san.pem"),
                None,
                fixture_now()
            ),
            Err(PeerTlsError::InvalidNodeId)
        );
        // Missing SAN extension refused.
        assert_eq!(
            validate_leaf_profile(&load_cert("leaf-no-san.pem"), None, fixture_now()),
            Err(PeerTlsError::MissingIdentity)
        );

        // Mutating the URI SAN bytes in real DER tests strict SAN decoding directly:
        // 1) invalid UTF-8 triggers x509-parser's GeneralName::Invalid -> MalformedSan
        // 2) non-ASCII UTF-8 triggers our ASCII guard -> InvalidIdentityUri
        // 3) uppercase scheme OPENDB:// triggers our scheme-case guard -> InvalidIdentityUri
        let base_der = load_cert("node-1.pem").as_ref().to_vec();
        let needle = b"opendb://prod-cluster/node/1";
        let pos = base_der
            .windows(needle.len())
            .position(|w| w == needle)
            .expect("URI SAN bytes present in node-1.pem DER");

        let mut invalid_utf8_der = base_der.clone();
        invalid_utf8_der[pos + 9..pos + 13].copy_from_slice(&[0xff, 0xfe, 0xfd, 0xfc]);
        assert_eq!(
            validate_leaf_profile(&CertificateDer::from(invalid_utf8_der), None, fixture_now()),
            Err(PeerTlsError::MalformedSan)
        );

        let mut non_ascii_utf8_der = base_der.clone();
        non_ascii_utf8_der[pos + 9..pos + 11].copy_from_slice(&[0xc3, 0xbc]); // 'ü'
        assert_eq!(
            validate_leaf_profile(
                &CertificateDer::from(non_ascii_utf8_der),
                None,
                fixture_now()
            ),
            Err(PeerTlsError::InvalidIdentityUri)
        );

        let mut upper_scheme_der = base_der;
        upper_scheme_der[pos..pos + 6].copy_from_slice(b"OPENDB");
        assert_eq!(
            validate_leaf_profile(&CertificateDer::from(upper_scheme_der), None, fixture_now()),
            Err(PeerTlsError::InvalidIdentityUri)
        );

        // Non-opendb URI SAN behavior (§6.2 D-2 & §6.3 D-17):
        // Mutating the second URI SAN in leaf-duplicate-san.pem (same byte length, 6-byte scheme)
        // proves that well-formed foreign-scheme URI SANs are ignored, while malformed non-opendb
        // URI SANs (invalid RFC 3986 scheme, non-ASCII IA5String, control byte) are refused
        // fail-closed.
        let dup_der = load_cert("leaf-duplicate-san.pem").as_ref().to_vec();
        let second_needle = b"opendb://prod-cluster/node/2";
        let pos2 = dup_der
            .windows(second_needle.len())
            .position(|w| w == second_needle)
            .expect("second URI SAN bytes present in leaf-duplicate-san.pem DER");

        let mut foreign_valid_der = dup_der.clone();
        foreign_valid_der[pos2..pos2 + 6].copy_from_slice(b"spiffe");
        assert_eq!(
            validate_leaf_profile(
                &CertificateDer::from(foreign_valid_der),
                None,
                fixture_now()
            )
            .expect("well-formed foreign-scheme URI SAN must be ignored")
            .identity,
            PeerIdentity {
                cluster: "prod-cluster".to_owned(),
                node_id: 1,
            }
        );

        let mut foreign_bad_scheme_der = dup_der.clone();
        foreign_bad_scheme_der[pos2..pos2 + 6].copy_from_slice(b"123456");
        assert_eq!(
            validate_leaf_profile(
                &CertificateDer::from(foreign_bad_scheme_der),
                None,
                fixture_now()
            ),
            Err(PeerTlsError::InvalidIdentityUri)
        );

        let mut foreign_non_ascii_der = dup_der.clone();
        foreign_non_ascii_der[pos2..pos2 + 6].copy_from_slice(b"spif\xc3\xbc");
        assert_eq!(
            validate_leaf_profile(
                &CertificateDer::from(foreign_non_ascii_der),
                None,
                fixture_now()
            ),
            Err(PeerTlsError::InvalidIdentityUri)
        );

        let mut foreign_control_der = dup_der;
        foreign_control_der[pos2..pos2 + 6].copy_from_slice(b"spif\x07e");
        assert_eq!(
            validate_leaf_profile(
                &CertificateDer::from(foreign_control_der),
                None,
                fixture_now()
            ),
            Err(PeerTlsError::InvalidIdentityUri)
        );
    }

    // -------------------------------------------------------------------------
    // Chain, anchor, leaf EKU, lifetime, and keys_match() tests (§6.3)
    // -------------------------------------------------------------------------

    #[test]
    fn chain_cases_direct_intermediate_role_restricted_and_uri_name_constraint() {
        let root = load_cert("root-ca.pem");
        let other_root = load_cert("other-root-ca.pem");

        // 1. Direct root accepted in both roles; untrusted root refused.
        let node1 = load_cert("node-1.pem");
        verify_chain_for_role(
            std::slice::from_ref(&node1),
            std::slice::from_ref(&root),
            PeerCertRole::Server,
            fixture_now(),
        )
        .expect("direct root server role");
        verify_chain_for_role(
            std::slice::from_ref(&node1),
            std::slice::from_ref(&root),
            PeerCertRole::Client,
            fixture_now(),
        )
        .expect("direct root client role");
        assert_eq!(
            verify_chain_for_role(
                std::slice::from_ref(&node1),
                std::slice::from_ref(&other_root),
                PeerCertRole::Server,
                fixture_now(),
            ),
            Err(PeerTlsError::ChainVerificationFailed)
        );

        // 2. Intermediate without EKU accepted in both roles.
        let int_no_eku = load_cert("intermediate-no-eku.pem");
        let leaf_via_int = load_cert("node-1-via-int-no-eku.pem");
        let int_chain = [leaf_via_int, int_no_eku];
        verify_chain_for_role(
            &int_chain,
            std::slice::from_ref(&root),
            PeerCertRole::Server,
            fixture_now(),
        )
        .expect("intermediate without EKU accepted for server");
        verify_chain_for_role(
            &int_chain,
            std::slice::from_ref(&root),
            PeerCertRole::Client,
            fixture_now(),
        )
        .expect("intermediate without EKU accepted for client");

        // authorize_peer extracts leaf + intermediate notAfter.
        assert_eq!(
            parse_intermediate_not_after(&int_chain[1]),
            Ok(2_082_758_400) // 2036-01-01T00:00:00Z
        );
        let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
        let auth = authorize_peer(&int_chain, &exp, fixture_now()).expect("authorize int chain");
        assert_eq!(auth.identity.node_id, 1);
        assert_eq!(auth.leaf_not_after_unix_secs, 1_775_001_600); // 2026-04-01T00:00:00Z
        assert_eq!(auth.earliest_not_after_unix_secs, 1_775_001_600);

        // 3. Role-restricted intermediate (serverAuth only): passes Server, fails Client.
        let int_srv = load_cert("intermediate-server-only.pem");
        let leaf_via_srv = load_cert("node-1-via-int-server-only.pem");
        let srv_only_chain = [leaf_via_srv, int_srv];
        verify_chain_for_role(
            &srv_only_chain,
            std::slice::from_ref(&root),
            PeerCertRole::Server,
            fixture_now(),
        )
        .expect("server-only intermediate passes server role");
        assert_eq!(
            verify_chain_for_role(
                &srv_only_chain,
                std::slice::from_ref(&root),
                PeerCertRole::Client,
                fixture_now(),
            ),
            Err(PeerTlsError::ChainVerificationFailed)
        );

        // 4. CA with URI name constraint refused by webpki (negative test + positive control).
        let uri_nc_ca = load_cert("ca-uri-name-constraint.pem");
        let leaf_via_uri_nc = load_cert("node-1-via-uri-nc-ca.pem");
        validate_trust_anchor(&uri_nc_ca, fixture_now())
            .expect("URI NC CA satisfies anchor profile");
        validate_leaf_profile(&leaf_via_uri_nc, None, fixture_now())
            .expect("leaf signed by URI NC CA satisfies leaf profile");

        assert_eq!(
            verify_chain_for_role(
                std::slice::from_ref(&leaf_via_uri_nc),
                std::slice::from_ref(&uri_nc_ca),
                PeerCertRole::Server,
                fixture_now(),
            ),
            Err(PeerTlsError::ChainVerificationFailed)
        );
        assert_eq!(
            verify_chain_for_role(
                std::slice::from_ref(&leaf_via_uri_nc),
                std::slice::from_ref(&uri_nc_ca),
                PeerCertRole::Client,
                fixture_now(),
            ),
            Err(PeerTlsError::ChainVerificationFailed)
        );

        // Positive control: the exact same leaf and exact same trust anchor key/subject pass
        // webpki verification in both roles once `name_constraints` is stripped, while keeping
        // `name_constraints` fails specifically with `NameConstraintViolation`.
        let supported_algs =
            rustls::crypto::ring::default_provider().signature_verification_algorithms;
        let end_entity = webpki::EndEntityCert::try_from(&leaf_via_uri_nc).unwrap();
        let nc_ta = webpki::anchor_from_trusted_cert(&uri_nc_ca)
            .unwrap()
            .to_owned();
        assert!(
            nc_ta.name_constraints.is_some(),
            "ca-uri-name-constraint.pem must carry nameConstraints"
        );
        for usage in [
            webpki::KeyUsage::server_auth(),
            webpki::KeyUsage::client_auth(),
        ] {
            let err = end_entity
                .verify_for_usage(
                    supported_algs.all,
                    std::slice::from_ref(&nc_ta),
                    &[],
                    fixture_now(),
                    usage,
                    None,
                    None,
                )
                .err()
                .expect("URI name constraint must fail");
            assert_eq!(
                err,
                webpki::Error::NameConstraintViolation,
                "URI name constraint must fail specifically with NameConstraintViolation"
            );
        }

        let mut control_ta = nc_ta;
        control_ta.name_constraints = None;
        for usage in [
            webpki::KeyUsage::server_auth(),
            webpki::KeyUsage::client_auth(),
        ] {
            end_entity
                .verify_for_usage(
                    supported_algs.all,
                    std::slice::from_ref(&control_ta),
                    &[],
                    fixture_now(),
                    usage,
                    None,
                    None,
                )
                .expect("exact same leaf and CA without nameConstraints must pass");
        }
    }

    #[test]
    fn peer_server_cert_verifier_rejects_untrusted_and_expired_directly() {
        let root = load_cert("root-ca.pem");
        let other_root = load_cert("other-root-ca.pem");
        let node1 = load_cert("node-1.pem");
        let server_name = dummy_server_name();

        let trusted_verifier = PeerServerCertVerifier::new(
            build_root_cert_store(std::slice::from_ref(&root), fixture_now()).unwrap(),
        );
        trusted_verifier
            .verify_server_cert(&node1, &[], &server_name, &[], fixture_now())
            .expect("trusted root at valid time must succeed");

        // Untrusted root must fail.
        let untrusted_verifier = PeerServerCertVerifier::new(
            build_root_cert_store(std::slice::from_ref(&other_root), fixture_now()).unwrap(),
        );
        assert!(
            untrusted_verifier
                .verify_server_cert(&node1, &[], &server_name, &[], fixture_now())
                .is_err(),
            "PeerServerCertVerifier must reject leaf signed by untrusted root"
        );

        // Expired leaf must fail even against the trusted root.
        let expired_now = UnixTime::since_unix_epoch(Duration::from_secs(AFTER_LEAF_WINDOW_SECS));
        assert!(
            trusted_verifier
                .verify_server_cert(&node1, &[], &server_name, &[], expired_now)
                .is_err(),
            "PeerServerCertVerifier must reject expired leaf"
        );
    }

    #[test]
    fn anchor_profile_and_time_validity() {
        let root = load_cert("root-ca.pem");
        validate_trust_anchor(&root, fixture_now()).expect("valid root CA");

        // Time bounds evaluated at parameter `now`.
        assert_eq!(
            validate_trust_anchor(
                &root,
                UnixTime::since_unix_epoch(Duration::from_secs(BEFORE_FIXTURE_WINDOW_SECS))
            ),
            Err(PeerTlsError::AnchorNotYetValid)
        );
        assert_eq!(
            validate_trust_anchor(
                &root,
                UnixTime::since_unix_epoch(Duration::from_secs(AFTER_ROOT_WINDOW_SECS))
            ),
            Err(PeerTlsError::AnchorExpired)
        );

        // Missing CA:TRUE or keyCertSign refused.
        assert_eq!(
            validate_trust_anchor(&load_cert("non-ca-anchor.pem"), fixture_now()),
            Err(PeerTlsError::InvalidTrustAnchor)
        );
        assert_eq!(
            validate_trust_anchor(&load_cert("ca-no-keycertsign.pem"), fixture_now()),
            Err(PeerTlsError::InvalidTrustAnchor)
        );

        // Bundle cardinality bounds: 0 refused, 16 accepted, 17 refused.
        assert_eq!(
            build_root_cert_store(&[], fixture_now()).unwrap_err(),
            PeerTlsError::EmptyTrustBundle
        );
        let sixteen: Vec<_> = (0..MAX_TRUST_ANCHORS).map(|_| root.clone()).collect();
        assert_eq!(
            build_root_cert_store(&sixteen, fixture_now())
                .expect("16 anchors accepted")
                .len(),
            MAX_TRUST_ANCHORS
        );
        let seventeen: Vec<_> = (0..=MAX_TRUST_ANCHORS).map(|_| root.clone()).collect();
        assert_eq!(
            build_root_cert_store(&seventeen, fixture_now()).unwrap_err(),
            PeerTlsError::TooManyTrustAnchors
        );
    }

    #[test]
    fn leaf_eku_key_usage_lifetime_and_time_bounds() {
        // EKU refusals: server-only, client-only, absent.
        assert_eq!(
            validate_leaf_profile(&load_cert("leaf-server-only-eku.pem"), None, fixture_now()),
            Err(PeerTlsError::MissingRequiredExtendedKeyUsage)
        );
        assert_eq!(
            validate_leaf_profile(&load_cert("leaf-client-only-eku.pem"), None, fixture_now()),
            Err(PeerTlsError::MissingRequiredExtendedKeyUsage)
        );
        assert_eq!(
            validate_leaf_profile(&load_cert("leaf-no-eku.pem"), None, fixture_now()),
            Err(PeerTlsError::MissingExtendedKeyUsage)
        );

        // Missing digitalSignature keyUsage refused.
        assert_eq!(
            validate_leaf_profile(
                &load_cert("leaf-no-digital-signature.pem"),
                None,
                fixture_now()
            ),
            Err(PeerTlsError::MissingDigitalSignatureKeyUsage)
        );

        // Over 90 days (90d + 1s) refused; exact 90 days accepted.
        assert_eq!(
            validate_leaf_profile(&load_cert("leaf-over-90d.pem"), None, fixture_now()),
            Err(PeerTlsError::LeafLifetimeExceedsLimit)
        );
        let node1 = load_cert("node-1.pem");
        let leaf =
            validate_leaf_profile(&node1, None, fixture_now()).expect("exact 90-day leaf accepted");
        assert_eq!(
            (leaf.not_after_unix_secs - leaf.not_before_unix_secs) as u64,
            MAX_LEAF_LIFETIME_SECS
        );

        // Leaf not-yet-valid and expired evaluated at `now`.
        assert_eq!(
            validate_leaf_profile(
                &node1,
                None,
                UnixTime::since_unix_epoch(Duration::from_secs(BEFORE_FIXTURE_WINDOW_SECS))
            ),
            Err(PeerTlsError::LeafNotYetValid)
        );
        assert_eq!(
            validate_leaf_profile(
                &node1,
                None,
                UnixTime::since_unix_epoch(Duration::from_secs(AFTER_LEAF_WINDOW_SECS))
            ),
            Err(PeerTlsError::LeafExpired)
        );

        // CA cert passed as leaf refused.
        assert_eq!(
            validate_leaf_profile(&load_cert("root-ca.pem"), None, fixture_now()),
            Err(PeerTlsError::LeafIsCa)
        );
    }

    #[derive(Debug)]
    struct UnknownPublicKeySigningKey(Arc<dyn SigningKey>);

    impl SigningKey for UnknownPublicKeySigningKey {
        fn choose_scheme(&self, offered: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
            self.0.choose_scheme(offered)
        }

        fn algorithm(&self) -> SignatureAlgorithm {
            self.0.algorithm()
        }

        fn public_key(&self) -> Option<SubjectPublicKeyInfoDer<'_>> {
            None
        }
    }

    #[test]
    fn keys_match_positive_mismatch_and_unknown_refused() {
        let provider = rustls::crypto::ring::default_provider();
        let node1_cert = load_cert("node-1.pem");
        let node1_key = provider
            .key_provider
            .load_private_key(load_key("node-1-key.pem"))
            .unwrap();
        let node2_key = provider
            .key_provider
            .load_private_key(load_key("node-2-key.pem"))
            .unwrap();

        // Matching pair succeeds.
        let matching = CertifiedKey::new(vec![node1_cert.clone()], Arc::clone(&node1_key));
        verify_keys_match(&matching).expect("matching key pair succeeds");

        // Mismatched pair refused.
        let mismatched = CertifiedKey::new(vec![node1_cert.clone()], node2_key);
        assert_eq!(
            verify_keys_match(&mismatched),
            Err(PeerTlsError::KeyMismatch)
        );

        // Unknown result from keys_match() treated as hard refusal.
        let unknown_key: Arc<dyn SigningKey> = Arc::new(UnknownPublicKeySigningKey(node1_key));
        let unknown = CertifiedKey::new(vec![node1_cert.clone()], Arc::clone(&unknown_key));
        assert!(matches!(
            unknown.keys_match(),
            Err(rustls::Error::InconsistentKeys(
                rustls::InconsistentKeys::Unknown
            ))
        ));
        assert_eq!(
            verify_keys_match(&unknown),
            Err(PeerTlsError::KeyMatchUnknown)
        );

        // Also refused end-to-end by validate_local_material_with_signing_key.
        let root = load_cert("root-ca.pem");
        assert_eq!(
            validate_local_material_with_signing_key(
                vec![node1_cert],
                unknown_key,
                &[root],
                "prod-cluster",
                1,
                None,
                fixture_now(),
            )
            .unwrap_err(),
            PeerTlsError::KeyMatchUnknown
        );
    }

    #[test]
    fn local_material_requires_suitability_in_both_roles() {
        let root = load_cert("root-ca.pem");

        // Direct root and intermediate-without-EKU both succeed in both roles.
        let _ = load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
        let _ = load_material(
            &["node-1-via-int-no-eku.pem", "intermediate-no-eku.pem"],
            "node-1-via-int-no-eku-key.pem",
            "prod-cluster",
            1,
            None,
        );

        // Role-restricted intermediate (serverAuth only) passes server role but fails client
        // role, so validate_local_material must refuse it.
        let res = validate_local_material(
            vec![
                load_cert("node-1-via-int-server-only.pem"),
                load_cert("intermediate-server-only.pem"),
            ],
            load_key("node-1-key.pem"),
            std::slice::from_ref(&root),
            "prod-cluster",
            1,
            None,
            fixture_now(),
        );
        assert_eq!(res.unwrap_err(), PeerTlsError::ChainVerificationFailed);

        // Mismatched local node ID or cluster refused.
        let wrong_node = validate_local_material(
            vec![load_cert("node-1.pem")],
            load_key("node-1-key.pem"),
            std::slice::from_ref(&root),
            "prod-cluster",
            2,
            None,
            fixture_now(),
        );
        assert_eq!(wrong_node.unwrap_err(), PeerTlsError::NodeIdMismatch);

        let wrong_cluster = validate_local_material(
            vec![load_cert("node-1.pem")],
            load_key("node-1-key.pem"),
            &[root],
            "other-cluster",
            1,
            None,
            fixture_now(),
        );
        assert_eq!(wrong_cluster.unwrap_err(), PeerTlsError::ClusterMismatch);
    }

    // -------------------------------------------------------------------------
    // Loopback mutual TLS 1.3 handshake tests (§8.1, §14 11a)
    // -------------------------------------------------------------------------

    fn expired_time_provider() -> Arc<dyn TimeProvider> {
        Arc::new(FixedTimeProvider(UnixTime::since_unix_epoch(
            Duration::from_secs(AFTER_LEAF_WINDOW_SECS),
        )))
    }

    #[derive(Debug, PartialEq, Eq)]
    enum HarnessError {
        Handshake,
        Authorize(PeerTlsError),
        Io,
    }

    /// Runs the server side of a loopback test connection through TLS accept,
    /// `authorize_tls_connection`, and—only when both succeed—post-handshake application
    /// dispatch (`read_exact(4)` -> increment `dispatched` -> write `"pong"`).
    #[allow(clippy::too_many_arguments)]
    async fn run_server_dispatch_harness(
        tcp: TcpStream,
        server_cfg: Arc<ServerConfig>,
        channel: PeerChannel,
        expectation: PeerAuthExpectation,
        material_generation: u64,
        local_leaf_not_after: i64,
        now: UnixTime,
        dispatched: Arc<AtomicUsize>,
    ) -> Result<(TlsStreamAuth, [u8; 4]), HarnessError> {
        let mut tls = TlsAcceptor::from(server_cfg)
            .accept(tcp)
            .await
            .map_err(|_| HarnessError::Handshake)?;
        let auth = authorize_tls_connection(
            tls.get_ref().1,
            channel,
            &expectation,
            material_generation,
            local_leaf_not_after,
            now,
        )
        .map_err(HarnessError::Authorize)?;
        let mut buf = [0u8; 4];
        tls.read_exact(&mut buf)
            .await
            .map_err(|_| HarnessError::Io)?;
        dispatched.fetch_add(1, Ordering::SeqCst);
        tls.write_all(b"pong").await.map_err(|_| HarnessError::Io)?;
        tls.flush().await.map_err(|_| HarnessError::Io)?;
        Ok((auth, buf))
    }

    /// Runs the client side of a loopback test connection through TLS connect,
    /// `authorize_tls_connection`, and—only when both succeed—post-handshake application
    /// dispatch (increment `dispatched` -> write `"ping"` -> read `"pong"`).
    #[allow(clippy::too_many_arguments)]
    async fn run_client_dispatch_harness(
        addr: std::net::SocketAddr,
        client_cfg: Arc<ClientConfig>,
        channel: PeerChannel,
        expectation: PeerAuthExpectation,
        material_generation: u64,
        local_leaf_not_after: i64,
        now: UnixTime,
        dispatched: Arc<AtomicUsize>,
    ) -> Result<(TlsStreamAuth, [u8; 4]), HarnessError> {
        let tcp = TcpStream::connect(addr)
            .await
            .map_err(|_| HarnessError::Io)?;
        let mut tls = TlsConnector::from(client_cfg)
            .connect(dummy_server_name(), tcp)
            .await
            .map_err(|_| HarnessError::Handshake)?;
        let auth = authorize_tls_connection(
            tls.get_ref().1,
            channel,
            &expectation,
            material_generation,
            local_leaf_not_after,
            now,
        )
        .map_err(HarnessError::Authorize)?;
        dispatched.fetch_add(1, Ordering::SeqCst);
        tls.write_all(b"ping").await.map_err(|_| HarnessError::Io)?;
        tls.flush().await.map_err(|_| HarnessError::Io)?;
        let mut reply = [0u8; 4];
        tls.read_exact(&mut reply)
            .await
            .map_err(|_| HarnessError::Io)?;
        Ok((auth, reply))
    }

    #[tokio::test]
    async fn loopback_mtls13_happy_path_peer_and_forward_and_intermediate_chain() {
        // Positive control for the loopback dispatch harness: both server_dispatched and
        // client_dispatched must increment to 1 on every authorized handshake.
        for (channel, server_chain, server_key) in [
            (PeerChannel::Peer, &["node-1.pem"][..], "node-1-key.pem"),
            (PeerChannel::Forward, &["node-1.pem"][..], "node-1-key.pem"),
            (
                PeerChannel::Peer,
                &["node-1-via-int-no-eku.pem", "intermediate-no-eku.pem"][..],
                "node-1-via-int-no-eku-key.pem",
            ),
        ] {
            let server_mat = load_material(server_chain, server_key, "prod-cluster", 1, None);
            let client_mat =
                load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);

            let server_cfg =
                build_server_config_with_time_provider(&server_mat, channel, fixed_time_provider())
                    .unwrap();
            let client_cfg =
                build_client_config_with_time_provider(&client_mat, channel, fixed_time_provider())
                    .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server_leaf_na = server_mat.leaf_not_after_unix_secs;
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);

            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let (auth, buf) = run_server_dispatch_harness(
                    tcp,
                    server_cfg,
                    channel,
                    exp,
                    7,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await
                .expect("authorized server dispatch must succeed");
                assert_eq!(&buf, b"ping");
                assert_eq!(
                    StreamAuth::Tls(auth.clone()),
                    StreamAuth::Tls(TlsStreamAuth {
                        peer: PeerIdentity {
                            cluster: "prod-cluster".to_owned(),
                            node_id: 2,
                        },
                        channel,
                        material_generation: 7,
                        earliest_not_after_unix_secs: auth.earliest_not_after_unix_secs,
                    })
                );
            });

            let client_dispatched = Arc::new(AtomicUsize::new(0));
            let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
            let (auth, reply) = run_client_dispatch_harness(
                addr,
                client_cfg,
                channel,
                exp,
                3,
                client_mat.leaf_not_after_unix_secs,
                fixture_now(),
                Arc::clone(&client_dispatched),
            )
            .await
            .expect("authorized client dispatch must succeed");
            assert_eq!(auth.peer.node_id, 1);
            assert_eq!(auth.channel, channel);
            assert_eq!(&reply, b"pong");

            server_task.await.unwrap();
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 1);
            assert_eq!(client_dispatched.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn loopback_untrusted_root_refused_both_directions_and_nothing_dispatched() {
        let other_root_store =
            build_root_cert_store(&[load_cert("other-root-ca.pem")], fixture_now()).unwrap();

        // Direction 1: client verifier rooted only in other-root-ca -> server's root-ca leaf
        // must be rejected by PeerServerCertVerifier::verify_server_cert during connect.
        {
            let server_mat =
                load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
            let mut client_mat =
                load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);
            client_mat.roots = Arc::clone(&other_root_store);

            let server_cfg = build_server_config_with_time_provider(
                &server_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let client_cfg = build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);
            let server_leaf_na = server_mat.leaf_not_after_unix_secs;

            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let res = run_server_dispatch_harness(
                    tcp,
                    server_cfg,
                    PeerChannel::Peer,
                    exp,
                    1,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await;
                assert!(
                    res.is_err(),
                    "server must not complete dispatch when client rejects untrusted server cert"
                );
            });

            let client_dispatched = Arc::new(AtomicUsize::new(0));
            let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
            let client_res = run_client_dispatch_harness(
                addr,
                client_cfg,
                PeerChannel::Peer,
                exp,
                1,
                client_mat.leaf_not_after_unix_secs,
                fixture_now(),
                Arc::clone(&client_dispatched),
            )
            .await;
            assert_eq!(
                client_res.unwrap_err(),
                HarnessError::Handshake,
                "client PeerServerCertVerifier must reject server leaf signed by untrusted root"
            );

            server_task.await.unwrap();
            assert_eq!(client_dispatched.load(Ordering::SeqCst), 0);
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }

        // Direction 2 (mirror): server client-verifier rooted only in other-root-ca -> client's
        // root-ca leaf must be rejected by WebPkiClientVerifier during accept.
        {
            let mut server_mat =
                load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
            server_mat.roots = other_root_store;
            let client_mat =
                load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);

            let server_cfg = build_server_config_with_time_provider(
                &server_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let client_cfg = build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);
            let server_leaf_na = server_mat.leaf_not_after_unix_secs;

            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let res = run_server_dispatch_harness(
                    tcp,
                    server_cfg,
                    PeerChannel::Peer,
                    exp,
                    1,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await;
                assert_eq!(
                    res.unwrap_err(),
                    HarnessError::Handshake,
                    "server WebPkiClientVerifier must reject client leaf signed by untrusted root"
                );
            });

            // Even if client finishes its TLS 1.3 flight and writes bytes, server rejects at
            // accept and discards them unread; client receives no reply.
            let client_dispatched = Arc::new(AtomicUsize::new(0));
            let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
            let client_res = run_client_dispatch_harness(
                addr,
                client_cfg,
                PeerChannel::Peer,
                exp,
                1,
                client_mat.leaf_not_after_unix_secs,
                fixture_now(),
                client_dispatched,
            )
            .await;
            assert!(
                client_res.is_err(),
                "client must receive no reply when server rejects untrusted client cert"
            );

            server_task.await.unwrap();
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn loopback_expired_leaf_refused_both_sides_and_nothing_dispatched() {
        let server_mat = load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
        let client_mat = load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);

        // Side 1: client TimeProvider is AFTER_LEAF_WINDOW_SECS while server is in-window ->
        // client PeerServerCertVerifier must reject the expired server leaf at handshake.
        {
            let server_cfg = build_server_config_with_time_provider(
                &server_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let client_cfg = build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                expired_time_provider(),
            )
            .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);
            let server_leaf_na = server_mat.leaf_not_after_unix_secs;

            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let res = run_server_dispatch_harness(
                    tcp,
                    server_cfg,
                    PeerChannel::Peer,
                    exp,
                    1,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await;
                assert!(
                    res.is_err(),
                    "server must not dispatch on expired-leaf refusal"
                );
            });

            let client_dispatched = Arc::new(AtomicUsize::new(0));
            let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
            let client_res = run_client_dispatch_harness(
                addr,
                client_cfg,
                PeerChannel::Peer,
                exp,
                1,
                client_mat.leaf_not_after_unix_secs,
                fixture_now(),
                Arc::clone(&client_dispatched),
            )
            .await;
            assert_eq!(
                client_res.unwrap_err(),
                HarnessError::Handshake,
                "client PeerServerCertVerifier must reject expired server leaf at handshake"
            );

            server_task.await.unwrap();
            assert_eq!(client_dispatched.load(Ordering::SeqCst), 0);
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }

        // Side 2: server TimeProvider is AFTER_LEAF_WINDOW_SECS while client is in-window ->
        // server WebPkiClientVerifier must reject the expired client leaf at handshake.
        {
            let server_cfg = build_server_config_with_time_provider(
                &server_mat,
                PeerChannel::Peer,
                expired_time_provider(),
            )
            .unwrap();
            let client_cfg = build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);
            let server_leaf_na = server_mat.leaf_not_after_unix_secs;

            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let res = run_server_dispatch_harness(
                    tcp,
                    server_cfg,
                    PeerChannel::Peer,
                    exp,
                    1,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await;
                assert_eq!(
                    res.unwrap_err(),
                    HarnessError::Handshake,
                    "server WebPkiClientVerifier must reject expired client leaf at handshake"
                );
            });

            let client_dispatched = Arc::new(AtomicUsize::new(0));
            let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
            let client_res = run_client_dispatch_harness(
                addr,
                client_cfg,
                PeerChannel::Peer,
                exp,
                1,
                client_mat.leaf_not_after_unix_secs,
                fixture_now(),
                client_dispatched,
            )
            .await;
            assert!(
                client_res.is_err(),
                "client must receive no reply when server rejects expired client leaf"
            );

            server_task.await.unwrap();
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn loopback_identity_mismatch_dialed_node_n_server_presents_node_m() {
        // Server presents valid node 1 (M = 1), client dials expecting node 3 (N = 3).
        // Client must fail post-handshake authorization with NodeIdMismatch, write nothing,
        // and neither side may dispatch.
        let server_mat = load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
        let client_mat = load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);

        let server_cfg = build_server_config_with_time_provider(
            &server_mat,
            PeerChannel::Peer,
            fixed_time_provider(),
        )
        .unwrap();
        let client_cfg = build_client_config_with_time_provider(
            &client_mat,
            PeerChannel::Peer,
            fixed_time_provider(),
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_dispatched = Arc::new(AtomicUsize::new(0));
        let server_dispatched_task = Arc::clone(&server_dispatched);
        let server_leaf_na = server_mat.leaf_not_after_unix_secs;

        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
            let res = run_server_dispatch_harness(
                tcp,
                server_cfg,
                PeerChannel::Peer,
                exp,
                1,
                server_leaf_na,
                fixture_now(),
                server_dispatched_task,
            )
            .await;
            assert_eq!(
                res.unwrap_err(),
                HarnessError::Io,
                "server must observe EOF with zero application bytes when client rejects identity"
            );
        });

        let client_dispatched = Arc::new(AtomicUsize::new(0));
        let exp = PeerAuthExpectation::exact_node("prod-cluster", 3, None).unwrap();
        let client_res = run_client_dispatch_harness(
            addr,
            client_cfg,
            PeerChannel::Peer,
            exp,
            1,
            client_mat.leaf_not_after_unix_secs,
            fixture_now(),
            Arc::clone(&client_dispatched),
        )
        .await;
        assert_eq!(
            client_res.unwrap_err(),
            HarnessError::Authorize(PeerTlsError::NodeIdMismatch)
        );

        server_task.await.unwrap();
        assert_eq!(client_dispatched.load(Ordering::SeqCst), 0);
        assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn loopback_wrong_alpn_refused_and_nothing_dispatched() {
        let server_mat = load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
        let client_mat = load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);

        let server_cfg = build_server_config_with_time_provider(
            &server_mat,
            PeerChannel::Peer,
            fixed_time_provider(),
        )
        .unwrap();
        // Client offers Forward ALPN while server requires Peer ALPN.
        let client_cfg = build_client_config_with_time_provider(
            &client_mat,
            PeerChannel::Forward,
            fixed_time_provider(),
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_dispatched = Arc::new(AtomicUsize::new(0));
        let server_dispatched_task = Arc::clone(&server_dispatched);
        let server_leaf_na = server_mat.leaf_not_after_unix_secs;

        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
            let res = run_server_dispatch_harness(
                tcp,
                server_cfg,
                PeerChannel::Peer,
                exp,
                1,
                server_leaf_na,
                fixture_now(),
                server_dispatched_task,
            )
            .await;
            assert_eq!(
                res.unwrap_err(),
                HarnessError::Handshake,
                "server must reject wrong ALPN"
            );
        });

        let client_dispatched = Arc::new(AtomicUsize::new(0));
        let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
        let res = run_client_dispatch_harness(
            addr,
            client_cfg,
            PeerChannel::Forward,
            exp,
            1,
            client_mat.leaf_not_after_unix_secs,
            fixture_now(),
            Arc::clone(&client_dispatched),
        )
        .await;
        assert_eq!(
            res.unwrap_err(),
            HarnessError::Handshake,
            "client must see ALPN rejection"
        );

        server_task.await.unwrap();
        assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        assert_eq!(client_dispatched.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn loopback_missing_alpn_refused_both_directions_and_nothing_dispatched() {
        let server_mat = load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
        let client_mat = load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);

        // Direction 1: client sends NO ALPN -> server refuses in authorize_tls_connection and dispatches nothing.
        {
            let server_cfg = build_server_config_with_time_provider(
                &server_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let mut raw_client = (*build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap())
            .clone();
            raw_client.alpn_protocols.clear();
            let client_cfg = Arc::new(raw_client);

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);
            let server_leaf_na = server_mat.leaf_not_after_unix_secs;

            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let res = run_server_dispatch_harness(
                    tcp,
                    server_cfg,
                    PeerChannel::Peer,
                    exp,
                    1,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await;
                assert_eq!(
                    res.unwrap_err(),
                    HarnessError::Authorize(PeerTlsError::MissingAlpn)
                );
            });

            let tcp = TcpStream::connect(addr).await.unwrap();
            let connector = TlsConnector::from(client_cfg);
            if let Ok(mut tls) = connector.connect(dummy_server_name(), tcp).await {
                // Even if the client writes bytes in TLS 1.3 before server drops, server dispatches nothing.
                let _ = tls.write_all(b"ping").await;
                let _ = tls.flush().await;
            }
            server_task.await.unwrap();
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }

        // Direction 2: server sends NO ALPN -> client refuses in authorize_tls_connection and dispatches nothing.
        {
            let mut raw_server = (*build_server_config_with_time_provider(
                &server_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap())
            .clone();
            raw_server.alpn_protocols.clear();
            let server_cfg = Arc::new(raw_server);
            let client_cfg = build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);
            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                if let Ok(mut tls) = TlsAcceptor::from(server_cfg).accept(tcp).await {
                    let mut buf = [0u8; 4];
                    if tls.read_exact(&mut buf).await.is_ok() {
                        server_dispatched_task.fetch_add(1, Ordering::SeqCst);
                    }
                }
            });

            let client_dispatched = Arc::new(AtomicUsize::new(0));
            let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
            let res = run_client_dispatch_harness(
                addr,
                client_cfg,
                PeerChannel::Peer,
                exp,
                1,
                client_mat.leaf_not_after_unix_secs,
                fixture_now(),
                Arc::clone(&client_dispatched),
            )
            .await;
            assert_eq!(
                res.unwrap_err(),
                HarnessError::Authorize(PeerTlsError::MissingAlpn)
            );
            server_task.await.unwrap();
            assert_eq!(client_dispatched.load(Ordering::SeqCst), 0);
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }
    }

    /// Minimal wire-valid TLS 1.2-only ClientHello (legacy_version 0x0303, ECDHE-ECDSA-AES128-GCM,
    /// ALPN opendb-peer/1, no supported_versions extension).
    fn tls12_only_client_hello() -> Vec<u8> {
        let mut body = Vec::new();
        // client_version = TLS 1.2 (0x0303)
        body.extend_from_slice(&[0x03, 0x03]);
        // random (32 bytes)
        body.extend_from_slice(&[0x42; 32]);
        // session_id (0 bytes)
        body.push(0x00);
        // cipher_suites: TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256 (0xc0, 0x2b)
        body.extend_from_slice(&[0x00, 0x02, 0xc0, 0x2b]);
        // compression_methods: null (0x00)
        body.extend_from_slice(&[0x01, 0x00]);
        // extensions: ALPN = opendb-peer/1 (no supported_versions => TLS 1.2 only)
        let mut alpn_ext = Vec::new();
        let proto = ALPN_PEER_V1;
        let list_len = (1 + proto.len()) as u16;
        alpn_ext.extend_from_slice(&[0x00, 0x10]); // ext type ALPN
        alpn_ext.extend_from_slice(&(2 + list_len).to_be_bytes());
        alpn_ext.extend_from_slice(&list_len.to_be_bytes());
        alpn_ext.push(proto.len() as u8);
        alpn_ext.extend_from_slice(proto);
        body.extend_from_slice(&(alpn_ext.len() as u16).to_be_bytes());
        body.extend_from_slice(&alpn_ext);

        let mut handshake = Vec::new();
        handshake.push(0x01); // HandshakeType::ClientHello
        let hs_len = body.len() as u32;
        handshake.extend_from_slice(&hs_len.to_be_bytes()[1..4]);
        handshake.extend_from_slice(&body);

        let mut record = Vec::new();
        record.push(0x16); // ContentType::Handshake
        record.extend_from_slice(&[0x03, 0x03]); // TLS 1.2 record version
        record.extend_from_slice(&(handshake.len() as u16).to_be_bytes());
        record.extend_from_slice(&handshake);
        record
    }

    /// Minimal wire-valid TLS 1.2-only ServerHello (server_version 0x0303, no supported_versions).
    fn tls12_only_server_hello() -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&[0x03, 0x03]); // server_version = TLS 1.2
        body.extend_from_slice(&[0x24; 32]); // random
        body.push(0x00); // session_id
        body.extend_from_slice(&[0xc0, 0x2b]); // TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
        body.push(0x00); // compression method null
        body.extend_from_slice(&[0x00, 0x00]); // empty extensions

        let mut handshake = Vec::new();
        handshake.push(0x02); // HandshakeType::ServerHello
        let hs_len = body.len() as u32;
        handshake.extend_from_slice(&hs_len.to_be_bytes()[1..4]);
        handshake.extend_from_slice(&body);

        let mut record = Vec::new();
        record.push(0x16);
        record.extend_from_slice(&[0x03, 0x03]);
        record.extend_from_slice(&(handshake.len() as u16).to_be_bytes());
        record.extend_from_slice(&handshake);
        record
    }

    #[tokio::test]
    async fn loopback_tls12_only_refused_both_ends_and_nothing_dispatched() {
        // Server refuses TLS 1.2-only ClientHello.
        {
            let server_mat =
                load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
            let server_cfg = build_server_config_with_time_provider(
                &server_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);

            let server_leaf_na = server_mat.leaf_not_after_unix_secs;
            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let res = run_server_dispatch_harness(
                    tcp,
                    server_cfg,
                    PeerChannel::Peer,
                    exp,
                    1,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await;
                assert_eq!(
                    res.unwrap_err(),
                    HarnessError::Handshake,
                    "server must refuse TLS 1.2-only ClientHello"
                );
            });

            let mut client_tcp = TcpStream::connect(addr).await.unwrap();
            client_tcp
                .write_all(&tls12_only_client_hello())
                .await
                .unwrap();
            client_tcp.flush().await.unwrap();
            let mut alert = [0u8; 64];
            let n = client_tcp.read(&mut alert).await.unwrap_or(0);
            // Server sends a TLS fatal alert (content type 0x15) or closes immediately.
            if n > 0 {
                assert_eq!(alert[0], 0x15, "expected TLS alert record");
            }
            server_task.await.unwrap();
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }

        // Client refuses TLS 1.2-only ServerHello.
        {
            let client_mat =
                load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);
            let client_cfg = build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server_task = tokio::spawn(async move {
                let (mut tcp, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = tcp.read(&mut buf).await;
                let _ = tcp.write_all(&tls12_only_server_hello()).await;
                let _ = tcp.flush().await;
            });

            let client_dispatched = Arc::new(AtomicUsize::new(0));
            let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
            let res = run_client_dispatch_harness(
                addr,
                client_cfg,
                PeerChannel::Peer,
                exp,
                1,
                client_mat.leaf_not_after_unix_secs,
                fixture_now(),
                Arc::clone(&client_dispatched),
            )
            .await;
            assert_eq!(
                res.unwrap_err(),
                HarnessError::Handshake,
                "client must refuse TLS 1.2-only ServerHello"
            );
            server_task.await.unwrap();
            assert_eq!(client_dispatched.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn loopback_no_client_certificate_refused_and_nothing_dispatched() {
        let server_mat = load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
        let server_cfg = build_server_config_with_time_provider(
            &server_mat,
            PeerChannel::Peer,
            fixed_time_provider(),
        )
        .unwrap();

        // Client presents NO client certificate.
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = Arc::new(PeerServerCertVerifier::new(Arc::clone(&server_mat.roots)));
        let mut no_cert_client =
            ClientConfig::builder_with_details(provider, fixed_time_provider())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .dangerous()
                .with_custom_certificate_verifier(verifier)
                .with_no_client_auth();
        no_cert_client.enable_sni = false;
        no_cert_client.alpn_protocols = vec![ALPN_PEER_V1.to_vec()];
        let client_cfg = Arc::new(no_cert_client);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_dispatched = Arc::new(AtomicUsize::new(0));
        let server_dispatched_task = Arc::clone(&server_dispatched);

        let server_leaf_na = server_mat.leaf_not_after_unix_secs;
        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
            let res = run_server_dispatch_harness(
                tcp,
                server_cfg,
                PeerChannel::Peer,
                exp,
                1,
                server_leaf_na,
                fixture_now(),
                server_dispatched_task,
            )
            .await;
            assert_eq!(
                res.unwrap_err(),
                HarnessError::Handshake,
                "server must refuse client without certificate"
            );
        });

        let tcp = TcpStream::connect(addr).await.unwrap();
        let connector = TlsConnector::from(client_cfg);
        if let Ok(mut tls) = connector.connect(dummy_server_name(), tcp).await {
            // In TLS 1.3 a client can write before the server processes Certificate;
            // the server rejects the handshake and discards those bytes unread.
            let _ = tls.write_all(b"should-never-dispatch").await;
            let _ = tls.flush().await;
            let mut reply = [0u8; 8];
            let read_res = tls.read(&mut reply).await;
            assert!(
                read_res.is_err() || matches!(read_res, Ok(0)),
                "server must reject and close"
            );
        }

        server_task.await.unwrap();
        assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
    }

    #[derive(Debug)]
    struct ForgingSigner(Box<dyn Signer>);

    impl Signer for ForgingSigner {
        fn sign(&self, message: &[u8]) -> Result<Vec<u8>, rustls::Error> {
            let mut sig = self.0.sign(message)?;
            if let Some(last) = sig.last_mut() {
                *last ^= 0x01;
            }
            Ok(sig)
        }

        fn scheme(&self) -> SignatureScheme {
            self.0.scheme()
        }
    }

    #[derive(Debug)]
    struct ForgingSigningKey(Arc<dyn SigningKey>);

    impl SigningKey for ForgingSigningKey {
        fn choose_scheme(&self, offered: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
            self.0
                .choose_scheme(offered)
                .map(|s| Box::new(ForgingSigner(s)) as Box<dyn Signer>)
        }

        fn algorithm(&self) -> SignatureAlgorithm {
            self.0.algorithm()
        }

        fn public_key(&self) -> Option<SubjectPublicKeyInfoDer<'_>> {
            self.0.public_key()
        }
    }

    #[tokio::test]
    async fn loopback_forged_certificate_verify_refused_both_directions_and_nothing_dispatched() {
        let server_mat = load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
        let client_mat = load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);

        // Direction 1: Server sends forged CertificateVerify -> client rejects and dispatches nothing.
        {
            let mut forged_server_mat = server_mat.clone();
            let forged_ck = CertifiedKey::new(
                server_mat.certified_key.cert.clone(),
                Arc::new(ForgingSigningKey(Arc::clone(&server_mat.certified_key.key))),
            );
            forged_server_mat.certified_key = Arc::new(forged_ck);

            let server_cfg = build_server_config_with_time_provider(
                &forged_server_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let client_cfg = build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let acceptor = TlsAcceptor::from(server_cfg);
                let _ = acceptor.accept(tcp).await;
            });

            let client_dispatched = Arc::new(AtomicUsize::new(0));
            let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
            let res = run_client_dispatch_harness(
                addr,
                client_cfg,
                PeerChannel::Peer,
                exp,
                1,
                client_mat.leaf_not_after_unix_secs,
                fixture_now(),
                Arc::clone(&client_dispatched),
            )
            .await;
            assert_eq!(
                res.unwrap_err(),
                HarnessError::Handshake,
                "client must reject forged server CertificateVerify"
            );
            server_task.await.unwrap();
            assert_eq!(client_dispatched.load(Ordering::SeqCst), 0);
        }

        // Direction 2: Client sends forged CertificateVerify -> server rejects and dispatches nothing.
        {
            let mut forged_client_mat = client_mat.clone();
            let forged_ck = CertifiedKey::new(
                client_mat.certified_key.cert.clone(),
                Arc::new(ForgingSigningKey(Arc::clone(&client_mat.certified_key.key))),
            );
            forged_client_mat.certified_key = Arc::new(forged_ck);

            let server_cfg = build_server_config_with_time_provider(
                &server_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let client_cfg = build_client_config_with_time_provider(
                &forged_client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);

            let server_leaf_na = server_mat.leaf_not_after_unix_secs;
            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let res = run_server_dispatch_harness(
                    tcp,
                    server_cfg,
                    PeerChannel::Peer,
                    exp,
                    1,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await;
                assert_eq!(
                    res.unwrap_err(),
                    HarnessError::Handshake,
                    "server must reject forged client CertificateVerify"
                );
            });

            let tcp = TcpStream::connect(addr).await.unwrap();
            let connector = TlsConnector::from(client_cfg);
            if let Ok(mut tls) = connector.connect(dummy_server_name(), tcp).await {
                let _ = tls.write_all(b"forged-client").await;
                let _ = tls.flush().await;
            }
            server_task.await.unwrap();
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn loopback_wrong_cluster_and_wrong_node_refused_before_dispatch() {
        let server_mat = load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
        let wrong_cluster_mat = load_material(
            &["leaf-wrong-cluster.pem"],
            "leaf-wrong-cluster-key.pem",
            "other-cluster",
            1,
            None,
        );

        // Wrong cluster: server rejects in authorize_tls_connection and dispatches nothing.
        {
            let server_cfg = build_server_config_with_time_provider(
                &server_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let client_cfg = build_client_config_with_time_provider(
                &wrong_cluster_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);
            let server_leaf_na = server_mat.leaf_not_after_unix_secs;

            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let res = run_server_dispatch_harness(
                    tcp,
                    server_cfg,
                    PeerChannel::Peer,
                    exp,
                    1,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await;
                assert_eq!(
                    res.unwrap_err(),
                    HarnessError::Authorize(PeerTlsError::ClusterMismatch)
                );
            });

            let tcp = TcpStream::connect(addr).await.unwrap();
            let connector = TlsConnector::from(client_cfg);
            if let Ok(mut tls) = connector.connect(dummy_server_name(), tcp).await {
                let _ = tls.write_all(b"ping").await;
                let _ = tls.flush().await;
            }
            server_task.await.unwrap();
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }

        // Wrong target node ID: client rejects in authorize_tls_connection and writes nothing.
        {
            let client_mat =
                load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);
            let server_cfg = build_server_config_with_time_provider(
                &server_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let client_cfg = build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);
            let server_leaf_na = server_mat.leaf_not_after_unix_secs;
            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let res = run_server_dispatch_harness(
                    tcp,
                    server_cfg,
                    PeerChannel::Peer,
                    exp,
                    1,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await;
                assert_eq!(res.unwrap_err(), HarnessError::Io);
            });

            let client_dispatched = Arc::new(AtomicUsize::new(0));
            let exp = PeerAuthExpectation::exact_node("prod-cluster", 99, None).unwrap();
            let res = run_client_dispatch_harness(
                addr,
                client_cfg,
                PeerChannel::Peer,
                exp,
                1,
                client_mat.leaf_not_after_unix_secs,
                fixture_now(),
                Arc::clone(&client_dispatched),
            )
            .await;
            assert_eq!(
                res.unwrap_err(),
                HarnessError::Authorize(PeerTlsError::NodeIdMismatch)
            );
            server_task.await.unwrap();
            assert_eq!(client_dispatched.load(Ordering::SeqCst), 0);
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }
    }

    // -------------------------------------------------------------------------
    // Resumption, tickets and early data disabled (§8.1, D-12, §14 11a)
    // -------------------------------------------------------------------------

    #[derive(Debug, Default)]
    struct SpyClientSessionStore {
        tls13_tickets_received: AtomicUsize,
        tls12_sessions_received: AtomicUsize,
    }

    impl ClientSessionStore for SpyClientSessionStore {
        fn set_kx_hint(&self, _server_name: ServerName<'static>, _group: NamedGroup) {}

        fn kx_hint(&self, _server_name: &ServerName<'_>) -> Option<NamedGroup> {
            None
        }

        fn set_tls12_session(
            &self,
            _server_name: ServerName<'static>,
            _value: Tls12ClientSessionValue,
        ) {
            self.tls12_sessions_received.fetch_add(1, Ordering::SeqCst);
        }

        fn tls12_session(&self, _server_name: &ServerName<'_>) -> Option<Tls12ClientSessionValue> {
            None
        }

        fn remove_tls12_session(&self, _server_name: &ServerName<'_>) {}

        fn insert_tls13_ticket(
            &self,
            _server_name: ServerName<'static>,
            _value: Tls13ClientSessionValue,
        ) {
            self.tls13_tickets_received.fetch_add(1, Ordering::SeqCst);
        }

        fn take_tls13_ticket(
            &self,
            _server_name: &ServerName<'static>,
        ) -> Option<Tls13ClientSessionValue> {
            None
        }
    }

    #[tokio::test]
    async fn resumption_tickets_and_early_data_are_disabled() {
        let server_mat = load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
        let client_mat = load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);

        // Verify default-time-provider constructors also disable everything.
        // These configs are inspected structurally only — never handshake committed fixture leaves
        // with DefaultTimeProvider because the fixture leaves expire on 2026-04-01T00:00:00Z.
        let default_server_cfg = build_server_config(&server_mat, PeerChannel::Peer).unwrap();
        let default_client_cfg = build_client_config(&client_mat, PeerChannel::Peer).unwrap();

        assert!(!default_client_cfg.enable_sni);
        assert!(!default_client_cfg.enable_early_data);
        assert_eq!(
            default_client_cfg.alpn_protocols,
            vec![ALPN_PEER_V1.to_vec()]
        );

        assert_eq!(default_server_cfg.send_tls13_tickets, 0);
        assert_eq!(default_server_cfg.max_early_data_size, 0);
        assert!(!default_server_cfg.ticketer.enabled());
        assert_eq!(default_server_cfg.ticketer.lifetime(), 0);
        assert!(default_server_cfg.ticketer.encrypt(b"secret").is_none());
        assert!(default_server_cfg.ticketer.decrypt(b"secret").is_none());
        assert!(!default_server_cfg.session_storage.can_cache());

        // Wire check 1: Spy client connects to our ServerConfig -> zero TLS 1.3 tickets emitted.
        let server_cfg = build_server_config_with_time_provider(
            &server_mat,
            PeerChannel::Peer,
            fixed_time_provider(),
        )
        .unwrap();
        let spy_store = Arc::new(SpyClientSessionStore::default());
        let mut spy_client = (*build_client_config_with_time_provider(
            &client_mat,
            PeerChannel::Peer,
            fixed_time_provider(),
        )
        .unwrap())
        .clone();
        spy_client.resumption = rustls::client::Resumption::store(Arc::clone(&spy_store) as _);
        let spy_client_cfg = Arc::new(spy_client);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_cfg_clone = Arc::clone(&server_cfg);
        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let acceptor = TlsAcceptor::from(server_cfg_clone);
            let mut tls = acceptor.accept(tcp).await.unwrap();
            assert_eq!(tls.get_ref().1.handshake_kind(), Some(HandshakeKind::Full));
            assert!(tls.get_mut().1.early_data().is_none());
            tls.write_all(b"ok").await.unwrap();
            tls.flush().await.unwrap();
        });

        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut tls = TlsConnector::from(spy_client_cfg)
            .connect(dummy_server_name(), tcp)
            .await
            .unwrap();
        let mut buf = [0u8; 2];
        tls.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ok");
        assert!(!tls.get_ref().1.is_early_data_accepted());
        server_task.await.unwrap();
        assert_eq!(spy_store.tls13_tickets_received.load(Ordering::SeqCst), 0);
        assert_eq!(spy_store.tls12_sessions_received.load(Ordering::SeqCst), 0);

        // Wire check 2: Our ClientConfig runs two handshakes against a server WITH tickets enabled
        // -> both handshakes are Full (never Resumed), proving client resumption is disabled.
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let client_verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::clone(&server_mat.roots),
            Arc::clone(&provider),
        )
        .build()
        .unwrap();
        let mut ticket_server = ServerConfig::builder_with_details(provider, fixed_time_provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_client_cert_verifier(client_verifier)
            .with_cert_resolver(Arc::new(SingleCertAndKey::from(Arc::clone(
                &server_mat.certified_key,
            ))));
        ticket_server.alpn_protocols = vec![ALPN_PEER_V1.to_vec()];
        ticket_server.send_tls13_tickets = 2;
        let ticket_server_cfg = Arc::new(ticket_server);

        let client_cfg = build_client_config_with_time_provider(
            &client_mat,
            PeerChannel::Peer,
            fixed_time_provider(),
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            for _ in 0..2 {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut tls = TlsAcceptor::from(Arc::clone(&ticket_server_cfg))
                    .accept(tcp)
                    .await
                    .unwrap();
                assert_eq!(
                    tls.get_ref().1.handshake_kind(),
                    Some(HandshakeKind::Full),
                    "client with resumption disabled must always perform a Full handshake"
                );
                tls.write_all(b"hi").await.unwrap();
                tls.flush().await.unwrap();
            }
        });

        for _ in 0..2 {
            let tcp = TcpStream::connect(addr).await.unwrap();
            let mut tls = TlsConnector::from(Arc::clone(&client_cfg))
                .connect(dummy_server_name(), tcp)
                .await
                .unwrap();
            assert_eq!(tls.get_ref().1.handshake_kind(), Some(HandshakeKind::Full));
            assert!(!tls.get_ref().1.is_early_data_accepted());
            let mut buf = [0u8; 2];
            tls.read_exact(&mut buf).await.unwrap();
        }
        server_task.await.unwrap();
    }

    // -------------------------------------------------------------------------
    // Malformed input never panics (§14 11a)
    // -------------------------------------------------------------------------

    #[test]
    fn malformed_der_and_uri_inputs_never_panic() {
        let root = load_cert("root-ca.pem");
        let valid_der = load_cert("node-1.pem").as_ref().to_vec();
        let exp = PeerAuthExpectation::same_cluster("prod-cluster", Some("opendb".into())).unwrap();

        let mut corpus: Vec<Vec<u8>> = vec![
            vec![],
            vec![0x00],
            vec![0x30, 0x00],
            vec![0x30, 0x84, 0xff, 0xff, 0xff, 0xff],
            vec![0x30, 0x80, 0x00, 0x00],
            vec![0xff; 64],
        ];
        // Trailing bytes after a valid DER cert must be rejected cleanly.
        let mut with_trailing = valid_der.clone();
        with_trailing.push(0x00);
        corpus.push(with_trailing);

        // Truncations of a real DER cert.
        for len in (0..valid_der.len()).step_by(7) {
            corpus.push(valid_der[..len].to_vec());
        }
        // Single-byte corruptions across the real DER cert.
        for idx in (0..valid_der.len()).step_by(8) {
            let mut mutated = valid_der.clone();
            mutated[idx] ^= 0xff;
            corpus.push(mutated);
        }

        for bytes in &corpus {
            let der = CertificateDer::from(bytes.as_slice());
            let _ = validate_leaf_profile(&der, None, fixture_now());
            let _ = validate_leaf_profile(&der, Some("opendb"), fixture_now());
            let _ = validate_trust_anchor(&der, fixture_now());
            let _ = parse_intermediate_not_after(&der);
            let _ = authorize_peer(std::slice::from_ref(&der), &exp, fixture_now());
            let _ = verify_chain_for_role(
                std::slice::from_ref(&der),
                std::slice::from_ref(&root),
                PeerCertRole::Server,
                fixture_now(),
            );
            let _ = verify_chain_for_role(
                std::slice::from_ref(&der),
                std::slice::from_ref(&root),
                PeerCertRole::Client,
                fixture_now(),
            );
        }

        // Trailing bytes specifically must return MalformedCertificate.
        let trailing_der = CertificateDer::from(corpus[6].as_slice());
        assert_eq!(
            validate_leaf_profile(&trailing_der, None, fixture_now()),
            Err(PeerTlsError::MalformedCertificate)
        );
        assert_eq!(
            validate_trust_anchor(&trailing_der, fixture_now()),
            Err(PeerTlsError::MalformedCertificate)
        );

        // Adversarial URI inputs never panic.
        let huge = "a".repeat(65_536);
        for bad_uri in [
            "",
            "\0",
            "opendb://",
            "opendb:///",
            "opendb://c/node/\0",
            "opendb://c/node/---",
            "opendb://c/node/-",
            "opendb://c/node/999999999999999999999999999999999999999999",
            huge.as_str(),
        ] {
            assert!(parse_peer_identity_uri(bad_uri, None).is_err());
            assert!(parse_peer_identity_uri(bad_uri, Some("opendb")).is_err());
        }
    }

    #[tokio::test]
    async fn loopback_single_eku_leaf_refused_post_handshake_and_sni_omitted() {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let server_mat = load_material(&["node-1.pem"], "node-1-key.pem", "prod-cluster", 1, None);
        let client_mat = load_material(&["node-2.pem"], "node-2-key.pem", "prod-cluster", 2, None);

        // 1. Verify SNI is omitted on the wire in ClientHello.
        {
            let client_cfg = build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let capture_task = tokio::spawn(async move {
                let (mut tcp, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 2048];
                let n = tcp.read(&mut buf).await.unwrap();
                buf.truncate(n);
                buf
            });
            let tcp = TcpStream::connect(addr).await.unwrap();
            let _ = TlsConnector::from(client_cfg)
                .connect(dummy_server_name(), tcp)
                .await;
            let client_hello = capture_task.await.unwrap();
            assert!(!client_hello.is_empty());
            assert!(
                !client_hello
                    .windows(b"peer.opendb.invalid".len())
                    .any(|w| w == b"peer.opendb.invalid"),
                "SNI hostname must not appear on the wire"
            );
        }

        // 2. Server presenting server-only EKU leaf passes webpki server check but is refused
        // by client authorize_tls_connection with MissingRequiredExtendedKeyUsage.
        {
            let srv_only_key = provider
                .key_provider
                .load_private_key(load_key("node-1-key.pem"))
                .unwrap();
            let srv_only_ck = Arc::new(CertifiedKey::new(
                vec![load_cert("leaf-server-only-eku.pem")],
                srv_only_key,
            ));
            let client_verifier = WebPkiClientVerifier::builder_with_provider(
                Arc::clone(&server_mat.roots),
                Arc::clone(&provider),
            )
            .build()
            .unwrap();
            let mut srv_cfg =
                ServerConfig::builder_with_details(Arc::clone(&provider), fixed_time_provider())
                    .with_protocol_versions(&[&rustls::version::TLS13])
                    .unwrap()
                    .with_client_cert_verifier(client_verifier)
                    .with_cert_resolver(Arc::new(SingleCertAndKey::from(srv_only_ck)));
            srv_cfg.alpn_protocols = vec![ALPN_PEER_V1.to_vec()];
            let srv_cfg = Arc::new(srv_cfg);

            let client_cfg = build_client_config_with_time_provider(
                &client_mat,
                PeerChannel::Peer,
                fixed_time_provider(),
            )
            .unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_dispatched = Arc::new(AtomicUsize::new(0));
            let server_dispatched_task = Arc::clone(&server_dispatched);
            let server_leaf_na = server_mat.leaf_not_after_unix_secs;
            let server_task = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let exp = PeerAuthExpectation::same_cluster("prod-cluster", None).unwrap();
                let res = run_server_dispatch_harness(
                    tcp,
                    srv_cfg,
                    PeerChannel::Peer,
                    exp,
                    1,
                    server_leaf_na,
                    fixture_now(),
                    server_dispatched_task,
                )
                .await;
                assert_eq!(res.unwrap_err(), HarnessError::Io);
            });

            let client_dispatched = Arc::new(AtomicUsize::new(0));
            let exp = PeerAuthExpectation::exact_node("prod-cluster", 1, None).unwrap();
            let res = run_client_dispatch_harness(
                addr,
                client_cfg,
                PeerChannel::Peer,
                exp,
                1,
                client_mat.leaf_not_after_unix_secs,
                fixture_now(),
                Arc::clone(&client_dispatched),
            )
            .await;
            assert_eq!(
                res.unwrap_err(),
                HarnessError::Authorize(PeerTlsError::MissingRequiredExtendedKeyUsage)
            );
            server_task.await.unwrap();
            assert_eq!(client_dispatched.load(Ordering::SeqCst), 0);
            assert_eq!(server_dispatched.load(Ordering::SeqCst), 0);
        }
    }

    // -------------------------------------------------------------------
    // ODB-RAFT-11b unit tests: exchange budget, bounded I/O, admission
    // -------------------------------------------------------------------

    struct ShortWriteBufferedStream<S> {
        inner: S,
        write_buf: Vec<u8>,
        max_write_chunk: usize,
        fail_flush: bool,
        stall_flush: bool,
        flush_count: Arc<AtomicUsize>,
    }

    impl<S> ShortWriteBufferedStream<S> {
        fn new(inner: S, max_write_chunk: usize, flush_count: Arc<AtomicUsize>) -> Self {
            Self {
                inner,
                write_buf: Vec::new(),
                max_write_chunk: max_write_chunk.max(1),
                fail_flush: false,
                stall_flush: false,
                flush_count,
            }
        }
    }

    impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for ShortWriteBufferedStream<S> {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for ShortWriteBufferedStream<S> {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            let take = buf.len().min(self.max_write_chunk);
            self.write_buf.extend_from_slice(&buf[..take]);
            std::task::Poll::Ready(Ok(take))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            self.flush_count.fetch_add(1, Ordering::SeqCst);
            if self.fail_flush {
                return std::task::Poll::Ready(Err(std::io::Error::new(
                    ErrorKind::BrokenPipe,
                    "injected flush failure",
                )));
            }
            if self.stall_flush {
                return std::task::Poll::Pending;
            }
            let this = self.get_mut();
            while !this.write_buf.is_empty() {
                match std::pin::Pin::new(&mut this.inner).poll_write(cx, &this.write_buf) {
                    std::task::Poll::Pending => return std::task::Poll::Pending,
                    std::task::Poll::Ready(Err(err)) => {
                        return std::task::Poll::Ready(Err(err));
                    }
                    std::task::Poll::Ready(Ok(0)) => {
                        return std::task::Poll::Ready(Err(std::io::Error::new(
                            ErrorKind::WriteZero,
                            "inner stream wrote zero bytes during flush",
                        )));
                    }
                    std::task::Poll::Ready(Ok(n)) => {
                        this.write_buf.drain(..n);
                    }
                }
            }
            std::pin::Pin::new(&mut this.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    #[test]
    fn exchange_budget_matches_oq4_formula() {
        assert_eq!(PEER_MIN_THROUGHPUT_BYTES_PER_SEC, 8 * 1024 * 1024);
        assert_eq!(exchange_transfer_allowance(0), Duration::ZERO);
        assert_eq!(
            exchange_transfer_allowance(16 * 1024 * 1024),
            Duration::from_secs(2)
        );
        assert_eq!(
            exchange_transfer_allowance(15 * 1024 * 1024),
            Duration::from_millis(1_875)
        );
        assert!(exchange_transfer_allowance(1) > Duration::ZERO);

        let entry = Instant::now();
        let soft = Duration::from_micros(37_500);
        let hb = PeerExchangeBudget::from_entry(entry, soft, 0);
        assert_eq!(hb.deadline().duration_since(entry), soft);
        assert_eq!(hb.stall_limit(), soft);

        let max_batch = PeerExchangeBudget::from_entry(entry, soft, 16 * 1024 * 1024);
        assert_eq!(
            max_batch.deadline().duration_since(entry),
            soft + Duration::from_secs(2)
        );
        assert_eq!(max_batch.stall_limit(), soft);
    }

    #[test]
    fn classify_first_byte_matches_section_8_2() {
        assert_eq!(
            classify_peer_first_byte(0x16),
            PeerFirstByteClass::TlsHandshake
        );
        assert_eq!(classify_peer_first_byte(0x00), PeerFirstByteClass::JsonRpc);
        assert_eq!(classify_peer_first_byte(0x01), PeerFirstByteClass::JsonRpc);
        assert_eq!(
            classify_peer_first_byte(0x53),
            PeerFirstByteClass::BinarySnapshot
        );
        assert_eq!(
            classify_peer_first_byte(0x02),
            PeerFirstByteClass::Invalid(0x02)
        );
        assert_eq!(
            classify_peer_first_byte(0xff),
            PeerFirstByteClass::Invalid(0xff)
        );
    }

    #[tokio::test]
    async fn short_writing_buffered_stream_delivers_only_after_flush() {
        let (mut client_raw, mut server_raw) = tokio::io::duplex(256);
        let flush_count = Arc::new(AtomicUsize::new(0));
        let mut client =
            ShortWriteBufferedStream::new(&mut client_raw, 3, Arc::clone(&flush_count));
        let payload = b"hello-buffered-raft-frame";
        let deadline = Instant::now() + Duration::from_secs(5);
        let stall = Duration::from_secs(1);

        write_all_bounded(&mut client, payload, deadline, stall)
            .await
            .unwrap();
        assert_eq!(flush_count.load(Ordering::SeqCst), 0);
        // Nothing reached the peer before flush.
        let mut probe = [0_u8; 1];
        assert!(
            tokio::time::timeout(Duration::from_millis(20), server_raw.read(&mut probe))
                .await
                .is_err(),
            "bytes must stay buffered until explicit flush"
        );

        flush_bounded(&mut client, deadline, stall).await.unwrap();
        assert_eq!(flush_count.load(Ordering::SeqCst), 1);
        let mut got = vec![0_u8; payload.len()];
        read_exact_bounded(&mut server_raw, &mut got, deadline, stall)
            .await
            .unwrap();
        assert_eq!(got, payload);
    }

    #[tokio::test]
    async fn failed_flush_and_stalled_read_report_io_errors_within_budget() {
        let (mut client_raw, _server_raw) = tokio::io::duplex(256);
        let flush_count = Arc::new(AtomicUsize::new(0));
        let mut client =
            ShortWriteBufferedStream::new(&mut client_raw, 4, Arc::clone(&flush_count));
        client.fail_flush = true;
        let deadline = Instant::now() + Duration::from_secs(5);
        write_all_bounded(&mut client, b"payload", deadline, Duration::from_secs(1))
            .await
            .unwrap();
        let err = flush_bounded(&mut client, deadline, Duration::from_secs(1))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);

        // Stalled flush ends inside stall_limit even when total deadline is long.
        client.fail_flush = false;
        client.stall_flush = true;
        let start = Instant::now();
        let err = flush_bounded(
            &mut client,
            start + Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "stalled flush must terminate at stall_limit, not total deadline"
        );

        // Stalled read after partial byte ends inside stall_limit, not total deadline.
        let (mut writer, mut reader) = tokio::io::duplex(64);
        writer.write_all(&[0x00]).await.unwrap();
        let start = Instant::now();
        let mut header = [0_u8; 4];
        let err = read_first_byte_then_exact_bounded(
            &mut reader,
            &mut header,
            start + Duration::from_secs(10),
            start + Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "partial read stall must terminate at stall_limit"
        );
    }

    #[tokio::test]
    async fn peer_admission_tracks_permits_high_water_saturation_and_cancellation() {
        let admission = PeerAdmission::new(PeerAdmissionConfig {
            pending_max: 2,
            serving_max: 2,
            max_retained_bytes: 100,
            admission_timeout: Duration::from_secs(1),
            first_frame_idle_timeout: Duration::from_secs(1),
            server_write_timeout: Duration::from_secs(1),
        });

        let p1 = admission.try_acquire_pending().unwrap();
        let p2 = admission.try_acquire_pending().unwrap();
        assert!(admission.try_acquire_pending().is_none());

        let snap = admission.snapshot();
        assert_eq!(snap.pending_in_use, 2);
        assert_eq!(snap.pending_high_water, 2);
        assert_eq!(snap.pending_rejected, 1);
        assert_eq!(snap.rejected, 1);

        let s1 = admission.transition_to_serving(p1).unwrap();
        let s2 = admission.transition_to_serving(p2).unwrap();
        assert_eq!(admission.snapshot().pending_in_use, 0);
        assert_eq!(admission.snapshot().serving_in_use, 2);
        assert_eq!(admission.snapshot().serving_high_water, 2);

        let p3 = admission.try_acquire_pending().unwrap();
        assert!(admission.transition_to_serving(p3).is_none());
        assert_eq!(admission.snapshot().pending_in_use, 0);
        assert_eq!(admission.snapshot().serving_rejected, 1);

        let b1 = admission.try_acquire_bytes(60).unwrap();
        assert!(admission.try_acquire_bytes(41).is_none());
        let b2 = admission.try_acquire_bytes(40).unwrap();
        assert_eq!(b1.bytes() + b2.bytes(), 100);
        assert_eq!(admission.snapshot().bytes_in_use, 100);
        assert_eq!(admission.snapshot().bytes_high_water, 100);
        assert_eq!(admission.snapshot().bytes_rejected, 1);

        // Spawn a task holding permits and cancel it; permits must release cleanly.
        drop(s1);
        drop(b1);
        let adm_task = Arc::clone(&admission);
        let entered = Arc::new(tokio::sync::Notify::new());
        let entered_task = Arc::clone(&entered);
        let handle = tokio::spawn(async move {
            let _s = adm_task.try_acquire_serving().unwrap();
            let _b = adm_task.try_acquire_bytes(50).unwrap();
            entered_task.notify_one();
            std::future::pending::<()>().await;
        });
        entered.notified().await;
        assert_eq!(admission.snapshot().serving_in_use, 2);
        assert_eq!(admission.snapshot().bytes_in_use, 90);
        handle.abort();
        let _ = handle.await;

        drop(s2);
        drop(b2);
        let final_snap = admission
            .wait_until(
                |s| s.pending_in_use == 0 && s.serving_in_use == 0 && s.bytes_in_use == 0,
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(final_snap.pending_high_water, 2);
        assert_eq!(final_snap.serving_high_water, 2);
        assert_eq!(final_snap.bytes_high_water, 100);
        assert_eq!(final_snap.rejected, 3);
    }
}
