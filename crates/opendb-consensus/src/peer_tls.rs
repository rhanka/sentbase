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

use std::collections::hash_map::RandomState;
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{Notify, oneshot, watch};
use tokio::time::Instant;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::WebPkiSupportedAlgorithms;
use tokio_rustls::rustls::server::{NoServerSessionStorage, ProducesTickets, WebPkiClientVerifier};
use tokio_rustls::rustls::sign::{CertifiedKey, SigningKey, SingleCertAndKey};
use tokio_rustls::rustls::time_provider::{DefaultTimeProvider, TimeProvider};
use tokio_rustls::rustls::{
    AlertDescription, ClientConfig, CommonState, DigitallySignedStruct, ProtocolVersion,
    RootCertStore, ServerConfig, SignatureScheme,
};
use tokio_rustls::{TlsAcceptor, TlsConnector, rustls};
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
    pub anchor_validities: Vec<ValidatedAnchor>,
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
    SupersededGeneration,
    NoUsableTrustAnchor,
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
            Self::SupersededGeneration => {
                "stream material generation was superseded by a reload or trust change"
            }
            Self::NoUsableTrustAnchor => "no trust anchor is currently valid at evaluation time",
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
    let mut anchor_validities = Vec::with_capacity(anchors.len());
    for anchor in anchors {
        anchor_validities.push(validate_trust_anchor(anchor, now)?);
    }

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
        anchor_validities,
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

    /// Builds the budget for a small, fixed-size vote RPC.
    pub(crate) fn for_vote(entry: Instant, soft_ttl: Duration, election_timeout: Duration) -> Self {
        // Use at least 145 ms with the default 150 ms election minimum,
        // and reserve at least 1 ms for Raft to process the result. Vote
        // frames fit in this budget without a bulk transfer allowance.
        let floor = election_timeout.saturating_sub(Duration::from_millis(5));
        let ceiling = election_timeout.saturating_sub(Duration::from_millis(1));
        Self::from_entry(entry, soft_ttl.clamp(floor, ceiling), 0)
    }

    /// Instant at which the exchange began.
    pub const fn entry(&self) -> Instant {
        self.entry
    }

    /// Effective base budget (also the per-step stall bound).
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

// ---------------------------------------------------------------------------
// Peer TLS mode, runtime, dialer, listener, Rule T-4/T-5, §8.3, §9 (ODB-RAFT-11c)
// ---------------------------------------------------------------------------

/// Configured peer transport mode (`OPENDB_PEER_TLS_MODE`, §7, §10.2).
///
/// Lot 11c supports `Off` and `Permissive` at startup; `Strict` is parsed so
/// startup can reject it with an explicit lot-gate error until lots 11f/11g.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PeerTlsMode {
    Off,
    Permissive,
    Strict,
}

impl PeerTlsMode {
    /// Canonical lowercase representation used in configuration, logs and errors.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Permissive => "permissive",
            Self::Strict => "strict",
        }
    }

    /// Parses `off`, `permissive`, or `strict` (case-sensitive canonical grammar).
    pub fn parse(raw: &str) -> Result<Self, PeerTlsError> {
        match raw {
            "off" => Ok(Self::Off),
            "permissive" => Ok(Self::Permissive),
            "strict" => Ok(Self::Strict),
            _ => Err(PeerTlsError::TlsConfigError),
        }
    }
}

impl fmt::Display for PeerTlsMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for PeerTlsMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s).map_err(|_| {
            format!("invalid peer TLS mode {s:?}: expected one of off, permissive, strict")
        })
    }
}

/// Expiry classification reported by `--peer-tls-check` and status (§12.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CertExpiryState {
    Ok,
    Expiring,
    Expired,
    NotYetValid,
}

impl CertExpiryState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Expiring => "expiring",
            Self::Expired => "expired",
            Self::NotYetValid => "not-yet-valid",
        }
    }

    /// Classifies validity window `[not_before, not_after]` at `now`.
    /// Marks `expiring` when less than one fifth of the lifetime remains (§12.1).
    pub fn classify(not_before_secs: i64, not_after_secs: i64, now_secs: i64) -> Self {
        if now_secs < not_before_secs {
            return Self::NotYetValid;
        }
        if now_secs >= not_after_secs {
            return Self::Expired;
        }
        let lifetime = not_after_secs.saturating_sub(not_before_secs);
        let remaining = not_after_secs.saturating_sub(now_secs);
        if lifetime > 0 && remaining.saturating_mul(5) < lifetime {
            Self::Expiring
        } else {
            Self::Ok
        }
    }
}

/// Extracts the DER-encoded `SubjectPublicKeyInfo` bytes of a leaf certificate
/// so startup can refuse reusing the pgwire key for peer TLS (§6.1).
pub fn extract_leaf_spki_der(cert: &CertificateDer<'_>) -> Result<Vec<u8>, PeerTlsError> {
    let parsed = parse_x509_strict(cert.as_ref())?;
    Ok(parsed.public_key().raw.to_vec())
}

/// Extracts `(not_before_unix_secs, not_after_unix_secs)` from a certificate DER
/// for inspection (`--peer-tls-check`).
pub fn extract_cert_validity_secs(cert: &CertificateDer<'_>) -> Result<(i64, i64), PeerTlsError> {
    let parsed = parse_x509_strict(cert.as_ref())?;
    let validity = parsed.validity();
    Ok((
        validity.not_before.timestamp(),
        validity.not_after.timestamp(),
    ))
}

/// Maximum lifetime of the §8.3 zero-byte plaintext retry memory entry.
pub const RETRY_MEMORY_TTL: Duration = Duration::from_secs(30);

/// Maximum lifetime of the §9 per-target persistent refusal cache for vote/heartbeat.
pub const PERSISTENT_REFUSAL_CACHE_TTL: Duration = Duration::from_secs(1);

/// Rule T-4 sender consistency check (§5, §6.2).
///
/// On an authenticated TLS stream, any RPC or binary snapshot header naming its
/// sender/leader/candidate must match the certificate's verified node ID before
/// any vote observation or Raft core effect occurs.
pub fn verify_sender_node_id(
    auth: &StreamAuth,
    claimed_sender_id: u64,
) -> Result<(), PeerTlsError> {
    match auth {
        StreamAuth::Plaintext => Ok(()),
        StreamAuth::Tls(tls) if tls.peer.node_id == claimed_sender_id => Ok(()),
        StreamAuth::Tls(_) => Err(PeerTlsError::NodeIdMismatch),
    }
}

/// Error class driving §9 / Rule T-5 mapping into openraft network errors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerTransportErrorKind {
    /// Transient transport failure (resolve, connect, I/O, deadline, unclassifiable close)
    /// -> `RPCError::Network` (rank +2).
    Transient,
    /// Classified persistent authentication/TLS refusal (chain, validity, profile, ALPN,
    /// identity, unusable local material) -> `RPCError::Unreachable` (rank +100).
    Persistent,
}

/// Typed peer transport error preserving persistent TLS refusal classes through
/// handshake, authorization, read, write, and flush (§9, Rule T-5).
#[derive(Clone, Debug)]
pub struct PeerTransportError {
    pub kind: PeerTransportErrorKind,
    pub peer_tls_error: Option<PeerTlsError>,
    pub detail: String,
    pub zero_byte_close_or_reset: bool,
}

impl PeerTransportError {
    pub fn transient(detail: impl Into<String>) -> Self {
        Self {
            kind: PeerTransportErrorKind::Transient,
            peer_tls_error: None,
            detail: detail.into(),
            zero_byte_close_or_reset: false,
        }
    }

    pub fn zero_byte_close(detail: impl Into<String>) -> Self {
        Self {
            kind: PeerTransportErrorKind::Transient,
            peer_tls_error: None,
            detail: detail.into(),
            zero_byte_close_or_reset: true,
        }
    }

    pub fn persistent(err: PeerTlsError, detail: impl Into<String>) -> Self {
        Self {
            kind: PeerTransportErrorKind::Persistent,
            peer_tls_error: Some(err),
            detail: detail.into(),
            zero_byte_close_or_reset: false,
        }
    }

    pub fn persistent_detail(detail: impl Into<String>) -> Self {
        Self {
            kind: PeerTransportErrorKind::Persistent,
            peer_tls_error: None,
            detail: detail.into(),
            zero_byte_close_or_reset: false,
        }
    }

    pub const fn is_persistent(&self) -> bool {
        matches!(self.kind, PeerTransportErrorKind::Persistent)
    }

    pub const fn is_zero_byte_close_or_reset(&self) -> bool {
        self.zero_byte_close_or_reset
    }
}

impl fmt::Display for PeerTransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.peer_tls_error {
            Some(err) => write!(f, "{err}: {}", self.detail),
            None => f.write_str(&self.detail),
        }
    }
}

impl std::error::Error for PeerTransportError {}

fn is_persistent_tls_alert(alert: AlertDescription) -> bool {
    matches!(
        alert,
        AlertDescription::BadCertificate
            | AlertDescription::UnsupportedCertificate
            | AlertDescription::CertificateRevoked
            | AlertDescription::CertificateExpired
            | AlertDescription::CertificateUnknown
            | AlertDescription::UnknownCA
            | AlertDescription::AccessDenied
            | AlertDescription::ProtocolVersion
            | AlertDescription::NoApplicationProtocol
            | AlertDescription::CertificateRequired
            | AlertDescription::BadCertificateStatusResponse
            | AlertDescription::BadCertificateHashValue
    )
}

fn find_rustls_error(err: &std::io::Error) -> Option<&rustls::Error> {
    let mut source: Option<&(dyn std::error::Error + 'static)> = err.get_ref().map(|e| e as _);
    while let Some(cur) = source {
        if let Some(tls_err) = cur.downcast_ref::<rustls::Error>() {
            return Some(tls_err);
        }
        source = cur.source();
    }
    None
}

/// Classifies an I/O error from a TLS stream (handshake, read, write, or flush)
/// while preserving typed rustls refusals (§9, §8.3).
pub fn classify_tls_io_error(
    err: &std::io::Error,
    bytes_received_below_tls: Option<u64>,
    phase: &str,
) -> PeerTransportError {
    if let Some(tls_err) = find_rustls_error(err) {
        return match tls_err {
            rustls::Error::InvalidCertificate(_)
            | rustls::Error::InvalidCertRevocationList(_)
            | rustls::Error::NoCertificatesPresented
            | rustls::Error::UnsupportedNameType => PeerTransportError::persistent(
                PeerTlsError::ChainVerificationFailed,
                format!("peer {phase}: {tls_err}"),
            ),
            rustls::Error::AlertReceived(alert) if is_persistent_tls_alert(*alert) => {
                PeerTransportError::persistent(
                    PeerTlsError::ChainVerificationFailed,
                    format!("peer {phase} alert: {alert:?}"),
                )
            }
            rustls::Error::AlertReceived(alert) => {
                // Any TLS alert excludes plaintext retry (§8.3).
                PeerTransportError::transient(format!("peer {phase} alert: {alert:?}"))
            }
            rustls::Error::InvalidMessage(_)
            | rustls::Error::InappropriateMessage { .. }
            | rustls::Error::InappropriateHandshakeMessage { .. }
            | rustls::Error::DecryptError => {
                // Protocol/record errors exclude plaintext retry (§8.3).
                PeerTransportError::transient(format!("peer {phase} protocol error: {tls_err}"))
            }
            other => PeerTransportError::transient(format!("peer {phase} tls error: {other}")),
        };
    }
    let zero_bytes = bytes_received_below_tls == Some(0);
    match err.kind() {
        ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset | ErrorKind::BrokenPipe
            if zero_bytes =>
        {
            PeerTransportError::zero_byte_close(format!("peer {phase}: {err}"))
        }
        _ => PeerTransportError::transient(format!("peer {phase}: {err}")),
    }
}

/// Checks whether a transport error read/write/flush from an already-established
/// stream carries a typed persistent TLS refusal (§9).
pub fn is_persistent_io_error(err: &std::io::Error) -> bool {
    classify_tls_io_error(err, None, "io").is_persistent()
}

/// TCP stream wrapper counting raw bytes received *below* the TLS layer (§8.3).
///
/// A plaintext retry in `permissive` mode is allowed only when the failed TLS
/// attempt received exactly zero bytes from the peer before close/reset.
#[derive(Debug)]
pub struct CountingTcpStream {
    inner: TcpStream,
    bytes_received: Arc<AtomicU64>,
}

impl CountingTcpStream {
    fn new(inner: TcpStream) -> (Self, Arc<AtomicU64>) {
        let bytes_received = Arc::new(AtomicU64::new(0));
        (
            Self {
                inner,
                bytes_received: Arc::clone(&bytes_received),
            },
            bytes_received,
        )
    }
}

impl AsyncRead for CountingTcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &poll {
            let delta = buf.filled().len().saturating_sub(before);
            if delta > 0 {
                self.bytes_received
                    .fetch_add(delta as u64, Ordering::Release);
            }
        }
        poll
    }
}

impl AsyncWrite for CountingTcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Unified peer stream carrying an immutable `StreamAuth` record (Rule T-10).
#[derive(Debug)]
pub struct PeerStream {
    inner: PeerStreamInner,
    auth: StreamAuth,
    plaintext_guard: Option<OutboundPlaintextGuard>,
}

#[derive(Debug)]
enum PeerStreamInner {
    Plaintext(TcpStream),
    ClientTls(Box<tokio_rustls::client::TlsStream<CountingTcpStream>>),
    ServerTls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
}

impl PeerStream {
    pub fn plaintext(stream: TcpStream) -> Self {
        Self {
            inner: PeerStreamInner::Plaintext(stream),
            auth: StreamAuth::Plaintext,
            plaintext_guard: None,
        }
    }

    pub fn client_tls(
        stream: tokio_rustls::client::TlsStream<CountingTcpStream>,
        auth: TlsStreamAuth,
    ) -> Self {
        Self {
            inner: PeerStreamInner::ClientTls(Box::new(stream)),
            auth: StreamAuth::Tls(auth),
            plaintext_guard: None,
        }
    }

    pub fn server_tls(
        stream: tokio_rustls::server::TlsStream<TcpStream>,
        auth: TlsStreamAuth,
    ) -> Self {
        Self {
            inner: PeerStreamInner::ServerTls(Box::new(stream)),
            auth: StreamAuth::Tls(auth),
            plaintext_guard: None,
        }
    }

    pub fn with_plaintext_guard(mut self, guard: OutboundPlaintextGuard) -> Self {
        self.plaintext_guard = Some(guard);
        self
    }

    /// Returns the cancellation epoch for an outbound plaintext exchange, if any (§10.3).
    pub fn plaintext_epoch(&self) -> Option<&Arc<PlaintextEpoch>> {
        self.plaintext_guard.as_ref().map(|g| g.epoch())
    }

    /// Returns the immutable authorization record bound at accept/dial (Rule T-10).
    pub const fn auth(&self) -> &StreamAuth {
        &self.auth
    }

    /// True if this stream is mutually authenticated TLS 1.3.
    pub const fn is_tls(&self) -> bool {
        matches!(self.auth, StreamAuth::Tls(_))
    }
}

impl AsyncRead for PeerStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut self.inner {
            PeerStreamInner::Plaintext(s) => Pin::new(s).poll_read(cx, buf),
            PeerStreamInner::ClientTls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
            PeerStreamInner::ServerTls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PeerStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match &mut self.inner {
            PeerStreamInner::Plaintext(s) => Pin::new(s).poll_write(cx, buf),
            PeerStreamInner::ClientTls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
            PeerStreamInner::ServerTls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut self.inner {
            PeerStreamInner::Plaintext(s) => Pin::new(s).poll_flush(cx),
            PeerStreamInner::ClientTls(s) => Pin::new(s.as_mut()).poll_flush(cx),
            PeerStreamInner::ServerTls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut self.inner {
            PeerStreamInner::Plaintext(s) => Pin::new(s).poll_shutdown(cx),
            PeerStreamInner::ClientTls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
            PeerStreamInner::ServerTls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Options controlling one `PeerTlsRuntime::dial_peer()` call (§8.3, §9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DialOptions {
    /// Permit §8.3 zero-byte plaintext retry when in `permissive` mode.
    pub allow_plaintext_retry: bool,
    /// Marks authority-granting probes (`SnapshotCapability`, `PeerHello`):
    /// in shipping builds, plaintext retry is unconditionally forbidden (§8.3).
    pub is_authority_probe: bool,
    /// Consult/populate the <= 1 s persistent refusal cache (`vote`/heartbeat, §9).
    pub use_persistent_refusal_cache: bool,
}

impl DialOptions {
    pub const fn raft_append() -> Self {
        Self {
            allow_plaintext_retry: true,
            is_authority_probe: false,
            use_persistent_refusal_cache: false,
        }
    }

    pub const fn raft_vote_or_heartbeat() -> Self {
        Self {
            allow_plaintext_retry: true,
            is_authority_probe: false,
            use_persistent_refusal_cache: true,
        }
    }

    pub const fn snapshot_transfer() -> Self {
        Self {
            // §8.3 / T-10 defense in depth (review r1 P2-3): a shipping build
            // never retries a snapshot transfer in plaintext; enforcing nodes
            // already block the retry via `is_plaintext_closed()`.
            allow_plaintext_retry: cfg!(feature = "test-forward-auth"),
            is_authority_probe: false,
            use_persistent_refusal_cache: false,
        }
    }

    pub const fn authority_probe() -> Self {
        Self {
            // §8.3 / §10.3: never used for authority-granting probes in a shipping build;
            // fixture builds keep plaintext probes (T-10).
            allow_plaintext_retry: cfg!(feature = "test-forward-auth"),
            is_authority_probe: true,
            use_persistent_refusal_cache: false,
        }
    }

    pub const fn peer_hello() -> Self {
        Self {
            // §10.3: PeerHello is sent and answered ONLY on authorized TLS streams.
            allow_plaintext_retry: false,
            is_authority_probe: true,
            use_persistent_refusal_cache: false,
        }
    }

    pub const fn forward() -> Self {
        Self {
            // §8.3 / §11.2: the forward client is TLS-only in every build.
            allow_plaintext_retry: false,
            is_authority_probe: true,
            use_persistent_refusal_cache: false,
        }
    }
}

// ---------------------------------------------------------------------------
// Lot 11e: reload, time tick, cutoff, PeerHello and §13 status types
// ---------------------------------------------------------------------------

/// `PeerHello` protocol version (§10.3).
pub const PEER_HELLO_VERSION: u16 = 1;

/// Default `PeerHello` polling interval (§10.3).
pub const PEER_HELLO_POLL_INTERVAL: Duration = Duration::from_secs(10);

/// Monotonic freshness window for each half of `PeerHello` evidence (§10.3: 3x poll).
pub const PEER_HELLO_FRESHNESS_WINDOW: Duration = Duration::from_secs(30);

/// Default peer TLS file reload polling period in seconds (§7).
pub const DEFAULT_PEER_TLS_RELOAD_SECS: u64 = 30;

/// Maximum permitted `OPENDB_PEER_TLS_RELOAD_SECS` value (§7).
pub const MAX_PEER_TLS_RELOAD_SECS: u64 = 300;

/// Perf counters for peer TLS operations (§13).
static PERF_PEER_TLS_HANDSHAKE_CLIENT: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.peer_tls.handshake_client");
static PERF_PEER_TLS_HANDSHAKE_SERVER: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.peer_tls.handshake_server");
static PERF_PEER_TLS_AUTHORIZE: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.peer_tls.authorize");
static PERF_PEER_TLS_RELOAD: opendb_common::perf_timing::PerfCounter =
    opendb_common::perf_timing::PerfCounter::new("raft.peer_tls.reload");

static NEXT_PROCESS_GENERATION_SEQ: AtomicU64 = AtomicU64::new(1);

/// Generates a nonzero ephemeral process-generation tag for `PeerHello`.
/// Not stable across restarts by design; callers must never persist it expecting stability.
fn generate_process_generation() -> u64 {
    let seq = NEXT_PROCESS_GENERATION_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(seq);
    hasher.write_u64(nanos);
    hasher.write_u32(std::process::id());
    let val = hasher.finish();
    if val == 0 { 1 } else { val }
}

/// Computes lowercase hex SHA-256 of `bytes` using the pinned `ring` provider inside `rustls`.
///
/// `opendb-consensus/Cargo.toml` intentionally omits a direct `ring` dependency (`BR11a-EX1`),
/// and `rustls` 0.23.46 keeps `crypto::ring::hash` crate-private without exposing a standalone
/// hash field on `CryptoProvider`. Reaching `hash_provider` through the public
/// `TLS13_AES_128_GCM_SHA256` cipher-suite constant avoids adding a new dependency edge while
/// staying on public documented APIs. Pinned by `sha256_hex_matches_known_vectors`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let suite = rustls::crypto::ring::cipher_suite::TLS13_AES_128_GCM_SHA256
        .tls13()
        .expect("TLS13_AES_128_GCM_SHA256 is a TLS 1.3 suite");
    let digest = suite.common.hash_provider.hash(bytes);
    let mut out = String::with_capacity(digest.as_ref().len() * 2);
    for byte in digest.as_ref() {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// Computes length-prefixed SHA-256 fingerprint over a list of DER certificates.
pub fn bundle_sha256_hex(certs: &[CertificateDer<'_>]) -> String {
    let mut buf = Vec::new();
    for cert in certs {
        let len = u64::try_from(cert.as_ref().len()).unwrap_or(u64::MAX);
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(cert.as_ref());
    }
    sha256_hex(&buf)
}

fn secs_to_unix_ms(secs: i64) -> i64 {
    secs.saturating_mul(1000)
}

fn unix_time_to_unix_ms(now: UnixTime) -> i64 {
    i64::try_from(now.as_secs())
        .map(secs_to_unix_ms)
        .unwrap_or(i64::MAX)
}

/// Validates trust anchor X.509 structure (`cA == true`, `keyCertSign`, valid ordering,
/// accepted by `rustls-webpki`) without rejecting `not-yet-valid` or `expired` timestamps.
/// Used by runtime reload/time-tick tracking so future anchors can wait with `inUse: false`
/// until `notBefore` and expired anchors drop out on `tick_time` (§6.3, §12.1).
pub fn validate_trust_anchor_structure(
    der: &CertificateDer<'_>,
) -> Result<ValidatedAnchor, PeerTlsError> {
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
    webpki::anchor_from_trusted_cert(der).map_err(|_| PeerTlsError::InvalidTrustAnchor)?;
    Ok(ValidatedAnchor {
        not_before_unix_secs: not_before,
        not_after_unix_secs: not_after,
    })
}

/// Retained trust anchor DER and parsed metadata for dynamic time-tick evaluation (§12.1).
#[derive(Clone, Debug)]
pub struct RawAnchorInfo {
    pub der: CertificateDer<'static>,
    pub fingerprint_sha256: String,
    pub not_before_unix_secs: i64,
    pub not_after_unix_secs: i64,
}

/// Retained intermediate certificate metadata for expiry reporting (§12.1).
#[derive(Clone, Debug)]
pub struct RawIntermediateInfo {
    pub fingerprint_sha256: String,
    pub not_before_unix_secs: i64,
    pub not_after_unix_secs: i64,
}

/// Retained local TLS material supporting atomic reload, content comparison, and
/// independent time-tick re-evaluation (§12.1).
#[derive(Clone, Debug)]
pub struct RawLocalMaterial {
    pub identity: PeerIdentity,
    pub certified_key: Arc<CertifiedKey>,
    pub leaf_fingerprint_sha256: String,
    pub leaf_not_before_unix_secs: i64,
    pub leaf_not_after_unix_secs: i64,
    pub intermediates: Vec<RawIntermediateInfo>,
    pub anchors: Vec<RawAnchorInfo>,
    pub bundle_fingerprint_sha256: String,
    /// Content hash over leaf/chain DERs, SPKI, and anchor DERs (detects same-key renewal).
    pub content_fingerprint_sha256: String,
}

struct EvaluatedMaterial {
    leaf_state: CertExpiryState,
    intermediate_states: Vec<CertExpiryState>,
    anchor_states: Vec<(CertExpiryState, bool)>,
    roots: Arc<RootCertStore>,
    usable: bool,
    active_anchor_fingerprints: Vec<String>,
}

impl RawLocalMaterial {
    /// Validates PEM-decoded local material for initial load or reload at `now`.
    ///
    /// Every anchor must be structurally valid (`cA=true`, `keyCertSign`, valid ordering,
    /// accepted by `webpki`), and at least one anchor must be valid at `now`. Structurally
    /// valid future (`not-yet-valid`) anchors are retained with `inUse: false` so the
    /// independent time tick can activate them at `notBefore` (§12.1).
    pub fn validate_for_load(
        cert_chain: Vec<CertificateDer<'static>>,
        private_key: PrivateKeyDer<'static>,
        anchors: Vec<CertificateDer<'static>>,
        expected_cluster: &str,
        expected_node_id: u64,
        allowed_prefix: Option<&str>,
        now: UnixTime,
    ) -> Result<Self, PeerTlsError> {
        let provider = rustls::crypto::ring::default_provider();
        let signing_key = provider
            .key_provider
            .load_private_key(private_key)
            .map_err(|_| PeerTlsError::InvalidPrivateKey)?;
        Self::validate_with_signing_key(
            cert_chain,
            signing_key,
            anchors,
            expected_cluster,
            expected_node_id,
            allowed_prefix,
            now,
        )
    }

    /// Same as [`Self::validate_for_load`] using a pre-loaded signing key.
    pub fn validate_with_signing_key(
        cert_chain: Vec<CertificateDer<'static>>,
        signing_key: Arc<dyn SigningKey>,
        anchors: Vec<CertificateDer<'static>>,
        expected_cluster: &str,
        expected_node_id: u64,
        allowed_prefix: Option<&str>,
        now: UnixTime,
    ) -> Result<Self, PeerTlsError> {
        if cert_chain.is_empty() {
            return Err(PeerTlsError::EmptyCertificateChain);
        }
        if anchors.is_empty() {
            return Err(PeerTlsError::EmptyTrustBundle);
        }
        if anchors.len() > MAX_TRUST_ANCHORS {
            return Err(PeerTlsError::TooManyTrustAnchors);
        }
        let expectation = PeerAuthExpectation::exact_node(
            expected_cluster,
            expected_node_id,
            allowed_prefix.map(str::to_owned),
        )?;
        let now_secs = unix_time_to_i64(now)?;
        let mut raw_anchors = Vec::with_capacity(anchors.len());
        let mut active_anchors = Vec::new();
        let mut saw_not_yet_valid = false;
        let mut saw_expired = false;
        for anchor_der in anchors {
            let parsed = validate_trust_anchor_structure(&anchor_der)?;
            let is_active =
                now_secs >= parsed.not_before_unix_secs && now_secs < parsed.not_after_unix_secs;
            if is_active {
                active_anchors.push(anchor_der.clone());
            } else if now_secs < parsed.not_before_unix_secs {
                saw_not_yet_valid = true;
            } else {
                saw_expired = true;
            }
            raw_anchors.push(RawAnchorInfo {
                fingerprint_sha256: sha256_hex(anchor_der.as_ref()),
                der: anchor_der,
                not_before_unix_secs: parsed.not_before_unix_secs,
                not_after_unix_secs: parsed.not_after_unix_secs,
            });
        }
        if active_anchors.is_empty() {
            if saw_expired {
                return Err(PeerTlsError::AnchorExpired);
            }
            if saw_not_yet_valid {
                return Err(PeerTlsError::AnchorNotYetValid);
            }
            return Err(PeerTlsError::NoUsableTrustAnchor);
        }

        let certified_key = CertifiedKey::new(cert_chain.clone(), signing_key);
        verify_keys_match(&certified_key)?;
        verify_chain_for_role(&cert_chain, &active_anchors, PeerCertRole::Server, now)?;
        verify_chain_for_role(&cert_chain, &active_anchors, PeerCertRole::Client, now)?;
        let authorized = authorize_peer(&cert_chain, &expectation, now)?;

        let leaf_fingerprint_sha256 = sha256_hex(cert_chain[0].as_ref());
        let mut intermediates = Vec::with_capacity(cert_chain.len().saturating_sub(1));
        for cert in cert_chain.iter().skip(1) {
            let (nb, na) = extract_cert_validity_secs(cert)?;
            intermediates.push(RawIntermediateInfo {
                fingerprint_sha256: sha256_hex(cert.as_ref()),
                not_before_unix_secs: nb,
                not_after_unix_secs: na,
            });
        }
        let anchor_ders: Vec<CertificateDer<'_>> =
            raw_anchors.iter().map(|a| a.der.clone()).collect();
        let bundle_fingerprint_sha256 = bundle_sha256_hex(&anchor_ders);

        let mut content_buf = Vec::new();
        let chain_len = u64::try_from(cert_chain.len()).unwrap_or(u64::MAX);
        content_buf.extend_from_slice(&chain_len.to_be_bytes());
        for cert in &cert_chain {
            let len = u64::try_from(cert.as_ref().len()).unwrap_or(u64::MAX);
            content_buf.extend_from_slice(&len.to_be_bytes());
            content_buf.extend_from_slice(cert.as_ref());
        }
        let spki = extract_leaf_spki_der(&cert_chain[0])?;
        let spki_len = u64::try_from(spki.len()).unwrap_or(u64::MAX);
        content_buf.extend_from_slice(&spki_len.to_be_bytes());
        content_buf.extend_from_slice(&spki);
        let anc_len = u64::try_from(raw_anchors.len()).unwrap_or(u64::MAX);
        content_buf.extend_from_slice(&anc_len.to_be_bytes());
        for anchor in &raw_anchors {
            let len = u64::try_from(anchor.der.as_ref().len()).unwrap_or(u64::MAX);
            content_buf.extend_from_slice(&len.to_be_bytes());
            content_buf.extend_from_slice(anchor.der.as_ref());
        }
        let content_fingerprint_sha256 = sha256_hex(&content_buf);

        Ok(Self {
            identity: authorized.identity,
            certified_key: Arc::new(certified_key),
            leaf_fingerprint_sha256,
            leaf_not_before_unix_secs: authorized.leaf_not_before_unix_secs,
            leaf_not_after_unix_secs: authorized.leaf_not_after_unix_secs,
            intermediates,
            anchors: raw_anchors,
            bundle_fingerprint_sha256,
            content_fingerprint_sha256,
        })
    }

    fn evaluate_at(&self, now: UnixTime) -> Result<EvaluatedMaterial, PeerTlsError> {
        let now_secs = unix_time_to_i64(now)?;
        let leaf_state = CertExpiryState::classify(
            self.leaf_not_before_unix_secs,
            self.leaf_not_after_unix_secs,
            now_secs,
        );
        let intermediate_states: Vec<CertExpiryState> = self
            .intermediates
            .iter()
            .map(|i| {
                CertExpiryState::classify(i.not_before_unix_secs, i.not_after_unix_secs, now_secs)
            })
            .collect();
        let mut roots = RootCertStore::empty();
        let mut anchor_states = Vec::with_capacity(self.anchors.len());
        let mut active_anchor_fingerprints = Vec::new();
        for anchor in &self.anchors {
            let state = CertExpiryState::classify(
                anchor.not_before_unix_secs,
                anchor.not_after_unix_secs,
                now_secs,
            );
            let in_use = matches!(state, CertExpiryState::Ok | CertExpiryState::Expiring);
            if in_use {
                let ta = webpki::anchor_from_trusted_cert(&anchor.der)
                    .map_err(|_| PeerTlsError::InvalidTrustAnchor)?
                    .to_owned();
                roots.roots.push(ta);
                active_anchor_fingerprints.push(anchor.fingerprint_sha256.clone());
            }
            anchor_states.push((state, in_use));
        }
        let usable = matches!(leaf_state, CertExpiryState::Ok | CertExpiryState::Expiring)
            && !active_anchor_fingerprints.is_empty();
        Ok(EvaluatedMaterial {
            leaf_state,
            intermediate_states,
            anchor_states,
            roots: Arc::new(roots),
            usable,
            active_anchor_fingerprints,
        })
    }
}

/// Wire payload carried by `PeerHello` requests and responses (§10.3).
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PeerHelloPayload {
    pub hello_version: u16,
    pub cluster: String,
    pub node_id: u64,
    pub advertised_addr: String,
    pub mode: String,
    pub enforced: bool,
    pub fleet_state: String,
    pub process_generation: u64,
    pub material_generation: u64,
    pub binary_version: String,
}

/// Result of calling [`PeerTlsRuntime::tick_time`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeTickOutcome {
    pub usable: bool,
    pub active_anchors_changed: bool,
    pub state_changed: bool,
    pub material_generation: u64,
}

/// `raft` status block emitted by `/status` (§13).
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RaftStatus {
    pub leader_id: Option<u64>,
    pub cluster_committed_index: Option<u64>,
    pub local_committed_index: Option<u64>,
    pub last_applied_index: Option<u64>,
    pub membership_log_id: Option<String>,
    pub voters: Vec<u64>,
    pub learners: Vec<u64>,
}

/// `peerTls.regression` status object (§13).
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerTlsRegressionStatus {
    pub id: String,
    pub by: u64,
    pub since_unix_ms: i64,
}

/// `peerTls.certificate` status object (§13).
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerTlsCertificateStatus {
    pub identity: String,
    pub fingerprint_sha256: String,
    pub not_before_unix_ms: i64,
    pub not_after_unix_ms: i64,
    pub state: String,
}

/// `peerTls.intermediates[]` status object (§13).
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerTlsIntermediateStatus {
    pub fingerprint_sha256: String,
    pub not_after_unix_ms: i64,
    pub state: String,
}

/// `peerTls.trustAnchors[]` status object (§13).
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerTlsTrustAnchorStatus {
    pub fingerprint_sha256: String,
    pub not_after_unix_ms: i64,
    pub state: String,
    pub in_use: bool,
}

/// `peerTls.reload` status object (§13).
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerTlsReloadStatus {
    pub last_success_unix_ms: Option<i64>,
    pub last_attempt_unix_ms: Option<i64>,
    pub last_error: Option<String>,
    pub failures: u64,
}

/// `peerTls.admission` status object (§13).
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerTlsAdmissionStatus {
    pub pending_in_use: usize,
    pub pending_max: usize,
    pub serving_in_use: usize,
    pub serving_max: usize,
    pub rejected: u64,
}

/// `peerTls.inbound` status object (§13).
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerTlsInboundStatus {
    pub tls_accepted: u64,
    pub plaintext_accepted: u64,
    pub plaintext_rejected: u64,
    pub plaintext_quiesced: u64,
    pub handshake_failures: u64,
    pub auth_failures: u64,
    pub deadline_expired: u64,
}

/// `peerTls.outbound` status object (§13).
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerTlsOutboundStatus {
    pub tls_connected: u64,
    pub plaintext_retries: u64,
    pub handshake_failures: u64,
    pub auth_failures: u64,
}

/// `peerTls.peers[]` status object (§13).
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerTlsPeerStatus {
    pub node_id: u64,
    pub role: String,
    pub outbound: String,
    pub inbound: String,
    pub outbound_age_ms: Option<u64>,
    pub inbound_age_ms: Option<u64>,
    pub peer_mode: Option<String>,
    pub peer_enforced: Option<bool>,
    pub peer_process_generation: Option<u64>,
    pub binary_version: Option<String>,
    pub cert_not_after_unix_ms: Option<i64>,
    pub last_error: Option<String>,
}

/// `peerTls` status block emitted by `/status` (§13).
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerTlsStatus {
    pub mode: String,
    pub enforced: bool,
    pub enforcement_epoch: Option<String>,
    pub enforced_at_unix_ms: Option<i64>,
    pub enforcement_blocked_reason: Option<String>,
    pub enforcement_blocked_by: Vec<u64>,
    pub latch_error: Option<String>,
    pub fleet_state: String,
    pub fleet_pending_members: Vec<u64>,
    pub fleet_write_error: Option<String>,
    pub regression: Option<PeerTlsRegressionStatus>,
    pub cluster: Option<String>,
    pub node_id: u64,
    pub fips: bool,
    pub material_generation: u64,
    pub process_generation: u64,
    pub trust_cutoff_bound_secs: Option<u64>,
    pub certificate: Option<PeerTlsCertificateStatus>,
    pub intermediates: Vec<PeerTlsIntermediateStatus>,
    pub trust_anchors: Vec<PeerTlsTrustAnchorStatus>,
    pub reload: PeerTlsReloadStatus,
    pub admission: PeerTlsAdmissionStatus,
    pub inbound: PeerTlsInboundStatus,
    pub outbound: PeerTlsOutboundStatus,
    pub peers: Vec<PeerTlsPeerStatus>,
}

/// Snapshot of peer TLS counters for observability and acceptance assertions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PeerTlsStatsSnapshot {
    pub tls_accepted: u64,
    pub plaintext_accepted: u64,
    pub plaintext_rejected: u64,
    pub plaintext_quiesced: u64,
    pub tls_connected: u64,
    pub plaintext_connected: u64,
    pub plaintext_retries: u64,
    pub handshake_failures_in: u64,
    pub handshake_failures_out: u64,
    pub auth_failures_in: u64,
    pub auth_failures_out: u64,
    pub t4_mismatches: u64,
    pub persistent_cache_hits: u64,
    pub late_retries_invalidated: u64,
}

#[derive(Debug, Default)]
struct PeerTlsCounters {
    tls_accepted: AtomicU64,
    plaintext_accepted: AtomicU64,
    plaintext_rejected: AtomicU64,
    plaintext_quiesced: AtomicU64,
    tls_connected: AtomicU64,
    plaintext_connected: AtomicU64,
    plaintext_retries: AtomicU64,
    handshake_failures_in: AtomicU64,
    handshake_failures_out: AtomicU64,
    auth_failures_in: AtomicU64,
    auth_failures_out: AtomicU64,
    t4_mismatches: AtomicU64,
    persistent_cache_hits: AtomicU64,
    late_retries_invalidated: AtomicU64,
}

#[derive(Clone, Debug)]
struct RetryMemoryEntry {
    /// Start of the bounded 30 s observation window (never extended on subsequent retries).
    window_started_at: Instant,
    auth_epoch: u64,
    /// Number of plaintext retries recorded for `(target_id, addr, material_generation)`
    /// within this window.
    retries_in_window: u64,
}

#[derive(Clone, Debug)]
struct PersistentRefusalEntry {
    recorded_at: Instant,
    peer_tls_error: Option<PeerTlsError>,
    detail: String,
}

#[derive(Debug, Default)]
struct RetryAndRefusalState {
    plaintext_retry_memory: HashMap<(u64, String, u64), RetryMemoryEntry>,
    auth_success_epoch: HashMap<u64, u64>,
    persistent_refusals: HashMap<(u64, String, u64), PersistentRefusalEntry>,
}

const MAX_RETIRED_PROCESS_GENERATIONS: usize = 64;

#[derive(Clone, Debug, Default)]
struct PeerHelloHalfObservation {
    observed_at: Option<Instant>,
    state: &'static str,
    membership_log_id: Option<String>,
    local_material_generation: Option<u64>,
    peer_mode: Option<String>,
    peer_enforced: Option<bool>,
    peer_process_generation: Option<u64>,
    peer_material_generation: Option<u64>,
    binary_version: Option<String>,
    cert_not_after_unix_secs: Option<i64>,
    last_error: Option<&'static str>,
}

impl PeerHelloHalfObservation {
    fn unknown() -> Self {
        Self {
            state: "unknown",
            ..Self::default()
        }
    }

    fn clear_to_unknown(&mut self) {
        *self = Self::unknown();
    }
}

#[derive(Clone, Debug)]
struct PeerHelloRecord {
    last_request_seq: u64,
    last_applied_seq: u64,
    retired_process_generations: std::collections::VecDeque<u64>,
    outbound: PeerHelloHalfObservation,
    inbound: PeerHelloHalfObservation,
}

impl PeerHelloRecord {
    fn retire_process_generation(&mut self, pg: u64) {
        if self.retired_process_generations.contains(&pg) {
            return;
        }
        if self.retired_process_generations.len() >= MAX_RETIRED_PROCESS_GENERATIONS {
            self.retired_process_generations.pop_front();
        }
        self.retired_process_generations.push_back(pg);
    }

    fn is_retired_process_generation(&self, pg: u64) -> bool {
        self.retired_process_generations.contains(&pg)
    }
}

impl Default for PeerHelloRecord {
    fn default() -> Self {
        Self {
            last_request_seq: 0,
            last_applied_seq: 0,
            retired_process_generations: std::collections::VecDeque::new(),
            outbound: PeerHelloHalfObservation::unknown(),
            inbound: PeerHelloHalfObservation::unknown(),
        }
    }
}

/// Default drain deadline for quiescing plaintext work during §10.3 cutover.
pub const DEFAULT_CUTOVER_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Minimum interval between reverse `PeerHello` probes triggered by one caller (D-22).
pub const REVERSE_PROBE_MIN_INTERVAL: Duration = Duration::from_secs(1);

/// Shared cancellation epoch for active plaintext inbound/outbound tasks (§10.3).
/// When cutover closes admission, the current epoch is cancelled; if cutover
/// aborts before the rename, admission reopens with a fresh uncancelled epoch.
/// After rename, the cancelled epoch stays in place permanently.
#[derive(Debug, Default)]
pub struct PlaintextEpoch {
    cancelled: AtomicBool,
    notify: Notify,
}

impl PlaintextEpoch {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            cancelled: AtomicBool::new(false),
            notify: Notify::new(),
        })
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Resolves when this epoch is cancelled (register-then-recheck safe).
    pub async fn cancelled(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

/// RAII registration guard for an active inbound plaintext connection task (§10.3 step 2).
/// Dropping the guard removes the task from the active set and drops its completion
/// `oneshot::Sender<()>`, unblocking the cutover join.
pub struct InboundPlaintextGuard {
    id: u64,
    epoch: Arc<PlaintextEpoch>,
    strict: Arc<Mutex<StrictRuntimeState>>,
    stats: Arc<PeerTlsCounters>,
    quiesced: AtomicBool,
    _done_tx: oneshot::Sender<()>,
}

impl fmt::Debug for InboundPlaintextGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InboundPlaintextGuard")
            .field("id", &self.id)
            .field("cancelled", &self.epoch.is_cancelled())
            .finish()
    }
}

impl InboundPlaintextGuard {
    pub fn epoch(&self) -> &Arc<PlaintextEpoch> {
        &self.epoch
    }

    pub fn mark_quiesced(&self) {
        if !self.quiesced.swap(true, Ordering::AcqRel) {
            self.stats.plaintext_quiesced.fetch_add(1, Ordering::AcqRel);
        }
    }
}

impl Drop for InboundPlaintextGuard {
    fn drop(&mut self) {
        if self.epoch.is_cancelled() && !self.quiesced.swap(true, Ordering::AcqRel) {
            self.stats.plaintext_quiesced.fetch_add(1, Ordering::AcqRel);
        }
        let mut st = self.strict.lock().unwrap_or_else(|e| e.into_inner());
        st.active_inbound_plaintext.remove(&self.id);
    }
}

/// RAII guard for an active outbound plaintext exchange (§10.3 step 2).
/// Kept alive through send, flush, response read, decode, D-3 update, and cache write.
pub struct OutboundPlaintextGuard {
    epoch: Arc<PlaintextEpoch>,
    strict: Arc<Mutex<StrictRuntimeState>>,
    drained_notify: Arc<Notify>,
}

impl fmt::Debug for OutboundPlaintextGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutboundPlaintextGuard")
            .field("cancelled", &self.epoch.is_cancelled())
            .finish()
    }
}

impl OutboundPlaintextGuard {
    pub fn epoch(&self) -> &Arc<PlaintextEpoch> {
        &self.epoch
    }
}

impl Drop for OutboundPlaintextGuard {
    fn drop(&mut self) {
        let now_zero = {
            let mut st = self.strict.lock().unwrap_or_else(|e| e.into_inner());
            st.active_outbound_plaintext = st.active_outbound_plaintext.saturating_sub(1);
            st.active_outbound_plaintext == 0
        };
        if now_zero {
            self.drained_notify.notify_waiters();
        }
    }
}

/// Outcome of one §10.3 cutover attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CutoverOutcome {
    AlreadyEnforced,
    NotStrict,
    MissingDataDir,
    AwaitingMembership,
    AwaitingPeerEvidence { blocked_by: Vec<u64> },
    AbortedDrainTimeout,
    AbortedStateChanged,
    LatchWriteFailedBeforeRename { error: String },
    LatchSyncPendingAfterRename { error: String },
    Latched { enforcement_epoch: String },
}

/// Outcome of one §10.4 fleet latch rewrite attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FleetRewriteOutcome {
    NoChange,
    Confirmed,
    DowngradePersisted,
    DiscardedStale,
    AwaitingEvidence { pending_members: Vec<u64> },
    AwaitingRegressionAck { regression_id: String },
    WriteFailed { error: String },
}

/// Candidate-only observation half for D-22 `add_learner` admission.
/// Kept completely apart from fleet `PeerHelloState`.
#[derive(Clone, Debug)]
struct CandidateHalfObservation {
    observed_at: Instant,
    enforced: bool,
    process_generation: u64,
    material_generation: u64,
}

#[derive(Clone, Debug, Default)]
struct CandidateEvidenceRecord {
    outbound: Option<CandidateHalfObservation>,
    inbound: Option<CandidateHalfObservation>,
}

#[derive(Debug)]
struct CandidateEvidenceState {
    entries: HashMap<(u64, String), CandidateEvidenceRecord>,
    reverse_probe_inflight: BTreeSet<u64>,
    reverse_probe_last_at: HashMap<u64, Instant>,
    min_reverse_probe_interval: Duration,
}

impl Default for CandidateEvidenceState {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            reverse_probe_inflight: BTreeSet::new(),
            reverse_probe_last_at: HashMap::new(),
            min_reverse_probe_interval: REVERSE_PROBE_MIN_INTERVAL,
        }
    }
}

#[derive(Debug)]
struct StrictRuntimeState {
    latch_durable: bool,
    cutover_published: bool,
    plaintext_admission_closed: bool,
    cutover_in_progress: bool,
    renamed_irreversible: bool,
    enforcement_epoch: Option<String>,
    enforced_at_unix_ms: Option<i64>,
    latch_error: Option<String>,
    fleet: PeerFleetState,
    fleet_write_error: Option<String>,
    fleet_write_dirty: bool,
    fleet_write_seq: u64,
    last_observed_effective: Option<PeerMembershipRecord>,
    last_observed_committed: Option<PeerMembershipRecord>,
    plaintext_epoch: Arc<PlaintextEpoch>,
    next_inbound_id: u64,
    active_inbound_plaintext: HashMap<u64, oneshot::Receiver<()>>,
    active_outbound_plaintext: usize,
    drain_timeout: Duration,
    #[cfg(test)]
    dir_sync_failure: DirSyncFailure,
    #[cfg(test)]
    fleet_dir_sync_failure: DirSyncFailure,
}

impl Default for StrictRuntimeState {
    fn default() -> Self {
        Self {
            latch_durable: false,
            cutover_published: false,
            plaintext_admission_closed: false,
            cutover_in_progress: false,
            renamed_irreversible: false,
            enforcement_epoch: None,
            enforced_at_unix_ms: None,
            latch_error: None,
            fleet: PeerFleetState::Unconfirmed {},
            fleet_write_error: None,
            fleet_write_dirty: false,
            fleet_write_seq: 0,
            last_observed_effective: None,
            last_observed_committed: None,
            plaintext_epoch: PlaintextEpoch::new(),
            next_inbound_id: 0,
            active_inbound_plaintext: HashMap::new(),
            active_outbound_plaintext: 0,
            drain_timeout: DEFAULT_CUTOVER_DRAIN_TIMEOUT,
            #[cfg(test)]
            dir_sync_failure: DirSyncFailure::None,
            #[cfg(test)]
            fleet_dir_sync_failure: DirSyncFailure::None,
        }
    }
}

/// Optional deterministic async hooks for lot 11g race tests (no sleeps).
#[cfg(test)]
pub(crate) type AsyncTestHook =
    Arc<dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync>;

#[cfg(test)]
#[derive(Default)]
struct PeerTlsTestHooks {
    pre_rename_revalidate: Option<AsyncTestHook>,
    post_fleet_sync_before_publish: Option<AsyncTestHook>,
    inbound_plaintext_post_check: Option<AsyncTestHook>,
    outbound_plaintext_post_read: Option<AsyncTestHook>,
}

#[derive(Debug, Default)]
struct PeerHelloState {
    next_request_seq: u64,
    last_membership_log_id: Option<String>,
    last_membership_record: Option<PeerMembershipRecord>,
    last_local_material_generation: u64,
    peers: HashMap<u64, PeerHelloRecord>,
}

impl PeerHelloState {
    fn sync_context(&mut self, membership_log_id: Option<&str>, local_material_generation: u64) {
        let membership_changed = self.last_membership_log_id.as_deref() != membership_log_id;
        let gen_changed = self.last_local_material_generation != local_material_generation;
        if membership_changed || gen_changed {
            self.last_membership_log_id = membership_log_id.map(str::to_owned);
            self.last_membership_record = None;
            self.last_local_material_generation = local_material_generation;
            for rec in self.peers.values_mut() {
                rec.outbound.clear_to_unknown();
                rec.inbound.clear_to_unknown();
            }
        }
    }

    fn sync_membership_record(
        &mut self,
        record: Option<&PeerMembershipRecord>,
        local_material_generation: u64,
    ) {
        let log_id = record.map(|r| r.log_id.as_str());
        let log_id_changed = self.last_membership_log_id.as_deref() != log_id;
        let gen_changed = self.last_local_material_generation != local_material_generation;
        let record_changed = match (&self.last_membership_record, record) {
            (Some(prev), Some(next)) => prev != next,
            (None, Some(_)) => true,
            (Some(_), None) => true,
            (None, None) => false,
        };
        if record_changed || log_id_changed || gen_changed {
            self.last_membership_log_id = log_id.map(str::to_owned);
            self.last_membership_record = record.cloned();
            self.last_local_material_generation = local_material_generation;
            for rec in self.peers.values_mut() {
                rec.outbound.clear_to_unknown();
                rec.inbound.clear_to_unknown();
            }
        }
    }

    fn invalidate_all(&mut self, local_material_generation: u64) {
        self.last_local_material_generation = local_material_generation;
        for rec in self.peers.values_mut() {
            rec.outbound.clear_to_unknown();
            rec.inbound.clear_to_unknown();
        }
    }
}

#[derive(Clone, Debug)]
struct ActiveMaterialSnapshot {
    material_generation: u64,
    legacy_material: Option<Arc<ValidatedLocalMaterial>>,
    raw_material: Option<Arc<RawLocalMaterial>>,
    leaf_not_before_unix_secs: i64,
    leaf_not_after_unix_secs: i64,
    leaf_state: CertExpiryState,
    intermediate_states: Vec<CertExpiryState>,
    anchor_states: Vec<(CertExpiryState, bool)>,
    active_anchor_fingerprints: Vec<String>,
    client_config: Option<Arc<ClientConfig>>,
    server_config: Option<Arc<ServerConfig>>,
    forward_client_config: Option<Arc<ClientConfig>>,
    forward_server_config: Option<Arc<ServerConfig>>,
}

impl ActiveMaterialSnapshot {
    fn client_config_for(&self, channel: PeerChannel) -> Option<&Arc<ClientConfig>> {
        match channel {
            PeerChannel::Peer => self.client_config.as_ref(),
            PeerChannel::Forward => self.forward_client_config.as_ref(),
        }
    }

    fn server_config_for(&self, channel: PeerChannel) -> Option<&Arc<ServerConfig>> {
        match channel {
            PeerChannel::Peer => self.server_config.as_ref(),
            PeerChannel::Forward => self.forward_server_config.as_ref(),
        }
    }
}

struct ChannelTlsConfigs {
    peer_client: Arc<ClientConfig>,
    peer_server: Arc<ServerConfig>,
    forward_client: Arc<ClientConfig>,
    forward_server: Arc<ServerConfig>,
}

fn build_channel_configs(
    material: &ValidatedLocalMaterial,
    time_provider: &Arc<dyn TimeProvider>,
) -> Result<ChannelTlsConfigs, PeerTlsError> {
    Ok(ChannelTlsConfigs {
        peer_client: build_client_config_with_time_provider(
            material,
            PeerChannel::Peer,
            Arc::clone(time_provider),
        )?,
        peer_server: build_server_config_with_time_provider(
            material,
            PeerChannel::Peer,
            Arc::clone(time_provider),
        )?,
        forward_client: build_client_config_with_time_provider(
            material,
            PeerChannel::Forward,
            Arc::clone(time_provider),
        )?,
        forward_server: build_server_config_with_time_provider(
            material,
            PeerChannel::Forward,
            Arc::clone(time_provider),
        )?,
    })
}

#[derive(Clone, Debug)]
struct ReloadState {
    last_success_unix_ms: Option<i64>,
    last_attempt_unix_ms: Option<i64>,
    last_error: Option<&'static str>,
    failures: u64,
    next_attempt_seq: u64,
    last_applied_attempt_seq: u64,
    reload_interval_secs: u64,
    cutoff_admission_secs: u64,
    cutoff_serving_secs: u64,
}

impl Default for ReloadState {
    fn default() -> Self {
        Self {
            last_success_unix_ms: None,
            last_attempt_unix_ms: None,
            last_error: None,
            failures: 0,
            next_attempt_seq: 0,
            last_applied_attempt_seq: 0,
            reload_interval_secs: DEFAULT_PEER_TLS_RELOAD_SECS,
            cutoff_admission_secs: DEFAULT_PEER_ADMISSION_TIMEOUT.as_secs(),
            cutoff_serving_secs: DEFAULT_PEER_FIRST_FRAME_IDLE_TIMEOUT.as_secs(),
        }
    }
}

#[derive(Debug)]
struct PeerTlsDynamicState {
    active: ActiveMaterialSnapshot,
    reload: ReloadState,
}

/// Process-local handle owning peer TLS mode, validated configs, dynamic reload
/// state, independent time tick, `PeerHello` evidence, dialer/listener helpers,
/// §8.3 retry memory, and §9 persistent refusal cache (lots 11c/11e+).
pub struct PeerTlsRuntime {
    mode: PeerTlsMode,
    enforce_mode: PeerTlsEnforceMode,
    ack_regression: Option<String>,
    data_dir: Option<PathBuf>,
    cluster: Option<String>,
    node_id: u64,
    allowed_prefix: Option<String>,
    process_generation: u64,
    dynamic: RwLock<PeerTlsDynamicState>,
    time_provider: Arc<dyn TimeProvider>,
    stats: Arc<PeerTlsCounters>,
    state: Arc<Mutex<RetryAndRefusalState>>,
    peer_hello: Arc<Mutex<PeerHelloState>>,
    candidate_evidence: Arc<Mutex<CandidateEvidenceState>>,
    strict_state: Arc<Mutex<StrictRuntimeState>>,
    outbound_drained_notify: Arc<Notify>,
    plaintext_closed: AtomicBool,
    enforced: AtomicBool,
    latch_write_lock: Arc<tokio::sync::Mutex<()>>,
    reload_notify: Arc<Notify>,
    #[cfg(test)]
    pre_retry_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    test_hooks: tokio::sync::Mutex<PeerTlsTestHooks>,
    #[cfg(test)]
    candidate_evidence_notify: Arc<Notify>,
}

impl fmt::Debug for PeerTlsRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerTlsRuntime")
            .field("mode", &self.mode)
            .field("cluster", &self.cluster)
            .field("node_id", &self.node_id)
            .field("process_generation", &self.process_generation)
            .field("material_generation", &self.material_generation())
            .finish()
    }
}

fn duration_ceil_secs(d: Duration) -> u64 {
    d.as_secs() + u64::from(d.subsec_nanos() > 0)
}

impl PeerTlsRuntime {
    /// Creates an `off` (plaintext-only) peer transport runtime (Rule T-9).
    pub fn off(node_id: u64) -> Arc<Self> {
        Arc::new(Self {
            mode: PeerTlsMode::Off,
            enforce_mode: PeerTlsEnforceMode::Confirmed,
            ack_regression: None,
            data_dir: None,
            cluster: None,
            node_id,
            allowed_prefix: None,
            process_generation: generate_process_generation(),
            dynamic: RwLock::new(PeerTlsDynamicState {
                active: ActiveMaterialSnapshot {
                    material_generation: 0,
                    legacy_material: None,
                    raw_material: None,
                    leaf_not_before_unix_secs: 0,
                    leaf_not_after_unix_secs: 0,
                    leaf_state: CertExpiryState::Expired,
                    intermediate_states: Vec::new(),
                    anchor_states: Vec::new(),
                    active_anchor_fingerprints: Vec::new(),
                    client_config: None,
                    server_config: None,
                    forward_client_config: None,
                    forward_server_config: None,
                },
                reload: ReloadState {
                    reload_interval_secs: 0,
                    ..ReloadState::default()
                },
            }),
            time_provider: Arc::new(DefaultTimeProvider),
            stats: Arc::new(PeerTlsCounters::default()),
            state: Arc::new(Mutex::new(RetryAndRefusalState::default())),
            peer_hello: Arc::new(Mutex::new(PeerHelloState::default())),
            candidate_evidence: Arc::new(Mutex::new(CandidateEvidenceState::default())),
            strict_state: Arc::new(Mutex::new(StrictRuntimeState::default())),
            outbound_drained_notify: Arc::new(Notify::new()),
            plaintext_closed: AtomicBool::new(false),
            enforced: AtomicBool::new(false),
            latch_write_lock: Arc::new(tokio::sync::Mutex::new(())),
            reload_notify: Arc::new(Notify::new()),
            #[cfg(test)]
            pre_retry_hook: Mutex::new(None),
            #[cfg(test)]
            test_hooks: tokio::sync::Mutex::new(PeerTlsTestHooks::default()),
            #[cfg(test)]
            candidate_evidence_notify: Arc::new(Notify::new()),
        })
    }

    /// Creates a `permissive` runtime with the system wall-clock `TimeProvider`.
    pub fn permissive(
        node_id: u64,
        cluster: impl Into<String>,
        allowed_prefix: Option<String>,
        material: Arc<ValidatedLocalMaterial>,
    ) -> Result<Arc<Self>, PeerTlsError> {
        Self::permissive_with_time_provider(
            node_id,
            cluster,
            allowed_prefix,
            material,
            Arc::new(DefaultTimeProvider),
        )
    }

    /// Creates a `permissive` runtime with an explicit `TimeProvider` (tests).
    pub fn permissive_with_time_provider(
        node_id: u64,
        cluster: impl Into<String>,
        allowed_prefix: Option<String>,
        material: Arc<ValidatedLocalMaterial>,
        time_provider: Arc<dyn TimeProvider>,
    ) -> Result<Arc<Self>, PeerTlsError> {
        let cluster = cluster.into();
        if !is_valid_dns1123_subdomain(&cluster) {
            return Err(PeerTlsError::InvalidClusterName);
        }
        if let Some(prefix) = allowed_prefix.as_deref()
            && !is_valid_dns1123_label(prefix)
        {
            return Err(PeerTlsError::InvalidNodeNamePrefix);
        }
        if material.identity.cluster != cluster {
            return Err(PeerTlsError::ClusterMismatch);
        }
        if material.identity.node_id != node_id {
            return Err(PeerTlsError::NodeIdMismatch);
        }
        let configs = build_channel_configs(&material, &time_provider)?;
        let now_secs = time_provider
            .current_time()
            .and_then(|t| i64::try_from(t.as_secs()).ok())
            .unwrap_or(material.leaf_not_before_unix_secs);
        let leaf_state = CertExpiryState::classify(
            material.leaf_not_before_unix_secs,
            material.leaf_not_after_unix_secs,
            now_secs,
        );
        let anchor_states = material
            .anchor_validities
            .iter()
            .map(|a| {
                let st = CertExpiryState::classify(
                    a.not_before_unix_secs,
                    a.not_after_unix_secs,
                    now_secs,
                );
                let in_use = matches!(st, CertExpiryState::Ok | CertExpiryState::Expiring);
                (st, in_use)
            })
            .collect();
        let now_ms = time_provider.current_time().map(unix_time_to_unix_ms);
        Ok(Arc::new(Self {
            mode: PeerTlsMode::Permissive,
            enforce_mode: PeerTlsEnforceMode::Confirmed,
            ack_regression: None,
            data_dir: None,
            cluster: Some(cluster),
            node_id,
            allowed_prefix,
            process_generation: generate_process_generation(),
            dynamic: RwLock::new(PeerTlsDynamicState {
                active: ActiveMaterialSnapshot {
                    material_generation: 1,
                    leaf_not_before_unix_secs: material.leaf_not_before_unix_secs,
                    leaf_not_after_unix_secs: material.leaf_not_after_unix_secs,
                    leaf_state,
                    intermediate_states: Vec::new(),
                    anchor_states,
                    active_anchor_fingerprints: Vec::new(),
                    legacy_material: Some(material),
                    raw_material: None,
                    client_config: Some(configs.peer_client),
                    server_config: Some(configs.peer_server),
                    forward_client_config: Some(configs.forward_client),
                    forward_server_config: Some(configs.forward_server),
                },
                reload: ReloadState {
                    last_success_unix_ms: now_ms,
                    last_attempt_unix_ms: now_ms,
                    ..ReloadState::default()
                },
            }),
            time_provider,
            stats: Arc::new(PeerTlsCounters::default()),
            state: Arc::new(Mutex::new(RetryAndRefusalState::default())),
            peer_hello: Arc::new(Mutex::new(PeerHelloState::default())),
            candidate_evidence: Arc::new(Mutex::new(CandidateEvidenceState::default())),
            strict_state: Arc::new(Mutex::new(StrictRuntimeState::default())),
            outbound_drained_notify: Arc::new(Notify::new()),
            plaintext_closed: AtomicBool::new(false),
            enforced: AtomicBool::new(false),
            latch_write_lock: Arc::new(tokio::sync::Mutex::new(())),
            reload_notify: Arc::new(Notify::new()),
            #[cfg(test)]
            pre_retry_hook: Mutex::new(None),
            #[cfg(test)]
            test_hooks: tokio::sync::Mutex::new(PeerTlsTestHooks::default()),
            #[cfg(test)]
            candidate_evidence_notify: Arc::new(Notify::new()),
        }))
    }

    /// Creates a `permissive` runtime backed by [`RawLocalMaterial`] for full dynamic
    /// reload, independent time-tick anchor rotation, and SHA-256 status reporting (§12.1, §13).
    pub fn permissive_with_raw_material(
        node_id: u64,
        cluster: impl Into<String>,
        allowed_prefix: Option<String>,
        raw_material: RawLocalMaterial,
        now: UnixTime,
    ) -> Result<Arc<Self>, PeerTlsError> {
        Self::permissive_with_raw_material_and_time_provider(
            node_id,
            cluster,
            allowed_prefix,
            raw_material,
            Arc::new(DefaultTimeProvider),
            now,
        )
    }

    /// Same as [`Self::permissive_with_raw_material`] with an explicit `TimeProvider` (tests).
    pub fn permissive_with_raw_material_and_time_provider(
        node_id: u64,
        cluster: impl Into<String>,
        allowed_prefix: Option<String>,
        raw_material: RawLocalMaterial,
        time_provider: Arc<dyn TimeProvider>,
        now: UnixTime,
    ) -> Result<Arc<Self>, PeerTlsError> {
        let cluster = cluster.into();
        if !is_valid_dns1123_subdomain(&cluster) {
            return Err(PeerTlsError::InvalidClusterName);
        }
        if let Some(prefix) = allowed_prefix.as_deref()
            && !is_valid_dns1123_label(prefix)
        {
            return Err(PeerTlsError::InvalidNodeNamePrefix);
        }
        if raw_material.identity.cluster != cluster {
            return Err(PeerTlsError::ClusterMismatch);
        }
        if raw_material.identity.node_id != node_id {
            return Err(PeerTlsError::NodeIdMismatch);
        }
        let evaluated = raw_material.evaluate_at(now)?;
        let (client_config, server_config, forward_client_config, forward_server_config) =
            if evaluated.usable {
                let temp = ValidatedLocalMaterial {
                    identity: raw_material.identity.clone(),
                    leaf_not_before_unix_secs: raw_material.leaf_not_before_unix_secs,
                    leaf_not_after_unix_secs: raw_material.leaf_not_after_unix_secs,
                    earliest_not_after_unix_secs: raw_material.leaf_not_after_unix_secs,
                    anchor_validities: raw_material
                        .anchors
                        .iter()
                        .map(|a| ValidatedAnchor {
                            not_before_unix_secs: a.not_before_unix_secs,
                            not_after_unix_secs: a.not_after_unix_secs,
                        })
                        .collect(),
                    roots: evaluated.roots,
                    certified_key: Arc::clone(&raw_material.certified_key),
                };
                let c = build_channel_configs(&temp, &time_provider)?;
                (
                    Some(c.peer_client),
                    Some(c.peer_server),
                    Some(c.forward_client),
                    Some(c.forward_server),
                )
            } else {
                (None, None, None, None)
            };
        let now_ms = unix_time_to_unix_ms(now);
        let raw_arc = Arc::new(raw_material);
        let process_generation = generate_process_generation();
        tracing::info!(
            event = "peer_tls.material.loaded",
            node_id,
            cluster,
            material_generation = 1_u64,
            process_generation,
            leaf_fingerprint_sha256 = %raw_arc.leaf_fingerprint_sha256,
            bundle_fingerprint_sha256 = %raw_arc.bundle_fingerprint_sha256,
            "peer TLS material loaded"
        );
        Ok(Arc::new(Self {
            mode: PeerTlsMode::Permissive,
            enforce_mode: PeerTlsEnforceMode::Confirmed,
            ack_regression: None,
            data_dir: None,
            cluster: Some(cluster),
            node_id,
            allowed_prefix,
            process_generation,
            dynamic: RwLock::new(PeerTlsDynamicState {
                active: ActiveMaterialSnapshot {
                    material_generation: 1,
                    leaf_not_before_unix_secs: raw_arc.leaf_not_before_unix_secs,
                    leaf_not_after_unix_secs: raw_arc.leaf_not_after_unix_secs,
                    leaf_state: evaluated.leaf_state,
                    intermediate_states: evaluated.intermediate_states,
                    anchor_states: evaluated.anchor_states,
                    active_anchor_fingerprints: evaluated.active_anchor_fingerprints,
                    legacy_material: None,
                    raw_material: Some(raw_arc),
                    client_config,
                    server_config,
                    forward_client_config,
                    forward_server_config,
                },
                reload: ReloadState {
                    last_success_unix_ms: Some(now_ms),
                    last_attempt_unix_ms: Some(now_ms),
                    ..ReloadState::default()
                },
            }),
            time_provider,
            stats: Arc::new(PeerTlsCounters::default()),
            state: Arc::new(Mutex::new(RetryAndRefusalState::default())),
            peer_hello: Arc::new(Mutex::new(PeerHelloState::default())),
            candidate_evidence: Arc::new(Mutex::new(CandidateEvidenceState::default())),
            strict_state: Arc::new(Mutex::new(StrictRuntimeState::default())),
            outbound_drained_notify: Arc::new(Notify::new()),
            plaintext_closed: AtomicBool::new(false),
            enforced: AtomicBool::new(false),
            latch_write_lock: Arc::new(tokio::sync::Mutex::new(())),
            reload_notify: Arc::new(Notify::new()),
            #[cfg(test)]
            pre_retry_hook: Mutex::new(None),
            #[cfg(test)]
            test_hooks: tokio::sync::Mutex::new(PeerTlsTestHooks::default()),
            #[cfg(test)]
            candidate_evidence_notify: Arc::new(Notify::new()),
        }))
    }

    /// Creates a `strict` runtime backed by [`RawLocalMaterial`] and a data directory
    /// for the §10.3 enforcement latch and §10.4 fleet state machine (ODB-RAFT-11g).
    #[allow(clippy::too_many_arguments)]
    pub fn strict_with_raw_material(
        node_id: u64,
        cluster: impl Into<String>,
        allowed_prefix: Option<String>,
        raw_material: RawLocalMaterial,
        enforce_mode: PeerTlsEnforceMode,
        ack_regression: Option<String>,
        data_dir: Option<PathBuf>,
        now: UnixTime,
    ) -> Result<Arc<Self>, PeerTlsError> {
        Self::strict_with_raw_material_and_time_provider(
            node_id,
            cluster,
            allowed_prefix,
            raw_material,
            enforce_mode,
            ack_regression,
            data_dir,
            Arc::new(DefaultTimeProvider),
            now,
        )
    }

    /// Same as [`Self::strict_with_raw_material`] with an explicit `TimeProvider` (tests).
    #[allow(clippy::too_many_arguments)]
    pub fn strict_with_raw_material_and_time_provider(
        node_id: u64,
        cluster: impl Into<String>,
        allowed_prefix: Option<String>,
        raw_material: RawLocalMaterial,
        enforce_mode: PeerTlsEnforceMode,
        ack_regression: Option<String>,
        data_dir: Option<PathBuf>,
        time_provider: Arc<dyn TimeProvider>,
        now: UnixTime,
    ) -> Result<Arc<Self>, PeerTlsError> {
        let cluster = cluster.into();
        if !is_valid_dns1123_subdomain(&cluster) {
            return Err(PeerTlsError::InvalidClusterName);
        }
        if let Some(prefix) = allowed_prefix.as_deref()
            && !is_valid_dns1123_label(prefix)
        {
            return Err(PeerTlsError::InvalidNodeNamePrefix);
        }
        if raw_material.identity.cluster != cluster {
            return Err(PeerTlsError::ClusterMismatch);
        }
        if raw_material.identity.node_id != node_id {
            return Err(PeerTlsError::NodeIdMismatch);
        }
        let evaluated = raw_material.evaluate_at(now)?;
        let (client_config, server_config, forward_client_config, forward_server_config) =
            if evaluated.usable {
                let temp = ValidatedLocalMaterial {
                    identity: raw_material.identity.clone(),
                    leaf_not_before_unix_secs: raw_material.leaf_not_before_unix_secs,
                    leaf_not_after_unix_secs: raw_material.leaf_not_after_unix_secs,
                    earliest_not_after_unix_secs: raw_material.leaf_not_after_unix_secs,
                    anchor_validities: raw_material
                        .anchors
                        .iter()
                        .map(|a| ValidatedAnchor {
                            not_before_unix_secs: a.not_before_unix_secs,
                            not_after_unix_secs: a.not_after_unix_secs,
                        })
                        .collect(),
                    roots: evaluated.roots,
                    certified_key: Arc::clone(&raw_material.certified_key),
                };
                let c = build_channel_configs(&temp, &time_provider)?;
                (
                    Some(c.peer_client),
                    Some(c.peer_server),
                    Some(c.forward_client),
                    Some(c.forward_server),
                )
            } else {
                (None, None, None, None)
            };
        let now_ms = unix_time_to_unix_ms(now);
        let raw_arc = Arc::new(raw_material);
        let process_generation = generate_process_generation();
        tracing::info!(
            event = "peer_tls.material.loaded",
            node_id,
            cluster,
            mode = "strict",
            enforce_mode = enforce_mode.as_str(),
            material_generation = 1_u64,
            process_generation,
            leaf_fingerprint_sha256 = %raw_arc.leaf_fingerprint_sha256,
            bundle_fingerprint_sha256 = %raw_arc.bundle_fingerprint_sha256,
            "peer TLS material loaded"
        );
        Ok(Arc::new(Self {
            mode: PeerTlsMode::Strict,
            enforce_mode,
            ack_regression: ack_regression.filter(|s| !s.is_empty()),
            data_dir,
            cluster: Some(cluster),
            node_id,
            allowed_prefix,
            process_generation,
            dynamic: RwLock::new(PeerTlsDynamicState {
                active: ActiveMaterialSnapshot {
                    material_generation: 1,
                    leaf_not_before_unix_secs: raw_arc.leaf_not_before_unix_secs,
                    leaf_not_after_unix_secs: raw_arc.leaf_not_after_unix_secs,
                    leaf_state: evaluated.leaf_state,
                    intermediate_states: evaluated.intermediate_states,
                    anchor_states: evaluated.anchor_states,
                    active_anchor_fingerprints: evaluated.active_anchor_fingerprints,
                    legacy_material: None,
                    raw_material: Some(raw_arc),
                    client_config,
                    server_config,
                    forward_client_config,
                    forward_server_config,
                },
                reload: ReloadState {
                    last_success_unix_ms: Some(now_ms),
                    last_attempt_unix_ms: Some(now_ms),
                    ..ReloadState::default()
                },
            }),
            time_provider,
            stats: Arc::new(PeerTlsCounters::default()),
            state: Arc::new(Mutex::new(RetryAndRefusalState::default())),
            peer_hello: Arc::new(Mutex::new(PeerHelloState::default())),
            candidate_evidence: Arc::new(Mutex::new(CandidateEvidenceState::default())),
            strict_state: Arc::new(Mutex::new(StrictRuntimeState::default())),
            outbound_drained_notify: Arc::new(Notify::new()),
            plaintext_closed: AtomicBool::new(false),
            enforced: AtomicBool::new(false),
            latch_write_lock: Arc::new(tokio::sync::Mutex::new(())),
            reload_notify: Arc::new(Notify::new()),
            #[cfg(test)]
            pre_retry_hook: Mutex::new(None),
            #[cfg(test)]
            test_hooks: tokio::sync::Mutex::new(PeerTlsTestHooks::default()),
            #[cfg(test)]
            candidate_evidence_notify: Arc::new(Notify::new()),
        }))
    }

    #[cfg(test)]
    pub(crate) fn set_pre_retry_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.pre_retry_hook.lock().expect("pre_retry_hook mutex") = hook;
    }

    /// Configures reload polling period and trust-cutoff deadline parameters (§12.1).
    pub fn configure_reload_and_cutoff(
        &self,
        reload_interval_secs: u64,
        admission_timeout: Duration,
        max_serving_limit: Duration,
    ) {
        let mut guard = self.dynamic.write().unwrap_or_else(|e| e.into_inner());
        guard.reload.reload_interval_secs = reload_interval_secs;
        guard.reload.cutoff_admission_secs = duration_ceil_secs(admission_timeout);
        guard.reload.cutoff_serving_secs = duration_ceil_secs(max_serving_limit);
    }

    /// Updates trust-cutoff deadline parameters without overwriting `reload_interval_secs` (§12.1).
    pub fn configure_cutoff_timeouts(
        &self,
        admission_timeout: Duration,
        max_serving_limit: Duration,
    ) {
        let mut guard = self.dynamic.write().unwrap_or_else(|e| e.into_inner());
        guard.reload.cutoff_admission_secs = duration_ceil_secs(admission_timeout);
        guard.reload.cutoff_serving_secs = duration_ceil_secs(max_serving_limit);
    }

    /// Returns a `Notify` signalled whenever material generation changes or reload completes.
    pub fn reload_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.reload_notify)
    }

    /// Allocates a strictly increasing reload attempt sequence number so late completions
    /// cannot overwrite a newer reload (§12.1).
    pub fn allocate_reload_attempt_seq(&self) -> u64 {
        let mut guard = self.dynamic.write().unwrap_or_else(|e| e.into_inner());
        guard.reload.next_attempt_seq = guard.reload.next_attempt_seq.saturating_add(1);
        guard.reload.next_attempt_seq
    }

    /// Atomically publishes a newly validated [`RawLocalMaterial`] if `attempt_seq` is not
    /// stale and the content differs from the active generation (§12.1, Rule T-6).
    ///
    /// Returns `Ok(true)` when a new generation was published, `Ok(false)` when contents
    /// were unchanged or `attempt_seq` was superseded by a newer attempt.
    pub fn reload_material(
        &self,
        raw_material: RawLocalMaterial,
        attempt_seq: u64,
        now: UnixTime,
    ) -> Result<bool, PeerTlsError> {
        let _span = opendb_common::perf_timing::Span::start(&PERF_PEER_TLS_RELOAD);
        let Some(cluster) = self.cluster.as_deref() else {
            return Err(PeerTlsError::InvalidClusterName);
        };
        if raw_material.identity.cluster != cluster {
            return Err(PeerTlsError::ClusterMismatch);
        }
        if raw_material.identity.node_id != self.node_id {
            return Err(PeerTlsError::NodeIdMismatch);
        }
        let evaluated = raw_material.evaluate_at(now)?;
        if !evaluated.usable {
            return Err(PeerTlsError::NoUsableTrustAnchor);
        }
        let temp = ValidatedLocalMaterial {
            identity: raw_material.identity.clone(),
            leaf_not_before_unix_secs: raw_material.leaf_not_before_unix_secs,
            leaf_not_after_unix_secs: raw_material.leaf_not_after_unix_secs,
            earliest_not_after_unix_secs: raw_material.leaf_not_after_unix_secs,
            anchor_validities: raw_material
                .anchors
                .iter()
                .map(|a| ValidatedAnchor {
                    not_before_unix_secs: a.not_before_unix_secs,
                    not_after_unix_secs: a.not_after_unix_secs,
                })
                .collect(),
            roots: evaluated.roots,
            certified_key: Arc::clone(&raw_material.certified_key),
        };
        let configs = build_channel_configs(&temp, &self.time_provider)?;
        let now_ms = unix_time_to_unix_ms(now);
        let generation_bumped: Option<(u64, String, String)>;
        {
            let mut guard = self.dynamic.write().unwrap_or_else(|e| e.into_inner());
            if attempt_seq < guard.reload.last_applied_attempt_seq {
                // Late completion older than the newest applied attempt: discard (§12.1).
                return Ok(false);
            }
            guard.reload.last_applied_attempt_seq = attempt_seq;
            guard.reload.last_attempt_unix_ms = Some(now_ms);
            guard.reload.last_success_unix_ms = Some(now_ms);
            guard.reload.last_error = None;

            let same_content = guard.active.raw_material.as_deref().is_some_and(|prev| {
                prev.content_fingerprint_sha256 == raw_material.content_fingerprint_sha256
            }) && guard.active.client_config.is_some()
                && guard.active.server_config.is_some()
                && guard.active.forward_client_config.is_some()
                && guard.active.forward_server_config.is_some();
            if same_content {
                return Ok(false);
            }

            let next_gen = guard.active.material_generation.saturating_add(1);
            let new_leaf_fp = raw_material.leaf_fingerprint_sha256.clone();
            let new_bundle_fp = raw_material.bundle_fingerprint_sha256.clone();
            guard.active = ActiveMaterialSnapshot {
                material_generation: next_gen,
                leaf_not_before_unix_secs: raw_material.leaf_not_before_unix_secs,
                leaf_not_after_unix_secs: raw_material.leaf_not_after_unix_secs,
                leaf_state: evaluated.leaf_state,
                intermediate_states: evaluated.intermediate_states,
                anchor_states: evaluated.anchor_states,
                active_anchor_fingerprints: evaluated.active_anchor_fingerprints,
                legacy_material: None,
                raw_material: Some(Arc::new(raw_material)),
                client_config: Some(configs.peer_client),
                server_config: Some(configs.peer_server),
                forward_client_config: Some(configs.forward_client),
                forward_server_config: Some(configs.forward_server),
            };
            generation_bumped = Some((next_gen, new_leaf_fp, new_bundle_fp));
        }
        if let Some((next_gen, new_leaf_fp, new_bundle_fp)) = generation_bumped {
            // Invalidate retry/refusal/PeerHello evidence on generation bump (§10.3, §12.1).
            {
                let mut rs = self.state.lock().unwrap_or_else(|e| e.into_inner());
                rs.plaintext_retry_memory.clear();
                rs.persistent_refusals.clear();
            }
            {
                let mut ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
                ph.invalidate_all(next_gen);
            }
            self.reload_notify.notify_waiters();
            tracing::info!(
                event = "peer_tls.material.loaded",
                node_id = self.node_id,
                cluster = cluster,
                material_generation = next_gen,
                leaf_fingerprint_sha256 = %new_leaf_fp,
                bundle_fingerprint_sha256 = %new_bundle_fp,
                "peer TLS material reloaded"
            );
            return Ok(true);
        }
        Ok(false)
    }

    /// Records a failed reload attempt while preserving the active generation (Rule T-6, §12.1).
    pub fn record_reload_failure(
        &self,
        error_class: &'static str,
        attempt_seq: u64,
        now: UnixTime,
    ) {
        let now_ms = unix_time_to_unix_ms(now);
        let failures = {
            let mut guard = self.dynamic.write().unwrap_or_else(|e| e.into_inner());
            if attempt_seq < guard.reload.last_applied_attempt_seq {
                return;
            }
            guard.reload.last_applied_attempt_seq = attempt_seq;
            guard.reload.last_attempt_unix_ms = Some(now_ms);
            guard.reload.last_error = Some(error_class);
            guard.reload.failures = guard.reload.failures.saturating_add(1);
            guard.reload.failures
        };
        tracing::warn!(
            event = "peer_tls.reload.failed",
            node_id = self.node_id,
            error_class,
            failures,
            "peer TLS reload failed; keeping previous generation"
        );
    }

    /// Re-evaluates leaf, intermediate, and anchor validity at `now`, independent of files (§12.1).
    ///
    /// Expired anchors leave the trust set; future anchors that became valid enter it; an
    /// expired local leaf or empty active anchor set withdraws client/server configs (the last
    /// valid configuration is never retained).
    pub fn tick_time(&self, now: UnixTime) -> TimeTickOutcome {
        let now_secs = match unix_time_to_i64(now) {
            Ok(secs) => secs,
            Err(_) => {
                return TimeTickOutcome {
                    usable: false,
                    active_anchors_changed: false,
                    state_changed: false,
                    material_generation: self.material_generation(),
                };
            }
        };

        let (prev_snapshot, mode) = {
            let guard = self.dynamic.read().unwrap_or_else(|e| e.into_inner());
            (guard.active.clone(), self.mode)
        };
        if mode == PeerTlsMode::Off {
            return TimeTickOutcome {
                usable: false,
                active_anchors_changed: false,
                state_changed: false,
                material_generation: 0,
            };
        }

        // Full raw-material path (supports adding/removing individual anchors dynamically).
        if let Some(raw) = prev_snapshot.raw_material.clone() {
            let Ok(evaluated) = raw.evaluate_at(now) else {
                return TimeTickOutcome {
                    usable: false,
                    active_anchors_changed: false,
                    state_changed: false,
                    material_generation: prev_snapshot.material_generation,
                };
            };
            let active_anchors_changed =
                evaluated.active_anchor_fingerprints != prev_snapshot.active_anchor_fingerprints;
            let state_changed = evaluated.leaf_state != prev_snapshot.leaf_state
                || evaluated.intermediate_states != prev_snapshot.intermediate_states
                || evaluated.anchor_states != prev_snapshot.anchor_states
                || active_anchors_changed;
            let usability_changed = evaluated.usable != prev_snapshot.client_config.is_some();

            if !state_changed && !usability_changed {
                return TimeTickOutcome {
                    usable: evaluated.usable,
                    active_anchors_changed: false,
                    state_changed: false,
                    material_generation: prev_snapshot.material_generation,
                };
            }

            let (new_client, new_server, new_fwd_client, new_fwd_server) = if evaluated.usable {
                let temp = ValidatedLocalMaterial {
                    identity: raw.identity.clone(),
                    leaf_not_before_unix_secs: raw.leaf_not_before_unix_secs,
                    leaf_not_after_unix_secs: raw.leaf_not_after_unix_secs,
                    earliest_not_after_unix_secs: raw.leaf_not_after_unix_secs,
                    anchor_validities: raw
                        .anchors
                        .iter()
                        .map(|a| ValidatedAnchor {
                            not_before_unix_secs: a.not_before_unix_secs,
                            not_after_unix_secs: a.not_after_unix_secs,
                        })
                        .collect(),
                    roots: evaluated.roots,
                    certified_key: Arc::clone(&raw.certified_key),
                };
                match build_channel_configs(&temp, &self.time_provider) {
                    Ok(c) => (
                        Some(c.peer_client),
                        Some(c.peer_server),
                        Some(c.forward_client),
                        Some(c.forward_server),
                    ),
                    Err(_) => (None, None, None, None),
                }
            } else {
                (None, None, None, None)
            };

            let mut bumped_gen = None;
            let final_gen = {
                let mut guard = self.dynamic.write().unwrap_or_else(|e| e.into_inner());
                // Only apply if a concurrent reload did not already replace the material.
                if guard.active.material_generation != prev_snapshot.material_generation {
                    return TimeTickOutcome {
                        usable: guard.active.client_config.is_some(),
                        active_anchors_changed: false,
                        state_changed: false,
                        material_generation: guard.active.material_generation,
                    };
                }
                let next_gen = if active_anchors_changed {
                    let g = guard.active.material_generation.saturating_add(1);
                    bumped_gen = Some(g);
                    g
                } else {
                    guard.active.material_generation
                };
                guard.active.material_generation = next_gen;
                guard.active.leaf_state = evaluated.leaf_state;
                guard.active.intermediate_states = evaluated.intermediate_states;
                guard.active.anchor_states = evaluated.anchor_states;
                guard.active.active_anchor_fingerprints = evaluated.active_anchor_fingerprints;
                if active_anchors_changed || usability_changed {
                    guard.active.client_config = new_client;
                    guard.active.server_config = new_server;
                    guard.active.forward_client_config = new_fwd_client;
                    guard.active.forward_server_config = new_fwd_server;
                }
                next_gen
            };

            if let Some(g) = bumped_gen {
                let mut rs = self.state.lock().unwrap_or_else(|e| e.into_inner());
                rs.plaintext_retry_memory.clear();
                rs.persistent_refusals.clear();
                drop(rs);
                let mut ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
                ph.invalidate_all(g);
                drop(ph);
                self.reload_notify.notify_waiters();
            }
            if evaluated.leaf_state != prev_snapshot.leaf_state {
                tracing::info!(
                    event = "peer_tls.certificate.state",
                    node_id = self.node_id,
                    role = "leaf",
                    previous_state = prev_snapshot.leaf_state.as_str(),
                    state = evaluated.leaf_state.as_str(),
                    material_generation = final_gen,
                    "peer TLS leaf certificate state changed"
                );
            }
            if state_changed {
                tracing::info!(
                    event = "peer_tls.certificate.state",
                    node_id = self.node_id,
                    usable = evaluated.usable,
                    active_anchors_changed,
                    material_generation = final_gen,
                    "peer TLS material state updated on time tick"
                );
            }
            return TimeTickOutcome {
                usable: evaluated.usable,
                active_anchors_changed,
                state_changed,
                material_generation: final_gen,
            };
        }

        // Legacy 11c path (without raw anchor DERs): still withdraws configs on expiry.
        if let Some(legacy) = prev_snapshot.legacy_material.clone() {
            let leaf_state = CertExpiryState::classify(
                legacy.leaf_not_before_unix_secs,
                legacy.leaf_not_after_unix_secs,
                now_secs,
            );
            let anchor_states: Vec<(CertExpiryState, bool)> = legacy
                .anchor_validities
                .iter()
                .map(|a| {
                    let st = CertExpiryState::classify(
                        a.not_before_unix_secs,
                        a.not_after_unix_secs,
                        now_secs,
                    );
                    (
                        st,
                        matches!(st, CertExpiryState::Ok | CertExpiryState::Expiring),
                    )
                })
                .collect();
            let usable = matches!(leaf_state, CertExpiryState::Ok | CertExpiryState::Expiring)
                && anchor_states.iter().any(|(_, in_use)| *in_use);
            let state_changed = leaf_state != prev_snapshot.leaf_state
                || anchor_states != prev_snapshot.anchor_states;
            let mut guard = self.dynamic.write().unwrap_or_else(|e| e.into_inner());
            if guard.active.material_generation != prev_snapshot.material_generation {
                return TimeTickOutcome {
                    usable: guard.active.client_config.is_some(),
                    active_anchors_changed: false,
                    state_changed: false,
                    material_generation: guard.active.material_generation,
                };
            }
            guard.active.leaf_state = leaf_state;
            guard.active.anchor_states = anchor_states;
            if !usable {
                guard.active.client_config = None;
                guard.active.server_config = None;
                guard.active.forward_client_config = None;
                guard.active.forward_server_config = None;
            } else if guard.active.client_config.is_none()
                && let Ok(c) = build_channel_configs(&legacy, &self.time_provider)
            {
                guard.active.client_config = Some(c.peer_client);
                guard.active.server_config = Some(c.peer_server);
                guard.active.forward_client_config = Some(c.forward_client);
                guard.active.forward_server_config = Some(c.forward_server);
            }
            return TimeTickOutcome {
                usable,
                active_anchors_changed: false,
                state_changed,
                material_generation: guard.active.material_generation,
            };
        }

        TimeTickOutcome {
            usable: false,
            active_anchors_changed: false,
            state_changed: false,
            material_generation: prev_snapshot.material_generation,
        }
    }

    fn active_snapshot(&self) -> ActiveMaterialSnapshot {
        self.dynamic
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .active
            .clone()
    }

    /// Checks whether a stream is still permitted to admit **new work** (a frame, a
    /// snapshot chunk, a forwarded unit) under §12.1:
    /// - A stream on a superseded `material_generation` is refused.
    /// - Once the verifier's clock passes `earliest_not_after_unix_secs` (compared directly,
    ///   no grace allowance), new work is refused.
    pub fn authorize_stream_admission(&self, auth: &StreamAuth) -> Result<(), PeerTlsError> {
        let StreamAuth::Tls(tls) = auth else {
            return Ok(());
        };
        let current_gen = self.material_generation();
        if tls.material_generation != current_gen {
            self.stats.auth_failures_in.fetch_add(1, Ordering::AcqRel);
            tracing::warn!(
                event = "peer_tls.auth.rejected",
                node_id = self.node_id,
                reason = "superseded-generation",
                stream_generation = tls.material_generation,
                current_generation = current_gen,
                "refusing new work on superseded TLS material generation"
            );
            return Err(PeerTlsError::SupersededGeneration);
        }
        let now = self
            .time_provider
            .current_time()
            .ok_or(PeerTlsError::InvalidTime)?;
        let now_secs = unix_time_to_i64(now)?;
        if now_secs >= tls.earliest_not_after_unix_secs {
            self.stats.auth_failures_in.fetch_add(1, Ordering::AcqRel);
            tracing::warn!(
                event = "peer_tls.auth.rejected",
                node_id = self.node_id,
                reason = "stream-cert-expired",
                earliest_not_after_unix_secs = tls.earliest_not_after_unix_secs,
                now_secs,
                "refusing new work on expired TLS stream"
            );
            return Err(PeerTlsError::LeafExpired);
        }
        Ok(())
    }

    /// Returns the §12.1 `trustCutoffBoundSecs`, or `None` (unknown) when mode is `off`,
    /// polling is disabled (`OPENDB_PEER_TLS_RELOAD_SECS=0`), or the last reload failed.
    pub fn trust_cutoff_bound_secs(&self) -> Option<u64> {
        if self.mode == PeerTlsMode::Off {
            return None;
        }
        let guard = self.dynamic.read().unwrap_or_else(|e| e.into_inner());
        if guard.reload.reload_interval_secs == 0 || guard.reload.last_error.is_some() {
            return None;
        }
        Some(
            guard
                .reload
                .reload_interval_secs
                .saturating_add(guard.reload.cutoff_admission_secs)
                .saturating_add(guard.reload.cutoff_serving_secs),
        )
    }

    /// Returns the current wall-clock time from this runtime's configured `TimeProvider`.
    pub fn current_time(&self) -> Option<UnixTime> {
        self.time_provider.current_time()
    }

    pub const fn mode(&self) -> PeerTlsMode {
        self.mode
    }

    pub const fn enforce_mode(&self) -> PeerTlsEnforceMode {
        self.enforce_mode
    }

    pub const fn node_id(&self) -> u64 {
        self.node_id
    }

    pub const fn process_generation(&self) -> u64 {
        self.process_generation
    }

    pub fn cluster(&self) -> Option<&str> {
        self.cluster.as_deref()
    }

    pub fn data_dir(&self) -> Option<&Path> {
        self.data_dir.as_deref()
    }

    pub fn material_generation(&self) -> u64 {
        self.dynamic
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .active
            .material_generation
    }

    /// True iff `mode == strict && latch_durable && cutover_published` (§10.3, Rule T-7).
    /// Monotonic within one process: only ever transitions `false -> true`.
    pub fn peer_auth_enforced(&self) -> bool {
        self.enforced.load(Ordering::Acquire)
    }

    /// True when plaintext inbound/outbound admission is closed (during cutover,
    /// after the irreversible rename, or while enforcing).
    pub fn is_plaintext_closed(&self) -> bool {
        self.plaintext_closed.load(Ordering::Acquire)
    }

    /// Returns the active plaintext cancellation epoch (§10.3).
    pub fn current_plaintext_epoch(&self) -> Arc<PlaintextEpoch> {
        Arc::clone(
            &self
                .strict_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .plaintext_epoch,
        )
    }

    /// Initializes enforcement state from a durable latch loaded or written at startup
    /// (§10.6). Called BEFORE binding the peer RPC listener on fresh, immediate, and
    /// enforcing restarts so `peer_auth_enforced()` is already `true` and plaintext is
    /// closed before the first socket is accepted.
    pub fn initialize_from_durable_latch(
        &self,
        latch: &PeerEnforcedLatchFile,
    ) -> Result<(), String> {
        if self.mode != PeerTlsMode::Strict {
            return Err("cannot initialize enforcement latch on non-strict runtime".to_owned());
        }
        validate_latch_record(latch)?;
        if self.cluster.as_deref() != Some(latch.cluster.as_str()) {
            return Err(format!(
                "latch cluster {:?} does not match runtime cluster {:?}",
                latch.cluster, self.cluster
            ));
        }
        if latch.node_id != self.node_id {
            return Err(format!(
                "latch node_id {} does not match runtime node_id {}",
                latch.node_id, self.node_id
            ));
        }
        self.plaintext_closed.store(true, Ordering::Release);
        {
            let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
            st.plaintext_admission_closed = true;
            st.renamed_irreversible = true;
            st.latch_durable = true;
            st.cutover_published = true;
            st.cutover_in_progress = false;
            st.latch_error = None;
            st.enforcement_epoch = Some(latch.enforcement_epoch.clone());
            st.enforced_at_unix_ms = Some(latch.enforced_at_unix_ms);
            st.fleet = latch.fleet.clone();
            st.plaintext_epoch.cancel();
        }
        {
            let mut rs = self.state.lock().unwrap_or_else(|e| e.into_inner());
            rs.plaintext_retry_memory.clear();
        }
        self.enforced.store(true, Ordering::Release);
        Ok(())
    }

    /// Registers an active inbound plaintext task under the current epoch (§10.3 step 2).
    /// Returns `None` if plaintext admission is closed.
    pub fn try_register_inbound_plaintext(&self) -> Option<InboundPlaintextGuard> {
        if self.is_plaintext_closed() {
            return None;
        }
        let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
        if st.plaintext_admission_closed || st.renamed_irreversible {
            return None;
        }
        st.next_inbound_id = st.next_inbound_id.saturating_add(1);
        let id = st.next_inbound_id;
        let epoch = Arc::clone(&st.plaintext_epoch);
        let (done_tx, done_rx) = oneshot::channel();
        st.active_inbound_plaintext.insert(id, done_rx);
        drop(st);
        Some(InboundPlaintextGuard {
            id,
            epoch,
            strict: Arc::clone(&self.strict_state),
            stats: Arc::clone(&self.stats),
            quiesced: AtomicBool::new(false),
            _done_tx: done_tx,
        })
    }

    /// Enters the counted outbound plaintext region (§10.3 step 2).
    /// Returns `None` if plaintext admission is closed.
    pub fn try_enter_outbound_plaintext(&self) -> Option<OutboundPlaintextGuard> {
        if self.is_plaintext_closed() {
            return None;
        }
        let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
        if st.plaintext_admission_closed || st.renamed_irreversible {
            return None;
        }
        st.active_outbound_plaintext = st.active_outbound_plaintext.saturating_add(1);
        let epoch = Arc::clone(&st.plaintext_epoch);
        drop(st);
        Some(OutboundPlaintextGuard {
            epoch,
            strict: Arc::clone(&self.strict_state),
            drained_notify: Arc::clone(&self.outbound_drained_notify),
        })
    }

    pub fn active_inbound_plaintext_count(&self) -> usize {
        self.strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_inbound_plaintext
            .len()
    }

    pub fn active_outbound_plaintext_count(&self) -> usize {
        self.strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_outbound_plaintext
    }

    pub fn enforcement_epoch(&self) -> Option<String> {
        self.strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .enforcement_epoch
            .clone()
    }

    pub fn fleet_state_snapshot(&self) -> PeerFleetState {
        self.strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .fleet
            .clone()
    }

    pub fn fleet_write_error(&self) -> Option<String> {
        self.strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .fleet_write_error
            .clone()
    }

    pub fn latch_error(&self) -> Option<String> {
        self.strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .latch_error
            .clone()
    }

    /// §10.4 predicate evaluated against the given effective and committed records.
    pub fn peer_fleet_enforced_for(
        &self,
        effective: Option<&PeerMembershipRecord>,
        committed: Option<&PeerMembershipRecord>,
    ) -> bool {
        if !self.peer_auth_enforced() {
            return false;
        }
        let st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
        match &st.fleet {
            PeerFleetState::Confirmed { membership } => {
                membership_is_non_empty(membership)
                    && membership_contains_node(membership, self.node_id)
                    && effective == Some(membership)
                    && committed == Some(membership)
            }
            PeerFleetState::Unconfirmed {} | PeerFleetState::Suspended { .. } => false,
        }
    }

    /// §10.4 predicate evaluated against the latest observed effective and committed records.
    pub fn peer_fleet_enforced(&self) -> bool {
        if !self.peer_auth_enforced() {
            return false;
        }
        let st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
        match &st.fleet {
            PeerFleetState::Confirmed { membership } => {
                membership_is_non_empty(membership)
                    && membership_contains_node(membership, self.node_id)
                    && st.last_observed_effective.as_ref() == Some(membership)
                    && st.last_observed_committed.as_ref() == Some(membership)
            }
            PeerFleetState::Unconfirmed {} | PeerFleetState::Suspended { .. } => false,
        }
    }

    /// Returns `true` if a fleet confirmation rewrite should be attempted.
    pub fn should_attempt_fleet_confirm(&self) -> bool {
        if !self.peer_auth_enforced() {
            return false;
        }
        let st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
        match &st.fleet {
            PeerFleetState::Unconfirmed {} => true,
            PeerFleetState::Suspended { regression_id, .. } => {
                self.ack_regression.as_deref() == Some(regression_id.as_str())
            }
            PeerFleetState::Confirmed { .. } => false,
        }
    }

    fn current_fleet_state_label(&self) -> &'static str {
        let st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
        match &st.fleet {
            PeerFleetState::Unconfirmed {} => "unconfirmed",
            PeerFleetState::Confirmed { .. } => "confirmed",
            PeerFleetState::Suspended { .. } => "suspended",
        }
    }

    /// Builds this node's `PeerHelloPayload` (§10.3).
    pub fn local_peer_hello(
        &self,
        advertised_addr: &str,
        binary_version: &str,
    ) -> PeerHelloPayload {
        PeerHelloPayload {
            hello_version: PEER_HELLO_VERSION,
            cluster: self.cluster.clone().unwrap_or_default(),
            node_id: self.node_id,
            advertised_addr: advertised_addr.to_owned(),
            mode: self.mode.as_str().to_owned(),
            enforced: self.peer_auth_enforced(),
            fleet_state: self.current_fleet_state_label().to_owned(),
            process_generation: self.process_generation,
            material_generation: self.material_generation(),
            binary_version: binary_version.to_owned(),
        }
    }

    /// Observes the current effective and committed membership records (§10.4 continuity).
    /// Any departure from a `Confirmed` whole record immediately downgrades in memory to
    /// `Unconfirmed` and marks the latch rewrite dirty so features turn off at once.
    pub fn observe_membership(
        &self,
        effective: Option<PeerMembershipRecord>,
        committed: Option<PeerMembershipRecord>,
    ) -> bool {
        let mat_gen = self.material_generation();
        {
            let mut ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
            ph.sync_membership_record(effective.as_ref(), mat_gen);
        }
        let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
        let downgraded = if let PeerFleetState::Confirmed { ref membership } = st.fleet {
            let matches = membership_is_non_empty(membership)
                && membership_contains_node(membership, self.node_id)
                && effective.as_ref() == Some(membership)
                && committed.as_ref() == Some(membership);
            if !matches {
                st.fleet = PeerFleetState::Unconfirmed {};
                st.fleet_write_dirty = true;
                st.fleet_write_seq = st.fleet_write_seq.saturating_add(1);
                tracing::warn!(
                    event = "peer_tls.fleet.unconfirmed",
                    node_id = self.node_id,
                    "membership continuity broken; fleet state set to unconfirmed"
                );
                true
            } else {
                false
            }
        } else {
            false
        };
        st.last_observed_effective = effective;
        st.last_observed_committed = committed;
        downgraded
    }

    /// Records a member regression if the fleet is currently `Confirmed` and the fresh
    /// authenticated observation reports `enforced == false` (§10.4).
    /// Enforces Rule T-7 stale ordering: if we already applied `enforced == true` for the
    /// exact same `(peer_id, process_generation)`, a late `enforced == false` for that same
    /// process generation is stale and does not suspend.
    fn maybe_record_fleet_regression(
        &self,
        peer_id: u64,
        reported_enforced: bool,
        stale_same_pg_false: bool,
    ) -> bool {
        if reported_enforced || stale_same_pg_false {
            return false;
        }
        let now_unix_ms = self
            .time_provider
            .current_time()
            .map(unix_time_to_unix_ms)
            .unwrap_or(0);
        let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
        let is_confirmed_member = match &st.fleet {
            PeerFleetState::Confirmed { membership } => {
                membership_contains_node(membership, peer_id)
            }
            PeerFleetState::Unconfirmed {} | PeerFleetState::Suspended { .. } => false,
        };
        if !is_confirmed_member {
            return false;
        }
        let regression_id = generate_enforcement_epoch();
        st.fleet = PeerFleetState::Suspended {
            regression_id: regression_id.clone(),
            by: peer_id,
            since_unix_ms: now_unix_ms,
        };
        st.fleet_write_dirty = true;
        st.fleet_write_seq = st.fleet_write_seq.saturating_add(1);
        tracing::error!(
            event = "peer_tls.fleet.regression",
            node_id = self.node_id,
            by = peer_id,
            regression_id = %regression_id,
            since_unix_ms = now_unix_ms,
            "fleet regression detected: confirmed member reported enforced=false"
        );
        true
    }

    /// Reserves a monotonic sequence number before sending an outbound `PeerHello` to `target_id`.
    pub fn begin_peer_hello_request(&self, target_id: u64) -> u64 {
        let mut ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
        ph.next_request_seq = ph.next_request_seq.saturating_add(1);
        let seq = ph.next_request_seq;
        let rec = ph.peers.entry(target_id).or_default();
        rec.last_request_seq = seq;
        seq
    }

    /// Records a verified outbound `PeerHello` response from `target_id` (§10.3).
    /// Returns `false` if the result was stale (older than the newest applied result or
    /// taken under a superseded local material generation) and was discarded.
    #[allow(clippy::too_many_arguments)]
    pub fn record_peer_hello_outbound_success(
        &self,
        target_id: u64,
        request_seq: u64,
        membership_log_id: Option<&str>,
        payload: &PeerHelloPayload,
        cert_not_after_unix_secs: i64,
        local_material_generation: u64,
        now: Instant,
    ) -> bool {
        let current_gen = self.material_generation();
        if local_material_generation != current_gen {
            return false;
        }
        let stale_same_pg_false;
        {
            let mut ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
            ph.sync_context(membership_log_id, current_gen);
            let rec = ph.peers.entry(target_id).or_default();
            if request_seq < rec.last_applied_seq {
                return false;
            }
            // Rule T-7: within one process generation `enforced` only turns true;
            // a false arriving after true for the same process generation is stale.
            stale_same_pg_false = !payload.enforced
                && ((rec.outbound.peer_process_generation == Some(payload.process_generation)
                    && rec.outbound.peer_enforced == Some(true))
                    || (rec.inbound.peer_process_generation == Some(payload.process_generation)
                        && rec.inbound.peer_enforced == Some(true)));
            if stale_same_pg_false {
                return false;
            }
            rec.last_applied_seq = request_seq;

            // If the remote process/material generation changed relative to the prior outbound
            // or inbound observation, retire the superseded process generation and discard the
            // stale inbound half (§10.3).
            if let Some(prev_out_pg) = rec.outbound.peer_process_generation
                && prev_out_pg != payload.process_generation
            {
                rec.retire_process_generation(prev_out_pg);
            }
            if let Some(prev_in_pg) = rec.inbound.peer_process_generation
                && prev_in_pg != payload.process_generation
            {
                rec.retire_process_generation(prev_in_pg);
                rec.inbound.clear_to_unknown();
            } else if rec
                .inbound
                .peer_material_generation
                .is_some_and(|mg| mg != payload.material_generation)
            {
                rec.inbound.clear_to_unknown();
            }
            rec.outbound = PeerHelloHalfObservation {
                observed_at: Some(now),
                state: "tls-ok",
                membership_log_id: membership_log_id.map(str::to_owned),
                local_material_generation: Some(local_material_generation),
                peer_mode: Some(payload.mode.clone()),
                peer_enforced: Some(payload.enforced),
                peer_process_generation: Some(payload.process_generation),
                peer_material_generation: Some(payload.material_generation),
                binary_version: Some(payload.binary_version.clone()),
                cert_not_after_unix_secs: Some(cert_not_after_unix_secs),
                last_error: None,
            };
        }
        self.maybe_record_fleet_regression(target_id, payload.enforced, stale_same_pg_false);
        true
    }

    /// Records a failed outbound `PeerHello` attempt to `target_id` (§10.3).
    /// A newer failure discards any prior evidence for `target_id`; an older late failure
    /// is ignored.
    #[allow(clippy::too_many_arguments)]
    pub fn record_peer_hello_outbound_failure(
        &self,
        target_id: u64,
        request_seq: u64,
        membership_log_id: Option<&str>,
        state: &'static str,
        error_class: &'static str,
        local_material_generation: u64,
        now: Instant,
    ) -> bool {
        let current_gen = self.material_generation();
        if local_material_generation != current_gen {
            return false;
        }
        let mut ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
        ph.sync_context(membership_log_id, current_gen);
        let rec = ph.peers.entry(target_id).or_default();
        if request_seq < rec.last_applied_seq {
            return false;
        }
        rec.last_applied_seq = request_seq;
        rec.outbound = PeerHelloHalfObservation {
            observed_at: Some(now),
            state,
            membership_log_id: membership_log_id.map(str::to_owned),
            local_material_generation: Some(local_material_generation),
            peer_mode: None,
            peer_enforced: None,
            peer_process_generation: None,
            peer_material_generation: None,
            binary_version: None,
            cert_not_after_unix_secs: None,
            last_error: Some(error_class),
        };
        rec.inbound.clear_to_unknown();
        true
    }

    /// Records a verified inbound `PeerHello` request from `peer_id` (§10.3).
    pub fn record_peer_hello_inbound(
        &self,
        peer_id: u64,
        membership_log_id: Option<&str>,
        payload: &PeerHelloPayload,
        cert_not_after_unix_secs: i64,
        local_material_generation: u64,
        now: Instant,
    ) -> bool {
        let current_gen = self.material_generation();
        if local_material_generation != current_gen {
            return false;
        }
        let stale_same_pg_false;
        {
            let mut ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
            ph.sync_context(membership_log_id, current_gen);
            let rec = ph.peers.entry(peer_id).or_default();
            // Reject delayed/reordered inbound PeerHello observations (§10.3).
            // Note: `process_generation` is a random ephemeral 64-bit hash (not monotonic
            // across restarts), so staleness across restarts is tracked via the bounded
            // `retired_process_generations` history rather than numeric `<`, avoiding false
            // rejection of ~50% of legitimate peer restarts. Within one process generation,
            // `material_generation` is strictly monotonic and `enforced` is monotonic under
            // Rule T-7; observation timestamps must also not move backwards.
            if rec.is_retired_process_generation(payload.process_generation) {
                return false;
            }
            if rec.inbound.observed_at.is_some_and(|prev| now < prev) {
                return false;
            }
            let stale_same_pg_material = (rec.inbound.peer_process_generation
                == Some(payload.process_generation)
                && rec
                    .inbound
                    .peer_material_generation
                    .is_some_and(|mg| payload.material_generation < mg))
                || (rec.outbound.peer_process_generation == Some(payload.process_generation)
                    && rec
                        .outbound
                        .peer_material_generation
                        .is_some_and(|mg| payload.material_generation < mg));
            if stale_same_pg_material {
                return false;
            }
            // Rule T-7: within one process generation `enforced` only turns true;
            // a false arriving after true for the same process generation is stale.
            stale_same_pg_false = !payload.enforced
                && ((rec.inbound.peer_process_generation == Some(payload.process_generation)
                    && rec.inbound.peer_enforced == Some(true))
                    || (rec.outbound.peer_process_generation == Some(payload.process_generation)
                        && rec.outbound.peer_enforced == Some(true)));
            if stale_same_pg_false {
                return false;
            }
            if let Some(prev_in_pg) = rec.inbound.peer_process_generation
                && prev_in_pg != payload.process_generation
            {
                rec.retire_process_generation(prev_in_pg);
            }
            if let Some(prev_out_pg) = rec.outbound.peer_process_generation
                && prev_out_pg != payload.process_generation
            {
                rec.retire_process_generation(prev_out_pg);
                rec.outbound.clear_to_unknown();
            } else if rec
                .outbound
                .peer_material_generation
                .is_some_and(|mg| mg != payload.material_generation)
            {
                rec.outbound.clear_to_unknown();
            }
            rec.inbound = PeerHelloHalfObservation {
                observed_at: Some(now),
                state: "tls-ok",
                membership_log_id: membership_log_id.map(str::to_owned),
                local_material_generation: Some(local_material_generation),
                peer_mode: Some(payload.mode.clone()),
                peer_enforced: Some(payload.enforced),
                peer_process_generation: Some(payload.process_generation),
                peer_material_generation: Some(payload.material_generation),
                binary_version: Some(payload.binary_version.clone()),
                cert_not_after_unix_secs: Some(cert_not_after_unix_secs),
                last_error: None,
            };
        }
        self.maybe_record_fleet_regression(peer_id, payload.enforced, stale_same_pg_false);
        true
    }

    /// Evaluates §10.3 cutover evidence for every other member of `membership`.
    /// Returns the sorted list of member IDs missing fresh qualifying evidence
    /// (both halves fresh, mode `permissive` or `strict`, matching remote
    /// `processGeneration` and `materialGeneration`, matching membership log ID
    /// and local `materialGeneration`).
    pub fn missing_cutover_evidence(
        &self,
        membership: &PeerMembershipRecord,
        now: Instant,
    ) -> Vec<u64> {
        let current_gen = self.material_generation();
        let mut ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
        ph.sync_membership_record(Some(membership), current_gen);
        let mut blocked = Vec::new();
        for addr_entry in &membership.addresses {
            let peer_id = addr_entry.node_id;
            if peer_id == self.node_id {
                continue;
            }
            let ok = ph.peers.get(&peer_id).is_some_and(|rec| {
                let out_fresh = rec.outbound.observed_at.is_some_and(|t| {
                    now.saturating_duration_since(t) <= PEER_HELLO_FRESHNESS_WINDOW
                });
                let in_fresh = rec.inbound.observed_at.is_some_and(|t| {
                    now.saturating_duration_since(t) <= PEER_HELLO_FRESHNESS_WINDOW
                });
                let out_mode_ok = matches!(
                    rec.outbound.peer_mode.as_deref(),
                    Some("permissive") | Some("strict")
                );
                let in_mode_ok = matches!(
                    rec.inbound.peer_mode.as_deref(),
                    Some("permissive") | Some("strict")
                );
                out_fresh
                    && in_fresh
                    && rec.outbound.state == "tls-ok"
                    && rec.inbound.state == "tls-ok"
                    && rec.outbound.membership_log_id.as_deref() == Some(membership.log_id.as_str())
                    && rec.inbound.membership_log_id.as_deref() == Some(membership.log_id.as_str())
                    && rec.outbound.local_material_generation == Some(current_gen)
                    && rec.inbound.local_material_generation == Some(current_gen)
                    && out_mode_ok
                    && in_mode_ok
                    && rec.outbound.peer_process_generation.is_some()
                    && rec.outbound.peer_process_generation == rec.inbound.peer_process_generation
                    && rec.outbound.peer_material_generation.is_some()
                    && rec.outbound.peer_material_generation == rec.inbound.peer_material_generation
            });
            if !ok {
                blocked.push(peer_id);
            }
        }
        blocked.sort_unstable();
        blocked.dedup();
        blocked
    }

    /// Evaluates §10.4 fleet confirmation evidence for every other member of `membership`.
    /// Same bidirectional requirements as §10.3, plus `enforced == true` on both halves.
    pub fn missing_fleet_evidence(
        &self,
        membership: &PeerMembershipRecord,
        now: Instant,
    ) -> Vec<u64> {
        let current_gen = self.material_generation();
        let mut ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
        ph.sync_membership_record(Some(membership), current_gen);
        let mut pending = Vec::new();
        for addr_entry in &membership.addresses {
            let peer_id = addr_entry.node_id;
            if peer_id == self.node_id {
                continue;
            }
            let ok = ph.peers.get(&peer_id).is_some_and(|rec| {
                let out_fresh = rec.outbound.observed_at.is_some_and(|t| {
                    now.saturating_duration_since(t) <= PEER_HELLO_FRESHNESS_WINDOW
                });
                let in_fresh = rec.inbound.observed_at.is_some_and(|t| {
                    now.saturating_duration_since(t) <= PEER_HELLO_FRESHNESS_WINDOW
                });
                out_fresh
                    && in_fresh
                    && rec.outbound.state == "tls-ok"
                    && rec.inbound.state == "tls-ok"
                    && rec.outbound.membership_log_id.as_deref() == Some(membership.log_id.as_str())
                    && rec.inbound.membership_log_id.as_deref() == Some(membership.log_id.as_str())
                    && rec.outbound.local_material_generation == Some(current_gen)
                    && rec.inbound.local_material_generation == Some(current_gen)
                    && rec.outbound.peer_enforced == Some(true)
                    && rec.inbound.peer_enforced == Some(true)
                    && rec.outbound.peer_process_generation.is_some()
                    && rec.outbound.peer_process_generation == rec.inbound.peer_process_generation
                    && rec.outbound.peer_material_generation.is_some()
                    && rec.outbound.peer_material_generation == rec.inbound.peer_material_generation
            });
            if !ok {
                pending.push(peer_id);
            }
        }
        pending.sort_unstable();
        pending.dedup();
        pending
    }

    /// Executes the 6-step §10.3 live cutover barrier.
    ///
    /// `current_membership` is called twice (initial check and Step 4 re-read immediately
    /// before the rename) so concurrent openraft membership changes are caught deterministically.
    pub async fn attempt_cutover<F>(&self, current_membership: F) -> CutoverOutcome
    where
        F: Fn() -> Option<PeerMembershipRecord>,
    {
        if self.mode != PeerTlsMode::Strict {
            return CutoverOutcome::NotStrict;
        }
        if self.peer_auth_enforced() {
            return CutoverOutcome::AlreadyEnforced;
        }
        let Some(data_dir) = self.data_dir.clone() else {
            return CutoverOutcome::MissingDataDir;
        };
        let Some(cluster) = self.cluster.clone() else {
            return CutoverOutcome::NotStrict;
        };

        let _lock = self.latch_write_lock.lock().await;
        if self.peer_auth_enforced() {
            return CutoverOutcome::AlreadyEnforced;
        }

        // If a prior attempt already passed the irreversible rename, NEVER reopen plaintext:
        // only re-establish directory-sync durability and publish (§10.3 Durability table).
        let already_renamed = self
            .strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .renamed_irreversible;
        if already_renamed {
            match reestablish_latch_durability(&data_dir, &cluster, self.node_id) {
                Ok(latch) => {
                    let _ = self.initialize_from_durable_latch(&latch);
                    tracing::info!(
                        event = "peer_tls.enforcement.latched",
                        node_id = self.node_id,
                        enforcement_epoch = %latch.enforcement_epoch,
                        "re-established durability of post-rename latch and published enforcement"
                    );
                    return CutoverOutcome::Latched {
                        enforcement_epoch: latch.enforcement_epoch,
                    };
                }
                Err(err) => {
                    let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
                    st.latch_error = Some(err.clone());
                    return CutoverOutcome::LatchSyncPendingAfterRename { error: err };
                }
            }
        }

        let Some(initial_membership) = current_membership() else {
            return CutoverOutcome::AwaitingMembership;
        };
        if !membership_is_non_empty(&initial_membership)
            || !membership_contains_node(&initial_membership, self.node_id)
        {
            return CutoverOutcome::AwaitingMembership;
        }
        let initial_gen = self.material_generation();
        let blocked = self.missing_cutover_evidence(&initial_membership, Instant::now());
        if !blocked.is_empty() {
            return CutoverOutcome::AwaitingPeerEvidence {
                blocked_by: blocked,
            };
        }

        // Step 1: Close plaintext admission, inbound and outbound (including §8.3 retry).
        let (drain_timeout, done_rxs) = {
            let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
            st.cutover_in_progress = true;
            st.plaintext_admission_closed = true;
            self.plaintext_closed.store(true, Ordering::Release);
            st.plaintext_epoch.cancel();
            let rxs: Vec<oneshot::Receiver<()>> = st
                .active_inbound_plaintext
                .drain()
                .map(|(_, rx)| rx)
                .collect();
            (st.drain_timeout, rxs)
        };
        tracing::info!(
            event = "peer_tls.cutover.started",
            node_id = self.node_id,
            membership_log_id = %initial_membership.log_id,
            material_generation = initial_gen,
            "starting live cutover barrier"
        );

        let reopen_admission = || {
            let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
            if !st.renamed_irreversible {
                st.plaintext_epoch = PlaintextEpoch::new();
                st.plaintext_admission_closed = false;
                st.cutover_in_progress = false;
                self.plaintext_closed.store(false, Ordering::Release);
            }
        };

        // Step 2: Quiesce — join every cancelled inbound plaintext task and wait for
        // active outbound plaintext count to reach zero. No lock is held while awaiting.
        let quiesce = async {
            for rx in done_rxs {
                let _ = rx.await;
            }
            loop {
                let notified = self.outbound_drained_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.active_outbound_plaintext_count() == 0 {
                    break;
                }
                notified.await;
            }
        };
        if tokio::time::timeout(drain_timeout, quiesce).await.is_err() {
            // Step 3: Drain deadline expired — reopen admission, stay in phase 2, retry later.
            reopen_admission();
            tracing::warn!(
                event = "peer_tls.cutover.aborted",
                node_id = self.node_id,
                reason = "drain-timeout",
                "cutover aborted: plaintext quiescence not reached before drain deadline"
            );
            return CutoverOutcome::AbortedDrainTimeout;
        }

        #[cfg(test)]
        let pre_rename_hook = self.test_hooks.lock().await.pre_rename_revalidate.clone();
        #[cfg(test)]
        if let Some(hook) = pre_rename_hook {
            hook().await;
        }

        // Step 4: Re-read membership, evidence, and material generation before the rename.
        let recheck_membership = current_membership();
        let recheck_gen = self.material_generation();
        let state_moved = recheck_gen != initial_gen
            || recheck_membership.as_ref() != Some(&initial_membership)
            || !self
                .missing_cutover_evidence(&initial_membership, Instant::now())
                .is_empty();
        if state_moved {
            reopen_admission();
            tracing::warn!(
                event = "peer_tls.cutover.aborted",
                node_id = self.node_id,
                reason = "state-changed",
                "cutover aborted: membership, evidence, or material generation changed before rename"
            );
            return CutoverOutcome::AbortedStateChanged;
        }

        // Step 5: Write the latch (temp, sync_all, rename, directory sync).
        // The rename is the irreversible point.
        let now_unix_ms = self
            .time_provider
            .current_time()
            .map(unix_time_to_unix_ms)
            .unwrap_or(0);
        let enforcement_epoch = generate_enforcement_epoch();
        let latch = PeerEnforcedLatchFile {
            enforced: true,
            cluster,
            node_id: self.node_id,
            enforcement_epoch: enforcement_epoch.clone(),
            enforced_at_unix_ms: now_unix_ms,
            fleet: PeerFleetState::Unconfirmed {},
        };
        #[cfg(test)]
        let (crash_point, dir_sync_failure) = {
            let st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
            (LatchWriteCrashPoint::None, st.dir_sync_failure)
        };
        #[cfg(not(test))]
        let (crash_point, dir_sync_failure) = (LatchWriteCrashPoint::None, DirSyncFailure::None);

        match write_peer_enforced_latch_durable(&data_dir, &latch, crash_point, dir_sync_failure) {
            Ok(_) => {
                // Step 6: After directory sync succeeds, publish peer_auth_enforced().
                {
                    let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
                    st.renamed_irreversible = true;
                    st.latch_durable = true;
                    st.cutover_published = true;
                    st.cutover_in_progress = false;
                    st.latch_error = None;
                    st.enforcement_epoch = Some(enforcement_epoch.clone());
                    st.enforced_at_unix_ms = Some(now_unix_ms);
                    st.fleet = PeerFleetState::Unconfirmed {};
                }
                {
                    let mut rs = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    rs.plaintext_retry_memory.clear();
                }
                self.enforced.store(true, Ordering::Release);
                tracing::info!(
                    event = "peer_tls.enforcement.latched",
                    node_id = self.node_id,
                    enforcement_epoch = %enforcement_epoch,
                    "live cutover completed and enforcement latched"
                );
                CutoverOutcome::Latched { enforcement_epoch }
            }
            Err(outcome) if outcome.entry_present => {
                // Rename completed: irreversible point! Plaintext stays closed forever,
                // nothing published until directory sync succeeds.
                let err = outcome
                    .error
                    .unwrap_or_else(|| "latch directory sync failed after rename".to_owned());
                {
                    let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
                    st.renamed_irreversible = true;
                    st.latch_durable = false;
                    st.cutover_published = false;
                    st.cutover_in_progress = false;
                    st.enforcement_epoch = Some(enforcement_epoch);
                    st.enforced_at_unix_ms = Some(now_unix_ms);
                    st.latch_error = Some(err.clone());
                }
                tracing::error!(
                    event = "peer_tls.cutover.aborted",
                    node_id = self.node_id,
                    reason = "post-rename-sync-failed",
                    error = %err,
                    "latch rename succeeded but directory sync failed; plaintext remains closed"
                );
                CutoverOutcome::LatchSyncPendingAfterRename { error: err }
            }
            Err(outcome) => {
                // Failed before rename: reopen admission, stay in phase 2, retry later.
                let err = outcome
                    .error
                    .unwrap_or_else(|| "latch write failed before rename".to_owned());
                {
                    let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
                    st.latch_error = Some(err.clone());
                }
                reopen_admission();
                tracing::warn!(
                    event = "peer_tls.cutover.aborted",
                    node_id = self.node_id,
                    reason = "pre-rename-write-failed",
                    error = %err,
                    "latch write failed before rename; reopened plaintext admission"
                );
                CutoverOutcome::LatchWriteFailedBeforeRename { error: err }
            }
        }
    }

    /// Persists any pending in-memory fleet downgrade (`unconfirmed` or `suspended`)
    /// via a serialized rewrite keeping `enforcement_epoch` unchanged (§10.4).
    pub async fn flush_pending_fleet_write(&self) -> FleetRewriteOutcome {
        let _lock = self.latch_write_lock.lock().await;
        if !self.peer_auth_enforced() {
            return FleetRewriteOutcome::NoChange;
        }
        let Some(data_dir) = self.data_dir.clone() else {
            return FleetRewriteOutcome::NoChange;
        };
        let Some(cluster) = self.cluster.clone() else {
            return FleetRewriteOutcome::NoChange;
        };
        let (dirty, seq, epoch, enforced_at_unix_ms, fleet, dir_sync_failure) = {
            let st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
            if !st.fleet_write_dirty {
                return FleetRewriteOutcome::NoChange;
            }
            let Some(epoch) = st.enforcement_epoch.clone() else {
                return FleetRewriteOutcome::NoChange;
            };
            let enforced_at = st.enforced_at_unix_ms.unwrap_or(0);
            #[cfg(test)]
            let dsf = st.fleet_dir_sync_failure;
            #[cfg(not(test))]
            let dsf = DirSyncFailure::None;
            (
                st.fleet_write_dirty,
                st.fleet_write_seq,
                epoch,
                enforced_at,
                st.fleet.clone(),
                dsf,
            )
        };
        if !dirty {
            return FleetRewriteOutcome::NoChange;
        }
        // Only downgrade states are flushed here; confirmations go through `attempt_fleet_confirm`.
        if matches!(fleet, PeerFleetState::Confirmed { .. }) {
            let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
            if st.fleet_write_seq == seq && matches!(st.fleet, PeerFleetState::Confirmed { .. }) {
                st.fleet_write_dirty = false;
            }
            tracing::debug!(
                event = "peer_tls.fleet.flush_skipped_confirmed",
                node_id = self.node_id,
                seq,
                "cleared stale fleet_write_dirty flag while fleet state is Confirmed"
            );
            return FleetRewriteOutcome::NoChange;
        }
        let latch = PeerEnforcedLatchFile {
            enforced: true,
            cluster,
            node_id: self.node_id,
            enforcement_epoch: epoch.clone(),
            enforced_at_unix_ms,
            fleet,
        };
        match rewrite_peer_enforced_latch_durable(&data_dir, &latch, &epoch, dir_sync_failure) {
            Ok(_) => {
                let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
                st.fleet_write_error = None;
                if st.fleet_write_seq == seq {
                    st.fleet_write_dirty = false;
                }
                FleetRewriteOutcome::DowngradePersisted
            }
            Err(err) => {
                let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
                st.fleet_write_error = Some(err.clone());
                st.fleet_write_dirty = true;
                tracing::error!(
                    event = "peer_tls.fleet.write_failed",
                    node_id = self.node_id,
                    error = %err,
                    "failed to persist fleet downgrade; keeping downgraded state in memory"
                );
                FleetRewriteOutcome::WriteFailed { error: err }
            }
        }
    }

    /// Attempts a serialized, synced §10.4 fleet confirmation rewrite.
    ///
    /// Withholds publication if membership, `fleet_write_seq`, material generation,
    /// or evidence changed before the write or during the directory sync.
    pub async fn attempt_fleet_confirm<F>(&self, current_view: F) -> FleetRewriteOutcome
    where
        F: Fn() -> (Option<PeerMembershipRecord>, Option<PeerMembershipRecord>),
    {
        let _lock = self.latch_write_lock.lock().await;
        if !self.peer_auth_enforced() {
            return FleetRewriteOutcome::NoChange;
        }
        let Some(data_dir) = self.data_dir.clone() else {
            return FleetRewriteOutcome::NoChange;
        };
        let Some(cluster) = self.cluster.clone() else {
            return FleetRewriteOutcome::NoChange;
        };
        let (seq_before, epoch, enforced_at_unix_ms, current_fleet, dir_sync_failure) = {
            let st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(epoch) = st.enforcement_epoch.clone() else {
                return FleetRewriteOutcome::NoChange;
            };
            #[cfg(test)]
            let dsf = st.fleet_dir_sync_failure;
            #[cfg(not(test))]
            let dsf = DirSyncFailure::None;
            (
                st.fleet_write_seq,
                epoch,
                st.enforced_at_unix_ms.unwrap_or(0),
                st.fleet.clone(),
                dsf,
            )
        };

        match &current_fleet {
            PeerFleetState::Confirmed { .. } => return FleetRewriteOutcome::NoChange,
            PeerFleetState::Suspended { regression_id, .. } => {
                if self.ack_regression.as_deref() != Some(regression_id.as_str()) {
                    return FleetRewriteOutcome::AwaitingRegressionAck {
                        regression_id: regression_id.clone(),
                    };
                }
            }
            PeerFleetState::Unconfirmed {} => {}
        }

        let (eff_opt, comm_opt) = current_view();
        let (Some(eff), Some(comm)) = (eff_opt, comm_opt) else {
            return FleetRewriteOutcome::NoChange;
        };
        if eff != comm
            || !membership_is_non_empty(&eff)
            || !membership_contains_node(&eff, self.node_id)
        {
            return FleetRewriteOutcome::NoChange;
        }
        let captured_gen = self.material_generation();
        let pending = self.missing_fleet_evidence(&eff, Instant::now());
        if !pending.is_empty() {
            return FleetRewriteOutcome::AwaitingEvidence {
                pending_members: pending,
            };
        }

        // Re-check before writing: discard stale confirmation if anything moved.
        let (eff_now, comm_now) = current_view();
        let stale_before_write = {
            let st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
            st.fleet_write_seq != seq_before
        } || self.material_generation() != captured_gen
            || eff_now.as_ref() != Some(&eff)
            || comm_now.as_ref() != Some(&eff)
            || !self.missing_fleet_evidence(&eff, Instant::now()).is_empty();
        if stale_before_write {
            return FleetRewriteOutcome::DiscardedStale;
        }

        let latch = PeerEnforcedLatchFile {
            enforced: true,
            cluster,
            node_id: self.node_id,
            enforcement_epoch: epoch.clone(),
            enforced_at_unix_ms,
            fleet: PeerFleetState::Confirmed {
                membership: eff.clone(),
            },
        };
        match rewrite_peer_enforced_latch_durable(&data_dir, &latch, &epoch, dir_sync_failure) {
            Ok(_) => {
                #[cfg(test)]
                let post_sync_hook = self
                    .test_hooks
                    .lock()
                    .await
                    .post_fleet_sync_before_publish
                    .clone();
                #[cfg(test)]
                if let Some(hook) = post_sync_hook {
                    hook().await;
                }

                // Re-check after sync: withhold publication if anything changed during sync.
                let (eff_after, comm_after) = current_view();
                let evidence_still_ok =
                    self.missing_fleet_evidence(&eff, Instant::now()).is_empty();
                let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
                let changed_during_sync = st.fleet_write_seq != seq_before
                    || self.material_generation() != captured_gen
                    || eff_after.as_ref() != Some(&eff)
                    || comm_after.as_ref() != Some(&eff)
                    || !evidence_still_ok;
                if changed_during_sync {
                    // Disk now holds a stale confirmation; immediately overwrite back to the
                    // current non-confirmed in-memory state so disk matches memory.
                    let rollback_fleet = match &st.fleet {
                        PeerFleetState::Confirmed { .. } => PeerFleetState::Unconfirmed {},
                        other => other.clone(),
                    };
                    st.fleet = rollback_fleet.clone();
                    st.fleet_write_dirty = true;
                    st.fleet_write_seq = st.fleet_write_seq.saturating_add(1);
                    let rollback_latch = PeerEnforcedLatchFile {
                        enforced: true,
                        cluster: latch.cluster,
                        node_id: self.node_id,
                        enforcement_epoch: epoch.clone(),
                        enforced_at_unix_ms,
                        fleet: rollback_fleet,
                    };
                    let rollback_seq = st.fleet_write_seq;
                    #[cfg(test)]
                    let rollback_dir_sync_failure = st.fleet_dir_sync_failure;
                    #[cfg(not(test))]
                    let rollback_dir_sync_failure = dir_sync_failure;
                    drop(st);
                    match rewrite_peer_enforced_latch_durable(
                        &data_dir,
                        &rollback_latch,
                        &epoch,
                        rollback_dir_sync_failure,
                    ) {
                        Ok(_) => {
                            let mut st =
                                self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
                            if st.fleet_write_seq == rollback_seq {
                                st.fleet_write_dirty = false;
                                st.fleet_write_error = None;
                            }
                        }
                        Err(err) => {
                            let mut st =
                                self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
                            st.fleet_write_error = Some(err.clone());
                            st.fleet_write_dirty = true;
                            tracing::error!(
                                event = "peer_tls.fleet.rollback_write_failed",
                                node_id = self.node_id,
                                error = %err,
                                "failed to roll back stale fleet confirmation; keeping downgraded state in memory"
                            );
                        }
                    }
                    return FleetRewriteOutcome::DiscardedStale;
                }
                st.fleet = PeerFleetState::Confirmed {
                    membership: eff.clone(),
                };
                st.last_observed_effective = Some(eff);
                st.last_observed_committed = Some(comm);
                st.fleet_write_error = None;
                st.fleet_write_dirty = false;
                tracing::info!(
                    event = "peer_tls.fleet.confirmed",
                    node_id = self.node_id,
                    enforcement_epoch = %epoch,
                    "fleet enforcement confirmed"
                );
                FleetRewriteOutcome::Confirmed
            }
            Err(err) => {
                let mut st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
                st.fleet_write_error = Some(err.clone());
                FleetRewriteOutcome::WriteFailed { error: err }
            }
        }
    }

    // -----------------------------------------------------------------------
    // D-22 Candidate admission evidence (separate from fleet evidence)
    // -----------------------------------------------------------------------

    /// Records an outbound `PeerHello` observation for a candidate `(node_id, addr)`.
    pub fn record_candidate_outbound(
        &self,
        node_id: u64,
        addr: &str,
        payload: &PeerHelloPayload,
        now: Instant,
    ) {
        let mut ce = self
            .candidate_evidence
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rec = ce.entries.entry((node_id, addr.to_owned())).or_default();
        if rec.inbound.as_ref().is_some_and(|h| {
            h.process_generation != payload.process_generation
                || h.material_generation != payload.material_generation
        }) {
            rec.inbound = None;
        }
        rec.outbound = Some(CandidateHalfObservation {
            observed_at: now,
            enforced: payload.enforced,
            process_generation: payload.process_generation,
            material_generation: payload.material_generation,
        });
    }

    /// Records an inbound `PeerHello` observation for a candidate `(node_id, addr)`.
    pub fn record_candidate_inbound(
        &self,
        node_id: u64,
        addr: &str,
        payload: &PeerHelloPayload,
        now: Instant,
    ) {
        let mut ce = self
            .candidate_evidence
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rec = ce.entries.entry((node_id, addr.to_owned())).or_default();
        if rec.outbound.as_ref().is_some_and(|h| {
            h.process_generation != payload.process_generation
                || h.material_generation != payload.material_generation
        }) {
            rec.outbound = None;
        }
        rec.inbound = Some(CandidateHalfObservation {
            observed_at: now,
            enforced: payload.enforced,
            process_generation: payload.process_generation,
            material_generation: payload.material_generation,
        });
        drop(ce);
        #[cfg(test)]
        self.candidate_evidence_notify.notify_waiters();
    }

    #[cfg(test)]
    pub(crate) fn candidate_evidence_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.candidate_evidence_notify)
    }

    /// True iff fresh bidirectional D-22 candidate evidence exists for `(node_id, addr)`
    /// with both halves reporting `enforced: true` and matching process/material generations.
    pub fn has_fresh_candidate_evidence(&self, node_id: u64, addr: &str, now: Instant) -> bool {
        let ce = self
            .candidate_evidence
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(rec) = ce.entries.get(&(node_id, addr.to_owned())) else {
            return false;
        };
        let (Some(out), Some(inb)) = (&rec.outbound, &rec.inbound) else {
            return false;
        };
        out.enforced
            && inb.enforced
            && out.process_generation == inb.process_generation
            && out.material_generation == inb.material_generation
            && now.saturating_duration_since(out.observed_at) <= PEER_HELLO_FRESHNESS_WINDOW
            && now.saturating_duration_since(inb.observed_at) <= PEER_HELLO_FRESHNESS_WINDOW
    }

    /// True iff this node holds fresh outbound evidence for `peer_id`.
    /// When `is_member` is `true`, only member evidence counts so post-admission
    /// refresh runs even if candidate evidence is still fresh (D-22).
    pub fn has_fresh_outbound_evidence_for_peer(
        &self,
        peer_id: u64,
        advertised_addr: &str,
        is_member: bool,
        now: Instant,
    ) -> bool {
        let member_fresh = {
            let ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
            ph.peers.get(&peer_id).is_some_and(|rec| {
                rec.outbound.state == "tls-ok"
                    && rec.outbound.observed_at.is_some_and(|t| {
                        now.saturating_duration_since(t) <= PEER_HELLO_FRESHNESS_WINDOW
                    })
            })
        };
        if is_member {
            return member_fresh;
        }
        if member_fresh {
            return true;
        }
        let ce = self
            .candidate_evidence
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        ce.entries
            .get(&(peer_id, advertised_addr.to_owned()))
            .and_then(|rec| rec.outbound.as_ref())
            .is_some_and(|h| {
                now.saturating_duration_since(h.observed_at) <= PEER_HELLO_FRESHNESS_WINDOW
            })
    }

    /// Attempts to reserve a deduplicated, rate-bounded D-22 reverse probe slot for `caller_id`.
    pub fn try_begin_reverse_probe(&self, caller_id: u64, now: Instant) -> bool {
        let mut ce = self
            .candidate_evidence
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if ce.reverse_probe_inflight.contains(&caller_id) {
            return false;
        }
        if let Some(last) = ce.reverse_probe_last_at.get(&caller_id)
            && now.saturating_duration_since(*last) < ce.min_reverse_probe_interval
        {
            return false;
        }
        ce.reverse_probe_inflight.insert(caller_id);
        ce.reverse_probe_last_at.insert(caller_id, now);
        true
    }

    /// Releases a D-22 reverse probe dedup slot for `caller_id`.
    pub fn finish_reverse_probe(&self, caller_id: u64) {
        self.candidate_evidence
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reverse_probe_inflight
            .remove(&caller_id);
    }

    #[cfg(test)]
    pub(crate) fn set_cutover_drain_timeout(&self, timeout: Duration) {
        self.strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain_timeout = timeout;
    }

    #[cfg(test)]
    pub(crate) fn set_dir_sync_failure(&self, failure: DirSyncFailure) {
        self.strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dir_sync_failure = failure;
    }

    #[cfg(test)]
    pub(crate) fn set_fleet_dir_sync_failure(&self, failure: DirSyncFailure) {
        self.strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .fleet_dir_sync_failure = failure;
    }

    #[cfg(test)]
    pub(crate) async fn set_pre_rename_revalidate_hook(&self, hook: Option<AsyncTestHook>) {
        self.test_hooks.lock().await.pre_rename_revalidate = hook;
    }

    #[cfg(test)]
    pub(crate) async fn set_post_fleet_sync_hook(&self, hook: Option<AsyncTestHook>) {
        self.test_hooks.lock().await.post_fleet_sync_before_publish = hook;
    }

    #[cfg(test)]
    pub(crate) async fn set_inbound_plaintext_post_check_hook(&self, hook: Option<AsyncTestHook>) {
        self.test_hooks.lock().await.inbound_plaintext_post_check = hook;
    }

    #[cfg(test)]
    pub(crate) async fn run_inbound_plaintext_post_check_hook(&self) {
        let hook = self
            .test_hooks
            .lock()
            .await
            .inbound_plaintext_post_check
            .clone();
        if let Some(hook) = hook {
            hook().await;
        }
    }

    #[cfg(test)]
    pub(crate) async fn set_outbound_plaintext_post_read_hook(&self, hook: Option<AsyncTestHook>) {
        self.test_hooks.lock().await.outbound_plaintext_post_read = hook;
    }

    #[cfg(test)]
    pub(crate) async fn run_outbound_plaintext_post_read_hook(&self) {
        let hook = self
            .test_hooks
            .lock()
            .await
            .outbound_plaintext_post_read
            .clone();
        if let Some(hook) = hook {
            hook().await;
        }
    }

    /// Builds the §13 `peerTls` status block for `/status`.
    pub fn build_status(
        &self,
        admission: PeerAdmissionSnapshot,
        members: &[(u64, &'static str)],
        membership_log_id: Option<&str>,
        now_instant: Instant,
    ) -> PeerTlsStatus {
        let (active, reload) = {
            let guard = self.dynamic.read().unwrap_or_else(|e| e.into_inner());
            (guard.active.clone(), guard.reload.clone())
        };
        let stats = self.stats();
        let trust_cutoff_bound_secs = self.trust_cutoff_bound_secs();

        let (certificate, intermediates, trust_anchors) = if let Some(raw) = active.raw_material {
            let cert_status = PeerTlsCertificateStatus {
                identity: raw.identity.to_string(),
                fingerprint_sha256: raw.leaf_fingerprint_sha256.clone(),
                not_before_unix_ms: secs_to_unix_ms(raw.leaf_not_before_unix_secs),
                not_after_unix_ms: secs_to_unix_ms(raw.leaf_not_after_unix_secs),
                state: active.leaf_state.as_str().to_owned(),
            };
            let inter_status = raw
                .intermediates
                .iter()
                .zip(active.intermediate_states.iter())
                .map(|(info, st)| PeerTlsIntermediateStatus {
                    fingerprint_sha256: info.fingerprint_sha256.clone(),
                    not_after_unix_ms: secs_to_unix_ms(info.not_after_unix_secs),
                    state: st.as_str().to_owned(),
                })
                .collect();
            let anchor_status = raw
                .anchors
                .iter()
                .zip(active.anchor_states.iter())
                .map(|(info, (st, in_use))| PeerTlsTrustAnchorStatus {
                    fingerprint_sha256: info.fingerprint_sha256.clone(),
                    not_after_unix_ms: secs_to_unix_ms(info.not_after_unix_secs),
                    state: st.as_str().to_owned(),
                    in_use: *in_use,
                })
                .collect();
            (Some(cert_status), inter_status, anchor_status)
        } else if let Some(legacy) = active.legacy_material {
            // Legacy 11c `permissive` constructor path (unused in production node startup):
            // `ValidatedLocalMaterial` does not retain raw DERs, so fingerprints are empty.
            let cert_status = PeerTlsCertificateStatus {
                identity: legacy.identity.to_string(),
                fingerprint_sha256: String::new(),
                not_before_unix_ms: secs_to_unix_ms(legacy.leaf_not_before_unix_secs),
                not_after_unix_ms: secs_to_unix_ms(legacy.leaf_not_after_unix_secs),
                state: active.leaf_state.as_str().to_owned(),
            };
            let anchor_status = legacy
                .anchor_validities
                .iter()
                .zip(active.anchor_states.iter())
                .map(|(info, (st, in_use))| PeerTlsTrustAnchorStatus {
                    fingerprint_sha256: String::new(),
                    not_after_unix_ms: secs_to_unix_ms(info.not_after_unix_secs),
                    state: st.as_str().to_owned(),
                    in_use: *in_use,
                })
                .collect();
            (Some(cert_status), Vec::new(), anchor_status)
        } else {
            (None, Vec::new(), Vec::new())
        };

        let peers = {
            let mut ph = self.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
            ph.sync_context(membership_log_id, active.material_generation);
            members
                .iter()
                .filter(|(id, _)| *id != self.node_id)
                .map(|(peer_id, role)| {
                    let rec = ph.peers.get(peer_id);
                    let outbound_half = rec.map(|r| &r.outbound);
                    let inbound_half = rec.map(|r| &r.inbound);
                    let outbound_age = outbound_half
                        .and_then(|h| h.observed_at)
                        .map(|t| now_instant.saturating_duration_since(t));
                    let inbound_age = inbound_half
                        .and_then(|h| h.observed_at)
                        .map(|t| now_instant.saturating_duration_since(t));
                    let outbound_fresh =
                        outbound_age.is_some_and(|age| age <= PEER_HELLO_FRESHNESS_WINDOW);
                    let inbound_fresh =
                        inbound_age.is_some_and(|age| age <= PEER_HELLO_FRESHNESS_WINDOW);
                    let outbound_state = if outbound_fresh {
                        outbound_half.map_or("unknown", |h| h.state)
                    } else {
                        "unknown"
                    };
                    let inbound_state = if inbound_fresh {
                        inbound_half.map_or("unknown", |h| h.state)
                    } else {
                        "unknown"
                    };
                    let primary = if outbound_fresh
                        && outbound_half.is_some_and(|h| h.state == "tls-ok")
                    {
                        outbound_half
                    } else if inbound_fresh && inbound_half.is_some_and(|h| h.state == "tls-ok") {
                        inbound_half
                    } else {
                        None
                    };
                    PeerTlsPeerStatus {
                        node_id: *peer_id,
                        role: (*role).to_owned(),
                        outbound: outbound_state.to_owned(),
                        inbound: inbound_state.to_owned(),
                        outbound_age_ms: outbound_age
                            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
                        inbound_age_ms: inbound_age
                            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
                        peer_mode: primary.and_then(|h| h.peer_mode.clone()),
                        peer_enforced: primary.and_then(|h| h.peer_enforced),
                        peer_process_generation: primary.and_then(|h| h.peer_process_generation),
                        binary_version: primary.and_then(|h| h.binary_version.clone()),
                        cert_not_after_unix_ms: primary
                            .and_then(|h| h.cert_not_after_unix_secs)
                            .map(secs_to_unix_ms),
                        last_error: outbound_half.and_then(|h| h.last_error).map(str::to_owned),
                    }
                })
                .collect()
        };

        let (
            enforced,
            cutover_in_progress,
            latch_error,
            enforcement_epoch,
            enforced_at_unix_ms,
            eff_snapshot,
            fleet_snapshot,
            fleet_write_error,
        ) = {
            let st = self.strict_state.lock().unwrap_or_else(|e| e.into_inner());
            (
                self.peer_auth_enforced(),
                st.cutover_in_progress,
                st.latch_error.clone(),
                st.enforcement_epoch.clone(),
                st.enforced_at_unix_ms,
                st.last_observed_effective.clone(),
                st.fleet.clone(),
                st.fleet_write_error.clone(),
            )
        };
        let (enforcement_blocked_reason, enforcement_blocked_by) = if enforced {
            (None, Vec::new())
        } else if self.mode != PeerTlsMode::Strict {
            (Some("mode-not-strict".to_owned()), Vec::new())
        } else if cutover_in_progress {
            (Some("cutover-in-progress".to_owned()), Vec::new())
        } else if latch_error.is_some() {
            (Some("latch-error".to_owned()), Vec::new())
        } else if let Some(ref m) = eff_snapshot
            && membership_is_non_empty(m)
            && membership_contains_node(m, self.node_id)
        {
            let missing = self.missing_cutover_evidence(m, now_instant);
            (Some("awaiting-peer-confirmation".to_owned()), missing)
        } else {
            (Some("unknown-membership".to_owned()), Vec::new())
        };
        let (fleet_state, fleet_pending_members, regression) = match &fleet_snapshot {
            PeerFleetState::Unconfirmed {} => {
                let pending = if enforced
                    && let Some(ref m) = eff_snapshot
                    && membership_is_non_empty(m)
                    && membership_contains_node(m, self.node_id)
                {
                    self.missing_fleet_evidence(m, now_instant)
                } else {
                    Vec::new()
                };
                ("unconfirmed".to_owned(), pending, None)
            }
            PeerFleetState::Confirmed { .. } => ("confirmed".to_owned(), Vec::new(), None),
            PeerFleetState::Suspended {
                regression_id,
                by,
                since_unix_ms,
            } => (
                "suspended".to_owned(),
                Vec::new(),
                Some(PeerTlsRegressionStatus {
                    id: regression_id.clone(),
                    by: *by,
                    since_unix_ms: *since_unix_ms,
                }),
            ),
        };

        PeerTlsStatus {
            mode: self.mode.as_str().to_owned(),
            enforced,
            enforcement_epoch,
            enforced_at_unix_ms,
            enforcement_blocked_reason,
            enforcement_blocked_by,
            latch_error,
            fleet_state,
            fleet_pending_members,
            fleet_write_error,
            regression,
            cluster: self.cluster.clone(),
            node_id: self.node_id,
            fips: false,
            material_generation: active.material_generation,
            process_generation: self.process_generation,
            trust_cutoff_bound_secs,
            certificate,
            intermediates,
            trust_anchors,
            reload: PeerTlsReloadStatus {
                last_success_unix_ms: reload.last_success_unix_ms,
                last_attempt_unix_ms: reload.last_attempt_unix_ms,
                last_error: reload.last_error.map(str::to_owned),
                failures: reload.failures,
            },
            admission: PeerTlsAdmissionStatus {
                pending_in_use: admission.pending_in_use,
                pending_max: admission.pending_max,
                serving_in_use: admission.serving_in_use,
                serving_max: admission.serving_max,
                rejected: admission.rejected,
            },
            inbound: PeerTlsInboundStatus {
                tls_accepted: stats.tls_accepted,
                plaintext_accepted: stats.plaintext_accepted,
                plaintext_rejected: stats.plaintext_rejected,
                plaintext_quiesced: stats.plaintext_quiesced,
                handshake_failures: stats.handshake_failures_in,
                auth_failures: stats.auth_failures_in,
                deadline_expired: admission.deadline_expired,
            },
            outbound: PeerTlsOutboundStatus {
                tls_connected: stats.tls_connected,
                plaintext_retries: stats.plaintext_retries,
                handshake_failures: stats.handshake_failures_out,
                auth_failures: stats.auth_failures_out,
            },
            peers,
        }
    }

    pub fn stats(&self) -> PeerTlsStatsSnapshot {
        PeerTlsStatsSnapshot {
            tls_accepted: self.stats.tls_accepted.load(Ordering::Acquire),
            plaintext_accepted: self.stats.plaintext_accepted.load(Ordering::Acquire),
            plaintext_rejected: self.stats.plaintext_rejected.load(Ordering::Acquire),
            plaintext_quiesced: self.stats.plaintext_quiesced.load(Ordering::Acquire),
            tls_connected: self.stats.tls_connected.load(Ordering::Acquire),
            plaintext_connected: self.stats.plaintext_connected.load(Ordering::Acquire),
            plaintext_retries: self.stats.plaintext_retries.load(Ordering::Acquire),
            handshake_failures_in: self.stats.handshake_failures_in.load(Ordering::Acquire),
            handshake_failures_out: self.stats.handshake_failures_out.load(Ordering::Acquire),
            auth_failures_in: self.stats.auth_failures_in.load(Ordering::Acquire),
            auth_failures_out: self.stats.auth_failures_out.load(Ordering::Acquire),
            t4_mismatches: self.stats.t4_mismatches.load(Ordering::Acquire),
            persistent_cache_hits: self.stats.persistent_cache_hits.load(Ordering::Acquire),
            late_retries_invalidated: self.stats.late_retries_invalidated.load(Ordering::Acquire),
        }
    }

    pub fn record_plaintext_accepted(&self) {
        self.stats.plaintext_accepted.fetch_add(1, Ordering::AcqRel);
        tracing::debug!(
            event = "peer_tls.plaintext.accepted",
            node_id = self.node_id,
            "accepted plaintext peer connection"
        );
    }

    pub fn record_plaintext_rejected(&self) {
        self.stats.plaintext_rejected.fetch_add(1, Ordering::AcqRel);
        tracing::debug!(
            event = "peer_tls.plaintext.rejected",
            node_id = self.node_id,
            "rejected plaintext peer connection"
        );
    }

    pub fn record_t4_mismatch(&self) {
        self.stats.t4_mismatches.fetch_add(1, Ordering::AcqRel);
        self.stats.auth_failures_in.fetch_add(1, Ordering::AcqRel);
        tracing::warn!(
            event = "peer_tls.auth.rejected",
            node_id = self.node_id,
            reason = "sender-mismatch",
            "rejected peer message failing T-4 sender consistency"
        );
    }

    /// Checks whether the local leaf and at least one trust anchor remain usable at `now` (§9).
    pub fn check_local_material_usable(&self, now: UnixTime) -> Result<(), PeerTlsError> {
        let active = self.active_snapshot();
        let now_secs = unix_time_to_i64(now)?;
        if active.raw_material.is_none() && active.legacy_material.is_none() {
            return Err(PeerTlsError::EmptyCertificateChain);
        }
        if now_secs < active.leaf_not_before_unix_secs {
            return Err(PeerTlsError::LeafNotYetValid);
        }
        if now_secs >= active.leaf_not_after_unix_secs {
            return Err(PeerTlsError::LeafExpired);
        }
        if active.client_config.is_none()
            || active.server_config.is_none()
            || active.forward_client_config.is_none()
            || active.forward_server_config.is_none()
        {
            return Err(PeerTlsError::AnchorExpired);
        }
        if let Some(raw) = active.raw_material.as_deref() {
            if raw.anchors.is_empty() {
                return Err(PeerTlsError::EmptyTrustBundle);
            }
            let any_anchor_valid = raw
                .anchors
                .iter()
                .any(|a| now_secs >= a.not_before_unix_secs && now_secs < a.not_after_unix_secs);
            if !any_anchor_valid {
                return Err(PeerTlsError::AnchorExpired);
            }
            return Ok(());
        }
        if let Some(material) = active.legacy_material.as_deref() {
            if material.anchor_validities.is_empty() {
                return Err(PeerTlsError::EmptyTrustBundle);
            }
            let any_anchor_valid = material
                .anchor_validities
                .iter()
                .any(|a| now_secs >= a.not_before_unix_secs && now_secs < a.not_after_unix_secs);
            if !any_anchor_valid {
                return Err(PeerTlsError::AnchorExpired);
            }
            return Ok(());
        }
        Err(PeerTlsError::EmptyCertificateChain)
    }

    /// Returns `true` if §8.3 retry memory is currently active for `(target_id, addr)`
    /// at the current local material generation.
    ///
    /// Note: retry memory is used only to observe and rate-limit plaintext retry warnings
    /// per 30 s window (and to track invalidation across concurrent authenticated successes).
    /// `dial_peer` always attempts TLS first on every exchange.
    pub fn is_retry_memory_active(&self, target_id: u64, addr: &str, now: Instant) -> bool {
        self.retry_window_count(target_id, addr, now) > 0
    }

    /// Returns the number of plaintext retries recorded for `(target_id, addr)` at the
    /// current local material generation within the active §8.3 30 s window.
    pub fn retry_window_count(&self, target_id: u64, addr: &str, now: Instant) -> u64 {
        let material_generation = self.material_generation();
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let key = (target_id, addr.to_owned(), material_generation);
        let current_epoch = guard
            .auth_success_epoch
            .get(&target_id)
            .copied()
            .unwrap_or(0);
        guard
            .plaintext_retry_memory
            .get(&key)
            .filter(|entry| {
                entry.auth_epoch == current_epoch
                    && now.saturating_duration_since(entry.window_started_at) <= RETRY_MEMORY_TTL
            })
            .map_or(0, |entry| entry.retries_in_window)
    }

    /// Manually records an authenticated TLS success with `target_id` (clears retry
    /// memory, bumps epoch to invalidate concurrent late retries, clears persistent refusal cache).
    pub fn record_auth_success_for_target(&self, target_id: u64) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let epoch = guard.auth_success_epoch.entry(target_id).or_insert(0);
        *epoch = epoch.saturating_add(1);
        guard
            .plaintext_retry_memory
            .retain(|(id, _, _), _| *id != target_id);
        guard
            .persistent_refusals
            .retain(|(id, _, _), _| *id != target_id);
    }

    fn current_auth_epoch(&self, target_id: u64) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .auth_success_epoch
            .get(&target_id)
            .copied()
            .unwrap_or(0)
    }

    /// Records a plaintext retry in the bounded §8.3 observation window.
    ///
    /// Returns `None` if a concurrent authenticated TLS success bumped `auth_success_epoch`
    /// (invalidating this late retry). Otherwise returns `Some(true)` for the first retry
    /// in the window (caller logs once) or `Some(false)` for subsequent retries within the
    /// same non-sliding 30 s window.
    fn record_retry_memory(
        &self,
        target_id: u64,
        addr: &str,
        auth_epoch_before: u64,
        material_generation: u64,
    ) -> Option<bool> {
        let now = Instant::now();
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let current_epoch = guard
            .auth_success_epoch
            .get(&target_id)
            .copied()
            .unwrap_or(0);
        if current_epoch != auth_epoch_before {
            return None;
        }
        guard.plaintext_retry_memory.retain(|_, entry| {
            now.saturating_duration_since(entry.window_started_at) <= RETRY_MEMORY_TTL
        });
        let key = (target_id, addr.to_owned(), material_generation);
        if let Some(entry) = guard.plaintext_retry_memory.get_mut(&key)
            && entry.auth_epoch == current_epoch
        {
            entry.retries_in_window = entry.retries_in_window.saturating_add(1);
            return Some(false);
        }
        guard.plaintext_retry_memory.insert(
            key,
            RetryMemoryEntry {
                window_started_at: now,
                auth_epoch: current_epoch,
                retries_in_window: 1,
            },
        );
        Some(true)
    }

    fn lookup_persistent_refusal(
        &self,
        target_id: u64,
        addr: &str,
        material_generation: u64,
        now: Instant,
    ) -> Option<PeerTransportError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let key = (target_id, addr.to_owned(), material_generation);
        let entry = guard.persistent_refusals.get(&key)?.clone();
        if now.saturating_duration_since(entry.recorded_at) <= PERSISTENT_REFUSAL_CACHE_TTL {
            return Some(PeerTransportError {
                kind: PeerTransportErrorKind::Persistent,
                peer_tls_error: entry.peer_tls_error,
                detail: entry.detail,
                zero_byte_close_or_reset: false,
            });
        }
        guard.persistent_refusals.remove(&key);
        None
    }

    fn record_persistent_refusal(
        &self,
        target_id: u64,
        addr: &str,
        material_generation: u64,
        err: &PeerTransportError,
    ) {
        if !err.is_persistent() {
            return;
        }
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let key = (target_id, addr.to_owned(), material_generation);
        // §9: invalidated by change of target address (remove stale entries for this target).
        guard
            .persistent_refusals
            .retain(|(id, cached_addr, cached_gen), _| {
                *id != target_id || (cached_addr == addr && *cached_gen == material_generation)
            });
        guard.persistent_refusals.insert(
            key,
            PersistentRefusalEntry {
                recorded_at: Instant::now(),
                peer_tls_error: err.peer_tls_error,
                detail: err.detail.clone(),
            },
        );
    }

    /// Accepts an incoming TLS 1.3 peer connection under `deadline`, asserting
    /// protocol version, ALPN, mutual cert profile and T-3 cluster identity (§8.2, T-1..T-3).
    pub async fn accept_tls(
        &self,
        stream: TcpStream,
        channel: PeerChannel,
        deadline: Instant,
    ) -> Result<PeerStream, PeerTransportError> {
        let active = self.active_snapshot();
        let Some(cluster) = self.cluster.as_deref() else {
            return Err(PeerTransportError::persistent(
                PeerTlsError::InvalidClusterName,
                "TLS accept attempted without configured cluster name",
            ));
        };
        let now = self.time_provider.current_time().ok_or_else(|| {
            PeerTransportError::persistent(PeerTlsError::InvalidTime, "clock unavailable")
        })?;
        if let Err(err) = self.check_local_material_usable(now) {
            self.stats.auth_failures_in.fetch_add(1, Ordering::AcqRel);
            tracing::warn!(
                event = "peer_tls.auth.rejected",
                node_id = self.node_id,
                reason = "local-material-unusable",
                "TLS accept refused because local material is unusable"
            );
            return Err(PeerTransportError::persistent(
                err,
                "local TLS material not usable",
            ));
        }
        let Some(server_config) = active.server_config_for(channel) else {
            self.stats.auth_failures_in.fetch_add(1, Ordering::AcqRel);
            return Err(PeerTransportError::persistent(
                PeerTlsError::TlsConfigError,
                "TLS accept attempted without configured server material",
            ));
        };
        if Instant::now() >= deadline {
            return Err(PeerTransportError::transient(
                "peer TLS accept deadline expired",
            ));
        }
        let _ = stream.set_nodelay(true);
        let acceptor = TlsAcceptor::from(Arc::clone(server_config));
        let tls_stream = {
            let _hs_span = opendb_common::perf_timing::Span::start(&PERF_PEER_TLS_HANDSHAKE_SERVER);
            match tokio::time::timeout_at(deadline, acceptor.accept(stream)).await {
                Ok(Ok(s)) => s,
                Ok(Err(err)) => {
                    self.stats
                        .handshake_failures_in
                        .fetch_add(1, Ordering::AcqRel);
                    tracing::warn!(
                        event = "peer_tls.handshake.failed",
                        node_id = self.node_id,
                        direction = "inbound",
                        "peer TLS accept handshake failed"
                    );
                    return Err(classify_tls_io_error(&err, None, "tls accept"));
                }
                Err(_) => {
                    self.stats
                        .handshake_failures_in
                        .fetch_add(1, Ordering::AcqRel);
                    tracing::warn!(
                        event = "peer_tls.handshake.failed",
                        node_id = self.node_id,
                        direction = "inbound",
                        reason = "timeout",
                        "peer TLS accept handshake timed out"
                    );
                    return Err(PeerTransportError::transient("peer TLS accept timed out"));
                }
            }
        };
        let (_, conn) = tls_stream.get_ref();
        let expectation =
            match PeerAuthExpectation::same_cluster(cluster, self.allowed_prefix.clone()) {
                Ok(exp) => exp,
                Err(err) => {
                    self.stats.auth_failures_in.fetch_add(1, Ordering::AcqRel);
                    return Err(PeerTransportError::persistent(
                        err,
                        "invalid server expectation",
                    ));
                }
            };
        let auth = {
            let _auth_span = opendb_common::perf_timing::Span::start(&PERF_PEER_TLS_AUTHORIZE);
            match authorize_tls_connection(
                conn,
                channel,
                &expectation,
                active.material_generation,
                active.leaf_not_after_unix_secs,
                now,
            ) {
                Ok(auth) => auth,
                Err(err) => {
                    self.stats.auth_failures_in.fetch_add(1, Ordering::AcqRel);
                    tracing::warn!(
                        event = "peer_tls.auth.rejected",
                        node_id = self.node_id,
                        direction = "inbound",
                        "server peer authorization failed"
                    );
                    return Err(PeerTransportError::persistent(
                        err,
                        "server peer authorization failed",
                    ));
                }
            }
        };
        self.stats.tls_accepted.fetch_add(1, Ordering::AcqRel);
        Ok(PeerStream::server_tls(tls_stream, auth))
    }

    /// Dials a peer according to mode, budget and §8.3 zero-byte retry policy.
    pub async fn dial_peer(
        &self,
        target_id: u64,
        addr: &str,
        channel: PeerChannel,
        budget: PeerExchangeBudget,
        opts: DialOptions,
    ) -> Result<PeerStream, PeerTransportError> {
        if self.mode == PeerTlsMode::Off {
            let Some(pt_guard) = self.try_enter_outbound_plaintext() else {
                return Err(PeerTransportError::transient(
                    "plaintext outbound admission closed",
                ));
            };
            let now = Instant::now();
            if budget.is_expired_at(now) {
                return Err(PeerTransportError::transient(format!(
                    "peer exchange to {target_id} at {addr} expired before connect"
                )));
            }
            let stream =
                tokio::time::timeout_at(budget.step_deadline_at(now), TcpStream::connect(addr))
                    .await
                    .map_err(|_| {
                        PeerTransportError::transient(format!(
                            "connect peer {target_id} at {addr} timed out"
                        ))
                    })?
                    .map_err(|err| {
                        PeerTransportError::transient(format!(
                            "connect peer {target_id} at {addr}: {err}"
                        ))
                    })?;
            let _ = stream.set_nodelay(true);
            self.stats
                .plaintext_connected
                .fetch_add(1, Ordering::AcqRel);
            return Ok(PeerStream::plaintext(stream).with_plaintext_guard(pt_guard));
        }

        let active = self.active_snapshot();
        let material_generation = active.material_generation;

        // Permissive mode: optional 1 s persistent refusal cache for vote/heartbeat (§9).
        if opts.use_persistent_refusal_cache
            && let Some(cached) =
                self.lookup_persistent_refusal(target_id, addr, material_generation, Instant::now())
        {
            self.stats
                .persistent_cache_hits
                .fetch_add(1, Ordering::AcqRel);
            return Err(cached);
        }

        let Some(cluster) = self.cluster.as_deref() else {
            return Err(PeerTransportError::persistent(
                PeerTlsError::InvalidClusterName,
                "TLS dial attempted without configured cluster name",
            ));
        };
        let now_unix = self.time_provider.current_time().ok_or_else(|| {
            PeerTransportError::persistent(PeerTlsError::InvalidTime, "clock unavailable")
        })?;
        if let Err(err) = self.check_local_material_usable(now_unix) {
            self.stats.auth_failures_out.fetch_add(1, Ordering::AcqRel);
            let transport_err =
                PeerTransportError::persistent(err, "local TLS material not usable");
            self.record_persistent_refusal(target_id, addr, material_generation, &transport_err);
            return Err(transport_err);
        }
        let Some(client_config) = active.client_config_for(channel) else {
            self.stats.auth_failures_out.fetch_add(1, Ordering::AcqRel);
            return Err(PeerTransportError::persistent(
                PeerTlsError::TlsConfigError,
                "TLS dial attempted without configured client material",
            ));
        };

        let auth_epoch_before = self.current_auth_epoch(target_id);
        let now = Instant::now();
        if budget.is_expired_at(now) {
            return Err(PeerTransportError::transient(format!(
                "peer exchange to {target_id} at {addr} expired before connect"
            )));
        }
        let tcp_stream =
            tokio::time::timeout_at(budget.step_deadline_at(now), TcpStream::connect(addr))
                .await
                .map_err(|_| {
                    PeerTransportError::transient(format!(
                        "connect peer {target_id} at {addr} timed out"
                    ))
                })?
                .map_err(|err| {
                    PeerTransportError::transient(format!(
                        "connect peer {target_id} at {addr}: {err}"
                    ))
                })?;
        let _ = tcp_stream.set_nodelay(true);

        let (counting, bytes_received) = CountingTcpStream::new(tcp_stream);
        let connector = TlsConnector::from(Arc::clone(client_config));
        let hs_deadline = budget.step_deadline_at(Instant::now());
        let tls_result = {
            let _hs_span = opendb_common::perf_timing::Span::start(&PERF_PEER_TLS_HANDSHAKE_CLIENT);
            tokio::time::timeout_at(
                hs_deadline,
                connector.connect(dummy_server_name(), counting),
            )
            .await
        };

        let tls_err = match tls_result {
            Ok(Ok(tls_stream)) => {
                let (_, conn) = tls_stream.get_ref();
                let expectation = match PeerAuthExpectation::exact_node(
                    cluster,
                    target_id,
                    self.allowed_prefix.clone(),
                ) {
                    Ok(exp) => exp,
                    Err(err) => {
                        self.stats.auth_failures_out.fetch_add(1, Ordering::AcqRel);
                        let e = PeerTransportError::persistent(err, "invalid client expectation");
                        self.record_persistent_refusal(target_id, addr, material_generation, &e);
                        return Err(e);
                    }
                };
                let auth_res = {
                    let _auth_span =
                        opendb_common::perf_timing::Span::start(&PERF_PEER_TLS_AUTHORIZE);
                    authorize_tls_connection(
                        conn,
                        channel,
                        &expectation,
                        material_generation,
                        active.leaf_not_after_unix_secs,
                        now_unix,
                    )
                };
                match auth_res {
                    Ok(auth) => {
                        self.record_auth_success_for_target(target_id);
                        self.stats.tls_connected.fetch_add(1, Ordering::AcqRel);
                        return Ok(PeerStream::client_tls(tls_stream, auth));
                    }
                    Err(err) => {
                        self.stats.auth_failures_out.fetch_add(1, Ordering::AcqRel);
                        tracing::warn!(
                            event = "peer_tls.auth.rejected",
                            node_id = self.node_id,
                            target_id,
                            direction = "outbound",
                            "client peer authorization failed"
                        );
                        let e = PeerTransportError::persistent(
                            err,
                            format!("peer {target_id} at {addr} authorization failed"),
                        );
                        // §8.3 / T-3: NO plaintext retry on identity/cluster/profile refusal.
                        self.record_persistent_refusal(target_id, addr, material_generation, &e);
                        return Err(e);
                    }
                }
            }
            Ok(Err(err)) => {
                let rx = bytes_received.load(Ordering::Acquire);
                let classified = classify_tls_io_error(&err, Some(rx), "tls handshake");
                if classified.is_persistent() {
                    self.stats.auth_failures_out.fetch_add(1, Ordering::AcqRel);
                    self.record_persistent_refusal(
                        target_id,
                        addr,
                        material_generation,
                        &classified,
                    );
                    return Err(classified);
                }
                self.stats
                    .handshake_failures_out
                    .fetch_add(1, Ordering::AcqRel);
                tracing::warn!(
                    event = "peer_tls.handshake.failed",
                    node_id = self.node_id,
                    target_id,
                    direction = "outbound",
                    "peer TLS dial handshake failed"
                );
                classified
            }
            Err(_) => {
                self.stats
                    .handshake_failures_out
                    .fetch_add(1, Ordering::AcqRel);
                tracing::warn!(
                    event = "peer_tls.handshake.failed",
                    node_id = self.node_id,
                    target_id,
                    direction = "outbound",
                    reason = "timeout",
                    "peer TLS dial handshake timed out"
                );
                return Err(PeerTransportError::transient(format!(
                    "peer {target_id} at {addr} tls handshake timed out"
                )));
            }
        };

        // §8.3 plaintext retry check: only on zero-byte close/reset, never on
        // authority-granting probes in shipping builds, never when plaintext is
        // closed (cutover/enforcing), and on `strict` nodes never after the target
        // has already had an authenticated TLS success.
        let strict_target_already_authed =
            self.mode == PeerTlsMode::Strict && auth_epoch_before > 0;
        let retry_allowed = opts.allow_plaintext_retry
            && !self.is_plaintext_closed()
            && !strict_target_already_authed
            && !(opts.is_authority_probe && !cfg!(feature = "test-forward-auth"))
            && tls_err.is_zero_byte_close_or_reset()
            && !budget.is_expired_at(Instant::now());
        if !retry_allowed {
            return Err(tls_err);
        }

        #[cfg(test)]
        if let Some(hook) = self
            .pre_retry_hook
            .lock()
            .expect("pre_retry_hook mutex")
            .clone()
        {
            hook();
        }

        // Check concurrent authenticated TLS success before dialing plaintext.
        if self.current_auth_epoch(target_id) != auth_epoch_before {
            self.stats
                .late_retries_invalidated
                .fetch_add(1, Ordering::AcqRel);
            return Err(PeerTransportError::transient(
                "concurrent authenticated TLS success invalidated plaintext retry",
            ));
        }

        let Some(pt_guard) = self.try_enter_outbound_plaintext() else {
            return Err(PeerTransportError::transient(
                "plaintext outbound admission closed for cutover",
            ));
        };

        let retry_now = Instant::now();
        if budget.is_expired_at(retry_now) {
            return Err(tls_err);
        }
        let plain_stream = tokio::select! {
            biased;
            _ = pt_guard.epoch().cancelled() => {
                return Err(PeerTransportError::transient(
                    "plaintext retry cancelled by cutover",
                ));
            }
            res = tokio::time::timeout_at(budget.step_deadline_at(retry_now), TcpStream::connect(addr)) => {
                res.map_err(|_| {
                    PeerTransportError::transient(format!(
                        "plaintext retry connect to peer {target_id} at {addr} timed out"
                    ))
                })?
                .map_err(|err| {
                    PeerTransportError::transient(format!(
                        "plaintext retry connect to peer {target_id} at {addr}: {err}"
                    ))
                })?
            }
        };
        let _ = plain_stream.set_nodelay(true);

        if pt_guard.epoch().is_cancelled() || self.is_plaintext_closed() {
            return Err(PeerTransportError::transient(
                "plaintext retry cancelled by cutover",
            ));
        }

        let Some(first_in_window) =
            self.record_retry_memory(target_id, addr, auth_epoch_before, material_generation)
        else {
            drop(plain_stream);
            self.stats
                .late_retries_invalidated
                .fetch_add(1, Ordering::AcqRel);
            return Err(PeerTransportError::transient(
                "concurrent authenticated TLS success invalidated plaintext retry",
            ));
        };
        if first_in_window {
            tracing::warn!(
                event = "peer_tls.plaintext.retry",
                target_id,
                addr,
                material_generation,
                window_secs = RETRY_MEMORY_TTL.as_secs(),
                "peer TLS dial hit zero-byte close; retrying once in plaintext (rate-limited once per window)"
            );
        }
        self.stats.plaintext_retries.fetch_add(1, Ordering::AcqRel);
        self.stats
            .plaintext_connected
            .fetch_add(1, Ordering::AcqRel);
        Ok(PeerStream::plaintext(plain_stream).with_plaintext_guard(pt_guard))
    }
}

// ---------------------------------------------------------------------------
// Identity file durability & §10.6 startup classification (ODB-RAFT-11c)
// ---------------------------------------------------------------------------

/// Directory under `<data_dir>` containing Raft state, identity and latch files.
pub const ROOT_RANGE_SUBDIR: &str = "root-range";

/// Durable peer identity record file name under `<data_dir>/root-range/`.
pub const PEER_IDENTITY_FILENAME: &str = "peer-identity.json";

/// Enforcement latch file name under `<data_dir>/root-range/` (lots 11f/11g).
pub const PEER_ENFORCED_FILENAME: &str = "peer-tls-enforced.json";

/// Upper bound on `peer-identity.json` size decoded during classification.
pub const MAX_PEER_IDENTITY_FILE_LEN: usize = 4 * 1024;

/// Upper bound on `peer-tls-enforced.json` size, on read (classification,
/// §10.6 "oversized" row) and on write (review r2 P1-A).
///
/// Sized for a full §10.4 `confirmed` membership record rather than reusing
/// the 4 KiB identity limit: the record stores every voter set of a joint
/// configuration, the learners and one `{node_id, address}` entry per member,
/// pretty-printed. A Kubernetes FQDN address such as
/// `node-12.peer-tls.prod-cluster.svc.cluster.local:7000` is ~55 chars, so one
/// pretty-printed member entry costs ~105 bytes; a joint configuration of two
/// 25-voter sets plus 25 learners (75 members, ~7.9 KB of entries) plus the
/// voter sets themselves lands near 12 KB — already over the 4 KiB identity
/// limit, which would make a valid latch unwritable or unreadable on restart.
/// 256 KiB covers roughly 2500 such members (~30x the realistic maximum) and
/// still bounds the classification read to a small, fixed amount of memory.
pub const MAX_PEER_ENFORCED_FILE_LEN: usize = 256 * 1024;

/// Contents of `<data_dir>/root-range/peer-identity.json` (§10.6).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerIdentityFile {
    pub cluster: String,
    pub node_id: u64,
}

/// Classification of `<data_dir>` per §10.6 D-21.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartupDirClass {
    Empty,
    IdentityOnly(PeerIdentityFile),
    IdentityAndLatchNoRaftState,
    RaftStateOnly,
    RaftStateAndIdentity(PeerIdentityFile),
    RaftStateIdentityAndLatch,
}

/// Action required after classifying `<data_dir>` under `mode`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartupDecision {
    /// Proceed without writing `peer-identity.json`.
    Proceed,
    /// First-writer durable installation of `peer-identity.json` before any Raft write.
    WriteIdentity,
    /// Legacy adoption: write `peer-identity.json` from settings for an existing legacy voter.
    AdoptLegacyIdentity,
}

#[cfg(unix)]
fn open_regular_no_hang(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;

    // On Linux/Android O_NONBLOCK is 0o4000; on BSD/macOS 0o0004.
    const O_NONBLOCK: i32 = if cfg!(target_os = "linux") || cfg!(target_os = "android") {
        0o4000
    } else {
        0o0004
    };
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(O_NONBLOCK)
        .open(path)
}

#[cfg(not(unix))]
fn open_regular_no_hang(path: &Path) -> std::io::Result<std::fs::File> {
    std::fs::File::open(path)
}

fn read_strict_regular_bounded(
    path: &Path,
    max_len: usize,
    label: &str,
) -> Result<Vec<u8>, String> {
    let meta = std::fs::symlink_metadata(path)
        .map_err(|err| format!("inspect {label} {}: {err}", path.display()))?;
    if !meta.file_type().is_file() {
        return Err(format!(
            "{label} {} is not a regular file (symlink/directory/special file refused); remove or restore a valid regular file",
            path.display()
        ));
    }
    let file = open_regular_no_hang(path)
        .map_err(|err| format!("open {label} {}: {err}", path.display()))?;
    let opened_meta = file
        .metadata()
        .map_err(|err| format!("stat {label} {}: {err}", path.display()))?;
    if !opened_meta.is_file() {
        return Err(format!(
            "{label} {} is not a regular file; remove or restore a valid regular file",
            path.display()
        ));
    }
    let mut bytes = Vec::new();
    file.take(max_len as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|err| format!("read {label} {}: {err}", path.display()))?;
    if bytes.len() > max_len {
        return Err(format!(
            "{label} {} exceeds {max_len} bytes; remove or restore a valid {label}",
            path.display()
        ));
    }
    Ok(bytes)
}

fn read_and_validate_identity_file(path: &Path) -> Result<PeerIdentityFile, String> {
    let bytes =
        read_strict_regular_bounded(path, MAX_PEER_IDENTITY_FILE_LEN, PEER_IDENTITY_FILENAME)?;
    let parsed: PeerIdentityFile = serde_json::from_slice(&bytes).map_err(|err| {
        format!(
            "{PEER_IDENTITY_FILENAME} at {} failed strict decoding: {err}; verify or restore from backup before restarting",
            path.display()
        )
    })?;
    if !is_valid_dns1123_subdomain(&parsed.cluster) {
        return Err(format!(
            "{PEER_IDENTITY_FILENAME} at {} has invalid cluster name {:?}; verify or restore from backup before restarting",
            path.display(),
            parsed.cluster
        ));
    }
    Ok(parsed)
}

fn is_peer_temp_file_name(name: &str) -> bool {
    name == "peer-identity.json.tmp"
        || name.starts_with("peer-identity.json.tmp.")
        || name == "peer-tls-enforced.json.tmp"
        || name.starts_with("peer-tls-enforced.json.tmp.")
}

/// Removes stale temp files for `peer-identity.json` and `peer-tls-enforced.json`
/// ONLY after startup classification has succeeded (§10.6).
pub fn cleanup_stale_peer_temp_files(data_dir: &Path) {
    let root_range = data_dir.join(ROOT_RANGE_SUBDIR);
    let Ok(entries) = std::fs::read_dir(&root_range) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if is_peer_temp_file_name(&name_str) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Classifies `<data_dir>` without mutating anything (§10.6).
pub fn inspect_startup_dir(data_dir: &Path) -> Result<StartupDirClass, String> {
    let root_range = data_dir.join(ROOT_RANGE_SUBDIR);
    match std::fs::symlink_metadata(&root_range) {
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(StartupDirClass::Empty),
        Err(err) => {
            return Err(format!(
                "inspect root-range directory {}: {err}",
                root_range.display()
            ));
        }
        Ok(meta) if !meta.is_dir() => {
            return Err(format!(
                "root-range path {} is not a directory",
                root_range.display()
            ));
        }
        Ok(_) => {}
    }

    let id_path = root_range.join(PEER_IDENTITY_FILENAME);
    let latch_path = root_range.join(PEER_ENFORCED_FILENAME);

    let has_identity = std::fs::symlink_metadata(&id_path).is_ok();
    let has_latch = std::fs::symlink_metadata(&latch_path).is_ok();

    let mut has_raft_state = false;
    let entries = std::fs::read_dir(&root_range)
        .map_err(|err| format!("read root-range directory {}: {err}", root_range.display()))?;
    for entry in entries {
        let entry =
            entry.map_err(|err| format!("read entry in {}: {err}", root_range.display()))?;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str == PEER_IDENTITY_FILENAME
            || name_str == PEER_ENFORCED_FILENAME
            || is_peer_temp_file_name(&name_str)
        {
            continue;
        }
        has_raft_state = true;
    }

    // Refuse latch without identity immediately (all modes, §10.6).
    if has_latch && !has_identity {
        return Err(format!(
            "refusing start: {} exists at {} without {}; this indicates an incomplete restore or tampered directory — stop the cluster and restore a consistent pair or follow the D-15 stopped-cluster recovery procedure",
            PEER_ENFORCED_FILENAME,
            latch_path.display(),
            PEER_IDENTITY_FILENAME
        ));
    }

    // Validate latch file integrity if present (so malformed/non-regular/oversized is named cleanly).
    if has_latch {
        let _ = read_strict_regular_bounded(
            &latch_path,
            MAX_PEER_ENFORCED_FILE_LEN,
            PEER_ENFORCED_FILENAME,
        )?;
    }

    let identity = if has_identity {
        Some(read_and_validate_identity_file(&id_path)?)
    } else {
        None
    };

    Ok(match (has_raft_state, identity, has_latch) {
        (false, None, false) => StartupDirClass::Empty,
        (false, Some(id), false) => StartupDirClass::IdentityOnly(id),
        (false, Some(_), true) => StartupDirClass::IdentityAndLatchNoRaftState,
        (true, None, false) => StartupDirClass::RaftStateOnly,
        (true, Some(id), false) => StartupDirClass::RaftStateAndIdentity(id),
        (true, Some(_), true) => StartupDirClass::RaftStateIdentityAndLatch,
        (_, None, true) => unreachable!("checked above"),
    })
}

/// Evaluates the §10.6 startup classification matrix for `off` and `permissive` modes
/// (lot 11c; `strict` startup remains refused until lots 11f/11g).
///
/// Performs NO filesystem mutation.
pub fn evaluate_startup_classification_11c(
    data_dir: &Path,
    mode: PeerTlsMode,
    expected_node_id: u64,
    expected_cluster: Option<&str>,
) -> Result<(StartupDirClass, StartupDecision), String> {
    if mode == PeerTlsMode::Strict {
        return Err(
            "OPENDB_PEER_TLS_MODE=strict is not yet enabled in lot 11c (available in lots 11f/11g); use off or permissive"
                .to_owned(),
        );
    }
    let dir_class = inspect_startup_dir(data_dir)?;
    let root_range = data_dir.join(ROOT_RANGE_SUBDIR);
    let id_path = root_range.join(PEER_IDENTITY_FILENAME);
    let latch_path = root_range.join(PEER_ENFORCED_FILENAME);

    let check_identity = |id: &PeerIdentityFile| -> Result<(), String> {
        if id.node_id != expected_node_id {
            return Err(format!(
                "refusing start: {} at {} records node_id={}, expected node_id={}; do not reuse another node's data directory",
                PEER_IDENTITY_FILENAME,
                id_path.display(),
                id.node_id,
                expected_node_id
            ));
        }
        if let Some(cluster) = expected_cluster
            && id.cluster != cluster
        {
            return Err(format!(
                "refusing start: {} at {} records cluster={:?}, expected cluster={cluster:?}; verify OPENDB_CLUSTER_NAME or data directory",
                PEER_IDENTITY_FILENAME,
                id_path.display(),
                id.cluster
            ));
        }
        Ok(())
    };

    let decision = match (&dir_class, mode) {
        (StartupDirClass::IdentityAndLatchNoRaftState, _)
        | (StartupDirClass::RaftStateIdentityAndLatch, _) => {
            return Err(format!(
                "refusing start: enforcement latch {} exists at {} while OPENDB_PEER_TLS_MODE={}; reopening a latched node in plaintext/permissive is forbidden — keep strict mode or follow the owner-approved D-15 stopped-cluster procedure",
                PEER_ENFORCED_FILENAME,
                latch_path.display(),
                mode.as_str()
            ));
        }
        (StartupDirClass::Empty, PeerTlsMode::Off) => StartupDecision::Proceed,
        (StartupDirClass::Empty, PeerTlsMode::Permissive) => StartupDecision::WriteIdentity,
        (StartupDirClass::IdentityOnly(id), PeerTlsMode::Off)
        | (StartupDirClass::IdentityOnly(id), PeerTlsMode::Permissive) => {
            check_identity(id)?;
            StartupDecision::Proceed
        }
        (StartupDirClass::RaftStateOnly, PeerTlsMode::Off) => StartupDecision::Proceed,
        (StartupDirClass::RaftStateOnly, PeerTlsMode::Permissive) => {
            StartupDecision::AdoptLegacyIdentity
        }
        (StartupDirClass::RaftStateAndIdentity(id), PeerTlsMode::Off)
        | (StartupDirClass::RaftStateAndIdentity(id), PeerTlsMode::Permissive) => {
            check_identity(id)?;
            StartupDecision::Proceed
        }
        (_, PeerTlsMode::Strict) => unreachable!("checked above"),
    };

    Ok((dir_class, decision))
}

// ---------------------------------------------------------------------------
// Full §10.6 startup classification incl. `strict` rows (ODB-RAFT-11f)
// ---------------------------------------------------------------------------

/// `OPENDB_PEER_TLS_ENFORCE` value (§7): `confirmed` (default, live migration
/// evidence of §10.3 required before latching) or `immediate` (coordinated
/// start; bypasses confirmation only — never identity, the durable latch or
/// snapshot D-9). `immediate` is only meaningful with `strict`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerTlsEnforceMode {
    /// Latch only after §10.3 evidence is complete (live migration, lot 11g).
    Confirmed,
    /// Coordinated start: adopt and latch without waiting for probes (§10.3).
    Immediate,
}

impl PeerTlsEnforceMode {
    /// Canonical lowercase representation used in configuration and errors.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::Immediate => "immediate",
        }
    }

    /// Parses `confirmed` or `immediate` (case-sensitive canonical grammar).
    pub fn parse(raw: &str) -> Result<Self, PeerTlsError> {
        match raw {
            "confirmed" => Ok(Self::Confirmed),
            "immediate" => Ok(Self::Immediate),
            _ => Err(PeerTlsError::TlsConfigError),
        }
    }
}

impl fmt::Display for PeerTlsEnforceMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for PeerTlsEnforceMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s).map_err(|_| {
            format!("invalid OPENDB_PEER_TLS_ENFORCE value {s:?}; expected confirmed or immediate")
        })
    }
}

/// Action required after classifying `<data_dir>` under `mode` (§10.6, all
/// columns). Extends the lot-11c [`StartupDecision`] with the `strict` rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartupDecision11f {
    /// Proceed without writing anything (`off` rows, and `permissive` rows
    /// whose identity is already present and checked).
    Proceed,
    /// First-writer durable installation of `peer-identity.json` before any
    /// other write (§10.6: "installed durably by its first writer, in lot
    /// 11c, before anything else is written").
    WriteIdentity,
    /// Legacy adoption: write `peer-identity.json` from settings for an
    /// existing legacy voter (`permissive` row; operator-vouched, OQ-12a).
    AdoptLegacyIdentity,
    /// `strict` fresh path: write the identity durably, then the latch;
    /// unbound until the latch is durable (§10.6 row "Empty", column
    /// `strict`).
    WriteIdentityThenLatch,
    /// `strict` on a directory that already has a checked identity: write the
    /// latch only; unbound until durable (§10.6 row "Identity only").
    WriteLatch,
    /// `strict` + `immediate` on a legacy directory: adopt the identity from
    /// settings, then latch (§10.6 row "Raft state, no identity, no latch").
    AdoptLegacyIdentityThenLatch,
    /// `strict` on a directory with Raft state and a checked identity but no
    /// latch: phase 2 — proceed unbound and unlatched; the confirmed latch
    /// comes from the live cutover of lot 11g (§10.6 row "Raft state and
    /// identity", column `strict`).
    ProceedPhase2Unlatched,
    /// `strict` + `immediate` on a directory with Raft state and a checked
    /// identity: write the latch now (coordinated start).
    WriteLatchImmediate,
    /// `strict` on a directory whose identity and latch are both present and
    /// valid: proceed as an enforcing node (§10.6 rows "Identity and latch,
    /// no Raft state" and "Raft state, identity and latch").
    ProceedEnforcing(PeerEnforcedLatchFile),
}

/// Result of [`evaluate_startup_classification`]: the directory class, the
/// decision, and — for `strict` rows that write a latch — the latch record to
/// write, already bound to the expected `(cluster, node_id)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartupClassification11f {
    pub dir_class: StartupDirClass,
    pub decision: StartupDecision11f,
    /// Latch record to write durably when the decision writes a latch.
    pub latch_to_write: Option<PeerEnforcedLatchFile>,
    /// `true` when the node may bind only after a durable latch exists
    /// (fresh and `immediate` paths, §10.3 "If durability cannot be
    /// established": "Stays unbound; retries or fails startup; never runs
    /// permissive").
    pub bind_requires_durable_latch: bool,
}

/// Evaluates the complete §10.6 startup classification matrix (D-21) for all
/// three mode columns, including the `strict` rows delivered in lot 11f.
///
/// Performs NO filesystem mutation: every refusal leaves the directory tree
/// byte-identical, and every accepted row returns the deferred writes for the
/// caller to apply durably. `enforce` selects the `OPENDB_PEER_TLS_ENFORCE`
/// arm and is only consulted in `strict` mode. `now_unix_ms` stamps the
/// latch record of fresh/immediate writes.
///
/// §7: `expected_cluster` must be present and a valid DNS-1123 subdomain
/// whenever `mode` is not `off`; the refusal is returned before any `Ok`
/// row, so the caller never mutates the directory on that path (review r1
/// P1-3).
///
/// The lot-11c evaluator [`evaluate_startup_classification_11c`] remains for
/// the node startup path, which still refuses `strict` until lot 11g.
pub fn evaluate_startup_classification(
    data_dir: &Path,
    mode: PeerTlsMode,
    enforce: PeerTlsEnforceMode,
    expected_node_id: u64,
    expected_cluster: Option<&str>,
    now_unix_ms: i64,
) -> Result<StartupClassification11f, String> {
    let dir_class = inspect_startup_dir(data_dir)?;
    let root_range = data_dir.join(ROOT_RANGE_SUBDIR);
    let id_path = root_range.join(PEER_IDENTITY_FILENAME);
    let latch_path = root_range.join(PEER_ENFORCED_FILENAME);

    // §7: OPENDB_CLUSTER_NAME is required whenever the mode is not `off`.
    // Validated here, before any `Ok` row is returned, so the refusal
    // happens before the caller performs any mutation (stale temp-file
    // cleanup, identity or latch write) — review r1 P1-3. `off` keeps the
    // §10.6 "cluster must match if it is set" semantics.
    if mode != PeerTlsMode::Off {
        let cluster = expected_cluster.ok_or_else(|| {
            format!(
                "refusing start: OPENDB_CLUSTER_NAME is required when OPENDB_PEER_TLS_MODE={}",
                mode.as_str()
            )
        })?;
        if !is_valid_dns1123_subdomain(cluster) {
            return Err(format!(
                "refusing start: OPENDB_CLUSTER_NAME={cluster:?} is not a valid DNS-1123 subdomain; fix the setting before restarting"
            ));
        }
    }

    // "Checked": the node ID must match; the cluster name must match if set.
    let check_identity = |id: &PeerIdentityFile| -> Result<(), String> {
        if id.node_id != expected_node_id {
            return Err(format!(
                "refusing start: {} at {} records node_id={}, expected node_id={}; do not reuse another node's data directory",
                PEER_IDENTITY_FILENAME,
                id_path.display(),
                id.node_id,
                expected_node_id
            ));
        }
        if let Some(cluster) = expected_cluster
            && id.cluster != cluster
        {
            return Err(format!(
                "refusing start: {} at {} records cluster={:?}, expected cluster={cluster:?}; verify OPENDB_CLUSTER_NAME or data directory",
                PEER_IDENTITY_FILENAME,
                id_path.display(),
                id.cluster
            ));
        }
        Ok(())
    };

    // A present latch must decode strictly and name this cluster and node in
    // every mode (§10.6 last row: "identity or latch naming another cluster
    // or node" → Refuse in all columns).
    let read_latch = |cluster: &str| -> Result<PeerEnforcedLatchFile, String> {
        read_and_validate_latch_file(data_dir, cluster, expected_node_id)
    };

    let fresh_latch = |cluster: &str| PeerEnforcedLatchFile {
        enforced: true,
        cluster: cluster.to_owned(),
        node_id: expected_node_id,
        enforcement_epoch: generate_enforcement_epoch(),
        enforced_at_unix_ms: now_unix_ms,
        fleet: PeerFleetState::Unconfirmed {},
    };

    let classification = match (dir_class.clone(), mode) {
        // --- Row: Empty -----------------------------------------------------
        (StartupDirClass::Empty, PeerTlsMode::Off) => StartupClassification11f {
            dir_class,
            decision: StartupDecision11f::Proceed,
            latch_to_write: None,
            bind_requires_durable_latch: false,
        },
        (StartupDirClass::Empty, PeerTlsMode::Permissive) => StartupClassification11f {
            dir_class,
            decision: StartupDecision11f::WriteIdentity,
            latch_to_write: None,
            bind_requires_durable_latch: false,
        },
        (StartupDirClass::Empty, PeerTlsMode::Strict) => {
            // `expected_cluster` presence and DNS-1123 validity were
            // validated above for every non-`off` mode (review r1 P1-3).
            let cluster = expected_cluster.expect("validated above for non-off modes");
            StartupClassification11f {
                dir_class,
                decision: StartupDecision11f::WriteIdentityThenLatch,
                latch_to_write: Some(fresh_latch(cluster)),
                bind_requires_durable_latch: true,
            }
        }
        // --- Row: Identity only ---------------------------------------------
        (StartupDirClass::IdentityOnly(ref id), PeerTlsMode::Off)
        | (StartupDirClass::IdentityOnly(ref id), PeerTlsMode::Permissive) => {
            check_identity(id)?;
            StartupClassification11f {
                dir_class,
                decision: StartupDecision11f::Proceed,
                latch_to_write: None,
                bind_requires_durable_latch: false,
            }
        }
        (StartupDirClass::IdentityOnly(ref id), PeerTlsMode::Strict) => {
            check_identity(id)?;
            StartupClassification11f {
                dir_class,
                decision: StartupDecision11f::WriteLatch,
                latch_to_write: Some(fresh_latch(&id.cluster)),
                bind_requires_durable_latch: true,
            }
        }
        // --- Row: Identity and latch, no Raft state ---------------------------
        (StartupDirClass::IdentityAndLatchNoRaftState, PeerTlsMode::Off)
        | (StartupDirClass::IdentityAndLatchNoRaftState, PeerTlsMode::Permissive) => {
            return Err(format!(
                "refusing start: enforcement latch {} exists at {} while OPENDB_PEER_TLS_MODE={}; reopening a latched node in plaintext/permissive is forbidden — keep strict mode or follow the owner-approved D-15 stopped-cluster procedure",
                PEER_ENFORCED_FILENAME,
                latch_path.display(),
                mode.as_str()
            ));
        }
        (StartupDirClass::IdentityAndLatchNoRaftState, PeerTlsMode::Strict) => {
            // Identity was strictly decoded by `inspect_startup_dir`; the
            // latch must decode and name this cluster/node.
            let id = read_and_validate_identity_file(&id_path)?;
            check_identity(&id)?;
            let latch = read_latch(&id.cluster)?;
            StartupClassification11f {
                dir_class,
                decision: StartupDecision11f::ProceedEnforcing(latch),
                latch_to_write: None,
                bind_requires_durable_latch: true,
            }
        }
        // --- Row: Raft state, no identity, no latch (legacy voter) ----------
        (StartupDirClass::RaftStateOnly, PeerTlsMode::Off) => StartupClassification11f {
            dir_class,
            decision: StartupDecision11f::Proceed,
            latch_to_write: None,
            bind_requires_durable_latch: false,
        },
        (StartupDirClass::RaftStateOnly, PeerTlsMode::Permissive) => StartupClassification11f {
            dir_class,
            decision: StartupDecision11f::AdoptLegacyIdentity,
            latch_to_write: None,
            bind_requires_durable_latch: false,
        },
        (StartupDirClass::RaftStateOnly, PeerTlsMode::Strict) => {
            if enforce != PeerTlsEnforceMode::Immediate {
                return Err(format!(
                    "refusing start: {} contains Raft state but no {} and no {}; strict startup refuses a legacy or restored directory unless OPENDB_PEER_TLS_ENFORCE=immediate (coordinated start) — run --peer-tls-check on every node first, or restart in permissive for legacy adoption",
                    root_range.display(),
                    PEER_IDENTITY_FILENAME,
                    PEER_ENFORCED_FILENAME
                ));
            }
            let cluster = expected_cluster.expect("validated above for non-off modes");
            StartupClassification11f {
                dir_class,
                decision: StartupDecision11f::AdoptLegacyIdentityThenLatch,
                latch_to_write: Some(fresh_latch(cluster)),
                bind_requires_durable_latch: true,
            }
        }
        // --- Row: Raft state and identity ------------------------------------
        (StartupDirClass::RaftStateAndIdentity(ref id), PeerTlsMode::Off)
        | (StartupDirClass::RaftStateAndIdentity(ref id), PeerTlsMode::Permissive) => {
            check_identity(id)?;
            StartupClassification11f {
                dir_class,
                decision: StartupDecision11f::Proceed,
                latch_to_write: None,
                bind_requires_durable_latch: false,
            }
        }
        (StartupDirClass::RaftStateAndIdentity(ref id), PeerTlsMode::Strict) => {
            check_identity(id)?;
            if enforce == PeerTlsEnforceMode::Immediate {
                StartupClassification11f {
                    dir_class,
                    decision: StartupDecision11f::WriteLatchImmediate,
                    latch_to_write: Some(fresh_latch(&id.cluster)),
                    bind_requires_durable_latch: true,
                }
            } else {
                // Phase 2: proceed unbound and unlatched; the confirmed latch
                // is written by the live cutover (lot 11g).
                StartupClassification11f {
                    dir_class,
                    decision: StartupDecision11f::ProceedPhase2Unlatched,
                    latch_to_write: None,
                    bind_requires_durable_latch: false,
                }
            }
        }
        // --- Row: Raft state, identity and latch ------------------------------
        (StartupDirClass::RaftStateIdentityAndLatch, PeerTlsMode::Off)
        | (StartupDirClass::RaftStateIdentityAndLatch, PeerTlsMode::Permissive) => {
            return Err(format!(
                "refusing start: enforcement latch {} exists at {} while OPENDB_PEER_TLS_MODE={}; reopening a latched node in plaintext/permissive is forbidden — keep strict mode or follow the owner-approved D-15 stopped-cluster procedure",
                PEER_ENFORCED_FILENAME,
                latch_path.display(),
                mode.as_str()
            ));
        }
        (StartupDirClass::RaftStateIdentityAndLatch, PeerTlsMode::Strict) => {
            let id = read_and_validate_identity_file(&id_path)?;
            check_identity(&id)?;
            let latch = read_latch(&id.cluster)?;
            StartupClassification11f {
                dir_class,
                decision: StartupDecision11f::ProceedEnforcing(latch),
                latch_to_write: None,
                bind_requires_durable_latch: true,
            }
        }
    };

    // Rows whose classification carries a latch must have validated it
    // against the directory identity; rows that write one carry a fresh
    // record bound to the expected identity.
    Ok(classification)
}

fn sync_dir_best_effort(dir: &Path) -> Result<(), String> {
    let f = std::fs::File::open(dir)
        .map_err(|err| format!("open directory {} for fsync: {err}", dir.display()))?;
    f.sync_all()
        .map_err(|err| format!("fsync directory {}: {err}", dir.display()))
}

/// A durability step performed by the durable writers, recorded in the
/// per-thread log for the lot 11f crash-boundary harness (review r1 P1-2).
/// The harness asserts the exact step sequence of each write, so removing a
/// durability step (temp file sync, install, directory fsync) makes the
/// corresponding test fail — the property the review asks to verify by
/// mutation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DurabilityStep {
    /// `create_dir_all(<root-range>)` ran because the directory did not exist.
    CreatedRootRange,
    /// `sync_all` of the temp file completed.
    SyncedTempFile,
    /// The entry was installed at its final path (hard link + unlink on
    /// Unix, rename elsewhere).
    InstalledEntry,
    /// Directory fsync of `root-range` completed.
    SyncedRootRange,
    /// Directory fsync of `data_dir` completed.
    SyncedDataDir,
    /// Directory fsync of `data_dir.parent()` completed.
    SyncedParentDir,
}

#[cfg(test)]
thread_local! {
    static DURABILITY_STEPS: std::cell::RefCell<Vec<DurabilityStep>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Records a durability step in the per-thread log. A no-op outside test
/// builds: the log exists only for the crash-boundary harness.
#[cfg(test)]
fn record_durability_step(step: DurabilityStep) {
    DURABILITY_STEPS.with(|steps| steps.borrow_mut().push(step));
}

#[cfg(not(test))]
fn record_durability_step(_step: DurabilityStep) {}

/// Returns the per-thread durability-step log (test hook, review r1 P1-2).
#[cfg(test)]
pub fn durability_steps() -> Vec<DurabilityStep> {
    DURABILITY_STEPS.with(|steps| steps.borrow().clone())
}

/// Clears the per-thread durability-step log (test hook).
#[cfg(test)]
pub fn clear_durability_steps() {
    DURABILITY_STEPS.with(|steps| steps.borrow_mut().clear());
}

/// Directory fsync that records the step on success, so the harness log
/// reflects exactly the syncs that completed.
fn sync_dir_logged(dir: &Path, step: DurabilityStep) -> Result<(), String> {
    sync_dir_best_effort(dir)?;
    record_durability_step(step);
    Ok(())
}

/// The parent directory whose fsync makes the `data_dir` entry durable,
/// or `None` when there is nothing to sync. A single-component relative
/// `data_dir` (e.g. `"data"`) has `Path::parent() == Some("")`; opening
/// that empty path fails, so it is excluded here (review r2 P1-1). The
/// parent sync itself is unconditional in the durable writers: it is not
/// gated on `data_dir` having been created by the current call, because a
/// previous attempt may have crashed after creating `data_dir` and before
/// syncing its parent.
pub(crate) fn data_dir_parent_to_sync(data_dir: &Path) -> Option<&Path> {
    data_dir.parent().filter(|p| !p.as_os_str().is_empty())
}

/// Crash-boundary injection points for the durable identity write (§10.6,
/// review r1 P1-2): the harness drives `write_peer_identity_durable` itself
/// at each boundary instead of hand-building the disk images, so removing a
/// durability step (temp, file sync, install, directory syncs) makes the
/// corresponding boundary test fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum IdentityWriteCrashPoint {
    /// No injection: the write runs to completion.
    #[default]
    None,
    /// Crash after `create_dir_all(&root_range)`, before any directory sync.
    AfterDirCreate,
    /// Crash after the temp file is created, before its content is written.
    AfterTempCreate,
    /// Crash after the temp content is written, before the file `sync_all`.
    AfterTempWrite,
    /// Crash after the temp file `sync_all`, before the install.
    AfterTempSync,
    /// Crash after the install (hard link / rename), before the directory
    /// syncs: the identity entry is visible but not yet durable.
    AfterInstall,
    /// Crash after the `root-range` directory sync, before the `data_dir`
    /// sync.
    AfterRootRangeSync,
}

/// First-writer durable installation of `<data_dir>/root-range/peer-identity.json` (§10.6).
///
/// Writes to a temp file, calls `sync_all`, installs atomically (refusing to
/// overwrite an existing identity file), then fsyncs the `root-range`
/// directory, `data_dir` unconditionally, and `data_dir.parent()`
/// unconditionally as well (when it exists and is non-empty). Both
/// unconditional syncs cover a previous attempt that crashed after
/// `create_dir_all` and before the directory sync: on restart the directories
/// already exist, and only an unconditional sync re-establishes the durability
/// of the `root-range` entry inside `data_dir` and of the `data_dir` entry
/// inside its parent (review r1 P1-1, review r2 P1-1).
pub fn write_peer_identity_durable(
    data_dir: &Path,
    cluster: &str,
    node_id: u64,
) -> Result<PathBuf, String> {
    write_peer_identity_durable_with_crash(
        data_dir,
        cluster,
        node_id,
        IdentityWriteCrashPoint::None,
        DirSyncFailure::None,
    )
}

/// [`write_peer_identity_durable`] with injectable crash boundaries and
/// directory-sync failures (lot 11f crash-boundary harness, review r1 P1-2).
/// On an injected crash the disk image left behind is exactly the prefix of
/// the write up to that boundary, as a real power loss would leave it.
pub fn write_peer_identity_durable_with_crash(
    data_dir: &Path,
    cluster: &str,
    node_id: u64,
    crash_point: IdentityWriteCrashPoint,
    dir_sync_failure: DirSyncFailure,
) -> Result<PathBuf, String> {
    if !is_valid_dns1123_subdomain(cluster) {
        return Err(PeerTlsError::InvalidClusterName.to_string());
    }
    let root_range = data_dir.join(ROOT_RANGE_SUBDIR);
    let created_root_range = !root_range.exists();
    if created_root_range {
        std::fs::create_dir_all(&root_range)
            .map_err(|err| format!("create {}: {err}", root_range.display()))?;
        record_durability_step(DurabilityStep::CreatedRootRange);
    }
    if created_root_range && crash_point == IdentityWriteCrashPoint::AfterDirCreate {
        return Err("injected crash after create_dir_all, before any directory sync".to_owned());
    }
    let id_path = root_range.join(PEER_IDENTITY_FILENAME);
    if std::fs::symlink_metadata(&id_path).is_ok() {
        return Err(format!(
            "refusing to overwrite existing {} at {}",
            PEER_IDENTITY_FILENAME,
            id_path.display()
        ));
    }

    let payload = serde_json::to_vec_pretty(&PeerIdentityFile {
        cluster: cluster.to_owned(),
        node_id,
    })
    .map_err(|err| format!("serialize {PEER_IDENTITY_FILENAME}: {err}"))?;
    let tmp_path = root_range.join("peer-identity.json.tmp");
    let _ = std::fs::remove_file(&tmp_path);

    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)
        .map_err(|err| format!("create temp {}: {err}", tmp_path.display()))?;
    if crash_point == IdentityWriteCrashPoint::AfterTempCreate {
        drop(file);
        return Err("injected crash after temp create, before temp write".to_owned());
    }
    if let Err(err) = std::io::Write::write_all(&mut file, &payload) {
        drop(file);
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!("write temp {}: {err}", tmp_path.display()));
    }
    if crash_point == IdentityWriteCrashPoint::AfterTempWrite {
        drop(file);
        return Err("injected crash after temp write, before file sync".to_owned());
    }
    if let Err(err) = file.sync_all() {
        drop(file);
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!("sync temp {}: {err}", tmp_path.display()));
    }
    record_durability_step(DurabilityStep::SyncedTempFile);
    drop(file);
    if crash_point == IdentityWriteCrashPoint::AfterTempSync {
        return Err("injected crash after temp file sync, before install".to_owned());
    }

    // Refuse overwrite atomically on Unix via hard_link + unlink, fallback rename elsewhere.
    #[cfg(unix)]
    {
        if let Err(err) = std::fs::hard_link(&tmp_path, &id_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(format!(
                "install {} at {}: {err}",
                PEER_IDENTITY_FILENAME,
                id_path.display()
            ));
        }
        let _ = std::fs::remove_file(&tmp_path);
    }
    #[cfg(not(unix))]
    {
        if let Err(err) = std::fs::rename(&tmp_path, &id_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(format!("rename temp into {}: {err}", id_path.display()));
        }
    }
    record_durability_step(DurabilityStep::InstalledEntry);
    if crash_point == IdentityWriteCrashPoint::AfterInstall {
        return Err("injected crash after install, before directory sync".to_owned());
    }

    if dir_sync_failure == DirSyncFailure::FailRootRangeSync {
        return Err(format!(
            "injected failure syncing directory {}",
            root_range.display()
        ));
    }
    sync_dir_logged(&root_range, DurabilityStep::SyncedRootRange)?;
    if crash_point == IdentityWriteCrashPoint::AfterRootRangeSync {
        return Err("injected crash after root-range sync, before data_dir sync".to_owned());
    }
    // Unconditional: a previous attempt may have crashed after
    // `create_dir_all(&root_range)` and before this sync, leaving the
    // `root-range` entry unsynced inside `data_dir` (review r1 P1-1).
    if dir_sync_failure == DirSyncFailure::FailDataDirSync {
        return Err(format!(
            "injected failure syncing directory {}",
            data_dir.display()
        ));
    }
    sync_dir_logged(data_dir, DurabilityStep::SyncedDataDir)?;
    // Unconditional (review r2 P1-1): a previous attempt may have crashed
    // after `create_dir_all(&root_range)` created `data_dir` and before
    // syncing `data_dir.parent()`, leaving the `data_dir` entry unsynced
    // inside its parent. On restart `data_dir.exists()` is true, so a sync
    // gated on creation would never run. Skipped only when the parent does
    // not exist or is empty (single-component relative `data_dir`, where
    // `Path::parent()` returns `Some("")` and `File::open` would fail).
    if dir_sync_failure == DirSyncFailure::FailParentSync {
        return Err("injected failure syncing the parent of data_dir".to_owned());
    }
    if let Some(parent) = data_dir_parent_to_sync(data_dir) {
        sync_dir_logged(parent, DurabilityStep::SyncedParentDir)?;
    }
    Ok(id_path)
}

// ---------------------------------------------------------------------------
// Enforcement latch file & crash-boundary durability (ODB-RAFT-11f)
// ---------------------------------------------------------------------------

/// Fleet state recorded in the enforcement latch (§10.4). Lot 11f writes only
/// `unconfirmed`; `confirmed`/`suspended` records arrive with the live cutover
/// of lot 11g. The enum is decoded strictly so a foreign or future record is
/// refused at classification instead of being misread.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "state", rename_all = "lowercase")]
#[serde(deny_unknown_fields)]
pub enum PeerFleetState {
    /// No fleet confirmation has been published yet (fresh/immediate latch).
    ///
    /// Declared as an empty struct variant (`Unconfirmed {}`) rather than a
    /// unit variant so that `deny_unknown_fields` applies: serde's
    /// internally-tagged unit-variant visitor ignores every remaining map
    /// entry, which would let `{"state":"unconfirmed","extra":1}` decode
    /// silently (review r1 P1-4). The serialized form is unchanged:
    /// `{"state":"unconfirmed"}`.
    Unconfirmed {},
    /// Full stored membership the fleet was confirmed under (§10.4: "the
    /// full stored membership: log ID, every voter set of a joint
    /// configuration, learners and addresses" — "whole record, not the
    /// IDs"). Written by the live cutover of lot 11g; decoded strictly here
    /// so a partial or foreign record is refused at classification.
    Confirmed {
        /// The whole stored membership record the fleet was confirmed under.
        membership: PeerMembershipRecord,
    },
    /// Fleet confirmation suspended after negative evidence (lot 11g).
    Suspended {
        /// Regression identifier the operator must acknowledge to resume.
        regression_id: String,
        /// Node that recorded the regression.
        by: u64,
        /// Unix milliseconds when the regression was recorded.
        since_unix_ms: i64,
    },
}

/// The full stored membership record of §10.4 `confirmed{membership}`: the
/// configuration log ID, every voter set of a joint configuration, the
/// learners and the member addresses. §10.4 compares the effective and
/// committed membership against this record as a whole ("whole record, not
/// the IDs"), so the latch carries the complete record, not an opaque
/// identifier (review r1 P1-4; aligns the 11f decode-only variant with the
/// type lot 11g must write).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerMembershipRecord {
    /// Log ID of the membership configuration, formatted `"<term>:<node>:<index>"`.
    pub log_id: String,
    /// Every voter set of the configuration; more than one set means a joint
    /// configuration (§10.4).
    pub voter_sets: Vec<Vec<u64>>,
    /// Learners (nodes with an address that are in no voter set).
    pub learners: Vec<u64>,
    /// Membership address of every member (voters and learners). A list of
    /// `{node_id, address}` records rather than a JSON object keyed by node
    /// ID: an explicit list makes the canonical sorted order (§10.4
    /// whole-record equality) visible in the schema and keeps duplicate
    /// node IDs detectable at validation time (review r2 P1-B).
    pub addresses: Vec<PeerMemberAddress>,
}

/// One member address inside [`PeerMembershipRecord`].
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerMemberAddress {
    /// Member node ID.
    pub node_id: u64,
    /// Membership address (host:port) of the member.
    pub address: String,
}

/// Contents of `<data_dir>/root-range/peer-tls-enforced.json` (§10.3 D-8).
///
/// `enforcement_epoch` is a random identifier generated when an enforcement
/// history starts (the fresh, immediate or confirmed latch creation) and kept
/// through every later fleet rewrite; §11.1 binds snapshot evidence to it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerEnforcedLatchFile {
    pub enforced: bool,
    pub cluster: String,
    pub node_id: u64,
    pub enforcement_epoch: String,
    pub enforced_at_unix_ms: i64,
    pub fleet: PeerFleetState,
}

/// Upper bound on the enforcement epoch identifier length (hex-encoded random).
pub const MAX_ENFORCEMENT_EPOCH_LEN: usize = 64;

/// Validates the §10.4 whole-record invariants of a `confirmed` membership
/// record (review r2 P1-B). §10.4 compares the effective and committed
/// membership against this record as a whole ("whole record, not the IDs"),
/// so the record must be complete, unambiguous and canonical:
///
/// 1. `log_id` is canonical `"<term>:<node>:<index>"` with `u64` parts,
///    matching `format_snapshot_log_id` in `raft.rs`;
/// 2. every voter set is non-empty, and the addresses cover every voter and
///    learner with non-empty address strings;
/// 3. no duplicate `node_id` within `addresses`, within `learners`, or
///    within a single voter set, and no node is both voter and learner. A
///    node MAY appear in several voter sets: that is exactly a joint
///    configuration (C_old and C_new overlap during a membership change),
///    which §10.4 requires the record to carry;
/// 4. canonical sorted order on `voter_sets`, `learners` and `addresses`,
///    enforced on write and checked on read, so whole-record equality is
///    order-independent (§10.4 compares records with `==` on `Vec`s);
/// 5. the membership contains `latch.node_id` (§10.4: "contains this node";
///    removal downgrades to `unconfirmed` first).
fn validate_confirmed_membership(
    membership: &PeerMembershipRecord,
    node_id: u64,
) -> Result<(), String> {
    // 1. Canonical log ID: exactly three u64 components, no leading zeros,
    //    matching `format_snapshot_log_id` ("{term}:{node}:{index}").
    let parts: Vec<&str> = membership.log_id.split(':').collect();
    let canonical_log_id = parts.len() == 3
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.bytes().all(|b| b.is_ascii_digit())
                && part.parse::<u64>().is_ok()
                && (part.len() == 1 || !part.starts_with('0'))
        });
    if !canonical_log_id {
        return Err(format!(
            "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership log_id {:?} is not the canonical \"<term>:<node>:<index>\" form with u64 parts produced by format_snapshot_log_id; verify or restore from backup before restarting",
            membership.log_id
        ));
    }

    if membership.voter_sets.is_empty() || membership.voter_sets.iter().any(|set| set.is_empty()) {
        return Err(format!(
            "{PEER_ENFORCED_FILENAME} records a confirmed fleet with an empty membership record (no voter set, or an empty voter set); §10.4 requires the full stored membership — verify or restore from backup before restarting"
        ));
    }

    // 3. No duplicates within each collection, and no voter/learner overlap.
    //    A node may appear in several voter sets (joint configuration).
    for (set_index, set) in membership.voter_sets.iter().enumerate() {
        let mut unique = std::collections::BTreeSet::new();
        for id in set {
            if !unique.insert(*id) {
                return Err(format!(
                    "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership lists voter {id} twice in voter set {set_index}; §10.4 requires an unambiguous whole record — verify or restore from backup before restarting"
                ));
            }
        }
    }
    let mut unique_learners = std::collections::BTreeSet::new();
    for id in &membership.learners {
        if !unique_learners.insert(*id) {
            return Err(format!(
                "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership lists learner {id} twice; §10.4 requires an unambiguous whole record — verify or restore from backup before restarting"
            ));
        }
        if membership.voter_sets.iter().any(|set| set.contains(id)) {
            return Err(format!(
                "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership lists node {id} as both voter and learner; §10.4 requires disjoint roles — verify or restore from backup before restarting"
            ));
        }
    }
    let mut unique_addresses = std::collections::BTreeSet::new();
    for entry in &membership.addresses {
        if !unique_addresses.insert(entry.node_id) {
            return Err(format!(
                "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership lists an address for node {} twice; §10.4 requires an unambiguous whole record — verify or restore from backup before restarting",
                entry.node_id
            ));
        }
        // 2. Non-empty address strings.
        if entry.address.is_empty() {
            return Err(format!(
                "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership gives node {} an empty address; §10.4 requires the addresses of every member — verify or restore from backup before restarting",
                entry.node_id
            ));
        }
    }

    // 2. Coverage: every voter and learner has an address, and every address
    //    belongs to a voter or a learner (no orphan entries).
    for (set_index, set) in membership.voter_sets.iter().enumerate() {
        for id in set {
            if !membership.addresses.iter().any(|e| e.node_id == *id) {
                return Err(format!(
                    "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership has no address for voter {id} (voter set {set_index}); §10.4 requires the addresses of every member — verify or restore from backup before restarting"
                ));
            }
        }
    }
    for id in &membership.learners {
        if !membership.addresses.iter().any(|e| e.node_id == *id) {
            return Err(format!(
                "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership has no address for learner {id}; §10.4 requires the addresses of every member — verify or restore from backup before restarting"
            ));
        }
    }
    for entry in &membership.addresses {
        let is_voter = membership
            .voter_sets
            .iter()
            .any(|set| set.contains(&entry.node_id));
        let is_learner = membership.learners.contains(&entry.node_id);
        if !is_voter && !is_learner {
            return Err(format!(
                "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership has an address for node {} that is neither voter nor learner; §10.4 requires the full stored membership — verify or restore from backup before restarting",
                entry.node_id
            ));
        }
    }

    // 4. Canonical sorted order, so whole-record equality (§10.4 compares
    //    `effective == committed == fleet.membership` on the derived `Eq`)
    //    is order-independent: voter sets sorted ascending, each voter set
    //    sorted ascending, learners sorted ascending, addresses sorted by
    //    node_id ascending. Enforced on write (this same validation runs in
    //    the durable writer) and checked on read.
    let sorted_sets: Vec<Vec<u64>> = {
        let mut sets: Vec<Vec<u64>> = membership
            .voter_sets
            .iter()
            .map(|set| {
                let mut set = set.clone();
                set.sort_unstable();
                set
            })
            .collect();
        sets.sort_unstable();
        sets
    };
    if membership.voter_sets != sorted_sets {
        return Err(format!(
            "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership voter_sets are not in canonical sorted order; §10.4 whole-record equality must be order-independent — verify or restore from backup before restarting"
        ));
    }
    let mut sorted_learners = membership.learners.clone();
    sorted_learners.sort_unstable();
    if membership.learners != sorted_learners {
        return Err(format!(
            "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership learners are not in canonical sorted order; §10.4 whole-record equality must be order-independent — verify or restore from backup before restarting"
        ));
    }
    let mut sorted_addresses = membership.addresses.clone();
    sorted_addresses.sort_unstable_by_key(|e| e.node_id);
    if membership.addresses != sorted_addresses {
        return Err(format!(
            "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership addresses are not sorted by node_id; §10.4 whole-record equality must be order-independent — verify or restore from backup before restarting"
        ));
    }

    // 5. The membership contains this node (§10.4: "current membership is
    //    known, non-empty and contains this node"; removal downgrades to
    //    `unconfirmed` first).
    let contains_self = membership
        .voter_sets
        .iter()
        .any(|set| set.contains(&node_id))
        || membership.learners.contains(&node_id);
    if !contains_self {
        return Err(format!(
            "{PEER_ENFORCED_FILENAME} records a confirmed fleet whose membership does not contain this node (node_id={node_id}); §10.4 requires the confirmed membership to contain this node — verify or restore from backup before restarting"
        ));
    }
    Ok(())
}

/// Validates the strict-decoding invariants of a decoded latch record that
/// serde cannot express (§10.3, §10.6): a latch that does not claim
/// enforcement, an invalid cluster name, an empty or oversized epoch, a
/// `confirmed` membership record that violates the §10.4 whole-record
/// invariants ([`validate_confirmed_membership`]), and an empty `suspended`
/// `regression_id` are all refused. (`enforced_at_unix_ms` carries no
/// invariant beyond its type: the record is written by this node and read
/// back as-is; no wall-clock comparison is meaningful across restarts —
/// review r1 P2-3.)
pub fn validate_latch_record(latch: &PeerEnforcedLatchFile) -> Result<(), String> {
    if !latch.enforced {
        return Err(format!(
            "{PEER_ENFORCED_FILENAME} records enforced=false; an enforcement latch must record enforced=true — remove it only through the owner-approved D-15 stopped-cluster procedure"
        ));
    }
    if !is_valid_dns1123_subdomain(&latch.cluster) {
        return Err(format!(
            "{PEER_ENFORCED_FILENAME} has invalid cluster name {:?}; verify or restore from backup before restarting",
            latch.cluster
        ));
    }
    if latch.enforcement_epoch.is_empty()
        || latch.enforcement_epoch.len() > MAX_ENFORCEMENT_EPOCH_LEN
        || !latch
            .enforcement_epoch
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err(format!(
            "{PEER_ENFORCED_FILENAME} has an invalid enforcement_epoch {:?}; verify or restore from backup before restarting",
            latch.enforcement_epoch
        ));
    }
    match &latch.fleet {
        PeerFleetState::Unconfirmed {} => {}
        PeerFleetState::Confirmed { membership } => {
            validate_confirmed_membership(membership, latch.node_id)?;
        }
        PeerFleetState::Suspended { regression_id, .. } => {
            if regression_id.is_empty() {
                return Err(format!(
                    "{PEER_ENFORCED_FILENAME} records a suspended fleet with an empty regression_id; the operator acknowledgement of §10.4 needs the identifier — verify or restore from backup before restarting"
                ));
            }
        }
    }
    Ok(())
}

/// Strictly reads and validates `<data_dir>/root-range/peer-tls-enforced.json`
/// (§10.6): regular file, size-bounded, strict JSON decoding, record
/// invariants, and an exact `(cluster, node_id)` match against the expected
/// identity. Every refusal names the file and the recovery step.
pub fn read_and_validate_latch_file(
    data_dir: &Path,
    expected_cluster: &str,
    expected_node_id: u64,
) -> Result<PeerEnforcedLatchFile, String> {
    let latch_path = data_dir
        .join(ROOT_RANGE_SUBDIR)
        .join(PEER_ENFORCED_FILENAME);
    let bytes = read_strict_regular_bounded(
        &latch_path,
        MAX_PEER_ENFORCED_FILE_LEN,
        PEER_ENFORCED_FILENAME,
    )?;
    let latch: PeerEnforcedLatchFile = serde_json::from_slice(&bytes).map_err(|err| {
        format!(
            "{PEER_ENFORCED_FILENAME} at {} failed strict decoding: {err}; verify or restore from backup before restarting",
            latch_path.display()
        )
    })?;
    validate_latch_record(&latch).map_err(|err| format!("{} at {}", err, latch_path.display()))?;
    if latch.cluster != expected_cluster {
        return Err(format!(
            "refusing start: {PEER_ENFORCED_FILENAME} at {} records cluster={:?}, expected cluster={expected_cluster:?}; do not reuse another cluster's data directory",
            latch_path.display(),
            latch.cluster
        ));
    }
    if latch.node_id != expected_node_id {
        return Err(format!(
            "refusing start: {PEER_ENFORCED_FILENAME} at {} records node_id={}, expected node_id={}; do not reuse another node's data directory",
            latch_path.display(),
            latch.node_id,
            expected_node_id
        ));
    }
    Ok(latch)
}

/// Crash-boundary injection points for the durable latch write (§10.3 step 5,
/// lot 11f acceptance). Each boundary simulates a crash (power loss) between
/// two durability steps; the disk image left behind is exactly the prefix of
/// the write up to that boundary, and restart classification must handle both
/// possible images (entry present, entry absent) correctly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LatchWriteCrashPoint {
    /// No injection: the write runs to completion.
    None,
    /// Crash after `create_dir_all(&root_range)`, before any directory sync:
    /// the `root-range` directory entry may be lost on power loss because
    /// neither `data_dir` nor its parent was synced yet (review r1 P1-2:
    /// directory-creation boundary).
    AfterDirCreate,
    /// Crash after the temp file is created, before its content is written.
    AfterTempCreate,
    /// Crash after the temp content is written, before the file `sync_all`.
    AfterTempWrite,
    /// Crash after the temp file `sync_all`, before the rename.
    AfterTempSync,
    /// Crash after the rename (the irreversible point), before the directory
    /// sync. A power loss here can leave either the new entry or none.
    AfterRename,
    /// Crash after the directory sync, before the caller publishes.
    AfterDirSync,
}

/// Injected directory-sync failure for the durable writers (review r1 P1-2):
/// simulates an fsync that fails after the rename, so the harness can prove
/// the "if durability cannot be established" path keeps the node unbound
/// (§10.3). `None` runs every sync for real.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum DirSyncFailure {
    /// No injection: every directory sync runs for real.
    #[default]
    None,
    /// The `root-range` directory sync fails.
    FailRootRangeSync,
    /// The `data_dir` directory sync fails.
    FailDataDirSync,
    /// The `data_dir.parent()` sync fails. Injected unconditionally (review
    /// r2 P1-1): the parent sync runs whether or not this call created
    /// `data_dir`.
    FailParentSync,
}

/// Outcome of a durable latch write that was interrupted at a crash boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LatchWriteOutcome {
    /// The latch file is visible at its final path (rename completed).
    pub entry_present: bool,
    /// The directory sync completed, so the entry is durable across power loss.
    pub durable: bool,
    /// The crash boundary that interrupted the write, if any.
    pub crashed_at: Option<LatchWriteCrashPoint>,
    /// Error message when the write failed (including injected crashes).
    pub error: Option<String>,
}

/// Generates a random lowercase-hex enforcement epoch identifier (§10.3):
/// 256 bits drawn from the OS CSPRNG (`getrandom(2)` via the direct `libc`
/// dependency, no new crate), formatted as 64 hex chars. §11.1 binds
/// snapshot evidence to this identifier, so it must not be predictable
/// (review r1 P2-2: the previous `RandomState`/SipHash construction hashed
/// predictable inputs with a per-process key).
pub fn generate_enforcement_epoch() -> String {
    let mut bytes = [0u8; 32];
    fill_random_bytes(&mut bytes).expect("OS CSPRNG (getrandom) unavailable");
    let mut out = String::with_capacity(64);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// Fills `buf` with bytes from the OS CSPRNG (`getrandom(2)` on Linux,
/// `getentropy(3)` elsewhere on Unix). Loops over short reads and `EINTR`.
#[cfg(unix)]
fn fill_random_bytes(buf: &mut [u8]) -> std::io::Result<()> {
    let mut filled = 0;
    while filled < buf.len() {
        // SAFETY: `buf` is a valid writable slice of `buf.len()` bytes;
        // `getrandom`/`getentropy` write at most `buf.len() - filled` bytes
        // into `buf[filled..]` and do not retain the pointer.
        let ret = unsafe {
            #[cfg(any(target_os = "linux", target_os = "android"))]
            {
                libc::getrandom(buf[filled..].as_mut_ptr().cast(), buf.len() - filled, 0)
            }
            #[cfg(not(any(target_os = "linux", target_os = "android")))]
            {
                libc::getentropy(buf[filled..].as_mut_ptr().cast(), buf.len() - filled)
            }
        };
        if ret < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        filled += ret as usize;
    }
    Ok(())
}

#[cfg(not(unix))]
fn fill_random_bytes(buf: &mut [u8]) -> std::io::Result<()> {
    // Non-Unix fallback: hash-based fill kept for portability of the test
    // harness only; production targets are Unix.
    let mut out = Vec::with_capacity(buf.len());
    while out.len() < buf.len() {
        let mut hasher = RandomState::new().build_hasher();
        hasher.write_u64(NEXT_PROCESS_GENERATION_SEQ.fetch_add(1, Ordering::Relaxed));
        hasher.write_u64(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos() as u64),
        );
        hasher.write_u32(std::process::id());
        out.extend_from_slice(&hasher.finish().to_le_bytes());
    }
    buf.copy_from_slice(&out[..buf.len()]);
    Ok(())
}

/// Durably writes `<data_dir>/root-range/peer-tls-enforced.json` (§10.3
/// step 5): temp file, `sync_all` of the file, atomic no-overwrite install,
/// `sync_all` of the `root-range` directory, of `data_dir` unconditionally
/// and of `data_dir.parent()` unconditionally as well, whenever the parent
/// exists and is non-empty (review r2 P1-1: the parent sync is not gated on
/// `data_dir` having been created by this call — a previous attempt may have
/// crashed after creating `data_dir` and before syncing its parent). The
/// install is the irreversible point.
///
/// `crash_point` injects a simulated crash between two steps; on injection
/// the function returns a [`LatchWriteOutcome`] describing the exact disk
/// image left behind (entry present or absent, durable or not) so the
/// crash-boundary harness can prove restart classification for both images.
/// The temp file is left in place on pre-rename crashes, exactly as a real
/// power loss would; stale temp files are removed by
/// [`cleanup_stale_peer_temp_files`] only after classification succeeded.
///
/// `dir_sync_failure` injects a failing directory sync (review r1 P1-2) so
/// the harness can prove the "if durability cannot be established" path
/// (§10.3) keeps a fresh/immediate node unbound.
pub fn write_peer_enforced_latch_durable(
    data_dir: &Path,
    latch: &PeerEnforcedLatchFile,
    crash_point: LatchWriteCrashPoint,
    dir_sync_failure: DirSyncFailure,
) -> Result<PathBuf, LatchWriteOutcome> {
    let fail = |crashed_at: LatchWriteCrashPoint,
                entry_present: bool,
                durable: bool,
                error: String|
     -> Result<PathBuf, LatchWriteOutcome> {
        Err(LatchWriteOutcome {
            entry_present,
            durable,
            crashed_at: Some(crashed_at),
            error: Some(error),
        })
    };
    if let Err(err) = validate_latch_record(latch) {
        return fail(
            LatchWriteCrashPoint::None,
            false,
            false,
            format!("refusing to persist invalid {PEER_ENFORCED_FILENAME}: {err}"),
        );
    }
    let root_range = data_dir.join(ROOT_RANGE_SUBDIR);
    let created_root_range = !root_range.exists();
    if created_root_range && let Err(err) = std::fs::create_dir_all(&root_range) {
        return fail(
            LatchWriteCrashPoint::None,
            false,
            false,
            format!("create {}: {err}", root_range.display()),
        );
    }
    if created_root_range {
        record_durability_step(DurabilityStep::CreatedRootRange);
    }
    if created_root_range && crash_point == LatchWriteCrashPoint::AfterDirCreate {
        // Directory-creation boundary (review r1 P1-2): the `root-range`
        // entry exists in `data_dir` but neither `data_dir` nor its parent
        // was synced, so a power loss here can lose the directory itself.
        return fail(
            crash_point,
            false,
            false,
            "injected crash after create_dir_all, before any directory sync".to_owned(),
        );
    }
    let latch_path = root_range.join(PEER_ENFORCED_FILENAME);
    if std::fs::symlink_metadata(&latch_path).is_ok() {
        return fail(
            LatchWriteCrashPoint::None,
            true,
            false,
            format!(
                "refusing to overwrite existing {PEER_ENFORCED_FILENAME} at {}; fleet rewrites are serialized with the latch (lot 11g)",
                latch_path.display()
            ),
        );
    }
    let payload = match serde_json::to_vec_pretty(latch) {
        Ok(payload) => payload,
        Err(err) => {
            return fail(
                LatchWriteCrashPoint::None,
                false,
                false,
                format!("serialize {PEER_ENFORCED_FILENAME}: {err}"),
            );
        }
    };
    // Refuse oversized payloads before writing anything (review r2 P1-A): a
    // latch this writer would durably install must be readable back by
    // `inspect_startup_dir` / `read_and_validate_latch_file` under
    // `MAX_PEER_ENFORCED_FILE_LEN`, so the write cap matches the read cap.
    if payload.len() > MAX_PEER_ENFORCED_FILE_LEN {
        return fail(
            LatchWriteCrashPoint::None,
            false,
            false,
            format!(
                "refusing to persist {PEER_ENFORCED_FILENAME}: serialized payload is {} bytes, over the {MAX_PEER_ENFORCED_FILE_LEN}-byte limit; the membership record is too large to latch durably",
                payload.len()
            ),
        );
    }
    let tmp_path = root_range.join("peer-tls-enforced.json.tmp");
    let _ = std::fs::remove_file(&tmp_path);

    let mut file = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)
    {
        Ok(file) => file,
        Err(err) => {
            return fail(
                LatchWriteCrashPoint::None,
                false,
                false,
                format!("create temp {}: {err}", tmp_path.display()),
            );
        }
    };
    if crash_point == LatchWriteCrashPoint::AfterTempCreate {
        drop(file);
        return fail(
            crash_point,
            false,
            false,
            "injected crash after temp create, before temp write".to_owned(),
        );
    }
    if let Err(err) = std::io::Write::write_all(&mut file, &payload) {
        drop(file);
        let _ = std::fs::remove_file(&tmp_path);
        return fail(
            LatchWriteCrashPoint::None,
            false,
            false,
            format!("write temp {}: {err}", tmp_path.display()),
        );
    }
    if crash_point == LatchWriteCrashPoint::AfterTempWrite {
        drop(file);
        return fail(
            crash_point,
            false,
            false,
            "injected crash after temp write, before file sync".to_owned(),
        );
    }
    if let Err(err) = file.sync_all() {
        drop(file);
        let _ = std::fs::remove_file(&tmp_path);
        return fail(
            LatchWriteCrashPoint::None,
            false,
            false,
            format!("sync temp {}: {err}", tmp_path.display()),
        );
    }
    record_durability_step(DurabilityStep::SyncedTempFile);
    drop(file);
    if crash_point == LatchWriteCrashPoint::AfterTempSync {
        return fail(
            crash_point,
            false,
            false,
            "injected crash after temp file sync, before rename".to_owned(),
        );
    }

    // No-overwrite install, atomic on Unix via hard_link + unlink (review r1
    // P2-1: a symlink_metadata check followed by rename leaves a TOCTOU
    // window where a concurrent writer could overwrite an existing latch).
    #[cfg(unix)]
    {
        if let Err(err) = std::fs::hard_link(&tmp_path, &latch_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return fail(
                LatchWriteCrashPoint::None,
                std::fs::symlink_metadata(&latch_path).is_ok(),
                false,
                format!(
                    "install {PEER_ENFORCED_FILENAME} at {}: {err}",
                    latch_path.display()
                ),
            );
        }
        let _ = std::fs::remove_file(&tmp_path);
    }
    #[cfg(not(unix))]
    {
        if let Err(err) = std::fs::rename(&tmp_path, &latch_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return fail(
                LatchWriteCrashPoint::None,
                false,
                false,
                format!("rename temp into {}: {err}", latch_path.display()),
            );
        }
    }
    record_durability_step(DurabilityStep::InstalledEntry);
    if crash_point == LatchWriteCrashPoint::AfterRename {
        return fail(
            crash_point,
            true,
            false,
            "injected crash after rename, before directory sync".to_owned(),
        );
    }

    if dir_sync_failure == DirSyncFailure::FailRootRangeSync {
        return fail(
            LatchWriteCrashPoint::None,
            true,
            false,
            format!(
                "injected failure syncing directory {}",
                root_range.display()
            ),
        );
    }
    if let Err(err) = sync_dir_logged(&root_range, DurabilityStep::SyncedRootRange) {
        return fail(LatchWriteCrashPoint::None, true, false, err);
    }
    // Unconditional: a previous attempt may have crashed after
    // `create_dir_all(&root_range)` and before this sync, leaving the
    // `root-range` entry unsynced inside `data_dir` (review r1 P1-1).
    if dir_sync_failure == DirSyncFailure::FailDataDirSync {
        return fail(
            LatchWriteCrashPoint::None,
            true,
            false,
            format!("injected failure syncing directory {}", data_dir.display()),
        );
    }
    if let Err(err) = sync_dir_logged(data_dir, DurabilityStep::SyncedDataDir) {
        return fail(LatchWriteCrashPoint::None, true, false, err);
    }
    // Unconditional (review r2 P1-1): a previous attempt may have crashed
    // after `create_dir_all(&root_range)` created `data_dir` and before
    // syncing `data_dir.parent()`, leaving the `data_dir` entry unsynced
    // inside its parent; on restart `data_dir.exists()` is true, so a sync
    // gated on creation would never run. Skipped only when the parent does
    // not exist or is empty (single-component relative `data_dir`, where
    // `Path::parent()` returns `Some("")` and `File::open` would fail).
    if dir_sync_failure == DirSyncFailure::FailParentSync {
        return fail(
            LatchWriteCrashPoint::None,
            true,
            false,
            "injected failure syncing the parent of data_dir".to_owned(),
        );
    }
    if let Some(parent) = data_dir_parent_to_sync(data_dir)
        && let Err(err) = sync_dir_logged(parent, DurabilityStep::SyncedParentDir)
    {
        return fail(LatchWriteCrashPoint::None, true, false, err);
    }
    if crash_point == LatchWriteCrashPoint::AfterDirSync {
        return fail(
            crash_point,
            true,
            true,
            "injected crash after directory sync, before publish".to_owned(),
        );
    }
    Ok(latch_path)
}

/// Re-establishes the durability of a visible latch whose directory sync did
/// not complete before a crash (§10.3 "Durability": "a visible valid latch is
/// honored, and its durability is re-established (directory sync) before the
/// node binds or publishes"). Performs no content mutation: only directory
/// fsyncs of `root-range`, `data_dir` and `data_dir.parent()` (the parent
/// sync is unconditional whenever the parent exists and is non-empty —
/// review r2 P1-1 — so the `data_dir` entry inside its parent is durable
/// even when a previous attempt crashed after creating `data_dir` and before
/// syncing the parent). Returns the latch record on success.
pub fn reestablish_latch_durability(
    data_dir: &Path,
    expected_cluster: &str,
    expected_node_id: u64,
) -> Result<PeerEnforcedLatchFile, String> {
    let latch = read_and_validate_latch_file(data_dir, expected_cluster, expected_node_id)?;
    let root_range = data_dir.join(ROOT_RANGE_SUBDIR);
    sync_dir_logged(&root_range, DurabilityStep::SyncedRootRange)?;
    sync_dir_logged(data_dir, DurabilityStep::SyncedDataDir)?;
    if let Some(parent) = data_dir_parent_to_sync(data_dir) {
        sync_dir_logged(parent, DurabilityStep::SyncedParentDir)?;
    }
    Ok(latch)
}

/// Builds a canonical §10.4 [`PeerMembershipRecord`] with sorted voter sets,
/// sorted learners, and addresses sorted by `node_id`.
pub fn canonical_membership_record(
    log_id: String,
    mut voter_sets: Vec<Vec<u64>>,
    mut learners: Vec<u64>,
    mut addresses: Vec<PeerMemberAddress>,
) -> PeerMembershipRecord {
    for set in &mut voter_sets {
        set.sort_unstable();
        set.dedup();
    }
    voter_sets.sort_unstable();
    learners.sort_unstable();
    learners.dedup();
    addresses.sort_unstable_by_key(|a| a.node_id);
    PeerMembershipRecord {
        log_id,
        voter_sets,
        learners,
        addresses,
    }
}

/// True iff `membership` has at least one non-empty voter set and no empty voter set.
pub fn membership_is_non_empty(membership: &PeerMembershipRecord) -> bool {
    !membership.voter_sets.is_empty() && membership.voter_sets.iter().all(|s| !s.is_empty())
}

/// True iff `node_id` appears in any voter set or in `learners`.
pub fn membership_contains_node(membership: &PeerMembershipRecord, node_id: u64) -> bool {
    membership.voter_sets.iter().any(|s| s.contains(&node_id))
        || membership.learners.contains(&node_id)
}

/// Atomically rewrites `<data_dir>/root-range/peer-tls-enforced.json` for a
/// serialized §10.4 fleet state transition while preserving `enforcement_epoch`,
/// `enforced_at_unix_ms`, `cluster`, and `node_id`.
///
/// Validates all §10.4 whole-record invariants via [`validate_latch_record`] and
/// enforces `MAX_PEER_ENFORCED_FILE_LEN` before writing.
pub fn rewrite_peer_enforced_latch_durable(
    data_dir: &Path,
    latch: &PeerEnforcedLatchFile,
    expected_epoch: &str,
    dir_sync_failure: DirSyncFailure,
) -> Result<PathBuf, String> {
    validate_latch_record(latch)?;
    let existing = read_and_validate_latch_file(data_dir, &latch.cluster, latch.node_id)?;
    if existing.enforcement_epoch != expected_epoch || latch.enforcement_epoch != expected_epoch {
        return Err(format!(
            "refusing fleet rewrite of {PEER_ENFORCED_FILENAME}: enforcement_epoch mismatch (existing={:?}, expected={expected_epoch:?}, new={:?})",
            existing.enforcement_epoch, latch.enforcement_epoch
        ));
    }
    if existing.enforced_at_unix_ms != latch.enforced_at_unix_ms {
        return Err(format!(
            "refusing fleet rewrite of {PEER_ENFORCED_FILENAME}: enforced_at_unix_ms must stay unchanged"
        ));
    }
    let payload = serde_json::to_vec_pretty(latch)
        .map_err(|err| format!("serialize {PEER_ENFORCED_FILENAME}: {err}"))?;
    if payload.len() > MAX_PEER_ENFORCED_FILE_LEN {
        return Err(format!(
            "refusing to persist {PEER_ENFORCED_FILENAME}: serialized payload is {} bytes, over the {MAX_PEER_ENFORCED_FILE_LEN}-byte limit",
            payload.len()
        ));
    }
    let root_range = data_dir.join(ROOT_RANGE_SUBDIR);
    let latch_path = root_range.join(PEER_ENFORCED_FILENAME);
    let tmp_path = root_range.join("peer-tls-enforced.json.tmp");
    let _ = std::fs::remove_file(&tmp_path);

    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)
        .map_err(|err| format!("create temp {}: {err}", tmp_path.display()))?;
    if let Err(err) = std::io::Write::write_all(&mut file, &payload) {
        drop(file);
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!("write temp {}: {err}", tmp_path.display()));
    }
    if let Err(err) = file.sync_all() {
        drop(file);
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!("sync temp {}: {err}", tmp_path.display()));
    }
    record_durability_step(DurabilityStep::SyncedTempFile);
    drop(file);
    std::fs::rename(&tmp_path, &latch_path).map_err(|err| {
        let _ = std::fs::remove_file(&tmp_path);
        format!("rename temp into {}: {err}", latch_path.display())
    })?;
    record_durability_step(DurabilityStep::InstalledEntry);

    if dir_sync_failure == DirSyncFailure::FailRootRangeSync {
        return Err(format!(
            "injected failure syncing directory {}",
            root_range.display()
        ));
    }
    sync_dir_logged(&root_range, DurabilityStep::SyncedRootRange)?;
    if dir_sync_failure == DirSyncFailure::FailDataDirSync {
        return Err(format!(
            "injected failure syncing directory {}",
            data_dir.display()
        ));
    }
    sync_dir_logged(data_dir, DurabilityStep::SyncedDataDir)?;
    if dir_sync_failure == DirSyncFailure::FailParentSync {
        return Err("injected failure syncing the parent of data_dir".to_owned());
    }
    if let Some(parent) = data_dir_parent_to_sync(data_dir) {
        sync_dir_logged(parent, DurabilityStep::SyncedParentDir)?;
    }
    Ok(latch_path)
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
    fn vote_exchange_budget_respects_election_timeout() {
        let entry = Instant::now();
        for (soft_us, election_ms, expected_ms) in [
            (37_500, 150, 145),
            (112_500, 150, 145),
            (147_000, 150, 147),
            (200_000, 150, 149),
            (37_500, 100, 95),
        ] {
            let election_timeout = Duration::from_millis(election_ms);
            let budget = PeerExchangeBudget::for_vote(
                entry,
                Duration::from_micros(soft_us),
                election_timeout,
            );
            let expected = Duration::from_millis(expected_ms);
            assert_eq!(budget.deadline(), entry + expected);
            assert_eq!(budget.stall_limit(), expected);
            assert!(budget.deadline() < entry + election_timeout);
        }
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

#[cfg(test)]
pub(crate) mod test_x509 {
    use super::*;
    use rustls_pki_types::pem::PemObject;

    fn der_len(len: usize) -> Vec<u8> {
        if len < 0x80 {
            vec![len as u8]
        } else if len <= 0xff {
            vec![0x81, len as u8]
        } else {
            vec![0x82, (len >> 8) as u8, len as u8]
        }
    }

    fn tlv(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + 4 + body.len());
        out.push(tag);
        out.extend_from_slice(&der_len(body.len()));
        out.extend_from_slice(body);
        out
    }

    fn seq(parts: &[&[u8]]) -> Vec<u8> {
        let mut body = Vec::new();
        for p in parts {
            body.extend_from_slice(p);
        }
        tlv(0x30, &body)
    }

    fn set(parts: &[&[u8]]) -> Vec<u8> {
        let mut body = Vec::new();
        for p in parts {
            body.extend_from_slice(p);
        }
        tlv(0x31, &body)
    }

    fn oid(bytes: &[u8]) -> Vec<u8> {
        tlv(0x06, bytes)
    }

    fn int_u64(val: u64) -> Vec<u8> {
        let be = val.to_be_bytes();
        let first_nz = be.iter().position(|&b| b != 0).unwrap_or(7);
        let mut body = be[first_nz..].to_vec();
        if body[0] & 0x80 != 0 {
            body.insert(0, 0);
        }
        tlv(0x02, &body)
    }

    fn bit_string(unused_bits: u8, bytes: &[u8]) -> Vec<u8> {
        let mut body = Vec::with_capacity(1 + bytes.len());
        body.push(unused_bits);
        body.extend_from_slice(bytes);
        tlv(0x03, &body)
    }

    fn octet_string(bytes: &[u8]) -> Vec<u8> {
        tlv(0x04, bytes)
    }

    fn utf8_string(s: &str) -> Vec<u8> {
        tlv(0x0c, s.as_bytes())
    }

    fn utc_time(unix_secs: i64) -> Vec<u8> {
        let days = unix_secs.div_euclid(86_400);
        let sod = unix_secs.rem_euclid(86_400);
        let hour = sod / 3600;
        let min = (sod % 3600) / 60;
        let sec = sod % 60;
        // Howard Hinnant civil-from-days algorithm.
        let z = days + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z.rem_euclid(146_097);
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let y = yoe + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = if m <= 2 { y + 1 } else { y };
        assert!(
            (2000..=2049).contains(&year),
            "year {year} out of UTCTime test range"
        );
        let s = format!("{:02}{m:02}{d:02}{hour:02}{min:02}{sec:02}Z", year % 100);
        tlv(0x17, s.as_bytes())
    }

    fn cn_name(cn: &str) -> Vec<u8> {
        let oid_cn = oid(&[0x55, 0x04, 0x03]);
        let val = utf8_string(cn);
        let atv = seq(&[&oid_cn, &val]);
        let rdn = set(&[&atv]);
        seq(&[&rdn])
    }

    fn sig_alg_ecdsa_sha256() -> Vec<u8> {
        let o = oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02]);
        seq(&[&o])
    }

    fn ext(ext_oid: &[u8], critical: bool, value: &[u8]) -> Vec<u8> {
        let o = oid(ext_oid);
        let val = octet_string(value);
        if critical {
            let crit = tlv(0x01, &[0xff]);
            seq(&[&o, &crit, &val])
        } else {
            seq(&[&o, &val])
        }
    }

    fn ext_basic_constraints(is_ca: bool) -> Vec<u8> {
        let val = if is_ca {
            let t = tlv(0x01, &[0xff]);
            seq(&[&t])
        } else {
            seq(&[])
        };
        ext(&[0x55, 0x1d, 0x13], true, &val)
    }

    fn ext_key_usage_ca() -> Vec<u8> {
        let ku = bit_string(1, &[0x06]); // keyCertSign | cRLSign
        ext(&[0x55, 0x1d, 0x0f], true, &ku)
    }

    fn ext_key_usage_leaf() -> Vec<u8> {
        let ku = bit_string(7, &[0x80]); // digitalSignature
        ext(&[0x55, 0x1d, 0x0f], true, &ku)
    }

    fn ext_eku_both() -> Vec<u8> {
        let sa = oid(&[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01]);
        let ca = oid(&[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x02]);
        let val = seq(&[&sa, &ca]);
        ext(&[0x55, 0x1d, 0x25], false, &val)
    }

    fn ext_san_uri(uri: &str) -> Vec<u8> {
        let uri_gn = tlv(0x86, uri.as_bytes());
        let val = seq(&[&uri_gn]);
        ext(&[0x55, 0x1d, 0x11], false, &val)
    }

    #[derive(Clone)]
    pub(crate) struct TestKeyPair {
        pub(crate) spki_der: Vec<u8>,
        pub(crate) signing_key: Arc<dyn SigningKey>,
    }

    pub(crate) fn load_fixture_keypair(cert_name: &str, key_name: &str) -> TestKeyPair {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/fixtures/peer_tls/cluster");
        let certs: Vec<CertificateDer<'static>> =
            CertificateDer::pem_file_iter(dir.join(cert_name))
                .expect("cert iter")
                .map(|r| r.expect("cert der"))
                .collect();
        let spki_der = extract_leaf_spki_der(&certs[0]).expect("extract spki");
        let key_der = PrivateKeyDer::from_pem_file(dir.join(key_name)).expect("load key pem");
        let provider = rustls::crypto::ring::default_provider();
        let signing_key = provider
            .key_provider
            .load_private_key(key_der)
            .expect("load signing key");
        TestKeyPair {
            spki_der,
            signing_key,
        }
    }

    fn sign_cert(tbs: &[u8], issuer_key: &TestKeyPair) -> CertificateDer<'static> {
        let signer = issuer_key
            .signing_key
            .choose_scheme(&[SignatureScheme::ECDSA_NISTP256_SHA256])
            .expect("ecdsa p256 signer");
        let sig = signer.sign(tbs).expect("sign tbs");
        let alg = sig_alg_ecdsa_sha256();
        let sig_bs = bit_string(0, &sig);
        CertificateDer::from(seq(&[tbs, &alg, &sig_bs]))
    }

    pub(crate) fn make_ca_cert(
        cn: &str,
        serial: u64,
        not_before: i64,
        not_after: i64,
        key: &TestKeyPair,
    ) -> CertificateDer<'static> {
        let version = tlv(0xa0, &int_u64(2));
        let serial_der = int_u64(serial);
        let alg = sig_alg_ecdsa_sha256();
        let name = cn_name(cn);
        let nb = utc_time(not_before);
        let na = utc_time(not_after);
        let validity = seq(&[&nb, &na]);
        let bc = ext_basic_constraints(true);
        let ku = ext_key_usage_ca();
        let exts_seq = seq(&[&bc, &ku]);
        let exts = tlv(0xa3, &exts_seq);
        let tbs = seq(&[
            &version,
            &serial_der,
            &alg,
            &name,
            &validity,
            &name,
            &key.spki_der,
            &exts,
        ]);
        sign_cert(&tbs, key)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn make_intermediate_cert(
        cn: &str,
        serial: u64,
        not_before: i64,
        not_after: i64,
        subject_key: &TestKeyPair,
        issuer_cn: &str,
        issuer_key: &TestKeyPair,
    ) -> CertificateDer<'static> {
        let version = tlv(0xa0, &int_u64(2));
        let serial_der = int_u64(serial);
        let alg = sig_alg_ecdsa_sha256();
        let issuer = cn_name(issuer_cn);
        let subject = cn_name(cn);
        let nb = utc_time(not_before);
        let na = utc_time(not_after);
        let validity = seq(&[&nb, &na]);
        let bc = ext_basic_constraints(true);
        let ku = ext_key_usage_ca();
        let exts_seq = seq(&[&bc, &ku]);
        let exts = tlv(0xa3, &exts_seq);
        let tbs = seq(&[
            &version,
            &serial_der,
            &alg,
            &issuer,
            &validity,
            &subject,
            &subject_key.spki_der,
            &exts,
        ]);
        sign_cert(&tbs, issuer_key)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn make_leaf_cert(
        cn: &str,
        san_uri: &str,
        serial: u64,
        not_before: i64,
        not_after: i64,
        subject_key: &TestKeyPair,
        issuer_cn: &str,
        issuer_key: &TestKeyPair,
    ) -> CertificateDer<'static> {
        let version = tlv(0xa0, &int_u64(2));
        let serial_der = int_u64(serial);
        let alg = sig_alg_ecdsa_sha256();
        let issuer = cn_name(issuer_cn);
        let subject = cn_name(cn);
        let nb = utc_time(not_before);
        let na = utc_time(not_after);
        let validity = seq(&[&nb, &na]);
        let bc = ext_basic_constraints(false);
        let ku = ext_key_usage_leaf();
        let eku = ext_eku_both();
        let san = ext_san_uri(san_uri);
        let exts_seq = seq(&[&bc, &ku, &eku, &san]);
        let exts = tlv(0xa3, &exts_seq);
        let tbs = seq(&[
            &version,
            &serial_der,
            &alg,
            &issuer,
            &validity,
            &subject,
            &subject_key.spki_der,
            &exts,
        ]);
        sign_cert(&tbs, issuer_key)
    }

    #[derive(Debug)]
    pub(crate) struct AdjustableTimeProvider {
        secs: AtomicU64,
    }

    impl AdjustableTimeProvider {
        pub(crate) fn new(unix_secs: i64) -> Arc<Self> {
            Arc::new(Self {
                secs: AtomicU64::new(u64::try_from(unix_secs).expect("positive unix secs")),
            })
        }

        pub(crate) fn set_secs(&self, unix_secs: i64) {
            self.secs.store(
                u64::try_from(unix_secs).expect("positive unix secs"),
                Ordering::Release,
            );
        }

        pub(crate) fn now_unix_time(&self) -> UnixTime {
            UnixTime::since_unix_epoch(Duration::from_secs(self.secs.load(Ordering::Acquire)))
        }
    }

    impl TimeProvider for AdjustableTimeProvider {
        fn current_time(&self) -> Option<UnixTime> {
            Some(self.now_unix_time())
        }
    }
}

#[cfg(test)]
mod peer_tls_11e_tests {
    use super::test_x509::{
        AdjustableTimeProvider, load_fixture_keypair, make_ca_cert, make_leaf_cert,
    };
    use super::*;

    const T0: i64 = 1_769_904_000; // 2026-02-01T00:00:00Z
    const DAY: i64 = 86_400;

    fn ca_a() -> (test_x509::TestKeyPair, CertificateDer<'static>) {
        let kp = load_fixture_keypair("node-99.pem", "node-99-key.pem");
        let cert = make_ca_cert("ca-a", 1, T0 - DAY, T0 + 180 * DAY, &kp);
        (kp, cert)
    }

    fn ca_b_future(not_before: i64) -> (test_x509::TestKeyPair, CertificateDer<'static>) {
        let kp = load_fixture_keypair("other-ca-node-0.pem", "other-ca-node-0-key.pem");
        let cert = make_ca_cert("ca-b", 2, not_before, not_before + 180 * DAY, &kp);
        (kp, cert)
    }

    #[test]
    fn same_key_renewal_bumps_generation_and_unchanged_reload_does_not() {
        let clock = AdjustableTimeProvider::new(T0);
        let (ca_kp, ca_cert) = ca_a();
        let node0_kp = load_fixture_keypair("node-0.pem", "node-0-key.pem");
        let leaf_v1 = make_leaf_cert(
            "node-0",
            "opendb://prod/node/0",
            1,
            T0 - DAY,
            T0 + 30 * DAY,
            &node0_kp,
            "ca-a",
            &ca_kp,
        );
        let leaf_v2 = make_leaf_cert(
            "node-0",
            "opendb://prod/node/0",
            2,
            T0 - DAY,
            T0 + 60 * DAY,
            &node0_kp,
            "ca-a",
            &ca_kp,
        );

        let mat1 = RawLocalMaterial::validate_with_signing_key(
            vec![leaf_v1],
            Arc::clone(&node0_kp.signing_key),
            vec![ca_cert.clone()],
            "prod",
            0,
            None,
            clock.now_unix_time(),
        )
        .expect("mat1 valid");
        let fp1 = mat1.leaf_fingerprint_sha256.clone();
        let rt = PeerTlsRuntime::permissive_with_raw_material_and_time_provider(
            0,
            "prod",
            None,
            mat1.clone(),
            Arc::clone(&clock) as Arc<dyn TimeProvider>,
            clock.now_unix_time(),
        )
        .expect("runtime");
        assert_eq!(rt.material_generation(), 1);

        // Reload identical content: generation does NOT bump.
        let seq1 = rt.allocate_reload_attempt_seq();
        assert_eq!(
            rt.reload_material(mat1, seq1, clock.now_unix_time()),
            Ok(false)
        );
        assert_eq!(rt.material_generation(), 1);

        // Same-key renewal (new serial / validity / DER): generation bumps!
        let mat2 = RawLocalMaterial::validate_with_signing_key(
            vec![leaf_v2],
            Arc::clone(&node0_kp.signing_key),
            vec![ca_cert],
            "prod",
            0,
            None,
            clock.now_unix_time(),
        )
        .expect("mat2 valid");
        let fp2 = mat2.leaf_fingerprint_sha256.clone();
        assert_ne!(fp1, fp2);
        let seq2 = rt.allocate_reload_attempt_seq();
        assert_eq!(
            rt.reload_material(mat2, seq2, clock.now_unix_time()),
            Ok(true)
        );
        assert_eq!(rt.material_generation(), 2);

        // Stale attempt_seq is discarded cleanly.
        let leaf_v3 = make_leaf_cert(
            "node-0",
            "opendb://prod/node/0",
            3,
            T0 - DAY,
            T0 + 70 * DAY,
            &node0_kp,
            "ca-a",
            &ca_kp,
        );
        let mat3 = RawLocalMaterial::validate_with_signing_key(
            vec![leaf_v3],
            Arc::clone(&node0_kp.signing_key),
            vec![ca_a().1],
            "prod",
            0,
            None,
            clock.now_unix_time(),
        )
        .expect("mat3 valid");
        assert_eq!(
            rt.reload_material(mat3, seq1, clock.now_unix_time()),
            Ok(false)
        );
        assert_eq!(rt.material_generation(), 2);
    }

    #[test]
    fn time_tick_crosses_expiry_activates_future_anchor_and_recovers_while_isolated() {
        let clock = AdjustableTimeProvider::new(T0);
        let (ca_a_kp, ca_a_cert) = ca_a();
        let future_nb = T0 + 10 * DAY;
        let (_ca_b_kp, ca_b_cert) = ca_b_future(future_nb);
        let node0_kp = load_fixture_keypair("node-0.pem", "node-0-key.pem");
        let short_leaf = make_leaf_cert(
            "node-0",
            "opendb://prod/node/0",
            10,
            T0 - DAY,
            T0 + 20 * DAY,
            &node0_kp,
            "ca-a",
            &ca_a_kp,
        );

        let mat = RawLocalMaterial::validate_with_signing_key(
            vec![short_leaf],
            Arc::clone(&node0_kp.signing_key),
            vec![ca_a_cert.clone(), ca_b_cert],
            "prod",
            0,
            None,
            clock.now_unix_time(),
        )
        .expect("bundle with valid CA A and future CA B accepted");
        let rt = PeerTlsRuntime::permissive_with_raw_material_and_time_provider(
            0,
            "prod",
            None,
            mat,
            Arc::clone(&clock) as Arc<dyn TimeProvider>,
            clock.now_unix_time(),
        )
        .expect("runtime");

        let st0 = rt.build_status(PeerAdmissionSnapshot::default(), &[], None, Instant::now());
        assert_eq!(st0.certificate.as_ref().unwrap().state, "ok");
        assert_eq!(st0.trust_anchors.len(), 2);
        assert!(st0.trust_anchors[0].in_use);
        assert_eq!(st0.trust_anchors[0].state, "ok");
        assert!(!st0.trust_anchors[1].in_use);
        assert_eq!(st0.trust_anchors[1].state, "not-yet-valid");

        // Advance past CA B's notBefore: future anchor activates with no file reload!
        clock.set_secs(future_nb + 60);
        let out1 = rt.tick_time(clock.now_unix_time());
        assert!(out1.usable);
        assert!(out1.active_anchors_changed);
        let st1 = rt.build_status(PeerAdmissionSnapshot::default(), &[], None, Instant::now());
        assert!(st1.trust_anchors[1].in_use);
        assert_eq!(st1.trust_anchors[1].state, "ok");

        // Advance into the final fifth of the leaf's lifetime: state becomes `expiring`.
        clock.set_secs(T0 + 17 * DAY);
        let out2 = rt.tick_time(clock.now_unix_time());
        assert!(out2.usable);
        let st2 = rt.build_status(PeerAdmissionSnapshot::default(), &[], None, Instant::now());
        assert_eq!(st2.certificate.as_ref().unwrap().state, "expiring");

        // Advance past leaf expiry: config is withdrawn (node keeps running, never exits).
        clock.set_secs(T0 + 21 * DAY);
        let out3 = rt.tick_time(clock.now_unix_time());
        assert!(!out3.usable);
        assert_eq!(
            rt.check_local_material_usable(clock.now_unix_time()),
            Err(PeerTlsError::LeafExpired)
        );
        let st3 = rt.build_status(PeerAdmissionSnapshot::default(), &[], None, Instant::now());
        assert_eq!(st3.certificate.as_ref().unwrap().state, "expired");

        // Failed reload while expired keeps trustCutoffBoundSecs null and does not panic.
        let fail_seq = rt.allocate_reload_attempt_seq();
        rt.record_reload_failure("key-mismatch", fail_seq, clock.now_unix_time());
        assert_eq!(rt.trust_cutoff_bound_secs(), None);

        // Recovery while isolated: load a fresh valid leaf and verify node becomes usable again!
        let fresh_leaf = make_leaf_cert(
            "node-0",
            "opendb://prod/node/0",
            11,
            T0 + 20 * DAY,
            T0 + 80 * DAY,
            &node0_kp,
            "ca-a",
            &ca_a_kp,
        );
        let fresh_mat = RawLocalMaterial::validate_with_signing_key(
            vec![fresh_leaf],
            Arc::clone(&node0_kp.signing_key),
            vec![ca_a_cert],
            "prod",
            0,
            None,
            clock.now_unix_time(),
        )
        .expect("fresh material");
        let rec_seq = rt.allocate_reload_attempt_seq();
        assert_eq!(
            rt.reload_material(fresh_mat, rec_seq, clock.now_unix_time()),
            Ok(true)
        );
        assert!(
            rt.check_local_material_usable(clock.now_unix_time())
                .is_ok()
        );
        assert!(rt.trust_cutoff_bound_secs().is_some());
    }

    #[test]
    fn cutoff_bound_is_null_when_polling_disabled_or_reload_failed() {
        let clock = AdjustableTimeProvider::new(T0);
        let (ca_kp, ca_cert) = ca_a();
        let kp = load_fixture_keypair("node-0.pem", "node-0-key.pem");
        let leaf = make_leaf_cert(
            "node-0",
            "opendb://prod/node/0",
            1,
            T0 - DAY,
            T0 + 30 * DAY,
            &kp,
            "ca-a",
            &ca_kp,
        );
        let mat = RawLocalMaterial::validate_with_signing_key(
            vec![leaf],
            Arc::clone(&kp.signing_key),
            vec![ca_cert],
            "prod",
            0,
            None,
            clock.now_unix_time(),
        )
        .unwrap();
        let rt = PeerTlsRuntime::permissive_with_raw_material_and_time_provider(
            0,
            "prod",
            None,
            mat,
            Arc::clone(&clock) as Arc<dyn TimeProvider>,
            clock.now_unix_time(),
        )
        .unwrap();

        rt.configure_reload_and_cutoff(30, Duration::from_secs(5), Duration::from_secs(12));
        assert_eq!(rt.trust_cutoff_bound_secs(), Some(47));

        // Polling disabled -> unknown (null).
        rt.configure_reload_and_cutoff(0, Duration::from_secs(5), Duration::from_secs(12));
        assert_eq!(rt.trust_cutoff_bound_secs(), None);

        // Re-enable polling -> known; reload failure -> unknown (null).
        rt.configure_reload_and_cutoff(15, Duration::from_secs(5), Duration::from_secs(12));
        assert_eq!(rt.trust_cutoff_bound_secs(), Some(32));
        let seq = rt.allocate_reload_attempt_seq();
        rt.record_reload_failure("file-read-error", seq, clock.now_unix_time());
        assert_eq!(rt.trust_cutoff_bound_secs(), None);
    }

    #[test]
    fn authorize_stream_admission_rejects_superseded_gen_and_expired_stream_with_no_grace() {
        let clock = AdjustableTimeProvider::new(T0);
        let (ca_kp, ca_cert) = ca_a();
        let kp = load_fixture_keypair("node-0.pem", "node-0-key.pem");
        let leaf = make_leaf_cert(
            "node-0",
            "opendb://prod/node/0",
            1,
            T0 - DAY,
            T0 + 30 * DAY,
            &kp,
            "ca-a",
            &ca_kp,
        );
        let mat = RawLocalMaterial::validate_with_signing_key(
            vec![leaf],
            Arc::clone(&kp.signing_key),
            vec![ca_cert],
            "prod",
            0,
            None,
            clock.now_unix_time(),
        )
        .unwrap();
        let rt = PeerTlsRuntime::permissive_with_raw_material_and_time_provider(
            0,
            "prod",
            None,
            mat,
            Arc::clone(&clock) as Arc<dyn TimeProvider>,
            clock.now_unix_time(),
        )
        .unwrap();

        let stream_auth = StreamAuth::Tls(TlsStreamAuth {
            peer: PeerIdentity {
                cluster: "prod".to_owned(),
                node_id: 1,
            },
            channel: PeerChannel::Peer,
            material_generation: 1,
            earliest_not_after_unix_secs: T0 + 100,
        });
        assert!(rt.authorize_stream_admission(&stream_auth).is_ok());

        // Exact cutoff T0 + 100: refused with NO grace allowance (§12.1).
        clock.set_secs(T0 + 100);
        assert_eq!(
            rt.authorize_stream_admission(&stream_auth),
            Err(PeerTlsError::LeafExpired)
        );

        // Superseded generation refused even when clock is before expiry.
        clock.set_secs(T0);
        let superseded = StreamAuth::Tls(TlsStreamAuth {
            peer: PeerIdentity {
                cluster: "prod".to_owned(),
                node_id: 1,
            },
            channel: PeerChannel::Peer,
            material_generation: 0,
            earliest_not_after_unix_secs: T0 + 10_000,
        });
        assert_eq!(
            rt.authorize_stream_admission(&superseded),
            Err(PeerTlsError::SupersededGeneration)
        );
    }

    #[test]
    fn peer_hello_evidence_tracks_both_halves_generations_and_discards_late_results() {
        let rt = PeerTlsRuntime::off(0);
        let rt_perm = {
            let clock = AdjustableTimeProvider::new(T0);
            let (ca_kp, ca_cert) = ca_a();
            let kp = load_fixture_keypair("node-0.pem", "node-0-key.pem");
            let leaf = make_leaf_cert(
                "node-0",
                "opendb://prod/node/0",
                1,
                T0 - DAY,
                T0 + 30 * DAY,
                &kp,
                "ca-a",
                &ca_kp,
            );
            let mat = RawLocalMaterial::validate_with_signing_key(
                vec![leaf],
                Arc::clone(&kp.signing_key),
                vec![ca_cert],
                "prod",
                0,
                None,
                clock.now_unix_time(),
            )
            .unwrap();
            PeerTlsRuntime::permissive_with_raw_material_and_time_provider(
                0,
                "prod",
                None,
                mat,
                Arc::clone(&clock) as Arc<dyn TimeProvider>,
                clock.now_unix_time(),
            )
            .unwrap()
        };
        assert_ne!(rt.process_generation(), rt_perm.process_generation());

        let hello_gen1 = PeerHelloPayload {
            hello_version: PEER_HELLO_VERSION,
            cluster: "prod".to_owned(),
            node_id: 1,
            advertised_addr: "127.0.0.1:7001".to_owned(),
            mode: "permissive".to_owned(),
            enforced: false,
            fleet_state: "unconfirmed".to_owned(),
            process_generation: 111,
            material_generation: 1,
            binary_version: "0.1.0".to_owned(),
        };
        let hello_gen2 = PeerHelloPayload {
            process_generation: 222,
            material_generation: 2,
            ..hello_gen1.clone()
        };

        let now = Instant::now();
        let seq_old = rt_perm.begin_peer_hello_request(1);
        let seq_new = rt_perm.begin_peer_hello_request(1);
        assert!(rt_perm.record_peer_hello_inbound(
            1,
            Some("1:0:1"),
            &hello_gen1,
            T0 + 1000,
            1,
            now
        ));
        assert!(rt_perm.record_peer_hello_outbound_success(
            1,
            seq_new,
            Some("1:0:1"),
            &hello_gen2,
            T0 + 2000,
            1,
            now
        ));
        // Late result from seq_old MUST be ignored.
        assert!(!rt_perm.record_peer_hello_outbound_success(
            1,
            seq_old,
            Some("1:0:1"),
            &hello_gen1,
            T0 + 1000,
            1,
            now
        ));
        // Late failure from seq_old MUST also be ignored.
        assert!(!rt_perm.record_peer_hello_outbound_failure(
            1,
            seq_old,
            Some("1:0:1"),
            "unreachable",
            "unreachable",
            1,
            now
        ));

        let status = rt_perm.build_status(
            PeerAdmissionSnapshot::default(),
            &[(0, "voter"), (1, "voter")],
            Some("1:0:1"),
            now,
        );
        assert_eq!(status.peers.len(), 1);
        let p1 = &status.peers[0];
        assert_eq!(p1.node_id, 1);
        assert_eq!(p1.outbound, "tls-ok");
        // Inbound had old process_generation=111 so it was invalidated when outbound saw 222!
        assert_eq!(p1.inbound, "unknown");
        assert_eq!(p1.peer_process_generation, Some(222));
        assert_eq!(p1.peer_mode.as_deref(), Some("permissive"));
        assert_eq!(p1.peer_enforced, Some(false));
        assert_eq!(p1.cert_not_after_unix_ms, Some((T0 + 2000) * 1000));

        // Membership log ID change invalidates both halves.
        let status_after_mc = rt_perm.build_status(
            PeerAdmissionSnapshot::default(),
            &[(0, "voter"), (1, "voter")],
            Some("1:0:2"),
            now,
        );
        assert_eq!(status_after_mc.peers[0].outbound, "unknown");
        assert_eq!(status_after_mc.peers[0].inbound, "unknown");
    }

    #[test]
    fn sha256_hex_matches_known_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}

#[cfg(test)]
mod peer_tls_11g_tests {
    use super::test_x509::{
        AdjustableTimeProvider, load_fixture_keypair, make_ca_cert, make_leaf_cert,
    };
    use super::*;

    const T0: i64 = 1_769_904_000;
    const DAY: i64 = 86_400;

    fn make_raw(
        id: u64,
        cluster: &str,
        cert_file: &str,
        key_file: &str,
        serial: u64,
        clock: &AdjustableTimeProvider,
    ) -> RawLocalMaterial {
        let ca_kp = load_fixture_keypair("node-99.pem", "node-99-key.pem");
        let ca_cert = make_ca_cert("ca-11g", 1, T0 - DAY, T0 + 180 * DAY, &ca_kp);
        let kp = load_fixture_keypair(cert_file, key_file);
        let leaf = make_leaf_cert(
            &format!("node-{id}"),
            &format!("opendb://{cluster}/node/{id}"),
            serial,
            T0 - DAY,
            T0 + 30 * DAY,
            &kp,
            "ca-11g",
            &ca_kp,
        );
        RawLocalMaterial::validate_with_signing_key(
            vec![leaf],
            Arc::clone(&kp.signing_key),
            vec![ca_cert],
            cluster,
            id,
            None,
            clock.now_unix_time(),
        )
        .expect("valid raw material")
    }

    fn make_strict_runtime(
        id: u64,
        data_dir: &Path,
        ack_regression: Option<String>,
        clock: &Arc<AdjustableTimeProvider>,
    ) -> Arc<PeerTlsRuntime> {
        let (cert, key) = match id % 3 {
            0 => ("node-0.pem", "node-0-key.pem"),
            1 => ("node-1.pem", "node-1-key.pem"),
            _ => ("node-2.pem", "node-2-key.pem"),
        };
        let raw = make_raw(id, "prod", cert, key, id + 1, clock);
        PeerTlsRuntime::strict_with_raw_material_and_time_provider(
            id,
            "prod",
            None,
            raw,
            PeerTlsEnforceMode::Confirmed,
            ack_regression,
            Some(data_dir.to_path_buf()),
            Arc::clone(clock) as Arc<dyn TimeProvider>,
            clock.now_unix_time(),
        )
        .expect("strict runtime")
    }

    fn sample_membership(log_id: &str, voters: &[u64], learners: &[u64]) -> PeerMembershipRecord {
        let mut addresses = Vec::new();
        for &id in voters.iter().chain(learners.iter()) {
            addresses.push(PeerMemberAddress {
                node_id: id,
                address: format!("127.0.0.1:{}", 7000 + id),
            });
        }
        canonical_membership_record(
            log_id.to_owned(),
            vec![voters.to_vec()],
            learners.to_vec(),
            addresses,
        )
    }

    fn hello_payload(id: u64, mode: &str, enforced: bool, pg: u64, mg: u64) -> PeerHelloPayload {
        PeerHelloPayload {
            hello_version: PEER_HELLO_VERSION,
            cluster: "prod".to_owned(),
            node_id: id,
            advertised_addr: format!("127.0.0.1:{}", 7000 + id),
            mode: mode.to_owned(),
            enforced,
            fleet_state: if enforced { "confirmed" } else { "unconfirmed" }.to_owned(),
            process_generation: pg,
            material_generation: mg,
            binary_version: "0.1.0".to_owned(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record_both_halves(
        rt: &PeerTlsRuntime,
        peer_id: u64,
        log_id: &str,
        mode: &str,
        enforced: bool,
        pg: u64,
        mg: u64,
        now: Instant,
    ) {
        let local_mg = rt.material_generation();
        let payload = hello_payload(peer_id, mode, enforced, pg, mg);
        let seq = rt.begin_peer_hello_request(peer_id);
        assert!(rt.record_peer_hello_outbound_success(
            peer_id,
            seq,
            Some(log_id),
            &payload,
            T0 + 30 * DAY,
            local_mg,
            now,
        ));
        assert!(rt.record_peer_hello_inbound(
            peer_id,
            Some(log_id),
            &payload,
            T0 + 30 * DAY,
            local_mg,
            now,
        ));
    }

    async fn latch_and_confirm(
        rt: &PeerTlsRuntime,
        membership: &PeerMembershipRecord,
        peers: &[(u64, u64)],
    ) -> String {
        let now = Instant::now();
        rt.observe_membership(Some(membership.clone()), Some(membership.clone()));
        for &(peer_id, pg) in peers {
            record_both_halves(rt, peer_id, &membership.log_id, "strict", true, pg, 1, now);
        }
        let outcome = rt.attempt_cutover(|| Some(membership.clone())).await;
        let CutoverOutcome::Latched { enforcement_epoch } = outcome else {
            panic!("expected Latched, got {outcome:?}");
        };
        assert!(rt.peer_auth_enforced());
        let fleet_out = rt
            .attempt_fleet_confirm(|| (Some(membership.clone()), Some(membership.clone())))
            .await;
        assert_eq!(fleet_out, FleetRewriteOutcome::Confirmed);
        assert!(rt.peer_fleet_enforced());
        enforcement_epoch
    }

    #[tokio::test]
    async fn cutover_blocks_on_mixed_generations_asymmetric_failure_and_unavailable_voter() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1, 2], &[]);
        rt.observe_membership(Some(m.clone()), Some(m.clone()));
        let now = Instant::now();

        // Mixed processGeneration between outbound and inbound for peer 1; peer 2 unavailable.
        let seq1 = rt.begin_peer_hello_request(1);
        assert!(rt.record_peer_hello_outbound_success(
            1,
            seq1,
            Some("1:0:1"),
            &hello_payload(1, "permissive", false, 100, 1),
            T0 + 30 * DAY,
            1,
            now,
        ));
        assert!(rt.record_peer_hello_inbound(
            1,
            Some("1:0:1"),
            &hello_payload(1, "permissive", false, 200, 1),
            T0 + 30 * DAY,
            1,
            now,
        ));
        assert_eq!(
            rt.attempt_cutover(|| Some(m.clone())).await,
            CutoverOutcome::AwaitingPeerEvidence {
                blocked_by: vec![1, 2]
            }
        );

        // Status reports awaiting-peer-confirmation and both missing voters.
        let status = rt.build_status(
            PeerAdmissionSnapshot::default(),
            &[(0, "voter"), (1, "voter"), (2, "voter")],
            Some("1:0:1"),
            now,
        );
        assert_eq!(
            status.enforcement_blocked_reason.as_deref(),
            Some("awaiting-peer-confirmation")
        );
        assert_eq!(status.enforcement_blocked_by, vec![1, 2]);

        // Asymmetric: peer 1 has outbound only, peer 2 has mixed materialGeneration.
        let seq1b = rt.begin_peer_hello_request(1);
        assert!(rt.record_peer_hello_outbound_success(
            1,
            seq1b,
            Some("1:0:1"),
            &hello_payload(1, "permissive", false, 200, 1),
            T0 + 30 * DAY,
            1,
            now,
        ));
        let seq2 = rt.begin_peer_hello_request(2);
        assert!(rt.record_peer_hello_outbound_success(
            2,
            seq2,
            Some("1:0:1"),
            &hello_payload(2, "permissive", false, 300, 1),
            T0 + 30 * DAY,
            1,
            now,
        ));
        assert!(rt.record_peer_hello_inbound(
            2,
            Some("1:0:1"),
            &hello_payload(2, "permissive", false, 300, 2),
            T0 + 30 * DAY,
            1,
            now,
        ));
        assert_eq!(rt.missing_cutover_evidence(&m, now), vec![2]);
        assert!(!rt.peer_auth_enforced());
    }

    #[tokio::test]
    async fn cutover_joint_membership_missing_blocks_and_complete_latches() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let joint = canonical_membership_record(
            "2:0:5".to_owned(),
            vec![vec![0, 1], vec![0, 1, 2]],
            vec![3],
            vec![
                PeerMemberAddress {
                    node_id: 0,
                    address: "127.0.0.1:7000".to_owned(),
                },
                PeerMemberAddress {
                    node_id: 1,
                    address: "127.0.0.1:7001".to_owned(),
                },
                PeerMemberAddress {
                    node_id: 2,
                    address: "127.0.0.1:7002".to_owned(),
                },
                PeerMemberAddress {
                    node_id: 3,
                    address: "127.0.0.1:7003".to_owned(),
                },
            ],
        );
        rt.observe_membership(Some(joint.clone()), Some(joint.clone()));
        let now = Instant::now();
        record_both_halves(&rt, 1, "2:0:5", "permissive", false, 11, 1, now);
        record_both_halves(&rt, 2, "2:0:5", "strict", false, 22, 1, now);
        // Learner 3 missing -> blocks.
        assert_eq!(
            rt.attempt_cutover(|| Some(joint.clone())).await,
            CutoverOutcome::AwaitingPeerEvidence {
                blocked_by: vec![3]
            }
        );
        assert!(!rt.peer_auth_enforced());

        // Complete joint coverage (including learner 3) -> latches!
        record_both_halves(&rt, 3, "2:0:5", "strict", false, 33, 1, now);
        assert!(matches!(
            rt.attempt_cutover(|| Some(joint.clone())).await,
            CutoverOutcome::Latched { .. }
        ));
        assert!(rt.peer_auth_enforced());
        assert!(rt.is_plaintext_closed());
    }

    #[tokio::test]
    async fn cutover_quiescence_timeout_aborts_reopens_and_retries_to_latch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        rt.set_cutover_drain_timeout(Duration::from_millis(20));
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        rt.observe_membership(Some(m.clone()), Some(m.clone()));
        record_both_halves(&rt, 1, "1:0:1", "permissive", false, 10, 1, Instant::now());

        let out_guard = rt
            .try_enter_outbound_plaintext()
            .expect("plaintext initially open");
        assert_eq!(
            rt.attempt_cutover(|| Some(m.clone())).await,
            CutoverOutcome::AbortedDrainTimeout
        );
        assert!(!rt.peer_auth_enforced());
        assert!(!rt.is_plaintext_closed(), "admission must reopen on abort");
        assert!(!rt.peer_fleet_enforced());
        drop(out_guard);

        // Retry with no active plaintext succeeds and latches.
        let in_guard_before = rt
            .try_register_inbound_plaintext()
            .expect("reopened inbound");
        drop(in_guard_before);
        assert!(matches!(
            rt.attempt_cutover(|| Some(m.clone())).await,
            CutoverOutcome::Latched { .. }
        ));
        assert!(rt.peer_auth_enforced());
        assert!(rt.try_register_inbound_plaintext().is_none());
        assert!(rt.try_enter_outbound_plaintext().is_none());
    }

    #[tokio::test]
    async fn cutover_aborts_on_pre_rename_change_and_concurrent_reload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        rt.observe_membership(Some(m.clone()), Some(m.clone()));
        record_both_halves(&rt, 1, "1:0:1", "permissive", false, 10, 1, Instant::now());

        // Case 1: membership changes right before rename.
        let changed = Arc::new(AtomicBool::new(false));
        let changed_hook = Arc::clone(&changed);
        rt.set_pre_rename_revalidate_hook(Some(Arc::new(move || {
            let changed_hook = Arc::clone(&changed_hook);
            Box::pin(async move {
                changed_hook.store(true, Ordering::SeqCst);
            })
        })))
        .await;
        let m2 = sample_membership("1:0:2", &[0, 1], &[]);
        let outcome = rt
            .attempt_cutover(|| {
                if changed.load(Ordering::SeqCst) {
                    Some(m2.clone())
                } else {
                    Some(m.clone())
                }
            })
            .await;
        assert_eq!(outcome, CutoverOutcome::AbortedStateChanged);
        assert!(!rt.peer_auth_enforced());
        assert!(!rt.is_plaintext_closed());
        assert!(
            !dir.path()
                .join(ROOT_RANGE_SUBDIR)
                .join(PEER_ENFORCED_FILENAME)
                .exists()
        );

        // Case 2: concurrent reload bumps material generation before rename.
        let rt_reload = Arc::clone(&rt);
        let clock_reload = Arc::clone(&clock);
        rt.set_pre_rename_revalidate_hook(Some(Arc::new(move || {
            let rt_reload = Arc::clone(&rt_reload);
            let clock_reload = Arc::clone(&clock_reload);
            Box::pin(async move {
                let renewed =
                    make_raw(0, "prod", "node-0.pem", "node-0-key.pem", 99, &clock_reload);
                let seq = rt_reload.allocate_reload_attempt_seq();
                assert!(
                    rt_reload
                        .reload_material(renewed, seq, clock_reload.now_unix_time())
                        .expect("reload ok")
                );
            })
        })))
        .await;
        assert_eq!(
            rt.attempt_cutover(|| Some(m.clone())).await,
            CutoverOutcome::AbortedStateChanged
        );
        assert!(!rt.peer_auth_enforced());
        assert!(!rt.is_plaintext_closed());
    }

    #[tokio::test]
    async fn cutover_post_rename_sync_failure_keeps_plaintext_closed_until_resync() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        rt.observe_membership(Some(m.clone()), Some(m.clone()));
        record_both_halves(&rt, 1, "1:0:1", "permissive", false, 10, 1, Instant::now());

        rt.set_dir_sync_failure(DirSyncFailure::FailRootRangeSync);
        let res = rt.attempt_cutover(|| Some(m.clone())).await;
        assert!(matches!(
            res,
            CutoverOutcome::LatchSyncPendingAfterRename { .. }
        ));
        // Irreversible point passed: plaintext stays closed, enforcement NOT yet published!
        assert!(rt.is_plaintext_closed());
        assert!(!rt.peer_auth_enforced());
        assert!(rt.latch_error().is_some());
        assert!(rt.try_register_inbound_plaintext().is_none());
        assert!(rt.try_enter_outbound_plaintext().is_none());

        // Clear fault and retry -> re-establishes durability without overwriting, publishes!
        rt.set_dir_sync_failure(DirSyncFailure::None);
        assert!(matches!(
            rt.attempt_cutover(|| Some(m.clone())).await,
            CutoverOutcome::Latched { .. }
        ));
        assert!(rt.peer_auth_enforced());
        assert!(rt.latch_error().is_none());
    }

    #[tokio::test]
    async fn cutover_old_probe_completing_late_is_discarded() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let now = Instant::now();
        let old_seq = rt.begin_peer_hello_request(1);
        let newer_seq = rt.begin_peer_hello_request(1);
        assert!(rt.record_peer_hello_outbound_failure(
            1,
            newer_seq,
            Some("1:0:1"),
            "unreachable",
            "unreachable",
            1,
            now,
        ));
        // Old probe completes later -> discarded!
        assert!(!rt.record_peer_hello_outbound_success(
            1,
            old_seq,
            Some("1:0:1"),
            &hello_payload(1, "strict", true, 10, 1),
            T0 + 30 * DAY,
            1,
            now,
        ));
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        assert_eq!(rt.missing_cutover_evidence(&m, now), vec![1]);
    }

    #[tokio::test]
    async fn fleet_withholds_publication_when_changed_during_sync() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        rt.observe_membership(Some(m.clone()), Some(m.clone()));
        record_both_halves(&rt, 1, "1:0:1", "strict", true, 10, 1, Instant::now());
        let CutoverOutcome::Latched { enforcement_epoch } =
            rt.attempt_cutover(|| Some(m.clone())).await
        else {
            panic!("expected Latched");
        };

        let rt_hook = Arc::clone(&rt);
        let m2 = sample_membership("1:0:2", &[0, 1], &[]);
        let m2_hook = m2.clone();
        rt.set_post_fleet_sync_hook(Some(Arc::new(move || {
            let rt_hook = Arc::clone(&rt_hook);
            let m2_hook = m2_hook.clone();
            Box::pin(async move {
                rt_hook.observe_membership(Some(m2_hook.clone()), Some(m2_hook));
            })
        })))
        .await;
        let out = rt
            .attempt_fleet_confirm(|| (Some(m.clone()), Some(m.clone())))
            .await;
        assert_eq!(out, FleetRewriteOutcome::DiscardedStale);
        assert!(!rt.peer_fleet_enforced());
        assert_eq!(rt.fleet_state_snapshot(), PeerFleetState::Unconfirmed {});
        let disk = read_and_validate_latch_file(dir.path(), "prod", 0).expect("latch on disk");
        assert_eq!(disk.fleet, PeerFleetState::Unconfirmed {});
        assert_eq!(disk.enforcement_epoch, enforcement_epoch);
    }

    #[tokio::test]
    async fn fleet_regression_false_silence_restart_ack_and_epoch_stability() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        let epoch = latch_and_confirm(&rt, &m, &[(1, 100)]).await;

        // Fresh enforced=false from a NEW process_generation suspends immediately.
        let seq_false = rt.begin_peer_hello_request(1);
        assert!(rt.record_peer_hello_outbound_success(
            1,
            seq_false,
            Some("1:0:1"),
            &hello_payload(1, "permissive", false, 200, 1),
            T0 + 30 * DAY,
            1,
            Instant::now(),
        ));
        let PeerFleetState::Suspended {
            regression_id, by, ..
        } = rt.fleet_state_snapshot()
        else {
            panic!("expected Suspended");
        };
        assert_eq!(by, 1);
        assert!(!rt.peer_fleet_enforced());

        // Synced suspension (no fleetWriteError).
        assert_eq!(
            rt.flush_pending_fleet_write().await,
            FleetRewriteOutcome::DowngradePersisted
        );
        assert!(rt.fleet_write_error().is_none());

        // Later silence does NOT clear suspension.
        let seq_sil = rt.begin_peer_hello_request(1);
        assert!(rt.record_peer_hello_outbound_failure(
            1,
            seq_sil,
            Some("1:0:1"),
            "unreachable",
            "unreachable",
            1,
            Instant::now(),
        ));
        assert!(matches!(
            rt.fleet_state_snapshot(),
            PeerFleetState::Suspended { .. }
        ));

        // Later enforced=true without ack does NOT clear suspension.
        record_both_halves(&rt, 1, "1:0:1", "strict", true, 300, 1, Instant::now());
        assert_eq!(
            rt.attempt_fleet_confirm(|| (Some(m.clone()), Some(m.clone())))
                .await,
            FleetRewriteOutcome::AwaitingRegressionAck {
                regression_id: regression_id.clone()
            }
        );

        // Restart with WRONG ack stays suspended; epoch preserved.
        let rt_wrong = make_strict_runtime(0, dir.path(), Some("deadbeef".to_owned()), &clock);
        let disk = read_and_validate_latch_file(dir.path(), "prod", 0).expect("latch");
        assert_eq!(disk.enforcement_epoch, epoch);
        rt_wrong.initialize_from_durable_latch(&disk).unwrap();
        rt_wrong.observe_membership(Some(m.clone()), Some(m.clone()));
        record_both_halves(
            &rt_wrong,
            1,
            "1:0:1",
            "strict",
            true,
            300,
            1,
            Instant::now(),
        );
        assert!(matches!(
            rt_wrong
                .attempt_fleet_confirm(|| (Some(m.clone()), Some(m.clone())))
                .await,
            FleetRewriteOutcome::AwaitingRegressionAck { .. }
        ));
        assert!(!rt_wrong.peer_fleet_enforced());

        // Restart with EXACT ack + fresh positive evidence resumes to Confirmed; epoch unchanged!
        let rt_ack = make_strict_runtime(0, dir.path(), Some(regression_id), &clock);
        rt_ack.initialize_from_durable_latch(&disk).unwrap();
        rt_ack.observe_membership(Some(m.clone()), Some(m.clone()));
        record_both_halves(&rt_ack, 1, "1:0:1", "strict", true, 300, 1, Instant::now());
        assert_eq!(
            rt_ack
                .attempt_fleet_confirm(|| (Some(m.clone()), Some(m.clone())))
                .await,
            FleetRewriteOutcome::Confirmed
        );
        assert!(rt_ack.peer_fleet_enforced());
        let disk_after = read_and_validate_latch_file(dir.path(), "prod", 0).expect("latch after");
        assert_eq!(disk_after.enforcement_epoch, epoch);
    }

    #[tokio::test]
    async fn fleet_stale_false_and_true_ordering_and_clean_outage() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        latch_and_confirm(&rt, &m, &[(1, 100)]).await;
        let now = Instant::now();

        // Stale enforced=false for the SAME process_generation (100) after true -> ignored (T-7).
        let seq_stale = rt.begin_peer_hello_request(1);
        assert!(!rt.record_peer_hello_outbound_success(
            1,
            seq_stale,
            Some("1:0:1"),
            &hello_payload(1, "permissive", false, 100, 1),
            T0 + 30 * DAY,
            1,
            now,
        ));
        assert!(rt.peer_fleet_enforced());

        // Stale enforced=false with OLDER request_seq (even new pg) -> ignored.
        let seq_old = rt.begin_peer_hello_request(1);
        let seq_new = rt.begin_peer_hello_request(1);
        assert!(rt.record_peer_hello_outbound_success(
            1,
            seq_new,
            Some("1:0:1"),
            &hello_payload(1, "strict", true, 100, 1),
            T0 + 30 * DAY,
            1,
            now,
        ));
        assert!(!rt.record_peer_hello_outbound_success(
            1,
            seq_old,
            Some("1:0:1"),
            &hello_payload(1, "permissive", false, 999, 1),
            T0 + 30 * DAY,
            1,
            now,
        ));
        assert!(rt.peer_fleet_enforced());

        // Clean outage (unreachable) changes nothing on unchanged confirmed membership.
        let seq_down = rt.begin_peer_hello_request(1);
        assert!(rt.record_peer_hello_outbound_failure(
            1,
            seq_down,
            Some("1:0:1"),
            "unreachable",
            "unreachable",
            1,
            now,
        ));
        assert!(rt.peer_fleet_enforced());
        assert!(matches!(
            rt.fleet_state_snapshot(),
            PeerFleetState::Confirmed { .. }
        ));
    }

    #[tokio::test]
    async fn fleet_continuity_pending_revert_skipped_config_self_removal_and_empty_view() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        let epoch = latch_and_confirm(&rt, &m, &[(1, 10)]).await;

        // Pending removal that later reverts to the SAME log ID stays unconfirmed across restart.
        let pending_removed = sample_membership("1:0:2", &[0], &[]);
        assert!(rt.observe_membership(Some(pending_removed), Some(m.clone())));
        assert!(!rt.peer_fleet_enforced());
        assert_eq!(
            rt.flush_pending_fleet_write().await,
            FleetRewriteOutcome::DowngradePersisted
        );
        // Revert to m (same log_id) -> still unconfirmed!
        rt.observe_membership(Some(m.clone()), Some(m.clone()));
        assert!(!rt.peer_fleet_enforced());
        let disk = read_and_validate_latch_file(dir.path(), "prod", 0).expect("latch");
        assert_eq!(disk.fleet, PeerFleetState::Unconfirmed {});
        assert_eq!(disk.enforcement_epoch, epoch);
        let rt_restart = make_strict_runtime(0, dir.path(), None, &clock);
        rt_restart.initialize_from_durable_latch(&disk).unwrap();
        rt_restart.observe_membership(Some(m.clone()), Some(m.clone()));
        assert!(!rt_restart.peer_fleet_enforced());

        // Re-confirm, then observe a skipped config with the same IDs but changed address.
        record_both_halves(
            &rt_restart,
            1,
            "1:0:1",
            "strict",
            true,
            10,
            1,
            Instant::now(),
        );
        assert_eq!(
            rt_restart
                .attempt_fleet_confirm(|| (Some(m.clone()), Some(m.clone())))
                .await,
            FleetRewriteOutcome::Confirmed
        );
        let mut skipped = m.clone();
        skipped.addresses[1].address = "127.0.0.1:9999".to_owned();
        assert!(rt_restart.observe_membership(Some(skipped.clone()), Some(skipped)));
        assert!(!rt_restart.peer_fleet_enforced());
        assert_eq!(
            rt_restart.flush_pending_fleet_write().await,
            FleetRewriteOutcome::DowngradePersisted
        );

        // Re-confirm under `m` (observe `m` first so `last_membership_record` is updated
        // from the skipped config that shares the same log_id), then observe removal of self.
        rt_restart.observe_membership(Some(m.clone()), Some(m.clone()));
        record_both_halves(
            &rt_restart,
            1,
            "1:0:1",
            "strict",
            true,
            10,
            1,
            Instant::now(),
        );
        assert_eq!(
            rt_restart
                .attempt_fleet_confirm(|| (Some(m.clone()), Some(m.clone())))
                .await,
            FleetRewriteOutcome::Confirmed
        );
        let no_self = sample_membership("1:0:3", &[1], &[]);
        assert!(rt_restart.observe_membership(Some(no_self.clone()), Some(no_self)));
        assert!(!rt_restart.peer_fleet_enforced());

        // Re-confirm under `m` (after self-removal changed last_membership_record).
        rt_restart.observe_membership(Some(m.clone()), Some(m.clone()));
        record_both_halves(
            &rt_restart,
            1,
            "1:0:1",
            "strict",
            true,
            10,
            1,
            Instant::now(),
        );
        assert_eq!(
            rt_restart
                .attempt_fleet_confirm(|| (Some(m.clone()), Some(m.clone())))
                .await,
            FleetRewriteOutcome::Confirmed
        );
        assert!(rt_restart.observe_membership(None, None));
        assert!(!rt_restart.peer_fleet_enforced());
    }

    #[tokio::test]
    async fn fleet_failed_downgrade_write_reports_fleet_write_error_apart_from_synced_suspension() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        latch_and_confirm(&rt, &m, &[(1, 10)]).await;

        rt.set_fleet_dir_sync_failure(DirSyncFailure::FailDataDirSync);
        let seq = rt.begin_peer_hello_request(1);
        assert!(rt.record_peer_hello_outbound_success(
            1,
            seq,
            Some("1:0:1"),
            &hello_payload(1, "permissive", false, 20, 1),
            T0 + 30 * DAY,
            1,
            Instant::now(),
        ));
        assert!(!rt.peer_fleet_enforced());
        assert!(matches!(
            rt.flush_pending_fleet_write().await,
            FleetRewriteOutcome::WriteFailed { .. }
        ));
        assert!(rt.fleet_write_error().is_some());
        let status = rt.build_status(
            PeerAdmissionSnapshot::default(),
            &[(0, "voter"), (1, "voter")],
            Some("1:0:1"),
            Instant::now(),
        );
        assert!(status.fleet_write_error.is_some());
        assert_eq!(status.fleet_state, "suspended");

        // Clearing fault lets the retry sync and clear fleetWriteError.
        rt.set_fleet_dir_sync_failure(DirSyncFailure::None);
        assert_eq!(
            rt.flush_pending_fleet_write().await,
            FleetRewriteOutcome::DowngradePersisted
        );
        assert!(rt.fleet_write_error().is_none());
    }

    #[tokio::test]
    async fn d22_candidate_evidence_isolation_dedup_rate_limit_and_member_refresh() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        rt.observe_membership(Some(m.clone()), Some(m.clone()));
        let now = Instant::now();

        // Both halves of candidate evidence for node 2 (NOT in membership).
        let p = hello_payload(2, "strict", true, 50, 1);
        rt.record_candidate_outbound(2, "127.0.0.1:7002", &p, now);
        assert!(!rt.has_fresh_candidate_evidence(2, "127.0.0.1:7002", now));
        rt.record_candidate_inbound(2, "127.0.0.1:7002", &p, now);
        assert!(rt.has_fresh_candidate_evidence(2, "127.0.0.1:7002", now));
        // Wrong address has NO evidence.
        assert!(!rt.has_fresh_candidate_evidence(2, "127.0.0.1:9999", now));

        // Candidate evidence grants NO cutover or fleet authority!
        let m_with_2 = sample_membership("1:0:2", &[0, 1], &[2]);
        assert_eq!(rt.missing_cutover_evidence(&m_with_2, now), vec![1, 2]);
        assert_eq!(rt.missing_fleet_evidence(&m_with_2, now), vec![1, 2]);
        assert!(!rt.peer_fleet_enforced());

        // Post-admission refresh: even while candidate evidence is fresh, member check is false.
        assert!(rt.has_fresh_outbound_evidence_for_peer(2, "127.0.0.1:7002", false, now));
        assert!(!rt.has_fresh_outbound_evidence_for_peer(2, "127.0.0.1:7002", true, now));

        // Reverse probe dedup and rate limiting per caller.
        assert!(rt.try_begin_reverse_probe(2, now));
        assert!(!rt.try_begin_reverse_probe(2, now), "inflight dedup");
        rt.finish_reverse_probe(2);
        assert!(!rt.try_begin_reverse_probe(2, now), "rate bounded");
        assert!(rt.try_begin_reverse_probe(2, now + REVERSE_PROBE_MIN_INTERVAL));
    }

    #[test]
    fn rewrite_latch_enforces_whole_record_invariants_and_epoch_preservation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let epoch = generate_enforcement_epoch();
        let initial = PeerEnforcedLatchFile {
            enforced: true,
            cluster: "prod".to_owned(),
            node_id: 0,
            enforcement_epoch: epoch.clone(),
            enforced_at_unix_ms: T0 * 1000,
            fleet: PeerFleetState::Unconfirmed {},
        };
        write_peer_enforced_latch_durable(
            dir.path(),
            &initial,
            LatchWriteCrashPoint::None,
            DirSyncFailure::None,
        )
        .expect("write initial");

        // Changing epoch is refused.
        let mut wrong_epoch = initial.clone();
        wrong_epoch.enforcement_epoch = generate_enforcement_epoch();
        assert!(
            rewrite_peer_enforced_latch_durable(
                dir.path(),
                &wrong_epoch,
                &epoch,
                DirSyncFailure::None
            )
            .is_err()
        );

        // Unsorted voter set violates §10.4 canonical order -> refused.
        let mut unsorted = initial.clone();
        unsorted.fleet = PeerFleetState::Confirmed {
            membership: PeerMembershipRecord {
                log_id: "1:0:1".to_owned(),
                voter_sets: vec![vec![2, 0]],
                learners: vec![],
                addresses: vec![
                    PeerMemberAddress {
                        node_id: 0,
                        address: "127.0.0.1:7000".to_owned(),
                    },
                    PeerMemberAddress {
                        node_id: 2,
                        address: "127.0.0.1:7002".to_owned(),
                    },
                ],
            },
        };
        assert!(
            rewrite_peer_enforced_latch_durable(
                dir.path(),
                &unsorted,
                &epoch,
                DirSyncFailure::None
            )
            .is_err()
        );

        // Missing self violates §10.4 contains-self -> refused.
        let mut no_self = initial.clone();
        no_self.fleet = PeerFleetState::Confirmed {
            membership: sample_membership("1:0:1", &[1, 2], &[]),
        };
        assert!(
            rewrite_peer_enforced_latch_durable(dir.path(), &no_self, &epoch, DirSyncFailure::None)
                .is_err()
        );

        // Valid canonical self-containing record succeeds.
        let mut valid = initial;
        valid.fleet = PeerFleetState::Confirmed {
            membership: sample_membership("1:0:1", &[0, 1], &[]),
        };
        rewrite_peer_enforced_latch_durable(dir.path(), &valid, &epoch, DirSyncFailure::None)
            .expect("valid canonical rewrite");
        let read_back = read_and_validate_latch_file(dir.path(), "prod", 0).expect("read back");
        assert_eq!(read_back.enforcement_epoch, epoch);
        assert_eq!(read_back.fleet, valid.fleet);
    }

    #[test]
    fn inbound_stale_reordered_evidence_is_rejected_without_wiping_outbound() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        rt.observe_membership(Some(m.clone()), Some(m.clone()));
        let t1 = Instant::now();
        let t2 = t1 + Duration::from_millis(50);

        // Peer 1 starts at pg=100, mg=1, then restarts to pg=200, mg=2.
        record_both_halves(&rt, 1, "1:0:1", "strict", true, 100, 1, t1);
        let seq_new = rt.begin_peer_hello_request(1);
        assert!(rt.record_peer_hello_outbound_success(
            1,
            seq_new,
            Some("1:0:1"),
            &hello_payload(1, "strict", true, 200, 2),
            T0 + 30 * DAY,
            1,
            t2,
        ));
        assert!(rt.record_peer_hello_inbound(
            1,
            Some("1:0:1"),
            &hello_payload(1, "strict", true, 200, 2),
            T0 + 30 * DAY,
            1,
            t2,
        ));
        assert!(rt.missing_cutover_evidence(&m, t2).is_empty());

        // 1. Delayed inbound from retired pre-restart process_generation=100 is rejected
        //    and MUST NOT wipe the fresh outbound half (pg=200, mg=2).
        assert!(!rt.record_peer_hello_inbound(
            1,
            Some("1:0:1"),
            &hello_payload(1, "permissive", false, 100, 1),
            T0 + 30 * DAY,
            1,
            t2 + Duration::from_millis(10),
        ));
        // 2. Same process_generation=200 with older material_generation=1 is rejected.
        assert!(!rt.record_peer_hello_inbound(
            1,
            Some("1:0:1"),
            &hello_payload(1, "strict", true, 200, 1),
            T0 + 30 * DAY,
            1,
            t2 + Duration::from_millis(10),
        ));
        // 3. Reordered inbound with older observed_at (t1 < t2) is rejected.
        assert!(!rt.record_peer_hello_inbound(
            1,
            Some("1:0:1"),
            &hello_payload(1, "strict", true, 200, 2),
            T0 + 30 * DAY,
            1,
            t1,
        ));
        // 4. Rule T-7: same process_generation=200 with enforced=false after true is rejected.
        assert!(!rt.record_peer_hello_inbound(
            1,
            Some("1:0:1"),
            &hello_payload(1, "permissive", false, 200, 2),
            T0 + 30 * DAY,
            1,
            t2 + Duration::from_millis(10),
        ));
        assert!(rt.missing_cutover_evidence(&m, t2).is_empty());
        assert!(rt.missing_fleet_evidence(&m, t2).is_empty());
    }

    #[test]
    fn evidence_under_unknown_or_mismatched_membership_log_id_is_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        let now = Instant::now();

        // Record both halves BEFORE any membership record is observed (last_membership_record=None).
        record_both_halves(&rt, 1, "1:0:1", "strict", true, 50, 1, now);
        // Transitioning (None, Some(m)) in sync_membership_record must clear prior evidence.
        assert_eq!(rt.missing_cutover_evidence(&m, now), vec![1]);
        assert_eq!(rt.missing_fleet_evidence(&m, now), vec![1]);

        // Record valid evidence under `m`, then tamper the inbound half's membership_log_id
        // directly to prove both evaluators reject mismatched per-half log IDs independently
        // of sync-time clearing.
        rt.observe_membership(Some(m.clone()), Some(m.clone()));
        record_both_halves(&rt, 1, "1:0:1", "strict", true, 50, 1, now);
        assert!(rt.missing_cutover_evidence(&m, now).is_empty());
        assert!(rt.missing_fleet_evidence(&m, now).is_empty());
        {
            let mut ph = rt.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
            ph.peers
                .get_mut(&1)
                .expect("peer 1")
                .inbound
                .membership_log_id = Some("1:0:0".to_owned());
        }
        assert_eq!(rt.missing_cutover_evidence(&m, now), vec![1]);
        assert_eq!(rt.missing_fleet_evidence(&m, now), vec![1]);

        // Restore log ID and tamper local_material_generation on outbound half.
        {
            let mut ph = rt.peer_hello.lock().unwrap_or_else(|e| e.into_inner());
            let rec = ph.peers.get_mut(&1).expect("peer 1");
            rec.inbound.membership_log_id = Some("1:0:1".to_owned());
            rec.outbound.local_material_generation = Some(999);
        }
        assert_eq!(rt.missing_cutover_evidence(&m, now), vec![1]);
        assert_eq!(rt.missing_fleet_evidence(&m, now), vec![1]);
    }

    #[tokio::test]
    async fn fleet_failed_rollback_write_sets_fleet_write_error_and_retries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        rt.observe_membership(Some(m.clone()), Some(m.clone()));
        record_both_halves(&rt, 1, "1:0:1", "strict", true, 10, 1, Instant::now());
        let CutoverOutcome::Latched { enforcement_epoch } =
            rt.attempt_cutover(|| Some(m.clone())).await
        else {
            panic!("expected Latched");
        };

        // Confirm sync succeeds, then post-sync hook changes membership AND injects a sync
        // failure so the rollback rewrite fails; fleetWriteError must be surfaced (§10.4).
        let rt_hook = Arc::clone(&rt);
        let m2 = sample_membership("1:0:2", &[0, 1], &[]);
        rt.set_post_fleet_sync_hook(Some(Arc::new(move || {
            let rt_hook = Arc::clone(&rt_hook);
            let m2_hook = m2.clone();
            Box::pin(async move {
                rt_hook.set_fleet_dir_sync_failure(DirSyncFailure::FailDataDirSync);
                rt_hook.observe_membership(Some(m2_hook.clone()), Some(m2_hook));
            })
        })))
        .await;
        let out = rt
            .attempt_fleet_confirm(|| (Some(m.clone()), Some(m.clone())))
            .await;
        assert_eq!(out, FleetRewriteOutcome::DiscardedStale);
        assert!(!rt.peer_fleet_enforced());
        assert_eq!(rt.fleet_state_snapshot(), PeerFleetState::Unconfirmed {});
        assert!(rt.fleet_write_error().is_some());
        let status = rt.build_status(
            PeerAdmissionSnapshot::default(),
            &[(0, "voter"), (1, "voter")],
            Some("1:0:2"),
            Instant::now(),
        );
        assert!(status.fleet_write_error.is_some());

        // Clearing the fault lets flush_pending_fleet_write persist Unconfirmed and clear error.
        rt.set_fleet_dir_sync_failure(DirSyncFailure::None);
        assert_eq!(
            rt.flush_pending_fleet_write().await,
            FleetRewriteOutcome::DowngradePersisted
        );
        assert!(rt.fleet_write_error().is_none());
        let disk = read_and_validate_latch_file(dir.path(), "prod", 0).expect("latch on disk");
        assert_eq!(disk.fleet, PeerFleetState::Unconfirmed {});
        assert_eq!(disk.enforcement_epoch, enforcement_epoch);
    }

    #[tokio::test]
    async fn flush_pending_fleet_write_clears_stale_dirty_flag_when_confirmed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let clock = AdjustableTimeProvider::new(T0);
        let rt = make_strict_runtime(0, dir.path(), None, &clock);
        let m = sample_membership("1:0:1", &[0, 1], &[]);
        latch_and_confirm(&rt, &m, &[(1, 10)]).await;

        {
            let mut st = rt.strict_state.lock().unwrap_or_else(|e| e.into_inner());
            st.fleet_write_dirty = true;
        }
        assert_eq!(
            rt.flush_pending_fleet_write().await,
            FleetRewriteOutcome::NoChange
        );
        let dirty_after = rt
            .strict_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .fleet_write_dirty;
        assert!(
            !dirty_after,
            "stale fleet_write_dirty flag must be cleared when fleet state is Confirmed"
        );
    }
}
