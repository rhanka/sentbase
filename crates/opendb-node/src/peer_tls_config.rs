//! Node-side peer TLS material loading, key-separation check, OQ-3 mode
//! resolution, startup classification, and `--peer-tls-check` (ODB-RAFT-11c).

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, bail};
use chrono::{DateTime, Utc};
use opendb_consensus::peer_tls::{
    CertExpiryState, PeerTlsMode, PeerTlsRuntime, StartupDecision, StartupDirClass,
    ValidatedLocalMaterial, cleanup_stale_peer_temp_files, evaluate_startup_classification_11c,
    extract_cert_validity_secs, extract_leaf_spki_der, inspect_startup_dir, is_valid_dns1123_label,
    is_valid_dns1123_subdomain, validate_local_material, write_peer_identity_durable,
};
use ring::digest::{SHA256, digest};
use rustls_pki_types::{CertificateDer, UnixTime};

use crate::config::NodeConfig;
use crate::pem_file;

/// Formats SHA-256 hex digest of `bytes`.
fn sha256_hex(bytes: &[u8]) -> String {
    let d = digest(&SHA256, bytes);
    let mut out = String::with_capacity(d.as_ref().len() * 2);
    for byte in d.as_ref() {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// Computes SHA-256 fingerprint over a bundle of DER certificates, length-prefixed
/// so different certificate boundaries cannot collide.
fn bundle_sha256_hex(certs: &[CertificateDer<'_>]) -> String {
    let mut buf = Vec::new();
    for cert in certs {
        let len = u64::try_from(cert.as_ref().len()).unwrap_or(u64::MAX);
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(cert.as_ref());
    }
    sha256_hex(&buf)
}

fn format_unix_secs_rfc3339(secs: i64) -> String {
    DateTime::<Utc>::from_timestamp(secs, 0)
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_else(|| format!("unix:{secs}"))
}

fn unix_time_now() -> UnixTime {
    UnixTime::now()
}

/// Validates that `cert`, `key`, and `ca` are all present and reside in the same
/// parent directory (§6.1, §7).
fn require_same_dir_paths(config: &NodeConfig) -> anyhow::Result<(&Path, &Path, &Path)> {
    let cert = config
        .peer_tls_cert
        .as_deref()
        .context("OPENDB_PEER_TLS_CERT is required when OPENDB_PEER_TLS_MODE is not off")?;
    let key = config
        .peer_tls_key
        .as_deref()
        .context("OPENDB_PEER_TLS_KEY is required when OPENDB_PEER_TLS_MODE is not off")?;
    let ca = config
        .peer_tls_ca
        .as_deref()
        .context("OPENDB_PEER_TLS_CA is required when OPENDB_PEER_TLS_MODE is not off")?;

    let cert_dir = cert.parent().unwrap_or_else(|| Path::new("."));
    let key_dir = key.parent().unwrap_or_else(|| Path::new("."));
    let ca_dir = ca.parent().unwrap_or_else(|| Path::new("."));
    let cert_dir = if cert_dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        cert_dir
    };
    let key_dir = if key_dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        key_dir
    };
    let ca_dir = if ca_dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        ca_dir
    };
    if cert_dir != key_dir || cert_dir != ca_dir {
        bail!(
            "OPENDB_PEER_TLS_CERT, OPENDB_PEER_TLS_KEY and OPENDB_PEER_TLS_CA must reside in the same directory (got {}, {}, {})",
            cert_dir.display(),
            key_dir.display(),
            ca_dir.display()
        );
    }
    Ok((cert, key, ca))
}

/// Certificate entry printed by `--peer-tls-check`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CheckedCertSummary {
    pub(crate) fingerprint_sha256: String,
    pub(crate) not_before_unix_secs: i64,
    pub(crate) not_after_unix_secs: i64,
    pub(crate) state: CertExpiryState,
}

/// Structured output of `opendb-node --peer-tls-check` (§7, §12.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PeerTlsCheckReport {
    pub(crate) mode: PeerTlsMode,
    pub(crate) identity: Option<String>,
    pub(crate) leaf: Option<CheckedCertSummary>,
    pub(crate) intermediates: Vec<CheckedCertSummary>,
    pub(crate) bundle_fingerprint_sha256: Option<String>,
    pub(crate) anchors: Vec<CheckedCertSummary>,
}

impl fmt::Display for PeerTlsCheckReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "mode: {}", self.mode.as_str())?;
        if let Some(identity) = &self.identity {
            writeln!(f, "identity: {identity}")?;
        } else {
            writeln!(f, "identity: none (peer TLS disabled)")?;
            return Ok(());
        }
        if let Some(leaf) = &self.leaf {
            writeln!(f, "leaf_fingerprint_sha256: {}", leaf.fingerprint_sha256)?;
            writeln!(
                f,
                "leaf_not_before: {}",
                format_unix_secs_rfc3339(leaf.not_before_unix_secs)
            )?;
            writeln!(
                f,
                "leaf_not_after: {}",
                format_unix_secs_rfc3339(leaf.not_after_unix_secs)
            )?;
            writeln!(f, "leaf_state: {}", leaf.state.as_str())?;
        }
        if !self.intermediates.is_empty() {
            for (idx, inter) in self.intermediates.iter().enumerate() {
                writeln!(
                    f,
                    "intermediate[{idx}]: fingerprint_sha256={} not_before={} not_after={} state={}",
                    inter.fingerprint_sha256,
                    format_unix_secs_rfc3339(inter.not_before_unix_secs),
                    format_unix_secs_rfc3339(inter.not_after_unix_secs),
                    inter.state.as_str()
                )?;
            }
        }
        if let Some(bundle_fp) = &self.bundle_fingerprint_sha256 {
            writeln!(f, "bundle_fingerprint_sha256: {bundle_fp}")?;
        }
        for (idx, anchor) in self.anchors.iter().enumerate() {
            writeln!(
                f,
                "anchor[{idx}]: fingerprint_sha256={} not_before={} not_after={} state={}",
                anchor.fingerprint_sha256,
                format_unix_secs_rfc3339(anchor.not_before_unix_secs),
                format_unix_secs_rfc3339(anchor.not_after_unix_secs),
                anchor.state.as_str()
            )?;
        }
        Ok(())
    }
}

struct LoadedPeerMaterial {
    validated: ValidatedLocalMaterial,
    cert_chain: Vec<CertificateDer<'static>>,
    anchors: Vec<CertificateDer<'static>>,
}

/// Validates peer TLS configuration, ensures the peer key is distinct from the
/// pgwire key (§6.1), and loads/validates all PEM material at `now`.
fn load_and_validate_material_at(
    config: &NodeConfig,
    now: UnixTime,
) -> anyhow::Result<LoadedPeerMaterial> {
    let cluster = config
        .cluster_name
        .as_deref()
        .context("OPENDB_CLUSTER_NAME is required when OPENDB_PEER_TLS_MODE is not off")?;
    if !is_valid_dns1123_subdomain(cluster) {
        bail!("OPENDB_CLUSTER_NAME {cluster:?} is not a valid lowercase DNS-1123 subdomain");
    }
    if let Some(prefix) = config.peer_tls_node_name_prefix.as_deref()
        && !is_valid_dns1123_label(prefix)
    {
        bail!(
            "OPENDB_PEER_TLS_NODE_NAME_PREFIX {prefix:?} is not a valid lowercase DNS-1123 label"
        );
    }

    let (cert_path, key_path, ca_path) = require_same_dir_paths(config)?;
    let cert_chain = pem_file::read_certificates(cert_path)
        .with_context(|| format!("load peer TLS certificate {}", cert_path.display()))?;
    let private_key = pem_file::read_private_key(key_path)
        .with_context(|| format!("load peer TLS private key {}", key_path.display()))?;
    let anchors = pem_file::read_certificates(ca_path)
        .with_context(|| format!("load peer TLS CA bundle {}", ca_path.display()))?;

    // §6.1: The peer key must not be the pgwire key. Compare leaf SPKIs directly
    // so differences in PEM encoding (PKCS#8 vs SEC1 vs PKCS#1) cannot bypass it.
    if let Some(pgwire_cert_path) = config.pgwire_tls_cert.as_deref() {
        let pgwire_chain = pem_file::read_certificates(pgwire_cert_path).with_context(|| {
            format!(
                "load pgwire TLS certificate {} to enforce peer/pgwire key separation",
                pgwire_cert_path.display()
            )
        })?;
        let peer_spki = extract_leaf_spki_der(&cert_chain[0])
            .context("extract peer leaf public key for separation check")?;
        let pgwire_spki = extract_leaf_spki_der(&pgwire_chain[0])
            .context("extract pgwire leaf public key for separation check")?;
        if peer_spki == pgwire_spki {
            bail!(
                "OPENDB_PEER_TLS_KEY must not be the same key as OPENDB_PGWIRE_TLS_KEY (public keys match)"
            );
        }
    }

    let validated = validate_local_material(
        cert_chain.clone(),
        private_key,
        &anchors,
        cluster,
        config.node_id,
        config.peer_tls_node_name_prefix.as_deref(),
        now,
    )
    .map_err(|err| anyhow::anyhow!("validate peer TLS material: {err}"))?;

    Ok(LoadedPeerMaterial {
        validated,
        cert_chain,
        anchors,
    })
}

/// Resolves the effective `PeerTlsMode` according to OQ-3: off by default with
/// a warning for existing Raft directories; require an explicit choice on an
/// empty Raft-mode directory.
fn resolve_peer_tls_mode(config: &NodeConfig) -> anyhow::Result<PeerTlsMode> {
    match config.peer_tls_mode {
        Some(m) => Ok(m),
        None if config.uses_openraft() => {
            let dir_class =
                inspect_startup_dir(&config.data_dir).map_err(|err| anyhow::anyhow!("{err}"))?;
            if dir_class == StartupDirClass::Empty {
                bail!(
                    "OPENDB_PEER_TLS_MODE must be set explicitly (off or permissive) when starting Raft mode on an empty data directory ({}) (OQ-3)",
                    config.data_dir.display()
                );
            }
            tracing::warn!(
                data_dir = %config.data_dir.display(),
                "OPENDB_PEER_TLS_MODE is unset on an existing Raft data directory; defaulting to off (OQ-3)"
            );
            Ok(PeerTlsMode::Off)
        }
        None => Ok(PeerTlsMode::Off),
    }
}

/// Validates peer TLS settings and material for `opendb-node --peer-tls-check`
/// at `now`, without creating/modifying the data directory or binding sockets.
pub(crate) fn run_peer_tls_check_at(
    config: &NodeConfig,
    now: UnixTime,
) -> anyhow::Result<PeerTlsCheckReport> {
    let mode = resolve_peer_tls_mode(config)?;
    if mode == PeerTlsMode::Strict {
        bail!(
            "OPENDB_PEER_TLS_MODE=strict is not yet enabled in lot 11c (available in lots 11f/11g); use off or permissive"
        );
    }
    if mode == PeerTlsMode::Off {
        if let Some(cluster) = config.cluster_name.as_deref()
            && !is_valid_dns1123_subdomain(cluster)
        {
            bail!("OPENDB_CLUSTER_NAME {cluster:?} is not a valid lowercase DNS-1123 subdomain");
        }
        return Ok(PeerTlsCheckReport {
            mode,
            identity: None,
            leaf: None,
            intermediates: Vec::new(),
            bundle_fingerprint_sha256: None,
            anchors: Vec::new(),
        });
    }

    let loaded = load_and_validate_material_at(config, now)?;
    let now_secs = i64::try_from(now.as_secs()).context("evaluation time overflows i64")?;
    let leaf = CheckedCertSummary {
        fingerprint_sha256: sha256_hex(loaded.cert_chain[0].as_ref()),
        not_before_unix_secs: loaded.validated.leaf_not_before_unix_secs,
        not_after_unix_secs: loaded.validated.leaf_not_after_unix_secs,
        state: CertExpiryState::classify(
            loaded.validated.leaf_not_before_unix_secs,
            loaded.validated.leaf_not_after_unix_secs,
            now_secs,
        ),
    };
    let mut intermediates = Vec::new();
    for cert in loaded.cert_chain.iter().skip(1) {
        let (nb, na) = extract_cert_validity_secs(cert)
            .map_err(|err| anyhow::anyhow!("inspect intermediate certificate: {err}"))?;
        intermediates.push(CheckedCertSummary {
            fingerprint_sha256: sha256_hex(cert.as_ref()),
            not_before_unix_secs: nb,
            not_after_unix_secs: na,
            state: CertExpiryState::classify(nb, na, now_secs),
        });
    }
    let mut anchors = Vec::new();
    for cert in &loaded.anchors {
        let (nb, na) = extract_cert_validity_secs(cert)
            .map_err(|err| anyhow::anyhow!("inspect trust anchor certificate: {err}"))?;
        anchors.push(CheckedCertSummary {
            fingerprint_sha256: sha256_hex(cert.as_ref()),
            not_before_unix_secs: nb,
            not_after_unix_secs: na,
            state: CertExpiryState::classify(nb, na, now_secs),
        });
    }
    Ok(PeerTlsCheckReport {
        mode,
        identity: Some(loaded.validated.identity.to_string()),
        leaf: Some(leaf),
        intermediates,
        bundle_fingerprint_sha256: Some(bundle_sha256_hex(&loaded.anchors)),
        anchors,
    })
}

/// Runs `--peer-tls-check` against the system wall clock.
pub(crate) fn run_peer_tls_check(config: &NodeConfig) -> anyhow::Result<PeerTlsCheckReport> {
    run_peer_tls_check_at(config, unix_time_now())
}

/// Resolves the effective `PeerTlsMode` (OQ-3), validates material, classifies
/// `<data_dir>` (§10.6) BEFORE any mutation, and returns the runtime plus the
/// deferred startup action to apply once `data_dir` is created.
pub(crate) struct PreparedPeerTls {
    pub(crate) runtime: Arc<PeerTlsRuntime>,
    pub(crate) decision: StartupDecision,
    pub(crate) cluster: Option<String>,
}

pub(crate) fn prepare_peer_tls_startup(config: &NodeConfig) -> anyhow::Result<PreparedPeerTls> {
    prepare_peer_tls_startup_at(config, unix_time_now())
}

pub(crate) fn prepare_peer_tls_startup_at(
    config: &NodeConfig,
    now: UnixTime,
) -> anyhow::Result<PreparedPeerTls> {
    let mode = resolve_peer_tls_mode(config)?;

    if mode == PeerTlsMode::Strict {
        bail!(
            "OPENDB_PEER_TLS_MODE=strict is not yet enabled in lot 11c (available in lots 11f/11g); use off or permissive"
        );
    }

    if let Some(cluster) = config.cluster_name.as_deref()
        && !is_valid_dns1123_subdomain(cluster)
    {
        bail!("OPENDB_CLUSTER_NAME {cluster:?} is not a valid lowercase DNS-1123 subdomain");
    }

    // Load & validate material before classifying or touching the data directory.
    let runtime = if mode == PeerTlsMode::Permissive {
        let loaded = load_and_validate_material_at(config, now)?;
        let cluster = config
            .cluster_name
            .as_deref()
            .expect("validated above")
            .to_owned();
        PeerTlsRuntime::permissive(
            config.node_id,
            cluster,
            config.peer_tls_node_name_prefix.clone(),
            Arc::new(loaded.validated),
        )
        .map_err(|err| anyhow::anyhow!("initialize peer TLS runtime: {err}"))?
    } else {
        PeerTlsRuntime::off(config.node_id)
    };

    // §10.6: classify `<data_dir>` before creating/mutating it (and never after writing).
    let (_, decision) = evaluate_startup_classification_11c(
        &config.data_dir,
        mode,
        config.node_id,
        config.cluster_name.as_deref(),
    )
    .map_err(|err| anyhow::anyhow!("{err}"))?;

    Ok(PreparedPeerTls {
        runtime,
        decision,
        cluster: config.cluster_name.clone(),
    })
}

/// Applies the deferred §10.6 identity write and stale-temp cleanup AFTER
/// `prepare_peer_tls_startup` and `create_dir_all(&config.data_dir)` succeed.
pub(crate) fn finalize_peer_tls_identity(
    data_dir: &Path,
    node_id: u64,
    prepared: &PreparedPeerTls,
) -> anyhow::Result<()> {
    cleanup_stale_peer_temp_files(data_dir);
    match prepared.decision {
        StartupDecision::Proceed => Ok(()),
        StartupDecision::WriteIdentity => {
            let cluster = prepared
                .cluster
                .as_deref()
                .context("cluster name required to write peer-identity.json")?;
            write_peer_identity_durable(data_dir, cluster, node_id)
                .map_err(|err| anyhow::anyhow!("{err}"))?;
            Ok(())
        }
        StartupDecision::AdoptLegacyIdentity => {
            let cluster = prepared
                .cluster
                .as_deref()
                .context("cluster name required for legacy adoption of peer-identity.json")?;
            tracing::warn!(
                data_dir = %data_dir.display(),
                cluster,
                node_id,
                "legacy adoption: writing peer-identity.json for existing Raft data directory without prior identity file (§10.6 D-21)"
            );
            write_peer_identity_durable(data_dir, cluster, node_id)
                .map_err(|err| anyhow::anyhow!("{err}"))?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use std::path::PathBuf;
    use std::time::Duration;

    fn fixture_now() -> UnixTime {
        UnixTime::since_unix_epoch(Duration::from_secs(1_769_904_000)) // 2026-02-01T00:00:00Z
    }

    fn cluster_fixture_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../opendb-consensus/src/fixtures/peer_tls/cluster")
    }

    fn stage_permissive_dir(name: &str) -> (tempfile::TempDir, PathBuf, PathBuf, PathBuf) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let src = cluster_fixture_dir();
        let cert = tmp.path().join(format!("{name}.pem"));
        let key = tmp.path().join(format!("{name}-key.pem"));
        let ca = tmp.path().join("ca.pem");
        std::fs::copy(src.join(format!("{name}.pem")), &cert).expect("copy cert");
        std::fs::copy(src.join(format!("{name}-key.pem")), &key).expect("copy key");
        std::fs::copy(src.join("ca.pem"), &ca).expect("copy ca");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600))
                .expect("chmod 0600 key");
        }
        (tmp, cert, key, ca)
    }

    #[test]
    fn peer_tls_check_accepts_valid_permissive_material_and_reports_fingerprints() {
        let (_certs, cert, key, ca) = stage_permissive_dir("node-0");
        let data = tempfile::tempdir().expect("data tempdir");
        let non_existent = data.path().join("never-created");
        let cfg = NodeConfig::try_parse_from([
            "opendb-node",
            "--node-id=0",
            "--data-dir",
            non_existent.to_str().unwrap(),
            "--peer-tls-mode=permissive",
            "--cluster-name=prod-cluster",
            "--peer-tls-cert",
            cert.to_str().unwrap(),
            "--peer-tls-key",
            key.to_str().unwrap(),
            "--peer-tls-ca",
            ca.to_str().unwrap(),
            "--peer-tls-check",
        ])
        .expect("parse config");

        let report = run_peer_tls_check_at(&cfg, fixture_now()).expect("peer-tls-check passes");
        assert_eq!(report.mode, PeerTlsMode::Permissive);
        assert_eq!(
            report.identity.as_deref(),
            Some("opendb://prod-cluster/node/0")
        );
        let leaf = report.leaf.as_ref().expect("leaf summary");
        assert_eq!(leaf.fingerprint_sha256.len(), 64);
        assert_eq!(leaf.state, CertExpiryState::Ok);
        assert!(report.bundle_fingerprint_sha256.as_deref().unwrap().len() == 64);
        assert_eq!(report.anchors.len(), 1);
        assert_eq!(report.anchors[0].state, CertExpiryState::Ok);
        assert!(
            !non_existent.exists(),
            "--peer-tls-check must not create data dir"
        );
        let text = report.to_string();
        assert!(text.contains("identity: opendb://prod-cluster/node/0"));
        assert!(text.contains("leaf_fingerprint_sha256:"));
        assert!(text.contains("bundle_fingerprint_sha256:"));
    }

    #[test]
    fn peer_tls_check_refuses_different_directories_wrong_node_wrong_cluster_and_pgwire_reuse() {
        let (_certs, cert, key, ca) = stage_permissive_dir("node-0");
        let other_dir = tempfile::tempdir().expect("other dir");
        let ca_elsewhere = other_dir.path().join("ca.pem");
        std::fs::copy(&ca, &ca_elsewhere).expect("copy ca");

        // Different directories refused.
        let cfg_diff_dir = NodeConfig::try_parse_from([
            "opendb-node",
            "--node-id=0",
            "--peer-tls-mode=permissive",
            "--cluster-name=prod-cluster",
            "--peer-tls-cert",
            cert.to_str().unwrap(),
            "--peer-tls-key",
            key.to_str().unwrap(),
            "--peer-tls-ca",
            ca_elsewhere.to_str().unwrap(),
            "--peer-tls-check",
        ])
        .expect("parse diff dir config");
        let err = run_peer_tls_check_at(&cfg_diff_dir, fixture_now()).expect_err("diff dir fails");
        assert!(err.to_string().contains("same directory"), "{err:#}");

        // Wrong node ID refused.
        let cfg_wrong_node = NodeConfig::try_parse_from([
            "opendb-node",
            "--node-id=1",
            "--peer-tls-mode=permissive",
            "--cluster-name=prod-cluster",
            "--peer-tls-cert",
            cert.to_str().unwrap(),
            "--peer-tls-key",
            key.to_str().unwrap(),
            "--peer-tls-ca",
            ca.to_str().unwrap(),
            "--peer-tls-check",
        ])
        .expect("parse wrong node config");
        assert!(run_peer_tls_check_at(&cfg_wrong_node, fixture_now()).is_err());

        // Wrong cluster refused.
        let cfg_wrong_cluster = NodeConfig::try_parse_from([
            "opendb-node",
            "--node-id=0",
            "--peer-tls-mode=permissive",
            "--cluster-name=other-cluster",
            "--peer-tls-cert",
            cert.to_str().unwrap(),
            "--peer-tls-key",
            key.to_str().unwrap(),
            "--peer-tls-ca",
            ca.to_str().unwrap(),
            "--peer-tls-check",
        ])
        .expect("parse wrong cluster config");
        assert!(run_peer_tls_check_at(&cfg_wrong_cluster, fixture_now()).is_err());

        // Reusing pgwire key (same public key in pgwire cert) refused (§6.1).
        let cfg_reuse = NodeConfig::try_parse_from([
            "opendb-node",
            "--node-id=0",
            "--peer-tls-mode=permissive",
            "--cluster-name=prod-cluster",
            "--peer-tls-cert",
            cert.to_str().unwrap(),
            "--peer-tls-key",
            key.to_str().unwrap(),
            "--peer-tls-ca",
            ca.to_str().unwrap(),
            "--pgwire-tls-cert",
            cert.to_str().unwrap(),
            "--pgwire-tls-key",
            key.to_str().unwrap(),
            "--peer-tls-check",
        ])
        .expect("parse key reuse config");
        let err = run_peer_tls_check_at(&cfg_reuse, fixture_now()).expect_err("key reuse fails");
        assert!(err.to_string().contains("OPENDB_PGWIRE_TLS_KEY"), "{err:#}");

        // Strict mode refused in lot 11c.
        let cfg_strict = NodeConfig::try_parse_from([
            "opendb-node",
            "--node-id=0",
            "--peer-tls-mode=strict",
            "--cluster-name=prod-cluster",
            "--peer-tls-check",
        ])
        .expect("parse strict config");
        let err = run_peer_tls_check_at(&cfg_strict, fixture_now()).expect_err("strict refused");
        assert!(err.to_string().contains("11c"), "{err:#}");
    }

    #[test]
    fn oq3_requires_explicit_mode_on_empty_raft_dir_and_warns_on_existing_dir() {
        let data = tempfile::tempdir().expect("tempdir");
        let empty = data.path().join("empty-raft");
        let cfg_empty = NodeConfig::try_parse_from([
            "opendb-node",
            "--node-id=0",
            "--data-dir",
            empty.to_str().unwrap(),
            "--initial-peers",
            "0=127.0.0.1:7000",
        ])
        .expect("parse empty raft config");
        let err = match prepare_peer_tls_startup_at(&cfg_empty, fixture_now()) {
            Ok(_) => panic!("OQ-3 must refuse unset mode on empty Raft dir"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("OPENDB_PEER_TLS_MODE"), "{err:#}");
        assert!(!empty.exists(), "refusal must not create data dir");

        // Existing legacy Raft directory defaults to off without writing identity.
        let legacy = data.path().join("legacy-raft");
        let rr = legacy.join("root-range");
        std::fs::create_dir_all(&rr).expect("create root-range");
        std::fs::write(rr.join("raft-state.json"), "{}").expect("write marker");
        let cfg_legacy = NodeConfig::try_parse_from([
            "opendb-node",
            "--node-id=0",
            "--data-dir",
            legacy.to_str().unwrap(),
            "--initial-peers",
            "0=127.0.0.1:7000",
        ])
        .expect("parse legacy raft config");
        let prepared =
            prepare_peer_tls_startup_at(&cfg_legacy, fixture_now()).expect("legacy defaults off");
        assert_eq!(prepared.runtime.mode(), PeerTlsMode::Off);
        assert_eq!(prepared.decision, StartupDecision::Proceed);
        assert!(!rr.join("peer-identity.json").exists());
    }

    #[test]
    fn peer_tls_check_applies_oq3_when_mode_unset() {
        let data = tempfile::tempdir().expect("tempdir");
        let empty = data.path().join("empty-raft-check");
        let cfg_empty = NodeConfig::try_parse_from([
            "opendb-node",
            "--node-id=0",
            "--data-dir",
            empty.to_str().unwrap(),
            "--initial-peers",
            "0=127.0.0.1:7000",
            "--peer-tls-check",
        ])
        .expect("parse empty raft check config");
        let err = run_peer_tls_check_at(&cfg_empty, fixture_now())
            .expect_err("OQ-3 must refuse unset mode in --peer-tls-check on empty Raft dir");
        assert!(err.to_string().contains("OPENDB_PEER_TLS_MODE"), "{err:#}");
        assert!(err.to_string().contains("OQ-3"), "{err:#}");
        assert!(
            !empty.exists(),
            "--peer-tls-check refusal must not create data dir"
        );

        let legacy = data.path().join("legacy-raft-check");
        let rr = legacy.join("root-range");
        std::fs::create_dir_all(&rr).expect("create root-range");
        std::fs::write(rr.join("raft-state.json"), "{}").expect("write marker");
        let cfg_legacy = NodeConfig::try_parse_from([
            "opendb-node",
            "--node-id=0",
            "--data-dir",
            legacy.to_str().unwrap(),
            "--initial-peers",
            "0=127.0.0.1:7000",
            "--peer-tls-check",
        ])
        .expect("parse legacy raft check config");
        let report =
            run_peer_tls_check_at(&cfg_legacy, fixture_now()).expect("legacy check defaults off");
        assert_eq!(report.mode, PeerTlsMode::Off);
        assert!(report.identity.is_none());
        assert!(!rr.join("peer-identity.json").exists());
    }
}
