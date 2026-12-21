//! Node-side peer TLS material loading, key-separation check, OQ-3 mode
//! resolution, startup classification, and `--peer-tls-check` (ODB-RAFT-11c).

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, bail};
use chrono::{DateTime, Utc};
use opendb_consensus::peer_tls::{
    CertExpiryState, DEFAULT_PEER_ADMISSION_TIMEOUT, DEFAULT_PEER_FIRST_FRAME_IDLE_TIMEOUT,
    DirSyncFailure, LatchWriteCrashPoint, MAX_PEER_TLS_RELOAD_SECS, PeerTlsEnforceMode,
    PeerTlsError, PeerTlsMode, PeerTlsRuntime, RawLocalMaterial, StartupClassification11f,
    StartupDecision11f, StartupDirClass, cleanup_stale_peer_temp_files,
    evaluate_startup_classification, extract_cert_validity_secs, extract_leaf_spki_der,
    inspect_startup_dir, is_valid_dns1123_label, is_valid_dns1123_subdomain,
    read_and_validate_latch_file, reestablish_latch_durability, write_peer_enforced_latch_durable,
    write_peer_identity_durable,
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
    raw: RawLocalMaterial,
    cert_chain: Vec<CertificateDer<'static>>,
    anchors: Vec<CertificateDer<'static>>,
}

/// Fixed error classification for atomic reload attempts (§12.1, §13).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReloadAttemptErrorClass {
    ConfigInvalid,
    FileReadError,
    PgwireKeyReuse,
    PointerSwapped,
    ValidationFailed(PeerTlsError),
}

impl ReloadAttemptErrorClass {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::ConfigInvalid => "config-invalid",
            Self::FileReadError => "file-read-error",
            Self::PgwireKeyReuse => "pgwire-key-reuse",
            Self::PointerSwapped => "pointer-swapped",
            Self::ValidationFailed(PeerTlsError::EmptyTrustBundle) => "empty-trust-bundle",
            Self::ValidationFailed(PeerTlsError::TooManyTrustAnchors) => "too-many-trust-anchors",
            Self::ValidationFailed(PeerTlsError::KeyMismatch)
            | Self::ValidationFailed(PeerTlsError::KeyMatchUnknown) => "key-mismatch",
            Self::ValidationFailed(PeerTlsError::NodeIdMismatch) => "node-id-mismatch",
            Self::ValidationFailed(PeerTlsError::ClusterMismatch) => "cluster-mismatch",
            Self::ValidationFailed(PeerTlsError::LeafExpired) => "leaf-expired",
            Self::ValidationFailed(PeerTlsError::LeafNotYetValid) => "leaf-not-yet-valid",
            Self::ValidationFailed(PeerTlsError::AnchorExpired) => "anchor-expired",
            Self::ValidationFailed(PeerTlsError::AnchorNotYetValid) => "anchor-not-yet-valid",
            Self::ValidationFailed(_) => "validation-failed",
        }
    }
}

/// Result of one atomic reload attempt (§12.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReloadOutcome {
    /// Content changed and a new material generation was published.
    Reloaded,
    /// Valid material matched the currently active content; generation unchanged.
    Unchanged,
    /// Directory pointer symlink changed during the read; attempt discarded (F-7).
    DiscardedPointerSwap,
}

/// Validates `OPENDB_PEER_TLS_RELOAD_SECS` (§7: `0` or `1..=300`).
pub(crate) fn validate_reload_secs(reload_secs: u64) -> anyhow::Result<()> {
    if reload_secs > MAX_PEER_TLS_RELOAD_SECS {
        bail!(
            "OPENDB_PEER_TLS_RELOAD_SECS must be 0 (polling disabled) or between 1 and {MAX_PEER_TLS_RELOAD_SECS} (got {reload_secs})"
        );
    }
    Ok(())
}

/// Loads and validates peer TLS material from a **single atomic directory pointer** (§12.1).
///
/// The parent directory is canonicalized once before reading all three files via
/// bounded, owner-checked readers (`pem_file`), and canonicalized again afterwards.
/// If the resolved directory changed during the read, the attempt is discarded with
/// [`ReloadAttemptErrorClass::PointerSwapped`] (F-7).
///
/// **Unsupported (§12.1):** Replacing the three PEM paths by independent renames inside
/// a non-symlink directory is NOT supported, as it can yield a mix of two generations
/// that each validate. Deployments must switch one directory pointer symlink atomically.
fn load_and_validate_material_atomic_at(
    config: &NodeConfig,
    now: UnixTime,
    after_read_before_recheck: Option<&dyn Fn()>,
) -> Result<LoadedPeerMaterial, (ReloadAttemptErrorClass, anyhow::Error)> {
    let cluster = config.cluster_name.as_deref().ok_or_else(|| {
        (
            ReloadAttemptErrorClass::ConfigInvalid,
            anyhow::anyhow!("OPENDB_CLUSTER_NAME is required when OPENDB_PEER_TLS_MODE is not off"),
        )
    })?;
    if !is_valid_dns1123_subdomain(cluster) {
        return Err((
            ReloadAttemptErrorClass::ConfigInvalid,
            anyhow::anyhow!(
                "OPENDB_CLUSTER_NAME {cluster:?} is not a valid lowercase DNS-1123 subdomain"
            ),
        ));
    }
    if let Some(prefix) = config.peer_tls_node_name_prefix.as_deref()
        && !is_valid_dns1123_label(prefix)
    {
        return Err((
            ReloadAttemptErrorClass::ConfigInvalid,
            anyhow::anyhow!(
                "OPENDB_PEER_TLS_NODE_NAME_PREFIX {prefix:?} is not a valid lowercase DNS-1123 label"
            ),
        ));
    }

    let (cert_path, key_path, ca_path) =
        require_same_dir_paths(config).map_err(|e| (ReloadAttemptErrorClass::ConfigInvalid, e))?;
    let parent_dir = cert_path.parent().unwrap_or_else(|| Path::new("."));
    let parent_dir = if parent_dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent_dir
    };
    let cert_name = cert_path.file_name().ok_or_else(|| {
        (
            ReloadAttemptErrorClass::ConfigInvalid,
            anyhow::anyhow!("OPENDB_PEER_TLS_CERT has no file name"),
        )
    })?;
    let key_name = key_path.file_name().ok_or_else(|| {
        (
            ReloadAttemptErrorClass::ConfigInvalid,
            anyhow::anyhow!("OPENDB_PEER_TLS_KEY has no file name"),
        )
    })?;
    let ca_name = ca_path.file_name().ok_or_else(|| {
        (
            ReloadAttemptErrorClass::ConfigInvalid,
            anyhow::anyhow!("OPENDB_PEER_TLS_CA has no file name"),
        )
    })?;

    // §12.1: Resolve the directory pointer once before reading any file.
    let dir_before = std::fs::canonicalize(parent_dir).map_err(|err| {
        (
            ReloadAttemptErrorClass::FileReadError,
            anyhow::anyhow!(
                "resolve peer TLS directory pointer {}: {err}",
                parent_dir.display()
            ),
        )
    })?;
    let resolved_cert = dir_before.join(cert_name);
    let resolved_key = dir_before.join(key_name);
    let resolved_ca = dir_before.join(ca_name);

    let cert_chain = pem_file::read_certificates(&resolved_cert)
        .with_context(|| format!("load peer TLS certificate {}", resolved_cert.display()))
        .map_err(|e| (ReloadAttemptErrorClass::FileReadError, e))?;
    let private_key = pem_file::read_private_key(&resolved_key)
        .with_context(|| format!("load peer TLS private key {}", resolved_key.display()))
        .map_err(|e| (ReloadAttemptErrorClass::FileReadError, e))?;
    let anchors = pem_file::read_certificates(&resolved_ca)
        .with_context(|| format!("load peer TLS CA bundle {}", resolved_ca.display()))
        .map_err(|e| (ReloadAttemptErrorClass::FileReadError, e))?;

    // §6.1: The peer key must not be the pgwire key. Compare leaf SPKIs directly
    // so differences in PEM encoding (PKCS#8 vs SEC1 vs PKCS#1) cannot bypass it.
    if let Some(pgwire_cert_path) = config.pgwire_tls_cert.as_deref() {
        let pgwire_chain = pem_file::read_certificates(pgwire_cert_path)
            .with_context(|| {
                format!(
                    "load pgwire TLS certificate {} to enforce peer/pgwire key separation",
                    pgwire_cert_path.display()
                )
            })
            .map_err(|e| (ReloadAttemptErrorClass::FileReadError, e))?;
        let peer_spki = extract_leaf_spki_der(&cert_chain[0]).map_err(|e| {
            (
                ReloadAttemptErrorClass::ValidationFailed(e),
                anyhow::anyhow!("{e}"),
            )
        })?;
        let pgwire_spki = extract_leaf_spki_der(&pgwire_chain[0]).map_err(|e| {
            (
                ReloadAttemptErrorClass::ValidationFailed(e),
                anyhow::anyhow!("{e}"),
            )
        })?;
        if peer_spki == pgwire_spki {
            return Err((
                ReloadAttemptErrorClass::PgwireKeyReuse,
                anyhow::anyhow!(
                    "OPENDB_PEER_TLS_KEY must not be the same key as OPENDB_PGWIRE_TLS_KEY (public keys match)"
                ),
            ));
        }
    }

    if let Some(hook) = after_read_before_recheck {
        hook();
    }

    // §12.1 / F-7: Re-resolve the pointer after reading; discard if it swapped.
    let dir_after = std::fs::canonicalize(parent_dir).map_err(|err| {
        (
            ReloadAttemptErrorClass::PointerSwapped,
            anyhow::anyhow!(
                "re-resolve peer TLS directory pointer {}: {err}",
                parent_dir.display()
            ),
        )
    })?;
    if dir_after != dir_before {
        return Err((
            ReloadAttemptErrorClass::PointerSwapped,
            anyhow::anyhow!(
                "peer TLS directory pointer changed during read ({} -> {}); discarding attempt",
                dir_before.display(),
                dir_after.display()
            ),
        ));
    }

    let raw = RawLocalMaterial::validate_for_load(
        cert_chain.clone(),
        private_key,
        anchors.clone(),
        cluster,
        config.node_id,
        config.peer_tls_node_name_prefix.as_deref(),
        now,
    )
    .map_err(|err| {
        (
            ReloadAttemptErrorClass::ValidationFailed(err),
            anyhow::anyhow!("validate peer TLS material: {err}"),
        )
    })?;

    Ok(LoadedPeerMaterial {
        raw,
        cert_chain,
        anchors,
    })
}

/// Validates peer TLS configuration, ensures the peer key is distinct from the
/// pgwire key (§6.1), and loads/validates all PEM material at `now`.
fn load_and_validate_material_at(
    config: &NodeConfig,
    now: UnixTime,
) -> anyhow::Result<LoadedPeerMaterial> {
    load_and_validate_material_atomic_at(config, now, None).map_err(|(_, err)| err)
}

/// Executes one atomic reload attempt against `runtime` at `now` (§12.1, Rule T-6).
pub(crate) fn reload_once_at(
    config: &NodeConfig,
    runtime: &PeerTlsRuntime,
    now: UnixTime,
    after_read_before_recheck: Option<&dyn Fn()>,
) -> ReloadOutcome {
    let attempt_seq = runtime.allocate_reload_attempt_seq();
    match load_and_validate_material_atomic_at(config, now, after_read_before_recheck) {
        Ok(loaded) => match runtime.reload_material(loaded.raw, attempt_seq, now) {
            Ok(true) => ReloadOutcome::Reloaded,
            Ok(false) => ReloadOutcome::Unchanged,
            Err(err) => {
                let class = ReloadAttemptErrorClass::ValidationFailed(err).as_str();
                runtime.record_reload_failure(class, attempt_seq, now);
                ReloadOutcome::Unchanged
            }
        },
        Err((ReloadAttemptErrorClass::PointerSwapped, _)) => {
            tracing::warn!(
                event = "peer_tls.reload.failed",
                node_id = runtime.node_id(),
                error_class = "pointer-swapped",
                "peer TLS directory pointer changed during read; discarding attempt"
            );
            ReloadOutcome::DiscardedPointerSwap
        }
        Err((class, err)) => {
            tracing::warn!(
                event = "peer_tls.reload.failed",
                node_id = runtime.node_id(),
                error_class = class.as_str(),
                error = %err,
                "peer TLS reload rejected; retaining previous generation"
            );
            runtime.record_reload_failure(class.as_str(), attempt_seq, now);
            ReloadOutcome::Unchanged
        }
    }
}

/// Background peer TLS reload and independent time-tick loop (§7, §12.1).
///
/// - Serializes polling and `SIGHUP` reloads via an internal async mutex.
/// - Runs `runtime.tick_time()` on every `time_tick_interval` regardless of
///   whether `OPENDB_PEER_TLS_RELOAD_SECS` is `0` (polling disabled).
/// - Runs file reload polling every `config.peer_tls_reload_secs` seconds when non-zero.
/// - Always accepts `SIGHUP` on Unix to trigger an immediate reload attempt.
pub(crate) async fn maintain_peer_tls(
    config: NodeConfig,
    runtime: Arc<PeerTlsRuntime>,
    time_tick_interval: std::time::Duration,
) -> anyhow::Result<()> {
    if runtime.mode() == PeerTlsMode::Off {
        return Ok(());
    }
    let reload_lock = Arc::new(tokio::sync::Mutex::new(()));
    let mut tick_timer = tokio::time::interval(time_tick_interval);
    tick_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick_timer.tick().await;

    let mut poll_timer = (config.peer_tls_reload_secs > 0).then(|| {
        let mut t =
            tokio::time::interval(std::time::Duration::from_secs(config.peer_tls_reload_secs));
        t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        t
    });
    if let Some(ref mut t) = poll_timer {
        t.tick().await;
    }

    #[cfg(unix)]
    let mut sighup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .context("register SIGHUP handler for peer TLS reload")?;

    loop {
        #[cfg(unix)]
        tokio::select! {
            _ = tick_timer.tick() => {
                let _ = runtime.tick_time(unix_time_now());
            }
            _ = async {
                match poll_timer.as_mut() {
                    Some(t) => { t.tick().await; }
                    None => std::future::pending::<()>().await,
                }
            } => {
                let _guard = reload_lock.lock().await;
                let _ = runtime.tick_time(unix_time_now());
                let _ = reload_once_at(&config, &runtime, unix_time_now(), None);
            }
            Some(()) = sighup.recv() => {
                let _guard = reload_lock.lock().await;
                let _ = runtime.tick_time(unix_time_now());
                let _ = reload_once_at(&config, &runtime, unix_time_now(), None);
            }
        }
        #[cfg(not(unix))]
        tokio::select! {
            _ = tick_timer.tick() => {
                let _ = runtime.tick_time(unix_time_now());
            }
            _ = async {
                match poll_timer.as_mut() {
                    Some(t) => { t.tick().await; }
                    None => std::future::pending::<()>().await,
                }
            } => {
                let _guard = reload_lock.lock().await;
                let _ = runtime.tick_time(unix_time_now());
                let _ = reload_once_at(&config, &runtime, unix_time_now(), None);
            }
        }
    }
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
                    "OPENDB_PEER_TLS_MODE must be set explicitly (off, permissive, or strict) when starting Raft mode on an empty data directory ({}) (OQ-3)",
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
    validate_reload_secs(config.peer_tls_reload_secs)?;
    let mode = resolve_peer_tls_mode(config)?;
    if config.peer_tls_enforce == PeerTlsEnforceMode::Immediate && mode != PeerTlsMode::Strict {
        bail!(
            "OPENDB_PEER_TLS_ENFORCE=immediate is accepted only with OPENDB_PEER_TLS_MODE=strict (§7)"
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
        not_before_unix_secs: loaded.raw.leaf_not_before_unix_secs,
        not_after_unix_secs: loaded.raw.leaf_not_after_unix_secs,
        state: CertExpiryState::classify(
            loaded.raw.leaf_not_before_unix_secs,
            loaded.raw.leaf_not_after_unix_secs,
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
        identity: Some(loaded.raw.identity.to_string()),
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
    pub(crate) classification: StartupClassification11f,
    pub(crate) cluster: Option<String>,
}

pub(crate) fn prepare_peer_tls_startup(config: &NodeConfig) -> anyhow::Result<PreparedPeerTls> {
    prepare_peer_tls_startup_at(config, unix_time_now())
}

pub(crate) fn prepare_peer_tls_startup_at(
    config: &NodeConfig,
    now: UnixTime,
) -> anyhow::Result<PreparedPeerTls> {
    validate_reload_secs(config.peer_tls_reload_secs)?;
    let mode = resolve_peer_tls_mode(config)?;

    if config.peer_tls_enforce == PeerTlsEnforceMode::Immediate && mode != PeerTlsMode::Strict {
        bail!(
            "OPENDB_PEER_TLS_ENFORCE=immediate is accepted only with OPENDB_PEER_TLS_MODE=strict (§7)"
        );
    }

    if let Some(cluster) = config.cluster_name.as_deref()
        && !is_valid_dns1123_subdomain(cluster)
    {
        bail!("OPENDB_CLUSTER_NAME {cluster:?} is not a valid lowercase DNS-1123 subdomain");
    }

    let now_unix_ms = i64::try_from(now.as_secs())
        .context("evaluation time overflows i64")?
        .saturating_mul(1000);

    // §10.6: classify `<data_dir>` BEFORE loading/mutating or creating anything.
    // On refusal, nothing is created or modified.
    let classification = evaluate_startup_classification(
        &config.data_dir,
        mode,
        config.peer_tls_enforce,
        config.node_id,
        config.cluster_name.as_deref(),
        now_unix_ms,
    )
    .map_err(|err| anyhow::anyhow!("{err}"))?;

    let runtime = match mode {
        PeerTlsMode::Permissive => {
            let loaded = load_and_validate_material_at(config, now)?;
            let cluster = config
                .cluster_name
                .as_deref()
                .expect("validated above")
                .to_owned();
            let rt = PeerTlsRuntime::permissive_with_raw_material(
                config.node_id,
                cluster,
                config.peer_tls_node_name_prefix.clone(),
                loaded.raw,
                now,
            )
            .map_err(|err| anyhow::anyhow!("initialize peer TLS runtime: {err}"))?;
            rt.configure_reload_and_cutoff(
                config.peer_tls_reload_secs,
                DEFAULT_PEER_ADMISSION_TIMEOUT,
                DEFAULT_PEER_FIRST_FRAME_IDLE_TIMEOUT,
            );
            rt
        }
        PeerTlsMode::Strict => {
            let loaded = load_and_validate_material_at(config, now)?;
            let cluster = config
                .cluster_name
                .as_deref()
                .expect("validated above")
                .to_owned();
            let rt = PeerTlsRuntime::strict_with_raw_material(
                config.node_id,
                cluster,
                config.peer_tls_node_name_prefix.clone(),
                loaded.raw,
                config.peer_tls_enforce,
                config.peer_tls_ack_regression.clone(),
                Some(config.data_dir.clone()),
                now,
            )
            .map_err(|err| anyhow::anyhow!("initialize strict peer TLS runtime: {err}"))?;
            rt.configure_reload_and_cutoff(
                config.peer_tls_reload_secs,
                DEFAULT_PEER_ADMISSION_TIMEOUT,
                DEFAULT_PEER_FIRST_FRAME_IDLE_TIMEOUT,
            );
            rt
        }
        PeerTlsMode::Off => PeerTlsRuntime::off(config.node_id),
    };

    Ok(PreparedPeerTls {
        runtime,
        classification,
        cluster: config.cluster_name.clone(),
    })
}

/// Applies the deferred §10.6 identity and enforcement-latch writes (and stale-temp
/// cleanup) AFTER `prepare_peer_tls_startup` and `create_dir_all(&config.data_dir)`
/// succeed, and BEFORE any socket is bound.
///
/// Fresh, `immediate`, and enforcing restarts never bind without a durable latch.
pub(crate) fn finalize_peer_tls_identity(
    data_dir: &Path,
    node_id: u64,
    prepared: &PreparedPeerTls,
) -> anyhow::Result<()> {
    cleanup_stale_peer_temp_files(data_dir);
    let cluster = prepared.cluster.as_deref().or_else(|| {
        prepared
            .classification
            .latch_to_write
            .as_ref()
            .map(|l| l.cluster.as_str())
    });
    let apply_latch =
        |latch: &opendb_consensus::peer_tls::PeerEnforcedLatchFile| -> anyhow::Result<()> {
            write_peer_enforced_latch_durable(
            data_dir,
            latch,
            LatchWriteCrashPoint::None,
            DirSyncFailure::None,
        )
        .map_err(|outcome| {
            anyhow::anyhow!(
                "refusing to bind: enforcement latch write failed ({}); fix the disk and retry — strict startup never runs permissive",
                outcome.error.unwrap_or_default()
            )
        })?;
            let persisted = read_and_validate_latch_file(data_dir, &latch.cluster, node_id)
                .map_err(|err| anyhow::anyhow!("re-read enforcement latch: {err}"))?;
            prepared
                .runtime
                .initialize_from_durable_latch(&persisted)
                .map_err(|err| anyhow::anyhow!("activate enforcement latch: {err}"))?;
            Ok(())
        };
    match &prepared.classification.decision {
        StartupDecision11f::Proceed | StartupDecision11f::ProceedPhase2Unlatched => Ok(()),
        StartupDecision11f::WriteIdentity => {
            let cluster = cluster.context("cluster name required to write peer-identity.json")?;
            write_peer_identity_durable(data_dir, cluster, node_id)
                .map_err(|err| anyhow::anyhow!("{err}"))?;
            Ok(())
        }
        StartupDecision11f::AdoptLegacyIdentity => {
            let cluster = cluster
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
        StartupDecision11f::WriteIdentityThenLatch => {
            let cluster = cluster.context("cluster name required to write peer-identity.json")?;
            write_peer_identity_durable(data_dir, cluster, node_id)
                .map_err(|err| anyhow::anyhow!("{err}"))?;
            let latch = prepared
                .classification
                .latch_to_write
                .as_ref()
                .context("internal error: WriteIdentityThenLatch missing latch record")?;
            apply_latch(latch)
        }
        StartupDecision11f::AdoptLegacyIdentityThenLatch => {
            let cluster = cluster
                .context("cluster name required for legacy adoption of peer-identity.json")?;
            tracing::warn!(
                data_dir = %data_dir.display(),
                cluster,
                node_id,
                "legacy adoption with immediate strict enforcement: writing peer-identity.json and latch (§10.6 D-21)"
            );
            write_peer_identity_durable(data_dir, cluster, node_id)
                .map_err(|err| anyhow::anyhow!("{err}"))?;
            let latch = prepared
                .classification
                .latch_to_write
                .as_ref()
                .context("internal error: AdoptLegacyIdentityThenLatch missing latch record")?;
            apply_latch(latch)
        }
        StartupDecision11f::WriteLatch | StartupDecision11f::WriteLatchImmediate => {
            let latch = prepared
                .classification
                .latch_to_write
                .as_ref()
                .context("internal error: latch decision missing latch record")?;
            apply_latch(latch)
        }
        StartupDecision11f::ProceedEnforcing(latch) => {
            let durable = reestablish_latch_durability(data_dir, &latch.cluster, node_id)
                .map_err(|err| {
                    anyhow::anyhow!(
                        "refusing to bind: could not re-establish durability of enforcement latch: {err}"
                    )
                })?;
            prepared
                .runtime
                .initialize_from_durable_latch(&durable)
                .map_err(|err| anyhow::anyhow!("activate enforcement latch: {err}"))?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::tests::parse_config_isolated;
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
        let cfg = parse_config_isolated([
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
        ]);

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
        let cfg_diff_dir = parse_config_isolated([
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
        ]);
        let err = run_peer_tls_check_at(&cfg_diff_dir, fixture_now()).expect_err("diff dir fails");
        assert!(err.to_string().contains("same directory"), "{err:#}");

        // Wrong node ID refused.
        let cfg_wrong_node = parse_config_isolated([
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
        ]);
        assert!(run_peer_tls_check_at(&cfg_wrong_node, fixture_now()).is_err());

        // Wrong cluster refused.
        let cfg_wrong_cluster = parse_config_isolated([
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
        ]);
        assert!(run_peer_tls_check_at(&cfg_wrong_cluster, fixture_now()).is_err());

        // Reusing pgwire key (same public key in pgwire cert) refused (§6.1).
        let cfg_reuse = parse_config_isolated([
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
        ]);
        let err = run_peer_tls_check_at(&cfg_reuse, fixture_now()).expect_err("key reuse fails");
        assert!(err.to_string().contains("OPENDB_PGWIRE_TLS_KEY"), "{err:#}");

        // Strict mode now accepted in lot 11g (requires valid material; immediate rejected on non-strict).
        let cfg_strict_ok = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--peer-tls-mode=strict",
            "--cluster-name=prod-cluster",
            "--peer-tls-cert",
            cert.to_str().unwrap(),
            "--peer-tls-key",
            key.to_str().unwrap(),
            "--peer-tls-ca",
            ca.to_str().unwrap(),
            "--peer-tls-check",
        ]);
        let report =
            run_peer_tls_check_at(&cfg_strict_ok, fixture_now()).expect("strict check succeeds");
        assert_eq!(report.mode, PeerTlsMode::Strict);

        let cfg_imm_perm = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--peer-tls-mode=permissive",
            "--peer-tls-enforce=immediate",
            "--cluster-name=prod-cluster",
            "--peer-tls-cert",
            cert.to_str().unwrap(),
            "--peer-tls-key",
            key.to_str().unwrap(),
            "--peer-tls-ca",
            ca.to_str().unwrap(),
            "--peer-tls-check",
        ]);
        let err =
            run_peer_tls_check_at(&cfg_imm_perm, fixture_now()).expect_err("immediate non-strict");
        assert!(
            err.to_string().contains("OPENDB_PEER_TLS_ENFORCE"),
            "{err:#}"
        );

        let cfg_strict_no_mat = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--peer-tls-mode=strict",
            "--cluster-name=prod-cluster",
            "--peer-tls-check",
        ]);
        assert!(run_peer_tls_check_at(&cfg_strict_no_mat, fixture_now()).is_err());
    }

    #[test]
    fn oq3_requires_explicit_mode_on_empty_raft_dir_and_warns_on_existing_dir() {
        let data = tempfile::tempdir().expect("tempdir");
        let empty = data.path().join("empty-raft");
        let cfg_empty = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--data-dir",
            empty.to_str().unwrap(),
            "--initial-peers",
            "0=127.0.0.1:7000",
        ]);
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
        let cfg_legacy = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--data-dir",
            legacy.to_str().unwrap(),
            "--initial-peers",
            "0=127.0.0.1:7000",
        ]);
        let prepared =
            prepare_peer_tls_startup_at(&cfg_legacy, fixture_now()).expect("legacy defaults off");
        assert_eq!(prepared.runtime.mode(), PeerTlsMode::Off);
        assert_eq!(
            prepared.classification.decision,
            StartupDecision11f::Proceed
        );
        assert!(!rr.join("peer-identity.json").exists());
    }

    #[test]
    fn peer_tls_check_applies_oq3_when_mode_unset() {
        let data = tempfile::tempdir().expect("tempdir");
        let empty = data.path().join("empty-raft-check");
        let cfg_empty = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--data-dir",
            empty.to_str().unwrap(),
            "--initial-peers",
            "0=127.0.0.1:7000",
            "--peer-tls-check",
        ]);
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
        let cfg_legacy = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--data-dir",
            legacy.to_str().unwrap(),
            "--initial-peers",
            "0=127.0.0.1:7000",
            "--peer-tls-check",
        ]);
        let report =
            run_peer_tls_check_at(&cfg_legacy, fixture_now()).expect("legacy check defaults off");
        assert_eq!(report.mode, PeerTlsMode::Off);
        assert!(report.identity.is_none());
        assert!(!rr.join("peer-identity.json").exists());
    }

    #[test]
    fn reload_refuses_mismatched_pair_empty_bundle_and_wrong_node_keeping_old_gen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let gen1 = dir.path().join("gen1");
        let gen_mismatch = dir.path().join("gen-mismatch");
        let gen_empty_ca = dir.path().join("gen-empty-ca");
        let gen_wrong_node = dir.path().join("gen-wrong-node");
        let gen2 = dir.path().join("gen2");
        for d in [&gen1, &gen_mismatch, &gen_empty_ca, &gen_wrong_node, &gen2] {
            std::fs::create_dir_all(d).unwrap();
        }
        let src = cluster_fixture_dir();
        let copy_mode = |from: &str, to: &Path, is_key: bool| {
            std::fs::copy(src.join(from), to).unwrap();
            #[cfg(unix)]
            if is_key {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(to, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
        };

        // gen1: valid node-0
        copy_mode("node-0.pem", &gen1.join("cert.pem"), false);
        copy_mode("node-0-key.pem", &gen1.join("key.pem"), true);
        copy_mode("ca.pem", &gen1.join("ca.pem"), false);

        // gen_mismatch: node-0 cert + node-1 key
        copy_mode("node-0.pem", &gen_mismatch.join("cert.pem"), false);
        copy_mode("node-1-key.pem", &gen_mismatch.join("key.pem"), true);
        copy_mode("ca.pem", &gen_mismatch.join("ca.pem"), false);

        // gen_empty_ca: empty CA file
        copy_mode("node-0.pem", &gen_empty_ca.join("cert.pem"), false);
        copy_mode("node-0-key.pem", &gen_empty_ca.join("key.pem"), true);
        std::fs::write(gen_empty_ca.join("ca.pem"), "").unwrap();

        // gen_wrong_node: valid node-1 cert + key (node expects 0)
        copy_mode("node-1.pem", &gen_wrong_node.join("cert.pem"), false);
        copy_mode("node-1-key.pem", &gen_wrong_node.join("key.pem"), true);
        copy_mode("ca.pem", &gen_wrong_node.join("ca.pem"), false);

        // gen2: valid node-0 with extra trailing newline/comment-free copy of same CA
        copy_mode("node-0.pem", &gen2.join("cert.pem"), false);
        copy_mode("node-0-key.pem", &gen2.join("key.pem"), true);
        copy_mode("ca.pem", &gen2.join("ca.pem"), false);

        #[cfg(unix)]
        {
            let link = dir.path().join("current");
            std::os::unix::fs::symlink(&gen1, &link).unwrap();
            let switch_link = |target: &Path| {
                let tmp_link = dir.path().join("current.tmp");
                let _ = std::fs::remove_file(&tmp_link);
                std::os::unix::fs::symlink(target, &tmp_link).unwrap();
                std::fs::rename(&tmp_link, &link).unwrap();
            };

            let data_dir = dir.path().join("data");
            let make_cfg = |reload_secs: &str| {
                parse_config_isolated([
                    "opendb-node",
                    "--node-id=0",
                    "--data-dir",
                    data_dir.to_str().unwrap(),
                    "--peer-tls-mode=permissive",
                    "--cluster-name=prod-cluster",
                    "--peer-tls-reload-secs",
                    reload_secs,
                    "--peer-tls-cert",
                    link.join("cert.pem").to_str().unwrap(),
                    "--peer-tls-key",
                    link.join("key.pem").to_str().unwrap(),
                    "--peer-tls-ca",
                    link.join("ca.pem").to_str().unwrap(),
                ])
            };

            let cfg = make_cfg("30");
            let prepared = prepare_peer_tls_startup_at(&cfg, fixture_now()).expect("startup ok");
            let rt = prepared.runtime;
            assert_eq!(rt.material_generation(), 1);
            assert!(rt.trust_cutoff_bound_secs().is_some());

            // Mismatched pair refused, gen 1 stays serving.
            switch_link(&gen_mismatch);
            assert_eq!(
                reload_once_at(&cfg, &rt, fixture_now(), None),
                ReloadOutcome::Unchanged
            );
            assert_eq!(rt.material_generation(), 1);
            assert!(rt.check_local_material_usable(fixture_now()).is_ok());
            assert_eq!(rt.trust_cutoff_bound_secs(), None);
            let st = rt.build_status(
                opendb_consensus::peer_tls::PeerAdmissionSnapshot::default(),
                &[],
                None,
                tokio::time::Instant::now(),
            );
            assert_eq!(st.reload.last_error.as_deref(), Some("key-mismatch"));
            assert_eq!(st.reload.failures, 1);

            // Empty CA bundle refused, gen 1 stays serving.
            switch_link(&gen_empty_ca);
            assert_eq!(
                reload_once_at(&cfg, &rt, fixture_now(), None),
                ReloadOutcome::Unchanged
            );
            assert_eq!(rt.material_generation(), 1);
            assert!(rt.check_local_material_usable(fixture_now()).is_ok());
            let st = rt.build_status(
                opendb_consensus::peer_tls::PeerAdmissionSnapshot::default(),
                &[],
                None,
                tokio::time::Instant::now(),
            );
            assert_eq!(st.reload.failures, 2);

            // Wrong node ID refused, gen 1 stays serving.
            switch_link(&gen_wrong_node);
            assert_eq!(
                reload_once_at(&cfg, &rt, fixture_now(), None),
                ReloadOutcome::Unchanged
            );
            assert_eq!(rt.material_generation(), 1);
            assert!(rt.check_local_material_usable(fixture_now()).is_ok());
            let st = rt.build_status(
                opendb_consensus::peer_tls::PeerAdmissionSnapshot::default(),
                &[],
                None,
                tokio::time::Instant::now(),
            );
            assert_eq!(st.reload.last_error.as_deref(), Some("node-id-mismatch"));
            assert_eq!(st.reload.failures, 3);

            // Pointer swap DURING read is discarded (F-7).
            switch_link(&gen1);
            let swap_hook = || {
                let tmp_link = dir.path().join("current.tmp");
                let _ = std::fs::remove_file(&tmp_link);
                std::os::unix::fs::symlink(&gen2, &tmp_link).unwrap();
                std::fs::rename(&tmp_link, &link).unwrap();
            };
            assert_eq!(
                reload_once_at(&cfg, &rt, fixture_now(), Some(&swap_hook)),
                ReloadOutcome::DiscardedPointerSwap
            );
            assert_eq!(rt.material_generation(), 1);

            // Valid reload clears last_error and restores trust_cutoff_bound_secs.
            assert_eq!(
                reload_once_at(&cfg, &rt, fixture_now(), None),
                ReloadOutcome::Unchanged
            );
            assert!(rt.trust_cutoff_bound_secs().is_some());

            // Polling disabled (`0`) reports unknown cutoff (`null`).
            let cfg_no_poll = make_cfg("0");
            let prepared_no_poll =
                prepare_peer_tls_startup_at(&cfg_no_poll, fixture_now()).expect("no-poll startup");
            assert_eq!(prepared_no_poll.runtime.trust_cutoff_bound_secs(), None);

            // Out-of-range reload secs (> 300) refused before touching data dir.
            let cfg_bad = make_cfg("301");
            assert!(prepare_peer_tls_startup_at(&cfg_bad, fixture_now()).is_err());
            assert!(run_peer_tls_check_at(&cfg_bad, fixture_now()).is_err());
        }
    }
}
