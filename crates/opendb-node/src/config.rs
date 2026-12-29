use crate::pgwire::TlsMode;
use clap::Parser;
use opendb_common::{OpenDbError, OpenDbResult};
use opendb_consensus::root_range::{
    DEFAULT_SNAPSHOT_KEEP_LOGS, DEFAULT_SNAPSHOT_LOG_THRESHOLD,
    DEFAULT_SNAPSHOT_TRANSFER_TIMEOUT_SECS, MAX_SNAPSHOT_CHUNK_BYTES, OpenDbRaftNodeId,
    RootRangeAuthority, RootRangePeer, SnapshotConfig,
};
use std::{
    collections::{BTreeMap, HashSet},
    net::SocketAddr,
    path::PathBuf,
};

const DEFAULT_ADVERTISE_ADDR: &str = "127.0.0.1:7000";
pub const ADMIN_ADDR_ENV: &str = "OPENDB_ADMIN_ADDR";
pub const DEFAULT_ADMIN_ADDR: &str = "127.0.0.1:7300";
pub const ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV: &str =
    "OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE";

#[derive(Clone, Debug, Parser)]
#[command(name = "opendb-node", about = "OpenDB node")]
pub struct NodeConfig {
    #[arg(long, env = "OPENDB_NODE_ID", value_parser = parse_node_id)]
    pub node_id: u64,

    #[arg(long, env = "OPENDB_DATA_DIR", default_value = "/var/lib/opendb")]
    pub data_dir: PathBuf,

    #[arg(long, env = "OPENDB_PGWIRE_ADDR", default_value = "0.0.0.0:5432")]
    pub pgwire_addr: SocketAddr,

    /// Certificate chain presented to a peer that asks for TLS, leaf first.
    #[arg(long, env = "OPENDB_PGWIRE_TLS_CERT")]
    pub pgwire_tls_cert: Option<PathBuf>,

    /// Private key of that leaf: one unencrypted PEM block, owner-readable only.
    #[arg(long, env = "OPENDB_PGWIRE_TLS_KEY")]
    pub pgwire_tls_key: Option<PathBuf>,

    /// `allow` admits a plaintext startup packet, `require` refuses it.
    #[arg(
        long,
        env = "OPENDB_PGWIRE_TLS_MODE",
        default_value = "allow",
        value_parser = parse_pgwire_tls_mode
    )]
    pub pgwire_tls_mode: TlsMode,

    /// JSON secret of SCRAM verifiers, at most 1 MiB and owner-readable only.
    /// Required: the node refuses to start without a valid file.
    #[arg(long, env = "OPENDB_PGWIRE_VERIFIER_FILE")]
    pub pgwire_verifier_file: Option<PathBuf>,

    #[arg(long, env = "OPENDB_HEALTH_ADDR", default_value = "0.0.0.0:8080")]
    pub health_addr: SocketAddr,

    #[arg(long, env = ADMIN_ADDR_ENV, default_value = DEFAULT_ADMIN_ADDR)]
    pub admin_addr: SocketAddr,

    #[arg(long, env = "OPENDB_INTERNAL_ADDR", default_value = "0.0.0.0:7000")]
    pub internal_addr: SocketAddr,

    /// Advertised peer address (D-22), distinct from the bind address
    /// (`internal_addr`). `None` means the flag/env was absent; an
    /// explicit value equal to the default is preserved as `Some`
    /// (rev2 point 2: absence is a sentinel distinct from the value).
    #[arg(long, env = "OPENDB_ADVERTISE_ADDR")]
    pub advertise_addr: Option<String>,

    #[arg(long, env = "OPENDB_INITIAL_PEERS", value_parser = parse_initial_peers_value, default_value = "")]
    pub initial_peers: InitialPeers,

    #[arg(long, env = "OPENDB_BOOTSTRAP_NODE_ID", default_value_t = 0)]
    pub bootstrap_node_id: OpenDbRaftNodeId,

    /// Join an existing Raft cluster as a learner (design §8.4, lot 09g):
    /// `OPENDB_INITIAL_PEERS` names the existing cluster's genesis/bootstrap
    /// peers (self is not required and is never inserted into
    /// `bootstrap_replica_node_ids`), and `initialize_cluster()` is skipped.
    #[arg(long, env = "OPENDB_JOIN", default_value_t = false)]
    pub join: bool,

    /// Production forward switch (enablement design §2.3): `on` is
    /// accepted only on Linux x86_64 in Raft mode with
    /// `OPENDB_PEER_TLS_MODE=strict`; refused before bind otherwise.
    #[arg(long, env = "OPENDB_FORWARD_WRITES", default_value = "")]
    pub forward_writes: String,

    /// Test-only forward switch: honoured only in a `test-forward-auth`
    /// fixture build; the release binary rejects it at startup.
    #[arg(long, env = "OPENDB_TEST_FORWARD_WRITES", default_value = "")]
    pub test_forward_writes: String,

    /// Write deadline `D` in milliseconds (design §3.8).
    #[arg(long, env = "OPENDB_WRITE_DEADLINE_MS", default_value_t = 10000)]
    pub write_deadline_ms: u64,

    /// Bounded unknown-leader discovery window `R` in milliseconds;
    /// zero allows the initial attempt only (design §3.8/§3.10).
    #[arg(long, env = "OPENDB_NOT_LEADER_RETRY_MS", default_value_t = 2000)]
    pub not_leader_retry_ms: u64,

    /// Dedicated forward ingress listen address.
    #[arg(long, env = "OPENDB_FORWARD_ADDR", default_value = "0.0.0.0:7400")]
    pub forward_addr: SocketAddr,

    /// Forward peer map `node_id=host:port,...`; derived from the
    /// initial peers and the forward port when unset.
    #[arg(long, env = "OPENDB_FORWARD_PEERS", value_parser = parse_initial_peers_value, default_value = "")]
    pub forward_peers: InitialPeers,

    /// Master switch for snapshot build-and-send and D-9 operator arm
    /// (design §§9.2, 10.1, D-10; enablement design §2.3): accepted only
    /// in Raft mode with `OPENDB_PEER_TLS_MODE=strict`, or in a fixture
    /// build with `OPENDB_TEST_RAFT_SNAPSHOTS=on`; refused before bind
    /// otherwise.
    #[arg(long, env = "OPENDB_RAFT_SNAPSHOTS", default_value = "")]
    pub raft_snapshots: String,

    /// Test-only snapshot permission switch (design §§9.2, 10.1, D-10):
    /// honoured only in a `test-forward-auth` fixture build; the shipping
    /// binary refuses it at startup.
    #[arg(long, env = "OPENDB_TEST_RAFT_SNAPSHOTS", default_value = "")]
    pub test_raft_snapshots: String,

    /// Committed entries since the last snapshot before requesting a build
    /// (`SnapshotPolicy::LogsSinceLast(N)` once armed in 09f-2; >= 1).
    #[arg(
        long,
        env = "OPENDB_RAFT_SNAPSHOT_LOG_THRESHOLD",
        default_value_t = DEFAULT_SNAPSHOT_LOG_THRESHOLD
    )]
    pub raft_snapshot_log_threshold: u64,

    /// Retained-log + WAL-suffix byte threshold for the application byte
    /// watchdog (0 disables byte requests only).
    #[arg(
        long,
        env = "OPENDB_RAFT_SNAPSHOT_BYTE_THRESHOLD",
        default_value = "256MiB",
        value_parser = parse_byte_size
    )]
    pub raft_snapshot_byte_threshold: u64,

    /// Transfer chunk payload size (1..=MAX_SNAPSHOT_CHUNK_BYTES).
    #[arg(
        long,
        env = "OPENDB_RAFT_SNAPSHOT_CHUNK_BYTES",
        default_value = "1MiB",
        value_parser = parse_byte_size
    )]
    pub raft_snapshot_chunk_bytes: u64,

    /// Hard cap on a single snapshot file size (0 = unlimited).
    #[arg(
        long,
        env = "OPENDB_RAFT_SNAPSHOT_MAX_BYTES",
        default_value = "0",
        value_parser = parse_byte_size
    )]
    pub raft_snapshot_max_bytes: u64,

    /// Entries retained past the snapshot point (`max_in_snapshot_log_to_keep`).
    #[arg(
        long,
        env = "OPENDB_RAFT_SNAPSHOT_KEEP_LOGS",
        default_value_t = DEFAULT_SNAPSHOT_KEEP_LOGS
    )]
    pub raft_snapshot_keep_logs: u64,

    /// Whole-transfer and per-chunk idle timeout in seconds (>= 1).
    #[arg(
        long,
        env = "OPENDB_RAFT_SNAPSHOT_TRANSFER_TIMEOUT_SECS",
        default_value_t = DEFAULT_SNAPSHOT_TRANSFER_TIMEOUT_SECS
    )]
    pub raft_snapshot_transfer_timeout_secs: u64,

    /// Minimum free filesystem bytes required before starting a snapshot
    /// build/receive (design §10.1 UNVERIFIED-6).
    #[arg(
        long,
        env = "OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES",
        default_value = "1GiB",
        value_parser = parse_byte_size
    )]
    pub raft_snapshot_min_free_bytes: u64,

    /// Peer transport TLS mode (`off`, `permissive`, or `strict`). Unset defaults
    /// to `off` with a warning on existing Raft directories and is refused on empty
    /// Raft directories (OQ-3).
    #[arg(long, env = "OPENDB_PEER_TLS_MODE")]
    pub peer_tls_mode: Option<opendb_consensus::peer_tls::PeerTlsMode>,

    /// Enforcement trigger mode for `strict` peer TLS (`confirmed` or `immediate`).
    /// `immediate` is accepted only when `OPENDB_PEER_TLS_MODE=strict` (§7).
    #[arg(
        long,
        env = "OPENDB_PEER_TLS_ENFORCE",
        default_value_t = opendb_consensus::peer_tls::PeerTlsEnforceMode::Confirmed
    )]
    pub peer_tls_enforce: opendb_consensus::peer_tls::PeerTlsEnforceMode,

    /// Acknowledges one recorded fleet regression by its identifier after the
    /// D-15 incident procedure (§7, §10.4).
    #[arg(long, env = "OPENDB_PEER_TLS_ACK_REGRESSION")]
    pub peer_tls_ack_regression: Option<String>,

    /// Cluster name encoded in peer TLS URI SAN identities (§6.2, §7).
    /// Required when `OPENDB_PEER_TLS_MODE` is not `off`.
    #[arg(long, env = "OPENDB_CLUSTER_NAME")]
    pub cluster_name: Option<String>,

    /// Peer TLS certificate chain PEM file (leaf first). Required when mode != `off`.
    #[arg(long, env = "OPENDB_PEER_TLS_CERT")]
    pub peer_tls_cert: Option<PathBuf>,

    /// Peer TLS private key PEM file (one unencrypted block, owner-only). Required when mode != `off`.
    #[arg(long, env = "OPENDB_PEER_TLS_KEY")]
    pub peer_tls_key: Option<PathBuf>,

    /// Peer TLS trusted CA bundle PEM file (1..=16 anchors). Required when mode != `off`.
    #[arg(long, env = "OPENDB_PEER_TLS_CA")]
    pub peer_tls_ca: Option<PathBuf>,

    /// Optional exact pod-name prefix accepted in peer TLS URI SAN identities (§6.2).
    #[arg(long, env = "OPENDB_PEER_TLS_NODE_NAME_PREFIX")]
    pub peer_tls_node_name_prefix: Option<String>,

    /// Peer TLS file reload polling period in seconds (`0` disables file polling
    /// only; the time tick and `SIGHUP` remain). Valid values: `0` or `1..=300` (§7).
    #[arg(
        long,
        env = "OPENDB_PEER_TLS_RELOAD_SECS",
        default_value_t = opendb_consensus::peer_tls::DEFAULT_PEER_TLS_RELOAD_SECS
    )]
    pub peer_tls_reload_secs: u64,

    /// Validate peer TLS settings and material, print identity/fingerprints/validity,
    /// and exit without creating the data directory or binding any socket (§7, §12.3).
    #[arg(long, default_value_t = false)]
    pub peer_tls_check: bool,
}

impl NodeConfig {
    pub fn uses_openraft(&self) -> bool {
        !self.initial_peers.0.is_empty()
    }

    /// Explicitly configured advertised address (any explicitly set
    /// `OPENDB_ADVERTISE_ADDR` value, including one equal to the
    /// default, rev2 point 2), distinct from the bind address
    /// (`internal_addr`): the address a joiner stamps into its outbound
    /// `PeerHello` for D-22 candidate evidence (rev1 point 2). `None`
    /// (flag/env absent or blank) keeps the listen-address fallback.
    /// Never added to the bootstrap peer list.
    pub fn configured_advertise_addr(&self) -> Option<String> {
        self.advertise_addr
            .clone()
            .filter(|value| !value.trim().is_empty())
    }

    /// Advertised address for display: the explicit value when set, the
    /// default otherwise. Display only; precedence lives in
    /// `configured_advertise_addr`.
    pub fn effective_advertise_addr(&self) -> &str {
        match self.advertise_addr.as_deref() {
            Some(value) if !value.trim().is_empty() => value,
            _ => DEFAULT_ADVERTISE_ADDR,
        }
    }

    pub fn root_range_peers(&self) -> Vec<RootRangePeer> {
        self.initial_peers
            .0
            .iter()
            .map(|peer| RootRangePeer {
                node_id: peer.node_id,
                addr: if !self.join && peer.node_id == self.node_id {
                    self.configured_advertise_addr()
                        .unwrap_or_else(|| peer.addr.clone())
                } else {
                    peer.addr.clone()
                },
            })
            .collect()
    }

    pub fn validate_admin_addr(&self) -> OpenDbResult<bool> {
        let allow_remote = allow_unauthenticated_remote_from_env();
        validate_admin_addr(self.admin_addr, allow_remote)?;
        Ok(allow_remote)
    }

    pub fn validate_openraft_runtime(&self) -> OpenDbResult<()> {
        if !self.uses_openraft() {
            if self.join {
                return Err(OpenDbError::InvalidInput(
                    "OPENDB_JOIN / --join requires non-empty OPENDB_INITIAL_PEERS naming the existing cluster"
                        .to_owned(),
                ));
            }
            return Ok(());
        }

        if self.join {
            // Join mode (design §8.4): `initial_peers` names the existing
            // cluster's genesis/bootstrap peers; self is not required to be
            // listed and `initialize_cluster()` is skipped.
            return Ok(());
        }

        if !self
            .initial_peers
            .0
            .iter()
            .any(|peer| peer.node_id == self.node_id)
        {
            return Err(OpenDbError::InvalidInput(format!(
                "node id {} is missing from OPENDB_INITIAL_PEERS",
                self.node_id
            )));
        }

        if !self
            .initial_peers
            .0
            .iter()
            .any(|peer| peer.node_id == self.bootstrap_node_id)
        {
            return Err(OpenDbError::InvalidInput(format!(
                "bootstrap node id {} is missing from OPENDB_INITIAL_PEERS",
                self.bootstrap_node_id
            )));
        }

        Ok(())
    }

    fn parse_switch(value: &str, env: &str) -> OpenDbResult<bool> {
        opendb_consensus::not_leader_retry::parse_on_off(Some(value)).ok_or_else(|| {
            OpenDbError::InvalidInput(format!("{env} must be on or off, got {value:?}"))
        })
    }

    /// Production gate (enablement design §2.3, Q6=A): `OPENDB_FORWARD_WRITES=on`
    /// is accepted iff the platform is accepted (Linux x86_64 only, arm64
    /// evidence missing) AND Raft mode (`--join` counts as Raft mode, Q8)
    /// AND `OPENDB_PEER_TLS_MODE=strict`. Otherwise refused before bind,
    /// naming both variables and the modes/platform found; an unsupported
    /// platform keeps its specific reason and is checked first. The raw
    /// TLS setting is read: the gates run before the TLS mode is resolved,
    /// and an unset mode never resolves to `strict`. The test switch is
    /// unchanged: fixture builds only. The two switches are mutually
    /// exclusive (rev1 point 1): both ingresses share `forward_addr`, so
    /// both-on is refused here, before any bind — never arbitrated by a
    /// bind race. Called before any socket is bound.
    pub fn validate_forwarding_gates(&self) -> OpenDbResult<()> {
        self.validate_forwarding_gates_for(std::env::consts::OS, std::env::consts::ARCH)
    }

    /// Platform-injected forwarding gate (rev1 point 7): OS/architecture
    /// are parameters so the matrix tests every platform cell against an
    /// oracle independent of the host and of the production platform
    /// helper. Production passes the compile-time constants via
    /// [`Self::validate_forwarding_gates`].
    pub fn validate_forwarding_gates_for(&self, os: &str, arch: &str) -> OpenDbResult<()> {
        let master_on = Self::parse_switch(&self.forward_writes, "OPENDB_FORWARD_WRITES")?;
        if master_on {
            if let Err(reason) =
                opendb_consensus::not_leader_retry::validate_forwarding_platform_for(os, arch)
            {
                return Err(OpenDbError::InvalidInput(format!(
                    "OPENDB_FORWARD_WRITES=on is refused: {reason}"
                )));
            }
            let raft_mode_strict = self.uses_openraft()
                && matches!(
                    self.peer_tls_mode,
                    Some(opendb_consensus::peer_tls::PeerTlsMode::Strict)
                );
            if !raft_mode_strict {
                let found_tls_mode = match self.peer_tls_mode {
                    Some(mode) => mode.as_str(),
                    None => "unset",
                };
                let found_node_mode = if !self.uses_openraft() {
                    "standalone"
                } else if self.join {
                    "raft (--join)"
                } else {
                    "raft (genesis)"
                };
                let found_platform = format!("{os}-{arch}");
                return Err(OpenDbError::InvalidInput(format!(
                    "OPENDB_FORWARD_WRITES=on is accepted only on Linux x86_64 in Raft mode with OPENDB_PEER_TLS_MODE=strict; found OPENDB_PEER_TLS_MODE={found_tls_mode}, node mode={found_node_mode}, platform={found_platform}"
                )));
            }
        }
        let test_on = Self::parse_switch(&self.test_forward_writes, "OPENDB_TEST_FORWARD_WRITES")?;
        if test_on && !opendb_consensus::TEST_FORWARD_AUTH_ENABLED {
            return Err(OpenDbError::InvalidInput(
                "OPENDB_TEST_FORWARD_WRITES requires a test-forward-auth fixture build".to_owned(),
            ));
        }
        if master_on && test_on {
            return Err(OpenDbError::InvalidInput(
                "OPENDB_FORWARD_WRITES=on and OPENDB_TEST_FORWARD_WRITES=on must not both be on: the production TLS ingress and the fixture ingress share OPENDB_FORWARD_ADDR and cannot run together; enable only one switch"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    /// Whether production forwarding was requested in this process
    /// (`OPENDB_FORWARD_WRITES=on`). Startup-gate acceptance is decided
    /// by [`Self::validate_forwarding_gates`]; this only reports the switch.
    pub fn forward_enabled(&self) -> OpenDbResult<bool> {
        Self::parse_switch(&self.forward_writes, "OPENDB_FORWARD_WRITES")
    }

    /// Whether test forwarding is active in this process (fixture build
    /// plus the test switch on). With forwarding off, no forward socket
    /// is opened (design §3.10).
    #[allow(dead_code)]
    pub fn forward_test_enabled(&self) -> OpenDbResult<bool> {
        Ok(
            Self::parse_switch(&self.test_forward_writes, "OPENDB_TEST_FORWARD_WRITES")?
                && opendb_consensus::TEST_FORWARD_AUTH_ENABLED,
        )
    }

    /// Production gate and knob validation for Raft snapshots (design §§9.2,
    /// 10.1, D-6/D-10; enablement design §2.3). Called before any socket is bound.
    ///
    /// - `OPENDB_TEST_RAFT_SNAPSHOTS=on` is honoured only in
    ///   `test-forward-auth` fixture builds; shipping builds refuse it.
    /// - `OPENDB_RAFT_SNAPSHOTS=on` is accepted iff (Raft mode — `--join`
    ///   counts as Raft mode, decision Q8 — AND `OPENDB_PEER_TLS_MODE=strict`)
    ///   OR (fixture build AND `OPENDB_TEST_RAFT_SNAPSHOTS=on`); otherwise it
    ///   is refused before bind, naming both variables and the mode found.
    ///   The raw TLS setting is read: the gates run before the TLS mode is
    ///   resolved, and an unset mode never resolves to `strict`.
    /// - `snapshots_permitted` stays the fixture permission (test switch in a
    ///   fixture build); production permission is evaluated at runtime.
    ///   `build_armed` is the master switch.
    /// - Invalid numeric knobs (zero log threshold, zero transfer timeout, or
    ///   chunk size outside `1..=MAX_SNAPSHOT_CHUNK_BYTES`) fail before bind.
    pub fn validate_snapshot_gates(&self) -> OpenDbResult<SnapshotConfig> {
        let test_switch =
            Self::parse_switch(&self.test_raft_snapshots, "OPENDB_TEST_RAFT_SNAPSHOTS")?;
        let master_switch = Self::parse_switch(&self.raft_snapshots, "OPENDB_RAFT_SNAPSHOTS")?;

        if test_switch && !opendb_consensus::TEST_FORWARD_AUTH_ENABLED {
            return Err(OpenDbError::InvalidInput(
                "OPENDB_TEST_RAFT_SNAPSHOTS requires a test-forward-auth fixture build".to_owned(),
            ));
        }
        let snapshots_permitted = test_switch && opendb_consensus::TEST_FORWARD_AUTH_ENABLED;
        if master_switch {
            let raft_mode_strict = self.uses_openraft()
                && matches!(
                    self.peer_tls_mode,
                    Some(opendb_consensus::peer_tls::PeerTlsMode::Strict)
                );
            let fixture_path = opendb_consensus::TEST_FORWARD_AUTH_ENABLED && test_switch;
            if !(raft_mode_strict || fixture_path) {
                let found_tls_mode = match self.peer_tls_mode {
                    Some(mode) => mode.as_str(),
                    None => "unset",
                };
                let found_node_mode = if !self.uses_openraft() {
                    "standalone"
                } else if self.join {
                    "raft (--join)"
                } else {
                    "raft (genesis)"
                };
                return Err(OpenDbError::InvalidInput(format!(
                    "OPENDB_RAFT_SNAPSHOTS=on is accepted only in Raft mode with OPENDB_PEER_TLS_MODE=strict, or in a fixture build with OPENDB_TEST_RAFT_SNAPSHOTS=on; found OPENDB_PEER_TLS_MODE={found_tls_mode}, node mode={found_node_mode}"
                )));
            }
        }

        if self.raft_snapshot_log_threshold == 0 {
            return Err(OpenDbError::InvalidInput(
                "OPENDB_RAFT_SNAPSHOT_LOG_THRESHOLD must be >= 1".to_owned(),
            ));
        }
        if self.raft_snapshot_chunk_bytes == 0
            || self.raft_snapshot_chunk_bytes > MAX_SNAPSHOT_CHUNK_BYTES as u64
        {
            return Err(OpenDbError::InvalidInput(format!(
                "OPENDB_RAFT_SNAPSHOT_CHUNK_BYTES must be between 1 and {MAX_SNAPSHOT_CHUNK_BYTES}, got {}",
                self.raft_snapshot_chunk_bytes
            )));
        }
        if self.raft_snapshot_transfer_timeout_secs == 0 {
            return Err(OpenDbError::InvalidInput(
                "OPENDB_RAFT_SNAPSHOT_TRANSFER_TIMEOUT_SECS must be >= 1".to_owned(),
            ));
        }

        let chunk_bytes = usize::try_from(self.raft_snapshot_chunk_bytes).map_err(|_| {
            OpenDbError::InvalidInput(format!(
                "OPENDB_RAFT_SNAPSHOT_CHUNK_BYTES {} exceeds platform usize",
                self.raft_snapshot_chunk_bytes
            ))
        })?;
        let config = SnapshotConfig {
            snapshots_permitted,
            build_armed: master_switch,
            log_threshold: self.raft_snapshot_log_threshold,
            byte_threshold: self.raft_snapshot_byte_threshold,
            chunk_bytes,
            max_bytes: self.raft_snapshot_max_bytes,
            keep_logs: self.raft_snapshot_keep_logs,
            transfer_timeout_secs: self.raft_snapshot_transfer_timeout_secs,
            min_free_bytes: self.raft_snapshot_min_free_bytes,
            binary_version: env!("CARGO_PKG_VERSION").to_owned(),
        };
        config.validate()?;
        Ok(config)
    }

    /// Whether test snapshot mode is active in this process (fixture build
    /// plus `OPENDB_TEST_RAFT_SNAPSHOTS=on`), serialized as
    /// `snapshotTestMode` on `/status` (design §10.1, D-10).
    #[allow(dead_code)]
    pub fn snapshot_test_enabled(&self) -> OpenDbResult<bool> {
        Ok(
            Self::parse_switch(&self.test_raft_snapshots, "OPENDB_TEST_RAFT_SNAPSHOTS")?
                && opendb_consensus::TEST_FORWARD_AUTH_ENABLED,
        )
    }

    /// Forward ingress address per peer node id: explicit
    /// `OPENDB_FORWARD_PEERS` when set, otherwise each initial peer's
    /// host with this node's forward port.
    #[allow(dead_code)]
    pub fn forward_peers(&self) -> Vec<(OpenDbRaftNodeId, String)> {
        if !self.forward_peers.0.is_empty() {
            return self
                .forward_peers
                .0
                .iter()
                .map(|peer| (peer.node_id, peer.addr.clone()))
                .collect();
        }
        let port = self.forward_addr.port();
        self.initial_peers
            .0
            .iter()
            .map(|peer| (peer.node_id, forward_peer_host_with_port(&peer.addr, port)))
            .collect()
    }

    /// Refuses a bracketed non-IP host in the forward peer map
    /// (enablement design §2.7 item 5): brackets are only valid for IP
    /// literals, so `[host]:7400` can never be dialed as written.
    /// Covers the explicit `OPENDB_FORWARD_PEERS` entries and, when no
    /// explicit map is set, the addresses derived from the initial peers.
    pub fn validate_forward_peers(&self) -> OpenDbResult<()> {
        for (node_id, addr) in self.forward_peers() {
            if let Some(host) = bracketed_non_ip_host(&addr) {
                return Err(OpenDbError::InvalidInput(format!(
                    "forward peer address for node {node_id} has bracketed non-IP host {host:?}: {addr:?} (brackets are only valid for IP literals)"
                )));
            }
        }
        Ok(())
    }

    /// Explicit `OPENDB_FORWARD_PEERS` map (if configured).
    #[allow(dead_code)]
    pub fn explicit_forward_peers(&self) -> BTreeMap<OpenDbRaftNodeId, String> {
        self.forward_peers
            .0
            .iter()
            .map(|peer| (peer.node_id, peer.addr.clone()))
            .collect()
    }

    pub fn root_range_authority(&self) -> OpenDbResult<RootRangeAuthority> {
        if self.initial_peers.0.is_empty() {
            return Ok(RootRangeAuthority::Standalone);
        }

        let leader = self
            .initial_peers
            .0
            .iter()
            .find(|peer| peer.node_id == self.bootstrap_node_id)
            .ok_or_else(|| {
                OpenDbError::InvalidInput(format!(
                    "bootstrap node id {} is missing from OPENDB_INITIAL_PEERS",
                    self.bootstrap_node_id
                ))
            })?;

        if !self
            .initial_peers
            .0
            .iter()
            .any(|peer| peer.node_id == self.node_id)
        {
            return Err(OpenDbError::InvalidInput(format!(
                "node id {} is missing from OPENDB_INITIAL_PEERS",
                self.node_id
            )));
        }

        if self.node_id == self.bootstrap_node_id {
            Ok(RootRangeAuthority::leader(self.node_id))
        } else {
            Ok(RootRangeAuthority::follower(
                self.bootstrap_node_id,
                Some(leader.addr.clone()),
            ))
        }
    }
}

pub fn allow_unauthenticated_remote_from_env() -> bool {
    matches!(
        std::env::var(ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV).as_deref(),
        Ok("true")
    )
}

pub fn admin_addr_refused_error(addr: SocketAddr) -> OpenDbError {
    OpenDbError::InvalidInput(format!(
        "refusing to bind unauthenticated admin listener on non-loopback address {addr} \
         ({ADMIN_ADDR_ENV}): set {ADMIN_ADDR_ENV} to a loopback address such as \
         {DEFAULT_ADMIN_ADDR}, or set {ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV}=true \
         (unsafe, test-only)"
    ))
}

pub fn validate_admin_addr(
    addr: SocketAddr,
    allow_unauthenticated_remote: bool,
) -> OpenDbResult<()> {
    if addr.ip().is_loopback() {
        return Ok(());
    }

    if allow_unauthenticated_remote {
        tracing::warn!(
            %addr,
            admin_addr_env = ADMIN_ADDR_ENV,
            escape_hatch_env = ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV,
            "allowing unauthenticated admin listener on non-loopback address via unsafe \
             test-only escape hatch ({ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV}=true)"
        );
        return Ok(());
    }

    Err(admin_addr_refused_error(addr))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InitialPeer {
    pub node_id: OpenDbRaftNodeId,
    pub addr: String,
}

/// Replaces the port component of a Raft peer address (`host:port`,
/// `[ipv6]:port`, bare `host`, `[ipv6]`, or bare IPv6/IPv4 literal) with
/// `forward_port` (§11.2).
///
/// Uses `std::net::SocketAddr` / `std::net::IpAddr` so bare IPv6 addresses
/// (including `::1` and `::1:7000`, which is a valid RFC 3986 IPv6 literal)
/// are bracketed instead of silently split at their last colon.
pub fn forward_peer_host_with_port(addr: &str, forward_port: u16) -> String {
    if let Ok(mut sock) = addr.parse::<std::net::SocketAddr>() {
        sock.set_port(forward_port);
        return sock.to_string();
    }
    if let Ok(ip) = addr.parse::<std::net::IpAddr>() {
        return std::net::SocketAddr::new(ip, forward_port).to_string();
    }
    if let Some((inner, rest)) = addr.strip_prefix('[').and_then(|s| s.split_once(']'))
        && (rest.is_empty()
            || (rest.starts_with(':') && rest[1..].bytes().all(|b| b.is_ascii_digit())))
    {
        if let Ok(ip) = inner.parse::<std::net::IpAddr>() {
            return std::net::SocketAddr::new(ip, forward_port).to_string();
        }
        return format!("[{inner}]:{forward_port}");
    }
    if let Some((host, _)) = addr.split_once(':')
        && !host.contains(':')
        && !addr[host.len() + 1..].contains(':')
    {
        return format!("{host}:{forward_port}");
    }
    if addr.contains(':') {
        format!("[{addr}]:{forward_port}")
    } else {
        format!("{addr}:{forward_port}")
    }
}

/// Returns the host inside a bracketed `[...]` prefix when it is not an
/// IP literal (enablement design §2.7 item 5). Bare and unbracketed
/// addresses return `None`.
pub fn bracketed_non_ip_host(addr: &str) -> Option<&str> {
    let inner = addr.strip_prefix('[')?.split(']').next()?;
    (!inner.is_empty() && inner.parse::<std::net::IpAddr>().is_err()).then_some(inner)
}

/// Resolves the leader's forward ingress address (§11.2):
/// explicit `OPENDB_FORWARD_PEERS` entries take precedence over the current
/// effective membership address combined with `forward_port`.
/// A bracketed non-IP host resolves to `None` (refused, never dialed).
pub fn resolve_forward_peer_addr(
    leader_id: OpenDbRaftNodeId,
    membership_addr: Option<&str>,
    forward_port: u16,
    explicit: &BTreeMap<OpenDbRaftNodeId, String>,
) -> Option<String> {
    let resolved = match explicit.get(&leader_id) {
        Some(addr) => addr.clone(),
        None => forward_peer_host_with_port(membership_addr?, forward_port),
    };
    (bracketed_non_ip_host(&resolved).is_none()).then_some(resolved)
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct InitialPeers(pub Vec<InitialPeer>);

/// The transport policy one listener applies to a plaintext startup packet, as
/// the operator selected it.
fn parse_pgwire_tls_mode(value: &str) -> Result<TlsMode, String> {
    match value {
        "allow" => Ok(TlsMode::Allow),
        "require" => Ok(TlsMode::Require),
        _ => Err(format!(
            "pgwire TLS mode {value:?} must be allow or require"
        )),
    }
}

fn parse_initial_peers_value(value: &str) -> Result<InitialPeers, String> {
    parse_initial_peers(value).map(InitialPeers)
}

/// Parse a non-negative byte size supporting bare unsigned integers and
/// IEC/binary suffixes (`B`, `KiB`, `MiB`, `GiB`, `TiB`, `K`, `M`, `G`, `T`).
fn parse_byte_size(value: &str) -> Result<u64, String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err("byte size must not be empty".to_owned());
    }
    let digit_end = trimmed
        .bytes()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    if digit_end == 0 {
        return Err(format!(
            "byte size {value:?} must start with an unsigned integer"
        ));
    }
    let number: u64 = trimmed[..digit_end]
        .parse()
        .map_err(|err| format!("byte size {value:?} is not a valid u64: {err}"))?;
    let suffix = &trimmed[digit_end..];
    let multiplier: u64 = match suffix {
        "" | "B" | "b" => 1,
        "KiB" | "K" | "k" => 1024,
        "MiB" | "M" | "m" => 1024 * 1024,
        "GiB" | "G" | "g" => 1024 * 1024 * 1024,
        "TiB" | "T" | "t" => 1024 * 1024 * 1024 * 1024,
        _ => {
            return Err(format!(
                "byte size {value:?} has unsupported unit {suffix:?}; use bytes or KiB/MiB/GiB/TiB"
            ));
        }
    };
    number
        .checked_mul(multiplier)
        .ok_or_else(|| format!("byte size {value:?} overflows u64"))
}

fn parse_node_id(value: &str) -> Result<u64, String> {
    if !value.is_empty() && value.chars().all(|character| character.is_ascii_digit()) {
        return value
            .parse()
            .map_err(|error| format!("node id {value:?} is not a valid u64: {error}"));
    }

    let Some((pod_name, ordinal)) = value.rsplit_once('-') else {
        return Err(format!(
            "node id {value:?} must be an unsigned integer or a pod name ending in a numeric ordinal"
        ));
    };

    if pod_name.is_empty()
        || ordinal.is_empty()
        || !ordinal.chars().all(|character| character.is_ascii_digit())
        || !is_valid_pod_name_prefix(pod_name)
    {
        return Err(format!(
            "node id {value:?} must be an unsigned integer or a pod name ending in a numeric ordinal"
        ));
    }

    ordinal
        .parse()
        .map_err(|error| format!("node id ordinal in {value:?} is not a valid u64: {error}"))
}

fn is_valid_pod_name_prefix(value: &str) -> bool {
    let bytes = value.as_bytes();

    let (Some(first), Some(last)) = (bytes.first(), bytes.last()) else {
        return false;
    };

    is_lowercase_alphanumeric(*first)
        && is_lowercase_alphanumeric(*last)
        && bytes
            .iter()
            .all(|byte| is_lowercase_alphanumeric(*byte) || *byte == b'-')
}

fn is_lowercase_alphanumeric(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit()
}

fn parse_initial_peers(value: &str) -> Result<Vec<InitialPeer>, String> {
    let value = value.trim();
    if value.is_empty() {
        return Ok(Vec::new());
    }

    let mut seen = HashSet::new();
    let mut peers = Vec::new();

    for entry in value.split(',') {
        let entry = entry.trim();
        let Some((node_id, addr)) = entry.split_once('=') else {
            return Err(format!(
                "initial peer {entry:?} must use node_id=host:port syntax"
            ));
        };
        if node_id.is_empty() || addr.is_empty() {
            return Err(format!(
                "initial peer {entry:?} must include both node id and address"
            ));
        }
        let node_id: OpenDbRaftNodeId = node_id
            .parse()
            .map_err(|error| format!("initial peer node id {node_id:?} is invalid: {error}"))?;
        if !seen.insert(node_id) {
            return Err(format!(
                "initial peer node id {node_id} is declared more than once"
            ));
        }
        peers.push(InitialPeer {
            node_id,
            addr: addr.to_string(),
        });
    }

    Ok(peers)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use opendb_consensus::root_range::RootRangeAuthority;
    use std::{
        env,
        ffi::OsString,
        panic,
        path::Path,
        sync::{
            Arc, Barrier, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    /// Runs `test` while holding `ENV_LOCK`, so the closure can read the
    /// process environment without racing another test that parses `NodeConfig`
    /// or mutates `OPENDB_*` variables.
    ///
    /// `ENV_LOCK` is a non-reentrant `std::sync::Mutex`: the closure must NOT
    /// call `with_env_lock`, `with_env_var`, `with_env_overrides`,
    /// `parse_config_isolated` or `try_parse_config_isolated` — any of them
    /// would deadlock trying to re-acquire the same lock. Use exactly one of
    /// these helpers per test, never nest them; to parse while already
    /// holding the lock, call the lock-free `try_parse_config_isolated_locked`.
    ///
    /// A panic inside any of these helpers poisons `ENV_LOCK`; the lock is
    /// recovered with `PoisonError::into_inner` so one panicking test does not
    /// fail every other env-touching test in the process.
    pub(crate) fn with_env_lock<R>(test: impl FnOnce() -> R) -> R {
        let _lock = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        test()
    }

    /// Restores every scrubbed `OPENDB_*` variable when dropped, so a panic
    /// inside the clap parse cannot permanently lose process environment
    /// variables for the rest of the test process (ODB-RAFT-23 review r1 P1).
    struct ScrubbedEnv {
        saved: Vec<(OsString, OsString)>,
    }

    impl ScrubbedEnv {
        /// Removes every `OPENDB_*` variable from the process environment and
        /// returns a guard that puts them back on drop. Callers must hold
        /// `ENV_LOCK` for the guard's whole lifetime.
        fn scrub() -> Self {
            let saved: Vec<(OsString, OsString)> = env::vars_os()
                .filter(|(key, _)| key.to_str().is_some_and(|key| key.starts_with("OPENDB_")))
                .collect();
            // SAFETY: This test helper serializes process environment mutation
            // with ENV_LOCK; the guard restores every removed variable on drop,
            // on both the normal and the unwinding path.
            unsafe {
                for (key, _) in &saved {
                    env::remove_var(key);
                }
            }
            Self { saved }
        }
    }

    impl Drop for ScrubbedEnv {
        fn drop(&mut self) {
            // SAFETY: same serialization as `scrub`; the caller still holds
            // ENV_LOCK when the guard drops.
            unsafe {
                for (key, value) in self.saved.drain(..) {
                    env::set_var(key, value);
                }
            }
        }
    }

    /// Lock-free inner parse for callers that already hold `ENV_LOCK`:
    /// scrubs every `OPENDB_*` variable (restored on drop, including on
    /// panic) and parses. Must only be called while `ENV_LOCK` is held —
    /// it takes no lock itself, so calling it unlocked would race other
    /// env-mutating tests (ODB-RAFT-23 review r2 P2).
    fn try_parse_config_isolated_locked<I, T>(args: I) -> Result<NodeConfig, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString> + Clone,
    {
        let _scrubbed = ScrubbedEnv::scrub();
        NodeConfig::try_parse_from(args)
    }

    /// Parses a `NodeConfig` from `args` with the process environment at rest:
    /// holds `ENV_LOCK`, temporarily removes every `OPENDB_*` variable so a
    /// concurrent env-mutating test cannot leak a value into the clap parse
    /// (ODB-RAFT-23), then restores them before releasing the lock — including
    /// when the parse panics, via the `ScrubbedEnv` drop guard.
    ///
    /// Tests that set their own `OPENDB_*` overrides keep using
    /// `with_env_var` / `with_env_overrides`, which hold the same lock. Do
    /// not call these helpers while already holding `ENV_LOCK` (the mutex is
    /// not reentrant); use `try_parse_config_isolated_locked` instead.
    pub(crate) fn try_parse_config_isolated<I, T>(args: I) -> Result<NodeConfig, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString> + Clone,
    {
        with_env_lock(|| try_parse_config_isolated_locked(args))
    }

    /// `try_parse_config_isolated` for tests that expect the parse to succeed.
    pub(crate) fn parse_config_isolated<I, T>(args: I) -> NodeConfig
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString> + Clone,
    {
        try_parse_config_isolated(args).expect("parse config with a scrubbed OPENDB_* environment")
    }

    /// Decrements the stress test's remaining-worker counter when dropped, so
    /// a worker that unwinds (failed assert) still counts down and the mutator
    /// loop below terminates instead of hanging (ODB-RAFT-23 review r3 P2).
    struct DecrementOnDrop(Arc<AtomicUsize>);

    impl Drop for DecrementOnDrop {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Stress guard for ODB-RAFT-23: hammers `OPENDB_JOIN` (the variable that
    /// leaked into `root_range_peers_use_advertise_addr_for_self` on CI) under
    /// `ENV_LOCK` while other threads parse through `parse_config_isolated`.
    /// Every parse must see `join == false` and the advertised self address.
    ///
    /// A `Barrier` releases the workers and the mutator at the same instant and
    /// an `AtomicUsize` counter of still-running workers keeps the mutator
    /// cycling until the LAST worker has finished (a stop flag flipped by the
    /// first worker to finish would let lagging workers parse without active
    /// mutation — ODB-RAFT-23 review r2 P3), so the mutation truly overlaps
    /// the parses instead of finishing before some workers start. The mutator
    /// holds `OPENDB_JOIN=true` across a `thread::yield_now()` so the leaked
    /// value is observable for a wide window, not only in the set/remove gap.
    /// Each worker decrements the counter through a `DecrementOnDrop` guard,
    /// so a panicking worker still counts down: the mutator loop is bounded
    /// by a deadline and the worker's panic is re-raised by `join()` instead
    /// of hanging the test (ODB-RAFT-23 review r3 P2).
    #[test]
    fn parses_stay_isolated_while_other_tests_mutate_open_db_env() {
        const WORKERS: usize = 4;
        const PARSES_PER_WORKER: usize = 50;
        // Generous bound for 4 workers x 50 parses under `ENV_LOCK`; only
        // reachable if a worker is stuck, never on a passing run.
        const MUTATOR_DEADLINE: std::time::Duration = std::time::Duration::from_secs(120);

        let barrier = Arc::new(Barrier::new(WORKERS + 1));
        let remaining = Arc::new(AtomicUsize::new(WORKERS));
        let mut workers = Vec::new();
        for _ in 0..WORKERS {
            let barrier = Arc::clone(&barrier);
            let remaining = Arc::clone(&remaining);
            workers.push(std::thread::spawn(move || {
                let _done = DecrementOnDrop(remaining);
                barrier.wait();
                for _ in 0..PARSES_PER_WORKER {
                    let config = parse_config_isolated([
                        "opendb-node",
                        "--node-id=opendb-1",
                        "--advertise-addr=opendb-1.custom-peer:7000",
                        "--initial-peers",
                        "0=opendb-0.opendb-peer:7000,1=placeholder-self:7000",
                    ]);
                    assert!(!config.join, "OPENDB_JOIN leaked into an isolated parse");
                    assert_eq!(
                        config.root_range_peers()[1].addr,
                        "opendb-1.custom-peer:7000",
                        "OPENDB_JOIN leaked and kept placeholder-self:7000 verbatim"
                    );
                }
            }));
        }

        // Mutator: cycle OPENDB_JOIN=true under ENV_LOCK, holding the value
        // across a yield so concurrent unlocked parses would observe it.
        // Runs until every worker has finished its parses (or the deadline
        // expires, which fails the test below instead of hanging).
        barrier.wait();
        let deadline = std::time::Instant::now() + MUTATOR_DEADLINE;
        while remaining.load(Ordering::SeqCst) > 0 && std::time::Instant::now() < deadline {
            with_env_var("OPENDB_JOIN", "true", || {
                std::thread::yield_now();
            });
        }
        assert_eq!(
            remaining.load(Ordering::SeqCst),
            0,
            "stress mutator hit its deadline with workers still running"
        );

        for worker in workers {
            worker.join().expect("isolated parse worker panicked");
        }
    }

    /// Scrubbing guard for ODB-RAFT-23 review r1: an `OPENDB_*` variable that
    /// is already present in the ambient process environment (not set by a
    /// concurrent test) must still be invisible to `parse_config_isolated`,
    /// proving the helper scrubs rather than merely serializing on `ENV_LOCK`.
    ///
    /// Review r2 P2: the whole set / parse / restore sequence runs under a
    /// single `ENV_LOCK` hold via `with_env_var`, which restores the previous
    /// value of `OPENDB_JOIN` through `with_env_overrides`' catch-unwind
    /// restore path — including when the parse panics — so the variable is
    /// never live in the process environment across a lock gap. (The inner
    /// scrub itself is a true `Drop` guard, `ScrubbedEnv`.) The parse goes
    /// through the lock-free inner helper
    /// `try_parse_config_isolated_locked` (nesting `parse_config_isolated`
    /// would deadlock on the non-reentrant mutex).
    #[test]
    fn isolated_parse_scrubs_ambient_open_db_env() {
        with_env_var("OPENDB_JOIN", "true", || {
            let config = try_parse_config_isolated_locked(["opendb-node", "--node-id=1"])
                .expect("parse config with an ambient OPENDB_JOIN=true");

            assert!(
                !config.join,
                "parse_config_isolated must scrub an ambient OPENDB_JOIN=true"
            );
        });
    }

    #[test]
    fn parses_bare_numeric_node_id() {
        assert_eq!(parse_node_id("1").unwrap(), 1);
    }

    #[test]
    fn parses_statefulset_pod_name_node_id() {
        assert_eq!(parse_node_id("opendb-0").unwrap(), 0);
        assert_eq!(parse_node_id("opendb-node-12").unwrap(), 12);
    }

    #[test]
    fn rejects_malformed_node_ids() {
        for value in [
            "opendb",
            "opendb-",
            "opendb-a",
            "-1",
            "--1",
            "opendb--1",
            "foo/bar-1",
            " bad-1",
            "OpenDb-1",
            "opendb_-1",
        ] {
            assert!(parse_node_id(value).is_err(), "{value} should be invalid");
        }
    }

    #[test]
    fn clap_uses_node_id_parser() {
        let config = parse_config_isolated(["opendb-node", "--node-id=opendb-12"]);

        assert_eq!(config.node_id, 12);
    }

    #[test]
    fn clap_uses_node_id_parser_from_env() {
        with_env_var("OPENDB_NODE_ID", "opendb-2", || {
            let config = NodeConfig::try_parse_from(["opendb-node"]).unwrap();

            assert_eq!(config.node_id, 2);
        });
    }

    #[test]
    fn clap_defaults_the_pgwire_tls_policy_to_plaintext() {
        let config = parse_config_isolated(["opendb-node", "--node-id=1"]);

        assert_eq!(config.pgwire_tls_mode, TlsMode::Allow);
        assert_eq!(config.pgwire_tls_cert, None);
        assert_eq!(config.pgwire_tls_key, None);
        assert_eq!(config.pgwire_verifier_file, None);
    }

    #[test]
    fn clap_reads_the_pgwire_tls_pair_and_mode() {
        let config = parse_config_isolated([
            "opendb-node",
            "--node-id=1",
            "--pgwire-tls-cert=/etc/opendb/tls/server-cert.pem",
            "--pgwire-tls-key=/etc/opendb/tls/server-key.pem",
            "--pgwire-tls-mode=require",
        ]);

        assert_eq!(config.pgwire_tls_mode, TlsMode::Require);
        assert_eq!(
            config.pgwire_tls_cert.as_deref(),
            Some(Path::new("/etc/opendb/tls/server-cert.pem"))
        );
        assert_eq!(
            config.pgwire_tls_key.as_deref(),
            Some(Path::new("/etc/opendb/tls/server-key.pem"))
        );
    }

    #[test]
    fn clap_reads_the_pgwire_verifier_file() {
        let config = parse_config_isolated([
            "opendb-node",
            "--node-id=1",
            "--pgwire-verifier-file=/etc/opendb/pgwire/verifiers.json",
        ]);

        assert_eq!(
            config.pgwire_verifier_file.as_deref(),
            Some(Path::new("/etc/opendb/pgwire/verifiers.json"))
        );
    }

    #[test]
    fn clap_reads_the_pgwire_verifier_file_from_env() {
        with_env_var(
            "OPENDB_PGWIRE_VERIFIER_FILE",
            "/run/secrets/verifiers.json",
            || {
                let config = NodeConfig::try_parse_from(["opendb-node", "--node-id=1"]).unwrap();

                assert_eq!(
                    config.pgwire_verifier_file.as_deref(),
                    Some(Path::new("/run/secrets/verifiers.json"))
                );
            },
        );
    }

    #[test]
    fn clap_reads_the_pgwire_tls_mode_from_env() {
        with_env_var("OPENDB_PGWIRE_TLS_MODE", "require", || {
            let config = NodeConfig::try_parse_from(["opendb-node", "--node-id=1"]).unwrap();

            assert_eq!(config.pgwire_tls_mode, TlsMode::Require);
        });
    }

    #[test]
    fn rejects_an_unknown_pgwire_tls_mode() {
        let error =
            try_parse_config_isolated(["opendb-node", "--node-id=1", "--pgwire-tls-mode=on"])
                .expect_err("an unknown mode");

        assert!(
            error.to_string().contains("must be allow or require"),
            "{error}"
        );
    }

    #[test]
    fn parses_initial_peer_list() {
        assert_eq!(
            parse_initial_peers(
                "0=opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000,\
                 1=opendb-1.opendb-peer.opendb-system.svc.cluster.local:7000"
            )
            .unwrap(),
            vec![
                InitialPeer {
                    node_id: 0,
                    addr: "opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000".to_string(),
                },
                InitialPeer {
                    node_id: 1,
                    addr: "opendb-1.opendb-peer.opendb-system.svc.cluster.local:7000".to_string(),
                }
            ]
        );
    }

    #[test]
    fn rejects_malformed_initial_peer_list() {
        for value in [
            "0",
            "0=",
            "=opendb-0:7000",
            "node-0=opendb-0:7000",
            "0=opendb-0:7000,0=opendb-duplicate:7000",
        ] {
            assert!(
                parse_initial_peers(value).is_err(),
                "{value} should be invalid"
            );
        }
    }

    #[test]
    fn derives_root_range_authority_from_static_kube_peers() {
        let peers = "0=opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000,1=opendb-1.opendb-peer.opendb-system.svc.cluster.local:7000,2=opendb-2.opendb-peer.opendb-system.svc.cluster.local:7000";
        let leader = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--initial-peers",
            peers,
            "--bootstrap-node-id=0",
        ]);
        let follower = parse_config_isolated([
            "opendb-node",
            "--node-id=2",
            "--initial-peers",
            peers,
            "--bootstrap-node-id=0",
        ]);

        assert_eq!(
            leader.root_range_authority().unwrap(),
            RootRangeAuthority::leader(0)
        );
        assert_eq!(
            follower.root_range_authority().unwrap(),
            RootRangeAuthority::follower(
                0,
                Some("opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000".to_string())
            )
        );
    }

    #[test]
    fn rejects_multi_node_authority_when_self_is_missing_from_initial_peers() {
        let config = parse_config_isolated([
            "opendb-node",
            "--node-id=9",
            "--initial-peers",
            "0=opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000,1=opendb-1.opendb-peer.opendb-system.svc.cluster.local:7000,2=opendb-2.opendb-peer.opendb-system.svc.cluster.local:7000",
            "--bootstrap-node-id=0",
        ]);

        let result = config.root_range_authority();

        assert!(matches!(
            result,
            Err(OpenDbError::InvalidInput(message))
                if message.contains("node id 9") && message.contains("OPENDB_INITIAL_PEERS")
        ));
    }

    #[test]
    fn rejects_single_peer_config_instead_of_falling_back_to_standalone() {
        let config = parse_config_isolated([
            "opendb-node",
            "--node-id=9",
            "--initial-peers",
            "0=opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000",
            "--bootstrap-node-id=0",
        ]);

        let result = config.root_range_authority();

        assert!(matches!(
            result,
            Err(OpenDbError::InvalidInput(message))
                if message.contains("node id 9") && message.contains("OPENDB_INITIAL_PEERS")
        ));
    }

    #[test]
    fn derives_follower_authority_from_statefulset_pod_name_and_static_peers() {
        let config = parse_config_isolated([
            "opendb-node",
            "--node-id=opendb-2",
            "--initial-peers",
            "0=opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000,1=opendb-1.opendb-peer.opendb-system.svc.cluster.local:7000,2=opendb-2.opendb-peer.opendb-system.svc.cluster.local:7000",
            "--bootstrap-node-id=0",
        ]);

        assert_eq!(
            config.root_range_authority().unwrap(),
            RootRangeAuthority::follower(
                0,
                Some("opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000".to_string())
            )
        );
    }

    #[test]
    fn exposes_root_range_peers_for_openraft_runtime() {
        let config = parse_config_isolated([
            "opendb-node",
            "--node-id=opendb-1",
            "--initial-peers",
            "0=opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000,1=opendb-1.opendb-peer.opendb-system.svc.cluster.local:7000",
        ]);

        assert!(config.uses_openraft());
        assert_eq!(
            config.root_range_peers(),
            vec![
                RootRangePeer {
                    node_id: 0,
                    addr: "opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000".to_string(),
                },
                RootRangePeer {
                    node_id: 1,
                    addr: "opendb-1.opendb-peer.opendb-system.svc.cluster.local:7000".to_string(),
                },
            ]
        );
    }

    #[test]
    fn root_range_peers_use_advertise_addr_for_self() {
        let config = parse_config_isolated([
            "opendb-node",
            "--node-id=opendb-1",
            "--advertise-addr=opendb-1.custom-peer:7000",
            "--initial-peers",
            "0=opendb-0.opendb-peer:7000,1=placeholder-self:7000",
        ]);

        assert_eq!(
            config.root_range_peers(),
            vec![
                RootRangePeer {
                    node_id: 0,
                    addr: "opendb-0.opendb-peer:7000".to_string(),
                },
                RootRangePeer {
                    node_id: 1,
                    addr: "opendb-1.custom-peer:7000".to_string(),
                },
            ]
        );
    }

    #[test]
    fn explicit_advertise_addr_equal_to_default_is_preserved() {
        // Rev2 point 2: absence is a sentinel distinct from the value, so
        // an explicit `--advertise-addr=127.0.0.1:7000` (the default) is
        // configured, while an absent flag stays unconfigured.
        let explicit = parse_config_isolated([
            "opendb-node",
            "--node-id=opendb-1",
            "--advertise-addr=127.0.0.1:7000",
            "--initial-peers",
            "0=opendb-0.opendb-peer:7000,1=placeholder-self:7000",
        ]);
        assert_eq!(
            explicit.configured_advertise_addr(),
            Some("127.0.0.1:7000".to_owned())
        );
        assert_eq!(
            explicit.root_range_peers()[1].addr,
            "127.0.0.1:7000",
            "explicit advertise substitutes the genesis self entry"
        );

        let absent = parse_config_isolated([
            "opendb-node",
            "--node-id=opendb-1",
            "--initial-peers",
            "0=opendb-0.opendb-peer:7000,1=placeholder-self:7000",
        ]);
        assert_eq!(absent.configured_advertise_addr(), None);
        assert_eq!(absent.effective_advertise_addr(), "127.0.0.1:7000");
        assert_eq!(
            absent.root_range_peers()[1].addr,
            "placeholder-self:7000",
            "absent advertise keeps the static self entry verbatim"
        );
    }

    #[test]
    fn validates_bootstrap_node_id_for_openraft_runtime() {
        let config = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--initial-peers",
            "0=opendb-0.opendb-peer:7000,1=opendb-1.opendb-peer:7000",
            "--bootstrap-node-id=9",
        ]);

        let result = config.validate_openraft_runtime();

        assert!(matches!(
            result,
            Err(OpenDbError::InvalidInput(message))
                if message.contains("bootstrap node id 9")
                    && message.contains("OPENDB_INITIAL_PEERS")
        ));
    }

    #[test]
    fn join_mode_accepts_existing_peers_without_self_and_refuses_empty_peers() {
        let existing = "0=opendb-0.peer:7000,1=opendb-1.peer:7000,2=opendb-2.peer:7000";
        let join_cfg = parse_config_isolated([
            "opendb-node",
            "--node-id=3",
            "--join",
            "--initial-peers",
            existing,
        ]);
        assert!(join_cfg.join);
        assert!(join_cfg.uses_openraft());
        join_cfg
            .validate_openraft_runtime()
            .expect("join mode must allow self absent from initial_peers");
        let peers = join_cfg.root_range_peers();
        assert_eq!(
            peers.iter().map(|p| p.node_id).collect::<Vec<_>>(),
            vec![0, 1, 2],
            "join mode must keep existing cluster peers verbatim without inserting self"
        );

        // Non-zero genesis IDs (default bootstrap_node_id=0 absent) are valid in join mode.
        let non_zero_genesis = parse_config_isolated([
            "opendb-node",
            "--node-id=13",
            "--join",
            "--initial-peers",
            "10=host-10:7000,11=host-11:7000,12=host-12:7000",
        ]);
        non_zero_genesis
            .validate_openraft_runtime()
            .expect("join mode does not require default bootstrap_node_id in existing peers");

        // OPENDB_JOIN env var enables join mode.
        with_env_var("OPENDB_JOIN", "true", || {
            let env_cfg = NodeConfig::try_parse_from([
                "opendb-node",
                "--node-id=3",
                "--initial-peers",
                existing,
            ])
            .unwrap();
            assert!(env_cfg.join);
            env_cfg.validate_openraft_runtime().unwrap();
        });

        // Join mode without OPENDB_INITIAL_PEERS is refused.
        let empty_join = parse_config_isolated(["opendb-node", "--node-id=3", "--join"]);
        let err = empty_join
            .validate_openraft_runtime()
            .expect_err("join mode requires non-empty initial_peers");
        assert!(
            err.to_string().contains("OPENDB_INITIAL_PEERS"),
            "unexpected error: {err}"
        );

        // Genesis mode (without --join) still refuses missing self.
        let genesis_missing_self =
            parse_config_isolated(["opendb-node", "--node-id=3", "--initial-peers", existing]);
        assert!(!genesis_missing_self.join);
        assert!(genesis_missing_self.validate_openraft_runtime().is_err());
    }

    #[test]
    fn default_admin_addr_is_loopback() {
        with_env_overrides(
            &[
                (ADMIN_ADDR_ENV, None),
                (ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV, None),
            ],
            || {
                let config = NodeConfig::try_parse_from(["opendb-node", "--node-id=1"]).unwrap();

                assert_eq!(config.admin_addr, DEFAULT_ADMIN_ADDR.parse().unwrap());
                assert!(config.admin_addr.ip().is_loopback());
                assert!(config.validate_admin_addr().is_ok());
            },
        );
    }

    #[test]
    fn accepts_ipv4_and_ipv6_loopback_admin_addresses() {
        for raw in ["127.0.0.1:7300", "127.0.0.2:17300", "[::1]:7300"] {
            let addr: SocketAddr = raw.parse().unwrap();
            let (result, logs) = capture_warn_logs(|| validate_admin_addr(addr, false));
            assert!(result.is_ok(), "{raw} should be accepted");
            assert!(logs.is_empty(), "loopback {raw} should not warn: {logs}");
        }
    }

    #[test]
    fn refuses_non_loopback_admin_addresses_without_escape_hatch() {
        for raw in [
            "0.0.0.0:7300",
            "[::]:7300",
            "192.168.1.10:7300",
            "[::ffff:0.0.0.0]:7300",
            "[::ffff:10.0.0.1]:7300",
            "[::ffff:127.0.0.1]:7300",
        ] {
            let addr: SocketAddr = raw.parse().unwrap();
            let result = validate_admin_addr(addr, false);
            assert!(
                matches!(
                    result,
                    Err(OpenDbError::InvalidInput(message))
                        if message.contains(ADMIN_ADDR_ENV)
                            && message.contains(ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV)
                            && message.contains(&addr.to_string())
                ),
                "{raw} should be refused with variable names"
            );
        }
    }

    #[test]
    fn escape_hatch_requires_explicit_true_and_warns_when_used() {
        with_env_overrides(
            &[
                (ADMIN_ADDR_ENV, Some("0.0.0.0:7300")),
                (ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV, Some("false")),
            ],
            || {
                let config = NodeConfig::try_parse_from(["opendb-node", "--node-id=1"]).unwrap();
                assert!(config.validate_admin_addr().is_err());
            },
        );

        with_env_overrides(
            &[
                (ADMIN_ADDR_ENV, Some("0.0.0.0:7300")),
                (ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV, Some("1")),
            ],
            || {
                let config = NodeConfig::try_parse_from(["opendb-node", "--node-id=1"]).unwrap();
                assert!(config.validate_admin_addr().is_err());
            },
        );

        for raw in ["0.0.0.0:7300", "[::]:7300", "192.168.1.10:7300"] {
            with_env_overrides(
                &[
                    (ADMIN_ADDR_ENV, Some(raw)),
                    (ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV, Some("true")),
                ],
                || {
                    let config =
                        NodeConfig::try_parse_from(["opendb-node", "--node-id=1"]).unwrap();
                    let (result, logs) = capture_warn_logs(|| config.validate_admin_addr());
                    assert!(result.is_ok(), "escape hatch should accept {raw}");
                    assert!(logs.contains("WARN"), "expected WARN log, got: {logs}");
                    assert!(
                        logs.contains(ADMIN_ALLOW_UNAUTHENTICATED_REMOTE_ENV),
                        "expected escape hatch env var in log: {logs}"
                    );
                    assert!(
                        logs.contains(&config.admin_addr.to_string()),
                        "expected address in log: {logs}"
                    );
                },
            );
        }
    }

    #[test]
    fn production_forward_switch_fails_startup_gate() {
        // Enablement design §2.3: standalone OPENDB_FORWARD_WRITES=on is
        // refused before bind on an accepted platform (complete message),
        // and by the platform rule elsewhere (Q6=A). Platform cells are
        // injected (rev1 point 7); expectations are written here, never
        // derived from the production platform helper.
        let config = parse_config_isolated(["opendb-node", "--node-id=0", "--forward-writes=on"]);
        let error = config
            .validate_forwarding_gates_for("linux", "x86_64")
            .expect_err("standalone prod forward refused");
        assert_eq!(
            error.to_string(),
            "invalid input: OPENDB_FORWARD_WRITES=on is accepted only on Linux x86_64 in Raft mode with OPENDB_PEER_TLS_MODE=strict; found OPENDB_PEER_TLS_MODE=unset, node mode=standalone, platform=linux-x86_64",
            "complete refusal message"
        );
        assert_eq!(
            config
                .validate_forwarding_gates_for("linux", "aarch64")
                .expect_err("arm64 prod forward refused by platform rule")
                .to_string(),
            "invalid input: OPENDB_FORWARD_WRITES=on is refused: production forwarding on Linux arm64 is refused: arm64 evidence is missing (Q6 option A)",
            "complete arm64 refusal message"
        );

        // Accepted cell: genesis Raft member with strict TLS.
        let peers_arg = format!("--initial-peers={MATRIX_GENESIS_PEERS}");
        let accepted = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            peers_arg.as_str(),
            "--peer-tls-mode=strict",
            "--forward-writes=on",
        ]);
        accepted
            .validate_forwarding_gates_for("linux", "x86_64")
            .expect("strict Raft genesis forward accepted under §2.3 on Linux x86_64");
        assert_eq!(
            accepted
                .validate_forwarding_gates_for("macos", "x86_64")
                .expect_err("macOS forwarding refused by platform rule")
                .to_string(),
            "invalid input: OPENDB_FORWARD_WRITES=on is refused: production forwarding is supported only on Linux x86_64 (Q6 option A)",
            "complete unsupported-platform refusal message"
        );

        let off = parse_config_isolated(["opendb-node", "--node-id=0"]);
        off.validate_forwarding_gates()
            .expect("forwarding off passes the gate");
        assert!(!off.forward_test_enabled().expect("test flag off"));
    }

    #[cfg(not(feature = "test-forward-auth"))]
    #[test]
    fn test_forward_switch_is_refused_in_the_release_binary() {
        // Design §3.10/§4: the shipped binary rejects the test flag.
        let config =
            parse_config_isolated(["opendb-node", "--node-id=0", "--test-forward-writes=on"]);
        let error = config
            .validate_forwarding_gates()
            .expect_err("fixture build required");
        assert!(
            error.to_string().contains("test-forward-auth"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn forward_peers_derive_from_initial_peers_and_forward_port() {
        let config = parse_config_isolated([
            "opendb-node",
            "--node-id=1",
            "--initial-peers",
            "0=host-a:7000,1=host-b:7000",
            "--forward-addr=0.0.0.0:7401",
        ]);
        assert_eq!(
            config.forward_peers(),
            vec![
                (0, "host-a:7401".to_string()),
                (1, "host-b:7401".to_string()),
            ]
        );
    }

    #[test]
    fn resolve_forward_peer_addr_prefers_explicit_map_over_membership() {
        let mut explicit = BTreeMap::new();
        explicit.insert(0, "override-a:9400".to_string());
        assert_eq!(
            resolve_forward_peer_addr(0, Some("member-a:7000"), 7401, &explicit),
            Some("override-a:9400".to_string())
        );
        assert_eq!(
            resolve_forward_peer_addr(1, Some("member-b:7000"), 7401, &explicit),
            Some("member-b:7401".to_string())
        );
        assert_eq!(
            resolve_forward_peer_addr(2, Some("[::1]:7000"), 7401, &explicit),
            Some("[::1]:7401".to_string())
        );
        assert_eq!(
            resolve_forward_peer_addr(4, Some("::1"), 7401, &explicit),
            Some("[::1]:7401".to_string())
        );
        assert_eq!(
            resolve_forward_peer_addr(5, Some("::1:7000"), 7401, &explicit),
            Some("[::1:7000]:7401".to_string())
        );
        assert_eq!(
            resolve_forward_peer_addr(6, Some("[::1]"), 7401, &explicit),
            Some("[::1]:7401".to_string())
        );
        assert_eq!(
            resolve_forward_peer_addr(7, Some("127.0.0.1:7000"), 7401, &explicit),
            Some("127.0.0.1:7401".to_string())
        );
        assert_eq!(
            resolve_forward_peer_addr(8, Some("127.0.0.1"), 7401, &explicit),
            Some("127.0.0.1:7401".to_string())
        );
        assert_eq!(
            resolve_forward_peer_addr(9, Some("member-c"), 7401, &explicit),
            Some("member-c:7401".to_string())
        );
        assert_eq!(resolve_forward_peer_addr(3, None, 7401, &explicit), None);
    }

    #[test]
    fn bracketed_non_ip_host_is_refused_in_forward_peer_map() {
        // Enablement design §2.7 item 5 / §4.4: bracketed non-IP hosts are
        // refused, bracketed IP literals and plain hosts are accepted.
        assert_eq!(
            bracketed_non_ip_host("[opendb-0.peer]:7400"),
            Some("opendb-0.peer")
        );
        assert_eq!(bracketed_non_ip_host("[::1]:7400"), None);
        assert_eq!(bracketed_non_ip_host("[127.0.0.1]:7400"), None);
        assert_eq!(bracketed_non_ip_host("opendb-0.peer:7400"), None);
        assert_eq!(bracketed_non_ip_host("::1"), None);

        let explicit_bad = parse_config_isolated([
            "opendb-node",
            "--node-id=1",
            "--initial-peers",
            "0=host-a:7000,1=host-b:7000",
            "--forward-peers",
            "0=[host-a.peer]:7400",
        ]);
        let error = explicit_bad
            .validate_forward_peers()
            .expect_err("bracketed non-IP explicit peer must be refused");
        assert!(
            error.to_string().contains("bracketed non-IP host")
                && error.to_string().contains("host-a.peer")
                && error.to_string().contains("node 0"),
            "unexpected error: {error}"
        );

        // Derived from initial peers: the refusal fires before the port swap.
        let derived_bad = parse_config_isolated([
            "opendb-node",
            "--node-id=1",
            "--initial-peers",
            "0=[host-a.peer]:7000,1=host-b:7000",
        ]);
        assert!(derived_bad.validate_forward_peers().is_err());

        let good = parse_config_isolated([
            "opendb-node",
            "--node-id=1",
            "--initial-peers",
            "0=[::1]:7000,1=host-b:7000",
            "--forward-peers",
            "0=[::1]:7400,1=host-b:7400",
        ]);
        good.validate_forward_peers()
            .expect("IP literals and plain hosts must pass");

        // Runtime resolution refuses instead of dialing a bracketed hostname.
        assert_eq!(
            resolve_forward_peer_addr(9, Some("[host-c.peer]:7000"), 7401, &BTreeMap::new()),
            None
        );
        let mut explicit = BTreeMap::new();
        explicit.insert(9, "[host-c.peer]:7400".to_string());
        assert_eq!(
            resolve_forward_peer_addr(9, Some("member-c:7000"), 7401, &explicit),
            None
        );
    }

    #[test]
    fn snapshot_config_defaults_and_byte_size_parsing() {
        with_env_overrides(
            &[
                ("OPENDB_RAFT_SNAPSHOTS", None),
                ("OPENDB_TEST_RAFT_SNAPSHOTS", None),
                ("OPENDB_RAFT_SNAPSHOT_LOG_THRESHOLD", None),
                ("OPENDB_RAFT_SNAPSHOT_BYTE_THRESHOLD", None),
                ("OPENDB_RAFT_SNAPSHOT_CHUNK_BYTES", None),
                ("OPENDB_RAFT_SNAPSHOT_MAX_BYTES", None),
                ("OPENDB_RAFT_SNAPSHOT_KEEP_LOGS", None),
                ("OPENDB_RAFT_SNAPSHOT_TRANSFER_TIMEOUT_SECS", None),
                ("OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES", None),
            ],
            || {
                let config = NodeConfig::try_parse_from(["opendb-node", "--node-id=0"]).unwrap();
                let validated = config.validate_snapshot_gates().expect("defaults valid");
                assert!(!validated.snapshots_permitted);
                assert!(!validated.build_armed);
                assert_eq!(validated.log_threshold, 5_000);
                assert_eq!(validated.byte_threshold, 256 * 1024 * 1024);
                assert_eq!(validated.chunk_bytes, 1024 * 1024);
                assert_eq!(validated.max_bytes, 0);
                assert_eq!(validated.keep_logs, 1_000);
                assert_eq!(validated.transfer_timeout_secs, 300);
                assert_eq!(validated.min_free_bytes, 1024 * 1024 * 1024);
                assert_eq!(validated.binary_version, env!("CARGO_PKG_VERSION"));
                assert!(!config.snapshot_test_enabled().unwrap());
            },
        );

        assert_eq!(parse_byte_size("0").unwrap(), 0);
        assert_eq!(parse_byte_size("4096").unwrap(), 4096);
        assert_eq!(parse_byte_size("64KiB").unwrap(), 64 * 1024);
        assert_eq!(parse_byte_size("256MiB").unwrap(), 256 * 1024 * 1024);
        assert_eq!(parse_byte_size("1GiB").unwrap(), 1024 * 1024 * 1024);
        for bad in ["", "-1", "10XB", "MiB", "999999999999TiB", "1.5MiB"] {
            assert!(parse_byte_size(bad).is_err(), "{bad:?} must fail");
        }
    }

    #[test]
    fn snapshot_config_rejects_invalid_knobs_before_bind() {
        // Zero log threshold.
        let cfg = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--raft-snapshot-log-threshold=0",
        ]);
        assert!(
            cfg.validate_snapshot_gates()
                .expect_err("zero log threshold")
                .to_string()
                .contains("OPENDB_RAFT_SNAPSHOT_LOG_THRESHOLD")
        );

        // Zero chunk bytes.
        let cfg = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--raft-snapshot-chunk-bytes=0",
        ]);
        assert!(
            cfg.validate_snapshot_gates()
                .expect_err("zero chunk bytes")
                .to_string()
                .contains("OPENDB_RAFT_SNAPSHOT_CHUNK_BYTES")
        );

        // Chunk bytes above MAX_SNAPSHOT_CHUNK_BYTES (16 MiB - 13).
        let oversized = (MAX_SNAPSHOT_CHUNK_BYTES + 1).to_string();
        let cfg = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            &format!("--raft-snapshot-chunk-bytes={oversized}"),
        ]);
        assert!(
            cfg.validate_snapshot_gates()
                .expect_err("oversized chunk bytes")
                .to_string()
                .contains("OPENDB_RAFT_SNAPSHOT_CHUNK_BYTES")
        );

        // Exact boundary MAX_SNAPSHOT_CHUNK_BYTES is accepted.
        let exact_max = MAX_SNAPSHOT_CHUNK_BYTES.to_string();
        let cfg = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            &format!("--raft-snapshot-chunk-bytes={exact_max}"),
        ]);
        assert_eq!(
            cfg.validate_snapshot_gates().unwrap().chunk_bytes,
            MAX_SNAPSHOT_CHUNK_BYTES
        );

        // Zero transfer timeout.
        let cfg = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            "--raft-snapshot-transfer-timeout-secs=0",
        ]);
        assert!(
            cfg.validate_snapshot_gates()
                .expect_err("zero transfer timeout")
                .to_string()
                .contains("OPENDB_RAFT_SNAPSHOT_TRANSFER_TIMEOUT_SECS")
        );

        // Invalid on/off switch values.
        for flag in ["--raft-snapshots=maybe", "--test-raft-snapshots=bogus"] {
            let cfg = parse_config_isolated(["opendb-node", "--node-id=0", flag]);
            assert!(
                cfg.validate_snapshot_gates().is_err(),
                "{flag} must fail switch parsing"
            );
        }
    }

    // Enablement design §2.3/§4.2 unit matrix, exercised cell by cell in
    // both build types: TLS mode (unset/off/permissive/strict) x node mode
    // (genesis member, `--join`, standalone) x master switch x test switch.
    // Every cell carries an explicit expected result, and every refusal is
    // asserted on its COMPLETE message — both variable names and the exact
    // labeled found TLS/node modes — never a free substring that could
    // match the rule text instead of the found values. `--join` with
    // `strict` counts as Raft mode (decision Q8).
    const MATRIX_GENESIS_PEERS: &str = "0=127.0.0.1:7001,1=127.0.0.1:7002,2=127.0.0.1:7003";

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum MatrixTls {
        Unset,
        Off,
        Permissive,
        Strict,
    }

    impl MatrixTls {
        const ALL: [MatrixTls; 4] = [Self::Unset, Self::Off, Self::Permissive, Self::Strict];

        fn flag(self) -> Option<&'static str> {
            match self {
                Self::Unset => None,
                Self::Off => Some("--peer-tls-mode=off"),
                Self::Permissive => Some("--peer-tls-mode=permissive"),
                Self::Strict => Some("--peer-tls-mode=strict"),
            }
        }

        fn found(self) -> &'static str {
            match self {
                Self::Unset => "unset",
                Self::Off => "off",
                Self::Permissive => "permissive",
                Self::Strict => "strict",
            }
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum MatrixMode {
        Genesis,
        Join,
        Standalone,
    }

    impl MatrixMode {
        const ALL: [MatrixMode; 3] = [Self::Genesis, Self::Join, Self::Standalone];

        fn found(self) -> &'static str {
            match self {
                Self::Genesis => "raft (genesis)",
                Self::Join => "raft (--join)",
                Self::Standalone => "standalone",
            }
        }
    }

    /// Explicit expected result of one matrix cell.
    #[allow(dead_code)] // RefuseFixtureSwitch is only constructed in shipping builds.
    enum MatrixExpect {
        Accept {
            permitted: bool,
            armed: bool,
        },
        RefuseMaster {
            found_tls: &'static str,
            found_mode: &'static str,
        },
        RefuseFixtureSwitch,
    }

    fn accept(permitted: bool, armed: bool) -> MatrixExpect {
        MatrixExpect::Accept { permitted, armed }
    }

    fn refuse_master(tls: MatrixTls, mode: MatrixMode) -> MatrixExpect {
        MatrixExpect::RefuseMaster {
            found_tls: tls.found(),
            found_mode: mode.found(),
        }
    }

    fn matrix_args(tls: MatrixTls, mode: MatrixMode, master: bool, test: bool) -> Vec<String> {
        let mut args = vec![
            "opendb-node".to_owned(),
            format!("--node-id={}", if mode == MatrixMode::Join { 3 } else { 0 }),
            format!("--raft-snapshots={}", if master { "on" } else { "off" }),
            format!("--test-raft-snapshots={}", if test { "on" } else { "off" }),
        ];
        match mode {
            MatrixMode::Genesis => args.push(format!("--initial-peers={MATRIX_GENESIS_PEERS}")),
            MatrixMode::Join => {
                args.push("--join".to_owned());
                args.push(format!("--initial-peers={MATRIX_GENESIS_PEERS}"));
            }
            MatrixMode::Standalone => {}
        }
        if let Some(flag) = tls.flag() {
            args.push(flag.to_owned());
        }
        args
    }

    /// The complete master-rule refusal message for the given found values
    /// (mirrors `validate_snapshot_gates`; the release target pins the same
    /// text, so an exact match here is intentional).
    fn master_refusal_message(found_tls: &str, found_mode: &str) -> String {
        format!(
            "invalid input: OPENDB_RAFT_SNAPSHOTS=on is accepted only in Raft mode with OPENDB_PEER_TLS_MODE=strict, or in a fixture build with OPENDB_TEST_RAFT_SNAPSHOTS=on; found OPENDB_PEER_TLS_MODE={found_tls}, node mode={found_mode}"
        )
    }

    /// Run one matrix cell and assert its explicit expected result,
    /// including the complete refusal message where the cell is refused.
    fn run_matrix_cell(
        build: &str,
        fixture_build: bool,
        tls: MatrixTls,
        mode: MatrixMode,
        master: bool,
        test: bool,
        expect: MatrixExpect,
    ) {
        let args = matrix_args(tls, mode, master, test);
        let cell = format!(
            "{build} build, TLS={}, mode={}, master={master}, test={test}",
            tls.found(),
            mode.found()
        );
        let config = parse_config_isolated(args.iter().map(String::as_str));
        assert_eq!(
            config.snapshot_test_enabled().unwrap(),
            test && fixture_build,
            "{cell}: test-switch resolution"
        );
        match expect {
            MatrixExpect::Accept { permitted, armed } => {
                let validated = config
                    .validate_snapshot_gates()
                    .unwrap_or_else(|e| panic!("{cell} must be accepted: {e}"));
                assert_eq!(
                    validated.snapshots_permitted, permitted,
                    "{cell}: permission"
                );
                assert_eq!(validated.build_armed, armed, "{cell}: arm");
            }
            MatrixExpect::RefuseMaster {
                found_tls,
                found_mode,
            } => {
                let msg = format!("{cell} must be refused");
                let err = config
                    .validate_snapshot_gates()
                    .expect_err(&msg)
                    .to_string();
                assert_eq!(
                    err,
                    master_refusal_message(found_tls, found_mode),
                    "{cell}: complete refusal message"
                );
            }
            MatrixExpect::RefuseFixtureSwitch => {
                let msg = format!("{cell} must be refused");
                let err = config
                    .validate_snapshot_gates()
                    .expect_err(&msg)
                    .to_string();
                assert_eq!(
                    err,
                    "invalid input: OPENDB_TEST_RAFT_SNAPSHOTS requires a test-forward-auth fixture build",
                    "{cell}: fixture-only refusal message"
                );
            }
        }
    }

    #[cfg(not(feature = "test-forward-auth"))]
    #[test]
    fn snapshot_gate_matrix_in_shipping_build() {
        // Explicit per-cell expectations for a shipping build (no fixture
        // permission). The test switch is refused in EVERY cell — including
        // both-switches-on, where the fixture-only message (not the master
        // refusal) proves the test switch itself is rejected rather than
        // masked by the master rule. The master switch is accepted only in
        // Raft mode with strict TLS (genesis or `--join`, Q8).
        fn expected(tls: MatrixTls, mode: MatrixMode, master: bool, test: bool) -> MatrixExpect {
            // Accepted master-on cells: strict TLS in Raft mode — a genesis
            // member or a `--join` node (Q8), never standalone.
            let strict_raft = tls == MatrixTls::Strict && mode != MatrixMode::Standalone;
            match (tls, mode, master, test) {
                (_, _, _, true) => MatrixExpect::RefuseFixtureSwitch,
                (_, _, false, false) => accept(false, false),
                (_, _, true, false) if strict_raft => accept(false, true),
                (tls, mode, true, false) => refuse_master(tls, mode),
            }
        }

        for tls in MatrixTls::ALL {
            for mode in MatrixMode::ALL {
                for master in [false, true] {
                    for test in [false, true] {
                        run_matrix_cell(
                            "shipping",
                            false,
                            tls,
                            mode,
                            master,
                            test,
                            expected(tls, mode, master, test),
                        );
                    }
                }
            }
        }

        // Forwarding is accepted in the strict Raft cell on an accepted
        // platform (11k-2 gate, §2.3) and platform-refused elsewhere.
        let peers_arg = format!("--initial-peers={MATRIX_GENESIS_PEERS}");
        let forward_strict = parse_config_isolated([
            "opendb-node",
            "--node-id=0",
            peers_arg.as_str(),
            "--peer-tls-mode=strict",
            "--forward-writes=on",
        ]);
        forward_strict
            .validate_forwarding_gates_for("linux", "x86_64")
            .expect("forwarding accepted under strict Raft in 11k-2 on Linux x86_64");
        assert_eq!(
            forward_strict
                .validate_forwarding_gates_for("linux", "aarch64")
                .expect_err("arm64 forwarding refused under Q6=A")
                .to_string(),
            "invalid input: OPENDB_FORWARD_WRITES=on is refused: production forwarding on Linux arm64 is refused: arm64 evidence is missing (Q6 option A)",
            "complete arm64 platform refusal message"
        );
    }

    #[cfg(feature = "test-forward-auth")]
    #[test]
    fn snapshot_gate_matrix_in_fixture_build() {
        // Explicit per-cell expectations for a fixture build. The test
        // switch grants the fixture permission in EVERY cell (the master
        // switch only adds the arm); with the test switch off, the master
        // switch is accepted only in Raft mode with strict TLS — the one
        // §2.3 case that changed — and refused everywhere else, including
        // `--join` with off/permissive/unset TLS and standalone with strict.
        fn expected(tls: MatrixTls, mode: MatrixMode, master: bool, test: bool) -> MatrixExpect {
            // Accepted master-on cells with the test switch off: strict TLS
            // in Raft mode — a genesis member or a `--join` node (Q8), never
            // standalone; this is the one §2.3 case that changed.
            let strict_raft = tls == MatrixTls::Strict && mode != MatrixMode::Standalone;
            match (tls, mode, master, test) {
                (_, _, false, true) => accept(true, false),
                (_, _, true, true) => accept(true, true),
                (_, _, false, false) => accept(false, false),
                (_, _, true, false) if strict_raft => accept(false, true),
                (tls, mode, true, false) => refuse_master(tls, mode),
            }
        }

        for tls in MatrixTls::ALL {
            for mode in MatrixMode::ALL {
                for master in [false, true] {
                    for test in [false, true] {
                        run_matrix_cell(
                            "fixture",
                            true,
                            tls,
                            mode,
                            master,
                            test,
                            expected(tls, mode, master, test),
                        );
                    }
                }
            }
        }
    }

    // Enablement design §2.3/§4.4 forwarding matrix: platform x node mode
    // (genesis member, `--join`, standalone) x both forward switches x TLS
    // mode, in both build types. Every cell carries an explicit expected
    // result and refusals assert the COMPLETE message. Evaluation order
    // mirrors `validate_forwarding_gates`: platform first (master on),
    // then the master rule, then the fixture-only test switch, then the
    // both-switches exclusion (rev1 point 1).
    fn fwd_matrix_args(tls: MatrixTls, mode: MatrixMode, master: bool, test: bool) -> Vec<String> {
        let mut args = vec![
            "opendb-node".to_owned(),
            format!("--node-id={}", if mode == MatrixMode::Join { 3 } else { 0 }),
            format!("--forward-writes={}", if master { "on" } else { "off" }),
            format!("--test-forward-writes={}", if test { "on" } else { "off" }),
        ];
        match mode {
            MatrixMode::Genesis => args.push(format!("--initial-peers={MATRIX_GENESIS_PEERS}")),
            MatrixMode::Join => {
                args.push("--join".to_owned());
                args.push(format!("--initial-peers={MATRIX_GENESIS_PEERS}"));
            }
            MatrixMode::Standalone => {}
        }
        if let Some(flag) = tls.flag() {
            args.push(flag.to_owned());
        }
        args
    }

    fn fwd_master_refusal_message(
        found_tls: &str,
        found_mode: &str,
        os: &str,
        arch: &str,
    ) -> String {
        format!(
            "invalid input: OPENDB_FORWARD_WRITES=on is accepted only on Linux x86_64 in Raft mode with OPENDB_PEER_TLS_MODE=strict; found OPENDB_PEER_TLS_MODE={found_tls}, node mode={found_mode}, platform={os}-{arch}"
        )
    }

    enum FwdExpect {
        Accept,
        RefuseMaster {
            found_tls: &'static str,
            found_mode: &'static str,
        },
        RefuseFixtureSwitch,
        RefusePlatform,
        RefuseBothSwitches,
    }

    fn fwd_expected(
        fixture_build: bool,
        platform_ok: bool,
        tls: MatrixTls,
        mode: MatrixMode,
        master: bool,
        test: bool,
    ) -> FwdExpect {
        let strict_raft = tls == MatrixTls::Strict && mode != MatrixMode::Standalone;
        if master && !platform_ok {
            return FwdExpect::RefusePlatform;
        }
        if master && !strict_raft {
            return FwdExpect::RefuseMaster {
                found_tls: tls.found(),
                found_mode: mode.found(),
            };
        }
        if test && !fixture_build {
            return FwdExpect::RefuseFixtureSwitch;
        }
        // Rev1 point 1: both ingresses share forward_addr, so a fixture
        // build with both switches on (master already accepted above) is
        // refused by the rule itself, before any bind.
        if master && test {
            return FwdExpect::RefuseBothSwitches;
        }
        FwdExpect::Accept
    }

    struct FwdMatrixCell {
        build: &'static str,
        fixture_build: bool,
        os: &'static str,
        arch: &'static str,
        tls: MatrixTls,
        mode: MatrixMode,
        master: bool,
        test: bool,
    }

    fn run_fwd_matrix_cell(cell: FwdMatrixCell) {
        let FwdMatrixCell {
            build,
            fixture_build,
            os,
            arch,
            tls,
            mode,
            master,
            test,
        } = cell;
        let args = fwd_matrix_args(tls, mode, master, test);
        let cell = format!(
            "{build} build, platform={os}-{arch}, TLS={}, mode={}, master={master}, test={test}",
            tls.found(),
            mode.found()
        );
        let config = parse_config_isolated(args.iter().map(String::as_str));
        // Independent oracle (rev1 point 7): platform acceptance comes
        // from the design table written here (Linux x86_64 only, Q6=A),
        // never from the production platform helper under test or the
        // host platform.
        let platform_ok = os == "linux" && arch == "x86_64";
        match fwd_expected(fixture_build, platform_ok, tls, mode, master, test) {
            FwdExpect::Accept => {
                config
                    .validate_forwarding_gates_for(os, arch)
                    .unwrap_or_else(|e| panic!("{cell} must be accepted: {e}"));
            }
            FwdExpect::RefuseMaster {
                found_tls,
                found_mode,
            } => {
                let err = config
                    .validate_forwarding_gates_for(os, arch)
                    .expect_err(&format!("{cell} must be refused"))
                    .to_string();
                assert_eq!(
                    err,
                    fwd_master_refusal_message(found_tls, found_mode, os, arch),
                    "{cell}: complete refusal message"
                );
            }
            FwdExpect::RefuseFixtureSwitch => {
                let err = config
                    .validate_forwarding_gates_for(os, arch)
                    .expect_err(&format!("{cell} must be refused"))
                    .to_string();
                assert_eq!(
                    err,
                    "invalid input: OPENDB_TEST_FORWARD_WRITES requires a test-forward-auth fixture build",
                    "{cell}: fixture-only refusal message"
                );
            }
            FwdExpect::RefuseBothSwitches => {
                let err = config
                    .validate_forwarding_gates_for(os, arch)
                    .expect_err(&format!("{cell} must be refused"))
                    .to_string();
                assert_eq!(
                    err,
                    "invalid input: OPENDB_FORWARD_WRITES=on and OPENDB_TEST_FORWARD_WRITES=on must not both be on: the production TLS ingress and the fixture ingress share OPENDB_FORWARD_ADDR and cannot run together; enable only one switch",
                    "{cell}: both-switches refusal message"
                );
            }
            FwdExpect::RefusePlatform => {
                let err = config
                    .validate_forwarding_gates_for(os, arch)
                    .expect_err(&format!("{cell} must be refused"))
                    .to_string();
                let expected = if os == "linux" && arch == "aarch64" {
                    "invalid input: OPENDB_FORWARD_WRITES=on is refused: production forwarding on Linux arm64 is refused: arm64 evidence is missing (Q6 option A)"
                } else {
                    "invalid input: OPENDB_FORWARD_WRITES=on is refused: production forwarding is supported only on Linux x86_64 (Q6 option A)"
                };
                assert_eq!(err, expected, "{cell}: complete platform refusal message");
            }
        }
    }

    #[cfg(not(feature = "test-forward-auth"))]
    #[test]
    fn forwarding_gate_matrix_in_shipping_build() {
        // Rev1 point 7: every platform cell runs through the injected
        // gate; acceptance is decided by the test oracle above.
        for (os, arch) in [
            ("linux", "x86_64"),
            ("linux", "aarch64"),
            ("macos", "x86_64"),
            ("windows", "aarch64"),
        ] {
            for tls in MatrixTls::ALL {
                for mode in MatrixMode::ALL {
                    for master in [false, true] {
                        for test in [false, true] {
                            run_fwd_matrix_cell(FwdMatrixCell {
                                build: "shipping",
                                fixture_build: false,
                                os,
                                arch,
                                tls,
                                mode,
                                master,
                                test,
                            });
                        }
                    }
                }
            }
        }
    }

    #[cfg(feature = "test-forward-auth")]
    #[test]
    fn forwarding_gate_matrix_in_fixture_build() {
        for (os, arch) in [
            ("linux", "x86_64"),
            ("linux", "aarch64"),
            ("macos", "x86_64"),
            ("windows", "aarch64"),
        ] {
            for tls in MatrixTls::ALL {
                for mode in MatrixMode::ALL {
                    for master in [false, true] {
                        for test in [false, true] {
                            run_fwd_matrix_cell(FwdMatrixCell {
                                build: "fixture",
                                fixture_build: true,
                                os,
                                arch,
                                tls,
                                mode,
                                master,
                                test,
                            });
                        }
                    }
                }
            }
        }
    }

    fn with_env_var<R>(key: &'static str, value: &str, test: impl FnOnce() -> R) -> R {
        with_env_overrides(&[(key, Some(value))], test)
    }

    fn with_env_overrides<R>(
        overrides: &[(&'static str, Option<&str>)],
        test: impl FnOnce() -> R,
    ) -> R {
        // Recover a poisoned lock so one panicking test does not cascade
        // PoisonError failures into every other env-touching test.
        let _lock = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous: Vec<(&'static str, Option<OsString>)> = overrides
            .iter()
            .map(|(key, _)| (*key, env::var_os(key)))
            .collect();

        // SAFETY: This test helper serializes process environment mutation with
        // ENV_LOCK and restores all previous values before releasing the lock.
        unsafe {
            for (key, value) in overrides {
                match value {
                    Some(value) => env::set_var(key, value),
                    None => env::remove_var(key),
                }
            }
        }

        let result = panic::catch_unwind(panic::AssertUnwindSafe(test));
        for (key, prev) in previous.into_iter().rev() {
            restore_env_var(key, prev);
        }

        match result {
            Ok(result) => result,
            Err(payload) => panic::resume_unwind(payload),
        }
    }

    #[derive(Clone, Default)]
    struct SharedLogBuffer(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for SharedLogBuffer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SharedLogBuffer {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    pub(crate) fn capture_warn_logs<R>(f: impl FnOnce() -> R) -> (R, String) {
        let buffer = SharedLogBuffer::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buffer.clone())
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish();
        let result = tracing::subscriber::with_default(subscriber, f);
        let text = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        (result, text)
    }

    fn restore_env_var(key: &'static str, previous: Option<OsString>) {
        // SAFETY: Callers hold ENV_LOCK while restoring the process environment.
        unsafe {
            match previous {
                Some(value) => env::set_var(key, value),
                None => env::remove_var(key),
            }
        }
    }
}
