mod admin;
mod config;
mod database;
mod health;
mod peer_tls_config;
mod pem_file;
mod pgwire;
mod secret_file;
mod stage;

use anyhow::Context;
use clap::Parser;
use std::sync::Arc;

use crate::admin::AdminState;
use crate::config::NodeConfig;
use crate::database::{DatabaseRecoveryStatus, Session, SharedDatabase};
use crate::health::HealthState;
use opendb_common::OpenDbError;
use opendb_consensus::peer_tls::PeerTlsRuntime;
use opendb_consensus::root_range::{RootRange, RootRangePeerServer, SnapshotConfig};
use opendb_storage::wal_writer::WalCommitDelay;

const WAL_COMMIT_DELAY_ENV: &str = "OPENDB_WAL_COMMIT_DELAY_MICROS";

const _: () = assert!(
    option_env!("OPENDB_SHIPPING_BUILD").is_none() || !opendb_consensus::TEST_FORWARD_AUTH_ENABLED,
    "a shipping build cannot enable test-forward-auth"
);

fn main() -> std::process::ExitCode {
    // `opendb-node stage ...` performs shell-less staging for the pod's
    // init and sidecar containers (design 2026-12-22, option (a)). It
    // dispatches before tracing and the node runtime start, and never
    // reaches the flat NodeConfig parser, which has no positional argument.
    if let Some(code) = stage::run_if_stage() {
        return std::process::ExitCode::from(code);
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("Error: {error:?}");
            return std::process::ExitCode::FAILURE;
        }
    };
    match runtime.block_on(node_main()) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error:?}");
            std::process::ExitCode::FAILURE
        }
    }
}

/// Binds the production TLS forward ingress listener before it is
/// announced (enablement design §2.7 item 1, §4.4 port-7400 case): a bind
/// failure fails startup instead of surfacing in a spawned task.
async fn bind_forward_listener(
    addr: std::net::SocketAddr,
) -> anyhow::Result<tokio::net::TcpListener> {
    tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind TLS forward ingress on {addr}"))
}

async fn node_main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    let config = NodeConfig::parse();
    // §7 / §12.3: `--peer-tls-check` validates settings and material, prints
    // identity, fingerprints and validity dates, and exits before touching
    // the data directory or binding any socket.
    if config.peer_tls_check {
        let report = peer_tls_config::run_peer_tls_check(&config)
            .context("validate peer TLS configuration (--peer-tls-check)")?;
        print!("{report}");
        return Ok(());
    }
    let allow_unauthenticated_remote_admin = config.validate_admin_addr()?;
    // The pair and the policy are loaded once, here: a configuration this node
    // cannot present stops it before either startup mode binds a listener.
    let pgwire_tls = pgwire::tls_offering(
        config.pgwire_tls_cert.as_deref(),
        config.pgwire_tls_key.as_deref(),
        config.pgwire_tls_mode,
    )
    .context("load pgwire TLS configuration")?;
    // The verifier file is loaded once, here with the TLS pair: a node without
    // a valid file stops before either startup mode binds, and every pgwire
    // connection authenticates SCRAM against this one file.
    let pgwire_verifiers = pgwire::verifier_offering(config.pgwire_verifier_file.as_deref())
        .context("load pgwire verifier file")?;
    let commit_delay = parse_wal_commit_delay(std::env::var(WAL_COMMIT_DELAY_ENV))?;
    // Design §3.10 production gate: refused before any socket is bound.
    config
        .validate_forwarding_gates()
        .context("validate forwarding gates")?;
    // Design §§9.2, 10.1 (D-6/D-10) snapshot gate and knob validation:
    // refused before any socket is bound or data directory is created.
    let snapshot_config = config
        .validate_snapshot_gates()
        .context("validate snapshot gates")?;
    // Validate OpenRaft / join-mode runtime config before creating the data
    // directory or binding any socket (design §8.4, lot 09g).
    config
        .validate_openraft_runtime()
        .context("validate root range openraft runtime config")?;
    // ODB-RAFT-11c (§7, §10.6, OQ-3): resolve mode, validate peer TLS material
    // (including key separation from pgwire) and classify data_dir BEFORE
    // creating/mutating it or binding any socket.
    let prepared_peer_tls = peer_tls_config::prepare_peer_tls_startup(&config)
        .context("validate peer TLS configuration and startup classification")?;
    tokio::fs::create_dir_all(&config.data_dir)
        .await
        .with_context(|| format!("create data dir {}", config.data_dir.display()))?;
    peer_tls_config::finalize_peer_tls_identity(
        &config.data_dir,
        config.node_id,
        &prepared_peer_tls,
    )
    .context("finalize peer identity file")?;

    let peer_tls_runtime = Arc::clone(&prepared_peer_tls.runtime);
    let health_state = HealthState::new(!config.uses_openraft());
    let (root_range, peer_server) = open_root_range(
        &config,
        commit_delay,
        snapshot_config.clone(),
        Arc::clone(&peer_tls_runtime),
    )
    .await?;
    let peer_server = peer_server.map(Arc::new);
    let opened_database =
        open_database(Arc::clone(&root_range), peer_server.clone(), &config).await?;
    // B.4: durable state is node-wide; every pgwire connection and the admin
    // listener open their own session over it, so no client transaction state
    // is shared. The health and bootstrap loops read the durable stream through
    // the shared handle directly — opening a session there would replay the
    // whole WAL into a projection nothing uses.
    opened_database.configure_write_deadline(config.write_deadline_ms);
    opened_database.configure_not_leader_retry(config.not_leader_retry_ms);
    // Rev1 point 1: the gate refuses both switches on before bind; the
    // test origin and fixture ingress below run only in test-only mode,
    // the production TLS origin/ingress only in master mode.
    #[cfg(feature = "test-forward-auth")]
    if config.forward_test_enabled().unwrap_or(false)
        && !config.forward_enabled().unwrap_or(false)
    {
        config
            .validate_forward_peers()
            .context("validate forward peer map")?;
        opened_database.configure_test_forwarding(
            config.node_id,
            config
                .forward_peers()
                .into_iter()
                .collect::<std::collections::BTreeMap<_, _>>(),
        );
        opened_database
            .root_range()
            .set_write_deadline(std::time::Duration::from_millis(config.write_deadline_ms));
    }
    #[cfg(feature = "test-forward-auth")]
    health_state.set_forward_test_mode(
        config.forward_test_enabled().unwrap_or(false)
            && !config.forward_enabled().unwrap_or(false),
    );
    // Enablement design §2.7 item 2: the same production switch enables
    // the follower origin role here and the leader ingress below.
    if config
        .forward_enabled()
        .context("validate forwarding switch")?
    {
        config
            .validate_forward_peers()
            .context("validate forward peer map")?;
        opened_database.configure_tls_forwarding(
            config.node_id,
            config.forward_addr.port(),
            config.explicit_forward_peers(),
        );
    }
    // §10.3 `/status` snapshot blocks (09f-2): publish the initial
    // snapshot status alongside the recovery status.
    publish_initial_health_status(
        &opened_database,
        &health_state,
        snapshot_config.snapshots_permitted,
    )
    .await?;
    let shared = Arc::new(opened_database);
    tracing::info!(
        node_id = config.node_id,
        pgwire_addr = %config.pgwire_addr,
        pgwire_tls_mode = config.pgwire_tls_mode.as_str(),
        health_addr = %config.health_addr,
        admin_addr = %config.admin_addr,
        internal_addr = %config.internal_addr,
        advertise_addr = %config.advertise_addr,
        bootstrap_node_id = config.bootstrap_node_id,
        "starting opendb node"
    );
    // Design §3.10: with forwarding off, no forward socket is opened.
    // In the fixture build the dedicated ingress runs beside raft RPC
    // with its own slot bound; the node handler executes units locally.
    #[cfg(feature = "test-forward-auth")]
    if config.forward_test_enabled().unwrap_or(false)
        && !config.forward_enabled().unwrap_or(false)
    {
        use opendb_consensus::forward::{ForwardHandler, ForwardServer};
        use std::collections::HashSet;
        let handler_shared = Arc::clone(&shared);
        let handler: ForwardHandler = Arc::new(move |envelope| {
            let shared = Arc::clone(&handler_shared);
            Box::pin(async move { shared.execute_forward_unit(envelope).await })
        });
        let mut members: HashSet<u64> = config
            .initial_peers
            .0
            .iter()
            .map(|peer| peer.node_id)
            .collect();
        members.insert(config.node_id);
        let server = Arc::new(ForwardServer::new(
            config.node_id,
            members,
            handler,
            std::time::Duration::from_millis(config.write_deadline_ms),
        ));
        let forward_addr = config.forward_addr;
        // Bind before announcing, as the production ingress below: a bind
        // failure is a startup failure, never a background task racing
        // the TLS ingress for the same address (rev1 point 1).
        let listener = tokio::net::TcpListener::bind(forward_addr)
            .await
            .with_context(|| format!("bind fixture forward ingress on {forward_addr}"))?;
        health_state.set_forwarding_ingress(true, None);
        tracing::info!(%forward_addr, test_forward_mode = true, "forward ingress listening (test fixture build)");
        let health_task = health_state.clone();
        tokio::spawn(async move {
            if let Err(error) = server.serve_on(listener).await {
                tracing::error!(?error, %forward_addr, "forward ingress stopped");
                health_task.set_forwarding_ingress(
                    false,
                    Some(format!("forward ingress stopped: {error}")),
                );
            }
        });
    }

    // Enablement design §2.7 items 1–2: production TLS forward ingress.
    // Bind before announcing: a bind failure is a startup failure, and
    // only a bound listener is handed to `serve_on`.
    if config.forward_enabled().unwrap_or(false) {
        let forward_addr = config.forward_addr;
        let server = build_tls_forward_server(&config, Arc::clone(&shared)).ok_or_else(|| {
            anyhow::anyhow!(
                "TLS forward ingress unavailable on {forward_addr}: node has no peer TLS runtime or forward auth gate"
            )
        })?;
        shared.register_tls_forward_counters(server.counters(), server.slots_semaphore());
        let listener = bind_forward_listener(forward_addr).await?;
        health_state.set_forwarding_ingress(true, None);
        health_state.set_forwarding_status(shared.forwarding_status(true, None));
        tracing::info!(%forward_addr, "forward ingress listening (production TLS)");
        let health_task = health_state.clone();
        tokio::spawn(async move {
            if let Err(error) = server.serve_on(listener).await {
                tracing::error!(?error, %forward_addr, "forward ingress stopped");
                health_task.set_forwarding_ingress(
                    false,
                    Some(format!("forward ingress stopped: {error}")),
                );
            }
        });
    }

    let admin_state = AdminState {
        session: Arc::new(tokio::sync::Mutex::new(
            Session::open((*shared).clone()).await?,
        )),
    };

    let recovery_refresh = maintain_recovery_status(
        Arc::clone(&shared),
        health_state.clone(),
        std::time::Duration::from_secs(1),
    );
    let health_server = health::serve(
        config.health_addr,
        health_state.clone(),
        Arc::clone(&root_range),
    );

    if let Some(peer_server) = peer_server {
        let readiness = maintain_root_range_readiness(
            Arc::clone(&peer_server),
            root_range,
            config.node_id,
            health_state.clone(),
        );
        let bootstrap_retry =
            maintain_root_range_bootstrap(Arc::clone(&shared), std::time::Duration::from_secs(1));
        let peer_tls_reload = peer_tls_config::maintain_peer_tls(
            config.clone(),
            peer_tls_runtime,
            std::time::Duration::from_secs(1),
        );
        tokio::try_join!(
            health_server,
            admin::serve(
                config.admin_addr,
                admin_state,
                allow_unauthenticated_remote_admin
            ),
            pgwire::serve(
                config.pgwire_addr,
                Arc::clone(&shared),
                pgwire_tls.clone(),
                Arc::clone(&pgwire_verifiers),
            ),
            readiness,
            recovery_refresh,
            bootstrap_retry,
            peer_tls_reload,
            async move {
                peer_server
                    .serve(config.internal_addr)
                    .await
                    .context("serve root range raft peer RPC")
            },
        )?;
    } else {
        tokio::try_join!(
            health_server,
            admin::serve(
                config.admin_addr,
                admin_state,
                allow_unauthenticated_remote_admin
            ),
            pgwire::serve(
                config.pgwire_addr,
                Arc::clone(&shared),
                pgwire_tls,
                pgwire_verifiers
            ),
            recovery_refresh,
        )?;
    }

    Ok(())
}

/// Constructs the production TLS-only forward ingress (ODB-RAFT-11i, spec §11.2).
/// Called from `main()` when `OPENDB_FORWARD_WRITES=on` passed the startup
/// gate (enablement design §2.7 items 1–2); also exercised directly by
/// in-process TLS forwarding tests. Returns `None` when this node has no
/// peer TLS runtime or forward auth gate (standalone mode).
#[allow(dead_code)]
pub(crate) fn build_tls_forward_server(
    config: &NodeConfig,
    shared: Arc<SharedDatabase>,
) -> Option<Arc<opendb_consensus::forward::TlsForwardServer>> {
    use opendb_consensus::forward::{TlsForwardHandler, TlsForwardServer};
    if let Err(reason) = opendb_consensus::not_leader_retry::validate_forwarding_platform() {
        tracing::error!(
            reason,
            "refusing to construct TLS forward ingress on unsupported platform"
        );
        return None;
    }
    let peer_tls = shared.root_range().peer_tls()?;
    let auth_gate = shared.root_range().forward_auth_gate()?;
    let handler_shared = Arc::clone(&shared);
    let handler: TlsForwardHandler = Arc::new(move |envelope| {
        let shared = Arc::clone(&handler_shared);
        Box::pin(async move { shared.execute_tls_forward_unit(envelope).await })
    });
    Some(Arc::new(TlsForwardServer::new(
        config.node_id,
        peer_tls,
        auth_gate,
        handler,
        std::time::Duration::from_millis(config.write_deadline_ms),
    )))
}

/// Retries `ensure_bootstrapped` while the local WAL has no root descriptor.
///
/// In OpenRaft mode, the initial call at open time can race with leader
/// election: every replica may see "NotLeader" before any leader is elected,
/// and startup continues with writes gated. This loop keeps trying on every
/// replica so the elected leader can commit the bootstrap and replicate it
/// to followers via Raft.
async fn maintain_root_range_bootstrap(
    shared: Arc<SharedDatabase>,
    retry_interval: std::time::Duration,
) -> anyhow::Result<()> {
    let mut interval = tokio::time::interval(retry_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;
    loop {
        interval.tick().await;
        let snapshot = shared.compute_recovery_status().await;
        match snapshot {
            Ok(status) if status.root_descriptor_known => return Ok(()),
            Ok(_) => match shared.ensure_root_range_bootstrapped().await {
                Ok(()) => {
                    tracing::info!("root range bootstrap committed via consensus");
                }
                Err(OpenDbError::NotLeader { .. }) => {
                    // expected on followers; the leader will succeed and
                    // we'll see root_descriptor_known become true on the
                    // next tick once Raft replicates the bootstrap entry.
                }
                Err(error) => {
                    tracing::warn!(?error, "ensure_root_range_bootstrapped failed");
                }
            },
            Err(error) => {
                tracing::warn!(
                    ?error,
                    "compute_recovery_status during bootstrap retry failed"
                );
            }
        }
    }
}

async fn publish_initial_health_status(
    opened_database: &SharedDatabase,
    health_state: &HealthState,
    snapshot_test_mode: bool,
) -> anyhow::Result<()> {
    health_state.set_recovery_status(opened_database.compute_recovery_status().await?.into());
    health_state.set_snapshot_test_mode(snapshot_test_mode);
    health_state.set_snapshot_status(opened_database.root_range().snapshot_status().await);
    health_state.set_raft_status(opened_database.root_range().raft_status().await);
    health_state.set_peer_tls_status(opened_database.root_range().peer_tls_status().await);
    // Enablement design §3.5: `forwarding` block, Raft mode only
    // (`forwarding_status` returns `None` standalone).
    health_state.set_forwarding_status(opened_database.forwarding_status(
        health_state.forwarding_ingress_listening(),
        health_state.forwarding_last_error(),
    ));
    Ok(())
}

async fn refresh_health_status_once(shared: &SharedDatabase, health_state: &HealthState) {
    let snapshot = shared.compute_recovery_status().await;
    match snapshot {
        Ok(status) => health_state.set_recovery_status(status.into()),
        Err(error) => {
            tracing::warn!(?error, "refresh recovery status failed");
        }
    }
    // §10.3 `/status` snapshot blocks (09f-2): refresh beside the
    // recovery status so build/rotation/cluster state stays current.
    health_state.set_snapshot_status(shared.root_range().snapshot_status().await);
    // §13 `/status` `raft` and `peerTls` blocks (ODB-RAFT-11e).
    health_state.set_raft_status(shared.root_range().raft_status().await);
    health_state.set_peer_tls_status(shared.root_range().peer_tls_status().await);
    // Enablement design §3.5 `forwarding` block beside the others.
    health_state.set_forwarding_status(shared.forwarding_status(
        health_state.forwarding_ingress_listening(),
        health_state.forwarding_last_error(),
    ));
}

async fn maintain_recovery_status(
    shared: Arc<SharedDatabase>,
    health_state: HealthState,
    refresh_interval: std::time::Duration,
) -> anyhow::Result<()> {
    let mut interval = tokio::time::interval(refresh_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip the immediate tick; the open-time status is already published in main.
    interval.tick().await;
    loop {
        interval.tick().await;
        refresh_health_status_once(&shared, &health_state).await;
    }
}

fn parse_wal_commit_delay(
    value: Result<String, std::env::VarError>,
) -> anyhow::Result<WalCommitDelay> {
    match value {
        Ok(value) => value.parse().context(WAL_COMMIT_DELAY_ENV),
        Err(std::env::VarError::NotPresent) => Ok(WalCommitDelay::default()),
        Err(error) => Err(error).context(WAL_COMMIT_DELAY_ENV),
    }
}

async fn open_root_range(
    config: &NodeConfig,
    commit_delay: WalCommitDelay,
    snapshot_config: SnapshotConfig,
    peer_tls: Arc<PeerTlsRuntime>,
) -> anyhow::Result<(Arc<RootRange>, Option<RootRangePeerServer>)> {
    config
        .validate_openraft_runtime()
        .context("validate root range openraft runtime config")?;
    if config.uses_openraft() {
        let (root_range, peer_server) = if config.join {
            RootRange::new_raft_backed_join_with_peer_tls(
                &config.data_dir,
                config.node_id,
                config.root_range_peers(),
                commit_delay,
                snapshot_config,
                peer_tls,
            )
            .await
            .context("open raft-backed root range in join mode")?
        } else {
            RootRange::new_raft_backed_with_peer_tls(
                &config.data_dir,
                config.node_id,
                config.root_range_peers(),
                commit_delay,
                snapshot_config,
                peer_tls,
            )
            .await
            .context("open raft-backed root range")?
        };
        if !config.join {
            peer_server
                .initialize_cluster()
                .await
                .context("initialize root range raft cluster")?;
        }
        // D-22 (rev1 point 2): a configured advertised address, distinct
        // from the bind address, is what this node stamps into outbound
        // PeerHello payloads; never a bootstrap peer entry.
        if let Some(advertised) = config.configured_advertise_addr() {
            peer_server.set_advertised_addr(advertised);
        }
        return Ok((root_range, Some(peer_server)));
    }

    Ok((
        RootRange::new_with_commit_delay(
            &config.data_dir,
            config
                .root_range_authority()
                .context("derive root range authority")?,
            commit_delay,
        ),
        None,
    ))
}

async fn maintain_root_range_readiness(
    peer_server: Arc<RootRangePeerServer>,
    root_range: Arc<RootRange>,
    node_id: u64,
    health_state: HealthState,
) -> anyhow::Result<()> {
    loop {
        health_state.set_ready(
            peer_server.is_leader(node_id).await && !root_range.raft_bootstrap_pending(),
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
}

async fn open_database(
    root_range: Arc<RootRange>,
    peer_server: Option<Arc<RootRangePeerServer>>,
    config: &NodeConfig,
) -> anyhow::Result<SharedDatabase> {
    match peer_server {
        Some(peer_server) => {
            SharedDatabase::open_with_root_range_peer_server(root_range, peer_server)
                .await
                .with_context(|| format!("open database at {}", config.data_dir.display()))
        }
        None => SharedDatabase::open_with_root_range(root_range)
            .await
            .with_context(|| format!("open database at {}", config.data_dir.display())),
    }
}

impl From<DatabaseRecoveryStatus> for health::RecoveryStatus {
    fn from(status: DatabaseRecoveryStatus) -> Self {
        Self {
            root_descriptor_known: status.root_descriptor_known,
            wal_replay_completed: status.wal_replay_completed,
            last_replayed_tx_id: status.last_replayed_tx_id,
            last_replayed_ts: status.last_replayed_ts,
            archive_metadata_replayed: status.archive_metadata_replayed,
            latest_recovery_artifact: None,
            forward_test_mode: false,
            snapshot_test_mode: false,
            range_catalog: health::RangeCatalogStatus {
                active_range_count: status.range_catalog.active_range_count,
                last_split_tx_id: status.range_catalog.last_split_tx_id,
                last_merge_tx_id: status.range_catalog.last_merge_tx_id,
            },
        }
    }
}

#[cfg(test)]
mod wal_commit_delay_tests {
    use super::*;
    use crate::config::tests::parse_config_isolated;

    #[test]
    fn defaults_to_zero_and_accepts_values_through_the_maximum() {
        assert_eq!(
            parse_wal_commit_delay(Err(std::env::VarError::NotPresent)).unwrap(),
            "0".parse().unwrap()
        );
        for value in ["0", "50", "1000"] {
            assert_eq!(
                parse_wal_commit_delay(Ok(value.to_owned())).unwrap(),
                value.parse().unwrap()
            );
        }
    }

    #[tokio::test]
    async fn forward_listener_bind_fails_startup_when_port_is_in_use() {
        // Enablement design §4.4 startup row: port 7400 already in use
        // must fail with a clear error before the ingress is announced.
        let held = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind held port");
        let addr = held.local_addr().expect("held addr");
        let error = bind_forward_listener(addr)
            .await
            .expect_err("bind on an occupied port must fail startup");
        assert!(
            error.to_string().contains("bind TLS forward ingress"),
            "unexpected error: {error}"
        );
        assert!(
            error.to_string().contains(&addr.to_string()),
            "unexpected error: {error}"
        );
        drop(held);
        let listener = bind_forward_listener(addr)
            .await
            .expect("bind must succeed once the port is free");
        assert_eq!(listener.local_addr().expect("local addr"), addr);
    }

    #[test]
    fn rejects_invalid_values_at_startup() {
        for value in ["", "-1", "50.5", "no", "1001", "18446744073709551616"] {
            let error = parse_wal_commit_delay(Ok(value.to_owned())).unwrap_err();
            assert!(error.to_string().contains(WAL_COMMIT_DELAY_ENV));
        }
        let error =
            parse_wal_commit_delay(Err(std::env::VarError::NotUnicode("bad".into()))).unwrap_err();
        assert!(error.to_string().contains(WAL_COMMIT_DELAY_ENV));
    }

    #[tokio::test]
    async fn main_wires_set_snapshot_status_on_startup_and_refresh_for_raft_and_standalone() {
        use opendb_consensus::root_range::{RootRangeAuthority, RootRangePeer};
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        // 1. Standalone root range: `publish_initial_health_status` leaves
        // `snapshot_status` as `None` (no snapshot blocks emitted on `/status`).
        let standalone_dir = tempfile::tempdir().expect("standalone tempdir");
        let standalone_rr = RootRange::new_with_commit_delay(
            standalone_dir.path(),
            RootRangeAuthority::Standalone,
            WalCommitDelay::default(),
        );
        let standalone_db = SharedDatabase::open_with_root_range(standalone_rr)
            .await
            .expect("open standalone db");
        let standalone_health = HealthState::new(true);
        publish_initial_health_status(&standalone_db, &standalone_health, false)
            .await
            .expect("publish standalone health status");
        assert!(
            standalone_health.snapshot_status().is_none(),
            "standalone mode must leave snapshot_status as None"
        );

        // 2. Raft-backed root range: `publish_initial_health_status` AND
        // `maintain_recovery_status` both wire `set_snapshot_status(Some(...))`.
        let raft_dir = tempfile::tempdir().expect("raft tempdir");
        let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
        let mut snap_cfg = SnapshotConfig::default_for_build();
        snap_cfg.snapshots_permitted = true;
        snap_cfg.build_armed = true;
        let (raft_rr, peer_server) = RootRange::new_raft_backed_with_commit_delay(
            raft_dir.path(),
            0,
            vec![RootRangePeer {
                node_id: 0,
                addr: peer_addr.to_string(),
            }],
            WalCommitDelay::default(),
            snap_cfg,
        )
        .await
        .expect("open raft-backed root range");
        peer_server
            .initialize_cluster()
            .await
            .expect("initialize single-node raft cluster");
        let raft_db = Arc::new(
            SharedDatabase::open_with_root_range_peer_server(raft_rr, Arc::new(peer_server))
                .await
                .expect("open raft db"),
        );
        let raft_health = HealthState::new(false);
        publish_initial_health_status(&raft_db, &raft_health, true)
            .await
            .expect("publish initial raft health status");
        assert!(raft_health.snapshot_test_mode());
        let (initial_snap, initial_cluster) = raft_health
            .snapshot_status()
            .expect("startup publish must wire set_snapshot_status(Some(...))");
        assert_eq!(initial_snap.build_failures, 0);
        assert_eq!(initial_cluster.receive_version, 1);

        // Verify `maintain_recovery_status` refreshes `set_snapshot_status` on ticks.
        raft_health.set_snapshot_status(None);
        assert!(raft_health.snapshot_status().is_none());
        let refresh_task = tokio::spawn(maintain_recovery_status(
            Arc::clone(&raft_db),
            raft_health.clone(),
            std::time::Duration::from_millis(15),
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if raft_health.snapshot_status().is_some() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("maintain_recovery_status must refresh set_snapshot_status");
        refresh_task.abort();
        let _ = refresh_task.await;
    }

    #[tokio::test]
    async fn open_root_range_in_join_mode_skips_initialize_and_cannot_latch_without_voters() {
        let dir = tempfile::tempdir().expect("join tempdir");
        let cfg = parse_config_isolated([
            "opendb-node",
            "--node-id=3",
            "--join",
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--initial-peers",
            "0=127.0.0.1:1,1=127.0.0.1:2,2=127.0.0.1:3",
        ]);

        let mut snap_cfg = SnapshotConfig::default_for_build();
        snap_cfg.snapshots_permitted = true;
        snap_cfg.build_armed = true;

        let (root_range, peer_server) = open_root_range(
            &cfg,
            WalCommitDelay::default(),
            snap_cfg,
            PeerTlsRuntime::off(cfg.node_id),
        )
        .await
        .expect("open root range in join mode");
        let peer_server = peer_server.expect("join mode creates peer server");

        // `initialize_cluster()` must be refused in join mode.
        let init_err = peer_server
            .initialize_cluster()
            .await
            .expect_err("join mode must refuse initialize_cluster()");
        assert!(
            init_err.to_string().contains("join mode"),
            "unexpected error: {init_err}"
        );

        // No Raft state or cluster latch written; armed joiner with no
        // effective voters cannot finalize or become leader.
        let (_snap_status, cluster_status) = root_range
            .snapshot_status()
            .await
            .expect("raft snapshot status");
        assert!(!cluster_status.finalized);
        assert!(!cluster_status.build_active);
        assert!(cluster_status.confirmed_voters.is_empty());
        assert!(cluster_status.peers.is_empty());
        assert_eq!(
            cluster_status.build_inactive_reason,
            Some("awaiting-voter-confirmation")
        );
        assert!(!peer_server.is_leader(3).await);
        assert!(
            !dir.path()
                .join("root-range")
                .join("snapshot-cluster-version.json")
                .exists(),
            "armed joiner with no effective voters must not write latch file"
        );

        peer_server.shutdown().await.expect("shutdown joiner");
    }
}
