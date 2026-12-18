use anyhow::Context;
use opendb_consensus::root_range::{
    RootRange, SnapshotClusterStatus, SnapshotStatus,
};
use std::{
    net::SocketAddr,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[derive(Clone, Debug)]
pub struct HealthState {
    ready: Arc<AtomicBool>,
    recovery_status: Arc<RwLock<RecoveryStatus>>,
    forward_test_mode: Arc<AtomicBool>,
    snapshot_test_mode: Arc<AtomicBool>,
    /// §10.3 `/status` snapshot blocks (09f-2): the local build/rotation
    /// state and the D-9 cluster view, refreshed by the same maintenance
    /// loop as `recovery_status`. `None` when not raft-backed.
    snapshot_status: Arc<RwLock<Option<(SnapshotStatus, SnapshotClusterStatus)>>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryStatus {
    pub root_descriptor_known: bool,
    pub wal_replay_completed: bool,
    pub last_replayed_tx_id: Option<u64>,
    pub last_replayed_ts: Option<u64>,
    pub archive_metadata_replayed: bool,
    pub latest_recovery_artifact: Option<String>,
    pub range_catalog: RangeCatalogStatus,
    /// Design §3.10: test forwarding mode is reported in health. This is
    /// a health-state field, not recovery state; it defaults to false
    /// and is stamped per response from `HealthState`.
    #[serde(default)]
    pub forward_test_mode: bool,
    /// Design §10.1 (D-10): test snapshot permission mode is reported beside
    /// `forwardTestMode`, stamped per response from `HealthState`.
    #[serde(default)]
    pub snapshot_test_mode: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RangeCatalogStatus {
    pub active_range_count: usize,
    pub last_split_tx_id: Option<u64>,
    pub last_merge_tx_id: Option<u64>,
}

impl HealthState {
    pub fn new(ready: bool) -> Self {
        Self {
            ready: Arc::new(AtomicBool::new(ready)),
            recovery_status: Arc::new(RwLock::new(RecoveryStatus::default())),
            forward_test_mode: Arc::new(AtomicBool::new(false)),
            snapshot_test_mode: Arc::new(AtomicBool::new(false)),
            snapshot_status: Arc::new(RwLock::new(None)),
        }
    }

    #[allow(dead_code)]
    pub fn set_forward_test_mode(&self, enabled: bool) {
        self.forward_test_mode.store(enabled, Ordering::Release);
    }

    pub fn forward_test_mode(&self) -> bool {
        self.forward_test_mode.load(Ordering::Acquire)
    }

    #[allow(dead_code)]
    pub fn set_snapshot_test_mode(&self, enabled: bool) {
        self.snapshot_test_mode.store(enabled, Ordering::Release);
    }

    pub fn snapshot_test_mode(&self) -> bool {
        self.snapshot_test_mode.load(Ordering::Acquire)
    }

    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub fn set_recovery_status(&self, recovery_status: RecoveryStatus) {
        *self
            .recovery_status
            .write()
            .expect("health recovery status lock poisoned") = recovery_status;
    }

    pub fn recovery_status(&self) -> RecoveryStatus {
        self.recovery_status
            .read()
            .expect("health recovery status lock poisoned")
            .clone()
    }

    /// §10.3 `/status` snapshot blocks (09f-2).
    pub fn set_snapshot_status(
        &self,
        status: Option<(SnapshotStatus, SnapshotClusterStatus)>,
    ) {
        *self
            .snapshot_status
            .write()
            .expect("health snapshot status lock poisoned") = status;
    }

    pub fn snapshot_status(&self) -> Option<(SnapshotStatus, SnapshotClusterStatus)> {
        self.snapshot_status
            .read()
            .expect("health snapshot status lock poisoned")
            .clone()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct HealthResponse {
    status_code: u16,
    reason: &'static str,
    body: String,
}

pub async fn serve(
    addr: SocketAddr,
    state: HealthState,
    root_range: Arc<RootRange>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind health listener on {addr}"))?;
    tracing::info!(%addr, "health listener ready");

    loop {
        let (stream, peer) = listener.accept().await.context("accept health client")?;
        let state = state.clone();
        let root_range = Arc::clone(&root_range);
        tokio::spawn(async move {
            if let Err(error) = handle_connection(stream, state, root_range).await {
                tracing::debug!(%peer, %error, "health connection failed");
            }
        });
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    state: HealthState,
    root_range: Arc<RootRange>,
) -> anyhow::Result<()> {
    let mut request = [0_u8; 1024];
    let read = stream.read(&mut request).await?;
    let path = request_path(&request[..read]).unwrap_or("/live");
    let response = response_for_path(path, &state, root_range.wal_is_healthy());
    stream.write_all(response.to_http().as_bytes()).await?;
    stream.shutdown().await?;
    Ok(())
}

fn request_path(request: &[u8]) -> Option<&str> {
    let request = std::str::from_utf8(request).ok()?;
    let first_line = request.lines().next()?;
    let mut parts = first_line.split_whitespace();
    let method = parts.next()?;
    let path = parts.next()?;
    if method == "GET" { Some(path) } else { None }
}

fn response_for_path(path: &str, state: &HealthState, wal_healthy: bool) -> HealthResponse {
    match path {
        "/ready" if !wal_healthy => HealthResponse {
            status_code: 503,
            reason: "Service Unavailable",
            body: "wal unhealthy\n".to_string(),
        },
        "/ready" if !state.is_ready() => HealthResponse {
            status_code: 503,
            reason: "Service Unavailable",
            body: "not ready\n".to_string(),
        },
        "/ready" | "/live" | "/healthz" | "/" => HealthResponse {
            status_code: 200,
            reason: "OK",
            body: "ok\n".to_string(),
        },
        "/status" => {
            #[derive(serde::Serialize)]
            #[serde(rename_all = "camelCase")]
            struct Status {
                wal_healthy: bool,
                #[serde(flatten)]
                recovery: RecoveryStatus,
                /// §10.3 `/status` snapshot block (09f-2). Absent when
                /// not raft-backed.
                #[serde(skip_serializing_if = "Option::is_none")]
                snapshot: Option<SnapshotStatus>,
                /// §10.3 `/status` snapshotCluster block (09f-2). Absent
                /// when not raft-backed.
                #[serde(skip_serializing_if = "Option::is_none")]
                snapshot_cluster: Option<SnapshotClusterStatus>,
            }
            let mut recovery = state.recovery_status();
            recovery.forward_test_mode = state.forward_test_mode();
            recovery.snapshot_test_mode = state.snapshot_test_mode();
            let (snapshot, snapshot_cluster) = match state.snapshot_status() {
                Some((snap, cluster)) => (Some(snap), Some(cluster)),
                None => (None, None),
            };
            HealthResponse {
                status_code: 200,
                reason: "OK",
                body: serde_json::to_string(&Status {
                    wal_healthy,
                    recovery,
                    snapshot,
                    snapshot_cluster,
                })
                .expect("serialize recovery status")
                    + "\n",
            }
        }
        _ => HealthResponse {
            status_code: 404,
            reason: "Not Found",
            body: "not found\n".to_string(),
        },
    }
}

impl HealthResponse {
    fn to_http(&self) -> String {
        format!(
            "HTTP/1.1 {} {}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            self.status_code,
            self.reason,
            self.body.len(),
            self.body
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ready_returns_unavailable_until_state_is_marked_ready() {
        let state = HealthState::new(false);

        assert_eq!(response_for_path("/ready", &state, true).status_code, 503);

        state.set_ready(true);

        assert_eq!(response_for_path("/ready", &state, true).status_code, 200);
    }

    #[test]
    fn live_ignores_readiness_state() {
        let state = HealthState::new(false);

        assert_eq!(response_for_path("/live", &state, true).status_code, 200);
    }

    #[test]
    fn root_path_keeps_legacy_health_behavior() {
        let state = HealthState::new(false);

        assert_eq!(response_for_path("/", &state, true).status_code, 200);
    }

    #[test]
    fn healthz_keeps_legacy_health_behavior() {
        let state = HealthState::new(false);

        assert_eq!(response_for_path("/healthz", &state, true).status_code, 200);
    }

    #[test]
    fn status_reports_recovery_watermark() {
        let state = HealthState::new(false);
        state.set_recovery_status(RecoveryStatus {
            root_descriptor_known: true,
            wal_replay_completed: true,
            last_replayed_tx_id: Some(2),
            last_replayed_ts: Some(2),
            archive_metadata_replayed: true,
            latest_recovery_artifact: None,
            forward_test_mode: false,
            snapshot_test_mode: false,
            range_catalog: RangeCatalogStatus {
                active_range_count: 2,
                last_split_tx_id: Some(2),
                last_merge_tx_id: None,
            },
        });

        let response = response_for_path("/status", &state, true);

        assert_eq!(response.status_code, 200);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&response.body).expect("status json"),
            serde_json::json!({
                "walHealthy": true,
                "rootDescriptorKnown": true,
                "walReplayCompleted": true,
                "lastReplayedTxId": 2,
                "lastReplayedTs": 2,
                "archiveMetadataReplayed": true,
                "latestRecoveryArtifact": null,
                "forwardTestMode": false,
                "snapshotTestMode": false,
                "rangeCatalog": {
                    "activeRangeCount": 2,
                    "lastSplitTxId": 2,
                    "lastMergeTxId": null,
                },
            })
        );
        assert!(
            response
                .to_http()
                .contains(&format!("content-length: {}", response.body.len()))
        );

        state.set_snapshot_test_mode(true);
        let with_snap_test = response_for_path("/status", &state, true);
        let json: serde_json::Value =
            serde_json::from_str(&with_snap_test.body).expect("status json with snapshotTestMode");
        assert_eq!(json["snapshotTestMode"], true);
    }

    #[test]
    fn wal_failure_overrides_readiness_and_is_visible_in_status() {
        let state = HealthState::new(true);
        let ready = response_for_path("/ready", &state, false);
        assert_eq!(ready.status_code, 503);
        assert_eq!(ready.body, "wal unhealthy\n");
        assert_eq!(response_for_path("/live", &state, false).status_code, 200);
        let status = response_for_path("/status", &state, false);
        let json: serde_json::Value = serde_json::from_str(&status.body).expect("status json");
        assert_eq!(json["walHealthy"], false);
    }

    #[test]
    fn status_does_not_affect_readiness() {
        let state = HealthState::new(false);
        state.set_recovery_status(RecoveryStatus {
            root_descriptor_known: true,
            wal_replay_completed: true,
            last_replayed_tx_id: Some(0),
            last_replayed_ts: Some(0),
            archive_metadata_replayed: true,
            latest_recovery_artifact: None,
            forward_test_mode: false,
            snapshot_test_mode: false,
            range_catalog: RangeCatalogStatus::default(),
        });

        assert_eq!(response_for_path("/status", &state, true).status_code, 200);
        assert_eq!(response_for_path("/ready", &state, true).status_code, 503);
    }
}
