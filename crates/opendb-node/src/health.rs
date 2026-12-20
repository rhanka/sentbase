use anyhow::Context;
use opendb_consensus::root_range::{RootRange, SnapshotClusterStatus, SnapshotStatus};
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
    pub fn set_snapshot_status(&self, status: Option<(SnapshotStatus, SnapshotClusterStatus)>) {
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

/// The real `/status` response body (design §13). Hoisted from
/// `response_for_path` so the golden-fixture test of lot 11d serializes
/// exactly the type the node serves; any drift in this type breaks that
/// test against the committed fixtures.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct StatusBody {
    wal_healthy: bool,
    #[serde(flatten)]
    recovery: RecoveryStatus,
    /// §10.3 `/status` snapshot block (09f-2). Absent when not raft-backed.
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot: Option<SnapshotStatus>,
    /// §10.3 `/status` snapshotCluster block (09f-2). Absent when not
    /// raft-backed.
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot_cluster: Option<SnapshotClusterStatus>,
}

fn status_body(state: &HealthState, wal_healthy: bool) -> StatusBody {
    let mut recovery = state.recovery_status();
    recovery.forward_test_mode = state.forward_test_mode();
    recovery.snapshot_test_mode = state.snapshot_test_mode();
    let (snapshot, snapshot_cluster) = match state.snapshot_status() {
        Some((snap, cluster)) => (Some(snap), Some(cluster)),
        None => (None, None),
    };
    StatusBody {
        wal_healthy,
        recovery,
        snapshot,
        snapshot_cluster,
    }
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
        "/status" => HealthResponse {
            status_code: 200,
            reason: "OK",
            body: serde_json::to_string(&status_body(state, wal_healthy))
                .expect("serialize recovery status")
                + "\n",
        },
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

    #[test]
    fn status_emits_snapshot_and_snapshot_cluster_blocks_golden_json() {
        use opendb_consensus::root_range::{SnapshotClusterPeerStatus, SnapshotTransferProgress};

        let state = HealthState::new(false);
        state.set_snapshot_test_mode(true);
        state.set_recovery_status(RecoveryStatus {
            root_descriptor_known: true,
            wal_replay_completed: true,
            last_replayed_tx_id: Some(10),
            last_replayed_ts: Some(100),
            archive_metadata_replayed: true,
            latest_recovery_artifact: None,
            forward_test_mode: false,
            snapshot_test_mode: false,
            range_catalog: RangeCatalogStatus {
                active_range_count: 1,
                last_split_tx_id: None,
                last_merge_tx_id: None,
            },
        });
        state.set_snapshot_status(Some((
            SnapshotStatus {
                last_log_id: Some("1:0:42".to_owned()),
                generation_index: Some(42),
                bytes: 8192,
                built_duration_ms: Some(17),
                last_error: Some("F-1 prior encode error".to_owned()),
                build_failures: 1,
                purged_log_id: Some("1:0:40".to_owned()),
                retained_log_entries: 3,
                wal_suffix_bytes: 512,
                rotation_failures: 0,
                rotation_last_error: None,
                transfer_bytes_sent: 4096,
                transfer_bytes_received: 0,
                sending_to: vec![SnapshotTransferProgress {
                    peer_id: 1,
                    bytes_done: 4096,
                    bytes_total: 8192,
                }],
                receiving_from: None,
            },
            SnapshotClusterStatus {
                receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: true,
                confirmed_voters: vec![0, 1],
                build_eligible: false,
                build_active: false,
                build_inactive_reason: Some("membership-unconfirmed"),
                latch_error: Some("latch sync fault".to_owned()),
                peers: vec![
                    SnapshotClusterPeerStatus {
                        node_id: 1,
                        receive_version: Some(1),
                        binary_version: Some("0.1.0".to_owned()),
                        state: "confirmed",
                        observed_age_ms: Some(250),
                    },
                    SnapshotClusterPeerStatus {
                        node_id: 2,
                        receive_version: None,
                        binary_version: None,
                        state: "unknown",
                        observed_age_ms: None,
                    },
                ],
            },
        )));

        let response = response_for_path("/status", &state, true);
        assert_eq!(response.status_code, 200);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&response.body).expect("status json"),
            serde_json::json!({
                "walHealthy": true,
                "rootDescriptorKnown": true,
                "walReplayCompleted": true,
                "lastReplayedTxId": 10,
                "lastReplayedTs": 100,
                "archiveMetadataReplayed": true,
                "latestRecoveryArtifact": null,
                "forwardTestMode": false,
                "snapshotTestMode": true,
                "rangeCatalog": {
                    "activeRangeCount": 1,
                    "lastSplitTxId": null,
                    "lastMergeTxId": null,
                },
                "snapshot": {
                    "lastLogId": "1:0:42",
                    "generationIndex": 42,
                    "bytes": 8192,
                    "builtDurationMs": 17,
                    "lastError": "F-1 prior encode error",
                    "buildFailures": 1,
                    "purgedLogId": "1:0:40",
                    "retainedLogEntries": 3,
                    "walSuffixBytes": 512,
                    "rotationFailures": 0,
                    "rotationLastError": null,
                    "transferBytesSent": 4096,
                    "transferBytesReceived": 0,
                    "sendingTo": [
                        {
                            "peerId": 1,
                            "bytesDone": 4096,
                            "bytesTotal": 8192,
                        }
                    ],
                    "receivingFrom": null,
                },
                "snapshotCluster": {
                    "receiveVersion": 1,
                    "binaryVersion": "0.1.0",
                    "finalized": true,
                    "confirmedVoters": [0, 1],
                    "buildActive": false,
                    "buildInactiveReason": "membership-unconfirmed",
                    "latchError": "latch sync fault",
                    "peers": [
                        {
                            "nodeId": 1,
                            "receiveVersion": 1,
                            "binaryVersion": "0.1.0",
                            "state": "confirmed",
                            "observedAgeMs": 250,
                        },
                        {
                            "nodeId": 2,
                            "receiveVersion": null,
                            "binaryVersion": null,
                            "state": "unknown",
                            "observedAgeMs": null,
                        },
                    ],
                },
            })
        );
        // `/ready` remains unaffected by `/status` snapshot blocks.
        assert_eq!(response_for_path("/ready", &state, true).status_code, 503);
    }

    /// Lot 11d golden fixtures: serialize the node's REAL `/status` body
    /// (`StatusBody`, the exact type `response_for_path` serves) for each
    /// envelope case and compare with the committed fixtures under
    /// `crates/opendb-node/tests/fixtures/`. The comparison is on the parsed
    /// JSON value, so formatting drift alone does not fail; any drift in the
    /// served type — a renamed field, a new block, a changed optionality —
    /// breaks this test. (The operator-side copy check in
    /// `recovery::envelope_fixture_tests::load_fixture` is byte-for-byte.)
    ///
    /// Regenerate switch: run the test with
    /// `OPENDB_STATUS_FIXTURES_REGENERATE=1` to rewrite the fixtures from
    /// the freshly serialized bodies, then review the diff and commit it.
    #[test]
    fn status_body_golden_fixtures_match_real_serialization() {
        use opendb_consensus::root_range::{SnapshotClusterPeerStatus, SnapshotTransferProgress};
        use std::path::PathBuf;

        const REGENERATE_ENV: &str = "OPENDB_STATUS_FIXTURES_REGENERATE";
        let fixture_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");

        // Case 1: current version — every block present, raft-backed node.
        let current = HealthState::new(true);
        current.set_recovery_status(RecoveryStatus {
            root_descriptor_known: true,
            wal_replay_completed: true,
            last_replayed_tx_id: Some(10),
            last_replayed_ts: Some(100),
            archive_metadata_replayed: true,
            latest_recovery_artifact: None,
            forward_test_mode: false,
            snapshot_test_mode: false,
            range_catalog: RangeCatalogStatus {
                active_range_count: 1,
                last_split_tx_id: None,
                last_merge_tx_id: None,
            },
        });
        current.set_snapshot_status(Some((
            SnapshotStatus {
                last_log_id: Some("1:0:42".to_owned()),
                generation_index: Some(42),
                bytes: 8192,
                built_duration_ms: Some(17),
                last_error: Some("F-1 prior encode error".to_owned()),
                build_failures: 1,
                purged_log_id: Some("1:0:40".to_owned()),
                retained_log_entries: 3,
                wal_suffix_bytes: 512,
                rotation_failures: 0,
                rotation_last_error: None,
                transfer_bytes_sent: 4096,
                transfer_bytes_received: 0,
                sending_to: vec![SnapshotTransferProgress {
                    peer_id: 1,
                    bytes_done: 4096,
                    bytes_total: 8192,
                }],
                receiving_from: None,
            },
            SnapshotClusterStatus {
                receive_version: 1,
                binary_version: "0.1.0".to_owned(),
                finalized: true,
                confirmed_voters: vec![0, 1],
                build_eligible: false,
                build_active: false,
                build_inactive_reason: Some("membership-unconfirmed"),
                latch_error: Some("latch sync fault".to_owned()),
                peers: vec![
                    SnapshotClusterPeerStatus {
                        node_id: 1,
                        receive_version: Some(1),
                        binary_version: Some("0.1.0".to_owned()),
                        state: "confirmed",
                        observed_age_ms: Some(250),
                    },
                    SnapshotClusterPeerStatus {
                        node_id: 2,
                        receive_version: None,
                        binary_version: None,
                        state: "unknown",
                        observed_age_ms: None,
                    },
                ],
            },
        )));

        // Case 2: missing optional blocks — not raft-backed, so `snapshot`
        // and `snapshotCluster` are absent from the body.
        let missing_blocks = HealthState::new(false);
        missing_blocks.set_recovery_status(RecoveryStatus {
            root_descriptor_known: true,
            wal_replay_completed: false,
            last_replayed_tx_id: None,
            last_replayed_ts: None,
            archive_metadata_replayed: false,
            latest_recovery_artifact: Some("artifact-7".to_owned()),
            forward_test_mode: false,
            snapshot_test_mode: false,
            range_catalog: RangeCatalogStatus::default(),
        });

        // Case 3: nested additive fields — a node build that already emits
        // fields this fixture set does not know yet. They are added to the
        // serialized body as JSON, not to the Rust type, and the operator
        // must ignore them (verified on the operator side, lot 11d).
        let nested_additive = {
            let mut value = serde_json::to_value(status_body(&current, true))
                .expect("serialize current status body");
            value["rangeCatalog"]["futureNestedField"] = serde_json::json!({ "deep": [1, 2] });
            value["futureTopLevelBlock"] = serde_json::json!({ "nested": { "additive": true } });
            value
        };

        // Case 4: mixed version — an older node body that predates the
        // `forwardTestMode` / `snapshotTestMode` fields and the
        // `rangeCatalog` block, plus a newer additive field the operator
        // does not know.
        let mixed_version = serde_json::json!({
            "walHealthy": true,
            "rootDescriptorKnown": true,
            "walReplayCompleted": true,
            "lastReplayedTxId": 3,
            "lastReplayedTs": 3,
            "archiveMetadataReplayed": true,
            "latestRecoveryArtifact": null,
            "futureMixedField": "additive",
        });

        let cases: [(&str, serde_json::Value); 4] = [
            (
                "status-current.json",
                serde_json::to_value(status_body(&current, true))
                    .expect("serialize current status body"),
            ),
            (
                "status-missing-blocks.json",
                serde_json::to_value(status_body(&missing_blocks, false))
                    .expect("serialize missing-blocks status body"),
            ),
            ("status-nested-additive.json", nested_additive),
            ("status-mixed-version.json", mixed_version),
        ];

        // Regeneration is opt-in and exact: only `OPENDB_STATUS_FIXTURES_REGENERATE=1`
        // rewrites the committed fixtures; any other value (including `=0`,
        // `=false` or an empty value) leaves them untouched and keeps the
        // drift assertion active.
        let regenerate = matches!(std::env::var(REGENERATE_ENV).as_deref(), Ok("1"));
        for (name, body) in &cases {
            let path = fixture_dir.join(name);
            // Fixture files carry a trailing newline; the comparison is on
            // the parsed JSON value so formatting drift alone does not fail.
            let expected = serde_json::to_string_pretty(body).expect("serialize fixture") + "\n";
            if regenerate {
                std::fs::write(&path, expected.as_bytes())
                    .unwrap_or_else(|error| panic!("write fixture {}: {error}", path.display()));
                continue;
            }
            let committed = std::fs::read_to_string(&path).unwrap_or_else(|error| {
                panic!(
                    "read fixture {} (run with {REGENERATE_ENV}=1 to create it): {error}",
                    path.display()
                )
            });
            let committed_value: serde_json::Value = serde_json::from_str(&committed)
                .unwrap_or_else(|error| panic!("parse fixture {}: {error}", path.display()));
            assert_eq!(
                &committed_value, body,
                "fixture {name} drifted from the real /status serialization; \
                 re-run with {REGENERATE_ENV}=1, review the diff and commit it"
            );
        }
    }
}
