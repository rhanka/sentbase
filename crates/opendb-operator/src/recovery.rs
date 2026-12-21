use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Lot 11d (spec §12.2 Operator, §14): bound the `/status` response while
/// reading. The header block is capped at [`MAX_STATUS_HEADER_BYTES`] and
/// the body at [`MAX_STATUS_BODY_BYTES`]; exceeding either cap is refused
/// during the read, before the oversized bytes are buffered.
pub const MAX_STATUS_HEADER_BYTES: usize = 16 * 1024;
pub const MAX_STATUS_BODY_BYTES: usize = 1024 * 1024;

/// Lot 11d: the `/status` decoder is additive. Unknown fields — at the top
/// level and nested inside known blocks — are ignored so a newer node body
/// still decodes on an older operator; required-field and type failures
/// remain hard decode errors. `deny_unknown_fields` is deliberately absent.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodRecoveryStatus {
    pub root_descriptor_known: bool,
    pub wal_replay_completed: bool,
    #[serde(default)]
    pub last_replayed_tx_id: Option<u64>,
    #[serde(default)]
    pub last_replayed_ts: Option<u64>,
    pub archive_metadata_replayed: bool,
    #[serde(default)]
    pub latest_recovery_artifact: Option<String>,
    #[serde(default)]
    pub range_catalog: Option<PodRangeCatalogStatus>,
    /// Lot 11j (§12.2 Operator): the §13 `raft` block, decoded additively so
    /// the advisory `PeerTransportSecure` condition can read the reported
    /// membership. Absent on a pre-11e node.
    #[serde(default)]
    pub raft: Option<PodRaftStatus>,
    /// Lot 11j (§12.2 Operator): the §13 `peerTls` block. Absent on a
    /// pre-11e node or a node whose mode is `off`.
    #[serde(default)]
    pub peer_tls: Option<PodPeerTlsStatus>,
}

/// Lot 11j: the §13 `raft` block, restricted to the fields the operator
/// condition reads. Every other field of the block stays additive-ignored.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodRaftStatus {
    #[serde(default)]
    pub leader_id: Option<u64>,
    #[serde(default)]
    pub membership_log_id: Option<String>,
    #[serde(default)]
    pub voters: Vec<u64>,
    #[serde(default)]
    pub learners: Vec<u64>,
}

/// Lot 11j: the §13 `peerTls` block, restricted to the fields the operator
/// condition reads (`mode`, `enforced`, `fleetState`, `cluster`, `nodeId`,
/// `certificate`, `intermediates`, `trustAnchors`, `reload`, `peers`).
/// Counters and the remaining fields stay additive-ignored.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodPeerTlsStatus {
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub enforced: Option<bool>,
    #[serde(default)]
    pub fleet_state: Option<String>,
    #[serde(default)]
    pub cluster: Option<String>,
    #[serde(default)]
    pub node_id: Option<u64>,
    #[serde(default)]
    pub certificate: Option<PodPeerTlsCertificate>,
    #[serde(default)]
    pub intermediates: Vec<PodPeerTlsIntermediate>,
    #[serde(default)]
    pub trust_anchors: Vec<PodPeerTlsAnchor>,
    #[serde(default)]
    pub reload: Option<PodPeerTlsReload>,
    #[serde(default)]
    pub peers: Vec<PodPeerTlsPeer>,
}

/// Lot 11j: the leaf certificate summary of the §13 `peerTls.certificate`
/// block. `state` is one of `ok`, `expiring`, `expired`, `not-yet-valid`
/// (§12.1); anything else is not usable material. `identity` is the leaf's
/// URI SAN (`opendb://<cluster>/node/<id>`, §6.2) and is validated against
/// the reported `cluster` and `nodeId` by the operator condition (review
/// P1-5: a decoded-but-unchecked identity would let a foreign-cluster
/// certificate pass as usable material).
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodPeerTlsCertificate {
    #[serde(default)]
    pub identity: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
}

/// Lot 11j: one intermediate of the §13 `peerTls.intermediates` block.
/// `state` is one of `ok`, `expiring`, `expired`, `not-yet-valid` (§12.1);
/// an expired or not-yet-valid intermediate in the served chain is not
/// usable material (review P1-5: the block was decoded-ignored before).
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodPeerTlsIntermediate {
    #[serde(default)]
    pub state: Option<String>,
}

/// Lot 11j: one trust anchor of the §13 `peerTls.trustAnchors` block.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodPeerTlsAnchor {
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub in_use: Option<bool>,
}

/// Lot 11j: the §13 `peerTls.reload` block. A failed last attempt means the
/// node may still be serving a superseded generation.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodPeerTlsReload {
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub failures: Option<u64>,
}

/// Lot 11j: one entry of the §13 `peerTls.peers` block — the freshness
/// evidence toward one other member. `outbound`/`inbound` are each
/// `tls-ok`, `legacy-plaintext`, `auth-failed`, `unreachable` or `unknown`;
/// the ages are the §10.3 observation ages in milliseconds.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodPeerTlsPeer {
    #[serde(default)]
    pub node_id: Option<u64>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub outbound: Option<String>,
    #[serde(default)]
    pub inbound: Option<String>,
    #[serde(default)]
    pub outbound_age_ms: Option<u64>,
    #[serde(default)]
    pub inbound_age_ms: Option<u64>,
}

/// Lot 11d: nested additive fields inside `rangeCatalog` are ignored too.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodRangeCatalogStatus {
    pub active_range_count: usize,
    #[serde(default)]
    pub last_split_tx_id: Option<u64>,
    #[serde(default)]
    pub last_merge_tx_id: Option<u64>,
}

#[derive(Debug, Error)]
pub enum FetchError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("non-200 status: {0}")]
    HttpStatus(u16),
    #[error("malformed http response")]
    MalformedResponse,
    #[error("decode: {0}")]
    Decode(serde_json::Error),
    #[error("timeout")]
    Timeout,
    /// Lot 11d: the response exceeded a read cap (headers or body). Refused
    /// while reading, not after buffering.
    #[error("response exceeds the {0} read cap")]
    Oversized(&'static str),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FetchErrorSummary {
    Unreachable,
    HttpStatus(u16),
    MalformedResponse,
    Decode,
    Timeout,
    /// Lot 11d: an oversized header block or body.
    Oversized,
}

pub fn summarize_fetch_error(error: &FetchError) -> FetchErrorSummary {
    match error {
        FetchError::Io(_) => FetchErrorSummary::Unreachable,
        FetchError::HttpStatus(code) => FetchErrorSummary::HttpStatus(*code),
        FetchError::MalformedResponse => FetchErrorSummary::MalformedResponse,
        FetchError::Decode(_) => FetchErrorSummary::Decode,
        FetchError::Timeout => FetchErrorSummary::Timeout,
        FetchError::Oversized(_) => FetchErrorSummary::Oversized,
    }
}

#[async_trait::async_trait]
pub trait RecoveryStatusFetcher: Send + Sync {
    // async_trait adds #[must_use] to a future that already carries the attribute.
    #[allow(clippy::double_must_use)]
    async fn fetch(
        &self,
        pod_name: &str,
        pod_ip: &str,
        port: u16,
    ) -> Result<PodRecoveryStatus, FetchError>;
}

#[derive(Clone, Debug)]
pub struct HttpRecoveryStatusFetcher {
    timeout: Duration,
}

impl HttpRecoveryStatusFetcher {
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }
}

#[async_trait::async_trait]
impl RecoveryStatusFetcher for HttpRecoveryStatusFetcher {
    async fn fetch(
        &self,
        _pod_name: &str,
        pod_ip: &str,
        port: u16,
    ) -> Result<PodRecoveryStatus, FetchError> {
        let request =
            format!("GET /status HTTP/1.1\r\nhost: {pod_ip}:{port}\r\nconnection: close\r\n\r\n");
        let mut conn = tokio::time::timeout(self.timeout, TcpStream::connect((pod_ip, port)))
            .await
            .map_err(|_| FetchError::Timeout)??;

        let body = tokio::time::timeout(self.timeout, async {
            conn.write_all(request.as_bytes()).await?;
            read_bounded_response(&mut conn).await
        })
        .await
        .map_err(|_| FetchError::Timeout)??;
        serde_json::from_slice::<PodRecoveryStatus>(&body).map_err(FetchError::Decode)
    }
}

/// Lot 11d: read one HTTP response with both caps enforced while reading.
///
/// The header block is read in bounded chunks up to [`MAX_STATUS_HEADER_BYTES`]
/// looking for the `\r\n\r\n` terminator; a header block that grows past the
/// cap is refused immediately. The status code is checked right after the
/// header block, before any body byte is read, so a non-200 answer fails as
/// [`FetchError::HttpStatus`] even when its body is oversized or stalled.
/// The body is then read into a buffer capped at [`MAX_STATUS_BODY_BYTES`];
/// one extra probe byte detects a body that continues past the cap. Neither
/// cap is checked after the fact on an unbounded buffer.
async fn read_bounded_response(conn: &mut TcpStream) -> Result<Vec<u8>, FetchError> {
    // Chunked reads keep the number of read calls low; the terminator scan
    // only resumes at the previous chunk's tail, so the whole scan is O(n)
    // over the header instead of O(n^2) byte-by-byte rescans.
    let mut header = Vec::with_capacity(4096);
    let mut scanned = 0usize;
    let header_end = loop {
        if let Some(relative) = find_header_end(&header[scanned..]) {
            break scanned + relative;
        }
        // A terminator spans at most 4 bytes; keep the last 3 unscanned.
        scanned = header.len().saturating_sub(3);
        if header.len() >= MAX_STATUS_HEADER_BYTES {
            return Err(FetchError::Oversized("header"));
        }
        let mut chunk = [0_u8; 4096];
        let wanted = chunk.len().min(MAX_STATUS_HEADER_BYTES - header.len());
        let read = conn.read(&mut chunk[..wanted]).await?;
        if read == 0 {
            return Err(FetchError::MalformedResponse);
        }
        header.extend_from_slice(&chunk[..read]);
    };

    let status_code = parse_status_code(&header[..header_end])?;
    if status_code != 200 {
        return Err(FetchError::HttpStatus(status_code));
    }

    // A chunk can carry body bytes past the terminator; they are the start
    // of the body, not lost.
    let mut body = header[header_end + 4..].to_vec();
    // Read at most MAX_STATUS_BODY_BYTES in total into a capped buffer,
    // then probe one more byte: a body that continues past the cap is
    // refused while reading, before the oversized bytes are buffered.
    let remaining = MAX_STATUS_BODY_BYTES.saturating_sub(body.len());
    let mut limited = conn.take(remaining as u64);
    limited.read_to_end(&mut body).await?;
    let mut probe = [0_u8; 1];
    if conn.read(&mut probe).await? > 0 {
        return Err(FetchError::Oversized("body"));
    }
    Ok(body)
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

fn parse_status_code(header_block: &[u8]) -> Result<u16, FetchError> {
    let header_text =
        std::str::from_utf8(header_block).map_err(|_| FetchError::MalformedResponse)?;
    let mut header_lines = header_text.split("\r\n");
    let status_line = header_lines.next().ok_or(FetchError::MalformedResponse)?;
    let mut status_parts = status_line.split_whitespace();
    let _http = status_parts.next().ok_or(FetchError::MalformedResponse)?;
    status_parts
        .next()
        .ok_or(FetchError::MalformedResponse)?
        .parse()
        .map_err(|_| FetchError::MalformedResponse)
}

#[derive(Clone, Debug)]
pub struct ObservedPodRecovery {
    pub name: String,
    pub running: bool,
    pub status: Result<PodRecoveryStatus, FetchErrorSummary>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterRecoveryAggregate {
    pub observed_running_pods: i32,
    pub root_descriptor_known_pods: i32,
    pub wal_replay_completed_pods: i32,
    pub archive_metadata_replayed_pods: i32,
    pub unreachable_pods: i32,
    pub last_replayed_tx_id: Option<u64>,
    pub last_replayed_ts: Option<u64>,
    pub latest_recovery_artifact: Option<String>,
    pub range_catalog_reporting_pods: i32,
    pub range_catalog_active_counts: std::collections::BTreeSet<usize>,
    pub range_catalog_last_split_tx_id: Option<u64>,
    pub range_catalog_last_merge_tx_id: Option<u64>,
}

pub fn aggregate_cluster_recovery(
    observed: &[ObservedPodRecovery],
) -> Option<ClusterRecoveryAggregate> {
    let running: Vec<&ObservedPodRecovery> = observed.iter().filter(|pod| pod.running).collect();
    if running.is_empty() {
        return None;
    }

    let mut root = 0;
    let mut wal = 0;
    let mut archive = 0;
    let mut unreachable = 0;
    let mut last_tx: Option<u64> = None;
    let mut last_ts: Option<u64> = None;
    let mut artifact_candidates: Vec<(String, String)> = Vec::new();
    let mut range_catalog_reporting = 0;
    let mut range_catalog_active_counts = std::collections::BTreeSet::new();
    let mut range_catalog_last_split: Option<u64> = None;
    let mut range_catalog_last_merge: Option<u64> = None;

    for pod in &running {
        match &pod.status {
            Ok(status) => {
                if status.root_descriptor_known {
                    root += 1;
                }
                if status.wal_replay_completed {
                    wal += 1;
                }
                if status.archive_metadata_replayed {
                    archive += 1;
                }
                last_tx = max_option(last_tx, status.last_replayed_tx_id);
                last_ts = max_option(last_ts, status.last_replayed_ts);
                if let Some(artifact) = &status.latest_recovery_artifact {
                    artifact_candidates.push((pod.name.clone(), artifact.clone()));
                }
                if let Some(catalog) = &status.range_catalog {
                    range_catalog_reporting += 1;
                    range_catalog_active_counts.insert(catalog.active_range_count);
                    range_catalog_last_split =
                        max_option(range_catalog_last_split, catalog.last_split_tx_id);
                    range_catalog_last_merge =
                        max_option(range_catalog_last_merge, catalog.last_merge_tx_id);
                }
            }
            Err(_) => unreachable += 1,
        }
    }

    artifact_candidates.sort_by(|a, b| a.0.cmp(&b.0));
    let latest_recovery_artifact = artifact_candidates.into_iter().next().map(|(_, a)| a);

    Some(ClusterRecoveryAggregate {
        observed_running_pods: running.len() as i32,
        root_descriptor_known_pods: root,
        wal_replay_completed_pods: wal,
        archive_metadata_replayed_pods: archive,
        unreachable_pods: unreachable,
        last_replayed_tx_id: last_tx,
        last_replayed_ts: last_ts,
        latest_recovery_artifact,
        range_catalog_reporting_pods: range_catalog_reporting,
        range_catalog_active_counts,
        range_catalog_last_split_tx_id: range_catalog_last_split,
        range_catalog_last_merge_tx_id: range_catalog_last_merge,
    })
}

fn max_option(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

#[cfg(test)]
mod fetcher_tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddr};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    async fn spawn_fake_status_server(body: &str, status: u16) -> u16 {
        spawn_raw_status_server(format!(
            "HTTP/1.1 {status} OK\r\ncontent-length: {len}\r\nconnection: close\r\n\r\n{body}",
            len = body.len()
        ))
        .await
    }

    async fn spawn_raw_status_server(response: String) -> u16 {
        spawn_status_server(move |mut stream| {
            let response = response.clone();
            async move {
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        })
        .await
    }

    /// Spawn a fake /status server whose handler owns the accepted socket.
    /// The handler reads the request first, like the real node's health
    /// handler does: closing a socket with unread received bytes makes the
    /// kernel send RST, which would race the client's read of a large
    /// response with ECONNRESET.
    async fn spawn_status_server<F, Fut>(handler: F) -> u16
    where
        F: Fn(TcpStream) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send,
    {
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("bind fake /status server");
        let port = listener.local_addr().expect("addr").port();
        let handler = std::sync::Arc::new(handler);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut request = [0_u8; 1024];
                let _ = stream.read(&mut request).await;
                let handler = handler.clone();
                tokio::spawn(async move {
                    handler(stream).await;
                });
            }
        });
        port
    }

    fn valid_body() -> &'static str {
        r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"archiveMetadataReplayed":true}"#
    }

    fn status_response(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    #[tokio::test]
    async fn http_fetcher_parses_recovery_status() {
        let port = spawn_fake_status_server(
            r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"lastReplayedTxId":7,"lastReplayedTs":7,"archiveMetadataReplayed":true,"latestRecoveryArtifact":null}"#,
            200,
        )
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(2));
        let status = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect("recovery status fetch");

        assert!(status.root_descriptor_known);
        assert!(status.wal_replay_completed);
        assert_eq!(status.last_replayed_tx_id, Some(7));
        assert_eq!(status.last_replayed_ts, Some(7));
        assert!(status.archive_metadata_replayed);
        assert_eq!(status.latest_recovery_artifact, None);
    }

    #[tokio::test]
    async fn http_fetcher_rejects_non_200() {
        let port = spawn_fake_status_server("not found\n", 404).await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(2));
        let error = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect_err("non-200 must be a fetch error");

        assert!(matches!(error, FetchError::HttpStatus(404)));
    }

    /// Lot 11d: the envelope is additive — an unknown top-level field no
    /// longer fails the decode.
    #[tokio::test]
    async fn http_fetcher_ignores_unknown_top_level_field() {
        let port = spawn_fake_status_server(
            r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"lastReplayedTxId":1,"lastReplayedTs":1,"archiveMetadataReplayed":true,"latestRecoveryArtifact":null,"surprise":true}"#,
            200,
        )
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(2));
        let status = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect("unknown additive field must be ignored");

        assert!(status.root_descriptor_known);
        assert_eq!(status.last_replayed_tx_id, Some(1));
    }

    /// Lot 11d: nested additive fields inside a known block are ignored.
    #[tokio::test]
    async fn http_fetcher_ignores_nested_additive_field_in_range_catalog() {
        let port = spawn_fake_status_server(
            r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"lastReplayedTxId":2,"lastReplayedTs":2,"archiveMetadataReplayed":true,"latestRecoveryArtifact":null,"rangeCatalog":{"activeRangeCount":2,"lastSplitTxId":2,"lastMergeTxId":null,"futureNested":{"deep":[1,2]}}}"#,
            200,
        )
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(2));
        let status = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect("nested additive field must be ignored");

        let catalog = status.range_catalog.expect("range catalog populated");
        assert_eq!(catalog.active_range_count, 2);
        assert_eq!(catalog.last_split_tx_id, Some(2));
    }

    /// Lot 11d: a required-field failure is still reported.
    #[tokio::test]
    async fn http_fetcher_reports_missing_required_field() {
        let port = spawn_fake_status_server(
            r#"{"walReplayCompleted":true,"archiveMetadataReplayed":true}"#,
            200,
        )
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(2));
        let error = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect_err("missing required field must fail decode");

        assert!(matches!(error, FetchError::Decode(_)));
    }

    /// Lot 11d: a type failure is still reported.
    #[tokio::test]
    async fn http_fetcher_reports_type_failure() {
        let port = spawn_fake_status_server(
            r#"{"rootDescriptorKnown":"yes","walReplayCompleted":true,"archiveMetadataReplayed":true}"#,
            200,
        )
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(2));
        let error = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect_err("wrong type must fail decode");

        assert!(matches!(error, FetchError::Decode(_)));
    }

    #[tokio::test]
    async fn http_fetcher_accepts_legacy_status_without_range_catalog() {
        let port = spawn_fake_status_server(
            r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"lastReplayedTxId":1,"lastReplayedTs":1,"archiveMetadataReplayed":true,"latestRecoveryArtifact":null}"#,
            200,
        )
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(2));
        let status = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect("legacy status payload must decode");

        assert!(status.range_catalog.is_none());
    }

    #[tokio::test]
    async fn http_fetcher_parses_new_range_catalog_block() {
        let port = spawn_fake_status_server(
            r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"lastReplayedTxId":2,"lastReplayedTs":2,"archiveMetadataReplayed":true,"latestRecoveryArtifact":null,"rangeCatalog":{"activeRangeCount":2,"lastSplitTxId":2,"lastMergeTxId":null}}"#,
            200,
        )
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(2));
        let status = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect("range catalog payload must decode");

        let catalog = status.range_catalog.expect("range catalog populated");
        assert_eq!(catalog.active_range_count, 2);
        assert_eq!(catalog.last_split_tx_id, Some(2));
        assert!(catalog.last_merge_tx_id.is_none());
    }

    /// Lot 11d: an oversized header block is refused while reading.
    #[tokio::test]
    async fn http_fetcher_refuses_oversized_headers_while_reading() {
        let mut response = String::from("HTTP/1.1 200 OK\r\n");
        for index in 0..MAX_STATUS_HEADER_BYTES {
            response.push_str(&format!("x-pad-{index}: v\r\n"));
        }
        response.push_str("\r\n{}");
        let port = spawn_raw_status_server(response).await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(5));
        let error = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect_err("oversized headers must be refused");

        assert!(matches!(error, FetchError::Oversized("header")));
        assert_eq!(summarize_fetch_error(&error), FetchErrorSummary::Oversized);
    }

    /// Lot 11d review r1 (P1): the refusal must happen while reading, not
    /// after buffering. The server sends a header block past the cap and
    /// then stalls with the socket open (no EOF); an unbounded
    /// read-to-end followed by a post-buffer check would hang until the
    /// timeout, so this test only passes when the cap is enforced during
    /// the read.
    #[tokio::test]
    async fn http_fetcher_refuses_oversized_headers_from_a_stalling_server() {
        let mut header = String::from("HTTP/1.1 200 OK\r\n");
        for index in 0..MAX_STATUS_HEADER_BYTES {
            header.push_str(&format!("x-pad-{index}: v\r\n"));
        }
        // Past the cap, no terminator, and the socket stays open.
        let port = spawn_status_server(move |mut stream| {
            let header = header.clone();
            async move {
                let _ = stream.write_all(header.as_bytes()).await;
                // Stall: keep the socket open without sending EOF.
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        })
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(10));
        let started = std::time::Instant::now();
        let error = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect_err("oversized headers must be refused while reading");

        assert!(matches!(error, FetchError::Oversized("header")));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "refusal must return promptly, well before the 10s timeout (took {:?})",
            started.elapsed()
        );
    }

    /// Lot 11d: an oversized body is refused while reading, not after
    /// buffering: the reader caps the body at MAX_STATUS_BODY_BYTES and
    /// refuses as soon as more bytes arrive.
    #[tokio::test]
    async fn http_fetcher_refuses_oversized_body_while_reading() {
        let body = "x".repeat(MAX_STATUS_BODY_BYTES + 1);
        let port = spawn_raw_status_server(status_response(&body)).await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(5));
        let error = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect_err("oversized body must be refused");

        assert!(matches!(error, FetchError::Oversized("body")));
    }

    /// Lot 11d review r1 (P1): the server streams body chunks past the cap
    /// and never sends EOF. An unbounded read-to-end followed by a
    /// post-buffer check would hang until the timeout; the bounded reader
    /// must refuse as soon as the probe byte arrives.
    #[tokio::test]
    async fn http_fetcher_refuses_oversized_body_from_a_streaming_server() {
        let port = spawn_status_server(move |mut stream| async move {
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                MAX_STATUS_BODY_BYTES + 1
            );
            let _ = stream.write_all(head.as_bytes()).await;
            let chunk = vec![b'x'; 64 * 1024];
            // Stream past the cap without ever closing the socket.
            for _ in 0..(MAX_STATUS_BODY_BYTES / chunk.len() + 2) {
                if stream.write_all(&chunk).await.is_err() {
                    // The client dropped the connection after refusing.
                    break;
                }
            }
            // Keep the socket open: no EOF.
            tokio::time::sleep(Duration::from_secs(30)).await;
        })
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(10));
        let started = std::time::Instant::now();
        let error = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect_err("oversized body must be refused while reading");

        assert!(matches!(error, FetchError::Oversized("body")));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "refusal must return promptly, well before the 10s timeout (took {:?})",
            started.elapsed()
        );
    }

    /// Lot 11d: a body exactly at the cap still decodes (the cap is a
    /// bound, not an off-by-one refusal).
    #[tokio::test]
    async fn http_fetcher_accepts_body_at_the_cap() {
        // A JSON string body padded with whitespace to exactly the cap.
        let mut body = String::from(valid_body());
        while body.len() < MAX_STATUS_BODY_BYTES {
            body.push(' ');
        }
        assert_eq!(body.len(), MAX_STATUS_BODY_BYTES);
        let port = spawn_raw_status_server(status_response(&body)).await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(5));
        let status = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect("body at the cap must decode");

        assert!(status.root_descriptor_known);
    }

    /// Lot 11d review r1 (P2): a header block exactly at the cap, with its
    /// terminator as the last bytes, is accepted; one byte past the cap is
    /// refused. Both directions pin the boundary.
    #[tokio::test]
    async fn http_fetcher_header_cap_boundary() {
        // Header block of exactly MAX_STATUS_HEADER_BYTES bytes: the status
        // line, one padding header line, then the empty line that terminates
        // the block (\r\n\r\n as the last 4 bytes).
        let status_line = "HTTP/1.1 200 OK\r\n";
        let pad_header = "x-pad: ";
        let block_tail = "\r\n\r\n";
        let pad_len =
            MAX_STATUS_HEADER_BYTES - status_line.len() - pad_header.len() - block_tail.len();
        let mut at_cap = String::from(status_line);
        at_cap.push_str(pad_header);
        at_cap.push_str(&"x".repeat(pad_len));
        at_cap.push_str(block_tail);
        assert_eq!(at_cap.len(), MAX_STATUS_HEADER_BYTES);
        assert!(at_cap.ends_with("\r\n\r\n"));
        let port = spawn_raw_status_server(format!("{at_cap}{}", valid_body())).await;
        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(5));
        fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect("header block exactly at the cap must be accepted");

        // One byte past the cap: the terminator's last byte sits beyond the
        // cap, so the header is refused while reading.
        let mut over_cap = String::from(status_line);
        over_cap.push_str(pad_header);
        over_cap.push_str(&"x".repeat(pad_len + 1));
        over_cap.push_str(block_tail);
        assert_eq!(over_cap.len(), MAX_STATUS_HEADER_BYTES + 1);
        let port = spawn_raw_status_server(format!("{over_cap}{}", valid_body())).await;
        let error = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect_err("header block one byte past the cap must be refused");
        assert!(matches!(error, FetchError::Oversized("header")));
    }

    /// Lot 11d review r1 (P2): a non-200 status is reported from the header
    /// alone, before any body byte is read — even when the body is
    /// oversized or never finishes.
    #[tokio::test]
    async fn http_fetcher_reports_non_200_before_reading_the_body() {
        let port = spawn_status_server(move |mut stream| async move {
            let _ = stream
                .write_all(b"HTTP/1.1 503 OK\r\ncontent-length: 999999999\r\n\r\n")
                .await;
            // Stall with the socket open: the body never arrives and never
            // ends. Only a status check before the body read returns 503.
            tokio::time::sleep(Duration::from_secs(30)).await;
        })
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(10));
        let started = std::time::Instant::now();
        let error = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect_err("non-200 must be reported from the header");

        assert!(matches!(error, FetchError::HttpStatus(503)));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "status must be reported before the body read (took {:?})",
            started.elapsed()
        );
    }

    /// Lot 11d review r1 (P2): a server that stalls mid-response hits the
    /// fetch timeout.
    #[tokio::test]
    async fn http_fetcher_times_out_on_a_stalled_response() {
        let port = spawn_status_server(move |mut stream| async move {
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n{")
                .await;
            // Stall mid-body, socket open, no EOF.
            tokio::time::sleep(Duration::from_secs(30)).await;
        })
        .await;

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_millis(500));
        let error = fetcher
            .fetch("opendb-0", "127.0.0.1", port)
            .await
            .expect_err("a stalled response must time out");

        assert!(matches!(error, FetchError::Timeout));
        assert_eq!(summarize_fetch_error(&error), FetchErrorSummary::Timeout);
    }

    /// Lot 11d review r1 (P2): each required field fails the decode when
    /// missing or mistyped — `walReplayCompleted`, `archiveMetadataReplayed`
    /// and the nested `rangeCatalog.activeRangeCount`.
    #[tokio::test]
    async fn http_fetcher_reports_missing_or_mistyped_required_fields() {
        let cases: [(&str, &str); 6] = [
            (
                "missing walReplayCompleted",
                r#"{"rootDescriptorKnown":true,"archiveMetadataReplayed":true}"#,
            ),
            (
                "mistyped walReplayCompleted",
                r#"{"rootDescriptorKnown":true,"walReplayCompleted":"yes","archiveMetadataReplayed":true}"#,
            ),
            (
                "missing archiveMetadataReplayed",
                r#"{"rootDescriptorKnown":true,"walReplayCompleted":true}"#,
            ),
            (
                "mistyped archiveMetadataReplayed",
                r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"archiveMetadataReplayed":1}"#,
            ),
            (
                "missing rangeCatalog.activeRangeCount",
                r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"archiveMetadataReplayed":true,"rangeCatalog":{"lastSplitTxId":null}}"#,
            ),
            (
                "mistyped rangeCatalog.activeRangeCount",
                r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"archiveMetadataReplayed":true,"rangeCatalog":{"activeRangeCount":"two"}}"#,
            ),
        ];

        let fetcher = HttpRecoveryStatusFetcher::new(Duration::from_secs(2));
        for (case, body) in cases {
            let port = spawn_fake_status_server(body, 200).await;
            let error = fetcher
                .fetch("opendb-0", "127.0.0.1", port)
                .await
                .expect_err(case);
            assert!(
                matches!(error, FetchError::Decode(_)),
                "{case} must fail the decode, got {error:?}"
            );
            assert_eq!(summarize_fetch_error(&error), FetchErrorSummary::Decode);
        }
    }
}

#[cfg(test)]
mod aggregate_tests {
    use super::*;

    fn ok_pod(name: &str, tx: u64) -> ObservedPodRecovery {
        ObservedPodRecovery {
            name: name.to_string(),
            running: true,
            status: Ok(PodRecoveryStatus {
                root_descriptor_known: true,
                wal_replay_completed: true,
                last_replayed_tx_id: Some(tx),
                last_replayed_ts: Some(tx),
                archive_metadata_replayed: true,
                latest_recovery_artifact: None,
                range_catalog: None,
                raft: None,
                peer_tls: None,
            }),
        }
    }

    #[test]
    fn aggregate_is_empty_when_no_running_pods() {
        let aggregate = aggregate_cluster_recovery(&[]);
        assert!(aggregate.is_none());
    }

    #[test]
    fn aggregate_is_empty_when_all_observed_pods_are_not_running() {
        let pods = vec![ObservedPodRecovery {
            name: "opendb-0".to_string(),
            running: false,
            status: Err(FetchErrorSummary::Unreachable),
        }];
        let aggregate = aggregate_cluster_recovery(&pods);
        assert!(aggregate.is_none());
    }

    #[test]
    fn aggregate_reports_max_tx_and_ts_across_running_pods() {
        let pods = vec![
            ok_pod("opendb-0", 3),
            ok_pod("opendb-1", 7),
            ok_pod("opendb-2", 5),
        ];
        let aggregate = aggregate_cluster_recovery(&pods).expect("aggregate");
        assert_eq!(aggregate.last_replayed_tx_id, Some(7));
        assert_eq!(aggregate.last_replayed_ts, Some(7));
        assert_eq!(aggregate.observed_running_pods, 3);
        assert_eq!(aggregate.root_descriptor_known_pods, 3);
        assert_eq!(aggregate.wal_replay_completed_pods, 3);
        assert_eq!(aggregate.archive_metadata_replayed_pods, 3);
        assert_eq!(aggregate.unreachable_pods, 0);
    }

    #[test]
    fn aggregate_marks_unreachable_when_status_is_err() {
        let pods = vec![
            ok_pod("opendb-0", 3),
            ObservedPodRecovery {
                name: "opendb-1".to_string(),
                running: true,
                status: Err(FetchErrorSummary::Unreachable),
            },
        ];
        let aggregate = aggregate_cluster_recovery(&pods).expect("aggregate");
        assert_eq!(aggregate.unreachable_pods, 1);
        assert_eq!(aggregate.root_descriptor_known_pods, 1);
        assert_eq!(aggregate.observed_running_pods, 2);
    }

    #[test]
    fn aggregate_uses_smallest_pod_name_for_latest_recovery_artifact() {
        let mut pods = vec![
            ok_pod("opendb-2", 1),
            ok_pod("opendb-0", 1),
            ok_pod("opendb-1", 1),
        ];
        for pod in pods.iter_mut() {
            if let Ok(status) = &mut pod.status {
                status.latest_recovery_artifact = Some(format!("artifact-{}", pod.name));
            }
        }
        let aggregate = aggregate_cluster_recovery(&pods).expect("aggregate");
        assert_eq!(
            aggregate.latest_recovery_artifact.as_deref(),
            Some("artifact-opendb-0")
        );
    }
}

/// Lot 11d contract tests: decode the golden fixtures that the node's own
/// test suite serializes from its real `/status` type
/// (`crates/opendb-node/tests/fixtures/`, regenerated there with
/// `OPENDB_STATUS_FIXTURES_REGENERATE=1`), plus hand-crafted old-version
/// bodies. The fixtures are copied next to this crate so the operator test
/// does not reach across crate boundaries at run time; the copy is verified
/// byte-for-byte against the node's committed fixtures so drift in either
/// direction breaks the test.
#[cfg(test)]
mod envelope_fixture_tests {
    use super::*;

    const NODE_FIXTURE_DIR: &str =
        concat!(env!("CARGO_MANIFEST_DIR"), "/../opendb-node/tests/fixtures");
    const OPERATOR_FIXTURE_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");

    fn load_fixture(name: &str) -> String {
        let operator_path = format!("{OPERATOR_FIXTURE_DIR}/{name}");
        let copied = std::fs::read_to_string(&operator_path)
            .unwrap_or_else(|error| panic!("read operator fixture {operator_path}: {error}"));
        let node_path = format!("{NODE_FIXTURE_DIR}/{name}");
        let node = std::fs::read_to_string(&node_path)
            .unwrap_or_else(|error| panic!("read node fixture {node_path}: {error}"));
        assert_eq!(
            copied, node,
            "operator fixture {name} drifted from the node's committed fixture; \
             re-copy it from {NODE_FIXTURE_DIR}"
        );
        copied
    }

    fn decode(body: &str) -> Result<PodRecoveryStatus, FetchError> {
        serde_json::from_str::<PodRecoveryStatus>(body).map_err(FetchError::Decode)
    }

    #[test]
    fn decodes_node_fixture_current_version() {
        let raw = load_fixture("status-current.json");
        let parsed: serde_json::Value =
            serde_json::from_str(&raw).expect("current fixture is valid JSON");
        // Lot 11e added `raft` and `peerTls` blocks to the real `/status`
        // body; verify the fixture actually carries them and the operator
        // decoder tolerates (ignores) them as additive blocks.
        assert!(parsed.get("raft").is_some_and(serde_json::Value::is_object));
        assert!(
            parsed
                .get("peerTls")
                .is_some_and(serde_json::Value::is_object)
        );

        let status = decode(&raw).expect("current fixture decodes");
        assert!(status.root_descriptor_known);
        assert!(status.wal_replay_completed);
        assert_eq!(status.last_replayed_tx_id, Some(10));
        assert_eq!(status.last_replayed_ts, Some(100));
        let catalog = status.range_catalog.expect("range catalog present");
        assert_eq!(catalog.active_range_count, 1);
    }

    #[test]
    fn decodes_node_fixture_missing_optional_blocks() {
        let status =
            decode(&load_fixture("status-missing-blocks.json")).expect("missing-blocks decodes");
        assert!(status.root_descriptor_known);
        assert!(!status.wal_replay_completed);
        assert_eq!(status.last_replayed_tx_id, None);
        assert_eq!(
            status.latest_recovery_artifact.as_deref(),
            Some("artifact-7")
        );
        // `snapshot` / `snapshotCluster` are absent from the body: unknown
        // blocks are ignored. `rangeCatalog` is present in this fixture and
        // decodes with its defaults.
        assert!(status.range_catalog.is_some());
    }

    #[test]
    fn decodes_node_fixture_nested_additive_fields() {
        let raw = load_fixture("status-nested-additive.json");
        let parsed: serde_json::Value =
            serde_json::from_str(&raw).expect("nested additive fixture is valid JSON");
        assert!(parsed.get("raft").is_some_and(serde_json::Value::is_object));
        assert!(
            parsed
                .get("peerTls")
                .is_some_and(serde_json::Value::is_object)
        );

        let status = decode(&raw).expect("nested additive decodes");
        assert_eq!(status.last_replayed_tx_id, Some(10));
        let catalog = status.range_catalog.expect("range catalog present");
        assert_eq!(catalog.active_range_count, 1);
        // `futureNestedField` inside rangeCatalog, `futureTopLevelBlock` at
        // the top level, and the lot 11e `raft`/`peerTls` blocks are additive
        // and ignored.
    }

    #[test]
    fn decodes_node_fixture_mixed_version() {
        let status =
            decode(&load_fixture("status-mixed-version.json")).expect("mixed version decodes");
        assert!(status.root_descriptor_known);
        assert_eq!(status.last_replayed_tx_id, Some(3));
        // An old body without forwardTestMode / snapshotTestMode /
        // rangeCatalog plus an unknown additive field still decodes.
        assert!(status.range_catalog.is_none());
    }

    /// Hand-crafted old-version body: predates `rangeCatalog`,
    /// `forwardTestMode` and `snapshotTestMode` entirely.
    #[test]
    fn decodes_handcrafted_old_version_body() {
        let body = r#"{"walHealthy":true,"rootDescriptorKnown":true,"walReplayCompleted":true,"lastReplayedTxId":5,"lastReplayedTs":9,"archiveMetadataReplayed":true,"latestRecoveryArtifact":null}"#;
        let status = decode(body).expect("old version body decodes");
        assert_eq!(status.last_replayed_tx_id, Some(5));
        assert_eq!(status.last_replayed_ts, Some(9));
        assert!(status.range_catalog.is_none());
    }

    /// Hand-crafted body from a newer node: additive blocks the operator
    /// does not know (`raft`, `peerTls` per spec §13) are ignored.
    #[test]
    fn decodes_handcrafted_newer_version_body_with_unknown_blocks() {
        let body = r#"{"walHealthy":true,"rootDescriptorKnown":true,"walReplayCompleted":true,"lastReplayedTxId":5,"lastReplayedTs":9,"archiveMetadataReplayed":true,"latestRecoveryArtifact":null,"raft":{"leaderId":1,"voters":[0,1,2]},"peerTls":{"mode":"strict","enforced":true}}"#;
        let status = decode(body).expect("newer version body decodes");
        assert_eq!(status.last_replayed_tx_id, Some(5));
    }

    #[test]
    fn reports_required_field_failure_on_fixture_shaped_body() {
        let body = r#"{"walReplayCompleted":true,"archiveMetadataReplayed":true}"#;
        let error = decode(body).expect_err("missing rootDescriptorKnown must fail");
        assert!(matches!(error, FetchError::Decode(_)));
        assert_eq!(summarize_fetch_error(&error), FetchErrorSummary::Decode);
    }

    #[test]
    fn reports_type_failure_on_fixture_shaped_body() {
        let body = r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"lastReplayedTxId":"not-a-number","archiveMetadataReplayed":true}"#;
        let error = decode(body).expect_err("string tx id must fail");
        assert!(matches!(error, FetchError::Decode(_)));
    }

    /// Lot 11d review r1 (P2): the remaining required fields fail the
    /// decode when missing or mistyped, on fixture-shaped bodies.
    #[test]
    fn reports_required_field_failures_on_fixture_shaped_bodies() {
        let cases: [(&str, &str); 4] = [
            (
                "missing walReplayCompleted",
                r#"{"rootDescriptorKnown":true,"archiveMetadataReplayed":true}"#,
            ),
            (
                "missing archiveMetadataReplayed",
                r#"{"rootDescriptorKnown":true,"walReplayCompleted":true}"#,
            ),
            (
                "missing rangeCatalog.activeRangeCount",
                r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"archiveMetadataReplayed":true,"rangeCatalog":{}}"#,
            ),
            (
                "mistyped rangeCatalog.activeRangeCount",
                r#"{"rootDescriptorKnown":true,"walReplayCompleted":true,"archiveMetadataReplayed":true,"rangeCatalog":{"activeRangeCount":null}}"#,
            ),
        ];
        for (case, body) in cases {
            let error = decode(body).expect_err(case);
            assert!(
                matches!(error, FetchError::Decode(_)),
                "{case} must fail the decode, got {error:?}"
            );
            assert_eq!(summarize_fetch_error(&error), FetchErrorSummary::Decode);
        }
    }
}
