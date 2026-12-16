use crate::root_range::{
    OpenDbRaftNodeId, RootRange, RootRangeCommand, SemanticAppendSnapshot, SemanticReplay,
};
mod retained_log;
mod snapshot;
use futures::{Stream, StreamExt};
use opendb_common::{OpenDbError, OpenDbResult};
use openraft::error::{
    ClientWriteError, Fatal, LinearizableReadError, NetworkError, RPCError, RaftError,
    StreamingError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, ReadPolicy, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{
    EntryResponder, IOFlushed, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
};
use openraft::type_config::alias::{
    EntryOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{BasicNode, Config, EntryPayload, LogState, Raft, SnapshotPolicy, StoredMembership};
use openraft_legacy::network_v1::{
    AppendEntriesResponse, InstallSnapshotError, InstallSnapshotRequest, InstallSnapshotResponse,
};
use retained_log::RetainedLog;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::future::Future;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedMutexGuard, watch};
use tokio::time::Instant;

const MAX_RAFT_RPC_FRAME_LEN: usize = 16 * 1024 * 1024;
const MAX_RAFT_COMMAND_LEN: usize = 15 * 1024 * 1024;
/// Design §3.4: state format v2 adds `applied_wal_len` (`W`) and the
/// rejection map keyed by full log ID. Format v1 documents still load and
/// migrate at startup (R1 derives `W`, R3 persists v2). Format v3 (design
/// §7.1) adds the durable snapshot selection (`current_snapshot` plus
/// `snapshot_base`); it is written lazily, only once a snapshot is first
/// selected, so an unselected store keeps writing v2 and stays readable by
/// the pre-snapshot binary (design §9.2). The ODS1 header pin keeps using
/// `RAFT_STORE_VERSION` (2): the snapshot codec's supported store version
/// does not move with the document version.
const RAFT_STORE_VERSION: u16 = 2;
const RAFT_STORE_VERSION_V1: u16 = 1;
const RAFT_STORE_VERSION_V3: u16 = 3;
const RAFT_STORE_FILE: &str = "raft-state.json";

type LeaderCheckError = RaftError<RootRangeTypeConfig, LinearizableReadError<RootRangeTypeConfig>>;
type RootRangeEntry = EntryOf<RootRangeTypeConfig>;
pub type RootRangeLogId =
    openraft::LogId<openraft::impls::leader_id_adv::LeaderId<u64, OpenDbRaftNodeId>>;
pub(crate) type RootRangeCommittedLeaderId =
    openraft::type_config::alias::CommittedLeaderIdOf<RootRangeTypeConfig>;
type RootRangeSnapshotMeta = SnapshotMetaOf<RootRangeTypeConfig>;
type RootRangeVote = VoteOf<RootRangeTypeConfig>;

// `RootRangeTypeConfig` relies on the `declare_raft_types!` defaults, which openraft 0.10 keeps
// serialization-compatible with 0.9 for the default types: `LeaderId` is still
// `leader_id_adv::LeaderId` (same `single-term-leader`-off semantics as 0.9), and `Entry` is
// `<CommittedLeaderId, EntryPayload<D, Membership>>`. `SnapshotData` moved from the type
// config to the state machine, the builder and the network, where it is `tokio::fs::File`
// (openraft requires the network handle to equal the state-machine handle). Lot 09b builds
// local snapshot generations only: nothing is selected durably, purged, installed or
// transferred, and `SnapshotPolicy` stays `Never`.
openraft::declare_raft_types!(
    pub(crate) RootRangeTypeConfig:
        D = RootRangeCommand,
        R = RootRangeResponse,
        NodeId = OpenDbRaftNodeId,
        Node = BasicNode,
        AsyncRuntime = openraft::TokioRuntime,
);

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) enum RootRangeResponse {
    Applied,
    /// Committed no-op (design §3.2): the entry applied but its group was
    /// deterministically rejected at S2; the client answer is XX000.
    Rejected(String),
    Noop,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PublishedPrefix {
    pub last_applied: Option<RootRangeLogId>,
    pub records: u64,
    pub wal_len: u64,
}

pub(crate) struct RaftWriteFence {
    pub leader: RootRangeCommittedLeaderId,
    pub base: RootRangeLogId,
    pub submission: Instant,
    pub outcome: Instant,
}

pub(crate) struct RootRangeRaftHarness {
    raft: Raft<RootRangeTypeConfig, RootRangeRaftStateMachine>,
    members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
    store: RootRangeRaftStore,
    published: watch::Receiver<PublishedPrefix>,
}

impl RootRangeRaftHarness {
    pub(crate) async fn new(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
        members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
    ) -> OpenDbResult<Self> {
        let data_dir = data_dir.as_ref();
        let bootstrap_replica_node_ids = members.keys().copied().collect::<Vec<_>>();
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            data_dir,
            crate::root_range::RootRangeAuthority::Standalone,
            bootstrap_replica_node_ids,
        );
        let mut store = RootRangeRaftStore::open(root_range.clone(), data_dir).await?;
        store.builder_node_id = node_id;
        let published = store.state.0.lock().await.published.subscribe();
        let harness_store = store.clone();
        let (log_store, state_machine) = (RootRangeRaftLogStore::new(store.clone()), store);
        let config = Arc::new(root_range_raft_config()?);
        let raft = Raft::new(
            node_id,
            config,
            TcpRaftNetworkFactory,
            log_store,
            state_machine,
        )
        .await
        .map_err(|err| OpenDbError::Storage(format!("start root range raft: {err}")))?;

        Ok(Self {
            raft,
            members,
            store: harness_store,
            published,
        })
    }

    #[cfg(test)]
    pub(crate) async fn new_single_node(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
    ) -> OpenDbResult<Self> {
        let mut members = BTreeMap::new();
        members.insert(
            node_id,
            BasicNode::new(format!("in-process-root-range-{node_id}")),
        );

        Self::new(node_id, data_dir, members).await
    }

    pub(crate) async fn initialize_cluster(&self) -> OpenDbResult<()> {
        if self.raft.is_initialized().await.map_err(|err| {
            OpenDbError::Storage(format!("read root range raft init state: {err}"))
        })? {
            return Ok(());
        }

        self.raft
            .initialize(self.members.clone())
            .await
            .map_err(|err| OpenDbError::Storage(format!("initialize root range raft: {err}")))
    }

    #[cfg(test)]
    pub(crate) async fn initialize_single_node(&self) -> OpenDbResult<()> {
        self.initialize_cluster().await
    }

    #[cfg(test)]
    pub(crate) async fn submit(
        &self,
        command: RootRangeCommand,
    ) -> OpenDbResult<RootRangeResponse> {
        let response = self
            .raft
            .client_write(command)
            .await
            .map_err(map_client_write_error)?;
        Ok(response.data)
    }

    /// Current committed leader `(T,L)` when this node runs as leader
    /// (design §3.1 step 1); otherwise the definite `NotLeader` error.
    pub(crate) fn as_leader_id(&self) -> OpenDbResult<RootRangeCommittedLeaderId> {
        match self.raft.as_leader() {
            Ok(leader) => Ok(leader.to_committed_leader_id()),
            Err(forward) => Err(OpenDbError::NotLeader {
                leader_id: forward.leader_id,
                leader_addr: forward.leader_node.as_ref().map(|node| node.addr.clone()),
            }),
        }
    }

    pub(crate) fn published_prefix(&self) -> PublishedPrefix {
        *self.published.borrow()
    }

    pub(crate) async fn sample_store_fence(&self) -> (Option<RootRangeLogId>, PublishedPrefix) {
        let state = self.store.state.0.lock().await;
        (state.last_log_id(), self.published_prefix())
    }

    pub(crate) async fn applied_semantic_snapshot(
        &self,
    ) -> OpenDbResult<Arc<SemanticAppendSnapshot>> {
        let state = self.store.state.0.lock().await;
        state
            .root_range
            .cached_applied_projection(self.published_prefix().wal_len)
            .await
    }

    pub(crate) async fn wait_for_store_change(&self) {
        let mut published = self.published.clone();
        published.borrow_and_update();
        let mut metrics = self.raft.metrics();
        use openraft::async_runtime::WatchReceiver;
        metrics.borrow_and_update();
        tokio::select! {
            _ = published.changed() => {},
            _ = metrics.changed() => {},
        }
    }

    pub(crate) async fn wait_for_applied(
        &self,
        floor: RootRangeLogId,
        deadline: Instant,
    ) -> OpenDbResult<()> {
        let mut published = self.published.clone();
        tokio::time::timeout_at(deadline, async {
            loop {
                let applied = published.borrow_and_update().last_applied;
                if applied.is_some_and(|id| id.index >= floor.index) {
                    let state = self.store.state.0.lock().await;
                    return match state.logs.id(floor.index) {
                        Some(id) if id == floor => Ok(()),
                        _ => Err(OpenDbError::Storage(
                            "session floor differs from retained Raft log".to_owned(),
                        )),
                    };
                }
                if published.changed().await.is_err() {
                    return Err(OpenDbError::Busy(
                        "Raft publication is unavailable".to_owned(),
                    ));
                }
            }
        })
        .await
        .map_err(|_| OpenDbError::Busy("local apply did not reach the session floor".to_owned()))?
    }

    /// A pending send is cancellable before enqueue. Once the send succeeds, spawn
    /// the observer before yielding again so the request can be cancelled safely.
    pub(crate) async fn submit_expect(
        &self,
        command: RootRangeCommand,
        fence: RaftWriteFence,
        reservation_timeout: std::time::Duration,
        guard: OwnedMutexGuard<()>,
        degraded: Arc<std::sync::atomic::AtomicBool>,
    ) -> OpenDbResult<(RootRangeResponse, RootRangeLogId)> {
        use openraft::raft::WriteOption;
        use std::sync::atomic::Ordering;

        let enqueue = self.raft.client_write_many(
            [command],
            WriteOption::expect_leader(fence.leader).with_last_log_id(fence.base),
        );
        tokio::pin!(enqueue);
        let expired = || OpenDbError::Busy("proposal deadline expired before enqueue".to_owned());
        let send = std::future::poll_fn(|cx| {
            if Instant::now() >= fence.submission {
                return std::task::Poll::Ready(Err(expired()));
            }
            enqueue.as_mut().poll(cx).map(|result| {
                result.map_err(|err| {
                    OpenDbError::Busy(format!("Raft queue closed before enqueue: {err}"))
                })
            })
        });
        let mut stream = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(fence.submission) => return Err(expired()),
            result = send => result?,
        };
        let expiry = Instant::now() + reservation_timeout;
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut guard = Some(guard);
            let item = tokio::select! {
                item = stream.next() => item,
                _ = tokio::time::sleep_until(expiry) => {
                    degraded.store(true, Ordering::SeqCst);
                    drop(guard.take());
                    stream.next().await
                }
            };
            let result = match item {
                Some(Ok(Ok(response))) => Ok((response.response, response.log_id)),
                Some(Ok(Err(ClientWriteError::ForwardToLeader(forward)))) => {
                    Err(OpenDbError::NotLeader {
                        leader_id: forward.leader_id,
                        leader_addr: forward.leader_node.as_ref().map(|node| node.addr.clone()),
                    })
                }
                Some(Ok(Err(ClientWriteError::PreconditionFailed(_)))) => {
                    Err(OpenDbError::Busy("stale proposal base".to_owned()))
                }
                Some(Ok(Err(error))) => Err(OpenDbError::OutcomeUnknown(error.to_string())),
                Some(Err(error)) => Err(OpenDbError::OutcomeUnknown(error.to_string())),
                None => Err(OpenDbError::OutcomeUnknown(
                    "Raft write stream ended without a definitive result".to_owned(),
                )),
            };
            degraded.store(
                matches!(result, Err(OpenDbError::OutcomeUnknown(_))),
                Ordering::SeqCst,
            );
            drop(guard);
            let _ = sender.send(result);
        });
        match tokio::time::timeout_at(fence.outcome, receiver).await {
            Ok(Ok(result)) => result,
            _ => Err(OpenDbError::OutcomeUnknown(
                "Raft write has no definitive result by the client deadline".to_owned(),
            )),
        }
    }

    pub(crate) async fn confirm_read_index(
        &self,
        expected_leader: &RootRangeCommittedLeaderId,
        base: Option<&RootRangeLogId>,
        deadline: Instant,
    ) -> OpenDbResult<()> {
        tokio::time::timeout_at(deadline, async {
            let linearizer = self
                .raft
                .get_read_linearizer(ReadPolicy::ReadIndex)
                .await
                .map_err(|err| {
                    if let Some(forward) = err.forward_to_leader() {
                        OpenDbError::NotLeader {
                            leader_id: forward.leader_id,
                            leader_addr: forward.leader_node.as_ref().map(|node| node.addr.clone()),
                        }
                    } else {
                        OpenDbError::Busy(format!("read index barrier unavailable: {err}"))
                    }
                })?;
            if &linearizer.noop_log_id().leader_id != expected_leader {
                return Err(OpenDbError::Busy(
                    "read index barrier leader mismatch".to_owned(),
                ));
            }
            if Some(linearizer.read_log_id().log_id()) != base {
                return Err(OpenDbError::Busy("stale proposal base".to_owned()));
            }
            linearizer
                .try_await_ready(&self.raft, None)
                .await
                .map_err(|err| OpenDbError::Busy(format!("read index barrier failed: {err}")))?
                .map_err(|err| OpenDbError::Busy(format!("read index barrier not ready: {err}")))?;
            Ok(())
        })
        .await
        .map_err(|_| OpenDbError::Busy("read index barrier deadline expired".to_owned()))?
    }

    pub(crate) async fn is_leader(&self, node_id: OpenDbRaftNodeId) -> bool {
        self.raft.current_leader().await == Some(node_id)
    }

    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn pause_apply(&self) -> OwnedMutexGuard<()> {
        self.store.apply_gate.clone().lock_owned().await
    }

    #[cfg(feature = "test-forward-auth")]
    pub(crate) async fn lock_store(&self) -> FixtureStoreLockGuard {
        FixtureStoreLockGuard(self.store.state.0.clone().lock_owned().await)
    }

    #[cfg(feature = "test-forward-auth")]
    pub(crate) async fn elect_fixture(&self) -> OpenDbResult<()> {
        self.raft
            .trigger()
            .elect(false)
            .await
            .map_err(|error| OpenDbError::Storage(format!("request fixture election: {error}")))
    }

    /// Manual snapshot trigger (design section 6.1 trigger 3): legal under
    /// `SnapshotPolicy::Never`, and the only way builds start in lot 09b.
    /// Submission only queues the request with RaftCore; completion is
    /// observed through the store generation registry.
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn trigger_snapshot(&self) -> OpenDbResult<()> {
        self.raft
            .trigger()
            .snapshot()
            .await
            .map_err(|error| OpenDbError::Storage(format!("request root range snapshot: {error}")))
    }

    /// Hold the single snapshot-build slot so the next builder parks
    /// before encoding, mirroring `pause_apply` for the apply lane.
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn pause_snapshot_build(&self) -> OwnedMutexGuard<()> {
        self.store
            .snapshot_build_parked
            .store(false, Ordering::SeqCst);
        self.store.snapshot_build_gate.clone().lock_owned().await
    }

    /// Wait until a builder has reached the parked-on-the-build-gate
    /// state, so tests can submit concurrently with certainty about
    /// which applied prefix the builder pinned.
    #[cfg(any(test, feature = "test-forward-auth"))]
    pub(crate) async fn wait_snapshot_build_parked(
        &self,
        timeout: std::time::Duration,
    ) -> OpenDbResult<()> {
        let deadline = Instant::now() + timeout;
        while !self.store.snapshot_build_parked.load(Ordering::SeqCst) {
            if Instant::now() >= deadline {
                return Err(OpenDbError::Busy(
                    "snapshot builder did not park on the build gate".to_owned(),
                ));
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Ok(())
    }

    pub(crate) async fn ensure_linearizable_leader(&self) -> Result<(), Box<LeaderCheckError>> {
        // 0.9's `ensure_linearizable()` was the ReadIndex protocol: confirm leadership with a
        // quorum before serving the read. `ReadPolicy::ReadIndex` keeps that guarantee; the new
        // `LeaseRead` policy would weaken it to a local lease check.
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map(|_| ())
            .map_err(Box::new)
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_leader(
        &self,
        node_id: OpenDbRaftNodeId,
        timeout: std::time::Duration,
    ) -> OpenDbResult<()> {
        self.raft
            .wait(Some(timeout))
            .current_leader(node_id, "root range leader")
            .await
            .map_err(|err| OpenDbError::Storage(format!("wait for root range leader: {err}")))
            .map(|_| ())
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_any_leader(
        &self,
        timeout: std::time::Duration,
    ) -> OpenDbResult<OpenDbRaftNodeId> {
        let metrics = self
            .raft
            .wait(Some(timeout))
            .metrics(
                |metrics| metrics.current_leader.is_some(),
                "root range any leader",
            )
            .await
            .map_err(|err| OpenDbError::Storage(format!("wait for root range leader: {err}")))?;
        metrics
            .current_leader
            .ok_or_else(|| OpenDbError::Storage("root range leader missing".to_string()))
    }

    pub(crate) async fn serve_peer_rpc(self: Arc<Self>, addr: SocketAddr) -> OpenDbResult<()> {
        let listener = TcpListener::bind(addr).await.map_err(|err| {
            OpenDbError::Storage(format!(
                "bind root range raft RPC listener on {addr}: {err}"
            ))
        })?;

        self.serve_peer_rpc_with_listener(listener).await
    }

    pub(crate) async fn serve_peer_rpc_with_listener(
        self: Arc<Self>,
        listener: TcpListener,
    ) -> OpenDbResult<()> {
        loop {
            let (stream, _) = listener.accept().await.map_err(|err| {
                OpenDbError::Storage(format!("accept root range raft RPC connection: {err}"))
            })?;
            let node = Arc::clone(&self);
            tokio::spawn(async move {
                let _ = node.handle_peer_rpc(stream).await;
            });
        }
    }

    async fn handle_peer_rpc(&self, mut stream: TcpStream) -> OpenDbResult<()> {
        match read_json_frame::<RootRangeRaftRpcRequest>(&mut stream).await? {
            RootRangeRaftRpcRequest::AppendEntries(rpc) => {
                // 0.10 answers with an `AppendResult` that carries the accepted log id and a
                // conflict hint. The RPC frame keeps the 0.9 `AppendEntriesResponse` layout, which
                // `openraft-legacy` preserves, so convert here and convert back on the leader.
                let response = self
                    .raft
                    .append_entries(*rpc)
                    .await
                    .map(AppendEntriesResponse::from);
                write_json_frame(
                    &mut stream,
                    &RootRangeRaftRpcResponse::AppendEntries(response),
                )
                .await
            }
            RootRangeRaftRpcRequest::InstallSnapshot(rpc) => {
                // Observe the leader vote using an empty append with no commit index.
                // Sending a dummy install through the state machine can stop the core
                // when storage refuses installation, preventing it from serving requests.
                let observed = self
                    .raft
                    .append_entries(AppendEntriesRequest {
                        vote: rpc.vote,
                        prev_log_id: None,
                        entries: Vec::new(),
                        leader_commit: None,
                    })
                    .await;
                let response = match observed {
                    Ok(Err(openraft::raft::AppendError::HigherVote(vote))) => {
                        Ok(InstallSnapshotResponse { vote })
                    }
                    // Refuse with a Fatal that the 0.9/0.10 senders map to Unreachable, backing
                    // the leader replication off instead of resetting the chunk offset to 0
                    // forever.
                    _ => {
                        let err = openraft::StorageError::write_snapshot(
                            None,
                            <RootRangeTypeConfig as openraft::type_config::TypeConfigExt>::err_from_string(
                                "root range raft snapshots are disabled in milestone 1",
                            ),
                        );
                        Err(RaftError::Fatal(Fatal::from(err)))
                    }
                };
                write_json_frame(
                    &mut stream,
                    &RootRangeRaftRpcResponse::InstallSnapshot(response),
                )
                .await
            }
            RootRangeRaftRpcRequest::Vote(rpc) => {
                let response = self.raft.vote(*rpc).await;
                write_json_frame(&mut stream, &RootRangeRaftRpcResponse::Vote(response)).await
            }
        }
    }

    pub(crate) async fn shutdown(&self) -> OpenDbResult<()> {
        self.raft
            .shutdown()
            .await
            .map_err(|err| OpenDbError::Storage(format!("shutdown root range raft: {err}")))
    }
}

#[cfg(test)]
fn map_client_write_error(
    err: RaftError<RootRangeTypeConfig, ClientWriteError<RootRangeTypeConfig>>,
) -> OpenDbError {
    if let Some(forward) = err.forward_to_leader() {
        return OpenDbError::NotLeader {
            leader_id: forward.leader_id,
            leader_addr: forward.leader_node.as_ref().map(|node| node.addr.clone()),
        };
    }

    OpenDbError::Storage(format!("root range raft client_write failed: {err}"))
}

fn root_range_raft_config() -> OpenDbResult<Config> {
    Config {
        cluster_name: "opendb-root-range".to_string(),
        snapshot_policy: SnapshotPolicy::Never,
        ..Config::default()
    }
    .validate()
    .map_err(|err| OpenDbError::Storage(format!("invalid root range raft config: {err}")))
}

fn response_for_entry(entry: &RootRangeEntry) -> RootRangeResponse {
    match &entry.payload {
        EntryPayload::Normal(_) => RootRangeResponse::Applied,
        EntryPayload::Blank | EntryPayload::Membership(_) => RootRangeResponse::Noop,
    }
}

#[cfg(feature = "test-forward-auth")]
pub struct FixtureStoreLockGuard(#[allow(dead_code)] OwnedMutexGuard<RootRangeRaftStoreState>);

#[derive(Clone, Debug)]
struct SharedRaftLogStore(Arc<tokio::sync::Mutex<RootRangeRaftStoreState>>);

impl SharedRaftLogStore {
    fn new(state: RootRangeRaftStoreState) -> Self {
        Self(Arc::new(tokio::sync::Mutex::new(state)))
    }
}

/// One locally built snapshot generation (design section 5.3). The
/// registry mirrors the persisted selection: startup restores the selected
/// generation into it, and the builder registers a generation only after
/// its selection is durable (B5). `loans` counts handles lent out by the
/// builder and by `get_current_snapshot`; a superseded generation is
/// unlinked only after the current pointer has moved (POSIX keeps
/// already-open handles readable).
#[derive(Clone, Debug)]
struct SnapshotGeneration {
    meta: RootRangeSnapshotMeta,
    path: PathBuf,
    loans: usize,
}

#[derive(Clone, Debug)]
struct RootRangeRaftStore {
    state: SharedRaftLogStore,
    /// Diagnostics-only builder identity stamped into snapshot headers;
    /// the harness sets its own node id after open.
    builder_node_id: u64,
    /// Store-owned single build slot (design section 6.1). The builder
    /// holds it for the whole encode; tests hold it to park a builder.
    snapshot_build_gate: Arc<tokio::sync::Mutex<()>>,
    snapshot_build_parked: Arc<AtomicBool>,
    #[cfg(any(test, feature = "test-forward-auth"))]
    apply_gate: Arc<tokio::sync::Mutex<()>>,
}

// openraft 0.10 removed `RaftStorage` and its `Adaptor`: an application implements the log
// storage and the state machine separately and hands both to `Raft::new()`. The root range keeps
// its single persisted state (`raft-state.json`) behind one mutex, and the two adapters below read
// and write the same `RootRangeRaftStoreState`. Nothing about what is stored, or in which order,
// changes; only which trait each method is reached through.
#[derive(Clone, Debug)]
struct RootRangeRaftLogStore {
    store: RootRangeRaftStore,
}

impl RootRangeRaftLogStore {
    fn new(store: RootRangeRaftStore) -> Self {
        Self { store }
    }
}

type RootRangeRaftStateMachine = RootRangeRaftStore;

#[derive(Debug)]
struct RootRangeRaftStoreState {
    root_range: Arc<RootRange>,
    state_path: PathBuf,
    logs: RetainedLog,
    vote: Option<RootRangeVote>,
    committed: Option<RootRangeLogId>,
    last_applied: Option<RootRangeLogId>,
    last_membership: StoredMembershipOf<RootRangeTypeConfig>,
    /// Persisted selection record (design §7.1): `Some` only in a v3
    /// document, together with `snapshot_base`. The builder's B5 step is
    /// the only writer (lot 09c); startup validates the pair before any
    /// mutation (Rule S-3).
    current_snapshot: Option<RootRangeSnapshotMeta>,
    /// v3 selection base duplicating the snapshot header (design §7.1).
    /// `Some` exactly when `current_snapshot` is `Some`.
    snapshot_base: Option<SnapshotBase>,
    /// Document version `persist()` writes: 2 until a snapshot is first
    /// selected (lazy v3, design §9.2), then 3. A store loaded from a v3
    /// document keeps writing v3.
    store_version: u16,
    /// In-memory generation registry (lot 09b only): generations by
    /// covered log index, the current pointer, and build failures.
    snapshot_generations: BTreeMap<u64, SnapshotGeneration>,
    current_snapshot_index: Option<u64>,
    snapshot_build_failures: u64,
    last_purged_log_id: Option<RootRangeLogId>,
    applied_normal_count: usize,
    /// Published WAL byte boundary `W` (design §3.4 S5). `None` only
    /// before the first tuple is published on a brand-new store.
    applied_wal_len: Option<u64>,
    /// Deterministic apply rejections keyed by full log ID (§3.4 S2/S4).
    rejections: BTreeMap<String, String>,
    published: watch::Sender<PublishedPrefix>,
    apply_failed: bool,
}

/// v3 selection base (design §7.1): duplicates the selected snapshot's
/// header on purpose, so startup can cross-check header against selection
/// before decoding any section. `snapshot_wal_len` (`W_s`) is the applied
/// WAL boundary at `L_s`; until purge/rotation lands (lot 09d) the WAL is
/// still full and `W_s` is used only by the R2' transitional check.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct SnapshotBase {
    generation_index: u64,
    applied_normal_count: u64,
    snapshot_wal_len: u64,
    tail_tx_id: Option<u64>,
    tail_ts: Option<u64>,
    last_split: Option<u64>,
    last_merge: Option<u64>,
    next_table_generation: u64,
    bootstrap_replica_node_ids: Vec<OpenDbRaftNodeId>,
}

/// v3 rotation intent record (design §7.1, steps W3-W4; lot 09d). Lot 09c
/// never writes a non-null value and startup refuses one, so the field is
/// format-complete without implementing rotation.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct PendingWalRotation {
    from_wal_len: u64,
    suffix_len: u64,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct PersistedRootRangeRaftStoreState<Logs = BTreeMap<u64, RootRangeEntry>> {
    version: u16,
    logs: Logs,
    vote: Option<RootRangeVote>,
    committed: Option<RootRangeLogId>,
    last_applied: Option<RootRangeLogId>,
    last_membership: StoredMembershipOf<RootRangeTypeConfig>,
    current_snapshot: Option<RootRangeSnapshotMeta>,
    last_purged_log_id: Option<RootRangeLogId>,
    applied_normal_count: usize,
    /// v2 only; absent in v1 documents (migration derives it, R1).
    /// Format v2 requires the field present and non-null.
    #[serde(default)]
    applied_wal_len: Option<u64>,
    /// v2 only; absent (empty) in v1 documents.
    #[serde(default)]
    rejections: Option<BTreeMap<String, String>>,
    /// v3 only; absent in v1/v2 documents. `skip_serializing_if` keeps a
    /// v2 document's key set byte-identical (lazy v3 writing, §9.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_base: Option<SnapshotBase>,
    /// v3 only; null outside an in-flight WAL rotation (lot 09d).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_wal_rotation: Option<PendingWalRotation>,
}

impl<Logs> PersistedRootRangeRaftStoreState<Logs> {
    fn with_logs<NewLogs>(self, logs: NewLogs) -> PersistedRootRangeRaftStoreState<NewLogs> {
        PersistedRootRangeRaftStoreState {
            version: self.version,
            logs,
            vote: self.vote,
            committed: self.committed,
            last_applied: self.last_applied,
            last_membership: self.last_membership,
            current_snapshot: self.current_snapshot,
            last_purged_log_id: self.last_purged_log_id,
            applied_normal_count: self.applied_normal_count,
            applied_wal_len: self.applied_wal_len,
            rejections: self.rejections,
            snapshot_base: self.snapshot_base,
            pending_wal_rotation: self.pending_wal_rotation,
        }
    }
}

impl RootRangeRaftStore {
    async fn open(root_range: Arc<RootRange>, data_dir: &Path) -> OpenDbResult<Self> {
        let snapshot_dir = data_dir.join("root-range");
        let state =
            RootRangeRaftStoreState::load(root_range, snapshot_dir.join(RAFT_STORE_FILE)).await?;
        // R3' (design §8.6): only after the selected state validated and
        // published in `load` may startup reclaim snapshot orphans —
        // staging files from interrupted builds (B2/B3 residue) and
        // unselected generations (crash between B4 and B5). A failed
        // validation returns before this point and leaves files untouched.
        let selected_snapshot_index = state.current_snapshot_index;
        reclaim_snapshot_orphans(&snapshot_dir, selected_snapshot_index).await?;
        Ok(Self {
            state: SharedRaftLogStore::new(state),
            builder_node_id: 0,
            snapshot_build_gate: Arc::new(tokio::sync::Mutex::new(())),
            snapshot_build_parked: Arc::new(AtomicBool::new(false)),
            #[cfg(any(test, feature = "test-forward-auth"))]
            apply_gate: Arc::new(tokio::sync::Mutex::new(())),
        })
    }
}

impl RootRangeRaftStoreState {
    async fn load(root_range: Arc<RootRange>, state_path: PathBuf) -> OpenDbResult<Self> {
        let state_file = state_path.clone();
        let persisted = tokio::task::spawn_blocking(move || {
            let file = match std::fs::File::open(&state_file) {
                Ok(file) => file,
                Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
                Err(error) => {
                    return Err(storage_file_error(
                        &state_file,
                        "open retained state",
                        error,
                    ));
                }
            };
            RetainedLog::load(file)
                .map(Some)
                .map_err(|error| storage_file_error(&state_file, "decode retained state", error))
        })
        .await
        .map_err(|error| storage_file_error(&state_path, "read retained state task", error))??;

        match persisted {
            Some(persisted) => Self::from_persisted(root_range, state_path, persisted).await,
            None => {
                let existing_bytes = root_range.wal.byte_len().await?;
                if existing_bytes != 0 {
                    return Err(OpenDbError::Storage(format!(
                        "root range WAL has {existing_bytes} bytes but raft state {} is missing",
                        state_path.display()
                    )));
                }
                Ok(Self::new_empty(root_range, state_path))
            }
        }
    }

    async fn from_persisted(
        root_range: Arc<RootRange>,
        state_path: PathBuf,
        persisted: PersistedRootRangeRaftStoreState<RetainedLog>,
    ) -> OpenDbResult<Self> {
        if persisted.version != RAFT_STORE_VERSION
            && persisted.version != RAFT_STORE_VERSION_V1
            && persisted.version != RAFT_STORE_VERSION_V3
        {
            return Err(OpenDbError::Storage(format!(
                "unsupported root range raft state version {}, expected {} or {}",
                persisted.version, RAFT_STORE_VERSION, RAFT_STORE_VERSION_V3
            )));
        }
        let persisted_version = persisted.version;
        // Design §3.4 R1: validate the retained prefix, then R2 discard
        // the suffix, then R3 publish/migrate — all before serving.
        let recovery_root = Arc::clone(&root_range);
        let recovery_path = state_path.clone();
        let ((verified_wal_len, replay), persisted) = tokio::task::spawn_blocking(move || {
            let verified =
                validate_persisted_state_matches_wal(&recovery_root, &recovery_path, &persisted)?;
            Ok::<_, OpenDbError>((verified, persisted))
        })
        .await
        .map_err(|error| {
            storage_file_error(&state_path, "validate retained state task", error)
        })??;
        root_range.wal.truncate_and_sync(verified_wal_len).await?;

        let mut state = Self {
            root_range,
            state_path,
            logs: persisted.logs,
            vote: persisted.vote,
            committed: persisted.committed,
            last_applied: persisted.last_applied,
            last_membership: persisted.last_membership,
            current_snapshot: persisted.current_snapshot,
            snapshot_base: persisted.snapshot_base,
            store_version: if persisted_version == RAFT_STORE_VERSION_V3 {
                RAFT_STORE_VERSION_V3
            } else {
                RAFT_STORE_VERSION
            },
            snapshot_generations: BTreeMap::new(),
            current_snapshot_index: None,
            snapshot_build_failures: 0,
            last_purged_log_id: persisted.last_purged_log_id,
            applied_normal_count: persisted.applied_normal_count,
            applied_wal_len: Some(verified_wal_len),
            rejections: persisted.rejections.unwrap_or_default(),
            published: watch::Sender::new(PublishedPrefix::default()),
            apply_failed: false,
        };
        // R1'(a) already validated the selected generation against the
        // selection above; restore it as the in-memory current generation
        // so `get_current_snapshot` lends it without a rebuild (design
        // §5.3, Rule S-3: the state file selected it, never the filename).
        if let (Some(meta), Some(base)) = (&state.current_snapshot, &state.snapshot_base) {
            let index = base.generation_index;
            state.snapshot_generations.insert(
                index,
                SnapshotGeneration {
                    meta: meta.clone(),
                    path: snapshot_generation_path(&containing_dir(&state.state_path), index),
                    loans: 0,
                },
            );
            state.current_snapshot_index = Some(index);
        }
        if persisted_version == RAFT_STORE_VERSION_V1 {
            // R3: persist the migrated metadata as v2 before publishing.
            state.persist().await.map_err(|err| {
                OpenDbError::Storage(format!("persist migrated root range raft state: {err}"))
            })?;
        } else {
            let file = fs::File::open(&state.state_path)
                .await
                .map_err(|err| storage_file_error(&state.state_path, "open retained state", err))?;
            file.sync_all()
                .await
                .map_err(|err| storage_file_error(&state.state_path, "sync retained state", err))?;
            sync_directory(&state.state_path, containing_dir(&state.state_path)).await?;
        }
        state
            .root_range
            .install_recovered_projection(replay, verified_wal_len)
            .await;
        state.publish();
        Ok(state)
    }

    fn new_empty(root_range: Arc<RootRange>, state_path: PathBuf) -> Self {
        Self {
            root_range,
            state_path,
            logs: RetainedLog::default(),
            vote: None,
            committed: None,
            last_applied: None,
            last_membership: StoredMembership::default(),
            current_snapshot: None,
            snapshot_base: None,
            store_version: RAFT_STORE_VERSION,
            snapshot_generations: BTreeMap::new(),
            current_snapshot_index: None,
            snapshot_build_failures: 0,
            last_purged_log_id: None,
            applied_normal_count: 0,
            applied_wal_len: Some(0),
            rejections: BTreeMap::new(),
            published: watch::Sender::new(PublishedPrefix::default()),
            apply_failed: false,
        }
    }

    fn publish(&self) {
        self.published.send_replace(PublishedPrefix {
            last_applied: self.last_applied,
            records: self.applied_normal_count as u64,
            wal_len: self.applied_wal_len.expect("verified WAL boundary"),
        });
    }

    async fn persist(&mut self) -> Result<(), std::io::Error> {
        if self.apply_failed {
            return Err(storage_io_error(
                "Raft apply failed and the store requires recovery",
            ));
        }
        // Lazy v3 writing (design §9.2): the document stays v2 until a
        // snapshot selection exists; once selected it stays v3.
        let persisted = PersistedRootRangeRaftStoreState {
            version: if self.snapshot_base.is_some() {
                RAFT_STORE_VERSION_V3
            } else {
                self.store_version
            },
            logs: self.logs.clone(),
            vote: self.vote,
            committed: self.committed,
            last_applied: self.last_applied,
            last_membership: self.last_membership.clone(),
            current_snapshot: self.current_snapshot.clone(),
            last_purged_log_id: self.last_purged_log_id,
            applied_normal_count: self.applied_normal_count,
            applied_wal_len: self.applied_wal_len,
            rejections: Some(self.rejections.clone()),
            snapshot_base: self.snapshot_base.clone(),
            pending_wal_rotation: None,
        };

        // openraft 0.10 storage methods return an `io::Error` and add the error subject and verb
        // themselves, so the message here names the state file only.
        self.logs = write_state_file_atomic(&self.state_path, move |file| {
            RetainedLog::write_state(file, persisted)
        })
        .await
        .map_err(storage_io_error)?;
        Ok(())
    }

    fn last_log_id(&self) -> Option<RootRangeLogId> {
        self.logs.last_id().or(self.last_purged_log_id)
    }

    fn already_applied(&self, log_id: RootRangeLogId) -> bool {
        self.last_applied
            .map(|last_applied| last_applied >= log_id)
            .unwrap_or(false)
    }

    /// Design §3.4 S1–S5 for one normal entry. S2 validates purely
    /// against the prefix at `A`; S3 appends and syncs the WAL group;
    /// S4 persists `last_applied`, the new `A,W` and any rejection in one
    /// metadata replacement; S5 publishes the snapshot, then the caller
    /// releases the apply response.
    async fn apply_normal_entry(
        &mut self,
        entry: &RootRangeEntry,
        command: &RootRangeCommand,
    ) -> Result<RootRangeResponse, std::io::Error> {
        let mut snapshot = self
            .root_range
            .semantic_snapshot_for_append()
            .await
            .map_err(apply_io_error)?;
        let prefix_len = snapshot.replay().count;
        if prefix_len != self.applied_normal_count {
            return Err(apply_io_error(OpenDbError::Storage(format!(
                "root range WAL snapshot has {prefix_len} records but raft expected applied normal offset {}",
                self.applied_normal_count
            ))));
        }

        match group_disposition(&self.root_range, snapshot.replay(), command) {
            Err(reason) => {
                // S2 rejected: committed no-op; A,W unchanged (S3/S4).
                self.rejections
                    .insert(log_id_key(&entry.log_id), reason.clone());
                self.last_applied = Some(entry.log_id);
                self.persist().await?;
                Ok(RootRangeResponse::Rejected(reason))
            }
            Ok(projected) => {
                if let Some(projected) = projected {
                    snapshot.replace_replay(projected);
                } else {
                    for record in &command.records {
                        self.root_range
                            .apply_record_to_semantic_snapshot(&mut snapshot, record)
                            .map_err(apply_io_error)?;
                    }
                }
                // S3: append at W and sync the whole group frame.
                let wal_len = if command.records.is_empty() {
                    self.root_range
                        .wal
                        .byte_len()
                        .await
                        .map_err(apply_io_error)?
                } else {
                    // A legacy entry carries no `base_records`, so it was
                    // committed while one record took one v1 frame; replaying
                    // it keeps that encoding and its `u32` payload bound, so a
                    // record above the 16 MiB v2 group cap still applies.
                    let appended = if command.base_records.is_none() {
                        self.root_range
                            .wal_writer
                            .append_legacy_many_with_len(command.records.clone())
                            .await
                    } else {
                        self.root_range
                            .wal_writer
                            .append_many_with_len(command.records.clone())
                            .await
                    };
                    appended.map_err(apply_io_error)?
                };
                // S4: metadata (last_applied, A, W) in one replacement.
                self.applied_normal_count += command.records.len();
                self.applied_wal_len = Some(wal_len);
                self.last_applied = Some(entry.log_id);
                self.persist().await?;
                // S5: publish the complete tuple, then answer.
                self.root_range
                    .commit_semantic_append_snapshot(snapshot, wal_len)
                    .await;
                Ok(RootRangeResponse::Applied)
            }
        }
    }
}

fn storage_io_error(message: impl ToString) -> std::io::Error {
    std::io::Error::other(message.to_string())
}

fn apply_io_error(err: OpenDbError) -> std::io::Error {
    storage_io_error(err)
}

/// Rejection-map key for a full log ID (design §3.4 S4). The rendered
/// full log ID (term, leader node, index) is stable for a given binary.
fn log_id_key(log_id: &RootRangeLogId) -> String {
    format!("{log_id:?}")
}

/// Design §3.4 S2 disposition of one normal command against the applied
/// prefix `prefix` (whose length is `A`): wrong `base_records` or invalid
/// records deterministically reject. Legacy entries (`base_records`
/// absent) retain their historical disposition as applied.
fn group_disposition(
    root_range: &RootRange,
    prefix: &SemanticReplay,
    command: &RootRangeCommand,
) -> Result<Option<SemanticReplay>, String> {
    if let Some(base) = command.base_records
        && base != prefix.count as u64
    {
        return Err(format!(
            "base_records mismatch: command base {base} but applied prefix is {} records",
            prefix.count
        ));
    }
    if command.base_records.is_none() {
        return Ok(None);
    }
    opendb_storage::wal::validate_group_frame_size(&command.records)
        .map_err(|error| error.to_string())?;
    root_range
        .validate_records_against_projection(prefix, &command.records)
        .map(Some)
        .map_err(|error| error.to_string())
}

/// Design §3.4 R1, extended by R1'/R2' (design §8.6): stream the retained
/// entries through the exact `last_applied`, recompute dispositions against
/// the accumulated prefix, match the persisted rejection map, and strictly
/// decode the WAL within `W` (derived for v1). With a selected snapshot
/// (v3 only), first decode the generation and cross-check its header
/// against the selection (R1'(a)); the rebuild prefix at `L_s` must then
/// match the snapshot `(A, tail)` (the R2' transitional check, valid while
/// the WAL is still full) and the recovered replay is snapshot + suffix.
/// Returns the verified `W` and the recovered replay; any mismatch fails
/// before the caller mutates storage (R2/R3).
fn validate_persisted_state_matches_wal(
    root_range: &RootRange,
    state_path: &Path,
    persisted: &PersistedRootRangeRaftStoreState<RetainedLog>,
) -> OpenDbResult<(u64, SemanticReplay)> {
    if persisted.last_purged_log_id.is_some() {
        return Err(OpenDbError::Storage(format!(
            "root range raft state {} has a purge marker; startup requires the unpurged retained log",
            state_path.display()
        )));
    }
    if persisted.pending_wal_rotation.is_some() {
        return Err(OpenDbError::Storage(format!(
            "root range raft state {} has a pending WAL rotation; startup requires the unrotated WAL",
            state_path.display()
        )));
    }

    // Selection shape (design §7.1): `current_snapshot` and `snapshot_base`
    // come as a pair, and only in a v3 document. Exactly one half set, or
    // any selection marker in a v1/v2 document, fails before mutation.
    let selected = match (&persisted.current_snapshot, &persisted.snapshot_base) {
        (Some(meta), Some(base)) => {
            if persisted.version != RAFT_STORE_VERSION_V3 {
                return Err(OpenDbError::Storage(format!(
                    "root range raft state {} version {} carries a snapshot selection; selection requires format v{}",
                    state_path.display(),
                    persisted.version,
                    RAFT_STORE_VERSION_V3
                )));
            }
            Some((meta, base))
        }
        (None, None) => None,
        _ => {
            return Err(OpenDbError::Storage(format!(
                "root range raft state {} format v{} has a mismatched snapshot selection (current_snapshot and snapshot_base must be set together)",
                state_path.display(),
                persisted.version
            )));
        }
    };

    let (bound, rejections) = if persisted.version == RAFT_STORE_VERSION_V1 {
        (None, None)
    } else {
        let rejections = persisted.rejections.as_ref().ok_or_else(|| {
            OpenDbError::Storage(format!(
                "root range raft state {} format v{} is missing rejections",
                state_path.display(),
                persisted.version
            ))
        })?;
        let bound = persisted.applied_wal_len.ok_or_else(|| {
            OpenDbError::Storage(format!(
                "root range raft state {} format v{} is missing applied_wal_len",
                state_path.display(),
                persisted.version
            ))
        })?;
        (Some(bound), Some(rejections))
    };

    // R1'(a): verify + cross-check + decode the selected generation.
    let decoded = match selected {
        Some((meta, base)) => Some(decode_selected_snapshot(state_path, meta, base)?),
        None => None,
    };
    let mut wal = root_range.wal.retained_verifier(bound)?;
    let mut prefix = SemanticReplay::default();
    // R1'(b)/R2': the rebuild prefix stays the transitional ground truth;
    // the recovered replay additionally threads the decoded snapshot
    // through the suffix after `L_s`.
    let mut suffix_prefix = decoded.as_ref().map(|decoded| decoded.replay.clone());
    let mut snapshot_boundary_checked = decoded.is_none();
    let mut matched_rejections = 0usize;
    let wrong_rejections = || {
        OpenDbError::Storage(format!(
            "root range raft state {} rejection map does not match recomputed dispositions",
            state_path.display()
        ))
    };
    if let Some(last_applied) = persisted.last_applied {
        let mut last = None;
        for (expected_index, (index, entry)) in
            (0..).zip(persisted.logs.read_range(..=last_applied.index))
        {
            let entry = entry
                .map_err(|error| storage_file_error(state_path, "decode retained entry", error))?;
            if index != expected_index || entry.log_id.index != index {
                return Err(OpenDbError::Storage(format!(
                    "root range raft state {} retained log is missing index {expected_index}",
                    state_path.display(),
                )));
            }
            last = Some(entry.log_id);
            if let EntryPayload::Normal(command) = &entry.payload {
                match group_disposition(root_range, &prefix, command) {
                    Ok(projected) => {
                        if command.records.len()
                            > persisted.applied_normal_count.saturating_sub(prefix.count)
                        {
                            return Err(OpenDbError::Storage(
                                "verify WAL prefix: retained group exceeds applied record count"
                                    .into(),
                            ));
                        }
                        let mut legacy_records = None;
                        wal.verify_group(&command.records, || {
                            if legacy_records.is_none() {
                                legacy_records = Some(persisted.logs.legacy_records(index)?);
                            }
                            legacy_records.as_mut().unwrap().next_record()
                        })?;
                        if let Some(projected) = projected {
                            prefix = projected;
                        } else {
                            for record in &command.records {
                                root_range.validate_apply_record(record)?;
                                root_range.apply_record_to_projection(&mut prefix, record)?;
                            }
                        }
                        // R1'(b): thread entries after `L_s` through the
                        // decoded snapshot so the recovered replay is
                        // snapshot + suffix. Rejection reasons were already
                        // matched against the rebuild prefix above.
                        if let Some(decoded) = &decoded
                            && index > decoded.header.last_log_id.index
                        {
                            let suffix = suffix_prefix
                                .as_mut()
                                .expect("suffix prefix exists with a snapshot");
                            match group_disposition(root_range, suffix, command) {
                                Ok(Some(projected)) => *suffix = projected,
                                Ok(None) => {
                                    for record in &command.records {
                                        root_range.validate_apply_record(record)?;
                                        root_range.apply_record_to_projection(suffix, record)?;
                                    }
                                }
                                Err(_) => {}
                            }
                        }
                    }
                    Err(reason) => {
                        if let Some(rejections) = rejections {
                            if rejections.get(&log_id_key(&entry.log_id)) != Some(&reason) {
                                return Err(wrong_rejections());
                            }
                            matched_rejections += 1;
                        }
                    }
                }
            }
            // R2' transitional cross-check: at `L_s` the full-WAL rebuild
            // prefix must match the snapshot `(A, tail)`. This catches a
            // snapshot built from a different prefix than the retained log
            // and WAL actually hold, while the WAL is still unrotated.
            if let Some(decoded) = &decoded
                && index == decoded.header.last_log_id.index
            {
                if entry.log_id != decoded.header.last_log_id {
                    return Err(OpenDbError::Storage(format!(
                        "root range raft state {} retained entry {index} has log id {} but the selected snapshot covers {}",
                        state_path.display(),
                        entry.log_id,
                        decoded.header.last_log_id
                    )));
                }
                let snapshot_tail = match (decoded.header.tail_tx_id, decoded.header.tail_ts) {
                    (Some(tx_id), Some(ts)) => Some((tx_id, ts)),
                    (None, None) => None,
                    _ => {
                        return Err(OpenDbError::Storage(format!(
                            "selected snapshot generation {} has inconsistent tail fields",
                            snapshot_generation_path(
                                &containing_dir(state_path),
                                decoded.header.last_log_id.index
                            )
                            .display()
                        )));
                    }
                };
                let rebuilt_tail = prefix.tail().map(|(tx_id, ts)| (tx_id.0, ts.0));
                if prefix.count as u64 != decoded.header.applied_normal_count
                    || rebuilt_tail != snapshot_tail
                {
                    return Err(OpenDbError::Storage(format!(
                        "root range raft state {} selected snapshot at {} describes {} records with tail {snapshot_tail:?} but the retained log rebuilds {} records with tail {rebuilt_tail:?} at that prefix",
                        state_path.display(),
                        decoded.header.last_log_id,
                        decoded.header.applied_normal_count,
                        prefix.count
                    )));
                }
                snapshot_boundary_checked = true;
            }
        }
        if last != Some(last_applied) {
            return Err(OpenDbError::Storage(format!(
                "root range raft state {} retained log does not reach exact last_applied {last_applied}",
                state_path.display(),
            )));
        }
    }
    if !snapshot_boundary_checked {
        // The retained log never reached the selected snapshot's `L_s`
        // (or nothing is applied yet): the selection is ahead of the log.
        let decoded = decoded.expect("boundary unchecked only with a snapshot");
        return Err(OpenDbError::Storage(format!(
            "root range raft state {} retained log does not reach selected snapshot {}",
            state_path.display(),
            decoded.header.last_log_id
        )));
    }
    let recovered = match suffix_prefix {
        Some(suffix) => {
            if suffix.count != persisted.applied_normal_count {
                return Err(OpenDbError::Storage(format!(
                    "root range raft state {} reports {} applied normal records but snapshot plus retained suffix contains {}",
                    state_path.display(),
                    persisted.applied_normal_count,
                    suffix.count
                )));
            }
            suffix
        }
        None => {
            if prefix.count != persisted.applied_normal_count {
                return Err(OpenDbError::Storage(format!(
                    "root range raft state {} reports {} applied normal records but retained log contains {}",
                    state_path.display(),
                    persisted.applied_normal_count,
                    prefix.count
                )));
            }
            prefix
        }
    };

    if rejections.is_some_and(|rejections| rejections.len() != matched_rejections) {
        return Err(wrong_rejections());
    }
    Ok((wal.finish()?, recovered))
}

/// R1'(a) (design §8.6): open the selected generation, verify its header
/// and trailer cheaply, cross-check the header against the persisted
/// selection (`current_snapshot` + `snapshot_base`, design §7.1) before
/// decoding any section, then stream-decode the whole file. Every failure
/// leaves storage untouched.
fn decode_selected_snapshot(
    state_path: &Path,
    meta: &RootRangeSnapshotMeta,
    base: &SnapshotBase,
) -> OpenDbResult<snapshot::DecodedSnapshot> {
    let generation_path =
        snapshot_generation_path(&containing_dir(state_path), base.generation_index);
    let file = std::fs::File::open(&generation_path).map_err(|error| {
        storage_file_error(&generation_path, "open selected snapshot generation", error)
    })?;
    let header = snapshot::verify(file.try_clone().map_err(|error| {
        storage_file_error(
            &generation_path,
            "clone selected snapshot generation",
            error,
        )
    })?)
    .map_err(|error| {
        storage_file_error(
            &generation_path,
            "verify selected snapshot generation",
            error,
        )
    })?;
    let mismatch = |field: &str| {
        OpenDbError::Storage(format!(
            "root range raft state {} selected snapshot header disagrees with selection on {field}",
            state_path.display()
        ))
    };
    if meta.last_log_id != Some(header.last_log_id) {
        return Err(mismatch("last_log_id"));
    }
    if header.last_membership != meta.last_membership {
        return Err(mismatch("last_membership"));
    }
    if header.applied_normal_count != base.applied_normal_count {
        return Err(mismatch("applied_normal_count"));
    }
    if header.tail_tx_id != base.tail_tx_id || header.tail_ts != base.tail_ts {
        return Err(mismatch("tail"));
    }
    if header.last_split != base.last_split {
        return Err(mismatch("last_split"));
    }
    if header.last_merge != base.last_merge {
        return Err(mismatch("last_merge"));
    }
    if header.next_table_generation != base.next_table_generation {
        return Err(mismatch("next_table_generation"));
    }
    if header.bootstrap_replica_node_ids != base.bootstrap_replica_node_ids {
        return Err(mismatch("bootstrap_replica_node_ids"));
    }
    if base.generation_index != header.last_log_id.index {
        return Err(mismatch("generation_index"));
    }
    snapshot::decode(file).map_err(|error| {
        storage_file_error(
            &generation_path,
            "decode selected snapshot generation",
            error,
        )
    })
}

impl RaftLogReader<RootRangeTypeConfig> for SharedRaftLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + openraft::OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<RootRangeEntry>, std::io::Error> {
        let range = (range.start_bound().cloned(), range.end_bound().cloned());
        let logs = self.0.lock().await.logs.clone();
        tokio::task::spawn_blocking(move || {
            logs.read_range(range).map(|(_, entry)| entry).collect()
        })
        .await
        .map_err(storage_io_error)?
    }

    // openraft 0.10 moved `read_vote()` from the log storage to the log reader: openraft reads the
    // vote through the reader that `get_log_reader()` returns.
    async fn read_vote(&mut self) -> Result<Option<RootRangeVote>, std::io::Error> {
        Ok(self.0.lock().await.vote)
    }
}

impl RaftLogReader<RootRangeTypeConfig> for RootRangeRaftLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + openraft::OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<RootRangeEntry>, std::io::Error> {
        let mut reader = self.store.state.clone();
        reader.try_get_log_entries(range).await
    }

    async fn read_vote(&mut self) -> Result<Option<RootRangeVote>, std::io::Error> {
        let mut reader = self.store.state.clone();
        reader.read_vote().await
    }
}

impl RaftLogStorage<RootRangeTypeConfig> for RootRangeRaftLogStore {
    type LogReader = SharedRaftLogStore;

    async fn get_log_state(&mut self) -> Result<LogState<RootRangeTypeConfig>, std::io::Error> {
        let state = self.store.state.0.lock().await;
        Ok(LogState {
            last_purged_log_id: state.last_purged_log_id,
            last_log_id: state.last_log_id(),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.store.state.clone()
    }

    async fn save_vote(&mut self, vote: &RootRangeVote) -> Result<(), std::io::Error> {
        let mut state = self.store.state.0.lock().await;
        state.vote = Some(*vote);
        state.persist().await
    }

    async fn save_committed(
        &mut self,
        committed: Option<RootRangeLogId>,
    ) -> Result<(), std::io::Error> {
        let mut state = self.store.state.0.lock().await;
        state.committed = committed;
        state.persist().await
    }

    async fn read_committed(&mut self) -> Result<Option<RootRangeLogId>, std::io::Error> {
        Ok(self.store.state.0.lock().await.committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<RootRangeTypeConfig>,
    ) -> Result<(), std::io::Error>
    where
        I: IntoIterator<Item = RootRangeEntry> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        let result = async {
            let mut state = self.store.state.0.lock().await;
            for entry in entries {
                state.logs.insert(entry.log_id.index, entry);
            }
            state.persist().await
        }
        .await;

        // The entries are readable once the state is written; the callback reports the flush to
        // openraft, as the 0.9 `append_to_log` did by returning.
        match &result {
            Ok(()) => callback.io_completed(Ok(())),
            Err(err) => callback.io_completed(Err(storage_io_error(err))),
        }
        result
    }

    // `delete_conflict_logs_since(log_id)` removed the logs from `log_id.index` on; 0.10's
    // `truncate_after(last_log_id)` keeps the logs up to and including `last_log_id`.
    async fn truncate_after(
        &mut self,
        last_log_id: Option<RootRangeLogId>,
    ) -> Result<(), std::io::Error> {
        let mut state = self.store.state.0.lock().await;
        state.logs.retain(|index| match last_log_id {
            Some(last_log_id) => index <= last_log_id.index,
            None => false,
        });
        state.persist().await
    }

    // Design §3.4/section 7: prefix purge stays refused in lot 09c even
    // though a selection is durable. Purge itself is lot 09d; until then
    // the retained log from the initial index is required at startup
    // (the R2' transitional check).
    async fn purge(&mut self, _log_id: RootRangeLogId) -> Result<(), std::io::Error> {
        Err(snapshots_disabled_error())
    }
}

impl RaftStateMachine<RootRangeTypeConfig> for RootRangeRaftStore {
    type SnapshotData = fs::File;
    type SnapshotBuilder = RootRangeRaftSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<RootRangeLogId>,
            StoredMembershipOf<RootRangeTypeConfig>,
        ),
        std::io::Error,
    > {
        let state = self.state.0.lock().await;
        Ok((state.last_applied, state.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), std::io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<RootRangeTypeConfig>, std::io::Error>>
            + Unpin
            + openraft::OptionalSend,
    {
        #[cfg(any(test, feature = "test-forward-auth"))]
        let _apply = self.apply_gate.lock().await;
        let mut state = self.state.0.lock().await;
        if state.apply_failed {
            return Err(storage_io_error(
                "Raft apply failed and the store requires recovery",
            ));
        }
        let result = async {
            while let Some(entry_responder) = entries.next().await {
                let (entry, responder) = entry_responder?;
                let response = if state.already_applied(entry.log_id) {
                    // S1: verify the redelivery matches the retained entry,
                    // then rebuild the response from its persisted disposition.
                    match state.logs.read(entry.log_id.index)? {
                        Some(retained)
                            if retained.log_id == entry.log_id
                                && retained.payload == entry.payload => {}
                        _ => {
                            return Err(storage_io_error(format!(
                                "redelivered raft entry {} differs from retained log",
                                entry.log_id
                            )));
                        }
                    }
                    match state.rejections.get(&log_id_key(&entry.log_id)) {
                        Some(reason) => RootRangeResponse::Rejected(reason.clone()),
                        None => response_for_entry(&entry),
                    }
                } else {
                    match &entry.payload {
                        EntryPayload::Blank => {
                            state.last_applied = Some(entry.log_id);
                            state.persist().await?;
                            RootRangeResponse::Noop
                        }
                        EntryPayload::Membership(membership) => {
                            state.last_membership =
                                StoredMembership::new(Some(entry.log_id), membership.clone());
                            state.last_applied = Some(entry.log_id);
                            state.persist().await?;
                            RootRangeResponse::Noop
                        }
                        EntryPayload::Normal(command) => {
                            state.apply_normal_entry(&entry, command).await?
                        }
                    }
                };

                state.publish();
                // 0.10 answers the client through the responder paired with its entry instead of
                // returning a `Vec` of responses; a follower's entries carry no responder.
                if let Some(responder) = responder {
                    responder.send(response);
                }
            }

            Ok(())
        }
        .await;
        state.apply_failed = result.is_err();
        result
    }

    /// Design section 6.2 (B1): take the store mutex only long enough to
    /// read `(last_applied, last_membership, A)` and pin the matching
    /// applied view through the same cache path readers use. The builder
    /// then owns the pinned `Arc` and encodes without the mutex, so apply
    /// keeps running against its own working snapshot (Rule S-4).
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let (snapshot_dir, pinned, pin_error) = {
            let state = self.state.0.lock().await;
            let dir = containing_dir(&state.state_path);
            let pinned = async {
                let last_applied = state
                    .last_applied
                    .ok_or_else(|| storage_io_error("no applied log entry to snapshot"))?;
                let wal_len = state.applied_wal_len.unwrap_or(0);
                let snapshot = state
                    .root_range
                    .cached_applied_projection(wal_len)
                    .await
                    .map_err(apply_io_error)?;
                if snapshot.replay().count != state.applied_normal_count {
                    return Err(storage_io_error(format!(
                        "pinned snapshot has {} records but the store applied {}",
                        snapshot.replay().count,
                        state.applied_normal_count
                    )));
                }
                Ok::<_, std::io::Error>((
                    RootRangeSnapshotMeta {
                        last_log_id: Some(last_applied),
                        last_membership: state.last_membership.clone(),
                    },
                    snapshot,
                    state.root_range.bootstrap_replica_node_ids.clone(),
                    wal_len,
                ))
            }
            .await;
            match pinned {
                Ok((meta, snapshot, bootstrap, pin_wal_len)) => {
                    (dir, Some((meta, snapshot, bootstrap, pin_wal_len)), None)
                }
                Err(error) => (dir, None, Some(error.to_string())),
            }
        };
        let (meta, snapshot, bootstrap, pin_wal_len) = match pinned {
            Some((meta, snapshot, bootstrap, pin_wal_len)) => {
                (Some(meta), Some(snapshot), bootstrap, pin_wal_len)
            }
            None => (None, None, Vec::new(), 0),
        };
        RootRangeRaftSnapshotBuilder {
            store: self.clone(),
            snapshot_dir,
            builder_node_id: self.builder_node_id,
            meta,
            pinned: snapshot,
            bootstrap_replica_node_ids: bootstrap,
            pin_wal_len,
            pin_error,
        }
    }

    /// Deferral probe (design F-1): openraft 0.10.2 turns a
    /// `build_snapshot` io error into a core `Fatal`, so a build that
    /// cannot even start — the staging directory is unwritable — must
    /// not reach the builder. For policy/manual triggers (`force =
    /// false`) such a build returns `None` here: the core records
    /// "not built", apply is unaffected, and the next trigger retries.
    /// A forced build (replication needs a snapshot) always returns a
    /// builder and surfaces the error instead. Failures after the
    /// encode has started (ENOSPC mid-write, rename failure) still
    /// return `io::Error` from the builder and stop the core; the
    /// store state is untouched and restart recovers as today.
    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self::SnapshotBuilder> {
        let builder = self.get_snapshot_builder().await;
        if force {
            return Some(builder);
        }
        let Some(meta) = &builder.meta else {
            return None;
        };
        let last_log_id = meta.last_log_id?;
        {
            let state = self.state.0.lock().await;
            let current = state
                .current_snapshot_index
                .and_then(|index| state.snapshot_generations.get(&index));
            if current.is_some_and(|generation| generation.meta == *meta) {
                return Some(builder);
            }
        }
        if probe_snapshot_staging_writable(&builder.snapshot_dir, last_log_id.index) {
            Some(builder)
        } else {
            self.state.0.lock().await.snapshot_build_failures += 1;
            None
        }
    }

    /// Install is lot 09e: no transfer exists in lot 09c, so no snapshot
    /// is ever offered for install. Local builds select durably (B5) and
    /// startup restores that selection; receiving one stays refused.
    async fn install_snapshot(
        &mut self,
        _meta: &RootRangeSnapshotMeta,
        _snapshot: Self::SnapshotData,
    ) -> Result<(), std::io::Error> {
        Err(snapshots_disabled_error())
    }

    /// Return the current generation (design section 5.3): the in-process
    /// build when one ran, otherwise the generation startup restored from
    /// the persisted selection. `None` only when nothing is selected.
    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<RootRangeTypeConfig, Self::SnapshotData>>, std::io::Error> {
        let (meta, path) = {
            let mut state = self.state.0.lock().await;
            let Some(index) = state.current_snapshot_index else {
                return Ok(None);
            };
            let Some(generation) = state.snapshot_generations.get_mut(&index) else {
                return Ok(None);
            };
            generation.loans += 1;
            (generation.meta.clone(), generation.path.clone())
        };
        let file = fs::File::open(&path).await.map_err(|error| {
            storage_io_error(format!(
                "open current snapshot generation {}: {error}",
                path.display()
            ))
        })?;
        Ok(Some(openraft::storage::Snapshot {
            meta,
            snapshot: file,
        }))
    }
}

/// Local snapshot builder (design section 6.3, B1-B6): encode the pinned
/// view to a durable generation (B1-B4), persist the v3 selection (B5),
/// then register and retire the superseded generation (B6).
#[derive(Debug)]
struct RootRangeRaftSnapshotBuilder {
    store: RootRangeRaftStore,
    snapshot_dir: PathBuf,
    builder_node_id: u64,
    meta: Option<RootRangeSnapshotMeta>,
    pinned: Option<Arc<SemanticAppendSnapshot>>,
    bootstrap_replica_node_ids: Vec<OpenDbRaftNodeId>,
    /// `W` at the pinned prefix (`W_s` in `snapshot_base`, design §7.1).
    pin_wal_len: u64,
    pin_error: Option<String>,
}

impl RootRangeRaftSnapshotBuilder {
    async fn fail(&self, error: std::io::Error) -> std::io::Error {
        self.store.state.0.lock().await.snapshot_build_failures += 1;
        error
    }
}

impl RaftSnapshotBuilder<RootRangeTypeConfig> for RootRangeRaftSnapshotBuilder {
    type SnapshotData = fs::File;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<RootRangeTypeConfig, Self::SnapshotData>, std::io::Error> {
        let (meta, pinned) = match (&self.meta, &self.pinned) {
            (Some(meta), Some(pinned)) => (meta.clone(), Arc::clone(pinned)),
            _ => {
                return Err(self
                    .fail(storage_io_error(self.pin_error.clone().unwrap_or_else(
                        || "no pinned applied view to snapshot".to_owned(),
                    )))
                    .await);
            }
        };
        let Some(last_log_id) = meta.last_log_id else {
            return Err(self
                .fail(storage_io_error("pinned snapshot has no last log id"))
                .await);
        };
        let index = last_log_id.index;
        let generation_path = snapshot_generation_path(&self.snapshot_dir, index);
        let staging_path = temp_state_path(&generation_path);

        // B1 (idempotent rebuild): the current generation already covers
        // exactly this prefix and is the persisted selection, so lend its
        // file again instead of re-encoding the same state.
        {
            let mut state = self.store.state.0.lock().await;
            let selected = state.current_snapshot.as_ref() == Some(&meta);
            let current = state
                .current_snapshot_index
                .and_then(|current| state.snapshot_generations.get_mut(&current));
            if let Some(generation) = current
                && generation.meta == meta
                && selected
            {
                generation.loans += 1;
                let path = generation.path.clone();
                drop(state);
                let file = fs::File::open(&path).await.map_err(|error| {
                    storage_io_error(format!(
                        "open snapshot generation {}: {error}",
                        path.display()
                    ))
                })?;
                return Ok(openraft::storage::Snapshot {
                    meta,
                    snapshot: file,
                });
            }
        }

        // Single build slot (section 6.1): one encode at a time per node.
        // The parked flag lets tests observe that the builder is waiting
        // here while apply proceeds on the pinned view.
        self.store
            .snapshot_build_parked
            .store(true, Ordering::SeqCst);
        let _build_slot = self.store.snapshot_build_gate.clone().lock_owned().await;
        self.store
            .snapshot_build_parked
            .store(false, Ordering::SeqCst);

        // B2/B3 on a blocking task: encode to staging, sync, then
        // self-verify header/trailer and cross-check against the pin.
        let expected_tables = pinned.replay().projection().tables_in_name_order().count() as u64;
        let expected_rows: u64 = pinned
            .replay()
            .projection()
            .tables_in_name_order()
            .map(|(_, table)| table.rows.len() as u64)
            .sum();
        let expected_records = pinned.replay().count as u64;
        let source_meta = meta.clone();
        let bootstrap = self.bootstrap_replica_node_ids.clone();
        let builder_node_id = self.builder_node_id;
        let staging_for_task = staging_path.clone();
        let verified = tokio::task::spawn_blocking(
            move || -> Result<snapshot::SnapshotHeader, snapshot::SnapshotError> {
                use std::io::Write as _;
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&staging_for_task)?;
                let mut writer = std::io::BufWriter::new(file);
                let replay = pinned.replay();
                snapshot::encode(
                    &snapshot::SnapshotSource {
                        last_log_id,
                        last_membership: source_meta.last_membership.clone(),
                        bootstrap_replica_node_ids: &bootstrap,
                        builder_node_id,
                        replay,
                    },
                    &mut writer,
                )?;
                writer.flush()?;
                writer.get_ref().sync_all()?;
                drop(writer);
                let file = std::fs::File::open(&staging_for_task)?;
                snapshot::verify(file)
            },
        )
        .await;
        let header = match verified {
            Ok(Ok(header)) => header,
            Ok(Err(error)) => {
                let _ = fs::remove_file(&staging_path).await;
                return Err(self.fail(std::io::Error::from(error)).await);
            }
            Err(join_error) => {
                let _ = fs::remove_file(&staging_path).await;
                return Err(self
                    .fail(storage_io_error(format!(
                        "snapshot encode task failed: {join_error}"
                    )))
                    .await);
            }
        };
        if Some(header.last_log_id) != meta.last_log_id
            || header.last_membership != meta.last_membership
            || header.applied_normal_count != expected_records
            || header.table_count != expected_tables
            || header.row_count != expected_rows
        {
            let _ = fs::remove_file(&staging_path).await;
            return Err(self
                .fail(storage_io_error(
                    "snapshot self-verify header disagrees with the pinned applied view",
                ))
                .await);
        }

        // B4: rename staging into the generation file, sync the parent
        // directory. The generation is durable but not selected.
        if let Err(error) = fs::rename(&staging_path, &generation_path).await {
            let _ = fs::remove_file(&staging_path).await;
            return Err(self
                .fail(storage_io_error(format!(
                    "rename snapshot staging {} to {}: {error}",
                    staging_path.display(),
                    generation_path.display()
                )))
                .await);
        }
        if let Err(error) = sync_directory(&generation_path, self.snapshot_dir.clone()).await {
            return Err(self.fail(storage_io_error(error.to_string())).await);
        }

        // B5: durable selection (design §6.3). Under the store mutex,
        // re-check that `last_applied` still covers `L_s`, then persist
        // the v3 selection record (`current_snapshot` + `snapshot_base`)
        // in one atomic replacement. The selection is durable when the
        // persist returns. A persist failure still leaves the previous
        // selection authoritative on disk (the generation file becomes an
        // orphan a later startup reclaims); the in-memory fields keep the
        // attempted selection, whose atomic rename may already have
        // landed, so memory and disk never silently diverge the other way.
        let base = SnapshotBase {
            generation_index: index,
            applied_normal_count: header.applied_normal_count,
            snapshot_wal_len: self.pin_wal_len,
            tail_tx_id: header.tail_tx_id,
            tail_ts: header.tail_ts,
            last_split: header.last_split,
            last_merge: header.last_merge,
            next_table_generation: header.next_table_generation,
            bootstrap_replica_node_ids: header.bootstrap_replica_node_ids.clone(),
        };
        let mut retired_path = None;
        let selection_error = {
            let mut state = self.store.state.0.lock().await;
            if !state.already_applied(last_log_id) {
                Some(storage_io_error(format!(
                    "snapshot at {last_log_id} is not covered by applied prefix {:?}",
                    state.last_applied
                )))
            } else {
                state.current_snapshot = Some(meta.clone());
                state.snapshot_base = Some(base);
                state.store_version = RAFT_STORE_VERSION_V3;
                match state.persist().await {
                    Ok(()) => {
                        // B6 register (section 5.3): move the current
                        // pointer only after the selection is durable.
                        state.snapshot_generations.insert(
                            index,
                            SnapshotGeneration {
                                meta: meta.clone(),
                                path: generation_path.clone(),
                                loans: 1,
                            },
                        );
                        let previous = state.current_snapshot_index.replace(index);
                        retired_path = match previous {
                            Some(previous) if previous != index => state
                                .snapshot_generations
                                .remove(&previous)
                                .map(|generation| generation.path),
                            _ => None,
                        };
                        None
                    }
                    Err(error) => Some(storage_io_error(format!(
                        "persist snapshot selection for {last_log_id}: {error}"
                    ))),
                }
            }
        };
        if let Some(error) = selection_error {
            return Err(self.fail(error).await);
        }
        // Unlink the superseded generation after B5. Already-lent handles
        // keep reading through the unlinked inode on POSIX.
        if let Some(path) = retired_path {
            let _ = fs::remove_file(&path).await;
        }

        let file = fs::File::open(&generation_path).await.map_err(|error| {
            storage_io_error(format!(
                "open snapshot generation {}: {error}",
                generation_path.display()
            ))
        })?;
        Ok(openraft::storage::Snapshot {
            meta,
            snapshot: file,
        })
    }
}

/// Probe whether the staging file for `index` can be created right
/// now, without encoding anything: create-new the staging path, then
/// remove the empty probe file. An already-existing staging file
/// (interrupted earlier build, or one a running builder owns) counts
/// as writable — the encode truncates it. Runs on the state-machine
/// worker at builder-creation time; two metadata syscalls.
fn probe_snapshot_staging_writable(dir: &Path, index: u64) -> bool {
    let staging_path = temp_state_path(&snapshot_generation_path(dir, index));
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staging_path)
    {
        Ok(file) => {
            drop(file);
            let _ = std::fs::remove_file(&staging_path);
            true
        }
        Err(error) => error.kind() == ErrorKind::AlreadyExists,
    }
}

/// Generation file name (design section 5.1): the covered log index for
/// operator visibility only; nothing ever selects by name (Rule S-3).
fn snapshot_generation_path(dir: &Path, index: u64) -> PathBuf {
    dir.join(format!("snapshot-{index:020}.odsn"))
}

/// R3' orphan reclamation (design §8.6): remove `.odsn.tmp` staging files
/// and generation files that are not the selected generation. Only files
/// matching the snapshot/staging name patterns in the root-range directory
/// are touched; the selected generation is never reclaimed here. Runs at
/// open, after validation and publish (see `RootRangeRaftStore::open`).
async fn reclaim_snapshot_orphans(dir: &Path, selected_index: Option<u64>) -> OpenDbResult<()> {
    let mut entries = match fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(storage_file_error(
                dir,
                "read snapshot directory for orphan reclamation",
                error,
            ));
        }
    };
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|error| storage_file_error(dir, "read snapshot directory entry", error))?
    {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let orphan = if name.starts_with("snapshot-") && name.ends_with(".odsn.tmp") {
            true
        } else if name.starts_with("snapshot-") && name.ends_with(".odsn") {
            let digits = &name["snapshot-".len()..name.len() - ".odsn".len()];
            matches!(digits.parse::<u64>(), Ok(index) if Some(index) != selected_index)
        } else {
            false
        };
        if orphan {
            fs::remove_file(&path)
                .await
                .map_err(|error| storage_file_error(&path, "remove snapshot orphan", error))?;
        }
    }
    Ok(())
}

fn snapshots_disabled_error() -> std::io::Error {
    storage_io_error("root range raft snapshots are disabled in milestone 1")
}

#[derive(Clone, Debug, Default)]
struct TcpRaftNetworkFactory;

impl RaftNetworkFactory<RootRangeTypeConfig> for TcpRaftNetworkFactory {
    type Network = TcpRaftNetwork;

    async fn new_client(&mut self, target: OpenDbRaftNodeId, node: &BasicNode) -> Self::Network {
        TcpRaftNetwork {
            target,
            node: node.clone(),
        }
    }
}

#[derive(Clone, Debug)]
struct TcpRaftNetwork {
    target: OpenDbRaftNodeId,
    node: BasicNode,
}

impl TcpRaftNetwork {
    async fn call(
        &self,
        request: RootRangeRaftRpcRequest,
    ) -> Result<RootRangeRaftRpcResponse, RPCError<RootRangeTypeConfig>> {
        let mut stream = TcpStream::connect(&self.node.addr)
            .await
            .map_err(|err| self.network_error(err))?;
        write_json_frame(&mut stream, &request)
            .await
            .map_err(|err| self.network_error(std::io::Error::other(err.to_string())))?;
        read_json_frame(&mut stream)
            .await
            .map_err(|err| self.network_error(std::io::Error::other(err.to_string())))
    }

    fn network_error<E>(&self, err: E) -> RPCError<RootRangeTypeConfig>
    where
        E: std::error::Error + 'static,
    {
        RPCError::Network(NetworkError::new(&err))
    }

    fn unexpected_response(&self, message: &str) -> RPCError<RootRangeTypeConfig> {
        let err = std::io::Error::other(format!(
            "root range raft peer {} at {} returned {message}",
            self.target, self.node.addr
        ));
        RPCError::Network(NetworkError::new(&err))
    }

    // 0.10 removed `RPCError::PayloadTooLarge` and its automatic shrink. An oversized append must
    // be fixed by the leader: send the longest entry prefix that fits the 16 MiB frame and
    // acknowledge its last log id, so the follower progresses on the first attempt. Only a
    // single entry that exceeds the frame is unreplicable and stays Unreachable.
    // 0.10 fixes the network error type to `RPCError<C>`, whose API-error slot is `Infallible`, so
    // a `RaftError` a peer reports can no longer travel inside `RPCError::RemoteError`. Report it as
    // a network error that keeps the peer's own message, the shape the 0.9 snapshot path already
    // used to flatten a remote error.
    fn remote_error(
        &self,
        rpc: &str,
        err: RaftError<RootRangeTypeConfig>,
    ) -> RPCError<RootRangeTypeConfig> {
        let err = std::io::Error::other(format!(
            "root range raft peer {} at {} failed {rpc}: {err}",
            self.target, self.node.addr
        ));
        RPCError::Network(NetworkError::new(&err))
    }

    fn append_payload_too_large(&self, payload_len: usize) -> RPCError<RootRangeTypeConfig> {
        // Only for a single entry that alone exceeds the frame; multi-entry batches are
        // truncated to a fitting prefix instead of returning here.
        let message = format!(
            "root range raft append_entries payload to {} at {} is too large: {} bytes",
            self.target, self.node.addr, payload_len
        );
        RPCError::Unreachable(Unreachable::from_string(message))
    }
}

impl RaftNetworkV2<RootRangeTypeConfig> for TcpRaftNetwork {
    // Openraft requires the network handle to equal the state-machine
    // handle. Lot 09b changes no transfer behaviour: `full_snapshot`
    // below still refuses locally (transfer is lot 09e).
    type SnapshotData = fs::File;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<RootRangeTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<RootRangeTypeConfig>, RPCError<RootRangeTypeConfig>> {
        let prev_log_id = rpc.prev_log_id;
        // Build the frame first and measure it; the batch is only truncated (re-boxed) when it
        // does not fit. The sub-frame hot path therefore moves the request instead of cloning
        // every entry payload just to measure a copy.
        let mut request = RootRangeRaftRpcRequest::AppendEntries(Box::new(rpc));
        let full_len = encoded_json_len(&request).map_err(|err| self.network_error(err))?;

        if full_len > MAX_RAFT_RPC_FRAME_LEN {
            let RootRangeRaftRpcRequest::AppendEntries(rpc) = &mut request else {
                unreachable!("append_entries builds an AppendEntries frame");
            };
            if rpc.entries.is_empty() {
                return Err(self.append_payload_too_large(full_len));
            }
            // If even a single entry does not fit, the batch is unreplicable.
            let single = RootRangeRaftRpcRequest::AppendEntries(Box::new(AppendEntriesRequest {
                vote: rpc.vote,
                prev_log_id: rpc.prev_log_id,
                entries: vec![rpc.entries[0].clone()],
                leader_commit: rpc.leader_commit,
            }));
            let single_len = encoded_json_len(&single).map_err(|err| self.network_error(err))?;
            if single_len > MAX_RAFT_RPC_FRAME_LEN {
                return Err(self.append_payload_too_large(single_len));
            }
            // Binary search the longest fitting prefix.
            let mut lo = 1usize;
            let mut hi = rpc.entries.len() + 1;
            let mut best = 1usize;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let truncated =
                    RootRangeRaftRpcRequest::AppendEntries(Box::new(AppendEntriesRequest {
                        vote: rpc.vote,
                        prev_log_id: rpc.prev_log_id,
                        entries: rpc.entries.iter().take(mid).cloned().collect(),
                        leader_commit: rpc.leader_commit,
                    }));
                let len = encoded_json_len(&truncated).map_err(|err| self.network_error(err))?;
                if len <= MAX_RAFT_RPC_FRAME_LEN {
                    best = mid;
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            rpc.entries.truncate(best);
        }

        let RootRangeRaftRpcRequest::AppendEntries(rpc) = &request else {
            unreachable!("append_entries builds an AppendEntries frame");
        };
        let last_log_id = rpc.last_log_id();

        match self.call(request).await? {
            // The frame carries the 0.9 `AppendEntriesResponse` layout; convert it back with the
            // log ids of the request that was sent (prefix last when truncated).
            RootRangeRaftRpcResponse::AppendEntries(Ok(response)) => {
                // `into_append_result` unwraps `prev_log_id` on Conflict; a peer that replies
                // Conflict to a heartbeat at the start of the log (prev None) would panic.
                // Map that protocol-invalid pair to a network error instead.
                if prev_log_id.is_none() && response.is_conflict() {
                    let err = std::io::Error::other(format!(
                        "root range raft peer {} at {} returned Conflict for empty prev_log_id",
                        self.target, self.node.addr
                    ));
                    return Err(RPCError::Network(NetworkError::new(&err)));
                }
                Ok(response.into_append_result(prev_log_id, last_log_id))
            }
            RootRangeRaftRpcResponse::AppendEntries(Err(err)) => {
                Err(self.remote_error("append_entries", err))
            }
            _ => Err(self.unexpected_response("unexpected append_entries response")),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: RootRangeVote,
        _snapshot: SnapshotOf<RootRangeTypeConfig, Self::SnapshotData>,
        _cancel: impl std::future::Future<Output = openraft::error::ReplicationClosed>
        + openraft::OptionalSend
        + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<RootRangeTypeConfig>, StreamingError<RootRangeTypeConfig>> {
        // Lot 09b builds local snapshot generations but transfers none:
        // refuse locally with the Unreachable streaming variant, which the
        // replication layer backs off on, rather than StorageError which
        // is reserved for local storage failure and would stop the node.
        // A leader only reaches this call when a follower needs a
        // snapshot it cannot get from the retained log; transfer is
        // lot 09e.
        let message = format!(
            "root range raft peer {} at {} cannot receive snapshots: snapshots are disabled in milestone 1, vote {vote}",
            self.target, self.node.addr
        );
        Err(StreamingError::Unreachable(Unreachable::from_string(
            message,
        )))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<RootRangeTypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<RootRangeTypeConfig>, RPCError<RootRangeTypeConfig>> {
        match self
            .call(RootRangeRaftRpcRequest::Vote(Box::new(rpc)))
            .await?
        {
            RootRangeRaftRpcResponse::Vote(Ok(response)) => Ok(response),
            RootRangeRaftRpcResponse::Vote(Err(err)) => Err(self.remote_error("vote", err)),
            _ => Err(self.unexpected_response("unexpected vote response")),
        }
    }

    async fn transfer_leader(
        &mut self,
        _req: TransferLeaderRequest<RootRangeTypeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<RootRangeTypeConfig>, RPCError<RootRangeTypeConfig>> {
        // 0.9 had no leadership-transfer RPC; keep that: report the target unreachable so the
        // cluster falls back to an ordinary election, exactly as the default 0.10 impl does.
        Err(RPCError::Unreachable(Unreachable::from_string(format!(
            "root range raft peer {} at {} does not implement leadership transfer",
            self.target, self.node.addr
        ))))
    }
}

// The RPC frames keep the 0.9 layout. `openraft-legacy` preserves the 0.9 serde encoding of its
// moved message types, so a 0.9 peer can still exchange append-entries and chunked snapshot RPCs
// with this node while the crate runs on 0.10.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "method", content = "payload")]
enum RootRangeRaftRpcRequest {
    AppendEntries(Box<AppendEntriesRequest<RootRangeTypeConfig>>),
    InstallSnapshot(Box<InstallSnapshotRequest<RootRangeTypeConfig>>),
    Vote(Box<VoteRequest<RootRangeTypeConfig>>),
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "method", content = "payload")]
enum RootRangeRaftRpcResponse {
    AppendEntries(
        Result<AppendEntriesResponse<RootRangeTypeConfig>, RaftError<RootRangeTypeConfig>>,
    ),
    InstallSnapshot(
        Result<
            InstallSnapshotResponse<RootRangeTypeConfig>,
            RaftError<RootRangeTypeConfig, InstallSnapshotError>,
        >,
    ),
    Vote(Result<VoteResponse<RootRangeTypeConfig>, RaftError<RootRangeTypeConfig>>),
}

pub(crate) fn validate_proposal_size(command: &RootRangeCommand) -> OpenDbResult<()> {
    use opendb_storage::wal::{bounded_json_len, validate_group_frame_size};
    use openraft::vote::RaftLeaderIdExt;

    let command_len = bounded_json_len(command, MAX_RAFT_COMMAND_LEN)?;
    // Construct the actual wire envelope with maximum-width IDs. Replace
    // its small placeholder command length with the measured real length.
    let placeholder = RootRangeCommand::group(Vec::new(), Some(0));
    let placeholder_len = bounded_json_len(&placeholder, MAX_RAFT_COMMAND_LEN)?;
    let max_log_id = RootRangeLogId::new(
        openraft::type_config::alias::LeaderIdOf::<RootRangeTypeConfig>::new_committed(
            u64::MAX,
            u64::MAX,
        ),
        u64::MAX,
    );
    let single = RootRangeRaftRpcRequest::AppendEntries(Box::new(AppendEntriesRequest {
        vote: RootRangeVote::new_committed(u64::MAX, u64::MAX),
        prev_log_id: Some(max_log_id),
        leader_commit: Some(max_log_id),
        entries: vec![RootRangeEntry {
            log_id: max_log_id,
            payload: EntryPayload::Normal(placeholder),
        }],
    }));
    bounded_json_len(
        &single,
        MAX_RAFT_RPC_FRAME_LEN - command_len + placeholder_len,
    )?;
    validate_group_frame_size(&command.records)
}

async fn read_json_frame<T>(stream: &mut TcpStream) -> OpenDbResult<T>
where
    T: serde::de::DeserializeOwned,
{
    let len = read_frame_len(stream).await?;
    if len > MAX_RAFT_RPC_FRAME_LEN {
        return Err(OpenDbError::Storage(format!(
            "root range raft RPC frame too large: {len}"
        )));
    }

    let mut payload = vec![0_u8; len];
    stream
        .read_exact(&mut payload)
        .await
        .map_err(|err| OpenDbError::Storage(format!("read root range raft RPC frame: {err}")))?;
    serde_json::from_slice(&payload)
        .map_err(|err| OpenDbError::Storage(format!("decode root range raft RPC frame: {err}")))
}

async fn read_frame_len(stream: &mut TcpStream) -> OpenDbResult<usize> {
    let mut len = [0_u8; 4];
    stream.read_exact(&mut len).await.map_err(|err| {
        OpenDbError::Storage(format!("read root range raft RPC frame length: {err}"))
    })?;
    let len = u32::from_be_bytes(len);
    usize::try_from(len).map_err(|err| {
        OpenDbError::Storage(format!("root range raft RPC frame length overflow: {err}"))
    })
}

async fn write_json_frame<T>(stream: &mut TcpStream, value: &T) -> OpenDbResult<()>
where
    T: serde::Serialize,
{
    let payload = serde_json::to_vec(value)
        .map_err(|err| OpenDbError::Storage(format!("encode root range raft RPC frame: {err}")))?;
    if payload.len() > MAX_RAFT_RPC_FRAME_LEN {
        return Err(OpenDbError::Storage(format!(
            "root range raft RPC frame too large: {}",
            payload.len()
        )));
    }
    let len = u32::try_from(payload.len()).map_err(|err| {
        OpenDbError::Storage(format!("root range raft RPC frame length overflow: {err}"))
    })?;
    stream.write_all(&len.to_be_bytes()).await.map_err(|err| {
        OpenDbError::Storage(format!("write root range raft RPC frame length: {err}"))
    })?;
    stream
        .write_all(&payload)
        .await
        .map_err(|err| OpenDbError::Storage(format!("write root range raft RPC frame: {err}")))
}

fn encoded_json_len<T>(value: &T) -> Result<usize, std::io::Error>
where
    T: serde::Serialize,
{
    serde_json::to_vec(value)
        .map(|payload| payload.len())
        .map_err(|err| std::io::Error::other(format!("encode root range raft RPC frame: {err}")))
}

#[cfg(test)]
async fn write_json_file_atomic<T>(path: &Path, value: T) -> OpenDbResult<()>
where
    T: serde::Serialize + Send + 'static,
{
    write_state_file_atomic(path, move |file| {
        use std::io::Write;
        let mut writer = std::io::BufWriter::new(file.as_ref());
        serde_json::to_writer(&mut writer, &value)?;
        writer.flush()
    })
    .await
}

async fn write_state_file_atomic<T: Send + 'static>(
    path: &Path,
    write: impl FnOnce(Arc<std::fs::File>) -> std::io::Result<T> + Send + 'static,
) -> OpenDbResult<T> {
    let parent = containing_dir(path);
    fs::create_dir_all(&parent).await.map_err(|err| {
        OpenDbError::Storage(format!(
            "create root range raft state directory {}: {err}",
            parent.display()
        ))
    })?;

    let temp_path = temp_state_path(path);
    let temp_file = temp_path.clone();
    let written = tokio::task::spawn_blocking(move || {
        let file = Arc::new(
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&temp_file)
                .map_err(|err| storage_file_error(&temp_file, "open temp state file", err))?,
        );
        let written = write(Arc::clone(&file))
            .map_err(|err| storage_file_error(&temp_file, "write temp state file", err))?;
        file.sync_all()
            .map_err(|err| storage_file_error(&temp_file, "sync temp state file", err))?;
        Ok::<_, OpenDbError>(written)
    })
    .await
    .map_err(|err| storage_file_error(&temp_path, "write temp state task", err))??;

    fs::rename(&temp_path, path).await.map_err(|err| {
        OpenDbError::Storage(format!(
            "replace root range raft state {} with {}: {err}",
            path.display(),
            temp_path.display()
        ))
    })?;
    sync_directory(path, parent).await?;
    Ok(written)
}

fn temp_state_path(path: &Path) -> PathBuf {
    let mut temp_path = path.as_os_str().to_owned();
    temp_path.push(".tmp");
    PathBuf::from(temp_path)
}

fn containing_dir(path: &Path) -> PathBuf {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

async fn sync_directory(path: &Path, dir: PathBuf) -> OpenDbResult<()> {
    let path = path.to_path_buf();
    let task_path = path.clone();
    tokio::task::spawn_blocking(move || {
        std::fs::File::open(&dir)
            .and_then(|file| file.sync_all())
            .map_err(|err| {
                OpenDbError::Storage(format!(
                    "sync root range raft state directory {} for {}: {err}",
                    dir.display(),
                    task_path.display()
                ))
            })
    })
    .await
    .map_err(|err| {
        OpenDbError::Storage(format!(
            "sync root range raft state directory task for {}: {err}",
            path.display()
        ))
    })?
}

fn storage_file_error(path: &Path, operation: &str, err: impl std::fmt::Display) -> OpenDbError {
    OpenDbError::Storage(format!(
        "{operation} for root range raft state {}: {err}",
        path.display()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::root_range::RootRangeAuthority;
    use opendb_common::{LogicalTimestamp, RangeId, TransactionId};
    use opendb_storage::commit_stream::{
        ColumnDefinition, ColumnType, CommitRecord, DefaultExpr, Mutation, Value,
    };
    use opendb_storage::wal::MAX_WAL_FRAME_LEN;
    use openraft::async_runtime::WatchReceiver;
    use openraft::raft::{AppendError, AppendResult};
    use openraft::type_config::alias::LeaderIdOf;
    use openraft::vote::RaftLeaderIdExt;

    #[tokio::test]
    async fn round7_rejects_multiple_retained_payload_variants_before_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let root = RootRange::new(dir.path());
        let record = CommitRecord::root_bootstrap(vec![0]);
        root.wal.append_with_len(&record).await.unwrap();
        let leader = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let id = serde_json::to_string(&RootRangeLogId::new(leader, 0)).unwrap();
        let membership =
            serde_json::to_string(&StoredMembershipOf::<RootRangeTypeConfig>::default()).unwrap();
        let record = serde_json::to_string(&record).unwrap();
        let state = format!(
            r#"{{"version":1,"applied_normal_count":1,"committed":{id},"last_applied":{id},"last_membership":{membership},"logs":{{"0":{{"log_id":{id},"payload":{{"Normal":{{"record":{record}}},"Membership":{membership}}}}}}}}}"#
        );
        let wal_path = dir.path().join("root-range/commit.wal");
        let state_path = wal_path.with_file_name(RAFT_STORE_FILE);
        fs::write(&state_path, &state).await.unwrap();
        let mut wal = fs::read(&wal_path).await.unwrap();
        wal.extend_from_slice(b"unpublished suffix");
        fs::write(&wal_path, &wal).await.unwrap();

        assert!(RootRangeRaftStore::open(root, dir.path()).await.is_err());
        assert_eq!(fs::read(&wal_path).await.unwrap(), wal);
        assert_eq!(fs::read_to_string(&state_path).await.unwrap(), state);
    }

    #[tokio::test]
    async fn round6_recovers_main_wal_after_legacy_state_reserialization() {
        // Generated by Wal::append on historical main (5996ad6), before ColumnDefinition
        // had a nullable field. The original WAL stays on disk during state reserialization.
        let wal = include_bytes!("raft/fixtures/main-5996ad6-v1.wal");
        assert!(
            !wal.windows(b"nullable".len())
                .any(|part| part == b"nullable")
        );
        assert_historical_wal_migrates(wal, |record| {
            let table = serde_json::to_string(record).unwrap();
            assert!(table.contains(r#""nullable":true"#));
            table
        })
        .await;
    }

    #[tokio::test]
    async fn round6_recovers_main_wal_with_an_exact_legacy_decimal() {
        // Wal::append on historical main (a7add38) wrote JSONB decimals outside the f64 range.
        let wal = include_bytes!("raft/fixtures/main-a7add38-v1.wal");
        let bootstrap_len = u32::from_le_bytes(wal[8..12].try_into().unwrap()) as usize;
        let table = std::str::from_utf8(&wal[bootstrap_len + 2 * 16..]).unwrap();
        assert!(table.contains(r#""Json":1e"#));
        assert_historical_wal_migrates(wal, |_| table.to_owned()).await;
    }

    async fn assert_historical_wal_migrates(
        wal: &[u8],
        encode_retained_table: impl FnOnce(&CommitRecord) -> String,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let root = RootRange::new(dir.path());
        let wal_path = dir.path().join("root-range/commit.wal");
        fs::create_dir_all(wal_path.parent().unwrap())
            .await
            .unwrap();
        fs::write(&wal_path, wal).await.unwrap();
        let records = root.wal.read_all().await.unwrap();
        let leader = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let first = serde_json::to_string(&RootRangeLogId::new(leader, 0)).unwrap();
        let last = serde_json::to_string(&RootRangeLogId::new(leader, 1)).unwrap();
        let membership =
            serde_json::to_string(&StoredMembershipOf::<RootRangeTypeConfig>::default()).unwrap();
        let bootstrap = serde_json::to_string(&records[0]).unwrap();
        let table = encode_retained_table(&records[1]);
        let state = format!(
            r#"{{"version":1,"applied_normal_count":2,"committed":{last},"last_applied":{last},"last_membership":{membership},"logs":{{"0":{{"log_id":{first},"payload":{{"Normal":{{"record":{bootstrap}}}}}}},"1":{{"log_id":{last},"payload":{{"Normal":{{"record":{table}}}}}}}}}}}"#
        );
        let state_path = wal_path.with_file_name(RAFT_STORE_FILE);
        fs::write(&state_path, state).await.unwrap();

        #[derive(serde::Deserialize)]
        struct MigratedMetadata {
            version: u16,
            applied_wal_len: u64,
        }
        for _ in 0..2 {
            let root = RootRange::new(dir.path());
            RootRangeRaftStore::open(root.clone(), dir.path())
                .await
                .unwrap();
            let migrated: MigratedMetadata =
                serde_json::from_slice(&fs::read(&state_path).await.unwrap()).unwrap();
            assert_eq!(migrated.version, RAFT_STORE_VERSION);
            assert_eq!(migrated.applied_wal_len, wal.len() as u64);
            assert_eq!(root.replay().await.unwrap(), records);
            assert_eq!(fs::read(&wal_path).await.unwrap(), wal);
        }
    }

    #[tokio::test]
    async fn round5_recovers_large_v1_wal_and_migrates_raft_state() {
        let leader = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let log_id = serde_json::to_string(&RootRangeLogId::new(leader, 1)).unwrap();
        let membership =
            serde_json::to_string(&StoredMembershipOf::<RootRangeTypeConfig>::default()).unwrap();
        let bootstrap = CommitRecord::root_bootstrap(vec![0]);
        let initial = serde_json::to_string(&RootRangeEntry {
            log_id: RootRangeLogId::new(leader, 0),
            payload: EntryPayload::Normal(RootRangeCommand::single(bootstrap.clone())),
        })
        .unwrap();
        for (bytes, crc, single) in [
            (300 * 1024, 0x46b8_41a5u32, true),
            (300 * 1024, 0x46b8_41a5, false),
            (MAX_RAFT_RPC_FRAME_LEN, 0x00a8_d992, true),
        ] {
            let raw = r#"{"version":2,"tx_id":1,"range_id":1,"ts":1,"actor":"system","mutations":[{"CreateTable":{"table":"items","columns":[{"name":"id","data_type":"Int64","primary_key":true},{"name":"payload","data_type":"Text","primary_key":false,"default":{"Const":{"Text":"PAYLOAD"}}}]}}]}"#
                .replace("PAYLOAD", &"x".repeat(bytes));
            let command = if single {
                format!(r#"{{"record":{raw}}}"#)
            } else {
                format!(r#"{{"records":[{raw}]}}"#)
            };
            let dir = tempfile::tempdir().unwrap();
            let range = RootRange::new(dir.path());
            let path = dir.path().join("root-range").join(RAFT_STORE_FILE);
            let start = range.wal.append_with_len(&bootstrap).await.unwrap();
            let mut frame = b"ODW1\x01\0\0\0".to_vec();
            frame.extend_from_slice(&(raw.len() as u32).to_le_bytes());
            // Fixture CRC-32 over the version, reserved bytes, length and payload.
            frame.extend_from_slice(&crc.to_le_bytes());
            frame.extend_from_slice(raw.as_bytes());
            let end = start + frame.len() as u64;
            let mut wal_file = fs::OpenOptions::new()
                .append(true)
                .open(dir.path().join("root-range/commit.wal"))
                .await
                .unwrap();
            use tokio::io::AsyncWriteExt;
            wal_file.write_all(&frame).await.unwrap();
            wal_file.sync_all().await.unwrap();
            let state = format!(
                r#"{{"version":1,"applied_normal_count":2,"committed":{log_id},"last_applied":{log_id},"last_membership":{membership},"logs":{{"0":{initial},"1":{{"log_id":{log_id},"payload":{{"Normal":{command}}}}}}}}}"#
            );
            fs::write(&path, state).await.unwrap();

            for _ in 0..2 {
                let range = RootRange::new(dir.path());
                RootRangeRaftStore::open(range, dir.path()).await.unwrap();
                let migrated: serde_json::Value =
                    serde_json::from_slice(&fs::read(&path).await.unwrap()).unwrap();
                assert_eq!(migrated["version"], RAFT_STORE_VERSION);
                assert_eq!(migrated["applied_wal_len"], end);
            }
        }
    }

    #[tokio::test]
    async fn round10_reapplies_oversized_committed_legacy_suffix_after_restart() {
        // Design §3.4 S3: a legacy normal entry carries no `base_records`, so the
        // version that committed it framed one record per v1 WAL frame and never
        // capped the frame at 16 MiB. Crash window: committed by Raft, not applied.
        let temp = tempfile::tempdir().unwrap();
        let range = RootRange::new(temp.path());
        let wal_path = temp.path().join("root-range/commit.wal");
        let state_path = temp.path().join("root-range").join(RAFT_STORE_FILE);
        let bootstrap = CommitRecord::root_bootstrap(vec![0]);
        let bootstrap_len = range.wal.append_with_len(&bootstrap).await.unwrap();
        let oversized = CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::CreateTable {
                table: "big".to_owned(),
                columns: vec![
                    ColumnDefinition::primary_key("id", ColumnType::Int64),
                    ColumnDefinition {
                        default: Some(DefaultExpr::Const(Value::Text(
                            "x".repeat(MAX_WAL_FRAME_LEN + 1024 * 1024),
                        ))),
                        ..ColumnDefinition::new("payload", ColumnType::Text)
                    },
                ],
            }],
        );
        let record = serde_json::to_string(&oversized).unwrap();
        assert!(
            record.len() > MAX_WAL_FRAME_LEN,
            "fixture record must exceed the v2 group cap"
        );
        let leader = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let first = RootRangeLogId::new(leader, 0);
        let last = RootRangeLogId::new(leader, 1);
        let first_id = serde_json::to_string(&first).unwrap();
        let last_id = serde_json::to_string(&last).unwrap();
        let membership =
            serde_json::to_string(&StoredMembershipOf::<RootRangeTypeConfig>::default()).unwrap();
        let bootstrap = serde_json::to_string(&bootstrap).unwrap();
        let state = format!(
            r#"{{"version":2,"applied_normal_count":1,"committed":{last_id},"last_applied":{first_id},"last_membership":{membership},"applied_wal_len":{bootstrap_len},"rejections":{{}},"logs":{{"0":{{"log_id":{first_id},"payload":{{"Normal":{{"record":{bootstrap}}}}}}},"1":{{"log_id":{last_id},"payload":{{"Normal":{{"record":{record}}}}}}}}}}}"#
        );
        fs::write(&state_path, state).await.unwrap();

        let mut store = RootRangeRaftStore::open(range.clone(), temp.path())
            .await
            .expect("recover the applied prefix");
        // R3: after restart, OpenRaft replays the committed suffix through the
        // state machine instead of a second WAL apply on the old version.
        let entry = RootRangeEntry {
            log_id: last,
            payload: EntryPayload::Normal(RootRangeCommand::single(oversized)),
        };
        store
            .apply(futures::stream::iter([Ok((entry, None))]))
            .await
            .expect("replay a committed but unapplied oversized legacy entry");

        let applied: serde_json::Value =
            serde_json::from_slice(&fs::read(&state_path).await.unwrap()).unwrap();
        let applied_wal_len = applied["applied_wal_len"].as_u64().unwrap();
        assert_eq!(applied["applied_normal_count"], 2);
        assert_eq!(applied["last_applied"], serde_json::json!(last));
        assert!(
            applied_wal_len > MAX_WAL_FRAME_LEN as u64,
            "replayed legacy frames keep the v1 encoding, got {applied_wal_len} bytes"
        );
        assert_eq!(
            fs::metadata(&wal_path).await.unwrap().len(),
            applied_wal_len
        );
        // The oversized frame stays inside the verified prefix across a restart.
        RootRangeRaftStore::open(range.clone(), temp.path())
            .await
            .expect("strict verification accepts the replayed v1 frame");
        assert_eq!(range.replay().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn round_2_recovery_rejects_an_oversized_retained_entry_before_mutation() {
        let tmp = tempfile::tempdir().unwrap();
        let root = RootRange::new(tmp.path());
        let path = tmp.path().join("root-range").join(RAFT_STORE_FILE);
        let mut state = RootRangeRaftStoreState::new_empty(root.clone(), path.clone());
        state.persist().await.unwrap();
        let mut json: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).await.unwrap()).unwrap();
        json["logs"]["0"] = serde_json::to_value(RootRangeEntry {
            log_id: RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1), 0),
            payload: EntryPayload::Blank,
        })
        .unwrap();
        json["logs"]["0"]["padding"] =
            serde_json::Value::String("x".repeat(MAX_RAFT_RPC_FRAME_LEN));
        fs::write(&path, serde_json::to_vec(&json).unwrap())
            .await
            .unwrap();
        let before = fs::read(&path).await.unwrap();
        let error = RootRangeRaftStore::open(root, tmp.path())
            .await
            .expect_err("oversized entry");
        assert!(
            error.to_string().contains("exceeds decoding bound"),
            "{error}"
        );
        assert_eq!(fs::read(&path).await.unwrap(), before);
    }

    #[tokio::test]
    async fn recovery_requires_initial_entry_exact_applied_id_and_v2_rejections() {
        let temp = tempfile::tempdir().unwrap();
        let range = RootRange::new(temp.path());
        let first = RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1), 0);
        let last = RootRangeLogId::new(first.leader_id, 1);
        let wrong = RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(2, 1), 1);
        let path = temp.path().join("root-range").join(RAFT_STORE_FILE);
        let mut state = RootRangeRaftStoreState::new_empty(range.clone(), path.clone());
        state.last_applied = Some(last);
        state.logs.insert(
            1,
            RootRangeEntry {
                log_id: last,
                payload: EntryPayload::Blank,
            },
        );
        state.persist().await.unwrap();
        let missing_initial = RootRangeRaftStore::open(range.clone(), temp.path()).await;

        state.logs.insert(
            0,
            RootRangeEntry {
                log_id: first,
                payload: EntryPayload::Blank,
            },
        );
        state.last_applied = Some(wrong);
        state.persist().await.unwrap();
        let wrong_applied = RootRangeRaftStore::open(range.clone(), temp.path()).await;

        state.last_applied = Some(last);
        state.persist().await.unwrap();
        let mut json: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).await.unwrap()).unwrap();
        json.as_object_mut().unwrap().remove("rejections");
        write_json_file_atomic(&path, json).await.unwrap();
        let missing_rejections = RootRangeRaftStore::open(range, temp.path()).await;
        assert!(
            missing_initial.is_err(),
            "accepted incomplete retained history"
        );
        assert!(
            wrong_applied.is_err(),
            "accepted a different full applied ID"
        );
        assert!(
            missing_rejections.is_err(),
            "accepted v2 without its rejection map"
        );
    }

    #[tokio::test]
    async fn raft_store_open_rejects_state_ahead_of_wal() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            temp_dir.path(),
            RootRangeAuthority::Standalone,
            vec![0],
        );
        let log_id = RootRangeLogId::new(LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1), 1);
        let state_path = temp_dir.path().join("root-range").join(RAFT_STORE_FILE);
        let persisted = PersistedRootRangeRaftStoreState {
            version: RAFT_STORE_VERSION,
            logs: BTreeMap::from([
                (
                    0,
                    RootRangeEntry {
                        log_id: RootRangeLogId::new(log_id.leader_id, 0),
                        payload: EntryPayload::Blank,
                    },
                ),
                (
                    1,
                    RootRangeEntry {
                        log_id,
                        payload: EntryPayload::Normal(RootRangeCommand::single(
                            CommitRecord::root_bootstrap(vec![0]),
                        )),
                    },
                ),
            ]),
            vote: None,
            committed: Some(log_id),
            last_applied: Some(log_id),
            last_membership: StoredMembership::default(),
            current_snapshot: None,
            last_purged_log_id: None,
            applied_normal_count: 1,
            applied_wal_len: Some(0),
            rejections: Some(BTreeMap::new()),
            snapshot_base: None,
            pending_wal_rotation: None,
        };
        write_json_file_atomic(&state_path, persisted)
            .await
            .expect("write raft state");

        let error = RootRangeRaftStore::open(root_range, temp_dir.path())
            .await
            .expect_err("reject raft state ahead of WAL");

        assert!(
            error.to_string().contains("verify WAL prefix"),
            "unexpected error: {error}"
        );
    }

    // The RPC frames keep the 0.9 layouts: the follower answers with a legacy
    // `AppendEntriesResponse` and the leader converts it back with the log ids of the request it
    // sent. Pin that arrow, since 0.10 changed both ends of it.
    #[test]
    fn append_entries_frame_round_trip_keeps_the_0_9_response_meaning() {
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let prev = Some(RootRangeLogId::new(leader_id, 3));
        let last = Some(RootRangeLogId::new(leader_id, 5));

        let success: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::Success.into_append_result(prev, last);
        assert_eq!(Ok(last), success);

        let conflict: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::Conflict.into_append_result(prev, last);
        assert!(
            matches!(conflict, Err(openraft::raft::AppendError::Conflict { log_id, hint: None }) if Some(log_id) == prev),
            "unexpected append result: {conflict:?}"
        );
    }

    // A `RaftError` a peer reports cannot travel inside `RPCError::RemoteError` on 0.10, whose API
    // slot is `Infallible`; the network layer flattens it into a network error that keeps the peer
    // message. Pin that the message survives.
    #[test]
    fn remote_error_flattens_into_a_network_error_that_names_the_peer() {
        let network = TcpRaftNetwork {
            target: 3,
            node: BasicNode::new("127.0.0.1:9"),
        };
        let peer_error = RaftError::<RootRangeTypeConfig>::Fatal(openraft::error::Fatal::Panicked);

        let flat = network.remote_error("vote", peer_error);
        let message = flat.to_string();

        assert!(
            message.contains("peer 3 at 127.0.0.1:9"),
            "unexpected: {message}"
        );
        assert!(message.contains("failed vote"), "unexpected: {message}");
    }

    // A node upgraded from 0.9 must read the `raft-state.json` it already wrote. Pin the on-disk
    // key set and the nested vote / log-id / membership shapes, which 0.10 keeps byte-identical.
    #[test]
    fn persisted_state_keeps_the_version_2_document_shape() {
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(7, 2);
        let log_id = RootRangeLogId::new(leader_id, 4);
        let persisted = PersistedRootRangeRaftStoreState {
            version: RAFT_STORE_VERSION,
            logs: BTreeMap::from([(
                4,
                RootRangeEntry {
                    log_id,
                    payload: EntryPayload::Blank,
                },
            )]),
            vote: Some(RootRangeVote::new(7, 2)),
            committed: Some(log_id),
            last_applied: Some(log_id),
            last_membership: StoredMembership::default(),
            current_snapshot: None,
            last_purged_log_id: None,
            applied_normal_count: 0,
            applied_wal_len: Some(0),
            rejections: Some(BTreeMap::new()),
            snapshot_base: None,
            pending_wal_rotation: None,
        };

        let value = serde_json::to_value(&persisted).expect("encode raft state");
        let object = value.as_object().expect("raft state is a JSON object");

        let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            vec![
                "applied_normal_count",
                "applied_wal_len",
                "committed",
                "current_snapshot",
                "last_applied",
                "last_membership",
                "last_purged_log_id",
                "logs",
                "rejections",
                "version",
                "vote",
            ],
            keys,
            "raft-state.json document keys changed"
        );

        assert_eq!(2, value["version"], "RAFT_STORE_VERSION must stay 2");
        assert_eq!(0, value["applied_wal_len"]);
        assert!(value["rejections"].is_object());
        assert_eq!(7, value["vote"]["leader_id"]["term"]);
        assert_eq!(2, value["vote"]["leader_id"]["node_id"]);
        assert_eq!(4, value["logs"]["4"]["log_id"]["index"]);
        assert_eq!(7, value["logs"]["4"]["log_id"]["leader_id"]["term"]);
        assert_eq!("Blank", value["logs"]["4"]["payload"]);
        assert!(value["last_membership"]["log_id"].is_null());
        assert!(value["last_membership"]["membership"]["nodes"].is_object());

        let decoded: PersistedRootRangeRaftStoreState =
            serde_json::from_value(value).expect("decode raft state");
        assert_eq!(Some(log_id), decoded.committed);
        assert_eq!(RAFT_STORE_VERSION, decoded.version);
    }

    // HigherVote, PartialSuccess, follower-side From and serde coverage for the 0.9 frame.
    #[test]
    fn append_entries_frame_covers_higher_vote_and_partial_success() {
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let prev = Some(RootRangeLogId::new(leader_id, 3));
        let last = Some(RootRangeLogId::new(leader_id, 5));
        let partial = Some(RootRangeLogId::new(leader_id, 4));
        let higher = RootRangeVote::new(2, 1);

        let partial_res: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::PartialSuccess(partial).into_append_result(prev, last);
        assert_eq!(Ok(partial), partial_res);

        // Partial success with None acknowledges nothing (heartbeat prefix).
        let partial_none: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::PartialSuccess(None).into_append_result(prev, last);
        assert_eq!(Ok(None), partial_none);

        let higher_res: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::HigherVote(higher).into_append_result(prev, last);
        assert!(
            matches!(higher_res, Err(AppendError::HigherVote(v)) if v == higher),
            "unexpected: {higher_res:?}"
        );
    }

    #[test]
    fn append_entries_follower_side_from_append_result_preserves_meaning() {
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let log_id = RootRangeLogId::new(leader_id, 7);
        let vote = RootRangeVote::new(3, 2);

        let success: AppendEntriesResponse<RootRangeTypeConfig> =
            AppendEntriesResponse::from(Ok(Some(log_id)) as AppendResult<RootRangeTypeConfig>);
        assert_eq!(AppendEntriesResponse::Success, success);

        let ok_none: AppendEntriesResponse<RootRangeTypeConfig> =
            AppendEntriesResponse::from(Ok(None) as AppendResult<RootRangeTypeConfig>);
        assert_eq!(AppendEntriesResponse::Success, ok_none);

        let conflict: AppendEntriesResponse<RootRangeTypeConfig> =
            AppendEntriesResponse::from(Err(AppendError::Conflict { log_id, hint: None })
                as AppendResult<RootRangeTypeConfig>);
        assert_eq!(AppendEntriesResponse::Conflict, conflict);

        let higher: AppendEntriesResponse<RootRangeTypeConfig> = AppendEntriesResponse::from(Err(
            AppendError::HigherVote(vote),
        )
            as AppendResult<RootRangeTypeConfig>);
        assert_eq!(AppendEntriesResponse::HigherVote(vote), higher);
    }

    #[test]
    fn append_entries_response_serde_frame_round_trip() {
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let log_id = RootRangeLogId::new(leader_id, 9);
        let vote = RootRangeVote::new(5, 2);

        let cases = [
            AppendEntriesResponse::<RootRangeTypeConfig>::Success,
            AppendEntriesResponse::<RootRangeTypeConfig>::PartialSuccess(Some(log_id)),
            AppendEntriesResponse::<RootRangeTypeConfig>::PartialSuccess(None),
            AppendEntriesResponse::<RootRangeTypeConfig>::Conflict,
            AppendEntriesResponse::<RootRangeTypeConfig>::HigherVote(vote),
        ];
        for case in cases {
            let encoded = serde_json::to_string(&case).expect("encode response");
            let decoded: AppendEntriesResponse<RootRangeTypeConfig> =
                serde_json::from_str(&encoded).expect("decode response");
            assert_eq!(case, decoded, "serde round trip lost variant: {encoded}");
        }
    }

    #[test]
    fn append_entries_prev_none_conversion_edges() {
        // Heartbeat at the start of the log acknowledges nothing.
        let success: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::Success.into_append_result(None, None);
        assert_eq!(Ok(None), success);

        // Heartbeat after log 5 acknowledges log 5.
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let log5 = RootRangeLogId::new(leader_id, 5);
        let hb: AppendResult<RootRangeTypeConfig> =
            AppendEntriesResponse::Success.into_append_result(Some(log5), Some(log5));
        assert_eq!(Ok(Some(log5)), hb);

        // Follower-side conversions of heartbeat results.
        let from_ok: AppendEntriesResponse<RootRangeTypeConfig> =
            AppendEntriesResponse::from(Ok(None) as AppendResult<RootRangeTypeConfig>);
        assert_eq!(AppendEntriesResponse::Success, from_ok);
    }

    // The legacy `into_append_result` unwraps `prev_log_id` on Conflict; the leader must not
    // reach it with prev None. Exercise the call-site guard via a mock peer that replies Conflict.
    #[tokio::test]
    async fn conflict_with_none_prev_maps_to_network_error() {
        // Mock peer that always answers Conflict.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            // Drain the request frame.
            let _ = read_json_frame::<RootRangeRaftRpcRequest>(&mut stream).await;
            let resp = RootRangeRaftRpcResponse::AppendEntries(Ok(AppendEntriesResponse::Conflict));
            let _ = write_json_frame(&mut stream, &resp).await;
        });

        let network = TcpRaftNetwork {
            target: 99,
            node: BasicNode::new(addr.to_string()),
        };
        let mut client = network.clone();
        let rpc = AppendEntriesRequest {
            vote: RootRangeVote::new_committed(1, 1),
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        };
        let err = client
            .append_entries(rpc, RPCOption::new(std::time::Duration::from_secs(5)))
            .await
            .expect_err("expect network error, not panic");
        assert!(
            matches!(err, RPCError::Network(_)),
            "expected Network variant, got {err:?}"
        );
        assert!(
            err.to_string().contains("peer 99"),
            "network error should name the peer: {err}"
        );
        assert!(
            err.to_string().contains("empty prev_log_id"),
            "network error should explain the conflict: {err}"
        );
    }

    // Stronger remote-error assertions: Network variant and survival of the peer error text.
    #[test]
    fn remote_error_asserts_network_variant_and_peer_text() {
        let network = TcpRaftNetwork {
            target: 7,
            node: BasicNode::new("127.0.0.1:1234"),
        };
        let peer_error = RaftError::<RootRangeTypeConfig>::Fatal(openraft::error::Fatal::Panicked);
        let flat = network.remote_error("append_entries", peer_error);
        match &flat {
            RPCError::Network(inner) => {
                let msg = inner.to_string();
                assert!(msg.contains("peer 7 at 127.0.0.1:1234"), "{msg}");
                assert!(msg.contains("failed append_entries"), "{msg}");
                // The peer's own error text must survive the flattening.
                assert!(msg.contains("panicked") || msg.contains("Fatal"), "{msg}");
            }
            other => panic!("expected RPCError::Network, got {other:?}"),
        }
    }

    // Golden raft-state.json written by openraft 0.9 itself, not by hand: a temporary test built
    // this state with the 0.9 types on `origin/main` and `serde_json::to_string_pretty` wrote the
    // file, committed verbatim in `src/fixtures/`. A node upgraded to 0.10 must read it unchanged.
    #[test]
    fn persisted_state_decodes_0_9_golden_with_normal_and_membership() {
        let golden = include_str!("fixtures/raft-state-0.9.json");

        let decoded: PersistedRootRangeRaftStoreState =
            serde_json::from_str(golden).expect("decode 0.9 golden");
        assert_eq!(1, decoded.version);
        assert_eq!(2, decoded.logs.len());
        assert!(matches!(
            decoded.logs.get(&5).expect("log 5").payload,
            EntryPayload::Normal(_)
        ));
        assert!(matches!(
            decoded.logs.get(&6).expect("log 6").payload,
            EntryPayload::Membership(_)
        ));
        // Populated membership: configs and leader node_id survive.
        let lm = decoded.last_membership.membership();
        assert_eq!(1, lm.get_joint_config().len());
        assert!(lm.get_joint_config()[0].contains(&1));
        assert!(lm.get_joint_config()[0].contains(&2));
        assert!(lm.get_joint_config()[0].contains(&3));
        let lm_log = decoded.last_membership.log_id();
        assert!(lm_log.is_some());
        let id = (*lm_log).unwrap();
        assert_eq!(2, id.leader_id.term);
        assert_eq!(3, id.leader_id.node_id);
        assert_eq!(6, id.index);
        // Vote term also survives. 0.9 serialized it uncommitted, as dumped.
        let vote = decoded.vote.expect("vote");
        assert_eq!(2, vote.leader_id.term);
        assert_eq!(3, vote.leader_id.node_id);
        assert!(!vote.committed, "the 0.9 dump records an uncommitted vote");
    }

    // Golden v3 document (design §7.1): same log/membership shapes as the
    // 0.9 golden above, plus the durable selection pair. Both the plain
    // serde decode and the streaming `RetainedLog::load` path must read it.
    #[test]
    fn persisted_state_decodes_v3_golden_with_selection() {
        let golden = include_str!("raft/fixtures/raft-state-v3.json");
        let decoded: PersistedRootRangeRaftStoreState =
            serde_json::from_str(golden).expect("decode v3 golden");
        assert_eq!(RAFT_STORE_VERSION_V3, decoded.version);
        assert_eq!(1, decoded.applied_normal_count);
        assert_eq!(Some(900), decoded.applied_wal_len);
        let meta = decoded.current_snapshot.expect("v3 golden selection");
        assert_eq!(6, meta.last_log_id.expect("selection log id").index);
        assert_eq!(
            6,
            meta.last_membership
                .log_id()
                .expect("membership log id")
                .index
        );
        let base = decoded.snapshot_base.expect("v3 golden base");
        assert_eq!(6, base.generation_index);
        assert_eq!(1, base.applied_normal_count);
        assert_eq!(900, base.snapshot_wal_len);
        assert_eq!(Some(42), base.tail_tx_id);
        assert_eq!(Some(100), base.tail_ts);
        assert_eq!(None, base.last_split);
        assert_eq!(None, base.last_merge);
        assert_eq!(1, base.next_table_generation);
        assert_eq!(vec![1, 2, 3], base.bootstrap_replica_node_ids);
        assert!(decoded.pending_wal_rotation.is_none());
        assert!(decoded.last_purged_log_id.is_none());

        let file = std::fs::File::open(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/raft/fixtures/raft-state-v3.json"
        ))
        .expect("open v3 golden");
        let loaded = RetainedLog::load(file).expect("load v3 golden through retained log");
        assert_eq!(RAFT_STORE_VERSION_V3, loaded.version);
        assert_eq!(base, loaded.snapshot_base.expect("loaded selection base"));
        assert_eq!(6, loaded.logs.last_id().expect("golden last log id").index);
    }

    fn test_command_with_actor_len(len: usize, tx: u64) -> RootRangeCommand {
        let actor = "x".repeat(len);
        RootRangeCommand {
            records: vec![CommitRecord::new_for_range(
                RangeId(1),
                TransactionId(tx),
                LogicalTimestamp(tx),
                actor,
                vec![],
            )],
            base_records: None,
        }
    }

    fn test_entry_with_actor(log_id: RootRangeLogId, len: usize, tx: u64) -> RootRangeEntry {
        RootRangeEntry {
            log_id,
            payload: EntryPayload::Normal(test_command_with_actor_len(len, tx)),
        }
    }

    // P1: an oversized multi-entry batch is truncated to the longest fitting prefix, so the
    // follower still progresses; a single oversized entry is unreplicable.
    #[tokio::test]
    async fn oversized_batch_truncates_to_fitting_prefix() {
        // Many medium entries that together exceed the frame but individually fit.
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let prev = Some(RootRangeLogId::new(leader_id, 0));
        let vote = RootRangeVote::new_committed(1, 1);
        let n = 300;
        let per_len = 60_000u64;
        let mut entries = Vec::with_capacity(n);
        for i in 1..=n as u64 {
            entries.push(test_entry_with_actor(
                RootRangeLogId::new(leader_id, i),
                per_len as usize,
                i,
            ));
        }
        let full_rpc = AppendEntriesRequest {
            vote,
            prev_log_id: prev,
            entries: entries.clone(),
            leader_commit: prev,
        };
        let full_req = RootRangeRaftRpcRequest::AppendEntries(Box::new(full_rpc.clone()));
        let full_len = encoded_json_len(&full_req).expect("encode");
        assert!(
            full_len > MAX_RAFT_RPC_FRAME_LEN,
            "full batch should exceed frame: {full_len}"
        );
        // Single entry fits.
        let single = RootRangeRaftRpcRequest::AppendEntries(Box::new(AppendEntriesRequest {
            vote,
            prev_log_id: full_rpc.prev_log_id,
            entries: vec![entries[0].clone()],
            leader_commit: full_rpc.leader_commit,
        }));
        let single_len = encoded_json_len(&single).expect("encode");
        assert!(
            single_len <= MAX_RAFT_RPC_FRAME_LEN,
            "single should fit: {single_len}"
        );

        // Mock peer that captures the request the leader actually sends and replies Success.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<Vec<RootRangeEntry>>();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let req: RootRangeRaftRpcRequest =
                read_json_frame(&mut stream).await.expect("read req");
            let sent_entries = match req {
                RootRangeRaftRpcRequest::AppendEntries(boxed) => boxed.entries,
                _ => panic!("wrong rpc"),
            };
            let _ = tx.send(sent_entries);
            let resp = RootRangeRaftRpcResponse::AppendEntries(Ok(AppendEntriesResponse::Success));
            let _ = write_json_frame(&mut stream, &resp).await;
        });

        let network = TcpRaftNetwork {
            target: 5,
            node: BasicNode::new(addr.to_string()),
        };
        let mut client = network.clone();
        let result = client
            .append_entries(full_rpc, RPCOption::new(std::time::Duration::from_secs(5)))
            .await
            .expect("truncated prefix should be acked, not Unreachable");
        let sent = rx.await.expect("sent entries");
        assert!(
            sent.len() < n,
            "should have truncated: sent {} of {n}",
            sent.len()
        );
        assert!(!sent.is_empty(), "at least one entry should fit");
        // The prefix must be contiguous from the head of the batch, in order: a sender that
        // dropped, reordered or skipped entries would advance the follower past a hole.
        let sent_log_ids: Vec<RootRangeLogId> = sent.iter().map(|entry| entry.log_id).collect();
        let expected_log_ids: Vec<RootRangeLogId> = entries[..sent.len()]
            .iter()
            .map(|entry| entry.log_id)
            .collect();
        assert_eq!(
            sent_log_ids, expected_log_ids,
            "sent entries are not the leading prefix of the batch"
        );
        for (sent_entry, batch_entry) in sent.iter().zip(entries.iter()) {
            assert!(
                format!("{:?}", sent_entry.payload) == format!("{:?}", batch_entry.payload),
                "entry {} carries another payload than the batch entry",
                sent_entry.log_id.index
            );
        }
        // The ack must be the truncated prefix last, not the full last.
        let prefix_last = sent.last().expect("prefix last").log_id;
        assert_eq!(Ok(Some(prefix_last)), result);

        // Truncated frame must fit.
        let truncated_len = |count: usize| {
            let req = RootRangeRaftRpcRequest::AppendEntries(Box::new(AppendEntriesRequest {
                vote,
                prev_log_id: prev,
                entries: entries[..count].to_vec(),
                leader_commit: prev,
            }));
            encoded_json_len(&req).expect("encode prefix")
        };
        let trunc_len = truncated_len(sent.len());
        assert!(
            trunc_len <= MAX_RAFT_RPC_FRAME_LEN,
            "truncated should fit: {trunc_len}"
        );
        // Maximality: one more entry would have fit, so a sender that stopped at any shorter
        // prefix would be under-filling the frame and costing round trips.
        let next_len = truncated_len(sent.len() + 1);
        assert!(
            next_len > MAX_RAFT_RPC_FRAME_LEN,
            "prefix {} of {n} is not maximal: the next entry would still fit ({next_len} <= {MAX_RAFT_RPC_FRAME_LEN})",
            sent.len()
        );
    }

    #[tokio::test]
    async fn single_oversized_entry_is_unreachable() {
        // One entry whose alone encoding exceeds the frame: no prefix fits.
        let leader_id = LeaderIdOf::<RootRangeTypeConfig>::new_committed(1, 1);
        let vote = RootRangeVote::new_committed(1, 1);
        let big_len = 17 * 1024 * 1024usize;
        let entry = test_entry_with_actor(RootRangeLogId::new(leader_id, 1), big_len, 1);
        let rpc = AppendEntriesRequest {
            vote,
            prev_log_id: None,
            entries: vec![entry.clone()],
            leader_commit: None,
        };
        let req = RootRangeRaftRpcRequest::AppendEntries(Box::new(rpc.clone()));
        let len = encoded_json_len(&req).expect("encode");
        assert!(
            len > MAX_RAFT_RPC_FRAME_LEN,
            "single big should exceed: {len}"
        );

        let network = TcpRaftNetwork {
            target: 7,
            node: BasicNode::new("127.0.0.1:9"),
        };
        let mut client = network.clone();
        let err = client
            .append_entries(rpc, RPCOption::new(std::time::Duration::from_secs(5)))
            .await
            .expect_err("single oversized should be Unreachable");
        assert!(
            matches!(err, RPCError::Unreachable(_)),
            "expected Unreachable, got {err:?}"
        );
        assert!(
            err.to_string().contains("too large"),
            "error should mention too large: {err}"
        );
    }

    #[tokio::test]
    async fn full_snapshot_returns_unreachable_not_storage_error() {
        let network = TcpRaftNetwork {
            target: 4,
            node: BasicNode::new("127.0.0.1:9"),
        };
        let mut client = network.clone();
        let vote = RootRangeVote::new_committed(1, 1);
        let dummy = openraft::storage::Snapshot {
            meta: openraft::storage::SnapshotMeta {
                last_log_id: None,
                last_membership: StoredMembership::default(),
            },
            snapshot: fs::File::open("/dev/null")
                .await
                .expect("open dummy snapshot"),
        };
        let err = client
            .full_snapshot(
                vote,
                dummy,
                futures::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .expect_err("full_snapshot should refuse");
        match &err {
            StreamingError::Unreachable(inner) => {
                assert!(inner.to_string().contains("snapshots are disabled"));
            }
            other => panic!("expected Unreachable, got {other:?}"),
        }
    }

    // The follower answers the 0.9 chunked snapshot RPC through its real peer-RPC listener
    // (`serve_peer_rpc` -> `handle_peer_rpc`), not through a re-implemented handler: the test
    // connects to the port the harness bound and reads the frame it wrote back.
    // The listener is bound here so the port is known before the serve loop starts, then handed
    // to the production serve path unchanged (no close/re-bind window).
    async fn serve_follower_on_free_port(follower: Arc<RootRangeRaftHarness>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind follower");
        let addr = listener.local_addr().expect("follower addr");
        tokio::spawn(async move {
            let _ = follower.serve_peer_rpc_with_listener(listener).await;
        });
        addr
    }

    async fn send_snapshot_rpc(addr: SocketAddr, vote: RootRangeVote) -> RootRangeRaftRpcResponse {
        let meta = openraft_legacy::network_v1::SnapshotMeta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
            snapshot_id: format!("test-{vote}"),
        };
        send_snapshot_request(addr, vote, meta).await
    }

    async fn send_snapshot_request(
        addr: SocketAddr,
        vote: RootRangeVote,
        meta: openraft_legacy::network_v1::SnapshotMeta<RootRangeTypeConfig>,
    ) -> RootRangeRaftRpcResponse {
        let req = RootRangeRaftRpcRequest::InstallSnapshot(Box::new(InstallSnapshotRequest {
            vote,
            meta,
            offset: 0,
            data: b"chunk".to_vec(),
            done: true,
        }));

        let mut stream = TcpStream::connect(addr).await.expect("connect");
        write_json_frame(&mut stream, &req).await.expect("write");
        read_json_frame(&mut stream).await.expect("read resp")
    }

    #[test]
    fn install_snapshot_surfaces_vote_and_backs_off() {
        // The follower's handler answers the chunk and then drops the connection without waiting
        // for the sender, so this case runs on its own runtime: a handler that a regression leaves
        // talking to an absent peer must not hold the whole suite's runtime open. The runtime is
        // torn down here with a bound either way, and the body is driven to completion under its
        // own deadline so a hung handler fails this case instead of stalling it.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build a runtime for the snapshot case");
        runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                let temp_dir = tempfile::tempdir().expect("create temp dir");
                let follower = RootRangeRaftHarness::new_single_node(2, temp_dir.path())
                    .await
                    .expect("create follower");
                let follower = Arc::new(follower);
                follower.raft.runtime_config().elect(false);
                follower.initialize_single_node().await.expect("init");
                let retained_before = follower.store.state.0.lock().await.logs.read(0).unwrap();
                assert!(retained_before.is_some(), "initial membership is retained");
                let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;

                // A higher-term leader's chunked snapshot RPC reaches the real handler: the follower
                // adopts that vote and refuses the chunk with a Fatal the sender backs off on.
                let leader_vote = RootRangeVote::new_committed(9, 1);
                let seen = send_snapshot_rpc(addr, leader_vote).await;

                // The sender reads a refusal that carries the follower's own words, which is what a
                // 0.9 sender maps to a backoff on the target rather than to a storage failure of
                // its own. A handler that drops the snapshot result and invents its own error
                // answers something else, and the text below is what notices.
                let refusal = match seen {
                    RootRangeRaftRpcResponse::InstallSnapshot(Err(refusal)) => refusal,
                    other => panic!("expected the follower's refusal, got {other:?}"),
                };
                assert!(
                    matches!(refusal, RaftError::Fatal(_)),
                    "the chunk is refused with a Fatal the sender backs off on: {refusal:?}"
                );
                assert!(
                    refusal.to_string().contains("snapshots are disabled"),
                    "the refusal is the follower's own snapshot refusal: {refusal:?}"
                );

                // The follower's vote advanced to the leader vote.
                let metrics = follower.raft.metrics().borrow_watched().clone();
                assert_eq!(
                    leader_vote, metrics.vote,
                    "follower should have adopted the leader vote, got {}",
                    metrics.vote
                );
                assert_eq!(
                    retained_before,
                    follower.store.state.0.lock().await.logs.read(0).unwrap()
                );

                follower.shutdown().await.expect("shutdown");
            })
            .await
            .expect("the snapshot case must finish within its deadline");
        });

        runtime.shutdown_timeout(std::time::Duration::from_secs(5));
    }

    #[tokio::test]
    async fn install_snapshot_replies_with_the_higher_vote_to_a_stale_leader() {
        // Same real handler, opposite branch: a deposed lower-term leader must learn the
        // follower's higher vote in the reply, so it cannot read the refusal as a mere
        // unreachable peer and keep leading on a stale term.
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let follower = RootRangeRaftHarness::new_single_node(2, temp_dir.path())
            .await
            .expect("create follower");
        let follower = Arc::new(follower);
        follower.raft.runtime_config().elect(false);
        follower.initialize_single_node().await.expect("init");
        let addr = serve_follower_on_free_port(Arc::clone(&follower)).await;

        // A higher-term snapshot leader first moves the follower's vote up.
        let current_vote = RootRangeVote::new_committed(9, 1);
        let _ = send_snapshot_rpc(addr, current_vote).await;

        // Then a stale leader in a lower term tries the same RPC.
        let stale_vote = RootRangeVote::new_committed(4, 3);
        let response = send_snapshot_rpc(addr, stale_vote).await;

        match response {
            RootRangeRaftRpcResponse::InstallSnapshot(Ok(response)) => {
                assert_eq!(
                    current_vote, response.vote,
                    "stale leader must receive the follower's higher vote"
                );
            }
            other => panic!("expected an Ok reply carrying the higher vote, got {other:?}"),
        }

        // The stale vote did not move the follower backwards.
        let metrics = follower.raft.metrics().borrow_watched().clone();
        assert_eq!(
            current_vote, metrics.vote,
            "follower should keep its higher vote, got {}",
            metrics.vote
        );

        follower.shutdown().await.expect("shutdown");
    }

    fn snapshot_create_record(tx: u64, ts: u64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx),
            LogicalTimestamp(ts),
            vec![Mutation::CreateTable {
                table: "snapshot_events".to_string(),
                columns: vec![ColumnDefinition::primary_key("id", ColumnType::Int64)],
            }],
        )
    }

    fn snapshot_insert_record(tx: u64, ts: u64, id: i64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx),
            LogicalTimestamp(ts),
            vec![Mutation::InsertRow {
                table: "snapshot_events".to_string(),
                key: id.to_string(),
                values: vec![opendb_storage::commit_stream::ColumnValue {
                    column: "id".to_string(),
                    value: Value::Int64(id),
                }],
            }],
        )
    }

    async fn start_single_node_snapshot_harness(dir: &Path) -> RootRangeRaftHarness {
        let harness = RootRangeRaftHarness::new_single_node(0, dir)
            .await
            .expect("start single-node snapshot harness");
        harness
            .initialize_single_node()
            .await
            .expect("initialize single-node snapshot harness");
        harness
            .wait_for_leader(0, std::time::Duration::from_secs(10))
            .await
            .expect("single node elects itself");
        harness
    }

    async fn submit_snapshot_record(harness: &RootRangeRaftHarness, record: CommitRecord) {
        let response = harness
            .submit(RootRangeCommand {
                records: vec![record],
                base_records: None,
            })
            .await
            .expect("submit snapshot test record");
        assert_eq!(response, RootRangeResponse::Applied);
    }

    async fn wait_for_snapshot_generation(
        harness: &RootRangeRaftHarness,
        expected: RootRangeLogId,
    ) -> (RootRangeSnapshotMeta, PathBuf) {
        let deadline = Instant::now() + std::time::Duration::from_secs(15);
        loop {
            {
                let state = harness.store.state.0.lock().await;
                if let Some(generation) = state
                    .current_snapshot_index
                    .and_then(|index| state.snapshot_generations.get(&index))
                    && generation.meta.last_log_id == Some(expected)
                {
                    return (generation.meta.clone(), generation.path.clone());
                }
            }
            assert!(
                Instant::now() < deadline,
                "snapshot generation for {expected} was not registered"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    async fn wait_for_snapshot_build_failures(harness: &RootRangeRaftHarness, at_least: u64) {
        let deadline = Instant::now() + std::time::Duration::from_secs(15);
        loop {
            if harness.store.state.0.lock().await.snapshot_build_failures >= at_least {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "snapshot build failure was not recorded"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    fn decode_snapshot_generation(path: &Path) -> snapshot::DecodedSnapshot {
        snapshot::decode(std::fs::File::open(path).expect("open snapshot generation"))
            .expect("decode snapshot generation")
    }

    fn assert_snapshot_replay_eq(actual: &SemanticReplay, expected: &SemanticReplay) {
        assert_eq!(actual.projection(), expected.projection());
        assert_eq!(
            actual.range_catalog_arc().as_ref(),
            expected.range_catalog_arc().as_ref()
        );
        assert_eq!(
            actual.archive_manifest_arc().as_ref(),
            expected.archive_manifest_arc().as_ref()
        );
        assert_eq!(actual.count, expected.count);
        assert_eq!(actual.tail(), expected.tail());
    }

    fn persisted_snapshot_selection(
        dir: &Path,
    ) -> (Option<RootRangeSnapshotMeta>, Option<RootRangeLogId>) {
        let file = std::fs::File::open(dir.join("root-range").join(RAFT_STORE_FILE))
            .expect("open persisted raft state");
        let persisted = RetainedLog::load(file).expect("decode persisted raft state");
        (persisted.current_snapshot, persisted.last_purged_log_id)
    }

    fn persisted_store_version(dir: &Path) -> u16 {
        let file = std::fs::File::open(dir.join("root-range").join(RAFT_STORE_FILE))
            .expect("open persisted raft state");
        RetainedLog::load(file)
            .expect("decode persisted raft state")
            .version
    }

    fn persisted_snapshot_base(dir: &Path) -> Option<SnapshotBase> {
        let file = std::fs::File::open(dir.join("root-range").join(RAFT_STORE_FILE))
            .expect("open persisted raft state");
        RetainedLog::load(file)
            .expect("decode persisted raft state")
            .snapshot_base
    }

    /// Build and durably select a snapshot on a fresh single-node store,
    /// shut the harness down, and return the on-disk paths plus the
    /// covered log ID: `(state_path, wal_path, generation_path, applied)`.
    async fn selected_snapshot_store(dir: &Path) -> (PathBuf, PathBuf, PathBuf, RootRangeLogId) {
        let harness = start_single_node_snapshot_harness(dir).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied before snapshot");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (_, generation_path) = wait_for_snapshot_generation(&harness, applied).await;
        harness.shutdown().await.expect("shutdown selected store");
        let root = dir.join("root-range");
        (
            root.join(RAFT_STORE_FILE),
            root.join("commit.wal"),
            generation_path,
            applied,
        )
    }

    /// Append bytes past the verified WAL boundary `W`, the residue a
    /// failed startup must never truncate away (round7 style).
    async fn append_unpublished_suffix(wal_path: &Path) {
        let mut wal = fs::read(wal_path).await.expect("read wal");
        wal.extend_from_slice(b"unpublished suffix");
        fs::write(wal_path, &wal).await.expect("append suffix");
    }

    #[tokio::test]
    async fn single_node_snapshot_build_decodes_to_the_applied_state() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;

        let pinned = harness
            .applied_semantic_snapshot()
            .await
            .expect("pin applied state before snapshot");
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before snapshot");

        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (meta, path) = wait_for_snapshot_generation(&harness, applied).await;

        assert_eq!(meta.last_log_id, Some(applied));
        assert!(path.exists(), "generation file exists: {}", path.display());
        assert!(
            !temp_state_path(&path).exists(),
            "staging file was renamed into the generation"
        );
        let decoded = decode_snapshot_generation(&path);
        assert_eq!(decoded.header.last_log_id, applied);
        assert_eq!(
            decoded.header.applied_normal_count,
            pinned.replay().count as u64
        );
        assert_snapshot_replay_eq(&decoded.replay, pinned.replay());

        // `get_current_snapshot` lends the same generation at offset 0.
        let mut fetched = harness
            .raft
            .get_snapshot()
            .await
            .expect("get current snapshot")
            .expect("in-process generation is current");
        assert_eq!(fetched.meta, meta);
        let mut bytes = Vec::new();
        fetched
            .snapshot
            .read_to_end(&mut bytes)
            .await
            .expect("read lent snapshot generation");
        assert_eq!(bytes, std::fs::read(&path).expect("read generation file"));

        // B5 made the selection durable: the persisted record names this
        // generation and the document is v3; the purge marker stays null
        // (still no purge in lot 09c).
        let (persisted_snapshot, purged) = persisted_snapshot_selection(dir.path());
        assert_eq!(persisted_snapshot, Some(meta));
        assert_eq!(purged, None);
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION_V3);

        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn apply_continues_during_snapshot_build_and_snapshot_pins_prefix() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;

        let pinned_before = harness
            .applied_semantic_snapshot()
            .await
            .expect("pin applied state before concurrent submit");
        let applied_before = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before concurrent submit");

        // Park the builder on the build gate: the pin is already taken,
        // the encode has not started, and apply must keep flowing.
        let build_guard = harness.pause_snapshot_build().await;
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        harness
            .wait_snapshot_build_parked(std::time::Duration::from_secs(10))
            .await
            .expect("builder parks on the build gate");

        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            harness.submit(RootRangeCommand {
                records: vec![snapshot_insert_record(16, 20, 2)],
                base_records: None,
            }),
        )
        .await
        .expect("apply completes while the build is parked")
        .expect("submit during build");
        assert_eq!(response, RootRangeResponse::Applied);
        let applied_during = harness
            .published_prefix()
            .last_applied
            .expect("applied log id during build");
        assert!(
            applied_during.index > applied_before.index,
            "apply advanced past the pinned prefix during the build"
        );

        drop(build_guard);
        let (_, path) = wait_for_snapshot_generation(&harness, applied_before).await;
        let decoded = decode_snapshot_generation(&path);
        assert_eq!(
            decoded.header.last_log_id, applied_before,
            "snapshot describes the pinned prefix, not the concurrent apply"
        );
        assert_eq!(decoded.header.row_count, 1);
        assert_snapshot_replay_eq(&decoded.replay, pinned_before.replay());

        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn restart_with_selected_snapshot_recovers_pre_restart_state() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let bootstrap = CommitRecord::root_bootstrap(vec![0]);
        let create = snapshot_create_record(14, 18);
        let insert = snapshot_insert_record(15, 19, 1);
        let expected_replay = vec![bootstrap.clone(), create.clone(), insert.clone()];

        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, bootstrap).await;
        submit_snapshot_record(&harness, create).await;
        submit_snapshot_record(&harness, insert).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before snapshot");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (meta, path) = wait_for_snapshot_generation(&harness, applied).await;
        assert!(path.exists(), "generation file exists before restart");
        harness.shutdown().await.expect("shutdown before restart");

        // Interrupted-build residue and a stale unselected generation next
        // to the selected one; R3' reclaims both after validation.
        let staging = temp_state_path(&path);
        std::fs::write(&staging, b"orphan").expect("plant staging orphan");
        let stale = snapshot_generation_path(&dir.path().join("root-range"), applied.index + 100);
        std::fs::write(&stale, b"stale").expect("plant unselected generation");

        let reopened = start_single_node_snapshot_harness(dir.path()).await;
        assert!(!staging.exists(), "staging orphan reclaimed on open");
        assert!(!stale.exists(), "unselected generation reclaimed on open");
        assert!(path.exists(), "selected generation survives restart");
        {
            let state = reopened.store.state.0.lock().await;
            assert_eq!(state.current_snapshot_index, Some(applied.index));
            assert_eq!(state.current_snapshot, Some(meta.clone()));
        }
        let (persisted_snapshot, purged) = persisted_snapshot_selection(dir.path());
        assert_eq!(persisted_snapshot, Some(meta.clone()));
        assert_eq!(purged, None);

        // The restored registry lends the selected generation unchanged.
        let fetched = reopened
            .raft
            .get_snapshot()
            .await
            .expect("get current snapshot after restart")
            .expect("registry restored from selection");
        assert_eq!(fetched.meta, meta);

        // R1'/R2' recovery (selected snapshot, still-full WAL) equals the
        // pre-restart state.
        assert_eq!(
            RootRange::new(dir.path())
                .replay()
                .await
                .expect("replay after restart"),
            expected_replay
        );
        submit_snapshot_record(&reopened, snapshot_insert_record(16, 20, 2)).await;

        reopened.shutdown().await.expect("shutdown after restart");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn build_failure_unwritable_directory_leaves_apply_green() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        let applied_before = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before failing build");

        let snapshot_dir = dir.path().join("root-range");
        let original = std::fs::metadata(&snapshot_dir)
            .expect("snapshot dir metadata")
            .permissions();
        std::fs::set_permissions(&snapshot_dir, std::fs::Permissions::from_mode(0o555))
            .expect("make snapshot dir unwritable");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build into unwritable dir");
        wait_for_snapshot_build_failures(&harness, 1).await;
        std::fs::set_permissions(&snapshot_dir, original).expect("restore snapshot dir");

        // F-1: the build that cannot start is deferred by
        // `try_create_snapshot_builder(false)` (openraft would turn a
        // builder io error into a core Fatal): it registered nothing,
        // left no staging behind, and apply stays green.
        {
            let state = harness.store.state.0.lock().await;
            assert!(state.current_snapshot_index.is_none());
            assert!(state.snapshot_generations.is_empty());
        }
        assert!(!snapshot_generation_path(&snapshot_dir, applied_before.index).exists());
        assert!(
            !temp_state_path(&snapshot_generation_path(
                &snapshot_dir,
                applied_before.index
            ))
            .exists()
        );
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;

        // The next trigger retries from the then-current applied state.
        let applied_after = harness
            .published_prefix()
            .last_applied
            .expect("applied log id after retry submit");
        harness
            .trigger_snapshot()
            .await
            .expect("retry snapshot build");
        let (_, path) = wait_for_snapshot_generation(&harness, applied_after).await;
        let decoded = decode_snapshot_generation(&path);
        assert_eq!(decoded.header.last_log_id, applied_after);
        assert_eq!(decoded.header.row_count, 1);

        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn crash_between_b4_and_b5_recovers_old_state_and_reclaims_orphan() {
        // Generation durable (B4) but selection never persisted (crash
        // before B5): startup keeps the pre-snapshot v2 state, recovers
        // from the full WAL, and reclaims the unselected generation (R3').
        let dir = tempfile::tempdir().expect("create temp dir");
        let bootstrap = CommitRecord::root_bootstrap(vec![0]);
        let create = snapshot_create_record(14, 18);
        let insert = snapshot_insert_record(15, 19, 1);
        let expected_replay = vec![bootstrap.clone(), create.clone(), insert.clone()];

        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, bootstrap).await;
        submit_snapshot_record(&harness, create).await;
        submit_snapshot_record(&harness, insert).await;
        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied log id before snapshot");
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        let (_, path) = wait_for_snapshot_generation(&harness, applied).await;
        harness.shutdown().await.expect("shutdown before rewind");

        // Rewind the document to its pre-B5 shape: v2, no selection.
        let state_path = dir.path().join("root-range").join(RAFT_STORE_FILE);
        let mut document: serde_json::Value =
            serde_json::from_slice(&fs::read(&state_path).await.expect("read state"))
                .expect("parse state");
        document["version"] = serde_json::json!(RAFT_STORE_VERSION);
        document["current_snapshot"] = serde_json::Value::Null;
        document
            .as_object_mut()
            .expect("state object")
            .remove("snapshot_base");
        fs::write(
            &state_path,
            serde_json::to_vec(&document).expect("encode rewound state"),
        )
        .await
        .expect("write rewound state");

        let store = RootRangeRaftStore::open(RootRange::new(dir.path()), dir.path())
            .await
            .expect("recover pre-selection state");
        assert!(
            !path.exists(),
            "unselected generation reclaimed after validation"
        );
        {
            let state = store.state.0.lock().await;
            assert!(state.current_snapshot.is_none());
            assert!(state.snapshot_base.is_none());
            assert_eq!(state.current_snapshot_index, None);
        }
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION);
        assert_eq!(
            RootRange::new(dir.path())
                .replay()
                .await
                .expect("replay after B4/B5 crash"),
            expected_replay
        );
    }

    #[tokio::test]
    async fn lazy_v3_store_stays_v2_until_first_selection() {
        // Design §9.2: documents stay v2 until the first snapshot
        // selection, so a binary rollback during phase 1 still works.
        let dir = tempfile::tempdir().expect("create temp dir");
        let harness = start_single_node_snapshot_harness(dir.path()).await;
        submit_snapshot_record(&harness, CommitRecord::root_bootstrap(vec![0])).await;
        submit_snapshot_record(&harness, snapshot_create_record(14, 18)).await;
        submit_snapshot_record(&harness, snapshot_insert_record(15, 19, 1)).await;

        // Normal persists (append, apply) never flip the document.
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION);
        assert_eq!(persisted_snapshot_base(dir.path()), None);
        let document: serde_json::Value = serde_json::from_slice(
            &fs::read(dir.path().join("root-range").join(RAFT_STORE_FILE))
                .await
                .expect("read state"),
        )
        .expect("parse state");
        assert!(document["current_snapshot"].is_null());
        assert!(
            document
                .as_object()
                .expect("state object")
                .get("snapshot_base")
                .is_none()
        );

        let applied = harness
            .published_prefix()
            .last_applied
            .expect("applied before snapshot");
        let wal_len = harness.published_prefix().wal_len;
        harness
            .trigger_snapshot()
            .await
            .expect("trigger snapshot build");
        wait_for_snapshot_generation(&harness, applied).await;

        // B5 is the first v3 write.
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION_V3);
        let base = persisted_snapshot_base(dir.path()).expect("selection base after B5");
        assert_eq!(base.generation_index, applied.index);
        assert_eq!(base.applied_normal_count, 3);
        assert_eq!(base.snapshot_wal_len, wal_len);
        assert_eq!(base.tail_tx_id, Some(15));
        assert_eq!(base.tail_ts, Some(19));

        // Later normal persists keep writing v3.
        submit_snapshot_record(&harness, snapshot_insert_record(16, 20, 2)).await;
        assert_eq!(persisted_store_version(dir.path()), RAFT_STORE_VERSION_V3);

        harness.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn v3_missing_snapshot_base_fails_before_mutation() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let (state_path, wal_path, generation_path, _applied) =
            selected_snapshot_store(dir.path()).await;
        let mut document: serde_json::Value =
            serde_json::from_slice(&fs::read(&state_path).await.expect("read state"))
                .expect("parse state");
        document
            .as_object_mut()
            .expect("state object")
            .remove("snapshot_base");
        fs::write(
            &state_path,
            serde_json::to_vec(&document).expect("encode state"),
        )
        .await
        .expect("write state");
        append_unpublished_suffix(&wal_path).await;
        let wal_before = fs::read(&wal_path).await.expect("read wal");
        let state_before = fs::read(&state_path).await.expect("read state");

        let error = RootRangeRaftStore::open(RootRange::new(dir.path()), dir.path())
            .await
            .expect_err("v3 with current_snapshot but no snapshot_base must fail");
        assert!(error.to_string().contains("snapshot_base"), "{error}");
        assert_eq!(fs::read(&wal_path).await.expect("read wal"), wal_before);
        assert_eq!(
            fs::read(&state_path).await.expect("read state"),
            state_before
        );
        assert!(
            generation_path.exists(),
            "no reclamation after failed validation"
        );
    }

    #[tokio::test]
    async fn snapshot_header_selection_mismatch_fails_before_mutation() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let (state_path, wal_path, generation_path, _applied) =
            selected_snapshot_store(dir.path()).await;
        let mut document: serde_json::Value =
            serde_json::from_slice(&fs::read(&state_path).await.expect("read state"))
                .expect("parse state");
        document["snapshot_base"]["applied_normal_count"] = serde_json::json!(99);
        fs::write(
            &state_path,
            serde_json::to_vec(&document).expect("encode state"),
        )
        .await
        .expect("write state");
        append_unpublished_suffix(&wal_path).await;
        let wal_before = fs::read(&wal_path).await.expect("read wal");
        let state_before = fs::read(&state_path).await.expect("read state");

        let error = RootRangeRaftStore::open(RootRange::new(dir.path()), dir.path())
            .await
            .expect_err("header/selection mismatch must fail");
        assert!(
            error.to_string().contains("applied_normal_count"),
            "{error}"
        );
        assert_eq!(fs::read(&wal_path).await.expect("read wal"), wal_before);
        assert_eq!(
            fs::read(&state_path).await.expect("read state"),
            state_before
        );
        assert!(
            generation_path.exists(),
            "no reclamation after failed validation"
        );
    }

    #[tokio::test]
    async fn selected_snapshot_generation_missing_fails_before_mutation() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let (state_path, wal_path, generation_path, _applied) =
            selected_snapshot_store(dir.path()).await;
        fs::remove_file(&generation_path)
            .await
            .expect("remove selected generation");
        append_unpublished_suffix(&wal_path).await;
        let wal_before = fs::read(&wal_path).await.expect("read wal");
        let state_before = fs::read(&state_path).await.expect("read state");

        let error = RootRangeRaftStore::open(RootRange::new(dir.path()), dir.path())
            .await
            .expect_err("missing selected generation must fail");
        assert!(
            error
                .to_string()
                .contains("open selected snapshot generation"),
            "{error}"
        );
        assert_eq!(fs::read(&wal_path).await.expect("read wal"), wal_before);
        assert_eq!(
            fs::read(&state_path).await.expect("read state"),
            state_before
        );
    }
}
