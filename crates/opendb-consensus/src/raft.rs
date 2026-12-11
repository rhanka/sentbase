use crate::not_leader_retry::{ForwardAdmission, LeadershipFence};
use crate::root_range::{OpenDbRaftNodeId, RootRange, RootRangeCommand};
use futures::{Stream, StreamExt};
use opendb_common::{OpenDbError, OpenDbResult};
use opendb_storage::commit_stream::CommitRecord;
use openraft::async_runtime::WatchReceiver;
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
    EntryResponder, IOFlushed, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine, Snapshot, SnapshotMeta,
};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{BasicNode, Config, EntryPayload, LogState, Raft, SnapshotPolicy, StoredMembership};
use openraft_legacy::network_v1::{
    AppendEntriesResponse, InstallSnapshotError, InstallSnapshotRequest, InstallSnapshotResponse,
};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs::{self, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Semaphore};

const MAX_RAFT_RPC_FRAME_LEN: usize = 16 * 1024 * 1024;
const RAFT_STORE_VERSION: u16 = 1;
const RAFT_STORE_FILE: &str = "raft-state.json";

/// Bound on concurrent peer RPC connections handled at once. Connections
/// beyond it are dropped instead of spawning unbounded handler tasks
/// (review round 1, P1); raft replication retries on its own schedule.
const MAX_PEER_RPC_CONNECTIONS: usize = 256;

/// How long the leader-side forward handler waits for the shared submit
/// lock before rejecting the forward as not applied. Bounded so a stalled
/// local writer cannot queue forwarded writes without limit.
const FORWARD_SUBMIT_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a peer RPC handler waits for a complete request frame and for
/// its response write, so a stalled connection cannot hold a handler (or,
/// for a forward, the submit path) forever.
const PEER_RPC_FRAME_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

type LeaderCheckError = RaftError<RootRangeTypeConfig, LinearizableReadError<RootRangeTypeConfig>>;
type RootRangeEntry = EntryOf<RootRangeTypeConfig>;
type RootRangeLogId = LogIdOf<RootRangeTypeConfig>;
type RootRangeSnapshotMeta = SnapshotMetaOf<RootRangeTypeConfig>;
type RootRangeVote = VoteOf<RootRangeTypeConfig>;

// `RootRangeTypeConfig` relies on the `declare_raft_types!` defaults, which openraft 0.10 keeps
// serialization-compatible with 0.9 for the default types: `LeaderId` is still
// `leader_id_adv::LeaderId` (same `single-term-leader`-off semantics as 0.9), `Entry` is
// `<CommittedLeaderId, EntryPayload<D, Membership>>`, and `SnapshotData` moved from the type
// config to the state machine and the network, where it stays `()`: the root range disables
// snapshots and never transfers snapshot data (`SnapshotData` in 0.9 was unused for the same
// reason).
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
    Noop,
}

pub(crate) struct RootRangeRaftHarness {
    raft: Raft<RootRangeTypeConfig, RootRangeRaftStateMachine>,
    members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
    node_id: OpenDbRaftNodeId,
    store: RootRangeRaftStore,
    /// The outer `RootRange::openraft_submit_lock`, shared so forwarded
    /// writes serialize with local writes (review round 1, P0).
    submit_lock: Arc<Mutex<()>>,
    forward_writes_enabled: bool,
    forward_admission: ForwardAdmission,
    peer_connections: Arc<Semaphore>,
}

impl RootRangeRaftHarness {
    #[cfg(test)]
    pub(crate) async fn new(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
        members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
    ) -> OpenDbResult<Self> {
        Self::new_with_submit_lock(
            node_id,
            data_dir,
            members,
            Arc::new(Mutex::new(())),
            crate::not_leader_retry::forward_writes_enabled_from_env(),
        )
        .await
    }

    pub(crate) async fn new_with_submit_lock(
        node_id: OpenDbRaftNodeId,
        data_dir: impl AsRef<Path>,
        members: BTreeMap<OpenDbRaftNodeId, BasicNode>,
        submit_lock: Arc<Mutex<()>>,
        forward_writes_enabled: bool,
    ) -> OpenDbResult<Self> {
        let data_dir = data_dir.as_ref();
        let bootstrap_replica_node_ids = members.keys().copied().collect::<Vec<_>>();
        let root_range = RootRange::new_with_authority_and_bootstrap_replicas(
            data_dir,
            crate::root_range::RootRangeAuthority::Standalone,
            bootstrap_replica_node_ids,
        );
        let store = RootRangeRaftStore::open(root_range.clone(), data_dir).await?;
        let (log_store, state_machine) = (RootRangeRaftLogStore::new(store.clone()), store.clone());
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
            node_id,
            store,
            submit_lock,
            forward_writes_enabled,
            forward_admission: ForwardAdmission::default(),
            peer_connections: Arc::new(Semaphore::new(MAX_PEER_RPC_CONNECTIONS)),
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

    pub(crate) async fn is_leader(&self, node_id: OpenDbRaftNodeId) -> bool {
        self.raft.current_leader().await == Some(node_id)
    }

    pub(crate) fn node_id(&self) -> OpenDbRaftNodeId {
        self.node_id
    }

    pub(crate) async fn current_leader(&self) -> Option<OpenDbRaftNodeId> {
        self.raft.current_leader().await
    }

    /// Peer address for a member node id, when known.
    pub(crate) fn leader_addr(&self, leader_id: OpenDbRaftNodeId) -> Option<String> {
        self.members.get(&leader_id).map(|node| node.addr.clone())
    }

    /// Current leadership fence (leader id + term). The leader id comes
    /// from the raft API call, the same source `client_write` admission
    /// uses, because the metrics watch can lag it; the term still comes
    /// from metrics.
    pub(crate) async fn leadership_fence(&self) -> LeadershipFence {
        let leader_id = self.raft.current_leader().await;
        let metrics = self.raft.metrics().borrow_watched().clone();
        LeadershipFence {
            leader_id,
            term: metrics.current_term,
        }
    }

    async fn not_leader_hint(&self) -> ClientWriteForwardError {
        let fence = self.leadership_fence().await;
        ClientWriteForwardError::NotLeader {
            leader_id: fence.leader_id,
            leader_addr: fence.leader_id.and_then(|id| self.leader_addr(id)),
        }
    }

    /// Applies a whole transaction forwarded by a follower over the peer
    /// RPC (review round 1, P0/P1).
    ///
    /// Order matters. Forwarding must be enabled and an admission permit
    /// available, leadership is checked *before* any validation (a former
    /// leader answers `NotLeader`, never a stale semantic error), then
    /// the shared `openraft_submit_lock` is taken with a bounded wait so
    /// this handler serializes with local writes exactly. Under the
    /// lock, leadership is fenced again, transaction ids are allocated
    /// from this node's WAL tail (the follower's ids may already be
    /// consumed here), the whole batch is validated against this node's
    /// committed state, leadership is fenced once more, and only then is
    /// the batch proposed as one atomic log entry. Any failure before
    /// the proposal means no record of the transaction is durable.
    /// Forwarding is never repeated from here. A successful submit
    /// returns the WAL byte length after the apply, the same value a
    /// local submit returns.
    pub(crate) async fn submit_forwarded_client_write(
        &self,
        records: Vec<CommitRecord>,
    ) -> Result<u64, ClientWriteForwardError> {
        if !self.forward_writes_enabled {
            return Err(ClientWriteForwardError::ForwardingDisabled);
        }
        if records.is_empty() {
            return Err(ClientWriteForwardError::InvalidInput(
                "forwarded client write carries no records".to_string(),
            ));
        }
        let Some(_permit) = self.forward_admission.try_acquire() else {
            return Err(ClientWriteForwardError::TooManyInFlight);
        };
        if self.leadership_fence().await.leader_id != Some(self.node_id) {
            return Err(self.not_leader_hint().await);
        }
        let _guard = match tokio::time::timeout(
            FORWARD_SUBMIT_LOCK_TIMEOUT,
            self.submit_lock.lock(),
        )
        .await
        {
            Ok(guard) => guard,
            Err(_) => return Err(ClientWriteForwardError::TooManyInFlight),
        };
        // Fence admission under the lock: leadership may have moved
        // while waiting for it, and a batch admitted as follower must
        // never be proposed as leader.
        let fence = self.leadership_fence().await;
        if fence.leader_id != Some(self.node_id) {
            return Err(self.not_leader_hint().await);
        }
        let inner_root_range = {
            let state = self.store.state.0.lock().await;
            Arc::clone(&state.root_range)
        };
        for record in &records {
            inner_root_range
                .validate_apply_record(record)
                .map_err(|err| forward_error_from(&err))?;
        }
        let records = inner_root_range
            .renumber_batch_for_leader(records)
            .await
            .map_err(|err| forward_error_from(&err))?;
        inner_root_range
            .validate_semantic_batch(&records)
            .await
            .map_err(|err| forward_error_from(&err))?;
        if self.leadership_fence().await != fence {
            return Err(self.not_leader_hint().await);
        }
        let Some(command) = RootRangeCommand::batch(records) else {
            return Err(ClientWriteForwardError::InvalidInput(
                "forwarded client write carries no records".to_string(),
            ));
        };
        match self.submit(command).await {
            Ok(RootRangeResponse::Applied) => inner_root_range
                .wal_byte_len()
                .await
                .map_err(|err| forward_error_from(&err)),
            Ok(response) => Err(ClientWriteForwardError::Storage(format!(
                "root range raft returned unexpected forwarded write response: {response:?}"
            ))),
            Err(err) => Err(forward_error_from(&err)),
        }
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
            // Bounded handler tasks: beyond the bound the connection is
            // dropped at once instead of spawning work without limit.
            let Ok(permit) = Arc::clone(&self.peer_connections).try_acquire_owned() else {
                drop(stream);
                continue;
            };
            let node = Arc::clone(&self);
            tokio::spawn(async move {
                let _permit = permit;
                let _ = node.handle_peer_rpc(stream).await;
            });
        }
    }

    async fn handle_peer_rpc(&self, mut stream: TcpStream) -> OpenDbResult<()> {
        let request = tokio::time::timeout(
            PEER_RPC_FRAME_TIMEOUT,
            read_json_frame::<RootRangeRaftRpcRequest>(&mut stream),
        )
        .await
        .map_err(|_| {
            OpenDbError::Storage("read root range raft RPC frame: timed out".to_string())
        })??;
        let response = match request {
            RootRangeRaftRpcRequest::AppendEntries(rpc) => {
                // 0.10 answers with an `AppendResult` that carries the accepted log id and a
                // conflict hint. The RPC frame keeps the 0.9 `AppendEntriesResponse` layout, which
                // `openraft-legacy` preserves, so convert here and convert back on the leader.
                let response = self
                    .raft
                    .append_entries(*rpc)
                    .await
                    .map(AppendEntriesResponse::from);
                RootRangeRaftRpcResponse::AppendEntries(response)
            }
            RootRangeRaftRpcRequest::InstallSnapshot(rpc) => {
                // Snapshots stay disabled (`SnapshotPolicy::Never`); surface the leader vote so a
                // follower steps down on a higher-term snapshot leader, then refuse the chunk.
                // Surface the vote through a harmless empty snapshot install that cannot panic
                // (last_log_id None) and does not touch peer-controlled log ids. The reply keeps
                // the node's vote, including the higher vote a refused stale sender must adopt.
                let vote = rpc.vote;
                let dummy = Snapshot {
                    meta: SnapshotMeta {
                        last_log_id: None,
                        last_membership: StoredMembership::default(),
                    },
                    snapshot: (),
                };
                let response = match self.raft.install_full_snapshot(vote, dummy).await {
                    // The node holds a strictly higher vote than the sender: answer Ok with it so
                    // the deposed leader steps down on this RPC instead of reading a Fatal as
                    // Unreachable and keeping its stale leadership.
                    Ok(response) if response.vote > vote => Ok(InstallSnapshotResponse {
                        vote: response.vote,
                    }),
                    // Refuse with a Fatal that the 0.9/0.10 senders map to Unreachable, backing
                    // the leader replication off instead of resetting the chunk offset to 0
                    // forever.
                    Ok(_) | Err(_) => {
                        let err = openraft::StorageError::write_snapshot(
                            None,
                            <RootRangeTypeConfig as openraft::type_config::TypeConfigExt>::err_from_string(
                                "root range raft snapshots are disabled in milestone 1",
                            ),
                        );
                        Err(RaftError::Fatal(Fatal::from(err)))
                    }
                };
                RootRangeRaftRpcResponse::InstallSnapshot(response)
            }
            RootRangeRaftRpcRequest::Vote(rpc) => {
                let response = self.raft.vote(*rpc).await;
                RootRangeRaftRpcResponse::Vote(response)
            }
            RootRangeRaftRpcRequest::ClientWrite(records) => {
                let response = self.submit_forwarded_client_write(records).await;
                RootRangeRaftRpcResponse::ClientWrite(response)
            }
        };
        // One bounded write for every arm: a stalled peer cannot hold
        // the handler (and, for forwards, the submit admission) forever.
        tokio::time::timeout(
            PEER_RPC_FRAME_TIMEOUT,
            write_json_frame(&mut stream, &response),
        )
        .await
        .map_err(|_| {
            OpenDbError::Storage("write root range raft RPC frame: timed out".to_string())
        })?
    }

    pub(crate) async fn shutdown(&self) -> OpenDbResult<()> {
        self.raft
            .shutdown()
            .await
            .map_err(|err| OpenDbError::Storage(format!("shutdown root range raft: {err}")))
    }
}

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

/// Definite outcome of a forwarded client write, reported by the leader so
/// the forwarding follower can return the same classification a local leader
/// submit would have produced.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) enum ClientWriteForwardError {
    NotLeader {
        leader_id: Option<u64>,
        leader_addr: Option<String>,
    },
    InvalidInput(String),
    Storage(String),
    /// The leader's forward admission bound is full, or the submit lock
    /// did not free in time. Definite: nothing was applied.
    TooManyInFlight,
    /// The leader has forwarded client writes disabled. Definite:
    /// nothing was applied.
    ForwardingDisabled,
}

fn forward_error_from(error: &OpenDbError) -> ClientWriteForwardError {
    match error {
        OpenDbError::NotLeader {
            leader_id,
            leader_addr,
        } => ClientWriteForwardError::NotLeader {
            leader_id: *leader_id,
            leader_addr: leader_addr.clone(),
        },
        OpenDbError::InvalidInput(message) => {
            ClientWriteForwardError::InvalidInput(message.clone())
        }
        other => ClientWriteForwardError::Storage(other.to_string()),
    }
}

fn open_db_error_from_forward(
    error: ClientWriteForwardError,
    leader_id: Option<OpenDbRaftNodeId>,
    leader_addr: &str,
) -> OpenDbError {
    match error {
        ClientWriteForwardError::NotLeader {
            leader_id,
            leader_addr,
        } => OpenDbError::NotLeader {
            leader_id,
            leader_addr,
        },
        ClientWriteForwardError::InvalidInput(message) => OpenDbError::InvalidInput(message),
        ClientWriteForwardError::Storage(message) => OpenDbError::Storage(message),
        // Both are definite not-applied outcomes on a leader that cannot
        // take the write now, so the client sees the same 57P03 class as
        // `NotLeader` with the hint it already had, and may retry.
        ClientWriteForwardError::TooManyInFlight | ClientWriteForwardError::ForwardingDisabled => {
            OpenDbError::NotLeader {
                leader_id,
                leader_addr: Some(leader_addr.to_string()),
            }
        }
    }
}

/// Every stage of a forward is time-bounded, so a stalled leader
/// connection cannot block the forwarding node's write sequencer
/// forever (review round 1, P1).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ForwardTimeouts {
    pub connect: std::time::Duration,
    pub write: std::time::Duration,
    pub response: std::time::Duration,
}

impl Default for ForwardTimeouts {
    fn default() -> Self {
        Self {
            connect: std::time::Duration::from_secs(5),
            write: std::time::Duration::from_secs(5),
            response: std::time::Duration::from_secs(30),
        }
    }
}

/// Forwards one whole transaction (all of its records, in one request) to
/// the leader over the peer RPC framed connection and returns the
/// leader's result. Transaction ids in `records` are ignored by the
/// leader, which allocates its own.
///
/// The caller must invoke this at most once per write (see
/// `SingleForwardGuard`). Outcomes by stage:
///
/// * Connect failure: nothing was sent, so the write definitely did not
///   reach the leader. Returns `NotLeader` with the caller's hint.
/// * Failure after connecting (write, response read, timeout, or an
///   unexpected response frame): the leader may already have applied the
///   write, so the outcome is unknown. Returns a `Storage` error and the
///   caller must not retry or forward again.
/// * A response frame: the leader's definite result, mapped back to the
///   same `OpenDbError` variant a local submit would have returned.
pub(crate) async fn forward_client_write(
    leader_id: Option<OpenDbRaftNodeId>,
    leader_addr: &str,
    records: Vec<CommitRecord>,
) -> OpenDbResult<u64> {
    forward_client_write_with_timeouts(leader_id, leader_addr, records, ForwardTimeouts::default())
        .await
}

pub(crate) async fn forward_client_write_with_timeouts(
    leader_id: Option<OpenDbRaftNodeId>,
    leader_addr: &str,
    records: Vec<CommitRecord>,
    timeouts: ForwardTimeouts,
) -> OpenDbResult<u64> {
    let request = RootRangeRaftRpcRequest::ClientWrite(records);
    let mut stream =
        match tokio::time::timeout(timeouts.connect, TcpStream::connect(leader_addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(_)) | Err(_) => {
                return Err(OpenDbError::NotLeader {
                    leader_id,
                    leader_addr: Some(leader_addr.to_string()),
                });
            }
        };

    let unknown_outcome = |stage: &str, detail: String| {
        OpenDbError::Storage(format!(
            "forwarded root range client write to leader {leader_addr} has unknown outcome \
             at {stage}: {detail}; the write may have been applied and was not retried"
        ))
    };

    tokio::time::timeout(timeouts.write, write_json_frame(&mut stream, &request))
        .await
        .map_err(|_| unknown_outcome("write", "timed out".to_string()))?
        .map_err(|err| unknown_outcome("write", err.to_string()))?;

    let response: RootRangeRaftRpcResponse =
        tokio::time::timeout(timeouts.response, read_json_frame(&mut stream))
            .await
            .map_err(|_| unknown_outcome("response wait", "timed out".to_string()))?
            .map_err(|err| unknown_outcome("response read", err.to_string()))?;

    match response {
        RootRangeRaftRpcResponse::ClientWrite(Ok(wal_len)) => Ok(wal_len),
        RootRangeRaftRpcResponse::ClientWrite(Err(err)) => {
            Err(open_db_error_from_forward(err, leader_id, leader_addr))
        }
        _ => Err(unknown_outcome(
            "response",
            "leader returned an unexpected response frame".to_string(),
        )),
    }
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

#[derive(Clone, Debug)]
struct SharedRaftLogStore(Arc<tokio::sync::Mutex<RootRangeRaftStoreState>>);

impl SharedRaftLogStore {
    fn new(state: RootRangeRaftStoreState) -> Self {
        Self(Arc::new(tokio::sync::Mutex::new(state)))
    }
}

#[derive(Clone, Debug)]
struct RootRangeRaftStore {
    state: SharedRaftLogStore,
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
    logs: BTreeMap<u64, RootRangeEntry>,
    vote: Option<RootRangeVote>,
    committed: Option<RootRangeLogId>,
    last_applied: Option<RootRangeLogId>,
    last_membership: StoredMembershipOf<RootRangeTypeConfig>,
    current_snapshot: Option<RootRangeSnapshotMeta>,
    last_purged_log_id: Option<RootRangeLogId>,
    applied_normal_count: usize,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct PersistedRootRangeRaftStoreState {
    version: u16,
    logs: BTreeMap<u64, RootRangeEntry>,
    vote: Option<RootRangeVote>,
    committed: Option<RootRangeLogId>,
    last_applied: Option<RootRangeLogId>,
    last_membership: StoredMembershipOf<RootRangeTypeConfig>,
    current_snapshot: Option<RootRangeSnapshotMeta>,
    last_purged_log_id: Option<RootRangeLogId>,
    applied_normal_count: usize,
}

impl RootRangeRaftStore {
    async fn open(root_range: Arc<RootRange>, data_dir: &Path) -> OpenDbResult<Self> {
        let state = RootRangeRaftStoreState::load(
            root_range,
            data_dir.join("root-range").join(RAFT_STORE_FILE),
        )
        .await?;
        Ok(Self {
            state: SharedRaftLogStore::new(state),
        })
    }
}

impl RootRangeRaftStoreState {
    async fn load(root_range: Arc<RootRange>, state_path: PathBuf) -> OpenDbResult<Self> {
        let persisted = match fs::read(&state_path).await {
            Ok(bytes) => Some(
                serde_json::from_slice::<PersistedRootRangeRaftStoreState>(&bytes).map_err(
                    |err| {
                        OpenDbError::Storage(format!(
                            "decode root range raft state {}: {err}",
                            state_path.display()
                        ))
                    },
                )?,
            ),
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => {
                return Err(OpenDbError::Storage(format!(
                    "read root range raft state {}: {err}",
                    state_path.display()
                )));
            }
        };

        match persisted {
            Some(persisted) => Self::from_persisted(root_range, state_path, persisted).await,
            None => {
                let existing_records = root_range.replay().await?;
                if !existing_records.is_empty() {
                    return Err(OpenDbError::Storage(format!(
                        "root range WAL has {} records but raft state {} is missing",
                        existing_records.len(),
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
        persisted: PersistedRootRangeRaftStoreState,
    ) -> OpenDbResult<Self> {
        if persisted.version != RAFT_STORE_VERSION {
            return Err(OpenDbError::Storage(format!(
                "unsupported root range raft state version {}, expected {}",
                persisted.version, RAFT_STORE_VERSION
            )));
        }
        validate_persisted_state_matches_wal(&root_range, &state_path, &persisted).await?;

        Ok(Self {
            root_range,
            state_path,
            logs: persisted.logs,
            vote: persisted.vote,
            committed: persisted.committed,
            last_applied: persisted.last_applied,
            last_membership: persisted.last_membership,
            current_snapshot: persisted.current_snapshot,
            last_purged_log_id: persisted.last_purged_log_id,
            applied_normal_count: persisted.applied_normal_count,
        })
    }

    fn new_empty(root_range: Arc<RootRange>, state_path: PathBuf) -> Self {
        Self {
            root_range,
            state_path,
            logs: BTreeMap::new(),
            vote: None,
            committed: None,
            last_applied: None,
            last_membership: StoredMembership::default(),
            current_snapshot: None,
            last_purged_log_id: None,
            applied_normal_count: 0,
        }
    }

    async fn persist(&self) -> Result<(), std::io::Error> {
        let persisted = PersistedRootRangeRaftStoreState {
            version: RAFT_STORE_VERSION,
            logs: self.logs.clone(),
            vote: self.vote,
            committed: self.committed,
            last_applied: self.last_applied,
            last_membership: self.last_membership.clone(),
            current_snapshot: self.current_snapshot.clone(),
            last_purged_log_id: self.last_purged_log_id,
            applied_normal_count: self.applied_normal_count,
        };

        // openraft 0.10 storage methods return an `io::Error` and add the error subject and verb
        // themselves, so the message here names the state file only.
        write_json_file_atomic(&self.state_path, &persisted)
            .await
            .map_err(|err| storage_io_error(err.to_string()))
    }

    fn last_log_id(&self) -> Option<RootRangeLogId> {
        self.logs
            .values()
            .next_back()
            .map(|entry| entry.log_id)
            .or(self.last_purged_log_id)
    }

    fn already_applied(&self, log_id: RootRangeLogId) -> bool {
        self.last_applied
            .map(|last_applied| last_applied >= log_id)
            .unwrap_or(false)
    }

    async fn apply_normal_entry(
        &mut self,
        entry: &RootRangeEntry,
        command: &RootRangeCommand,
    ) -> Result<(), std::io::Error> {
        // One entry carries one whole transaction: apply every record in
        // order, or verify a re-apply against the records already in the
        // WAL. `applied_normal_count` counts records, not entries.
        for record in command.records() {
            let records = self.root_range.replay().await.map_err(apply_io_error)?;

            match records.get(self.applied_normal_count) {
                Some(existing) if existing == record => {}
                Some(existing) => {
                    return Err(apply_io_error(OpenDbError::Storage(format!(
                        "root range WAL record {} differs from raft log {}: existing {:?}, proposed {:?}",
                        self.applied_normal_count, entry.log_id, existing, record
                    ))));
                }
                None if records.len() == self.applied_normal_count => {
                    self.root_range
                        .apply_committed(record)
                        .await
                        .map_err(apply_io_error)?;
                }
                None => {
                    return Err(apply_io_error(OpenDbError::Storage(format!(
                        "root range WAL has {} records but raft expected applied normal offset {}",
                        records.len(),
                        self.applied_normal_count
                    ))));
                }
            }

            self.applied_normal_count += 1;
        }
        Ok(())
    }
}

fn storage_io_error(message: impl ToString) -> std::io::Error {
    std::io::Error::other(message.to_string())
}

fn apply_io_error(err: OpenDbError) -> std::io::Error {
    storage_io_error(err)
}

async fn validate_persisted_state_matches_wal(
    root_range: &RootRange,
    state_path: &Path,
    persisted: &PersistedRootRangeRaftStoreState,
) -> OpenDbResult<()> {
    let records = root_range.replay().await?;
    if records.len() < persisted.applied_normal_count {
        return Err(OpenDbError::Storage(format!(
            "root range raft state {} reports {} applied normal records but WAL has {} records",
            state_path.display(),
            persisted.applied_normal_count,
            records.len()
        )));
    }

    let mut applied_normal_records = Vec::new();
    if let Some(last_applied) = persisted.last_applied {
        for entry in persisted.logs.values() {
            if entry.log_id <= last_applied
                && let EntryPayload::Normal(command) = &entry.payload
            {
                applied_normal_records.extend(command.records());
            }
        }
    }

    if applied_normal_records.len() != persisted.applied_normal_count {
        return Err(OpenDbError::Storage(format!(
            "root range raft state {} reports {} applied normal records but contains {} applied normal log entries",
            state_path.display(),
            persisted.applied_normal_count,
            applied_normal_records.len()
        )));
    }

    for (index, expected_record) in applied_normal_records.into_iter().enumerate() {
        let wal_record = records.get(index).ok_or_else(|| {
            OpenDbError::Storage(format!(
                "root range raft state {} applied normal offset {index} is missing from WAL",
                state_path.display()
            ))
        })?;
        if wal_record != expected_record {
            return Err(OpenDbError::Storage(format!(
                "root range raft state {} applied normal offset {index} differs from WAL: wal {:?}, raft {:?}",
                state_path.display(),
                wal_record,
                expected_record
            )));
        }
    }

    Ok(())
}

impl RaftLogReader<RootRangeTypeConfig> for SharedRaftLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + openraft::OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<RootRangeEntry>, std::io::Error> {
        let state = self.0.lock().await;
        Ok(state
            .logs
            .range(range)
            .map(|(_, entry)| entry.clone())
            .collect())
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
        state.logs.retain(|index, _| match last_log_id {
            Some(last_log_id) => *index <= last_log_id.index,
            None => false,
        });
        state.persist().await
    }

    // `purge_logs_upto(log_id)` is `purge(log_id)` in 0.10, with the same inclusive semantics.
    async fn purge(&mut self, log_id: RootRangeLogId) -> Result<(), std::io::Error> {
        let mut state = self.store.state.0.lock().await;
        state.logs.retain(|index, _| *index > log_id.index);
        state.last_purged_log_id = Some(log_id);
        state.persist().await
    }
}

impl RaftStateMachine<RootRangeTypeConfig> for RootRangeRaftStore {
    type SnapshotData = ();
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
        let mut state = self.state.0.lock().await;

        while let Some(entry_responder) = entries.next().await {
            let (entry, responder) = entry_responder?;
            let response = if state.already_applied(entry.log_id) {
                response_for_entry(&entry)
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
                        state.apply_normal_entry(&entry, command).await?;
                        state.last_applied = Some(entry.log_id);
                        state.persist().await?;
                        RootRangeResponse::Applied
                    }
                }
            };

            // 0.10 answers the client through the responder paired with its entry instead of
            // returning a `Vec` of responses; a follower's entries carry no responder.
            if let Some(responder) = responder {
                responder.send(response);
            }
        }

        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        RootRangeRaftSnapshotBuilder
    }

    async fn install_snapshot(
        &mut self,
        _meta: &RootRangeSnapshotMeta,
        _snapshot: Self::SnapshotData,
    ) -> Result<(), std::io::Error> {
        Err(snapshots_disabled_error())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<RootRangeTypeConfig, Self::SnapshotData>>, std::io::Error> {
        Ok(None)
    }
}

#[derive(Debug)]
struct RootRangeRaftSnapshotBuilder;

impl RaftSnapshotBuilder<RootRangeTypeConfig> for RootRangeRaftSnapshotBuilder {
    type SnapshotData = ();

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<RootRangeTypeConfig, Self::SnapshotData>, std::io::Error> {
        Err(snapshots_disabled_error())
    }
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
    type SnapshotData = ();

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
        // The root range disables snapshots, so no state machine ever builds one and no leader
        // ever reaches this call. Refuse it locally with the Unreachable streaming variant, which
        // the replication layer backs off on, rather than StorageError which is reserved for
        // local storage failure and would stop the node.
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
    // One whole forwarded transaction: every record in one request, so
    // the leader can validate and propose it as one atomic log entry.
    ClientWrite(Vec<CommitRecord>),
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
    ClientWrite(Result<u64, ClientWriteForwardError>),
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

async fn write_json_file_atomic<T>(path: &Path, value: &T) -> OpenDbResult<()>
where
    T: serde::Serialize,
{
    let parent = containing_dir(path);
    fs::create_dir_all(&parent).await.map_err(|err| {
        OpenDbError::Storage(format!(
            "create root range raft state directory {}: {err}",
            parent.display()
        ))
    })?;

    let temp_path = temp_state_path(path);
    let payload = serde_json::to_vec(value)
        .map_err(|err| OpenDbError::Storage(format!("encode root range raft state json: {err}")))?;
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temp_path)
        .await
        .map_err(|err| storage_file_error(&temp_path, "open temp state file", err))?;

    file.write_all(&payload)
        .await
        .map_err(|err| storage_file_error(&temp_path, "write temp state file", err))?;
    file.sync_data()
        .await
        .map_err(|err| storage_file_error(&temp_path, "sync temp state file", err))?;
    drop(file);

    fs::rename(&temp_path, path).await.map_err(|err| {
        OpenDbError::Storage(format!(
            "replace root range raft state {} with {}: {err}",
            path.display(),
            temp_path.display()
        ))
    })?;
    sync_directory(path, parent).await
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
    use opendb_storage::commit_stream::CommitRecord;
    use openraft::async_runtime::WatchReceiver;
    use openraft::raft::{AppendError, AppendResult};
    use openraft::type_config::alias::LeaderIdOf;
    use openraft::vote::RaftLeaderIdExt;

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
            logs: BTreeMap::new(),
            vote: None,
            committed: Some(log_id),
            last_applied: Some(log_id),
            last_membership: StoredMembership::default(),
            current_snapshot: None,
            last_purged_log_id: None,
            applied_normal_count: 1,
        };
        write_json_file_atomic(&state_path, &persisted)
            .await
            .expect("write raft state");

        let error = RootRangeRaftStore::open(root_range, temp_dir.path())
            .await
            .expect_err("reject raft state ahead of WAL");

        assert!(
            error
                .to_string()
                .contains("reports 1 applied normal records but WAL has 0 records"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn forward_client_write_unknown_outcome_is_not_retried() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake leader");
        let addr = listener.local_addr().expect("fake leader addr");
        let connections = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&connections);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                seen.fetch_add(1, AtomicOrdering::SeqCst);
                // Read the forwarded request, then drop the connection
                // without responding: the leader may have applied the write.
                let _ = read_json_frame::<RootRangeRaftRpcRequest>(&mut stream).await;
                drop(stream);
            }
        });

        let records = vec![CommitRecord::root_bootstrap(vec![0])];
        let result = forward_client_write(Some(0), &addr.to_string(), records).await;

        let error = result.expect_err("unknown outcome must return an error");
        assert!(
            matches!(error, OpenDbError::Storage(ref message) if message.contains("unknown outcome")),
            "unexpected error: {error}"
        );
        server.abort();
        assert_eq!(
            connections.load(AtomicOrdering::SeqCst),
            1,
            "forwarded write must be sent exactly once"
        );
    }

    #[tokio::test]
    async fn forward_client_write_connect_failure_returns_not_leader_hint() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve addr");
        let addr = listener.local_addr().expect("reserved addr");
        drop(listener);

        let records = vec![CommitRecord::root_bootstrap(vec![0])];
        let result = forward_client_write(Some(3), &addr.to_string(), records).await;

        assert!(matches!(
            result,
            Err(OpenDbError::NotLeader {
                leader_id: Some(3),
                leader_addr: Some(ref leader_addr),
            }) if leader_addr == &addr.to_string()
        ));
    }

    #[tokio::test]
    async fn forward_client_write_returns_leader_not_leader_outcome_without_second_forward() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake stale leader");
        let addr = listener.local_addr().expect("fake stale leader addr");
        let connections = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&connections);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                seen.fetch_add(1, AtomicOrdering::SeqCst);
                let _ = read_json_frame::<RootRangeRaftRpcRequest>(&mut stream).await;
                let response = RootRangeRaftRpcResponse::ClientWrite(Err(
                    ClientWriteForwardError::NotLeader {
                        leader_id: Some(9),
                        leader_addr: Some("opendb-9.opendb-peer:7000".to_string()),
                    },
                ));
                let _ = write_json_frame(&mut stream, &response).await;
            }
        });

        let records = vec![CommitRecord::root_bootstrap(vec![0])];
        let result = forward_client_write(Some(0), &addr.to_string(), records).await;

        assert!(matches!(
            result,
            Err(OpenDbError::NotLeader {
                leader_id: Some(9),
                leader_addr: Some(ref leader_addr),
            }) if leader_addr == "opendb-9.opendb-peer:7000"
        ));
        server.abort();
        assert_eq!(
            connections.load(AtomicOrdering::SeqCst),
            1,
            "a definite NotLeader from the target must not trigger a second forward"
        );
    }

    /// Review round 1, P1: a stalled leader connection is bounded by the
    /// response timeout and reported as an unknown outcome, exactly once.
    #[tokio::test]
    async fn forward_client_write_stalled_leader_times_out_as_unknown_outcome() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake stalled leader");
        let addr = listener.local_addr().expect("fake leader addr");
        let connections = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&connections);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                seen.fetch_add(1, AtomicOrdering::SeqCst);
                let _ = read_json_frame::<RootRangeRaftRpcRequest>(&mut stream).await;
                // Never reply and keep the connection open.
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                drop(stream);
            }
        });

        let records = vec![CommitRecord::root_bootstrap(vec![0])];
        let timeouts = ForwardTimeouts {
            connect: std::time::Duration::from_secs(5),
            write: std::time::Duration::from_secs(5),
            response: std::time::Duration::from_millis(100),
        };
        let started = std::time::Instant::now();
        let result =
            forward_client_write_with_timeouts(Some(0), &addr.to_string(), records, timeouts).await;
        let elapsed = started.elapsed();

        let error = result.expect_err("stalled leader must return an error");
        assert!(
            matches!(error, OpenDbError::Storage(ref message) if message.contains("unknown outcome")),
            "unexpected error: {error}"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "stalled forward must be time-bounded, took {elapsed:?}"
        );
        server.abort();
        assert_eq!(connections.load(AtomicOrdering::SeqCst), 1);
    }

    fn invalid_insert_records() -> Vec<CommitRecord> {
        vec![CommitRecord::new(
            opendb_common::TransactionId(3),
            opendb_common::LogicalTimestamp(3),
            vec![opendb_storage::commit_stream::Mutation::InsertRow {
                table: "table_that_does_not_exist".to_string(),
                key: "1".to_string(),
                values: vec![],
            }],
        )]
    }

    async fn harness_with_forwarding(
        temp_dir: &tempfile::TempDir,
        forward_writes_enabled: bool,
        admission: ForwardAdmission,
    ) -> RootRangeRaftHarness {
        let mut members = BTreeMap::new();
        members.insert(0, BasicNode::new("in-process-forward-test-0"));
        let mut harness = RootRangeRaftHarness::new_with_submit_lock(
            0,
            temp_dir.path(),
            members,
            Arc::new(Mutex::new(())),
            forward_writes_enabled,
        )
        .await
        .expect("create harness");
        harness.forward_admission = admission;
        harness
    }

    /// Review round 1, P0: a leader with forwarding disabled rejects a
    /// forwarded write with a definite outcome and applies nothing.
    #[tokio::test]
    async fn forwarded_write_is_rejected_when_forwarding_is_disabled() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let harness = harness_with_forwarding(&temp_dir, false, ForwardAdmission::default()).await;

        let result = harness
            .submit_forwarded_client_write(invalid_insert_records())
            .await;

        assert_eq!(result, Err(ClientWriteForwardError::ForwardingDisabled));
        harness.shutdown().await.expect("shutdown harness");
    }

    /// Review round 1, P1: when the forward admission bound is full, the
    /// handler rejects at once with a definite not-applied outcome.
    #[tokio::test]
    async fn forwarded_write_is_rejected_when_admission_is_full() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let harness = harness_with_forwarding(&temp_dir, true, ForwardAdmission::new(0)).await;

        let result = harness
            .submit_forwarded_client_write(invalid_insert_records())
            .await;

        assert_eq!(result, Err(ClientWriteForwardError::TooManyInFlight));
        harness.shutdown().await.expect("shutdown harness");
    }

    /// Review round 1, P1: leadership is checked before validation, so a
    /// node that is not the leader answers `NotLeader` even for a batch
    /// that would also fail semantic validation.
    #[tokio::test]
    async fn forwarded_write_checks_leadership_before_validation() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        // Never initialized: this node has no leader and is not one.
        let harness = harness_with_forwarding(&temp_dir, true, ForwardAdmission::default()).await;

        let result = harness
            .submit_forwarded_client_write(invalid_insert_records())
            .await;

        assert!(
            matches!(result, Err(ClientWriteForwardError::NotLeader { .. })),
            "expected NotLeader before validation, got {result:?}"
        );
        harness.shutdown().await.expect("shutdown harness");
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
    fn persisted_state_keeps_the_version_1_document_shape() {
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
        };

        let value = serde_json::to_value(&persisted).expect("encode raft state");
        let object = value.as_object().expect("raft state is a JSON object");

        let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            vec![
                "applied_normal_count",
                "committed",
                "current_snapshot",
                "last_applied",
                "last_membership",
                "last_purged_log_id",
                "logs",
                "version",
                "vote",
            ],
            keys,
            "raft-state.json document keys changed"
        );

        assert_eq!(1, value["version"], "RAFT_STORE_VERSION must stay 1");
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

    fn test_command_with_actor_len(len: usize, tx: u64) -> RootRangeCommand {
        let actor = "x".repeat(len);
        RootRangeCommand::single(CommitRecord::new_for_range(
            RangeId(1),
            TransactionId(tx),
            LogicalTimestamp(tx),
            actor,
            vec![],
        ))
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
            snapshot: (),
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
            tokio::time::timeout(std::time::Duration::from_secs(60), async {
                let temp_dir = tempfile::tempdir().expect("create temp dir");
                let follower = RootRangeRaftHarness::new_single_node(2, temp_dir.path())
                    .await
                    .expect("create follower");
                let follower = Arc::new(follower);
                follower.initialize_single_node().await.expect("init");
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

                // The follower's vote advanced to at least the leader
                // vote. It may be higher still: this single node can
                // elect itself again once the fictional leader stays
                // silent, which must not fail this case on timing.
                let metrics = follower.raft.metrics().borrow_watched().clone();
                assert!(
                    metrics.vote >= leader_vote,
                    "follower should have adopted the leader vote, got {}",
                    metrics.vote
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
                // At least the adopted vote: the follower may already
                // have re-elected itself at a higher term, and either
                // vote makes the stale leader step down.
                assert!(
                    response.vote >= current_vote && response.vote > stale_vote,
                    "stale leader must receive the follower's higher vote, got {}",
                    response.vote
                );
            }
            other => panic!("expected an Ok reply carrying the higher vote, got {other:?}"),
        }

        // The stale vote did not move the follower backwards.
        let metrics = follower.raft.metrics().borrow_watched().clone();
        assert!(
            metrics.vote >= current_vote,
            "follower should keep its higher vote, got {}",
            metrics.vote
        );

        follower.shutdown().await.expect("shutdown");
    }
}
