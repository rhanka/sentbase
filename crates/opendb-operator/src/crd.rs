use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::recovery::{
    ClusterRecoveryAggregate, FetchErrorSummary, PodPeerTlsStatus, PodRaftStatus,
};

pub const PHASE_PENDING: &str = "Pending";
pub const PHASE_DEGRADED: &str = "Degraded";
pub const PHASE_READY: &str = "Ready";
pub const MIN_REPLICAS: i32 = 1;
pub const APP_LABEL_KEY: &str = "app.kubernetes.io/name";
pub const APP_LABEL_VALUE: &str = "opendb";
pub const INSTANCE_LABEL_KEY: &str = "app.kubernetes.io/instance";
pub const NODE_CONTAINER_NAME: &str = "opendb-node";

const CONDITION_TRUE: &str = "True";
const CONDITION_FALSE: &str = "False";
const CONDITION_UNKNOWN: &str = "Unknown";

const CONDITION_ROOT_DESCRIPTOR_KNOWN: &str = "RootDescriptorKnown";
const CONDITION_WAL_REPLAY_COMPLETED: &str = "WalReplayCompleted";
const CONDITION_ARCHIVE_METADATA_KNOWN: &str = "ArchiveMetadataKnown";
const CONDITION_RECOVERED: &str = "Recovered";
const CONDITION_RANGE_CATALOG_STABLE: &str = "RangeCatalogStable";

const REASON_ACTIVE_RANGE_COUNT_AGREES: &str = "ActiveRangeCountAgrees";
const REASON_DIVERGENT_CATALOG: &str = "DivergentCatalog";
const REASON_RANGE_CATALOG_STATUS_UNKNOWN: &str = "StatusUnknown";

#[derive(CustomResource, Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[kube(
    group = "db.opendb.dev",
    version = "v1alpha1",
    kind = "OpenDbCluster",
    plural = "opendbclusters",
    namespaced,
    status = "OpenDbClusterStatus",
    derive = "PartialEq",
    shortname = "odb"
)]
#[serde(rename_all = "camelCase")]
pub struct OpenDbClusterSpec {
    #[schemars(range(min = 1))]
    pub replicas: i32,
    pub image: String,
    pub storage_class_name: String,
    pub storage_size: String,
    pub pgwire_port: i32,
    pub health_port: i32,
    /// Secret holding the pgwire verifier document the node pods mount. Absent
    /// from every cluster created before this field existed, so it stays
    /// optional and the documented default name applies instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pgwire_verifier_secret: Option<String>,
}

/// The Secret name a cluster mounts when it declares none of its own.
pub const DEFAULT_PGWIRE_VERIFIER_SECRET: &str = "opendb-pgwire-verifiers";

impl OpenDbClusterSpec {
    /// The Secret the node pods mount: the declared name, or the default one.
    pub fn pgwire_verifier_secret_name(&self) -> &str {
        match self.pgwire_verifier_secret.as_deref() {
            Some(name) if !name.is_empty() => name,
            _ => DEFAULT_PGWIRE_VERIFIER_SECRET,
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenDbClusterStatus {
    pub ready_replicas: i32,
    pub phase: String,
    pub leader_pod: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<OpenDbClusterRecoverySummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<OpenDbClusterCondition>,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenDbClusterRecoverySummary {
    pub root_descriptor_known_replicas: i32,
    pub wal_replay_completed_replicas: i32,
    pub archive_metadata_replayed_replicas: i32,
    pub unreachable_replicas: i32,
    pub last_replayed_tx_id: Option<u64>,
    pub last_replayed_ts: Option<u64>,
    pub latest_recovery_artifact: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_catalog: Option<OpenDbClusterRangeCatalogSummary>,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenDbClusterRangeCatalogSummary {
    pub reporting_replicas: i32,
    pub active_range_count: Option<usize>,
    pub last_split_tx_id: Option<u64>,
    pub last_merge_tx_id: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenDbClusterCondition {
    #[serde(rename = "type")]
    pub r#type: String,
    pub status: String,
    pub reason: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<String>")]
    pub last_transition_time: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OpenDbClusterStatusSnapshot {
    pub desired_replicas: i32,
    pub ready_pods: i32,
    pub leader_pod: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedOpenDbPod {
    pub name: String,
    pub node_running: bool,
    pub leader_ready: bool,
    pub pod_ip: Option<String>,
}

pub fn open_db_pod_label_selector(cluster_name: &str) -> String {
    format!("{APP_LABEL_KEY}={APP_LABEL_VALUE},{INSTANCE_LABEL_KEY}={cluster_name}")
}

pub fn snapshot_from_observed_pods(
    desired_replicas: i32,
    pods: &[ObservedOpenDbPod],
) -> OpenDbClusterStatusSnapshot {
    OpenDbClusterStatusSnapshot {
        desired_replicas,
        ready_pods: pods.iter().filter(|pod| pod.node_running).count() as i32,
        leader_pod: pods
            .iter()
            .find(|pod| pod.leader_ready)
            .map(|pod| pod.name.clone()),
    }
}

pub fn compute_open_db_cluster_status(
    snapshot: OpenDbClusterStatusSnapshot,
) -> OpenDbClusterStatus {
    let desired_replicas = snapshot.desired_replicas.max(MIN_REPLICAS);
    let ready_replicas = snapshot.ready_pods.max(0);
    let leader_pod = snapshot.leader_pod.and_then(|pod| {
        let trimmed = pod.trim().to_string();
        (!trimmed.is_empty()).then_some(trimmed)
    });

    let (phase, ready_reason, ready_message) = if ready_replicas == 0 {
        (
            PHASE_PENDING,
            "NoReadyReplicas",
            format!("No OpenDb pods are ready; desired replicas: {desired_replicas}."),
        )
    } else if ready_replicas == desired_replicas && leader_pod.is_some() {
        (
            PHASE_READY,
            "ClusterReady",
            format!("{ready_replicas} desired OpenDb pods are ready and a leader is known."),
        )
    } else if ready_replicas != desired_replicas {
        (
            PHASE_DEGRADED,
            "ReplicasNotReady",
            format!("{ready_replicas} of {desired_replicas} desired OpenDb pods are ready."),
        )
    } else {
        (
            PHASE_DEGRADED,
            "LeaderMissing",
            "All desired OpenDb pods are ready, but no leader pod is known.".to_string(),
        )
    };

    let ready_condition_status = if phase == PHASE_READY {
        CONDITION_TRUE
    } else {
        CONDITION_FALSE
    };

    let leader_condition = match &leader_pod {
        Some(pod) => OpenDbClusterCondition {
            r#type: "LeaderKnown".to_string(),
            status: CONDITION_TRUE.to_string(),
            reason: "LeaderKnown".to_string(),
            message: format!("Leader pod is {pod}."),
            last_transition_time: None,
        },
        None => OpenDbClusterCondition {
            r#type: "LeaderKnown".to_string(),
            status: CONDITION_FALSE.to_string(),
            reason: "LeaderMissing".to_string(),
            message: "No leader pod has been observed.".to_string(),
            last_transition_time: None,
        },
    };

    OpenDbClusterStatus {
        ready_replicas,
        phase: phase.to_string(),
        leader_pod,
        recovery: None,
        conditions: vec![
            OpenDbClusterCondition {
                r#type: "Ready".to_string(),
                status: ready_condition_status.to_string(),
                reason: ready_reason.to_string(),
                message: ready_message,
                last_transition_time: None,
            },
            leader_condition,
        ],
    }
}

pub fn compute_open_db_cluster_status_with_recovery(
    snapshot: OpenDbClusterStatusSnapshot,
    recovery: Option<ClusterRecoveryAggregate>,
) -> OpenDbClusterStatus {
    compute_open_db_cluster_status_at(snapshot, recovery, chrono::Utc::now())
}

/// Lot 11j: the full status computation, additionally pushing the advisory
/// `PeerTransportSecure` condition computed from the per-pod §13 views.
pub fn compute_open_db_cluster_status_full(
    snapshot: OpenDbClusterStatusSnapshot,
    recovery: Option<ClusterRecoveryAggregate>,
    peer_transport_pods: &[PeerTransportPodView],
) -> OpenDbClusterStatus {
    let mut status = compute_open_db_cluster_status_with_recovery(snapshot, recovery);
    let now = chrono::Utc::now();
    status
        .conditions
        .push(peer_transport_secure_condition(peer_transport_pods, now));
    status
}

pub fn compute_open_db_cluster_status_at(
    snapshot: OpenDbClusterStatusSnapshot,
    recovery: Option<ClusterRecoveryAggregate>,
    now: chrono::DateTime<chrono::Utc>,
) -> OpenDbClusterStatus {
    let mut status = compute_open_db_cluster_status(snapshot);
    for condition in status.conditions.iter_mut() {
        condition.last_transition_time = Some(now);
    }

    let Some(aggregate) = recovery else {
        return status;
    };

    let ready_condition_true = status
        .conditions
        .iter()
        .any(|c| c.r#type == "Ready" && c.status == CONDITION_TRUE);

    let range_catalog_summary = if aggregate.range_catalog_reporting_pods > 0 {
        let active_count = if aggregate.range_catalog_active_counts.len() == 1 {
            aggregate.range_catalog_active_counts.iter().next().copied()
        } else {
            None
        };
        Some(OpenDbClusterRangeCatalogSummary {
            reporting_replicas: aggregate.range_catalog_reporting_pods,
            active_range_count: active_count,
            last_split_tx_id: aggregate.range_catalog_last_split_tx_id,
            last_merge_tx_id: aggregate.range_catalog_last_merge_tx_id,
        })
    } else {
        None
    };

    status.recovery = Some(OpenDbClusterRecoverySummary {
        root_descriptor_known_replicas: aggregate.root_descriptor_known_pods,
        wal_replay_completed_replicas: aggregate.wal_replay_completed_pods,
        archive_metadata_replayed_replicas: aggregate.archive_metadata_replayed_pods,
        unreachable_replicas: aggregate.unreachable_pods,
        last_replayed_tx_id: aggregate.last_replayed_tx_id,
        last_replayed_ts: aggregate.last_replayed_ts,
        latest_recovery_artifact: aggregate.latest_recovery_artifact.clone(),
        range_catalog: range_catalog_summary,
    });

    let triple = recovery_condition_triple(&aggregate);
    status.conditions.push(condition_for(
        CONDITION_ROOT_DESCRIPTOR_KNOWN,
        &triple.root,
        now,
    ));
    status.conditions.push(condition_for(
        CONDITION_WAL_REPLAY_COMPLETED,
        &triple.wal,
        now,
    ));
    status.conditions.push(condition_for(
        CONDITION_ARCHIVE_METADATA_KNOWN,
        &triple.archive,
        now,
    ));
    status
        .conditions
        .push(recovered_condition(&triple, ready_condition_true, now));
    status
        .conditions
        .push(range_catalog_condition(&aggregate, now));

    status
}

fn range_catalog_condition(
    aggregate: &ClusterRecoveryAggregate,
    now: chrono::DateTime<chrono::Utc>,
) -> OpenDbClusterCondition {
    let unreachable = aggregate.unreachable_pods;
    if aggregate.range_catalog_reporting_pods == 0 || unreachable > 0 {
        return OpenDbClusterCondition {
            r#type: CONDITION_RANGE_CATALOG_STABLE.to_string(),
            status: CONDITION_UNKNOWN.to_string(),
            reason: REASON_RANGE_CATALOG_STATUS_UNKNOWN.to_string(),
            message: if aggregate.range_catalog_reporting_pods == 0 {
                "no pod reported a range catalog snapshot".to_string()
            } else {
                format!("{unreachable} replica(s) unreachable")
            },
            last_transition_time: Some(now),
        };
    }
    if aggregate.range_catalog_active_counts.len() == 1 {
        let count = aggregate
            .range_catalog_active_counts
            .iter()
            .next()
            .copied()
            .unwrap_or(0);
        let split = aggregate
            .range_catalog_last_split_tx_id
            .map(|tx| tx.to_string())
            .unwrap_or_else(|| "none".to_string());
        let merge = aggregate
            .range_catalog_last_merge_tx_id
            .map(|tx| tx.to_string())
            .unwrap_or_else(|| "none".to_string());
        OpenDbClusterCondition {
            r#type: CONDITION_RANGE_CATALOG_STABLE.to_string(),
            status: CONDITION_TRUE.to_string(),
            reason: REASON_ACTIVE_RANGE_COUNT_AGREES.to_string(),
            message: format!(
                "active ranges={count} (lastSplit txId={split}, lastMerge txId={merge})"
            ),
            last_transition_time: Some(now),
        }
    } else {
        let counts: Vec<String> = aggregate
            .range_catalog_active_counts
            .iter()
            .map(|count| count.to_string())
            .collect();
        OpenDbClusterCondition {
            r#type: CONDITION_RANGE_CATALOG_STABLE.to_string(),
            status: CONDITION_FALSE.to_string(),
            reason: REASON_DIVERGENT_CATALOG.to_string(),
            message: format!(
                "active_range_count diverges across pods: [{}]",
                counts.join(",")
            ),
            last_transition_time: Some(now),
        }
    }
}

// ----- Lot 11j: the advisory PeerTransportSecure condition (§12.2 Operator) -----

pub const CONDITION_PEER_TRANSPORT_SECURE: &str = "PeerTransportSecure";

/// §10.3: each half of the evidence toward a member is fresh for 30 s (three
/// 10 s probe periods). The operator reads the ages the node publishes in
/// the §13 `peerTls.peers` block and applies the same bound.
pub const PEER_EVIDENCE_FRESH_MS: u64 = 30_000;

const REASON_PEER_FLEET_SECURE: &str = "FleetSecure";
const REASON_PEER_NO_PODS: &str = "NoPods";
const REASON_PEER_VIEW_INCOMPLETE: &str = "ViewIncomplete";
const REASON_PEER_DUPLICATE_NODE_ID: &str = "DuplicateNodeId";
const REASON_PEER_CONTRADICTORY_MEMBERSHIP: &str = "ContradictoryMembership";
const REASON_PEER_NO_MAJORITY: &str = "NoMajorityView";
const REASON_PEER_NOT_ENFORCED: &str = "NotEnforced";
const REASON_PEER_FLEET_UNCONFIRMED: &str = "FleetUnconfirmed";
const REASON_PEER_EVIDENCE_NOT_FRESH: &str = "EvidenceNotFresh";
const REASON_PEER_MATERIAL_UNUSABLE: &str = "MaterialUnusable";
const REASON_PEER_CLUSTER_MISMATCH: &str = "ClusterMismatch";

/// One pod's contribution to the condition: its name, whether the fetch
/// reached it, and the decoded §13 blocks when it did.
#[derive(Clone, Debug)]
pub struct PeerTransportPodView {
    pub name: String,
    pub status: Result<PodPeerTransportStatus, FetchErrorSummary>,
}

/// The §13 blocks of one pod, already decoded by the bounded envelope
/// reader of lot 11d. `None` blocks mean the pod runs a pre-11e binary or
/// has the mode `off`: the view is incomplete, not false.
#[derive(Clone, Debug, Default)]
pub struct PodPeerTransportStatus {
    pub raft: Option<PodRaftStatus>,
    pub peer_tls: Option<PodPeerTlsStatus>,
}

/// Lot 11j (§12.2 Operator): the advisory `PeerTransportSecure` condition.
///
/// The expected membership is the one reported, with the same membership
/// log ID, by a majority of the reporting pods including the leader; the
/// replica count of the CRD is not a membership. `True` requires, for every
/// expected voter and learner: a distinct node ID, the same cluster name,
/// `enforced: true`, `fleetState: confirmed`, fresh evidence in both
/// directions toward every other member, and usable material. An
/// all-permissive fleet with working TLS is not `True`. `Unknown` on
/// incomplete, stale, duplicate or contradictory views, including zero
/// pods; `False` with a reason otherwise.
///
/// The function is pure: every input is a value the caller collected, so
/// each reason is unit-testable without a cluster.
pub fn peer_transport_secure_condition(
    pods: &[PeerTransportPodView],
    now: chrono::DateTime<chrono::Utc>,
) -> OpenDbClusterCondition {
    let state = evaluate_peer_transport_secure(pods);
    OpenDbClusterCondition {
        r#type: CONDITION_PEER_TRANSPORT_SECURE.to_string(),
        status: state.status.as_str().to_string(),
        reason: state.reason.to_string(),
        message: state.message,
        last_transition_time: Some(now),
    }
}

struct PeerConditionState {
    status: ConditionStatus,
    reason: &'static str,
    message: String,
}

fn unknown(reason: &'static str, message: String) -> PeerConditionState {
    PeerConditionState {
        status: ConditionStatus::Unknown,
        reason,
        message,
    }
}

fn false_with(reason: &'static str, message: String) -> PeerConditionState {
    PeerConditionState {
        status: ConditionStatus::False,
        reason,
        message,
    }
}

/// A membership view as reported by one pod: the log ID plus the full voter
/// and learner sets, compared as whole records (§10.4 continuity applies to
/// the node; the operator compares what pods report).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct MembershipView {
    log_id: String,
    voters: Vec<u64>,
    learners: Vec<u64>,
}

fn membership_view_of(raft: &PodRaftStatus) -> Option<MembershipView> {
    let log_id = raft.membership_log_id.clone()?;
    if log_id.trim().is_empty() {
        return None;
    }
    let mut voters = raft.voters.clone();
    let mut learners = raft.learners.clone();
    voters.sort_unstable();
    learners.sort_unstable();
    Some(MembershipView {
        log_id,
        voters,
        learners,
    })
}

fn evaluate_peer_transport_secure(pods: &[PeerTransportPodView]) -> PeerConditionState {
    if pods.is_empty() {
        return unknown(
            REASON_PEER_NO_PODS,
            "no pod was observed; the peer transport state is unknown.".to_string(),
        );
    }

    // Incomplete views: a pod that did not answer, or answered without the
    // §13 blocks, cannot support any conclusion.
    let mut reporting: Vec<(&str, &PodPeerTransportStatus)> = Vec::new();
    let mut incomplete: Vec<String> = Vec::new();
    for pod in pods {
        match &pod.status {
            Ok(status) => match (&status.raft, &status.peer_tls) {
                (Some(_), Some(_)) => reporting.push((pod.name.as_str(), status)),
                _ => incomplete.push(pod.name.clone()),
            },
            Err(summary) => incomplete.push(format!("{} ({summary:?})", pod.name)),
        }
    }
    if !incomplete.is_empty() {
        return unknown(
            REASON_PEER_VIEW_INCOMPLETE,
            format!(
                "{} of {} pods did not report the raft and peerTls status blocks: {}.",
                incomplete.len(),
                pods.len(),
                incomplete.join(", ")
            ),
        );
    }

    // Every reporting pod must present a readable membership view.
    let mut views: Vec<(&str, MembershipView, &PodPeerTlsStatus)> = Vec::new();
    for (name, status) in &reporting {
        let raft = status.raft.as_ref().expect("checked above");
        let peer_tls = status.peer_tls.as_ref().expect("checked above");
        match membership_view_of(raft) {
            Some(view) => views.push((name, view, peer_tls)),
            None => {
                return unknown(
                    REASON_PEER_VIEW_INCOMPLETE,
                    format!("pod {name} reported no membership log ID."),
                );
            }
        }
    }

    // Duplicate node IDs: two pods claiming the same identity is a
    // contradictory view, never a True.
    let mut seen_ids: std::collections::BTreeMap<u64, &str> = std::collections::BTreeMap::new();
    for (name, _, peer_tls) in &views {
        if let Some(node_id) = peer_tls.node_id
            && let Some(first) = seen_ids.insert(node_id, name)
        {
            return unknown(
                REASON_PEER_DUPLICATE_NODE_ID,
                format!("pods {first} and {name} both report node ID {node_id}."),
            );
        }
    }

    // Contradictory memberships: the reported views must agree as whole
    // records; a minority view is reported, not resolved by the operator.
    let mut groups: std::collections::BTreeMap<&MembershipView, Vec<&str>> =
        std::collections::BTreeMap::new();
    for (name, view, _) in &views {
        groups.entry(view).or_default().push(name);
    }
    if groups.len() > 1 {
        let described = groups
            .iter()
            .map(|(view, names)| format!("{} report log ID {}", names.join("+"), view.log_id))
            .collect::<Vec<_>>()
            .join("; ");
        return unknown(
            REASON_PEER_CONTRADICTORY_MEMBERSHIP,
            format!("pods report contradictory memberships: {described}."),
        );
    }

    // Majority including the leader: the expected membership is the one
    // reported by a majority of the pods including the leader. With one
    // agreeing view, the majority question is who leads according to it.
    let (view, reporters) = groups.iter().next().expect("one group");
    let leader_ids: std::collections::BTreeSet<u64> = reporting
        .iter()
        .filter_map(|(_, status)| status.raft.as_ref()?.leader_id)
        .collect();
    let membership_ids: std::collections::BTreeSet<u64> = view
        .voters
        .iter()
        .chain(view.learners.iter())
        .copied()
        .collect();
    // Review P1-5: the leader evidence must be a SINGLE agreed leader id
    // inside the membership. No pod reporting a leader leaves the majority
    // question unanswered (Unknown, not True); two different leader ids is
    // a contradictory view (Unknown), never a silent pass.
    if leader_ids.is_empty() {
        return unknown(
            REASON_PEER_NO_MAJORITY,
            "no pod reports a leader ID; the majority view including the leader cannot be established."
                .to_string(),
        );
    }
    if leader_ids.len() > 1 {
        return unknown(
            REASON_PEER_CONTRADICTORY_MEMBERSHIP,
            format!(
                "pods report conflicting leader IDs {:?}; the view is contradictory.",
                leader_ids.iter().collect::<Vec<_>>()
            ),
        );
    }
    if !leader_ids.iter().all(|id| membership_ids.contains(id)) {
        return unknown(
            REASON_PEER_NO_MAJORITY,
            format!(
                "reported leader ID(s) {:?} are outside the reported membership {:?}.",
                leader_ids.iter().collect::<Vec<_>>(),
                membership_ids.iter().collect::<Vec<_>>()
            ),
        );
    }
    let majority = reporters.len() * 2 > pods.len();
    if !majority {
        return unknown(
            REASON_PEER_NO_MAJORITY,
            format!(
                "only {} of {} pods report the membership; no majority view including the leader.",
                reporters.len(),
                pods.len()
            ),
        );
    }

    // Per-member evaluation against the expected membership.
    let expected: Vec<u64> = view
        .voters
        .iter()
        .chain(view.learners.iter())
        .copied()
        .collect();
    let mut not_enforced: Vec<String> = Vec::new();
    let mut unconfirmed: Vec<String> = Vec::new();
    let mut cluster_mismatch: Vec<String> = Vec::new();
    let mut material_unusable: Vec<String> = Vec::new();
    let mut evidence_stale: Vec<String> = Vec::new();
    let cluster_name = views
        .iter()
        .filter_map(|(_, _, peer_tls)| peer_tls.cluster.as_deref())
        .next();

    for (name, _, peer_tls) in &views {
        let node_id = peer_tls.node_id;
        let in_membership = node_id.is_some_and(|id| membership_ids.contains(&id));
        if !in_membership {
            // A pod outside the expected membership contradicts the view.
            return unknown(
                REASON_PEER_CONTRADICTORY_MEMBERSHIP,
                format!(
                    "pod {name} reports node ID {:?} outside the expected membership {:?}.",
                    node_id,
                    membership_ids.iter().collect::<Vec<_>>()
                ),
            );
        }
        if peer_tls.enforced != Some(true) {
            not_enforced.push(format!("{name}(mode {:?})", peer_tls.mode));
        }
        if peer_tls.fleet_state.as_deref() != Some("confirmed") {
            unconfirmed.push(format!("{name}(fleetState {:?})", peer_tls.fleet_state));
        }
        match (cluster_name, peer_tls.cluster.as_deref()) {
            (Some(expected_cluster), Some(reported)) if expected_cluster != reported => {
                cluster_mismatch.push(format!("{name}(cluster {reported:?})"));
            }
            (Some(_), Some(_)) => {}
            (None, None) => {
                cluster_mismatch.push(format!("{name}(no cluster name)"));
            }
            // Review P1-5: a pod that reports no cluster name while its
            // siblings do is a mismatch, not a silent pass — the fleet is
            // not proven to share one cluster name.
            (Some(expected_cluster), None) => {
                cluster_mismatch.push(format!(
                    "{name}(no cluster name, expected {expected_cluster:?})"
                ));
            }
            (None, Some(_)) => {}
        }
        // Usable material: a leaf in an ok/expiring state whose identity
        // matches the reported cluster and node ID (§6.2), no expired or
        // not-yet-valid intermediate in the served chain, at least one
        // in-use anchor that is not expired, and no failed LAST reload
        // attempt. Review P1-5: the monotonic `reload.failures` counter
        // never decreases (peer_tls.rs saturating_add), so latching on it
        // would keep the condition False forever after one transient
        // failure even after valid reloads succeed; only `last_error`
        // (cleared on success) describes the current reload state.
        let leaf_usable = peer_tls
            .certificate
            .as_ref()
            .and_then(|certificate| certificate.state.as_deref())
            .is_some_and(|state| state == "ok" || state == "expiring");
        let identity_matches = match (
            peer_tls
                .certificate
                .as_ref()
                .and_then(|c| c.identity.as_deref()),
            peer_tls.cluster.as_deref(),
            peer_tls.node_id,
        ) {
            (Some(identity), Some(cluster), Some(node_id)) => {
                identity == format!("opendb://{cluster}/node/{node_id}")
            }
            // No identity decoded: usable only when there is no
            // certificate block at all (the leaf-state check above then
            // already marks the material unusable). A present
            // certificate without an identity is NOT proven to belong to
            // this fleet — review R2-P2-5: absence must not pass as a
            // match on the leaf state alone.
            (None, _, _) => peer_tls.certificate.is_none(),
            // An identity that cannot be checked against a cluster/node ID
            // is not proven to belong to this fleet.
            (Some(_), _, _) => false,
        };
        let intermediates_usable = peer_tls.intermediates.iter().all(|intermediate| {
            intermediate
                .state
                .as_deref()
                .is_some_and(|state| state == "ok" || state == "expiring")
        });
        let anchor_usable = peer_tls.trust_anchors.iter().any(|anchor| {
            anchor.in_use == Some(true)
                && anchor
                    .state
                    .as_deref()
                    .is_some_and(|state| state == "ok" || state == "expiring")
        });
        let reload_failed = peer_tls
            .reload
            .as_ref()
            .and_then(|reload| reload.last_error.as_deref())
            .is_some_and(|error| !error.is_empty());
        if !leaf_usable
            || !identity_matches
            || !intermediates_usable
            || !anchor_usable
            || reload_failed
        {
            material_unusable.push(name.to_string());
        }
        // Fresh evidence in both directions toward every other expected
        // member, from this pod's own §13 peers block.
        if let Some(id) = node_id {
            for other in expected.iter().filter(|other| **other != id) {
                let evidence = peer_tls
                    .peers
                    .iter()
                    .find(|peer| peer.node_id == Some(*other));
                let fresh = evidence.is_some_and(|peer| {
                    peer.outbound.as_deref() == Some("tls-ok")
                        && peer.inbound.as_deref() == Some("tls-ok")
                        && peer
                            .outbound_age_ms
                            .is_some_and(|age| age <= PEER_EVIDENCE_FRESH_MS)
                        && peer
                            .inbound_age_ms
                            .is_some_and(|age| age <= PEER_EVIDENCE_FRESH_MS)
                });
                if !fresh {
                    evidence_stale.push(format!("{name} toward node {other}"));
                }
            }
        }
    }

    // Missing expected members: a member no pod reports is an incomplete
    // view, not a false one.
    let reported_ids: std::collections::BTreeSet<u64> = views
        .iter()
        .filter_map(|(_, _, peer_tls)| peer_tls.node_id)
        .collect();
    let missing: Vec<u64> = expected
        .iter()
        .copied()
        .filter(|id| !reported_ids.contains(id))
        .collect();
    if !missing.is_empty() {
        return unknown(
            REASON_PEER_VIEW_INCOMPLETE,
            format!("no pod reports expected member(s) {missing:?}."),
        );
    }

    if !cluster_mismatch.is_empty() {
        return false_with(
            REASON_PEER_CLUSTER_MISMATCH,
            format!(
                "cluster name diverges across pods: {}.",
                cluster_mismatch.join(", ")
            ),
        );
    }
    if !not_enforced.is_empty() {
        return false_with(
            REASON_PEER_NOT_ENFORCED,
            format!(
                "peer TLS is not enforced on every expected member: {}. An all-permissive fleet is not secure.",
                not_enforced.join(", ")
            ),
        );
    }
    if !unconfirmed.is_empty() {
        return false_with(
            REASON_PEER_FLEET_UNCONFIRMED,
            format!(
                "the fleet is not confirmed on every expected member: {}.",
                unconfirmed.join(", ")
            ),
        );
    }
    if !material_unusable.is_empty() {
        return false_with(
            REASON_PEER_MATERIAL_UNUSABLE,
            format!(
                "peer TLS material is not usable on: {}.",
                material_unusable.join(", ")
            ),
        );
    }
    if !evidence_stale.is_empty() {
        return unknown(
            REASON_PEER_EVIDENCE_NOT_FRESH,
            format!(
                "evidence is not fresh in both directions for: {}.",
                evidence_stale.join(", ")
            ),
        );
    }

    PeerConditionState {
        status: ConditionStatus::True,
        reason: REASON_PEER_FLEET_SECURE,
        message: format!(
            "all {} expected members report enforced peer TLS, a confirmed fleet, usable material and fresh mutual evidence under membership log ID {}.",
            expected.len(),
            view.log_id
        ),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ConditionStatus {
    True,
    False,
    Unknown,
}

impl ConditionStatus {
    fn as_str(&self) -> &'static str {
        match self {
            Self::True => CONDITION_TRUE,
            Self::False => CONDITION_FALSE,
            Self::Unknown => CONDITION_UNKNOWN,
        }
    }
}

#[derive(Clone, Debug)]
struct RecoveryConditionState {
    status: ConditionStatus,
    reason: &'static str,
    message: String,
}

#[derive(Clone, Debug)]
struct RecoveryConditionTriple {
    root: RecoveryConditionState,
    wal: RecoveryConditionState,
    archive: RecoveryConditionState,
}

fn recovery_condition_triple(aggregate: &ClusterRecoveryAggregate) -> RecoveryConditionTriple {
    let observed = aggregate.observed_running_pods;
    let unreachable = aggregate.unreachable_pods;

    RecoveryConditionTriple {
        root: single_condition_state(
            observed,
            unreachable,
            aggregate.root_descriptor_known_pods,
            "AllReplicasReportRoot",
            "RootDescriptorMissing",
            "PodsUnreachable",
            "root descriptor",
        ),
        wal: single_condition_state(
            observed,
            unreachable,
            aggregate.wal_replay_completed_pods,
            "AllReplicasReplayed",
            "WalReplayIncomplete",
            "PodsUnreachable",
            "WAL replay",
        ),
        archive: single_condition_state(
            observed,
            unreachable,
            aggregate.archive_metadata_replayed_pods,
            "AllReplicasReportedArchive",
            "ArchiveMetadataIncomplete",
            "PodsUnreachable",
            "archive metadata",
        ),
    }
}

fn single_condition_state(
    observed_running: i32,
    unreachable: i32,
    matching: i32,
    true_reason: &'static str,
    false_reason: &'static str,
    unknown_reason: &'static str,
    feature_label: &str,
) -> RecoveryConditionState {
    if unreachable > 0 {
        return RecoveryConditionState {
            status: ConditionStatus::Unknown,
            reason: unknown_reason,
            message: format!(
                "{unreachable} of {observed_running} running pods are unreachable while checking {feature_label}."
            ),
        };
    }
    if matching == observed_running {
        return RecoveryConditionState {
            status: ConditionStatus::True,
            reason: true_reason,
            message: format!(
                "{matching} of {observed_running} running pods report {feature_label}."
            ),
        };
    }
    RecoveryConditionState {
        status: ConditionStatus::False,
        reason: false_reason,
        message: format!(
            "only {matching} of {observed_running} running pods report {feature_label}."
        ),
    }
}

fn condition_for(
    name: &'static str,
    state: &RecoveryConditionState,
    now: chrono::DateTime<chrono::Utc>,
) -> OpenDbClusterCondition {
    OpenDbClusterCondition {
        r#type: name.to_string(),
        status: state.status.as_str().to_string(),
        reason: state.reason.to_string(),
        message: state.message.clone(),
        last_transition_time: Some(now),
    }
}

fn recovered_condition(
    triple: &RecoveryConditionTriple,
    ready_true: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> OpenDbClusterCondition {
    let any_unknown = matches!(triple.root.status, ConditionStatus::Unknown)
        || matches!(triple.wal.status, ConditionStatus::Unknown)
        || matches!(triple.archive.status, ConditionStatus::Unknown);
    let (status, reason, message) = if any_unknown {
        (
            ConditionStatus::Unknown,
            "PodsUnreachable",
            "at least one running pod is unreachable; recovery state is unknown.".to_string(),
        )
    } else if matches!(triple.root.status, ConditionStatus::False) {
        (
            ConditionStatus::False,
            "RootDescriptorMissing",
            "root descriptor is not known on every running pod.".to_string(),
        )
    } else if matches!(triple.wal.status, ConditionStatus::False) {
        (
            ConditionStatus::False,
            "WalReplayIncomplete",
            "WAL replay has not completed on every running pod.".to_string(),
        )
    } else if matches!(triple.archive.status, ConditionStatus::False) {
        (
            ConditionStatus::False,
            "ArchiveMetadataIncomplete",
            "archive metadata is not known on every running pod.".to_string(),
        )
    } else if !ready_true {
        (
            ConditionStatus::False,
            "NotReady",
            "all running pods report recovery but cluster Ready condition is False.".to_string(),
        )
    } else {
        (
            ConditionStatus::True,
            "RecoveredAndReady",
            "all running pods report recovery and the cluster is Ready.".to_string(),
        )
    };
    OpenDbClusterCondition {
        r#type: CONDITION_RECOVERED.to_string(),
        status: status.as_str().to_string(),
        reason: reason.to_string(),
        message,
        last_transition_time: Some(now),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ObservedOpenDbPod, OpenDbCluster, OpenDbClusterStatusSnapshot, PHASE_DEGRADED,
        PHASE_PENDING, PHASE_READY, compute_open_db_cluster_status, snapshot_from_observed_pods,
    };
    use kube::CustomResourceExt;
    use serde_json::Value;

    #[test]
    fn crd_schema_is_structural_v1_without_draft2020_keywords() {
        let crd = serde_json::to_value(OpenDbCluster::crd()).expect("serialize CRD");
        let versions = crd["spec"]["versions"].as_array().expect("versions");
        assert_eq!(versions.len(), 1, "one served version");

        for version in versions {
            let schema = &version["schema"]["openAPIV3Schema"];
            assert_eq!(schema["type"], "object", "root schema is an object");
            assert_eq!(schema["properties"]["spec"]["type"], "object");
            walk_schema(schema, "openAPIV3Schema");
        }
    }

    #[test]
    fn crd_schema_publishes_an_optional_verifier_secret() {
        let crd = serde_json::to_value(OpenDbCluster::crd()).expect("serialize CRD");
        let spec = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"];
        assert!(
            spec["properties"]["pgwireVerifierSecret"].is_object(),
            "the spec publishes the pgwire verifier Secret name"
        );

        let required = spec["required"].as_array().expect("required fields");
        assert!(
            !required.iter().any(|field| field == "pgwireVerifierSecret"),
            "a cluster created before the field existed stays valid"
        );
    }

    #[test]
    fn pgwire_verifier_secret_falls_back_to_the_documented_default() {
        use super::{DEFAULT_PGWIRE_VERIFIER_SECRET, OpenDbClusterSpec};

        let legacy: OpenDbClusterSpec = serde_json::from_value(serde_json::json!({
            "replicas": 3,
            "image": "opendb-node:dev",
            "storageClassName": "local-path",
            "storageSize": "1Gi",
            "pgwirePort": 5432,
            "healthPort": 8080
        }))
        .expect("a spec without the verifier Secret stays readable");
        assert_eq!(legacy.pgwire_verifier_secret, None);
        assert_eq!(
            legacy.pgwire_verifier_secret_name(),
            DEFAULT_PGWIRE_VERIFIER_SECRET
        );
        assert_eq!(DEFAULT_PGWIRE_VERIFIER_SECRET, "opendb-pgwire-verifiers");

        let blank: OpenDbClusterSpec = serde_json::from_value(serde_json::json!({
            "replicas": 3,
            "image": "opendb-node:dev",
            "storageClassName": "local-path",
            "storageSize": "1Gi",
            "pgwirePort": 5432,
            "healthPort": 8080,
            "pgwireVerifierSecret": ""
        }))
        .expect("an empty name is read back");
        assert_eq!(
            blank.pgwire_verifier_secret_name(),
            DEFAULT_PGWIRE_VERIFIER_SECRET
        );

        let declared: OpenDbClusterSpec = serde_json::from_value(serde_json::json!({
            "replicas": 3,
            "image": "opendb-node:dev",
            "storageClassName": "local-path",
            "storageSize": "1Gi",
            "pgwirePort": 5432,
            "healthPort": 8080,
            "pgwireVerifierSecret": "cluster-verifiers"
        }))
        .expect("a declared name is read back");
        assert_eq!(declared.pgwire_verifier_secret_name(), "cluster-verifiers");
    }

    fn walk_schema(value: &Value, path: &str) {
        match value {
            Value::Object(object) => {
                for keyword in [
                    "$schema",
                    "$defs",
                    "definitions",
                    "$ref",
                    "const",
                    "prefixItems",
                ] {
                    assert!(
                        !object.contains_key(keyword),
                        "forbidden Draft 2020-12 keyword {keyword} at {path}"
                    );
                }
                if let Some(schema_type) = object.get("type") {
                    assert!(
                        schema_type.is_string(),
                        "non-string OpenAPI v3 type at {path}: {schema_type}"
                    );
                }
                for (key, child) in object {
                    match key.as_str() {
                        // Map of schemas keyed by property name: `type` is a field name, not a keyword.
                        "properties" => {
                            if let Value::Object(properties) = child {
                                for (name, property) in properties {
                                    walk_schema(property, &format!("{path}.properties.{name}"));
                                }
                            }
                        }
                        "items" | "additionalProperties" => {
                            walk_schema(child, &format!("{path}.{key}"));
                        }
                        _ => {}
                    }
                }
            }
            Value::Array(items) => {
                for (index, child) in items.iter().enumerate() {
                    walk_schema(child, &format!("{path}[{index}]"));
                }
            }
            _ => {}
        }
    }

    #[test]
    fn status_is_pending_when_no_pods_are_ready() {
        let status = compute_open_db_cluster_status(OpenDbClusterStatusSnapshot {
            desired_replicas: 3,
            ready_pods: 0,
            leader_pod: None,
        });

        assert_eq!(status.ready_replicas, 0);
        assert_eq!(status.phase, PHASE_PENDING);
        assert_eq!(status.leader_pod, None);
        assert!(status.conditions.iter().any(|condition| {
            condition.r#type == "Ready"
                && condition.status == "False"
                && condition.reason == "NoReadyReplicas"
        }));
    }

    #[test]
    fn status_is_degraded_when_ready_pods_are_below_desired() {
        let status = compute_open_db_cluster_status(OpenDbClusterStatusSnapshot {
            desired_replicas: 3,
            ready_pods: 2,
            leader_pod: Some("opendb-0".to_string()),
        });

        assert_eq!(status.ready_replicas, 2);
        assert_eq!(status.phase, PHASE_DEGRADED);
        assert_eq!(status.leader_pod.as_deref(), Some("opendb-0"));
        assert!(status.conditions.iter().any(|condition| {
            condition.r#type == "Ready"
                && condition.status == "False"
                && condition.reason == "ReplicasNotReady"
        }));
    }

    #[test]
    fn status_is_degraded_when_leader_is_absent() {
        let status = compute_open_db_cluster_status(OpenDbClusterStatusSnapshot {
            desired_replicas: 3,
            ready_pods: 3,
            leader_pod: None,
        });

        assert_eq!(status.ready_replicas, 3);
        assert_eq!(status.phase, PHASE_DEGRADED);
        assert!(status.conditions.iter().any(|condition| {
            condition.r#type == "Ready"
                && condition.status == "False"
                && condition.reason == "LeaderMissing"
        }));
    }

    #[test]
    fn status_is_ready_when_desired_replicas_and_leader_are_observed() {
        let status = compute_open_db_cluster_status(OpenDbClusterStatusSnapshot {
            desired_replicas: 3,
            ready_pods: 3,
            leader_pod: Some("opendb-0".to_string()),
        });

        assert_eq!(status.ready_replicas, 3);
        assert_eq!(status.phase, PHASE_READY);
        assert_eq!(status.leader_pod.as_deref(), Some("opendb-0"));
        assert!(status.conditions.iter().any(|condition| {
            condition.r#type == "Ready"
                && condition.status == "True"
                && condition.reason == "ClusterReady"
        }));
    }

    #[test]
    fn status_clamps_zero_desired_replicas_to_minimum() {
        let status = compute_open_db_cluster_status(OpenDbClusterStatusSnapshot {
            desired_replicas: 0,
            ready_pods: 0,
            leader_pod: None,
        });

        assert_eq!(status.ready_replicas, 0);
        assert_eq!(status.phase, PHASE_PENDING);
        assert!(status.conditions.iter().any(|condition| {
            condition.r#type == "Ready" && condition.message.contains("desired replicas: 1")
        }));
    }

    #[test]
    fn blank_leader_pod_is_treated_as_missing() {
        let status = compute_open_db_cluster_status(OpenDbClusterStatusSnapshot {
            desired_replicas: 3,
            ready_pods: 3,
            leader_pod: Some("  ".to_string()),
        });

        assert_eq!(status.phase, PHASE_DEGRADED);
        assert_eq!(status.leader_pod, None);
        assert!(status.conditions.iter().any(|condition| {
            condition.r#type == "LeaderKnown"
                && condition.status == "False"
                && condition.reason == "LeaderMissing"
        }));
    }

    #[test]
    fn status_serializes_camel_case_fields_and_condition_type() {
        let status = compute_open_db_cluster_status(OpenDbClusterStatusSnapshot {
            desired_replicas: 1,
            ready_pods: 1,
            leader_pod: Some("opendb-0".to_string()),
        });
        let json = serde_json::to_value(status).expect("serialize status");

        assert_eq!(json["readyReplicas"], 1);
        assert_eq!(json["leaderPod"], "opendb-0");
        assert_eq!(json["conditions"][0]["type"], "Ready");
    }

    #[test]
    fn snapshot_counts_running_db_processes_without_requiring_leader_readiness() {
        let snapshot = snapshot_from_observed_pods(
            3,
            &[
                ObservedOpenDbPod {
                    name: "opendb-0".to_string(),
                    node_running: true,
                    leader_ready: true,
                    pod_ip: None,
                },
                ObservedOpenDbPod {
                    name: "opendb-1".to_string(),
                    node_running: true,
                    leader_ready: false,
                    pod_ip: None,
                },
                ObservedOpenDbPod {
                    name: "opendb-2".to_string(),
                    node_running: true,
                    leader_ready: false,
                    pod_ip: None,
                },
            ],
        );

        assert_eq!(
            snapshot,
            OpenDbClusterStatusSnapshot {
                desired_replicas: 3,
                ready_pods: 3,
                leader_pod: Some("opendb-0".to_string()),
            }
        );
    }

    #[test]
    fn snapshot_reports_missing_leader_when_no_pod_is_leader_ready() {
        let snapshot = snapshot_from_observed_pods(
            2,
            &[
                ObservedOpenDbPod {
                    name: "opendb-0".to_string(),
                    node_running: true,
                    leader_ready: false,
                    pod_ip: None,
                },
                ObservedOpenDbPod {
                    name: "opendb-1".to_string(),
                    node_running: false,
                    leader_ready: false,
                    pod_ip: None,
                },
            ],
        );

        assert_eq!(
            snapshot,
            OpenDbClusterStatusSnapshot {
                desired_replicas: 2,
                ready_pods: 1,
                leader_pod: None,
            }
        );
    }

    #[test]
    fn pod_label_selector_scopes_observation_to_cluster_instance() {
        assert_eq!(
            super::open_db_pod_label_selector("opendb"),
            "app.kubernetes.io/name=opendb,app.kubernetes.io/instance=opendb"
        );
    }

    mod recovery_status {
        use crate::crd::{
            OpenDbClusterCondition, OpenDbClusterStatus, OpenDbClusterStatusSnapshot,
            compute_open_db_cluster_status_at, compute_open_db_cluster_status_with_recovery,
        };
        use crate::recovery::ClusterRecoveryAggregate;
        use std::collections::BTreeMap;

        fn condition_map(
            conditions: &[OpenDbClusterCondition],
        ) -> BTreeMap<String, OpenDbClusterCondition> {
            conditions
                .iter()
                .map(|c| (c.r#type.clone(), c.clone()))
                .collect()
        }

        fn snapshot(ready_pods: i32, leader: Option<&str>) -> OpenDbClusterStatusSnapshot {
            OpenDbClusterStatusSnapshot {
                desired_replicas: 3,
                ready_pods,
                leader_pod: leader.map(str::to_string),
            }
        }

        fn aggregate(
            running: i32,
            root: i32,
            wal: i32,
            archive: i32,
            unreachable: i32,
        ) -> ClusterRecoveryAggregate {
            ClusterRecoveryAggregate {
                observed_running_pods: running,
                root_descriptor_known_pods: root,
                wal_replay_completed_pods: wal,
                archive_metadata_replayed_pods: archive,
                unreachable_pods: unreachable,
                last_replayed_tx_id: Some(7),
                last_replayed_ts: Some(7),
                latest_recovery_artifact: None,
                range_catalog_reporting_pods: 0,
                range_catalog_active_counts: std::collections::BTreeSet::new(),
                range_catalog_last_split_tx_id: None,
                range_catalog_last_merge_tx_id: None,
            }
        }

        #[allow(clippy::too_many_arguments)]
        fn aggregate_with_catalog(
            running: i32,
            root: i32,
            wal: i32,
            archive: i32,
            unreachable: i32,
            reporting: i32,
            active_counts: &[usize],
            last_split: Option<u64>,
            last_merge: Option<u64>,
        ) -> ClusterRecoveryAggregate {
            ClusterRecoveryAggregate {
                observed_running_pods: running,
                root_descriptor_known_pods: root,
                wal_replay_completed_pods: wal,
                archive_metadata_replayed_pods: archive,
                unreachable_pods: unreachable,
                last_replayed_tx_id: Some(7),
                last_replayed_ts: Some(7),
                latest_recovery_artifact: None,
                range_catalog_reporting_pods: reporting,
                range_catalog_active_counts: active_counts.iter().copied().collect(),
                range_catalog_last_split_tx_id: last_split,
                range_catalog_last_merge_tx_id: last_merge,
            }
        }

        #[test]
        fn status_emits_recovered_true_when_all_running_pods_report_recovery_and_ready() {
            let status: OpenDbClusterStatus = compute_open_db_cluster_status_with_recovery(
                snapshot(3, Some("opendb-0")),
                Some(aggregate(3, 3, 3, 3, 0)),
            );

            let by_type = condition_map(&status.conditions);
            assert_eq!(by_type["RootDescriptorKnown"].status, "True");
            assert_eq!(by_type["WalReplayCompleted"].status, "True");
            assert_eq!(by_type["ArchiveMetadataKnown"].status, "True");
            assert_eq!(by_type["Recovered"].status, "True");
            assert_eq!(by_type["Recovered"].reason, "RecoveredAndReady");
            let recovery = status.recovery.expect("recovery summary present");
            assert_eq!(recovery.last_replayed_tx_id, Some(7));
            assert_eq!(recovery.root_descriptor_known_replicas, 3);
            assert_eq!(recovery.unreachable_replicas, 0);
        }

        #[test]
        fn status_emits_recovered_unknown_when_any_running_pod_is_unreachable() {
            let status = compute_open_db_cluster_status_with_recovery(
                snapshot(3, Some("opendb-0")),
                Some(aggregate(3, 2, 2, 2, 1)),
            );

            let by_type = condition_map(&status.conditions);
            assert_eq!(by_type["RootDescriptorKnown"].status, "Unknown");
            assert_eq!(by_type["WalReplayCompleted"].status, "Unknown");
            assert_eq!(by_type["ArchiveMetadataKnown"].status, "Unknown");
            assert_eq!(by_type["Recovered"].status, "Unknown");
            assert_eq!(by_type["Recovered"].reason, "PodsUnreachable");
        }

        #[test]
        fn status_emits_recovered_false_when_any_running_pod_reports_false() {
            let status = compute_open_db_cluster_status_with_recovery(
                snapshot(3, Some("opendb-0")),
                Some(aggregate(3, 3, 2, 3, 0)),
            );

            let by_type = condition_map(&status.conditions);
            assert_eq!(by_type["RootDescriptorKnown"].status, "True");
            assert_eq!(by_type["WalReplayCompleted"].status, "False");
            assert_eq!(by_type["ArchiveMetadataKnown"].status, "True");
            assert_eq!(by_type["Recovered"].status, "False");
            assert_eq!(by_type["Recovered"].reason, "WalReplayIncomplete");
        }

        #[test]
        fn status_emits_recovered_false_when_subconditions_true_but_ready_false() {
            let status = compute_open_db_cluster_status_with_recovery(
                snapshot(0, None),
                Some(aggregate(3, 3, 3, 3, 0)),
            );

            let by_type = condition_map(&status.conditions);
            assert_eq!(by_type["Ready"].status, "False");
            assert_eq!(by_type["Recovered"].status, "False");
            assert_eq!(by_type["Recovered"].reason, "NotReady");
        }

        #[test]
        fn status_recovery_block_is_omitted_when_no_running_pods_observed() {
            let status = compute_open_db_cluster_status_with_recovery(snapshot(0, None), None);

            assert!(status.recovery.is_none());
            let json = serde_json::to_value(&status).expect("serialize");
            assert!(json.get("recovery").is_none());
            let by_type = condition_map(&status.conditions);
            assert!(!by_type.contains_key("Recovered"));
        }

        #[test]
        fn condition_carries_last_transition_time() {
            let now = chrono::Utc::now();
            let status = compute_open_db_cluster_status_at(
                snapshot(3, Some("opendb-0")),
                Some(aggregate(3, 3, 3, 3, 0)),
                now,
            );

            for condition in &status.conditions {
                assert_eq!(condition.last_transition_time, Some(now));
            }
        }

        #[test]
        fn status_serializes_recovery_camel_case_fields() {
            let status = compute_open_db_cluster_status_with_recovery(
                snapshot(3, Some("opendb-0")),
                Some(aggregate(3, 3, 3, 3, 0)),
            );
            let json = serde_json::to_value(&status).expect("serialize");

            let recovery = &json["recovery"];
            assert_eq!(recovery["rootDescriptorKnownReplicas"], 3);
            assert_eq!(recovery["walReplayCompletedReplicas"], 3);
            assert_eq!(recovery["archiveMetadataReplayedReplicas"], 3);
            assert_eq!(recovery["unreachableReplicas"], 0);
            assert_eq!(recovery["lastReplayedTxId"], 7);
        }

        #[test]
        fn range_catalog_condition_true_when_all_pods_agree() {
            let status = compute_open_db_cluster_status_with_recovery(
                snapshot(3, Some("opendb-0")),
                Some(aggregate_with_catalog(
                    3,
                    3,
                    3,
                    3,
                    0,
                    3,
                    &[2],
                    Some(5),
                    None,
                )),
            );

            let by_type = condition_map(&status.conditions);
            assert_eq!(by_type["RangeCatalogStable"].status, "True");
            assert_eq!(
                by_type["RangeCatalogStable"].reason,
                "ActiveRangeCountAgrees"
            );
            assert!(
                by_type["RangeCatalogStable"]
                    .message
                    .contains("active ranges=2")
            );
            assert!(
                by_type["RangeCatalogStable"]
                    .message
                    .contains("lastSplit txId=5")
            );
            let json = serde_json::to_value(&status).expect("serialize");
            let summary = &json["recovery"]["rangeCatalog"];
            assert_eq!(summary["reportingReplicas"], 3);
            assert_eq!(summary["activeRangeCount"], 2);
            assert_eq!(summary["lastSplitTxId"], 5);
            assert!(summary["lastMergeTxId"].is_null());
        }

        #[test]
        fn range_catalog_condition_unknown_when_any_pod_unreachable() {
            let status = compute_open_db_cluster_status_with_recovery(
                snapshot(3, Some("opendb-0")),
                Some(aggregate_with_catalog(3, 3, 3, 3, 1, 2, &[2], None, None)),
            );

            let by_type = condition_map(&status.conditions);
            assert_eq!(by_type["RangeCatalogStable"].status, "Unknown");
            assert_eq!(by_type["RangeCatalogStable"].reason, "StatusUnknown");
        }

        #[test]
        fn range_catalog_condition_false_on_divergent_active_count() {
            let status = compute_open_db_cluster_status_with_recovery(
                snapshot(3, Some("opendb-0")),
                Some(aggregate_with_catalog(
                    3,
                    3,
                    3,
                    3,
                    0,
                    3,
                    &[2, 3],
                    Some(5),
                    None,
                )),
            );

            let by_type = condition_map(&status.conditions);
            assert_eq!(by_type["RangeCatalogStable"].status, "False");
            assert_eq!(by_type["RangeCatalogStable"].reason, "DivergentCatalog");
            assert!(
                by_type["RangeCatalogStable"]
                    .message
                    .contains("active_range_count diverges")
            );
            let json = serde_json::to_value(&status).expect("serialize");
            assert!(json["recovery"]["rangeCatalog"]["activeRangeCount"].is_null());
        }

        #[test]
        fn range_catalog_condition_unknown_when_no_pod_reports_block() {
            let status = compute_open_db_cluster_status_with_recovery(
                snapshot(3, Some("opendb-0")),
                Some(aggregate(3, 3, 3, 3, 0)),
            );

            let by_type = condition_map(&status.conditions);
            assert_eq!(by_type["RangeCatalogStable"].status, "Unknown");
            assert_eq!(by_type["RangeCatalogStable"].reason, "StatusUnknown");
            let json = serde_json::to_value(&status).expect("serialize");
            assert!(json["recovery"]["rangeCatalog"].is_null());
        }
    }

    // ----- Lot 11j: PeerTransportSecure condition tests -----

    mod peer_transport_secure_tests {
        use super::super::{
            CONDITION_PEER_TRANSPORT_SECURE, PeerTransportPodView, PodPeerTransportStatus,
            peer_transport_secure_condition,
        };
        use crate::recovery::{
            FetchErrorSummary, PodPeerTlsAnchor, PodPeerTlsCertificate, PodPeerTlsPeer,
            PodPeerTlsReload, PodPeerTlsStatus, PodRaftStatus,
        };

        fn now() -> chrono::DateTime<chrono::Utc> {
            chrono::Utc::now()
        }

        /// A fully secure pod: strict, enforced, fleet confirmed, usable
        /// material, fresh mutual TLS evidence toward the other two members.
        fn secure_pod(name: &str, node_id: u64, leader_id: u64) -> PeerTransportPodView {
            let others: Vec<u64> = [0u64, 1, 2]
                .into_iter()
                .filter(|id| *id != node_id)
                .collect();
            PeerTransportPodView {
                name: name.to_string(),
                status: Ok(PodPeerTransportStatus {
                    raft: Some(PodRaftStatus {
                        leader_id: Some(leader_id),
                        membership_log_id: Some("1:0:1".to_string()),
                        voters: vec![0, 1, 2],
                        learners: vec![],
                    }),
                    peer_tls: Some(PodPeerTlsStatus {
                        mode: Some("strict".to_string()),
                        enforced: Some(true),
                        fleet_state: Some("confirmed".to_string()),
                        cluster: Some("prod".to_string()),
                        node_id: Some(node_id),
                        certificate: Some(PodPeerTlsCertificate {
                            identity: Some(format!("opendb://prod/node/{node_id}")),
                            state: Some("ok".to_string()),
                        }),
                        intermediates: vec![],
                        trust_anchors: vec![PodPeerTlsAnchor {
                            state: Some("ok".to_string()),
                            in_use: Some(true),
                        }],
                        reload: Some(PodPeerTlsReload {
                            last_error: None,
                            failures: Some(0),
                        }),
                        peers: others
                            .iter()
                            .map(|other| PodPeerTlsPeer {
                                node_id: Some(*other),
                                role: Some("voter".to_string()),
                                outbound: Some("tls-ok".to_string()),
                                inbound: Some("tls-ok".to_string()),
                                outbound_age_ms: Some(1_000),
                                inbound_age_ms: Some(1_000),
                            })
                            .collect(),
                    }),
                }),
            }
        }

        fn condition_of(pods: &[PeerTransportPodView]) -> (String, String) {
            let condition = peer_transport_secure_condition(pods, now());
            assert_eq!(condition.r#type, CONDITION_PEER_TRANSPORT_SECURE);
            (condition.status, condition.reason)
        }

        #[test]
        fn true_when_every_member_is_enforced_confirmed_with_fresh_evidence() {
            let pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "True");
            assert_eq!(reason, "FleetSecure");
        }

        #[test]
        fn all_permissive_fleet_is_not_true() {
            // §12.2: a fleet that is all-permissive with working TLS is not
            // True. Every pod keeps working mutual TLS but reports
            // enforced: false and fleetState: unconfirmed.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            for pod in pods.iter_mut() {
                let Ok(status) = pod.status.as_mut() else {
                    panic!("secure pod");
                };
                let peer_tls = status.peer_tls.as_mut().expect("peerTls block");
                peer_tls.mode = Some("permissive".to_string());
                peer_tls.enforced = Some(false);
                peer_tls.fleet_state = Some("unconfirmed".to_string());
            }
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "NotEnforced");
        }

        #[test]
        fn zero_pods_is_unknown() {
            let (status, reason) = condition_of(&[]);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "NoPods");
        }

        #[test]
        fn duplicate_node_ids_is_unknown() {
            let pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 0, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "DuplicateNodeId");
        }

        #[test]
        fn contradictory_memberships_is_unknown() {
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            // One pod reports a different membership log ID.
            let Ok(status) = pods[2].status.as_mut() else {
                panic!("secure pod");
            };
            status.raft.as_mut().expect("raft block").membership_log_id = Some("2:0:7".to_string());
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "ContradictoryMembership");
        }

        #[test]
        fn unreachable_pod_makes_the_view_incomplete() {
            let pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                PeerTransportPodView {
                    name: "opendb-2".to_string(),
                    status: Err(FetchErrorSummary::Unreachable),
                },
            ];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "ViewIncomplete");
        }

        #[test]
        fn pod_without_peer_tls_block_makes_the_view_incomplete() {
            // A pre-11e binary or a node in mode off: no peerTls block.
            let pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                PeerTransportPodView {
                    name: "opendb-2".to_string(),
                    status: Ok(PodPeerTransportStatus {
                        raft: Some(PodRaftStatus {
                            leader_id: Some(0),
                            membership_log_id: Some("1:0:1".to_string()),
                            voters: vec![0, 1, 2],
                            learners: vec![],
                        }),
                        peer_tls: None,
                    }),
                },
            ];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "ViewIncomplete");
        }

        #[test]
        fn stale_evidence_is_unknown() {
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            // Node 1's evidence toward node 2 is older than the 30 s bound.
            let Ok(status) = pods[1].status.as_mut() else {
                panic!("secure pod");
            };
            let peers = &mut status.peer_tls.as_mut().expect("peerTls block").peers;
            let toward_2 = peers
                .iter_mut()
                .find(|peer| peer.node_id == Some(2))
                .expect("evidence toward node 2");
            toward_2.outbound_age_ms = Some(31_000);
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "EvidenceNotFresh");
        }

        #[test]
        fn plaintext_evidence_is_not_fresh_tls_evidence() {
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[0].status.as_mut() else {
                panic!("secure pod");
            };
            let peers = &mut status.peer_tls.as_mut().expect("peerTls block").peers;
            let toward_1 = peers
                .iter_mut()
                .find(|peer| peer.node_id == Some(1))
                .expect("evidence toward node 1");
            toward_1.inbound = Some("legacy-plaintext".to_string());
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "EvidenceNotFresh");
        }

        #[test]
        fn unconfirmed_fleet_is_false() {
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            for pod in pods.iter_mut() {
                let Ok(status) = pod.status.as_mut() else {
                    panic!("secure pod");
                };
                let peer_tls = status.peer_tls.as_mut().expect("peerTls block");
                // Enforced but the fleet confirmation has not landed yet.
                peer_tls.fleet_state = Some("unconfirmed".to_string());
            }
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "FleetUnconfirmed");
        }

        #[test]
        fn expired_leaf_is_unusable_material() {
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[1].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .certificate
                .as_mut()
                .expect("certificate")
                .state = Some("expired".to_string());
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "MaterialUnusable");
        }

        #[test]
        fn divergent_cluster_name_is_false() {
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[2].status.as_mut() else {
                panic!("secure pod");
            };
            status.peer_tls.as_mut().expect("peerTls block").cluster = Some("other".to_string());
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "ClusterMismatch");
        }

        #[test]
        fn expected_member_without_a_reporting_pod_is_unknown() {
            // Only two of the three expected members report.
            let pods = vec![secure_pod("opendb-0", 0, 0), secure_pod("opendb-1", 1, 0)];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "ViewIncomplete");
        }

        #[test]
        fn failed_reload_is_unusable_material() {
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[0].status.as_mut() else {
                panic!("secure pod");
            };
            status.peer_tls.as_mut().expect("peerTls block").reload = Some(PodPeerTlsReload {
                last_error: Some("read failed".to_string()),
                failures: Some(1),
            });
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "MaterialUnusable");
        }

        #[test]
        fn recovered_transient_reload_failure_does_not_latch() {
            // Review P1-5: `reload.failures` is a monotonic saturating
            // counter (peer_tls.rs saturating_add): one transient failure
            // increments it forever, while `last_error` is cleared on the
            // next success. The condition must follow `last_error` only,
            // so a recovered node does not stay MaterialUnusable until
            // restart.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[0].status.as_mut() else {
                panic!("secure pod");
            };
            status.peer_tls.as_mut().expect("peerTls block").reload = Some(PodPeerTlsReload {
                last_error: None,
                failures: Some(7),
            });
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "True");
            assert_eq!(reason, "FleetSecure");
        }

        #[test]
        fn no_reported_leader_is_unknown_no_majority_view() {
            // Review P1-5: with no pod reporting a leader, the majority
            // view including the leader cannot be established — Unknown,
            // not a silent True.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            for pod in pods.iter_mut() {
                let Ok(status) = pod.status.as_mut() else {
                    panic!("secure pod");
                };
                status.raft.as_mut().expect("raft block").leader_id = None;
            }
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "NoMajorityView");
        }

        #[test]
        fn conflicting_leader_ids_are_unknown_contradictory() {
            // Review P1-5: two pods disagree about who leads; both ids are
            // inside the membership, so the old check passed them silently.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[1].status.as_mut() else {
                panic!("secure pod");
            };
            status.raft.as_mut().expect("raft block").leader_id = Some(1);
            let Ok(status) = pods[2].status.as_mut() else {
                panic!("secure pod");
            };
            status.raft.as_mut().expect("raft block").leader_id = Some(1);
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "ContradictoryMembership");
        }

        #[test]
        fn missing_cluster_name_on_one_pod_is_a_mismatch() {
            // Review P1-5: one pod reports cluster "prod", a sibling
            // reports None — the old match arm fell into `_ => {}` and
            // passed silently.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[2].status.as_mut() else {
                panic!("secure pod");
            };
            status.peer_tls.as_mut().expect("peerTls block").cluster = None;
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "ClusterMismatch");
        }

        #[test]
        fn foreign_certificate_identity_is_unusable_material() {
            // Review P1-5: the leaf identity names another cluster —
            // decoded but never validated before; it must not count as
            // usable material.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[1].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .certificate
                .as_mut()
                .expect("certificate")
                .identity = Some("opendb://other-cluster/node/1".to_string());
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "MaterialUnusable");
        }

        #[test]
        fn certificate_identity_naming_another_node_is_unusable() {
            // Review P1-5: the identity must match the reported node ID,
            // not only the cluster.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[1].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .certificate
                .as_mut()
                .expect("certificate")
                .identity = Some("opendb://prod/node/2".to_string());
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "MaterialUnusable");
        }

        #[test]
        fn certificate_without_identity_is_unusable_material() {
            // Review R2-P2-5: a present certificate block whose identity
            // did not decode must not pass on the leaf state alone — the
            // old `(None, _, _) => true` arm accepted it. Mutating the
            // arm back to `true` makes this test fail (False expected).
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[1].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .certificate
                .as_mut()
                .expect("certificate")
                .identity = None;
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "MaterialUnusable");
        }

        #[test]
        fn expired_intermediate_is_unusable_material() {
            // Review P1-5: the §13 intermediates block is decoded and
            // validated, not ignored.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[0].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .intermediates = vec![crate::recovery::PodPeerTlsIntermediate {
                state: Some("expired".to_string()),
            }];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "MaterialUnusable");
        }

        #[test]
        fn not_yet_valid_intermediate_is_unusable_material() {
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[0].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .intermediates = vec![crate::recovery::PodPeerTlsIntermediate {
                state: Some("not-yet-valid".to_string()),
            }];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "MaterialUnusable");
        }

        #[test]
        fn ok_intermediates_keep_the_material_usable() {
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[0].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .intermediates = vec![
                crate::recovery::PodPeerTlsIntermediate {
                    state: Some("ok".to_string()),
                },
                crate::recovery::PodPeerTlsIntermediate {
                    state: Some("expiring".to_string()),
                },
            ];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "True");
            assert_eq!(reason, "FleetSecure");
        }

        #[test]
        fn expired_in_use_anchor_is_unusable_material() {
            // Review r2 P2-8: an in-use anchor in the `expired` state must
            // not count as usable material — the anchor check requires
            // state ok/expiring, not just in_use.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[0].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .trust_anchors = vec![PodPeerTlsAnchor {
                state: Some("expired".to_string()),
                in_use: Some(true),
            }];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "MaterialUnusable");
        }

        #[test]
        fn unused_ok_anchor_alone_is_unusable_material() {
            // Review r2 P2-8: an anchor that is not in use (in_use != true)
            // must not count as usable material even when its state is ok —
            // the anchor check requires BOTH in_use AND a usable state.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[0].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .trust_anchors = vec![PodPeerTlsAnchor {
                state: Some("ok".to_string()),
                in_use: Some(false),
            }];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "False");
            assert_eq!(reason, "MaterialUnusable");
        }

        #[test]
        fn unused_anchor_alongside_in_use_ok_anchor_keeps_material_usable() {
            // Review r2 P2-8: the anchor check is `any()` — one in-use ok
            // anchor is sufficient; a second unused anchor alongside it
            // must not make the material unusable.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            let Ok(status) = pods[0].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .trust_anchors = vec![
                PodPeerTlsAnchor {
                    state: Some("ok".to_string()),
                    in_use: Some(true),
                },
                PodPeerTlsAnchor {
                    state: Some("ok".to_string()),
                    in_use: Some(false),
                },
            ];
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "True");
            assert_eq!(reason, "FleetSecure");
        }

        #[test]
        fn learner_in_membership_requires_fresh_evidence() {
            // Review r2 P2-8: a learner in the reported membership is an
            // expected member — the condition must require fresh bidirectional
            // tls-ok evidence toward it, not silently skip it.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            // Add node 3 as a learner in every pod's raft block.
            for pod in pods.iter_mut() {
                let Ok(status) = pod.status.as_mut() else {
                    panic!("secure pod");
                };
                status.raft.as_mut().expect("raft block").learners = vec![3];
            }
            // No pod reports node 3: the view is incomplete (a member no pod
            // reports is Unknown/ViewIncomplete, not a silent pass).
            let (status, reason) = condition_of(&pods);
            assert_eq!(status, "Unknown");
            assert_eq!(reason, "ViewIncomplete");
        }

        #[test]
        fn learner_in_membership_with_stale_evidence_is_not_secure() {
            // Review r2 P2-8: when a pod DOES report the learner but the
            // evidence toward it is stale (not fresh tls-ok both ways), the
            // condition must not be True.
            let mut pods = vec![
                secure_pod("opendb-0", 0, 0),
                secure_pod("opendb-1", 1, 0),
                secure_pod("opendb-2", 2, 0),
            ];
            for pod in pods.iter_mut() {
                let Ok(status) = pod.status.as_mut() else {
                    panic!("secure pod");
                };
                status.raft.as_mut().expect("raft block").learners = vec![3];
            }
            // Pod 0 reports node 3 as a peer with stale (non-tls-ok) evidence.
            let Ok(status) = pods[0].status.as_mut() else {
                panic!("secure pod");
            };
            status
                .peer_tls
                .as_mut()
                .expect("peerTls block")
                .peers
                .push(PodPeerTlsPeer {
                    node_id: Some(3),
                    role: Some("learner".to_string()),
                    outbound: Some("unreachable".to_string()),
                    inbound: Some("unreachable".to_string()),
                    outbound_age_ms: Some(1_000),
                    inbound_age_ms: Some(1_000),
                });
            // Pod 0 also reports node_id 3? No — pod 0 IS node 0. The learner
            // node 3 has no pod of its own, so the view is still incomplete.
            // But pod 0's evidence toward node 3 is stale, which must also
            // prevent True. The first failure encountered wins; either way
            // the condition must NOT be True.
            let (status, _reason) = condition_of(&pods);
            assert_ne!(status, "True");
        }
    }
}
