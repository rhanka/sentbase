//! Bounded retry and single-forward rules for client writes that reach a
//! follower (track item ODB-RAFT-08).
//!
//! Two cases reach this module:
//!
//! * The leader is known: the write is forwarded to the leader exactly once
//!   over the existing peer RPC connection. No retry follows a forward whose
//!   outcome is unknown, because the leader may already have applied the
//!   write and a second submit could apply it twice.
//! * The leader is unknown (an election is in progress): the local submit is
//!   retried with bounded exponential backoff until the configured deadline,
//!   and only then fails with `NotLeader` (SQLSTATE 57P03 at the pgwire
//!   layer). Nothing was proposed anywhere in this case, so retrying the
//!   local attempt is safe.
//!
//! The deadline is configured with `OPENDB_NOT_LEADER_RETRY_MS` (milliseconds,
//! default 2000). A deadline of 0 disables the wait: one local attempt, then
//! the `NotLeader` error.
//!
//! Forwarding stays off in production until ODB-RAFT-11 (design §3.10,
//! owner decision 2026-12-11): `OPENDB_FORWARD_WRITES=on` fails node
//! startup outright. Only the test-only `OPENDB_TEST_FORWARD_WRITES=on`
//! in a `test-forward-auth` fixture build opens the forward ingress.
//! With forwarding off, a follower runs the bounded unknown-leader retry
//! below and then fails with `NotLeader` (57P03) carrying the leader hint.

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Environment variable that sets the not-leader retry deadline, in
/// milliseconds.
pub const NOT_LEADER_RETRY_MS_ENV: &str = "OPENDB_NOT_LEADER_RETRY_MS";

/// Default not-leader retry deadline, in milliseconds.
pub const DEFAULT_NOT_LEADER_RETRY_MS: u64 = 2000;

/// Environment variable that enables forwarding client writes to the leader.
/// Off unless set to `on` (see [`parse_on_off`]).
pub const FORWARD_WRITES_ENV: &str = "OPENDB_FORWARD_WRITES";

/// Environment variable with which the operator attests that the peer
/// network authenticates nodes (for example a private authenticated mesh).
/// Forwarding requires it because the peer transport itself is not
/// authenticated yet (ODB-RAFT-11).
pub const PEER_NETWORK_AUTHENTICATED_ENV: &str = "OPENDB_PEER_NETWORK_AUTHENTICATED";

/// Test-only forward switch (design §3.10): honoured only in a
/// `test-forward-auth` fixture build; the release binary rejects it.
pub const TEST_FORWARD_WRITES_ENV: &str = "OPENDB_TEST_FORWARD_WRITES";

/// Environment variable for the configured write deadline `D`, in
/// milliseconds (design §3.8).
pub const WRITE_DEADLINE_MS_ENV: &str = "OPENDB_WRITE_DEADLINE_MS";

/// Default write deadline `D` in milliseconds (design §3.8).
pub const DEFAULT_WRITE_DEADLINE_MS: u64 = 10_000;

/// The three originating-node budgets of design §3.8 for one statement:
/// `D` ends the client wait, `S` caps preparation/submission, and `R`
/// bounds leader discovery/retry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriteBudgets {
    pub deadline: Duration,
    pub submission: Duration,
    pub discovery: Duration,
}

/// Compute `(D, S, R)` from the configured millisecond values:
/// `S = D - min(2s, D/4)` and `R = min(S, OPENDB_NOT_LEADER_RETRY_MS)`.
/// A zero retry budget allows the initial attempt with a known leader
/// and discovers nothing when no leader is known.
pub fn write_budgets(write_deadline_ms: u64, not_leader_retry_ms: u64) -> WriteBudgets {
    let deadline = Duration::from_millis(write_deadline_ms);
    let reserve = Duration::from_secs(2).min(deadline / 4);
    let submission = deadline.saturating_sub(reserve);
    let discovery = submission.min(Duration::from_millis(not_leader_retry_ms));
    WriteBudgets {
        deadline,
        submission,
        discovery,
    }
}

/// Clamp remote budgets at the leader (design §3.8): anchor at Hello
/// receipt, clamp `D'` to the locally configured maximum, and keep
/// `S' <= D'` so derived cutoffs cannot extend the origin's deadlines.
pub fn clamp_remote_budgets(
    submission: Duration,
    deadline: Duration,
    max_deadline: Duration,
) -> (Duration, Duration) {
    let deadline = deadline.min(max_deadline);
    let submission = submission.min(deadline);
    (submission, deadline)
}

/// Default bound on forwarded client writes being handled at once on the
/// leader. Beyond it, forwards are rejected with a definite not-applied
/// outcome instead of queueing without bound (review round 1, P1).
pub const DEFAULT_MAX_IN_FLIGHT_FORWARDED_WRITES: usize = 64;

/// Parses an on/off switch value. `on`, `true`, `1` and `yes` (any case)
/// mean on; `off`, `false`, `0`, `no` and the empty string mean off.
/// Anything else returns `None` so the caller can reject it at startup.
pub fn parse_on_off(value: Option<&str>) -> Option<bool> {
    match value
        .map(|value| value.trim().to_ascii_lowercase())
        .as_deref()
    {
        None | Some("") | Some("off") | Some("false") | Some("0") | Some("no") => Some(false),
        Some("on") | Some("true") | Some("1") | Some("yes") => Some(true),
        Some(_) => None,
    }
}

/// Whether the test-only forward switch is on in this process. The node
/// binary additionally refuses this switch outside a `test-forward-auth`
/// fixture build (design §3.10), so production forwarding can never turn
/// on by accident.
pub fn test_forward_writes_enabled_from_env() -> bool {
    let forward = std::env::var(TEST_FORWARD_WRITES_ENV).ok();
    parse_on_off(forward.as_deref()) == Some(true)
}

const BASE_BACKOFF: Duration = Duration::from_millis(10);
const MAX_BACKOFF: Duration = Duration::from_millis(250);

/// Parses a retry deadline in milliseconds. A missing or invalid value falls
/// back to [`DEFAULT_NOT_LEADER_RETRY_MS`]; the node configuration parses the
/// same variable with clap and rejects invalid input at startup, so the
/// fallback only covers direct library use with a malformed environment.
pub fn parse_retry_ms(value: Option<&str>) -> u64 {
    value
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_NOT_LEADER_RETRY_MS)
}

/// Bounded exponential-backoff policy for the unknown-leader case.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NotLeaderRetryPolicy {
    deadline: Duration,
    base_backoff: Duration,
    max_backoff: Duration,
}

impl NotLeaderRetryPolicy {
    pub fn new(deadline: Duration) -> Self {
        Self {
            deadline,
            base_backoff: BASE_BACKOFF,
            max_backoff: MAX_BACKOFF,
        }
    }

    pub fn from_deadline_ms(deadline_ms: u64) -> Self {
        Self::new(Duration::from_millis(deadline_ms))
    }

    /// Policy from the `OPENDB_NOT_LEADER_RETRY_MS` environment variable.
    pub fn from_env() -> Self {
        let value = std::env::var(NOT_LEADER_RETRY_MS_ENV).ok();
        Self::from_deadline_ms(parse_retry_ms(value.as_deref()))
    }

    pub fn deadline(&self) -> Duration {
        self.deadline
    }

    /// Delay before retry number `attempt` (0-based): the base backoff
    /// doubled per attempt, capped at the maximum backoff and at the time
    /// remaining until the deadline.
    pub fn delay_for_attempt(&self, attempt: u32, elapsed: Duration) -> Duration {
        let remaining = self.deadline.saturating_sub(elapsed);
        if remaining.is_zero() {
            return Duration::ZERO;
        }
        let factor = 2u32.checked_pow(attempt.min(31)).unwrap_or(u32::MAX);
        let grown = self
            .base_backoff
            .checked_mul(factor)
            .unwrap_or(self.max_backoff);
        grown.min(self.max_backoff).min(remaining)
    }

    /// Whether another local attempt fits before the deadline. `elapsed` is
    /// the time already spent in the retry loop for this write.
    pub fn should_retry(&self, elapsed: Duration) -> bool {
        elapsed < self.deadline
    }

    /// Time left before the deadline. The submit path bounds its lock
    /// acquisition and each non-leader attempt by this value, so the
    /// deadline covers validation, locking and `client_write`, not only
    /// the sleeps between attempts (review round 1, P1).
    pub fn remaining(&self, elapsed: Duration) -> Duration {
        self.deadline.saturating_sub(elapsed)
    }
}

impl Default for NotLeaderRetryPolicy {
    fn default() -> Self {
        Self::from_deadline_ms(DEFAULT_NOT_LEADER_RETRY_MS)
    }
}

/// Guard that allows a client write to be forwarded to the leader at most
/// once. The submit loop marks the guard before sending the forward request;
/// a second mark fails instead of sending, which keeps a stale leader hint
/// or a repeated retry iteration from submitting the same write twice.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SingleForwardGuard {
    forwarded: bool,
}

impl SingleForwardGuard {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn has_forwarded(&self) -> bool {
        self.forwarded
    }

    /// Records the single allowed forward. Returns `false` when a forward
    /// was already sent for this write; the caller must not send another.
    pub fn mark_forwarded(&mut self) -> bool {
        if self.forwarded {
            return false;
        }
        self.forwarded = true;
        true
    }
}

/// Admission bound for forwarded client writes handled concurrently on the
/// leader. `try_acquire` never waits: when the bound is reached the caller
/// rejects the forward at once with a definite not-applied outcome, so a
/// quorum loss or a forward storm cannot pile up unbounded handler work
/// (review round 1, P1).
#[derive(Clone, Debug)]
pub struct ForwardAdmission {
    semaphore: Arc<Semaphore>,
    max_in_flight: usize,
}

impl ForwardAdmission {
    pub fn new(max_in_flight: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_in_flight)),
            max_in_flight,
        }
    }

    pub fn try_acquire(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.semaphore).try_acquire_owned().ok()
    }

    pub fn max_in_flight(&self) -> usize {
        self.max_in_flight
    }

    pub fn available(&self) -> usize {
        self.semaphore.available_permits()
    }
}

impl Default for ForwardAdmission {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_IN_FLIGHT_FORWARDED_WRITES)
    }
}

/// Leadership identity captured before semantic validation. A proposal may
/// only reuse that validation while the fence is unchanged: if leadership
/// (leader id or term) moved in between, the record must be validated
/// again under the new fence, so a record that failed validation as a
/// follower can never be proposed as leader on the stale result (review
/// round 1, P0).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeadershipFence {
    pub leader_id: Option<u64>,
    pub term: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FenceDecision {
    /// Fence unchanged and the validation result may be used.
    Propose,
    /// Leadership moved since validation; validate again before proposing.
    Revalidate,
    /// This node is the leader and validation failed; reject the write.
    RejectValidation,
}

pub fn fence_decision(
    validated_under: LeadershipFence,
    current: LeadershipFence,
    self_id: u64,
    validation_ok: bool,
) -> FenceDecision {
    if validated_under != current {
        return FenceDecision::Revalidate;
    }
    if current.leader_id == Some(self_id) && !validation_ok {
        return FenceDecision::RejectValidation;
    }
    FenceDecision::Propose
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_ms_parsing_uses_default_for_missing_or_invalid_values() {
        assert_eq!(parse_retry_ms(None), DEFAULT_NOT_LEADER_RETRY_MS);
        assert_eq!(parse_retry_ms(Some("250")), 250);
        assert_eq!(parse_retry_ms(Some(" 0 ")), 0);
        assert_eq!(parse_retry_ms(Some("soon")), DEFAULT_NOT_LEADER_RETRY_MS);
        assert_eq!(parse_retry_ms(Some("-5")), DEFAULT_NOT_LEADER_RETRY_MS);
    }

    #[test]
    fn backoff_doubles_from_base_and_caps_at_max() {
        let policy = NotLeaderRetryPolicy::from_deadline_ms(10_000);
        assert_eq!(
            policy.delay_for_attempt(0, Duration::ZERO),
            Duration::from_millis(10)
        );
        assert_eq!(
            policy.delay_for_attempt(1, Duration::ZERO),
            Duration::from_millis(20)
        );
        assert_eq!(
            policy.delay_for_attempt(2, Duration::ZERO),
            Duration::from_millis(40)
        );
        assert_eq!(
            policy.delay_for_attempt(3, Duration::ZERO),
            Duration::from_millis(80)
        );
        assert_eq!(
            policy.delay_for_attempt(4, Duration::ZERO),
            Duration::from_millis(160)
        );
        assert_eq!(
            policy.delay_for_attempt(5, Duration::ZERO),
            Duration::from_millis(250)
        );
        assert_eq!(
            policy.delay_for_attempt(40, Duration::ZERO),
            Duration::from_millis(250)
        );
    }

    #[test]
    fn backoff_never_exceeds_the_remaining_deadline() {
        let policy = NotLeaderRetryPolicy::from_deadline_ms(100);
        assert_eq!(
            policy.delay_for_attempt(10, Duration::from_millis(90)),
            Duration::from_millis(10)
        );
        assert_eq!(
            policy.delay_for_attempt(0, Duration::from_millis(100)),
            Duration::ZERO
        );
        assert_eq!(
            policy.delay_for_attempt(0, Duration::from_millis(500)),
            Duration::ZERO
        );
    }

    #[test]
    fn retry_window_matches_the_configured_deadline() {
        let policy = NotLeaderRetryPolicy::from_deadline_ms(2000);
        assert_eq!(policy.deadline(), Duration::from_millis(2000));
        assert!(policy.should_retry(Duration::ZERO));
        assert!(policy.should_retry(Duration::from_millis(1999)));
        assert!(!policy.should_retry(Duration::from_millis(2000)));
        assert!(!policy.should_retry(Duration::from_secs(60)));

        let disabled = NotLeaderRetryPolicy::from_deadline_ms(0);
        assert!(!disabled.should_retry(Duration::ZERO));
        assert_eq!(
            disabled.delay_for_attempt(0, Duration::ZERO),
            Duration::ZERO
        );
    }

    #[test]
    fn default_policy_uses_the_documented_deadline() {
        assert_eq!(
            NotLeaderRetryPolicy::default().deadline(),
            Duration::from_millis(DEFAULT_NOT_LEADER_RETRY_MS)
        );
        assert_eq!(DEFAULT_NOT_LEADER_RETRY_MS, 2000);
    }

    #[test]
    fn on_off_parsing_defaults_off_and_rejects_unknown_values() {
        assert_eq!(parse_on_off(None), Some(false));
        assert_eq!(parse_on_off(Some("")), Some(false));
        assert_eq!(parse_on_off(Some("off")), Some(false));
        assert_eq!(parse_on_off(Some("ON")), Some(true));
        assert_eq!(parse_on_off(Some(" on ")), Some(true));
        assert_eq!(parse_on_off(Some("true")), Some(true));
        assert_eq!(parse_on_off(Some("0")), Some(false));
        assert_eq!(parse_on_off(Some("enabled")), None);
    }

    #[test]
    fn forward_admission_bounds_in_flight_work_without_waiting() {
        let admission = ForwardAdmission::new(2);
        assert_eq!(admission.max_in_flight(), 2);
        let first = admission.try_acquire().expect("first permit");
        let _second = admission.try_acquire().expect("second permit");
        assert_eq!(admission.available(), 0);
        assert!(
            admission.try_acquire().is_none(),
            "a full admission bound must reject at once, not queue"
        );
        drop(first);
        assert!(
            admission.try_acquire().is_some(),
            "a released permit must admit the next forward"
        );
        assert_eq!(
            ForwardAdmission::default().max_in_flight(),
            DEFAULT_MAX_IN_FLIGHT_FORWARDED_WRITES
        );
    }

    #[test]
    fn fence_requires_revalidation_when_leadership_moves() {
        let follower = LeadershipFence {
            leader_id: Some(1),
            term: 3,
        };
        let self_leader = LeadershipFence {
            leader_id: Some(0),
            term: 4,
        };
        // Validated (and failed) as follower, leader now: never propose.
        assert_eq!(
            fence_decision(follower, self_leader, 0, false),
            FenceDecision::Revalidate
        );
        // Same fence, leader, failed validation: reject.
        assert_eq!(
            fence_decision(self_leader, self_leader, 0, false),
            FenceDecision::RejectValidation
        );
        // Same fence, leader, valid: propose.
        assert_eq!(
            fence_decision(self_leader, self_leader, 0, true),
            FenceDecision::Propose
        );
        // Same fence, follower, failed validation: the local attempt may
        // still run so it can yield the leader hint or the forward.
        assert_eq!(
            fence_decision(follower, follower, 0, false),
            FenceDecision::Propose
        );
        // Term-only change also fences.
        let same_leader_next_term = LeadershipFence {
            leader_id: Some(0),
            term: 5,
        };
        assert_eq!(
            fence_decision(self_leader, same_leader_next_term, 0, true),
            FenceDecision::Revalidate
        );
    }

    #[test]
    fn remaining_time_is_bounded_by_the_deadline() {
        let policy = NotLeaderRetryPolicy::from_deadline_ms(100);
        assert_eq!(policy.remaining(Duration::ZERO), Duration::from_millis(100));
        assert_eq!(
            policy.remaining(Duration::from_millis(40)),
            Duration::from_millis(60)
        );
        assert_eq!(policy.remaining(Duration::from_millis(500)), Duration::ZERO);
    }

    #[test]
    fn write_budgets_follow_design_section_38() {
        let budgets = write_budgets(10_000, 2_000);
        assert_eq!(budgets.deadline, Duration::from_millis(10_000));
        // S = D - min(2s, D/4) = 10s - 2s.
        assert_eq!(budgets.submission, Duration::from_millis(8_000));
        assert_eq!(budgets.discovery, Duration::from_millis(2_000));

        let small = write_budgets(1_000, 5_000);
        assert_eq!(small.submission, Duration::from_millis(750));
        assert_eq!(small.discovery, small.submission);

        // Zero discovery budget: initial attempt only, no waiting.
        let zero = write_budgets(10_000, 0);
        assert_eq!(zero.discovery, Duration::ZERO);
    }

    #[test]
    fn clamp_remote_budgets_never_extends_origin_deadlines() {
        let max = Duration::from_secs(10);
        let (s, d) = clamp_remote_budgets(Duration::from_secs(60), Duration::from_secs(120), max);
        assert_eq!(d, max);
        assert_eq!(s, max);
        let (s, d) = clamp_remote_budgets(Duration::from_secs(9), Duration::from_secs(5), max);
        assert_eq!((s, d), (Duration::from_secs(5), Duration::from_secs(5)));
    }

    #[test]
    fn single_forward_guard_allows_exactly_one_forward() {
        let mut guard = SingleForwardGuard::new();
        assert!(!guard.has_forwarded());
        assert!(guard.mark_forwarded());
        assert!(guard.has_forwarded());
        assert!(!guard.mark_forwarded());
        assert!(!guard.mark_forwarded());
        assert!(guard.has_forwarded());
    }
}
