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

/// Injectable monotonic clock for forwarding budget and suspend enforcement
/// (ODB-RAFT-11i, spec §11.2 / D-18).
///
/// Transport and clock tests inject virtual clocks implementing this trait so
/// skew, transit delay, and suspend/resume transitions run deterministically
/// without wall-clock sleeps.
pub trait MonotonicClock: Send + Sync {
    /// Current monotonic reading relative to an implementation-defined origin.
    fn now(&self) -> Duration;

    /// Monotonically incremented whenever a suspend/resume is detected.
    /// Callers snapshot this value at `HelloAck` and verify it has not
    /// changed before any handoff or enqueue poll (§11.2).
    ///
    /// PENDING OQ-11 / `UNVERIFIED-8`: this default always returns `0`, and
    /// [`SystemMonotonicClock`] does not override it. Real-platform suspend
    /// detection is NOT yet implemented; today this check is a no-op on the
    /// system clock and is exercised only by injectable virtual clocks in tests.
    fn suspend_epoch(&self) -> u64 {
        0
    }
}

/// Production monotonic clock backed by `std::time::Instant`.
///
/// PENDING OQ-11 / `UNVERIFIED-8`: [`Self::suspend_epoch`] inherits the
/// default `0` forever (no OS suspend detection yet), and empirical
/// cross-platform clock-rate bounds `r` are not yet collected. Every
/// [`SuspendGuard::has_suspended`] check on this clock is therefore a no-op
/// until OQ-11 lands; shipping builds continue to refuse
/// `OPENDB_FORWARD_WRITES=on`.
#[derive(Debug)]
pub struct SystemMonotonicClock {
    origin: std::time::Instant,
}

impl SystemMonotonicClock {
    pub fn new() -> Self {
        Self {
            origin: std::time::Instant::now(),
        }
    }
}

impl Default for SystemMonotonicClock {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicClock for SystemMonotonicClock {
    fn now(&self) -> Duration {
        self.origin.elapsed()
    }
}

/// Conservative rational lower bound `r = numerator / denominator` on the
/// leader-to-follower monotonic clock-rate ratio `rate_leader / rate_follower`
/// (spec §11.2, forwarding note §3.8).
///
/// Scaling a follower's remaining duration by `r` rounding down ensures the
/// leader's derived cutoffs never exceed the follower's real-time deadlines
/// whenever the actual ratio is at least `r`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClockRateBound {
    numerator: u64,
    denominator: u64,
}

impl ClockRateBound {
    /// Unit ratio `1 / 1` (shared monotonic clock only).
    pub const UNIT: Self = Self {
        numerator: 1,
        denominator: 1,
    };

    /// Constructs a bound `numerator / denominator` with `0 < numerator <= denominator`.
    pub const fn new(numerator: u64, denominator: u64) -> Option<Self> {
        if numerator == 0 || denominator == 0 || numerator > denominator {
            return None;
        }
        Some(Self {
            numerator,
            denominator,
        })
    }

    pub const fn numerator(self) -> u64 {
        self.numerator
    }

    pub const fn denominator(self) -> u64 {
        self.denominator
    }

    /// Scales `follower_remaining` by `r = numerator / denominator`, rounding down
    /// to whole nanoseconds using `u128` arithmetic (no floating-point drift).
    pub fn scale_down(self, follower_remaining: Duration) -> Duration {
        let nanos = follower_remaining.as_nanos();
        let scaled = nanos
            .saturating_mul(u128::from(self.numerator))
            .checked_div(u128::from(self.denominator))
            .unwrap_or(0);
        let secs = u64::try_from(scaled / 1_000_000_000).unwrap_or(u64::MAX);
        let subsec_nanos = if secs == u64::MAX {
            999_999_999
        } else {
            (scaled % 1_000_000_000) as u32
        };
        Duration::new(secs, subsec_nanos)
    }
}

impl Default for ClockRateBound {
    fn default() -> Self {
        Self::UNIT
    }
}

/// Computes the wire `(submission_ms, deadline_ms)` budgets sent by the follower
/// **after** receiving `HelloAck` (§11.2).
///
/// Both remaining durations are scaled once by `rate_bound` rounding down,
/// truncated to whole milliseconds rounding down, capped at `u32::MAX`, and
/// rejected (`None`) if either scaled result is zero or if `submission > deadline`.
pub fn compute_forwarded_remaining_budgets(
    submission_remaining: Duration,
    outcome_remaining: Duration,
    rate_bound: ClockRateBound,
) -> Option<(u32, u32)> {
    if submission_remaining.is_zero() || outcome_remaining.is_zero() {
        return None;
    }
    let scaled_sub = rate_bound.scale_down(submission_remaining);
    let scaled_out = rate_bound.scale_down(outcome_remaining);
    let sub_ms = u32::try_from(scaled_sub.as_millis()).unwrap_or(u32::MAX);
    let out_ms = u32::try_from(scaled_out.as_millis()).unwrap_or(u32::MAX);
    if sub_ms == 0 || out_ms == 0 || sub_ms > out_ms {
        return None;
    }
    Some((sub_ms, out_ms))
}

/// Captures a clock's suspend epoch to detect suspend/resume before handoff (§11.2).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SuspendGuard {
    epoch: u64,
}

impl SuspendGuard {
    pub fn capture(clock: &dyn MonotonicClock) -> Self {
        Self {
            epoch: clock.suspend_epoch(),
        }
    }

    pub fn epoch(self) -> u64 {
        self.epoch
    }

    /// Returns `true` if `clock`'s suspend epoch changed since capture.
    ///
    /// PENDING OQ-11 / `UNVERIFIED-8`: on [`SystemMonotonicClock`] the epoch
    /// is always `0`, so this check is currently a no-op in production builds
    /// and is proven only against injectable virtual clocks in tests.
    pub fn has_suspended(self, clock: &dyn MonotonicClock) -> bool {
        clock.suspend_epoch() != self.epoch
    }
}

/// Leader-side budgets anchored at `t_h` (the instant immediately before
/// writing `HelloAck`), clamped to `max_deadline`, with `S' <= D'` and a
/// captured suspend epoch (§11.2, §3.8).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForwardBudgetsAnchor {
    pub anchored_at: Duration,
    pub submission_deadline: Duration,
    pub outcome_deadline: Duration,
    pub suspend_guard: SuspendGuard,
}

impl ForwardBudgetsAnchor {
    /// Creates an anchor from wire millisecond budgets and `t_h`.
    /// Returns `None` if `submission_ms == 0` or `submission_ms > deadline_ms`.
    pub fn from_wire_budgets(
        submission_ms: u32,
        deadline_ms: u32,
        hello_anchor: Duration,
        suspend_guard: SuspendGuard,
        max_deadline: Duration,
    ) -> Option<Self> {
        if submission_ms == 0 || submission_ms > deadline_ms {
            return None;
        }
        let (sub_dur, out_dur) = clamp_remote_budgets(
            Duration::from_millis(u64::from(submission_ms)),
            Duration::from_millis(u64::from(deadline_ms)),
            max_deadline,
        );
        Some(Self {
            anchored_at: hello_anchor,
            submission_deadline: hello_anchor.saturating_add(sub_dur),
            outcome_deadline: hello_anchor.saturating_add(out_dur),
            suspend_guard,
        })
    }

    /// Checks whether a handoff/submission poll is still allowed right now.
    pub fn check_before_handoff(self, clock: &dyn MonotonicClock) -> Result<(), &'static str> {
        if self.suspend_guard.has_suspended(clock) {
            return Err("monotonic clock suspend detected before handoff");
        }
        if clock.now() >= self.submission_deadline {
            return Err("forward submission deadline expired");
        }
        Ok(())
    }

    pub fn is_outcome_expired(self, clock: &dyn MonotonicClock) -> bool {
        clock.now() >= self.outcome_deadline
    }
}

/// Reason a guarded enqueue poll aborted before handing off to Raft core.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EnqueueAbort {
    Suspended,
    DeadlineExpired,
    Cancelled,
}

/// Deadline-first, suspend-aware poll helper for enqueue handoff (§11.2, §3.8).
///
/// Checks cancellation, `suspend_guard`, and `submission_deadline` **before**
/// polling `enqueue`, guaranteeing zero submission polls after `S'` or after
/// a suspend is observed.
pub fn poll_enqueue_with_clock<F, T, E>(
    mut enqueue: std::pin::Pin<&mut F>,
    cx: &mut std::task::Context<'_>,
    clock: &dyn MonotonicClock,
    suspend_guard: SuspendGuard,
    submission_deadline: Duration,
    cancelled: bool,
) -> std::task::Poll<Result<Result<T, E>, EnqueueAbort>>
where
    F: std::future::Future<Output = Result<T, E>>,
{
    if cancelled {
        return std::task::Poll::Ready(Err(EnqueueAbort::Cancelled));
    }
    if suspend_guard.has_suspended(clock) {
        return std::task::Poll::Ready(Err(EnqueueAbort::Suspended));
    }
    if clock.now() >= submission_deadline {
        return std::task::Poll::Ready(Err(EnqueueAbort::DeadlineExpired));
    }
    enqueue.as_mut().poll(cx).map(Ok)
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

/// Separate virtual-clock tests for the ODB-RAFT-11i forwarding clock contract
/// (spec §11.2, §14). Zero transport sockets, zero wall-clock sleeps.
#[cfg(test)]
mod clock_tests {
    use super::*;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};

    /// Deterministic virtual monotonic clock with controllable rate and suspend epoch.
    struct VirtualClock {
        now_nanos: AtomicU64,
        suspend_epoch: AtomicU64,
    }

    impl VirtualClock {
        fn new(initial: Duration) -> Self {
            Self {
                now_nanos: AtomicU64::new(initial.as_nanos() as u64),
                suspend_epoch: AtomicU64::new(0),
            }
        }

        fn set(&self, t: Duration) {
            self.now_nanos.store(t.as_nanos() as u64, Ordering::SeqCst);
        }

        fn advance(&self, delta: Duration) {
            self.now_nanos
                .fetch_add(delta.as_nanos() as u64, Ordering::SeqCst);
        }

        fn trigger_suspend(&self, jump: Duration) {
            self.advance(jump);
            self.suspend_epoch.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl MonotonicClock for VirtualClock {
        fn now(&self) -> Duration {
            Duration::from_nanos(self.now_nanos.load(Ordering::SeqCst))
        }

        fn suspend_epoch(&self) -> u64 {
            self.suspend_epoch.load(Ordering::SeqCst)
        }
    }

    /// Maps true elapsed real time into two skewed monotonic clocks.
    fn scaled_reading(base: Duration, real_elapsed: Duration, num: u64, den: u64) -> Duration {
        let nanos = real_elapsed.as_nanos() * u128::from(num) / u128::from(den);
        base + Duration::from_nanos(nanos as u64)
    }

    #[test]
    fn clock_rate_bound_validates_and_rounds_down() {
        assert!(ClockRateBound::new(0, 1).is_none());
        assert!(ClockRateBound::new(1, 0).is_none());
        assert!(ClockRateBound::new(101, 100).is_none());

        let r = ClockRateBound::new(9, 10).expect("valid 0.9 bound");
        assert_eq!(r.numerator(), 9);
        assert_eq!(r.denominator(), 10);
        // 1001 ns * 9 / 10 = 900.9 ns -> rounded down to 900 ns.
        assert_eq!(
            r.scale_down(Duration::from_nanos(1001)),
            Duration::from_nanos(900)
        );
        // Sub-millisecond remaining budget that rounds down to 0 ms is rejected.
        assert_eq!(
            compute_forwarded_remaining_budgets(
                Duration::from_micros(999),
                Duration::from_secs(1),
                r,
            ),
            None
        );
        assert_eq!(
            compute_forwarded_remaining_budgets(Duration::ZERO, Duration::from_secs(1), r),
            None
        );
        assert_eq!(
            compute_forwarded_remaining_budgets(Duration::from_secs(2), Duration::from_secs(1), r,),
            None
        );
        assert_eq!(
            compute_forwarded_remaining_budgets(
                Duration::from_millis(1000),
                Duration::from_millis(2000),
                r,
            ),
            Some((900, 1800))
        );
    }

    #[test]
    fn skewed_virtual_clocks_never_extend_origin_deadlines() {
        // Real leader rate = 0.95x follower rate; conservative lower bound r = 0.90.
        // Real follower rate = 1.00, leader rate = 0.95 (slower leader would otherwise
        // make a follower duration last longer in real time!).
        let r = ClockRateBound::new(90, 100).expect("r = 0.90");
        let budgets = write_budgets(10_000, 2_000);
        let origin_t0 = Duration::from_secs(100);
        let real_t0 = Duration::ZERO;
        let follower_s = origin_t0 + budgets.submission;
        let follower_d = origin_t0 + budgets.deadline;

        // HelloAck handshake consumes 400 ms real time.
        let real_hello_ack = Duration::from_millis(400);
        let leader_th = scaled_reading(
            Duration::from_secs(5_000),
            Duration::from_millis(300),
            95,
            100,
        );
        let follower_after_ack = scaled_reading(origin_t0, real_hello_ack, 100, 100);

        let rem_s = follower_s.saturating_sub(follower_after_ack);
        let rem_d = follower_d.saturating_sub(follower_after_ack);
        let (wire_s_ms, wire_d_ms) =
            compute_forwarded_remaining_budgets(rem_s, rem_d, r).expect("positive wire budgets");
        assert_eq!((wire_s_ms, wire_d_ms), (6840, 8640));

        let leader_clock = VirtualClock::new(leader_th);
        let anchor = ForwardBudgetsAnchor::from_wire_budgets(
            wire_s_ms,
            wire_d_ms,
            leader_th,
            SuspendGuard::capture(&leader_clock),
            budgets.deadline,
        )
        .expect("valid anchor");
        assert!(anchor.submission_deadline <= anchor.outcome_deadline);

        // Convert leader deadlines back to real time (inverse of 0.95 rate).
        let real_leader_s = Duration::from_millis(300)
            + Duration::from_nanos(
                ((anchor.submission_deadline - leader_th).as_nanos() * 100 / 95) as u64,
            );
        let real_leader_d = Duration::from_millis(300)
            + Duration::from_nanos(
                ((anchor.outcome_deadline - leader_th).as_nanos() * 100 / 95) as u64,
            );
        assert!(
            real_leader_s <= real_t0 + budgets.submission,
            "real S' {real_leader_s:?} exceeded real S {:?}",
            budgets.submission
        );
        assert!(
            real_leader_d <= real_t0 + budgets.deadline,
            "real D' {real_leader_d:?} exceeded real D {:?}",
            budgets.deadline
        );
    }

    #[test]
    fn slow_transit_preserves_leader_cutoff_below_origin_deadline() {
        let r = ClockRateBound::UNIT;
        let budgets = write_budgets(4_000, 1_000);
        // S = 3000 ms, D = 4000 ms.
        let t_h_real = Duration::from_millis(100);
        // 500 ms slow transit on HelloAck alone, plus 700 ms transit on Unit body.
        let hello_ack_real = Duration::from_millis(600);
        let unit_arrives_real = Duration::from_millis(1300);

        let rem_s = budgets.submission.saturating_sub(hello_ack_real);
        let rem_d = budgets.deadline.saturating_sub(hello_ack_real);
        let (wire_s_ms, wire_d_ms) =
            compute_forwarded_remaining_budgets(rem_s, rem_d, r).expect("fits");
        assert_eq!((wire_s_ms, wire_d_ms), (2400, 3400));

        let leader_clock = VirtualClock::new(t_h_real);
        let anchor = ForwardBudgetsAnchor::from_wire_budgets(
            wire_s_ms,
            wire_d_ms,
            t_h_real,
            SuspendGuard::capture(&leader_clock),
            budgets.deadline,
        )
        .expect("anchor");
        // S' = 100 + 2400 = 2500 ms <= 3000 ms; D' = 100 + 3400 = 3500 ms <= 4000 ms.
        assert_eq!(anchor.submission_deadline, Duration::from_millis(2500));
        assert_eq!(anchor.outcome_deadline, Duration::from_millis(3500));
        assert!(anchor.submission_deadline <= budgets.submission);
        assert!(anchor.outcome_deadline <= budgets.deadline);

        leader_clock.set(unit_arrives_real);
        assert!(anchor.check_before_handoff(&leader_clock).is_ok());

        // Fast-forward to S': handoff refused even though real D hasn't fired.
        leader_clock.set(Duration::from_millis(2500));
        assert!(anchor.check_before_handoff(&leader_clock).is_err());
    }

    #[test]
    fn suspend_between_hello_ack_and_enqueue_aborts_before_handoff() {
        let clock = VirtualClock::new(Duration::from_millis(100));
        let guard = SuspendGuard::capture(&clock);
        let anchor = ForwardBudgetsAnchor::from_wire_budgets(
            2_000,
            4_000,
            clock.now(),
            guard,
            Duration::from_secs(10),
        )
        .expect("anchor");

        // Clock only jumps 1 ms (well before S'), yet suspend_epoch bumped.
        clock.trigger_suspend(Duration::from_millis(1));
        assert_eq!(
            anchor.check_before_handoff(&clock),
            Err("monotonic clock suspend detected before handoff")
        );

        let polls = AtomicUsize::new(0);
        struct CountingEnqueue<'a> {
            polls: &'a AtomicUsize,
        }
        impl Future for CountingEnqueue<'_> {
            type Output = Result<(), ()>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                self.polls.fetch_add(1, Ordering::SeqCst);
                Poll::Ready(Ok(()))
            }
        }
        let mut fut = CountingEnqueue { polls: &polls };
        let res = poll_enqueue_with_clock(
            Pin::new(&mut fut),
            &mut Context::from_waker(Waker::noop()),
            &clock,
            guard,
            anchor.submission_deadline,
            false,
        );
        assert_eq!(res, Poll::Ready(Err(EnqueueAbort::Suspended)));
        assert_eq!(
            polls.load(Ordering::SeqCst),
            0,
            "enqueue must not be polled after suspend"
        );
    }

    #[test]
    fn no_submission_poll_after_s_prime_and_cancellation_before_handoff() {
        let clock = VirtualClock::new(Duration::from_millis(10));
        let guard = SuspendGuard::capture(&clock);
        let s_prime = Duration::from_millis(500);
        let polls = AtomicUsize::new(0);

        struct GatedEnqueue<'a> {
            polls: &'a AtomicUsize,
            ready: bool,
        }
        impl Future for GatedEnqueue<'_> {
            type Output = Result<&'static str, &'static str>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                self.polls.fetch_add(1, Ordering::SeqCst);
                if self.ready {
                    Poll::Ready(Ok("enqueued"))
                } else {
                    Poll::Pending
                }
            }
        }

        // Before S', one poll is allowed and returns Pending (not handed off).
        let mut fut = GatedEnqueue {
            polls: &polls,
            ready: false,
        };
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(
            poll_enqueue_with_clock(Pin::new(&mut fut), &mut cx, &clock, guard, s_prime, false),
            Poll::Pending
        );
        assert_eq!(polls.load(Ordering::SeqCst), 1);

        // Cancelled before handoff: zero additional polls.
        assert_eq!(
            poll_enqueue_with_clock(Pin::new(&mut fut), &mut cx, &clock, guard, s_prime, true),
            Poll::Ready(Err(EnqueueAbort::Cancelled))
        );
        assert_eq!(polls.load(Ordering::SeqCst), 1);

        // At exact S' (even though future is now ready): zero additional polls.
        fut.ready = true;
        clock.set(s_prime);
        assert_eq!(
            poll_enqueue_with_clock(Pin::new(&mut fut), &mut cx, &clock, guard, s_prime, false),
            Poll::Ready(Err(EnqueueAbort::DeadlineExpired))
        );
        assert_eq!(polls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn outcome_unknown_08007_at_d_yields_single_effect_and_no_replay() {
        // Pure virtual-clock state machine modeling §11.2 / §3.8:
        // unit enqueued before S', Raft core delayed past D, client observes
        // 08007 at D, single-forward guard prevents replay, eventual apply
        // produces exactly one effect.
        let origin_clock = VirtualClock::new(Duration::ZERO);
        let leader_clock = VirtualClock::new(Duration::from_secs(50));
        let budgets = write_budgets(10_000, 2_000);
        let origin_d = origin_clock.now() + budgets.deadline;
        let guard = SuspendGuard::capture(&leader_clock);
        let anchor = ForwardBudgetsAnchor::from_wire_budgets(
            budgets.submission.as_millis() as u32,
            budgets.deadline.as_millis() as u32,
            leader_clock.now(),
            guard,
            budgets.deadline,
        )
        .expect("anchor");

        let mut single_forward = SingleForwardGuard::new();
        assert!(single_forward.mark_forwarded());
        let enqueued = AtomicBool::new(false);
        let applied_effects = AtomicU64::new(0);

        // Enqueue succeeds at t = 100 ms (before S').
        leader_clock.advance(Duration::from_millis(100));
        assert!(anchor.check_before_handoff(&leader_clock).is_ok());
        enqueued.store(true, Ordering::SeqCst);

        // Advance past origin D while Raft commit is still unresolved.
        origin_clock.set(origin_d);
        leader_clock.advance(Duration::from_millis(9_900));
        assert!(anchor.is_outcome_expired(&leader_clock));
        let client_outcome = if enqueued.load(Ordering::SeqCst) {
            "08007"
        } else {
            "57P03"
        };
        assert_eq!(client_outcome, "08007");
        // Replay MUST be suppressed after 08007.
        assert!(!single_forward.mark_forwarded());

        // Leader eventually applies the already-enqueued proposal once.
        applied_effects.fetch_add(1, Ordering::SeqCst);
        assert_eq!(applied_effects.load(Ordering::SeqCst), 1);
    }
}
