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

use std::time::Duration;

/// Environment variable that sets the not-leader retry deadline, in
/// milliseconds.
pub const NOT_LEADER_RETRY_MS_ENV: &str = "OPENDB_NOT_LEADER_RETRY_MS";

/// Default not-leader retry deadline, in milliseconds.
pub const DEFAULT_NOT_LEADER_RETRY_MS: u64 = 2000;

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
        assert_eq!(disabled.delay_for_attempt(0, Duration::ZERO), Duration::ZERO);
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
