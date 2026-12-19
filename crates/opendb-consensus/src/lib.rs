pub mod commit_worker;
#[cfg(all(feature = "test-forward-auth", not(debug_assertions)))]
compile_error!("a release build cannot enable test-forward-auth");
#[cfg(feature = "test-forward-auth")]
pub mod forward;
pub mod not_leader_retry;
pub mod peer_tls;
mod raft;
pub mod root_range;
pub mod write_unit;

/// Whether this build carries the fixture forward authenticator
/// (design §3.10). The release binary is built without it and rejects
/// `OPENDB_TEST_FORWARD_WRITES=on` at startup.
pub const TEST_FORWARD_AUTH_ENABLED: bool = cfg!(feature = "test-forward-auth");
