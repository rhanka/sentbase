//! The SCRAM-SHA-256 verifiers a node authenticates against.
//!
//! One JSON secret holds a common iteration count, a dummy key and one record per
//! login name in PostgreSQL's `SCRAM-SHA-256$iterations:salt$stored:server` text
//! form. The whole document is checked here, before a listener binds: a record
//! whose salt, keys or count the exchange cannot use would otherwise surface as a
//! wrong password after the peer spent a round trip on its proof, so the node
//! refuses to start instead. The count validated once is also the count both the
//! real and the dummy challenge advertise, which is what keeps an unknown login
//! indistinguishable from a known one.
//!
//! Lot 6b adds the bounded read from an owner-only descriptor; until the SCRAM
//! lots consume them, only the tests here read the records.
#![allow(dead_code)]

use std::collections::HashMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::Deserialize;

/// The prefix of PostgreSQL's verifier text form.
const SCRAM_PREFIX: &str = "SCRAM-SHA-256$";
/// Shortest accepted iteration count, the generator's default.
const MIN_ITERATIONS: u32 = 4_096;
/// Longest accepted iteration count, the pinned client's default limit.
const MAX_ITERATIONS: u32 = 100_000;
/// Length of one account's salt, in bytes.
const SALT_LEN: usize = 16;
/// Length of `StoredKey` and `ServerKey`, in bytes.
const KEY_LEN: usize = 32;
/// Length of the file-wide dummy key, in bytes.
const DUMMY_KEY_LEN: usize = 32;
/// Longest login name accepted, the startup packet's own cap: a longer record
/// could never be looked up.
const MAX_USER_LEN: usize = 63;

/// The JSON secret as it is written on disk. Unknown fields are refused, so a
/// misspelled key fails the load instead of being silently ignored.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    iterations: u32,
    dummy_key: String,
    users: Vec<UserRecord>,
}

/// One `{user, verifier}` record.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UserRecord {
    user: String,
    verifier: String,
}

/// The validated verifier file: what both challenge paths share, and one record
/// per login name.
pub(crate) struct Verifiers {
    iterations: u32,
    dummy_key: [u8; DUMMY_KEY_LEN],
    users: HashMap<String, Verifier>,
}

/// One account's record, decoded from its text form.
pub(crate) struct Verifier {
    salt: [u8; SALT_LEN],
    stored_key: [u8; KEY_LEN],
    server_key: [u8; KEY_LEN],
}

/// Why one document is not a usable verifier file. The set is closed, so a load
/// failure reports a fixed reason instead of describing the input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VerifierError {
    /// Not the documented JSON object, a field missing or an unknown one present.
    Format,
    /// A common count outside the accepted range.
    Iterations,
    /// A record whose count differs from the common one.
    Mismatch,
    /// A dummy key that is not 32 base64-encoded bytes.
    DummyKey,
    /// No user at all.
    Users,
    /// A login name no startup packet could carry.
    User,
    /// One login name listed twice.
    Duplicate,
    /// A record that is not the documented text form.
    Record,
    /// A salt that is not 16 base64-encoded bytes.
    Salt,
    /// A key that is not 32 base64-encoded bytes.
    Key,
}

impl std::fmt::Display for VerifierError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Format => "verifier file is not the documented JSON object",
            Self::Iterations => "verifier iterations must be 4096 to 100000",
            Self::Mismatch => "verifier iteration count does not match the common count",
            Self::DummyKey => "verifier dummy_key must be 32 base64-encoded bytes",
            Self::Users => "verifier file must list at least one user",
            Self::User => "verifier user must be 1 to 63 bytes",
            Self::Duplicate => "verifier file lists one user twice",
            Self::Record => {
                "verifier must use the SCRAM-SHA-256$iterations:salt$stored:server form"
            }
            Self::Salt => "verifier salt must be 16 base64-encoded bytes",
            Self::Key => "verifier keys must be 32 base64-encoded bytes",
        })
    }
}

impl std::error::Error for VerifierError {}

impl Verifiers {
    /// The count every challenge in this file advertises and derives with.
    pub(crate) fn iterations(&self) -> u32 {
        self.iterations
    }

    /// The file-wide key the dummy salt and keys are derived from.
    pub(crate) fn dummy_key(&self) -> &[u8; DUMMY_KEY_LEN] {
        &self.dummy_key
    }

    /// The record one exact login name holds, if the file lists it.
    pub(crate) fn verifier(&self, user: &str) -> Option<&Verifier> {
        self.users.get(user)
    }
}

impl Verifier {
    /// The salt this account's keys were derived with.
    pub(crate) fn salt(&self) -> &[u8; SALT_LEN] {
        &self.salt
    }

    /// `StoredKey`, the hash compared against the client's proof.
    pub(crate) fn stored_key(&self) -> &[u8; KEY_LEN] {
        &self.stored_key
    }

    /// `ServerKey`, which signs the server-final message.
    pub(crate) fn server_key(&self) -> &[u8; KEY_LEN] {
        &self.server_key
    }
}

/// Validates one whole verifier document: the common count and dummy key, then
/// every record against that count.
pub(crate) fn parse(contents: &[u8]) -> Result<Verifiers, VerifierError> {
    let document: Document =
        serde_json::from_slice(contents).map_err(|_error| VerifierError::Format)?;
    if !(MIN_ITERATIONS..=MAX_ITERATIONS).contains(&document.iterations) {
        return Err(VerifierError::Iterations);
    }
    let dummy_key = decode_fixed(&document.dummy_key).ok_or(VerifierError::DummyKey)?;
    if document.users.is_empty() {
        return Err(VerifierError::Users);
    }
    let mut users = HashMap::with_capacity(document.users.len());
    for record in &document.users {
        if record.user.is_empty() || record.user.len() > MAX_USER_LEN {
            return Err(VerifierError::User);
        }
        let verifier = parse_record(&record.verifier, document.iterations)?;
        if users.insert(record.user.clone(), verifier).is_some() {
            return Err(VerifierError::Duplicate);
        }
    }
    Ok(Verifiers {
        iterations: document.iterations,
        dummy_key,
        users,
    })
}

/// Splits one `SCRAM-SHA-256$iterations:salt$StoredKey:ServerKey` record into its
/// decoded parts, refusing anything the exchange could not replay.
fn parse_record(text: &str, iterations: u32) -> Result<Verifier, VerifierError> {
    let (settings, keys) = text
        .strip_prefix(SCRAM_PREFIX)
        .and_then(|rest| rest.split_once('$'))
        .ok_or(VerifierError::Record)?;
    let (count, salt) = settings.split_once(':').ok_or(VerifierError::Record)?;
    let (stored_key, server_key) = keys.split_once(':').ok_or(VerifierError::Record)?;
    // Digits only: the count is a number the generator wrote, not something the
    // integer parser may read as a sign or as surrounding space.
    if count.is_empty() || !count.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(VerifierError::Record);
    }
    let count: u32 = count.parse().map_err(|_error| VerifierError::Record)?;
    if count != iterations {
        return Err(VerifierError::Mismatch);
    }
    Ok(Verifier {
        salt: decode_fixed(salt).ok_or(VerifierError::Salt)?,
        stored_key: decode_fixed(stored_key).ok_or(VerifierError::Key)?,
        server_key: decode_fixed(server_key).ok_or(VerifierError::Key)?,
    })
}

/// Decodes one standard-base64 field that must hold exactly `N` bytes.
fn decode_fixed<const N: usize>(value: &str) -> Option<[u8; N]> {
    STANDARD.decode(value).ok()?.try_into().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A salt as the generator writes it.
    fn salt() -> String {
        STANDARD.encode([7u8; SALT_LEN])
    }

    /// One key as the generator writes it; a distinct byte keeps them apart.
    fn key(byte: u8) -> String {
        STANDARD.encode([byte; KEY_LEN])
    }

    /// One record in the PostgreSQL text form, with its own iteration count.
    fn record(iterations: u32) -> String {
        format!(
            "SCRAM-SHA-256${iterations}:{}${}:{}",
            salt(),
            key(1),
            key(2)
        )
    }

    /// A dummy key of the accepted length.
    fn dummy_key() -> String {
        STANDARD.encode([9u8; DUMMY_KEY_LEN])
    }

    /// A whole document from its three parts.
    fn document(iterations: u32, dummy_key: &str, users: &[(&str, String)]) -> String {
        let users: Vec<serde_json::Value> = users
            .iter()
            .map(|(user, verifier)| serde_json::json!({ "user": user, "verifier": verifier }))
            .collect();
        serde_json::json!({
            "iterations": iterations,
            "dummy_key": dummy_key,
            "users": users,
        })
        .to_string()
    }

    /// A valid document with two records at `iterations`.
    fn valid(iterations: u32) -> String {
        document(
            iterations,
            &dummy_key(),
            &[("alice", record(iterations)), ("bob", record(iterations))],
        )
    }

    /// The fixed reason one record is refused with, alone in a document.
    fn record_refusal(record: &str) -> VerifierError {
        let text = document(
            MIN_ITERATIONS,
            &dummy_key(),
            &[("alice", record.to_owned())],
        );
        parse(text.as_bytes()).err().expect("a refused record")
    }

    #[test]
    fn a_valid_document_carries_every_record_and_the_shared_settings() {
        let verifiers = parse(valid(MIN_ITERATIONS).as_bytes()).expect("a valid document");

        assert_eq!(verifiers.iterations(), MIN_ITERATIONS);
        assert_eq!(verifiers.dummy_key(), &[9u8; DUMMY_KEY_LEN]);
        let alice = verifiers.verifier("alice").expect("alice");
        assert_eq!(alice.salt(), &[7u8; SALT_LEN]);
        assert_eq!(alice.stored_key(), &[1u8; KEY_LEN]);
        assert_eq!(alice.server_key(), &[2u8; KEY_LEN]);
        assert!(verifiers.verifier("bob").is_some());
        // The lookup is exact: an unlisted name is unknown, not a near match.
        assert!(verifiers.verifier("Alice").is_none());
    }

    #[test]
    fn both_iteration_endpoints_are_accepted() {
        for iterations in [MIN_ITERATIONS, MAX_ITERATIONS] {
            let verifiers = parse(valid(iterations).as_bytes())
                .unwrap_or_else(|error| panic!("{iterations}: {error}"));
            assert_eq!(verifiers.iterations(), iterations);
        }
    }

    #[test]
    fn an_iteration_count_outside_the_range_is_refused() {
        for iterations in [MIN_ITERATIONS - 1, MAX_ITERATIONS + 1, 0] {
            let text = valid(iterations);
            assert_eq!(
                parse(text.as_bytes()).err(),
                Some(VerifierError::Iterations),
                "{iterations}"
            );
        }
    }

    #[test]
    fn one_record_must_carry_the_common_count() {
        let text = document(
            MIN_ITERATIONS,
            &dummy_key(),
            &[
                ("alice", record(MIN_ITERATIONS)),
                ("bob", record(MIN_ITERATIONS + 1)),
            ],
        );

        assert_eq!(
            parse(text.as_bytes()).err(),
            Some(VerifierError::Mismatch),
            "{text}"
        );
    }

    #[test]
    fn malformed_records_are_refused() {
        let long_salt = STANDARD.encode([7u8; SALT_LEN + 1]);
        let short_salt = STANDARD.encode([7u8; SALT_LEN - 1]);
        let short_key = STANDARD.encode([1u8; KEY_LEN - 1]);
        let long_key = STANDARD.encode([2u8; KEY_LEN + 1]);
        for (record, expected) in [
            (
                "SCRAM-SHA-1$4096:salt$stored:server".to_owned(),
                VerifierError::Record,
            ),
            (
                format!("SCRAM-SHA-256$4096:{}${}", salt(), key(1)),
                VerifierError::Record,
            ),
            (
                format!("SCRAM-SHA-256${}:{}${}:{}", salt(), salt(), key(1), key(2)),
                VerifierError::Record,
            ),
            (
                format!("SCRAM-SHA-256$many:{}${}:{}", salt(), key(1), key(2)),
                VerifierError::Record,
            ),
            (
                format!("SCRAM-SHA-256$+4096:{}${}:{}", salt(), key(1), key(2)),
                VerifierError::Record,
            ),
            (
                format!("SCRAM-SHA-256$4096:{}$not base64:{}", salt(), key(2)),
                VerifierError::Key,
            ),
            (
                format!("SCRAM-SHA-256$4096:{long_salt}${}:{}", key(1), key(2)),
                VerifierError::Salt,
            ),
            (
                format!("SCRAM-SHA-256$4096:{short_salt}${}:{}", key(1), key(2)),
                VerifierError::Salt,
            ),
            (
                format!("SCRAM-SHA-256$4096:{}${short_key}:{}", salt(), key(2)),
                VerifierError::Key,
            ),
            (
                format!("SCRAM-SHA-256$4096:{}${}:{long_key}", salt(), key(1)),
                VerifierError::Key,
            ),
            (
                format!("SCRAM-SHA-256$4096:{}${}:{}", salt(), key(1), key(2)).replace('$', "#"),
                VerifierError::Record,
            ),
        ] {
            assert_eq!(record_refusal(&record), expected, "{record}");
        }
    }

    #[test]
    fn a_document_needs_at_least_one_user() {
        let text = document(MIN_ITERATIONS, &dummy_key(), &[]);

        assert_eq!(
            parse(text.as_bytes()).err(),
            Some(VerifierError::Users),
            "{text}"
        );
    }

    #[test]
    fn a_user_is_listed_once_and_named_as_a_startup_packet_could() {
        let twice = document(
            MIN_ITERATIONS,
            &dummy_key(),
            &[
                ("alice", record(MIN_ITERATIONS)),
                ("alice", record(MIN_ITERATIONS)),
            ],
        );
        assert_eq!(
            parse(twice.as_bytes()).err(),
            Some(VerifierError::Duplicate),
            "{twice}"
        );
        for user in [String::new(), "u".repeat(MAX_USER_LEN + 1)] {
            let text = document(
                MIN_ITERATIONS,
                &dummy_key(),
                &[(user.as_str(), record(MIN_ITERATIONS))],
            );
            assert_eq!(
                parse(text.as_bytes()).err(),
                Some(VerifierError::User),
                "{} bytes",
                user.len()
            );
        }
    }

    #[test]
    fn a_dummy_key_of_another_shape_is_refused() {
        for dummy in [
            STANDARD.encode([9u8; DUMMY_KEY_LEN - 1]),
            STANDARD.encode([9u8; DUMMY_KEY_LEN + 1]),
            "not base64".to_owned(),
            String::new(),
        ] {
            let text = document(MIN_ITERATIONS, &dummy, &[("alice", record(MIN_ITERATIONS))]);
            assert_eq!(
                parse(text.as_bytes()).err(),
                Some(VerifierError::DummyKey),
                "{dummy}"
            );
        }
    }

    #[test]
    fn a_document_with_a_missing_or_unknown_field_is_refused() {
        let valid = valid(MIN_ITERATIONS);
        let with_extra: serde_json::Value = serde_json::json!({
            "iterations": MIN_ITERATIONS,
            "dummy_key": dummy_key(),
            "users": [{ "user": "alice", "verifier": record(MIN_ITERATIONS) }],
            "salt_length": SALT_LEN,
        });
        let record_extra: serde_json::Value = serde_json::json!({
            "iterations": MIN_ITERATIONS,
            "dummy_key": dummy_key(),
            "users": [{ "user": "alice", "verifier": record(MIN_ITERATIONS), "iterations": 4096 }],
        });
        let mut missing_dummy: serde_json::Value = serde_json::from_str(&valid).expect("document");
        missing_dummy
            .as_object_mut()
            .expect("an object")
            .remove("dummy_key");
        for text in [
            String::new(),
            "[]".to_owned(),
            with_extra.to_string(),
            record_extra.to_string(),
            missing_dummy.to_string(),
        ] {
            assert_eq!(
                parse(text.as_bytes()).err(),
                Some(VerifierError::Format),
                "{text}"
            );
        }
    }

    #[test]
    fn every_refusal_has_a_fixed_message() {
        for error in [
            VerifierError::Format,
            VerifierError::Iterations,
            VerifierError::Mismatch,
            VerifierError::DummyKey,
            VerifierError::Users,
            VerifierError::User,
            VerifierError::Duplicate,
            VerifierError::Record,
            VerifierError::Salt,
            VerifierError::Key,
        ] {
            assert!(error.to_string().starts_with("verifier "), "{error}");
        }
    }
}
