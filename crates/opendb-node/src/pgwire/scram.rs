//! The SCRAM-SHA-256 proof check and server signature.
//!
//! The verifier file stores `StoredKey` and `ServerKey`, never a password: the
//! client recovers its `ClientKey` candidate from the proof it sends, and this
//! module accepts the login only when the hash of that candidate is the stored
//! key. The comparison is constant-time, so the answer does not leak how much
//! of a forged proof matched. The server signature is the same HMAC shape over
//! the transcript, keyed with `ServerKey`.
//!
//! An unknown login takes the same exchange shape as a known one: its salt
//! and keys are derived from the file-wide dummy key, per login name, and the
//! challenge advertises the same salt length and iteration count as a real
//! record. The proof then verifies against those keys exactly as a real one
//! would, and the caller refuses the login for its absence alone.
//!
//! The client's two messages are read here too: `first` bounds and validates the
//! initial response that carries the nonce, and `final_message` checks the
//! response that carries the proof against what the exchange issued. The bytes
//! kept for the transcript are the ones that passed validation.
#![allow(dead_code)]

mod final_message;
mod first;

pub(crate) use final_message::{auth_message, parse_final};
pub(crate) use first::parse_initial;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ring::digest::{SHA256, digest};
use ring::hmac::{HMAC_SHA256, Key, sign};
use ring::rand::{SecureRandom, SystemRandom};
use subtle::ConstantTimeEq;

use super::verifiers::Verifiers;

/// Length of `StoredKey`, `ServerKey` and a client proof, in bytes.
const KEY_LEN: usize = 32;
/// Length of one account's salt, in bytes: the dummy salt matches it.
const SALT_LEN: usize = 16;
/// Random bytes appended to the client's nonce to form the server nonce.
const NONCE_RANDOM_LEN: usize = 18;
/// Largest SASL frame accepted, its own length word included and its `p` tag
/// excluded. Both client messages of one exchange share the cap.
const MAX_SASL_FRAME_LEN: usize = 8 * 1024;
/// Domain labels of the dummy derivation, one per derived value, so the salt
/// can never be replayed as a key or the other way round.
const DUMMY_SALT_LABEL: &[u8] = b"opendb pgwire scram dummy salt\0";
const DUMMY_STORED_KEY_LABEL: &[u8] = b"opendb pgwire scram dummy stored key\0";
const DUMMY_SERVER_KEY_LABEL: &[u8] = b"opendb pgwire scram dummy server key\0";

/// Why one client message of the exchange is refused. The set is closed, so the
/// reply a peer earns is chosen from the failure and never from the bytes that
/// caused it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScramError {
    /// A well-framed selection of a mechanism this server did not advertise.
    Mechanism,
    /// An attribute, nonce, binding or proof this exchange cannot use.
    Malformed,
    /// A well-formed message of the other stage of the exchange.
    Stage,
}

impl ScramError {
    /// The SQLSTATE of the one FATAL this failure earns.
    pub(crate) fn sqlstate(self) -> &'static str {
        match self {
            Self::Mechanism => "28000",
            Self::Malformed | Self::Stage => "08P01",
        }
    }

    /// The fixed primary text of that FATAL.
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Mechanism => "unsupported SASL mechanism",
            Self::Malformed | Self::Stage => "invalid SCRAM response",
        }
    }
}

/// Validates one SASL frame's length word before its payload is allocated: a
/// frame carries its own four bytes and at least one byte of message, and the
/// exchange caps every frame at 8 KiB.
pub(crate) fn sasl_payload_len(len: u32) -> Result<usize, ScramError> {
    let len = usize::try_from(len).map_err(|_error| ScramError::Malformed)?;
    if !(5..=MAX_SASL_FRAME_LEN).contains(&len) {
        return Err(ScramError::Malformed);
    }
    Ok(len - 4)
}

/// One `name=value` attribute of a client message, with the offset of its first
/// byte so a caller can keep the exact bytes it arrived in.
struct Attribute<'a> {
    name: u8,
    value: &'a [u8],
    at: usize,
}

/// Splits one client message into its attributes. A name is one ASCII letter and
/// a value runs to the next comma, so a segment without `=`, a name that is not a
/// letter and a repeated name are refused: a second `r=` is how a peer would make
/// two nonces true at once. The reserved mandatory extension `m=` is refused here
/// as well, because neither stage implements an extension a peer may require.
/// Other extensions are ignored and stay in the bytes their message is kept from.
fn attributes(message: &[u8]) -> Result<Vec<Attribute<'_>>, ScramError> {
    let mut parsed: Vec<Attribute<'_>> = Vec::new();
    let mut at = 0;
    for segment in message.split(|byte| *byte == b',') {
        if segment.len() < 2 || segment[1] != b'=' || !segment[0].is_ascii_alphabetic() {
            return Err(ScramError::Malformed);
        }
        let name = segment[0];
        if name == b'm' || parsed.iter().any(|other| other.name == name) {
            return Err(ScramError::Malformed);
        }
        parsed.push(Attribute {
            name,
            value: &segment[2..],
            at,
        });
        at += segment.len() + 1;
    }
    Ok(parsed)
}

/// HMAC-SHA-256 of `data` under `key`, as the fixed-size array every SCRAM
/// key and signature here takes.
fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; KEY_LEN] {
    let key = Key::new(HMAC_SHA256, key);
    sign(&key, data)
        .as_ref()
        .try_into()
        .expect("an HMAC-SHA-256 tag is 32 bytes")
}

/// Whether `proof` proves knowledge of the password behind `stored_key` for
/// this `auth_message`: recover the client key the proof was made with, hash
/// it, and compare against the stored key without leaking where they differ.
pub(crate) fn verify_proof(
    stored_key: &[u8; KEY_LEN],
    auth_message: &[u8],
    proof: &[u8; KEY_LEN],
) -> bool {
    let client_signature = hmac_sha256(stored_key, auth_message);
    let mut recovered = [0u8; KEY_LEN];
    for index in 0..KEY_LEN {
        recovered[index] = proof[index] ^ client_signature[index];
    }
    bool::from(digest(&SHA256, &recovered).as_ref().ct_eq(&stored_key[..]))
}

/// The server-final `v=` value for one transcript: HMAC-SHA-256 of the auth
/// message under `ServerKey`.
pub(crate) fn server_signature(server_key: &[u8; KEY_LEN], auth_message: &[u8]) -> [u8; KEY_LEN] {
    hmac_sha256(server_key, auth_message)
}

/// The server nonce for one login: the client's nonce with fresh random bytes
/// in base64 appended, so a replayed client nonce never yields the same
/// challenge twice. No nonce at all to extend, or a failed random source,
/// leaves nothing sound to send.
pub(crate) fn server_nonce(client_nonce: &str) -> Option<String> {
    if client_nonce.is_empty() {
        return None;
    }
    let mut random = [0u8; NONCE_RANDOM_LEN];
    SystemRandom::new().fill(&mut random).ok()?;
    Some(format!("{client_nonce}{}", STANDARD.encode(random)))
}

/// What one server-first message is built from: a salt, the two keys the
/// exchange runs on, their shared count, and whether a real record stands
/// behind them. Both lookup paths hand back this shape, so the exchange code
/// cannot tell a known login from an unknown one until it checks presence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Challenge {
    salt: [u8; SALT_LEN],
    stored_key: [u8; KEY_LEN],
    server_key: [u8; KEY_LEN],
    iterations: u32,
    present: bool,
}

impl Challenge {
    /// The salt this challenge advertises.
    pub(crate) fn salt(&self) -> &[u8; SALT_LEN] {
        &self.salt
    }

    /// The key a proof for this challenge is checked against.
    pub(crate) fn stored_key(&self) -> &[u8; KEY_LEN] {
        &self.stored_key
    }

    /// The key this challenge's server signature is made with.
    pub(crate) fn server_key(&self) -> &[u8; KEY_LEN] {
        &self.server_key
    }

    /// The count this challenge advertises, real record or dummy alike.
    pub(crate) fn iterations(&self) -> u32 {
        self.iterations
    }

    /// Whether the verifier file lists the login this challenge is for.
    pub(crate) fn is_present(&self) -> bool {
        self.present
    }
}

#[cfg(test)]
thread_local! {
    /// Dummy derivations performed on this thread, counted so a test can
    /// assert both challenge paths pay the same derivation work without
    /// measuring time. Test builds only; shipping code carries no counter.
    static DUMMY_DERIVATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn dummy_derivation_count() -> usize {
    DUMMY_DERIVATIONS.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(crate) fn reset_dummy_derivation_count() {
    DUMMY_DERIVATIONS.with(|count| count.set(0));
}

/// Derives one dummy value: the file-wide dummy key over a domain label and
/// the login name, so each value is stable per user and distinct per use.
fn dummy_value(dummy_key: &[u8; KEY_LEN], label: &[u8], user: &str) -> [u8; KEY_LEN] {
    #[cfg(test)]
    DUMMY_DERIVATIONS.with(|count| count.set(count.get() + 1));
    let mut message = label.to_vec();
    message.extend_from_slice(user.as_bytes());
    hmac_sha256(dummy_key, &message)
}

/// The challenge an unknown login is given: a 16-byte dummy salt (the first
/// half of its derivation, like a real record's) and dummy keys, all derived
/// from the dummy key and stable for the name across connections.
pub(crate) fn dummy_challenge(dummy_key: &[u8; KEY_LEN], user: &str, iterations: u32) -> Challenge {
    let salt: [u8; SALT_LEN] = dummy_value(dummy_key, DUMMY_SALT_LABEL, user)[..SALT_LEN]
        .try_into()
        .expect("a truncated HMAC is a salt");
    Challenge {
        salt,
        stored_key: dummy_value(dummy_key, DUMMY_STORED_KEY_LABEL, user),
        server_key: dummy_value(dummy_key, DUMMY_SERVER_KEY_LABEL, user),
        iterations,
        present: false,
    }
}

/// The challenge one exact login name is given: its record when the file
/// lists it, the dummy derivation when it does not, both at the file's count.
/// The dummy derivation runs on both paths — the known login's three HMACs
/// are computed and discarded — so issuing a challenge costs the same work
/// whether the file lists the name or not, and the response time of the
/// server-first message does not name which logins exist.
pub(crate) fn challenge(verifiers: &Verifiers, user: &str) -> Challenge {
    let dummy = dummy_challenge(verifiers.dummy_key(), user, verifiers.iterations());
    match verifiers.verifier(user) {
        Some(verifier) => Challenge {
            salt: *verifier.salt(),
            stored_key: *verifier.stored_key(),
            server_key: *verifier.server_key(),
            iterations: verifiers.iterations(),
            present: true,
        },
        None => dummy,
    }
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;

    use super::super::verifiers::{Verifiers, parse};
    use super::*;

    /// One base64 key of the accepted length.
    fn key(text: &str) -> [u8; KEY_LEN] {
        STANDARD
            .decode(text)
            .expect("base64 key")
            .try_into()
            .expect("a 32-byte key")
    }

    /// The RFC 7677 section 3 exchange for user `user` and password `pencil`,
    /// as its three auth-message parts and the keys that exchange derives.
    /// The client-final part stops before the comma that precedes `p=`.
    fn rfc_transcript() -> ([u8; KEY_LEN], [u8; KEY_LEN], Vec<u8>, [u8; KEY_LEN]) {
        let stored_key = key("WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=");
        let server_key = key("wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU=");
        let proof = key("dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=");
        let auth_message = concat!(
            "n=user,r=rOprNGfwEbeRWgbNEkqO,",
            "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,",
            "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,",
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0",
        )
        .as_bytes()
        .to_vec();
        (stored_key, server_key, auth_message, proof)
    }

    #[test]
    fn the_rfc_7677_transcript_verifies_and_signs() {
        let (stored_key, server_key, auth_message, proof) = rfc_transcript();

        assert!(verify_proof(&stored_key, &auth_message, &proof));
        assert_eq!(
            STANDARD.encode(server_signature(&server_key, &auth_message)),
            "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
        );
    }

    #[test]
    fn a_changed_proof_is_refused() {
        let (stored_key, _server_key, auth_message, mut proof) = rfc_transcript();
        proof[0] ^= 1;

        assert!(!verify_proof(&stored_key, &auth_message, &proof));
    }

    /// A verifier file with one record, `alice`, at 4,096 iterations.
    fn verifiers() -> Verifiers {
        let document = serde_json::json!({
            "iterations": 4096,
            "dummy_key": STANDARD.encode([9u8; KEY_LEN]),
            "users": [{
                "user": "alice",
                "verifier": format!(
                    "SCRAM-SHA-256$4096:{}${}:{}",
                    STANDARD.encode([7u8; SALT_LEN]),
                    STANDARD.encode([1u8; KEY_LEN]),
                    STANDARD.encode([2u8; KEY_LEN])
                ),
            }],
        });
        parse(document.to_string().as_bytes()).expect("a valid verifier file")
    }

    #[test]
    fn the_dummy_challenge_is_stable_per_user() {
        let verifiers = verifiers();
        let first = challenge(&verifiers, "mallory");

        assert_eq!(first, challenge(&verifiers, "mallory"));
        assert_eq!(first, dummy_challenge(&[9u8; KEY_LEN], "mallory", 4096));
        assert_ne!(first, challenge(&verifiers, "bob"));
        assert_ne!(
            first,
            dummy_challenge(&[8u8; KEY_LEN], "mallory", first.iterations())
        );
        assert!(!first.is_present());
    }

    #[test]
    fn known_and_unknown_challenges_share_salt_length_and_count() {
        let verifiers = verifiers();
        let known = challenge(&verifiers, "alice");
        let unknown = challenge(&verifiers, "mallory");

        assert!(known.is_present());
        assert_eq!(known.salt(), &[7u8; SALT_LEN]);
        assert_eq!(known.stored_key(), &[1u8; KEY_LEN]);
        assert_eq!(known.server_key(), &[2u8; KEY_LEN]);
        assert_eq!(
            STANDARD.encode(unknown.salt()).len(),
            STANDARD.encode(known.salt()).len()
        );
        assert_eq!(unknown.iterations(), known.iterations());
        assert_eq!(unknown.iterations(), verifiers.iterations());
    }

    #[test]
    fn known_and_unknown_challenges_both_pay_the_dummy_derivation() {
        // Structural stand-in for a timing measurement: both paths derive the
        // salt and the two dummy keys (three HMACs) before anything is sent,
        // so neither path is cheaper to a peer averaging response times.
        let verifiers = verifiers();

        reset_dummy_derivation_count();
        let known = challenge(&verifiers, "alice");
        assert!(known.is_present());
        assert_eq!(
            dummy_derivation_count(),
            3,
            "the known path derives the dummy"
        );

        reset_dummy_derivation_count();
        let unknown = challenge(&verifiers, "mallory");
        assert!(!unknown.is_present());
        assert_eq!(
            dummy_derivation_count(),
            3,
            "the unknown path derives the same dummy"
        );
    }

    #[test]
    fn the_server_nonce_extends_the_client_nonce_with_random_bytes() {
        let nonce = server_nonce("clientnonce").expect("a server nonce");

        assert!(nonce.starts_with("clientnonce"));
        let suffix = &nonce["clientnonce".len()..];
        assert_eq!(
            STANDARD.decode(suffix).expect("base64").len(),
            NONCE_RANDOM_LEN
        );
        assert_ne!(nonce, server_nonce("clientnonce").expect("a server nonce"));
        assert!(server_nonce("").is_none());
    }
}
