//! The SCRAM-SHA-256 proof check and server signature.
//!
//! The verifier file stores `StoredKey` and `ServerKey`, never a password: the
//! client recovers its `ClientKey` candidate from the proof it sends, and this
//! module accepts the login only when the hash of that candidate is the stored
//! key. The comparison is constant-time, so the answer does not leak how much
//! of a forged proof matched. The server signature is the same HMAC shape over
//! the transcript, keyed with `ServerKey`.
#![allow(dead_code)]

use ring::digest::{SHA256, digest};
use ring::hmac::{HMAC_SHA256, Key, sign};
use subtle::ConstantTimeEq;

/// Length of `StoredKey`, `ServerKey` and a client proof, in bytes.
const KEY_LEN: usize = 32;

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

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;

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
}
