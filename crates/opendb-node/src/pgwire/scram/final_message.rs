//! The client-final message of one SCRAM-SHA-256 exchange.
//!
//! This response re-encodes the GS2 header the exchange started with, echoes the
//! server nonce unchanged and ends with one client proof. Only the bytes before
//! that proof belong to the transcript, so they are kept exactly as they arrived:
//! the proof is checked against them and the server signs the same bytes back.
//! Anything else in the message — an attribute in another place, a binding that
//! is not the header this exchange issued, a nonce that is not the one it sent —
//! is refused here, before a proof can make any of it true.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use super::{KEY_LEN, ScramError, attributes};

/// What the client-final message hands the exchange.
pub(crate) struct ClientFinal<'a> {
    /// The exact client-final-without-proof bytes: the last transcript part.
    without_proof: &'a [u8],
    /// The proof the client claims knowledge of the password with.
    proof: [u8; KEY_LEN],
}

impl ClientFinal<'_> {
    /// The bytes the proof was made over, as they arrived.
    pub(crate) fn without_proof(&self) -> &[u8] {
        self.without_proof
    }

    /// The proof to check against the stored key.
    pub(crate) fn proof(&self) -> &[u8; KEY_LEN] {
        &self.proof
    }
}

/// Validates one SASLResponse body against what the exchange issued: the binding
/// must be the GS2 header re-encoded, the nonce must be the server nonce
/// unchanged, and the last attribute must be one 32-byte proof.
///
/// The grammar of the message without its proof is the binding, then the nonce,
/// then optional extensions, so an attribute in another place is refused rather
/// than replayed as part of the transcript.
pub(crate) fn parse_final<'a>(
    payload: &'a [u8],
    gs2_header: &[u8],
    server_nonce: &str,
) -> Result<ClientFinal<'a>, ScramError> {
    // Every byte of this message is a printable attribute: a NUL means the peer
    // sent the initial response again, which is the response of the other stage.
    if payload.contains(&0) {
        return Err(ScramError::Stage);
    }
    let attributes = attributes(payload)?;
    let binding = attributes.first().ok_or(ScramError::Malformed)?;
    let nonce = attributes.get(1).ok_or(ScramError::Malformed)?;
    let proof = attributes.last().ok_or(ScramError::Malformed)?;
    if binding.name != b'c' || nonce.name != b'r' || proof.name != b'p' {
        return Err(ScramError::Malformed);
    }
    let decoded = STANDARD
        .decode(binding.value)
        .map_err(|_error| ScramError::Malformed)?;
    if decoded.as_slice() != gs2_header {
        return Err(ScramError::Malformed);
    }
    if nonce.value != server_nonce.as_bytes() {
        return Err(ScramError::Malformed);
    }
    // The proof is the last attribute, so the transcript stops at the comma
    // before it: every byte up to there is what the client hashed.
    let end = proof.at.checked_sub(1).ok_or(ScramError::Malformed)?;
    if payload.get(end) != Some(&b',') {
        return Err(ScramError::Malformed);
    }
    let proof: [u8; KEY_LEN] = STANDARD
        .decode(proof.value)
        .map_err(|_error| ScramError::Malformed)?
        .try_into()
        .map_err(|_error| ScramError::Malformed)?;
    Ok(ClientFinal {
        without_proof: &payload[..end],
        proof,
    })
}

/// The RFC 5802 auth message: the client-first-bare bytes, the server-first
/// message and the client-final message without its proof, comma-separated. It is
/// built from the exact bytes that crossed the connection, because a re-encoded
/// field would be a different transcript than the client hashed.
pub(crate) fn auth_message(
    client_first_bare: &[u8],
    server_first: &[u8],
    client_final_without_proof: &[u8],
) -> Vec<u8> {
    let mut message = Vec::with_capacity(
        client_first_bare.len() + server_first.len() + client_final_without_proof.len() + 2,
    );
    message.extend_from_slice(client_first_bare);
    message.push(b',');
    message.extend_from_slice(server_first);
    message.push(b',');
    message.extend_from_slice(client_final_without_proof);
    message
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;

    use super::super::{server_signature, verify_proof};
    use super::*;

    /// The client-first-bare bytes of RFC 7677 section 3, for `user`/`pencil`.
    const CLIENT_FIRST_BARE: &[u8] = b"n=user,r=rOprNGfwEbeRWgbNEkqO";
    /// The nonce that exchange's server sends back.
    const SERVER_NONCE: &str = "rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
    /// The proof that exchange's client sends.
    const PROOF: &str = "dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";

    /// One base64 key of the accepted length.
    fn key(text: &str) -> [u8; KEY_LEN] {
        STANDARD
            .decode(text)
            .expect("base64 key")
            .try_into()
            .expect("a 32-byte key")
    }

    /// The server-first message of the same exchange.
    fn server_first() -> String {
        format!("r={SERVER_NONCE},s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
    }

    /// The client-final message this exchange's client sends.
    fn client_final() -> String {
        format!("c=biws,r={SERVER_NONCE},p={PROOF}")
    }

    /// The fixed reason one client-final body is refused with.
    fn refusal(payload: &str) -> Option<ScramError> {
        parse_final(payload.as_bytes(), b"n,,", SERVER_NONCE).err()
    }

    #[test]
    fn the_rfc_7677_client_final_keeps_its_transcript_and_proof() {
        let without_proof = format!("c=biws,r={SERVER_NONCE}");
        let payload = client_final();
        let final_message = parse_final(payload.as_bytes(), b"n,,", SERVER_NONCE)
            .unwrap_or_else(|error| panic!("{error:?}"));

        assert_eq!(final_message.without_proof(), without_proof.as_bytes());
        let transcript = auth_message(
            CLIENT_FIRST_BARE,
            server_first().as_bytes(),
            final_message.without_proof(),
        );
        let stored_key = key("WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=");
        let server_key = key("wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU=");
        assert!(verify_proof(
            &stored_key,
            &transcript,
            final_message.proof()
        ));
        assert_eq!(
            STANDARD.encode(server_signature(&server_key, &transcript)),
            "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
        );
    }

    #[test]
    fn a_binding_that_is_not_the_gs2_header_is_refused() {
        // The `y` flag has its own encoding, so the same header must come back.
        let with_y = format!("c=eSws,r={SERVER_NONCE},p={PROOF}");
        assert!(parse_final(with_y.as_bytes(), b"y,,", SERVER_NONCE).is_ok());
        assert_eq!(
            parse_final(client_final().as_bytes(), b"y,,", SERVER_NONCE).err(),
            Some(ScramError::Malformed)
        );
        for binding in ["c=not base64,r=", "c=Yml3cw==,r="] {
            let payload = format!("{binding}{SERVER_NONCE},p={PROOF}");
            assert_eq!(refusal(&payload), Some(ScramError::Malformed), "{binding}");
        }
    }

    #[test]
    fn a_nonce_other_than_the_server_nonce_is_refused() {
        for nonce in [
            format!("{SERVER_NONCE}x"),
            SERVER_NONCE[..SERVER_NONCE.len() - 1].to_owned(),
            "rOprNGfwEbeRWgbNEkqO".to_owned(),
            String::new(),
        ] {
            let payload = format!("c=biws,r={nonce},p={PROOF}");
            assert_eq!(refusal(&payload), Some(ScramError::Malformed), "{nonce:?}");
        }
    }

    #[test]
    fn a_proof_of_another_length_or_shape_is_refused() {
        for proof in [
            STANDARD.encode([0u8; KEY_LEN - 1]),
            STANDARD.encode([0u8; KEY_LEN + 1]),
            "not base64".to_owned(),
            String::new(),
        ] {
            let payload = format!("c=biws,r={SERVER_NONCE},p={proof}");
            assert_eq!(refusal(&payload), Some(ScramError::Malformed), "{proof}");
        }
    }

    #[test]
    fn malformed_duplicate_and_misplaced_attributes_are_refused() {
        let nonce = SERVER_NONCE;
        for payload in [
            String::new(),
            "c=biws".to_owned(),
            format!("c=biws,r={nonce}"),
            format!("p={PROOF},c=biws,r={nonce}"),
            format!("r={nonce},c=biws,p={PROOF}"),
            format!("c=biws,c=biws,r={nonce},p={PROOF}"),
            format!("c=biws,r={nonce},p={PROOF},p={PROOF}"),
            format!("c=biws,r={nonce},p={PROOF},extension"),
            format!("c=biws,r={nonce},m=extension,p={PROOF}"),
            format!("c=,r={nonce},p={PROOF}"),
            format!("c=biws,r=,p={PROOF}"),
            format!("c=biws,r={nonce},p={PROOF},"),
        ] {
            assert_eq!(
                refusal(&payload),
                Some(ScramError::Malformed),
                "{payload:?}"
            );
        }
    }

    #[test]
    fn attributes_between_the_nonce_and_the_proof_are_ignored() {
        let payload = format!("c=biws,r={SERVER_NONCE},X=extension,p={PROOF}");
        let final_message = parse_final(payload.as_bytes(), b"n,,", SERVER_NONCE)
            .unwrap_or_else(|error| panic!("{error:?}"));

        assert_eq!(
            final_message.without_proof(),
            format!("c=biws,r={SERVER_NONCE},X=extension").as_bytes()
        );
    }

    #[test]
    fn the_initial_response_is_the_other_stage() {
        let mut payload = b"SCRAM-SHA-256\0".to_vec();
        payload.extend_from_slice(&11_i32.to_be_bytes());
        payload.extend_from_slice(b"n,,n=user,r=");

        assert_eq!(
            parse_final(&payload, b"n,,", SERVER_NONCE).err(),
            Some(ScramError::Stage)
        );
        assert_eq!(ScramError::Stage.sqlstate(), "08P01");
        assert_eq!(ScramError::Stage.message(), "invalid SCRAM response");
    }
}
