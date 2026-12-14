//! The client-first message of one SCRAM-SHA-256 exchange.
//!
//! An initial response names the mechanism, declares the length of the client
//! message behind it and carries the GS2 header with the client-first-bare
//! attributes. What passes here is kept byte for byte: the bare part is the first
//! third of the transcript the proof is later checked against, so a message this
//! module accepted is one the exchange can replay exactly. The declared length is
//! compared with the bytes actually present instead of trusted, and the nonce is
//! bounded before it is extended, so neither a short frame nor a long nonce can
//! shape the challenge the server sends back.

use super::{ScramError, attributes};

/// The one mechanism this server advertises, NUL-terminated on the wire.
const MECHANISM: &[u8] = b"SCRAM-SHA-256";
/// The GS2 headers accepted: `n` for a client that uses no channel binding, `y`
/// for one that could but believes this server does not offer it. The `p=` form
/// needs SCRAM-SHA-256-PLUS, which is not advertised, and an authzid —
/// `n,a=login,` — would authenticate one login and open another's session.
const GS2_HEADERS: [&[u8]; 2] = [b"n,,", b"y,,"];
/// Longest client nonce accepted, in printable bytes.
const MAX_NONCE_LEN: usize = 256;

/// What the client-first message hands the exchange.
pub(crate) struct ClientFirst<'a> {
    /// The exact GS2 header, which the client's binding must re-encode.
    gs2_header: &'a [u8],
    /// The client nonce, before the server extends it.
    nonce: &'a str,
    /// The exact client-first-bare bytes: the first part of the transcript.
    bare: &'a [u8],
}

impl<'a> ClientFirst<'a> {
    /// The GS2 header this exchange started with.
    pub(crate) fn gs2_header(&self) -> &'a [u8] {
        self.gs2_header
    }

    /// The nonce the server nonce extends.
    pub(crate) fn nonce(&self) -> &'a str {
        self.nonce
    }

    /// The client-first-bare bytes the transcript starts with.
    pub(crate) fn bare(&self) -> &'a [u8] {
        self.bare
    }
}

/// Reads one SASLInitialResponse body: the selected mechanism, the initial length
/// the client declared and the client-first message behind it.
///
/// A frame without a mechanism name is the response of the other stage rather
/// than a malformed initial one, and a name other than the advertised mechanism
/// is a policy refusal: the client picked something this server never offered.
pub(crate) fn parse_initial(payload: &[u8]) -> Result<ClientFirst<'_>, ScramError> {
    let at = payload
        .iter()
        .position(|byte| *byte == 0)
        .ok_or(ScramError::Stage)?;
    if &payload[..at] != MECHANISM {
        return Err(ScramError::Mechanism);
    }
    let rest = &payload[at + 1..];
    let declared = rest.get(..4).ok_or(ScramError::Malformed)?;
    let declared = i32::from_be_bytes(declared.try_into().expect("four bytes"));
    let declared = usize::try_from(declared).map_err(|_error| ScramError::Malformed)?;
    let message = rest.get(4..).ok_or(ScramError::Malformed)?;
    if message.len() != declared {
        return Err(ScramError::Malformed);
    }
    let gs2_header = GS2_HEADERS
        .into_iter()
        .find(|header| message.starts_with(header))
        .ok_or(ScramError::Malformed)?;
    let bare = &message[gs2_header.len()..];
    let attributes = attributes(bare)?;
    // RFC 5802 fixes the order of client-first-message-bare: the username
    // attribute, then the nonce, then the optional extensions. `attributes`
    // refuses the reserved `m=` prefix and a repeated name, so the first two
    // attributes are exactly the two required ones, in that order, or this is
    // not a client-first message. The login name the packet names is the one
    // looked up, so the SCRAM `n=` may be empty or a placeholder and its value
    // is not read here: PostgreSQL accepts an empty username, not a reordering.
    let mut required = attributes.iter();
    if required.next().map(|attribute| attribute.name) != Some(b'n') {
        return Err(ScramError::Malformed);
    }
    let Some(nonce) = required
        .next()
        .filter(|attribute| attribute.name == b'r')
        .map(|attribute| attribute.value)
    else {
        return Err(ScramError::Malformed);
    };
    if !nonce_is_sound(nonce) {
        return Err(ScramError::Malformed);
    }
    Ok(ClientFirst {
        gs2_header,
        nonce: std::str::from_utf8(nonce).map_err(|_error| ScramError::Malformed)?,
        bare,
    })
}

/// Whether `nonce` is a client nonce the exchange can extend: a nonempty run of
/// printable ASCII up to the cap. The server nonce is that run plus base64, so
/// this keeps the challenge free of separators and control bytes.
fn nonce_is_sound(nonce: &[u8]) -> bool {
    !nonce.is_empty() && nonce.len() <= MAX_NONCE_LEN && nonce.iter().all(u8::is_ascii_graphic)
}

#[cfg(test)]
mod tests {
    use super::super::{MAX_SASL_FRAME_LEN, sasl_payload_len};
    use super::*;

    /// One initial response: the mechanism, the declared length and the message,
    /// with the length word the client wrote rather than the accurate one.
    fn initial(mechanism: &str, declared: i32, message: &[u8]) -> Vec<u8> {
        let mut payload = mechanism.as_bytes().to_vec();
        payload.push(0);
        payload.extend_from_slice(&declared.to_be_bytes());
        payload.extend_from_slice(message);
        payload
    }

    /// The body a client sends for one GS2 header and client-first-bare, with an
    /// accurate length.
    fn request(gs2_header: &[u8], bare: &[u8]) -> Vec<u8> {
        let mut message = gs2_header.to_vec();
        message.extend_from_slice(bare);
        initial("SCRAM-SHA-256", message.len() as i32, &message)
    }

    #[test]
    fn both_accepted_gs2_flags_keep_the_transcript_bytes() {
        for gs2_header in GS2_HEADERS {
            let bare = b"n=alice,r=rOprNGfwEbeRWgbNEkqO";
            let payload = request(gs2_header, bare);
            let client = parse_initial(&payload).expect("an initial response");

            assert_eq!(client.gs2_header(), gs2_header);
            assert_eq!(client.nonce(), "rOprNGfwEbeRWgbNEkqO");
            assert_eq!(client.bare(), bare);
        }
    }

    #[test]
    fn a_placeholder_login_name_is_accepted() {
        // PostgreSQL accepts an empty or placeholder SCRAM username: the login
        // the packet names is the one looked up, so its value is not read.
        for bare in [&b"n=,r=abc"[..], b"n=*,r=abc"] {
            let payload = request(b"n,,", bare);
            let client = parse_initial(&payload).expect("an initial response");

            assert_eq!(client.nonce(), "abc");
            assert_eq!(client.bare(), bare);
        }
    }

    #[test]
    fn a_bare_part_out_of_rfc_5802_order_is_refused() {
        // The grammar is username then nonce: a client that swaps the two
        // required attributes is refused even though both are present and well
        // formed, because the message it sent is not a client-first one.
        for bare in [
            &b"r=abc,n=alice"[..],
            b"r=abc,n=",
            b"r=rOprNGfwEbeRWgbNEkqO,n=alice,x=1",
        ] {
            let payload = request(b"n,,", bare);
            assert_eq!(
                parse_initial(&payload).err(),
                Some(ScramError::Malformed),
                "{:?}",
                std::str::from_utf8(bare)
            );
        }
    }

    #[test]
    fn a_reserved_mandatory_extension_is_refused_wherever_it_appears() {
        // `m=` asks the peer to implement an extension or fail, and neither
        // stage implements one, so the refusal cannot depend on its position.
        for bare in [
            &b"m=first,n=alice,r=abc"[..],
            b"n=alice,m=second,r=abc",
            b"n=alice,r=abc,m=third",
        ] {
            let payload = request(b"n,,", bare);
            assert_eq!(
                parse_initial(&payload).err(),
                Some(ScramError::Malformed),
                "{:?}",
                std::str::from_utf8(bare)
            );
        }
    }

    #[test]
    fn a_non_reserved_extension_keeps_the_transcript_bytes() {
        // Extensions after the nonce are allowed; the bare part stays byte for
        // byte because the proof is checked against it.
        let bare = b"n=alice,r=abc,x=1";
        let payload = request(b"n,,", bare);
        let client = parse_initial(&payload).expect("an initial response");

        assert_eq!(client.nonce(), "abc");
        assert_eq!(client.bare(), bare);
    }

    #[test]
    fn an_unadvertised_mechanism_is_a_policy_refusal() {
        for mechanism in ["SCRAM-SHA-256-PLUS", "SCRAM-SHA-1", "SCRAM-SHA-256X", ""] {
            let payload = initial(mechanism, 0, b"");
            assert_eq!(
                parse_initial(&payload).err(),
                Some(ScramError::Mechanism),
                "{mechanism}"
            );
        }
        assert_eq!(ScramError::Mechanism.sqlstate(), "28000");
        assert_eq!(
            ScramError::Mechanism.message(),
            "unsupported SASL mechanism"
        );
    }

    #[test]
    fn a_declared_length_this_frame_does_not_carry_is_refused() {
        let bare = b"n=alice,r=abc";
        let mut message = b"n,,".to_vec();
        message.extend_from_slice(bare);
        for declared in [-1, 0, message.len() as i32 - 1, message.len() as i32 + 1] {
            let payload = initial("SCRAM-SHA-256", declared, &message);
            assert_eq!(
                parse_initial(&payload).err(),
                Some(ScramError::Malformed),
                "{declared}"
            );
        }
        let mut truncated = b"SCRAM-SHA-256\0".to_vec();
        truncated.extend_from_slice(&[0, 0, 0]);
        assert_eq!(parse_initial(&truncated).err(), Some(ScramError::Malformed));
    }

    #[test]
    fn a_gs2_header_this_exchange_cannot_honour_is_refused() {
        for gs2_header in [
            &b"n,a=admin,"[..],
            b"y,a=admin,",
            b"p=tls-server-end-point,,",
            b"p=,",
            b"n,",
            b"",
            b"nn,,",
        ] {
            let payload = request(gs2_header, b"n=alice,r=abc");
            assert_eq!(
                parse_initial(&payload).err(),
                Some(ScramError::Malformed),
                "{:?}",
                std::str::from_utf8(gs2_header)
            );
        }
    }

    #[test]
    fn malformed_attributes_and_nonces_are_refused() {
        let long_nonce = format!("n=alice,r={}", "a".repeat(MAX_NONCE_LEN + 1));
        for bare in [
            &b"r=abc"[..],
            b"n=alice",
            b"n=alice,r=abc,r=def",
            b"n=alice,n=bob,r=abc",
            b"n=alice,r=abc,m=extension",
            b"n=alice,r=",
            b"n=alice,r=abc def",
            b"n=alice,r=abc\x7f",
            b"n=alice,r=abc,",
            b"n=alice,r=abc,extension",
            b"n=alice,r=abc,=value",
            long_nonce.as_bytes(),
        ] {
            let payload = request(b"n,,", bare);
            assert_eq!(
                parse_initial(&payload).err(),
                Some(ScramError::Malformed),
                "{:?}",
                std::str::from_utf8(bare)
            );
        }
    }

    #[test]
    fn a_sasl_frame_is_bounded_before_its_payload_exists() {
        assert_eq!(sasl_payload_len(5), Ok(1));
        assert_eq!(
            sasl_payload_len(MAX_SASL_FRAME_LEN as u32),
            Ok(MAX_SASL_FRAME_LEN - 4)
        );
        for len in [0, 4, MAX_SASL_FRAME_LEN as u32 + 1, u32::MAX] {
            assert_eq!(
                sasl_payload_len(len).err(),
                Some(ScramError::Malformed),
                "{len}"
            );
        }
    }

    #[test]
    fn the_response_of_the_other_stage_names_its_stage() {
        let client_final = b"c=biws,r=abc,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";

        assert_eq!(parse_initial(client_final).err(), Some(ScramError::Stage));
        assert_eq!(ScramError::Stage.sqlstate(), "08P01");
        assert_eq!(ScramError::Stage.message(), "invalid SCRAM response");
    }
}
