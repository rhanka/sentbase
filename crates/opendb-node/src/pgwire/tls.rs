//! The certificate chain and key one TLS listener presents.
//!
//! Both files are scanned block by block before anything is decoded: a rewritten
//! boundary, a stray line, a label that does not belong to the file or a payload
//! line that is not base64 is refused here, so the decoder only ever sees the
//! isolated blocks this module validated. The key is read through `secret_file`
//! and rustls checks it against the leaf, so a certificate without its key fails
//! before a listener binds instead of on the first client.
//!
//! A node loads one offering before either of its startup modes binds, so both
//! listeners present the same pair under the same policy.
#![allow(dead_code)]

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, bail};
use tokio_rustls::rustls;

use super::startup::{TlsMode, TlsOffering};
#[cfg(test)]
use crate::pem_file::MAX_TLS_FILE_LEN;
use crate::pem_file::{read_certificates, read_private_key};

/// Loads the pair a TLS listener presents, or nothing when TLS is not configured.
///
/// The two settings are one configuration: a certificate without its key, or the
/// reverse, is refused here instead of leaving a listener that can never complete
/// a handshake.
pub(crate) fn load(
    certificate: Option<&Path>,
    key: Option<&Path>,
) -> anyhow::Result<Option<Arc<rustls::ServerConfig>>> {
    let (certificate, key) = match (certificate, key) {
        (None, None) => return Ok(None),
        (Some(certificate), Some(key)) => (certificate, key),
        _ => bail!("TLS requires both a certificate file and a key file"),
    };
    let certificates = read_certificates(certificate)?;
    let key = read_private_key(key)?;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .context("select the TLS protocol versions")?
    .with_no_client_auth()
    // The leaf and the key must belong together: rustls checks the pair here, so
    // a mismatched deployment fails before the listener binds.
    .with_single_cert(certificates, key)
    .context("check the TLS certificate chain against its key")?;
    Ok(Some(Arc::new(config)))
}

/// Loads what one pgwire listener offers: the pair rustls presents and the policy
/// that decides whether a plaintext startup packet is admitted.
///
/// Both are one configuration, refused before either node mode binds: a
/// `require` listener without a pair would bind and then refuse every client, so
/// it stops the node instead.
pub(crate) fn offering(
    certificate: Option<&Path>,
    key: Option<&Path>,
    mode: TlsMode,
) -> anyhow::Result<TlsOffering> {
    let config = load(certificate, key)?;
    if mode == TlsMode::Require && config.is_none() {
        bail!("pgwire TLS mode require needs a certificate file and a key file");
    }
    Ok(TlsOffering::new(config, mode))
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::super::startup::TlsMode;
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use tempfile::TempDir;

    /// The committed fixtures: the disposable CA, the leaf chain and the public
    /// test key the TLS lots load.
    const FIXTURES: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/parity/fixtures/pgwire"
    );

    fn fixture(name: &str) -> PathBuf {
        Path::new(FIXTURES).join(name)
    }

    /// One committed fixture, read as text.
    fn fixture_text(name: &str) -> String {
        std::fs::read_to_string(fixture(name)).expect("read a fixture")
    }

    /// Marks one staged file owner-only: the loader reads nothing wider, and the
    /// mode of a committed fixture does not survive a checkout.
    #[cfg(unix)]
    fn owner_only(path: &Path) {
        use std::os::unix::fs::PermissionsExt;

        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).expect("set mode");
    }

    /// Other platforms keep the owner-only ACL the temporary file was made with.
    #[cfg(not(unix))]
    fn owner_only(_path: &Path) {}

    /// Writes one PEM body into a fresh owner-only file.
    fn staged(contents: &str) -> (TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("create temp dir");
        let path = dir.path().join("staged.pem");
        std::fs::write(&path, contents).expect("write staged file");
        owner_only(&path);
        (dir, path)
    }

    /// The committed key, staged owner-only for the loader.
    fn staged_key() -> (TempDir, PathBuf) {
        staged(&fixture_text("server-key.pem"))
    }

    /// Loads one certificate body with the fixture key and reports the refusal.
    fn certificate_refusal(contents: &str) -> String {
        let (_key_guard, key) = staged_key();
        let (_guard, certificate) = staged(contents);
        let error = super::load(Some(&certificate), Some(&key)).expect_err("a refused chain");
        format!("{error:#}")
    }

    /// Loads one key body with the fixture certificate and reports the refusal.
    fn key_refusal(contents: &str) -> String {
        let (_guard, key) = staged(contents);
        let error =
            super::load(Some(&fixture("server-cert.pem")), Some(&key)).expect_err("a refused key");
        format!("{error:#}")
    }

    /// A second, unrelated P-256 key in PEM, so the mismatch below is a real one.
    fn other_key() -> String {
        let generated = ring::signature::EcdsaKeyPair::generate_pkcs8(
            &ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING,
            &ring::rand::SystemRandom::new(),
        )
        .expect("generate a key");
        let encoded = STANDARD.encode(generated.as_ref());
        let mut pem = String::from("-----BEGIN PRIVATE KEY-----\n");
        for line in encoded.as_bytes().chunks(64) {
            pem.push_str(std::str::from_utf8(line).expect("base64 is ascii"));
            pem.push('\n');
        }
        pem.push_str("-----END PRIVATE KEY-----\n");
        pem
    }

    #[test]
    fn the_committed_fixtures_load() {
        // The CA alone is a certificate file with no key of its own, and the leaf
        // chain is the pair a listener presents.
        let authority = super::read_certificates(&fixture("ca.pem")).expect("the CA");
        assert_eq!(authority.len(), 1);
        let (_guard, key) = staged_key();
        let loaded = super::load(Some(&fixture("server-cert.pem")), Some(&key))
            .unwrap_or_else(|error| panic!("{error:#}"));
        assert!(loaded.is_some());
    }

    #[test]
    fn no_pair_is_no_tls_and_half_a_pair_is_refused() {
        assert!(super::load(None, None).expect("no TLS").is_none());
        for (certificate, key) in [(true, false), (false, true)] {
            let names = (
                certificate.then(|| fixture("server-cert.pem")),
                key.then(|| fixture("server-key.pem")),
            );
            let error =
                super::load(names.0.as_deref(), names.1.as_deref()).expect_err("half a pair");
            assert!(
                error
                    .to_string()
                    .contains("both a certificate file and a key file"),
                "{error:#}"
            );
        }
    }

    #[test]
    fn a_required_listener_without_a_pair_is_refused_before_bind() {
        let Err(error) = super::offering(None, None, TlsMode::Require) else {
            panic!("a required listener accepted an absent pair");
        };
        assert!(
            format!("{error:#}").contains("require needs a certificate file and a key file"),
            "{error:#}"
        );
        // Without the policy, the same absent pair is the plaintext listener.
        let allowed = super::offering(None, None, TlsMode::Allow).expect("plaintext");
        assert!(!allowed.upgrades());
    }

    #[test]
    fn the_pair_travels_with_the_policy_it_loaded() {
        for mode in [TlsMode::Allow, TlsMode::Require] {
            let (_guard, key) = staged_key();
            let offering = super::offering(Some(&fixture("server-cert.pem")), Some(&key), mode)
                .unwrap_or_else(|error| panic!("{error:#}"));
            assert!(offering.upgrades(), "{mode:?}");
        }
    }

    #[test]
    fn a_required_listener_with_a_half_pair_is_refused() {
        let (_guard, key) = staged_key();
        let Err(error) = super::offering(Some(&fixture("server-cert.pem")), None, TlsMode::Require)
        else {
            panic!("a required listener accepted a certificate without its key");
        };
        assert!(
            format!("{error:#}").contains("both a certificate file and a key file"),
            "{error:#}"
        );
        let Err(error) = super::offering(None, Some(&key), TlsMode::Require) else {
            panic!("a required listener accepted a key without its certificate");
        };
        assert!(
            format!("{error:#}").contains("both a certificate file and a key file"),
            "{error:#}"
        );
    }

    #[test]
    fn a_crlf_chain_with_a_blank_line_between_blocks_is_accepted() {
        let leaf = fixture_text("server-cert.pem").replace('\n', "\r\n");
        let authority = fixture_text("ca.pem").replace('\n', "\r\n");
        let (_guard, certificate) = staged(&format!("{leaf}\r\n{authority}"));
        let (_key_guard, key) = staged_key();
        let loaded =
            super::load(Some(&certificate), Some(&key)).unwrap_or_else(|error| panic!("{error:#}"));
        assert!(loaded.is_some());
    }

    #[test]
    fn malformed_pem_boundaries_are_refused() {
        let certificate = fixture_text("server-cert.pem");
        let lines: Vec<&str> = certificate.lines().collect();
        let truncated = lines[..lines.len() - 2].join("\n");
        for (contents, expected) in [
            (
                format!("garbage before the block\n{certificate}"),
                "unexpected text outside a PEM block on line 1",
            ),
            (
                certificate.replace("END CERTIFICATE", "END PRIVATE KEY"),
                "is closed as PRIVATE KEY",
            ),
            (truncated, "is not closed"),
            (
                certificate.replacen(
                    "-----BEGIN CERTIFICATE-----",
                    "-----BEGIN CERTIFICATE-----\nnot base64 at all",
                    1,
                ),
                "has a payload line that is not base64",
            ),
        ] {
            let refusal = certificate_refusal(&contents);
            assert!(refusal.contains(expected), "{expected}: {refusal}");
        }
    }

    #[test]
    fn a_key_with_another_block_is_refused() {
        let key = fixture_text("server-key.pem");
        // A valid key with a certificate appended, and one with an unknown label
        // prepended: both are files of more than one section.
        let appended = key_refusal(&format!("{key}{}", fixture_text("server-cert.pem")));
        assert!(
            appended.contains("CERTIFICATE block is not allowed in key file"),
            "{appended}"
        );
        let prepended = key_refusal(&format!(
            "-----BEGIN DH PARAMETERS-----\nMIIBCgKCAQEA\n-----END DH PARAMETERS-----\n{key}"
        ));
        assert!(
            prepended.contains("DH PARAMETERS block is not allowed in key file"),
            "{prepended}"
        );
    }

    #[test]
    fn a_chain_with_a_non_certificate_block_is_refused() {
        let chain = format!(
            "{}{}",
            fixture_text("server-cert.pem"),
            fixture_text("server-key.pem")
        );
        let refusal = certificate_refusal(&chain);
        assert!(
            refusal.contains("PRIVATE KEY block is not allowed in certificate file"),
            "{refusal}"
        );
    }

    #[test]
    fn an_absent_or_encrypted_key_is_refused() {
        let key = fixture_text("server-key.pem");
        let absent = key_refusal("");
        assert!(
            absent.contains("holds 0 private keys, expected exactly one"),
            "{absent}"
        );
        let doubled = key_refusal(&format!("{key}{key}"));
        assert!(doubled.contains("holds 2 private keys"), "{doubled}");
        // The PKCS#8 encrypted label, and a legacy PEM encryption header inside an
        // otherwise ordinary block.
        let encrypted = key
            .replace("BEGIN PRIVATE KEY", "BEGIN ENCRYPTED PRIVATE KEY")
            .replace("END PRIVATE KEY", "END ENCRYPTED PRIVATE KEY");
        let refusal = key_refusal(&encrypted);
        assert!(
            refusal.contains("ENCRYPTED PRIVATE KEY block is not allowed in key file"),
            "{refusal}"
        );
        let legacy = key.replacen(
            "-----BEGIN PRIVATE KEY-----",
            "-----BEGIN PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,00",
            1,
        );
        let refusal = key_refusal(&legacy);
        assert!(
            refusal.contains("carries a legacy encryption header"),
            "{refusal}"
        );
    }

    #[test]
    fn a_file_without_a_pem_block_is_refused() {
        let refusal = certificate_refusal("");
        assert!(refusal.contains("holds no PEM block"), "{refusal}");
    }

    #[test]
    fn a_key_from_another_pair_is_refused() {
        let (_guard, key) = staged(&other_key());
        let error = super::load(Some(&fixture("server-cert.pem")), Some(&key))
            .expect_err("a mismatched key");
        assert!(
            format!("{error:#}").contains("check the TLS certificate chain against its key"),
            "{error:#}"
        );
    }

    /// Creates one FIFO where the platform provides `mkfifo`; reports whether
    /// it did, so a platform without one skips instead of failing.
    #[cfg(unix)]
    fn make_fifo(path: &Path) -> bool {
        std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }

    #[cfg(unix)]
    #[test]
    fn a_fifo_pair_is_refused_without_hanging() {
        // A blocking open of a FIFO waits for a writer that never comes; the
        // loaders open without hanging and refuse the descriptor's type.
        let dir = tempfile::tempdir().expect("create temp dir");
        let pipe = dir.path().join("pipe.pem");
        if !make_fifo(&pipe) {
            return;
        }
        let certificate = super::read_certificates(&pipe).expect_err("a FIFO certificate");
        assert!(
            format!("{certificate:#}").contains("secret is not a regular file"),
            "{certificate:#}"
        );
        let key = super::read_private_key(&pipe).expect_err("a FIFO key");
        assert!(
            format!("{key:#}").contains("secret is not a regular file"),
            "{key:#}"
        );
    }

    #[test]
    fn an_oversized_certificate_and_key_are_refused() {
        let oversized = "A".repeat(super::MAX_TLS_FILE_LEN + 1);
        let certificate = certificate_refusal(&oversized);
        assert!(
            certificate.contains("exceeds 1048576 bytes"),
            "{certificate}"
        );
        let key = key_refusal(&oversized);
        assert!(key.contains("exceeds 1048576 bytes"), "{key}");
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_are_judged_by_their_target_descriptor() {
        use std::os::unix::fs::PermissionsExt;

        // A Secret volume presents its files as symlinks, so a link to a
        // sound file loads: the open descriptor is the target's.
        let (_key_guard, key) = staged_key();
        let dir = tempfile::tempdir().expect("create temp dir");
        let key_link = dir.path().join("key-link.pem");
        std::os::unix::fs::symlink(&key, &key_link).expect("link the key");
        let cert_link = dir.path().join("cert-link.pem");
        std::os::unix::fs::symlink(fixture("server-cert.pem"), &cert_link).expect("link the cert");
        let loaded = super::load(Some(&cert_link), Some(&key_link))
            .unwrap_or_else(|error| panic!("{error:#}"));
        assert!(loaded.is_some());

        // A link to a group-readable key is refused by the target's mode:
        // following the link widened nobody's audience.
        let (_wide_guard, wide) = staged(&fixture_text("server-key.pem"));
        std::fs::set_permissions(&wide, std::fs::Permissions::from_mode(0o644))
            .expect("widen the key");
        let wide_link = dir.path().join("wide-link.pem");
        std::os::unix::fs::symlink(&wide, &wide_link).expect("link the wide key");
        let error = super::load(Some(&fixture("server-cert.pem")), Some(&wide_link))
            .expect_err("a wide key behind a symlink");
        assert!(
            format!("{error:#}").contains("secret mode is neither 0400 nor 0600"),
            "{error:#}"
        );
    }
}
