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

use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, anyhow, bail};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls;

use super::secret_file;
use super::startup::{TlsMode, TlsOffering};

/// Labels a certificate file may carry. The leaf comes first and the rest of the
/// chain after it, as rustls presents them.
const CERTIFICATE_LABELS: [&str; 1] = ["CERTIFICATE"];
/// Labels a key file may carry: the three unencrypted PEM forms rustls decodes,
/// which are PKCS#8, PKCS#1 and SEC1.
const KEY_LABELS: [&str; 3] = ["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"];
/// Longest PEM label accepted. RFC 7468 labels are a few uppercase words.
const MAX_LABEL_LEN: usize = 64;
/// Largest certificate or key file read, one byte past it refused while
/// reading, like the verifier file: a PEM pair a listener presents is small,
/// and an unbounded read would load whatever the path happens to name.
const MAX_TLS_FILE_LEN: usize = 1024 * 1024;

/// Reads one already-checked descriptor to the end, capped as
/// `MAX_TLS_FILE_LEN`: one byte past the cap refuses the file, so no read is
/// unbounded however large the file grew after its check. The bytes must be
/// UTF-8 PEM text.
fn read_bounded(file: std::fs::File, path: &Path, kind: &str) -> anyhow::Result<String> {
    let mut contents = Vec::new();
    file.take(MAX_TLS_FILE_LEN as u64 + 1)
        .read_to_end(&mut contents)
        .with_context(|| format!("read {kind} file {}", path.display()))?;
    if contents.len() > MAX_TLS_FILE_LEN {
        bail!(
            "{kind} file {} exceeds {MAX_TLS_FILE_LEN} bytes",
            path.display()
        );
    }
    String::from_utf8(contents)
        .with_context(|| format!("decode {kind} file {} as UTF-8", path.display()))
}

/// One PEM block as the file wrote it, with LF line endings, so the decoder reads
/// exactly the bytes the scan validated.
struct PemBlock {
    label: String,
    text: String,
}

/// Scans a whole PEM file into its blocks and refuses every byte outside one.
///
/// Boundaries are read raw through EOF instead of being left to a decoder's
/// tolerance: only blank lines may separate blocks, every block closes with the
/// label it opened with, and every line inside one is base64. A legacy encryption
/// header is named rather than reported as a payload line, so an operator sees
/// why the key has to be re-exported unencrypted.
fn scan_blocks(contents: &str) -> anyhow::Result<Vec<PemBlock>> {
    let mut blocks = Vec::new();
    // The block being scanned: its label and the lines read so far.
    let mut open: Option<(String, String)> = None;
    for (index, line) in contents.lines().enumerate() {
        let number = index + 1;
        match open.take() {
            None => {
                if line.is_empty() {
                    continue;
                }
                let label = begin_label(line).ok_or_else(|| {
                    anyhow!("unexpected text outside a PEM block on line {number}")
                })?;
                open = Some((label.to_owned(), format!("{line}\n")));
            }
            Some((label, mut text)) => {
                if let Some(end) = end_label(line) {
                    if end != label.as_str() {
                        bail!("PEM block {label} is closed as {end} on line {number}");
                    }
                    text.push_str(line);
                    text.push('\n');
                    blocks.push(PemBlock { label, text });
                    continue;
                }
                if line.starts_with("Proc-Type:") || line.starts_with("DEK-Info:") {
                    bail!("PEM block {label} carries a legacy encryption header on line {number}");
                }
                if !is_base64(line) {
                    bail!(
                        "PEM block {label} has a payload line that is not base64 on line {number}"
                    );
                }
                text.push_str(line);
                text.push('\n');
                open = Some((label, text));
            }
        }
    }
    if let Some((label, _text)) = open {
        bail!("PEM block {label} is not closed");
    }
    Ok(blocks)
}

/// The label of one well-formed `-----BEGIN <label>-----` line.
fn begin_label(line: &str) -> Option<&str> {
    pem_boundary(line, "-----BEGIN ")
}

/// The label of one well-formed `-----END <label>-----` line.
fn end_label(line: &str) -> Option<&str> {
    pem_boundary(line, "-----END ")
}

/// The label between one marker and the closing dashes, when the line is a
/// boundary at all.
fn pem_boundary<'a>(line: &'a str, marker: &str) -> Option<&'a str> {
    let label = line.strip_prefix(marker)?.strip_suffix("-----")?;
    is_label(label).then_some(label)
}

/// Whether the text is a PEM label: uppercase words joined by single spaces, as
/// every encoder writes them.
fn is_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= MAX_LABEL_LEN
        && label.split(' ').all(|word| {
            !word.is_empty()
                && word
                    .chars()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == '-')
        })
}

/// Whether one line is base64 as PEM writes it: the standard alphabet and its
/// padding, without whitespace.
fn is_base64(line: &str) -> bool {
    !line.is_empty()
        && line
            .chars()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, '+' | '/' | '='))
}

/// Reads one certificate file: one or more `CERTIFICATE` blocks, leaf first.
/// The descriptor's regular-file check runs before any byte is read, so a
/// FIFO path is refused instead of hanging, and the read is capped like the
/// verifier file's. A certificate is public, so no owner-only mode applies.
fn read_certificates(path: &Path) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    let file = secret_file::open_regular(path)?;
    let contents = read_bounded(file, path, "certificate")?;
    let blocks = scan_blocks(&contents)
        .with_context(|| format!("scan certificate file {}", path.display()))?;
    if blocks.is_empty() {
        bail!("certificate file {} holds no PEM block", path.display());
    }
    blocks
        .into_iter()
        .map(|block| {
            if !CERTIFICATE_LABELS.contains(&block.label.as_str()) {
                bail!(
                    "{} block is not allowed in certificate file {}",
                    block.label,
                    path.display()
                );
            }
            CertificateDer::from_pem_slice(block.text.as_bytes()).with_context(|| {
                format!(
                    "decode the {} block of certificate file {}",
                    block.label,
                    path.display()
                )
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()
}

/// Reads the one key file: exactly one unencrypted `PRIVATE KEY`,
/// `RSA PRIVATE KEY` or `EC PRIVATE KEY` block, out of an owner-only descriptor.
fn read_private_key(path: &Path) -> anyhow::Result<PrivateKeyDer<'static>> {
    let file = secret_file::open_owner_only(path)?;
    let contents = read_bounded(file, path, "key")?;
    let blocks =
        scan_blocks(&contents).with_context(|| format!("scan key file {}", path.display()))?;
    // Every block is checked for its label before the count, so a file that mixes
    // a key with something else names what does not belong instead of a number.
    for block in &blocks {
        if !KEY_LABELS.contains(&block.label.as_str()) {
            bail!(
                "{} block is not allowed in key file {}",
                block.label,
                path.display()
            );
        }
    }
    let [block] = blocks.as_slice() else {
        bail!(
            "key file {} holds {} private keys, expected exactly one",
            path.display(),
            blocks.len()
        );
    };
    PrivateKeyDer::from_pem_slice(block.text.as_bytes()).with_context(|| {
        format!(
            "decode the {} block of key file {}",
            block.label,
            path.display()
        )
    })
}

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
