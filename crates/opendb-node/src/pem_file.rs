//! Shared strict PEM scanner and bounded certificate/key readers.
//!
//! Used by both `pgwire::tls` and `peer_tls_config` so both callers enforce
//! identical descriptor checks (via `crate::secret_file`), size bounds, block
//! boundary validation, and base64 checks (ODB-RAFT-11 §8.1).

use std::io::Read;
use std::path::Path;

use anyhow::{Context, anyhow, bail};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

use crate::secret_file;

/// Labels a certificate file may carry. The leaf comes first and the rest of the
/// chain after it, as rustls presents them.
pub(crate) const CERTIFICATE_LABELS: [&str; 1] = ["CERTIFICATE"];
/// Labels a key file may carry: the three unencrypted PEM forms rustls decodes,
/// which are PKCS#8, PKCS#1 and SEC1.
pub(crate) const KEY_LABELS: [&str; 3] = ["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"];
/// Longest PEM label accepted. RFC 7468 labels are a few uppercase words.
const MAX_LABEL_LEN: usize = 64;
/// Largest certificate or key file read, one byte past it refused while
/// reading: a PEM pair or CA bundle is small, and an unbounded read would load
/// whatever the path happens to name.
pub(crate) const MAX_TLS_FILE_LEN: usize = 1024 * 1024;

/// Reads one already-checked descriptor to the end, capped at `MAX_TLS_FILE_LEN`.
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

/// One PEM block as the file wrote it, with LF line endings.
pub(crate) struct PemBlock {
    pub(crate) label: String,
    pub(crate) text: String,
}

/// Scans a whole PEM file into its blocks and refuses every byte outside one.
pub(crate) fn scan_blocks(contents: &str) -> anyhow::Result<Vec<PemBlock>> {
    let mut blocks = Vec::new();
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

fn begin_label(line: &str) -> Option<&str> {
    pem_boundary(line, "-----BEGIN ")
}

fn end_label(line: &str) -> Option<&str> {
    pem_boundary(line, "-----END ")
}

fn pem_boundary<'a>(line: &'a str, marker: &str) -> Option<&'a str> {
    let label = line.strip_prefix(marker)?.strip_suffix("-----")?;
    is_label(label).then_some(label)
}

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

fn is_base64(line: &str) -> bool {
    !line.is_empty()
        && line
            .chars()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, '+' | '/' | '='))
}

/// Reads one certificate file: one or more `CERTIFICATE` blocks, leaf first.
/// The descriptor's regular-file check runs before any byte is read, and the
/// read is capped at `MAX_TLS_FILE_LEN`.
pub(crate) fn read_certificates(path: &Path) -> anyhow::Result<Vec<CertificateDer<'static>>> {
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

/// Reads one key file: exactly one unencrypted `PRIVATE KEY`,
/// `RSA PRIVATE KEY`, or `EC PRIVATE KEY` block from an owner-only descriptor.
pub(crate) fn read_private_key(path: &Path) -> anyhow::Result<PrivateKeyDer<'static>> {
    let file = secret_file::open_owner_only(path)?;
    let contents = read_bounded(file, path, "key")?;
    let blocks =
        scan_blocks(&contents).with_context(|| format!("scan key file {}", path.display()))?;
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
