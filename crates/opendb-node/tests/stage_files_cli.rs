//! `opendb-node stage files` as the `pgwire-verifier` init container runs it:
//! the real binary, the argv shape of `deploy/k8s/base/statefulset.yaml`, and
//! the `install -m 0400` behaviour it replaces.
#![cfg(unix)]

use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::{Command, Output},
};

const NODE_BIN: &str = env!("CARGO_BIN_EXE_opendb-node");

/// The two mounts of the init container: the Secret projection, with the
/// key behind the kubelet's `..data` symlink at the mode `fsGroup` widens it
/// to, and the staging volume.
struct Mounts {
    _root: tempfile::TempDir,
    secret_key: PathBuf,
    source: PathBuf,
    destination: PathBuf,
}

impl Mounts {
    fn new(contents: &[u8]) -> Self {
        let root = tempfile::tempdir().expect("create temp dir");
        let secret = root.path().join("pgwire-secret");
        let projection = secret.join("..2026_12_22_00_00_00.1");
        fs::create_dir_all(&projection).expect("create secret projection");
        let secret_key = projection.join("verifiers.json");
        fs::write(&secret_key, contents).expect("write secret key");
        set_mode(&secret_key, 0o440);
        symlink("..2026_12_22_00_00_00.1", secret.join("..data")).expect("link ..data");
        let source = secret.join("verifiers.json");
        symlink("..data/verifiers.json", &source).expect("link secret key");

        let staging = root.path().join("pgwire");
        fs::create_dir(&staging).expect("create staging volume");
        Self {
            destination: staging.join("verifiers.json"),
            _root: root,
            secret_key,
            source,
        }
    }

    fn stage(&self) -> Output {
        Command::new(NODE_BIN)
            .args(["stage", "files"])
            .arg(format!(
                "--copy={}={}",
                self.source.display(),
                self.destination.display()
            ))
            .output()
            .expect("run opendb-node stage files")
    }

    fn assert_staged(&self, output: &Output, expected: &[u8]) {
        assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(output));
        assert_eq!(
            fs::read(&self.destination).expect("read staged file"),
            expected,
            "staged bytes must equal the source bytes"
        );
        assert_eq!(mode_of(&self.destination), 0o400, "staged mode");
        let names: Vec<_> = fs::read_dir(self.destination.parent().expect("staging volume"))
            .expect("list staging volume")
            .map(|entry| entry.expect("staging entry").file_name())
            .collect();
        assert_eq!(names, ["verifiers.json"], "no temporary file is left");
    }
}

fn mode_of(path: &Path) -> u32 {
    fs::symlink_metadata(path).expect("metadata").mode() & 0o7777
}

fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("set mode");
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// Every byte value, CRLF and a trailing newline: any text handling shows up.
fn opaque_bytes() -> Vec<u8> {
    let mut bytes: Vec<u8> = (0..=u8::MAX).collect();
    bytes.extend_from_slice(b"\r\n{\"users\":[]}\n");
    bytes
}

#[test]
fn copies_byte_for_byte_at_0400() {
    let contents = opaque_bytes();
    let mounts = Mounts::new(&contents);
    let output = mounts.stage();
    mounts.assert_staged(&output, &contents);
}

#[test]
fn forces_0400_over_an_existing_0644_destination() {
    let contents = opaque_bytes();
    // Same bytes: only the mode is wrong. Longer bytes: the old tail must go.
    for existing in [contents.clone(), vec![b'x'; contents.len() * 4]] {
        let mounts = Mounts::new(&contents);
        fs::write(&mounts.destination, &existing).expect("write existing destination");
        set_mode(&mounts.destination, 0o644);
        let output = mounts.stage();
        mounts.assert_staged(&output, &contents);
    }
}

#[test]
fn missing_source_fails_loudly_and_writes_nothing() {
    let mounts = Mounts::new(b"verifier-bytes");
    fs::remove_file(&mounts.secret_key).expect("remove secret key");
    let output = mounts.stage();
    assert_eq!(output.status.code(), Some(3), "source refused");
    let message = stderr(&output);
    assert!(
        message.contains("source refused")
            && message.contains(mounts.source.to_str().expect("source path"))
            && message.contains("No such file or directory"),
        "stderr must name the missing source and the reason: {message}"
    );
    assert!(!mounts.destination.exists(), "nothing was staged");
}

#[test]
fn second_run_succeeds_over_the_staged_0400_file() {
    let mounts = Mounts::new(b"first-bytes");
    let first = mounts.stage();
    mounts.assert_staged(&first, b"first-bytes");
    let second = mounts.stage();
    mounts.assert_staged(&second, b"first-bytes");

    // A changed source is staged over the read-only copy as well.
    set_mode(&mounts.secret_key, 0o640);
    fs::write(&mounts.secret_key, b"rotated").expect("rotate secret key");
    let third = mounts.stage();
    mounts.assert_staged(&third, b"rotated");
}
