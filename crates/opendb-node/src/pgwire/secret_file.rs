//! Secret files: a verifier or private key is read only once the open
//! descriptor itself proves what the file is.
//!
//! The check runs on the descriptor, not on the path, so a file swapped between
//! the check and the read cannot widen its own audience. Deployments mount these
//! secrets read-only as `0400` or `0600` and owned by the runtime UID; anything a
//! group or another user could open, and anything another user owns, is refused
//! before a byte is loaded: an owner keeps the right to rewrite the file, so its
//! content at the next start would not be the one the deployment installed. A
//! process that cannot read its own effective UID cannot establish the owner
//! either, so it refuses the secret instead of skipping the match: the owner
//! check fails closed.
//!
//! Opens are non-blocking where the platform offers it, so a FIFO is refused
//! from the descriptor's type instead of hanging the open that precedes the
//! check. A symlink is followed by the open itself: the descriptor and its
//! metadata are the target's, which is the file the caller then reads — the
//! shape a Secret volume mount (a symlink into its data directory) needs.
#![allow(dead_code)]

use std::fs::File;
use std::path::Path;

use anyhow::Context;

/// The only mode bits a secret may carry: the owner's read and write bits.
const OWNER_ONLY_MODE: u32 = 0o600;
/// The owner's read bit: without it the runtime cannot load the secret at all.
const OWNER_READ_MODE: u32 = 0o400;

/// Why one file is not an acceptable secret. The set is closed, so a loader
/// reports a fixed reason instead of describing whatever the filesystem held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SecretFileError {
    /// A directory, a device or a pipe.
    NotRegular,
    /// A mode other than owner read-only, so someone else could read it.
    Mode,
    /// No group or other bit, but the owner cannot read it either.
    Unreadable,
    /// Owned by another user, who could rewrite it before the next start.
    Owner,
    /// This process cannot read its own effective UID, so the owner it reads the
    /// file as cannot be compared with the owner the file carries.
    UnestablishedOwner,
}

impl std::fmt::Display for SecretFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotRegular => "secret is not a regular file",
            Self::Mode => "secret mode is neither 0400 nor 0600",
            Self::Unreadable => "secret is not readable by its owner",
            Self::Owner => "secret is owned by another user",
            Self::UnestablishedOwner => "secret ownership cannot be established",
        })
    }
}

impl std::error::Error for SecretFileError {}

/// `O_NONBLOCK` for the platforms this node builds for: Linux and Android
/// spell it `04000`; the BSDs and macOS spell it `04`. The value changes
/// nothing for a regular file, whose reads never block on a writer, and it
/// keeps the open of a FIFO from waiting for one that may never come.
#[cfg(unix)]
const O_NONBLOCK: i32 = if cfg!(target_os = "linux") || cfg!(target_os = "android") {
    0o4000
} else {
    0o0004
};

/// Opens one path for reading without letting a FIFO hold the open hostage:
/// the descriptor comes back at once, and the caller's type check on it —
/// not a writer appearing — decides whether anything is read.
#[cfg(unix)]
fn open_no_hang(path: &Path) -> std::io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(O_NONBLOCK)
        .open(path)
}

/// Other platforms carry no non-blocking open flag here, so the open is the
/// plain one and the type check still runs on its descriptor.
#[cfg(not(unix))]
fn open_no_hang(path: &Path) -> std::io::Result<File> {
    File::open(path)
}

/// Opens one file for reading, refusing anything but a regular file. This is
/// the check a public file such as a TLS certificate needs: the descriptor
/// proves the type before a byte is read, and a FIFO is refused here instead
/// of hanging the read that follows.
pub(crate) fn open_regular(path: &Path) -> anyhow::Result<File> {
    let file =
        open_no_hang(path).with_context(|| format!("open secret file {}", path.display()))?;
    let metadata = file
        .metadata()
        .with_context(|| format!("read secret file metadata {}", path.display()))?;
    if !metadata.is_file() {
        return Err(SecretFileError::NotRegular)
            .with_context(|| format!("check secret file {}", path.display()));
    }
    Ok(file)
}

/// Opens one secret for reading, refusing anything but an owner-readable regular
/// file. Metadata comes from the descriptor, so the bytes the caller reads are
/// the bytes that were checked.
pub(crate) fn open_owner_only(path: &Path) -> anyhow::Result<File> {
    let file =
        open_no_hang(path).with_context(|| format!("open secret file {}", path.display()))?;
    let metadata = file
        .metadata()
        .with_context(|| format!("read secret file metadata {}", path.display()))?;
    check_owner_only(&metadata).with_context(|| format!("check secret file {}", path.display()))?;
    Ok(file)
}

/// The UID this process reads files as, where the platform reports it. Linux
/// writes a process's four UIDs onto one `Uid:` line of `/proc/self/status`; the
/// second is the effective one, the identity an ordinary read runs as. Nothing
/// else writes that file, so the value is the kernel's; what can fail is reading
/// it at all — a sandbox or a chroot without `/proc` — and a caller that could
/// not read it refuses the secret rather than matching no owner. Other platforms
/// report none here, so the owner match stays a provisioning duty there, like the
/// owner-only ACL that replaces the mode bits off Unix.
#[cfg(target_os = "linux")]
fn effective_uid() -> Option<u32> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find_map(|line| line.strip_prefix("Uid:"))?;
    let mut uids = line.split_whitespace();
    uids.nth(1)?.parse().ok()
}

#[cfg(not(target_os = "linux"))]
fn effective_uid() -> Option<u32> {
    None
}

/// Applies the owner-only rule to one descriptor's metadata.
#[cfg(unix)]
fn check_owner_only(metadata: &std::fs::Metadata) -> Result<(), SecretFileError> {
    use std::os::unix::fs::MetadataExt;

    if !metadata.is_file() {
        return Err(SecretFileError::NotRegular);
    }
    check_mode_and_owner(metadata.mode(), metadata.uid())
}

/// The rule itself, over the two numbers a descriptor carries: its mode bits and
/// its owner. It is split from the descriptor so the owner half can be exercised
/// without the privilege handing a file to another UID would need.
#[cfg(unix)]
fn check_mode_and_owner(mode: u32, owner: u32) -> Result<(), SecretFileError> {
    check_owner_rule(mode, owner, effective_uid())
}

/// The rule over the numbers a descriptor carries and the UID the read runs as,
/// so the outcome for a process whose own UID is unavailable can be exercised
/// wherever the platform reports none.
#[cfg(unix)]
fn check_owner_rule(mode: u32, owner: u32, reader: Option<u32>) -> Result<(), SecretFileError> {
    // Narrowed to the mode bits a secret may carry before the read, so a group
    // or other bit, or an owner execute bit no mounted secret needs, is refused
    // rather than trusted to the deployment.
    if mode & 0o777 & !OWNER_ONLY_MODE != 0 {
        return Err(SecretFileError::Mode);
    }
    if mode & OWNER_READ_MODE == 0 {
        return Err(SecretFileError::Unreadable);
    }
    // Reader and owner must be the same user, whatever the mode says: the owner
    // can rewrite the file, so a secret staged for another UID is not the one
    // this process was given. A UID this process cannot read leaves no owner to
    // compare with, and an unestablished owner is refused rather than trusted:
    // the check fails closed.
    let Some(reader) = reader else {
        return Err(SecretFileError::UnestablishedOwner);
    };
    if owner != reader {
        return Err(SecretFileError::Owner);
    }
    Ok(())
}

/// Other platforms carry no POSIX mode, so the owner-only ACL that keeps a
/// secret private stays a provisioning duty and only the file type is checked.
#[cfg(not(unix))]
fn check_owner_only(metadata: &std::fs::Metadata) -> Result<(), SecretFileError> {
    if metadata.is_file() {
        Ok(())
    } else {
        Err(SecretFileError::NotRegular)
    }
}

/// The rules pinned here are POSIX ones: no other platform carries the mode.
#[cfg(all(test, unix))]
mod tests {
    use std::io::Read;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};

    use super::SecretFileError;

    /// Writes one secret with an explicit mode. The guard keeps the directory
    /// alive for the whole test.
    fn secret(mode: u32) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("create temp dir");
        let path = dir.path().join("secret");
        std::fs::write(&path, "payload").expect("write secret");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).expect("set mode");
        (dir, path)
    }

    /// The fixed reason one path is refused with.
    fn refusal(path: &Path) -> SecretFileError {
        let error = super::open_owner_only(path).expect_err("a refused secret");
        *error
            .downcast_ref::<SecretFileError>()
            .unwrap_or_else(|| panic!("unexpected error: {error:#}"))
    }

    #[test]
    fn an_owner_readable_secret_is_opened() {
        // The accepted case needs a process UID to match the owner against: a
        // platform that reports none refuses the secret by design, so this case
        // is exercised only where the platform reports one.
        if super::effective_uid().is_none() {
            eprintln!("skipping the accepted descriptor: this platform reports no process UID");
            return;
        }
        for mode in [0o400, 0o600] {
            let (_guard, path) = secret(mode);
            let mut file = super::open_owner_only(&path).expect("owner-readable secret");
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).expect("read secret");
            assert_eq!(bytes, b"payload", "mode {mode:o}");
        }
    }

    #[test]
    fn a_wider_mode_is_refused() {
        // Every accepted widening: group read/write/execute and other
        // read/write/execute, and the owner execute bit a secret never needs.
        for mode in [0o640, 0o604, 0o644, 0o660, 0o607, 0o700, 0o777] {
            let (_guard, path) = secret(mode);
            assert_eq!(refusal(&path), SecretFileError::Mode, "mode {mode:o}");
        }
    }

    #[test]
    fn a_secret_its_owner_cannot_read_is_refused() {
        // The descriptor is checked, not only the open: an unreadable mode is
        // refused as itself even where the runtime could open it anyway.
        let (_guard, path) = secret(0o200);
        let metadata = std::fs::metadata(&path).expect("read mode");
        assert_eq!(
            super::check_owner_only(&metadata),
            Err(SecretFileError::Unreadable)
        );
    }

    #[test]
    fn a_secret_owned_by_another_user_is_refused() {
        // The rule over the two numbers a descriptor carries. Nothing here needs
        // a file another user owns, so this half runs everywhere the platform
        // reports the process UID.
        let Some(uid) = super::effective_uid() else {
            eprintln!("skipping the foreign-owner rule: this platform reports no process UID");
            return;
        };
        assert_eq!(super::check_mode_and_owner(0o400, uid), Ok(()));
        assert_eq!(super::check_mode_and_owner(0o600, uid), Ok(()));
        // The same mode one UID over is refused, so the owner and nothing else
        // decides the outcome.
        let other = uid.wrapping_add(1);
        assert_eq!(
            super::check_mode_and_owner(0o400, other),
            Err(SecretFileError::Owner)
        );
    }

    #[test]
    fn a_secret_is_refused_when_the_process_uid_cannot_be_read() {
        // The owner half over the numbers the rule sees. A UID this process
        // cannot read leaves no owner to compare with, and the secret is
        // refused rather than accepted for whoever owns the file.
        assert_eq!(
            super::check_owner_rule(0o400, 1000, None),
            Err(SecretFileError::UnestablishedOwner)
        );
        assert_eq!(super::check_owner_rule(0o400, 1000, Some(1000)), Ok(()));
        assert_eq!(
            super::check_owner_rule(0o400, 1001, Some(1000)),
            Err(SecretFileError::Owner)
        );
        // The mode rules answer first, so a wide secret is still refused as
        // itself whatever the UID.
        assert_eq!(
            super::check_owner_rule(0o644, 1000, None),
            Err(SecretFileError::Mode)
        );
        assert_eq!(
            SecretFileError::UnestablishedOwner.to_string(),
            "secret ownership cannot be established"
        );
    }

    #[test]
    fn a_secret_another_user_owns_is_refused_by_its_descriptor() {
        // Handing a file to another UID needs a privileged process: as root the
        // test exercises the descriptor path end to end, and anywhere else it
        // says why it stepped aside rather than passing silently.
        let (_guard, path) = secret(0o400);
        let Some(uid) = super::effective_uid() else {
            eprintln!(
                "skipping the foreign-owner descriptor check: this platform reports no process UID"
            );
            return;
        };
        let other = uid.wrapping_add(1);
        match std::os::unix::fs::chown(&path, Some(other), None) {
            Ok(()) => {}
            // Only the missing privilege justifies stepping aside: any other
            // error means the fixture itself is wrong and the test fails.
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                eprintln!(
                    "skipping the foreign-owner descriptor check: giving {} to UID {other} needs \
                     a privileged process",
                    path.display()
                );
                return;
            }
            Err(error) => panic!("give {} to UID {other}: {error}", path.display()),
        }
        assert_eq!(refusal(&path), SecretFileError::Owner);
    }

    #[test]
    fn only_a_regular_file_is_a_secret() {
        let dir = tempfile::tempdir().expect("create temp dir");
        assert_eq!(refusal(dir.path()), SecretFileError::NotRegular);
        assert_eq!(refusal(Path::new("/dev/null")), SecretFileError::NotRegular);
    }

    #[test]
    fn a_missing_secret_names_its_path() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let path = dir.path().join("absent");
        let error = super::open_owner_only(&path).expect_err("a missing secret");
        let described = format!("{error:#}");
        assert!(described.contains("open secret file"), "{described}");
        assert!(described.contains("absent"), "{described}");
    }
}
