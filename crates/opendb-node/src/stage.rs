//! `opendb-node stage ...`: shell-less file staging for the pod's
//! init and sidecar containers (design 2026-12-22, option (a)).
//!
//! The StatefulSet's `pgwire-verifier` init container staged the SCRAM
//! verifier file with `/bin/sh` and `install -m 0400`; `stage files`
//! performs the same copy through `std::fs`, so the node image needs no
//! shell. `stage peer-tls` ports the inline peer-TLS stager sidecar and
//! `stage probe` replaces its `test -f` startup probe. Nothing here reads
//! an `OPENDB_*` variable, opens a socket, or touches the data directory,
//! and lifecycle messages go to stderr directly because tracing has not
//! started (design section 3.4).

use std::collections::HashSet;
use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use clap::{Parser, Subcommand};

/// Largest staged file: the loaders' limit (design section 3.2 step 1).
pub(crate) const MAX_STAGED_LEN: usize = 1024 * 1024;
/// Mode of every staged file, set at creation so no wider mode ever exists
/// (design section 3.9).
const STAGED_MODE: u32 = 0o400;
/// Suffix of the temporary file written beside a `stage files` destination.
const TEMP_SUFFIX: &str = ".stage-tmp";
/// Peer-TLS files staged by `stage peer-tls`, in publish order.
const PEER_TLS_FILES: [&str; 3] = ["tls.crt", "tls.key", "ca.crt"];
const DEFAULT_POLL_SECS: u64 = 5;
const DEFAULT_MAX_ATTEMPTS: u64 = 60;
/// Retry pause of the `--once` loop, the shell version's fixed `sleep 1`.
const ONCE_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Why staging stopped, with the design's exit code for each refusal
/// (section 3.1). Messages carry paths and byte counts, never content.
#[derive(Debug)]
pub(crate) enum StageFailure {
    /// Missing, unreadable, not a regular file, empty, or over 1 MiB.
    Source { path: PathBuf, reason: String },
    /// Create, write, sync, or rename of the destination failed.
    Destination { path: PathBuf, reason: String },
    /// The staged file fails the node's own loader check.
    LoaderCheck { path: PathBuf, reason: String },
    /// Anything unexpected that is none of the above.
    Internal { reason: String },
    /// `stage peer-tls --once` exhausted its attempts (section 3.1).
    NoGeneration,
}

impl StageFailure {
    pub(crate) fn exit_code(&self) -> u8 {
        match self {
            Self::Source { .. } => 3,
            Self::Destination { .. } => 4,
            Self::LoaderCheck { .. } => 5,
            Self::Internal { .. } => 1,
            Self::NoGeneration => 6,
        }
    }

    fn source(path: &Path, reason: impl Into<String>) -> Self {
        Self::Source {
            path: path.to_path_buf(),
            reason: reason.into(),
        }
    }

    fn destination(path: &Path, reason: impl Into<String>) -> Self {
        Self::Destination {
            path: path.to_path_buf(),
            reason: reason.into(),
        }
    }
}

impl std::fmt::Display for StageFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Source { path, reason } => {
                write!(f, "source refused: {}: {reason}", path.display())
            }
            Self::Destination { path, reason } => {
                write!(f, "destination error: {}: {reason}", path.display())
            }
            Self::LoaderCheck { path, reason } => write!(
                f,
                "staged file fails loader check: {}: {reason}",
                path.display()
            ),
            Self::Internal { reason } => write!(f, "internal error: {reason}"),
            Self::NoGeneration => {
                f.write_str("no complete peer-TLS generation within the allowed attempts")
            }
        }
    }
}

impl std::error::Error for StageFailure {}

/// One `--copy <SRC>=<DST>` pair of `stage files`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CopySpec {
    pub(crate) source: PathBuf,
    pub(crate) destination: PathBuf,
}

/// Splits a `--copy` value at the first `=`: no path in the base manifests
/// contains one (design section 3.5). A missing `=`, an empty source, or an
/// empty destination is a usage error.
pub(crate) fn parse_copy_arg(value: &str) -> Result<CopySpec, String> {
    let invalid = || format!("invalid --copy value {value:?}: expected <SRC>=<DST>");
    let Some(eq) = value.find('=') else {
        return Err(invalid());
    };
    let (source, rest) = value.split_at(eq);
    let destination = &rest[1..];
    if source.is_empty() || destination.is_empty() {
        return Err(invalid());
    }
    Ok(CopySpec {
        source: PathBuf::from(source),
        destination: PathBuf::from(destination),
    })
}

#[derive(Parser)]
#[command(
    name = "opendb-node",
    bin_name = "opendb-node stage",
    about = "Shell-less file staging for opendb-node containers"
)]
pub(crate) struct StageCli {
    #[command(subcommand)]
    pub(crate) command: StageCommand,
}

#[derive(Subcommand)]
pub(crate) enum StageCommand {
    /// Copy each file to mode 0400 atomically, then exit.
    Files(FilesArgs),
    /// Publish peer-TLS generations from a Secret mount into a staging dir.
    #[command(name = "peer-tls")]
    PeerTls(PeerTlsArgs),
    /// Exit 0 when the marker is a regular file, else 1.
    Probe(ProbeArgs),
}

#[derive(clap::Args)]
pub(crate) struct FilesArgs {
    /// Source and destination joined by the first `=`; repeatable.
    #[arg(long = "copy", required = true, value_parser = parse_copy_arg)]
    pub(crate) copies: Vec<CopySpec>,
}

#[derive(clap::Args)]
pub(crate) struct PeerTlsArgs {
    /// Flat Secret mount, or a directory whose `current` symlink pins a
    /// generation directory holding `tls.crt`, `tls.key`, and `ca.crt`.
    #[arg(long)]
    pub(crate) source: PathBuf,
    /// Directory receiving `gen-NNNN` generations and the `current` pointer.
    #[arg(long)]
    pub(crate) staging: PathBuf,
    /// Exit after the first publication instead of watching forever.
    #[arg(long)]
    pub(crate) once: bool,
    /// Watch-mode poll interval in seconds.
    #[arg(
        long,
        default_value_t = DEFAULT_POLL_SECS,
        value_parser = clap::value_parser!(u64).range(1..=300)
    )]
    pub(crate) poll_secs: u64,
    /// `--once` attempts before giving up with exit code 6.
    #[arg(long, default_value_t = DEFAULT_MAX_ATTEMPTS)]
    pub(crate) max_attempts: u64,
}

#[derive(clap::Args)]
pub(crate) struct ProbeArgs {
    /// Marker file that must exist as a regular file.
    #[arg(long)]
    pub(crate) marker: PathBuf,
}

/// Runs the `stage` subcommand when the first argument is `stage`, before
/// tracing or any runtime starts (design section 3.4). Returns the process
/// exit code, or `None` when this invocation is a node start, so no working
/// node command line changes meaning.
pub(crate) fn run_if_stage() -> Option<u8> {
    run_if_stage_from(std::env::args_os())
}

/// [`run_if_stage`] over an explicit argument source, so tests can drive
/// the argv shift and dispatch without mutating process-global state.
fn run_if_stage_from(args: impl Iterator<Item = OsString>) -> Option<u8> {
    let mut args = args;
    let _program = args.next();
    if args.next().as_deref() != Some(std::ffi::OsStr::new("stage")) {
        return None;
    }
    let cli = match StageCli::try_parse_from(std::iter::once(OsString::from("stage")).chain(args)) {
        Ok(cli) => cli,
        // Clap usage errors exit 2 here; `--help` exits 0.
        Err(error) => error.exit(),
    };
    Some(run(cli))
}

fn run(cli: StageCli) -> u8 {
    match cli.command {
        StageCommand::Files(args) => run_files(&args.copies),
        StageCommand::PeerTls(args) => run_peer_tls(&args),
        StageCommand::Probe(args) => {
            if marker_present(&args.marker) {
                0
            } else {
                1
            }
        }
    }
}

/// `stage probe` core: the marker counts only as a regular file, checked on
/// the opened descriptor so a FIFO is refused instead of blocking.
pub(crate) fn marker_present(marker: &Path) -> bool {
    crate::secret_file::open_regular(marker).is_ok()
}

fn run_files(copies: &[CopySpec]) -> u8 {
    // Two copies to one destination would keep only the last file; refuse
    // the ambiguity as a usage error before anything is read or written.
    let mut destinations: HashSet<&Path> = HashSet::new();
    for copy in copies {
        if !destinations.insert(copy.destination.as_path()) {
            eprintln!(
                "stage files: duplicate destination {}",
                copy.destination.display()
            );
            return 2;
        }
    }
    match stage_files(copies) {
        Ok(()) => 0,
        Err(failure) => {
            eprintln!("stage files: {failure}");
            failure.exit_code()
        }
    }
}

/// Reads one source through the descriptor check `open_regular` (design
/// section 3.2 step 1: not `open_owner_only`, because the source is
/// root-owned and group-readable by design), capped at 1 MiB. Every failure
/// here is a source refusal: missing, unreadable, not a regular file,
/// empty (unless allowed for a digest input), or over the cap.
fn read_source_bounded(path: &Path, allow_empty: bool) -> Result<Vec<u8>, StageFailure> {
    let file = crate::secret_file::open_regular(path)
        .map_err(|error| StageFailure::source(path, format!("{error:#}")))?;
    let mut contents = Vec::new();
    file.take(MAX_STAGED_LEN as u64 + 1)
        .read_to_end(&mut contents)
        .map_err(|error| StageFailure::source(path, format!("read source: {error}")))?;
    if contents.len() > MAX_STAGED_LEN {
        return Err(StageFailure::source(
            path,
            format!("exceeds {MAX_STAGED_LEN} bytes"),
        ));
    }
    if contents.is_empty() && !allow_empty {
        return Err(StageFailure::source(path, "empty file"));
    }
    Ok(contents)
}

/// `stage files` core (design section 3.2): read every source before
/// writing anything, so a missing key cannot leave a new certificate
/// beside an old private key. Several files are then switched one by one;
/// they are not one atomic unit, which is acceptable because the node
/// starts only after the init container exits 0.
pub(crate) fn stage_files(copies: &[CopySpec]) -> Result<(), StageFailure> {
    let mut pending: Vec<(&CopySpec, Vec<u8>)> = Vec::with_capacity(copies.len());
    for copy in copies {
        let bytes = read_source_bounded(&copy.source, false)?;
        pending.push((copy, bytes));
    }
    for (copy, bytes) in &pending {
        stage_one(copy, bytes)?;
    }
    Ok(())
}

fn stage_one(copy: &CopySpec, bytes: &[u8]) -> Result<(), StageFailure> {
    if destination_already_staged(&copy.destination, bytes) {
        // Step 2 already proved the loader check (owner-only open, exactly
        // 0400, same bytes), so keeping the file needs no step 4.
        eprintln!(
            "stage files: already staged {} ({} bytes)",
            copy.destination.display(),
            bytes.len()
        );
        return Ok(());
    }
    write_atomically_0400(&copy.destination, bytes)?;
    verify_staged(&copy.destination, bytes)?;
    eprintln!(
        "stage files: staged {} -> {} ({} bytes)",
        copy.source.display(),
        copy.destination.display(),
        bytes.len()
    );
    Ok(())
}

/// Step 2: the destination is kept only when it passes `open_owner_only`,
/// its mode is exactly `0400`, and its bytes are the source bytes. Any
/// doubt falls through to a rewrite, which the atomic rename makes safe.
fn destination_already_staged(destination: &Path, expected: &[u8]) -> bool {
    let Ok(file) = crate::secret_file::open_owner_only(destination) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        match file.metadata() {
            Ok(metadata) if metadata.mode() & 0o777 == STAGED_MODE => {}
            _ => return false,
        }
    }
    let mut contents = Vec::new();
    match file
        .take(MAX_STAGED_LEN as u64 + 1)
        .read_to_end(&mut contents)
    {
        Ok(_) => contents.as_slice() == expected,
        Err(_) => false,
    }
}

/// The temporary path beside a destination: the destination path with
/// [`TEMP_SUFFIX`] appended, so the rename stays on one filesystem.
fn temp_path_for(destination: &Path) -> PathBuf {
    let mut temp = destination.as_os_str().to_os_string();
    temp.push(TEMP_SUFFIX);
    PathBuf::from(temp)
}

/// Creates a new file at mode `0400` where the platform carries modes, so
/// the file never exists with a wider mode (design section 3.9).
fn create_0400(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(STAGED_MODE);
    }
    options.open(path)
}

/// Step 3: remove any stale temporary file, create a new one beside the
/// destination with `create_new` at `0400`, write and sync it, then rename
/// it over the destination. Every failure is a destination error, and the
/// temporary file is removed best-effort on the way out.
fn write_atomically_0400(destination: &Path, bytes: &[u8]) -> Result<(), StageFailure> {
    let temp = temp_path_for(destination);
    if let Err(error) = remove_path(&temp)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        return Err(StageFailure::destination(
            &temp,
            format!("remove stale temporary file: {error}"),
        ));
    }
    let written = (|| -> std::io::Result<()> {
        let mut file = create_0400(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(error) = written {
        remove_path_best_effort(&temp);
        return Err(StageFailure::destination(
            destination,
            format!("write temporary file: {error}"),
        ));
    }
    if let Err(error) = std::fs::rename(&temp, destination) {
        remove_path_best_effort(&temp);
        return Err(StageFailure::destination(
            destination,
            format!("rename temporary file over destination: {error}"),
        ));
    }
    Ok(())
}

/// Step 4: reopen the destination through the node's own loader check. A
/// refusal, an unreadable staged file, or bytes that differ from the
/// source read in step 1 is exit code 5.
fn verify_staged(destination: &Path, expected: &[u8]) -> Result<(), StageFailure> {
    let file = crate::secret_file::open_owner_only(destination).map_err(|error| {
        StageFailure::LoaderCheck {
            path: destination.to_path_buf(),
            reason: format!("{error:#}"),
        }
    })?;
    let mut contents = Vec::new();
    file.take(MAX_STAGED_LEN as u64 + 1)
        .read_to_end(&mut contents)
        .map_err(|error| StageFailure::LoaderCheck {
            path: destination.to_path_buf(),
            reason: format!("read staged file: {error}"),
        })?;
    if contents.as_slice() != expected {
        return Err(StageFailure::LoaderCheck {
            path: destination.to_path_buf(),
            reason: format!(
                "staged {} bytes, expected {} bytes",
                contents.len(),
                expected.len()
            ),
        });
    }
    Ok(())
}

/// Removes one path: a directory tree, or a file or symlink. The metadata
/// comes from `symlink_metadata`, so a symlink to a directory is unlinked
/// itself rather than followed.
fn remove_path(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.is_dir() {
                std::fs::remove_dir_all(path)
            } else {
                std::fs::remove_file(path)
            }
        }
        Err(error) => Err(error),
    }
}

fn remove_path_best_effort(path: &Path) {
    let _ = remove_path(path);
}

/// Change-detection token for one flat-layout peer-TLS attempt (design
/// section 3.3): the `..data` symlink target when the source carries one,
/// refused when it is absolute or contains a `..` component; otherwise a
/// SHA-256 digest over the three files (`ring`, never logged) instead of
/// the shell's `cksum`.
fn flat_token(source: &Path) -> Result<String, StageFailure> {
    let dot_data = source.join("..data");
    let is_pointer = matches!(
        std::fs::symlink_metadata(&dot_data),
        Ok(metadata) if metadata.file_type().is_symlink()
    );
    if is_pointer {
        let target = std::fs::read_link(&dot_data).map_err(|error| {
            StageFailure::source(&dot_data, format!("read ..data pointer: {error}"))
        })?;
        if target.is_absolute()
            || target
                .components()
                .any(|component| matches!(component, Component::ParentDir))
        {
            return Err(StageFailure::source(
                &dot_data,
                "refused ..data pointer (absolute or containing ..)",
            ));
        }
        return target
            .to_str()
            .filter(|token| !token.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                StageFailure::source(&dot_data, "..data pointer is empty or not valid UTF-8")
            });
    }
    use ring::digest::{Context, SHA256};
    let mut context = Context::new(&SHA256);
    for name in PEER_TLS_FILES {
        let bytes = read_source_bounded(&source.join(name), true)?;
        context.update(&(bytes.len() as u64).to_le_bytes());
        context.update(&bytes);
    }
    Ok(context
        .finish()
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

/// Source shape of one peer-TLS attempt (design section 3.3; shell
/// `peer-tls-stager.sh` lines 69-99): a `current` symlink in the source is
/// the plain-host pointer layout and pins one generation directory;
/// anything else is the flat Secret layout, whose files sit at the source
/// root behind the kubelet's `..data` pointer.
#[derive(Clone, Debug)]
enum SourceShape {
    Flat,
    Pointer(String),
}

impl SourceShape {
    /// Detects the shape exactly as the shell's `source_shape` does: the
    /// pointer wins whenever `current` is a symlink, even if flat files
    /// also sit at the root.
    fn resolve(source: &Path) -> Result<Self, StageFailure> {
        let current = source.join("current");
        let is_pointer = matches!(
            std::fs::symlink_metadata(&current),
            Ok(metadata) if metadata.file_type().is_symlink()
        );
        if !is_pointer {
            return Ok(Self::Flat);
        }
        let target = std::fs::read_link(&current).map_err(|error| {
            StageFailure::source(&current, format!("read current pointer: {error}"))
        })?;
        let generation = validate_generation_name(&target, &current)?;
        let directory = source.join(&generation);
        let is_directory =
            matches!(std::fs::metadata(&directory), Ok(metadata) if metadata.is_dir());
        if !is_directory {
            return Err(StageFailure::source(
                &current,
                format!("source generation {generation} is missing or not a directory"),
            ));
        }
        Ok(Self::Pointer(generation))
    }

    /// Token identifying the pinned source content for change detection:
    /// the pointer layout is identified by its generation name (the shell
    /// re-publishes only when the pointer moves, and treats an unchanged
    /// pointer as the same generation), the flat layout by `flat_token`.
    /// The prefix keeps the two namespaces apart if a source ever changes
    /// shape.
    fn token(&self, source: &Path) -> Result<String, StageFailure> {
        match self {
            Self::Flat => flat_token(source),
            Self::Pointer(generation) => Ok(format!("pointer:{generation}")),
        }
    }

    /// Directory the three files are copied from: the pinned generation
    /// directory for the pointer layout, the source root for flat.
    fn effective_dir(&self, source: &Path) -> PathBuf {
        match self {
            Self::Flat => source.to_path_buf(),
            Self::Pointer(generation) => source.join(generation),
        }
    }

    /// Staging generation name: the source's own name, verbatim, for the
    /// pointer layout (as the shell publishes it); the next `gen-%04d`
    /// for flat.
    fn generation_name(&self, staging: &Path) -> Result<String, StageFailure> {
        match self {
            Self::Flat => next_generation(staging),
            Self::Pointer(generation) => Ok(generation.clone()),
        }
    }
}

/// Validates a source `current` target as one plain generation directory
/// name (shell `source_generation`, lines 89-99): refused when empty,
/// absolute, or containing `..`, and — because the name becomes the
/// staging directory verbatim — when it is not exactly one normal path
/// component (`.`/`./x`/`a/b` cannot name a staging generation).
fn validate_generation_name(target: &Path, link: &Path) -> Result<String, StageFailure> {
    let refuse = |reason: String| StageFailure::source(link, reason);
    let text = target
        .to_str()
        .ok_or_else(|| refuse("source generation name is not valid UTF-8".to_owned()))?;
    if text.is_empty() {
        return Err(refuse("source generation name is empty".to_owned()));
    }
    if target.is_absolute() {
        return Err(refuse(format!(
            "refused source generation {text:?} (absolute path)"
        )));
    }
    if text.contains("..") {
        return Err(refuse(format!(
            "refused source generation {text:?} (contains ..)"
        )));
    }
    let mut components = target.components();
    let single_name =
        matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none();
    if !single_name {
        return Err(refuse(format!(
            "refused source generation {text:?} (not a plain directory name)"
        )));
    }
    Ok(text.to_owned())
}

/// The token recorded by the last publication, if any. Trailing newlines
/// are ignored, as the shell's command substitution ignored them.
fn staged_token(staging: &Path) -> Option<String> {
    let stored = std::fs::read_to_string(staging.join(".token")).ok()?;
    let mut end = stored.len();
    while end > 0 && matches!(stored.as_bytes()[end - 1], b'\n' | b'\r') {
        end -= 1;
    }
    Some(stored[..end].to_owned())
}

/// The generation name `current` points at, verbatim, when it can be read.
fn current_generation(staging: &Path) -> Option<String> {
    std::fs::read_link(staging.join("current"))
        .ok()
        .and_then(|target| target.to_str().map(str::to_owned))
}

/// Parses a `gen-<digits>` name to its number; anything else is not a
/// generation.
fn parse_generation(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("gen-")?;
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// The next `gen-%04d` name above the newest generation in the staging
/// directory, or `gen-0001` when there is none yet.
fn next_generation(staging: &Path) -> Result<String, StageFailure> {
    let mut newest: Option<u64> = None;
    match std::fs::read_dir(staging) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry.map_err(|error| {
                    StageFailure::destination(staging, format!("list staging directory: {error}"))
                })?;
                if let Some(number) = entry.file_name().to_str().and_then(parse_generation) {
                    newest = Some(newest.map_or(number, |current| current.max(number)));
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(StageFailure::destination(
                staging,
                format!("list staging directory: {error}"),
            ));
        }
    }
    let next = match newest {
        None => 1,
        Some(number) => number
            .checked_add(1)
            .ok_or_else(|| StageFailure::Internal {
                reason: "generation numbering overflow".to_owned(),
            })?,
    };
    Ok(format!("gen-{next:04}"))
}

/// Startup cleanup (design section 3.3): leftover `.tmp.*` generation
/// directories and `.current.tmp.*` pointer temporaries from a crashed
/// stager are removed best-effort before the first attempt.
pub(crate) fn cleanup_stale_temporaries(staging: &Path) {
    let Ok(entries) = std::fs::read_dir(staging) else {
        return;
    };
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if name.starts_with(".tmp.") || name.starts_with(".current.tmp.") {
            remove_path_best_effort(&entry.path());
        }
    }
}

/// Writes one file inside a fresh generation directory at `0400`.
fn write_0400_file(path: &Path, bytes: &[u8]) -> Result<(), StageFailure> {
    let mut file = create_0400(path)
        .map_err(|error| StageFailure::destination(path, format!("create: {error}")))?;
    file.write_all(bytes)
        .map_err(|error| StageFailure::destination(path, format!("write: {error}")))?;
    file.sync_all()
        .map_err(|error| StageFailure::destination(path, format!("sync: {error}")))?;
    Ok(())
}

/// Switches `current` to a generation by creating a temporary symlink and
/// renaming it over `current`, atomically (design section 3.3).
fn switch_current(staging: &Path, generation: &str) -> Result<(), StageFailure> {
    #[cfg(unix)]
    {
        let current = staging.join("current");
        let temporary = staging.join(format!(".current.tmp.{}", std::process::id()));
        remove_path_best_effort(&temporary);
        std::os::unix::fs::symlink(generation, &temporary).map_err(|error| {
            StageFailure::destination(&current, format!("create current pointer: {error}"))
        })?;
        if let Err(error) = std::fs::rename(&temporary, &current) {
            remove_path_best_effort(&temporary);
            return Err(StageFailure::destination(
                &current,
                format!("install current pointer: {error}"),
            ));
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = (staging, generation);
        Err(StageFailure::Internal {
            reason: "peer-TLS staging requires unix symlinks".to_owned(),
        })
    }
}

/// Creates the `published` marker the startup probe checks, when absent.
fn ensure_published_marker(staging: &Path) -> Result<(), StageFailure> {
    let marker = staging.join("published");
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    match options.open(&marker) {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            match std::fs::metadata(&marker) {
                Ok(metadata) if metadata.is_file() => Ok(()),
                _ => Err(StageFailure::destination(
                    &marker,
                    "published marker exists and is not a regular file",
                )),
            }
        }
        Err(error) => Err(StageFailure::destination(
            &marker,
            format!("create published marker: {error}"),
        )),
    }
}

/// Records the staging token of a completed publication. Idempotent:
/// callers on the repair paths rewrite the same token value.
fn record_staging_token(staging: &Path, token: &str) -> Result<(), StageFailure> {
    let token_path = staging.join(".token");
    std::fs::write(&token_path, token).map_err(|error| {
        StageFailure::destination(&token_path, format!("record staging token: {error}"))
    })
}

/// Retention (design section 3.3): keep the current generation plus the
/// newest other one, and remove every other generation directory. The
/// `current` symlink itself is never removed by name.
fn prune_generations(staging: &Path) -> Result<(), StageFailure> {
    let mut generations: Vec<(u64, String)> = Vec::new();
    let mut entries: Vec<(String, PathBuf)> = Vec::new();
    let listing = std::fs::read_dir(staging).map_err(|error| {
        StageFailure::destination(staging, format!("list staging directory: {error}"))
    })?;
    for entry in listing {
        let entry = entry.map_err(|error| {
            StageFailure::destination(staging, format!("list staging directory: {error}"))
        })?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(number) = parse_generation(&name) {
            generations.push((number, name.clone()));
        }
        entries.push((name, entry.path()));
    }
    generations.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| right.1.cmp(&left.1)));
    let mut keep: HashSet<String> = HashSet::new();
    match current_generation(staging) {
        Some(current) => {
            keep.insert(current.clone());
            if let Some((_, newest_other)) = generations.iter().find(|(_, name)| *name != current) {
                keep.insert(newest_other.clone());
            }
        }
        None => {
            for (_, name) in generations.iter().take(2) {
                keep.insert(name.clone());
            }
        }
    }
    for (name, path) in entries {
        // Only generation directories are ever pruned: an unrelated
        // directory in a mispointed `--staging` is the operator's, not
        // ours. `current` and non-generation names never parse, so the
        // pointer itself also survives here.
        if parse_generation(&name).is_none() || keep.contains(&name) {
            continue;
        }
        if path.is_dir() {
            remove_path(&path).map_err(|error| {
                StageFailure::destination(&path, format!("prune generation: {error}"))
            })?;
        }
    }
    Ok(())
}

/// Outcome of one peer-TLS staging attempt, so watch mode can stay silent
/// when nothing changed, as the shell loop did.
#[derive(Debug)]
pub(crate) enum PublishOutcome {
    /// A new generation was published under this name.
    Published(String),
    /// The recorded token already matches the source; this generation is
    /// the one `current` was last switched to.
    AlreadyStaged(String),
}

/// One peer-TLS staging attempt (design section 3.3): token check, copy to
/// a temporary directory at `0400`, source re-check, rename into place,
/// `current` switch, marker, token record, prune. A failed attempt leaves
/// the active generation untouched.
pub(crate) fn publish_generation(
    source: &Path,
    staging: &Path,
) -> Result<PublishOutcome, StageFailure> {
    publish_generation_inner(source, staging, None)
}

/// One attempt with an optional hook run after the copy and before the
/// source re-check (the `after_read_before_recheck` pattern of
/// `peer_tls_config`): production passes `None`; tests use it to move the
/// source deterministically inside that window.
fn publish_generation_inner(
    source: &Path,
    staging: &Path,
    after_copy: Option<&dyn Fn()>,
) -> Result<PublishOutcome, StageFailure> {
    std::fs::create_dir_all(staging).map_err(|error| {
        StageFailure::destination(staging, format!("create staging directory: {error}"))
    })?;
    let shape = SourceShape::resolve(source)?;
    let token = shape.token(source)?;
    if staged_token(staging).as_deref() == Some(token.as_str()) {
        // A matching token proves the publish tail once completed (the
        // marker precedes the token write), so a crash alone cannot strand
        // this exit; a marker removed since then still can, so repair it
        // idempotently. The token itself already matches and is not
        // rewritten.
        ensure_published_marker(staging)?;
        return Ok(PublishOutcome::AlreadyStaged(
            current_generation(staging).unwrap_or_default(),
        ));
    }
    // Prune before the attempt as well as after a publication, so a
    // persistent failure after the rename cannot add one orphaned
    // generation per poll until the volume fills.
    prune_generations(staging)?;
    let generation = shape.generation_name(staging)?;
    let temporary = staging.join(format!(".tmp.{generation}.{}", std::process::id()));
    remove_path_best_effort(&temporary);
    std::fs::create_dir(&temporary).map_err(|error| {
        StageFailure::destination(
            &temporary,
            format!("create temporary generation directory: {error}"),
        )
    })?;
    match publish_from_temporary(
        source,
        &shape,
        staging,
        &token,
        &generation,
        &temporary,
        after_copy,
    ) {
        Ok(outcome) => Ok(outcome),
        Err(failure) => {
            remove_path_best_effort(&temporary);
            Err(failure)
        }
    }
}

fn publish_from_temporary(
    source: &Path,
    shape: &SourceShape,
    staging: &Path,
    token: &str,
    generation: &str,
    temporary: &Path,
    after_copy: Option<&dyn Fn()>,
) -> Result<PublishOutcome, StageFailure> {
    let effective = shape.effective_dir(source);
    for name in PEER_TLS_FILES {
        let bytes = read_source_bounded(&effective.join(name), false)?;
        write_0400_file(&temporary.join(name), &bytes)?;
        // The staged copy must pass the node's own loader check before it
        // can go live (design sections 1, 3.9).
        let staged_path = temporary.join(name);
        crate::secret_file::open_owner_only(&staged_path).map_err(|error| {
            StageFailure::LoaderCheck {
                path: staged_path.clone(),
                reason: format!("{error:#}"),
            }
        })?;
    }
    if let Some(hook) = after_copy {
        hook();
    }
    // Re-check the pinned source after the copy; any change discards the
    // attempt. For the pointer layout this re-resolves `current` (shell
    // lines 255-264); for flat it re-reads the token.
    if SourceShape::resolve(source)?.token(source)? != token {
        return Err(StageFailure::source(
            source,
            "source changed during staging",
        ));
    }
    let final_dir = staging.join(generation);
    if std::fs::symlink_metadata(&final_dir).is_ok() {
        if current_generation(staging).as_deref() == Some(generation) {
            // Already current, but a crash or failure between
            // `switch_current` and the end of the publish tail below may
            // have left the marker or the token unwritten; for the pointer
            // layout the same generation name recurs every poll, so
            // returning here without repairing wedges the publication
            // forever. Both steps are idempotent. The tail order is kept:
            // the token is still recorded only after the pointer switch.
            ensure_published_marker(staging)?;
            record_staging_token(staging, token)?;
            remove_path_best_effort(temporary);
            return Ok(PublishOutcome::AlreadyStaged(generation.to_owned()));
        }
        remove_path(&final_dir).map_err(|error| {
            StageFailure::destination(&final_dir, format!("remove stale generation: {error}"))
        })?;
    }
    std::fs::rename(temporary, &final_dir).map_err(|error| {
        StageFailure::destination(&final_dir, format!("publish generation: {error}"))
    })?;
    switch_current(staging, generation)?;
    ensure_published_marker(staging)?;
    record_staging_token(staging, token)?;
    prune_generations(staging)?;
    Ok(PublishOutcome::Published(generation.to_owned()))
}

/// `stage peer-tls --once` attempts (design section 3.1): retry until a
/// complete generation is published or the attempts run out. Every failure
/// is logged with its code, so the reason stays visible when exhaustion
/// exits 6.
async fn peer_tls_once_loop(
    source: PathBuf,
    staging: PathBuf,
    max_attempts: u64,
    retry_interval: Duration,
) -> u8 {
    let mut attempt = 0u64;
    while attempt < max_attempts {
        match publish_generation(&source, &staging) {
            Ok(PublishOutcome::Published(generation)) => {
                eprintln!("stage peer-tls: published {generation}");
                return 0;
            }
            Ok(PublishOutcome::AlreadyStaged(generation)) => {
                eprintln!("stage peer-tls: already published {generation}");
                return 0;
            }
            Err(failure) => {
                eprintln!(
                    "stage peer-tls: attempt {} failed (exit {}): {failure}",
                    attempt + 1,
                    failure.exit_code()
                );
            }
        }
        attempt += 1;
        if attempt < max_attempts {
            tokio::time::sleep(retry_interval).await;
        }
    }
    eprintln!("stage peer-tls: no complete generation within {max_attempts} attempts");
    StageFailure::NoGeneration.exit_code()
}

fn run_peer_tls_once(
    source: &Path,
    staging: &Path,
    max_attempts: u64,
    retry_interval: Duration,
) -> u8 {
    cleanup_stale_temporaries(staging);
    match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime.block_on(peer_tls_once_loop(
            source.to_path_buf(),
            staging.to_path_buf(),
            max_attempts,
            retry_interval,
        )),
        Err(error) => {
            eprintln!("stage peer-tls: create runtime: {error}");
            1
        }
    }
}

/// Watch mode (design sections 3.1, 3.3): failures are logged and retried
/// at the poll interval, never fatal, so the active generation survives a
/// bad rotation. SIGTERM exits 0; as PID 1 the stager otherwise gets no
/// default signal action and would run to SIGKILL.
async fn peer_tls_watch_loop(source: PathBuf, staging: PathBuf, poll_interval: Duration) -> u8 {
    #[cfg(unix)]
    let mut sigterm = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        Ok(stream) => stream,
        Err(error) => {
            eprintln!("stage peer-tls: install SIGTERM handler: {error}");
            return 1;
        }
    };
    loop {
        match publish_generation(&source, &staging) {
            Ok(PublishOutcome::Published(generation)) => {
                eprintln!("stage peer-tls: published {generation}");
            }
            Ok(PublishOutcome::AlreadyStaged(_)) => {}
            Err(failure) => {
                eprintln!(
                    "stage peer-tls: staging failed (exit {}): {failure}",
                    failure.exit_code()
                );
            }
        }
        #[cfg(unix)]
        {
            tokio::select! {
                _ = tokio::time::sleep(poll_interval) => {}
                _ = sigterm.recv() => {
                    eprintln!("stage peer-tls: SIGTERM received, exiting");
                    return 0;
                }
            }
        }
        #[cfg(not(unix))]
        tokio::time::sleep(poll_interval).await;
    }
}

fn run_peer_tls(args: &PeerTlsArgs) -> u8 {
    if args.once {
        return run_peer_tls_once(
            &args.source,
            &args.staging,
            args.max_attempts,
            ONCE_RETRY_INTERVAL,
        );
    }
    cleanup_stale_temporaries(&args.staging);
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("stage peer-tls: create runtime: {error}");
            return 1;
        }
    };
    runtime.block_on(peer_tls_watch_loop(
        args.source.clone(),
        args.staging.clone(),
        Duration::from_secs(args.poll_secs),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(source: &Path, destination: &Path) -> CopySpec {
        CopySpec {
            source: source.to_path_buf(),
            destination: destination.to_path_buf(),
        }
    }

    fn write(path: &Path, bytes: &[u8]) {
        std::fs::write(path, bytes).expect("write fixture file");
    }

    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(path).expect("metadata").mode() & 0o777
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
            .expect("set fixture mode");
    }

    #[test]
    fn exit_codes_match_the_design_table() {
        let path = PathBuf::from("x");
        assert_eq!(
            StageFailure::source(&path, "missing").exit_code(),
            3,
            "source refused"
        );
        assert_eq!(
            StageFailure::destination(&path, "full").exit_code(),
            4,
            "destination error"
        );
        assert_eq!(
            StageFailure::LoaderCheck {
                path,
                reason: "mode".to_owned(),
            }
            .exit_code(),
            5,
            "loader check"
        );
        assert_eq!(
            StageFailure::Internal {
                reason: "overflow".to_owned(),
            }
            .exit_code(),
            1,
            "internal error"
        );
        assert_eq!(
            StageFailure::NoGeneration.exit_code(),
            6,
            "--once exhausted"
        );
    }

    #[test]
    fn copy_arg_splits_at_the_first_equals() {
        let parsed = parse_copy_arg("a=b=c").expect("split at first equals");
        assert_eq!(parsed.source, PathBuf::from("a"));
        assert_eq!(parsed.destination, PathBuf::from("b=c"));
        for invalid in ["", "no-equals", "=destination", "source="] {
            assert!(
                parse_copy_arg(invalid).is_err(),
                "value {invalid:?} must be a usage error"
            );
        }
    }

    #[test]
    fn probe_follows_marker_presence() {
        let dir = tempfile::tempdir().expect("temp dir");
        let marker = dir.path().join("published");
        assert!(!marker_present(&marker), "absent marker");
        write(&marker, b"");
        assert!(marker_present(&marker), "regular marker file");
        assert!(!marker_present(dir.path()), "a directory is not a marker");
    }

    #[test]
    fn generation_names_parse_strictly() {
        assert_eq!(parse_generation("gen-0007"), Some(7));
        assert_eq!(parse_generation("gen-10000"), Some(10_000));
        for not_a_generation in ["gen-", "gen-x", "gen-12x", "current", "gen-1.5"] {
            assert_eq!(
                parse_generation(not_a_generation),
                None,
                "{not_a_generation:?}"
            );
        }
    }

    #[test]
    fn files_copies_the_source_bytes() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = dir.path().join("verifiers.json");
        let destination = dir.path().join("staged.json");
        write(&source, b"verifier-bytes");
        stage_files(&[spec(&source, &destination)]).expect("stage one file");
        assert_eq!(
            std::fs::read(&destination).expect("read staged file"),
            b"verifier-bytes"
        );
        #[cfg(unix)]
        assert_eq!(mode_of(&destination), 0o400, "staged mode must be 0400");
        assert!(
            !temp_path_for(&destination).exists(),
            "the temporary file was renamed into place"
        );
    }

    #[test]
    fn files_rerun_with_unchanged_source_changes_nothing() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = dir.path().join("source");
        let destination = dir.path().join("destination");
        write(&source, b"same-bytes");
        let copies = [spec(&source, &destination)];
        stage_files(&copies).expect("first staging");
        let before = std::fs::metadata(&destination).expect("staged metadata");
        stage_files(&copies).expect("idempotent rerun");
        let after = std::fs::metadata(&destination).expect("staged metadata after rerun");
        assert_eq!(
            std::fs::read(&destination).expect("read staged file"),
            b"same-bytes"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(
                before.ino(),
                after.ino(),
                "an identical rerun keeps the same file"
            );
            assert_eq!(mode_of(&destination), 0o400);
        }
    }

    #[test]
    fn files_missing_second_source_writes_nothing() {
        let dir = tempfile::tempdir().expect("temp dir");
        let present = dir.path().join("present");
        let present_destination = dir.path().join("present-out");
        let missing_destination = dir.path().join("missing-out");
        write(&present, b"present-bytes");
        let failure = stage_files(&[
            spec(&present, &present_destination),
            spec(&dir.path().join("absent"), &missing_destination),
        ])
        .expect_err("a missing source must refuse the whole run");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert!(
            !present_destination.exists() && !missing_destination.exists(),
            "every source is read before anything is written"
        );
    }

    #[test]
    fn files_directory_source_is_refused() {
        let dir = tempfile::tempdir().expect("temp dir");
        let destination = dir.path().join("out");
        let failure = stage_files(&[spec(dir.path(), &destination)])
            .expect_err("a directory is not a stageable file");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert!(!destination.exists());
    }

    #[test]
    fn files_empty_and_oversized_sources_are_refused() {
        let dir = tempfile::tempdir().expect("temp dir");
        let empty = dir.path().join("empty");
        write(&empty, b"");
        let failure = stage_files(&[spec(&empty, &dir.path().join("empty-out"))])
            .expect_err("an empty source must be refused");
        assert_eq!(failure.exit_code(), 3, "empty source: {failure}");

        let oversized = dir.path().join("oversized");
        write(&oversized, &vec![b'x'; MAX_STAGED_LEN + 1]);
        let out = dir.path().join("oversized-out");
        let failure = stage_files(&[spec(&oversized, &out)])
            .expect_err("an oversized source must be refused");
        assert_eq!(failure.exit_code(), 3, "oversized source: {failure}");
        assert!(!out.exists());
    }

    #[test]
    fn files_missing_destination_parent_is_a_destination_error() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = dir.path().join("source");
        write(&source, b"payload");
        let failure = stage_files(&[spec(&source, &dir.path().join("no-such-dir").join("out"))])
            .expect_err("the temporary file cannot be created without its directory");
        assert_eq!(failure.exit_code(), 4, "destination error: {failure}");
    }

    #[test]
    fn files_stale_temporary_file_is_replaced() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = dir.path().join("source");
        let destination = dir.path().join("destination");
        write(&source, b"fresh-bytes");
        write(&temp_path_for(&destination), b"stale-junk");
        stage_files(&[spec(&source, &destination)]).expect("stage over a stale temp");
        assert_eq!(
            std::fs::read(&destination).expect("read staged file"),
            b"fresh-bytes"
        );
        assert!(!temp_path_for(&destination).exists());
    }

    #[test]
    #[cfg(unix)]
    fn files_wrong_bytes_and_wrong_mode_are_rewritten_to_0400() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = dir.path().join("source");
        let destination = dir.path().join("destination");
        write(&source, b"wanted-bytes");
        // Same bytes at 0600: the skip rule demands exactly 0400, so the
        // file is rewritten rather than kept.
        write(&destination, b"wanted-bytes");
        set_mode(&destination, 0o600);
        stage_files(&[spec(&source, &destination)]).expect("rewrite a 0600 destination");
        assert_eq!(mode_of(&destination), 0o400);
        // Different bytes at a wider mode are replaced outright. The staged
        // 0400 file must be made writable before it can hold new bytes.
        set_mode(&destination, 0o600);
        write(&destination, b"old-bytes");
        set_mode(&destination, 0o644);
        stage_files(&[spec(&source, &destination)]).expect("replace a stale destination");
        assert_eq!(
            std::fs::read(&destination).expect("read staged file"),
            b"wanted-bytes"
        );
        assert_eq!(mode_of(&destination), 0o400);
    }

    #[cfg(unix)]
    fn peer_source(dir: &Path, key: &[u8]) -> PathBuf {
        std::fs::create_dir_all(dir).expect("create peer source");
        write(&dir.join("tls.crt"), b"certificate-bytes");
        write(&dir.join("tls.key"), key);
        write(&dir.join("ca.crt"), b"ca-bytes");
        dir.to_path_buf()
    }

    #[cfg(unix)]
    fn generation_count(staging: &Path) -> usize {
        std::fs::read_dir(staging)
            .expect("list staging")
            .flatten()
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| parse_generation(name).is_some())
            })
            .count()
    }

    #[test]
    #[cfg(unix)]
    fn peer_tls_publishes_first_generation_and_skips_unchanged() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = peer_source(&dir.path().join("source"), b"key-v1");
        let staging = dir.path().join("staging");
        let outcome = publish_generation(&source, &staging).expect("publish first generation");
        assert!(
            matches!(&outcome, PublishOutcome::Published(name) if name == "gen-0001"),
            "first publication: {outcome:?}"
        );
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-0001"));
        let staged_key = staging.join("gen-0001").join("tls.key");
        assert_eq!(
            std::fs::read(&staged_key).expect("read staged key"),
            b"key-v1"
        );
        assert_eq!(mode_of(&staged_key), 0o400);
        assert!(staging.join("published").is_file(), "published marker");

        let outcome = publish_generation(&source, &staging).expect("unchanged source");
        assert!(
            matches!(&outcome, PublishOutcome::AlreadyStaged(name) if name == "gen-0001"),
            "an unchanged source publishes nothing new: {outcome:?}"
        );
        assert_eq!(generation_count(&staging), 1);
    }

    #[test]
    #[cfg(unix)]
    fn peer_tls_change_publishes_and_prunes_to_two_generations() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = peer_source(&dir.path().join("source"), b"key-v1");
        let staging = dir.path().join("staging");
        let versions: [(&[u8], &str); 3] = [
            (b"key-v1", "gen-0001"),
            (b"key-v2", "gen-0002"),
            (b"key-v3", "gen-0003"),
        ];
        for (key, expected) in versions {
            write(&source.join("tls.key"), key);
            let outcome = publish_generation(&source, &staging).expect("publish generation");
            assert!(
                matches!(&outcome, PublishOutcome::Published(name) if name == expected),
                "publication of {expected}: {outcome:?}"
            );
        }
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-0003"));
        assert!(
            !staging.join("gen-0001").exists(),
            "retention keeps the current generation plus one"
        );
        assert!(staging.join("gen-0002").is_dir());
        assert!(staging.join("gen-0003").is_dir());
        assert_eq!(generation_count(&staging), 2);
    }

    #[test]
    #[cfg(unix)]
    fn peer_tls_incomplete_source_publishes_nothing() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = dir.path().join("source");
        std::fs::create_dir_all(&source).expect("create source");
        write(&source.join("tls.crt"), b"certificate-bytes");
        write(&source.join("tls.key"), b"key-v1");
        let staging = dir.path().join("staging");
        let failure = publish_generation(&source, &staging).expect_err("ca.crt is missing");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert_eq!(generation_count(&staging), 0);
        assert!(!staging.join("current").exists(), "no generation went live");
    }

    #[test]
    #[cfg(unix)]
    fn peer_tls_once_exit_codes_follow_publication() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = peer_source(&dir.path().join("source"), b"key-v1");
        let staging = dir.path().join("staging");
        assert_eq!(
            run_peer_tls_once(&source, &staging, 3, Duration::ZERO),
            0,
            "a ready source publishes on the first attempt"
        );
        let empty_source = dir.path().join("empty-source");
        std::fs::create_dir_all(&empty_source).expect("create empty source");
        assert_eq!(
            run_peer_tls_once(&empty_source, &dir.path().join("other"), 2, Duration::ZERO),
            6,
            "no complete generation within the allowed attempts"
        );
    }

    #[test]
    #[cfg(unix)]
    fn peer_tls_dotdata_pointer_drives_change_detection() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = dir.path().join("source");
        for version in ["v1", "v2"] {
            let bundle = source.join(version);
            std::fs::create_dir_all(&bundle).expect("create bundle");
            write(&bundle.join("tls.crt"), b"certificate-bytes");
            write(&bundle.join("tls.key"), version.as_bytes());
            write(&bundle.join("ca.crt"), b"ca-bytes");
        }
        for name in PEER_TLS_FILES {
            std::os::unix::fs::symlink(source.join("v1").join(name), source.join(name))
                .expect("link bundle file");
        }
        std::os::unix::fs::symlink("v1", source.join("..data")).expect("link ..data");
        let staging = dir.path().join("staging");
        let outcome = publish_generation(&source, &staging).expect("publish v1");
        assert!(matches!(&outcome, PublishOutcome::Published(name) if name == "gen-0001"));
        let outcome = publish_generation(&source, &staging).expect("v1 again");
        assert!(matches!(&outcome, PublishOutcome::AlreadyStaged(_)));

        for name in PEER_TLS_FILES {
            std::fs::remove_file(source.join(name)).expect("unlink bundle file");
            std::os::unix::fs::symlink(source.join("v2").join(name), source.join(name))
                .expect("link bundle file");
        }
        std::fs::remove_file(source.join("..data")).expect("unlink ..data");
        std::os::unix::fs::symlink("v2", source.join("..data")).expect("link ..data");
        let outcome = publish_generation(&source, &staging).expect("publish v2");
        assert!(
            matches!(&outcome, PublishOutcome::Published(name) if name == "gen-0002"),
            "the ..data change publishes a new generation: {outcome:?}"
        );
        assert_eq!(
            std::fs::read(staging.join("gen-0002").join("tls.key")).expect("read staged key"),
            b"v2"
        );
    }

    #[test]
    #[cfg(unix)]
    fn peer_tls_refuses_an_absolute_dotdata_pointer() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = peer_source(&dir.path().join("source"), b"key-v1");
        std::os::unix::fs::symlink(&source, source.join("..data"))
            .expect("link an absolute ..data");
        let staging = dir.path().join("staging");
        let failure =
            publish_generation(&source, &staging).expect_err("an absolute pointer is refused");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert!(!staging.join("current").exists());
    }

    #[test]
    #[cfg(unix)]
    fn peer_tls_startup_cleanup_removes_stale_temp_directories() {
        let dir = tempfile::tempdir().expect("temp dir");
        let staging = dir.path().join("staging");
        let stale = staging.join(".tmp.gen-0009.4242");
        std::fs::create_dir_all(&stale).expect("create stale temp dir");
        write(&stale.join("tls.key"), b"junk");
        let stale_link = staging.join(".current.tmp.4242");
        std::os::unix::fs::symlink("gen-0009", &stale_link).expect("create stale link");
        cleanup_stale_temporaries(&staging);
        assert!(!stale.exists(), "leftover .tmp.* directory removed");
        assert!(
            std::fs::symlink_metadata(&stale_link).is_err(),
            "leftover .current.tmp.* link removed"
        );
    }

    #[cfg(unix)]
    fn pointer_source(dir: &Path, generations: &[(&str, &[u8])]) -> PathBuf {
        std::fs::create_dir_all(dir).expect("create pointer source");
        for &(name, key) in generations {
            let gen_dir = dir.join(name);
            std::fs::create_dir_all(&gen_dir).expect("create source generation");
            write(&gen_dir.join("tls.crt"), format!("cert-{name}").as_bytes());
            write(&gen_dir.join("tls.key"), key);
            write(&gen_dir.join("ca.crt"), format!("ca-{name}").as_bytes());
        }
        dir.to_path_buf()
    }

    #[cfg(unix)]
    fn point_at(source: &Path, generation: &str) {
        let link = source.join("current");
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(generation, &link).expect("point source current");
    }

    #[cfg(unix)]
    fn staging_names(staging: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(staging)
            .expect("list staging")
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    #[cfg(unix)]
    fn pointer_first_publication_keeps_the_source_generation_name() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = pointer_source(&dir.path().join("source"), &[("gen-1", b"key-one")]);
        point_at(&source, "gen-1");
        let staging = dir.path().join("staging");
        let outcome = publish_generation(&source, &staging).expect("publish pointer generation");
        assert!(
            matches!(&outcome, PublishOutcome::Published(name) if name == "gen-1"),
            "the source generation name is kept verbatim, not renumbered: {outcome:?}"
        );
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-1"));
        for name in PEER_TLS_FILES {
            let staged = staging.join("gen-1").join(name);
            assert!(staged.is_file(), "{name} staged in the kept generation");
            assert_eq!(mode_of(&staged), 0o400, "{name} mode");
        }
        assert_eq!(
            std::fs::read(staging.join("gen-1").join("tls.key")).expect("read staged key"),
            b"key-one"
        );
        assert!(staging.join("published").is_file(), "published marker");

        let outcome = publish_generation(&source, &staging).expect("unchanged pointer");
        assert!(
            matches!(&outcome, PublishOutcome::AlreadyStaged(name) if name == "gen-1"),
            "an unmoved pointer publishes nothing new: {outcome:?}"
        );
        assert_eq!(generation_count(&staging), 1);
    }

    #[test]
    #[cfg(unix)]
    fn pointer_rotation_publishes_each_generation_and_retains_two() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = pointer_source(
            &dir.path().join("source"),
            &[
                ("gen-1", b"key-one"),
                ("gen-2", b"key-two"),
                ("gen-3", b"key-three"),
            ],
        );
        let staging = dir.path().join("staging");
        for generation in ["gen-1", "gen-2"] {
            point_at(&source, generation);
            let outcome = publish_generation(&source, &staging).expect("publish generation");
            assert!(matches!(&outcome, PublishOutcome::Published(name) if name == generation));
        }
        assert_eq!(generation_count(&staging), 2);
        point_at(&source, "gen-3");
        let outcome = publish_generation(&source, &staging).expect("publish third generation");
        assert!(matches!(&outcome, PublishOutcome::Published(name) if name == "gen-3"));
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-3"));
        assert!(
            !staging.join("gen-1").exists(),
            "the oldest generation is pruned"
        );
        assert!(staging.join("gen-2").is_dir() && staging.join("gen-3").is_dir());
        assert_eq!(
            std::fs::read(staging.join("gen-3").join("tls.crt")).expect("read staged cert"),
            b"cert-gen-3"
        );
    }

    #[test]
    #[cfg(unix)]
    fn pointer_rotation_back_to_an_older_generation_republishes_it() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = pointer_source(
            &dir.path().join("source"),
            &[
                ("gen-1", b"key-one"),
                ("gen-2", b"key-two"),
                ("gen-3", b"key-three"),
            ],
        );
        let staging = dir.path().join("staging");
        for generation in ["gen-1", "gen-2", "gen-3"] {
            point_at(&source, generation);
            publish_generation(&source, &staging).expect("publish generation");
        }
        assert!(
            !staging.join("gen-1").exists(),
            "gen-1 was pruned from staging"
        );
        point_at(&source, "gen-1");
        let outcome = publish_generation(&source, &staging).expect("republish gen-1");
        assert!(
            matches!(&outcome, PublishOutcome::Published(name) if name == "gen-1"),
            "rotating back republishes the older generation: {outcome:?}"
        );
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-1"));
        assert_eq!(
            std::fs::read(staging.join("gen-1").join("tls.key")).expect("read staged key"),
            b"key-one"
        );
        assert!(
            staging.join("gen-3").is_dir(),
            "newest other generation retained"
        );
        assert!(
            !staging.join("gen-2").exists(),
            "retention keeps current plus one"
        );
        assert_eq!(generation_count(&staging), 2);
    }

    #[test]
    #[cfg(unix)]
    fn pointer_marker_failure_after_the_switch_repairs_on_the_next_attempt() {
        // Regression (independent review P1-1): a failure between
        // `switch_current` and the marker write must not wedge the pointer
        // layout, whose generation name recurs every poll. Blocking the
        // marker with a directory fails the tail after the switch; the
        // next attempt must create the marker and the token.
        let dir = tempfile::tempdir().expect("temp dir");
        let source = pointer_source(&dir.path().join("source"), &[("gen-1", b"key-one")]);
        point_at(&source, "gen-1");
        let staging = dir.path().join("staging");
        std::fs::create_dir_all(&staging).expect("create staging");
        let marker = staging.join("published");
        std::fs::create_dir(&marker).expect("block the marker with a directory");
        let failure =
            publish_generation(&source, &staging).expect_err("the blocked marker refuses");
        assert_eq!(failure.exit_code(), 4, "destination error: {failure}");
        assert_eq!(
            current_generation(&staging).as_deref(),
            Some("gen-1"),
            "the switch already happened before the marker step"
        );
        assert!(!marker_present(&marker), "no regular marker yet");
        assert_eq!(staged_token(&staging), None, "no token recorded yet");

        std::fs::remove_dir(&marker).expect("unblock the marker");
        let outcome = publish_generation(&source, &staging).expect("the next attempt repairs");
        assert!(
            matches!(&outcome, PublishOutcome::AlreadyStaged(name) if name == "gen-1"),
            "repair completes the publication in place: {outcome:?}"
        );
        assert!(marker_present(&marker), "marker repaired");
        assert_eq!(
            staged_token(&staging).as_deref(),
            Some("pointer:gen-1"),
            "token repaired"
        );
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-1"));
        assert_eq!(
            std::fs::read(staging.join("gen-1").join("tls.key")).expect("read staged key"),
            b"key-one"
        );
    }

    #[test]
    #[cfg(unix)]
    fn pointer_token_failure_after_the_switch_repairs_on_the_next_attempt() {
        // Regression (independent review P1-1), token half: the marker
        // succeeds but recording `.token` fails; the next attempt must
        // retry the token instead of copying and discarding forever.
        let dir = tempfile::tempdir().expect("temp dir");
        let source = pointer_source(&dir.path().join("source"), &[("gen-1", b"key-one")]);
        point_at(&source, "gen-1");
        let staging = dir.path().join("staging");
        std::fs::create_dir_all(&staging).expect("create staging");
        let token_path = staging.join(".token");
        std::fs::create_dir(&token_path).expect("block the token with a directory");
        let failure = publish_generation(&source, &staging).expect_err("the blocked token refuses");
        assert_eq!(failure.exit_code(), 4, "destination error: {failure}");
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-1"));
        assert!(
            marker_present(&staging.join("published")),
            "the marker step precedes the token write"
        );
        assert_eq!(staged_token(&staging), None, "no token recorded yet");

        std::fs::remove_dir(&token_path).expect("unblock the token");
        let outcome = publish_generation(&source, &staging).expect("the next attempt repairs");
        assert!(
            matches!(&outcome, PublishOutcome::AlreadyStaged(name) if name == "gen-1"),
            "repair completes the publication in place: {outcome:?}"
        );
        assert_eq!(
            staged_token(&staging).as_deref(),
            Some("pointer:gen-1"),
            "token repaired"
        );
        assert!(marker_present(&staging.join("published")));
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-1"));
    }

    #[test]
    #[cfg(unix)]
    fn flat_deleted_marker_is_repaired_on_the_token_early_exit() {
        // A matching token proves the tail once completed, so only a
        // marker removed since publication can strand the early exit;
        // the next unchanged poll must recreate it without publishing a
        // new generation.
        let dir = tempfile::tempdir().expect("temp dir");
        let source = peer_source(&dir.path().join("source"), b"key-v1");
        let staging = dir.path().join("staging");
        publish_generation(&source, &staging).expect("publish first generation");
        let marker = staging.join("published");
        std::fs::remove_file(&marker).expect("remove the marker");
        let outcome = publish_generation(&source, &staging).expect("unchanged source");
        assert!(
            matches!(&outcome, PublishOutcome::AlreadyStaged(name) if name == "gen-0001"),
            "the token still matches: {outcome:?}"
        );
        assert!(marker_present(&marker), "marker repaired");
        assert_eq!(generation_count(&staging), 1, "no new generation published");
    }

    #[test]
    #[cfg(unix)]
    fn pointer_incomplete_generation_is_refused_and_the_previous_one_stays() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = pointer_source(
            &dir.path().join("source"),
            &[("gen-1", b"key-one"), ("gen-2", b"key-two")],
        );
        std::fs::remove_file(source.join("gen-2").join("ca.crt")).expect("make gen-2 incomplete");
        let staging = dir.path().join("staging");
        point_at(&source, "gen-1");
        publish_generation(&source, &staging).expect("publish gen-1");
        point_at(&source, "gen-2");
        let failure = publish_generation(&source, &staging).expect_err("ca.crt is missing");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-1"));
        assert_eq!(
            std::fs::read(staging.join("gen-1").join("tls.key")).expect("read active key"),
            b"key-one"
        );
        assert!(
            !staging.join("gen-2").exists(),
            "no partial generation went live"
        );
        assert!(
            staging_names(&staging)
                .iter()
                .all(|name| !name.starts_with(".tmp.")),
            "no temporary generation is left behind: {:?}",
            staging_names(&staging)
        );
    }

    #[test]
    #[cfg(unix)]
    fn pointer_to_a_missing_generation_is_refused_and_the_previous_one_stays() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = pointer_source(
            &dir.path().join("source"),
            &[("gen-1", b"key-one"), ("gen-2", b"key-two")],
        );
        let staging = dir.path().join("staging");
        point_at(&source, "gen-1");
        publish_generation(&source, &staging).expect("publish gen-1");
        std::fs::remove_dir_all(source.join("gen-2")).expect("remove gen-2");
        point_at(&source, "gen-2");
        let failure = publish_generation(&source, &staging).expect_err("gen-2 is gone");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-1"));
        assert!(!staging.join("gen-2").exists());
    }

    #[test]
    #[cfg(unix)]
    fn pointer_layout_wins_over_flat_files_at_the_root() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = pointer_source(&dir.path().join("source"), &[("gen-1", b"key-one")]);
        // A complete flat layout also sits at the root, but the shell's
        // shape detection checks `current` first: a dangling pointer is a
        // refusal, not a silent fallback to the flat files.
        write(&source.join("tls.crt"), b"flat-cert");
        write(&source.join("tls.key"), b"flat-key");
        write(&source.join("ca.crt"), b"flat-ca");
        point_at(&source, "gen-9");
        let staging = dir.path().join("staging");
        let failure = publish_generation(&source, &staging).expect_err("dangling pointer");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert!(!staging.join("current").exists(), "nothing went live");
        assert_eq!(generation_count(&staging), 0);
    }

    #[test]
    #[cfg(unix)]
    fn refused_pointer_targets_are_rejected() {
        // An empty target cannot be built as a real symlink (the kernel
        // refuses it), so the empty case is pinned on the validator the
        // resolver uses; the others also go through real links below.
        let link = Path::new("current");
        for refused in [
            "",
            "/etc",
            "../outside",
            "gen..1",
            "..2026_01_01",
            ".",
            "./gen-1",
            "a/b",
        ] {
            let failure = validate_generation_name(Path::new(refused), link)
                .expect_err("target must be refused");
            assert_eq!(failure.exit_code(), 3, "{refused:?}: {failure}");
        }
        assert_eq!(
            validate_generation_name(Path::new("gen-1"), link).expect("plain name accepted"),
            "gen-1"
        );
    }

    #[test]
    #[cfg(unix)]
    fn refused_pointer_link_publishes_nothing() {
        for (index, target) in ["/etc", "../outside"].into_iter().enumerate() {
            let dir = tempfile::tempdir().expect("temp dir");
            let source = pointer_source(
                &dir.path().join(format!("source-{index}")),
                &[("gen-1", b"key-one")],
            );
            std::os::unix::fs::symlink(target, source.join("current"))
                .expect("link a refused pointer");
            let staging = dir.path().join("staging");
            let failure =
                publish_generation(&source, &staging).expect_err("pointer must be refused");
            assert_eq!(failure.exit_code(), 3, "{target:?}: {failure}");
            assert!(
                !staging.join("current").exists(),
                "{target:?} published a pointer"
            );
            assert!(
                !staging.join("published").exists(),
                "{target:?} published a marker"
            );
        }
    }

    #[test]
    #[cfg(unix)]
    fn pointer_moved_during_the_copy_discards_the_attempt() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = pointer_source(
            &dir.path().join("source"),
            &[("gen-1", b"key-one"), ("gen-2", b"key-two")],
        );
        let staging = dir.path().join("staging");
        point_at(&source, "gen-1");
        publish_generation(&source, &staging).expect("publish gen-1");
        point_at(&source, "gen-2");
        // The hook moves the pointer back after the copy read gen-2 and
        // before the re-check: the copied bytes may mix generations, so
        // the attempt must be discarded and gen-1 must stay live. Removing
        // the re-check would publish gen-2 here and fail this test.
        let hook = || point_at(&source, "gen-1");
        let failure = publish_generation_inner(&source, &staging, Some(&hook))
            .expect_err("a moved pointer discards the copy");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-1"));
        assert!(
            !staging.join("gen-2").exists(),
            "the mixed copy never went live"
        );
        assert_eq!(
            std::fs::read(staging.join("gen-1").join("tls.key")).expect("read active key"),
            b"key-one"
        );
    }

    #[test]
    #[cfg(unix)]
    fn flat_source_changed_during_the_copy_discards_the_attempt() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = peer_source(&dir.path().join("source"), b"key-v1");
        let staging = dir.path().join("staging");
        publish_generation(&source, &staging).expect("publish first generation");
        // A rotation is pending at entry (so the copy runs at all); the
        // hook changes the key again during the copy, which the re-check
        // must catch.
        write(&source.join("tls.key"), b"key-v2");
        let hook_source = source.clone();
        let hook = move || write(&hook_source.join("tls.key"), b"key-v3");
        let failure = publish_generation_inner(&source, &staging, Some(&hook))
            .expect_err("a source change discards the copy");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-0001"));
        assert!(
            !staging.join("gen-0002").exists(),
            "the mixed copy never went live"
        );
        assert_eq!(
            std::fs::read(staging.join("gen-0001").join("tls.key")).expect("read active key"),
            b"key-v1"
        );
    }

    #[test]
    #[cfg(unix)]
    fn pointer_once_exit_codes_follow_publication() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = pointer_source(
            &dir.path().join("source"),
            &[("gen-1", b"key-one"), ("gen-2", b"key-two")],
        );
        std::fs::remove_file(source.join("gen-2").join("ca.crt")).expect("make gen-2 incomplete");
        let staging = dir.path().join("staging");
        point_at(&source, "gen-1");
        assert_eq!(
            run_peer_tls_once(&source, &staging, 3, Duration::ZERO),
            0,
            "a ready pointer source publishes in --once"
        );
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-1"));
        point_at(&source, "gen-2");
        assert_eq!(
            run_peer_tls_once(&source, &dir.path().join("other"), 2, Duration::ZERO),
            6,
            "an incomplete pointed generation exhausts --once attempts"
        );
        let refused = pointer_source(&dir.path().join("refused"), &[("gen-1", b"key-one")]);
        std::os::unix::fs::symlink("/etc", refused.join("current"))
            .expect("link an absolute pointer");
        assert_eq!(
            run_peer_tls_once(
                &refused,
                &dir.path().join("refused-staging"),
                2,
                Duration::ZERO
            ),
            6,
            "a refused pointer exhausts --once attempts"
        );
    }

    #[test]
    #[cfg(unix)]
    fn failed_copy_leaves_the_active_flat_generation_intact() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = peer_source(&dir.path().join("source"), b"key-v1");
        let staging = dir.path().join("staging");
        publish_generation(&source, &staging).expect("publish first generation");
        // The next rotation is incomplete: a failed attempt must copy to a
        // temp directory and never touch the live generation.
        write(&source.join("tls.key"), b"key-v2");
        std::fs::remove_file(source.join("ca.crt")).expect("remove ca.crt");
        let failure = publish_generation(&source, &staging).expect_err("incomplete rotation");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert_eq!(current_generation(&staging).as_deref(), Some("gen-0001"));
        assert_eq!(
            std::fs::read(staging.join("gen-0001").join("tls.key")).expect("read active key"),
            b"key-v1"
        );
        assert!(
            staging_names(&staging)
                .iter()
                .all(|name| !name.starts_with(".tmp.")),
            "no temporary generation is left behind: {:?}",
            staging_names(&staging)
        );
    }

    #[test]
    #[cfg(unix)]
    fn prune_keeps_unrelated_directories_in_the_staging_dir() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = peer_source(&dir.path().join("source"), b"key-v1");
        let staging = dir.path().join("staging");
        let operator = staging.join("operator-data");
        std::fs::create_dir_all(&operator).expect("create unrelated directory");
        write(&operator.join("keep.txt"), b"operator-bytes");
        let hidden = staging.join(".hidden-dir");
        std::fs::create_dir_all(&hidden).expect("create hidden directory");
        write(&hidden.join("keep.txt"), b"hidden-bytes");
        for key in [b"key-v1".as_slice(), b"key-v2", b"key-v3"] {
            write(&source.join("tls.key"), key);
            publish_generation(&source, &staging).expect("publish generation");
        }
        assert_eq!(
            generation_count(&staging),
            2,
            "generations still pruned to two"
        );
        assert_eq!(
            std::fs::read(operator.join("keep.txt")).expect("read unrelated file"),
            b"operator-bytes",
            "an unrelated directory survives pruning"
        );
        assert_eq!(
            std::fs::read(hidden.join("keep.txt")).expect("read hidden file"),
            b"hidden-bytes",
            "a hidden directory survives pruning"
        );
    }

    #[test]
    #[cfg(unix)]
    fn dotdata_timestamp_target_with_symlinked_keys_rotates() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = dir.path().join("source");
        std::fs::create_dir_all(&source).expect("create source");
        let bundle = |name: &str, key: &[u8]| {
            let bundle_dir = source.join(name);
            std::fs::create_dir_all(&bundle_dir).expect("create kubelet bundle");
            write(&bundle_dir.join("tls.crt"), b"certificate-bytes");
            write(&bundle_dir.join("tls.key"), key);
            write(&bundle_dir.join("ca.crt"), b"ca-bytes");
        };
        bundle("..2026_01_01_00_00_00.123", b"key-v1");
        for name in PEER_TLS_FILES {
            std::os::unix::fs::symlink(Path::new("..data").join(name), source.join(name))
                .expect("link key through ..data");
        }
        std::os::unix::fs::symlink("..2026_01_01_00_00_00.123", source.join("..data"))
            .expect("link ..data at a timestamp target");
        let staging = dir.path().join("staging");
        let outcome = publish_generation(&source, &staging).expect("publish first bundle");
        assert!(matches!(&outcome, PublishOutcome::Published(name) if name == "gen-0001"));

        bundle("..2026_01_01_00_01_00.456", b"key-v2");
        let tmp_link = source.join("..data_tmp");
        std::os::unix::fs::symlink("..2026_01_01_00_01_00.456", &tmp_link)
            .expect("link next ..data");
        std::fs::rename(&tmp_link, source.join("..data")).expect("repoint ..data");
        let outcome = publish_generation(&source, &staging).expect("publish second bundle");
        assert!(
            matches!(&outcome, PublishOutcome::Published(name) if name == "gen-0002"),
            "the timestamp target change publishes a new generation: {outcome:?}"
        );
        assert_eq!(
            std::fs::read(staging.join("gen-0002").join("tls.key")).expect("read staged key"),
            b"key-v2"
        );
    }

    #[test]
    #[cfg(unix)]
    fn files_symlinked_secret_key_source_is_followed() {
        let dir = tempfile::tempdir().expect("temp dir");
        let real = dir.path().join("..data").join("verifiers.json");
        std::fs::create_dir_all(real.parent().expect("bundle dir")).expect("create bundle");
        write(&real, b"verifier-bytes");
        set_mode(&real, 0o440);
        let link = dir.path().join("verifiers.json");
        std::os::unix::fs::symlink(&real, &link).expect("link the secret key");
        let destination = dir.path().join("staged.json");
        stage_files(&[spec(&link, &destination)]).expect("stage through the symlink");
        assert_eq!(
            std::fs::read(&destination).expect("read staged file"),
            b"verifier-bytes"
        );
        let metadata = std::fs::symlink_metadata(&destination).expect("destination metadata");
        assert!(metadata.is_file() && !metadata.file_type().is_symlink());
        assert_eq!(mode_of(&destination), 0o400);
    }

    #[test]
    #[cfg(unix)]
    fn files_destination_symlink_is_replaced_not_followed() {
        let dir = tempfile::tempdir().expect("temp dir");
        let victim = dir.path().join("victim");
        write(&victim, b"victim-bytes");
        set_mode(&victim, 0o600);
        let destination = dir.path().join("destination");
        std::os::unix::fs::symlink(&victim, &destination).expect("link the destination");
        let source = dir.path().join("source");
        write(&source, b"fresh-bytes");
        stage_files(&[spec(&source, &destination)]).expect("replace the symlink");
        let metadata = std::fs::symlink_metadata(&destination).expect("destination metadata");
        assert!(
            !metadata.file_type().is_symlink(),
            "the link itself was replaced"
        );
        assert_eq!(
            std::fs::read(&destination).expect("read staged file"),
            b"fresh-bytes"
        );
        assert_eq!(mode_of(&destination), 0o400);
        assert_eq!(
            std::fs::read(&victim).expect("read victim file"),
            b"victim-bytes",
            "the symlink target was not written through"
        );
    }

    #[test]
    #[cfg(unix)]
    fn files_fifo_and_exact_size_sources() {
        let dir = tempfile::tempdir().expect("temp dir");
        let fifo = dir.path().join("fifo");
        // Test-only host shell-out (review P2-6): `mkfifo` has no std
        // binding and `libc` is not a direct dependency of this crate;
        // production stage code never execs a command.
        let made = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("run mkfifo");
        assert!(made.success(), "mkfifo must succeed");
        let failure = stage_files(&[spec(&fifo, &dir.path().join("fifo-out"))])
            .expect_err("a FIFO is not a stageable file");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert!(!dir.path().join("fifo-out").exists());

        let exact = dir.path().join("exact");
        write(&exact, &vec![b'x'; MAX_STAGED_LEN]);
        let out = dir.path().join("exact-out");
        stage_files(&[spec(&exact, &out)]).expect("exactly 1 MiB is accepted");
        assert_eq!(
            std::fs::metadata(&out).expect("staged metadata").len(),
            MAX_STAGED_LEN as u64
        );
    }

    #[test]
    #[cfg(unix)]
    fn files_read_only_destination_directory_is_exit_4() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = dir.path().join("source");
        write(&source, b"payload");
        let read_only = dir.path().join("read-only");
        std::fs::create_dir_all(&read_only).expect("create destination directory");
        set_mode(&read_only, 0o500);
        let outcome = stage_files(&[spec(&source, &read_only.join("out"))]);
        set_mode(&read_only, 0o700);
        let failure = outcome.expect_err("the temporary file cannot be created");
        assert_eq!(failure.exit_code(), 4, "destination error: {failure}");
    }

    #[test]
    fn duplicate_destinations_are_a_usage_error() {
        let dir = tempfile::tempdir().expect("temp dir");
        let first = dir.path().join("first");
        let second = dir.path().join("second");
        write(&first, b"first-bytes");
        write(&second, b"second-bytes");
        let destination = dir.path().join("destination");
        assert_eq!(
            run_files(&[spec(&first, &destination), spec(&second, &destination)]),
            2,
            "two copies to one destination are refused up front"
        );
        assert!(!destination.exists(), "nothing was written");
    }

    #[test]
    fn stage_dispatch_shifts_past_the_stage_argument() {
        // A node invocation is not a stage invocation.
        assert_eq!(
            run_if_stage_from(
                ["opendb-node", "--node-id", "n1"]
                    .into_iter()
                    .map(OsString::from)
            ),
            None,
            "no leading stage argument"
        );
        // The probe path drives the argv shift and dispatch end to end.
        let dir = tempfile::tempdir().expect("temp dir");
        let marker = dir.path().join("published");
        let absent: Vec<OsString> = [
            "opendb-node",
            "stage",
            "probe",
            "--marker",
            marker.to_str().expect("marker path"),
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        assert_eq!(
            run_if_stage_from(absent.into_iter()),
            Some(1),
            "marker absent"
        );
        write(&marker, b"");
        let present: Vec<OsString> = [
            "opendb-node",
            "stage",
            "probe",
            "--marker",
            marker.to_str().expect("marker path"),
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        assert_eq!(
            run_if_stage_from(present.into_iter()),
            Some(0),
            "marker present"
        );
    }

    #[test]
    #[cfg(unix)]
    fn files_unreadable_source_is_refused() {
        let dir = tempfile::tempdir().expect("temp dir");
        let source = dir.path().join("source");
        write(&source, b"payload");
        set_mode(&source, 0o000);
        let destination = dir.path().join("out");
        let outcome = stage_files(&[spec(&source, &destination)]);
        set_mode(&source, 0o600);
        let failure = outcome.expect_err("an unreadable source is refused");
        assert_eq!(failure.exit_code(), 3, "source refused: {failure}");
        assert!(!destination.exists());
    }

    #[test]
    fn cli_surface_defaults_and_ranges() {
        let cli = StageCli::try_parse_from(["opendb-node", "files", "--copy", "a=b"])
            .expect("one copy parses");
        assert!(
            matches!(&cli.command, StageCommand::Files(args) if args.copies.len() == 1),
            "the copy is kept"
        );
        assert!(
            StageCli::try_parse_from(["opendb-node", "files"]).is_err(),
            "--copy is required"
        );
        let cli = StageCli::try_parse_from([
            "opendb-node",
            "peer-tls",
            "--source",
            "s",
            "--staging",
            "t",
        ])
        .expect("peer-tls defaults parse");
        assert!(
            matches!(&cli.command, StageCommand::PeerTls(args)
                if args.poll_secs == 5 && args.max_attempts == 60 && !args.once),
            "defaults are 5 s poll, 60 attempts, watch mode"
        );
        for rejected in ["0", "301"] {
            assert!(
                StageCli::try_parse_from([
                    "opendb-node",
                    "peer-tls",
                    "--source",
                    "s",
                    "--staging",
                    "t",
                    "--poll-secs",
                    rejected,
                ])
                .is_err(),
                "--poll-secs {rejected} is outside 1..=300"
            );
        }
        for accepted in ["1", "300"] {
            assert!(
                StageCli::try_parse_from([
                    "opendb-node",
                    "peer-tls",
                    "--source",
                    "s",
                    "--staging",
                    "t",
                    "--poll-secs",
                    accepted,
                ])
                .is_ok(),
                "--poll-secs {accepted} is inside 1..=300"
            );
        }
    }

    #[test]
    #[cfg(unix)]
    fn verify_staged_mismatch_is_exit_5() {
        let dir = tempfile::tempdir().expect("temp dir");
        let staged = dir.path().join("staged");
        write(&staged, b"actual-bytes");
        set_mode(&staged, 0o400);
        verify_staged(&staged, b"actual-bytes").expect("identical bytes verify");
        let failure = verify_staged(&staged, b"wanted-bytes").expect_err("bytes differ");
        assert_eq!(failure.exit_code(), 5, "loader check: {failure}");
        set_mode(&staged, 0o644);
        let failure = verify_staged(&staged, b"actual-bytes").expect_err("mode refused");
        assert_eq!(failure.exit_code(), 5, "loader check: {failure}");
    }
}
