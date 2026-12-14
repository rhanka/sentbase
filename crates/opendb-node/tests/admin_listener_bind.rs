use std::{
    fs,
    io::{BufRead, BufReader},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

const NODE_BIN: &str = env!("CARGO_BIN_EXE_opendb-node");

fn write_valid_verifier_file(dir: &Path) -> PathBuf {
    let path = dir.join("verifiers.json");
    let json = concat!(
        r#"{"iterations":4096,"#,
        r#""dummy_key":"CQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQk=","#,
        r#""users":[{"user":"alice","verifier":"SCRAM-SHA-256$4096:BwcHBwcHBwcHBwcHBwcHBw==$AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=:AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI="}]}"#,
    );
    fs::write(&path, json).expect("write verifier file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
            .expect("chmod 0600 verifier file");
    }
    path
}

fn spawn_and_verify_escape_hatch_warning(rust_log: Option<&str>) {
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let verifier_file = write_valid_verifier_file(temp_dir.path());
    let health_probe_port = {
        let listener = TcpListener::bind("127.0.0.1:0").expect("reserve probe health port");
        listener.local_addr().unwrap().port()
    };
    let health_addr = format!("127.0.0.1:{health_probe_port}");

    let mut command = Command::new(NODE_BIN);
    command
        .args([
            "--node-id",
            "1",
            "--data-dir",
            temp_dir.path().to_str().unwrap(),
            "--pgwire-addr",
            "127.0.0.1:0",
            "--health-addr",
            &health_addr,
            "--admin-addr",
            "0.0.0.0:0",
            "--pgwire-verifier-file",
            verifier_file.to_str().unwrap(),
        ])
        .env("OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE", "true")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    match rust_log {
        Some(level) => {
            command.env("RUST_LOG", level);
        }
        None => {
            command.env_remove("RUST_LOG");
        }
    }

    let mut child = command.spawn().expect("spawn opendb-node");
    let stdout_pipe = child.stdout.take().expect("capture stdout");
    let (tx, rx) = mpsc::channel();
    let reader_handle = std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout_pipe);
        let mut line = String::new();
        while let Ok(bytes) = reader.read_line(&mut line) {
            if bytes == 0 {
                break;
            }
            if tx.send(line.clone()).is_err() {
                break;
            }
            line.clear();
        }
    });

    let mut stdout = String::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut saw_warning = false;
    let mut saw_ready_log = false;
    while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
        if stdout.contains("WARN")
            && stdout.contains("OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE")
            && stdout.contains("0.0.0.0:0")
        {
            saw_warning = true;
            if rust_log.is_none() || saw_ready_log {
                break;
            }
        }
        let step_timeout = remaining.min(Duration::from_millis(50));
        match rx.recv_timeout(step_timeout) {
            Ok(line) => {
                stdout.push_str(&line);
                if stdout.contains("admin listener ready") {
                    saw_ready_log = true;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }

    let mut listener_ready = saw_ready_log;
    if !listener_ready && saw_warning {
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", health_probe_port)).is_ok() {
                listener_ready = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    let _ = child.kill();
    let output = child.wait_with_output().expect("wait for killed child");
    let _ = reader_handle.join();
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        saw_warning && listener_ready,
        "timed out waiting for warning/readiness (rust_log={rust_log:?}); saw_warning={saw_warning} listener_ready={listener_ready} stdout={stdout:?} stderr={stderr:?}"
    );
    if rust_log.is_none() {
        assert!(
            !stdout.contains("admin listener ready"),
            "default warn filter should suppress info logs when RUST_LOG is unset: {stdout:?}"
        );
    }
}

#[test]
fn refuses_non_loopback_admin_addr_before_any_listener_binds() {
    // Hold the pgwire and health ports open so any attempt to bind them before
    // checking OPENDB_ADMIN_ADDR would fail with an address-in-use error
    // instead of the admin listener refusal.
    let held_pgwire = TcpListener::bind("127.0.0.1:0").expect("bind held pgwire port");
    let held_health = TcpListener::bind("127.0.0.1:0").expect("bind held health port");
    let pgwire_addr = held_pgwire.local_addr().unwrap().to_string();
    let health_addr = held_health.local_addr().unwrap().to_string();
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let verifier_file = write_valid_verifier_file(temp_dir.path());

    for remote_addr in [
        "0.0.0.0:7300",
        "[::]:7300",
        "192.0.2.10:7300",
        "[::ffff:0.0.0.0]:7300",
        "[::ffff:10.0.0.1]:7300",
        "[::ffff:127.0.0.1]:7300",
    ] {
        let parsed: SocketAddr = remote_addr.parse().expect("parse test socket addr");
        let output = Command::new(NODE_BIN)
            .args([
                "--node-id",
                "1",
                "--data-dir",
                temp_dir.path().to_str().unwrap(),
                "--pgwire-addr",
                &pgwire_addr,
                "--health-addr",
                &health_addr,
                "--admin-addr",
                remote_addr,
                "--pgwire-verifier-file",
                verifier_file.to_str().unwrap(),
            ])
            .env_remove("OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE")
            .output()
            .expect("spawn opendb-node");

        assert!(
            !output.status.success(),
            "expected opendb-node to refuse {remote_addr}"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("OPENDB_ADMIN_ADDR")
                && stderr.contains("OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE")
                && stderr.contains(&parsed.to_string()),
            "unexpected stderr for {remote_addr}: {stderr}"
        );
        assert!(
            !stderr.contains("Address already in use"),
            "listener bound before admin check for {remote_addr}: {stderr}"
        );
    }
}

#[test]
fn escape_hatch_allows_remote_admin_addr_and_logs_warning() {
    spawn_and_verify_escape_hatch_warning(Some("info"));
}

#[test]
fn escape_hatch_logs_warning_when_rust_log_is_unset() {
    spawn_and_verify_escape_hatch_warning(None);
}
