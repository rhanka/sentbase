use std::{
    io::{BufRead, BufReader},
    net::TcpListener,
    process::{Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

const NODE_BIN: &str = env!("CARGO_BIN_EXE_opendb-node");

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

    for remote_addr in ["0.0.0.0:7300", "[::]:7300", "192.0.2.10:7300"] {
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
                && stderr.contains(remote_addr),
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
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let mut child = Command::new(NODE_BIN)
        .args([
            "--node-id",
            "1",
            "--data-dir",
            temp_dir.path().to_str().unwrap(),
            "--pgwire-addr",
            "127.0.0.1:0",
            "--health-addr",
            "127.0.0.1:0",
            "--admin-addr",
            "0.0.0.0:0",
        ])
        .env("OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE", "true")
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn opendb-node");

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
    let mut saw_ready = false;
    while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
        match rx.recv_timeout(remaining) {
            Ok(line) => {
                stdout.push_str(&line);
                if stdout.contains("admin listener ready") {
                    saw_ready = true;
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                break;
            }
        }
    }

    let _ = child.kill();
    let output = child.wait_with_output().expect("wait for killed child");
    let _ = reader_handle.join();
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        saw_ready,
        "timed out waiting for admin listener ready; stdout={stdout:?} stderr={stderr:?}"
    );
    assert!(
        stdout.contains("WARN")
            && stdout.contains("OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE")
            && stdout.contains("0.0.0.0:0"),
        "expected startup warning on stdout, got stdout={stdout:?} stderr={stderr:?}"
    );
}
