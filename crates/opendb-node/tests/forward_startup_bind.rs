use std::{
    fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Stdio},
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

fn free_loopback_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("reserve ephemeral port")
        .local_addr()
        .expect("ephemeral addr")
        .port()
}

#[test]
fn strict_valid_binary_fails_startup_when_port_7400_is_occupied() {
    // Enablement design §4.4 startup row (rev1 point 7): the real
    // shipping binary, in a strict valid Raft configuration with
    // production forwarding on, must fail startup when forward port
    // 7400 is already occupied — with a clear bind error and without
    // ever announcing the ingress.
    let held_forward = TcpListener::bind("127.0.0.1:7400").expect("reserve port 7400");
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let verifier_file = write_valid_verifier_file(temp_dir.path());
    let fixture_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../opendb-consensus/src/fixtures/peer_tls/cluster");
    // CERT, KEY and CA must reside in the same directory (production
    // strict-mode validation), so copy all three into the temp dir.
    let cert_copy = temp_dir.path().join("node-0.pem");
    fs::copy(fixture_dir.join("node-0.pem"), &cert_copy).expect("copy cert");
    let key_copy = temp_dir.path().join("node-0-key.pem");
    fs::copy(fixture_dir.join("node-0-key.pem"), &key_copy).expect("copy key");
    let ca_copy = temp_dir.path().join("ca.pem");
    fs::copy(fixture_dir.join("ca.pem"), &ca_copy).expect("copy ca");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&key_copy, fs::Permissions::from_mode(0o600)).expect("chmod 0600 key");
    }
    let peer_addr = format!("127.0.0.1:{}", free_loopback_port());
    let stdout_path = temp_dir.path().join("node-stdout.log");
    let stderr_path = temp_dir.path().join("node-stderr.log");
    let stdout_file = fs::File::create(&stdout_path).expect("create stdout log");
    let stderr_file = fs::File::create(&stderr_path).expect("create stderr log");

    let mut child = Command::new(NODE_BIN)
        .env_clear()
        .env("RUST_LOG", "info")
        .args([
            "--node-id=0",
            &format!("--data-dir={}", temp_dir.path().join("data").display()),
            "--pgwire-addr=127.0.0.1:0",
            "--health-addr=127.0.0.1:0",
            "--admin-addr=127.0.0.1:0",
            &format!("--internal-addr={peer_addr}"),
            &format!("--initial-peers=0={peer_addr}"),
            &format!("--pgwire-verifier-file={}", verifier_file.display()),
            "--peer-tls-mode=strict",
            "--cluster-name=prod-cluster",
            &format!("--peer-tls-cert={}", cert_copy.display()),
            &format!("--peer-tls-key={}", key_copy.display()),
            &format!("--peer-tls-ca={}", ca_copy.display()),
            "--forward-writes=on",
            "--forward-addr=127.0.0.1:7400",
        ])
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file))
        .spawn()
        .expect("spawn opendb-node");

    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll child") {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "binary must fail startup promptly on occupied 7400"
        );
        std::thread::sleep(Duration::from_millis(50));
    };

    let stdout = fs::read_to_string(&stdout_path).unwrap_or_default();
    let stderr = fs::read_to_string(&stderr_path).unwrap_or_default();
    assert!(
        !status.success(),
        "occupied 7400 must fail startup: stdout={stdout} stderr={stderr}"
    );
    assert!(
        stderr.contains("bind TLS forward ingress on 127.0.0.1:7400"),
        "clear bind error expected on stderr: {stderr}"
    );
    assert!(
        !stdout.contains("forward ingress listening")
            && !stderr.contains("forward ingress listening"),
        "ingress must never be announced before its bind succeeds: stdout={stdout} stderr={stderr}"
    );
    drop(held_forward);
}
