// Rev2 point 10: the positive startup-bind scenario requires the
// accepted platform (Linux x86_64, Q6=A); on every other platform the
// gate refuses before this bind by construction, and those platform
// refusals stay covered by the config gate matrix.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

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

fn run_openssl(args: &[&str], step: &str) {
    let output = Command::new("openssl")
        .args(args)
        .output()
        .unwrap_or_else(|err| {
            panic!(
                "openssl CLI is required to generate fresh peer TLS material \
             ({step}); install openssl or run on a CI runner with openssl: {err}"
            )
        });
    assert!(
        output.status.success(),
        "openssl {step} failed with status {}: stdout={} stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Generate ephemeral peer TLS material valid at system time.
///
/// The shared cluster fixtures expired on 2026-04-01 and suit only
/// in-process tests with a deterministic `TimeProvider`; the real
/// binary verifies webpki against the system clock. Profiles mirror
/// those fixtures: P-256 CA (`CA:TRUE`, `keyCertSign`) and a node-0
/// leaf (CN=node-0, SAN URI `opendb://prod-cluster/node/0`,
/// `digitalSignature`, serverAuth+clientAuth). The CA gets 3650 days;
/// the leaf gets 89 days because `validate_leaf_profile` in
/// `peer_tls.rs` rejects lifetimes over 90 days.
fn write_fresh_peer_tls_material(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let ca_key = dir.join("fresh-ca-key.pem");
    let ca_csr = dir.join("fresh-ca.csr");
    let ca_ext = dir.join("fresh-ca-ext.cnf");
    let ca_cert = dir.join("ca.pem");
    let node_key_ec = dir.join("node-0-ec.pem");
    let node_key = dir.join("node-0-key.pem");
    let node_csr = dir.join("node-0.csr");
    let leaf_ext = dir.join("fresh-node-0-ext.cnf");
    let node_cert = dir.join("node-0.pem");

    fs::write(
        &ca_ext,
        concat!(
            "basicConstraints=critical,CA:TRUE\n",
            "keyUsage=critical,keyCertSign\n",
            "subjectKeyIdentifier=hash\n",
        ),
    )
    .expect("write CA extensions file");
    fs::write(
        &leaf_ext,
        concat!(
            "basicConstraints=critical,CA:FALSE\n",
            "keyUsage=critical,digitalSignature\n",
            "extendedKeyUsage=serverAuth,clientAuth\n",
            "subjectAltName=URI:opendb://prod-cluster/node/0\n",
        ),
    )
    .expect("write leaf extensions file");

    let ca_key_arg = ca_key.display().to_string();
    let ca_csr_arg = ca_csr.display().to_string();
    let ca_ext_arg = ca_ext.display().to_string();
    let ca_cert_arg = ca_cert.display().to_string();
    let node_key_ec_arg = node_key_ec.display().to_string();
    let node_key_arg = node_key.display().to_string();
    let node_csr_arg = node_csr.display().to_string();
    let leaf_ext_arg = leaf_ext.display().to_string();
    let node_cert_arg = node_cert.display().to_string();

    run_openssl(
        &[
            "ecparam",
            "-name",
            "prime256v1",
            "-genkey",
            "-noout",
            "-out",
            &ca_key_arg,
        ],
        "ecparam CA key",
    );
    run_openssl(
        &[
            "req",
            "-new",
            "-key",
            &ca_key_arg,
            "-subj",
            "/CN=opendb-11c-cluster-ca",
            "-out",
            &ca_csr_arg,
        ],
        "CA CSR",
    );
    run_openssl(
        &[
            "x509",
            "-req",
            "-in",
            &ca_csr_arg,
            "-signkey",
            &ca_key_arg,
            "-days",
            "3650",
            "-set_serial",
            "0x100",
            "-extfile",
            &ca_ext_arg,
            "-out",
            &ca_cert_arg,
        ],
        "self-signed CA certificate",
    );
    run_openssl(
        &[
            "ecparam",
            "-name",
            "prime256v1",
            "-genkey",
            "-noout",
            "-out",
            &node_key_ec_arg,
        ],
        "ecparam node-0 key",
    );
    run_openssl(
        &[
            "pkcs8",
            "-topk8",
            "-nocrypt",
            "-in",
            &node_key_ec_arg,
            "-out",
            &node_key_arg,
        ],
        "pkcs8 node-0 key",
    );
    run_openssl(
        &[
            "req",
            "-new",
            "-key",
            &node_key_arg,
            "-subj",
            "/CN=node-0",
            "-out",
            &node_csr_arg,
        ],
        "node-0 CSR",
    );
    run_openssl(
        &[
            "x509",
            "-req",
            "-in",
            &node_csr_arg,
            "-CA",
            &ca_cert_arg,
            "-CAkey",
            &ca_key_arg,
            "-days",
            "89",
            "-set_serial",
            "0x110",
            "-extfile",
            &leaf_ext_arg,
            "-out",
            &node_cert_arg,
        ],
        "node-0 certificate",
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for key in [&node_key, &ca_key] {
            fs::set_permissions(key, fs::Permissions::from_mode(0o600)).expect("chmod 0600 key");
        }
    }

    (node_cert, node_key, ca_cert)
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
    // CERT, KEY and CA must reside in the same directory (production
    // strict-mode validation), so generate all three into the temp dir.
    let (cert_copy, key_copy, ca_copy) = write_fresh_peer_tls_material(temp_dir.path());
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
        if Instant::now() >= deadline {
            // Rev2 point 10: never panic past a live child — kill and
            // reap it first so the test cannot leak the binary.
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "binary must fail startup promptly on occupied 7400 (timed out; child killed and reaped)"
            );
        }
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
