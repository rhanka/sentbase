// Lot H1 (BR11k2-EX11): shipping-binary forward matrix scaffold — a
// scenario launcher over the real `opendb-node` binary. The binary
// path resolves from `OPENDB_SHIPPING_BIN` when set (the
// `test-shipping-forward-matrix` make target points it at the release
// artifact), else the `CARGO_BIN_EXE_opendb-node` fallback cargo
// provides. Later lots (H2-H5) add matrix rows on this launcher; H1
// proves the startup-7400 row on the release artifact (rev2 point 7
// artifact volet, enablement design §4.4 startup row).
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::{
    fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    time::{Duration, Instant},
};

const NODE_BIN: &str = env!("CARGO_BIN_EXE_opendb-node");
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

fn shipping_binary_path() -> PathBuf {
    match std::env::var_os("OPENDB_SHIPPING_BIN") {
        Some(value) if !value.is_empty() => PathBuf::from(value),
        _ => PathBuf::from(NODE_BIN),
    }
}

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

/// Fresh peer TLS material for one node, valid at system time: a P-256
/// CA (3650 days) and the node's leaf (89 days; `validate_leaf_profile`
/// rejects lifetimes over 90 days), all in `dir` because production
/// strict-mode validation requires cert, key and CA in one directory.
/// Keys land at mode 0600. Profiles mirror `forward_startup_bind.rs`.
struct PeerTlsMaterial {
    cert: PathBuf,
    key: PathBuf,
    ca: PathBuf,
}

fn write_fresh_peer_tls_material(dir: &Path, node_id: u32) -> PeerTlsMaterial {
    let node_name = format!("node-{node_id}");
    let ca_key = dir.join("fresh-ca-key.pem");
    let ca_csr = dir.join("fresh-ca.csr");
    let ca_ext = dir.join("fresh-ca-ext.cnf");
    let ca_cert = dir.join("ca.pem");
    let node_key_ec = dir.join(format!("{node_name}-ec.pem"));
    let node_key = dir.join(format!("{node_name}-key.pem"));
    let node_csr = dir.join(format!("{node_name}.csr"));
    let leaf_ext = dir.join(format!("fresh-{node_name}-ext.cnf"));
    let node_cert = dir.join(format!("{node_name}.pem"));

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
        format!(
            concat!(
                "basicConstraints=critical,CA:FALSE\n",
                "keyUsage=critical,digitalSignature\n",
                "extendedKeyUsage=serverAuth,clientAuth\n",
                "subjectAltName=URI:opendb://prod-cluster/node/{node_id}\n",
            ),
            node_id = node_id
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
    let node_cn = format!("/CN={node_name}");
    let leaf_serial = format!("0x{:x}", 0x110_u32 + node_id);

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
        "ecparam node key",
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
        "pkcs8 node key",
    );
    run_openssl(
        &[
            "req",
            "-new",
            "-key",
            &node_key_arg,
            "-subj",
            &node_cn,
            "-out",
            &node_csr_arg,
        ],
        "node CSR",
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
            &leaf_serial,
            "-extfile",
            &leaf_ext_arg,
            "-out",
            &node_cert_arg,
        ],
        "node certificate",
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for key in [&node_key, &ca_key] {
            fs::set_permissions(key, fs::Permissions::from_mode(0o600)).expect("chmod 0600 key");
        }
    }

    PeerTlsMaterial {
        cert: node_cert,
        key: node_key,
        ca: ca_cert,
    }
}

/// One shipping-binary scenario node: strict-valid Raft configuration
/// with production forwarding on, isolated environment, ephemeral
/// ports. The child is killed and reaped on timeout and on drop, so a
/// failed row never leaks the binary.
#[allow(dead_code)] // peer_addr is read by the H2+ matrix rows.
struct ShippingNode {
    child: Option<Child>,
    peer_addr: String,
    stdout_path: PathBuf,
    stderr_path: PathBuf,
}

impl ShippingNode {
    fn spawn(
        dir: &Path,
        node_id: u32,
        binary: &Path,
        verifier_file: &Path,
        material: &PeerTlsMaterial,
        forward_addr: &str,
    ) -> Self {
        let peer_addr = format!("127.0.0.1:{}", free_loopback_port());
        let node_name = format!("node-{node_id}");
        let stdout_path = dir.join(format!("{node_name}-stdout.log"));
        let stderr_path = dir.join(format!("{node_name}-stderr.log"));
        let stdout_file = fs::File::create(&stdout_path).expect("create stdout log");
        let stderr_file = fs::File::create(&stderr_path).expect("create stderr log");

        let child = Command::new(binary)
            .env_clear()
            .env("RUST_LOG", "info")
            .args([
                format!("--node-id={node_id}"),
                format!("--data-dir={}", dir.join(&node_name).join("data").display()),
                "--pgwire-addr=127.0.0.1:0".to_string(),
                "--health-addr=127.0.0.1:0".to_string(),
                "--admin-addr=127.0.0.1:0".to_string(),
                format!("--internal-addr={peer_addr}"),
                format!("--initial-peers={node_id}={peer_addr}"),
                format!("--pgwire-verifier-file={}", verifier_file.display()),
                "--peer-tls-mode=strict".to_string(),
                "--cluster-name=prod-cluster".to_string(),
                format!("--peer-tls-cert={}", material.cert.display()),
                format!("--peer-tls-key={}", material.key.display()),
                format!("--peer-tls-ca={}", material.ca.display()),
                "--forward-writes=on".to_string(),
                format!("--forward-addr={forward_addr}"),
            ])
            .stdout(Stdio::from(stdout_file))
            .stderr(Stdio::from(stderr_file))
            .spawn()
            .unwrap_or_else(|err| panic!("spawn shipping binary {}: {err}", binary.display()));

        Self {
            child: Some(child),
            peer_addr,
            stdout_path,
            stderr_path,
        }
    }

    /// Wait for exit up to `timeout`; on timeout the child is killed
    /// and reaped before panicking (rev2 point 10 discipline).
    fn wait_exit(&mut self, timeout: Duration) -> ExitStatus {
        let mut child = self.child.take().expect("shipping child already waited");
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait().expect("poll shipping child") {
                return status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "shipping binary must exit within {timeout:?} (child killed and reaped); \
                     stdout={} stderr={}",
                    self.stdout(),
                    self.stderr()
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn shutdown(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    fn stdout(&self) -> String {
        fs::read_to_string(&self.stdout_path).unwrap_or_default()
    }

    fn stderr(&self) -> String {
        fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }
}

impl Drop for ShippingNode {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[test]
fn startup_fails_with_bind_error_when_forward_port_7400_is_occupied() {
    // Enablement design §4.4 startup row on the shipping artifact: in
    // a strict valid Raft configuration with production forwarding
    // on, an occupied forward port 7400 must fail startup with a
    // clear bind error and no ingress announcement.
    let binary = shipping_binary_path();
    assert!(
        binary.is_file(),
        "shipping binary not found at {} (set OPENDB_SHIPPING_BIN to the \
         release artifact, e.g. via make test-shipping-forward-matrix)",
        binary.display()
    );
    let held_forward = TcpListener::bind("127.0.0.1:7400").expect("reserve port 7400");
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let verifier_file = write_valid_verifier_file(temp_dir.path());
    let material = write_fresh_peer_tls_material(temp_dir.path(), 0);
    let mut node = ShippingNode::spawn(
        temp_dir.path(),
        0,
        &binary,
        &verifier_file,
        &material,
        "127.0.0.1:7400",
    );

    let status = node.wait_exit(STARTUP_TIMEOUT);

    let stdout = node.stdout();
    let stderr = node.stderr();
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
