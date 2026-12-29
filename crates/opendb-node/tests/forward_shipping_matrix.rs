// Shipping forwarding matrix (BR11k2-EX11). The startup test also runs
// on Cargo's binary. The §4 scenarios require the release binary
// supplied by make test-shipping-forward-matrix via OPENDB_SHIPPING_BIN.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::{
    fs,
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use ring::{digest, hmac, pbkdf2};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener as AsyncListener, TcpStream},
    sync::{Mutex, watch},
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};

const NODE_BIN: &str = env!("CARGO_BIN_EXE_opendb-node");
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const ITERATIONS: u32 = 4096;
const SALT: &[u8] = &[7; 16];
static RELEASE_SCENARIO: Mutex<()> = Mutex::const_new(());

fn salted_password() -> [u8; 32] {
    let mut salted = [0; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        ITERATIONS.try_into().expect("nonzero SCRAM iterations"),
        SALT,
        b"shipping-matrix-fixture",
        &mut salted,
    );
    salted
}

fn sign(key: &[u8], bytes: &[u8]) -> hmac::Tag {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), bytes)
}

fn shipping_binary_path() -> PathBuf {
    match std::env::var_os("OPENDB_SHIPPING_BIN") {
        Some(value) if !value.is_empty() => PathBuf::from(value),
        _ => PathBuf::from(NODE_BIN),
    }
}

fn write_valid_verifier_file(dir: &Path) -> PathBuf {
    let path = dir.join("verifiers.json");
    let salted = salted_password();
    let client_key = sign(&salted, b"Client Key");
    let stored_key = digest::digest(&digest::SHA256, client_key.as_ref());
    let server_key = sign(&salted, b"Server Key");
    let verifier = format!(
        "SCRAM-SHA-256${ITERATIONS}:{}${}:{}",
        STANDARD.encode(SALT),
        STANDARD.encode(stored_key.as_ref()),
        STANDARD.encode(server_key.as_ref()),
    );
    let document = json!({
        "iterations": ITERATIONS,
        "dummy_key": STANDARD.encode([9_u8; 32]),
        "users": [{"user": "alice", "verifier": verifier}],
    });
    fs::write(&path, document.to_string()).expect("write verifier file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
            .expect("chmod 0600 verifier file");
    }
    path
}

fn reserve_loopback() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").expect("reserve ephemeral port")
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

/// A fresh peer TLS leaf and a scenario-wide CA, valid at system time: a P-256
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

    if !ca_cert.exists() {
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
    }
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
struct ShippingNode {
    child: Option<Child>,
    stdout_path: PathBuf,
    stderr_path: PathBuf,
}

struct NodeLaunch {
    id: usize,
    root: PathBuf,
    peer: SocketAddr,
    pgwire: SocketAddr,
    health: SocketAddr,
    forward: SocketAddr,
    tls: PeerTlsMaterial,
    deadline_ms: u64,
}

impl NodeLaunch {
    fn spawn(&self, initial_peers: &str, forward_peers: &str) -> ShippingNode {
        let binary = shipping_binary_path();
        let stdout_path = self.root.join("stdout.log");
        let stderr_path = self.root.join("stderr.log");
        fs::create_dir_all(&self.root).expect("create node directory");
        let child = Command::new(&binary)
            .env_clear()
            .env("RUST_LOG", "info")
            .env("TOKIO_WORKER_THREADS", "2")
            .env("OPENDB_WRITE_DEADLINE_MS", self.deadline_ms.to_string())
            .env("OPENDB_NOT_LEADER_RETRY_MS", "0")
            .args([
                format!("--node-id={}", self.id),
                format!("--data-dir={}", self.root.join("data").display()),
                format!("--pgwire-addr={}", self.pgwire),
                format!("--health-addr={}", self.health),
                "--admin-addr=127.0.0.1:0".to_string(),
                format!("--internal-addr={}", self.peer),
                format!("--initial-peers={initial_peers}"),
                format!(
                    "--pgwire-verifier-file={}",
                    self.root.join("../verifiers.json").display()
                ),
                "--peer-tls-mode=strict".to_string(),
                "--cluster-name=prod-cluster".to_string(),
                format!("--peer-tls-cert={}", self.tls.cert.display()),
                format!("--peer-tls-key={}", self.tls.key.display()),
                format!("--peer-tls-ca={}", self.tls.ca.display()),
                "--forward-writes=on".to_string(),
                format!("--forward-addr={}", self.forward),
                format!("--forward-peers={forward_peers}"),
            ])
            .stdout(Stdio::from(
                fs::File::create(&stdout_path).expect("create stdout log"),
            ))
            .stderr(Stdio::from(
                fs::File::create(&stderr_path).expect("create stderr log"),
            ))
            .spawn()
            .unwrap_or_else(|err| panic!("spawn shipping binary {}: {err}", binary.display()));

        ShippingNode {
            child: Some(child),
            stdout_path,
            stderr_path,
        }
    }
}

impl ShippingNode {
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
    write_valid_verifier_file(temp_dir.path());
    let peer = reserve_loopback();
    let launch = NodeLaunch {
        id: 0,
        root: temp_dir.path().join("node-0"),
        peer: peer.local_addr().unwrap(),
        pgwire: "127.0.0.1:0".parse().unwrap(),
        health: "127.0.0.1:0".parse().unwrap(),
        forward: held_forward.local_addr().unwrap(),
        tls: write_fresh_peer_tls_material(temp_dir.path(), 0),
        deadline_ms: 10_000,
    };
    drop(peer);
    let mut node = launch.spawn(
        &format!("0={}", launch.peer),
        &format!("0={}", launch.forward),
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
