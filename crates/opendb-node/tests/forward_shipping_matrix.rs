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

struct Pg(TcpStream);

#[derive(Debug, Default)]
struct Reply {
    error: Option<String>,
    message: Option<String>,
    tag: Option<String>,
    rows: Vec<String>,
    closed: bool,
}

impl Reply {
    fn expect_tag(&self, tag: &str) {
        assert_eq!(self.error, None, "{self:?}");
        assert_eq!(self.tag.as_deref(), Some(tag), "{self:?}");
    }

    fn expect_state(&self, state: &str) {
        assert_eq!(self.error.as_deref(), Some(state), "{self:?}");
        assert_eq!(self.tag, None, "{self:?}");
    }
}

impl Pg {
    async fn connect(addr: SocketAddr) -> Self {
        timeout(IO_TIMEOUT, async {
            let mut pg = Self(TcpStream::connect(addr).await.expect("connect pgwire"));
            pg.0.set_nodelay(true).expect("disable Nagle");
            let startup = b"\0\x03\0\0user\0alice\0database\0opendb\0\0";
            pg.0.write_u32((startup.len() + 4) as u32).await.unwrap();
            pg.0.write_all(startup).await.unwrap();
            pg.authenticate().await;
            pg
        })
        .await
        .expect("pgwire startup deadline")
    }

    async fn send(&mut self, tag: u8, body: &[u8]) {
        let mut frame = vec![tag];
        frame.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        frame.extend_from_slice(body);
        timeout(IO_TIMEOUT, self.0.write_all(&frame))
            .await
            .expect("pgwire send deadline")
            .expect("write pgwire frame");
    }

    async fn frame(&mut self) -> Option<(u8, Vec<u8>)> {
        let tag = match self.0.read_u8().await {
            Ok(tag) => tag,
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return None,
            Err(error) => panic!("read pgwire message tag: {error}"),
        };
        let len = self.0.read_u32().await.expect("pgwire frame length");
        assert!(
            (4..=1024 * 1024).contains(&len),
            "pgwire frame length {len}"
        );
        let mut payload = vec![0; len as usize - 4];
        self.0
            .read_exact(&mut payload)
            .await
            .expect("pgwire payload");
        Some((tag, payload))
    }

    async fn auth_frame(&mut self, kind: u32) -> Vec<u8> {
        let (tag, payload) = self.frame().await.expect("authentication frame");
        assert_eq!(tag, b'R', "{}", String::from_utf8_lossy(&payload));
        assert!(payload.starts_with(&kind.to_be_bytes()), "{payload:?}");
        payload[4..].to_vec()
    }

    async fn authenticate(&mut self) {
        use ring::rand::{SecureRandom, SystemRandom};

        let mechanisms = self.auth_frame(10).await;
        assert!(
            mechanisms
                .split(|&byte| byte == 0)
                .any(|name| name == b"SCRAM-SHA-256")
        );
        let mut nonce_bytes = [0; 18];
        SystemRandom::new()
            .fill(&mut nonce_bytes)
            .expect("client nonce");
        let nonce = STANDARD.encode(nonce_bytes);
        let first_bare = format!("n=alice,r={nonce}");
        let first = format!("n,,{first_bare}");
        let mut initial = b"SCRAM-SHA-256\0".to_vec();
        initial.extend_from_slice(&(first.len() as u32).to_be_bytes());
        initial.extend_from_slice(first.as_bytes());
        self.send(b'p', &initial).await;

        let challenge = String::from_utf8(self.auth_frame(11).await).expect("SCRAM server first");
        let mut fields = challenge.split(',');
        let server_nonce = fields.next().unwrap().strip_prefix("r=").unwrap();
        assert!(server_nonce.starts_with(&nonce) && server_nonce.len() > nonce.len());
        assert_eq!(
            fields.next().unwrap(),
            format!("s={}", STANDARD.encode(SALT))
        );
        assert_eq!(fields.next().unwrap(), format!("i={ITERATIONS}"));

        let final_bare = format!("c=biws,r={server_nonce}");
        let transcript = format!("{first_bare},{challenge},{final_bare}");
        let salted = salted_password();
        let client_key = sign(&salted, b"Client Key");
        let stored_key = digest::digest(&digest::SHA256, client_key.as_ref());
        let signature = sign(stored_key.as_ref(), transcript.as_bytes());
        let proof: Vec<u8> = client_key
            .as_ref()
            .iter()
            .zip(signature.as_ref())
            .map(|(&key, &signature)| key ^ signature)
            .collect();
        self.send(
            b'p',
            format!("{final_bare},p={}", STANDARD.encode(proof)).as_bytes(),
        )
        .await;

        let server_key = sign(&salted, b"Server Key");
        let server_proof = sign(server_key.as_ref(), transcript.as_bytes());
        assert_eq!(
            self.auth_frame(12).await,
            format!("v={}", STANDARD.encode(server_proof.as_ref())).into_bytes()
        );
        assert!(self.auth_frame(0).await.is_empty());
        loop {
            let (tag, payload) = self.frame().await.expect("ReadyForQuery");
            assert_ne!(tag, b'E', "{}", String::from_utf8_lossy(&payload));
            if tag == b'Z' {
                return;
            }
        }
    }

    async fn submit(&mut self, sql: &str) {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.send(b'Q', &body).await;
    }

    async fn response(&mut self) -> Reply {
        timeout(IO_TIMEOUT, async {
            let mut reply = Reply::default();
            while let Some((tag, payload)) = self.frame().await {
                match tag {
                    b'Z' => return reply,
                    b'C' => {
                        reply.tag = Some(
                            String::from_utf8_lossy(&payload[..payload.len() - 1]).into_owned(),
                        )
                    }
                    b'D' => {
                        // All H2 reads ask for a single non-null text-format column.
                        assert_eq!(payload[..2], [0, 1]);
                        let len = u32::from_be_bytes(payload[2..6].try_into().unwrap()) as usize;
                        assert_eq!(payload.len(), len + 6);
                        reply
                            .rows
                            .push(String::from_utf8(payload[6..].to_vec()).unwrap());
                    }
                    b'E' => {
                        for field in payload
                            .split(|&byte| byte == 0)
                            .filter(|field| !field.is_empty())
                        {
                            let value = || String::from_utf8_lossy(&field[1..]).into_owned();
                            match field[0] {
                                b'C' => reply.error = Some(value()),
                                b'M' => reply.message = Some(value()),
                                _ => {}
                            }
                        }
                    }
                    _ => {}
                }
            }
            reply.closed = true;
            reply
        })
        .await
        .expect("pgwire query deadline")
    }

    async fn query(&mut self, sql: &str) -> Reply {
        self.submit(sql).await;
        self.response().await
    }
}

#[derive(Clone, Copy)]
enum LinkMode {
    Open,
    Cut,
    UplinkDelay(Duration),
}

/// A byte relay outside the node. TLS stays end to end. Changing a mode
/// closes existing sockets, including cached Raft streams.
struct Link {
    addr: SocketAddr,
    mode: watch::Sender<LinkMode>,
    relay: JoinHandle<()>,
}

impl Link {
    async fn start(target: SocketAddr) -> Self {
        let listener = AsyncListener::bind("127.0.0.1:0")
            .await
            .expect("bind relay");
        let addr = listener.local_addr().unwrap();
        let (mode, rx) = watch::channel(LinkMode::Open);
        let relay = tokio::spawn(async move {
            let mut streams = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (mut incoming, _) = accepted.expect("accept relay stream");
                        let mut mode = rx.clone();
                        let current = *mode.borrow_and_update();
                        if matches!(current, LinkMode::Cut) {
                            continue;
                        }
                        streams.spawn(async move {
                            tokio::select! {
                                biased;
                                _ = mode.changed() => {}
                                _ = async {
                                    if let Ok(mut outgoing) = TcpStream::connect(target).await {
                                        let _ = incoming.set_nodelay(true);
                                        let _ = outgoing.set_nodelay(true);
                                        match current {
                                            LinkMode::UplinkDelay(delay) => {
                                                let (mut from_client, mut to_client) = incoming.split();
                                                let (mut from_node, mut to_node) = outgoing.split();
                                                let uplink = async {
                                                    let mut buffer = [0; 16 * 1024];
                                                    loop {
                                                        let len = from_client.read(&mut buffer).await?;
                                                        if len == 0 {
                                                            return std::io::Result::Ok(());
                                                        }
                                                        sleep(delay).await;
                                                        to_node.write_all(&buffer[..len]).await?;
                                                    }
                                                };
                                                tokio::select! {
                                                    _ = uplink => {}
                                                    _ = tokio::io::copy(&mut from_node, &mut to_client) => {}
                                                }
                                            }
                                            _ => {
                                                let _ = tokio::io::copy_bidirectional(&mut incoming, &mut outgoing).await;
                                            }
                                        }
                                    }
                                } => {}
                            }
                        });
                    }
                    Some(result) = streams.join_next() => result.expect("relay task"),
                }
            }
        });
        Self { addr, mode, relay }
    }

    fn set(&self, mode: LinkMode) {
        self.mode.send_replace(mode);
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.relay.abort();
    }
}
