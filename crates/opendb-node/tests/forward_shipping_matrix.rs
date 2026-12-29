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
use opendb_sql::{ast::QueryResult, executor::SqlEngine, parser};
use opendb_storage::{commit_stream::Value as SqlValue, wal::Wal};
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

struct Cluster {
    nodes: Vec<ShippingNode>,
    launch: Vec<NodeLaunch>,
    raft: Vec<Link>,
    forward: Vec<Link>,
    peer_map: String,
    forward_map: String,
    _dir: tempfile::TempDir,
}

async fn wait_for<T, F>(label: &str, mut probe: impl FnMut() -> F) -> T
where
    F: Future<Output = Option<T>>,
{
    timeout(STARTUP_TIMEOUT, async {
        loop {
            if let Some(value) = probe().await {
                return value;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {label}"))
}

impl Cluster {
    async fn start(size: usize, deadline_ms: u64) -> Self {
        Self::start_with_raft(size, deadline_ms, LinkMode::Open).await
    }

    async fn start_with_raft(size: usize, deadline_ms: u64, mode: LinkMode) -> Self {
        let dir = tempfile::tempdir().expect("scenario directory");
        write_valid_verifier_file(dir.path());
        let mut launch = Vec::new();
        let mut ports = Vec::new();
        let mut raft = Vec::new();
        let mut forward = Vec::new();
        for id in 0..size {
            let listeners = std::array::from_fn::<_, 4, _>(|_| reserve_loopback());
            let [peer, pgwire, health, ingress] =
                listeners.each_ref().map(|port| port.local_addr().unwrap());
            launch.push(NodeLaunch {
                id,
                root: dir.path().join(format!("node-{id}")),
                peer,
                pgwire,
                health,
                forward: ingress,
                tls: write_fresh_peer_tls_material(dir.path(), id as u32),
                deadline_ms,
            });
            ports.push(listeners);
            let link = Link::start(peer).await;
            link.set(mode);
            raft.push(link);
            forward.push(Link::start(ingress).await);
        }
        let map = |links: &[Link]| {
            links
                .iter()
                .enumerate()
                .map(|(id, link)| format!("{id}={}", link.addr))
                .collect::<Vec<_>>()
                .join(",")
        };
        let peer_map = map(&raft);
        let forward_map = map(&forward);
        let nodes = launch
            .iter()
            .zip(ports)
            .map(|(node, listeners)| {
                drop(listeners);
                node.spawn(&peer_map, &forward_map)
            })
            .collect();
        let cluster = Self {
            nodes,
            launch,
            raft,
            forward,
            peer_map,
            forward_map,
            _dir: dir,
        };
        for node in 0..size {
            cluster.ready(node).await;
        }
        cluster
    }

    async fn health(&self, node: usize, path: &str) -> Option<(bool, Vec<u8>)> {
        timeout(Duration::from_millis(250), async {
            let mut stream = TcpStream::connect(self.launch[node].health).await.ok()?;
            stream
                .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
                .await
                .ok()?;
            let mut response = Vec::new();
            stream.read_to_end(&mut response).await.ok()?;
            let end = response
                .windows(4)
                .position(|window| window == b"\r\n\r\n")?;
            Some((
                response.starts_with(b"HTTP/1.1 200 "),
                response.split_off(end + 4),
            ))
        })
        .await
        .ok()
        .flatten()
    }

    async fn ready(&self, node: usize) {
        let child = &self.nodes[node];
        wait_for("pgwire listener and health endpoint", || async {
            let logs = child.stdout();
            let stderr = child.stderr();
            assert!(
                !stderr.starts_with("Error:") && !stderr.starts_with("error:"),
                "{logs}\n{stderr}",
            );
            if logs.contains("pgwire listener ready") {
                self.health(node, "/live").await.filter(|(ok, _)| *ok)
            } else {
                None
            }
        })
        .await;
    }

    async fn status(&self, node: usize) -> Value {
        match self.health(node, "/status").await {
            Some((true, body)) => serde_json::from_slice(&body).expect("decode /status"),
            _ => Value::Null,
        }
    }

    async fn wait_for_tls_fleet(&self, nodes: &[usize]) {
        for &node in nodes {
            wait_for("TLS fleet confirmation", || async {
                let status = self.status(node).await;
                let tls = &status["peerTls"];
                (tls["enforced"] == true && tls["fleetState"] == "confirmed").then_some(())
            })
            .await;
        }
    }

    async fn leader(&self, voters: &[usize]) -> usize {
        wait_for("elected leader for active quorum", || async {
            let leader = self.status(voters[0]).await["raft"]["leaderId"].as_u64()? as usize;
            if !voters.contains(&leader) {
                return None;
            }
            for &voter in &voters[1..] {
                if self.status(voter).await["raft"]["leaderId"].as_u64() != Some(leader as u64) {
                    return None;
                }
            }
            Some(leader)
        })
        .await
    }

    fn signal(&self, node: usize, signal: &str) {
        let pid = self.nodes[node].child.as_ref().expect("running node").id();
        let status = Command::new("kill")
            .args([signal, &pid.to_string()])
            .status()
            .expect("signal shipping process");
        assert!(status.success(), "{signal} failed for node {node}");
    }

    fn set_raft(&self, mode: LinkMode) {
        for link in &self.raft {
            link.set(mode);
        }
    }

    async fn restart(&mut self, node: usize, deadline_ms: u64) {
        self.nodes[node].shutdown();
        self.launch[node].deadline_ms = deadline_ms;
        self.nodes[node] = self.launch[node].spawn(&self.peer_map, &self.forward_map);
        self.ready(node).await;
    }

    async fn pg(&self, node: usize) -> Pg {
        Pg::connect(self.launch[node].pgwire).await
    }

    fn raft_state(&self, node: usize) -> Value {
        let path = self.launch[node]
            .root
            .join("data/root-range/raft-state.json");
        serde_json::from_reader(fs::File::open(&path).expect("read raft-state.json"))
            .expect("decode persisted Raft state")
    }

    fn wal(&self, node: usize) -> Vec<u8> {
        let path = self.launch[node].root.join("data/root-range/commit.wal");
        match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("read WAL: {error}"),
        }
    }

    /// Wait for a normal entry on disk. A durable append precedes the apply
    /// witness, so it also proves that the API handoff already happened.
    async fn append_after(&self, node: usize, before: &Value) -> (String, Value) {
        wait_for("durable normal append", || async {
            let state = self.raft_state(node);
            state["logs"]
                .as_object()
                .unwrap()
                .iter()
                .find_map(|(index, entry)| {
                    (before["logs"].get(index).is_none()
                        && entry["payload"].get("Normal").is_some())
                    .then(|| (index.clone(), entry.clone()))
                })
        })
        .await
    }

    async fn seed(&self) -> usize {
        let voters = (0..self.nodes.len()).collect::<Vec<_>>();
        let leader = self.leader(&voters).await;
        let mut pg = self.pg(leader).await;
        pg.query("CREATE TABLE h2_items (id INT PRIMARY KEY, hits INT)")
            .await
            .expect_tag("CREATE TABLE");
        pg.query("INSERT INTO h2_items VALUES (1, 0)")
            .await
            .expect_tag("INSERT 0 1");
        self.expect_rows(leader, HITS, &["0"]).await;
        self.expect_applied_rows(&voters, HITS, &[0]).await;
        for node in voters {
            assert!(
                !self.wal(node).is_empty(),
                "missing initialized WAL on node {node}"
            );
        }
        leader
    }

    async fn expect_rows(&self, node: usize, sql: &str, expected: &[&str]) {
        let mut pg = self.pg(node).await;
        let mut last = None;
        let exposed = timeout(STARTUP_TIMEOUT, async {
            loop {
                let reply = pg.query(sql).await;
                let matches = reply.error.is_none()
                    && !reply.closed
                    && reply
                        .rows
                        .iter()
                        .map(String::as_str)
                        .eq(expected.iter().copied());
                let closed = reply.closed;
                last = Some(reply);
                if matches || closed {
                    return matches;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .is_ok_and(|matches| matches);
        assert!(
            exposed,
            "node {node} did not expose {expected:?} for {sql}; last pgwire reply: {last:?}"
        );
    }

    async fn applied_rows(&self, node: usize, sql: &str) -> Result<QueryResult, String> {
        let state = self.raft_state(node);
        let index = state["last_applied"]["index"].as_u64();
        let len = state["applied_wal_len"].as_u64();
        let applied = self.status(node).await["raft"]["lastAppliedIndex"].as_u64();
        let (Some(index), Some(len), Some(applied)) = (index, len, applied) else {
            return Err(format!(
                "persisted index={index:?}, WAL len={len:?}, live applied={applied:?}"
            ));
        };
        if applied < index {
            return Err(format!(
                "live applied index {applied} is behind WAL index {index}"
            ));
        }

        // Snapshots are off in H2. Read the metadata-bounded prefix of the
        // live WAL, after Raft reports applying it, without opening a store.
        assert_eq!(state["wal_generation"].as_u64().unwrap_or(1), 1);
        let wal = Wal::new(self.launch[node].root.join("data/root-range/commit.wal"));
        let rows = async {
            let records = wal.read_strict_prefix(len).await?;
            SqlEngine::from_commits(records)?.execute(parser::parse(sql)?)
        }
        .await;
        rows.map_err(|error| format!("at applied index {index}, WAL len {len}: {error}"))
    }

    async fn expect_applied_rows(&self, nodes: &[usize], sql: &str, expected: &[i64]) {
        let expected: Vec<_> = expected
            .iter()
            .map(|&value| vec![SqlValue::Int64(value)])
            .collect();
        for &node in nodes {
            let mut last = None;
            timeout(STARTUP_TIMEOUT, async {
                loop {
                    let result = self.applied_rows(node, sql).await;
                    let matches =
                        matches!(&result, Ok(QueryResult::Rows { rows, .. }) if rows == &expected);
                    last = Some(result);
                    if matches {
                        break;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!("node {node} did not apply {expected:?} for {sql}; last WAL query: {last:?}")
            });
        }
    }

    fn assert_record_count(&self, nodes: &[usize], expected: u64) {
        for &node in nodes {
            assert_eq!(
                self.raft_state(node)["applied_normal_count"],
                expected,
                "node {node}"
            );
        }
    }
}

fn shipping_release_requested() -> bool {
    std::env::var_os("OPENDB_SHIPPING_BIN").is_some_and(|path| !path.is_empty())
}

const FIRST_HIT: &str = "UPDATE h2_items SET hits = 1 WHERE id = 1";
const SECOND_HIT: &str = "UPDATE h2_items SET hits = 2 WHERE id = 1";
const HITS: &str = "SELECT hits FROM h2_items WHERE id = 1";
const ALL: &[usize] = &[0, 1, 2];

#[tokio::test]
async fn shipping_fences_stale_answers_across_failover_and_leadership_recovery() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let cluster = Cluster::start(3, 1_200).await;
    let old = cluster.seed().await;
    let others = ALL
        .iter()
        .copied()
        .filter(|&node| node != old)
        .collect::<Vec<_>>();
    let duplicate = "INSERT INTO h2_items VALUES (1, 0)";
    let zero = "UPDATE h2_items SET hits = 7 WHERE id = 2";
    let dry_run = "INSERT INTO h2_items VALUES (2, 7)";
    let mut pg = cluster.pg(old).await;
    pg.query(duplicate).await.expect_state("23505");
    pg.query(zero).await.expect_tag("UPDATE 0");
    pg.query("BEGIN").await.expect_tag("BEGIN");
    pg.query(dry_run).await.expect_tag("INSERT 0 1");
    pg.query("ROLLBACK").await.expect_tag("ROLLBACK");
    let old_wal = cluster.wal(old);
    let old_log = cluster.raft_state(old)["logs"].clone();

    // Isolate the old leader in two phases. While the other two elect and
    // commit, it cannot consume messages even on already-established sockets.
    cluster.raft[old].set(LinkMode::Cut);
    cluster.signal(old, "-STOP");
    let next = cluster.leader(&others).await;
    let mut successor = cluster.pg(next).await;
    successor
        .query("DELETE FROM h2_items WHERE id = 1")
        .await
        .expect_tag("DELETE 1");
    successor
        .query("INSERT INTO h2_items VALUES (3, 8)")
        .await
        .expect_tag("INSERT 0 1");
    cluster
        .expect_applied_rows(&others, "SELECT id FROM h2_items ORDER BY id", &[3])
        .await;

    // Cut the remaining Raft paths before letting the old process answer SQL.
    cluster.set_raft(LinkMode::Cut);
    cluster.signal(old, "-CONT");
    cluster.expect_applied_rows(&[old], HITS, &[0]).await;
    assert_eq!(cluster.status(old).await["raft"]["leaderId"], old as u64);
    pg.query(duplicate).await.expect_state("57P03");
    pg.query(zero).await.expect_state("57P03");
    pg.query("BEGIN").await.expect_tag("BEGIN");
    pg.query(dry_run).await.expect_state("57P03");
    assert_eq!(cluster.wal(old), old_wal);
    assert_eq!(cluster.raft_state(old)["logs"], old_log);

    cluster.set_raft(LinkMode::Open);
    cluster
        .expect_applied_rows(ALL, "SELECT id FROM h2_items ORDER BY id", &[3])
        .await;
    let before_regain = cluster.raft_state(old);

    // The current successor goes offline. Only the old node can reach the
    // other active voter. That voter cannot campaign through the old ingress.
    assert_eq!(cluster.leader(ALL).await, next);
    cluster.raft[old].set(LinkMode::Cut);
    cluster.signal(next, "-STOP");
    let remaining = ALL
        .iter()
        .copied()
        .filter(|&node| node != next)
        .collect::<Vec<_>>();
    assert_eq!(cluster.leader(&remaining).await, old);
    let mut recovered = cluster.pg(old).await;
    recovered.query(duplicate).await.expect_tag("INSERT 0 1");
    cluster.append_after(old, &before_regain).await;
    cluster.signal(next, "-CONT");
    cluster.set_raft(LinkMode::Open);
    cluster
        .expect_applied_rows(ALL, "SELECT id FROM h2_items ORDER BY id", &[1, 3])
        .await;
}

#[tokio::test]
async fn shipping_queue_times_out_then_applies_once_with_and_without_a_client() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let deadline = Duration::from_millis(1_800);
    let cluster = Cluster::start(3, deadline.as_millis() as u64).await;
    cluster.seed().await;
    let leader = cluster.leader(ALL).await;
    let stopped = (leader + 1) % 3;
    let quorum = ALL
        .iter()
        .copied()
        .filter(|&id| id != stopped)
        .collect::<Vec<_>>();
    let mut client = cluster.pg(leader).await;
    let mut waiting = Vec::new();
    for _ in 0..24 {
        waiting.push(cluster.pg(leader).await);
    }
    let initial = cluster.raft_state(leader);
    let seed_records = initial["applied_normal_count"].as_u64().unwrap();
    let wal = cluster.wal(leader);

    // Withhold replication quorum while pgwire, the proposal coordinator
    // and local Raft append continue running.
    cluster.signal(stopped, "-STOP");
    cluster.set_raft(LinkMode::Cut);
    let sent = Instant::now();
    client.submit(FIRST_HIT).await;
    cluster.append_after(leader, &initial).await;
    let appended = cluster.raft_state(leader);

    let mut waiters = JoinSet::new();
    for mut pg in waiting {
        waiters.spawn(async move { pg.query("INSERT INTO h2_items VALUES (20, 5)").await });
    }
    let mut full = false;
    let mut expired = false;
    while let Some(result) = waiters.join_next().await {
        let reply = result.expect("waiter task");
        reply.expect_state("57P03");
        let message = reply.message.as_deref().unwrap_or_default();
        full |= message.contains("proposal lane waiter limit");
        expired |= message.contains("proposal preparation expired");
    }
    assert!(
        full && expired,
        "expected both lane saturation and pre-enqueue expiry"
    );
    let reply = client.response().await;
    reply.expect_state("08007");
    assert!(reply.closed, "{reply:?}");
    assert!(sent.elapsed() >= deadline);
    assert_eq!(cluster.raft_state(leader)["logs"], appended["logs"]);
    assert_eq!(cluster.wal(leader), wal);

    cluster.set_raft(LinkMode::Open);
    cluster.expect_applied_rows(&quorum, HITS, &[1]).await;
    cluster.signal(stopped, "-CONT");
    cluster.expect_applied_rows(ALL, HITS, &[1]).await;
    // Repeating a literal assignment would leave the same row value.
    cluster.assert_record_count(ALL, seed_records + 1);
    cluster
        .expect_applied_rows(ALL, "SELECT id FROM h2_items ORDER BY id", &[1])
        .await;

    let leader = cluster.leader(ALL).await;
    let stopped = (leader + 1) % 3;
    let quorum = ALL
        .iter()
        .copied()
        .filter(|&id| id != stopped)
        .collect::<Vec<_>>();
    let mut client = cluster.pg(leader).await;
    let initial = cluster.raft_state(leader);
    let wal = cluster.wal(leader);
    cluster.signal(stopped, "-STOP");
    cluster.set_raft(LinkMode::Cut);
    client.submit(SECOND_HIT).await;
    cluster.append_after(leader, &initial).await;
    assert_eq!(cluster.wal(leader), wal);
    drop(client);

    cluster.set_raft(LinkMode::Open);
    cluster.expect_applied_rows(&quorum, HITS, &[2]).await;
    cluster.signal(stopped, "-CONT");
    cluster.expect_applied_rows(ALL, HITS, &[2]).await;
    cluster.assert_record_count(ALL, seed_records + 2);
    for &node in ALL {
        assert_eq!(cluster.wal(node), cluster.wal(leader));
    }
}

#[tokio::test]
async fn shipping_discards_an_uncommitted_entry_on_a_successor_append() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let cluster = Cluster::start(3, 900).await;
    let old = cluster.seed().await;
    let before = cluster.raft_state(old);
    let wal = cluster.wal(old);
    let mut client = cluster.pg(old).await;
    cluster.set_raft(LinkMode::Cut);
    client.submit(FIRST_HIT).await;
    let (index, discarded) = cluster.append_after(old, &before).await;
    let reply = client.response().await;
    reply.expect_state("08007");
    assert!(reply.closed, "{reply:?}");
    assert_eq!(cluster.wal(old), wal);

    cluster.signal(old, "-STOP");
    let others = ALL
        .iter()
        .copied()
        .filter(|&node| node != old)
        .collect::<Vec<_>>();
    for &node in &others {
        cluster.raft[node].set(LinkMode::Open);
    }
    let next = cluster.leader(&others).await;
    cluster
        .pg(next)
        .await
        .query("INSERT INTO h2_items VALUES (3, 8)")
        .await
        .expect_tag("INSERT 0 1");
    cluster.expect_applied_rows(&others, HITS, &[0]).await;
    cluster.set_raft(LinkMode::Open);
    cluster.signal(old, "-CONT");
    cluster
        .expect_applied_rows(ALL, "SELECT id FROM h2_items ORDER BY id", &[1, 3])
        .await;
    let replacement = cluster.raft_state(next)["logs"][&index].clone();
    assert!(!replacement.is_null());
    assert_ne!(replacement, discarded);
    for &node in ALL {
        assert_eq!(
            cluster.raft_state(node)["logs"][&index],
            replacement,
            "node {node}"
        );
        assert_eq!(cluster.wal(node), cluster.wal(next));
    }
    cluster.expect_applied_rows(ALL, HITS, &[0]).await;
}

#[tokio::test]
async fn shipping_forwarded_budget_survives_or_expires_under_500ms_transit() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(3, 4_000).await;
    let leader = cluster.seed().await;
    let seed_records = cluster.raft_state(leader)["applied_normal_count"]
        .as_u64()
        .unwrap();
    let follower = (leader + 1) % 3;
    let transit = Duration::from_millis(500);
    let delay = LinkMode::UplinkDelay(transit);

    // The relay delays TLS bytes from the origin, including the separate
    // Hello and Unit flights. Counters confirm this takes the TLS forward path.
    cluster.wait_for_tls_fleet(&[leader, follower]).await;
    cluster.forward[leader].set(delay);
    let mut pg = cluster.pg(follower).await;
    let started = Instant::now();
    pg.query(FIRST_HIT).await.expect_tag("UPDATE 1");
    assert!(started.elapsed() >= 2 * transit);
    cluster.expect_applied_rows(ALL, HITS, &[1]).await;
    cluster.assert_record_count(ALL, seed_records + 1);
    wait_for("forwarded commit counter", || async {
        (cluster.status(follower).await["forwarding"]["origin"]["committed"].as_u64() == Some(1))
            .then_some(())
    })
    .await;
    drop(pg);

    // D=400 ms gives S=300 ms, shorter than the first transit delay. A
    // localhost control after the refusal proves the origin can still forward.
    cluster.restart(follower, 400).await;
    assert_eq!(cluster.leader(ALL).await, leader);
    cluster.wait_for_tls_fleet(&[leader, follower]).await;
    let before = cluster.raft_state(leader)["logs"].clone();
    let wal = cluster.wal(leader);
    let mut pg = cluster.pg(follower).await;
    pg.query(SECOND_HIT).await.expect_state("57P03");
    wait_for("one forward attempt without a unit send (R=0)", || async {
        let status = cluster.status(follower).await;
        let origin = &status["forwarding"]["origin"];
        (origin["notSent"].as_u64() == Some(1) && origin["attempted"].as_u64() == Some(1))
            .then_some(())
    })
    .await;
    assert_eq!(cluster.raft_state(leader)["logs"], before);
    assert_eq!(cluster.wal(leader), wal);
    cluster.expect_applied_rows(ALL, HITS, &[1]).await;

    cluster.forward[leader].set(LinkMode::Open);
    pg.query(SECOND_HIT).await.expect_tag("UPDATE 1");
    cluster.expect_applied_rows(ALL, HITS, &[2]).await;
    cluster.assert_record_count(ALL, seed_records + 2);

    drop(pg);
    drop(cluster);

    // With genesis Raft links cut there is no committed leader vote from
    // which to take a hint. R=0 should return before the 900 ms S cutoff.
    let cluster = Cluster::start_with_raft(3, 1_200, LinkMode::Cut).await;
    wait_for("genesis node without a leader hint", || async {
        let status = cluster.status(0).await;
        (status["raft"].is_object() && status["raft"]["leaderId"].is_null()).then_some(())
    })
    .await;
    let wal = cluster.wal(0);
    let log = cluster.raft_state(0)["logs"].clone();
    let mut pg = cluster.pg(0).await;
    let started = Instant::now();
    pg.query("CREATE TABLE unsubmitted (id INT PRIMARY KEY)")
        .await
        .expect_state("57P03");
    assert!(started.elapsed() < Duration::from_millis(900));
    assert_eq!(
        cluster.status(0).await["forwarding"]["origin"]["attempted"],
        0
    );
    assert_eq!(cluster.raft_state(0)["logs"], log);
    assert_eq!(cluster.wal(0), wal);
}

#[tokio::test]
async fn shipping_large_sql_scan_expires_without_appending_and_releases_the_worker() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(1, 4_000).await;
    cluster.seed().await;
    let scan = "INSERT INTO h2_items SELECT n, 9 FROM generate_series(1, 1000000) AS g(n) \
                WHERE n > 0 AND n < 1000000 AND n >= 900000 LIMIT 1";
    let mut pg = cluster.pg(0).await;
    pg.query(scan).await.expect_tag("INSERT 0 1");
    pg.query("DELETE FROM h2_items WHERE id = 900000")
        .await
        .expect_tag("DELETE 1");
    drop(pg);

    cluster.restart(0, 25).await;
    cluster.leader(&[0]).await;
    wait_for("new leader blank applied", || async {
        let state = cluster.raft_state(0);
        let last = state["logs"]
            .as_object()?
            .keys()
            .filter_map(|key| key.parse::<u64>().ok())
            .max()?;
        (state["last_applied"]["index"].as_u64() == Some(last)).then_some(())
    })
    .await;
    let before = cluster.raft_state(0);
    let wal = cluster.wal(0);
    let mut pg = cluster.pg(0).await;
    let refused = pg.query(scan).await;
    refused.expect_state("57P03");
    let message = refused.message.as_deref().unwrap_or_default();
    assert!(
        message.contains("SQL preparation deadline expired")
            || message.contains("SQL execution expired or was cancelled"),
        "{refused:?}"
    );
    assert_eq!(cluster.raft_state(0)["logs"], before["logs"]);
    assert_eq!(cluster.wal(0), wal);
    cluster
        .expect_rows(0, "SELECT id FROM h2_items ORDER BY id", &["1"])
        .await;

    let resumed = wait_for("a write after scan cancellation", || async {
        let reply = cluster.pg(0).await.query(FIRST_HIT).await;
        match reply.error.as_deref() {
            Some("57P03") => None,
            _ => Some(reply),
        }
    })
    .await;
    resumed.expect_tag("UPDATE 1");
    cluster.expect_rows(0, HITS, &["1"]).await;
    cluster.assert_record_count(&[0], before["applied_normal_count"].as_u64().unwrap() + 1);
}
