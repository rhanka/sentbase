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
use opendb_storage::{
    commit_stream::{CommitRecord, Value as SqlValue},
    wal::Wal,
};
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
// The shipping node publishes cached health snapshots once a second.
const HEALTH_SAMPLE_INTERVAL: Duration = Duration::from_millis(1_100);
// Leadership can flap while a shipping scenario is under load. Keep polling
// for an exact voter agreement instead of spending the general startup bound
// on the first few disagreeing samples; the sample ceiling also bounds the
// wait if a clock or health endpoint behaves badly.
const LEADER_STABILITY_TIMEOUT: Duration = Duration::from_secs(120);
const LEADER_STABILITY_MAX_SAMPLES: usize = 180;
const LEADER_STABILITY_AGREEMENTS: usize = 2;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
// Exact product message of the retryable root-range bootstrap refusal
// (`ROOT_BOOTSTRAP_PENDING` in database.rs), matched in full so the write
// retry below never masks another sqlstate or message.
const ROOT_BOOTSTRAP_PENDING: &str = "root range bootstrap is pending. Retry the write.";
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
    /// Extra CLI arguments appended after the standard set (H5 snapshot
    /// arming). Empty for every pre-H5 scenario.
    extra_args: Vec<String>,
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
            .args(&self.extra_args)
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
        extra_args: Vec::new(),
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
    hint: Option<String>,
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

    // The exact retryable refusal while the root range bootstrap commit is
    // still pending: SQLSTATE 57P03 with the full product message. Nothing
    // else is retried; any other error reply keeps failing immediately.
    fn is_bootstrap_pending(&self) -> bool {
        self.error.as_deref() == Some("57P03")
            && self.message.as_deref() == Some(ROOT_BOOTSTRAP_PENDING)
    }

    // The exact transient not-leader refusal: SQLSTATE 57P03 with the
    // pgwire rendering of OpenDbError::NotLeader, message "the database
    // system is starting up" (pgwire.rs decode_error, lines 3571-3589; the
    // leader hint rides in the optional hint field, design §3.10).
    // NotLeader is a definite pre-execution refusal — the ingress
    // re-checks leadership before dispatch and check_proposal_leader
    // (root_range.rs:952-957) refuses before any append — so a bounded
    // retry on this exact reply is side-effect-free. Anything else keeps
    // failing immediately.
    fn is_transient_not_leader(&self) -> bool {
        self.error.as_deref() == Some("57P03")
            && self.message.as_deref() == Some("the database system is starting up")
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
                                b'H' => reply.hint = Some(value()),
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

    /// Write expecting a success tag. A fresh cluster can elect its leader
    /// before the root range bootstrap commit lands (the product retries that
    /// commit in the background every second); until then it refuses writes
    /// with the exact retryable 57P03 bootstrap-pending reply. Poll the write
    /// outcome itself, never a fixed wait, until it succeeds or the bound
    /// expires; the bound failure reports the last reply. Any other reply
    /// keeps the immediate `expect_tag` failure unchanged.
    async fn write(&mut self, sql: &str, tag: &str) {
        let mut last = None;
        let outcome = timeout(STARTUP_TIMEOUT, async {
            loop {
                let reply = self.query(sql).await;
                if !reply.is_bootstrap_pending() {
                    return reply;
                }
                last = Some(reply);
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        let reply = outcome.unwrap_or_else(|_| {
            panic!(
                "write {sql:?} still bootstrap-pending after {STARTUP_TIMEOUT:?}; last reply: {last:?}"
            )
        });
        reply.expect_tag(tag);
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
        Self::start_inner(size, deadline_ms, mode, &[]).await
    }

    /// Start a cluster whose nodes carry extra CLI arguments (H5 snapshot
    /// arming). The arguments persist across `restart` because they live on
    /// the launch descriptors.
    async fn start_with_args(size: usize, deadline_ms: u64, extra_args: &[&str]) -> Self {
        Self::start_inner(size, deadline_ms, LinkMode::Open, extra_args).await
    }

    async fn start_inner(
        size: usize,
        deadline_ms: u64,
        mode: LinkMode,
        extra_args: &[&str],
    ) -> Self {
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
                extra_args: extra_args.iter().map(|arg| arg.to_string()).collect(),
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

    async fn wait_for_stable_leader(&self, voters: &[usize]) -> usize {
        type LeaderSample = (
            usize,
            Option<u64>,
            Option<(u64, u64, bool)>,
            Option<(u64, u64, bool)>,
        );

        assert!(!voters.is_empty(), "leader stability needs voters");
        let started = Instant::now();
        let deadline = started + LEADER_STABILITY_TIMEOUT;
        let mut samples: Vec<(Duration, Duration, Vec<LeaderSample>)> = Vec::new();
        let mut previous = None;
        let mut consecutive = 0;
        let result = timeout(LEADER_STABILITY_TIMEOUT, async {
            for _ in 0..LEADER_STABILITY_MAX_SAMPLES {
                let sample_started = Instant::now();
                let mut latest = Vec::with_capacity(voters.len());
                for &node in voters {
                    // /status has no term. Bracket it with persisted votes.
                    let before = self.persisted_vote(node).await;
                    let leader = self.status(node).await["raft"]["leaderId"].as_u64();
                    let after = self.persisted_vote(node).await;
                    latest.push((node, leader, before, after));
                }
                let cost = sample_started.elapsed();
                let agreed = match latest[0] {
                    (_, Some(leader), Some(vote), _)
                        if voters.contains(&(leader as usize))
                            && vote.0 == leader
                            && vote.2
                            && latest.iter().all(|&(_, id, before, after)| {
                                id == Some(leader) && before == Some(vote) && after == Some(vote)
                            }) => Some(vote),
                    _ => None,
                };
                consecutive = match agreed {
                    Some(vote) if previous == Some(vote) => consecutive + 1,
                    Some(_) => 1,
                    None => 0,
                };
                previous = agreed;
                samples.push((sample_started.duration_since(started), cost, latest));
                eprintln!(
                    "leader_stability voters={voters:?} sample={} cost={cost:?} consecutive={consecutive} full_state_reads_so_far=0",
                    samples.len(),
                );

                if Instant::now() >= deadline {
                    break;
                }
                if consecutive == LEADER_STABILITY_AGREEMENTS {
                    return agreed.map(|(leader, _, _)| leader as usize);
                }
                if samples.len() < LEADER_STABILITY_MAX_SAMPLES {
                    sleep(HEALTH_SAMPLE_INTERVAL).await;
                }
            }
            None
        })
        .await
        .ok()
        .flatten();

        let outcome = if result.is_some() {
            "stable"
        } else {
            "exhausted"
        };
        eprintln!(
            "leader_stability voters={voters:?} result={outcome} samples={} full_state_reads=0",
            samples.len(),
        );
        if let Some(leader) = result {
            return leader;
        }
        panic!(
            "voters {voters:?} did not agree on a stable leader after {:?} and {} samples \
             (bound {:?}/{}, need {LEADER_STABILITY_AGREEMENTS} consecutive agreements); \
             samples (elapsed, cost, [(node, reported leader, vote before, vote after)]), \
             votes (leader, term, committed): \
             {samples:?}",
            started.elapsed(),
            samples.len(),
            LEADER_STABILITY_TIMEOUT,
            LEADER_STABILITY_MAX_SAMPLES,
        )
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

    async fn restart_all(&mut self) {
        for child in &mut self.nodes {
            child.shutdown();
        }
        for (child, launch) in self.nodes.iter_mut().zip(&self.launch) {
            *child = launch.spawn(&self.peer_map, &self.forward_map);
        }
        for node in 0..self.nodes.len() {
            self.ready(node).await;
        }
    }

    async fn pg(&self, node: usize) -> Pg {
        Pg::connect(self.launch[node].pgwire).await
    }

    fn store_path(&self, node: usize, file: &str) -> PathBuf {
        self.launch[node].root.join("data/root-range").join(file)
    }

    fn raft_state(&self, node: usize) -> Value {
        let path = self.store_path(node, "raft-state.json");
        serde_json::from_reader(fs::File::open(&path).expect("read raft-state.json"))
            .expect("decode persisted Raft state")
    }

    async fn raft_metadata(&self, node: usize) -> Value {
        // RetainedLog::write_state writes a compact metadata object followed
        // by the top-level logs object. Stop at its opening, with bounded
        // read-ahead and no full-state fallback if the layout changes.
        const LOGS: &[u8] = b",\"logs\":{";
        const METADATA_LIMIT: usize = 64 * 1024;
        let path = self.store_path(node, "raft-state.json");
        let mut file = tokio::fs::File::open(&path)
            .await
            .expect("open raft-state.json metadata");
        let mut prefix = Vec::new();
        let mut chunk = [0; 1024];
        while prefix.len() < METADATA_LIMIT {
            let search_from = prefix.len().saturating_sub(LOGS.len() - 1);
            let limit = chunk.len().min(METADATA_LIMIT - prefix.len());
            let count = file
                .read(&mut chunk[..limit])
                .await
                .expect("read raft-state.json metadata");
            if count == 0 {
                break;
            }
            prefix.extend_from_slice(&chunk[..count]);
            if let Some(offset) = prefix[search_from..]
                .windows(LOGS.len())
                .position(|w| w == LOGS)
            {
                prefix.truncate(search_from + offset);
                prefix.push(b'}');
                return serde_json::from_slice(&prefix).expect("decode persisted Raft metadata");
            }
        }
        panic!(
            "raft state for node {node} has no logs boundary in the first {METADATA_LIMIT} bytes"
        );
    }

    async fn persisted_vote(&self, node: usize) -> Option<(u64, u64, bool)> {
        let metadata = self.raft_metadata(node).await;
        let vote = &metadata["vote"];
        Some((
            vote["leader_id"]["node_id"].as_u64()?,
            vote["leader_id"]["term"].as_u64()?,
            vote["committed"].as_bool()?,
        ))
    }

    fn wal(&self, node: usize) -> Vec<u8> {
        let path = self.store_path(node, "commit.wal");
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
        self.seed_at(leader, &voters).await
    }

    /// Seed after selecting the leader through the same bounded stability
    /// poller used by the scenario's later leader re-samples.
    async fn seed_with_stable_leader(&self) -> usize {
        let voters = (0..self.nodes.len()).collect::<Vec<_>>();
        let leader = self.wait_for_stable_leader(&voters).await;
        self.seed_at(leader, &voters).await
    }

    async fn seed_at(&self, leader: usize, voters: &[usize]) -> usize {
        let mut pg = self.pg(leader).await;
        pg.write(
            "CREATE TABLE h2_items (id INT PRIMARY KEY, hits INT)",
            "CREATE TABLE",
        )
        .await;
        pg.write("INSERT INTO h2_items VALUES (1, 0)", "INSERT 0 1")
            .await;
        self.expect_rows(leader, HITS, &["0"]).await;
        self.expect_applied_rows(voters, HITS, &[0]).await;
        for &node in voters {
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
    let before = cluster.raft_state(old);
    let old_log = &before["logs"];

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
    assert_eq!(&cluster.raft_state(old)["logs"], old_log);
    pg.query("ROLLBACK").await.expect_tag("ROLLBACK");

    // Unlike a stale duplicate or dry-run, a real mutation may reach the
    // old node's log before it learns that it can no longer commit.
    let reply = pg.query("INSERT INTO h2_items VALUES (4, 9)").await;
    match reply.error.as_deref() {
        Some("57P03") => assert_eq!(&cluster.raft_state(old)["logs"], old_log),
        Some("08007") => {
            assert!(reply.closed, "{reply:?}");
            cluster.append_after(old, &before).await;
        }
        _ => panic!("isolated old leader acknowledged a write: {reply:?}"),
    }
    assert!(reply.tag.is_none(), "{reply:?}");
    assert_eq!(cluster.wal(old), old_wal);

    cluster.set_raft(LinkMode::Open);
    cluster
        .expect_applied_rows(ALL, "SELECT id FROM h2_items ORDER BY id", &[3])
        .await;
    for &node in ALL {
        assert_eq!(cluster.wal(node), cluster.wal(next));
    }
    // Wait for leadership to settle after healing before stopping the original
    // successor. Keep both remaining voters connected so either can lead.
    cluster.wait_for_stable_leader(ALL).await;
    cluster.raft[next].set(LinkMode::Cut);
    cluster.signal(next, "-STOP");
    let remaining = ALL
        .iter()
        .copied()
        .filter(|&node| node != next)
        .collect::<Vec<_>>();
    let leader = cluster.wait_for_stable_leader(&remaining).await;
    let before_regain = cluster.raft_state(leader);
    let mut recovered = cluster.pg(leader).await;
    recovered.query(duplicate).await.expect_tag("INSERT 0 1");
    cluster.append_after(leader, &before_regain).await;
    cluster.signal(next, "-CONT");
    cluster.set_raft(LinkMode::Open);
    cluster
        .expect_applied_rows(ALL, "SELECT id FROM h2_items ORDER BY id", &[1, 3])
        .await;
    for &node in ALL {
        assert_eq!(cluster.wal(node), cluster.wal(leader));
    }
}

#[tokio::test]
async fn shipping_forward_to_an_old_leader_cannot_acknowledge_a_discarded_write() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    // Three voters can elect a successor while both the old leader and
    // one forwarding origin retain their old view of the term.
    let voters = [0, 1, 2, 3, 4];
    let cluster = Cluster::start(voters.len(), 1_200).await;
    let old = cluster.seed().await;
    let origin = (old + 1) % voters.len();
    assert_eq!(cluster.leader(&voters).await, old);
    cluster.wait_for_tls_fleet(&voters).await;
    let mut client = cluster.pg(origin).await;
    let remaining: Vec<_> = voters
        .into_iter()
        .filter(|&node| node != old && node != origin)
        .collect();
    let old_wal = cluster.wal(old);
    let before = cluster.raft_state(old);
    for node in [old, origin] {
        cluster.raft[node].set(LinkMode::Cut);
        cluster.signal(node, "-STOP");
    }
    let next = cluster.leader(&remaining).await;
    cluster
        .pg(next)
        .await
        .query("INSERT INTO h2_items VALUES (3, 8)")
        .await
        .expect_tag("INSERT 0 1");
    let rows = "SELECT id FROM h2_items ORDER BY id";
    cluster.expect_applied_rows(&remaining, rows, &[1, 3]).await;

    cluster.set_raft(LinkMode::Cut);
    for node in [old, origin] {
        cluster.signal(node, "-CONT");
        cluster.expect_applied_rows(&[node], rows, &[1]).await;
        assert_eq!(cluster.status(node).await["raft"]["leaderId"], old as u64);
    }
    let origin_before = cluster.status(origin).await;
    let reply = client.query("INSERT INTO h2_items VALUES (4, 9)").await;
    let reply_context = format!("old_leader SQL reply (error is SQLSTATE): {reply:?}");
    eprintln!("{reply_context}");

    // Preserve the write reply even when a helper panics during the checks below.
    tokio::spawn(async move {
        let outcome = match reply.error.as_deref() {
            Some("57P03") => "rejected",
            Some("08007") if reply.closed => "outcomeUnknown",
            _ => panic!("STOP: expected a definite refusal or a fatal unknown outcome"),
        };
        assert!(
            reply.tag.is_none(),
            "STOP: isolated write returned a success tag"
        );

        let zero = json!({"attempted": 0, "committed": 0, "rejected": 0,
                          "notSent": 0, "outcomeUnknown": 0});
        let mut expected = zero.clone();
        expected["attempted"] = json!(1);
        expected[outcome] = json!(1);
        let not_leader = outcome == "rejected"
            && reply.message.as_deref() == Some("the database system is starting up");
        let fleet_blocks_forward = |status: &Value| {
            status["peerTls"]["enforced"] == false
                || matches!(
                    status["peerTls"]["fleetState"].as_str(),
                    Some("unconfirmed" | "suspended")
                )
        };
        let dispatch_sample = |status: &Value| {
            json!({"raft": status["raft"], "enforced": status["peerTls"]["enforced"],
                   "fleetState": status["peerTls"]["fleetState"],
                   "forwardingEnabled": status["forwarding"]["enabled"],
                   "originCounters": status["forwarding"]["origin"]})
        };
        const DISPATCH_MAX_SAMPLES: usize = 28;
        const PRE_HANDOFF_AGREEMENTS: usize = 3;
        let mut samples = Vec::new();
        let mut previous_gate = None;
        let mut consecutive = 0;
        let dispatch = timeout(STARTUP_TIMEOUT, async {
            for _ in 0..DISPATCH_MAX_SAMPLES {
                let sample_started = Instant::now();
                let origin_status = cluster.status(origin).await;
                let old_status = cluster.status(old).await;
                samples.push(
                    json!({"originNode": origin, "origin": dispatch_sample(&origin_status),
                                    "oldNode": old, "old": dispatch_sample(&old_status)}),
                );
                eprintln!(
                    "old_leader_dispatch sample={} cost={:?} full_state_reads_so_far=0",
                    samples.len(),
                    sample_started.elapsed(),
                );
                let counters = &origin_status["forwarding"]["origin"];
                if *counters == expected {
                    return Some("TLS handoff with the recorded outcome");
                }

                // Three agreeing samples span two health refresh intervals.
                let no_hint = reply.hint.is_none()
                    && origin_status["raft"].get("leaderId") == Some(&Value::Null);
                let fleet_closed =
                    fleet_blocks_forward(&origin_before) && fleet_blocks_forward(&origin_status);
                let forwarding_enabled = origin_before["forwarding"]["enabled"] == true
                    && origin_status["forwarding"]["enabled"] == true;
                let gate = if not_leader
                    && *counters == zero
                    && forwarding_enabled
                    && (no_hint || fleet_closed)
                {
                    Some(if no_hint {
                        "refused before TLS handoff, no leader hint"
                    } else {
                        "refused before TLS handoff, fleet gate closed"
                    })
                } else {
                    None
                };
                consecutive = match gate {
                    Some(reason) if previous_gate == Some(reason) => consecutive + 1,
                    Some(_) => 1,
                    None => 0,
                };
                previous_gate = gate;
                if consecutive == PRE_HANDOFF_AGREEMENTS {
                    return gate;
                }
                if samples.len() < DISPATCH_MAX_SAMPLES {
                    sleep(HEALTH_SAMPLE_INTERVAL).await;
                }
            }
            None
        })
        .await;
        eprintln!(
            "old_leader_dispatch samples={} full_state_reads=0",
            samples.len(),
        );
        let dispatch = dispatch.ok().flatten().unwrap_or_else(|| {
            panic!(
                "STOP: expected exact origin counters {expected} or a corroborated pre-handoff \
                 refusal ({PRE_HANDOFF_AGREEMENTS} consecutive agreements, bound \
                 {STARTUP_TIMEOUT:?}/{DISPATCH_MAX_SAMPLES}); SQL reply={reply:?}; \
                 origin before SQL={}; samples={samples:?}",
                dispatch_sample(&origin_before)
            )
        });
        eprintln!(
            "old_leader {dispatch}; origin before SQL={}; last sample={}",
            dispatch_sample(&origin_before),
            samples.last().expect("dispatch has a sample")
        );

        if outcome == "rejected" {
            assert_eq!(cluster.raft_state(old)["logs"], before["logs"]);
        } else {
            cluster.append_after(old, &before).await;
        }
        assert_eq!(cluster.wal(old), old_wal);
        assert_eq!(cluster.status(old).await["raft"]["leaderId"], old as u64);

        cluster.set_raft(LinkMode::Open);
        cluster.expect_applied_rows(&voters, rows, &[1, 3]).await;
        for node in voters {
            assert_eq!(cluster.wal(node), cluster.wal(next));
        }
    })
    .await
    .unwrap_or_else(|error| panic!("{reply_context}; {error}"));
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

fn write_state(path: &Path, state: &Value) {
    fs::write(path, serde_json::to_vec(state).unwrap()).expect("write offline Raft fixture");
}

fn rewind_applied(state: &mut Value, published: &Value) {
    for field in [
        "last_applied",
        "applied_normal_count",
        "applied_wal_len",
        "rejections",
    ] {
        state[field] = published[field].clone();
    }
}

#[tokio::test]
async fn shipping_restart_discards_each_unpublished_suffix_and_reapplies_once() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(1, 4_000).await;
    cluster.seed().await;
    let before = cluster.raft_state(0);
    let base = cluster.wal(0);
    cluster
        .pg(0)
        .await
        .query(FIRST_HIT)
        .await
        .expect_tag("UPDATE 1");
    cluster.expect_applied_rows(&[0], HITS, &[1]).await;
    let after = cluster.raft_state(0);
    let committed = cluster.wal(0);
    cluster.nodes[0].shutdown();

    // Preserve the acknowledged entry and commit pointer, but restore
    // the pre-apply metadata and substitute each physical suffix shape.
    let mut ahead = after.clone();
    assert_eq!(ahead["committed"], ahead["last_applied"]);
    rewind_applied(&mut ahead, &before);
    let frame = committed.strip_prefix(base.as_slice()).unwrap();
    assert!(frame.len() > 1);
    let mut corrupt = frame.to_vec();
    corrupt[12] ^= 1; // CRC in the fixed WAL frame header.
    let meta_path = cluster.store_path(0, "raft-state.json");
    let wal_path = cluster.store_path(0, "commit.wal");
    for suffix in [&frame[..frame.len() - 1], corrupt.as_slice(), frame] {
        write_state(&meta_path, &ahead);
        fs::write(&wal_path, [&base[..], suffix].concat()).unwrap();
        cluster.restart(0, 4_000).await;
        cluster.leader(&[0]).await;
        cluster.expect_rows(0, HITS, &["1"]).await;
        assert_eq!(cluster.wal(0), committed);
        cluster.assert_record_count(&[0], after["applied_normal_count"].as_u64().unwrap());
        cluster.nodes[0].shutdown();
    }
}

#[tokio::test]
async fn shipping_restart_rejects_corrupt_published_prefix_without_rewriting_files() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(1, 4_000).await;
    cluster.seed().await;
    cluster.nodes[0].shutdown();
    let meta_path = cluster.store_path(0, "raft-state.json");
    let wal_path = cluster.store_path(0, "commit.wal");
    let original_meta = fs::read(&meta_path).unwrap();
    let original_wal = fs::read(&wal_path).unwrap();
    let baseline: Value = serde_json::from_slice(&original_meta).unwrap();
    assert_eq!(baseline["version"], 2);
    assert_eq!(baseline["applied_wal_len"], original_wal.len());
    let mut corrupt = original_wal.clone();
    corrupt[12] ^= 1;

    for (file, diagnostic) in [
        ("checksum", "checksum"),
        ("applied_wal_len", "missing applied_wal_len"),
        ("rejections", "missing rejections"),
        ("metadata", "is missing"),
    ] {
        fs::write(&meta_path, &original_meta).unwrap();
        fs::write(&wal_path, &original_wal).unwrap();
        match file {
            "checksum" => fs::write(&wal_path, &corrupt).unwrap(),
            "metadata" => fs::remove_file(&meta_path).unwrap(),
            field => {
                let mut state = baseline.clone();
                assert!(state.as_object_mut().unwrap().remove(field).is_some());
                write_state(&meta_path, &state);
            }
        }
        let expected_meta = if file == "metadata" {
            None
        } else {
            Some(fs::read(&meta_path).unwrap())
        };
        let expected_wal = fs::read(&wal_path).unwrap();
        let mut child = cluster.launch[0].spawn(&cluster.peer_map, &cluster.forward_map);
        assert!(!child.wait_exit(STARTUP_TIMEOUT).success());
        let stderr = child.stderr();
        assert!(stderr.contains(diagnostic), "{file}: {stderr}");
        assert!(!child.stdout().contains("pgwire listener ready"), "{file}");
        assert_eq!(fs::read(&wal_path).unwrap(), expected_wal, "{file}");
        if let Some(bytes) = expected_meta {
            assert_eq!(fs::read(&meta_path).unwrap(), bytes, "{file}");
        } else {
            assert!(!meta_path.exists());
        }
    }

    fs::write(&meta_path, original_meta).unwrap();
    fs::write(&wal_path, &original_wal).unwrap();
    cluster.restart(0, 4_000).await;
    cluster.leader(&[0]).await;
    cluster.expect_rows(0, HITS, &["0"]).await;
    assert_eq!(cluster.wal(0), original_wal);
}

#[tokio::test]
async fn shipping_replays_a_bad_base_between_valid_groups_and_recovers_its_rejection() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(3, 4_000).await;
    cluster.seed().await;
    let base: Vec<_> = ALL.iter().map(|&node| cluster.raft_state(node)).collect();
    // Electing a leader adds a blank log entry without allocating a WAL
    // record or changing the base of the next successful SQL group.
    cluster.restart_all().await;
    let leader = cluster.leader(ALL).await;
    cluster
        .pg(leader)
        .await
        .query(FIRST_HIT)
        .await
        .expect_tag("UPDATE 1");
    cluster.expect_applied_rows(ALL, HITS, &[1]).await;
    let expected_wal = cluster.wal(leader);
    let mut states: Vec<_> = ALL.iter().map(|&node| cluster.raft_state(node)).collect();
    let before_index = base[leader]["last_applied"]["index"].as_u64().unwrap();
    let after_index = states[leader]["last_applied"]["index"].as_u64().unwrap();
    let bad_index = (before_index + 1..after_index)
        .map(|index| index.to_string())
        .find(|index| states[leader]["logs"][index]["payload"] == "Blank")
        .expect("a retained blank between valid groups");
    let mut bad = states[leader]["logs"][after_index.to_string()]["payload"].clone();
    assert!(bad["Normal"]["base_records"].is_u64());
    bad["Normal"]["base_records"] = json!(u64::MAX);
    let count = states[leader]["applied_normal_count"].as_u64().unwrap();

    for &node in ALL {
        cluster.nodes[node].shutdown();
    }
    for &node in ALL {
        let state = &mut states[node];
        assert_eq!(
            state["committed"],
            state["logs"][after_index.to_string()]["log_id"]
        );
        assert_eq!(state["logs"][&bad_index]["payload"], "Blank");
        state["logs"][&bad_index]["payload"] = bad.clone();
        rewind_applied(state, &base[node]);
        write_state(&cluster.store_path(node, "raft-state.json"), state);
    }

    let mut recovered = None;
    for _ in 0..2 {
        cluster.restart_all().await;
        cluster.expect_applied_rows(ALL, HITS, &[1]).await;
        cluster.assert_record_count(ALL, count);
        for &node in ALL {
            assert_eq!(cluster.wal(node), expected_wal);
            let state = cluster.raft_state(node);
            assert_eq!(state["logs"][&bad_index]["payload"], bad);
            let rejections = state["rejections"].as_object().unwrap();
            assert_eq!(rejections.len(), 1);
            let reason = rejections.values().next().unwrap().as_str().unwrap();
            let base_count = base[node]["applied_normal_count"].as_u64().unwrap();
            assert_eq!(
                reason,
                format!(
                    "base_records mismatch: command base {} but applied prefix is {base_count} records",
                    u64::MAX
                )
            );
            let expected = recovered.get_or_insert_with(|| rejections.clone());
            assert_eq!(&*expected, rejections);
        }
    }
}

#[tokio::test]
async fn shipping_migrates_legacy_frames_and_metadata_without_a_wal_boundary() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(1, 4_000).await;
    cluster.seed().await;
    cluster.nodes[0].shutdown();
    let mut state = cluster.raft_state(0);
    let path = cluster.store_path(0, "commit.wal");
    let records = Wal::new(&path)
        .read_strict_prefix(state["applied_wal_len"].as_u64().unwrap())
        .await
        .unwrap();
    let legacy_path = cluster._dir.path().join("legacy.wal");
    let len = Wal::new(&legacy_path)
        .append_legacy_many_with_len(&records)
        .await
        .unwrap();
    let legacy = fs::read(legacy_path).unwrap();
    assert_ne!(cluster.wal(0), legacy);
    fs::write(&path, &legacy).unwrap();
    state["version"] = json!(1);
    let metadata = state.as_object_mut().unwrap();
    metadata.remove("applied_wal_len").unwrap();
    metadata.remove("rejections").unwrap();
    for entry in state["logs"].as_object_mut().unwrap().values_mut() {
        if let Some(normal) = entry["payload"].get_mut("Normal") {
            let command = normal.as_object_mut().unwrap();
            command.remove("base_records");
            let records = command.remove("records").unwrap();
            let [record] = records.as_array().unwrap().as_slice() else {
                panic!("expected a single legacy record");
            };
            command.insert("record".into(), record.clone());
        }
    }
    write_state(&cluster.store_path(0, "raft-state.json"), &state);

    cluster.restart(0, 4_000).await;
    cluster.leader(&[0]).await;
    cluster.expect_rows(0, HITS, &["0"]).await;
    let migrated = cluster.raft_state(0);
    assert_eq!(migrated["version"], 2);
    assert_eq!(migrated["applied_wal_len"], len);
    assert_eq!(migrated["rejections"], json!({}));
    assert_eq!(cluster.wal(0), legacy);
    cluster
        .pg(0)
        .await
        .query(FIRST_HIT)
        .await
        .expect_tag("UPDATE 1");
    cluster.expect_rows(0, HITS, &["1"]).await;
    assert!(cluster.wal(0).starts_with(&legacy));
}

#[tokio::test]
async fn shipping_concurrent_local_and_forwarded_increments_stamp_gapless_ids() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let cluster = Cluster::start(3, 4_000).await;
    let leader = cluster.seed().await;
    let follower = (leader + 1) % 3;
    cluster.wait_for_tls_fleet(ALL).await;
    let mut local = cluster.pg(leader).await;
    let mut forwarded = cluster.pg(follower).await;
    local
        .query("INSERT INTO h2_items VALUES (2, 0)")
        .await
        .expect_tag("INSERT 0 1");
    let rows = "SELECT hits FROM h2_items ORDER BY id";
    cluster.expect_applied_rows(ALL, rows, &[0, 0]).await;
    let initial = cluster.raft_state(leader)["applied_normal_count"]
        .as_u64()
        .unwrap();

    // Separate counters let the two clients increment with literal
    // assignments, regardless of which proposal reaches Raft first.
    for value in 1..=3 {
        let left = format!("UPDATE h2_items SET hits = {value} WHERE id = 1");
        let right = format!("UPDATE h2_items SET hits = {value} WHERE id = 2");
        let (local_reply, forwarded_reply) =
            tokio::join!(local.query(&left), forwarded.query(&right));
        local_reply.expect_tag("UPDATE 1");
        forwarded_reply.expect_tag("UPDATE 1");
        cluster
            .expect_applied_rows(ALL, rows, &[value, value])
            .await;
        cluster.assert_record_count(ALL, initial + 2 * value as u64);
    }
    assert_eq!(
        cluster.status(follower).await["forwarding"]["origin"]["committed"],
        3
    );
    let wal = cluster.wal(leader);
    for &node in ALL {
        assert_eq!(cluster.wal(node), wal);
        let state = cluster.raft_state(node);
        let records = Wal::new(cluster.store_path(node, "commit.wal"))
            .read_strict_prefix(state["applied_wal_len"].as_u64().unwrap())
            .await
            .unwrap();
        assert_eq!(records.len() as u64, initial + 6);
        for pair in records.windows(2) {
            assert_eq!(pair[0].tx_id.0.checked_add(1), Some(pair[1].tx_id.0));
            assert_eq!(pair[0].ts.0.checked_add(1), Some(pair[1].ts.0));
        }
    }
}

#[tokio::test]
async fn shipping_rejects_oversized_forwarded_results_and_transaction_then_replicates() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let cluster = Cluster::start(3, 4_000).await;
    let leader = cluster.seed().await;
    let follower = (leader + 1) % 3;
    cluster.wait_for_tls_fleet(ALL).await;
    let mut local = cluster.pg(leader).await;
    local
        .query("CREATE TABLE h3_limits (id INT PRIMARY KEY, payload TEXT)")
        .await
        .expect_tag("CREATE TABLE");
    local
        .query("INSERT INTO h3_limits VALUES (1, 'seed'), (2, 'seed'), (3, 'seed'), (4, 'seed'), (5, 'seed')")
        .await
        .expect_tag("INSERT 0 5");
    let seed_rows = "SELECT id FROM h3_limits WHERE payload = 'seed' ORDER BY id";
    cluster
        .expect_applied_rows(ALL, seed_rows, &[1, 2, 3, 4, 5])
        .await;
    let before = cluster.raft_state(leader);
    let wal = cluster.wal(leader);
    let payload = "x".repeat(700_000);
    let mut client = cluster.pg(follower).await;
    let reply = client
        .query(&format!(
            "UPDATE h3_limits SET payload = '{payload}' WHERE id >= 1 RETURNING payload"
        ))
        .await;
    reply.expect_state("54000");
    assert!(reply.rows.is_empty(), "{reply:?}");
    assert!(
        reply
            .message
            .as_deref()
            .is_some_and(|m| m.contains("encoded value exceeds")),
        "{reply:?}"
    );
    wait_for("one forward attempt for oversized RETURNING", || async {
        (cluster.status(follower).await["forwarding"]["origin"]["attempted"].as_u64() == Some(1))
            .then_some(())
    })
    .await;

    client.query("BEGIN").await.expect_tag("BEGIN");
    for id in 1..=5 {
        let reply = client
            .query(&format!(
                "UPDATE h3_limits SET payload = '{payload}' WHERE id = {id}"
            ))
            .await;
        if id == 5 {
            reply.expect_state("54000");
            assert!(
                reply
                    .message
                    .as_deref()
                    .is_some_and(|m| m.contains("encoded value exceeds")),
                "{reply:?}"
            );
        } else {
            reply.expect_tag("UPDATE 1");
        }
    }
    client.query("COMMIT").await.expect_tag("ROLLBACK");
    assert_eq!(cluster.raft_state(leader)["logs"], before["logs"]);
    for &node in ALL {
        assert_eq!(cluster.wal(node), wal);
    }
    cluster
        .expect_applied_rows(ALL, seed_rows, &[1, 2, 3, 4, 5])
        .await;
    client.query(FIRST_HIT).await.expect_tag("UPDATE 1");
    cluster.expect_applied_rows(ALL, HITS, &[1]).await;
    cluster.assert_record_count(ALL, before["applied_normal_count"].as_u64().unwrap() + 1);
    for &node in ALL {
        assert_eq!(cluster.wal(node), cluster.wal(leader));
    }
}

#[tokio::test]
async fn shipping_large_sql_scan_expires_without_appending_and_releases_the_worker() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(1, 4_000).await;
    cluster.seed().await;
    // Keep the scan expensive while leaving time for a small Raft write to
    // append and apply under the same deadline on the same process.
    let scan = format!(
        "INSERT INTO h2_items SELECT n, 9 FROM generate_series(1, 1000000) AS g(n) \
         WHERE {}n >= 900000 LIMIT 1",
        "n > 0 AND n < 1000000 AND ".repeat(16)
    );
    let mut pg = cluster.pg(0).await;
    pg.query(&scan).await.expect_tag("INSERT 0 1");
    pg.query("DELETE FROM h2_items WHERE id = 900000")
        .await
        .expect_tag("DELETE 1");
    drop(pg);

    cluster.restart(0, 100).await;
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
    let refused = pg.query(&scan).await;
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

    // A zero-row DELETE uses the same proposal and SQL worker as a
    // mutation, then confirms ReadIndex without appending an entry.
    wait_for("a fenced DELETE 0 after scan cancellation", || async {
        let reply = cluster
            .pg(0)
            .await
            .query("DELETE FROM h2_items WHERE id = 0")
            .await;
        assert!(!reply.closed, "{reply:?}");
        match reply.error.as_deref() {
            Some("57P03") => None,
            _ => {
                reply.expect_tag("DELETE 0");
                Some(())
            }
        }
    })
    .await;
    assert_eq!(cluster.raft_state(0)["logs"], before["logs"]);
    assert_eq!(cluster.wal(0), wal);

    // Submit this key once. An unknown outcome fails the scenario.
    pg.query("INSERT INTO h2_items VALUES (2, 1)")
        .await
        .expect_tag("INSERT 0 1");
    cluster
        .expect_rows(0, "SELECT id FROM h2_items ORDER BY id", &["1", "2"])
        .await;
    cluster
        .expect_applied_rows(&[0], "SELECT hits FROM h2_items WHERE id = 2", &[1])
        .await;
    cluster.assert_record_count(&[0], before["applied_normal_count"].as_u64().unwrap() + 1);
}

// ---------------------------------------------------------------------------
// H4 rows (brief 11k2-h4). Every scenario below runs against the release
// binary selected by make test-shipping-forward-matrix via
// OPENDB_SHIPPING_BIN and takes the scenario lock, so the matrix stays
// serial. Expected outcomes derive from the product source at this head;
// no local build or test stands in for the CI run.
// ---------------------------------------------------------------------------

/// H4 transactions row, commit half: a multi-statement transaction opened
/// on a follower is dispatched statement by statement as dry runs that
/// replay the whole prefix on the leader, then committed across a leader
/// change. The successor replays the prefix, matches every earlier result
/// and commits the group exactly once; an intervening write on a disjoint
/// key does not fence it.
#[tokio::test]
async fn shipping_commits_a_forwarded_transaction_across_a_leader_change() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    // Five voters keep the origin outside the election that replaces the
    // leader mid-transaction (the H3 old-leader topology), so the COMMIT
    // is forwarded to the successor instead of executing on the origin.
    let voters: Vec<usize> = (0..5).collect();
    let cluster = Cluster::start(voters.len(), 4_000).await;
    let old = cluster.seed().await;
    let origin = (old + 1) % voters.len();
    let others: Vec<usize> = voters
        .iter()
        .copied()
        .filter(|&node| node != old && node != origin)
        .collect();
    cluster.wait_for_tls_fleet(&voters).await;
    let base_count = cluster.raft_state(old)["applied_normal_count"]
        .as_u64()
        .unwrap();
    let mut client = cluster.pg(origin).await;

    // BEGIN buffers locally; each following statement is dispatched as a
    // dry run carrying the whole prefix plus the earlier results as
    // evidence, so the read observes the transaction's own tentative write.
    client.query("BEGIN").await.expect_tag("BEGIN");
    client
        .query("INSERT INTO h2_items VALUES (2, 5)")
        .await
        .expect_tag("INSERT 0 1");
    let read = client.query("SELECT hits FROM h2_items WHERE id = 2").await;
    assert_eq!(read.error, None, "{read:?}");
    assert_eq!(read.rows, ["5"], "{read:?}");
    client
        .query("UPDATE h2_items SET hits = 6 WHERE id = 2")
        .await
        .expect_tag("UPDATE 1");
    let zero =
        json!({"attempted": 0, "committed": 0, "rejected": 0, "notSent": 0, "outcomeUnknown": 0});
    let mut expected = zero.clone();
    expected["attempted"] = json!(3);
    wait_for("three dry-run forward attempts", || async {
        let status = cluster.status(origin).await;
        (status["forwarding"]["origin"].clone() == expected).then_some(())
    })
    .await;

    // Replace the leader while the transaction is open. The origin is
    // stopped with the old leader so the remaining three voters elect the
    // successor without it.
    let old_wal = cluster.wal(old);
    let old_log = cluster.raft_state(old)["logs"].clone();
    cluster.raft[old].set(LinkMode::Cut);
    cluster.raft[origin].set(LinkMode::Cut);
    cluster.signal(old, "-STOP");
    cluster.signal(origin, "-STOP");
    let next = cluster.leader(&others).await;
    // An intervening write on a disjoint key commits on the successor; the
    // open transaction's evidence covers only its own statements' results.
    cluster
        .pg(next)
        .await
        .query("INSERT INTO h2_items VALUES (3, 8)")
        .await
        .expect_tag("INSERT 0 1");
    cluster
        .expect_applied_rows(&others, "SELECT id FROM h2_items ORDER BY id", &[1, 3])
        .await;
    assert_eq!(cluster.wal(old), old_wal, "isolated leader WAL moved");
    assert_eq!(
        cluster.raft_state(old)["logs"],
        old_log,
        "isolated leader log moved"
    );

    // Heal the origin: it catches up, adopts the successor and confirms the
    // TLS fleet again before the COMMIT is dispatched.
    cluster.signal(origin, "-CONT");
    cluster.raft[origin].set(LinkMode::Open);
    cluster
        .expect_applied_rows(&[origin], "SELECT id FROM h2_items ORDER BY id", &[1, 3])
        .await;
    let running: Vec<usize> = voters.iter().copied().filter(|&node| node != old).collect();
    let commit_target = cluster.wait_for_stable_leader(&running).await;
    cluster.wait_for_tls_fleet(&[origin]).await;

    // The COMMIT unit carries the full prefix and every earlier result. The
    // target replays it, matches the evidence and commits one group; the
    // origin waits for its own publication of that log ID before answering.
    client.query("COMMIT").await.expect_tag("COMMIT");
    let forwarded = commit_target != origin;
    let mut expected = zero.clone();
    expected["attempted"] = json!(if forwarded { 4 } else { 3 });
    expected["committed"] = json!(if forwarded { 1 } else { 0 });
    wait_for("commit outcome counters on the origin", || async {
        let status = cluster.status(origin).await;
        (status["forwarding"]["origin"].clone() == expected).then_some(())
    })
    .await;
    cluster
        .expect_applied_rows(&running, "SELECT id FROM h2_items ORDER BY id", &[1, 2, 3])
        .await;
    cluster
        .expect_applied_rows(&running, "SELECT hits FROM h2_items WHERE id = 2", &[6])
        .await;
    // `applied_normal_count` counts WAL records, not Raft entries: each
    // applied command adds `command.records.len()` (`raft.rs:7313`) and
    // blank entries add zero. The operations issued after the base sample
    // are one intervening INSERT (1 record) plus the transaction group,
    // whose single command carries the INSERT and the UPDATE (2 records;
    // the SELECT produces none): base + 1 + 2.
    cluster.assert_record_count(&running, base_count + 1 + 2);

    // Healing the old leader converges every replica on identical bytes.
    cluster.signal(old, "-CONT");
    cluster.raft[old].set(LinkMode::Open);
    cluster
        .expect_applied_rows(&voters, "SELECT id FROM h2_items ORDER BY id", &[1, 2, 3])
        .await;
    cluster.assert_record_count(&voters, base_count + 1 + 2);
    let wal = cluster.wal(next);
    for &node in &voters {
        assert_eq!(cluster.wal(node), wal, "node {node}");
    }
}

/// H4 transactions row, fence half: the same open transaction meets a
/// conflicting intervening write on the successor. The COMMIT replay of
/// the first statement now fails, which fences the whole commit with
/// 40001, appends nothing and leaves the session usable.
#[tokio::test]
async fn shipping_fences_a_transaction_commit_with_40001_after_a_conflicting_write() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let voters: Vec<usize> = (0..5).collect();
    let cluster = Cluster::start(voters.len(), 4_000).await;
    let old = cluster.seed().await;
    let origin = (old + 1) % voters.len();
    let others: Vec<usize> = voters
        .iter()
        .copied()
        .filter(|&node| node != old && node != origin)
        .collect();
    cluster.wait_for_tls_fleet(&voters).await;
    let mut client = cluster.pg(origin).await;

    // Open the transaction and record the first statement's result as
    // evidence on the current leader.
    client.query("BEGIN").await.expect_tag("BEGIN");
    client
        .query("INSERT INTO h2_items VALUES (4, 9)")
        .await
        .expect_tag("INSERT 0 1");

    // Replace the leader while the transaction is open, then commit a
    // conflicting write on the same key through the successor.
    cluster.raft[old].set(LinkMode::Cut);
    cluster.raft[origin].set(LinkMode::Cut);
    cluster.signal(old, "-STOP");
    cluster.signal(origin, "-STOP");
    let next = cluster.leader(&others).await;
    cluster
        .pg(next)
        .await
        .query("INSERT INTO h2_items VALUES (4, 77)")
        .await
        .expect_tag("INSERT 0 1");
    cluster
        .expect_applied_rows(&others, "SELECT hits FROM h2_items WHERE id = 4", &[77])
        .await;

    // Heal the origin and let it adopt the successor.
    cluster.signal(origin, "-CONT");
    cluster.raft[origin].set(LinkMode::Open);
    cluster
        .expect_applied_rows(&[origin], "SELECT id FROM h2_items ORDER BY id", &[1, 4])
        .await;
    let running: Vec<usize> = voters.iter().copied().filter(|&node| node != old).collect();
    let commit_target = cluster.wait_for_stable_leader(&running).await;
    cluster.wait_for_tls_fleet(&[origin]).await;
    let before_logs = cluster.raft_state(commit_target)["logs"].clone();
    let count_before = cluster.raft_state(commit_target)["applied_normal_count"]
        .as_u64()
        .unwrap();

    // The COMMIT replay of the first statement now hits the conflicting
    // row: a previously successful statement failed during replay, which
    // fences the commit with 40001 through Rule N.
    let reply = client.query("COMMIT").await;
    reply.expect_state("40001");
    assert!(
        reply
            .message
            .as_deref()
            .is_some_and(|message| message.contains("replay")),
        "{reply:?}"
    );
    let forwarded = commit_target != origin;
    let zero =
        json!({"attempted": 0, "committed": 0, "rejected": 0, "notSent": 0, "outcomeUnknown": 0});
    let mut expected = zero.clone();
    expected["attempted"] = json!(if forwarded { 2 } else { 1 });
    expected["rejected"] = json!(if forwarded { 1 } else { 0 });
    wait_for("fenced commit counters on the origin", || async {
        let status = cluster.status(origin).await;
        (status["forwarding"]["origin"].clone() == expected).then_some(())
    })
    .await;

    // Nothing was appended and the conflicting value won everywhere.
    assert_eq!(
        cluster.raft_state(commit_target)["logs"],
        before_logs,
        "fenced COMMIT appended an entry"
    );
    cluster.assert_record_count(&running, count_before);
    cluster
        .expect_applied_rows(&running, "SELECT hits FROM h2_items WHERE id = 4", &[77])
        .await;
    let wal = cluster.wal(commit_target);
    for &node in &running {
        assert_eq!(cluster.wal(node), wal, "node {node}");
    }

    // 40001 is definite and non-fatal: the session returned to idle and
    // the next write commits normally, locally or forwarded like the COMMIT.
    client
        .query("INSERT INTO h2_items VALUES (5, 1)")
        .await
        .expect_tag("INSERT 0 1");
    let mut expected = zero.clone();
    expected["attempted"] = json!(if forwarded { 3 } else { 1 });
    expected["committed"] = json!(if forwarded { 1 } else { 0 });
    expected["rejected"] = json!(if forwarded { 1 } else { 0 });
    wait_for("recovery write counters on the origin", || async {
        let status = cluster.status(origin).await;
        (status["forwarding"]["origin"].clone() == expected).then_some(())
    })
    .await;
    cluster
        .expect_applied_rows(&running, "SELECT id FROM h2_items ORDER BY id", &[1, 4, 5])
        .await;

    // Healing the old leader converges every replica on identical bytes.
    cluster.signal(old, "-CONT");
    cluster.raft[old].set(LinkMode::Open);
    cluster
        .expect_applied_rows(&voters, "SELECT id FROM h2_items ORDER BY id", &[1, 4, 5])
        .await;
    let wal = cluster.wal(commit_target);
    for &node in &voters {
        assert_eq!(cluster.wal(node), wal, "node {node}");
    }
}

/// H4 transactions row, statement shapes: INSERT…SELECT commits locally on
/// the leader and forwarded from a follower as one autocommit unit.
/// UPDATE…FROM is outside the parser's UPDATE grammar (literal SET
/// assignments plus WHERE only), so both cells refuse it at parse time
/// with 42601 before any proposal or forward attempt.
#[tokio::test]
async fn shipping_forwards_insert_select_and_refuses_unsupported_update_from() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let cluster = Cluster::start(3, 4_000).await;
    let leader = cluster.seed().await;
    let follower = (leader + 1) % 3;
    cluster.wait_for_tls_fleet(ALL).await;

    // INSERT…SELECT runs locally on the leader.
    let mut local = cluster.pg(leader).await;
    local
        .query("CREATE TABLE h4_select (id INT PRIMARY KEY, hits INT)")
        .await
        .expect_tag("CREATE TABLE");
    local
        .query("INSERT INTO h4_select SELECT n, 7 FROM generate_series(1, 3) AS g(n)")
        .await
        .expect_tag("INSERT 0 3");
    cluster
        .expect_applied_rows(ALL, "SELECT id FROM h4_select ORDER BY id", &[1, 2, 3])
        .await;
    cluster
        .expect_applied_rows(ALL, "SELECT hits FROM h4_select WHERE id = 2", &[7])
        .await;

    // The same shape forwarded from a follower commits as one unit.
    let mut forwarded = cluster.pg(follower).await;
    let attempted_before = wait_for("origin attempt counter sample", || async {
        cluster.status(follower).await["forwarding"]["origin"]["attempted"].as_u64()
    })
    .await;
    forwarded
        .query("INSERT INTO h4_select SELECT n, 8 FROM generate_series(4, 6) AS g(n)")
        .await
        .expect_tag("INSERT 0 3");
    cluster
        .expect_applied_rows(
            ALL,
            "SELECT id FROM h4_select ORDER BY id",
            &[1, 2, 3, 4, 5, 6],
        )
        .await;
    cluster
        .expect_applied_rows(ALL, "SELECT hits FROM h4_select WHERE id = 5", &[8])
        .await;
    wait_for("forwarded insert-select attempt counter", || async {
        (cluster.status(follower).await["forwarding"]["origin"]["attempted"].as_u64()
            == Some(attempted_before + 1))
        .then_some(())
    })
    .await;
    let wal = cluster.wal(leader);
    for &node in ALL {
        assert_eq!(cluster.wal(node), wal, "node {node}");
    }

    // UPDATE…FROM refuses at parse time on both cells: no proposal, no
    // forward attempt, no side effect.
    let update_from = "UPDATE h4_select SET hits = 9 FROM h4_select AS b WHERE h4_select.id = b.id";
    let before_logs = cluster.raft_state(leader)["logs"].clone();
    let before_wals: Vec<Vec<u8>> = ALL.iter().map(|&node| cluster.wal(node)).collect();
    local.query(update_from).await.expect_state("42601");
    forwarded.query(update_from).await.expect_state("42601");
    assert_eq!(
        cluster.raft_state(leader)["logs"],
        before_logs,
        "refused UPDATE…FROM appended an entry"
    );
    for (index, &node) in ALL.iter().enumerate() {
        assert_eq!(cluster.wal(node), before_wals[index], "node {node}");
    }
    cluster
        .expect_applied_rows(ALL, "SELECT hits FROM h4_select WHERE id = 2", &[7])
        .await;
    // The refusal happens before dispatch, so the origin records no forward
    // attempt: observe the counter across two health snapshot intervals.
    let attempted_after = wait_for("origin attempt counter after refusals", || async {
        cluster.status(follower).await["forwarding"]["origin"]["attempted"].as_u64()
    })
    .await;
    assert_eq!(attempted_after, attempted_before + 1);
    let deadline = Instant::now() + 2 * HEALTH_SAMPLE_INTERVAL;
    loop {
        let current = cluster.status(follower).await["forwarding"]["origin"]["attempted"].as_u64();
        assert_eq!(
            current,
            Some(attempted_after),
            "refused UPDATE…FROM recorded a forward attempt"
        );
        if Instant::now() >= deadline {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

/// One H4 gate cell: an isolated single-node launch of the shipping binary
/// with a custom argument set. Fields drop in declaration order, so the
/// child is killed and reaped before the directory is removed.
struct GateCell {
    node: ShippingNode,
    data_dir: PathBuf,
    pgwire: SocketAddr,
    forward: SocketAddr,
    _dir: tempfile::TempDir,
}

/// Spawn one gate cell. `tls` selects the peer TLS mode argument (None
/// leaves it unset; "strict" also passes fresh material), `peers` adds the
/// genesis peer maps naming the cell itself, `forward_switch` passes
/// --forward-writes=on, and `envs` adds environment entries. All ports are
/// reserved and released before the spawn so the cell is the only binder.
fn spawn_gate_cell(
    tls: Option<&str>,
    peers: bool,
    forward_switch: bool,
    envs: &[(&str, &str)],
) -> GateCell {
    let binary = shipping_binary_path();
    assert!(
        binary.is_file(),
        "shipping binary not found at {} (set OPENDB_SHIPPING_BIN to the \
         release artifact, e.g. via make test-shipping-forward-matrix)",
        binary.display()
    );
    let dir = tempfile::tempdir().expect("gate cell directory");
    write_valid_verifier_file(dir.path());
    let material = write_fresh_peer_tls_material(dir.path(), 0);
    let listeners = std::array::from_fn::<_, 4, _>(|_| reserve_loopback());
    let [peer, pgwire, health, forward] =
        listeners.each_ref().map(|port| port.local_addr().unwrap());
    drop(listeners);
    let root = dir.path().join("node-0");
    let data_dir = root.join("data");
    fs::create_dir_all(&root).expect("create gate cell root");
    let stdout_path = root.join("stdout.log");
    let stderr_path = root.join("stderr.log");
    let mut args: Vec<String> = vec![
        "--node-id=0".to_string(),
        format!("--data-dir={}", data_dir.display()),
        format!("--pgwire-addr={pgwire}"),
        format!("--health-addr={health}"),
        "--admin-addr=127.0.0.1:0".to_string(),
        format!("--internal-addr={peer}"),
        format!(
            "--pgwire-verifier-file={}",
            dir.path().join("verifiers.json").display()
        ),
        "--cluster-name=prod-cluster".to_string(),
        format!("--forward-addr={forward}"),
    ];
    if peers {
        args.push(format!("--initial-peers=0={peer}"));
        args.push(format!("--forward-peers=0={forward}"));
    }
    if let Some(mode) = tls {
        args.push(format!("--peer-tls-mode={mode}"));
        if mode == "strict" {
            args.push(format!("--peer-tls-cert={}", material.cert.display()));
            args.push(format!("--peer-tls-key={}", material.key.display()));
            args.push(format!("--peer-tls-ca={}", material.ca.display()));
        }
    }
    if forward_switch {
        args.push("--forward-writes=on".to_string());
    }
    let mut command = Command::new(&binary);
    command
        .env_clear()
        .env("RUST_LOG", "info")
        .env("TOKIO_WORKER_THREADS", "2")
        .env("OPENDB_WRITE_DEADLINE_MS", "10000")
        .env("OPENDB_NOT_LEADER_RETRY_MS", "0")
        .args(&args)
        .stdout(Stdio::from(
            fs::File::create(&stdout_path).expect("create stdout log"),
        ))
        .stderr(Stdio::from(
            fs::File::create(&stderr_path).expect("create stderr log"),
        ));
    for (key, value) in envs {
        command.env(key, value);
    }
    let child = command
        .spawn()
        .unwrap_or_else(|err| panic!("spawn shipping binary {}: {err}", binary.display()));
    GateCell {
        node: ShippingNode {
            child: Some(child),
            stdout_path,
            stderr_path,
        },
        data_dir,
        pgwire,
        forward,
        _dir: dir,
    }
}

/// Wait for a running gate cell to announce its pgwire listener, failing
/// fast on a startup error.
fn wait_gate_cell_ready(cell: &GateCell) {
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    loop {
        let stdout = cell.node.stdout();
        let stderr = cell.node.stderr();
        assert!(
            !stderr.starts_with("Error:") && !stderr.starts_with("error:"),
            "{stdout}\n{stderr}"
        );
        if stdout.contains("pgwire listener ready") {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "gate cell never became ready: {stdout}\n{stderr}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Assert a refused gate cell: non-zero exit with the expected diagnostic,
/// no listener announcement, no data directory and no bound socket.
fn expect_refused_gate_cell(cell: &mut GateCell, diagnostic: &str) {
    let status = cell.node.wait_exit(STARTUP_TIMEOUT);
    let stdout = cell.node.stdout();
    let stderr = cell.node.stderr();
    assert!(
        !status.success(),
        "gate cell must refuse startup: stdout={stdout} stderr={stderr}"
    );
    assert!(
        stderr.contains(diagnostic),
        "missing diagnostic {diagnostic:?}: stdout={stdout} stderr={stderr}"
    );
    assert!(
        !stdout.contains("pgwire listener ready"),
        "refused cell bound pgwire: {stdout}"
    );
    assert!(
        !stdout.contains("forward ingress listening")
            && !stderr.contains("forward ingress listening"),
        "refused cell announced a forward ingress: {stdout} {stderr}"
    );
    assert!(
        !cell.data_dir.exists(),
        "refused cell created its data directory"
    );
    assert!(
        std::net::TcpStream::connect_timeout(&cell.forward, Duration::from_millis(500)).is_err(),
        "refused cell bound the forward port"
    );
    assert!(
        std::net::TcpStream::connect_timeout(&cell.pgwire, Duration::from_millis(500)).is_err(),
        "refused cell bound the pgwire port"
    );
}

/// H4 gate/isolation row: the §2.3 startup gate suite on the shipping
/// binary. The accepted cell (strict TLS + Raft genesis + forwarding on)
/// opens the forward socket with otherwise default knobs; the default cell
/// (switch left off) serves pgwire but opens no forward socket even with
/// an address configured; every defective cell refuses before any bind,
/// leaves no data directory and opens no socket.
#[tokio::test]
async fn shipping_gate_startup_suite_opens_the_socket_only_for_the_accepted_cell() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let gate_diagnostic = |tls_mode: &str, node_mode: &str| {
        format!(
            "OPENDB_FORWARD_WRITES=on is accepted only on Linux x86_64 in Raft mode with \
             OPENDB_PEER_TLS_MODE=strict; found OPENDB_PEER_TLS_MODE={tls_mode}, \
             node mode={node_mode}, platform=linux-x86_64"
        )
    };

    // Accepted cell: the default knobs are sufficient to open the socket.
    let accepted = spawn_gate_cell(Some("strict"), true, true, &[]);
    wait_gate_cell_ready(&accepted);
    let stdout = accepted.node.stdout();
    assert!(
        stdout.contains("forward ingress listening (production TLS)"),
        "accepted cell never announced the ingress: {stdout}"
    );
    assert!(
        std::net::TcpStream::connect_timeout(&accepted.forward, Duration::from_millis(500)).is_ok(),
        "accepted cell did not open the forward socket"
    );
    assert!(
        std::net::TcpStream::connect_timeout(&accepted.pgwire, Duration::from_millis(500)).is_ok(),
        "accepted cell did not open pgwire"
    );
    drop(accepted);

    // Default cell: identical valid configuration with the switch left at
    // its default off. pgwire serves, but no forward socket opens even
    // though an address is configured (note §3.10, §4 "Default opens no
    // forward socket").
    let defaulted = spawn_gate_cell(Some("strict"), true, false, &[]);
    wait_gate_cell_ready(&defaulted);
    let stdout = defaulted.node.stdout();
    let stderr = defaulted.node.stderr();
    assert!(
        !stdout.contains("forward ingress listening")
            && !stderr.contains("forward ingress listening"),
        "default cell announced a forward ingress: {stdout} {stderr}"
    );
    assert!(
        std::net::TcpStream::connect_timeout(&defaulted.forward, Duration::from_millis(500))
            .is_err(),
        "default cell opened the forward socket"
    );
    assert!(
        std::net::TcpStream::connect_timeout(&defaulted.pgwire, Duration::from_millis(500)).is_ok(),
        "default cell did not open pgwire"
    );
    drop(defaulted);

    // Defective cells: each refuses before any bind with its §2.3 diagnostic.
    let mut unset_tls = spawn_gate_cell(None, true, true, &[]);
    expect_refused_gate_cell(&mut unset_tls, &gate_diagnostic("unset", "raft (genesis)"));

    let mut off_tls = spawn_gate_cell(Some("off"), true, true, &[]);
    expect_refused_gate_cell(&mut off_tls, &gate_diagnostic("off", "raft (genesis)"));

    let mut standalone = spawn_gate_cell(Some("strict"), false, true, &[]);
    expect_refused_gate_cell(&mut standalone, &gate_diagnostic("strict", "standalone"));

    // The fixture switch is refused in the release binary, alone or
    // together with the production switch; the shared-address diagnostic
    // is only reachable in a fixture build.
    let mut test_switch = spawn_gate_cell(
        Some("strict"),
        true,
        false,
        &[("OPENDB_TEST_FORWARD_WRITES", "on")],
    );
    expect_refused_gate_cell(
        &mut test_switch,
        "OPENDB_TEST_FORWARD_WRITES requires a test-forward-auth fixture build",
    );

    let mut both = spawn_gate_cell(
        Some("strict"),
        true,
        true,
        &[("OPENDB_TEST_FORWARD_WRITES", "on")],
    );
    expect_refused_gate_cell(
        &mut both,
        "OPENDB_TEST_FORWARD_WRITES requires a test-forward-auth fixture build",
    );
}

/// H4 promotion row, executable steps: writes and forwarding survive each
/// leadership step — a baseline forwarded write, the old leader
/// disconnected, a local write and a forwarded write on the successor, the
/// old leader reintegrated, and a former follower promoted to leader
/// serving its next read and write. Membership changes (3→4, joint
/// consensus, peer removal, learner reintegration, learner promotion) have
/// no shipping control path and are recorded as STOPs in the H4 report.
#[tokio::test]
async fn shipping_writes_and_forwarding_survive_each_leadership_step() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let cluster = Cluster::start(3, 4_000).await;
    let first = cluster.seed().await;
    let follower_a = (first + 1) % 3;
    let follower_b = (first + 2) % 3;
    cluster.wait_for_tls_fleet(ALL).await;

    // Step 0 — baseline: a forwarded write from a follower commits.
    let mut origin = cluster.pg(follower_a).await;
    origin
        .query("INSERT INTO h2_items VALUES (10, 1)")
        .await
        .expect_tag("INSERT 0 1");
    cluster
        .expect_applied_rows(ALL, "SELECT id FROM h2_items ORDER BY id", &[1, 10])
        .await;

    // Step 1 — the old leader is disconnected: SIGSTOP plus a cut relay.
    // A local write on the successor commits on the surviving quorum while
    // the isolated leader's log and WAL stay frozen.
    let old_wal = cluster.wal(first);
    let old_log = cluster.raft_state(first)["logs"].clone();
    cluster.raft[first].set(LinkMode::Cut);
    cluster.signal(first, "-STOP");
    let pair = [follower_a, follower_b];
    let second = cluster.leader(&pair).await;
    cluster
        .pg(second)
        .await
        .query("INSERT INTO h2_items VALUES (11, 1)")
        .await
        .expect_tag("INSERT 0 1");
    cluster
        .expect_applied_rows(&pair, "SELECT id FROM h2_items ORDER BY id", &[1, 10, 11])
        .await;
    assert_eq!(cluster.wal(first), old_wal, "isolated leader WAL moved");
    assert_eq!(
        cluster.raft_state(first)["logs"],
        old_log,
        "isolated leader log moved"
    );

    // Step 2 — forwarding across the change: the surviving follower
    // forwards a write to the successor and records the commit counter.
    let other = if second == follower_a {
        follower_b
    } else {
        follower_a
    };
    let committed_before = wait_for("origin commit counter sample", || async {
        cluster.status(other).await["forwarding"]["origin"]["committed"].as_u64()
    })
    .await;
    let mut forwarded = cluster.pg(other).await;
    forwarded
        .query("INSERT INTO h2_items VALUES (12, 1)")
        .await
        .expect_tag("INSERT 0 1");
    cluster
        .expect_applied_rows(
            &pair,
            "SELECT id FROM h2_items ORDER BY id",
            &[1, 10, 11, 12],
        )
        .await;
    wait_for(
        "forwarded commit counter on the surviving follower",
        || async {
            (cluster.status(other).await["forwarding"]["origin"]["committed"].as_u64()
                == Some(committed_before + 1))
            .then_some(())
        },
    )
    .await;

    // Step 3 — the old leader is reintegrated and catches up, then the
    // current leader is disconnected so the remaining pair promotes a new
    // leader, which serves its next read and write; both survivors observe
    // the commit.
    cluster.signal(first, "-CONT");
    cluster.raft[first].set(LinkMode::Open);
    cluster
        .expect_applied_rows(ALL, "SELECT id FROM h2_items ORDER BY id", &[1, 10, 11, 12])
        .await;
    cluster.raft[second].set(LinkMode::Cut);
    cluster.signal(second, "-STOP");
    let survivors = [first, other];
    let third = cluster.leader(&survivors).await;
    cluster
        .expect_rows(
            third,
            "SELECT id FROM h2_items ORDER BY id",
            &["1", "10", "11", "12"],
        )
        .await;
    cluster
        .pg(third)
        .await
        .query("INSERT INTO h2_items VALUES (13, 1)")
        .await
        .expect_tag("INSERT 0 1");
    cluster
        .expect_applied_rows(
            &survivors,
            "SELECT id FROM h2_items ORDER BY id",
            &[1, 10, 11, 12, 13],
        )
        .await;

    // Step 4 — healing the stopped leader converges every replica on
    // identical bytes and equal applied group counts.
    cluster.signal(second, "-CONT");
    cluster.raft[second].set(LinkMode::Open);
    cluster
        .expect_applied_rows(
            ALL,
            "SELECT id FROM h2_items ORDER BY id",
            &[1, 10, 11, 12, 13],
        )
        .await;
    let wal = cluster.wal(third);
    for &node in ALL {
        assert_eq!(cluster.wal(node), wal, "node {node}");
    }
    let count = cluster.raft_state(third)["applied_normal_count"]
        .as_u64()
        .unwrap();
    cluster.assert_record_count(ALL, count);
}

/// H4 replay isolation row: ordered publication and unique replay.
/// Phase 1 publishes four sequenced literal writes (alternating local and
/// forwarded) and requires every replica to expose each step's value, hold
/// exactly one more applied group and grow its WAL by appending only.
/// Phase 2 restarts every replica and requires byte-identical WALs, equal
/// applied counts and boundaries (no group applied twice), then one more
/// forwarded write applying exactly once. Phase 3 fences DO, DDL and an
/// insert into an auto-rowid (sequence-default) table inside an explicit
/// transaction with 0A000 before any proposal, with zero side effects.
#[tokio::test]
async fn shipping_replay_publishes_in_order_and_applies_each_group_once() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(3, 4_000).await;
    let leader = cluster.seed().await;
    let follower = (leader + 1) % 3;
    cluster.wait_for_tls_fleet(ALL).await;
    let base_count = cluster.raft_state(leader)["applied_normal_count"]
        .as_u64()
        .unwrap();

    // Phase 1 — ordered publication.
    let mut local = cluster.pg(leader).await;
    let mut forwarded = cluster.pg(follower).await;
    let mut previous_wals: Vec<Vec<u8>> = ALL.iter().map(|&node| cluster.wal(node)).collect();
    for step in 1..=4_i64 {
        let sql = format!("UPDATE h2_items SET hits = {step} WHERE id = 1");
        if step % 2 == 1 {
            local.query(&sql).await.expect_tag("UPDATE 1");
        } else {
            forwarded.query(&sql).await.expect_tag("UPDATE 1");
        }
        cluster.expect_applied_rows(ALL, HITS, &[step]).await;
        cluster.assert_record_count(ALL, base_count + step as u64);
        for (index, &node) in ALL.iter().enumerate() {
            let wal = cluster.wal(node);
            assert!(
                wal.len() > previous_wals[index].len(),
                "node {node} WAL did not grow at step {step}"
            );
            assert_eq!(
                &wal[..previous_wals[index].len()],
                &previous_wals[index][..],
                "node {node} WAL rewrote its prefix at step {step}"
            );
            previous_wals[index] = wal;
        }
    }
    let wal = cluster.wal(leader);
    for &node in ALL {
        assert_eq!(cluster.wal(node), wal, "node {node}");
    }

    // Phase 2 — unique replay across a full restart.
    let counts_before: Vec<u64> = ALL
        .iter()
        .map(|&node| {
            cluster.raft_state(node)["applied_normal_count"]
                .as_u64()
                .unwrap()
        })
        .collect();
    let wals_before: Vec<Vec<u8>> = ALL.iter().map(|&node| cluster.wal(node)).collect();
    let wal_lens_before: Vec<u64> = ALL
        .iter()
        .map(|&node| {
            cluster.raft_state(node)["applied_wal_len"]
                .as_u64()
                .unwrap()
        })
        .collect();
    cluster.restart_all().await;
    let leader = cluster.wait_for_stable_leader(ALL).await;
    cluster.wait_for_tls_fleet(ALL).await;
    for (index, &node) in ALL.iter().enumerate() {
        assert_eq!(
            cluster.wal(node),
            wals_before[index],
            "node {node} WAL changed across restart"
        );
        assert_eq!(
            cluster.raft_state(node)["applied_normal_count"].as_u64(),
            Some(counts_before[index]),
            "node {node} re-applied a group across restart"
        );
        assert_eq!(
            cluster.raft_state(node)["applied_wal_len"].as_u64(),
            Some(wal_lens_before[index]),
            "node {node} WAL boundary moved across restart"
        );
    }
    cluster.expect_applied_rows(ALL, HITS, &[4]).await;
    // One more forwarded write applies exactly once more and extends the
    // pre-restart bytes.
    let origin = if leader == follower {
        (follower + 1) % 3
    } else {
        follower
    };
    let mut post = cluster.pg(origin).await;
    post.write("UPDATE h2_items SET hits = 5 WHERE id = 1", "UPDATE 1")
        .await;
    cluster.expect_applied_rows(ALL, HITS, &[5]).await;
    cluster.assert_record_count(ALL, counts_before[0] + 1);
    let wal = cluster.wal(leader);
    for (index, &node) in ALL.iter().enumerate() {
        assert_eq!(cluster.wal(node), wal, "node {node}");
        assert!(
            wal.starts_with(&wals_before[index]),
            "node {node} WAL does not extend its pre-restart bytes"
        );
    }

    // Phase 3 — replay isolation fences (note §4): statements outside the
    // transaction-replay allowlist are refused with 0A000 before any
    // proposal, the block fails, and nothing lands. The heap table carries
    // the synthetic __opendb_rowid column with the AutoRowId
    // monotonic-counter default (the engine's sequence-style default).
    cluster
        .pg(leader)
        .await
        .query("CREATE TABLE h4_heap (v INT)")
        .await
        .expect_tag("CREATE TABLE");
    for (label, statement) in [
        (
            "DO block",
            "DO $$ BEGIN CREATE TABLE h4_do (id INT PRIMARY KEY); END $$",
        ),
        ("DDL", "CREATE TABLE h4_ddl (id INT PRIMARY KEY)"),
        ("auto-rowid insert", "INSERT INTO h4_heap (v) VALUES (1)"),
    ] {
        let before_logs = cluster.raft_state(leader)["logs"].clone();
        let before_wals: Vec<Vec<u8>> = ALL.iter().map(|&node| cluster.wal(node)).collect();
        let mut session = cluster.pg(origin).await;
        session.query("BEGIN").await.expect_tag("BEGIN");
        let reply = session.query(statement).await;
        reply.expect_state("0A000");
        assert!(
            reply
                .message
                .as_deref()
                .is_some_and(|message| message.contains("transaction replay")),
            "{label}: {reply:?}"
        );
        // The failed block refuses further statements and COMMIT rolls back.
        session
            .query("SELECT hits FROM h2_items WHERE id = 1")
            .await
            .expect_state("25P02");
        session.query("COMMIT").await.expect_tag("ROLLBACK");
        // No proposal and no side effect: logs and WALs are unchanged.
        assert_eq!(
            cluster.raft_state(leader)["logs"],
            before_logs,
            "{label} appended an entry"
        );
        for (index, &node) in ALL.iter().enumerate() {
            assert_eq!(
                cluster.wal(node),
                before_wals[index],
                "{label}: node {node}"
            );
        }
    }

    // The refused objects never existed: creating them now succeeds, and
    // the heap table accepts an autocommit insert, so the fence is the
    // transaction-replay gate, not a broken feature.
    cluster
        .pg(leader)
        .await
        .query("CREATE TABLE h4_do (id INT PRIMARY KEY)")
        .await
        .expect_tag("CREATE TABLE");
    cluster
        .pg(leader)
        .await
        .query("CREATE TABLE h4_ddl (id INT PRIMARY KEY)")
        .await
        .expect_tag("CREATE TABLE");
    let mut heap = cluster.pg(origin).await;
    // The named column list lets the executor fill the omitted synthetic
    // __opendb_rowid column from its AutoRowId default
    // (`executor.rs:4613` `materialize_insert_values`); without it the
    // insert demands one value per schema column and fails 42601.
    heap.query("INSERT INTO h4_heap (v) VALUES (2)")
        .await
        .expect_tag("INSERT 0 1");
    cluster
        .expect_applied_rows(ALL, "SELECT v FROM h4_heap ORDER BY v", &[2])
        .await;
}

// ----- H5 rows (note §4 feature/memory, store mutex/lane, retention/
// bounded decoding, ID overflow) -----

/// Spawn a node that must refuse startup, and assert the refusal before
/// mutation: non-zero exit, the diagnostic on stderr, no pgwire
/// announcement, and both input files byte-unchanged (design §3.4 R1:
/// validation fails before the caller mutates storage).
fn expect_refused_restart(
    cluster: &Cluster,
    node: usize,
    diagnostic: &str,
    meta_path: &Path,
    wal_path: &Path,
    expected_meta: &[u8],
    expected_wal: &[u8],
) {
    let mut child = cluster.launch[node].spawn(&cluster.peer_map, &cluster.forward_map);
    assert!(
        !child.wait_exit(STARTUP_TIMEOUT).success(),
        "refused input must fail startup: {}",
        child.stderr()
    );
    let stderr = child.stderr();
    assert!(
        stderr.contains(diagnostic),
        "missing {diagnostic:?}: {stderr}"
    );
    assert!(
        !child.stdout().contains("pgwire listener ready"),
        "refused input announced pgwire: {}",
        child.stdout()
    );
    assert_eq!(fs::read(wal_path).unwrap(), expected_wal, "WAL mutated");
    assert_eq!(
        fs::read(meta_path).unwrap(),
        expected_meta,
        "metadata mutated"
    );
}

/// Wait until the persisted applied boundary is clean (last_applied equals
/// committed), so offline edits see no unpublished suffix.
async fn wait_clean_boundary(cluster: &Cluster, node: usize) {
    wait_for("clean applied boundary", || async {
        let state = cluster.raft_state(node);
        (state["last_applied"]["index"].is_u64() && state["last_applied"] == state["committed"])
            .then_some(())
    })
    .await;
}

/// Offline seed of the applied ID tail at the representable limit (note §4
/// ID overflow). The tail is the last applied record's (tx_id, ts), rebuilt
/// at startup from the retained entries and the WAL records, so the seed
/// rewrites both consistently: the last applied record's IDs are edited in
/// raft-state.json and the WAL is re-encoded group by group through the
/// storage encoder (fresh CRCs), with applied_wal_len moved to the new
/// length. Replay only requires strictly increasing tx_id and ts
/// (root_range.rs validate_replay_sequence), so a tail at u64::MAX bounds
/// is accepted at startup.
async fn seed_applied_tail(
    cluster: &Cluster,
    node: usize,
    new_tx: Option<u64>,
    new_ts: Option<u64>,
) {
    let meta_path = cluster.store_path(node, "raft-state.json");
    let wal_path = cluster.store_path(node, "commit.wal");
    let mut state = cluster.raft_state(node);
    let applied = state["last_applied"]["index"].as_u64().unwrap();
    assert_eq!(
        state["committed"]["index"].as_u64(),
        Some(applied),
        "seed requires a clean applied boundary"
    );
    let wal_len = state["applied_wal_len"].as_u64().unwrap();
    assert_eq!(
        wal_len,
        cluster.wal(node).len() as u64,
        "seed requires no unpublished WAL suffix"
    );

    // Retained Normal groups in log index order, up to last_applied.
    let mut entries: Vec<(u64, Value)> = state["logs"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, entry)| (key.parse::<u64>().unwrap(), entry.clone()))
        .collect();
    entries.sort_by_key(|(index, _)| *index);
    let mut groups: Vec<(u64, Vec<CommitRecord>)> = Vec::new();
    for (index, entry) in &entries {
        if *index > applied {
            continue;
        }
        if let Some(normal) = entry["payload"].get("Normal") {
            let records: Vec<CommitRecord> =
                serde_json::from_value(normal["records"].clone()).expect("decode retained records");
            groups.push((*index, records));
        }
    }
    let total: usize = groups.iter().map(|(_, group)| group.len()).sum();
    assert_eq!(
        total as u64,
        state["applied_normal_count"].as_u64().unwrap(),
        "retained groups must cover the applied record count"
    );
    let flat = Wal::new(&wal_path)
        .read_strict_prefix(wal_len)
        .await
        .expect("decode original WAL prefix");
    assert_eq!(flat.len(), total, "WAL must match the retained groups");

    // Edit the last applied record's IDs.
    let (_, last_group) = groups.last_mut().expect("at least one applied group");
    let last = last_group.last_mut().expect("non-empty group");
    if let Some(tx) = new_tx {
        last.tx_id.0 = tx;
    }
    if let Some(ts) = new_ts {
        last.ts.0 = ts;
    }

    // Re-encode the WAL group by group through the storage encoder.
    let tmp = cluster._dir.path().join(format!("h5-seeded-{node}.wal"));
    let _ = fs::remove_file(&tmp);
    let wal = Wal::new(&tmp);
    for (_, group) in &groups {
        wal.append_many_with_len(group)
            .await
            .expect("re-encode group");
    }
    let new_wal = fs::read(&tmp).unwrap();
    fs::write(&wal_path, &new_wal).unwrap();

    // Mirror the edit in the retained entry and move the WAL boundary.
    let (last_index, _) = groups.last().unwrap();
    let key = last_index.to_string();
    let records = state["logs"][key.as_str()]["payload"]["Normal"]["records"]
        .as_array_mut()
        .expect("retained records array");
    let last_record = records.last_mut().expect("non-empty records");
    if let Some(tx) = new_tx {
        last_record["tx_id"] = json!(tx);
    }
    if let Some(ts) = new_ts {
        last_record["ts"] = json!(ts);
    }
    state["applied_wal_len"] = json!(new_wal.len() as u64);
    write_state(&meta_path, &state);
}

/// H5 feature/memory row, gate half (note §4 "Feature and execution
/// memory"): the feature-off release binary refuses each snapshot enable
/// flag before any socket bind, with no data directory and no listener.
/// The forwarding switches were covered by the H4 gate suite; the snapshot
/// switches are new. Fixture authentication itself is compile-time only
/// (a release build cannot enable test-forward-auth), so the feature-on
/// half of the row is a STOP recorded in the H5 report.
#[tokio::test]
async fn shipping_feature_gates_refuse_snapshot_switches_before_any_bind() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;

    // Accepted cell: the production snapshot arm is valid in strict Raft
    // mode, so the cell starts and serves pgwire.
    let accepted = spawn_gate_cell(
        Some("strict"),
        true,
        false,
        &[("OPENDB_RAFT_SNAPSHOTS", "on")],
    );
    wait_gate_cell_ready(&accepted);
    drop(accepted);

    // Fixture snapshot switch: refused in the release binary.
    let mut fixture = spawn_gate_cell(
        Some("strict"),
        true,
        false,
        &[("OPENDB_TEST_RAFT_SNAPSHOTS", "on")],
    );
    expect_refused_gate_cell(
        &mut fixture,
        "OPENDB_TEST_RAFT_SNAPSHOTS requires a test-forward-auth fixture build",
    );

    // Production arm in a wrong mode (peer TLS off): refused before bind.
    let mut wrong_mode =
        spawn_gate_cell(Some("off"), true, false, &[("OPENDB_RAFT_SNAPSHOTS", "on")]);
    expect_refused_gate_cell(
        &mut wrong_mode,
        "OPENDB_RAFT_SNAPSHOTS=on is accepted only in Raft mode with OPENDB_PEER_TLS_MODE=strict",
    );

    // Invalid switch value: refused at parse, before bind.
    let mut invalid = spawn_gate_cell(
        Some("strict"),
        true,
        false,
        &[("OPENDB_RAFT_SNAPSHOTS", "maybe")],
    );
    expect_refused_gate_cell(&mut invalid, "OPENDB_RAFT_SNAPSHOTS must be on or off");
}

/// Origin forwarding counters summed over all nodes: the origin node can
/// differ between attempts after a leader re-sample, so per-node asserts
/// would miss forwards.
#[derive(Clone, Copy, Debug, Default)]
struct OriginCounters {
    attempted: u64,
    committed: u64,
    rejected: u64,
    outcome_unknown: u64,
}

async fn origin_counter_sums(cluster: &Cluster) -> Option<OriginCounters> {
    let mut sums = OriginCounters::default();
    for &node in ALL.iter() {
        let origin = cluster.status(node).await["forwarding"]["origin"].clone();
        if origin.is_null() {
            return None;
        }
        sums.attempted += origin["attempted"].as_u64().unwrap_or(0);
        sums.committed += origin["committed"].as_u64().unwrap_or(0);
        sums.rejected += origin["rejected"].as_u64().unwrap_or(0);
        sums.outcome_unknown += origin["outcomeUnknown"].as_u64().unwrap_or(0);
    }
    Some(sums)
}

/// Runs a success-expecting query with a bounded retry on the exact
/// transient not-leader reply (Reply::is_transient_not_leader): under CI
/// load a leadership flap can leave the sampled leader stale, and the
/// product answers the definite pre-execution NotLeader refusal instead of
/// executing. The first attempt uses the caller's leader sample; a retry
/// re-samples a stable leader and reconnects (local = at the leader,
/// otherwise forwarded from a current non-leader). Any other reply fails
/// immediately via expect_tag; exhausting the bound panics with the last
/// reply. Returns the leader sample in effect for the next call.
async fn query_with_leader_retry(
    cluster: &Cluster,
    sql: &str,
    tag: &str,
    local: bool,
    leader: usize,
) -> usize {
    const ATTEMPTS: usize = 5;
    let mut current = leader;
    let mut last = None;
    for _ in 0..ATTEMPTS {
        let node = if local { current } else { (current + 1) % 3 };
        let mut pg = cluster.pg(node).await;
        let reply = pg.query(sql).await;
        if !reply.is_transient_not_leader() {
            reply.expect_tag(tag);
            return current;
        }
        last = Some(reply);
        current = cluster.wait_for_stable_leader(ALL).await;
    }
    panic!(
        "query {sql:?} kept getting the transient not-leader reply after {ATTEMPTS} attempts: {last:?}"
    );
}

/// Runs one fence cell expected to be refused 54000 with the 64 MiB cap
/// message, with the same bounded retry on the exact transient not-leader
/// reply. Every attempt re-samples a stable leader and originates from a
/// current non-leader, so each attempt is a real forward that moves the
/// origin counters; a cell that ran at the leader itself would execute
/// locally and move none. `in_transaction` wraps the query in
/// BEGIN/COMMIT (COMMIT answers ROLLBACK after the fenced statement); on a
/// transient reply the connection is dropped instead, aborting the open
/// transaction server-side. Dry runs and pre-execution refusals leave no
/// side effects, and the caller's unchanged log/WAL/applied-count asserts
/// prove no attempt executed anything.
async fn fence_cell_with_leader_retry(cluster: &Cluster, sql: &str, in_transaction: bool) {
    const ATTEMPTS: usize = 5;
    let mut last = None;
    for _ in 0..ATTEMPTS {
        let leader = cluster.wait_for_stable_leader(ALL).await;
        let origin = (leader + 1) % 3;
        let mut pg = cluster.pg(origin).await;
        let reply = if in_transaction {
            pg.query("BEGIN").await.expect_tag("BEGIN");
            let reply = pg.query(sql).await;
            if !reply.is_transient_not_leader() {
                pg.query("COMMIT").await.expect_tag("ROLLBACK");
            }
            reply
        } else {
            pg.query(sql).await
        };
        if !reply.is_transient_not_leader() {
            reply.expect_state("54000");
            assert!(
                reply
                    .message
                    .as_deref()
                    .is_some_and(|m| m.contains("SQL execution exceeds 64 MiB")),
                "{reply:?}"
            );
            return;
        }
        last = Some(reply);
    }
    panic!(
        "fence cell {sql:?} kept getting the transient not-leader reply after {ATTEMPTS} attempts: {last:?}"
    );
}

/// H5 feature/memory row, execution half: forwarded units whose intermediate
/// execution memory crosses the 64 MiB accounting cap (execution_budget.rs
/// SQL_UNIT_MEMORY) while their results stay far under the 3 MiB replay
/// bound (database.rs:27-28 MAX_REPLAY_BYTES) are fenced 54000 "SQL execution
/// exceeds 64 MiB" before any proposal — log, WAL and applied count
/// unchanged, origin counters exact — and replication continues afterwards.
///
/// H5fix (CI run 52627021778, "pgwire query deadline" at Pg::response): the
/// first version seeded 120 x 700 KB rows (~84 MB) into the retained log
/// with snapshots off. Every append, save_committed and apply rewrites the
/// ENTIRE raft-state.json document including all retained payloads
/// (raft.rs RaftLogStorage::append/save_committed and the apply S4 persist
/// -> persist -> write_state_file_atomic), and the commit waits on follower
/// append persists — so with an unpurged ~84 MB log each later write
/// re-serialized and rewrote ~84 MB per node per operation and late queries
/// exceeded the 5 s client IO timeout before any fence cell ran. The
/// redesign crosses the same cap with ~10 MB stored: a many-to-many join
/// charges the full left row (all columns — select_joined builds the left
/// input from left_state.column_names(), no projection pushdown) per
/// matched pair, so K x K pairs amplify K x payload stored into
/// K^2 x payload charged (heap_size(Text) = len, execution_budget.rs).
/// 14 rows x 700 KB per side give 196 pairs and ~137 MB charged; the cap
/// fires at pair ~96, inside the join loop, before aggregation, sort,
/// projection or target materialization. Both dry-run and commit units
/// prepare at the leader with a fresh ExecutionBudget (database.rs
/// execute-forwarded-unit handler), so the read cells fence identically.
///
/// H5fix2 (CI run 52633305743, 25 passed / 1 failed): the first fence
/// cell's expect_state got Reply 57P03 "the database system is starting up"
/// instead of 54000. That reply is the pgwire rendering of
/// OpenDbError::NotLeader (pgwire.rs decode_error: code 57P03, that exact
/// message, optional leader hint) — a definite pre-execution refusal
/// (root_range.rs check_proposal_leader refuses before any append; the
/// ingress re-checks leadership before dispatch), emitted when a leadership
/// flap under CI load left the sampled leader stale. The test now routes
/// its writes through bounded helpers (query_with_leader_retry,
/// fence_cell_with_leader_retry) that retry only that exact reply
/// (Reply::is_transient_not_leader) after re-sampling a stable leader — 5
/// attempts max, any other reply fails immediately, exhaustion panics with
/// the last reply. The unchanged log/WAL/applied-count asserts and the
/// summed origin counters prove no retried attempt executed anything.
///
/// H5fix3 (CI run 52639433744, 25 passed / 1 failed): the shared stable
/// leader sampler was interrupted during a partial collection while the
/// persisted vote term changed (418 -> 464). Every stability wait in this
/// row, including initial seed selection, both retry helpers and the
/// control-write re-samples, uses the shared bounded poller: each collection
/// completes before the deadline check, disagreeing or unstable samples are
/// retried, exact voter agreement is required over two consecutive complete
/// samples, and exhaustion reports all samples. Final assertions are unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shipping_execution_memory_cap_fences_forwarded_units_with_small_results() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let cluster = Cluster::start(3, 10_000).await;
    cluster.seed_with_stable_leader().await;
    cluster.wait_for_tls_fleet(ALL).await;
    let mut leader = cluster.wait_for_stable_leader(ALL).await;

    // Schema and seed run through the bounded leader-retry helper (H5fix2):
    // a leadership flap under CI load answers the definite pre-execution
    // not-leader refusal instead of executing, and the retry re-samples a
    // stable leader before reconnecting.
    for sql in [
        "CREATE TABLE h5_mem (id INT PRIMARY KEY, matching INT, payload TEXT)",
        "CREATE TABLE h5_j2 (mid INT PRIMARY KEY, matching INT)",
        "CREATE TABLE h5_j3 (id INT PRIMARY KEY)",
    ] {
        leader = query_with_leader_retry(&cluster, sql, "CREATE TABLE", true, leader).await;
    }
    // 14 rows x 700 KB per side, all sharing matching = 1: the join matches
    // all 196 pairs and charges the full left row (payload included) per
    // pair, so ~137 MB is charged against ~10 MB stored — small enough that
    // the full-document persists stay far under the client IO timeout.
    let payload = "x".repeat(700_000);
    for id in 1..=14u64 {
        leader = query_with_leader_retry(
            &cluster,
            &format!("INSERT INTO h5_mem VALUES ({id}, 1, '{payload}')"),
            "INSERT 0 1",
            true,
            leader,
        )
        .await;
        leader = query_with_leader_retry(
            &cluster,
            &format!("INSERT INTO h5_j2 VALUES ({id}, 1)"),
            "INSERT 0 1",
            true,
            leader,
        )
        .await;
    }

    // Let every replica finish appending and applying the seeded prefix
    // before capturing baselines: a lagging replica would otherwise look
    // like a fence-cell effect. The head is the max over all nodes so a
    // leader flap during the wait cannot stall it.
    wait_for("all replicas applied the seeded prefix", || async {
        let mut applied = Vec::with_capacity(ALL.len());
        for &node in ALL {
            applied.push(
                cluster.raft_metadata(node).await["last_applied"]["index"]
                    .as_u64()
                    .unwrap_or(0),
            );
        }
        let head = applied.iter().copied().max().unwrap_or(0);
        applied.iter().all(|&index| index == head).then_some(())
    })
    .await;

    // Baselines, per node: retained logs, WAL bytes and applied Normal
    // count, plus the origin forwarding counters summed over all nodes (the
    // origin can differ between attempts after a leader re-sample).
    let baseline_logs: Vec<Value> = ALL
        .iter()
        .map(|&node| cluster.raft_state(node)["logs"].clone())
        .collect();
    let baseline_wals: Vec<Vec<u8>> = ALL.iter().map(|&node| cluster.wal(node)).collect();
    let baseline_counts: Vec<u64> = ALL
        .iter()
        .map(|&node| {
            cluster.raft_state(node)["applied_normal_count"]
                .as_u64()
                .unwrap()
        })
        .collect();
    // After the catch-up wait every replica applied the same prefix.
    assert!(
        baseline_counts
            .iter()
            .all(|&count| count == baseline_counts[leader]),
        "replicas disagree on the applied prefix: {baseline_counts:?}"
    );
    let baseline_origin = wait_for("origin counter baselines", || async {
        origin_counter_sums(&cluster).await
    })
    .await;

    // Join write cell: the source join charges ~137 MB over 196 matched
    // pairs and is fenced inside the join loop, before any target row is
    // materialized; the command tag would be INSERT 0 196 (far under 3 MiB).
    fence_cell_with_leader_retry(
        &cluster,
        "INSERT INTO h5_j3 SELECT h5_mem.id FROM h5_mem JOIN h5_j2 ON h5_mem.matching = h5_j2.matching",
        false,
    )
    .await;

    // Join read cell: a joined count(*) replayed as a dry run inside a
    // transaction; the result would be a single row.
    fence_cell_with_leader_retry(
        &cluster,
        "SELECT count(*) FROM h5_mem JOIN h5_j2 ON h5_mem.matching = h5_j2.matching",
        true,
    )
    .await;

    // Sorted join read cell: the same cap inside the join loop, before the
    // ORDER BY / LIMIT window runs; the result would be one row.
    fence_cell_with_leader_retry(
        &cluster,
        "SELECT h5_mem.id FROM h5_mem JOIN h5_j2 ON h5_mem.matching = h5_j2.matching ORDER BY h5_mem.id LIMIT 1",
        true,
    )
    .await;

    // No fence attempt executed anything: every baseline entry is unchanged
    // and any new entry is a non-Normal election/membership entry (a flap
    // appends blanks; a fence unit would append a Normal command). WAL bytes
    // and the applied Normal count hold per node (blanks neither write the
    // WAL nor increment the count).
    for (index, &node) in ALL.iter().enumerate() {
        let logs = cluster.raft_state(node)["logs"].clone();
        let baseline = baseline_logs[index].as_object().unwrap();
        for (key, entry) in baseline {
            assert_eq!(
                logs.get(key.as_str()),
                Some(entry),
                "node {node} entry {key} changed"
            );
        }
        for (key, entry) in logs.as_object().unwrap() {
            if baseline.get(key.as_str()).is_none() {
                assert!(
                    entry["payload"].get("Normal").is_none(),
                    "node {node} appended a Normal entry {key} during the fenced cells: {entry:?}"
                );
            }
        }
        assert_eq!(cluster.wal(node), baseline_wals[index], "node {node}");
        assert_eq!(
            cluster.raft_state(node)["applied_normal_count"].as_u64(),
            Some(baseline_counts[index]),
            "node {node}"
        );
    }

    // Origin counters summed over all nodes: no fence cell ever committed or
    // ended outcome-unknown, every attempted forward was classified as a
    // definite rejection, and each of the three cells was refused at least
    // once (the helper only returns on the 54000 cap reply, which the leader
    // classifies as Rejected).
    let origin = wait_for("origin counters after fenced units", || async {
        let sums = origin_counter_sums(&cluster).await?;
        (sums.rejected >= baseline_origin.rejected + 3).then_some(sums)
    })
    .await;
    assert_eq!(
        origin.committed, baseline_origin.committed,
        "a fenced unit committed"
    );
    assert_eq!(origin.outcome_unknown, baseline_origin.outcome_unknown);
    assert_eq!(
        origin.attempted - baseline_origin.attempted,
        origin.rejected - baseline_origin.rejected,
        "every attempted forward must be classified exactly once"
    );

    // Continued replication: a small forwarded write commits as one record.
    // Re-sample first so the origin is a current non-leader and the commit
    // moves the origin counters. Value convergence is checked on the leader
    // over pgwire (the offline WAL replay helper would re-read the seeded
    // WAL on every poll).
    leader = cluster.wait_for_stable_leader(ALL).await;
    query_with_leader_retry(
        &cluster,
        "UPDATE h2_items SET hits = 1 WHERE id = 1",
        "UPDATE 1",
        false,
        leader,
    )
    .await;
    leader = cluster.wait_for_stable_leader(ALL).await;
    cluster.expect_rows(leader, HITS, &["1"]).await;
    wait_for("control write applied on all nodes", || async {
        for (index, &node) in ALL.iter().enumerate() {
            if cluster.raft_metadata(node).await["applied_normal_count"].as_u64()
                != Some(baseline_counts[index] + 1)
            {
                return None;
            }
        }
        Some(())
    })
    .await;
    let wal = cluster.wal(leader);
    for &node in ALL {
        assert_eq!(cluster.wal(node), wal, "node {node}");
    }
    let origin = wait_for("origin counters after recovery write", || async {
        let sums = origin_counter_sums(&cluster).await?;
        (sums.committed == baseline_origin.committed + 1).then_some(sums)
    })
    .await;
    assert_eq!(origin.outcome_unknown, baseline_origin.outcome_unknown);
    assert_eq!(
        origin.attempted - baseline_origin.attempted,
        (origin.rejected - baseline_origin.rejected) + 1,
        "every attempted forward must be classified exactly once"
    );

    // The big table is intact and point reads still serve.
    cluster
        .expect_rows(leader, "SELECT id FROM h5_mem WHERE id = 1", &["1"])
        .await;
}

/// H5 store mutex/lane row, black-box half: 20 real pgwire clients at a
/// follower issue 60 sequenced literal writes concurrently. Every write
/// either commits exactly once or refuses with a definite 57P03 — never
/// 08007, never a duplicate (23505), never a closed session — and the
/// origin counters account for every outcome exactly. The proposal lane
/// (1 active + 16 waiters), the single query worker and the 16 forward
/// slots all engage under this contention; reservations are released
/// (slotsInUse returns to 0) and a fresh write proceeds afterwards. The
/// mutex-resample and waiter-expiry sub-lines need internal hooks and are
/// STOPs in the H5 report.
#[tokio::test]
async fn shipping_concurrent_forwarded_writes_keep_lane_discipline_and_exactly_once() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let cluster = Cluster::start(3, 15_000).await;
    let leader = cluster.seed().await;
    let follower = (leader + 1) % 3;
    cluster.wait_for_tls_fleet(ALL).await;
    cluster.wait_for_stable_leader(ALL).await;
    cluster
        .pg(leader)
        .await
        .query("CREATE TABLE h5_lane (id INT PRIMARY KEY, seq INT)")
        .await
        .expect_tag("CREATE TABLE");
    let baseline_count = cluster.raft_state(leader)["applied_normal_count"]
        .as_u64()
        .unwrap();

    const CLIENTS: u64 = 20;
    const WRITES: u64 = 3;
    let mut clients = Vec::new();
    for _ in 0..CLIENTS {
        clients.push(cluster.pg(follower).await);
    }
    let mut set = JoinSet::new();
    for (client, mut pg) in clients.into_iter().enumerate() {
        set.spawn(async move {
            let mut replies = Vec::new();
            for k in 1..=WRITES {
                let id = client as u64 * 10 + k;
                replies.push((
                    id,
                    pg.query(&format!("INSERT INTO h5_lane VALUES ({id}, {k})"))
                        .await,
                ));
            }
            replies
        });
    }
    let mut succeeded: Vec<u64> = Vec::new();
    let mut refused = 0usize;
    while let Some(result) = set.join_next().await {
        for (id, reply) in result.expect("storm task") {
            match (&reply.error, &reply.tag) {
                (None, Some(tag)) if tag == "INSERT 0 1" => succeeded.push(id),
                (Some(state), _) if state == "57P03" => {
                    refused += 1;
                    assert!(reply.message.is_some(), "{reply:?}");
                }
                _ => panic!("unexpected storm reply for id {id}: {reply:?}"),
            }
            assert!(
                !reply.closed,
                "storm connection closed for id {id}: {reply:?}"
            );
        }
    }
    assert_eq!(succeeded.len() + refused, (CLIENTS * WRITES) as usize);
    succeeded.sort_unstable();

    // Every acknowledged write applied exactly once, and only those.
    let expected: Vec<String> = succeeded.iter().map(u64::to_string).collect();
    let expected_refs: Vec<&str> = expected.iter().map(String::as_str).collect();
    cluster
        .expect_rows(leader, "SELECT id FROM h5_lane ORDER BY id", &expected_refs)
        .await;
    cluster.assert_record_count(ALL, baseline_count + succeeded.len() as u64);
    let wal = cluster.wal(leader);
    for &node in ALL {
        assert_eq!(cluster.wal(node), wal, "node {node}");
    }

    // Origin counters account for every outcome exactly: each write was
    // attempted once, committed iff it succeeded, and every refusal is
    // definite (rejected or not-sent), never outcome-unknown.
    let origin = wait_for("origin counters after the storm", || async {
        let origin = cluster.status(follower).await["forwarding"]["origin"].clone();
        (origin["attempted"].as_u64() == Some(CLIENTS * WRITES)).then_some(origin)
    })
    .await;
    assert_eq!(origin["committed"].as_u64(), Some(succeeded.len() as u64));
    assert_eq!(
        origin["rejected"].as_u64().unwrap() + origin["notSent"].as_u64().unwrap(),
        refused as u64
    );
    assert_eq!(origin["outcomeUnknown"].as_u64(), Some(0));

    // All forward slots are released once the storm drains.
    wait_for("forward slots released", || async {
        (cluster.status(leader).await["forwarding"]["leader"]["slotsInUse"].as_u64() == Some(0))
            .then_some(())
    })
    .await;

    // A fresh write proceeds and is never a resubmission of a storm write.
    cluster
        .pg(follower)
        .await
        .query("INSERT INTO h5_lane VALUES (999, 1)")
        .await
        .expect_tag("INSERT 0 1");
    cluster
        .expect_rows(leader, "SELECT seq FROM h5_lane WHERE id = 999", &["1"])
        .await;
    cluster.assert_record_count(ALL, baseline_count + succeeded.len() as u64 + 1);
}

async fn poll_status_addr(addr: SocketAddr) -> Value {
    let raw = timeout(Duration::from_millis(250), async {
        let mut stream = TcpStream::connect(addr).await.ok()?;
        stream
            .write_all(b"GET /status HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .ok()?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.ok()?;
        let end = response.windows(4).position(|window| window == b"\r\n\r\n")?;
        Some((
            response.starts_with(b"HTTP/1.1 200 "),
            response.split_off(end + 4),
        ))
    })
    .await
    .ok()
    .flatten();
    match raw {
        Some((true, body)) => serde_json::from_slice(&body).unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

fn format_origin_field(origin: &Value, key: &str) -> String {
    match origin[key].as_u64() {
        Some(value) => value.to_string(),
        None => "null".to_owned(),
    }
}

fn format_origin(origin: &Value) -> String {
    format!(
        "att={} com={} rej={} ns={} unk={}",
        format_origin_field(origin, "attempted"),
        format_origin_field(origin, "committed"),
        format_origin_field(origin, "rejected"),
        format_origin_field(origin, "notSent"),
        format_origin_field(origin, "outcomeUnknown"),
    )
}

#[tokio::test]
async fn probe_concurrent_forwarded_writes_journal() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    const ITERATIONS: usize = 8;
    const CLIENTS: u64 = 20;
    const WRITES: u64 = 3;
    const POST_SAMPLES: usize = 30;

    for iter in 0..ITERATIONS {
        let cluster = Cluster::start(3, 15_000).await;
        let leader = cluster.seed().await;
        let follower = (leader + 1) % 3;
        cluster.wait_for_tls_fleet(ALL).await;
        cluster.wait_for_stable_leader(ALL).await;
        cluster
            .pg(leader)
            .await
            .query("CREATE TABLE h5_lane (id INT PRIMARY KEY, seq INT)")
            .await
            .expect_tag("CREATE TABLE");
        let baseline_count = cluster.raft_state(leader)["applied_normal_count"]
            .as_u64()
            .unwrap();
        let health_addrs = [
            cluster.launch[0].health,
            cluster.launch[1].health,
            cluster.launch[2].health,
        ];
        let mut init_leaders = [None; 3];
        for (node, &addr) in health_addrs.iter().enumerate() {
            init_leaders[node] = poll_status_addr(addr).await["raft"]["leaderId"].as_u64();
        }
        println!(
            "PROBE-CONC iter={iter} event=start leader_before={leader} follower={follower} \
             init_leaders={init_leaders:?} baseline={baseline_count}"
        );

        let (stop_tx, mut stop_rx) = watch::channel(false);
        let storm_start = Instant::now();
        let observer = tokio::spawn(async move {
            let mut prev = init_leaders;
            let mut transitions = 0usize;
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = sleep(Duration::from_millis(100)) => {
                        let t_ms = storm_start.elapsed().as_millis();
                        let mut statuses = Vec::with_capacity(3);
                        for &addr in &health_addrs {
                            statuses.push(poll_status_addr(addr).await);
                        }
                        let cur = [
                            statuses[0]["raft"]["leaderId"].as_u64(),
                            statuses[1]["raft"]["leaderId"].as_u64(),
                            statuses[2]["raft"]["leaderId"].as_u64(),
                        ];
                        let origin_s = format_origin(&statuses[follower]["forwarding"]["origin"]);
                        for node in 0..3 {
                            if cur[node] != prev[node] {
                                transitions += 1;
                                let from = prev[node];
                                let to = cur[node];
                                println!(
                                    "PROBE-CONC iter={iter} t_ms={t_ms} event=leader_change \
                                     node={node} from={from:?} to={to:?} leaders={cur:?} \
                                     follower_origin=({origin_s})"
                                );
                            }
                        }
                        prev = cur;
                    }
                }
            }
            transitions
        });

        let mut clients = Vec::new();
        for _ in 0..CLIENTS {
            clients.push(cluster.pg(follower).await);
        }
        let mut set = JoinSet::new();
        for (client, mut pg) in clients.into_iter().enumerate() {
            set.spawn(async move {
                let mut replies = Vec::new();
                for k in 1..=WRITES {
                    let id = client as u64 * 10 + k;
                    replies.push((
                        id,
                        pg.query(&format!("INSERT INTO h5_lane VALUES ({id}, {k})"))
                            .await,
                    ));
                }
                replies
            });
        }
        let mut succeeded: Vec<u64> = Vec::new();
        let mut refused = 0usize;
        let mut unexpected = 0usize;
        let mut closed_count = 0usize;
        while let Some(result) = set.join_next().await {
            for (id, reply) in result.expect("storm task") {
                if reply.closed {
                    closed_count += 1;
                    println!("PROBE-CONC iter={iter} event=closed id={id} reply={reply:?}");
                }
                match (&reply.error, &reply.tag) {
                    (None, Some(tag)) if tag == "INSERT 0 1" => succeeded.push(id),
                    (Some(state), _) if state == "57P03" => refused += 1,
                    _ => {
                        unexpected += 1;
                        println!("PROBE-CONC iter={iter} event=unexpected id={id} reply={reply:?}");
                    }
                }
            }
        }
        let storm_ms = storm_start.elapsed().as_millis();
        let _ = stop_tx.send(true);
        let transitions = observer.await.unwrap_or(0);
        succeeded.sort_unstable();

        let mut first_follower = String::new();
        let mut last_leaders = [None; 3];
        let mut last_all_origins = [String::new(), String::new(), String::new()];
        for sample in 0..POST_SAMPLES {
            let t_ms = storm_start.elapsed().as_millis();
            let mut statuses = Vec::with_capacity(3);
            for &addr in &health_addrs {
                statuses.push(poll_status_addr(addr).await);
            }
            let cur_leaders = [
                statuses[0]["raft"]["leaderId"].as_u64(),
                statuses[1]["raft"]["leaderId"].as_u64(),
                statuses[2]["raft"]["leaderId"].as_u64(),
            ];
            let origins = [
                format_origin(&statuses[0]["forwarding"]["origin"]),
                format_origin(&statuses[1]["forwarding"]["origin"]),
                format_origin(&statuses[2]["forwarding"]["origin"]),
            ];
            let follower_origin = &origins[follower];
            if sample == 0 {
                first_follower = follower_origin.clone();
            }
            last_leaders = cur_leaders;
            println!(
                "PROBE-CONC iter={iter} t_ms={t_ms} event=origin_sample sample={sample} \
                 leaders={cur_leaders:?} follower={follower} follower_origin=({follower_origin}) \
                 n0=({}) n1=({}) n2=({})",
                origins[0], origins[1], origins[2]
            );
            last_all_origins = origins;
            if sample + 1 < POST_SAMPLES {
                sleep(Duration::from_millis(100)).await;
            }
        }

        let mut read_node = leader;
        let mut row_ids: Vec<u64> = Vec::new();
        let mut read_ok = false;
        for attempt in 0..12 {
            let candidate = (leader + attempt) % 3;
            let mut pg = cluster.pg(candidate).await;
            let reply = pg.query("SELECT id FROM h5_lane ORDER BY id").await;
            if reply.error.is_none() && !reply.closed {
                row_ids = reply
                    .rows
                    .iter()
                    .filter_map(|row| row.trim().parse::<u64>().ok())
                    .collect();
                read_node = candidate;
                read_ok = true;
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        let missing: Vec<u64> = succeeded
            .iter()
            .copied()
            .filter(|id| !row_ids.contains(id))
            .collect();
        let extra: Vec<u64> = row_ids
            .iter()
            .copied()
            .filter(|id| !succeeded.contains(id))
            .collect();
        let applied = [
            cluster.raft_state(0)["applied_normal_count"].as_u64(),
            cluster.raft_state(1)["applied_normal_count"].as_u64(),
            cluster.raft_state(2)["applied_normal_count"].as_u64(),
        ];
        let wal0 = cluster.wal(0);
        let wal1 = cluster.wal(1);
        let wal2 = cluster.wal(2);
        let wal_equal = wal0 == wal1 && wal1 == wal2;
        println!(
            "PROBE-CONC iter={iter} event=summary leader_before={leader} follower={follower} \
             leaders_after={last_leaders:?} transitions={transitions} storm_ms={storm_ms} \
             succeeded={} refused={refused} unexpected={unexpected} closed={closed_count} \
             first_origin=({first_follower}) last_origin=({}) \
             last_n0=({}) last_n1=({}) last_n2=({}) read_ok={read_ok} read_node={read_node} \
             rows_read={} rows_missing={missing:?} rows_extra={extra:?} \
             applied={applied:?} baseline={baseline_count} wal_equal={wal_equal}",
            succeeded.len(),
            last_all_origins[follower],
            last_all_origins[0],
            last_all_origins[1],
            last_all_origins[2],
            row_ids.len(),
        );
        drop(cluster);
    }
    println!("PROBE-CONC event=done iterations={ITERATIONS}");
}

/// H5 retention row, positive half (note §4 "Retention and bounded
/// decoding"): with the production snapshot arm on and a small log
/// threshold, the shipping binary builds snapshots and purges. The purge
/// drops only the covered prefix: every surviving retained entry is
/// byte-identical to its pre-purge value, the purge marker and the snapshot
/// selection are persisted, and a restart recovers through the snapshot
/// plus retained suffix with writes continuing.
#[tokio::test]
async fn shipping_snapshot_purge_preserves_the_retained_suffix_and_restart_recovers() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start_with_args(
        1,
        10_000,
        &[
            "--raft-snapshots=on",
            "--raft-snapshot-log-threshold=4",
            "--raft-snapshot-keep-logs=2",
            "--raft-snapshot-min-free-bytes=0",
        ],
    )
    .await;
    // H5fix (CI run 52627021778, left 2 / right 1 at the wal_generation
    // assert in applied_rows): cluster.seed() verifies replicas through the
    // offline WAL-replay helper, which asserts wal_generation == 1 ("Snapshots
    // are off in H2"). On this armed node the WAL rotates (generation 2) and
    // the applied prefix lives in the snapshot, so the offline replay cannot
    // reconstruct state from the live WAL suffix alone — the helper's
    // generation-1 contract does not hold here by product semantics, not by
    // bad luck. Seed through pgwire instead: the single node is the leader
    // and serves reads, and the WAL non-empty check is kept.
    let leader = cluster.leader(&[0]).await;
    let mut pg = cluster.pg(leader).await;
    // write() (not query()) retries the exact retryable 57P03
    // root-range-bootstrap-pending reply while the genesis bootstrap commit
    // is still landing (H3fix), exactly like cluster.seed() did.
    pg.write(
        "CREATE TABLE h2_items (id INT PRIMARY KEY, hits INT)",
        "CREATE TABLE",
    )
    .await;
    pg.write("INSERT INTO h2_items VALUES (1, 0)", "INSERT 0 1")
        .await;
    cluster.expect_rows(0, HITS, &["0"]).await;
    assert!(
        !cluster.wal(0).is_empty(),
        "missing initialized WAL on node 0"
    );
    cluster.wait_for_tls_fleet(&[0]).await;
    for hits in 1..=12u64 {
        pg.query(&format!("UPDATE h2_items SET hits = {hits} WHERE id = 1"))
            .await
            .expect_tag("UPDATE 1");
    }
    wait_clean_boundary(&cluster, 0).await;
    let before = cluster.raft_state(0);

    // Wait for an automatic purge (no force-purge knob exists on the
    // shipping binary; the armed snapshot policy drives it).
    timeout(Duration::from_secs(90), async {
        loop {
            if cluster.raft_state(0)["last_purged_log_id"].is_object() {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("armed snapshot policy never purged");
    let after = cluster.raft_state(0);

    let purged = after["last_purged_log_id"]["index"].as_u64().unwrap();
    assert!(purged > 0, "purge marker must cover a real prefix");
    assert!(
        after["current_snapshot"].is_object(),
        "purge requires a covering snapshot selection"
    );
    let mut survivors = 0usize;
    for (key, entry) in before["logs"].as_object().unwrap() {
        let index: u64 = key.parse().unwrap();
        if index > purged {
            assert_eq!(
                after["logs"].get(key.as_str()),
                Some(entry),
                "surviving retained entry {index} changed across the purge"
            );
            survivors += 1;
        } else {
            assert!(
                after["logs"].get(key.as_str()).is_none(),
                "covered entry {index} survived the purge"
            );
        }
    }
    assert!(survivors > 0, "purge must leave a retained suffix");

    // Restart recovers through the snapshot plus the retained suffix.
    cluster.restart(0, 10_000).await;
    cluster.leader(&[0]).await;
    cluster.expect_rows(0, HITS, &["12"]).await;
    let count = after["applied_normal_count"].as_u64().unwrap();
    cluster
        .pg(0)
        .await
        .query("UPDATE h2_items SET hits = 13 WHERE id = 1")
        .await
        .expect_tag("UPDATE 1");
    cluster.expect_rows(0, HITS, &["13"]).await;
    cluster.assert_record_count(&[0], count + 1);
}

/// H5 retention row, refusal half: offline edits that inject a purge marker
/// ahead of its snapshot selection, a gap in the required retained suffix,
/// or a wrong full last_applied ID must fail startup before any mutation —
/// non-zero exit, no pgwire announcement, and both input files
/// byte-unchanged (design §3.4 R1; raft.rs validate_persisted_state_matches_wal).
#[tokio::test]
async fn shipping_restart_refuses_purge_marker_gap_and_wrong_applied_id_before_mutation() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(1, 4_000).await;
    cluster.seed().await;
    cluster
        .pg(0)
        .await
        .query(FIRST_HIT)
        .await
        .expect_tag("UPDATE 1");
    wait_clean_boundary(&cluster, 0).await;
    cluster.nodes[0].shutdown();
    let meta_path = cluster.store_path(0, "raft-state.json");
    let wal_path = cluster.store_path(0, "commit.wal");
    let original_meta = fs::read(&meta_path).unwrap();
    let original_wal = fs::read(&wal_path).unwrap();
    let baseline: Value = serde_json::from_slice(&original_meta).unwrap();
    let applied = baseline["last_applied"]["index"].as_u64().unwrap();

    // Purge marker with no covering selection: the earliest validation
    // check refuses it (raft.rs "has purge marker ... ahead of its
    // snapshot selection").
    let mut state = baseline.clone();
    state["last_purged_log_id"] = json!({
        "leader_id": state["last_applied"]["leader_id"].clone(),
        "index": applied + 1000,
    });
    write_state(&meta_path, &state);
    expect_refused_restart(
        &cluster,
        0,
        "has purge marker",
        &meta_path,
        &wal_path,
        &fs::read(&meta_path).unwrap(),
        &original_wal,
    );

    // Gap in the required retained suffix: remove a middle non-Normal
    // entry (genesis blank/membership carry no WAL frame, so the WAL
    // cross-check is untouched and the contiguity check fires).
    fs::write(&meta_path, &original_meta).unwrap();
    fs::write(&wal_path, &original_wal).unwrap();
    let mut state = baseline.clone();
    let mut entries: Vec<(u64, Value)> = state["logs"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, entry)| (key.parse::<u64>().unwrap(), entry.clone()))
        .collect();
    entries.sort_by_key(|(index, _)| *index);
    let first = entries.first().unwrap().0;
    let gap = entries
        .iter()
        .find(|(index, entry)| {
            *index > first
                && *index < applied
                && !(entry["payload"].is_object() && entry["payload"].get("Normal").is_some())
        })
        .map(|(index, _)| *index)
        .expect("genesis must retain a middle non-Normal entry");
    assert!(
        state["logs"]
            .as_object_mut()
            .unwrap()
            .remove(&gap.to_string())
            .is_some()
    );
    write_state(&meta_path, &state);
    expect_refused_restart(
        &cluster,
        0,
        "root range raft state",
        &meta_path,
        &wal_path,
        &fs::read(&meta_path).unwrap(),
        &original_wal,
    );

    // Wrong full last_applied ID: same index, wrong leader term (the
    // internal recovery_requires_initial_entry_exact_applied_id_and_v2_rejections
    // constructs the same shape).
    fs::write(&meta_path, &original_meta).unwrap();
    fs::write(&wal_path, &original_wal).unwrap();
    let mut state = baseline.clone();
    let term = state["last_applied"]["leader_id"]["term"].as_u64().unwrap();
    state["last_applied"]["leader_id"]["term"] = json!(term + 1);
    write_state(&meta_path, &state);
    expect_refused_restart(
        &cluster,
        0,
        "root range raft state",
        &meta_path,
        &wal_path,
        &fs::read(&meta_path).unwrap(),
        &original_wal,
    );

    // Restored inputs recover cleanly.
    fs::write(&meta_path, &original_meta).unwrap();
    fs::write(&wal_path, &original_wal).unwrap();
    cluster.restart(0, 4_000).await;
    cluster.leader(&[0]).await;
    cluster.expect_rows(0, HITS, &["1"]).await;
    assert_eq!(cluster.wal(0), original_wal);
}

/// H5 bounded-decoding row (note §4): frame fields inside the verified
/// prefix W are injected offline and startup must refuse before allocation
/// from the bad field, before the CRC check, and before any mutation. The
/// retained verifier checks boundary, v2 size and count before decoding and
/// checks the CRC last (wal.rs verify_group), so each injection fires its
/// own diagnostic with the input files byte-unchanged. Oversized legacy
/// lengths are a STOP (v1 frames are deliberately not subject to the v2 cap).
#[tokio::test]
async fn shipping_bounded_decoding_refuses_bad_frame_fields_before_mutation() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(1, 4_000).await;
    cluster.seed().await;
    cluster
        .pg(0)
        .await
        .query(FIRST_HIT)
        .await
        .expect_tag("UPDATE 1");
    // A guaranteed-large frame for the nesting injection below.
    cluster
        .pg(0)
        .await
        .query("CREATE TABLE h5_frames (id INT PRIMARY KEY, payload TEXT)")
        .await
        .expect_tag("CREATE TABLE");
    cluster
        .pg(0)
        .await
        .query(&format!(
            "INSERT INTO h5_frames VALUES (1, '{}')",
            "x".repeat(1024)
        ))
        .await
        .expect_tag("INSERT 0 1");
    wait_clean_boundary(&cluster, 0).await;
    cluster.nodes[0].shutdown();
    let meta_path = cluster.store_path(0, "raft-state.json");
    let wal_path = cluster.store_path(0, "commit.wal");
    let original_meta = fs::read(&meta_path).unwrap();
    let original_wal = fs::read(&wal_path).unwrap();

    // Frame 0 layout sanity: magic, v2 version, count word.
    assert_eq!(&original_wal[0..4], b"ODW1");
    assert_eq!(
        u16::from_le_bytes(original_wal[4..6].try_into().unwrap()),
        2,
        "group frames must be v2"
    );
    assert!(u32::from_le_bytes(original_wal[16..20].try_into().unwrap()) >= 1);

    // Overflowing frame length: the boundary check fires before the CRC.
    let mut corrupt = original_wal.clone();
    corrupt[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    fs::write(&wal_path, &corrupt).unwrap();
    expect_refused_restart(
        &cluster,
        0,
        "frame crosses prefix boundary",
        &meta_path,
        &wal_path,
        &original_meta,
        &corrupt,
    );

    // Undersized v2 payload (shorter than the count word).
    fs::write(&wal_path, &original_wal).unwrap();
    let mut corrupt = original_wal.clone();
    corrupt[8..12].copy_from_slice(&2u32.to_le_bytes());
    fs::write(&wal_path, &corrupt).unwrap();
    expect_refused_restart(
        &cluster,
        0,
        "invalid v2 frame size",
        &meta_path,
        &wal_path,
        &original_meta,
        &corrupt,
    );

    // Count word that disagrees with the retained group.
    fs::write(&wal_path, &original_wal).unwrap();
    let mut corrupt = original_wal.clone();
    corrupt[16..20].copy_from_slice(&u32::MAX.to_le_bytes());
    fs::write(&wal_path, &corrupt).unwrap();
    expect_refused_restart(
        &cluster,
        0,
        "v2 frame count differs from retained group",
        &meta_path,
        &wal_path,
        &original_meta,
        &corrupt,
    );

    // Nested values inside W: deep nesting past the count word fails the
    // streaming decode before the CRC check (operation label asserted,
    // serde wording is not pinned). The walk finds a frame with enough
    // payload (the seeded TEXT row guarantees one).
    fs::write(&wal_path, &original_wal).unwrap();
    let mut offset = 0usize;
    let mut target = None;
    while offset + 16 <= original_wal.len() {
        let len =
            u32::from_le_bytes(original_wal[offset + 8..offset + 12].try_into().unwrap()) as usize;
        if len >= 4 + 300 {
            target = Some(offset);
            break;
        }
        offset += 16 + len;
    }
    let target = target.expect("no frame large enough for the nesting injection");
    let mut corrupt = original_wal.clone();
    for (index, byte) in corrupt[target + 20..target + 20 + 300]
        .iter_mut()
        .enumerate()
    {
        *byte = if index < 150 { b'[' } else { b']' };
    }
    fs::write(&wal_path, &corrupt).unwrap();
    expect_refused_restart(
        &cluster,
        0,
        "verify WAL prefix",
        &meta_path,
        &wal_path,
        &original_meta,
        &corrupt,
    );

    // Restored inputs recover cleanly.
    fs::write(&wal_path, &original_wal).unwrap();
    cluster.restart(0, 4_000).await;
    cluster.leader(&[0]).await;
    cluster.expect_rows(0, HITS, &["1"]).await;
    assert_eq!(cluster.wal(0), original_wal);
}

/// H5 ID overflow row (note §4): tails seeded offline at the representable
/// limits. The last fitting range stamps and commits (tx_id = ts =
/// u64::MAX); the next write fences 22003 on the TX endpoint with log, WAL
/// and applied count unchanged. Separately, a tail with ts at u64::MAX and
/// a fitting tx_id fences 22003 on the timestamp endpoint alone. Reads
/// keep serving after each fence, and restored inputs recover cleanly.
#[tokio::test]
async fn shipping_id_overflow_fences_tx_and_timestamp_at_the_representable_limit() {
    if !shipping_release_requested() {
        return;
    }
    let _serial = RELEASE_SCENARIO.lock().await;
    let mut cluster = Cluster::start(1, 4_000).await;
    cluster.seed().await;
    cluster
        .pg(0)
        .await
        .query(FIRST_HIT)
        .await
        .expect_tag("UPDATE 1");
    wait_clean_boundary(&cluster, 0).await;
    cluster.nodes[0].shutdown();
    let meta_path = cluster.store_path(0, "raft-state.json");
    let wal_path = cluster.store_path(0, "commit.wal");
    let original_meta = fs::read(&meta_path).unwrap();
    let original_wal = fs::read(&wal_path).unwrap();

    // Phase TX: tail (MAX-1, MAX-1). The last fitting range stamps
    // (MAX, MAX) and commits; the next write overflows the TX endpoint.
    seed_applied_tail(&cluster, 0, Some(u64::MAX - 1), Some(u64::MAX - 1)).await;
    cluster.restart(0, 4_000).await;
    cluster.leader(&[0]).await;
    let mut pg = cluster.pg(0).await;
    pg.query("UPDATE h2_items SET hits = 2 WHERE id = 1")
        .await
        .expect_tag("UPDATE 1");
    let state = cluster.raft_state(0);
    let applied = state["last_applied"]["index"].as_u64().unwrap();
    let stamped = &state["logs"][applied.to_string()]["payload"]["Normal"]["records"][0];
    assert_eq!(stamped["tx_id"], json!(u64::MAX), "last fitting tx_id");
    assert_eq!(stamped["ts"], json!(u64::MAX), "last fitting ts");
    let before_logs = state["logs"].clone();
    let before_wal = cluster.wal(0);
    let before_count = state["applied_normal_count"].as_u64().unwrap();
    let reply = pg.query("UPDATE h2_items SET hits = 3 WHERE id = 1").await;
    reply.expect_state("22003");
    assert!(
        reply.message.as_deref().is_some_and(|m| {
            m.contains("tx_id allocation overflow at tail") && m.contains("18446744073709551615")
        }),
        "{reply:?}"
    );
    assert_eq!(cluster.raft_state(0)["logs"], before_logs);
    assert_eq!(cluster.wal(0), before_wal);
    assert_eq!(
        cluster.raft_state(0)["applied_normal_count"].as_u64(),
        Some(before_count)
    );
    cluster.expect_rows(0, HITS, &["2"]).await;
    cluster.nodes[0].shutdown();

    // Phase TS: tail (original tx_id, MAX). The TX endpoint fits; only the
    // timestamp endpoint overflows.
    fs::write(&meta_path, &original_meta).unwrap();
    fs::write(&wal_path, &original_wal).unwrap();
    seed_applied_tail(&cluster, 0, None, Some(u64::MAX)).await;
    cluster.restart(0, 4_000).await;
    cluster.leader(&[0]).await;
    let mut pg = cluster.pg(0).await;
    let before_logs = cluster.raft_state(0)["logs"].clone();
    let before_wal = cluster.wal(0);
    let before_count = cluster.raft_state(0)["applied_normal_count"]
        .as_u64()
        .unwrap();
    let reply = pg.query("UPDATE h2_items SET hits = 2 WHERE id = 1").await;
    reply.expect_state("22003");
    assert!(
        reply.message.as_deref().is_some_and(|m| {
            m.contains("timestamp allocation overflow at tail")
                && m.contains("18446744073709551615")
        }),
        "{reply:?}"
    );
    assert_eq!(cluster.raft_state(0)["logs"], before_logs);
    assert_eq!(cluster.wal(0), before_wal);
    assert_eq!(
        cluster.raft_state(0)["applied_normal_count"].as_u64(),
        Some(before_count)
    );
    cluster.expect_rows(0, HITS, &["1"]).await;
    cluster.nodes[0].shutdown();

    // Restored inputs recover cleanly.
    fs::write(&meta_path, &original_meta).unwrap();
    fs::write(&wal_path, &original_wal).unwrap();
    cluster.restart(0, 4_000).await;
    cluster.leader(&[0]).await;
    cluster.expect_rows(0, HITS, &["1"]).await;
    assert_eq!(cluster.wal(0), original_wal);
}
