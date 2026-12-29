#![cfg(target_os = "linux")]

use std::{
    fs::{self, File, OpenOptions, Permissions},
    io::{ErrorKind, Write},
    net::{SocketAddr, TcpListener},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, Datelike, TimeDelta, Utc};
use ring::{
    digest, hmac, pbkdf2,
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, sleep, timeout},
};

const DDL: &[u8] = b"CREATE TABLE bootstrap_probe (id BIGINT PRIMARY KEY)\0";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
const IO_TIMEOUT: Duration = Duration::from_secs(3);
const POLL_INTERVAL: Duration = Duration::from_millis(5);

// This test certificate encoder follows opendb-consensus's peer_tls::test_x509.
fn der(tag: u8, body: &[u8]) -> Vec<u8> {
    let len = u16::try_from(body.len()).expect("test DER element fits in two length bytes");
    let [high, low] = len.to_be_bytes();
    let mut result = match len {
        0..=127 => vec![tag, low],
        128..=255 => vec![tag, 0x81, low],
        _ => vec![tag, 0x82, high, low],
    };
    result.extend_from_slice(body);
    result
}

fn sequence(parts: &[&[u8]]) -> Vec<u8> {
    der(0x30, &parts.concat())
}

fn name(common_name: &str) -> Vec<u8> {
    let common_name_oid = der(0x06, &[0x55, 0x04, 0x03]);
    let attribute = sequence(&[&common_name_oid, &der(0x0c, common_name.as_bytes())]);
    sequence(&[&der(0x31, &attribute)])
}

fn certificate_time(time: DateTime<Utc>) -> Vec<u8> {
    if (1950..2050).contains(&time.year()) {
        der(0x17, time.format("%y%m%d%H%M%SZ").to_string().as_bytes())
    } else {
        der(0x18, time.format("%Y%m%d%H%M%SZ").to_string().as_bytes())
    }
}

fn extension(id: u8, critical: bool, value: &[u8]) -> Vec<u8> {
    let oid = der(0x06, &[0x55, 0x1d, id]);
    let value = der(0x04, value);
    if critical {
        sequence(&[&oid, &[0x01, 0x01, 0xff], &value])
    } else {
        sequence(&[&oid, &value])
    }
}

fn bit_string(bytes: &[u8]) -> Vec<u8> {
    der(0x03, &[&[0][..], bytes].concat())
}

fn issue_certificate(
    subject: &str,
    issuer: &str,
    serial: u8,
    validity: &[u8],
    subject_key: &EcdsaKeyPair,
    issuer_key: &EcdsaKeyPair,
    extensions: &[&[u8]],
) -> Vec<u8> {
    assert!(
        (1..128).contains(&serial),
        "positive single-byte DER serial"
    );
    let ecdsa_sha256 = sequence(&[&der(0x06, &[0x2a, 0x86, 0x48, 0xce, 0x3d, 4, 3, 2])]);
    let ec_public_key = der(0x06, &[0x2a, 0x86, 0x48, 0xce, 0x3d, 2, 1]);
    let prime256v1 = der(0x06, &[0x2a, 0x86, 0x48, 0xce, 0x3d, 3, 1, 7]);
    let spki = sequence(&[
        &sequence(&[&ec_public_key, &prime256v1]),
        &bit_string(subject_key.public_key().as_ref()),
    ]);
    let tbs = sequence(&[
        &der(0xa0, &[0x02, 0x01, 0x02]), // X.509 version 3.
        &der(0x02, &[serial]),
        &ecdsa_sha256,
        &name(issuer),
        validity,
        &name(subject),
        &spki,
        &der(0xa3, &sequence(extensions)),
    ]);
    let signature = issuer_key.sign(&SystemRandom::new(), &tbs).unwrap();
    sequence(&[&tbs, &ecdsa_sha256, &bit_string(signature.as_ref())])
}

fn generate_key() -> (ring::pkcs8::Document, EcdsaKeyPair) {
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng).unwrap();
    let key =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8.as_ref(), &rng).unwrap();
    (pkcs8, key)
}

fn pem(label: &str, bytes: &[u8]) -> String {
    let mut result = format!("-----BEGIN {label}-----\n");
    for line in STANDARD.encode(bytes).as_bytes().chunks(64) {
        result.push_str(std::str::from_utf8(line).unwrap());
        result.push('\n');
    }
    result.push_str(&format!("-----END {label}-----\n"));
    result
}

fn write_tls(dir: &Path, voters: usize) {
    const CA_NAME: &str = "bootstrap-test-ca";
    let (_, ca_key) = generate_key();
    let now = Utc::now();
    let not_before = certificate_time(now - TimeDelta::minutes(1));
    let validity = |days| sequence(&[&not_before, &certificate_time(now + TimeDelta::days(days))]);
    let ca = issue_certificate(
        CA_NAME,
        CA_NAME,
        1,
        &validity(365),
        &ca_key,
        &ca_key,
        &[
            &extension(19, true, &sequence(&[&[0x01, 0x01, 0xff]])), // CA:TRUE.
            &extension(15, true, &der(0x03, &[2, 0x04])),            // keyCertSign.
        ],
    );
    fs::write(dir.join("ca.pem"), pem("CERTIFICATE", &ca)).unwrap();

    let leaf_validity = validity(7);
    let server_auth = der(0x06, &[0x2b, 6, 1, 5, 5, 7, 3, 1]);
    let client_auth = der(0x06, &[0x2b, 6, 1, 5, 5, 7, 3, 2]);
    for id in 0..voters {
        let (pkcs8, key) = generate_key();
        let uri = format!("opendb://bootstrap-test/node/{id}");
        let leaf = issue_certificate(
            &format!("node-{id}"),
            CA_NAME,
            u8::try_from(id + 2).unwrap(),
            &leaf_validity,
            &key,
            &ca_key,
            &[
                &extension(19, true, &sequence(&[])),         // CA:FALSE.
                &extension(15, true, &der(0x03, &[7, 0x80])), // digitalSignature.
                &extension(37, false, &sequence(&[&server_auth, &client_auth])),
                &extension(17, false, &sequence(&[&der(0x86, uri.as_bytes())])),
            ],
        );
        fs::write(
            dir.join(format!("node-{id}.pem")),
            pem("CERTIFICATE", &leaf),
        )
        .unwrap();
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dir.join(format!("node-{id}-key.pem")))
            .unwrap()
            .write_all(pem("PRIVATE KEY", pkcs8.as_ref()).as_bytes())
            .unwrap();
    }
}

struct TestLogin {
    client_key: hmac::Tag,
    server_key: hmac::Tag,
}

fn sign(key: &[u8], message: &[u8]) -> hmac::Tag {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), message)
}

impl TestLogin {
    fn create(dir: &Path) -> Self {
        const SALT: [u8; 16] = [7; 16];
        const ITERATIONS: u32 = 4096;
        let mut salted = [0; 32];
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            ITERATIONS.try_into().unwrap(),
            &SALT,
            b"bootstrap-readiness-fixture",
            &mut salted,
        );
        let client_key = sign(&salted, b"Client Key");
        let server_key = sign(&salted, b"Server Key");
        let stored_key = digest::digest(&digest::SHA256, client_key.as_ref());
        let verifier = format!(
            "SCRAM-SHA-256${ITERATIONS}:{}${}:{}",
            STANDARD.encode(SALT),
            STANDARD.encode(stored_key),
            STANDARD.encode(server_key.as_ref())
        );
        let file = dir.join("verifiers.json");
        fs::write(
            &file,
            json!({
                "iterations": ITERATIONS,
                "dummy_key": STANDARD.encode([9_u8; 32]),
                "users": [{"user": "alice", "verifier": verifier}],
            })
            .to_string(),
        )
        .unwrap();
        fs::set_permissions(file, Permissions::from_mode(0o600)).unwrap();
        Self {
            client_key,
            server_key,
        }
    }
}

struct Pg(TcpStream);

impl Pg {
    async fn connect(addr: SocketAddr, login: &TestLogin) -> Self {
        timeout(STARTUP_TIMEOUT, async {
            let mut pg = loop {
                match TcpStream::connect(addr).await {
                    Ok(stream) => break Self(stream),
                    Err(err) if err.kind() == ErrorKind::ConnectionRefused => {
                        sleep(POLL_INTERVAL).await;
                    }
                    Err(err) => panic!("connect pgwire at {addr}: {err}"),
                }
            };
            pg.0.set_nodelay(true).unwrap();
            let startup = b"\0\x03\0\0user\0alice\0database\0opendb\0\0";
            pg.0.write_u32((startup.len() + 4) as u32).await.unwrap();
            pg.0.write_all(startup).await.unwrap();
            pg.authenticate(login).await;
            pg
        })
        .await
        .unwrap_or_else(|_| panic!("pgwire startup deadline at {addr}"))
    }

    async fn send(&mut self, tag: u8, payload: &[u8]) {
        self.0.write_u8(tag).await.unwrap();
        self.0.write_u32((payload.len() + 4) as u32).await.unwrap();
        self.0.write_all(payload).await.unwrap();
    }

    async fn frame(&mut self) -> (u8, Vec<u8>) {
        let tag = self.0.read_u8().await.expect("pgwire response tag");
        let len = self.0.read_u32().await.unwrap();
        assert!((4..=65536).contains(&len), "pgwire frame length {len}");
        let mut payload = vec![0; len as usize - 4];
        self.0.read_exact(&mut payload).await.unwrap();
        (tag, payload)
    }

    async fn auth_frame(&mut self, kind: u32) -> Vec<u8> {
        let (tag, payload) = self.frame().await;
        assert_eq!(tag, b'R', "{}", String::from_utf8_lossy(&payload));
        assert!(payload.starts_with(&kind.to_be_bytes()), "{payload:?}");
        payload[4..].to_vec()
    }

    async fn authenticate(&mut self, login: &TestLogin) {
        assert!(self.auth_frame(10).await.starts_with(b"SCRAM-SHA-256\0"));
        let first_bare = "n=alice,r=bootstrap-test-client-nonce";
        let first = format!("n,,{first_bare}");
        let mut initial = b"SCRAM-SHA-256\0".to_vec();
        initial.extend_from_slice(&(first.len() as u32).to_be_bytes());
        initial.extend_from_slice(first.as_bytes());
        self.send(b'p', &initial).await;
        let challenge = String::from_utf8(self.auth_frame(11).await).unwrap();
        let nonce = challenge
            .strip_prefix("r=")
            .unwrap()
            .split(',')
            .next()
            .unwrap();
        let final_bare = format!("c=biws,r={nonce}");
        let transcript = format!("{first_bare},{challenge},{final_bare}");
        let stored_key = digest::digest(&digest::SHA256, login.client_key.as_ref());
        let signature = sign(stored_key.as_ref(), transcript.as_bytes());
        let proof: Vec<_> = login
            .client_key
            .as_ref()
            .iter()
            .zip(signature.as_ref())
            .map(|(&key, &byte)| key ^ byte)
            .collect();
        self.send(
            b'p',
            format!("{final_bare},p={}", STANDARD.encode(proof)).as_bytes(),
        )
        .await;
        let server_proof = sign(login.server_key.as_ref(), transcript.as_bytes());
        assert_eq!(
            self.auth_frame(12).await,
            format!("v={}", STANDARD.encode(server_proof.as_ref())).into_bytes()
        );
        assert!(self.auth_frame(0).await.is_empty());
        loop {
            let (tag, payload) = self.frame().await;
            assert_ne!(tag, b'E', "{}", String::from_utf8_lossy(&payload));
            if tag == b'Z' {
                break;
            }
        }
    }

    async fn create_table(&mut self) -> Result<String, (String, String)> {
        timeout(IO_TIMEOUT, async {
            self.send(b'Q', DDL).await;
            let mut result = None;
            loop {
                let (tag, payload) = self.frame().await;
                match tag {
                    b'C' => {
                        let command = payload.strip_suffix(b"\0").unwrap();
                        result = Some(Ok(String::from_utf8_lossy(command).into_owned()));
                    }
                    b'E' => {
                        let field = |key| {
                            payload
                                .split(|&byte| byte == 0)
                                .find_map(|field| field.strip_prefix(&[key]))
                                .map(|value| String::from_utf8_lossy(value).into_owned())
                                .unwrap()
                        };
                        result = Some(Err((field(b'C'), field(b'M'))));
                    }
                    b'Z' => return result.expect("DDL command or error before ReadyForQuery"),
                    _ => {}
                }
            }
        })
        .await
        .expect("DDL response deadline")
    }
}

struct Node {
    child: Option<Child>,
    id: usize,
    data: PathBuf,
    peer: SocketAddr,
    pgwire: SocketAddr,
    health: SocketAddr,
}

impl Node {
    fn start(&mut self, dir: &Path, peers: &str) {
        assert!(self.child.is_none());
        let log = File::create(self.data.with_extension("log")).unwrap();
        self.child = Some(
            Command::new(env!("CARGO_BIN_EXE_opendb-node"))
                .env_clear()
                .env("RUST_LOG", "info")
                .env("TOKIO_WORKER_THREADS", "2")
                .env("OPENDB_NOT_LEADER_RETRY_MS", "0")
                .current_dir(dir)
                .args([
                    format!("--node-id={}", self.id),
                    format!("--data-dir={}", self.data.display()),
                    format!("--pgwire-addr={}", self.pgwire),
                    format!("--health-addr={}", self.health),
                    "--admin-addr=127.0.0.1:0".to_owned(),
                    format!("--internal-addr={}", self.peer),
                    format!("--initial-peers={peers}"),
                    "--pgwire-verifier-file=verifiers.json".to_owned(),
                    "--peer-tls-mode=strict".to_owned(),
                    "--cluster-name=bootstrap-test".to_owned(),
                    format!("--peer-tls-cert=./node-{}.pem", self.id),
                    format!("--peer-tls-key=./node-{}-key.pem", self.id),
                    "--peer-tls-ca=./ca.pem".to_owned(),
                ])
                .stdout(Stdio::from(log.try_clone().unwrap()))
                .stderr(Stdio::from(log))
                .spawn()
                .expect("spawn opendb-node"),
        );
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            child.wait().expect("reap opendb-node");
        }
    }

    fn raft_state(&self) -> Value {
        let path = self.data.join("root-range/raft-state.json");
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).expect("decode durable Raft state"),
            Err(error) if error.kind() == ErrorKind::NotFound => Value::Null,
            Err(error) => panic!("read {}: {error}", path.display()),
        }
    }

    fn assert_unbootstrapped(&self) {
        let state = self.raft_state();
        assert_eq!(
            state["applied_normal_count"], 0,
            "node {}: {state}",
            self.id
        );
        assert_eq!(
            state["committed"], state["last_applied"],
            "node {} has a committed entry awaiting apply",
            self.id
        );
    }

    fn elected_term(&self) -> Option<u64> {
        let state = self.raft_state();
        let leader = &state["last_applied"]["leader_id"];
        (state["vote"]["committed"] == true
            && state["vote"]["leader_id"] == *leader
            && leader["node_id"] == self.id)
            .then(|| leader["term"].as_u64())
            .flatten()
    }

    async fn descriptor_known(&self) -> bool {
        timeout(IO_TIMEOUT, async {
            let mut stream = TcpStream::connect(self.health).await.unwrap();
            stream
                .write_all(b"GET /status HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            let (_, body) = response.split_once("\r\n\r\n").unwrap();
            let status: Value = serde_json::from_str(body).unwrap();
            status["rootDescriptorKnown"] == true
        })
        .await
        .expect("health response deadline")
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.stop();
        if std::thread::panicking()
            && let Ok(log) = fs::read_to_string(self.data.with_extension("log"))
        {
            eprintln!("node {} log:\n{log}", self.id);
        }
    }
}

struct Cluster {
    nodes: Vec<Node>,
    dir: tempfile::TempDir,
    peers: String,
    login: TestLogin,
}

impl Cluster {
    fn start(voters: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        write_tls(dir.path(), voters);
        let login = TestLogin::create(dir.path());
        let reserve = || TcpListener::bind("127.0.0.1:0").unwrap();
        let ports: Vec<_> = (0..voters)
            .map(|_| (reserve(), reserve(), reserve()))
            .collect();
        let mut nodes: Vec<_> = ports
            .iter()
            .enumerate()
            .map(|(id, (peer, pgwire, health))| Node {
                child: None,
                id,
                data: dir.path().join(format!("data-{id}")),
                peer: peer.local_addr().unwrap(),
                pgwire: pgwire.local_addr().unwrap(),
                health: health.local_addr().unwrap(),
            })
            .collect();
        let peers = nodes
            .iter()
            .map(|node| format!("{}={}", node.id, node.peer))
            .collect::<Vec<_>>()
            .join(",");
        for (node, listeners) in nodes.iter_mut().zip(ports) {
            drop(listeners);
            node.start(dir.path(), &peers);
        }
        Self {
            nodes,
            dir,
            peers,
            login,
        }
    }

    async fn leader_after(&self, term: u64) -> (usize, u64) {
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        loop {
            for node in self.nodes.iter().filter(|node| node.child.is_some()) {
                if let Some(elected) = node.elected_term().filter(|&elected| elected > term) {
                    return (node.id, elected);
                }
            }
            assert!(
                Instant::now() < deadline,
                "no elected leader after term {term}"
            );
            sleep(POLL_INTERVAL).await;
        }
    }

    async fn pg(&self, id: usize) -> Pg {
        Pg::connect(self.nodes[id].pgwire, &self.login).await
    }

    async fn check_write(&self, id: usize, mut pg: Pg) {
        let node = &self.nodes[id];
        node.assert_unbootstrapped();
        let early = pg.create_table().await;
        assert!(
            matches!(&early, Err((code, _)) if code == "57P03"),
            "node {id} must refuse the first CREATE TABLE with 57P03, got {early:?}"
        );
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        while !node.descriptor_known().await {
            assert!(
                Instant::now() < deadline,
                "node {id} did not finish bootstrap"
            );
            sleep(POLL_INTERVAL).await;
        }
        assert_eq!(pg.create_table().await, Ok("CREATE TABLE".into()));
    }
}

#[tokio::test]
async fn first_start_refuses_ddl_until_bootstrap() {
    let cluster = Cluster::start(1);
    let pg = cluster.pg(0).await;
    let (leader, _) = cluster.leader_after(0).await;
    cluster.check_write(leader, pg).await;
}

#[tokio::test]
async fn restart_before_bootstrap_refuses_ddl_until_bootstrap() {
    let mut cluster = Cluster::start(1);
    let (leader, term) = cluster.leader_after(0).await;
    cluster.nodes[leader].stop();
    cluster.nodes[leader].assert_unbootstrapped();
    cluster.nodes[leader].start(cluster.dir.path(), &cluster.peers);
    let pg = cluster.pg(leader).await;
    cluster.leader_after(term).await;
    cluster.check_write(leader, pg).await;
}

#[tokio::test]
async fn successor_before_bootstrap_refuses_ddl_until_bootstrap() {
    let mut cluster = Cluster::start(3);
    let (leader, term) = cluster.leader_after(0).await;
    cluster.nodes[leader].stop();
    cluster.nodes[leader].assert_unbootstrapped();
    let (successor, _) = cluster.leader_after(term).await;
    assert_ne!(leader, successor);
    let pg = cluster.pg(successor).await;
    cluster.check_write(successor, pg).await;
}
