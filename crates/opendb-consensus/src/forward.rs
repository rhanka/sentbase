//! Dedicated forward ingress and follower client (design §3.7, §3.10).
//!
//! This module exists only in `test-forward-auth` fixture builds until
//! ODB-RAFT-11 provides production peer authentication. The fixture
//! authenticator is the configured member set: a connection must open
//! with `Hello{node_id}` naming a current member before it gets a slot,
//! the leader records its Hello receipt time (the budget anchor `t_h`),
//! and every unit's declared origin is verified against that
//! authenticated peer before dispatch. Responses are accepted only on
//! the same connection with the matching request ID.
//!
//! Wire framing is a fixed 13-byte header (version, body length, `S`/`D`
//! budget milliseconds) followed by one JSON body. Header length and
//! budgets are checked before the body is allocated, and every stage
//! (handshake, framing, decode, execution, response write) carries its
//! own bound so a stalled or saturating forward cannot starve raft
//! replication, which uses a separate ingress.

use crate::not_leader_retry::clamp_remote_budgets;
use opendb_common::{OpenDbError, OpenDbResult};
use std::{
    collections::HashSet, future::Future, net::SocketAddr, pin::Pin, sync::Arc, time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::Instant,
};

pub const FORWARD_FRAME_VERSION: u8 = 1;
// Keep Hello readable by v1 peers so version mismatch is definite before SQL
// is sent. A missing capability identifies the legacy unit protocol.
const FORWARD_UNIT_VERSION: u8 = 2;
const FRAME_HEADER_LEN: usize = 13;
const MAX_PENDING_HANDSHAKES: usize = 32;
const MAX_HELLO_LEN: usize = 128;
const MAX_DECODERS: usize = 4;
/// Complete forward request cap (design §3.5/§3.7).
pub const MAX_FORWARD_REQUEST_LEN: usize = 4 * 1024 * 1024;
/// Complete forward response cap (design §3.5).
pub const MAX_FORWARD_RESPONSE_LEN: usize = 4 * 1024 * 1024;
/// Pending handshake bound handled per connection task; the accept loop
/// also caps concurrent slots before Hello (design §3.10).
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
const FRAME_READ_TIMEOUT: Duration = Duration::from_secs(5);
const RESPONSE_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// Forward slots admitted before Hello completes (design §3.10).
pub const MAX_FORWARD_SLOTS: usize = 16;
/// Maximum statements in one forwarded unit (design §3.5).
pub const MAX_FORWARD_STATEMENTS: usize = 128;

pub use crate::write_unit::{ForwardOutcome, ForwardResult, ForwardStatement, UnitMode, WriteUnit};

/// Handler input after authentication, origin verification and budget
/// clamping at the leader.
#[derive(Clone, Debug)]
pub struct ForwardEnvelope {
    pub origin_node_id: u64,
    pub clock_micros: i64,
    pub mode: UnitMode,
    pub statements: Vec<ForwardStatement>,
    pub expect: Option<Vec<ForwardResult>>,
    pub implicit: bool,
    pub submission_deadline: Instant,
    pub outcome_deadline: Instant,
}

pub type ForwardHandlerFuture = Pin<Box<dyn Future<Output = ForwardOutcome> + Send>>;
/// The node handler executes the unit locally (design §3.7); consensus
/// owns only framing and authentication-facing plumbing.
pub type ForwardHandler = Arc<dyn Fn(ForwardEnvelope) -> ForwardHandlerFuture + Send + Sync>;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ClientMessage {
    Hello {
        node_id: u64,
        #[serde(default)]
        unit_version: Option<u8>,
    },
    Unit {
        request_id: u64,
        origin_node_id: u64,
        unit: WriteUnit,
    },
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ServerMessage {
    HelloAck {
        node_id: u64,
        #[serde(default)]
        unit_version: Option<u8>,
    },
    IncompatibleVersion {
        unit_version: u8,
    },
    Outcome {
        request_id: u64,
        outcome: ForwardOutcome,
    },
}

struct FrameHeader {
    submission_ms: u32,
    deadline_ms: u32,
}

async fn write_frame(
    stream: &mut TcpStream,
    submission_ms: u32,
    deadline_ms: u32,
    payload: &[u8],
    cap: usize,
) -> OpenDbResult<()> {
    if payload.len() > cap {
        return Err(OpenDbError::InvalidInput(format!(
            "forward frame payload {} exceeds cap {cap}",
            payload.len()
        )));
    }
    let body_len = u32::try_from(payload.len())
        .map_err(|_| OpenDbError::InvalidInput("forward frame payload too large".to_owned()))?;
    let mut header = [0; FRAME_HEADER_LEN];
    header[0] = FORWARD_FRAME_VERSION;
    header[1..5].copy_from_slice(&body_len.to_be_bytes());
    header[5..9].copy_from_slice(&submission_ms.to_be_bytes());
    header[9..].copy_from_slice(&deadline_ms.to_be_bytes());
    stream
        .write_all(&header)
        .await
        .map_err(|err| OpenDbError::Storage(format!("write forward frame header: {err}")))?;
    stream
        .write_all(payload)
        .await
        .map_err(|err| OpenDbError::Storage(format!("write forward frame: {err}")))?;
    stream
        .flush()
        .await
        .map_err(|err| OpenDbError::Storage(format!("flush forward frame: {err}")))
}

async fn read_frame(
    stream: &mut TcpStream,
    cap: usize,
    timeout: Duration,
) -> OpenDbResult<(FrameHeader, Vec<u8>)> {
    read_frame_until(stream, cap, Instant::now() + timeout, |_| Ok(None)).await
}

async fn read_frame_until(
    stream: &mut TcpStream,
    cap: usize,
    stage_deadline: Instant,
    submission: impl FnOnce(&FrameHeader) -> OpenDbResult<Option<Instant>>,
) -> OpenDbResult<(FrameHeader, Vec<u8>)> {
    let timeout_error = || OpenDbError::Busy("forward frame deadline expired".to_owned());
    let mut bytes = [0_u8; FRAME_HEADER_LEN];
    tokio::time::timeout_at(stage_deadline, stream.read_exact(&mut bytes))
        .await
        .map_err(|_| timeout_error())?
        .map_err(|err| OpenDbError::Storage(format!("read forward frame header: {err}")))?;
    if bytes[0] != FORWARD_FRAME_VERSION {
        return Err(OpenDbError::InvalidInput(
            "unsupported forward frame version".to_owned(),
        ));
    }
    let body_len = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
    if body_len > cap {
        return Err(OpenDbError::InvalidInput(format!(
            "forward frame body length {body_len} exceeds cap {cap}"
        )));
    }
    let header = FrameHeader {
        submission_ms: u32::from_be_bytes(bytes[5..9].try_into().unwrap()),
        deadline_ms: u32::from_be_bytes(bytes[9..13].try_into().unwrap()),
    };
    let deadline = submission(&header)?.map_or(stage_deadline, |remote| stage_deadline.min(remote));
    if Instant::now() >= deadline {
        return Err(timeout_error());
    }
    let mut body = vec![0; body_len];
    tokio::time::timeout_at(deadline, stream.read_exact(&mut body))
        .await
        .map_err(|_| timeout_error())?
        .map_err(|err| OpenDbError::Storage(format!("read forward frame body: {err}")))?;
    Ok((header, body))
}

fn remote_deadlines(
    header: &FrameHeader,
    hello: Instant,
    max: Duration,
) -> OpenDbResult<(Instant, Instant)> {
    if header.submission_ms == 0 || header.submission_ms > header.deadline_ms {
        return Err(OpenDbError::InvalidInput(
            "invalid forward frame budgets".to_owned(),
        ));
    }
    let (submission, outcome) = clamp_remote_budgets(
        Duration::from_millis(u64::from(header.submission_ms)),
        Duration::from_millis(u64::from(header.deadline_ms)),
        max,
    );
    Ok((hello + submission, hello + outcome))
}

/// Fixture-authenticated forward ingress (design §3.7/§3.10). Own socket
/// and slot budget, separate from raft replication.
#[derive(Clone)]
pub struct ForwardServer {
    node_id: u64,
    members: Arc<HashSet<u64>>,
    handler: ForwardHandler,
    max_write_deadline: Duration,
    slots: Arc<Semaphore>,
    handshakes: Arc<Semaphore>,
    decoders: Arc<Semaphore>,
}

impl ForwardServer {
    pub fn new(
        node_id: u64,
        members: HashSet<u64>,
        handler: ForwardHandler,
        max_write_deadline: Duration,
    ) -> Self {
        Self {
            node_id,
            members: Arc::new(members),
            handler,
            max_write_deadline,
            slots: Arc::new(Semaphore::new(MAX_FORWARD_SLOTS)),
            handshakes: Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES)),
            decoders: Arc::new(Semaphore::new(MAX_DECODERS)),
        }
    }

    pub async fn serve(self: Arc<Self>, addr: SocketAddr) -> OpenDbResult<()> {
        let listener = TcpListener::bind(addr).await.map_err(|err| {
            OpenDbError::Storage(format!("bind forward listener on {addr}: {err}"))
        })?;
        self.serve_on(listener).await
    }

    pub async fn serve_on(self: Arc<Self>, listener: TcpListener) -> OpenDbResult<()> {
        loop {
            let (stream, _) = listener
                .accept()
                .await
                .map_err(|err| OpenDbError::Storage(format!("accept forward connection: {err}")))?;
            let Ok(handshake) = Arc::clone(&self.handshakes).try_acquire_owned() else {
                continue;
            };
            let server = Arc::clone(&self);
            tokio::spawn(async move {
                let _ = server.handle_connection(stream, handshake).await;
            });
        }
    }

    async fn handle_connection(
        &self,
        mut stream: TcpStream,
        handshake: tokio::sync::OwnedSemaphorePermit,
    ) -> OpenDbResult<()> {
        let _ = stream.set_nodelay(true);
        let (_, hello_body) = read_frame(&mut stream, MAX_HELLO_LEN, HANDSHAKE_TIMEOUT).await?;
        let (hello_node_id, unit_version) =
            match serde_json::from_slice::<ClientMessage>(&hello_body) {
                Ok(ClientMessage::Hello {
                    node_id,
                    unit_version,
                }) if self.members.contains(&node_id) => (node_id, unit_version),
                _ => return Ok(()),
            };
        if unit_version != Some(FORWARD_UNIT_VERSION) {
            return write_json(
                &mut stream,
                &ServerMessage::IncompatibleVersion {
                    unit_version: FORWARD_UNIT_VERSION,
                },
                Instant::now() + HANDSHAKE_TIMEOUT,
            )
            .await;
        }
        let Ok(_slot) = Arc::clone(&self.slots).try_acquire_owned() else {
            return Ok(());
        };
        drop(handshake);
        let ack = serde_json::to_vec(&ServerMessage::HelloAck {
            node_id: self.node_id,
            unit_version: Some(FORWARD_UNIT_VERSION),
        })
        .map_err(|err| OpenDbError::Storage(format!("encode forward hello ack: {err}")))?;
        // The shared fixture clock has a unit rate ratio.
        let hello = Instant::now();
        tokio::time::timeout_at(
            hello + HANDSHAKE_TIMEOUT,
            write_frame(&mut stream, 0, 0, &ack, MAX_HELLO_LEN),
        )
        .await
        .map_err(|_| OpenDbError::Busy("forward Hello deadline expired".to_owned()))??;
        let (header, body) = read_frame_until(
            &mut stream,
            MAX_FORWARD_REQUEST_LEN,
            hello + FRAME_READ_TIMEOUT,
            |header| {
                remote_deadlines(header, hello, self.max_write_deadline)
                    .map(|(submission, _)| Some(submission))
            },
        )
        .await?;
        let (submission_deadline, outcome_deadline) =
            remote_deadlines(&header, hello, self.max_write_deadline)?;
        let decoder = tokio::time::timeout_at(
            submission_deadline,
            Arc::clone(&self.decoders).acquire_owned(),
        )
        .await
        .map_err(|_| OpenDbError::Busy("forward decoder deadline expired".to_owned()))?
        .map_err(|_| OpenDbError::Busy("forward decoder stopped".to_owned()))?;
        let decode = tokio::task::spawn_blocking(move || {
            let _decoder = decoder;
            ClientMessage::deserialize_unit(&body)
        });
        let decoded = tokio::time::timeout_at(submission_deadline, decode)
            .await
            .map_err(|_| OpenDbError::Busy("forward decode deadline expired".to_owned()))?
            .map_err(|error| OpenDbError::Storage(format!("forward decode worker: {error}")))?;
        let Some((request_id, origin_node_id, unit)) = decoded else {
            return Ok(());
        };
        let outcome = if origin_node_id != hello_node_id {
            rejected("57P03", "forward origin does not match authenticated peer")
        } else if unit.statements.len() > MAX_FORWARD_STATEMENTS {
            rejected("54000", "forward unit exceeds the statement limit")
        } else if Instant::now() >= submission_deadline {
            rejected("57P03", "forward submission deadline expired")
        } else {
            (self.handler)(ForwardEnvelope {
                origin_node_id,
                clock_micros: unit.clock_micros,
                mode: unit.mode,
                statements: unit.statements,
                expect: unit.expect,
                implicit: unit.implicit,
                submission_deadline,
                outcome_deadline,
            })
            .await
        };
        write_json(
            &mut stream,
            &ServerMessage::Outcome {
                request_id,
                outcome,
            },
            outcome_deadline,
        )
        .await
    }
}

fn rejected(sqlstate: &str, message: &str) -> ForwardOutcome {
    ForwardOutcome::Rejected {
        sqlstate: sqlstate.to_owned(),
        message: message.to_owned(),
        hint: None,
        statement_index: None,
    }
}

async fn write_json(
    stream: &mut TcpStream,
    message: &ServerMessage,
    deadline: Instant,
) -> OpenDbResult<()> {
    opendb_storage::wal::bounded_json_len(message, MAX_FORWARD_RESPONSE_LEN)?;
    let payload = serde_json::to_vec(message)
        .map_err(|err| OpenDbError::Storage(format!("encode forward message: {err}")))?;
    tokio::time::timeout_at(
        deadline.min(Instant::now() + RESPONSE_WRITE_TIMEOUT),
        write_frame(stream, 0, 0, &payload, MAX_FORWARD_RESPONSE_LEN),
    )
    .await
    .map_err(|_| OpenDbError::Storage("write forward response timed out".to_owned()))?
}

impl ClientMessage {
    fn deserialize_unit(body: &[u8]) -> Option<(u64, u64, WriteUnit)> {
        match serde_json::from_slice::<ClientMessage>(body) {
            Ok(ClientMessage::Unit {
                request_id,
                origin_node_id,
                unit,
            }) => Some((request_id, origin_node_id, unit)),
            _ => None,
        }
    }
}

/// Why a forward attempt did not produce the leader's outcome.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ForwardClientError {
    /// Nothing was sent that could have been received as a unit (connect,
    /// Hello or leader-identity failure): definite, may re-enter leader
    /// resolution within `R` (design §3.7).
    NotSent(String),
    /// The peer uses a different SQL unit protocol. No unit was sent.
    IncompatibleVersion(String),
    /// The unit write started or the reply was lost: a Commit unit maps
    /// to 08007, a DryRun transport failure is definite (§3.7).
    AfterSend(String),
}

/// Forward one unit to the leader at `addr` (design §3.7). The intended
/// leader is verified from the authenticated HelloAck before any SQL is
/// sent, and the reply is accepted only with the matching request ID.
pub async fn forward_unit(
    addr: &str,
    self_node_id: u64,
    expected_leader_id: u64,
    unit: &WriteUnit,
    submission: Duration,
    deadline: Duration,
    request_id: u64,
) -> Result<ForwardOutcome, ForwardClientError> {
    let now = Instant::now();
    forward_unit_until(
        addr,
        self_node_id,
        expected_leader_id,
        unit,
        now + submission,
        now + deadline,
        request_id,
    )
    .await
}

pub async fn forward_unit_until(
    addr: &str,
    self_node_id: u64,
    expected_leader_id: u64,
    unit: &WriteUnit,
    submission: Instant,
    deadline: Instant,
    request_id: u64,
) -> Result<ForwardOutcome, ForwardClientError> {
    let mut stream = tokio::time::timeout_at(submission, TcpStream::connect(addr))
        .await
        .map_err(|_| ForwardClientError::NotSent("forward connect timed out".to_owned()))?
        .map_err(|err| ForwardClientError::NotSent(format!("forward connect failed: {err}")))?;
    let _ = stream.set_nodelay(true);

    let hello = serde_json::to_vec(&ClientMessage::Hello {
        node_id: self_node_id,
        unit_version: Some(FORWARD_UNIT_VERSION),
    })
    .map_err(|err| ForwardClientError::NotSent(format!("encode forward hello: {err}")))?;
    tokio::time::timeout_at(
        submission,
        write_frame(&mut stream, 0, 0, &hello, MAX_FORWARD_REQUEST_LEN),
    )
    .await
    .map_err(|_| ForwardClientError::NotSent("forward hello timed out".to_owned()))?
    .map_err(|err| ForwardClientError::NotSent(format!("forward hello failed: {err}")))?;

    let (_, ack_body) = tokio::time::timeout_at(
        submission,
        read_frame(
            &mut stream,
            MAX_FORWARD_RESPONSE_LEN,
            submission.saturating_duration_since(Instant::now()),
        ),
    )
    .await
    .map_err(|_| ForwardClientError::NotSent("forward hello ack timed out".to_owned()))?
    .map_err(|err| ForwardClientError::NotSent(format!("forward hello ack failed: {err}")))?;
    let ack_leader = match serde_json::from_slice::<ServerMessage>(&ack_body) {
        Ok(ServerMessage::HelloAck {
            node_id,
            unit_version,
        }) if unit_version == Some(FORWARD_UNIT_VERSION) => node_id,
        Ok(ServerMessage::HelloAck { unit_version, .. }) => {
            return Err(incompatible_version(unit_version.unwrap_or(1)));
        }
        Ok(ServerMessage::IncompatibleVersion { unit_version }) => {
            return Err(incompatible_version(unit_version));
        }
        _ => {
            return Err(ForwardClientError::NotSent(
                "unexpected forward hello ack".to_owned(),
            ));
        }
    };
    if ack_leader != expected_leader_id {
        return Err(ForwardClientError::NotSent(format!(
            "forward hello leader {ack_leader} is not the intended leader {expected_leader_id}"
        )));
    }

    let request = ClientMessage::Unit {
        request_id,
        origin_node_id: self_node_id,
        unit: unit.clone(),
    };
    opendb_storage::wal::bounded_json_len(&request, MAX_FORWARD_REQUEST_LEN)
        .map_err(|error| ForwardClientError::NotSent(error.to_string()))?;
    let message = serde_json::to_vec(&request)
        .map_err(|err| ForwardClientError::NotSent(format!("encode forward unit: {err}")))?;
    let now = Instant::now();
    let submission_ms =
        u32::try_from(submission.saturating_duration_since(now).as_millis()).unwrap_or(u32::MAX);
    let deadline_ms =
        u32::try_from(deadline.saturating_duration_since(now).as_millis()).unwrap_or(u32::MAX);
    if submission_ms == 0 || message.len() > MAX_FORWARD_REQUEST_LEN {
        return Err(ForwardClientError::NotSent(
            "forward request exceeds its deadline or frame limit".to_owned(),
        ));
    }
    tokio::time::timeout_at(
        submission,
        write_frame(
            &mut stream,
            submission_ms,
            deadline_ms,
            &message,
            MAX_FORWARD_REQUEST_LEN,
        ),
    )
    .await
    .map_err(|_| ForwardClientError::AfterSend("forward unit write timed out".to_owned()))?
    .map_err(|err| ForwardClientError::AfterSend(format!("forward unit write failed: {err}")))?;

    let (_, body) = tokio::time::timeout_at(
        deadline,
        read_frame(
            &mut stream,
            MAX_FORWARD_RESPONSE_LEN,
            deadline.saturating_duration_since(Instant::now()),
        ),
    )
    .await
    .map_err(|_| ForwardClientError::AfterSend("forward response timed out".to_owned()))?
    .map_err(|err| ForwardClientError::AfterSend(format!("forward response read failed: {err}")))?;
    match serde_json::from_slice::<ServerMessage>(&body) {
        Ok(ServerMessage::Outcome {
            request_id: reply_id,
            outcome,
        }) if reply_id == request_id => Ok(outcome),
        Ok(ServerMessage::Outcome { .. }) => Err(ForwardClientError::AfterSend(
            "forward response request id mismatch".to_owned(),
        )),
        _ => Err(ForwardClientError::AfterSend(
            "unexpected forward response".to_owned(),
        )),
    }
}

fn incompatible_version(peer_version: u8) -> ForwardClientError {
    ForwardClientError::IncompatibleVersion(format!(
        "forward unit protocol version {FORWARD_UNIT_VERSION} is incompatible with peer version {peer_version}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet as TestHashSet;

    fn echo_handler() -> ForwardHandler {
        Arc::new(|envelope: ForwardEnvelope| {
            Box::pin(async move {
                assert_eq!(envelope.origin_node_id, 7);
                assert!(envelope.submission_deadline <= envelope.outcome_deadline);
                ForwardOutcome::Completed {
                    results: envelope
                        .statements
                        .iter()
                        .map(|statement| match statement {
                            ForwardStatement::Sql(sql) => {
                                ForwardResult::Command { tag: sql.clone() }
                            }
                            ForwardStatement::Copy(_) => panic!("expected a SQL statement"),
                        })
                        .collect(),
                    catalog: Default::default(),
                }
            })
        })
    }

    async fn start_server(members: TestHashSet<u64>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let server = Arc::new(ForwardServer::new(
            3,
            members,
            echo_handler(),
            Duration::from_secs(10),
        ));
        tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        addr
    }

    fn unit() -> WriteUnit {
        WriteUnit {
            clock_micros: 42,
            statements: vec![ForwardStatement::Sql("INSERT INTO t VALUES (1)".to_owned())],
            mode: UnitMode::Commit,
            expect: None,
            implicit: false,
        }
    }

    #[tokio::test]
    async fn round_4_new_follower_rejects_legacy_leader_before_sending_unit() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let legacy = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (_, hello) = read_frame(&mut stream, MAX_HELLO_LEN, HANDSHAKE_TIMEOUT)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&hello).unwrap()["node_id"],
                7
            );
            let ack = br#"{"kind":"hello_ack","node_id":3}"#;
            write_frame(&mut stream, 0, 0, ack, MAX_HELLO_LEN)
                .await
                .unwrap();
            if let Ok((_, body)) =
                read_frame(&mut stream, MAX_FORWARD_REQUEST_LEN, HANDSHAKE_TIMEOUT).await
            {
                let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
                // The #90 decoder ignores implicit and attempts explicit replay.
                assert_eq!(body["unit"]["statements"][0], "CREATE TABLE t (id INT)");
                write_json(
                    &mut stream,
                    &ServerMessage::Outcome {
                        request_id: 1,
                        outcome: rejected(
                            "0A000",
                            "statement is not allowed in transaction replay",
                        ),
                    },
                    Instant::now() + HANDSHAKE_TIMEOUT,
                )
                .await
                .unwrap();
                return true;
            }
            false
        });
        let mut unit = unit();
        unit.statements = vec![ForwardStatement::Sql("CREATE TABLE t (id INT)".to_owned())];
        unit.implicit = true;
        let result = forward_unit(
            &addr.to_string(),
            7,
            3,
            &unit,
            HANDSHAKE_TIMEOUT,
            HANDSHAKE_TIMEOUT,
            1,
        )
        .await;
        assert!(
            !legacy.await.unwrap(),
            "legacy leader received an implicit unit: {result:?}"
        );
        let error = result.expect_err("legacy HelloAck cannot authorize the new unit protocol");
        assert!(
            format!("{error:?}").contains("protocol version"),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn round_4_new_leader_rejects_legacy_follower_during_hello() {
        let addr = start_server([3, 7].into_iter().collect()).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        write_frame(
            &mut stream,
            0,
            0,
            br#"{"kind":"hello","node_id":7}"#,
            MAX_HELLO_LEN,
        )
        .await
        .unwrap();
        let (_, reply) = read_frame(&mut stream, MAX_HELLO_LEN, HANDSHAKE_TIMEOUT)
            .await
            .unwrap();
        let reply: serde_json::Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(reply["kind"], "incompatible_version", "{reply}");
        assert!(
            read_frame(&mut stream, MAX_HELLO_LEN, HANDSHAKE_TIMEOUT)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn forward_round_trip_returns_the_leader_outcome() {
        let addr = start_server([3, 7].into_iter().collect()).await;
        let outcome = forward_unit(
            &addr.to_string(),
            7,
            3,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(2),
            99,
        )
        .await
        .expect("forward succeeds");
        assert_eq!(
            outcome,
            ForwardOutcome::Completed {
                results: vec![ForwardResult::Command {
                    tag: "INSERT INTO t VALUES (1)".to_owned(),
                }],
                catalog: Default::default(),
            }
        );
    }

    #[tokio::test]
    async fn forward_rejects_wrong_intended_leader_before_sending_sql() {
        let addr = start_server([3, 7].into_iter().collect()).await;
        let error = forward_unit(
            &addr.to_string(),
            7,
            99,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(2),
            1,
        )
        .await
        .expect_err("hello leader mismatch is definite");
        assert!(matches!(error, ForwardClientError::NotSent(_)), "{error:?}");
    }

    #[tokio::test]
    async fn forward_rejects_non_member_hello() {
        let addr = start_server([3, 7].into_iter().collect()).await;
        let error = forward_unit(
            &addr.to_string(),
            42,
            3,
            &unit(),
            Duration::from_secs(2),
            Duration::from_secs(2),
            1,
        )
        .await
        .expect_err("non-member hello closes the connection");
        assert!(matches!(error, ForwardClientError::NotSent(_)), "{error:?}");
    }

    #[tokio::test]
    async fn forward_rejects_origin_mismatch_before_dispatch() {
        let addr = start_server([3, 7].into_iter().collect()).await;
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        let hello = serde_json::to_vec(&ClientMessage::Hello {
            node_id: 7,
            unit_version: Some(FORWARD_UNIT_VERSION),
        })
        .expect("hello");
        write_frame(&mut stream, 0, 0, &hello, MAX_FORWARD_REQUEST_LEN)
            .await
            .expect("write hello");
        let (_, ack) = read_frame(
            &mut stream,
            MAX_FORWARD_RESPONSE_LEN,
            Duration::from_secs(2),
        )
        .await
        .expect("read ack");
        assert!(matches!(
            serde_json::from_slice::<ServerMessage>(&ack),
            Ok(ServerMessage::HelloAck {
                node_id: 3,
                unit_version: Some(FORWARD_UNIT_VERSION)
            })
        ));

        let forged = serde_json::to_vec(&ClientMessage::Unit {
            request_id: 5,
            origin_node_id: 8,
            unit: unit(),
        })
        .expect("forged unit");
        write_frame(&mut stream, 1000, 1000, &forged, MAX_FORWARD_REQUEST_LEN)
            .await
            .expect("write forged unit");
        let (_, body) = read_frame(
            &mut stream,
            MAX_FORWARD_RESPONSE_LEN,
            Duration::from_secs(2),
        )
        .await
        .expect("read rejection");
        match serde_json::from_slice::<ServerMessage>(&body) {
            Ok(ServerMessage::Outcome {
                request_id: 5,
                outcome:
                    ForwardOutcome::Rejected {
                        sqlstate,
                        statement_index: None,
                        ..
                    },
            }) => assert_eq!(sqlstate, "57P03"),
            other => panic!("unexpected forged-origin reply: {other:?}"),
        }
    }
}
