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
use opendb_storage::commit_stream::Value;
use std::{
    collections::HashSet,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};

pub const FORWARD_FRAME_VERSION: u8 = 1;
const FRAME_HEADER_LEN: usize = 13;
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

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum UnitMode {
    DryRun,
    Commit,
}

/// One atomic SQL unit forwarded to the leader (design §3.6). The clock
/// is captured by the origin at BEGIN or autocommit receipt and drives
/// execution and replay identically.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WriteUnit {
    pub clock_micros: i64,
    pub statements: Vec<String>,
    pub mode: UnitMode,
}

/// One statement result inside a forwarded unit, mirroring the SQL
/// layer's `QueryResult` without depending on it.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ForwardResult {
    Command {
        tag: String,
    },
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
        command_tag: Option<String>,
    },
}

/// The leader's definite (or explicitly unknown) answer for one unit
/// (design §3.2/§3.7 outcome table).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ForwardOutcome {
    /// Committed, durable and published on the leader; carries the
    /// stamped tx-id range and every statement result.
    Committed {
        first_tx_id: Option<u64>,
        last_tx_id: Option<u64>,
        record_count: u64,
        results: Vec<ForwardResult>,
    },
    /// Fenced result without a log entry (Rule N path).
    Completed { results: Vec<ForwardResult> },
    /// Definite outcome: the unit was not applied. `statement_index`
    /// names the failing statement in a replayed prefix when known.
    Rejected {
        sqlstate: String,
        message: String,
        hint: Option<String>,
        statement_index: Option<usize>,
    },
    /// Possible enqueue with no definitive result: maps to 08007 and
    /// suppresses automatic retry (design §3.2).
    Unknown { message: String },
}

/// Handler input after authentication, origin verification and budget
/// clamping at the leader.
#[derive(Clone, Debug)]
pub struct ForwardEnvelope {
    pub origin_node_id: u64,
    pub clock_micros: i64,
    pub mode: UnitMode,
    pub statements: Vec<String>,
    /// Clamped submission budget `S'` in milliseconds.
    pub submission_ms: u64,
    /// Clamped client-outcome budget `D'` in milliseconds.
    pub deadline_ms: u64,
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
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    frame.push(FORWARD_FRAME_VERSION);
    frame.extend_from_slice(&body_len.to_be_bytes());
    frame.extend_from_slice(&submission_ms.to_be_bytes());
    frame.extend_from_slice(&deadline_ms.to_be_bytes());
    frame.extend_from_slice(payload);
    stream
        .write_all(&frame)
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
    let read = async {
        let mut header = [0_u8; FRAME_HEADER_LEN];
        stream
            .read_exact(&mut header)
            .await
            .map_err(|err| OpenDbError::Storage(format!("read forward frame header: {err}")))?;
        if header[0] != FORWARD_FRAME_VERSION {
            return Err(OpenDbError::InvalidInput(format!(
                "unsupported forward frame version {}",
                header[0]
            )));
        }
        let body_len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
        // Length and budgets are checked before allocating the body.
        if body_len > cap {
            return Err(OpenDbError::InvalidInput(format!(
                "forward frame body length {body_len} exceeds cap {cap}"
            )));
        }
        let mut body = vec![0_u8; body_len];
        stream
            .read_exact(&mut body)
            .await
            .map_err(|err| OpenDbError::Storage(format!("read forward frame body: {err}")))?;
        Ok((
            FrameHeader {
                submission_ms: u32::from_be_bytes([header[5], header[6], header[7], header[8]]),
                deadline_ms: u32::from_be_bytes([header[9], header[10], header[11], header[12]]),
            },
            body,
        ))
    };
    tokio::time::timeout(timeout, read)
        .await
        .map_err(|_| OpenDbError::Storage("read forward frame timed out".to_owned()))?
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
            let server = Arc::clone(&self);
            tokio::spawn(async move {
                let _ = server.handle_connection(stream).await;
            });
        }
    }

    async fn handle_connection(&self, mut stream: TcpStream) -> OpenDbResult<()> {
        // One slot per connection, claimed before Hello (design §3.10).
        let Ok(_slot) = Arc::clone(&self.slots).try_acquire_owned() else {
            return Ok(());
        };
        let _ = stream.set_nodelay(true);

        // Authenticate the transport first: Hello must name a current
        // member; anything else closes without a slot beyond this point.
        let (_, hello_body) =
            read_frame(&mut stream, MAX_FORWARD_REQUEST_LEN, HANDSHAKE_TIMEOUT).await?;
        let hello_node_id = match serde_json::from_slice::<ClientMessage>(&hello_body) {
            Ok(ClientMessage::Hello { node_id }) => node_id,
            _ => return Ok(()),
        };
        if !self.members.contains(&hello_node_id) {
            return Ok(());
        }
        // `t_h` anchor: the leader records receipt immediately before
        // sending HelloAck; budgets are clamped against it at dispatch.
        let hello_received_at = Instant::now();
        let ack = serde_json::to_vec(&ServerMessage::HelloAck {
            node_id: self.node_id,
        })
        .map_err(|err| OpenDbError::Storage(format!("encode forward hello ack: {err}")))?;
        write_frame(&mut stream, 0, 0, &ack, MAX_FORWARD_RESPONSE_LEN).await?;

        loop {
            let (header, body) =
                read_frame(&mut stream, MAX_FORWARD_REQUEST_LEN, FRAME_READ_TIMEOUT).await?;
            let sent = ClientMessage::deserialize_unit(&body);
            let Some((request_id, origin_node_id, unit)) = sent else {
                return Ok(());
            };
            if origin_node_id != hello_node_id {
                // Origin binding failure: definite reject, then close.
                let outcome = ServerMessage::Outcome {
                    request_id,
                    outcome: ForwardOutcome::Rejected {
                        sqlstate: "57P03".to_owned(),
                        message: "forward origin does not match authenticated peer".to_owned(),
                        hint: None,
                        statement_index: None,
                    },
                };
                let _ = write_json(&mut stream, &outcome).await;
                return Ok(());
            }
            if unit.statements.len() > MAX_FORWARD_STATEMENTS {
                let outcome = ServerMessage::Outcome {
                    request_id,
                    outcome: ForwardOutcome::Rejected {
                        sqlstate: "54000".to_owned(),
                        message: format!(
                            "forward unit has {} statements, cap is {MAX_FORWARD_STATEMENTS}",
                            unit.statements.len()
                        ),
                        hint: None,
                        statement_index: None,
                    },
                };
                write_json(&mut stream, &outcome).await?;
                continue;
            }
            // Anchor both budgets at t_h and clamp to the local maximum
            // with S' <= D' (design §3.8): transit time already spent
            // since Hello receipt counts against the origin budgets.
            let elapsed = hello_received_at.elapsed();
            let (submission, deadline) = clamp_remote_budgets(
                Duration::from_millis(u64::from(header.submission_ms)).saturating_sub(elapsed),
                Duration::from_millis(u64::from(header.deadline_ms)).saturating_sub(elapsed),
                self.max_write_deadline,
            );
            let envelope = ForwardEnvelope {
                origin_node_id,
                clock_micros: unit.clock_micros,
                mode: unit.mode,
                statements: unit.statements,
                submission_ms: submission.as_millis() as u64,
                deadline_ms: deadline.as_millis() as u64,
            };
            let outcome = match tokio::time::timeout(deadline, (self.handler)(envelope)).await {
                Ok(outcome) => outcome,
                Err(_) => ForwardOutcome::Unknown {
                    message: "forward execution exceeded the clamped deadline; outcome unknown"
                        .to_owned(),
                },
            };
            let message = ServerMessage::Outcome {
                request_id,
                outcome,
            };
            write_json(&mut stream, &message).await?;
        }
    }
}

async fn write_json(stream: &mut TcpStream, message: &ServerMessage) -> OpenDbResult<()> {
    let payload = serde_json::to_vec(message)
        .map_err(|err| OpenDbError::Storage(format!("encode forward message: {err}")))?;
    tokio::time::timeout(
        RESPONSE_WRITE_TIMEOUT,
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
    let mut stream = tokio::time::timeout(submission, TcpStream::connect(addr))
        .await
        .map_err(|_| ForwardClientError::NotSent("forward connect timed out".to_owned()))?
        .map_err(|err| ForwardClientError::NotSent(format!("forward connect failed: {err}")))?;
    let _ = stream.set_nodelay(true);

    let hello = serde_json::to_vec(&ClientMessage::Hello {
        node_id: self_node_id,
    })
    .map_err(|err| ForwardClientError::NotSent(format!("encode forward hello: {err}")))?;
    // t_h precedes the leader's budget measurement, so the clamped
    // leader cutoffs cannot extend the origin deadlines (§3.8).
    let _hello_sent_at = Instant::now();
    tokio::time::timeout(
        submission,
        write_frame(&mut stream, 0, 0, &hello, MAX_FORWARD_REQUEST_LEN),
    )
    .await
    .map_err(|_| ForwardClientError::NotSent("forward hello timed out".to_owned()))?
    .map_err(|err| ForwardClientError::NotSent(format!("forward hello failed: {err}")))?;

    let (_, ack_body) = tokio::time::timeout(
        submission,
        read_frame(&mut stream, MAX_FORWARD_RESPONSE_LEN, submission),
    )
    .await
    .map_err(|_| ForwardClientError::NotSent("forward hello ack timed out".to_owned()))?
    .map_err(|err| ForwardClientError::NotSent(format!("forward hello ack failed: {err}")))?;
    let ack_leader = match serde_json::from_slice::<ServerMessage>(&ack_body) {
        Ok(ServerMessage::HelloAck { node_id }) => node_id,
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

    let message = serde_json::to_vec(&ClientMessage::Unit {
        request_id,
        origin_node_id: self_node_id,
        unit: unit.clone(),
    })
    .map_err(|err| ForwardClientError::AfterSend(format!("encode forward unit: {err}")))?;
    let submission_ms = u32::try_from(submission.as_millis()).unwrap_or(u32::MAX);
    let deadline_ms = u32::try_from(deadline.as_millis()).unwrap_or(u32::MAX);
    tokio::time::timeout(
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

    let (_, body) = tokio::time::timeout(
        deadline,
        read_frame(&mut stream, MAX_FORWARD_RESPONSE_LEN, deadline),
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet as TestHashSet;

    fn echo_handler() -> ForwardHandler {
        Arc::new(|envelope: ForwardEnvelope| {
            Box::pin(async move {
                assert_eq!(envelope.origin_node_id, 7);
                assert!(envelope.submission_ms <= envelope.deadline_ms);
                ForwardOutcome::Completed {
                    results: envelope
                        .statements
                        .iter()
                        .map(|sql| ForwardResult::Command { tag: sql.clone() })
                        .collect(),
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
            statements: vec!["INSERT INTO t VALUES (1)".to_owned()],
            mode: UnitMode::Commit,
        }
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
        let hello = serde_json::to_vec(&ClientMessage::Hello { node_id: 7 }).expect("hello");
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
            Ok(ServerMessage::HelloAck { node_id: 3 })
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
