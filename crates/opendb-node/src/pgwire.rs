mod scram;
mod startup;
mod tls;
mod verifiers;

/// The transport policy a listener applies to a plaintext startup packet, named
/// by `config.rs` for its own flag and passed back to `serve`.
pub(crate) use startup::TlsMode;
/// Loads the pair and the policy as one value, before either node mode binds.
pub(crate) use tls::offering as tls_offering;
/// Loads the verifier file a shipping listener authenticates against, before
/// either node mode binds.
pub(crate) use verifiers::offering as verifier_offering;

use crate::database::{Session, SharedDatabase};
use anyhow::{Context, bail};
use opendb_common::OpenDbError;
use opendb_sql::{
    ast::{AggregateProjection, QueryResult, ReturningClause, SelectColumns, Statement},
    executor::{
        SqlEngine, aggregate_item_default_name, aggregate_item_type, expr_is_jsonb_typed,
        now_micros, select_expr_column_name, series_read_columns,
    },
    parser::{parse, parse_at},
};
use opendb_storage::commit_stream::{ColumnType, Value};
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};

/// The byte stream of one client connection: plaintext TCP until TLS replaces
/// it, so framing, authentication and the query loop are written once against
/// the trait object instead of a concrete socket.
trait ConnectionStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> ConnectionStream for T {}

#[derive(Clone, Debug, Default)]
struct ExtendedSession {
    statements: HashMap<String, PreparedStatement>,
    portals: HashMap<String, BoundPortal>,
    /// Set after an extended-protocol error: every message up to the next
    /// Sync is discarded, as PostgreSQL does.
    failed: bool,
    txn: TxnState,
    /// Warnings (NoticeResponse) queued by the statement just run.
    notices: Vec<(&'static str, String)>,
}

/// Transaction status of the connection, as reported by ReadyForQuery.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum TxnState {
    /// No transaction (`I`).
    #[default]
    Idle,
    /// Implicit transaction spanning an extended-protocol pipeline: opened by
    /// the first Execute, committed (or rolled back after an error) at Sync.
    Implicit,
    /// Explicit BEGIN block (`T`).
    Explicit,
    /// Explicit block aborted by an error (`E`); only ROLLBACK/COMMIT run.
    Failed,
}

impl TxnState {
    fn status_byte(self) -> u8 {
        match self {
            Self::Idle | Self::Implicit => b'I',
            Self::Explicit => b'T',
            Self::Failed => b'E',
        }
    }
}

impl ExtendedSession {
    /// Bytes retained by prepared statements and portals (SQL text plus the
    /// rows buffered for suspended portals).
    fn retained_bytes(&self) -> usize {
        let statements: usize = self
            .statements
            .iter()
            .map(|(name, s)| name.len() + s.retained_bytes())
            .sum();
        let portals: usize = self
            .portals
            .iter()
            .map(|(name, p)| name.len() + p.retained_bytes())
            .sum();
        statements + portals
    }

    /// Ends the current transaction: portals live no longer than it.
    fn end_transaction(&mut self) {
        self.txn = TxnState::Idle;
        self.portals.clear();
    }

    /// Any error aborts an explicit transaction block.
    fn note_error(&mut self) {
        if self.txn == TxnState::Explicit {
            self.txn = TxnState::Failed;
        }
    }
}

#[derive(Clone, Debug)]
struct PreparedStatement {
    sql: String,
    /// Parameter type OIDs (0 = unspecified), one per parameter.
    param_oids: Vec<i32>,
    /// Types reported by ParameterDescription and used for binary values: the
    /// declared OID, else the type inferred from the comparison column, else
    /// text (25). Never 0.
    reported_oids: Vec<i32>,
    /// Result shape promised by a statement Describe, kept by every portal
    /// bound afterwards.
    described: Option<Described>,
}

impl PreparedStatement {
    fn retained_bytes(&self) -> usize {
        64 + self.sql.len()
            + (self.param_oids.len() + self.reported_oids.len()) * std::mem::size_of::<i32>()
            + self.described.as_ref().map_or(0, Described::retained_bytes)
    }
}

/// Result shape of a statement: column names with their wire type OIDs, which
/// are independent of the storage types (INT4, FLOAT4, UUID and BYTEA stay what
/// the client declared).
#[derive(Clone, Debug, PartialEq)]
struct Described {
    columns: Vec<(String, i32)>,
    /// Names come straight from the catalog, so Execute can compare them with
    /// the promised ones (other shapes compare the column count only).
    exact_names: bool,
}

impl Described {
    fn retained_bytes(&self) -> usize {
        self.columns.iter().map(|(name, _)| name.len() + 32).sum()
    }

    fn oids(&self) -> Vec<i32> {
        self.columns.iter().map(|(_, oid)| *oid).collect()
    }

    /// A result column that is a bare parameter keeps the parameter's declared
    /// type, over the one derived from a dummy or an executed value.
    fn apply_param_oids(&mut self, param_columns: &[Option<i32>]) {
        for ((_, oid), declared) in self.columns.iter_mut().zip(param_columns) {
            if let Some(declared) = declared {
                *oid = *declared;
            }
        }
    }
}

#[derive(Clone, Debug)]
struct BoundPortal {
    /// Name of the prepared statement the portal was bound from; closing the
    /// statement closes the portal (PostgreSQL protocol documentation).
    statement: String,
    /// Result-column format codes from Bind (0 = text, 1 = binary).
    result_formats: Vec<u16>,
    tag: TagKind,
    /// Result shape promised by a Describe (statement or portal): rows are
    /// encoded against its wire OIDs, and Execute fails with 0A000 when the
    /// executed shape no longer matches (PostgreSQL "cached plan must not
    /// change result type").
    described: Option<Described>,
    /// Declared OID of the result columns that are a bare parameter
    /// (`SELECT $1`), so they keep the parameter's type end to end.
    param_columns: Vec<Option<i32>>,
    state: PortalState,
}

impl BoundPortal {
    fn retained_bytes(&self) -> usize {
        64 + self.statement.len()
            + self.result_formats.len() * std::mem::size_of::<u16>()
            + self.described.as_ref().map_or(0, Described::retained_bytes)
            + self.param_columns.len() * std::mem::size_of::<Option<i32>>()
            + match &self.state {
                PortalState::Fresh(sql) => sql.len(),
                PortalState::Rows { bytes, .. } => *bytes,
                PortalState::Done { tag } => tag.len(),
            }
    }
}

/// Command-tag family of a statement, so row-returning writes keep their own
/// tag (`INSERT 0 n`, `UPDATE n`, `DELETE n`) instead of `SELECT n`.
#[derive(Clone, Copy, Debug)]
enum TagKind {
    Select,
    Insert,
    Update,
    Delete,
}

impl TagKind {
    fn of(statement: &Statement) -> Self {
        match statement {
            Statement::Insert { .. } => Self::Insert,
            Statement::UpdateRow { .. } | Statement::UpdateWhere { .. } => Self::Update,
            Statement::DeleteRow { .. } | Statement::DeleteWhere { .. } => Self::Delete,
            _ => Self::Select,
        }
    }

    fn tag(self, rows: usize) -> String {
        match self {
            Self::Select => format!("SELECT {rows}"),
            Self::Insert => format!("INSERT 0 {rows}"),
            Self::Update => format!("UPDATE {rows}"),
            Self::Delete => format!("DELETE {rows}"),
        }
    }
}

/// Execution progress of a portal. The statement runs once, on the first
/// Execute (or Describe, which needs the column list); a row-limited Execute
/// then drains the buffered rows in chunks.
#[derive(Clone, Debug)]
enum PortalState {
    /// Substituted SQL, parsed again at first Execute: only the text is
    /// retained, so the quota counts what is really held (no AST).
    Fresh(String),
    Rows {
        columns: Vec<String>,
        types: Vec<i32>,
        rows: Vec<Vec<Value>>,
        next: usize,
        bytes: usize,
        /// Completion tag the engine computed for a write that returned rows
        /// (`INSERT 0 n` under ON CONFLICT), kept over the statement's family.
        command_tag: Option<String>,
    },
    Done {
        tag: String,
    },
}

/// A frame whose length cannot be trusted: the byte stream lost its
/// boundaries, so nothing after it can be parsed. PostgreSQL ends the
/// connection on it instead of answering a recoverable statement error.
#[derive(Debug)]
struct FramingError {
    message: String,
}

impl std::fmt::Display for FramingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for FramingError {}

/// A protocol-level failure carrying the SQLSTATE to report.
#[derive(Debug)]
struct ProtocolError {
    code: &'static str,
    message: String,
}

impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ProtocolError {}

fn protocol_error(code: &'static str, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(ProtocolError {
        code,
        message: message.into(),
    })
}

/// Outcome of one extended-protocol message.
enum Flow {
    Ok,
    /// An ErrorResponse was already written; discard until Sync.
    Failed,
    /// The client left mid-exchange (a copy interrupted by a hang-up).
    Close,
}

// PostgreSQL type OIDs understood for binary parameters.
const OID_BOOL: i32 = 16;
const OID_BYTEA: i32 = 17;
const OID_CHAR: i32 = 18;
const OID_NAME: i32 = 19;
const OID_INT8: i32 = 20;
const OID_INT2: i32 = 21;
const OID_INT4: i32 = 23;
const OID_TEXT: i32 = 25;
const OID_JSON: i32 = 114;
const OID_FLOAT4: i32 = 700;
const OID_FLOAT8: i32 = 701;
const OID_VARCHAR: i32 = 1043;
const OID_TIMESTAMP: i32 = 1114;
const OID_TIMESTAMPTZ: i32 = 1184;
const OID_UUID: i32 = 2950;
const OID_JSONB: i32 = 3802;

/// Microseconds between the Unix epoch and the PostgreSQL epoch (2000-01-01).
const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;

const SSL_REQUEST_CODE: i32 = 80877103;
const PROTOCOL_VERSION_3: i32 = 196608;
const MAX_FRAME_LEN: usize = 1024 * 1024;
/// Upper bound on a statement after parameter substitution: repeated `$N`
/// placeholders must not multiply a frame-sized value into gigabytes.
const MAX_EXPANDED_SQL_BYTES: usize = 4 * 1024 * 1024;
/// Per-session caps: named statements, portals and total retained bytes.
const MAX_PREPARED_STATEMENTS: usize = 1024;
const MAX_PORTALS: usize = 1024;
const MAX_RETAINED_BYTES: usize = 64 * 1024 * 1024;

/// Default cap on the cumulative `CopyData` bytes of one `COPY ... FROM STDIN`.
pub const DEFAULT_COPY_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Default cap on the rows one `COPY ... FROM STDIN` may carry.
pub const DEFAULT_COPY_MAX_ROWS: usize = 1_000_000;
const COPY_MAX_BYTES_ENV: &str = "OPENDB_COPY_MAX_BYTES";
const COPY_MAX_ROWS_ENV: &str = "OPENDB_COPY_MAX_ROWS";

/// Resource bounds of `COPY ... FROM STDIN`. The whole payload is buffered and
/// applied as one atomic commit record, so memory is bounded by refusing input
/// beyond these limits with `54000` (`program_limit_exceeded`) instead of
/// staging it: an import larger than the limits has to be split into several
/// COPY statements. `max_bytes` bounds both the raw `CopyData` stream and,
/// through the copy binding, the decoded charge (field contents plus
/// per-field and per-row overhead) the SQL layer retains.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CopyLimits {
    /// Cumulative `CopyData` payload bytes (`OPENDB_COPY_MAX_BYTES`, default
    /// 64 MiB).
    pub max_bytes: usize,
    /// Rows decoded from the payload, one mutation each
    /// (`OPENDB_COPY_MAX_ROWS`, default 1,000,000).
    pub max_rows: usize,
}

impl Default for CopyLimits {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_COPY_MAX_BYTES,
            max_rows: DEFAULT_COPY_MAX_ROWS,
        }
    }
}

impl CopyLimits {
    /// Reads `OPENDB_COPY_MAX_BYTES` / `OPENDB_COPY_MAX_ROWS`; an unset,
    /// unparsable or zero value keeps the default.
    pub fn from_env() -> Self {
        let read = |name: &str, default: usize| match std::env::var(name) {
            Ok(value) => match value.trim().parse::<usize>() {
                Ok(parsed) if parsed > 0 => parsed,
                _ => {
                    tracing::warn!(%name, %value, "ignoring invalid COPY limit; keeping the default");
                    default
                }
            },
            Err(_) => default,
        };
        Self {
            max_bytes: read(COPY_MAX_BYTES_ENV, DEFAULT_COPY_MAX_BYTES),
            max_rows: read(COPY_MAX_ROWS_ENV, DEFAULT_COPY_MAX_ROWS),
        }
    }
}

/// Serves the pgwire protocol. Each accepted connection owns one `Session`, so
/// BEGIN/COMMIT/ROLLBACK state is per connection and concurrent sessions never
/// share a transaction buffer (B.4). Session creation is not serialised: every
/// connection attaches its own projection over the shared `SharedDatabase`
/// concurrently, and cross-session ordering is handled by the write sequencer
/// inside it, not by a listener lock.
pub(crate) async fn serve(
    addr: SocketAddr,
    shared: Arc<SharedDatabase>,
    tls: startup::TlsOffering,
    verifiers: Arc<verifiers::Verifiers>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind pgwire listener on {addr}"))?;
    tracing::info!(%addr, "pgwire listener ready");
    serve_on(listener, shared, tls, verifiers).await
}

/// Accepts connections on an already-bound listener. Lets tests drive the wire
/// protocol on an ephemeral port instead of racing a fixed one.
pub(crate) async fn serve_on(
    listener: TcpListener,
    shared: Arc<SharedDatabase>,
    tls: startup::TlsOffering,
    verifiers: Arc<verifiers::Verifiers>,
) -> anyhow::Result<()> {
    serve_on_with_copy_limits(listener, shared, CopyLimits::from_env(), tls, verifiers).await
}

/// `serve_on` with explicit COPY bounds, so tests can use small limits.
pub(crate) async fn serve_on_with_copy_limits(
    listener: TcpListener,
    shared: Arc<SharedDatabase>,
    copy_limits: CopyLimits,
    tls: startup::TlsOffering,
    verifiers: Arc<verifiers::Verifiers>,
) -> anyhow::Result<()> {
    serve_on_with_preauth(
        listener,
        shared,
        copy_limits,
        startup::PreAuthLimits::default(),
        tls,
        verifiers,
    )
    .await
}

/// The listener with explicit pre-auth limits and TLS offering, so tests can
/// expire a short budget, saturate a small cap and present a certificate instead
/// of the shipping values.
pub(crate) async fn serve_on_with_preauth(
    listener: TcpListener,
    shared: Arc<SharedDatabase>,
    copy_limits: CopyLimits,
    preauth: startup::PreAuthLimits,
    tls: startup::TlsOffering,
    verifiers: Arc<verifiers::Verifiers>,
) -> anyhow::Result<()> {
    let addr = listener.local_addr().context("read pgwire listener addr")?;
    tracing::info!(%addr, "pgwire listener ready");
    // One permit per connection that has not attached a session yet. A listener
    // at its cap refuses the socket instead of spawning work for it.
    let permits = Arc::new(Semaphore::new(preauth.cap));

    loop {
        let (stream, peer) = listener.accept().await.context("accept pgwire client")?;
        // The permit is taken before anything is spawned or negotiated: a peer
        // beyond the cap is closed at once, with no reply, no queued work and
        // no per-rejection event.
        let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
            continue;
        };
        // The pre-auth mode is fixed per connection here: a test build trusts a
        // pair that is loopback at both ends, and a shipping binary runs SCRAM
        // against the verifier file loaded before binding. The one absolute
        // deadline starts here, at accept, and covers everything up to the
        // AuthenticationOk flush.
        let auth = startup::AuthMode::select(addr, peer, Arc::clone(&verifiers));
        let deadline = preauth.deadline();
        let shared = Arc::clone(&shared);
        let tls = tls.clone();
        tokio::spawn(async move {
            match handle_connection(stream, shared, copy_limits, auth, deadline, permit, tls).await
            {
                Ok(()) => {}
                Err(ConnectionError::PreAuth(reason)) => startup::log_rejection(peer, reason),
                Err(ConnectionError::Session(error)) => {
                    tracing::debug!(%peer, %error, "pgwire connection closed")
                }
            }
        });
    }
}

/// How one connection ended. A pre-auth failure is already reduced to a fixed
/// reason, so neither its chain nor the startup bytes behind it can reach a
/// listener event; a session failure keeps its chain for the debug line.
enum ConnectionError {
    PreAuth(startup::RejectReason),
    Session(anyhow::Error),
}

/// Session work reports through `?`, so its default is a session failure; the
/// pre-auth boundary is mapped explicitly where it is crossed.
impl From<anyhow::Error> for ConnectionError {
    fn from(error: anyhow::Error) -> Self {
        Self::Session(error)
    }
}

async fn handle_connection(
    stream: TcpStream,
    shared: Arc<SharedDatabase>,
    copy_limits: CopyLimits,
    auth: startup::AuthMode,
    deadline: tokio::time::Instant,
    permit: tokio::sync::OwnedSemaphorePermit,
    tls: startup::TlsOffering,
) -> Result<(), ConnectionError> {
    // The pre-auth phase owns the startup probes, the Nagle setting and the
    // AuthenticationOk flush: it returns the stream every later phase writes to,
    // plaintext or TLS.
    let preauth = startup::negotiate(stream, auth, deadline, tls).await;
    // The listener's pre-auth permit ends at the AuthenticationOk flush, which
    // is where the phase returns; the session attached below is not bounded by
    // the pre-auth cap.
    drop(permit);
    let mut stream = preauth.map_err(ConnectionError::PreAuth)?;

    // One session per connection: the transaction buffer lives and dies with
    // this connection loop. AuthenticationOk already left the socket, so a
    // failure here is a session error, not a rejected login.
    // Attachment runs under its own deadline from the flush above: a failure
    // or a stall writes the one attachment FATAL behind AuthenticationOk and
    // closes without a session-ready frame, instead of leaving the peer to
    // read a silent socket after a successful login.
    let mut database = startup::attach(
        stream.as_mut(),
        startup::ATTACH_BUDGET,
        Session::open((*shared).clone()),
    )
    .await
    .map_err(ConnectionError::Session)?;
    write_startup_ready(&mut stream)
        .await
        .map_err(ConnectionError::Session)?;
    let mut session = ExtendedSession::default();

    loop {
        let (tag, payload) = match read_tagged_frame(&mut stream).await {
            Ok(Some(frame)) => frame,
            Ok(None) => return Ok(()),
            Err(error) => {
                // Neither a frame boundary the server cannot trust nor a dead
                // socket can be recovered from: FATAL when framing is lost,
                // then close, as PostgreSQL.
                return end_connection(&mut stream, error)
                    .await
                    .map_err(ConnectionError::from);
            }
        };

        if session.failed && !matches!(tag, b'S' | b'X') {
            // Error recovery: PostgreSQL discards every message (simple Query
            // included) up to the next Sync.
            continue;
        }

        let outcome = match tag {
            b'Q' => {
                match cstring_payload(&payload) {
                    Ok(sql) => match execute_simple_query(
                        &mut stream,
                        &mut database,
                        &mut session,
                        sql,
                        copy_limits,
                    )
                    .await
                    {
                        Ok(true) => return Ok(()),
                        Ok(false) => {}
                        Err(error) => {
                            return end_connection(&mut stream, error)
                                .await
                                .map_err(ConnectionError::from);
                        }
                    },
                    Err(error) => {
                        session.note_error();
                        // A protocol error inside an extended pipeline must
                        // roll back at Sync and discard messages until then.
                        session.failed = session.txn == TxnState::Implicit;
                        let mut buffer = Vec::new();
                        push_error_response_with_sqlstate(
                            &mut buffer,
                            "08P01",
                            &format!("invalid message format: {error:#}"),
                            None,
                            None,
                        )?;
                        if !session.failed {
                            push_ready_for_query(&mut buffer, session.txn)?;
                        }
                        write_and_flush(&mut stream, &buffer).await?;
                    }
                }
                continue;
            }
            b'P' => handle_parse(&mut stream, &mut database, &mut session, &payload).await,
            b'B' => handle_bind(&mut stream, &mut database, &mut session, &payload).await,
            b'D' => handle_describe(&mut stream, &mut database, &mut session, &payload).await,
            b'E' => {
                handle_execute(
                    &mut stream,
                    &mut database,
                    &mut session,
                    &payload,
                    copy_limits,
                )
                .await
            }
            b'C' => handle_close(&mut stream, &mut session, &payload).await,
            b'H' => {
                // Flush is a no-op at this layer; flush happens after every write.
                continue;
            }
            b'S' => {
                if matches!(
                    handle_sync(&mut stream, &mut database, &mut session).await?,
                    Flow::Close
                ) {
                    return Ok(());
                }
                continue;
            }
            // CopyData / CopyDone / CopyFail outside a COPY are stragglers of a
            // copy that already failed: PostgreSQL accepts and ignores them, so
            // the client sees one error, not one per frame it was still sending.
            b'd' | b'c' | b'f' => Ok(Flow::Ok),
            b'X' => return Ok(()),
            _ => Err(protocol_error(
                "08P01",
                format!("invalid frontend message type {tag}"),
            )),
        };

        match outcome {
            Ok(Flow::Ok) => {}
            Ok(Flow::Close) => return Ok(()),
            Ok(Flow::Failed) => {
                session.failed = true;
                session.note_error();
            }
            Err(error) => {
                if error.downcast_ref::<std::io::Error>().is_some()
                    || error.downcast_ref::<FramingError>().is_some()
                {
                    return end_connection(&mut stream, error)
                        .await
                        .map_err(ConnectionError::from);
                }
                let mut buffer = Vec::new();
                match error.downcast_ref::<ProtocolError>() {
                    Some(protocol) => push_error_response_with_sqlstate(
                        &mut buffer,
                        protocol.code,
                        &protocol.message,
                        None,
                        None,
                    )?,
                    None => match error.downcast_ref::<OpenDbError>() {
                        Some(db) => push_open_db_error_response(&mut buffer, db)?,
                        None => push_error_response_with_sqlstate(
                            &mut buffer,
                            "08P01",
                            &format!("{error:#}"),
                            None,
                            None,
                        )?,
                    },
                }
                write_and_flush(&mut stream, &buffer).await?;
                session.failed = true;
                session.note_error();
            }
        }
    }
}

/// Seconds the closing FATAL and the clean shutdown behind it may take.
/// Best effort, like the attachment FATAL: the stream closes either way, so a
/// peer that already vanished costs no wait beyond this budget.
const END_CONNECTION_BUDGET: Duration = Duration::from_secs(1);

/// Ends the connection on an error no later message can recover from: a frame
/// length that cannot be trusted (the stream lost its boundaries) or a socket
/// that died. PostgreSQL writes one FATAL `08P01` when framing is lost and then
/// closes; a socket error just closes, since there is nobody left to tell. The
/// write half is shut down after the flush, as the pre-auth refusals do: on the
/// TLS face that sends `close_notify`, so the peer reads the FATAL and then a
/// clean EOF instead of a truncated record. The flush and the shutdown share
/// one bounded budget.
async fn end_connection(
    stream: &mut dyn ConnectionStream,
    error: anyhow::Error,
) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    if error.downcast_ref::<FramingError>().is_some() {
        push_error_response_full(
            &mut buffer,
            "FATAL",
            "08P01",
            &format!("{error:#}"),
            None,
            None,
            None,
        )?;
    }
    let _ = tokio::time::timeout(END_CONNECTION_BUDGET, async {
        if !buffer.is_empty() {
            let _ = write_and_flush(stream, &buffer).await;
        }
        let _ = stream.shutdown().await;
    })
    .await;
    Err(error)
}

/// Sync ends the implicit transaction of the pipeline: commit when every
/// message succeeded, roll back otherwise, so a failure halfway through a
/// pipeline leaves none of its earlier writes behind.
async fn handle_sync(
    stream: &mut dyn ConnectionStream,
    database: &mut Session,
    session: &mut ExtendedSession,
) -> anyhow::Result<Flow> {
    let mut buffer = Vec::new();
    match session.txn {
        TxnState::Implicit => {
            let statement = if session.failed {
                Statement::Rollback
            } else {
                Statement::Commit
            };
            if let Err(error) = database.execute(statement).await {
                push_open_db_error_response(&mut buffer, &error)?;
                // Design §3.6: a 08007 outcome is FATAL, so the session ends
                // here without a ReadyForQuery.
                if matches!(error, OpenDbError::OutcomeUnknown(_)) {
                    session.end_transaction();
                    session.failed = false;
                    write_and_flush(stream, &buffer).await?;
                    return Ok(Flow::Close);
                }
            }
            session.end_transaction();
        }
        TxnState::Idle => session.portals.clear(),
        TxnState::Explicit | TxnState::Failed => {}
    }
    session.failed = false;
    push_ready_for_query(&mut buffer, session.txn)?;
    write_and_flush(stream, &buffer).await?;
    Ok(Flow::Ok)
}

/// Runs one statement under the connection's transaction state machine
/// (`I/T/E`): BEGIN/COMMIT/ROLLBACK bookkeeping, 25P02 inside an aborted
/// block, and portal teardown when a transaction ends. `origin` is the SQL
/// text the client sent, kept so a follower can forward the unit. COPY also
/// carries its rows and the pinned target layout.
async fn run_statement_with_deadlines(
    database: &mut Session,
    session: &mut ExtendedSession,
    statement: Statement,
    origin: Option<&str>,
    deadlines: crate::database::UnitDeadlines,
) -> Result<QueryResult, OpenDbError> {
    let control = match statement {
        Statement::Begin => Some(Statement::Begin),
        Statement::Commit => Some(Statement::Commit),
        Statement::Rollback => Some(Statement::Rollback),
        _ => None,
    };
    match (&control, session.txn) {
        (Some(Statement::Commit | Statement::Rollback), TxnState::Failed) => {
            // COMMIT of an aborted block is a ROLLBACK, as in PostgreSQL.
            database.execute(Statement::Rollback).await?;
            session.end_transaction();
            return Ok(QueryResult::Command {
                tag: "ROLLBACK".to_owned(),
            });
        }
        (Some(Statement::Begin), TxnState::Explicit) => {
            // PostgreSQL: a warning in a healthy block (an aborted block
            // answers 25P02 through the arm below), left as is.
            session.notices.push((
                "25001",
                "there is already a transaction in progress".to_owned(),
            ));
            return Ok(QueryResult::Command {
                tag: "BEGIN".to_owned(),
            });
        }
        (Some(Statement::Commit), TxnState::Idle) => {
            // Design §3.6: COMMIT outside a transaction answers 25P01 and
            // proposes nothing. The session-layer COMMIT stays a no-op for
            // programmatic callers; the wire protocol is stricter.
            return Err(OpenDbError::Sql(
                "25P01: there is no transaction in progress".to_owned(),
            ));
        }
        (_, TxnState::Failed) => {
            return Err(OpenDbError::Sql(
                "25P02: current transaction is aborted, commands ignored until end of transaction block"
                    .to_owned(),
            ));
        }
        (Some(Statement::Begin), TxnState::Implicit) => {
            // An explicit BEGIN inside a pipeline adopts the open transaction.
            session.txn = TxnState::Explicit;
            database.promote_implicit_transaction();
            return Ok(QueryResult::Command {
                tag: "BEGIN".to_owned(),
            });
        }
        _ => {}
    }
    let result = database
        .execute_with_origin_with_deadlines(origin, statement, deadlines)
        .await;
    match control {
        Some(Statement::Begin) => {
            if result.is_ok() {
                session.txn = TxnState::Explicit;
            }
        }
        Some(_) => session.end_transaction(),
        None if result.is_err() => session.note_error(),
        None => {}
    }
    result
}

/// The clock a statement is parsed with: the open transaction's captured
/// clock when there is one, the wall clock otherwise (design §3.6). Parsing
/// folds `now()` and `CURRENT_TIMESTAMP` into literals, so a statement run
/// inside a transaction must fold the clock that transaction captured.
fn statement_clock(database: &Session) -> i64 {
    database
        .transaction_clock_micros()
        .unwrap_or_else(now_micros)
}

/// Opens the pipeline's implicit transaction on its first Execute at the clock
/// already captured for that statement.
async fn ensure_transaction_at(
    database: &mut Session,
    session: &mut ExtendedSession,
    clock_micros: i64,
) -> Result<(), OpenDbError> {
    if session.txn == TxnState::Idle {
        database.begin_implicit_transaction_at(clock_micros).await?;
        session.txn = TxnState::Implicit;
    }
    Ok(())
}

async fn handle_parse(
    stream: &mut dyn ConnectionStream,
    database: &mut Session,
    session: &mut ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<Flow> {
    let mut cursor = 0usize;
    let statement_name = read_cstring_from(payload, &mut cursor)?;
    let sql = read_cstring_from(payload, &mut cursor)?;
    let declared = read_u16_at(payload, &mut cursor)?;
    let mut param_oids = Vec::with_capacity(usize::from(declared));
    for _ in 0..declared {
        param_oids.push(read_i32_at(payload, &mut cursor)?);
    }
    expect_consumed(payload, cursor, "Parse")?;
    if !statement_name.is_empty() && session.statements.contains_key(statement_name) {
        return Err(protocol_error(
            "42P05",
            format!("prepared statement \"{statement_name}\" already exists"),
        ));
    }
    // Lexical validation and parameter count; rejects unterminated quotes and
    // comments up front.
    let placeholders = scan_placeholders(sql)?;
    let count = statement_param_count(&placeholders, usize::from(declared));
    param_oids.resize(count, 0);
    // Syntactic and semantic validation: the statement must parse (with
    // placeholder stand-ins) and its relations and columns must exist, so
    // invalid SQL fails at Parse as in PostgreSQL.
    let parsed = parse_with_dummies(sql, &param_oids)?;
    database.refresh_catalog_view().await?;
    let described = match analyze(database, &parsed)? {
        Shape::Known(described) => Some(described),
        // Expression-typed columns (a table-less select, a series) are
        // described on demand instead of promised: a bare parameter keeps its
        // declared type, but any other substitution can change the type.
        Shape::NoRows | Shape::Constant(_) | Shape::Series(_) => None,
    };

    let reported_oids = infer_param_oids(database, sql, &parsed, &param_oids);
    let prepared = PreparedStatement {
        sql: sql.to_owned(),
        param_oids,
        reported_oids,
        described,
    };
    let replaced = session
        .statements
        .get(statement_name)
        .map_or(0, |existing| {
            statement_name.len() + existing.retained_bytes()
        });
    if session.statements.len() >= MAX_PREPARED_STATEMENTS && replaced == 0 {
        return Err(protocol_error(
            "54000",
            format!("too many prepared statements (limit {MAX_PREPARED_STATEMENTS})"),
        ));
    }
    if session.retained_bytes() - replaced + statement_name.len() + prepared.retained_bytes()
        > MAX_RETAINED_BYTES
    {
        return Err(retention_limit());
    }
    // Re-parsing a statement name replaces it and closes its portals.
    session
        .portals
        .retain(|_, portal| portal.statement != statement_name);
    session
        .statements
        .insert(statement_name.to_owned(), prepared);
    write_message(stream, b'1', &[]).await?;
    Ok(Flow::Ok)
}

fn retention_limit() -> anyhow::Error {
    protocol_error(
        "54000",
        format!("session retains more than {MAX_RETAINED_BYTES} bytes of statements and portals"),
    )
}

/// Rejects trailing bytes: a message must be consumed exactly.
fn expect_consumed(payload: &[u8], cursor: usize, message: &str) -> anyhow::Result<()> {
    if cursor != payload.len() {
        return Err(protocol_error(
            "08P01",
            format!("invalid message format: trailing bytes in {message}"),
        ));
    }
    Ok(())
}

/// Resolves the format code of parameter (or column) `index` from a Bind
/// format-code list: empty = text for all, one code = applies to all,
/// otherwise one code per item.
fn format_for(formats: &[u16], index: usize) -> u16 {
    match formats.len() {
        0 => 0,
        1 => formats[0],
        _ => formats.get(index).copied().unwrap_or(0),
    }
}

fn read_format_code(payload: &[u8], cursor: &mut usize) -> anyhow::Result<u16> {
    let code = read_u16_at(payload, cursor)?;
    if code > 1 {
        return Err(protocol_error(
            "22023",
            format!("unrecognized format code: {code}"),
        ));
    }
    Ok(code)
}

async fn handle_bind(
    stream: &mut dyn ConnectionStream,
    database: &mut Session,
    session: &mut ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<Flow> {
    let mut cursor = 0usize;
    let portal_name = read_cstring_from(payload, &mut cursor)?.to_owned();
    let statement_name = read_cstring_from(payload, &mut cursor)?.to_owned();
    let statement = session
        .statements
        .get(&statement_name)
        .ok_or_else(|| {
            protocol_error(
                "26000",
                format!("prepared statement \"{statement_name}\" does not exist"),
            )
        })?
        .clone();
    if !portal_name.is_empty() && session.portals.contains_key(&portal_name) {
        return Err(protocol_error(
            "42P03",
            format!("portal \"{portal_name}\" already exists"),
        ));
    }
    let param_count = statement.param_oids.len();

    // Parameter format codes: none, one for all, or one per parameter.
    let format_count = read_u16_at(payload, &mut cursor)?;
    let mut formats: Vec<u16> = Vec::with_capacity(usize::from(format_count));
    for _ in 0..format_count {
        formats.push(read_format_code(payload, &mut cursor)?);
    }
    let value_count = usize::from(read_u16_at(payload, &mut cursor)?);
    if formats.len() > 1 && formats.len() != value_count {
        return Err(protocol_error(
            "08P01",
            format!(
                "bind message has {} parameter formats but {value_count} parameters",
                formats.len()
            ),
        ));
    }
    if value_count != param_count {
        return Err(protocol_error(
            "08P01",
            format!(
                "bind message supplies {value_count} parameters, but prepared statement \"{statement_name}\" requires {param_count}"
            ),
        ));
    }
    let mut values: Vec<Option<Vec<u8>>> = Vec::with_capacity(value_count);
    for index in 0..value_count {
        let len = read_i32_at(payload, &mut cursor)?;
        match len {
            -1 => values.push(None),
            len if len < -1 => {
                return Err(protocol_error(
                    "08P01",
                    format!("invalid length {len} for parameter ${}", index + 1),
                ));
            }
            len => {
                let len = len as usize;
                let end = cursor
                    .checked_add(len)
                    .filter(|end| *end <= payload.len())
                    .ok_or_else(|| {
                        protocol_error(
                            "08P01",
                            format!("Bind payload truncated at parameter ${}", index + 1),
                        )
                    })?;
                values.push(Some(payload[cursor..end].to_vec()));
                cursor = end;
            }
        }
    }
    // Result-column format codes.
    let result_format_count = read_u16_at(payload, &mut cursor)?;
    let mut result_formats = Vec::with_capacity(usize::from(result_format_count));
    for _ in 0..result_format_count {
        result_formats.push(read_format_code(payload, &mut cursor)?);
    }
    expect_consumed(payload, cursor, "Bind")?;

    let replaced = session
        .portals
        .get(&portal_name)
        .map_or(0, |existing| portal_name.len() + existing.retained_bytes());
    if session.portals.len() >= MAX_PORTALS && replaced == 0 {
        return Err(protocol_error(
            "54000",
            format!("too many portals (limit {MAX_PORTALS})"),
        ));
    }
    let sql_substituted = substitute_parameters(
        &statement.sql,
        &values,
        &formats,
        &statement.param_oids,
        &statement.reported_oids,
    )?;
    database.refresh_catalog_view().await?;
    let analyzed = parse(&sql_substituted).and_then(|parsed| {
        let shape = analyze(database, &parsed)?;
        Ok((parsed, shape))
    });
    let (parsed, shape) = match analyzed {
        Ok(analyzed) => analyzed,
        Err(error) => {
            let mut buffer = Vec::new();
            push_open_db_error_response(&mut buffer, &error)?;
            write_and_flush(stream, &buffer).await?;
            return Ok(Flow::Failed);
        }
    };
    // The shape promised at Parse or Describe must still hold (PostgreSQL:
    // "cached plan must not change result type").
    if let (Some(promised), Shape::Known(current)) = (&statement.described, &shape)
        && promised.columns != current.columns
    {
        return Err(protocol_error(
            "0A000",
            "cached plan must not change result type",
        ));
    }
    // PostgreSQL checks the result-format count at Bind, against the columns
    // of the statement (statements without a result set ignore the codes).
    if let Some(columns) = shape.arity() {
        check_result_formats(&result_formats, columns)?;
    }
    let param_columns = match &shape {
        Shape::Constant(_) | Shape::Series(_) => param_column_oids(
            &statement.sql,
            &statement.param_oids,
            shape.arity().unwrap_or(0),
        ),
        _ => Vec::new(),
    };
    let portal = BoundPortal {
        statement: statement_name,
        result_formats,
        tag: TagKind::of(&parsed),
        described: statement.described.clone(),
        param_columns,
        state: PortalState::Fresh(sql_substituted),
    };
    if session.retained_bytes() - replaced + portal_name.len() + portal.retained_bytes()
        > MAX_RETAINED_BYTES
    {
        return Err(retention_limit());
    }
    session.portals.insert(portal_name, portal);
    write_message(stream, b'2', &[]).await?;
    Ok(Flow::Ok)
}

fn check_result_formats(formats: &[u16], columns: usize) -> anyhow::Result<()> {
    if formats.len() > 1 && formats.len() != columns {
        return Err(protocol_error(
            "08P01",
            format!(
                "bind message has {} result formats but query has {columns} columns",
                formats.len()
            ),
        ));
    }
    Ok(())
}

/// Rough heap footprint of buffered rows, for the retention quota.
fn rows_bytes(columns: &[String], rows: &[Vec<Value>]) -> usize {
    let names: usize = columns.iter().map(|name| name.len() + 24).sum();
    names
        + rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|value| {
                        24 + match value {
                            Value::Text(text) => text.len(),
                            Value::Json(json) => json.to_string().len(),
                            Value::JsonKey { canonical, json } => {
                                canonical.len() + json.as_ref().map_or(0, String::len)
                            }
                            _ => 0,
                        }
                    })
                    .sum::<usize>()
                    + 24
            })
            .sum::<usize>()
}

/// Runs a portal's statement once and buffers its outcome. Everything runs
/// inside the pipeline's transaction, so an error found after execution (the
/// promised result shape no longer matching) aborts it before anything can
/// commit.
async fn materialize(
    database: &mut Session,
    session: &mut ExtendedSession,
    portal: &mut BoundPortal,
    deadlines: crate::database::UnitDeadlines,
) -> Result<(), OpenDbError> {
    let PortalState::Fresh(sql) =
        std::mem::replace(&mut portal.state, PortalState::Done { tag: String::new() })
    else {
        return Ok(());
    };
    let clock = statement_clock(database);
    let mut statement = parse_at(&sql, clock)?;
    // A read never materializes more rows than the session quota could hold:
    // the engine stops at the cap, and a result that reaches it overflows the
    // quota below (54000) exactly as the full result would have.
    let remaining =
        MAX_RETAINED_BYTES.saturating_sub(session.retained_bytes() + portal.retained_bytes());
    bound_read(&mut statement, remaining / MIN_BUFFERED_ROW_BYTES);
    // Design §3.6: transaction control answers before the pipeline's implicit
    // transaction opens, so Parse/Bind/Execute of COMMIT on an idle session
    // reports 25P01 instead of committing an empty implicit block.
    if !(session.txn == TxnState::Idle && matches!(statement, Statement::Commit)) {
        ensure_transaction_at(database, session, clock).await?;
    }
    // Capture the snapshot for the first data statement. Transaction control
    // leaves capture to that statement, including after an extended BEGIN.
    if !matches!(
        statement,
        Statement::Begin | Statement::Commit | Statement::Rollback
    ) {
        let sync_deadline = if database.uses_replay() {
            deadlines.submission
        } else {
            deadlines.outcome
        };
        database.sync_transaction_view_until(sync_deadline).await?;
    }
    // The catalog may have changed since the shape was promised (another
    // session's committed DDL): names, arity and types must all still match.
    if let Some(promised) = &portal.described
        && let Shape::Known(current) = analyze(database, &statement)?
        && promised.columns != current.columns
    {
        session.note_error();
        return Err(OpenDbError::Sql(
            "0A000: cached plan must not change result type".to_owned(),
        ));
    }
    match run_statement_with_deadlines(database, session, statement, Some(&sql), deadlines).await? {
        QueryResult::Command { tag } => portal.state = PortalState::Done { tag },
        QueryResult::Rows {
            columns,
            column_types,
            rows,
            command_tag,
        } => {
            let mut types = derive_oids(&resolve_row_description_types(
                &columns,
                &column_types,
                &rows,
            ));
            apply_param_oids(&mut types, &portal.param_columns);
            if let Some(promised) = &portal.described {
                let renamed = promised.exact_names
                    && promised
                        .columns
                        .iter()
                        .map(|(name, _)| name)
                        .ne(columns.iter());
                // Catalog metadata from the executing node describes even an
                // empty result. Row-based fallback types can be guesses.
                let retyped = !column_types.is_empty()
                    && (column_types.len() != columns.len()
                        || promised.columns.iter().map(|(_, oid)| oid).ne(&types));
                if promised.columns.len() != columns.len() || renamed || retyped {
                    session.note_error();
                    return Err(OpenDbError::Sql(
                        "0A000: cached plan must not change result type".to_owned(),
                    ));
                }
                types = promised.oids();
            }
            let formats = &portal.result_formats;
            if formats.len() > 1 && formats.len() != columns.len() {
                session.note_error();
                return Err(OpenDbError::Sql(format!(
                    "08P01: bind message has {} result formats but query has {} columns",
                    formats.len(),
                    columns.len()
                )));
            }
            let bytes = rows_bytes(&columns, &rows);
            if session.retained_bytes() + portal.retained_bytes() + bytes > MAX_RETAINED_BYTES {
                session.note_error();
                return Err(OpenDbError::Sql(format!(
                    "54000: session retains more than {MAX_RETAINED_BYTES} bytes of statements and portals"
                )));
            }
            portal.state = PortalState::Rows {
                columns,
                types,
                rows,
                next: 0,
                bytes,
                command_tag,
            };
        }
    }
    Ok(())
}

/// Smallest footprint `rows_bytes` charges for a buffered row (one value).
const MIN_BUFFERED_ROW_BYTES: usize = 48;

/// Caps the LIMIT of a read so the engine produces at most `cap + 1` rows.
/// Writes (RETURNING) are never altered.
fn bound_read(statement: &mut Statement, cap: usize) {
    let bound = u64::try_from(cap).map_or(u64::MAX, |cap| cap.saturating_add(1));
    match statement {
        Statement::SelectAll { limit, .. }
        | Statement::Select { limit, .. }
        | Statement::SelectSeries { limit, .. } => {
            *limit = Some(limit.map_or(bound, |limit| limit.min(bound)));
        }
        _ => {}
    }
}

fn derive_oids(types: &[ColumnType]) -> Vec<i32> {
    types.iter().map(oid_for_column_type).collect()
}

fn apply_param_oids(oids: &mut [i32], param_columns: &[Option<i32>]) {
    for (slot, declared) in oids.iter_mut().zip(param_columns) {
        if let Some(declared) = declared {
            *slot = *declared;
        }
    }
}

/// What a statement returns, from semantic analysis alone (nothing runs).
enum Shape {
    /// No result set.
    NoRows,
    /// Columns and wire types known from the catalog.
    Known(Described),
    /// A table-less `SELECT <expr>, ...`: only the column count is static;
    /// types come from the (constant, side-effect-free) evaluation.
    Constant(usize),
    /// A `generate_series` read: names and count are static, types come from
    /// the projection expressions. Described without running (and without
    /// buffering a row), but not promised across Parse/Bind: substituting a
    /// parameter can change an expression's type.
    Series(Described),
}

impl Shape {
    fn arity(&self) -> Option<usize> {
        match self {
            Self::NoRows => None,
            Self::Known(described) | Self::Series(described) => Some(described.columns.len()),
            Self::Constant(count) => Some(*count),
        }
    }
}

type Catalog = Vec<(String, ColumnType)>;

fn sql_error(code: &str, message: String) -> OpenDbError {
    OpenDbError::Sql(format!("{code}: {message}"))
}

/// PostgreSQL's 25P02, for a statement refused because its block is aborted.
fn transaction_aborted() -> OpenDbError {
    OpenDbError::Sql(
        "25P02: current transaction is aborted, commands ignored until end of transaction block"
            .to_owned(),
    )
}

fn catalog_table(database: &Session, table: &str) -> Result<Catalog, OpenDbError> {
    database
        .table_columns(table)
        .ok_or_else(|| sql_error("42P01", format!("relation \"{table}\" does not exist")))
}

fn bare_name(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

fn catalog_column<'a>(
    catalog: &'a Catalog,
    name: &str,
) -> Result<&'a (String, ColumnType), OpenDbError> {
    let bare = bare_name(name);
    catalog
        .iter()
        .find(|(column, _)| column == bare)
        .ok_or_else(|| sql_error("42703", format!("column \"{bare}\" does not exist")))
}

/// Checks a column name that is neither empty (expression) nor an ordinal.
fn require_column(catalog: &Catalog, name: &str) -> Result<(), OpenDbError> {
    if name.is_empty() || name.chars().all(|c| c.is_ascii_digit()) {
        return Ok(());
    }
    catalog_column(catalog, name).map(|_| ())
}

fn returning_shape(
    catalog: &Catalog,
    clause: &Option<ReturningClause>,
) -> Result<Shape, OpenDbError> {
    let columns = match clause {
        None => return Ok(Shape::NoRows),
        Some(ReturningClause::Star) => catalog
            .iter()
            .map(|(name, ty)| (name.clone(), oid_for_column_type(ty)))
            .collect(),
        Some(ReturningClause::Columns(names)) => names
            .iter()
            .map(|name| {
                catalog_column(catalog, name)
                    .map(|(column, ty)| (column.clone(), oid_for_column_type(ty)))
            })
            .collect::<Result<Vec<_>, _>>()?,
    };
    Ok(Shape::Known(Described {
        columns,
        exact_names: true,
    }))
}

fn aggregated_columns(
    projection: &AggregateProjection,
    lookup: &dyn Fn(&str) -> Result<ColumnType, OpenDbError>,
) -> Result<Vec<(String, i32)>, OpenDbError> {
    projection
        .items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            Ok((
                aggregate_item_default_name(item, index),
                oid_for_column_type(&aggregate_item_type(&item.expr, lookup)?),
            ))
        })
        .collect()
}

/// Semantic analysis shared by Parse, Bind and Describe: relations and
/// columns must exist, and the result shape comes from the catalog. Nothing is
/// executed, so it costs nothing against the session quotas.
fn analyze(database: &Session, statement: &Statement) -> Result<Shape, OpenDbError> {
    match statement {
        Statement::SelectAll {
            table,
            predicate,
            order_by,
            columns,
            group_by,
            ..
        } => {
            let catalog = catalog_table(database, table)?;
            for predicate in predicate {
                require_column(&catalog, &predicate.column)?;
            }
            if let Some(order_by) = order_by {
                require_column(&catalog, &order_by.column)?;
            }
            for column in group_by {
                require_column(&catalog, column)?;
            }
            let (columns, exact_names) = match columns {
                SelectColumns::Star => (
                    catalog
                        .iter()
                        .map(|(name, ty)| (name.clone(), oid_for_column_type(ty)))
                        .collect(),
                    true,
                ),
                SelectColumns::Explicit(names) => (
                    names
                        .iter()
                        .map(|name| {
                            catalog_column(&catalog, name)
                                .map(|(column, ty)| (column.clone(), oid_for_column_type(ty)))
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                    true,
                ),
                SelectColumns::Aggregated(projection) => (
                    aggregated_columns(projection, &|name| {
                        catalog_column(&catalog, name).map(|(_, ty)| ty.clone())
                    })?,
                    false,
                ),
            };
            Ok(Shape::Known(Described {
                columns,
                exact_names,
            }))
        }
        Statement::Select {
            left,
            joins,
            columns,
            ..
        } => {
            let mut tables = vec![(left.clone(), catalog_table(database, left)?)];
            for join in joins {
                tables.push((join.right.clone(), catalog_table(database, &join.right)?));
            }
            // A qualified name resolves in its table, a bare one in the first
            // table that has it.
            let lookup = |name: &str| -> Result<ColumnType, OpenDbError> {
                let bare = bare_name(name);
                let qualifier = name.rsplit_once('.').map(|(qualifier, _)| qualifier);
                let scoped = tables
                    .iter()
                    .filter(|(table, _)| qualifier.is_none_or(|qualifier| qualifier == table));
                for (_, catalog) in scoped {
                    if let Some((_, ty)) = catalog.iter().find(|(column, _)| column == bare) {
                        return Ok(ty.clone());
                    }
                }
                Err(sql_error(
                    "42703",
                    format!("column \"{name}\" does not exist"),
                ))
            };
            let columns = match columns {
                SelectColumns::Star => tables
                    .iter()
                    .flat_map(|(table, catalog)| {
                        catalog.iter().map(move |(name, ty)| {
                            (format!("{table}.{name}"), oid_for_column_type(ty))
                        })
                    })
                    .collect(),
                SelectColumns::Explicit(names) => names
                    .iter()
                    .map(|name| {
                        Ok((
                            bare_name(name).to_owned(),
                            oid_for_column_type(&lookup(name)?),
                        ))
                    })
                    .collect::<Result<Vec<_>, OpenDbError>>()?,
                SelectColumns::Aggregated(projection) => aggregated_columns(projection, &lookup)?,
            };
            Ok(Shape::Known(Described {
                columns,
                exact_names: false,
            }))
        }
        Statement::SelectExpr { items } => Ok(Shape::Constant(items.len())),
        Statement::SelectSeries {
            source,
            items,
            predicate,
            order_by,
            ..
        } => {
            let columns = series_read_columns(source, items, predicate, order_by.as_ref())?;
            Ok(Shape::Series(Described {
                columns: columns
                    .iter()
                    .map(|(name, ty)| (name.clone(), oid_for_column_type(ty)))
                    .collect(),
                exact_names: true,
            }))
        }
        Statement::InsertSelect {
            table,
            columns,
            query,
            returning,
        } => {
            let catalog = catalog_table(database, table)?;
            for column in columns.iter().flatten() {
                require_column(&catalog, column)?;
            }
            // The source is analyzed too: an unknown relation, column or
            // series reference fails at Parse, before anything is written.
            analyze(database, query)?;
            returning_shape(&catalog, returning)
        }
        Statement::Insert {
            table,
            columns,
            returning,
            ..
        } => {
            let catalog = catalog_table(database, table)?;
            for column in columns.iter().flatten() {
                require_column(&catalog, column)?;
            }
            returning_shape(&catalog, returning)
        }
        Statement::InsertBatch(rows) => {
            let Some((first, rest)) = rows.split_first() else {
                return Ok(Shape::NoRows);
            };
            // The parser gives every row the same RETURNING clause, but
            // individual DEFAULT values can change the target column lists.
            let shape = analyze(database, first)?;
            for row in rest {
                analyze(database, row)?;
            }
            Ok(shape)
        }
        Statement::UpdateRow {
            table,
            assignments,
            returning,
            ..
        } => {
            let catalog = catalog_table(database, table)?;
            for (column, _) in assignments {
                require_column(&catalog, column)?;
            }
            returning_shape(&catalog, returning)
        }
        Statement::UpdateWhere {
            table,
            predicate,
            assignments,
            returning,
        } => {
            let catalog = catalog_table(database, table)?;
            for (column, _) in assignments {
                require_column(&catalog, column)?;
            }
            for predicate in predicate {
                require_column(&catalog, &predicate.column)?;
            }
            returning_shape(&catalog, returning)
        }
        Statement::DeleteRow {
            table, returning, ..
        } => returning_shape(&catalog_table(database, table)?, returning),
        Statement::DeleteWhere {
            table,
            predicate,
            returning,
        } => {
            let catalog = catalog_table(database, table)?;
            for predicate in predicate {
                require_column(&catalog, &predicate.column)?;
            }
            returning_shape(&catalog, returning)
        }
        _ => Ok(Shape::NoRows),
    }
}

/// Splits the select list of `SELECT a, b AS c, ...` at top-level commas and
/// reports, per item, the parameter number when the item is a bare `$n`
/// (optionally aliased). Anything else, including `$1 || 'x AS y'`, is `None`.
/// A comment is dropped from an item, so it cannot turn a bare `$n` into an
/// expression.
fn select_list_params(sql: &str) -> Vec<Option<usize>> {
    let text = sql.trim().trim_end_matches(';').trim();
    let Some(prefix) = text.get(..6) else {
        return Vec::new();
    };
    if !prefix.eq_ignore_ascii_case("select") || !text[6..].starts_with(char::is_whitespace) {
        return Vec::new();
    }
    let list = &text[6..];
    // Only the projection is scanned: the source of a `generate_series` read
    // follows its last item and must not become part of it.
    let list = &list[..select_list_end(list)];
    let bytes = list.as_bytes();
    let mut items: Vec<String> = Vec::new();
    let mut item = String::new();
    let (mut start, mut depth, mut index) = (0usize, 0i32, 0usize);
    while index < bytes.len() {
        match skip_non_code(list, index) {
            Ok(Some(unit)) => {
                if unit.comment {
                    item.push_str(&list[start..index]);
                    item.push(' ');
                    start = unit.end;
                }
                index = unit.end;
                continue;
            }
            // Parse rejects an unterminated unit long before the projection is
            // read; when one is seen anyway, the rest is read as code.
            Err(_) => break,
            Ok(None) => {}
        }
        match bytes[index] {
            b',' if depth == 0 => {
                item.push_str(&list[start..index]);
                items.push(std::mem::take(&mut item));
                start = index + 1;
            }
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ => {}
        }
        index += 1;
    }
    item.push_str(&list[start..]);
    items.push(item);
    items
        .into_iter()
        .map(|item| param_only_item(&item))
        .collect()
}

fn param_only_item(item: &str) -> Option<usize> {
    let rest = item.trim().strip_prefix('$')?;
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    if digits.is_empty() {
        return None;
    }
    let after = rest[digits.len()..].trim_start();
    if !after.is_empty() {
        let keyword = after.get(..2)?;
        if !keyword.eq_ignore_ascii_case("as") || !after[2..].starts_with(char::is_whitespace) {
            return None;
        }
    }
    digits.parse().ok()
}

/// End of a select list: the first top-level `FROM` keyword, or the whole
/// text. The list is read the way the parser reads the statement, so a `FROM`
/// inside a quoted string, a quoted identifier, a dollar-quoted body or a
/// comment does not end the projection.
fn select_list_end(list: &str) -> usize {
    let bytes = list.as_bytes();
    let (mut depth, mut index) = (0i32, 0usize);
    while index < bytes.len() {
        match skip_non_code(list, index) {
            Ok(Some(unit)) => {
                index = unit.end;
                continue;
            }
            // Parse rejects an unterminated unit long before the projection is
            // read; one that reaches here cannot hide a `FROM`.
            Err(_) => return list.len(),
            Ok(None) => {}
        }
        match bytes[index] {
            b'(' => depth += 1,
            b')' => depth -= 1,
            b'f' | b'F' if depth == 0 && keyword_starts_at(list, index, "from") => return index,
            _ => {}
        }
        index += 1;
    }
    list.len()
}

/// True when `keyword` starts at `index` as a whole word.
fn keyword_starts_at(text: &str, index: usize, keyword: &str) -> bool {
    let Some(candidate) = text.get(index..index + keyword.len()) else {
        return false;
    };
    candidate.eq_ignore_ascii_case(keyword)
        && text[..index]
            .chars()
            .next_back()
            .is_none_or(char::is_whitespace)
        && text
            .get(index + keyword.len()..)
            .is_none_or(|rest| rest.starts_with(char::is_whitespace))
}

/// Declared wire OID of the result columns of `SELECT $1, ...` (an unspecified
/// parameter resolves to text, as PostgreSQL does).
fn param_column_oids(sql: &str, param_oids: &[i32], arity: usize) -> Vec<Option<i32>> {
    let items = select_list_params(sql);
    if items.len() != arity {
        return Vec::new();
    }
    items
        .into_iter()
        .map(|number| {
            let index = number?.checked_sub(1)?;
            Some(match param_oids.get(index).copied().unwrap_or(0) {
                0 => OID_TEXT,
                oid => oid,
            })
        })
        .collect()
}

/// Type of every parameter for ParameterDescription: declared, else the type of
/// the column it is compared with (`col = $1`), else text.
fn infer_param_oids(
    database: &Session,
    sql: &str,
    parsed: &Statement,
    declared: &[i32],
) -> Vec<i32> {
    let table = match parsed {
        Statement::SelectAll { table, .. }
        | Statement::UpdateWhere { table, .. }
        | Statement::UpdateRow { table, .. }
        | Statement::DeleteWhere { table, .. }
        | Statement::DeleteRow { table, .. } => Some(table),
        _ => None,
    };
    let catalog = table.and_then(|table| database.table_columns(table));
    let mut inferred = vec![0; declared.len()];
    if let (Some(catalog), Ok(placeholders)) = (&catalog, scan_placeholders(sql)) {
        for placeholder in placeholders {
            let before = sql[..placeholder.start]
                .trim_end()
                .trim_end_matches(['=', '<', '>', '!'])
                .trim_end();
            let name: String = before
                .chars()
                .rev()
                .take_while(|c| c.is_alphanumeric() || *c == '_' || *c == '.')
                .collect::<String>()
                .chars()
                .rev()
                .collect();
            if before.len() == sql[..placeholder.start].trim_end().len() || name.is_empty() {
                continue;
            }
            if let Some((_, ty)) = catalog
                .iter()
                .find(|(column, _)| column == bare_name(&name))
                && let Some(slot) = inferred.get_mut(placeholder.index - 1)
                && *slot == 0
            {
                *slot = oid_for_column_type(ty);
            }
        }
    }
    declared
        .iter()
        .zip(inferred)
        .map(|(declared, inferred)| match (declared, inferred) {
            (0, 0) => OID_TEXT,
            (0, inferred) => inferred,
            (declared, _) => *declared,
        })
        .collect()
}

/// Result type of a table-less select expression from its AST alone (the
/// function return-type table): jsonb-typed expressions (`jsonb_build_object`,
/// `::jsonb`, a `||` chain with a jsonb operand) are JSONB, literals
/// follow their value type, `now()`/`current_timestamp` are timestamps,
/// everything else is TEXT. Nothing is evaluated.
fn static_expr_oid(expr: &opendb_sql::ast::SelectExpr) -> i32 {
    use opendb_sql::ast::{SelectExpr, SelectFunction};
    if expr_is_jsonb_typed(expr) {
        return OID_JSONB;
    }
    match expr {
        SelectExpr::Function(SelectFunction::Now | SelectFunction::CurrentTimestamp) => {
            OID_TIMESTAMP
        }
        SelectExpr::Literal(Value::Int64(_)) => OID_INT8,
        SelectExpr::Literal(Value::Float64(_)) => OID_FLOAT8,
        SelectExpr::Literal(Value::Bool(_)) => OID_BOOL,
        SelectExpr::Literal(Value::Timestamp(_)) => OID_TIMESTAMP,
        _ => OID_TEXT,
    }
}

/// Result shape for Describe: catalog shapes need no execution; the only
/// probe left is a table-less constant SELECT, which touches no table.
fn describe_shape(
    database: &Session,
    txn: TxnState,
    statement: &Statement,
    shape: Shape,
    param_columns: &[Option<i32>],
) -> Result<Option<Described>, OpenDbError> {
    match shape {
        Shape::NoRows => Ok(None),
        Shape::Known(described) => Ok(Some(described)),
        Shape::Series(mut described) => {
            // The series projection is typed from the AST, where a bare `$n`
            // is a dummy NULL: the declared type wins, as for `SELECT $1`.
            described.apply_param_oids(param_columns);
            Ok(Some(described))
        }
        Shape::Constant(_) => {
            if txn == TxnState::Failed {
                return Err(OpenDbError::Sql(
                    "25P02: current transaction is aborted, commands ignored until end of transaction block"
                        .to_owned(),
                ));
            }
            // A table-less metadata probe must leave the replay prefix alone.
            let executed = match SqlEngine::default()
                .execute_at(statement.clone(), statement_clock(database))
            {
                Ok(result) => result,
                // Metadata that cannot be derived without evaluating dummy
                // values must not fail a valid statement: describe it from
                // the declared or inferred types (text otherwise).
                Err(_) => {
                    let (mut names, mut oids) = (Vec::new(), Vec::new());
                    if let Statement::SelectExpr { items } = statement {
                        for (index, item) in items.iter().enumerate() {
                            names.push(select_expr_column_name(item, index));
                            oids.push(static_expr_oid(&item.expr));
                        }
                    }
                    apply_param_oids(&mut oids, param_columns);
                    return Ok(Some(Described {
                        columns: names.into_iter().zip(oids).collect(),
                        exact_names: false,
                    }));
                }
            };
            match executed {
                QueryResult::Rows {
                    columns,
                    column_types,
                    rows,
                    ..
                } => {
                    let mut oids = derive_oids(&resolve_row_description_types(
                        &columns,
                        &column_types,
                        &rows,
                    ));
                    // An explicit cast (or other jsonb-typed expression) fixes
                    // the type statically: a NULL dummy value must not demote
                    // it to text.
                    if let Statement::SelectExpr { items } = statement {
                        for (oid, item) in oids.iter_mut().zip(items) {
                            if expr_is_jsonb_typed(&item.expr) {
                                *oid = OID_JSONB;
                            }
                        }
                    }
                    apply_param_oids(&mut oids, param_columns);
                    Ok(Some(Described {
                        columns: columns.into_iter().zip(oids).collect(),
                        exact_names: false,
                    }))
                }
                QueryResult::Command { .. } => Ok(None),
            }
        }
    }
}

fn push_described(
    buffer: &mut Vec<u8>,
    described: Option<&Described>,
    formats: &[u16],
) -> anyhow::Result<()> {
    match described {
        Some(described) => {
            let names: Vec<String> = described.columns.iter().map(|(n, _)| n.clone()).collect();
            push_row_description(buffer, &names, &described.oids(), formats)
        }
        None => push_message(buffer, b'n', &[]),
    }
}

/// Describe never executes a statement: it reports parameter types and the
/// result columns derived from the catalog (declared parameter OIDs are kept).
async fn handle_describe(
    stream: &mut dyn ConnectionStream,
    database: &mut Session,
    session: &mut ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<Flow> {
    let mut cursor = 1usize;
    let Some(&kind) = payload.first() else {
        return Err(protocol_error("08P01", "Describe payload too short"));
    };
    let name = read_cstring_from(payload, &mut cursor)?.to_owned();
    expect_consumed(payload, cursor, "Describe")?;
    database.refresh_catalog_view().await?;
    let mut buffer = Vec::new();
    match kind {
        b'S' => {
            let statement = session.statements.get(&name).ok_or_else(|| {
                protocol_error(
                    "26000",
                    format!("prepared statement \"{name}\" does not exist"),
                )
            })?;
            let (sql, oids, reported, promised) = (
                statement.sql.clone(),
                statement.param_oids.clone(),
                statement.reported_oids.clone(),
                statement.described.clone(),
            );
            let mut body = Vec::new();
            body.extend_from_slice(&(reported.len() as u16).to_be_bytes());
            for oid in &reported {
                body.extend_from_slice(&oid.to_be_bytes());
            }
            push_message(&mut buffer, b't', &body)?;
            let parsed = parse_with_dummies(&sql, &oids)?;
            let shape = analyze(database, &parsed)?;
            let described = match promised {
                Some(described) if matches!(&shape, Shape::Known(current) if described.columns != current.columns) =>
                {
                    return Err(protocol_error(
                        "0A000",
                        "cached plan must not change result type",
                    ));
                }
                Some(described) => Some(described),
                None => {
                    let arity = shape.arity().unwrap_or(0);
                    let param_columns = param_column_oids(&sql, &oids, arity);
                    describe_shape(database, session.txn, &parsed, shape, &param_columns)?
                }
            };
            if let (Some(described), Some(statement)) =
                (&described, session.statements.get_mut(&name))
            {
                statement.described = Some(described.clone());
            }
            // Statement Describe reports text format for every column.
            push_described(&mut buffer, described.as_ref(), &[])?;
        }
        b'P' => {
            let portal = session.portals.get(&name).ok_or_else(|| {
                protocol_error("34000", format!("portal \"{name}\" does not exist"))
            })?;
            let described = match (&portal.described, &portal.state) {
                (Some(described), _) => Some(described.clone()),
                (None, PortalState::Fresh(sql)) => {
                    let parsed = parse(sql)?;
                    let shape = analyze(database, &parsed)?;
                    describe_shape(database, session.txn, &parsed, shape, &portal.param_columns)?
                }
                (None, PortalState::Rows { columns, types, .. }) => Some(Described {
                    columns: columns.iter().cloned().zip(types.iter().copied()).collect(),
                    exact_names: false,
                }),
                (None, PortalState::Done { .. }) => None,
            };
            let portal = session
                .portals
                .get_mut(&name)
                .expect("portal checked above");
            if let Some(described) = &described {
                check_result_formats(&portal.result_formats, described.columns.len())?;
                portal.described = Some(described.clone());
            }
            let formats: Vec<u16> = (0..described.as_ref().map_or(0, |d| d.columns.len()))
                .map(|index| format_for(&portal.result_formats, index))
                .collect();
            push_described(&mut buffer, described.as_ref(), &formats)?;
        }
        other => {
            return Err(protocol_error(
                "08P01",
                format!("invalid DESCRIBE message subtype {other}"),
            ));
        }
    }
    write_and_flush(stream, &buffer).await?;
    Ok(Flow::Ok)
}

async fn handle_execute(
    stream: &mut dyn ConnectionStream,
    database: &mut Session,
    session: &mut ExtendedSession,
    payload: &[u8],
    copy_limits: CopyLimits,
) -> anyhow::Result<Flow> {
    let deadlines = database.unit_deadlines_now();
    let mut cursor = 0usize;
    let portal_name = read_cstring_from(payload, &mut cursor)?.to_owned();
    let max_rows = read_i32_at(payload, &mut cursor)?;
    expect_consumed(payload, cursor, "Execute")?;
    let max_rows = usize::try_from(max_rows).unwrap_or(0);
    let Some(mut portal) = session.portals.remove(&portal_name) else {
        return Err(protocol_error(
            "34000",
            format!("portal \"{portal_name}\" does not exist"),
        ));
    };

    let mut buffer = Vec::new();
    if session.txn == TxnState::Failed && !matches!(portal.state, PortalState::Fresh(_)) {
        // An already-run portal must not leak rows out of an aborted block.
        push_open_db_error_response(
            &mut buffer,
            &OpenDbError::Sql(
                "25P02: current transaction is aborted, commands ignored until end of transaction block"
                    .to_owned(),
            ),
        )?;
        write_and_flush(stream, &buffer).await?;
        return Ok(Flow::Failed);
    }
    if matches!(
        &portal.state,
        PortalState::Fresh(sql) if matches!(parse(sql), Ok(Statement::CopyFromStdin { .. }))
    ) {
        return execute_copy_portal(
            stream,
            database,
            session,
            portal,
            &portal_name,
            copy_limits,
            deadlines,
        )
        .await;
    }
    if matches!(portal.state, PortalState::Fresh(_))
        && let Err(error) = materialize(database, session, &mut portal, deadlines).await
    {
        // The failed portal is dropped, as PostgreSQL does.
        let fatal = matches!(error, OpenDbError::OutcomeUnknown(_));
        push_open_db_error_response(&mut buffer, &error)?;
        write_and_flush(stream, &buffer).await?;
        // Fatal 08007 (design §3.6): the error is already sent; close.
        return Ok(if fatal { Flow::Close } else { Flow::Failed });
    }

    let tag = portal.tag;
    let formats = portal.result_formats.clone();
    let mut encoded = Ok(());
    match &mut portal.state {
        PortalState::Rows {
            types,
            rows,
            next,
            command_tag,
            ..
        } => {
            // Execute never sends a RowDescription: Describe does.
            let remaining = rows.len() - *next;
            let take = if max_rows == 0 {
                remaining
            } else {
                remaining.min(max_rows)
            };
            for row in &rows[*next..*next + take] {
                if let Err(error) = push_data_row(&mut buffer, row, &formats, types) {
                    encoded = Err(error);
                    break;
                }
            }
            *next += take;
            // PostgreSQL suspends whenever the row limit is reached, even when
            // that was the last row; the next Execute then completes.
            if max_rows > 0 && take == max_rows {
                push_message(&mut buffer, b's', &[])?;
            } else {
                let completion = command_tag.clone().unwrap_or_else(|| tag.tag(take));
                push_command_complete(&mut buffer, &completion)?;
                portal.state = PortalState::Done { tag: tag.tag(0) };
            }
        }
        PortalState::Done { tag } => push_command_complete(&mut buffer, tag)?,
        PortalState::Fresh(_) => unreachable!("fresh portal is materialized above"),
    }
    if let Err(error) = encoded {
        let (code, message) = match error.downcast_ref::<ProtocolError>() {
            Some(protocol) => (protocol.code, protocol.message.clone()),
            None => ("XX000", format!("{error:#}")),
        };
        let mut failure = Vec::new();
        push_error_response_with_sqlstate(&mut failure, code, &message, None, None)?;
        write_and_flush(stream, &failure).await?;
        return Ok(Flow::Failed);
    }
    push_notices(&mut buffer, std::mem::take(&mut session.notices))?;
    write_and_flush(stream, &buffer).await?;
    if session.txn != TxnState::Idle {
        session.portals.insert(portal_name, portal);
    }
    Ok(Flow::Ok)
}

/// Extended protocol: `Execute` of a `COPY ... FROM STDIN` portal runs the copy
/// sub-protocol and reports `COPY n`, as PostgreSQL does, instead of refusing
/// the statement. Parse, Bind and Describe treat it like any other statement:
/// it has no result columns, so Describe answers NoData. Flush and Sync sent
/// while the data stream is open are ignored, so a driver that pipelines them
/// is served, and a failure leaves the block aborted until the next Sync.
async fn execute_copy_portal(
    stream: &mut dyn ConnectionStream,
    database: &mut Session,
    session: &mut ExtendedSession,
    mut portal: BoundPortal,
    portal_name: &str,
    copy_limits: CopyLimits,
    deadlines: crate::database::UnitDeadlines,
) -> anyhow::Result<Flow> {
    let PortalState::Fresh(sql) = &portal.state else {
        unreachable!("only a fresh portal starts a COPY");
    };
    let mut buffer = Vec::new();
    let statement = match parse(sql) {
        Ok(statement) => statement,
        Err(error) => {
            push_open_db_error_response(&mut buffer, &error)?;
            write_and_flush(stream, &buffer).await?;
            return Ok(Flow::Failed);
        }
    };
    // The pipeline's transaction opens first: the copy is one of its
    // statements. An aborted block is refused inside `collect_copy_data`, the
    // entry point both protocols share.
    let clock = statement_clock(database);
    if let Err(error) = ensure_transaction_at(database, session, clock).await {
        push_open_db_error_response(&mut buffer, &error)?;
        write_and_flush(stream, &buffer).await?;
        return Ok(Flow::Failed);
    }
    match collect_copy_data(stream, database, session, statement, copy_limits, deadlines).await? {
        CopyIn::Payload { statement, data } => {
            let result = run_statement_with_deadlines(
                database,
                session,
                statement.with_copy_data(data),
                Some(sql),
                deadlines,
            )
            .await;
            match result {
                Ok(QueryResult::Command { tag }) => {
                    portal.state = PortalState::Done { tag: tag.clone() };
                    push_command_complete(&mut buffer, &tag)?;
                }
                Ok(QueryResult::Rows { .. }) => {
                    return Err(protocol_error(
                        "XX000",
                        "COPY returned rows instead of a command tag",
                    ));
                }
                Err(error) => {
                    let fatal = matches!(error, OpenDbError::OutcomeUnknown(_));
                    push_open_db_error_response(&mut buffer, &error)?;
                    write_and_flush(stream, &buffer).await?;
                    // Fatal 08007 (design §3.6): the error is already sent; close.
                    return Ok(if fatal { Flow::Close } else { Flow::Failed });
                }
            }
            push_notices(&mut buffer, std::mem::take(&mut session.notices))?;
            write_and_flush(stream, &buffer).await?;
            if session.txn != TxnState::Idle {
                session.portals.insert(portal_name.to_owned(), portal);
            }
            Ok(Flow::Ok)
        }
        CopyIn::Failed => Ok(Flow::Failed),
        CopyIn::Disconnect => Ok(Flow::Close),
    }
}

/// Queues the session's pending warnings as NoticeResponse messages.
fn push_notices(buffer: &mut Vec<u8>, notices: Vec<(&'static str, String)>) -> anyhow::Result<()> {
    for (code, message) in notices {
        let mut payload = Vec::new();
        for (field, value) in [(b'S', "WARNING"), (b'C', code), (b'M', message.as_str())] {
            payload.push(field);
            payload.extend_from_slice(value.as_bytes());
            payload.push(0);
        }
        payload.push(0);
        push_message(buffer, b'N', &payload)?;
    }
    Ok(())
}

async fn handle_close(
    stream: &mut dyn ConnectionStream,
    session: &mut ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<Flow> {
    let Some(&kind) = payload.first() else {
        return Err(protocol_error("08P01", "Close payload too short"));
    };
    let mut cursor = 1usize;
    let name = read_cstring_from(payload, &mut cursor)?.to_owned();
    expect_consumed(payload, cursor, "Close")?;
    match kind {
        // Closing a prepared statement implicitly closes the portals
        // constructed from it (PostgreSQL protocol documentation, Close).
        b'S' => {
            session.statements.remove(&name);
            session.portals.retain(|_, portal| portal.statement != name);
        }
        b'P' => {
            session.portals.remove(&name);
        }
        other => {
            return Err(protocol_error(
                "08P01",
                format!("invalid Close type {}", other as char),
            ));
        }
    }
    write_message(stream, b'3', &[]).await?;
    Ok(Flow::Ok)
}

/// One `$N` placeholder located in code position of a SQL text.
#[derive(Clone, Copy, Debug)]
struct Placeholder {
    start: usize,
    end: usize,
    /// 1-based parameter number.
    index: usize,
}

fn syntax_error(message: &str) -> anyhow::Error {
    protocol_error("42601", message)
}

/// One non-code unit of a SQL text: a quoted string, a quoted identifier, a
/// dollar-quoted body, or a comment (PostgreSQL nests block comments).
struct NonCode {
    /// Index just past the unit.
    end: usize,
    /// A comment separates tokens, so the projection scanners blank it.
    comment: bool,
}

/// Skips the non-code unit that starts at `index`, or `None` when `index` is at
/// code position. Every scanner in this module reads SQL through it, so a
/// `FROM`, a comma or a `$1` inside a quote or a comment never splits a
/// statement. Unterminated quotes, comments and dollar quotes are rejected
/// (42601) instead of being allowed to swallow the text that follows a
/// substituted value.
fn skip_non_code(sql: &str, index: usize) -> anyhow::Result<Option<NonCode>> {
    let bytes = sql.as_bytes();
    match bytes.get(index).copied() {
        Some(b'-') if bytes.get(index + 1) == Some(&b'-') => {
            let mut end = index + 2;
            while end < bytes.len() && bytes[end] != b'\n' {
                end += 1;
            }
            Ok(Some(NonCode { end, comment: true }))
        }
        Some(b'/') if bytes.get(index + 1) == Some(&b'*') => {
            let mut depth = 1usize;
            let mut end = index + 2;
            while depth > 0 {
                if end + 1 >= bytes.len() {
                    return Err(syntax_error("unterminated /* comment"));
                }
                if bytes[end] == b'/' && bytes[end + 1] == b'*' {
                    depth += 1;
                    end += 2;
                } else if bytes[end] == b'*' && bytes[end + 1] == b'/' {
                    depth -= 1;
                    end += 2;
                } else {
                    end += 1;
                }
            }
            Ok(Some(NonCode { end, comment: true }))
        }
        Some(quote @ (b'\'' | b'"')) => {
            let mut end = index + 1;
            loop {
                if end >= bytes.len() {
                    return Err(syntax_error(if quote == b'\'' {
                        "unterminated quoted string"
                    } else {
                        "unterminated quoted identifier"
                    }));
                }
                if bytes[end] == quote {
                    // A doubled quote escapes it; the unit goes on.
                    if bytes.get(end + 1) == Some(&quote) {
                        end += 2;
                        continue;
                    }
                    return Ok(Some(NonCode {
                        end: end + 1,
                        comment: false,
                    }));
                }
                end += 1;
            }
        }
        Some(b'$') => {
            // `$tag$ ... $tag$` (the tag may be empty).
            let mut end = index + 1;
            while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
                end += 1;
            }
            // A tag follows the identifier rule, so `$1` is a parameter and
            // never the start of a dollar quote.
            if bytes.get(end) != Some(&b'$') || bytes.get(index + 1).is_some_and(u8::is_ascii_digit)
            {
                return Ok(None);
            }
            let tag = &sql[index..=end];
            match sql[end + 1..].find(tag) {
                Some(offset) => Ok(Some(NonCode {
                    end: end + 1 + offset + tag.len(),
                    comment: false,
                })),
                None => Err(syntax_error("unterminated dollar-quoted string")),
            }
        }
        _ => Ok(None),
    }
}

/// Finds every `$N` placeholder in code position. A `$1` inside a string, a
/// quoted identifier, a dollar-quoted body or a comment is neither counted nor
/// substituted.
fn scan_placeholders(sql: &str) -> anyhow::Result<Vec<Placeholder>> {
    let bytes = sql.as_bytes();
    let mut found = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(unit) = skip_non_code(sql, i)? {
            i = unit.end;
            continue;
        }
        if bytes[i] == b'$' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit) {
            let mut end = i + 1;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            let index: usize = sql[i + 1..end]
                .parse()
                .ok()
                .filter(|index| (1..=usize::from(u16::MAX)).contains(index))
                .ok_or_else(|| {
                    protocol_error(
                        "42P02",
                        format!("there is no parameter ${}", &sql[i + 1..end]),
                    )
                })?;
            found.push(Placeholder {
                start: i,
                end,
                index,
            });
            i = end;
            continue;
        }
        i += 1;
    }
    Ok(found)
}

/// Number of parameters a statement takes: the larger of the declared OID
/// count and the highest `$N` used.
fn statement_param_count(placeholders: &[Placeholder], declared: usize) -> usize {
    let used = placeholders.iter().map(|p| p.index).max().unwrap_or(0);
    declared.max(used)
}

/// Substitutes `$1`/`$2`/... placeholders (code positions only) with the
/// parameter values as inline SQL literals, within `MAX_EXPANDED_SQL_BYTES`.
/// Text-format values keep the historical heuristic (numeric and boolean
/// looking text is emitted bare, anything else is quoted) unless the declared
/// type is textual; binary values are decoded according to the declared
/// parameter type OID.
fn substitute_parameters(
    sql: &str,
    values: &[Option<Vec<u8>>],
    formats: &[u16],
    param_oids: &[i32],
    reported_oids: &[i32],
) -> anyhow::Result<String> {
    let mut output = String::with_capacity(sql.len());
    let mut copied = 0usize;
    for placeholder in scan_placeholders(sql)? {
        let value = values.get(placeholder.index - 1).ok_or_else(|| {
            protocol_error(
                "08P01",
                format!(
                    "bind message supplies {} parameters, but prepared statement requires at least {}",
                    values.len(),
                    placeholder.index
                ),
            )
        })?;
        let format = format_for(formats, placeholder.index - 1);
        let oid = param_oids.get(placeholder.index - 1).copied().unwrap_or(0);
        // An unspecified parameter takes its reported type.
        let binary_oid = match oid {
            0 => reported_oids
                .get(placeholder.index - 1)
                .copied()
                .unwrap_or(0),
            declared => declared,
        };
        // Text and binary values both use the resolved type, the one
        // ParameterDescription reported.
        let rendered = render_bind_value(value.as_deref(), format, binary_oid, placeholder.index)?;
        output.push_str(&sql[copied..placeholder.start]);
        // `1-$1` with `$1 = -5` must not fuse into a `--` comment.
        if rendered.starts_with(['-', '+']) && output.ends_with(['-', '+']) {
            output.push(' ');
        }
        output.push_str(&rendered);
        copied = placeholder.end;
        if output.len() > MAX_EXPANDED_SQL_BYTES {
            return Err(expansion_limit());
        }
    }
    output.push_str(&sql[copied..]);
    if output.len() > MAX_EXPANDED_SQL_BYTES {
        return Err(expansion_limit());
    }
    Ok(output)
}

fn expansion_limit() -> anyhow::Error {
    protocol_error(
        "54000",
        format!("statement with bound parameters exceeds {MAX_EXPANDED_SQL_BYTES} bytes"),
    )
}

fn quote_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn invalid_binary(type_name: &str, detail: &str) -> anyhow::Error {
    protocol_error(
        "22P03",
        format!("incorrect binary data format for type {type_name}: {detail}"),
    )
}

fn fixed<const N: usize>(bytes: &[u8], type_name: &str) -> anyhow::Result<[u8; N]> {
    bytes.try_into().map_err(|_| {
        invalid_binary(
            type_name,
            &format!("expected {N} bytes, got {}", bytes.len()),
        )
    })
}

fn render_float(value: f64) -> String {
    if value.is_nan() {
        quote_literal("NaN")
    } else if value.is_infinite() {
        quote_literal(if value > 0.0 { "Infinity" } else { "-Infinity" })
    } else {
        let text = value.to_string();
        if text.contains('.') {
            text
        } else {
            format!("{text}.0")
        }
    }
}

fn utf8_param<'a>(bytes: &'a [u8], type_name: &str) -> anyhow::Result<&'a str> {
    let text =
        std::str::from_utf8(bytes).map_err(|_| invalid_binary(type_name, "invalid UTF-8"))?;
    if text.contains('\0') {
        return Err(invalid_binary(type_name, "NUL byte"));
    }
    Ok(text)
}

/// Placeholder stand-in used to parse a statement before any value is bound
/// (Parse validation and Describe). Attempt 0 uses NULL everywhere, attempt 1
/// a typed neutral value, so `LIMIT $1` still parses.
fn dummy_literal(oid: i32, attempt: usize) -> &'static str {
    if attempt == 0 {
        return "NULL";
    }
    match oid {
        OID_BOOL => "false",
        OID_FLOAT4 | OID_FLOAT8 => "0.0",
        OID_TEXT | OID_VARCHAR | OID_CHAR | OID_NAME | OID_JSON | OID_JSONB | OID_BYTEA
        | OID_UUID | OID_TIMESTAMP | OID_TIMESTAMPTZ => "''",
        _ => "0",
    }
}

/// Parses `sql` with stand-ins for its parameters. A statement that fails to
/// parse with every stand-in is reported with the first error.
fn parse_with_dummies(sql: &str, param_oids: &[i32]) -> anyhow::Result<Statement> {
    let mut first_error = None;
    for attempt in 0..2 {
        let mut output = String::with_capacity(sql.len());
        let mut copied = 0usize;
        for placeholder in scan_placeholders(sql)? {
            output.push_str(&sql[copied..placeholder.start]);
            let oid = param_oids.get(placeholder.index - 1).copied().unwrap_or(0);
            output.push_str(dummy_literal(oid, attempt));
            copied = placeholder.end;
        }
        output.push_str(&sql[copied..]);
        match parse(&output) {
            Ok(statement) => return Ok(statement),
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    Err(anyhow::Error::new(first_error.expect("two attempts ran")))
}

/// Renders a text-format value according to its declared type: a declared
/// numeric or boolean type must parse (22P02 otherwise) and keeps its type as a
/// bare literal; JSON types carry an explicit cast; other declared types are
/// string literals. Only an unspecified type falls back to the heuristic.
fn render_text_value(text: &str, oid: i32) -> anyhow::Result<String> {
    let invalid = |type_name: &str| {
        protocol_error(
            "22P02",
            format!("invalid input syntax for type {type_name}: \"{text}\""),
        )
    };
    match oid {
        OID_BOOL => match text.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "yes" | "y" | "on" | "1" => Ok("true".to_owned()),
            "f" | "false" | "no" | "n" | "off" | "0" => Ok("false".to_owned()),
            _ => Err(invalid("boolean")),
        },
        OID_INT2 | OID_INT4 | OID_INT8 => {
            let (name, min, max) = match oid {
                OID_INT2 => ("smallint", i64::from(i16::MIN), i64::from(i16::MAX)),
                OID_INT4 => ("integer", i64::from(i32::MIN), i64::from(i32::MAX)),
                _ => ("bigint", i64::MIN, i64::MAX),
            };
            let value: i64 = text.trim().parse().map_err(|_| invalid(name))?;
            if !(min..=max).contains(&value) {
                return Err(protocol_error(
                    "22003",
                    format!("value \"{text}\" is out of range for type {name}"),
                ));
            }
            Ok(value.to_string())
        }
        OID_FLOAT4 | OID_FLOAT8 => {
            let trimmed = text.trim();
            match trimmed.to_ascii_lowercase().as_str() {
                "nan" => Ok(render_float(f64::NAN)),
                "infinity" | "+infinity" | "inf" | "+inf" => Ok(render_float(f64::INFINITY)),
                "-infinity" | "-inf" => Ok(render_float(f64::NEG_INFINITY)),
                _ => {
                    let value: f64 = trimmed.parse().map_err(|_| invalid("double precision"))?;
                    if value.is_finite() {
                        Ok(render_float(value))
                    } else {
                        Err(protocol_error(
                            "22003",
                            format!("\"{text}\" is out of range for type double precision"),
                        ))
                    }
                }
            }
        }
        OID_JSONB => Ok(format!("{}::jsonb", quote_literal(valid_json(text)?))),
        OID_JSON => Ok(format!("{}::json", quote_literal(valid_json(text)?))),
        OID_TEXT | OID_VARCHAR | OID_CHAR | OID_NAME => Ok(quote_literal(text)),
        0 if looks_numeric_or_boolean(text) => Ok(text.to_owned()),
        _ => Ok(quote_literal(text)),
    }
}

fn render_bind_value(
    value: Option<&[u8]>,
    format: u16,
    oid: i32,
    index: usize,
) -> anyhow::Result<String> {
    let Some(bytes) = value else {
        return Ok("NULL".to_string());
    };
    if format == 0 {
        let text = text_param(bytes)?;
        return render_text_value(text, oid);
    }
    if oid == 0 {
        return Err(protocol_error(
            "42P18",
            format!(
                "could not determine data type of parameter ${index}: a binary parameter needs a declared type"
            ),
        ));
    }
    render_binary_value(bytes, oid)
}

/// Text-format values must be valid UTF-8 without NUL (22021), as PostgreSQL.
fn text_param(bytes: &[u8]) -> anyhow::Result<&str> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| protocol_error("22021", "invalid byte sequence for encoding UTF8"))?;
    if text.contains('\0') {
        return Err(protocol_error(
            "22021",
            "invalid byte sequence for encoding UTF8: 0x00",
        ));
    }
    Ok(text)
}

/// Decodes one binary-format parameter into a SQL literal by its declared type
/// OID; an unspecified OID never reaches this function (42P18 upstream).
fn render_binary_value(bytes: &[u8], oid: i32) -> anyhow::Result<String> {
    match oid {
        OID_BOOL => Ok(match fixed::<1>(bytes, "boolean")?[0] {
            0 => "false".to_string(),
            _ => "true".to_string(),
        }),
        OID_INT2 => Ok(i16::from_be_bytes(fixed(bytes, "smallint")?).to_string()),
        OID_INT4 => Ok(i32::from_be_bytes(fixed(bytes, "integer")?).to_string()),
        OID_INT8 => Ok(i64::from_be_bytes(fixed(bytes, "bigint")?).to_string()),
        OID_FLOAT4 => {
            let value = f32::from_be_bytes(fixed(bytes, "real")?);
            if value.is_finite() {
                // Shortest f32 representation, not the widened f64 digits.
                let text = value.to_string();
                Ok(if text.contains('.') {
                    text
                } else {
                    format!("{text}.0")
                })
            } else {
                Ok(render_float(f64::from(value)))
            }
        }
        OID_FLOAT8 => Ok(render_float(f64::from_be_bytes(fixed(
            bytes,
            "double precision",
        )?))),
        OID_TEXT | OID_VARCHAR | OID_CHAR | OID_NAME => {
            Ok(quote_literal(utf8_param(bytes, "text")?))
        }
        OID_BYTEA => Ok(quote_literal(&format!("\\x{}", hex(bytes)))),
        OID_UUID => Ok(quote_literal(&format_uuid(&fixed::<16>(bytes, "uuid")?))),
        OID_TIMESTAMP | OID_TIMESTAMPTZ => {
            let micros = i64::from_be_bytes(fixed(bytes, "timestamp")?);
            if micros == i64::MIN || micros == i64::MAX {
                return Err(protocol_error(
                    "0A000",
                    "infinite timestamps are not supported",
                ));
            }
            let unix = micros
                .checked_add(PG_EPOCH_OFFSET_MICROS)
                .ok_or_else(timestamp_out_of_range)?;
            Ok(quote_literal(&format_timestamp_micros(unix)?))
        }
        OID_JSONB => {
            let Some((&version, body)) = bytes.split_first() else {
                return Err(invalid_binary("jsonb", "empty value"));
            };
            if version != 1 {
                return Err(invalid_binary("jsonb", "unsupported version"));
            }
            Ok(format!(
                "{}::jsonb",
                quote_literal(valid_json(utf8_param(body, "jsonb")?)?)
            ))
        }
        OID_JSON => Ok(format!(
            "{}::json",
            quote_literal(valid_json(utf8_param(bytes, "json")?)?)
        )),
        other => Err(protocol_error(
            "0A000",
            format!("binary parameters of type OID {other} are not supported"),
        )),
    }
}

/// Rejects text that is not syntactically valid JSON (22P02).
fn valid_json(text: &str) -> anyhow::Result<&str> {
    serde_json::from_str::<serde::de::IgnoredAny>(text)
        .map_err(|_| protocol_error("22P02", "invalid input syntax for type json"))?;
    Ok(text)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn format_uuid(bytes: &[u8; 16]) -> String {
    let h = hex(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

fn looks_numeric_or_boolean(text: &str) -> bool {
    if text.eq_ignore_ascii_case("true")
        || text.eq_ignore_ascii_case("false")
        || text.eq_ignore_ascii_case("null")
    {
        return true;
    }
    let mut iter = text.chars().peekable();
    if let Some(&c) = iter.peek()
        && (c == '-' || c == '+')
    {
        iter.next();
    }
    let mut digits = false;
    let mut dot = false;
    for c in iter {
        if c.is_ascii_digit() {
            digits = true;
        } else if c == '.' && !dot {
            dot = true;
        } else {
            return false;
        }
    }
    digits
}

fn read_cstring_from<'a>(payload: &'a [u8], cursor: &mut usize) -> anyhow::Result<&'a str> {
    let start = *cursor;
    while *cursor < payload.len() && payload[*cursor] != 0 {
        *cursor += 1;
    }
    if *cursor >= payload.len() {
        bail!("cstring missing null terminator");
    }
    let slice = &payload[start..*cursor];
    *cursor += 1;
    std::str::from_utf8(slice).context("cstring is not utf8")
}

fn read_u16_at(payload: &[u8], cursor: &mut usize) -> anyhow::Result<u16> {
    if *cursor + 2 > payload.len() {
        bail!("frame truncated before u16");
    }
    let value = u16::from_be_bytes([payload[*cursor], payload[*cursor + 1]]);
    *cursor += 2;
    Ok(value)
}

fn read_i32_at(payload: &[u8], cursor: &mut usize) -> anyhow::Result<i32> {
    if *cursor + 4 > payload.len() {
        bail!("frame truncated before i32");
    }
    let value = i32::from_be_bytes([
        payload[*cursor],
        payload[*cursor + 1],
        payload[*cursor + 2],
        payload[*cursor + 3],
    ]);
    *cursor += 4;
    Ok(value)
}

async fn execute_simple_query(
    stream: &mut dyn ConnectionStream,
    database: &mut Session,
    session: &mut ExtendedSession,
    sql: &str,
    copy_limits: CopyLimits,
) -> anyhow::Result<bool> {
    // A simple Query ends the extended pipeline's implicit transaction and
    // destroys the unnamed statement and portal.
    if session.txn == TxnState::Implicit {
        let ended = database.execute(Statement::Commit).await;
        session.end_transaction();
        if let Err(error) = ended {
            let fatal = matches!(error, OpenDbError::OutcomeUnknown(_));
            write_query_result(stream, Err(error), session.txn, TagKind::Select, Vec::new())
                .await?;
            return Ok(fatal);
        }
    }
    session.statements.remove("");
    session
        .portals
        .retain(|name, portal| !name.is_empty() && !portal.statement.is_empty());

    let deadlines = database.unit_deadlines_now();
    let (result, tag) = match parse_at(sql, statement_clock(database)) {
        Ok(statement @ Statement::CopyFromStdin { .. }) => {
            return run_copy_from_stdin(
                stream,
                database,
                session,
                sql,
                statement,
                copy_limits,
                deadlines,
            )
            .await;
        }
        Ok(statement) => {
            let tag = TagKind::of(&statement);
            (
                run_statement_with_deadlines(database, session, statement, Some(sql), deadlines)
                    .await,
                tag,
            )
        }
        Err(error) => {
            session.note_error();
            (Err(error), TagKind::Select)
        }
    };
    let fatal = matches!(result, Err(OpenDbError::OutcomeUnknown(_)));
    let notices = std::mem::take(&mut session.notices);
    // Fatal 08007 gets no ReadyForQuery (suppressed in write_query_result);
    // the caller closes the session.
    write_query_result(stream, result, session.txn, tag, notices).await?;
    Ok(fatal)
}

/// Outcome of the copy sub-protocol once the client stopped sending.
enum CopyIn {
    /// `CopyDone` received: the statement, pinned to the announced layout, and
    /// its joined payload.
    Payload {
        statement: Box<Statement>,
        data: String,
    },
    /// The failure is already reported to the client.
    Failed,
    /// The client closed the connection mid-copy.
    Disconnect,
}

/// Writes the ErrorResponse that ends a failed COPY and aborts the open
/// transaction on both the wire and the session, so COMMIT rolls the block
/// back. The ReadyForQuery that closes the exchange belongs to the caller: the
/// simple protocol sends it right away, the extended one waits for the client's
/// Sync.
async fn fail_copy(
    stream: &mut dyn ConnectionStream,
    database: &mut Session,
    session: &mut ExtendedSession,
    error: &OpenDbError,
) -> anyhow::Result<CopyIn> {
    database.fail_transaction();
    session.note_error();
    let notices = std::mem::take(&mut session.notices);
    let mut buffer = Vec::new();
    push_notices(&mut buffer, notices)?;
    push_open_db_error_response(&mut buffer, error)?;
    write_and_flush(stream, &buffer).await?;
    Ok(CopyIn::Failed)
}

/// Runs the copy sub-protocol of one `COPY ... FROM STDIN`: `CopyInResponse`,
/// the `CopyData` stream, then `CopyDone`. Nothing reaches the SQL layer before
/// `CopyDone`, so a `CopyFail` (or a client that hangs up) leaves the table
/// untouched. An aborted block refuses the COPY here, before anything is
/// announced, whichever protocol drove it. The cumulative payload is bounded by
/// `copy_limits.max_bytes`; beyond it the copy fails with `54000` and the rest
/// of the stream is ignored.
/// Like PostgreSQL, `Sync` and `Flush` received while the server waits for copy
/// data are ignored, so a client library that sends them blindly does not abort
/// the copy; that is also what lets a driver run a COPY through the extended
/// protocol, where Execute is normally followed by Sync.
async fn collect_copy_data(
    stream: &mut dyn ConnectionStream,
    database: &mut Session,
    session: &mut ExtendedSession,
    statement: Statement,
    copy_limits: CopyLimits,
    deadlines: crate::database::UnitDeadlines,
) -> anyhow::Result<CopyIn> {
    // PostgreSQL refuses the statement before announcing `CopyInResponse`, so
    // the client never sends data the server would throw away. The wire state is
    // authoritative: a statement that failed outside COPY aborts the block in
    // `session.txn` without marking the database transaction buffer, so
    // `begin_copy` alone would still accept the copy.
    if session.txn == TxnState::Failed {
        return fail_copy(stream, database, session, &transaction_aborted()).await;
    }
    let table = match &statement {
        Statement::CopyFromStdin { table, .. } => table.clone(),
        _ => String::new(),
    };
    // Resolve and pin the target layout first: an unknown table is reported
    // like any other failing statement, before a single byte of data is
    // accepted, and a layout change before CopyDone fails the copy.
    let sync_deadline = if database.uses_replay() {
        deadlines.submission
    } else {
        deadlines.outcome
    };
    let (statement, columns) = match database
        .begin_copy_until(statement, copy_limits, sync_deadline)
        .await
    {
        Ok(started) => started,
        Err(error) => return fail_copy(stream, database, session, &error).await,
    };
    write_copy_in_response(stream, columns).await?;

    let payload_limit = database.copy_payload_limit(copy_limits.max_bytes);
    let mut payload: Vec<u8> = Vec::new();
    loop {
        let Some((tag, frame)) = read_tagged_frame(stream).await? else {
            // The client disappeared mid-copy: drop the payload.
            return Ok(CopyIn::Disconnect);
        };
        match tag {
            b'd' => {
                if payload.len().saturating_add(frame.len()) > payload_limit {
                    drop(payload);
                    let hint = if payload_limit == copy_limits.max_bytes {
                        "Split the input into several COPY statements or raise OPENDB_COPY_MAX_BYTES."
                    } else {
                        "Split the input across transactions."
                    };
                    let error = OpenDbError::InvalidInput(format!(
                        "54000: COPY data exceeds the {payload_limit} byte limit\nHINT:  {hint}"
                    ));
                    return fail_copy(stream, database, session, &error).await;
                }
                payload.extend_from_slice(&frame);
            }
            b'c' if frame.is_empty() => break,
            // A CopyDone carries no body; accepting one would commit an
            // import the client did not properly terminate (PostgreSQL
            // `08P01`, protocol violation).
            b'c' => {
                let error = OpenDbError::InvalidInput(
                    "08P01: CopyDone message must have an empty body".to_owned(),
                );
                return fail_copy(stream, database, session, &error).await;
            }
            b'f' => {
                let message = cstring_payload(&frame).unwrap_or("COPY from stdin failed");
                database.fail_transaction();
                session.note_error();
                // PostgreSQL reports a client CopyFail as a canceled query.
                write_sqlstate_error(stream, "57014", message).await?;
                return Ok(CopyIn::Failed);
            }
            // Ignored while copy data is awaited, as PostgreSQL does for
            // clients that send them without noticing the COPY.
            b'H' | b'S' => {}
            b'X' => return Ok(CopyIn::Disconnect),
            other => {
                database.fail_transaction();
                session.note_error();
                write_sqlstate_error(
                    stream,
                    "08P01",
                    &format!(
                        "unexpected message tag '{}' during COPY from stdin",
                        char::from(other)
                    ),
                )
                .await?;
                return Ok(CopyIn::Failed);
            }
        }
    }

    // A multi-byte character may straddle two CopyData frames, so the payload
    // is joined as bytes and validated once.
    let data = match String::from_utf8(payload) {
        Ok(data) => data,
        Err(error) => {
            let error = invalid_utf8_error(&table, &error);
            return fail_copy(stream, database, session, &error).await;
        }
    };
    Ok(CopyIn::Payload {
        statement: Box::new(statement),
        data,
    })
}

/// Simple protocol: drives one `COPY ... FROM STDIN` and writes the
/// ReadyForQuery that closes it. Returns `true` when the client asked to
/// terminate the connection.
async fn run_copy_from_stdin(
    stream: &mut dyn ConnectionStream,
    database: &mut Session,
    session: &mut ExtendedSession,
    sql: &str,
    statement: Statement,
    copy_limits: CopyLimits,
    deadlines: crate::database::UnitDeadlines,
) -> anyhow::Result<bool> {
    match collect_copy_data(stream, database, session, statement, copy_limits, deadlines).await? {
        CopyIn::Payload { statement, data } => {
            let result = run_statement_with_deadlines(
                database,
                session,
                statement.with_copy_data(data),
                Some(sql),
                deadlines,
            )
            .await;
            let fatal = matches!(result, Err(OpenDbError::OutcomeUnknown(_)));
            let notices = std::mem::take(&mut session.notices);
            write_query_result(stream, result, session.txn, TagKind::Select, notices).await?;
            return Ok(fatal);
        }
        CopyIn::Failed => write_ready_for_query(stream, session.txn).await?,
        CopyIn::Disconnect => return Ok(true),
    }
    Ok(false)
}

/// Physical line breaks in `bytes`: one per LF, plus one per lone CR, so a
/// CR-only payload counts exactly like an LF one (CRLF counts once).
fn count_line_breaks(bytes: &[u8]) -> usize {
    let mut count = 0;
    for (index, &byte) in bytes.iter().enumerate() {
        if byte == b'\n' || (byte == b'\r' && bytes.get(index + 1) != Some(&b'\n')) {
            count += 1;
        }
    }
    count
}

/// PostgreSQL's `22021` for COPY data that is not valid UTF-8, with the line
/// of the first bad byte.
fn invalid_utf8_error(table: &str, error: &std::string::FromUtf8Error) -> OpenDbError {
    let bytes = error.as_bytes();
    let valid = error.utf8_error().valid_up_to();
    let bad = bytes.get(valid).copied().unwrap_or(0);
    let line = 1 + count_line_breaks(&bytes[..valid]);
    OpenDbError::InvalidInput(format!(
        "22021: invalid byte sequence for encoding \"UTF8\": 0x{bad:02x}\nCONTEXT:  COPY {table}, line {line}"
    ))
}
async fn read_tagged_frame(
    stream: &mut dyn ConnectionStream,
) -> anyhow::Result<Option<(u8, Vec<u8>)>> {
    let mut tag = [0_u8; 1];
    match stream.read_exact(&mut tag).await {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error.into()),
    }

    let len = read_len(stream).await?;
    let payload_len = checked_payload_len(len)?;
    let mut payload = vec![0_u8; payload_len];
    stream.read_exact(&mut payload).await?;
    Ok(Some((tag[0], payload)))
}

async fn read_len(stream: &mut dyn ConnectionStream) -> anyhow::Result<u32> {
    let mut len = [0_u8; 4];
    stream.read_exact(&mut len).await?;
    Ok(u32::from_be_bytes(len))
}

fn checked_payload_len(len: u32) -> anyhow::Result<usize> {
    let len = usize::try_from(len).context("frame length does not fit usize")?;
    if !(4..=MAX_FRAME_LEN).contains(&len) {
        return Err(anyhow::Error::new(FramingError {
            message: format!("invalid pgwire frame length {len}"),
        }));
    }
    Ok(len - 4)
}

fn read_i32(payload: &[u8]) -> anyhow::Result<i32> {
    if payload.len() < 4 {
        bail!("startup frame too short");
    }
    Ok(i32::from_be_bytes(
        payload[0..4].try_into().expect("slice length checked"),
    ))
}

fn cstring_payload(payload: &[u8]) -> anyhow::Result<&str> {
    let Some(sql) = payload.strip_suffix(&[0]) else {
        bail!("simple query payload is missing terminator");
    };
    if sql.contains(&0) {
        bail!("simple query payload contains an embedded NUL");
    }
    std::str::from_utf8(sql).context("simple query payload is not utf8")
}

/// Writes one response batch and flushes it, so the client sees the batch
/// before it sends the next frame: every server write goes through here, and a
/// flush before the next blocking read or the terminal close is what keeps a
/// client from waiting on buffered bytes (a plain socket flushes nothing, a TLS
/// one emits its pending records).
async fn write_and_flush(stream: &mut dyn ConnectionStream, buffer: &[u8]) -> anyhow::Result<()> {
    stream.write_all(buffer).await?;
    stream.flush().await?;
    Ok(())
}

/// Writes the session-ready batch that follows the AuthenticationOk flush: the
/// parameters the client needs before its first statement, then ReadyForQuery,
/// in one flush so no session-ready frame leaves ahead of the batch.
async fn write_startup_ready(stream: &mut dyn ConnectionStream) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    for (key, value) in [
        ("server_version", "16.0"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO"),
    ] {
        let mut payload = Vec::new();
        payload.extend_from_slice(key.as_bytes());
        payload.push(0);
        payload.extend_from_slice(value.as_bytes());
        payload.push(0);
        push_message(&mut buffer, b'S', &payload)?;
    }
    push_ready_for_query(&mut buffer, TxnState::Idle)?;
    write_and_flush(stream, &buffer).await
}

/// Test builds only: the loopback `Trust` arm ends authentication with this
/// reply, and no shipping path sends it — SCRAM signs its own final batch.
#[cfg(test)]
async fn write_authentication_ok(stream: &mut dyn ConnectionStream) -> anyhow::Result<()> {
    write_message(stream, b'R', &0_i32.to_be_bytes()).await
}

async fn write_ready_for_query(
    stream: &mut dyn ConnectionStream,
    txn: TxnState,
) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    push_ready_for_query(&mut buffer, txn)?;
    write_and_flush(stream, &buffer).await?;
    Ok(())
}

fn push_ready_for_query(buffer: &mut Vec<u8>, txn: TxnState) -> anyhow::Result<()> {
    push_message(buffer, b'Z', &[txn.status_byte()])
}

fn push_command_complete(buffer: &mut Vec<u8>, tag: &str) -> anyhow::Result<()> {
    let mut payload = Vec::from(tag.as_bytes());
    payload.push(0);
    push_message(buffer, b'C', &payload)
}

fn push_row_description(
    buffer: &mut Vec<u8>,
    columns: &[String],
    oids: &[i32],
    formats: &[u16],
) -> anyhow::Result<()> {
    let mut payload = Vec::new();
    payload.extend_from_slice(
        &u16::try_from(columns.len())
            .context("too many columns")?
            .to_be_bytes(),
    );
    for (index, column) in columns.iter().enumerate() {
        payload.extend_from_slice(column.as_bytes());
        payload.push(0);
        payload.extend_from_slice(&0_i32.to_be_bytes());
        payload.extend_from_slice(&0_i16.to_be_bytes());
        let oid = oids.get(index).copied().unwrap_or(OID_TEXT);
        payload.extend_from_slice(&oid.to_be_bytes());
        payload.extend_from_slice(&(-1_i16).to_be_bytes());
        payload.extend_from_slice(&(-1_i32).to_be_bytes());
        payload.extend_from_slice(&(format_for(formats, index) as i16).to_be_bytes());
    }
    push_message(buffer, b'T', &payload)
}

fn oid_for_column_type(column_type: &opendb_storage::commit_stream::ColumnType) -> i32 {
    use opendb_storage::commit_stream::ColumnType;
    match column_type {
        ColumnType::Int64 => 20,       // INT8
        ColumnType::Text => 25,        // TEXT
        ColumnType::Bool => 16,        // BOOL
        ColumnType::Float64 => 701,    // FLOAT8
        ColumnType::Timestamp => 1114, // TIMESTAMP
        ColumnType::Json => 3802,      // JSONB
    }
}

fn resolve_row_description_types(
    columns: &[String],
    column_types: &[opendb_storage::commit_stream::ColumnType],
    rows: &[Vec<Value>],
) -> Vec<opendb_storage::commit_stream::ColumnType> {
    use opendb_storage::commit_stream::ColumnType;
    if column_types.len() == columns.len() {
        return column_types.to_vec();
    }
    let mut resolved = vec![ColumnType::Text; columns.len()];
    if let Some(first_row) = rows.first() {
        for (index, value) in first_row.iter().enumerate().take(resolved.len()) {
            resolved[index] = match value {
                Value::Int64(_) => ColumnType::Int64,
                Value::Text(_) => ColumnType::Text,
                Value::Bool(_) => ColumnType::Bool,
                Value::Float64(_) => ColumnType::Float64,
                Value::Timestamp(_) => ColumnType::Timestamp,
                Value::Json(_) | Value::JsonKey { .. } => ColumnType::Json,
                Value::Null => ColumnType::Text,
            };
        }
    }
    resolved
}

fn push_data_row(
    buffer: &mut Vec<u8>,
    row: &[Value],
    formats: &[u16],
    types: &[i32],
) -> anyhow::Result<()> {
    let mut payload = Vec::new();
    payload.extend_from_slice(
        &u16::try_from(row.len())
            .context("too many row values")?
            .to_be_bytes(),
    );
    for (index, value) in row.iter().enumerate() {
        // Sprint 17.5: pgwire DataRow encodes SQL NULL as a field length of
        // -1 (i32 big-endian) with no payload bytes. Writing length 0 with
        // no payload is treated as an empty string by pg clients, which
        // surfaced as `gateConfig: ""` / `description: ""` on Drizzle.
        if matches!(value, Value::Null) {
            payload.extend_from_slice(&(-1_i32).to_be_bytes());
            continue;
        }
        let field = if format_for(formats, index) == 1 {
            value_to_binary(value, types.get(index).copied())?
        } else {
            value_to_text_as(value, types.get(index).copied())?.into_bytes()
        };
        payload.extend_from_slice(
            &i32::try_from(field.len())
                .context("field is too large")?
                .to_be_bytes(),
        );
        payload.extend_from_slice(&field);
    }
    push_message(buffer, b'D', &payload)
}

/// Binary (format code 1) encoding of a result value against the wire OID
/// announced in the RowDescription (`None` = the engine's own type): the value
/// is converted from its storage type to what the OID promises, so INT4 is four
/// bytes, FLOAT4 four bytes, UUID sixteen and BYTEA raw, whatever the engine
/// stores. A value that cannot become the announced type is refused rather
/// than mis-encoded.
fn value_to_binary(value: &Value, announced: Option<i32>) -> anyhow::Result<Vec<u8>> {
    let mismatch = || {
        protocol_error(
            "42804",
            "result value does not match the column type announced by Describe",
        )
    };
    let Some(oid) = announced else {
        return Ok(match value {
            Value::Int64(value) => value.to_be_bytes().to_vec(),
            Value::Text(value) => value.as_bytes().to_vec(),
            Value::Bool(value) => vec![u8::from(*value)],
            Value::Float64(value) => value.to_be_bytes().to_vec(),
            Value::Timestamp(value) => timestamp_to_pg(*value)?,
            Value::Json(value) => jsonb_bytes(value),
            Value::JsonKey { canonical, json } => jsonb_text(json.as_deref().unwrap_or(canonical)),
            Value::Null => Vec::new(),
        });
    };
    Ok(match (oid, value) {
        (_, Value::Null) => Vec::new(),
        (OID_INT8, Value::Int64(value)) => value.to_be_bytes().to_vec(),
        (OID_INT4, Value::Int64(value)) => i32::try_from(*value)
            .map_err(|_| protocol_error("22003", "integer out of range"))?
            .to_be_bytes()
            .to_vec(),
        (OID_INT2, Value::Int64(value)) => i16::try_from(*value)
            .map_err(|_| protocol_error("22003", "smallint out of range"))?
            .to_be_bytes()
            .to_vec(),
        (OID_FLOAT8, Value::Float64(value)) => value.to_be_bytes().to_vec(),
        (OID_FLOAT4, Value::Float64(value)) => (*value as f32).to_be_bytes().to_vec(),
        (OID_BOOL, Value::Bool(value)) => vec![u8::from(*value)],
        (OID_TEXT | OID_VARCHAR | OID_CHAR | OID_NAME, value) => value_to_text(value)?.into_bytes(),
        (OID_BYTEA, Value::Text(text)) => match text.strip_prefix("\\x") {
            Some(digits) => unhex(digits).ok_or_else(mismatch)?,
            None => text.as_bytes().to_vec(),
        },
        (OID_UUID, Value::Text(text)) => parse_uuid(text)
            .ok_or_else(|| {
                protocol_error(
                    "22P02",
                    format!("invalid input syntax for type uuid: \"{text}\""),
                )
            })?
            .to_vec(),
        (OID_TIMESTAMP | OID_TIMESTAMPTZ, Value::Timestamp(value)) => timestamp_to_pg(*value)?,
        (OID_TIMESTAMP | OID_TIMESTAMPTZ, Value::Text(text)) => {
            timestamp_to_pg(parse_timestamp_text(text).ok_or_else(|| {
                protocol_error(
                    "22007",
                    format!("invalid input syntax for type timestamp: \"{text}\""),
                )
            })?)?
        }
        (OID_JSONB, Value::Json(value)) => jsonb_bytes(value),
        (OID_JSON, Value::Json(value)) => json_text(value).into_bytes(),
        (OID_JSONB, Value::JsonKey { canonical, json }) => {
            jsonb_text(json.as_deref().unwrap_or(canonical))
        }
        (OID_JSON, Value::JsonKey { canonical, json }) => {
            json.as_deref().unwrap_or(canonical).as_bytes().to_vec()
        }
        _ => return Err(mismatch()),
    })
}

fn timestamp_to_pg(unix_micros: i64) -> anyhow::Result<Vec<u8>> {
    Ok(unix_micros
        .checked_sub(PG_EPOCH_OFFSET_MICROS)
        .ok_or_else(timestamp_out_of_range)?
        .to_be_bytes()
        .to_vec())
}

fn json_text(value: &serde_json::Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_string())
}

fn jsonb_bytes(value: &serde_json::Value) -> Vec<u8> {
    jsonb_text(&json_text(value))
}

/// JSONB wire format: a version byte followed by the JSON text. A `JsonKey`
/// value keeps its exact decimal spelling, so it is encoded from that text.
fn jsonb_text(text: &str) -> Vec<u8> {
    let mut out = vec![1_u8];
    out.extend_from_slice(text.as_bytes());
    out
}

fn unhex(digits: &str) -> Option<Vec<u8>> {
    if !digits.len().is_multiple_of(2) || !digits.is_ascii() {
        return None;
    }
    (0..digits.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&digits[index..index + 2], 16).ok())
        .collect()
}

fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let compact: String = text.chars().filter(|c| *c != '-').collect();
    if compact.len() != 32 {
        return None;
    }
    unhex(&compact)?.try_into().ok()
}

/// Microseconds since 1970-01-01 of a timestamp rendered as text (the form
/// `format_timestamp_micros` produces, or ISO 8601).
fn parse_timestamp_text(text: &str) -> Option<i64> {
    let text = text.trim();
    if let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(text) {
        return Some(parsed.timestamp_micros());
    }
    ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"]
        .iter()
        .find_map(|format| chrono::NaiveDateTime::parse_from_str(text, format).ok())
        .map(|naive| naive.and_utc().timestamp_micros())
}

fn value_to_text(value: &Value) -> anyhow::Result<String> {
    Ok(match value {
        Value::Int64(value) => value.to_string(),
        Value::Text(value) => value.clone(),
        Value::Bool(true) => "t".to_string(),
        Value::Bool(false) => "f".to_string(),
        Value::Float64(value) => format!("{value}"),
        Value::Timestamp(value) => format_timestamp_micros(*value)?,
        Value::Json(value) => json_text(value),
        Value::JsonKey { canonical, json } => json.clone().unwrap_or_else(|| canonical.clone()),
        Value::Null => String::new(),
    })
}

/// Text rendering against the announced OID: a FLOAT4 column prints the
/// shortest `f32` digits, not the widened `f64` ones.
fn value_to_text_as(value: &Value, announced: Option<i32>) -> anyhow::Result<String> {
    match (announced, value) {
        (Some(OID_FLOAT4), Value::Float64(value)) => Ok(format!("{}", *value as f32)),
        _ => value_to_text(value),
    }
}

fn timestamp_out_of_range() -> anyhow::Error {
    protocol_error("22008", "timestamp out of range")
}

/// Formats microseconds since 1970-01-01 (UTC, no timezone). Values outside
/// the representable calendar range are an error (22008), never "now".
fn format_timestamp_micros(micros: i64) -> anyhow::Result<String> {
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000) as u32;
    let datetime =
        chrono::DateTime::from_timestamp(secs, frac * 1_000).ok_or_else(timestamp_out_of_range)?;
    Ok(datetime.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
}

/// Writes one ErrorResponse carrying an explicit SQLSTATE and no HINT. Used for
/// protocol-level failures (copy cancel, protocol violation) that do not come
/// from the SQL layer.
async fn write_sqlstate_error(
    stream: &mut dyn ConnectionStream,
    sqlstate: &str,
    message: &str,
) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    push_error_response_with_sqlstate(&mut buffer, sqlstate, message, None, None)?;
    write_and_flush(stream, &buffer).await?;
    Ok(())
}

/// `CopyInResponse`: overall format 0 (COPY data is text, whichever copy format
/// decodes it) plus one text format code per target column.
async fn write_copy_in_response(
    stream: &mut dyn ConnectionStream,
    columns: usize,
) -> anyhow::Result<()> {
    let mut payload = Vec::with_capacity(3 + columns * 2);
    payload.push(0);
    payload.extend_from_slice(
        &u16::try_from(columns)
            .context("too many COPY columns")?
            .to_be_bytes(),
    );
    for _ in 0..columns {
        payload.extend_from_slice(&0_i16.to_be_bytes());
    }
    write_message(stream, b'G', &payload).await
}

fn push_open_db_error_response(buffer: &mut Vec<u8>, error: &OpenDbError) -> anyhow::Result<()> {
    // Design §3.6: 08007 is fatal — FATAL severity, then the session
    // closes without ReadyForQuery (handled by the query drivers).
    if matches!(error, OpenDbError::OutcomeUnknown(_)) {
        let decoded = decode_error(error);
        return push_error_response_with_severity(
            buffer,
            "FATAL",
            "08007",
            &decoded.message,
            decoded.detail.as_deref(),
            decoded.hint.as_deref(),
        );
    }
    // The structured duplicate-key error carries its DETAIL separately, so it
    // reaches the client as a protocol DETAIL field instead of message text.
    if let OpenDbError::DuplicateKey { detail, .. } = error {
        return push_error_response_with_sqlstate(
            buffer,
            crate::database::default_sqlstate(error),
            &error.to_string(),
            Some(detail),
            None,
        );
    }
    let decoded = decode_error(error);
    push_error_fields(
        buffer,
        &decoded.code,
        &decoded.message,
        decoded.detail.as_deref(),
        decoded.hint.as_deref(),
        decoded.context.as_deref(),
    )
}

/// An error decoded into its wire fields.
struct DecodedError {
    code: String,
    message: String,
    detail: Option<String>,
    hint: Option<String>,
    context: Option<String>,
}

/// Decode an error into its wire SQLSTATE, message, and optional HINT.
#[cfg(test)]
fn error_code_message_hint(error: &OpenDbError) -> (String, String, Option<String>) {
    let decoded = decode_error(error);
    (decoded.code, decoded.message, decoded.hint)
}

/// Decode an error into its wire fields.
///
/// The SQL layer may prefix a message with `<SQLSTATE>: ` (for codes the
/// coarse variant mapping below cannot express, such as 54001, 22P02, 23505,
/// 42883, and 57014); the prefix is consumed here and the remainder is sent as
/// the clean PostgreSQL message. `\nDETAIL:  `, `\nHINT:  ` and `\nCONTEXT:  `
/// suffixes likewise become the protocol DETAIL, HINT and WHERE fields instead
/// of part of the message. Errors without a prefix keep the variant mapping and
/// the rendered text.
fn decode_error(error: &OpenDbError) -> DecodedError {
    // Design §3.10: 57P03 carries the leader hint so clients can redirect.
    if let OpenDbError::NotLeader {
        leader_id,
        leader_addr,
    } = error
    {
        let hint = match (leader_addr, leader_id) {
            (Some(addr), _) => Some(format!("leader at {addr}")),
            (None, Some(id)) => Some(format!("leader node {id}")),
            (None, None) => None,
        };
        return DecodedError {
            code: "57P03".to_owned(),
            message: "the database system is starting up".to_owned(),
            detail: None,
            hint,
            context: None,
        };
    }
    let rendered = error.to_string();
    let (code, text) = crate::database::embedded_sqlstate(error)
        .unwrap_or((crate::database::default_sqlstate(error), rendered.as_str()));
    let (message, detail, hint, context) = split_fields(text);
    DecodedError {
        code: code.to_owned(),
        message,
        detail,
        hint,
        context,
    }
}

/// Splits `message\nDETAIL:  d\nHINT:  h\nCONTEXT:  c` (any subset, any order)
/// into its parts.
fn split_fields(message: &str) -> (String, Option<String>, Option<String>, Option<String>) {
    let mut head = message;
    let mut detail = None;
    let mut hint = None;
    let mut context = None;
    // Peel suffixes from the right so each marker owns the text after it.
    loop {
        let found = [("\nDETAIL:  ", 0), ("\nHINT:  ", 1), ("\nCONTEXT:  ", 2)]
            .iter()
            .filter_map(|(marker, slot)| head.rfind(marker).map(|at| (at, *marker, *slot)))
            .max_by_key(|(at, _, _)| *at);
        let Some((at, marker, slot)) = found else {
            break;
        };
        let value = head[at + marker.len()..].to_owned();
        match slot {
            0 => detail = Some(value),
            1 => hint = Some(value),
            _ => context = Some(value),
        }
        head = &head[..at];
    }
    (head.to_owned(), detail, hint, context)
}

fn push_error_response_with_sqlstate(
    buffer: &mut Vec<u8>,
    sqlstate: &str,
    message: &str,
    detail: Option<&str>,
    hint: Option<&str>,
) -> anyhow::Result<()> {
    push_error_response_full(buffer, "ERROR", sqlstate, message, detail, hint, None)
}

fn push_error_response_with_severity(
    buffer: &mut Vec<u8>,
    severity: &str,
    sqlstate: &str,
    message: &str,
    detail: Option<&str>,
    hint: Option<&str>,
) -> anyhow::Result<()> {
    push_error_response_full(buffer, severity, sqlstate, message, detail, hint, None)
}

/// ErrorResponse with the optional DETAIL (`D`), HINT (`H`) and WHERE (`W`,
/// PostgreSQL's CONTEXT) fields, in protocol order.
fn push_error_fields(
    buffer: &mut Vec<u8>,
    sqlstate: &str,
    message: &str,
    detail: Option<&str>,
    hint: Option<&str>,
    context: Option<&str>,
) -> anyhow::Result<()> {
    push_error_response_full(buffer, "ERROR", sqlstate, message, detail, hint, context)
}

fn push_error_response_full(
    buffer: &mut Vec<u8>,
    severity: &str,
    sqlstate: &str,
    message: &str,
    detail: Option<&str>,
    hint: Option<&str>,
    context: Option<&str>,
) -> anyhow::Result<()> {
    let mut payload = Vec::new();
    let mut push_field = |tag: u8, value: &str| {
        payload.push(tag);
        payload.extend_from_slice(value.as_bytes());
        payload.push(0);
    };
    push_field(b'S', severity);
    push_field(b'C', sqlstate);
    push_field(b'M', message);
    if let Some(detail) = detail {
        push_field(b'D', detail);
    }
    if let Some(hint) = hint {
        push_field(b'H', hint);
    }
    if let Some(context) = context {
        push_field(b'W', context);
    }
    payload.push(0);
    push_message(buffer, b'E', &payload)
}
async fn write_message(
    stream: &mut dyn ConnectionStream,
    tag: u8,
    payload: &[u8],
) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    push_message(&mut buffer, tag, payload)?;
    write_and_flush(stream, &buffer).await?;
    Ok(())
}

fn push_message(buffer: &mut Vec<u8>, tag: u8, payload: &[u8]) -> anyhow::Result<()> {
    let len = payload
        .len()
        .checked_add(4)
        .and_then(|len| u32::try_from(len).ok())
        .context("pgwire message too large")?;
    buffer.push(tag);
    buffer.extend_from_slice(&len.to_be_bytes());
    buffer.extend_from_slice(payload);
    Ok(())
}

async fn write_query_result(
    stream: &mut dyn ConnectionStream,
    result: Result<QueryResult, OpenDbError>,
    txn: TxnState,
    tag: TagKind,
    notices: Vec<(&'static str, String)>,
) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    push_notices(&mut buffer, notices)?;
    // Fatal 08007 (design §3.6): no ReadyForQuery; the caller closes.
    let fatal = matches!(result, Err(OpenDbError::OutcomeUnknown(_)));
    match result {
        Ok(QueryResult::Command { tag }) => push_command_complete(&mut buffer, &tag)?,
        Ok(QueryResult::Rows {
            columns,
            column_types,
            rows,
            command_tag,
        }) => {
            let row_count = rows.len();
            let resolved_types = resolve_row_description_types(&columns, &column_types, &rows);
            let oids = derive_oids(&resolved_types);
            push_row_description(&mut buffer, &columns, &oids, &[])?;
            for row in rows {
                push_data_row(&mut buffer, &row, &[], &oids)?;
            }
            let command_tag = command_tag.unwrap_or_else(|| tag.tag(row_count));
            push_command_complete(&mut buffer, &command_tag)?;
        }
        Err(error) => push_open_db_error_response(&mut buffer, &error)?,
    }
    if !fatal {
        push_ready_for_query(&mut buffer, txn)?;
    }
    write_and_flush(stream, &buffer).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::SharedDatabase;
    use opendb_consensus::root_range::RootRange;

    /// One verifier file with a single `alice` record at 4,096 iterations.
    /// The loopback listeners in these tests trust without reading it; the
    /// file only has to pass the loader the listener was handed.
    fn test_verifiers() -> Arc<verifiers::Verifiers> {
        use base64::Engine;
        use base64::engine::general_purpose::STANDARD;

        let document = serde_json::json!({
            "iterations": 4096,
            "dummy_key": STANDARD.encode([9_u8; 32]),
            "users": [{
                "user": "alice",
                "verifier": format!(
                    "SCRAM-SHA-256$4096:{}${}:{}",
                    STANDARD.encode([7_u8; 16]),
                    STANDARD.encode([1_u8; 32]),
                    STANDARD.encode([2_u8; 32]),
                ),
            }],
        });
        Arc::new(verifiers::parse(document.to_string().as_bytes()).expect("a valid verifier file"))
    }

    /// Opens one client connection and completes the startup handshake, the
    /// way the node does before it runs the session loop.
    async fn connect(addr: SocketAddr) -> (TcpStream, ExtendedSession) {
        let mut stream = TcpStream::connect(addr).await.expect("connect pgwire");
        stream.set_nodelay(true).expect("disable Nagle");
        let startup = startup::startup_message(&[("user", "opendb"), ("database", "opendb")]);
        stream
            .write_all(&startup)
            .await
            .expect("write startup packet");
        read_startup_ready(&mut stream).await.expect("read startup");
        (stream, ExtendedSession::default())
    }

    /// Consumes AuthenticationOk, the ParameterStatus pairs and ReadyForQuery.
    async fn read_startup_ready(stream: &mut TcpStream) -> anyhow::Result<()> {
        loop {
            let Some((tag, _payload)) = read_tagged_frame(stream).await? else {
                bail!("connection closed during startup");
            };
            if tag == b'Z' {
                return Ok(());
            }
        }
    }

    /// Sends one simple query and consumes its response up to ReadyForQuery.
    /// Returns the number of DataRow messages, plus the SQLSTATE when the
    /// server rejected the statement.
    async fn query(stream: &mut TcpStream, sql: &str) -> anyhow::Result<(usize, Option<String>)> {
        send_simple_query(stream, sql).await?;
        let (rows, error, _tags) = read_query_results(stream).await?;
        Ok((rows, error))
    }

    /// Writes one simple-query frame without consuming the response.
    async fn send_simple_query(stream: &mut dyn ConnectionStream, sql: &str) -> anyhow::Result<()> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&(payload.len() as i32 + 4).to_be_bytes());
        frame.extend_from_slice(&payload);
        stream.write_all(&frame).await?;
        Ok(())
    }

    /// Consumes one response up to ReadyForQuery: DataRow count, SQLSTATE when
    /// the statement failed, and every CommandComplete tag on the way.
    async fn read_query_results(
        stream: &mut TcpStream,
    ) -> anyhow::Result<(usize, Option<String>, Vec<String>)> {
        let mut rows = 0usize;
        let mut error = None;
        let mut tags = Vec::new();
        loop {
            let Some((tag, payload)) = read_tagged_frame(stream).await? else {
                bail!("connection closed while reading the response");
            };
            match tag {
                b'E' => error = Some(error_message_code(&payload)),
                b'D' => rows += 1,
                b'C' => tags.push(cstring_payload(&payload).unwrap_or_default().to_owned()),
                b'Z' => return Ok((rows, error, tags)),
                _ => {}
            }
        }
    }

    /// Like `query`, with the last CommandComplete tag of the response.
    async fn query_with_tag(
        stream: &mut TcpStream,
        sql: &str,
    ) -> anyhow::Result<(usize, Option<String>, Option<String>)> {
        send_simple_query(stream, sql).await?;
        let (rows, error, tags) = read_query_results(stream).await?;
        Ok((rows, error, tags.into_iter().next_back()))
    }

    /// Runs one simple query and returns every DataRow as text fields (SQL
    /// NULL becomes the empty string).
    async fn text_rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<String>> {
        send_simple_query(stream, sql).await.expect("send query");
        let mut rows = Vec::new();
        loop {
            let (tag, payload) = read_tagged_frame(stream)
                .await
                .expect("read frame")
                .expect("connection open");
            match tag {
                b'D' => rows.push(
                    data_row_text_fields(&payload)
                        .expect("decode row")
                        .into_iter()
                        .map(|field| field.unwrap_or_default())
                        .collect(),
                ),
                b'Z' => return rows,
                _ => {}
            }
        }
    }

    /// Decodes the first DataRow of a response into its text fields: `None` is
    /// SQL NULL (field length -1).
    fn data_row_text_fields(payload: &[u8]) -> anyhow::Result<Vec<Option<String>>> {
        let mut cursor = 0usize;
        let column_count = read_u16_at(payload, &mut cursor)?;
        let mut fields = Vec::with_capacity(column_count as usize);
        for _ in 0..column_count {
            let length = read_i32_at(payload, &mut cursor)?;
            if length < 0 {
                fields.push(None);
                continue;
            }
            let length = usize::try_from(length).context("negative DataRow field length")?;
            if cursor + length > payload.len() {
                bail!("DataRow truncated at field {}", fields.len());
            }
            let text = std::str::from_utf8(&payload[cursor..cursor + length])
                .context("DataRow field is not utf8")?;
            fields.push(Some(text.to_owned()));
            cursor += length;
        }
        Ok(fields)
    }

    /// Sends a `COPY ... FROM STDIN` statement and reads up to CopyInResponse.
    /// Returns the announced overall format and column count. It runs on the
    /// common stream, so the plaintext and TLS tests drive the same helper.
    pub(crate) async fn start_copy(
        stream: &mut dyn ConnectionStream,
        sql: &str,
    ) -> anyhow::Result<(u8, u16)> {
        send_simple_query(stream, sql).await?;
        loop {
            let Some((tag, payload)) = read_tagged_frame(stream).await? else {
                bail!("connection closed while starting COPY");
            };
            match tag {
                b'G' => {
                    if payload.len() < 3 {
                        bail!("CopyInResponse truncated");
                    }
                    return Ok((payload[0], u16::from_be_bytes([payload[1], payload[2]])));
                }
                b'E' => bail!("COPY start failed with {}", error_message_code(&payload)),
                _ => {}
            }
        }
    }

    /// Sends one simple query and returns its CommandComplete tag.
    async fn query_command_tag(
        stream: &mut TcpStream,
        sql: &str,
    ) -> anyhow::Result<Option<String>> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&(payload.len() as i32 + 4).to_be_bytes());
        frame.extend_from_slice(&payload);
        stream.write_all(&frame).await?;

        let mut tag = None;
        loop {
            let Some((kind, payload)) = read_tagged_frame(stream).await? else {
                bail!("connection closed while reading {sql}");
            };
            match kind {
                b'C' => {
                    let mut cursor = 0usize;
                    tag = read_cstring_from(&payload, &mut cursor)
                        .ok()
                        .map(ToOwned::to_owned);
                }
                b'Z' => return Ok(tag),
                _ => {}
            }
        }
    }
    /// Writes one copy sub-protocol frame: `d` CopyData, `c` CopyDone, `f`
    /// CopyFail.
    pub(crate) async fn write_copy_frame(
        stream: &mut dyn ConnectionStream,
        tag: u8,
        payload: &[u8],
    ) -> anyhow::Result<()> {
        let mut frame = vec![tag];
        frame.extend_from_slice(&(payload.len() as i32 + 4).to_be_bytes());
        frame.extend_from_slice(payload);
        stream.write_all(&frame).await?;
        Ok(())
    }

    pub(crate) async fn send_copy_data(
        stream: &mut dyn ConnectionStream,
        data: &str,
    ) -> anyhow::Result<()> {
        write_copy_frame(stream, b'd', data.as_bytes()).await
    }

    pub(crate) async fn send_copy_done(stream: &mut dyn ConnectionStream) -> anyhow::Result<()> {
        write_copy_frame(stream, b'c', &[]).await
    }

    async fn send_copy_fail(stream: &mut TcpStream, message: &str) -> anyhow::Result<()> {
        let mut payload = message.as_bytes().to_vec();
        payload.push(0);
        write_copy_frame(stream, b'f', &payload).await
    }

    /// Extracts the SQLSTATE from an ErrorResponse. The payload is a sequence
    /// of `code\0value\0` pairs terminated by an empty field.
    fn error_message_code(payload: &[u8]) -> String {
        let mut cursor = 0usize;
        while let Some(&field) = payload.get(cursor) {
            if field == 0 {
                break;
            }
            cursor += 1;
            let Ok(value) = read_cstring_from(payload, &mut cursor) else {
                break;
            };
            if field == b'C' {
                return value.to_owned();
            }
        }
        String::from("unknown")
    }

    #[test]
    fn rejects_malformed_frame_lengths() {
        assert!(checked_payload_len(3).is_err());
        assert!(checked_payload_len((MAX_FRAME_LEN + 1) as u32).is_err());
        assert_eq!(checked_payload_len(4).expect("empty payload"), 0);
    }

    #[test]
    fn parses_null_terminated_query_payload() {
        assert_eq!(
            cstring_payload(b"SELECT * FROM accounts\0").expect("query"),
            "SELECT * FROM accounts"
        );
        assert!(cstring_payload(b"SELECT * FROM accounts").is_err());
    }

    #[test]
    fn push_message_encodes_pgwire_frame() {
        let mut buffer = Vec::new();

        push_message(&mut buffer, b'Z', b"I").expect("encode ready frame");

        assert_eq!(buffer, vec![b'Z', 0, 0, 0, 5, b'I']);
    }

    #[test]
    fn not_leader_errors_use_retryable_sqlstate() {
        let error = OpenDbError::NotLeader {
            leader_id: Some(1),
            leader_addr: Some("opendb-1.opendb-peer:7000".to_string()),
        };

        assert_eq!(crate::database::default_sqlstate(&error), "57P03");
    }

    #[test]
    fn sql_errors_use_syntax_error_sqlstate() {
        assert_eq!(
            crate::database::default_sqlstate(&OpenDbError::Sql("bad query".to_string())),
            "42601"
        );
    }

    #[test]
    fn dry_run_forward_transport_failure_encodes_embedded_57p03_error_response() {
        // Rev1 point 8: the true wire ErrorResponse for the dispatch
        // dry-run failure carries SQLSTATE 57P03 decoded from the
        // embedded prefix, with the transport-failure message. The
        // generic default_sqlstate fallback stays 42601 for ordinary
        // Sql errors and is never consulted for this error.
        let error =
            OpenDbError::Sql("57P03: forward transport failed: connection reset".to_owned());
        assert_eq!(crate::database::default_sqlstate(&error), "42601");
        let mut frame = Vec::new();
        push_open_db_error_response(&mut frame, &error).unwrap();
        assert_eq!(frame[0], b'E');
        assert_eq!(error_message_code(&frame[5..]), "57P03");
        assert!(
            String::from_utf8_lossy(&frame[5..]).contains("forward transport failed"),
            "ErrorResponse must name the transport failure: {:?}",
            String::from_utf8_lossy(&frame[5..])
        );
    }

    #[test]
    fn composite_primary_key_violation_encodes_pgwire_sqlstate_message_and_detail() {
        let mut engine = opendb_sql::executor::SqlEngine::default();
        for sql in [
            "CREATE TABLE pairs (a INT, b TEXT, PRIMARY KEY (a, b))",
            "INSERT INTO pairs VALUES (1, 'two')",
        ] {
            engine
                .execute(opendb_sql::parser::parse(sql).unwrap())
                .unwrap();
        }
        let insert = opendb_sql::parser::parse("INSERT INTO pairs VALUES (1, 'two')").unwrap();
        let error = engine.execute(insert).unwrap_err();
        let mut frame = Vec::new();
        push_open_db_error_response(&mut frame, &error).unwrap();
        assert_eq!(frame[0], b'E');
        assert_eq!(
            &frame[5..],
            b"SERROR\0C23505\0Mduplicate key value violates unique constraint \"pairs_pkey\"\0DKey (a, b)=(1, two) already exists.\0\0"
        );
    }

    #[test]
    fn named_primary_key_reports_its_persisted_name_in_duplicate_diagnostics() {
        let mut engine = opendb_sql::executor::SqlEngine::default();
        for sql in [
            "CREATE TABLE pairs (a INT, b TEXT, CONSTRAINT custom_pk PRIMARY KEY (a, b))",
            "INSERT INTO pairs VALUES (1, 'two')",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        let persisted = serde_json::to_vec(engine.commits()).unwrap();
        let mut reopened = opendb_sql::executor::SqlEngine::from_commits(
            serde_json::from_slice(&persisted).unwrap(),
        )
        .unwrap();
        let error = reopened
            .execute(parse("INSERT INTO pairs VALUES (1, 'two')").unwrap())
            .unwrap_err();
        let mut response = Vec::new();
        push_open_db_error_response(&mut response, &error).unwrap();
        assert_eq!(error_message_code(&response[5..]), "23505");
        assert!(String::from_utf8_lossy(&response[5..]).contains("\"custom_pk\""));
    }

    #[tokio::test]
    async fn conflict_target_and_key_errors_have_postgres_sqlstates() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = RootRange::new(temp_dir.path());
        let shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&root))
                .await
                .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_on_with_copy_limits(
            listener,
            shared,
            CopyLimits::default(),
            startup::TlsOffering::plaintext(),
            test_verifiers(),
        ));
        let (mut client, _) = connect(addr).await;
        assert_eq!(
            query(
                &mut client,
                "CREATE TABLE pairs (a FLOAT8, b INT, PRIMARY KEY (a,b))"
            )
            .await
            .unwrap(),
            (0, None)
        );
        let before = root.replay_with_wal_len().await.unwrap().1;
        for (sql, code) in [
            (
                "ALTER TABLE pairs ADD CONSTRAINT pairs_pkey UNIQUE (b)",
                "42P07",
            ),
            (
                "INSERT INTO pairs VALUES (1, 2) ON CONFLICT (a) DO NOTHING",
                "42P10",
            ),
            (
                "INSERT INTO pairs VALUES (1, 2) ON CONFLICT (a,b) WHERE b > 0 DO NOTHING",
                "0A000",
            ),
            (
                "INSERT INTO pairs VALUES (1, 2) ON CONFLICT (a,b) DO UPDATE SET b = 3",
                "0A000",
            ),
            (
                "INSERT INTO pairs VALUES (1, 2) ON CONFLICT (a,b) DO NOTHING garbage",
                "0A000",
            ),
            (
                "INSERT INTO pairs VALUES (1, NULL) ON CONFLICT DO NOTHING",
                "23502",
            ),
            ("INSERT INTO pairs (a) VALUES (1)", "23502"),
            ("INSERT INTO pairs VALUES (1e309, 1)", "22003"),
        ] {
            assert_eq!(
                query(&mut client, sql).await.unwrap(),
                (0, Some(code.to_owned())),
                "{sql}"
            );
        }
        assert_eq!(root.replay_with_wal_len().await.unwrap().1, before);
        assert_eq!(
            query(&mut client, "INSERT INTO pairs VALUES (1, 2)")
                .await
                .unwrap(),
            (0, None)
        );
        assert_eq!(
            query(&mut client, "SELECT * FROM pairs").await.unwrap(),
            (1, None)
        );
        server.abort();
    }

    #[tokio::test]
    async fn insert_conflict_returning_emits_rows_and_insert_completion_counts() {
        let temp_dir = tempfile::tempdir().unwrap();
        let shared = Arc::new(
            SharedDatabase::open_with_root_range(RootRange::new(temp_dir.path()))
                .await
                .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_on_with_copy_limits(
            listener,
            shared,
            CopyLimits::default(),
            startup::TlsOffering::plaintext(),
            test_verifiers(),
        ));
        let (mut client, _) = connect(addr).await;
        assert_eq!(
            query(
                &mut client,
                "CREATE TABLE pairs (a INT, b INT, CONSTRAINT custom_pk PRIMARY KEY (a,b))"
            )
            .await
            .unwrap(),
            (0, None)
        );
        for (sql, count, returning_rows) in [
            (
                "INSERT INTO pairs VALUES (1, 2) ON\nCONFLICT (b,a) DO NOTHING\nRETURNING *",
                1,
                1,
            ),
            (
                "INSERT INTO pairs VALUES (1, 2) ON CONFLICT ON CONSTRAINT custom_pk DO NOTHING RETURNING *",
                0,
                0,
            ),
            (
                "INSERT INTO pairs VALUES (1, 2), (2, 3), (2, 3), (3, 4) ON CONFLICT DO NOTHING RETURNING b",
                2,
                2,
            ),
            (
                "INSERT INTO pairs VALUES (1, 2) ON CONFLICT DO NOTHING",
                0,
                0,
            ),
            ("INSERT INTO pairs VALUES (4, 5), (5, 6)", 2, 0),
        ] {
            assert_eq!(
                query_with_tag(&mut client, sql).await.unwrap(),
                (returning_rows, None, Some(format!("INSERT 0 {count}"))),
                "{sql}"
            );
        }
        server.abort();
    }

    #[test]
    fn deadlock_and_aborted_transaction_errors_use_their_wire_codes() {
        for (code, message) in [
            ("40P01", "deadlock detected"),
            ("25P02", "current transaction is aborted"),
        ] {
            let mut response = Vec::new();
            let error = OpenDbError::Sql(format!("{code}: {message}"));
            push_open_db_error_response(&mut response, &error).unwrap();
            assert_eq!(error_message_code(&response[5..]), code);
            assert_eq!(
                &response[5..],
                format!("SERROR\0C{code}\0M{message}\0\0").as_bytes()
            );
        }
    }

    #[test]
    fn prefixed_sqlstate_messages_decode_to_wire_code_and_message() {
        let (code, message, hint) = error_code_message_hint(&OpenDbError::Sql(
            "54001: statement too complex: stack depth limit exceeded".to_string(),
        ));
        assert_eq!(code, "54001");
        assert_eq!(message, "statement too complex: stack depth limit exceeded");
        assert_eq!(hint, None);

        let (code, message, hint) = error_code_message_hint(&OpenDbError::Sql(
            "22P02: invalid input syntax for type json".to_string(),
        ));
        assert_eq!(code, "22P02");
        assert_eq!(message, "invalid input syntax for type json");
        assert_eq!(hint, None);

        let (code, message, hint) = error_code_message_hint(&OpenDbError::InvalidInput(
            "23505: row already exists: nums/1".to_string(),
        ));
        assert_eq!(code, "23505");
        assert_eq!(message, "row already exists: nums/1");
        assert_eq!(hint, None);

        let (code, message, _) = error_code_message_hint(&OpenDbError::Sql(
            "54000: statement too complex: materialized source exceeds maximum of 3 rows"
                .to_string(),
        ));
        assert_eq!(code, "54000");
        assert_eq!(
            message,
            "statement too complex: materialized source exceeds maximum of 3 rows"
        );

        let (code, _, _) = error_code_message_hint(&OpenDbError::InvalidInput(
            "42804: value for column name on table nums does not match Text".to_string(),
        ));
        assert_eq!(code, "42804");
    }

    #[test]
    fn hint_suffix_decodes_to_hint_field() {
        let (code, message, hint) = error_code_message_hint(&OpenDbError::InvalidInput(
            "argument list must have even number of elements\nHINT:  The arguments of jsonb_build_object() must consist of alternating keys and values.".to_string(),
        ));
        assert_eq!(code, "22023");
        assert_eq!(
            message,
            "invalid input: argument list must have even number of elements"
        );
        assert_eq!(
            hint.as_deref(),
            Some(
                "The arguments of jsonb_build_object() must consist of alternating keys and values."
            )
        );

        let (code, message, hint) = error_code_message_hint(&OpenDbError::Sql(
            "42883: operator does not exist: integer || integer\nHINT:  No operator matches the given name and argument types. You might need to add explicit type casts.".to_string(),
        ));
        assert_eq!(code, "42883");
        assert_eq!(message, "operator does not exist: integer || integer");
        assert!(hint.is_some());
    }

    /// Sends one simple query and returns its error SQLSTATE (if any),
    /// command tag (if any) and the actual ReadyForQuery status byte.
    async fn query_rfq_status(
        stream: &mut TcpStream,
        sql: &str,
    ) -> anyhow::Result<(Option<String>, Option<String>, u8)> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&(payload.len() as i32 + 4).to_be_bytes());
        frame.extend_from_slice(&payload);
        stream.write_all(&frame).await?;

        let mut error = None;
        let mut command = None;
        loop {
            let Some((tag, payload)) = read_tagged_frame(stream).await? else {
                bail!("connection closed while reading {sql}");
            };
            match tag {
                b'E' => error = Some(error_message_code(&payload)),
                b'C' => command = Some(cstring_payload(&payload)?.to_owned()),
                b'Z' => {
                    return Ok((error, command, payload.first().copied().unwrap_or(b'?')));
                }
                _ => {}
            }
        }
    }

    #[test]
    fn outcome_unknown_error_uses_fatal_severity_and_08007() {
        // Design §3.6: 08007 is fatal (FATAL severity, session closes).
        let mut buffer = Vec::new();
        push_open_db_error_response(
            &mut buffer,
            &OpenDbError::OutcomeUnknown("write may have committed".to_owned()),
        )
        .expect("encode fatal error");
        let text = String::from_utf8_lossy(&buffer);
        assert!(text.contains("FATAL"), "severity in {text:?}");
        assert!(text.contains("08007"), "sqlstate in {text:?}");
        assert!(!text.contains("ERROR"), "no non-fatal severity in {text:?}");
    }

    #[tokio::test]
    async fn ready_for_query_tracks_actual_state_and_repeated_commit_warns() {
        // Design §3.6/§4 Session states: ReadyForQuery carries the actual
        // state (I/T), and a repeated COMMIT warns 25P01 proposing nothing.
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        root_range
            .ensure_bootstrapped()
            .await
            .expect("bootstrap root range");
        let shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&root_range))
                .await
                .expect("open shared database"),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("listener addr");
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });
        let (mut stream, _state) = connect(addr).await;

        assert_eq!(
            query_rfq_status(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY)")
                .await
                .expect("create"),
            (None, Some("CREATE TABLE".to_owned()), b'I')
        );
        assert_eq!(
            query_rfq_status(&mut stream, "BEGIN").await.expect("begin"),
            (None, Some("BEGIN".to_owned()), b'T')
        );
        assert_eq!(
            query_rfq_status(&mut stream, "INSERT INTO t VALUES (1)")
                .await
                .expect("insert in txn"),
            (None, Some("INSERT 0 1".to_owned()), b'T')
        );
        assert_eq!(
            query_rfq_status(&mut stream, "COMMIT")
                .await
                .expect("commit"),
            (None, Some("COMMIT".to_owned()), b'I')
        );
        let (error, _tag, status) = query_rfq_status(&mut stream, "COMMIT")
            .await
            .expect("repeated commit");
        assert_eq!(
            error.as_deref(),
            Some("25P01"),
            "repeated COMMIT warns 25P01"
        );
        assert_eq!(status, b'I', "repeated COMMIT stays idle");
    }

    /// ChatGPT linear review P1 (incomplete idle-COMMIT correction): the
    /// pipeline must not open its implicit transaction before transaction
    /// control answers, so Parse/Bind/Execute of COMMIT on an idle session
    /// reports 25P01 and proposes nothing, like the simple protocol
    /// (design §3.6).
    #[tokio::test]
    async fn extended_protocol_commit_on_an_idle_session_answers_25p01() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("commit", "COMMIT", &[]),
                bind_msg("", "commit", &[], &[], &[]),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12EZ", "no command tag before the error");
        assert_eq!(error_code(&frames), "25P01", "{frames:?}");
        assert_eq!(
            frames.last().expect("ready for query").1.first().copied(),
            Some(b'I'),
            "an idle COMMIT leaves the session idle"
        );
        assert_eq!(
            query(&mut stream, "SELECT 1").await.expect("select"),
            (1, None),
            "the session stays usable"
        );
    }

    /// ChatGPT linear review P1 (forwarding on the wire): the wire layer keeps
    /// the client's SQL text, so a follower INSERT forwards to its leader
    /// instead of answering NotLeader (design §3.4/§3.10).
    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn wire_insert_on_a_follower_forwards_to_the_leader() {
        use crate::database::Database;
        use opendb_consensus::forward::{ForwardHandler, ForwardServer};
        use opendb_consensus::root_range::RootRangeAuthority;
        use std::collections::{BTreeMap, HashSet};
        use std::time::Duration;

        let leader_dir = tempfile::tempdir().expect("leader dir");
        let follower_dir = tempfile::tempdir().expect("follower dir");
        let leader_root = RootRange::new(leader_dir.path());
        let leader_shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&leader_root))
                .await
                .expect("open leader"),
        );
        {
            let mut leader_db = Database::attach((*leader_shared).clone())
                .await
                .expect("attach leader");
            leader_db
                .execute(parse("CREATE TABLE forward_wire (id INT PRIMARY KEY)").expect("parse"))
                .await
                .expect("create table on leader");
        }
        let follower_root = RootRange::new_with_authority(
            follower_dir.path(),
            RootRangeAuthority::follower(0, Some("127.0.0.1:7000".to_owned())),
        );
        let handler_shared = Arc::clone(&leader_shared);
        let handler: ForwardHandler = Arc::new(move |envelope| {
            let shared = Arc::clone(&handler_shared);
            Box::pin(async move { shared.execute_forward_unit(envelope).await })
        });
        let forward_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind forward ingress");
        let forward_addr = forward_listener.local_addr().expect("forward addr");
        let forward_server = Arc::new(ForwardServer::new(
            0,
            HashSet::from([0_u64, 1_u64]),
            handler,
            Duration::from_secs(10),
        ));
        tokio::spawn(async move {
            let _ = forward_server.serve_on(forward_listener).await;
        });

        let follower_shared = SharedDatabase::open_with_root_range(Arc::clone(&follower_root))
            .await
            .expect("open follower");
        follower_shared
            .configure_test_forwarding(1, BTreeMap::from([(0_u64, forward_addr.to_string())]));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pgwire");
        let addr = listener.local_addr().expect("pgwire addr");
        let shared = Arc::new(follower_shared);
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });

        let (mut stream, _state) = connect(addr).await;
        assert_eq!(
            query(&mut stream, "INSERT INTO forward_wire VALUES (7)")
                .await
                .expect("insert"),
            (0, None),
            "a follower INSERT reaches the leader instead of answering NotLeader"
        );
        let records = leader_root.replay().await.expect("leader replay");
        assert_eq!(
            records.len(),
            3,
            "bootstrap + create + one forwarded insert"
        );
    }

    /// ChatGPT linear review P1 (extended-protocol compatibility): a pipeline
    /// statement is its own implicit transaction, so a prepared CREATE TABLE
    /// runs on a Raft leader instead of entering the explicit-transaction
    /// replay restrictions and failing 0A000 (design §3.6).
    #[tokio::test]
    async fn extended_create_table_runs_on_a_raft_backed_leader() {
        use opendb_consensus::root_range::RootRangePeer;
        use std::time::Duration;

        let directory = tempfile::tempdir().expect("temp dir");
        let peers = vec![RootRangePeer {
            node_id: 0,
            addr: "127.0.0.1:0".to_owned(),
        }];
        let (root, server) = RootRange::new_raft_backed(directory.path(), 0, peers)
            .await
            .expect("raft root range");
        server.initialize_cluster().await.expect("init cluster");
        #[cfg(feature = "test-forward-auth")]
        server.elect_fixture().await.expect("elect fixture");
        let server = Arc::new(server);
        tokio::time::timeout(Duration::from_secs(10), async {
            while !server.is_leader(0).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("elect a root range leader");
        let shared = Arc::new(
            SharedDatabase::open_with_root_range_peer_server(root, server.clone())
                .await
                .expect("open shared"),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pgwire");
        let addr = listener.local_addr().expect("pgwire addr");
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });

        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("ddl", "CREATE TABLE raft_ddl (id INT PRIMARY KEY)", &[]),
                bind_msg("", "ddl", &[], &[], &[]),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(
            error_code_or_empty(&frames),
            "",
            "a prepared CREATE TABLE must not enter the replay restrictions: {frames:?}"
        );
        assert_eq!(tags(&frames), "12CZ", "{frames:?}");
        assert_eq!(
            query(&mut stream, "INSERT INTO raft_ddl VALUES (1)")
                .await
                .expect("insert"),
            (0, None),
            "the table the pipeline created is usable"
        );
        server.shutdown().await.expect("shutdown");
    }

    async fn start_raft_leader() -> (
        SocketAddr,
        Arc<SharedDatabase>,
        Arc<opendb_consensus::root_range::RootRangePeerServer>,
        tempfile::TempDir,
    ) {
        use opendb_consensus::root_range::RootRangePeer;
        use std::time::Duration;

        let directory = tempfile::tempdir().expect("temp dir");
        let peers = vec![RootRangePeer {
            node_id: 0,
            addr: "127.0.0.1:0".to_owned(),
        }];
        let (root, server) = RootRange::new_raft_backed(directory.path(), 0, peers)
            .await
            .expect("raft root range");
        server.initialize_cluster().await.expect("init cluster");
        #[cfg(feature = "test-forward-auth")]
        server.elect_fixture().await.expect("elect fixture");
        let server = Arc::new(server);
        tokio::time::timeout(Duration::from_secs(10), async {
            while !server.is_leader(0).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("elect a root range leader");
        let shared = Arc::new(
            SharedDatabase::open_with_root_range_peer_server(root, Arc::clone(&server))
                .await
                .expect("open shared"),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pgwire");
        let addr = listener.local_addr().expect("pgwire addr");
        let server_shared = Arc::clone(&shared);
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                server_shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });
        (addr, shared, server, directory)
    }

    #[cfg(feature = "test-forward-auth")]
    fn error_message_severity(payload: &[u8]) -> String {
        let mut cursor = 0usize;
        while let Some(&field) = payload.get(cursor) {
            if field == 0 {
                break;
            }
            cursor += 1;
            let Ok(value) = read_cstring_from(payload, &mut cursor) else {
                break;
            };
            if field == b'S' {
                return value.to_owned();
            }
        }
        String::from("unknown")
    }

    /// PR #90 review P1-3: a fatal 08007 (OutcomeUnknown) from simple-protocol
    /// COPY must send FATAL and close the connection with no ReadyForQuery,
    /// before running any pipelined statement (design §3.6).
    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn simple_copy_outcome_unknown_sends_fatal_and_closes_connection() {
        use std::time::Duration;

        let (addr, shared, server, _dir) = start_raft_leader().await;
        let (mut stream, _state) = connect(addr).await;
        assert_eq!(
            query(&mut stream, "CREATE TABLE copy_fatal (id INT PRIMARY KEY)")
                .await
                .expect("create"),
            (0, None)
        );
        shared.configure_write_deadline(200);

        let (format, cols) = start_copy(&mut stream, "COPY copy_fatal FROM STDIN")
            .await
            .expect("start copy");
        assert_eq!((format, cols), (0, 1));
        let apply = server.pause_fixture_apply().await;
        send_copy_data(&mut stream, "1\n").await.expect("copy data");
        send_copy_done(&mut stream).await.expect("copy done");
        // Pipeline a follow-up query that must never run after FATAL 08007.
        send_simple_query(&mut stream, "SELECT 1")
            .await
            .expect("pipelined select");

        let (tag, payload) =
            tokio::time::timeout(Duration::from_secs(5), read_tagged_frame(&mut stream))
                .await
                .expect("error frame before timeout")
                .expect("read frame")
                .expect("server must send FATAL error before closing");
        assert_eq!(tag, b'E', "expected ErrorResponse");
        assert_eq!(error_message_severity(&payload), "FATAL");
        assert_eq!(error_message_code(&payload), "08007");

        let next = tokio::time::timeout(Duration::from_secs(5), read_tagged_frame(&mut stream))
            .await
            .expect("connection must close promptly");
        match next {
            Ok(None) => {}
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|io| io.kind() == std::io::ErrorKind::ConnectionReset) => {}
            other => panic!(
                "connection must close with no ReadyForQuery and no follow-up response, got: {other:?}"
            ),
        }

        drop(apply);
        server.shutdown().await.expect("shutdown");
    }

    /// PR #90 review P1-3: a fatal 08007 (OutcomeUnknown) from extended-protocol
    /// COPY must send FATAL and close the connection with no ReadyForQuery
    /// (design §3.6).
    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn extended_copy_outcome_unknown_sends_fatal_and_closes_connection() {
        use std::time::Duration;

        let (addr, shared, server, _dir) = start_raft_leader().await;
        let (mut stream, _state) = connect(addr).await;
        assert_eq!(
            query(
                &mut stream,
                "CREATE TABLE copy_ext_fatal (id INT PRIMARY KEY)"
            )
            .await
            .expect("create"),
            (0, None)
        );
        shared.configure_write_deadline(200);

        let mut startup = Vec::new();
        startup.extend_from_slice(&parse_msg("cp", "COPY copy_ext_fatal FROM STDIN", &[]));
        startup.extend_from_slice(&bind_msg("", "cp", &[], &[], &[]));
        startup.extend_from_slice(&execute_msg("", 0));
        stream
            .write_all(&startup)
            .await
            .expect("send extended copy");

        loop {
            let (tag, _payload) = read_tagged_frame(&mut stream)
                .await
                .expect("read frame")
                .expect("connection open");
            if tag == b'G' {
                break;
            }
        }

        let apply = server.pause_fixture_apply().await;
        send_copy_data(&mut stream, "1\n").await.expect("copy data");
        send_copy_done(&mut stream).await.expect("copy done");
        let sync = frame(b'S', &[]);
        stream.write_all(&sync).await.expect("send sync");

        let mut seen_fatal = false;
        let mut unexpected = Vec::new();
        loop {
            match tokio::time::timeout(Duration::from_secs(5), read_tagged_frame(&mut stream))
                .await
                .expect("server must send FATAL and close")
            {
                Ok(Some((b'C', _))) if !seen_fatal => {}
                Ok(Some((b'E', payload))) if !seen_fatal => {
                    assert_eq!(error_message_severity(&payload), "FATAL");
                    assert_eq!(error_message_code(&payload), "08007");
                    seen_fatal = true;
                }
                Ok(Some((other, _))) => unexpected.push(other),
                Ok(None) => break,
                Err(error)
                    if seen_fatal
                        && error
                            .downcast_ref::<std::io::Error>()
                            .is_some_and(|io| io.kind() == std::io::ErrorKind::ConnectionReset) =>
                {
                    break;
                }
                Err(error) => panic!("unexpected read error: {error:?}"),
            }
        }
        assert!(seen_fatal, "expected FATAL 08007 ErrorResponse");
        assert!(
            unexpected.is_empty(),
            "connection must close after FATAL 08007 with no ReadyForQuery, got tags: {unexpected:?}"
        );

        drop(apply);
        server.shutdown().await.expect("shutdown");
    }

    /// ChatGPT linear review P1 (transaction clock lost): statements are
    /// parsed with the transaction clock, so two `SET ts = now()` assignments
    /// in one transaction capture the same timestamp (design §3.6).
    #[tokio::test]
    async fn two_now_assignments_in_one_transaction_share_the_transaction_clock() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        query(
            &mut stream,
            "CREATE TABLE clocked (id INT PRIMARY KEY, ts TIMESTAMP DEFAULT now())",
        )
        .await
        .expect("create");
        query(&mut stream, "INSERT INTO clocked (id) VALUES (1), (2)")
            .await
            .expect("insert");
        assert_eq!(query(&mut stream, "BEGIN").await.expect("begin"), (0, None));
        assert_eq!(
            query(&mut stream, "UPDATE clocked SET ts = now() WHERE id = 1")
                .await
                .expect("first update"),
            (0, None)
        );
        assert_eq!(
            query(&mut stream, "UPDATE clocked SET ts = now() WHERE id = 2")
                .await
                .expect("second update"),
            (0, None)
        );
        assert_eq!(
            query(&mut stream, "COMMIT").await.expect("commit"),
            (0, None)
        );
        let stamps = text_rows(&mut stream, "SELECT ts FROM clocked ORDER BY id").await;
        assert_eq!(stamps.len(), 2, "{stamps:?}");
        assert_eq!(
            stamps[0], stamps[1],
            "one transaction captures one now(): {stamps:?}"
        );
    }

    /// PR #90 review P2-1: the first statement of a standalone implicit
    /// pipeline must be parsed at the pipeline's transaction clock, so a
    /// parse-folded `now()` in statement 1, a `DEFAULT now()` in the same
    /// pipeline, and a second parse-folded `now()` all observe one identical
    /// timestamp (design §3.6).
    #[tokio::test]
    async fn implicit_pipeline_first_statement_shares_transaction_clock() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        query(
            &mut stream,
            "CREATE TABLE implicit_clocked (id INT PRIMARY KEY, ts TIMESTAMP DEFAULT now())",
        )
        .await
        .expect("create");
        query(
            &mut stream,
            "INSERT INTO implicit_clocked (id) VALUES (1), (2)",
        )
        .await
        .expect("seed");
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "upd_clock",
                    "UPDATE implicit_clocked SET ts = now() WHERE id = $1",
                    &[OID_INT4],
                ),
                parse_msg(
                    "ins_default",
                    "INSERT INTO implicit_clocked (id) VALUES ($1)",
                    &[OID_INT4],
                ),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "11Z", "{frames:?}");

        for round in 0_i32..10 {
            let new_id = 100 + round;
            let frames = roundtrip(
                &mut stream,
                vec![
                    bind_msg("p1", "upd_clock", &[1], &[some(&1_i32.to_be_bytes())], &[]),
                    execute_msg("p1", 0),
                    bind_msg("p2", "upd_clock", &[1], &[some(&2_i32.to_be_bytes())], &[]),
                    execute_msg("p2", 0),
                    bind_msg(
                        "p3",
                        "ins_default",
                        &[1],
                        &[some(&new_id.to_be_bytes())],
                        &[],
                    ),
                    execute_msg("p3", 0),
                ],
            )
            .await;
            assert_eq!(tags(&frames), "2C2C2CZ", "{frames:?}");
            let rows = text_rows(
                &mut stream,
                &format!(
                    "SELECT ts FROM implicit_clocked WHERE id IN (1, 2, {new_id}) ORDER BY id"
                ),
            )
            .await;
            assert_eq!(rows.len(), 3, "{rows:?}");
            assert_eq!(
                rows[0][0], rows[1][0],
                "round {round}: first and second UPDATE now() in one implicit pipeline must match: {rows:?}"
            );
            assert_eq!(
                rows[0][0], rows[2][0],
                "round {round}: first UPDATE now() must match DEFAULT now() in the same pipeline: {rows:?}"
            );
        }
    }

    /// PR #90 review P1-1: an extended pipeline must remain ONE implicit
    /// transaction on a Raft-backed leader: a failure late in the pipeline
    /// rolls back earlier writes, no write is visible to another session
    /// before Sync, and explicit `BEGIN; CREATE TABLE` still enforces replay
    /// isolation (0A000).
    #[tokio::test]
    async fn pipeline_is_atomic_until_sync_on_raft_leader() {
        let (addr, _shared, server, _dir) = start_raft_leader().await;
        let (mut stream, _state) = connect(addr).await;
        let (mut observer, _obs_state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE raft_atomic (id INT PRIMARY KEY)").await;

        // 1. Failure late in the pipeline rolls back the earlier INSERT.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("ins", "INSERT INTO raft_atomic VALUES ($1)", &[OID_INT4]),
                bind_msg("p1", "ins", &[1], &[some(&1_i32.to_be_bytes())], &[]),
                execute_msg("p1", 0),
                bind_msg("p2", "ins", &[1], &[some(&1_i32.to_be_bytes())], &[]),
                execute_msg("p2", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12C2EZ", "{frames:?}");
        assert_eq!(error_code(&frames), "23505", "{frames:?}");
        assert_eq!(
            query(&mut observer, "SELECT * FROM raft_atomic")
                .await
                .expect("observer query")
                .0,
            0,
            "failed pipeline must leave zero rows behind"
        );

        // 2. Writes are not visible to another session before Sync.
        let mut pre_sync = Vec::new();
        pre_sync.extend_from_slice(&bind_msg(
            "p1",
            "ins",
            &[1],
            &[some(&7_i32.to_be_bytes())],
            &[],
        ));
        pre_sync.extend_from_slice(&execute_msg("p1", 0));
        pre_sync.extend_from_slice(&frame(b'H', &[]));
        stream.write_all(&pre_sync).await.expect("send pre-sync");
        let (t1, _) = read_tagged_frame(&mut stream)
            .await
            .expect("read")
            .expect("open");
        let (t2, _) = read_tagged_frame(&mut stream)
            .await
            .expect("read")
            .expect("open");
        assert_eq!((t1, t2), (b'2', b'C'));
        assert_eq!(
            query(&mut observer, "SELECT * FROM raft_atomic")
                .await
                .expect("observer pre-sync")
                .0,
            0,
            "uncommitted pipeline write must not be visible before Sync"
        );
        stream.write_all(&frame(b'S', &[])).await.expect("sync");
        let (t3, _) = read_tagged_frame(&mut stream)
            .await
            .expect("read")
            .expect("open");
        assert_eq!(t3, b'Z');
        assert_eq!(
            query(&mut observer, "SELECT * FROM raft_atomic")
                .await
                .expect("observer post-sync")
                .0,
            1,
            "pipeline write becomes visible once Sync commits it"
        );

        // 3. Explicit BEGIN still rejects DDL with 0A000 (design §3.6).
        assert_eq!(query(&mut stream, "BEGIN").await.expect("begin"), (0, None));
        assert_eq!(
            query(
                &mut stream,
                "CREATE TABLE explicit_forbidden (id INT PRIMARY KEY)"
            )
            .await
            .expect("explicit ddl")
            .1
            .as_deref(),
            Some("0A000")
        );
        assert_eq!(
            query(&mut stream, "ROLLBACK").await.expect("rollback"),
            (0, None)
        );
        server.shutdown().await.expect("shutdown");
    }

    #[cfg(feature = "test-forward-auth")]
    async fn forwarding_follower_fixture(
        schema: &[&str],
    ) -> (
        TcpStream,
        Arc<RootRange>,
        tempfile::TempDir,
        tempfile::TempDir,
    ) {
        use crate::database::Database;
        use opendb_consensus::forward::{ForwardHandler, ForwardServer};
        use opendb_consensus::root_range::RootRangeAuthority;
        use std::collections::{BTreeMap, HashSet};
        use std::time::Duration;

        let leader_dir = tempfile::tempdir().expect("leader dir");
        let follower_dir = tempfile::tempdir().expect("follower dir");
        let leader_root = RootRange::new(leader_dir.path());
        let leader_shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&leader_root))
                .await
                .expect("open leader"),
        );
        let seed_root = RootRange::new(follower_dir.path());
        let seed_shared = SharedDatabase::open_with_root_range(Arc::clone(&seed_root))
            .await
            .expect("open seed");
        // Seed both catalogs like replicas caught up to the same WAL prefix.
        for shared in [(*leader_shared).clone(), seed_shared] {
            let mut database = Database::attach(shared).await.expect("attach");
            for sql in schema {
                database
                    .execute(parse(sql).expect("parse schema"))
                    .await
                    .expect("seed schema");
            }
        }
        drop(seed_root);

        let follower_root = RootRange::new_with_authority(
            follower_dir.path(),
            RootRangeAuthority::follower(0, Some("127.0.0.1:7000".to_owned())),
        );
        let handler_shared = Arc::clone(&leader_shared);
        let handler: ForwardHandler = Arc::new(move |envelope| {
            let shared = Arc::clone(&handler_shared);
            Box::pin(async move { shared.execute_forward_unit(envelope).await })
        });
        let forward_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind forward");
        let forward_addr = forward_listener.local_addr().expect("forward addr");
        let forward_server = Arc::new(ForwardServer::new(
            0,
            HashSet::from([0_u64, 1_u64]),
            handler,
            Duration::from_secs(10),
        ));
        tokio::spawn(async move {
            let _ = forward_server.serve_on(forward_listener).await;
        });

        let follower_shared = SharedDatabase::open_with_root_range(Arc::clone(&follower_root))
            .await
            .expect("open follower");
        follower_shared
            .configure_test_forwarding(1, BTreeMap::from([(0_u64, forward_addr.to_string())]));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pgwire");
        let addr = listener.local_addr().expect("pgwire addr");
        let shared = Arc::new(follower_shared);
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });

        let (stream, _) = connect(addr).await;
        (stream, leader_root, leader_dir, follower_dir)
    }

    /// An extended pipeline on a forwarding follower commits only at Sync.
    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn pipeline_is_atomic_until_sync_on_forwarding_follower() {
        let (mut stream, leader_root, _leader, _follower) =
            forwarding_follower_fixture(&["CREATE TABLE fwd_atomic (id INT PRIMARY KEY)"]).await;

        // 1. Failing second INSERT rolls back the first on the leader.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("ins", "INSERT INTO fwd_atomic VALUES ($1)", &[OID_INT4]),
                bind_msg("p1", "ins", &[1], &[some(&1_i32.to_be_bytes())], &[]),
                execute_msg("p1", 0),
                bind_msg("p2", "ins", &[1], &[some(&1_i32.to_be_bytes())], &[]),
                execute_msg("p2", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12C2EZ", "{frames:?}");
        assert_eq!(error_code(&frames), "23505", "{frames:?}");
        assert_eq!(
            leader_root.replay().await.expect("leader replay").len(),
            2,
            "bootstrap + create only: failed follower pipeline must leave zero inserts on leader"
        );

        // 2. First write is invisible on the leader before Sync; Sync commits both.
        let mut pre_sync = Vec::new();
        pre_sync.extend_from_slice(&bind_msg(
            "p1",
            "ins",
            &[1],
            &[some(&10_i32.to_be_bytes())],
            &[],
        ));
        pre_sync.extend_from_slice(&execute_msg("p1", 0));
        pre_sync.extend_from_slice(&frame(b'H', &[]));
        stream.write_all(&pre_sync).await.expect("send pre-sync");
        let (t1, _) = read_tagged_frame(&mut stream)
            .await
            .expect("read")
            .expect("open");
        let (t2, _) = read_tagged_frame(&mut stream)
            .await
            .expect("read")
            .expect("open");
        assert_eq!((t1, t2), (b'2', b'C'));
        assert_eq!(
            leader_root
                .replay()
                .await
                .expect("leader replay pre-sync")
                .len(),
            2,
            "follower pipeline write must not commit on leader before Sync"
        );
        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg("p2", "ins", &[1], &[some(&11_i32.to_be_bytes())], &[]),
                execute_msg("p2", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "2CZ", "{frames:?}");
        assert_eq!(
            leader_root
                .replay()
                .await
                .expect("leader replay post-sync")
                .len(),
            4,
            "bootstrap + create + both follower inserts committed at Sync"
        );

        // 3. Prepared CREATE TABLE works on a forwarding follower.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("ddl", "CREATE TABLE fwd_ddl (id INT PRIMARY KEY)", &[]),
                bind_msg("", "ddl", &[], &[], &[]),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12CZ", "{frames:?}");
        assert_eq!(
            leader_root.replay().await.expect("leader replay ddl").len(),
            5,
            "bootstrap + create + 2 inserts + forwarded CREATE TABLE"
        );
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_4_malformed_query_rolls_back_forwarded_pipeline() {
        for payload in [b"SELECT 1".as_slice(), b"SELECT 1\0junk\0"] {
            let (mut stream, leader, _leader_dir, _follower_dir) =
                forwarding_follower_fixture(&["CREATE TABLE rollback_test (id INT PRIMARY KEY)"])
                    .await;
            let requests = [
                parse_msg("write", "INSERT INTO rollback_test VALUES (1)", &[]),
                bind_msg("", "write", &[], &[], &[]),
                execute_msg("", 0),
                frame(b'Q', payload),
                sync_msg(),
            ];
            stream.write_all(&requests.concat()).await.unwrap();
            let (_, error, commands) = read_query_results(&mut stream).await.unwrap();
            assert_eq!(
                (error.as_deref(), leader.replay().await.unwrap().len()),
                (Some("08P01"), 2),
                "malformed payload {payload:?} must roll back at Sync"
            );
            assert_eq!(commands, ["INSERT 0 1"]);
            assert_eq!(
                query(&mut stream, "INSERT INTO rollback_test VALUES (2)")
                    .await
                    .unwrap(),
                (0, None)
            );
            assert_eq!(leader.replay().await.unwrap().len(), 3);
        }
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_4_forwarding_preserves_sqlstates() {
        let (mut stream, leader, _leader_dir, _follower_dir) = forwarding_follower_fixture(&[
            "CREATE TABLE src (id INT PRIMARY KEY, label TEXT)",
            "CREATE TABLE dst (id INT PRIMARY KEY)",
            "CREATE TABLE child (id INT PRIMARY KEY)",
            "ALTER TABLE child ADD CONSTRAINT child_fk FOREIGN KEY (id) REFERENCES dst (id)",
            "INSERT INTO src VALUES (1, 'label')",
        ])
        .await;
        let mut codes = Vec::new();
        for sql in [
            "INSERT INTO dst SELECT label FROM src",
            "INSERT INTO child VALUES (1)",
        ] {
            let (_, error) = query(&mut stream, sql).await.unwrap();
            codes.push(error);
        }
        assert_eq!(
            codes,
            [Some(String::from("42804")), Some(String::from("23503"))]
        );
        assert_eq!(leader.replay().await.unwrap().len(), 6);
    }

    #[cfg(feature = "test-forward-auth")]
    async fn assert_round_4_prefix(stream: &mut TcpStream, expected: &[u8]) {
        for &expected in expected {
            let (tag, payload) = read_tagged_frame(stream).await.unwrap().unwrap();
            assert_eq!(tag, expected, "{}: {payload:?}", char::from(tag));
        }
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_4_forwards_simple_and_extended_copy() {
        let (mut stream, leader, _leader_dir, _follower_dir) = forwarding_follower_fixture(&[
            "CREATE TABLE imported (id INT PRIMARY KEY, label TEXT)",
        ])
        .await;
        let mut outcomes = Vec::new();
        for extended in [false, true] {
            if extended {
                let messages = [
                    parse_msg("copy", "COPY imported (id) FROM STDIN", &[]),
                    bind_msg("", "copy", &[], &[], &[]),
                    execute_msg("", 0),
                ];
                stream.write_all(&messages.concat()).await.unwrap();
                assert_round_4_prefix(&mut stream, b"12G").await;
            } else {
                assert_eq!(
                    start_copy(&mut stream, "COPY imported FROM STDIN WITH (FORMAT csv)")
                        .await
                        .unwrap(),
                    (0, 2)
                );
            }
            send_copy_data(&mut stream, if extended { "2\n" } else { "1,\"café\"\n" })
                .await
                .unwrap();
            send_copy_done(&mut stream).await.unwrap();
            if extended {
                stream.write_all(&sync_msg()).await.unwrap();
            }
            let (_, error, tags) = read_query_results(&mut stream).await.unwrap();
            outcomes.push((error, tags));
        }
        assert_eq!(
            outcomes,
            [
                (None, vec![String::from("COPY 1")]),
                (None, vec![String::from("COPY 1")])
            ]
        );
        assert_eq!(leader.replay().await.unwrap().len(), 4);
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_4_forwarded_pipeline_resolves_its_own_ddl() {
        let (mut stream, leader, _leader_dir, _follower_dir) =
            forwarding_follower_fixture(&[]).await;
        let messages = [
            parse_msg("ddl", "CREATE TABLE pending (id INT PRIMARY KEY)", &[]),
            bind_msg("ddl", "ddl", &[], &[], &[]),
            execute_msg("ddl", 0),
            parse_msg("constant", "SELECT 1", &[]),
            describe_msg(b'S', "constant"),
            parse_msg("insert", "INSERT INTO pending VALUES (1) RETURNING id", &[]),
            describe_msg(b'S', "insert"),
            bind_msg("insert", "insert", &[], &[], &[]),
            describe_msg(b'P', "insert"),
            execute_msg("insert", 0),
            parse_msg("copy", "COPY pending FROM STDIN", &[]),
            bind_msg("copy", "copy", &[], &[], &[]),
            execute_msg("copy", 0),
        ];
        stream.write_all(&messages.concat()).await.unwrap();
        assert_round_4_prefix(&mut stream, b"12C1tT1tT2TDC12G").await;
        send_copy_data(&mut stream, "2\n").await.unwrap();
        send_copy_done(&mut stream).await.unwrap();
        assert_round_4_prefix(&mut stream, b"C").await;
        assert_eq!(leader.replay().await.unwrap().len(), 1);
        assert_eq!(tags(&roundtrip(&mut stream, vec![]).await), "Z");
        assert_eq!(leader.replay().await.unwrap().len(), 4);
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_4_describe_sees_a_provisional_drop() {
        let (mut stream, leader, _leader_dir, _follower_dir) =
            forwarding_follower_fixture(&["CREATE TABLE pending (id INT PRIMARY KEY)"]).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("read", "SELECT * FROM pending", &[]),
                parse_msg("drop", "DROP TABLE pending", &[]),
                bind_msg("", "drop", &[], &[], &[]),
                execute_msg("", 0),
                describe_msg(b'S', "read"),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "112CEZ");
        assert_eq!(error_code(&frames), "42P01");
        assert_eq!(leader.replay().await.unwrap().len(), 2);
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_4_forwarded_copy_budget_rolls_back_an_accepted_prefix() {
        let (mut stream, leader, _leader_dir, _follower_dir) =
            forwarding_follower_fixture(&["CREATE TABLE imported (id INT PRIMARY KEY)"]).await;
        let header_half = "x".repeat(800 * 1024);
        let parse = parse_msg(
            "copy",
            "COPY imported FROM STDIN WITH (FORMAT csv, HEADER)",
            &[],
        );
        stream.write_all(&parse).await.unwrap();
        assert_round_4_prefix(&mut stream, b"1").await;
        for id in [1, 2] {
            let request = [bind_msg("", "copy", &[], &[], &[]), execute_msg("", 0)];
            stream.write_all(&request.concat()).await.unwrap();
            assert_round_4_prefix(&mut stream, b"2G").await;
            send_copy_data(&mut stream, &header_half).await.unwrap();
            send_copy_data(&mut stream, &header_half).await.unwrap();
            send_copy_data(&mut stream, &format!("\n{id}\n"))
                .await
                .unwrap();
            send_copy_done(&mut stream).await.unwrap();
            if id == 1 {
                assert_round_4_prefix(&mut stream, b"C").await;
            }
        }
        let frames = roundtrip(&mut stream, vec![]).await;
        assert_eq!(tags(&frames), "EZ");
        assert_eq!(error_code(&frames), "54000");
        assert_eq!(leader.replay().await.unwrap().len(), 2);
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_5_forwarded_result_rejects_a_same_name_type_change() {
        let (mut stream, leader, _leader_dir, _follower_dir) =
            forwarding_follower_fixture(&["CREATE TABLE retyped (id INT PRIMARY KEY, v INT)"])
                .await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT v FROM retyped", &[]),
                describe_msg(b'S', "s"),
                parse_msg("min", "SELECT MIN(v) FROM retyped", &[]),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1tT1Z");
        assert_eq!(row_description_oids(&frames), [OID_INT8]);

        let shared = SharedDatabase::open_with_root_range(leader).await.unwrap();
        let mut writer = Session::open(shared).await.unwrap();
        writer.execute_sql("DROP TABLE retyped").await.unwrap();
        writer
            .execute_sql("CREATE TABLE retyped (id INT PRIMARY KEY, v TEXT)")
            .await
            .unwrap();
        // An empty result or a NULL aggregate still has a catalog type.
        let plain = roundtrip(
            &mut stream,
            vec![bind_msg("p", "s", &[], &[], &[1]), execute_msg("p", 0)],
        )
        .await;
        let aggregate = roundtrip(
            &mut stream,
            vec![
                bind_msg("min", "min", &[], &[], &[1]),
                execute_msg("min", 0),
            ],
        )
        .await;
        assert_eq!(
            (error_code_or_empty(&plain), error_code_or_empty(&aggregate)),
            ("0A000".to_owned(), "0A000".to_owned()),
            "plain: {plain:?}, aggregate: {aggregate:?}"
        );
        assert_eq!(
            (tags(&plain), tags(&aggregate)),
            ("2EZ".into(), "2EZ".into())
        );
    }

    #[cfg(feature = "test-forward-auth")]
    struct RaftFollowerPgwireCluster {
        follower_addr: SocketAddr,
        follower_shared: Arc<SharedDatabase>,
        follower_root: Arc<RootRange>,
        follower_peer: Arc<opendb_consensus::root_range::RootRangePeerServer>,
        leader_shared: Arc<SharedDatabase>,
        nodes: Vec<(
            Arc<RootRange>,
            Arc<opendb_consensus::root_range::RootRangePeerServer>,
        )>,
        tasks: Vec<tokio::task::JoinHandle<()>>,
        _dir: tempfile::TempDir,
    }

    #[cfg(feature = "test-forward-auth")]
    impl RaftFollowerPgwireCluster {
        async fn start<F>(wrap_handler: F) -> Self
        where
            F: FnOnce(Arc<SharedDatabase>) -> opendb_consensus::forward::ForwardHandler,
        {
            use opendb_consensus::forward::ForwardServer;
            use opendb_consensus::root_range::RootRangePeer;
            use std::collections::{BTreeMap, HashSet};
            use std::time::Duration;

            let dir = tempfile::tempdir().expect("tempdir");
            let mut listeners = Vec::new();
            for _ in 0..3 {
                listeners.push(TcpListener::bind("127.0.0.1:0").await.expect("bind raft"));
            }
            let peers: Vec<_> = listeners
                .iter()
                .enumerate()
                .map(|(id, listener)| RootRangePeer {
                    node_id: id as u64,
                    addr: listener.local_addr().expect("raft addr").to_string(),
                })
                .collect();
            let mut nodes = Vec::new();
            let mut tasks = Vec::new();
            for (id, listener) in listeners.into_iter().enumerate() {
                let (root, peer) = RootRange::new_raft_backed(
                    dir.path().join(id.to_string()),
                    id as u64,
                    peers.clone(),
                )
                .await
                .expect("raft node");
                let peer = Arc::new(peer);
                let server = Arc::clone(&peer);
                tasks.push(tokio::spawn(async move {
                    let _ = server.serve_fixture_on(listener).await;
                }));
                nodes.push((root, peer));
            }
            nodes[0].1.initialize_cluster().await.expect("init cluster");
            let leader = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Some((id, _)) = nodes
                        .iter()
                        .enumerate()
                        .find(|(_, (root, _))| root.check_proposal_leader().is_ok())
                    {
                        break id;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("elect leader");
            let follower = (leader + 1) % nodes.len();

            let leader_shared = Arc::new(
                SharedDatabase::open_with_root_range_peer_server(
                    Arc::clone(&nodes[leader].0),
                    Arc::clone(&nodes[leader].1),
                )
                .await
                .expect("open leader shared"),
            );
            let forward_listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind forward");
            let forward_addr = forward_listener.local_addr().expect("forward addr");
            let forward = Arc::new(ForwardServer::new(
                leader as u64,
                HashSet::from([0_u64, 1_u64, 2_u64]),
                wrap_handler(Arc::clone(&leader_shared)),
                Duration::from_secs(10),
            ));
            tasks.push(tokio::spawn(async move {
                let _ = forward.serve_on(forward_listener).await;
            }));

            let follower_root = Arc::clone(&nodes[follower].0);
            let follower_peer = Arc::clone(&nodes[follower].1);
            let follower_shared = Arc::new(
                SharedDatabase::open_with_root_range_peer_server(
                    Arc::clone(&follower_root),
                    Arc::clone(&follower_peer),
                )
                .await
                .expect("open follower shared"),
            );
            follower_shared.configure_test_forwarding(
                follower as u64,
                BTreeMap::from([(leader as u64, forward_addr.to_string())]),
            );

            let pg_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pgwire");
            let follower_addr = pg_listener.local_addr().expect("pgwire addr");
            let pg_shared = Arc::clone(&follower_shared);
            tasks.push(tokio::spawn(async move {
                let _ = serve_on_with_copy_limits(
                    pg_listener,
                    pg_shared,
                    CopyLimits::default(),
                    startup::TlsOffering::plaintext(),
                    test_verifiers(),
                )
                .await;
            }));

            Self {
                follower_addr,
                follower_shared,
                follower_root,
                follower_peer,
                leader_shared,
                nodes,
                tasks,
                _dir: dir,
            }
        }

        async fn shutdown(self) {
            for (_, peer) in &self.nodes {
                let _ = peer.shutdown().await;
            }
            for task in self.tasks {
                task.abort();
            }
        }
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_6_lagging_follower_parse_bind_describe_copy_expire_and_recover() {
        use std::time::Duration;

        let cluster = RaftFollowerPgwireCluster::start(|leader| {
            Arc::new(move |envelope| {
                let leader = Arc::clone(&leader);
                Box::pin(async move { leader.execute_forward_unit(envelope).await })
            })
        })
        .await;

        let mut leader_session = Session::open((*cluster.leader_shared).clone())
            .await
            .expect("leader session");
        leader_session
            .execute_sql("CREATE TABLE r6_base (id INT PRIMARY KEY)")
            .await
            .expect("create base table");
        let base_wal = cluster
            .leader_shared
            .root_range()
            .wal_byte_len()
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while cluster.follower_root.wal_byte_len().await.unwrap() < base_wal {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("follower applied base table");

        let (mut stream1, _) = connect(cluster.follower_addr).await;
        let (mut stream2, _) = connect(cluster.follower_addr).await;
        let (mut stream3, _) = connect(cluster.follower_addr).await;

        // Prepare and bind a named portal on stream1 and stream2 before pausing
        // apply so Bind and Describe (Statement and Portal) can be exercised
        // while lagging and under store-lock contention.
        for stream in [&mut stream1, &mut stream2] {
            let mut setup = Vec::new();
            setup.extend_from_slice(&parse_msg("p_base", "SELECT id FROM r6_base", &[]));
            setup.extend_from_slice(&bind_msg("portal_base", "p_base", &[], &[], &[]));
            setup.extend_from_slice(&frame(b'H', &[]));
            stream.write_all(&setup).await.unwrap();
            assert_round_4_prefix(stream, b"12").await;
        }
        // stream2 enters BEGIN with min_applied == None so refresh_catalog_view
        // skips wait_for_min_applied and hits applied_semantic_snapshot() directly.
        assert_eq!(query_status(&mut stream2, "BEGIN").await, (b'T', None, 0));

        // Phase 1: Pause follower apply and forward DDL on stream1, raising its
        // session floor ahead of local publication.
        let apply = cluster.follower_peer.pause_fixture_apply().await;
        cluster.follower_shared.configure_write_deadline(500);
        assert_eq!(
            query(&mut stream1, "CREATE TABLE r6_lag (id INT PRIMARY KEY)")
                .await
                .unwrap(),
            (0, None)
        );
        assert_eq!(
            query(&mut stream1, "ALTER TABLE r6_base ADD COLUMN note TEXT")
                .await
                .unwrap(),
            (0, None)
        );
        let ddl_wal = cluster
            .leader_shared
            .root_range()
            .wal_byte_len()
            .await
            .unwrap();
        assert!(ddl_wal > base_wal);

        cluster.follower_shared.configure_write_deadline(150);
        for (label, msgs) in [
            (
                "describe portal while lagging",
                vec![describe_msg(b'P', "portal_base")],
            ),
            (
                "parse while lagging",
                vec![parse_msg("p_lag", "SELECT id FROM r6_lag", &[])],
            ),
            (
                "bind while lagging",
                vec![bind_msg("", "p_base", &[], &[], &[])],
            ),
            (
                "describe stmt while lagging",
                vec![describe_msg(b'S', "p_base")],
            ),
        ] {
            let frames =
                tokio::time::timeout(Duration::from_secs(2), roundtrip(&mut stream1, msgs))
                    .await
                    .unwrap_or_else(|_| panic!("{label} timed out"));
            assert_eq!(error_code_or_empty(&frames), "57P03", "{label}: {frames:?}");
        }
        let (_, copy_err) = tokio::time::timeout(
            Duration::from_secs(2),
            query(&mut stream1, "COPY r6_lag FROM STDIN"),
        )
        .await
        .expect("COPY while lagging timed out")
        .unwrap();
        assert_eq!(copy_err.as_deref(), Some("57P03"));

        // Phase 2: Release apply, wait for publication to reach the new WAL
        // length, then hold the Raft store mutex to simulate stalled append
        // persistence during applied_semantic_snapshot().
        drop(apply);
        tokio::time::timeout(Duration::from_secs(5), async {
            while cluster.follower_root.wal_byte_len().await.unwrap() < ddl_wal {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("follower publication caught up");

        let store_lock = cluster.follower_peer.lock_fixture_store().await;

        // stream2 (min_applied == None, replay_txn == Some): Parse, Bind,
        // Describe(S/P) go straight to applied_semantic_snapshot().
        let frames = tokio::time::timeout(
            Duration::from_secs(2),
            roundtrip(&mut stream2, vec![describe_msg(b'P', "portal_base")]),
        )
        .await
        .expect("Describe(P) must expire under store-lock contention");
        assert_eq!(error_code_or_empty(&frames), "57P03", "{frames:?}");
        for (label, msgs) in [
            (
                "parse under store lock",
                vec![parse_msg("p_lag", "SELECT id FROM r6_lag", &[])],
            ),
            (
                "bind under store lock",
                vec![bind_msg("", "p_base", &[], &[], &[])],
            ),
            (
                "describe stmt under store lock",
                vec![describe_msg(b'S', "p_base")],
            ),
        ] {
            assert_eq!(
                query_status(&mut stream2, "ROLLBACK").await,
                (b'I', None, 0)
            );
            assert_eq!(query_status(&mut stream2, "BEGIN").await, (b'T', None, 0));
            let frames =
                tokio::time::timeout(Duration::from_secs(2), roundtrip(&mut stream2, msgs))
                    .await
                    .unwrap_or_else(|_| panic!("{label} must expire under store-lock contention"));
            assert_eq!(error_code_or_empty(&frames), "57P03", "{label}: {frames:?}");
        }
        assert_eq!(
            query_status(&mut stream2, "ROLLBACK").await,
            (b'I', None, 0)
        );

        // stream3 (min_applied == None, idle): COPY goes straight to
        // applied_semantic_snapshot().
        let (_, copy_lock_err) = tokio::time::timeout(
            Duration::from_secs(2),
            query(&mut stream3, "COPY r6_lag FROM STDIN"),
        )
        .await
        .expect("COPY must expire under store-lock contention")
        .unwrap();
        assert_eq!(copy_lock_err.as_deref(), Some("57P03"));

        // stream1 (min_applied == Some, publication already caught up): store
        // lock contention still returns 57P03 for Parse, Bind, Describe, COPY.
        for (label, msgs) in [
            (
                "stream1 parse under store lock",
                vec![parse_msg("p_lag", "SELECT id FROM r6_lag", &[])],
            ),
            (
                "stream1 bind under store lock",
                vec![bind_msg("", "p_base", &[], &[], &[])],
            ),
            (
                "stream1 describe stmt under store lock",
                vec![describe_msg(b'S', "p_base")],
            ),
        ] {
            let frames =
                tokio::time::timeout(Duration::from_secs(2), roundtrip(&mut stream1, msgs))
                    .await
                    .unwrap_or_else(|_| panic!("{label} timed out"));
            assert_eq!(error_code_or_empty(&frames), "57P03", "{label}: {frames:?}");
        }
        let (_, s1_copy_err) = tokio::time::timeout(
            Duration::from_secs(2),
            query(&mut stream1, "COPY r6_lag FROM STDIN"),
        )
        .await
        .expect("stream1 COPY under store lock timed out")
        .unwrap();
        assert_eq!(s1_copy_err.as_deref(), Some("57P03"));

        // Phase 3: Release the store lock and verify Parse, Bind, Describe and
        // COPY all recover and observe the refreshed catalog.
        drop(store_lock);
        cluster.follower_shared.configure_write_deadline(5_000);

        let frames = roundtrip(
            &mut stream1,
            vec![
                parse_msg("p_lag", "SELECT id FROM r6_lag", &[]),
                describe_msg(b'S', "p_lag"),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1tTZ", "{frames:?}");
        assert_eq!(row_description_names(&frames), vec!["id"]);

        let frames = roundtrip(
            &mut stream1,
            vec![
                parse_msg("p_note", "SELECT id, note FROM r6_base", &[]),
                bind_msg("portal_note", "p_note", &[], &[], &[]),
                describe_msg(b'P', "portal_note"),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12TZ", "{frames:?}");
        assert_eq!(row_description_names(&frames), vec!["id", "note"]);

        let frames = roundtrip(&mut stream1, vec![bind_msg("", "p_base", &[], &[], &[])]).await;
        assert_eq!(tags(&frames), "2Z", "{frames:?}");

        start_copy(&mut stream1, "COPY r6_lag FROM STDIN")
            .await
            .unwrap();
        send_copy_data(&mut stream1, "1\n").await.unwrap();
        send_copy_done(&mut stream1).await.unwrap();
        let (_, copy_ok_err, copy_tags) = read_query_results(&mut stream1).await.unwrap();
        assert_eq!((copy_ok_err, copy_tags), (None, vec!["COPY 1".to_owned()]));

        start_copy(&mut stream3, "COPY r6_lag FROM STDIN")
            .await
            .unwrap();
        send_copy_data(&mut stream3, "2\n").await.unwrap();
        send_copy_done(&mut stream3).await.unwrap();
        let (_, s3_err, s3_tags) = read_query_results(&mut stream3).await.unwrap();
        assert_eq!((s3_err, s3_tags), (None, vec!["COPY 1".to_owned()]));

        cluster.shutdown().await;
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_6_extended_execute_propagates_deadline_across_sync_and_dispatch() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::Duration;

        let delay_ms = Arc::new(AtomicU64::new(0));
        let observed_budgets = Arc::new(std::sync::Mutex::new(Vec::<(Duration, Duration)>::new()));
        let handler_delay = Arc::clone(&delay_ms);
        let handler_observed = Arc::clone(&observed_budgets);

        let cluster = RaftFollowerPgwireCluster::start(move |leader| {
            Arc::new(move |envelope| {
                let leader = Arc::clone(&leader);
                let delay = handler_delay.load(Ordering::SeqCst);
                let observed = Arc::clone(&handler_observed);
                Box::pin(async move {
                    if delay > 0 && envelope.mode == opendb_consensus::forward::UnitMode::DryRun {
                        let now = tokio::time::Instant::now();
                        observed.lock().unwrap().push((
                            envelope.submission_deadline.saturating_duration_since(now),
                            envelope.outcome_deadline.saturating_duration_since(now),
                        ));
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    leader.execute_forward_unit(envelope).await
                })
            })
        })
        .await;

        let mut leader_session = Session::open((*cluster.leader_shared).clone())
            .await
            .expect("leader session");
        leader_session
            .execute_sql("CREATE TABLE r6_budget (id INT PRIMARY KEY)")
            .await
            .expect("create budget table");
        let base_wal = cluster
            .leader_shared
            .root_range()
            .wal_byte_len()
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while cluster.follower_root.wal_byte_len().await.unwrap() < base_wal {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("follower applied budget table");

        let (mut stream, _) = connect(cluster.follower_addr).await;
        // Prepare and bind a named portal (Flush, not Sync, so the portal stays
        // alive across the following simple query).
        let mut setup = Vec::new();
        setup.extend_from_slice(&parse_msg(
            "ins",
            "INSERT INTO r6_budget VALUES ($1)",
            &[OID_INT4],
        ));
        setup.extend_from_slice(&bind_msg(
            "p_ins",
            "ins",
            &[1],
            &[some(&2_i32.to_be_bytes())],
            &[],
        ));
        setup.extend_from_slice(&frame(b'H', &[]));
        stream.write_all(&setup).await.unwrap();
        assert_round_4_prefix(&mut stream, b"12").await;

        // Pause follower apply and forward a write so this session has a
        // min_applied floor ahead of local publication.
        let apply = cluster.follower_peer.pause_fixture_apply().await;
        cluster.follower_shared.configure_write_deadline(500);
        assert_eq!(
            query(&mut stream, "INSERT INTO r6_budget VALUES (1)")
                .await
                .unwrap(),
            (0, None)
        );

        // Configure D = 1200ms (S = 900ms) and zero leader-retry. Release
        // follower apply after 500ms so catalog sync consumes ~500ms, leaving
        // ~400ms of S and ~700ms of D. A 650ms leader delay fits a fresh 900ms
        // S budget (pre-fix bug) but exceeds the remaining 400ms S budget.
        cluster.follower_shared.configure_write_deadline(1200);
        cluster.follower_shared.configure_not_leader_retry(0);
        delay_ms.store(650, Ordering::SeqCst);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            drop(apply);
        });

        let frames = roundtrip(&mut stream, vec![execute_msg("p_ins", 0)]).await;
        assert_eq!(
            error_code_or_empty(&frames),
            "57P03",
            "Extended Execute must fail with 57P03 when sync + dispatch exceeds one budget: {frames:?}"
        );
        let budgets = observed_budgets.lock().unwrap().clone();
        assert_eq!(
            budgets.len(),
            1,
            "expected one forwarded dispatch: {budgets:?}"
        );
        assert!(
            budgets[0].0 <= Duration::from_millis(600)
                && budgets[0].1 <= Duration::from_millis(900),
            "forwarded budgets must reflect time spent in catalog sync, got {budgets:?}"
        );

        // Recovery: once delay is cleared, a fresh Bind+Execute succeeds.
        delay_ms.store(0, Ordering::SeqCst);
        cluster.follower_shared.configure_write_deadline(5_000);
        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg("p_ins2", "ins", &[1], &[some(&2_i32.to_be_bytes())], &[]),
                execute_msg("p_ins2", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "2CZ", "{frames:?}");

        cluster.shutdown().await;
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_7_extended_copy_propagates_deadline_across_sync_and_dispatch() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::Duration;

        let delay_ms = Arc::new(AtomicU64::new(0));
        let observed_budgets = Arc::new(std::sync::Mutex::new(Vec::<(Duration, Duration)>::new()));
        let handler_delay = Arc::clone(&delay_ms);
        let handler_observed = Arc::clone(&observed_budgets);

        let cluster = RaftFollowerPgwireCluster::start(move |leader| {
            Arc::new(move |envelope| {
                let leader = Arc::clone(&leader);
                let delay = handler_delay.load(Ordering::SeqCst);
                let observed = Arc::clone(&handler_observed);
                Box::pin(async move {
                    if delay > 0 && envelope.mode == opendb_consensus::forward::UnitMode::DryRun {
                        let now = tokio::time::Instant::now();
                        observed.lock().unwrap().push((
                            envelope.submission_deadline.saturating_duration_since(now),
                            envelope.outcome_deadline.saturating_duration_since(now),
                        ));
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    leader.execute_forward_unit(envelope).await
                })
            })
        })
        .await;

        let mut leader_session = Session::open((*cluster.leader_shared).clone())
            .await
            .expect("leader session");
        leader_session
            .execute_sql("CREATE TABLE r7_ext_copy (id INT PRIMARY KEY)")
            .await
            .expect("create extended copy table");
        let base_wal = cluster
            .leader_shared
            .root_range()
            .wal_byte_len()
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while cluster.follower_root.wal_byte_len().await.unwrap() < base_wal {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("follower applied extended copy table");

        let (mut stream, _) = connect(cluster.follower_addr).await;
        // Prepare and bind a named COPY portal (Flush, not Sync, so the portal
        // stays alive across the following simple query).
        let mut setup = Vec::new();
        setup.extend_from_slice(&parse_msg("cp", "COPY r7_ext_copy FROM STDIN", &[]));
        setup.extend_from_slice(&bind_msg("p_cp", "cp", &[], &[], &[]));
        setup.extend_from_slice(&frame(b'H', &[]));
        stream.write_all(&setup).await.unwrap();
        assert_round_4_prefix(&mut stream, b"12").await;

        // Pause follower apply and forward a write so this session has a
        // min_applied floor ahead of local publication.
        let apply = cluster.follower_peer.pause_fixture_apply().await;
        cluster.follower_shared.configure_write_deadline(500);
        assert_eq!(
            query(&mut stream, "INSERT INTO r7_ext_copy VALUES (1)")
                .await
                .unwrap(),
            (0, None)
        );

        // Configure D = 1200ms (S = 900ms) and zero leader-retry. Release
        // follower apply after 500ms so catalog sync consumes ~500ms, leaving
        // ~400ms of S and ~700ms of D. A 650ms leader delay fits a fresh 900ms
        // S budget (pre-fix bug) but exceeds the remaining 400ms S budget.
        cluster.follower_shared.configure_write_deadline(1200);
        cluster.follower_shared.configure_not_leader_retry(0);
        delay_ms.store(650, Ordering::SeqCst);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            drop(apply);
        });

        stream
            .write_all(&execute_msg("p_cp", 0))
            .await
            .expect("send execute copy");
        let (tag, _) = read_tagged_frame(&mut stream)
            .await
            .expect("read CopyInResponse")
            .expect("connection open");
        assert_eq!(tag, b'G', "expected CopyInResponse");
        send_copy_data(&mut stream, "2\n").await.unwrap();
        send_copy_done(&mut stream).await.unwrap();
        stream.write_all(&sync_msg()).await.unwrap();

        let mut frames = Vec::new();
        loop {
            let (tag, payload) = read_tagged_frame(&mut stream)
                .await
                .expect("read frame")
                .expect("connection open");
            let done = tag == b'Z';
            frames.push((tag, payload));
            if done {
                break;
            }
        }
        assert_eq!(
            error_code_or_empty(&frames),
            "57P03",
            "Extended COPY must fail with 57P03 when sync + dispatch exceeds one budget: {frames:?}"
        );
        let budgets = observed_budgets.lock().unwrap().clone();
        assert_eq!(
            budgets.len(),
            1,
            "expected one forwarded COPY dispatch: {budgets:?}"
        );
        assert!(
            budgets[0].0 <= Duration::from_millis(600)
                && budgets[0].1 <= Duration::from_millis(900),
            "forwarded COPY budgets must reflect time spent in catalog sync, got {budgets:?}"
        );

        // Recovery: once delay is cleared, a fresh Bind+Execute COPY succeeds.
        delay_ms.store(0, Ordering::SeqCst);
        cluster.follower_shared.configure_write_deadline(5_000);
        let mut recovery = Vec::new();
        recovery.extend_from_slice(&bind_msg("p_cp2", "cp", &[], &[], &[]));
        recovery.extend_from_slice(&execute_msg("p_cp2", 0));
        stream.write_all(&recovery).await.unwrap();
        assert_round_4_prefix(&mut stream, b"2G").await;
        send_copy_data(&mut stream, "2\n").await.unwrap();
        send_copy_done(&mut stream).await.unwrap();
        stream.write_all(&sync_msg()).await.unwrap();
        let (rows, err, cmd_tags) = read_query_results(&mut stream).await.unwrap();
        assert_eq!((rows, err, cmd_tags), (0, None, vec!["COPY 1".to_owned()]));

        cluster.shutdown().await;
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_7_simple_copy_propagates_deadline_across_sync_and_dispatch() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::Duration;

        let delay_ms = Arc::new(AtomicU64::new(0));
        let observed_budgets = Arc::new(std::sync::Mutex::new(Vec::<(Duration, Duration)>::new()));
        let handler_delay = Arc::clone(&delay_ms);
        let handler_observed = Arc::clone(&observed_budgets);

        let cluster = RaftFollowerPgwireCluster::start(move |leader| {
            Arc::new(move |envelope| {
                let leader = Arc::clone(&leader);
                let delay = handler_delay.load(Ordering::SeqCst);
                let observed = Arc::clone(&handler_observed);
                Box::pin(async move {
                    if delay > 0 && envelope.mode == opendb_consensus::forward::UnitMode::Commit {
                        let now = tokio::time::Instant::now();
                        observed.lock().unwrap().push((
                            envelope.submission_deadline.saturating_duration_since(now),
                            envelope.outcome_deadline.saturating_duration_since(now),
                        ));
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    leader.execute_forward_unit(envelope).await
                })
            })
        })
        .await;

        let mut leader_session = Session::open((*cluster.leader_shared).clone())
            .await
            .expect("leader session");
        leader_session
            .execute_sql("CREATE TABLE r7_simple_copy (id INT PRIMARY KEY)")
            .await
            .expect("create simple copy table");
        let base_wal = cluster
            .leader_shared
            .root_range()
            .wal_byte_len()
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while cluster.follower_root.wal_byte_len().await.unwrap() < base_wal {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("follower applied simple copy table");

        let (mut stream, _) = connect(cluster.follower_addr).await;

        // Pause follower apply and forward a write so this session has a
        // min_applied floor ahead of local publication.
        let apply = cluster.follower_peer.pause_fixture_apply().await;
        cluster.follower_shared.configure_write_deadline(500);
        assert_eq!(
            query(&mut stream, "INSERT INTO r7_simple_copy VALUES (1)")
                .await
                .unwrap(),
            (0, None)
        );

        // Configure D = 2000ms (S = 1500ms) and zero leader-retry. Release
        // follower apply after 750ms so catalog sync consumes ~750ms, leaving
        // ~750ms of S and ~1250ms of D. A 950ms leader delay fits a fresh
        // 1500ms S budget (pre-fix bug) while exceeding the remaining ~750ms S
        // budget and still replying before D expires.
        cluster.follower_shared.configure_write_deadline(2000);
        cluster.follower_shared.configure_not_leader_retry(0);
        delay_ms.store(950, Ordering::SeqCst);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(750)).await;
            drop(apply);
        });

        start_copy(&mut stream, "COPY r7_simple_copy FROM STDIN")
            .await
            .expect("simple COPY started after catalog sync");
        send_copy_data(&mut stream, "2\n").await.unwrap();
        send_copy_done(&mut stream).await.unwrap();
        let (_, error, cmd_tags) = read_query_results(&mut stream).await.unwrap();
        assert_eq!(
            error.as_deref(),
            Some("57P03"),
            "Simple COPY must fail with 57P03 when sync + dispatch exceeds one budget (tags={cmd_tags:?})"
        );
        assert!(cmd_tags.is_empty(), "unexpected tags: {cmd_tags:?}");
        let budgets = observed_budgets.lock().unwrap().clone();
        assert_eq!(
            budgets.len(),
            1,
            "expected one forwarded simple COPY dispatch: {budgets:?}"
        );
        assert!(
            budgets[0].0 <= Duration::from_millis(950)
                && budgets[0].1 <= Duration::from_millis(1450),
            "forwarded simple COPY budgets must reflect time spent in catalog sync, got {budgets:?}"
        );

        // Recovery: once delay is cleared, simple COPY succeeds.
        delay_ms.store(0, Ordering::SeqCst);
        cluster.follower_shared.configure_write_deadline(5_000);
        start_copy(&mut stream, "COPY r7_simple_copy FROM STDIN")
            .await
            .unwrap();
        send_copy_data(&mut stream, "2\n").await.unwrap();
        send_copy_done(&mut stream).await.unwrap();
        let (rows, err, cmd_tags) = read_query_results(&mut stream).await.unwrap();
        assert_eq!((rows, err, cmd_tags), (0, None, vec!["COPY 1".to_owned()]));

        cluster.shutdown().await;
    }

    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn round_4_forwarded_copy_refuses_a_recreated_target() {
        let schema = "CREATE TABLE imported (id INT PRIMARY KEY)";
        let (mut stream, leader, _leader_dir, _follower_dir) =
            forwarding_follower_fixture(&[schema]).await;
        start_copy(&mut stream, "COPY imported FROM STDIN")
            .await
            .unwrap();
        let shared = SharedDatabase::open_with_root_range(Arc::clone(&leader))
            .await
            .unwrap();
        let mut writer = Session::open(shared).await.unwrap();
        writer.execute_sql("DROP TABLE imported").await.unwrap();
        writer.execute_sql(schema).await.unwrap();
        send_copy_data(&mut stream, "1\n").await.unwrap();
        send_copy_done(&mut stream).await.unwrap();
        let (_, error, tags) = read_query_results(&mut stream).await.unwrap();
        assert_eq!(error.as_deref(), Some("55000"));
        assert!(tags.is_empty());
        assert_eq!(leader.replay().await.unwrap().len(), 4);
    }

    /// PR #90 review P1-1: prepared COPY FROM STDIN succeeds on a Raft leader
    /// inside an implicit pipeline AND rolls back if a later statement in the
    /// same pipeline fails before Sync.
    #[tokio::test]
    async fn extended_copy_runs_atomically_on_a_raft_backed_leader() {
        let (addr, _shared, server, _dir) = start_raft_leader().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE raft_copy (id INT PRIMARY KEY)").await;

        // 1. Standalone prepared COPY succeeds at Sync.
        let mut msg = Vec::new();
        msg.extend_from_slice(&parse_msg("cp", "COPY raft_copy FROM STDIN", &[]));
        msg.extend_from_slice(&bind_msg("", "cp", &[], &[], &[]));
        msg.extend_from_slice(&execute_msg("", 0));
        stream.write_all(&msg).await.expect("send copy");
        loop {
            let (tag, _) = read_tagged_frame(&mut stream)
                .await
                .expect("read")
                .expect("open");
            if tag == b'G' {
                break;
            }
        }
        send_copy_data(&mut stream, "1\n2\n")
            .await
            .expect("copy data");
        send_copy_done(&mut stream).await.expect("copy done");
        stream.write_all(&frame(b'S', &[])).await.expect("sync");
        let (rows, err, cmd_tags) = read_query_results(&mut stream).await.expect("copy result");
        assert_eq!((rows, err), (0, None));
        assert_eq!(cmd_tags, vec!["COPY 2".to_owned()]);
        assert_eq!(
            query(&mut stream, "SELECT * FROM raft_copy")
                .await
                .expect("select")
                .0,
            2
        );

        // 2. Prepared COPY followed by a failing INSERT before Sync rolls back
        // the COPY so row 3 never commits.
        let frames = roundtrip(
            &mut stream,
            vec![parse_msg("dup", "INSERT INTO raft_copy VALUES (1)", &[])],
        )
        .await;
        assert_eq!(tags(&frames), "1Z", "{frames:?}");

        let mut msg = Vec::new();
        msg.extend_from_slice(&bind_msg("p_cp", "cp", &[], &[], &[]));
        msg.extend_from_slice(&execute_msg("p_cp", 0));
        stream.write_all(&msg).await.expect("send second copy");
        loop {
            let (tag, _) = read_tagged_frame(&mut stream)
                .await
                .expect("read")
                .expect("open");
            if tag == b'G' {
                break;
            }
        }
        send_copy_data(&mut stream, "3\n").await.expect("copy data");
        send_copy_done(&mut stream).await.expect("copy done");
        let mut tail = Vec::new();
        tail.extend_from_slice(&bind_msg("p_dup", "dup", &[], &[], &[]));
        tail.extend_from_slice(&execute_msg("p_dup", 0));
        tail.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&tail).await.expect("send failing tail");
        let (_, err, cmd_tags) = read_query_results(&mut stream).await.expect("pipeline end");
        assert_eq!(cmd_tags, vec!["COPY 1".to_owned()]);
        assert_eq!(err.as_deref(), Some("23505"));
        assert_eq!(
            query(&mut stream, "SELECT * FROM raft_copy")
                .await
                .expect("select after rollback")
                .0,
            2,
            "COPY row 3 must roll back when a later statement in the same pipeline fails"
        );
        server.shutdown().await.expect("shutdown");
    }

    /// PR #90 review P1-2: row-limited Execute (PortalSuspended) and completed
    /// portals must survive until Sync on a Raft-backed leader instead of
    /// answering 34000 on the next Execute.
    #[tokio::test]
    async fn interleaved_portals_and_row_limited_execute_on_raft_leader() {
        let (addr, _shared, server, _dir) = start_raft_leader().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE raft_r (id INT PRIMARY KEY)").await;
        for id in 1..=5 {
            query(&mut stream, &format!("INSERT INTO raft_r VALUES ({id})"))
                .await
                .expect("insert");
        }

        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("all", "SELECT id FROM raft_r ORDER BY id", &[]),
                parse_msg(
                    "big",
                    "SELECT id FROM raft_r WHERE id > $1 ORDER BY id",
                    &[OID_INT4],
                ),
                bind_msg("p1", "all", &[], &[], &[]),
                bind_msg("p2", "big", &[1], &[some(&2_i32.to_be_bytes())], &[1]),
                execute_msg("p1", 2),
                execute_msg("p2", 1),
                execute_msg("p1", 2),
                execute_msg("p2", 10),
                execute_msg("p1", 2),
                // Completed portal stays alive until Sync and answers empty CommandComplete.
                execute_msg("p1", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1122DDsDsDDsDDCDCCZ", "{frames:?}");
        let ids: Vec<Vec<u8>> = rows_of(&frames)
            .into_iter()
            .map(|row| row[0].clone().expect("id"))
            .collect();
        let text = |n: &str| n.as_bytes().to_vec();
        let bin = |n: i64| n.to_be_bytes().to_vec();
        assert_eq!(
            ids,
            vec![
                text("1"),
                text("2"),
                bin(3),
                text("3"),
                text("4"),
                bin(4),
                bin(5),
                text("5")
            ]
        );
        let completes: Vec<String> = frames
            .iter()
            .filter(|(tag, _)| *tag == b'C')
            .map(|(_, p)| String::from_utf8_lossy(p).trim_end_matches('\0').to_owned())
            .collect();
        assert_eq!(completes, vec!["SELECT 2", "SELECT 1", "SELECT 0"]);
        let suspended = frames.iter().filter(|(tag, _)| *tag == b's').count();
        assert_eq!(suspended, 3);
        server.shutdown().await.expect("shutdown");
    }

    /// PR #90 review P2-2: end-to-end verification that a fatal 08007
    /// (OutcomeUnknown) at Sync on a Raft leader sends FATAL 08007, omits
    /// ReadyForQuery, and closes the connection before running any pipelined
    /// statement (design §3.6).
    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn sync_outcome_unknown_sends_fatal_and_closes_on_raft_leader() {
        use std::time::Duration;

        let (addr, shared, server, _dir) = start_raft_leader().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE sync_fatal (id INT PRIMARY KEY)").await;
        shared.configure_write_deadline(200);

        let mut pre_sync = Vec::new();
        pre_sync.extend_from_slice(&parse_msg("ins", "INSERT INTO sync_fatal VALUES (1)", &[]));
        pre_sync.extend_from_slice(&bind_msg("", "ins", &[], &[], &[]));
        pre_sync.extend_from_slice(&execute_msg("", 0));
        pre_sync.extend_from_slice(&frame(b'H', &[]));
        stream.write_all(&pre_sync).await.expect("send pre-sync");
        for expected_tag in [b'1', b'2', b'C'] {
            let (tag, _) = read_tagged_frame(&mut stream)
                .await
                .expect("read")
                .expect("open");
            assert_eq!(tag, expected_tag);
        }

        let apply = server.pause_fixture_apply().await;
        stream
            .write_all(&frame(b'S', &[]))
            .await
            .expect("send sync");
        send_simple_query(&mut stream, "SELECT 1")
            .await
            .expect("send pipelined select");

        let (tag, payload) =
            tokio::time::timeout(Duration::from_secs(5), read_tagged_frame(&mut stream))
                .await
                .expect("fatal error frame")
                .expect("read fatal")
                .expect("expected FATAL 08007");
        assert_eq!(tag, b'E');
        assert_eq!(error_message_severity(&payload), "FATAL");
        assert_eq!(error_message_code(&payload), "08007");

        let next = tokio::time::timeout(Duration::from_secs(5), read_tagged_frame(&mut stream))
            .await
            .expect("connection must close after FATAL");
        match next {
            Ok(None) => {}
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|io| io.kind() == std::io::ErrorKind::ConnectionReset) => {}
            other => panic!("expected closed connection with no ReadyForQuery, got {other:?}"),
        }

        drop(apply);
        server.shutdown().await.expect("shutdown");
    }

    /// PR #90 review P2-2: end-to-end verification that a fatal 08007
    /// (OutcomeUnknown) returned by the leader at Sync on a forwarding
    /// follower sends FATAL 08007, omits ReadyForQuery, and closes the
    /// connection before any pipelined statement runs (design §3.6).
    #[cfg(feature = "test-forward-auth")]
    #[tokio::test]
    async fn sync_outcome_unknown_sends_fatal_and_closes_on_forwarding_follower() {
        use crate::database::Database;
        use opendb_consensus::forward::{ForwardHandler, ForwardOutcome, ForwardServer, UnitMode};
        use opendb_consensus::root_range::RootRangeAuthority;
        use std::collections::{BTreeMap, HashSet};
        use std::time::Duration;

        let leader_dir = tempfile::tempdir().expect("leader dir");
        let follower_dir = tempfile::tempdir().expect("follower dir");
        let leader_root = RootRange::new(leader_dir.path());
        let leader_shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&leader_root))
                .await
                .expect("open leader"),
        );
        {
            let mut leader_db = Database::attach((*leader_shared).clone())
                .await
                .expect("attach leader");
            leader_db
                .execute(parse("CREATE TABLE fwd_sync_fatal (id INT PRIMARY KEY)").expect("parse"))
                .await
                .expect("create on leader");
        }
        let seed_root = RootRange::new(follower_dir.path());
        let seed_shared = SharedDatabase::open_with_root_range(Arc::clone(&seed_root))
            .await
            .expect("open seed");
        {
            let mut seed_db = Database::attach(seed_shared).await.expect("attach seed");
            seed_db
                .execute(parse("CREATE TABLE fwd_sync_fatal (id INT PRIMARY KEY)").expect("parse"))
                .await
                .expect("create on follower");
        }
        drop(seed_root);

        let follower_root = RootRange::new_with_authority(
            follower_dir.path(),
            RootRangeAuthority::follower(0, Some("127.0.0.1:7000".to_owned())),
        );
        let handler_shared = Arc::clone(&leader_shared);
        let handler: ForwardHandler = Arc::new(move |envelope| {
            let shared = Arc::clone(&handler_shared);
            Box::pin(async move {
                if envelope.mode == UnitMode::Commit {
                    return ForwardOutcome::Unknown {
                        message: "leader commit outcome unknown".to_owned(),
                    };
                }
                shared.execute_forward_unit(envelope).await
            })
        });
        let forward_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind forward");
        let forward_addr = forward_listener.local_addr().expect("forward addr");
        let forward_server = Arc::new(ForwardServer::new(
            0,
            HashSet::from([0_u64, 1_u64]),
            handler,
            Duration::from_secs(10),
        ));
        tokio::spawn(async move {
            let _ = forward_server.serve_on(forward_listener).await;
        });

        let follower_shared = SharedDatabase::open_with_root_range(Arc::clone(&follower_root))
            .await
            .expect("open follower");
        follower_shared
            .configure_test_forwarding(1, BTreeMap::from([(0_u64, forward_addr.to_string())]));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pgwire");
        let addr = listener.local_addr().expect("pgwire addr");
        let shared = Arc::new(follower_shared);
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });

        let (mut stream, _state) = connect(addr).await;
        let mut msg = Vec::new();
        msg.extend_from_slice(&parse_msg(
            "ins",
            "INSERT INTO fwd_sync_fatal VALUES (1)",
            &[],
        ));
        msg.extend_from_slice(&bind_msg("", "ins", &[], &[], &[]));
        msg.extend_from_slice(&execute_msg("", 0));
        msg.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&msg).await.expect("send pipeline");
        send_simple_query(&mut stream, "SELECT 1")
            .await
            .expect("send pipelined select");

        for expected_tag in [b'1', b'2', b'C'] {
            let (tag, _) = read_tagged_frame(&mut stream)
                .await
                .expect("read")
                .expect("open");
            assert_eq!(tag, expected_tag);
        }
        let (tag, payload) =
            tokio::time::timeout(Duration::from_secs(5), read_tagged_frame(&mut stream))
                .await
                .expect("fatal error frame")
                .expect("read fatal")
                .expect("expected FATAL 08007");
        assert_eq!(tag, b'E');
        assert_eq!(error_message_severity(&payload), "FATAL");
        assert_eq!(error_message_code(&payload), "08007");

        let next = tokio::time::timeout(Duration::from_secs(5), read_tagged_frame(&mut stream))
            .await
            .expect("connection must close after FATAL");
        match next {
            Ok(None) => {}
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|io| io.kind() == std::io::ErrorKind::ConnectionReset) => {}
            other => panic!("expected closed connection with no ReadyForQuery, got {other:?}"),
        }
    }

    /// B.4 (ODB-TXN-03) top risk: the pgwire connection refactor must not leak
    /// transaction state across sessions. Two real connections open their
    /// transactions concurrently and only the committed row survives.
    #[tokio::test]
    async fn concurrent_connections_keep_independent_transactions() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        root_range
            .ensure_bootstrapped()
            .await
            .expect("bootstrap root range");
        let shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&root_range))
                .await
                .expect("open shared database"),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("listener addr");
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });

        let (mut first, _first_state) = connect(addr).await;
        let (mut second, _second_state) = connect(addr).await;

        assert_eq!(
            query(
                &mut first,
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"
            )
            .await
            .expect("create table"),
            (0, None)
        );

        assert_eq!(
            query(&mut first, "BEGIN").await.expect("first begin"),
            (0, None),
            "the first connection must be able to open a transaction"
        );
        assert_eq!(
            query(&mut second, "BEGIN").await.expect("second begin"),
            (0, None),
            "a second connection must not see the first one's open transaction \
             (pre-B.4 this failed with 42601 'a transaction is already open')"
        );

        assert_eq!(
            query(&mut first, "INSERT INTO accounts VALUES (1, 'Ada')")
                .await
                .expect("first insert"),
            (0, None)
        );
        assert_eq!(
            query(&mut second, "INSERT INTO accounts VALUES (2, 'Grace')")
                .await
                .expect("second insert"),
            (0, None)
        );

        // The second connection rolls back while the first one is still open:
        // its own buffered row goes away and the first one's transaction is
        // left untouched.
        assert_eq!(
            query(&mut second, "ROLLBACK").await.expect("rollback"),
            (0, None)
        );
        assert_eq!(
            query(&mut first, "COMMIT").await.expect("first commit"),
            (0, None),
            "ROLLBACK on another connection must not abort this transaction"
        );

        let (mut observer, _observer_state) = connect(addr).await;
        assert_eq!(
            query(&mut observer, "SELECT * FROM accounts WHERE id = 2")
                .await
                .expect("read rolled back row"),
            (0, None),
            "the rolled-back row must not be visible"
        );
        assert_eq!(
            query(&mut observer, "SELECT * FROM accounts WHERE id = 1")
                .await
                .expect("read committed row"),
            (1, None),
            "the committed row must be visible"
        );
        assert_eq!(
            query(&mut observer, "BEGIN").await.expect("observer begin"),
            (0, None),
            "a fresh connection opens its own transaction"
        );
    }

    /// ODB-SQL-23: INSERT ... SELECT over generate_series end to end —
    /// command tag, duplicate-key SQLSTATE, width-mismatch SQLSTATE, and
    /// atomicity (the failed batch writes nothing).
    #[tokio::test]
    async fn insert_select_from_generate_series_end_to_end() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        root_range
            .ensure_bootstrapped()
            .await
            .expect("bootstrap root range");
        let shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&root_range))
                .await
                .expect("open shared database"),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("listener addr");
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });

        let (mut client, _state) = connect(addr).await;
        assert_eq!(
            query(
                &mut client,
                "CREATE TABLE nums (id INT PRIMARY KEY, label TEXT)"
            )
            .await
            .expect("create table"),
            (0, None)
        );
        assert_eq!(
            query_command_tag(
                &mut client,
                "INSERT INTO nums (id, label) SELECT n, 'v' FROM generate_series(1, 3) AS g(n)",
            )
            .await
            .expect("insert select"),
            Some("INSERT 0 3".to_owned())
        );
        assert_eq!(
            query(&mut client, "SELECT * FROM nums ORDER BY id")
                .await
                .expect("select back"),
            (3, None)
        );
        assert_eq!(
            query(&mut client, "SELECT * FROM generate_series(1, 4) AS g(n)")
                .await
                .expect("series select"),
            (4, None)
        );
        assert_eq!(
            query(
                &mut client,
                "INSERT INTO nums (id, label) SELECT n, 'v' FROM generate_series(1, 3) AS g(n)",
            )
            .await
            .expect("duplicate insert select"),
            (0, Some("23505".to_owned()))
        );
        assert_eq!(
            query(&mut client, "SELECT * FROM nums")
                .await
                .expect("select after failed batch"),
            (3, None),
            "the failed batch must not change the table"
        );
        assert_eq!(
            query(&mut client, "INSERT INTO nums (id, label) SELECT 1")
                .await
                .expect("width mismatch"),
            (0, Some("42601".to_owned()))
        );
        for (sql, count) in [
            ("INSERT INTO nums SELECT 4.0 RETURNING id", 1),
            (
                "INSERT INTO nums SELECT * FROM generate_series(1, 0) RETURNING id",
                0,
            ),
        ] {
            assert_eq!(
                query_with_tag(&mut client, sql).await.expect("returning"),
                (count, None, Some(format!("INSERT 0 {count}")))
            );
        }
        for (sql, code) in [
            ("INSERT INTO nums SELECT 9223372036854775808", "22003"),
            ("SELECT wrong.n FROM generate_series(1, 3) AS g(n)", "42P01"),
            (
                "SELECT g.missing FROM generate_series(1, 3) AS g(n)",
                "42703",
            ),
            ("INSERT INTO nums (id, id) SELECT 5, 6", "42701"),
        ] {
            assert_eq!(
                query(&mut client, sql).await.expect("SQLSTATE"),
                (0, Some(code.to_owned())),
                "{sql}"
            );
        }
    }

    /// A connection that disappears mid-transaction must not leave its buffer
    /// behind: the next connection starts with no open transaction at all.
    #[tokio::test]
    async fn dropped_connection_mid_transaction_does_not_leak_state() {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        root_range
            .ensure_bootstrapped()
            .await
            .expect("bootstrap root range");
        let shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&root_range))
                .await
                .expect("open shared database"),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("listener addr");
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });

        let (mut setup, _setup_state) = connect(addr).await;
        assert_eq!(
            query(
                &mut setup,
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"
            )
            .await
            .expect("create table"),
            (0, None)
        );

        let (mut abandoned, _abandoned_state) = connect(addr).await;
        assert_eq!(
            query(&mut abandoned, "BEGIN").await.expect("begin"),
            (0, None)
        );
        assert_eq!(
            query(&mut abandoned, "INSERT INTO accounts VALUES (1, 'Ada')")
                .await
                .expect("insert"),
            (0, None)
        );
        drop(abandoned);

        let (mut observer, _observer_state) = connect(addr).await;
        assert_eq!(
            query(&mut observer, "BEGIN").await.expect("observer begin"),
            (0, None),
            "the abandoned connection's buffer must not survive it"
        );
        assert_eq!(
            query(&mut observer, "INSERT INTO accounts VALUES (2, 'Grace')")
                .await
                .expect("observer insert"),
            (0, None)
        );
        assert_eq!(
            query(&mut observer, "COMMIT")
                .await
                .expect("observer commit"),
            (0, None)
        );

        let (mut reader, _reader_state) = connect(addr).await;
        assert_eq!(
            query(&mut reader, "SELECT * FROM accounts WHERE id = 1")
                .await
                .expect("read abandoned row"),
            (0, None),
            "the abandoned transaction's row must never reach storage"
        );
        assert_eq!(
            query(&mut reader, "SELECT * FROM accounts WHERE id = 2")
                .await
                .expect("read committed row"),
            (1, None)
        );
    }

    /// P1-3 — `c = 8` real connections released together on a barrier, half
    /// autocommit and half BEGIN/INSERT/COMMIT. Every row must land exactly
    /// once and no connection may fail on a tx id collision.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_connections_commit_without_tx_id_collisions() {
        const CONNECTIONS: i64 = 8;
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        root_range
            .ensure_bootstrapped()
            .await
            .expect("bootstrap root range");
        let shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&root_range))
                .await
                .expect("open shared database"),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("listener addr");
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });

        let (mut setup, _setup_state) = connect(addr).await;
        assert_eq!(
            query(
                &mut setup,
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"
            )
            .await
            .expect("create table"),
            (0, None)
        );

        let barrier = Arc::new(tokio::sync::Barrier::new(CONNECTIONS as usize));
        let mut handles = Vec::new();
        for id in 0..CONNECTIONS {
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let (mut stream, _state) = connect(addr).await;
                barrier.wait().await;
                if id % 2 == 0 {
                    let result = query(
                        &mut stream,
                        &format!("INSERT INTO accounts VALUES ({id}, 'auto{id}')"),
                    )
                    .await;
                    assert_eq!(result.expect("autocommit insert"), (0, None));
                } else {
                    for sql in [
                        "BEGIN".to_owned(),
                        format!("INSERT INTO accounts VALUES ({id}, 'txn{id}')"),
                        "COMMIT".to_owned(),
                    ] {
                        assert_eq!(
                            query(&mut stream, &sql).await.expect(&sql),
                            (0, None),
                            "statement {sql} must succeed on connection {id}"
                        );
                    }
                }
            }));
        }
        for handle in handles {
            handle.await.expect("join concurrent connection");
        }

        let (mut observer, _observer_state) = connect(addr).await;
        assert_eq!(
            query(&mut observer, "SELECT * FROM accounts")
                .await
                .expect("read all committed rows"),
            (CONNECTIONS as usize, None),
            "every concurrent connection must commit exactly one row"
        );
    }

    // ---- extended protocol: hand-built messages -------------------------

    type Frames = Vec<(u8, Vec<u8>)>;

    /// Boots one ephemeral pgwire server over a fresh root range. The returned
    /// temp dir keeps the durable files alive for the whole test.
    async fn start_server() -> (SocketAddr, tempfile::TempDir) {
        start_server_with_limits(CopyLimits::default()).await
    }

    async fn start_server_with_limits(limits: CopyLimits) -> (SocketAddr, tempfile::TempDir) {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        root_range
            .ensure_bootstrapped()
            .await
            .expect("bootstrap root range");
        let shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&root_range))
                .await
                .expect("open shared database"),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("listener addr");
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                limits,
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });
        (addr, temp_dir)
    }

    fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&(payload.len() as i32 + 4).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    fn cstr(out: &mut Vec<u8>, text: &str) {
        out.extend_from_slice(text.as_bytes());
        out.push(0);
    }

    pub(crate) fn parse_msg(name: &str, sql: &str, oids: &[i32]) -> Vec<u8> {
        let mut p = Vec::new();
        cstr(&mut p, name);
        cstr(&mut p, sql);
        p.extend_from_slice(&(oids.len() as u16).to_be_bytes());
        for oid in oids {
            p.extend_from_slice(&oid.to_be_bytes());
        }
        frame(b'P', &p)
    }

    pub(crate) fn bind_msg(
        portal: &str,
        statement: &str,
        formats: &[u16],
        values: &[Option<Vec<u8>>],
        result_formats: &[u16],
    ) -> Vec<u8> {
        let mut p = Vec::new();
        cstr(&mut p, portal);
        cstr(&mut p, statement);
        p.extend_from_slice(&(formats.len() as u16).to_be_bytes());
        for f in formats {
            p.extend_from_slice(&f.to_be_bytes());
        }
        p.extend_from_slice(&(values.len() as u16).to_be_bytes());
        for value in values {
            match value {
                None => p.extend_from_slice(&(-1_i32).to_be_bytes()),
                Some(bytes) => {
                    p.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    p.extend_from_slice(bytes);
                }
            }
        }
        p.extend_from_slice(&(result_formats.len() as u16).to_be_bytes());
        for f in result_formats {
            p.extend_from_slice(&f.to_be_bytes());
        }
        frame(b'B', &p)
    }

    pub(crate) fn execute_msg(portal: &str, max_rows: i32) -> Vec<u8> {
        let mut p = Vec::new();
        cstr(&mut p, portal);
        p.extend_from_slice(&max_rows.to_be_bytes());
        frame(b'E', &p)
    }

    fn close_msg(kind: u8, name: &str) -> Vec<u8> {
        let mut p = vec![kind];
        cstr(&mut p, name);
        frame(b'C', &p)
    }

    pub(crate) fn sync_msg() -> Vec<u8> {
        frame(b'S', &[])
    }

    /// Sends the messages, then reads every frame up to and including the
    /// ReadyForQuery that answers the trailing Sync.
    async fn roundtrip(stream: &mut TcpStream, messages: Vec<Vec<u8>>) -> Frames {
        let mut bytes: Vec<u8> = messages.concat();
        bytes.extend_from_slice(&sync_msg());
        stream.write_all(&bytes).await.expect("write messages");
        let mut frames = Vec::new();
        loop {
            let (tag, payload) = read_tagged_frame(stream)
                .await
                .expect("read frame")
                .expect("connection open");
            let done = tag == b'Z';
            frames.push((tag, payload));
            if done {
                return frames;
            }
        }
    }

    fn tags(frames: &Frames) -> String {
        frames.iter().map(|(tag, _)| *tag as char).collect()
    }

    /// Splits a DataRow into its raw field bytes (None = SQL NULL).
    fn data_row_fields(payload: &[u8]) -> Vec<Option<Vec<u8>>> {
        let mut cursor = 0usize;
        let count = read_u16_at(payload, &mut cursor).expect("column count");
        (0..count)
            .map(|_| {
                let len = read_i32_at(payload, &mut cursor).expect("field length");
                if len < 0 {
                    None
                } else {
                    let field = payload[cursor..cursor + len as usize].to_vec();
                    cursor += len as usize;
                    Some(field)
                }
            })
            .collect()
    }

    fn rows_of(frames: &Frames) -> Vec<Vec<Option<Vec<u8>>>> {
        frames
            .iter()
            .filter(|(tag, _)| *tag == b'D')
            .map(|(_, payload)| data_row_fields(payload))
            .collect()
    }

    /// Format codes announced by the RowDescription frame.
    fn row_description_formats(frames: &Frames) -> Vec<i16> {
        let (_, payload) = frames
            .iter()
            .find(|(tag, _)| *tag == b'T')
            .expect("row description");
        let mut cursor = 0usize;
        let count = read_u16_at(payload, &mut cursor).expect("column count");
        (0..count)
            .map(|_| {
                read_cstring_from(payload, &mut cursor).expect("name");
                cursor += 4 + 2 + 4 + 2 + 4;
                let format = i16::from_be_bytes([payload[cursor], payload[cursor + 1]]);
                cursor += 2;
                format
            })
            .collect()
    }

    fn error_code(frames: &Frames) -> String {
        let (_, payload) = frames
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .expect("error response");
        error_message_code(payload)
    }

    fn frame_error_field(frames: &Frames, wanted: u8) -> Option<String> {
        frames
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .and_then(|(_, payload)| error_field(payload, wanted))
    }

    fn some(bytes: &[u8]) -> Option<Vec<u8>> {
        Some(bytes.to_vec())
    }

    #[test]
    fn binary_values_decode_for_every_supported_type() {
        let render = |bytes: &[u8], oid| render_binary_value(bytes, oid).expect("decode");
        assert_eq!(render(&(-7_i16).to_be_bytes(), OID_INT2), "-7");
        assert_eq!(render(&70_000_i32.to_be_bytes(), OID_INT4), "70000");
        assert_eq!(
            render(&(-5_000_000_000_i64).to_be_bytes(), OID_INT8),
            "-5000000000"
        );
        assert_eq!(render(&1.5_f32.to_be_bytes(), OID_FLOAT4), "1.5");
        assert_eq!(render(&2.0_f64.to_be_bytes(), OID_FLOAT8), "2.0");
        assert_eq!(render(&f64::NAN.to_be_bytes(), OID_FLOAT8), "'NaN'");
        assert_eq!(render(&[1], OID_BOOL), "true");
        assert_eq!(render(&[0], OID_BOOL), "false");
        assert_eq!(render("it's".as_bytes(), OID_TEXT), "'it''s'");
        assert_eq!(render("123".as_bytes(), OID_TEXT), "'123'");
        assert_eq!(render(&[0xde, 0xad, 0x00], OID_BYTEA), "'\\xdead00'");
        let uuid: [u8; 16] = [
            0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
            0x00, 0x00,
        ];
        assert_eq!(
            render(&uuid, OID_UUID),
            "'550e8400-e29b-41d4-a716-446655440000'"
        );
        // PostgreSQL epoch (2000-01-01) plus one second.
        assert_eq!(
            render(&1_000_000_i64.to_be_bytes(), OID_TIMESTAMP),
            "'2000-01-01 00:00:01.000000'"
        );
        let mut jsonb = vec![1_u8];
        jsonb.extend_from_slice(br#"{"a":1}"#);
        assert_eq!(render(&jsonb, OID_JSONB), r#"'{"a":1}'::jsonb"#);
        assert_eq!(render("caf\u{e9}".as_bytes(), OID_TEXT), "'caf\u{e9}'");
    }

    #[test]
    fn malformed_binary_values_are_rejected_with_sqlstate() {
        let code = |bytes: &[u8], oid| {
            let error = render_binary_value(bytes, oid).expect_err("must fail");
            error
                .downcast_ref::<ProtocolError>()
                .expect("protocol error")
                .code
        };
        assert_eq!(code(&[0, 1, 2], OID_INT4), "22P03");
        assert_eq!(code(&[1, 2], OID_UUID), "22P03");
        assert_eq!(code(&[2, b'{', b'}'], OID_JSONB), "22P03");
        assert_eq!(code(&[0xff, 0xfe], OID_TEXT), "22P03");
        assert_eq!(code(&[0], 1700), "0A000");
    }

    #[tokio::test]
    async fn binary_parameters_and_results_round_trip() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        assert_eq!(
            query(
                &mut stream,
                "CREATE TABLE typed (id INT PRIMARY KEY, a INT, f FLOAT8, b BOOL, s TEXT, \
                 ts TIMESTAMP, j JSONB, u TEXT, y TEXT)"
            )
            .await
            .expect("create"),
            (0, None)
        );

        let uuid: [u8; 16] = [0xab; 16];
        let mut jsonb = vec![1_u8];
        jsonb.extend_from_slice(br#"{"k":[1,2]}"#);
        let oids = [
            OID_INT2,
            OID_INT4,
            OID_FLOAT8,
            OID_BOOL,
            OID_TEXT,
            OID_TIMESTAMP,
            OID_JSONB,
            OID_UUID,
            OID_BYTEA,
        ];
        let values = vec![
            some(&3_i16.to_be_bytes()),
            some(&(-42_i32).to_be_bytes()),
            some(&2.5_f64.to_be_bytes()),
            some(&[1]),
            some("hello".as_bytes()),
            some(&86_400_000_000_i64.to_be_bytes()),
            some(&jsonb),
            some(&uuid),
            some(&[0x01, 0xff]),
        ];
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "ins",
                    "INSERT INTO typed VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                    &oids,
                ),
                bind_msg("", "ins", &[1], &values, &[]),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12CZ", "insert must succeed: {frames:?}");

        // Read back as text first, then every column in binary.
        let select = parse_msg("sel", "SELECT * FROM typed WHERE id = $1", &[OID_INT4]);
        let frames = roundtrip(
            &mut stream,
            vec![
                select,
                bind_msg("", "sel", &[1], &[some(&3_i32.to_be_bytes())], &[0]),
                execute_msg("", 0),
            ],
        )
        .await;
        let text_row = &rows_of(&frames)[0];
        assert_eq!(text_row[4].as_deref(), Some("hello".as_bytes()));
        assert_eq!(
            text_row[7].as_deref(),
            Some(b"abababab-abab-abab-abab-abababababab".as_slice())
        );
        assert_eq!(text_row[8].as_deref(), Some(b"\\x01ff".as_slice()));

        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg("b", "sel", &[1], &[some(&3_i32.to_be_bytes())], &[1]),
                describe_msg(b'P', "b"),
                execute_msg("b", 0),
            ],
        )
        .await;
        assert_eq!(row_description_formats(&frames), vec![1; 9]);
        let row = &rows_of(&frames)[0];
        assert_eq!(row[0].as_deref(), Some(3_i64.to_be_bytes().as_slice()));
        assert_eq!(row[1].as_deref(), Some((-42_i64).to_be_bytes().as_slice()));
        assert_eq!(row[2].as_deref(), Some(2.5_f64.to_be_bytes().as_slice()));
        assert_eq!(row[3].as_deref(), Some([1_u8].as_slice()));
        assert_eq!(row[4].as_deref(), Some("hello".as_bytes()));
        // The binary timestamp is relative to the 2000-01-01 PostgreSQL epoch:
        // it round-trips the value sent in Bind (one day after that epoch).
        assert_eq!(
            row[5].as_deref(),
            Some(86_400_000_000_i64.to_be_bytes().as_slice())
        );
        let mut expected_json = vec![1_u8];
        expected_json.extend_from_slice(br#"{"k":[1,2]}"#);
        assert_eq!(row[6].as_deref(), Some(expected_json.as_slice()));
    }

    #[tokio::test]
    async fn mixed_text_and_binary_parameter_formats() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        query(
            &mut stream,
            "CREATE TABLE m (id INT PRIMARY KEY, name TEXT, score INT)",
        )
        .await
        .expect("create");
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "ins",
                    "INSERT INTO m VALUES ($1, $2, $3)",
                    &[OID_INT4, OID_TEXT, OID_INT8],
                ),
                // id binary, name text, score binary.
                bind_msg(
                    "",
                    "ins",
                    &[1, 0, 1],
                    &[
                        some(&9_i32.to_be_bytes()),
                        some(b"Ada"),
                        some(&77_i64.to_be_bytes()),
                    ],
                    &[],
                ),
                execute_msg("", 0),
                // id text, name text, score text (a single format code applies to all).
                bind_msg(
                    "",
                    "ins",
                    &[0],
                    &[some(b"10"), some(b"Grace"), some(b"88")],
                    &[],
                ),
                execute_msg("", 0),
                // Format count that matches neither 0, 1 nor the parameter count.
                bind_msg(
                    "",
                    "ins",
                    &[0, 1],
                    &[some(b"1"), some(b"x"), some(b"2")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1".to_owned() + "2C2CEZ");
        assert_eq!(error_code(&frames), "08P01");

        // The failing Bind rolled the whole pipeline back, earlier inserts included.
        let (rows, error) = query(&mut stream, "SELECT * FROM m").await.expect("select");
        assert_eq!((rows, error), (0, None));
    }

    #[tokio::test]
    async fn interleaved_portals_and_row_limited_execute() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        query(&mut stream, "CREATE TABLE r (id INT PRIMARY KEY, v TEXT)")
            .await
            .expect("create");
        for id in 1..=5 {
            query(
                &mut stream,
                &format!("INSERT INTO r VALUES ({id}, 'v{id}')"),
            )
            .await
            .expect("insert");
        }

        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("all", "SELECT id FROM r ORDER BY id", &[]),
                parse_msg(
                    "big",
                    "SELECT id FROM r WHERE id > $1 ORDER BY id",
                    &[OID_INT4],
                ),
                bind_msg("p1", "all", &[], &[], &[]),
                bind_msg("p2", "big", &[1], &[some(&2_i32.to_be_bytes())], &[1]),
                execute_msg("p1", 2),
                execute_msg("p2", 1),
                execute_msg("p1", 2),
                execute_msg("p2", 10),
                execute_msg("p1", 2),
            ],
        )
        .await;
        // Parse x2, Bind x2, then per Execute: D.. (s | C); Execute never sends T.
        assert_eq!(tags(&frames), "1122DDsDsDDsDDCDCZ");
        let ids: Vec<Vec<u8>> = rows_of(&frames)
            .into_iter()
            .map(|row| row[0].clone().expect("id"))
            .collect();
        let text = |n: &str| n.as_bytes().to_vec();
        let bin = |n: i64| n.to_be_bytes().to_vec();
        assert_eq!(
            ids,
            vec![
                text("1"),
                text("2"),
                bin(3),
                text("3"),
                text("4"),
                bin(4),
                bin(5),
                text("5")
            ]
        );
        let completes: Vec<String> = frames
            .iter()
            .filter(|(tag, _)| *tag == b'C')
            .map(|(_, p)| String::from_utf8_lossy(p).trim_end_matches('\0').to_owned())
            .collect();
        assert_eq!(completes, vec!["SELECT 2", "SELECT 1"]);
        let suspended = frames.iter().filter(|(tag, _)| *tag == b's').count();
        assert_eq!(suspended, 3);
    }

    #[tokio::test]
    async fn close_statement_and_portal() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s1", "SELECT 1", &[]),
                parse_msg("s2", "SELECT 2", &[]),
                bind_msg("p1", "s1", &[], &[], &[]),
                bind_msg("p2", "s2", &[], &[], &[]),
                close_msg(b'P', "p1"),
                close_msg(b'S', "s1"),
                // The other statement and portal are untouched.
                execute_msg("p2", 0),
                // Closing something that does not exist is not an error.
                close_msg(b'S', "nope"),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1122 33DC3Z".replace(' ', ""));

        let frames = roundtrip(&mut stream, vec![execute_msg("p1", 0)]).await;
        assert_eq!(error_code(&frames), "34000");
        let frames = roundtrip(&mut stream, vec![bind_msg("p3", "s1", &[], &[], &[])]).await;
        assert_eq!(error_code(&frames), "26000");
        // Duplicate named statements and portals are refused (portals live
        // only until Sync, so the second Bind shares the first one's pipeline).
        let frames = roundtrip(&mut stream, vec![parse_msg("s2", "SELECT 3", &[])]).await;
        assert_eq!(error_code(&frames), "42P05");
        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg("p3", "s2", &[], &[], &[]),
                bind_msg("p3", "s2", &[], &[], &[]),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "2EZ");
        assert_eq!(error_code(&frames), "42P03");
    }

    #[tokio::test]
    async fn error_discards_messages_until_sync() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        query(&mut stream, "CREATE TABLE e (id INT PRIMARY KEY)")
            .await
            .expect("create");

        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("ok", "INSERT INTO e VALUES (1)", &[]),
                // Fails: unknown statement. Everything after it is skipped.
                bind_msg("", "missing", &[], &[], &[]),
                parse_msg("skipped", "INSERT INTO e VALUES (2)", &[]),
                bind_msg("", "ok", &[], &[], &[]),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1EZ");
        assert_eq!(error_code(&frames), "26000");

        // Nothing after the failure ran, and the session is usable again.
        let frames = roundtrip(
            &mut stream,
            vec![bind_msg("", "skipped", &[], &[], &[]), execute_msg("", 0)],
        )
        .await;
        assert_eq!(error_code(&frames), "26000", "skipped Parse must not exist");
        assert_eq!(
            query(&mut stream, "SELECT * FROM e").await.expect("select"),
            (0, None)
        );

        let frames = roundtrip(
            &mut stream,
            vec![bind_msg("", "ok", &[], &[], &[]), execute_msg("", 0)],
        )
        .await;
        assert_eq!(tags(&frames), "2CZ");

        // A SQL error raised by Execute also skips to Sync.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("dup", "INSERT INTO e VALUES (1)", &[]),
                bind_msg("", "dup", &[], &[], &[]),
                execute_msg("", 0),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12EZ", "{frames:?}");
        assert_eq!(
            query(&mut stream, "SELECT * FROM e").await.expect("select"),
            (1, None)
        );
    }

    // ---- review round (ChatGPT): regressions ---------------------------

    fn describe_msg(kind: u8, name: &str) -> Vec<u8> {
        let mut p = vec![kind];
        cstr(&mut p, name);
        frame(b'D', &p)
    }

    fn query_msg(sql: &str) -> Vec<u8> {
        let mut p = Vec::new();
        cstr(&mut p, sql);
        frame(b'Q', &p)
    }

    /// Simple Query returning the ReadyForQuery status byte and the SQLSTATE.
    async fn query_status(stream: &mut TcpStream, sql: &str) -> (u8, Option<String>, usize) {
        stream.write_all(&query_msg(sql)).await.expect("write");
        let mut error = None;
        let mut rows = 0;
        loop {
            let (tag, payload) = read_tagged_frame(stream)
                .await
                .expect("read")
                .expect("open");
            match tag {
                b'E' => error = Some(error_message_code(&payload)),
                b'D' => rows += 1,
                b'Z' => return (payload[0], error, rows),
                _ => {}
            }
        }
    }

    fn completes(frames: &Frames) -> Vec<String> {
        frames
            .iter()
            .filter(|(tag, _)| *tag == b'C')
            .map(|(_, p)| String::from_utf8_lossy(p).trim_end_matches('\0').to_owned())
            .collect()
    }

    fn text_bind(portal: &str, statement: &str, values: &[&[u8]]) -> Vec<u8> {
        let values: Vec<Option<Vec<u8>>> = values.iter().map(|v| Some(v.to_vec())).collect();
        bind_msg(portal, statement, &[0], &values, &[])
    }

    async fn table(stream: &mut TcpStream, ddl: &str) {
        query(stream, ddl).await.expect("create");
    }

    #[test]
    fn placeholder_scanner_skips_comments_quotes_and_rejects_unterminated() {
        let indexes = |sql: &str| -> Vec<usize> {
            scan_placeholders(sql)
                .expect("scan")
                .iter()
                .map(|p| p.index)
                .collect()
        };
        assert_eq!(indexes("SELECT $1, $2"), vec![1, 2]);
        assert_eq!(
            indexes("SELECT '$1' -- $2\n, $3 /* $4 /* $5 */ */"),
            vec![3]
        );
        assert_eq!(
            indexes("SELECT \"a$1\", $$ $2 $$, $tag$ $3 $tag$, $4"),
            vec![4]
        );
        for bad in [
            "SELECT 'open",
            "SELECT /* open",
            "SELECT \"open",
            "SELECT $$open",
        ] {
            let error = scan_placeholders(bad).expect_err(bad);
            assert_eq!(
                error.downcast_ref::<ProtocolError>().expect("pe").code,
                "42601"
            );
        }
        let zero = scan_placeholders("SELECT $0").expect_err("$0");
        assert_eq!(
            zero.downcast_ref::<ProtocolError>().expect("pe").code,
            "42P02"
        );
    }

    /// Review P2-1: the projection scanner reads the text the way the parser
    /// does, so a comment or a dollar quote never ends the projection early nor
    /// turns a bare parameter into an expression.
    #[test]
    fn projection_scanner_splits_where_the_parser_splits() {
        let params = select_list_params;
        assert_eq!(params("SELECT $1 -- from x\nFROM t"), vec![Some(1)]);
        assert_eq!(params("SELECT $1 /* FROM x */ FROM t"), vec![Some(1)]);
        // PostgreSQL nests block comments: the inner `*/` closes nothing.
        assert_eq!(
            params("SELECT $1 /* /* note */ still a comment */ FROM t"),
            vec![Some(1)]
        );
        // A comment separates the parameter from its alias.
        assert_eq!(params("SELECT $1 /* a */ AS n FROM t"), vec![Some(1)]);
        // A dollar-quoted body hides its `FROM` and its commas too.
        assert_eq!(
            params("SELECT $$FROM t, x$$ AS s, $1 FROM t"),
            vec![None, Some(1)]
        );
        // An expression is not a bare parameter, comments or not.
        assert_eq!(params("SELECT $1 || 'x' /* c */ FROM t"), vec![None]);
    }

    #[test]
    fn substitution_skips_comments_and_never_fuses_signs() {
        let values = vec![Some(b"-5".to_vec())];
        let out = substitute_parameters("SELECT 1-$1 -- $1\n", &values, &[0], &[], &[])
            .expect("substitute");
        assert_eq!(out, "SELECT 1- -5 -- $1\n");
    }

    #[test]
    fn expansion_is_bounded() {
        let sql = "$1 ".repeat(8);
        let big = vec![Some(vec![b'a'; 700 * 1024])];
        let error =
            substitute_parameters(&sql, &big, &[0], &[OID_TEXT], &[OID_TEXT]).expect_err("budget");
        assert_eq!(
            error.downcast_ref::<ProtocolError>().expect("pe").code,
            "54000"
        );
    }

    #[tokio::test]
    async fn repeated_placeholders_cannot_expand_past_the_budget() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("big", &"SELECT $1 ".repeat(8), &[OID_TEXT]),
                text_bind("", "big", &[&vec![b'a'; 700 * 1024]]),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1EZ");
        assert_eq!(error_code(&frames), "54000");
    }

    #[tokio::test]
    async fn statement_and_portal_counts_are_capped() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let mut messages: Vec<Vec<u8>> = (0..=MAX_PREPARED_STATEMENTS)
            .map(|n| parse_msg(&format!("s{n}"), "SELECT 1", &[]))
            .collect();
        let frames = roundtrip(&mut stream, std::mem::take(&mut messages)).await;
        assert_eq!(error_code(&frames), "54000");
        assert_eq!(
            frames.iter().filter(|(t, _)| *t == b'1').count(),
            MAX_PREPARED_STATEMENTS
        );

        let mut messages = vec![parse_msg("one", "SELECT 1", &[])];
        messages
            .extend((0..=MAX_PORTALS).map(|n| bind_msg(&format!("p{n}"), "one", &[], &[], &[])));
        let frames = roundtrip(&mut stream, messages).await;
        assert_eq!(error_code(&frames), "54000");
    }

    #[tokio::test]
    async fn retained_statement_bytes_are_capped() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let padded = format!("SELECT 1 -- {}", "x".repeat(900 * 1024));
        let messages: Vec<Vec<u8>> = (0..80)
            .map(|n| parse_msg(&format!("s{n}"), &padded, &[]))
            .collect();
        let frames = roundtrip(&mut stream, messages).await;
        assert_eq!(error_code(&frames), "54000");
    }

    #[tokio::test]
    async fn buffered_rows_are_capped_per_session() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE fat (id INT PRIMARY KEY, v TEXT)").await;
        let filler = "z".repeat(500_000);
        for id in 0..4 {
            query(
                &mut stream,
                &format!("INSERT INTO fat VALUES ({id}, '{filler}')"),
            )
            .await
            .expect("insert");
        }
        // Each portal buffers ~2 MB; 40 of them exceed the 64 MiB quota.
        let mut messages = vec![parse_msg("sel", "SELECT * FROM fat", &[])];
        for n in 0..40 {
            messages.push(bind_msg(&format!("p{n}"), "sel", &[], &[], &[]));
            messages.push(execute_msg(&format!("p{n}"), 1));
        }
        let frames = roundtrip(&mut stream, messages).await;
        assert_eq!(error_code(&frames), "54000");
    }

    #[test]
    fn merge_review_buffered_rows_count_json_key_strings() {
        let canonical = "1e20".to_owned();
        let json = "100000000000000000000".to_owned();
        let expected_bytes = 2 * MIN_BUFFERED_ROW_BYTES + 2 * canonical.len() + json.len();
        let rows = vec![
            vec![Value::JsonKey {
                canonical: canonical.clone(),
                json: Some(json),
            }],
            vec![Value::JsonKey {
                canonical,
                json: None,
            }],
        ];
        assert_eq!(rows_bytes(&[], &rows), expected_bytes);
    }

    #[tokio::test]
    async fn comment_swallowing_parameter_cannot_drop_the_predicate() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(
            &mut stream,
            "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
        )
        .await;
        query(&mut stream, "INSERT INTO accounts VALUES (1, 'Ada')")
            .await
            .expect("insert");
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "q",
                    "SELECT * FROM accounts -- $1\n WHERE name = $1",
                    &[OID_TEXT],
                ),
                bind_msg("", "q", &[1], &[some(b"x\n/*")], &[]),
                execute_msg("", 0),
            ],
        )
        .await;
        assert!(
            rows_of(&frames).is_empty(),
            "predicate must survive: {frames:?}"
        );
    }

    #[tokio::test]
    async fn bind_rejects_invalid_codes_lengths_and_counts() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        roundtrip(
            &mut stream,
            vec![parse_msg("two", "SELECT $1, $2", &[OID_INT4, OID_INT4])],
        )
        .await;
        let four = some(&1_i32.to_be_bytes());
        let cases: Vec<(Vec<u8>, &str)> = vec![
            (
                bind_msg("", "two", &[2], &[four.clone(), four.clone()], &[]),
                "22023",
            ),
            (
                bind_msg("", "two", &[1], &[four.clone(), four.clone()], &[2]),
                "22023",
            ),
            (
                bind_msg("", "two", &[1], std::slice::from_ref(&four), &[]),
                "08P01",
            ),
            (
                bind_msg(
                    "",
                    "two",
                    &[1],
                    &[four.clone(), four.clone(), four.clone()],
                    &[],
                ),
                "08P01",
            ),
            (
                bind_msg("", "two", &[1, 1, 1], &[four.clone(), four.clone()], &[]),
                "08P01",
            ),
        ];
        for (message, code) in cases {
            let frames = roundtrip(&mut stream, vec![message]).await;
            assert_eq!(error_code(&frames), code, "{frames:?}");
        }
        // Length -2 is not NULL.
        let mut raw = Vec::new();
        cstr(&mut raw, "");
        cstr(&mut raw, "two");
        raw.extend_from_slice(&[0, 0, 0, 2]);
        raw.extend_from_slice(&(-2_i32).to_be_bytes());
        raw.extend_from_slice(&(-1_i32).to_be_bytes());
        raw.extend_from_slice(&[0, 0]);
        let frames = roundtrip(&mut stream, vec![frame(b'B', &raw)]).await;
        assert_eq!(error_code(&frames), "08P01");
        // Trailing bytes after a complete Bind.
        let mut ok = Vec::new();
        cstr(&mut ok, "");
        cstr(&mut ok, "two");
        ok.extend_from_slice(&[0, 0, 0, 0, 0, 0, 7]);
        let frames = roundtrip(&mut stream, vec![frame(b'B', &ok)]).await;
        assert_eq!(error_code(&frames), "08P01");
    }

    #[tokio::test]
    async fn binary_parameter_without_declared_type_is_read_as_text() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("u", "SELECT $1", &[]),
                bind_msg("", "u", &[1], &[some(b"abcd")], &[]),
            ],
        )
        .await;
        // The unspecified parameter is reported as text (25), so it binds.
        assert_eq!(tags(&frames), "12Z");
    }

    #[tokio::test]
    async fn simple_query_after_failed_bind_is_discarded_until_sync() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE d (id INT PRIMARY KEY)").await;
        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg("", "missing", &[], &[], &[]),
                query_msg("INSERT INTO d VALUES (1)"),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "EZ");
        assert_eq!(query(&mut stream, "SELECT * FROM d").await.expect("q").0, 0);
    }

    #[tokio::test]
    async fn ready_for_query_reports_transaction_state() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY)").await;
        assert_eq!(query_status(&mut stream, "SELECT 1").await.0, b'I');
        assert_eq!(query_status(&mut stream, "BEGIN").await.0, b'T');
        assert_eq!(
            query_status(&mut stream, "INSERT INTO t VALUES (1)")
                .await
                .0,
            b'T'
        );
        let (status, error, _) = query_status(&mut stream, "INSERT INTO t VALUES (1)").await;
        assert_eq!((status, error.is_some()), (b'E', true));
        let (status, error, _) = query_status(&mut stream, "SELECT * FROM t").await;
        assert_eq!((status, error.as_deref()), (b'E', Some("25P02")));
        // COMMIT of an aborted block rolls back.
        assert_eq!(query_status(&mut stream, "COMMIT").await.0, b'I');
        assert_eq!(query_status(&mut stream, "SELECT * FROM t").await.2, 0);
        // Extended protocol reports the same states at Sync.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("", "BEGIN", &[]),
                bind_msg("", "", &[], &[], &[]),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(frames.last().expect("rfq").1, b"T");
        assert_eq!(query_status(&mut stream, "ROLLBACK").await.0, b'I');
    }

    #[tokio::test]
    async fn pipeline_is_atomic_until_sync() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE a (id INT PRIMARY KEY)").await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("ins", "INSERT INTO a VALUES ($1)", &[OID_INT4]),
                bind_msg("p1", "ins", &[1], &[some(&1_i32.to_be_bytes())], &[]),
                execute_msg("p1", 0),
                bind_msg("p2", "ins", &[1], &[some(&1_i32.to_be_bytes())], &[]),
                execute_msg("p2", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12C2EZ", "{frames:?}");
        assert_eq!(query(&mut stream, "SELECT * FROM a").await.expect("q").0, 0);
        // A fully successful pipeline commits at Sync.
        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg("p1", "ins", &[1], &[some(&7_i32.to_be_bytes())], &[]),
                execute_msg("p1", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "2CZ");
        assert_eq!(query(&mut stream, "SELECT * FROM a").await.expect("q").0, 1);
    }

    #[tokio::test]
    async fn portals_end_with_their_transaction() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        // Portals do not survive Sync outside a transaction.
        roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT 1", &[]),
                bind_msg("p", "s", &[], &[], &[]),
            ],
        )
        .await;
        let frames = roundtrip(&mut stream, vec![execute_msg("p", 0)]).await;
        assert_eq!(error_code(&frames), "34000");
        // Inside BEGIN they survive Sync and die at COMMIT.
        query_status(&mut stream, "BEGIN").await;
        roundtrip(&mut stream, vec![bind_msg("p", "s", &[], &[], &[])]).await;
        let frames = roundtrip(&mut stream, vec![execute_msg("p", 0)]).await;
        assert_eq!(tags(&frames), "DCZ");
        roundtrip(&mut stream, vec![bind_msg("q", "s", &[], &[], &[])]).await;
        query_status(&mut stream, "COMMIT").await;
        let frames = roundtrip(&mut stream, vec![execute_msg("q", 0)]).await;
        assert_eq!(error_code(&frames), "34000");
        // A simple Query destroys the unnamed portal and statement.
        roundtrip(&mut stream, vec![parse_msg("", "SELECT 1", &[])]).await;
        query_status(&mut stream, "SELECT 2").await;
        let frames = roundtrip(&mut stream, vec![bind_msg("", "", &[], &[], &[])]).await;
        assert_eq!(error_code(&frames), "26000");
    }

    #[tokio::test]
    async fn describe_follows_the_protocol() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE ds (id INT PRIMARY KEY, v TEXT)").await;
        query(&mut stream, "INSERT INTO ds VALUES (1, 'a')")
            .await
            .expect("insert");
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT * FROM ds WHERE id = $1", &[OID_INT4]),
                describe_msg(b'S', "s"),
                bind_msg("p", "s", &[1], &[some(&1_i32.to_be_bytes())], &[]),
                describe_msg(b'P', "p"),
                execute_msg("p", 0),
            ],
        )
        .await;
        // ParseComplete, ParameterDescription, NoData, BindComplete,
        // RowDescription, DataRow, CommandComplete: Execute adds no T.
        assert_eq!(tags(&frames), "1tT2TDCZ");
        assert_eq!(&frames[1].1, &[0, 1, 0, 0, 0, 23]);
        let frames = roundtrip(&mut stream, vec![describe_msg(b'P', "nope")]).await;
        assert_eq!(error_code(&frames), "34000");
        let frames = roundtrip(&mut stream, vec![describe_msg(b'S', "nope")]).await;
        assert_eq!(error_code(&frames), "26000");
        let frames = roundtrip(&mut stream, vec![describe_msg(b'X', "")]).await;
        assert_eq!(error_code(&frames), "08P01");
        // A command without a result set describes as NoData.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("w", "INSERT INTO ds VALUES (2, 'b')", &[]),
                bind_msg("w", "w", &[], &[], &[]),
                describe_msg(b'P', "w"),
                execute_msg("w", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12nCZ");
    }

    #[tokio::test]
    async fn result_format_mismatch_aborts_before_commit() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE rf (id INT PRIMARY KEY)").await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("i", "INSERT INTO rf VALUES (1) RETURNING id", &[]),
                bind_msg("", "i", &[], &[], &[0, 1]),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(error_code(&frames), "08P01");
        assert_eq!(
            query(&mut stream, "SELECT * FROM rf").await.expect("q").0,
            0
        );
    }

    #[tokio::test]
    async fn row_limit_suspends_and_returning_keeps_its_tag() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE lim (id INT PRIMARY KEY)").await;
        for id in 1..=2 {
            query(&mut stream, &format!("INSERT INTO lim VALUES ({id})"))
                .await
                .expect("i");
        }
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT id FROM lim ORDER BY id", &[]),
                bind_msg("p", "s", &[], &[], &[]),
                execute_msg("p", 2),
                execute_msg("p", 2),
            ],
        )
        .await;
        // Exactly two rows with limit 2: suspended, then completed empty.
        assert_eq!(tags(&frames), "12DDsCZ");
        assert_eq!(completes(&frames), vec!["SELECT 0"]);
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("r", "INSERT INTO lim VALUES (3) RETURNING id", &[]),
                bind_msg("", "r", &[], &[], &[]),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(completes(&frames), vec!["INSERT 0 1"]);
        let (status, error, _) =
            query_status(&mut stream, "DELETE FROM lim WHERE id = 3 RETURNING id").await;
        assert_eq!((status, error), (b'I', None));
    }

    #[tokio::test]
    async fn quotes_and_utf8_in_parameters_round_trip() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE sv (id INT PRIMARY KEY, v TEXT)").await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("i", "INSERT INTO sv VALUES ($1, $2)", &[OID_INT4, OID_TEXT]),
                bind_msg(
                    "",
                    "i",
                    &[1],
                    &[some(&1_i32.to_be_bytes()), some(b"it's")],
                    &[],
                ),
                execute_msg("", 0),
                bind_msg(
                    "",
                    "i",
                    &[1],
                    &[
                        some(&2_i32.to_be_bytes()),
                        some("caf\u{e9} \u{1f600}".as_bytes()),
                    ],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12C2CZ", "{frames:?}");
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT id, v FROM sv ORDER BY id", &[]),
                bind_msg("", "s", &[], &[], &[]),
                execute_msg("", 0),
            ],
        )
        .await;
        let values: Vec<Vec<u8>> = rows_of(&frames)
            .into_iter()
            .map(|r| r[1].clone().expect("v"))
            .collect();
        assert_eq!(
            values,
            vec![b"it's".to_vec(), "caf\u{e9} \u{1f600}".as_bytes().to_vec()]
        );
    }

    #[test]
    fn timestamp_edges_and_json_syntax_are_validated() {
        let code = |result: anyhow::Result<String>| {
            result
                .expect_err("must fail")
                .downcast_ref::<ProtocolError>()
                .expect("protocol error")
                .code
        };
        assert_eq!(
            code(render_binary_value(&i64::MIN.to_be_bytes(), OID_TIMESTAMP)),
            "0A000"
        );
        assert_eq!(
            code(render_binary_value(
                &i64::MAX.to_be_bytes(),
                OID_TIMESTAMPTZ
            )),
            "0A000"
        );
        let far = (i64::MAX - 1).to_be_bytes();
        assert_eq!(code(render_binary_value(&far, OID_TIMESTAMP)), "22008");
        let mut bad = vec![1_u8];
        bad.extend_from_slice(b"{not json");
        assert_eq!(code(render_binary_value(&bad, OID_JSONB)), "22P02");
        assert_eq!(code(render_binary_value(b"{", OID_JSON)), "22P02");
        assert!(value_to_binary(&Value::Timestamp(i64::MIN), None).is_err());
        assert!(value_to_text(&Value::Timestamp(i64::MAX)).is_err());
        assert!(format_timestamp_micros(i64::MIN).is_err());
        assert_eq!(code(render_binary_value(b"a\0b", OID_TEXT)), "22P03");
    }

    /// Deterministic malformed-frame fuzzing: whatever the bytes, the server
    /// answers with ErrorResponse/ReadyForQuery and keeps the connection.
    #[tokio::test]
    async fn malformed_frames_never_kill_the_connection() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        roundtrip(&mut stream, vec![parse_msg("s", "SELECT $1", &[OID_INT4])]).await;
        let valid = {
            let mut p = Vec::new();
            cstr(&mut p, "");
            cstr(&mut p, "s");
            p.extend_from_slice(&[0, 1, 0, 1, 0, 1, 0, 0, 0, 4, 0, 0, 0, 7, 0, 0]);
            p
        };
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for round in 0..300 {
            let mut payload = valid.clone();
            match round % 3 {
                0 => payload.truncate((next() as usize) % (payload.len() + 1)),
                1 => {
                    let at = (next() as usize) % payload.len();
                    payload[at] = next() as u8;
                }
                _ => payload = (0..(next() % 40)).map(|_| next() as u8).collect(),
            }
            let tag = b"BPDEC"[(next() % 5) as usize];
            let frames = roundtrip(&mut stream, vec![frame(tag, &payload)]).await;
            assert_eq!(frames.last().expect("frames").0, b'Z', "round {round}");
        }
        let frames = roundtrip(
            &mut stream,
            vec![bind_msg("", "s", &[1], &[some(&1_i32.to_be_bytes())], &[])],
        )
        .await;
        assert_eq!(tags(&frames), "2Z");
    }

    /// Column names of the first RowDescription.
    fn row_description_names(frames: &Frames) -> Vec<String> {
        let (_, payload) = frames
            .iter()
            .find(|(tag, _)| *tag == b'T')
            .expect("row description");
        let mut cursor = 0usize;
        let count = read_u16_at(payload, &mut cursor).expect("column count");
        (0..count)
            .map(|_| {
                let name = read_cstring_from(payload, &mut cursor).expect("name");
                cursor += 4 + 2 + 4 + 2 + 4 + 2;
                name.to_owned()
            })
            .collect()
    }

    /// Type OIDs of the first RowDescription.
    fn row_description_oids(frames: &Frames) -> Vec<i32> {
        let (_, payload) = frames
            .iter()
            .find(|(tag, _)| *tag == b'T')
            .expect("row description");
        let mut cursor = 0usize;
        let count = read_u16_at(payload, &mut cursor).expect("column count");
        (0..count)
            .map(|_| {
                read_cstring_from(payload, &mut cursor).expect("name");
                cursor += 4 + 2;
                let oid = read_i32_at(payload, &mut cursor).expect("oid");
                cursor += 2 + 4 + 2;
                oid
            })
            .collect()
    }

    /// OID of the first column of every RowDescription frame, in order.
    fn every_row_description_oid(frames: &Frames) -> Vec<i32> {
        frames
            .iter()
            .filter(|(tag, _)| *tag == b'T')
            .map(|(_, payload)| {
                let mut cursor = 0usize;
                read_u16_at(payload, &mut cursor).expect("column count");
                read_cstring_from(payload, &mut cursor).expect("name");
                cursor += 4 + 2;
                read_i32_at(payload, &mut cursor).expect("oid")
            })
            .collect()
    }

    #[tokio::test]
    async fn statement_describe_returns_the_real_row_description_without_executing() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(
            &mut stream,
            "CREATE TABLE sd (id INT PRIMARY KEY, label TEXT)",
        )
        .await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT * FROM sd WHERE id = $1", &[OID_INT4]),
                describe_msg(b'S', "s"),
                parse_msg("c", "SELECT label FROM sd", &[]),
                describe_msg(b'S', "c"),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1tT1tTZ");
        assert_eq!(
            row_description_names(&frames),
            vec!["id".to_owned(), "label".to_owned()]
        );
        assert_eq!(row_description_oids(&frames), vec![20, 25]);
        // Statement Describe reports text format for every column.
        assert_eq!(row_description_formats(&frames), vec![0, 0]);
        // A statement without a result set is NoData.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("w", "INSERT INTO sd VALUES (1, 'a')", &[]),
                describe_msg(b'S', "w"),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1tnZ");
    }

    #[tokio::test]
    async fn describe_never_executes_a_returning_write() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(
            &mut stream,
            "CREATE TABLE dw (id INT PRIMARY KEY, label TEXT)",
        )
        .await;
        // Bind, Describe, Close, Sync with no Execute must not mutate.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "i",
                    "INSERT INTO dw VALUES (1, 'x') RETURNING id, label",
                    &[],
                ),
                describe_msg(b'S', "i"),
                bind_msg("p", "i", &[], &[], &[]),
                describe_msg(b'P', "p"),
                close_msg(b'P', "p"),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1tT2T3Z");
        assert_eq!(
            row_description_names(&frames),
            vec!["id".to_owned(), "label".to_owned()]
        );
        assert_eq!(
            query(&mut stream, "SELECT * FROM dw").await.expect("q").0,
            0
        );
        // UPDATE/DELETE RETURNING behave the same.
        query(&mut stream, "INSERT INTO dw VALUES (2, 'y')")
            .await
            .expect("insert");
        roundtrip(
            &mut stream,
            vec![
                parse_msg("d", "DELETE FROM dw WHERE id = 2 RETURNING *", &[]),
                bind_msg("q", "d", &[], &[], &[]),
                describe_msg(b'P', "q"),
                parse_msg(
                    "u",
                    "UPDATE dw SET label = 'z' WHERE id = 2 RETURNING id",
                    &[],
                ),
                bind_msg("r", "u", &[], &[], &[]),
                describe_msg(b'P', "r"),
            ],
        )
        .await;
        let (rows, _) = query(&mut stream, "SELECT * FROM dw").await.expect("q");
        assert_eq!(rows, 1);
        let (rows, _) = query(&mut stream, "SELECT * FROM dw WHERE label = 'y'")
            .await
            .expect("q");
        assert_eq!(rows, 1);
    }

    #[tokio::test]
    async fn merge_review_describe_reports_batch_insert_returning_columns() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(
            &mut stream,
            "CREATE TABLE pairs (a INT, b TEXT, PRIMARY KEY (a, b))",
        )
        .await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "i",
                    "INSERT INTO pairs VALUES (1, 'x'), (2, 'y'), (1, 'x') \
                     ON CONFLICT DO NOTHING RETURNING a, b",
                    &[],
                ),
                describe_msg(b'S', "i"),
                bind_msg("p", "i", &[], &[], &[1, 0]),
                describe_msg(b'P', "p"),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1tT2TZ");
        for description in frames.iter().filter(|(tag, _)| *tag == b'T') {
            let description = vec![description.clone()];
            assert_eq!(row_description_names(&description), vec!["a", "b"]);
            assert_eq!(row_description_oids(&description), vec![OID_INT8, OID_TEXT]);
        }
        assert_eq!(
            query(&mut stream, "SELECT * FROM pairs").await.unwrap(),
            (0, None)
        );

        let frames = roundtrip(
            &mut stream,
            vec![bind_msg("p", "i", &[], &[], &[1, 0]), execute_msg("p", 0)],
        )
        .await;
        assert_eq!(tags(&frames), "2DDCZ");
        assert_eq!(
            rows_of(&frames),
            vec![
                vec![some(&1_i64.to_be_bytes()), some(b"x")],
                vec![some(&2_i64.to_be_bytes()), some(b"y")],
            ]
        );
    }

    #[tokio::test]
    async fn described_portal_executes_without_a_second_row_description() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE dp (id INT PRIMARY KEY)").await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("i", "INSERT INTO dp VALUES (7) RETURNING id", &[]),
                bind_msg("p", "i", &[], &[], &[1]),
                describe_msg(b'P', "p"),
                execute_msg("p", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12TDCZ");
        assert_eq!(row_description_formats(&frames), vec![1]);
        assert_eq!(rows_of(&frames), vec![vec![some(&7_i64.to_be_bytes())]]);
    }

    #[tokio::test]
    async fn materialized_portal_cannot_leak_rows_from_an_aborted_transaction() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE ab (id INT PRIMARY KEY)").await;
        query(&mut stream, "INSERT INTO ab VALUES (1)")
            .await
            .expect("insert");
        query(&mut stream, "INSERT INTO ab VALUES (2)")
            .await
            .expect("insert");
        query_status(&mut stream, "BEGIN").await;
        // Suspend a materialized portal inside the block.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT id FROM ab ORDER BY id", &[]),
                bind_msg("p", "s", &[], &[], &[]),
                execute_msg("p", 1),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12DsZ");
        // An error aborts the block.
        let frames = roundtrip(&mut stream, vec![execute_msg("missing", 0)]).await;
        assert_eq!(error_code(&frames), "34000");
        let frames = roundtrip(&mut stream, vec![execute_msg("p", 0)]).await;
        assert_eq!(error_code(&frames), "25P02");
        assert!(rows_of(&frames).is_empty());
        query_status(&mut stream, "ROLLBACK").await;
    }

    #[tokio::test]
    async fn unsupported_message_tags_are_discarded_until_sync() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let mut bytes = frame(b'?', &[]);
        bytes.extend_from_slice(&parse_msg("s", "SELECT 1", &[]));
        bytes.extend_from_slice(&sync_msg());
        stream.write_all(&bytes).await.expect("write");
        let mut seen = Vec::new();
        loop {
            let (tag, _) = read_tagged_frame(&mut stream)
                .await
                .expect("read")
                .expect("open");
            seen.push(tag as char);
            if tag == b'Z' {
                break;
            }
        }
        // One ErrorResponse, the Parse is discarded, a single ReadyForQuery.
        assert_eq!(seen.iter().collect::<String>(), "EZ");
        let frames = roundtrip(&mut stream, vec![parse_msg("t", "SELECT 1", &[])]).await;
        assert_eq!(tags(&frames), "1Z");
    }

    #[tokio::test]
    async fn parse_rejects_invalid_sql_before_bind() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY)").await;
        let frames = roundtrip(
            &mut stream,
            vec![parse_msg("bad", "SELEKT nothing FROM", &[])],
        )
        .await;
        assert_eq!(tags(&frames), "EZ");
        assert_eq!(error_code(&frames), "42601");
        // Valid SQL with parameters still parses.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("ok", "SELECT $1", &[OID_INT4]),
                parse_msg("lim", "SELECT id FROM t LIMIT $1", &[]),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "11Z");
    }

    #[tokio::test]
    async fn result_format_count_is_checked_at_bind_for_row_statements() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE fc (id INT PRIMARY KEY, v TEXT)").await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT * FROM fc", &[]),
                bind_msg("p", "s", &[], &[], &[0, 1, 0]),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1EZ");
        assert_eq!(error_code(&frames), "08P01");
        // Statements without a result set ignore result formats (PostgreSQL
        // PortalSetResultFormat), but invalid codes are still refused.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("i", "INSERT INTO fc VALUES (1, 'a')", &[]),
                bind_msg("q", "i", &[], &[], &[0, 1, 0]),
                execute_msg("q", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12CZ");
    }

    #[tokio::test]
    async fn parameter_type_identity_is_preserved() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let mut jsonb = vec![1_u8];
        jsonb.extend_from_slice(br#"{"a":1}"#);
        // Binary JSONB keeps its type in `SELECT $1`.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("j", "SELECT $1", &[OID_JSONB]),
                bind_msg("p", "j", &[1], &[Some(jsonb)], &[]),
                describe_msg(b'P', "p"),
                execute_msg("p", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12TDCZ");
        assert_eq!(row_description_oids(&frames), vec![3802]);
        // A declared INT4 with invalid text fails instead of becoming a string.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("n", "SELECT $1", &[OID_INT4]),
                bind_msg("q", "n", &[0], &[some(b"abc")], &[]),
            ],
        )
        .await;
        assert_eq!(error_code(&frames), "22P02");
        let frames = roundtrip(
            &mut stream,
            vec![bind_msg("q", "n", &[0], &[some(b"4000000000")], &[])],
        )
        .await;
        assert_eq!(error_code(&frames), "22003");
        // Valid declared numeric text stays numeric.
        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg("q", "n", &[0], &[some(b" 12 ")], &[]),
                describe_msg(b'P', "q"),
                execute_msg("q", 0),
            ],
        )
        .await;
        // The declared INT4 identity survives (no widening to INT8).
        assert_eq!(row_description_oids(&frames), vec![23]);
        assert_eq!(rows_of(&frames), vec![vec![some(b"12")]]);
    }

    /// Frames of a Describe(statement) for `sql` declared with `oids`.
    async fn statement_oids(
        stream: &mut TcpStream,
        name: &str,
        sql: &str,
        oids: &[i32],
    ) -> Vec<i32> {
        let frames = roundtrip(
            stream,
            vec![parse_msg(name, sql, oids), describe_msg(b'S', name)],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "", "{sql}");
        row_description_oids(&frames)
    }

    fn error_code_or_empty(frames: &Frames) -> String {
        frames
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .map(|(_, payload)| error_message_code(payload))
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn statement_describe_reports_declared_parameter_types() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        for (oid, expected) in [
            (OID_INT8, 20),
            (OID_INT4, 23),
            (OID_FLOAT4, 700),
            (OID_UUID, 2950),
            (OID_BYTEA, 17),
            (OID_TEXT, 25),
            (OID_BOOL, 16),
            (0, 25),
        ] {
            let got = statement_oids(&mut stream, "s", "SELECT $1", &[oid]).await;
            assert_eq!(got, vec![expected], "declared {oid}");
            roundtrip(&mut stream, vec![close_msg(b'S', "s")]).await;
        }
        // Only a bare parameter keeps the declared type.
        let got = statement_oids(
            &mut stream,
            "m",
            "SELECT $1, 7 AS k, $2 AS v",
            &[OID_INT4, 0],
        )
        .await;
        assert_eq!(got.len(), 3);
        assert_eq!((got[0], got[2]), (23, 25));
    }

    #[tokio::test]
    async fn declared_wire_types_survive_binary_results() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let uuid: Vec<u8> = (1..=16).collect();
        let cases: Vec<(i32, Vec<u8>)> = vec![
            (OID_INT4, 7_i32.to_be_bytes().to_vec()),
            (OID_FLOAT4, 0.5_f32.to_be_bytes().to_vec()),
            (OID_UUID, uuid),
            (OID_BYTEA, vec![0xde, 0xad, 0x00, 0xbe]),
            (OID_INT2, 9_i16.to_be_bytes().to_vec()),
        ];
        for (index, (oid, bytes)) in cases.into_iter().enumerate() {
            let statement = format!("w{index}");
            let frames = roundtrip(
                &mut stream,
                vec![
                    parse_msg(&statement, "SELECT $1", &[oid]),
                    describe_msg(b'S', &statement),
                    bind_msg("p", &statement, &[1], &[Some(bytes.clone())], &[1]),
                    describe_msg(b'P', "p"),
                    execute_msg("p", 0),
                    close_msg(b'S', &statement),
                ],
            )
            .await;
            assert_eq!(error_code_or_empty(&frames), "", "oid {oid}");
            assert_eq!(rows_of(&frames), vec![vec![Some(bytes)]], "oid {oid}");
            // Statement and portal Describe agree, and name the declared OID.
            let all: Vec<i32> = frames
                .iter()
                .filter(|(tag, _)| *tag == b'T')
                .map(|(_, payload)| {
                    let mut cursor = 0usize;
                    read_u16_at(payload, &mut cursor).expect("count");
                    read_cstring_from(payload, &mut cursor).expect("name");
                    cursor += 6;
                    read_i32_at(payload, &mut cursor).expect("oid")
                })
                .collect();
            assert_eq!(all, vec![oid, oid], "oid {oid}");
        }
    }

    #[tokio::test]
    async fn result_format_arity_is_checked_at_bind_for_every_shape() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE ra (id INT PRIMARY KEY, v TEXT)").await;
        table(&mut stream, "CREATE TABLE rb2 (id INT PRIMARY KEY, w TEXT)").await;
        for (sql, columns) in [
            ("SELECT 1", 1),
            ("SELECT 1, 2", 2),
            ("SELECT * FROM ra", 2),
            ("SELECT id FROM ra", 1),
            ("SELECT COUNT(*) FROM ra", 1),
            ("SELECT ra.id, rb2.w FROM ra JOIN rb2 ON ra.id = rb2.id", 2),
            ("INSERT INTO ra VALUES (1, 'a') RETURNING *", 2),
        ] {
            let wrong = vec![1_u16; columns + 1];
            let frames = roundtrip(
                &mut stream,
                vec![
                    parse_msg("a", sql, &[]),
                    bind_msg("p", "a", &[], &[], &wrong),
                ],
            )
            .await;
            assert_eq!(tags(&frames), "1EZ", "{sql}");
            assert_eq!(error_code(&frames), "08P01", "{sql}");
            roundtrip(&mut stream, vec![close_msg(b'S', "a")]).await;
            let right = vec![0_u16; columns];
            let frames = roundtrip(
                &mut stream,
                vec![
                    parse_msg("a", sql, &[]),
                    bind_msg("p", "a", &[], &[], &right),
                    close_msg(b'S', "a"),
                ],
            )
            .await;
            assert_eq!(tags(&frames), "123Z", "{sql}");
        }
        // The failed Bind created no portal.
        let frames = roundtrip(&mut stream, vec![execute_msg("p", 0)]).await;
        assert_eq!(error_code(&frames), "34000");
    }

    #[tokio::test]
    async fn parse_rejects_missing_relations_and_columns() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE pv (id INT PRIMARY KEY, v TEXT)").await;
        for (sql, code) in [
            ("SELECT nope FROM pv", "42703"),
            ("SELECT * FROM missing_table", "42P01"),
            ("SELECT id FROM pv WHERE ghost = $1", "42703"),
            ("INSERT INTO missing_table VALUES ($1)", "42P01"),
            ("INSERT INTO pv (id, ghost) VALUES ($1, $2)", "42703"),
            ("UPDATE pv SET ghost = $1 WHERE id = 1", "42703"),
            ("DELETE FROM pv WHERE ghost = $1", "42703"),
            ("INSERT INTO pv VALUES (1, 'a') RETURNING ghost", "42703"),
        ] {
            let frames = roundtrip(&mut stream, vec![parse_msg("x", sql, &[])]).await;
            assert_eq!(tags(&frames), "EZ", "{sql}");
            assert_eq!(error_code(&frames), code, "{sql}");
        }
        let frames = roundtrip(
            &mut stream,
            vec![parse_msg("ok", "SELECT id, v FROM pv WHERE id = $1", &[])],
        )
        .await;
        assert_eq!(tags(&frames), "1Z");
    }

    #[tokio::test]
    async fn promised_result_shape_cannot_change_after_describe() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE cs (id INT PRIMARY KEY, v TEXT)").await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT * FROM cs", &[]),
                describe_msg(b'S', "s"),
            ],
        )
        .await;
        assert_eq!(row_description_names(&frames), vec!["id", "v"]);
        // A concurrent schema change after the shape was promised.
        table(&mut stream, "ALTER TABLE cs ADD COLUMN extra TEXT").await;
        let frames = roundtrip(
            &mut stream,
            vec![bind_msg("p", "s", &[], &[], &[]), execute_msg("p", 0)],
        )
        .await;
        assert_eq!(error_code(&frames), "0A000");
        assert!(!tags(&frames).contains('D'));
        // Re-preparing yields the new shape.
        roundtrip(&mut stream, vec![close_msg(b'S', "s")]).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT * FROM cs", &[]),
                describe_msg(b'S', "s"),
            ],
        )
        .await;
        assert_eq!(row_description_names(&frames), vec!["id", "v", "extra"]);
    }

    fn parameter_description_oids(frames: &Frames) -> Vec<i32> {
        let (_, payload) = frames
            .iter()
            .find(|(tag, _)| *tag == b't')
            .expect("t frame");
        let count = usize::from(u16::from_be_bytes([payload[0], payload[1]]));
        (0..count)
            .map(|i| {
                let at = 2 + i * 4;
                i32::from_be_bytes(payload[at..at + 4].try_into().expect("oid"))
            })
            .collect()
    }

    #[tokio::test]
    async fn round_5_extended_begin_defers_snapshot_until_first_data_statement() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _) = connect(addr).await;
        let (mut writer, _) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("b", "BEGIN", &[]),
                bind_msg("b", "b", &[], &[], &[]),
                execute_msg("b", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12CZ");
        assert_eq!(frames.last().unwrap().1, b"T");

        table(&mut writer, "CREATE TABLE after_begin (id INT PRIMARY KEY)").await;
        assert_eq!(
            query(&mut writer, "INSERT INTO after_begin VALUES (1)")
                .await
                .unwrap(),
            (0, None)
        );
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT id FROM after_begin", &[]),
                bind_msg("p", "s", &[], &[], &[]),
                execute_msg("p", 0),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "", "{frames:?}");
        assert_eq!(tags(&frames), "12DCZ");
        assert_eq!(query_status(&mut stream, "ROLLBACK").await, (b'I', None, 0));
    }

    #[tokio::test]
    async fn execute_rejects_a_catalog_change_after_bind() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE sc (id INT PRIMARY KEY, v TEXT)").await;
        let (mut other, _other_state) = connect(addr).await;
        query_status(&mut stream, "BEGIN").await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT * FROM sc", &[]),
                describe_msg(b'S', "s"),
                bind_msg("p", "s", &[], &[], &[]),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "");
        // Another session commits DDL between Bind and Execute.
        table(&mut other, "ALTER TABLE sc ADD COLUMN extra TEXT").await;
        let frames = roundtrip(&mut stream, vec![execute_msg("p", 0)]).await;
        assert_eq!(error_code(&frames), "0A000");
        assert!(!tags(&frames).contains('D'));
    }

    #[tokio::test]
    async fn parameter_description_never_reports_oid_zero() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE pd (id INT PRIMARY KEY, v TEXT)").await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("a", "SELECT $1", &[]),
                describe_msg(b'S', "a"),
                parse_msg("b", "SELECT v FROM pd WHERE id = $1", &[]),
                describe_msg(b'S', "b"),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "");
        let all: Vec<Vec<i32>> = frames
            .iter()
            .filter(|(tag, _)| *tag == b't')
            .map(|(tag, payload)| parameter_description_oids(&vec![(*tag, payload.clone())]))
            .collect();
        assert_eq!(all, vec![vec![25], vec![20]]);
        // A binary value for an unspecified parameter takes the reported type.
        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg("p", "a", &[1], &[some(b"hi")], &[]),
                execute_msg("p", 0),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "");
        assert_eq!(rows_of(&frames), vec![vec![some(b"hi")]]);
    }

    #[tokio::test]
    async fn describe_does_not_fail_when_dummy_evaluation_fails() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("j", "SELECT jsonb_build_object($1, 1)", &[OID_TEXT]),
                describe_msg(b'S', "j"),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "");
        assert_eq!(row_description_oids(&frames).len(), 1);
    }

    #[tokio::test]
    async fn execute_rejects_a_same_name_type_change_in_an_explicit_transaction() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE st5 (id INT PRIMARY KEY, v TEXT)").await;
        let (mut other, _other_state) = connect(addr).await;
        query_status(&mut stream, "BEGIN").await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT * FROM st5", &[]),
                describe_msg(b'S', "s"),
                bind_msg("p", "s", &[], &[], &[]),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "");
        // Same column names, different types, committed by another session.
        table(&mut other, "DROP TABLE st5").await;
        table(&mut other, "CREATE TABLE st5 (id INT PRIMARY KEY, v INT)").await;
        let frames = roundtrip(&mut stream, vec![execute_msg("p", 0)]).await;
        assert_eq!(error_code(&frames), "0A000");
        assert!(!tags(&frames).contains('D'));
    }

    #[tokio::test]
    async fn text_bind_uses_the_resolved_parameter_type() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("a", "SELECT $1", &[]),
                bind_msg("t", "a", &[0], &[some(b"null")], &[]),
                execute_msg("t", 0),
                bind_msg("b", "a", &[1], &[some(b"null")], &[]),
                execute_msg("b", 0),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "");
        // The reported type is TEXT, so the string "null" is a string in both
        // formats, never SQL NULL.
        assert_eq!(
            rows_of(&frames),
            vec![vec![some(b"null")], vec![some(b"null")]]
        );
    }

    #[tokio::test]
    async fn describe_fallback_keeps_aliases_and_function_result_types() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "j",
                    "SELECT jsonb_build_object($1, 1) AS payload",
                    &[OID_TEXT],
                ),
                describe_msg(b'S', "j"),
                bind_msg("p", "j", &[0], &[some(b"k")], &[1]),
                execute_msg("p", 0),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "");
        assert_eq!(row_description_names(&frames), vec!["payload".to_owned()]);
        assert_eq!(row_description_oids(&frames), vec![OID_JSONB]);
        // Binary jsonb: version byte 1 followed by the JSON text.
        let mut expected = vec![1u8];
        expected.extend_from_slice(br#"{"k":1}"#);
        assert_eq!(rows_of(&frames), vec![vec![Some(expected)]]);
    }

    #[tokio::test]
    async fn explicit_jsonb_cast_on_a_text_parameter_is_described_and_sent_as_jsonb() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("c", "SELECT $1::jsonb AS payload", &[OID_TEXT]),
                describe_msg(b'S', "c"),
                bind_msg("p", "c", &[0], &[some(br#"{"k":1}"#)], &[1]),
                execute_msg("p", 0),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "");
        assert_eq!(row_description_names(&frames), vec!["payload".to_owned()]);
        assert_eq!(row_description_oids(&frames), vec![OID_JSONB]);
        let mut expected = vec![1u8];
        expected.extend_from_slice(br#"{"k":1}"#);
        assert_eq!(rows_of(&frames), vec![vec![Some(expected)]]);
    }

    #[tokio::test]
    async fn bound_text_containing_as_is_a_plain_string() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("a", "SELECT $1", &[OID_TEXT]),
                bind_msg("p", "a", &[0], &[some(b"x AS y, z")], &[]),
                execute_msg("p", 0),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "");
        assert_eq!(rows_of(&frames), vec![vec![some(b"x AS y, z")]]);
    }

    #[test]
    fn reads_are_bounded_by_the_remaining_quota_and_writes_untouched() {
        let limit_of = |sql: &str, cap: usize| {
            let mut statement = parse(sql).expect("parse");
            bound_read(&mut statement, cap);
            match statement {
                Statement::SelectAll { limit, .. }
                | Statement::Select { limit, .. }
                | Statement::SelectSeries { limit, .. } => limit,
                other => panic!("unexpected {other:?}"),
            }
        };
        assert_eq!(limit_of("SELECT * FROM t", 10), Some(11));
        assert_eq!(limit_of("SELECT * FROM t LIMIT 3", 10), Some(3));
        assert_eq!(limit_of("SELECT * FROM t LIMIT 50", 10), Some(11));
        assert_eq!(limit_of("SELECT * FROM t LIMIT 5 OFFSET 2", 0), Some(1));
        // A series read materializes like any other read, so it is bounded
        // the same way (review P2).
        assert_eq!(
            limit_of("SELECT n FROM generate_series(1, 1000000) AS g(n)", 10),
            Some(11)
        );
        assert_eq!(
            limit_of("SELECT n FROM generate_series(1, 20) AS g(n) LIMIT 3", 10),
            Some(3)
        );
        assert_eq!(
            limit_of(
                "SELECT n FROM generate_series(1, 20) AS g(n) ORDER BY n DESC",
                4
            ),
            Some(5)
        );
        assert_eq!(
            limit_of("SELECT a.x FROM a JOIN b ON a.id = b.id", 4),
            Some(5)
        );
        let mut write = parse("DELETE FROM t WHERE id = 1 RETURNING *").expect("parse");
        let before = write.clone();
        bound_read(&mut write, 0);
        assert_eq!(write, before);
    }
    #[tokio::test]
    async fn repeated_begin_is_a_warning_not_an_abort() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE rb (id INT PRIMARY KEY)").await;
        assert_eq!(query_status(&mut stream, "BEGIN").await.0, b'T');
        query(&mut stream, "INSERT INTO rb VALUES (1)")
            .await
            .expect("insert");
        stream.write_all(&query_msg("BEGIN")).await.expect("write");
        let mut seen = String::new();
        loop {
            let (tag, payload) = read_tagged_frame(&mut stream)
                .await
                .expect("read")
                .expect("open");
            seen.push(tag as char);
            if tag == b'N' {
                assert!(payload.windows(5).any(|w| w == b"25001"));
            }
            if tag == b'Z' {
                assert_eq!(payload[0], b'T');
                break;
            }
        }
        assert_eq!(seen, "NCZ");
        assert_eq!(query_status(&mut stream, "COMMIT").await.0, b'I');
        assert_eq!(
            query(&mut stream, "SELECT * FROM rb").await.expect("q").0,
            1
        );
    }

    #[tokio::test]
    async fn begin_inside_an_aborted_block_is_rejected() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        assert_eq!(query_status(&mut stream, "BEGIN").await.0, b'T');
        let failed = query_status(&mut stream, "SELECT * FROM missing_table").await;
        assert_eq!(failed.0, b'E');
        let (status, error, _) = query_status(&mut stream, "BEGIN").await;
        assert_eq!(status, b'E');
        assert!(error.expect("error").contains("25P02"));
        assert_eq!(query_status(&mut stream, "ROLLBACK").await.0, b'I');
    }

    #[tokio::test]
    async fn closing_a_statement_closes_its_bound_portals() {
        // PostgreSQL protocol documentation (Close): closing a prepared
        // statement implicitly closes the portals constructed from it. No
        // PostgreSQL server is available here, so there is no differential
        // run (source-gap).
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT 1", &[]),
                bind_msg("p", "s", &[], &[], &[]),
                bind_msg("q", "s", &[], &[], &[]),
                close_msg(b'S', "s"),
                execute_msg("p", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1223EZ");
        assert_eq!(error_code(&frames), "34000");
    }

    #[tokio::test]
    async fn statement_and_portal_names_count_toward_the_quota() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        // Tiny SQL, huge names: only the names can exhaust the quota.
        let long = "n".repeat(900 * 1024);
        let messages: Vec<Vec<u8>> = (0..80)
            .map(|n| parse_msg(&format!("{n}{long}"), "SELECT 1", &[]))
            .collect();
        let frames = roundtrip(&mut stream, messages).await;
        assert_eq!(error_code(&frames), "54000");
        // Parameter OID vectors count too.
        let oids = vec![OID_INT4; 60_000];
        let messages: Vec<Vec<u8>> = (0..300)
            .map(|n| parse_msg(&format!("o{n}"), "SELECT 1", &oids))
            .collect();
        let frames = roundtrip(&mut stream, messages).await;
        assert_eq!(error_code(&frames), "54000");
    }

    #[test]
    fn retained_bytes_cover_names_formats_and_oids() {
        let mut session = ExtendedSession::default();
        session.statements.insert(
            "name".repeat(1000),
            PreparedStatement {
                sql: "SELECT 1".to_owned(),
                param_oids: vec![0; 1000],
                described: None,
                reported_oids: vec![25; 1000],
            },
        );
        session.portals.insert(
            "portal".repeat(1000),
            BoundPortal {
                statement: "name".repeat(1000),
                result_formats: vec![1; 1000],
                tag: TagKind::Select,
                described: None,
                param_columns: Vec::new(),
                state: PortalState::Fresh("SELECT 1".to_owned()),
            },
        );
        // names (4000 + 6000) + oids (4000) + portal statement name (4000)
        // + formats (2000) + both texts are all accounted for.
        assert!(session.retained_bytes() >= 4000 + 6000 + 4000 + 4000 + 2000 + 16);
    }

    #[tokio::test]
    async fn quoted_keywords_in_bound_text_never_change_the_parse() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(
            &mut stream,
            "CREATE TABLE qk (id INT PRIMARY KEY, note TEXT)",
        )
        .await;
        for id in 1..=2 {
            query(
                &mut stream,
                &format!("INSERT INTO qk VALUES ({id}, 'orig')"),
            )
            .await
            .expect("insert");
        }
        let hostile = [
            "a WHERE id = 2",
            "x SET note = 'y'",
            "z ORDER BY id LIMIT 1 OFFSET 5",
            "w GROUP BY note HAVING 1",
            "é WHERE id = 2",
        ];
        for text in hostile {
            let frames = roundtrip(
                &mut stream,
                vec![
                    parse_msg("", "UPDATE qk SET note = $1 WHERE id = $2", &[]),
                    bind_msg("", "", &[0], &[some(text.as_bytes()), some(b"1")], &[]),
                    execute_msg("", 0),
                ],
            )
            .await;
            assert_eq!(completes(&frames), vec!["UPDATE 1"], "{text}: {frames:?}");
            let frames = roundtrip(
                &mut stream,
                vec![
                    parse_msg("", "SELECT id FROM qk WHERE note = $1 ORDER BY id", &[]),
                    bind_msg("", "", &[0], &[some(text.as_bytes())], &[]),
                    execute_msg("", 0),
                ],
            )
            .await;
            assert_eq!(rows_of(&frames).len(), 1, "{text}");
            // Row 2 was never touched.
            let frames = roundtrip(
                &mut stream,
                vec![
                    parse_msg("", "SELECT id FROM qk WHERE note = $1", &[]),
                    bind_msg("", "", &[0], &[some(b"orig")], &[]),
                    execute_msg("", 0),
                ],
            )
            .await;
            assert_eq!(rows_of(&frames), vec![vec![some(b"2")]], "{text}");
        }
    }

    #[tokio::test]
    async fn malformed_query_sync_flush_and_outer_lengths_do_not_break_the_server() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        // Query without terminator and with invalid UTF-8: error + ReadyForQuery.
        for payload in [&b"SELECT 1"[..], &[0xff, 0xfe, 0][..], &[][..]] {
            stream
                .write_all(&frame(b'Q', payload))
                .await
                .expect("write");
            let mut seen = String::new();
            loop {
                let (tag, _) = read_tagged_frame(&mut stream)
                    .await
                    .expect("read")
                    .expect("open");
                seen.push(tag as char);
                if tag == b'Z' {
                    break;
                }
            }
            assert_eq!(seen, "EZ");
        }
        // Sync and Flush with stray payload bytes keep the connection usable.
        stream
            .write_all(&frame(b'H', &[1, 2, 3]))
            .await
            .expect("flush");
        stream.write_all(&frame(b'S', &[9, 9])).await.expect("sync");
        let (tag, _) = read_tagged_frame(&mut stream)
            .await
            .expect("read")
            .expect("open");
        assert_eq!(tag, b'Z');
        assert_eq!(query_status(&mut stream, "SELECT 1").await.1, None);
        // Outer frame-length mutations: the server answers or closes, never
        // hangs the listener, and a fresh connection still works.
        for (tag, length) in [
            (b'Q', 0_u32),
            (b'Q', 3),
            (b'Q', u32::MAX),
            (b'Q', (MAX_FRAME_LEN + 1) as u32),
            (b'B', 0),
            (b'S', 1),
            (b'S', u32::MAX),
            (b'H', 2),
            (b'X', 0),
            (b'P', 9),
        ] {
            let (mut victim, _) = connect(addr).await;
            let mut bytes = vec![tag];
            bytes.extend_from_slice(&length.to_be_bytes());
            bytes.extend_from_slice(&[0, 0, 0, 0, 0]);
            let _ = victim.write_all(&bytes).await;
            let _ = tokio::time::timeout(
                std::time::Duration::from_millis(300),
                read_tagged_frame(&mut victim),
            )
            .await;
            drop(victim);
            let (mut fresh, _) = connect(addr).await;
            assert_eq!(query_status(&mut fresh, "SELECT 1").await.1, None);
        }
    }

    /// Sends one simple query and decodes the first DataRow it returns, so a
    /// test can assert on the value a statement produced.
    async fn query_fields(
        stream: &mut TcpStream,
        sql: &str,
    ) -> anyhow::Result<Vec<Option<String>>> {
        send_simple_query(stream, sql).await?;
        let mut first = None;
        loop {
            let Some((tag, payload)) = read_tagged_frame(stream).await? else {
                bail!("connection closed while reading {sql}");
            };
            match tag {
                b'D' if first.is_none() => first = Some(data_row_text_fields(&payload)?),
                b'E' => bail!("{sql} failed with {}", error_message_code(&payload)),
                b'Z' => break,
                _ => {}
            }
        }
        first.ok_or_else(|| anyhow::anyhow!("{sql} returned no row"))
    }

    /// ODB-SQL-22: the text format end to end — CopyInResponse, two CopyData
    /// frames, CopyDone, then the `COPY n` tag and the rows themselves.
    #[tokio::test]
    async fn copy_from_stdin_text_inserts_rows_and_reports_the_tag() {
        let (addr, _temp_dir) = start_server().await;
        let (mut client, _state) = connect(addr).await;
        assert_eq!(
            query(
                &mut client,
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"
            )
            .await
            .expect("create table"),
            (0, None)
        );

        assert_eq!(
            start_copy(&mut client, "COPY accounts FROM STDIN")
                .await
                .expect("copy start"),
            (0, 2),
            "CopyInResponse announces text format and every table column"
        );
        send_copy_data(&mut client, "1\tAda\n2\tGrace\n")
            .await
            .expect("first frame");
        // A second frame proves the payload is accumulated across CopyData.
        send_copy_data(&mut client, "3\t\\N\n")
            .await
            .expect("second frame");
        send_copy_done(&mut client).await.expect("copy done");

        let (rows, error, tags) = read_query_results(&mut client).await.expect("copy result");
        assert_eq!(error, None);
        assert_eq!(rows, 0);
        assert_eq!(tags, vec!["COPY 3".to_string()]);

        assert_eq!(
            query(&mut client, "SELECT * FROM accounts")
                .await
                .expect("select all"),
            (3, None)
        );
        assert_eq!(
            query_fields(&mut client, "SELECT name FROM accounts WHERE id = 3")
                .await
                .expect("select null name"),
            vec![None],
            "\\N must arrive as SQL NULL"
        );
    }

    /// ODB-SQL-22: CSV format with a header, quoted delimiters, doubled quotes
    /// and an embedded newline.
    #[tokio::test]
    async fn copy_from_stdin_csv_decodes_quotes_and_embedded_newlines() {
        let (addr, _temp_dir) = start_server().await;
        let (mut client, _state) = connect(addr).await;
        assert_eq!(
            query(
                &mut client,
                "CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)"
            )
            .await
            .expect("create table"),
            (0, None)
        );

        assert_eq!(
            start_copy(
                &mut client,
                "COPY notes (id, body) FROM STDIN WITH (FORMAT csv, HEADER)"
            )
            .await
            .expect("copy start"),
            (0, 2),
            "an explicit column list is reflected in CopyInResponse"
        );
        send_copy_data(
            &mut client,
            "id,body\n1,\"line one\nline two\"\n2,\"say \"\"hi\"\"\"\n3,\n",
        )
        .await
        .expect("csv data");
        send_copy_done(&mut client).await.expect("copy done");

        let (_, error, tags) = read_query_results(&mut client).await.expect("copy result");
        assert_eq!(error, None);
        assert_eq!(tags, vec!["COPY 3".to_string()]);

        assert_eq!(
            query_fields(&mut client, "SELECT body FROM notes WHERE id = 1")
                .await
                .expect("read embedded newline"),
            vec![Some("line one\nline two".to_string())]
        );
        assert_eq!(
            query_fields(&mut client, "SELECT body FROM notes WHERE id = 2")
                .await
                .expect("read doubled quotes"),
            vec![Some("say \"hi\"".to_string())]
        );
        assert_eq!(
            query_fields(&mut client, "SELECT body FROM notes WHERE id = 3")
                .await
                .expect("read null column"),
            vec![None],
            "an unquoted empty CSV field is SQL NULL"
        );
    }

    /// ODB-SQL-22: a copy is one transaction. A row rejected in the middle of
    /// the payload leaves nothing behind, not even the rows before it.
    #[tokio::test]
    async fn copy_from_stdin_writes_nothing_when_a_row_fails() {
        let (addr, _temp_dir) = start_server().await;
        let (mut client, _state) = connect(addr).await;
        assert_eq!(
            query(
                &mut client,
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"
            )
            .await
            .expect("create table"),
            (0, None)
        );

        start_copy(&mut client, "COPY accounts FROM STDIN")
            .await
            .expect("copy start");
        send_copy_data(&mut client, "1\tAda\n1\tDuplicate\n2\tGrace\n")
            .await
            .expect("duplicate key payload");
        send_copy_done(&mut client).await.expect("copy done");

        let (_, error, tags) = read_query_results(&mut client).await.expect("copy result");
        assert!(tags.is_empty(), "a failed copy reports no command tag");
        assert_eq!(
            error.as_deref(),
            Some("23505"),
            "a duplicate key is a unique violation, as in PostgreSQL"
        );
        assert_eq!(
            query(&mut client, "SELECT * FROM accounts")
                .await
                .expect("select all"),
            (0, None),
            "no row of a failed copy may survive"
        );

        // The same rule holds for a field that does not match its column type:
        // 22P02, PostgreSQL's invalid_text_representation.
        start_copy(&mut client, "COPY accounts FROM STDIN")
            .await
            .expect("copy start");
        send_copy_data(&mut client, "1\tAda\nnot-a-number\tGrace\n")
            .await
            .expect("bad field payload");
        send_copy_done(&mut client).await.expect("copy done");

        let (_, error, _) = read_query_results(&mut client).await.expect("copy result");
        assert_eq!(error.as_deref(), Some("22P02"));
        assert_eq!(
            query(&mut client, "SELECT * FROM accounts")
                .await
                .expect("select all"),
            (0, None)
        );
    }

    /// ODB-SQL-22: `CopyFail` cancels the copy with 57014 and writes nothing.
    #[tokio::test]
    async fn copy_fail_cancels_the_copy_without_writing() {
        let (addr, _temp_dir) = start_server().await;
        let (mut client, _state) = connect(addr).await;
        assert_eq!(
            query(
                &mut client,
                "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"
            )
            .await
            .expect("create table"),
            (0, None)
        );

        start_copy(&mut client, "COPY accounts FROM STDIN")
            .await
            .expect("copy start");
        send_copy_data(&mut client, "1\tAda\n")
            .await
            .expect("frame before the failure");
        send_copy_fail(&mut client, "client aborted the copy")
            .await
            .expect("copy fail");

        let (_, error, tags) = read_query_results(&mut client)
            .await
            .expect("copy fail result");
        assert_eq!(error.as_deref(), Some("57014"));
        assert!(tags.is_empty());
        assert_eq!(
            query(&mut client, "SELECT * FROM accounts")
                .await
                .expect("select after copy fail"),
            (0, None),
            "a canceled copy must not write its buffered rows"
        );
    }

    /// ODB-SQL-22: the target table is resolved before CopyInResponse, so an
    /// unknown table is refused with 42P01 instead of failing mid-stream.
    #[tokio::test]
    async fn copy_from_stdin_reports_a_missing_table_before_any_data() {
        let (addr, _temp_dir) = start_server().await;
        let (mut client, _state) = connect(addr).await;

        assert_eq!(
            query(&mut client, "COPY missing FROM STDIN")
                .await
                .expect("copy into a missing table"),
            (0, Some("42P01".to_string()))
        );
    }

    /// ODB-SQL-22: a copy that names fewer columns than the table has fills the
    /// rest from their DEFAULT, like an INSERT with a column list.
    #[tokio::test]
    async fn copy_from_stdin_fills_unlisted_columns_from_their_default() {
        let (addr, _temp_dir) = start_server().await;
        let (mut client, _state) = connect(addr).await;
        assert_eq!(
            query(
                &mut client,
                "CREATE TABLE events (id INT PRIMARY KEY, name TEXT, active BOOL DEFAULT true)"
            )
            .await
            .expect("create table"),
            (0, None)
        );

        assert_eq!(
            start_copy(&mut client, "COPY events (id, name) FROM STDIN")
                .await
                .expect("copy start"),
            (0, 2)
        );
        send_copy_data(&mut client, "1\tboot\n")
            .await
            .expect("data");
        send_copy_done(&mut client).await.expect("copy done");

        let (_, error, tags) = read_query_results(&mut client).await.expect("copy result");
        assert_eq!(error, None);
        assert_eq!(tags, vec!["COPY 1".to_string()]);
        assert_eq!(
            query_fields(&mut client, "SELECT active FROM events WHERE id = 1")
                .await
                .expect("read defaulted column"),
            vec![Some("t".to_string())]
        );
    }

    /// One decoded response up to ReadyForQuery.
    pub(crate) struct Response {
        rows: usize,
        error: Option<Vec<u8>>,
        pub(crate) tags: Vec<String>,
        /// ReadyForQuery transaction status byte (`I`, `T` or `E`).
        pub(crate) status: u8,
    }

    impl Response {
        pub(crate) fn code(&self) -> Option<String> {
            self.error.as_deref().map(error_message_code)
        }

        fn field(&self, field: u8) -> Option<String> {
            self.error
                .as_deref()
                .and_then(|payload| error_field(payload, field))
        }
    }

    pub(crate) async fn read_response(
        stream: &mut dyn ConnectionStream,
    ) -> anyhow::Result<Response> {
        let mut response = Response {
            rows: 0,
            error: None,
            tags: Vec::new(),
            status: 0,
        };
        loop {
            let Some((tag, payload)) = read_tagged_frame(stream).await? else {
                bail!("connection closed while reading the response");
            };
            match tag {
                b'E' => response.error = Some(payload),
                b'D' => response.rows += 1,
                b'C' => response
                    .tags
                    .push(cstring_payload(&payload).unwrap_or_default().to_owned()),
                b'Z' => {
                    response.status = payload[0];
                    return Ok(response);
                }
                _ => {}
            }
        }
    }

    /// Value of one ErrorResponse field (`D` detail, `H` hint, `W` context...).
    fn error_field(payload: &[u8], wanted: u8) -> Option<String> {
        let mut cursor = 0usize;
        while let Some(&field_type) = payload.get(cursor) {
            if field_type == 0 {
                break;
            }
            cursor += 1;
            let value = read_cstring_from(payload, &mut cursor).ok()?;
            if field_type == wanted {
                return Some(value.to_owned());
            }
        }
        None
    }

    pub(crate) async fn run(stream: &mut dyn ConnectionStream, sql: &str) -> Response {
        send_simple_query(stream, sql).await.expect("send query");
        read_response(stream).await.expect("read response")
    }

    /// Runs one whole text COPY and returns its response.
    async fn copy_in(stream: &mut TcpStream, sql: &str, payload: &[u8]) -> Response {
        start_copy(stream, sql).await.expect("copy start");
        write_copy_frame(stream, b'd', payload)
            .await
            .expect("copy data");
        send_copy_done(stream).await.expect("copy done");
        read_response(stream).await.expect("copy response")
    }

    async fn accounts_client(addr: SocketAddr) -> TcpStream {
        let (mut client, _state) = connect(addr).await;
        let created = run(
            &mut client,
            "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
        )
        .await;
        assert_eq!(created.code(), None);
        client
    }

    pub(crate) async fn count_rows(stream: &mut dyn ConnectionStream, table: &str) -> usize {
        run(stream, &format!("SELECT * FROM {table}")).await.rows
    }

    #[test]
    fn error_fields_split_detail_hint_and_context_in_any_order() {
        let decoded = decode_error(&OpenDbError::InvalidInput(
            "23505: duplicate key\nDETAIL:  Key (id)=(1) already exists.\nHINT:  pick another\nCONTEXT:  COPY t, line 2".to_owned(),
        ));
        assert_eq!(decoded.code, "23505");
        assert_eq!(decoded.message, "duplicate key");
        assert_eq!(
            decoded.detail.as_deref(),
            Some("Key (id)=(1) already exists.")
        );
        assert_eq!(decoded.hint.as_deref(), Some("pick another"));
        assert_eq!(decoded.context.as_deref(), Some("COPY t, line 2"));

        let decoded = decode_error(&OpenDbError::Sql(
            "42883: no operator\nCONTEXT:  here\nHINT:  cast it".to_owned(),
        ));
        assert_eq!(decoded.hint.as_deref(), Some("cast it"));
        assert_eq!(decoded.context.as_deref(), Some("here"));
    }

    /// Review round 2: constraint SQLSTATE prefixes decode to their codes,
    /// so NOT NULL is `23502` on the wire, not the `22023` fallback.
    #[test]
    fn constraint_sqlstate_prefixes_decode_to_their_codes() {
        let decoded = decode_error(&OpenDbError::InvalidInput(
            "23502: null value in column \"name\" of relation \"people\" violates not-null constraint\nCONTEXT:  COPY people, line 2".to_owned(),
        ));
        assert_eq!(decoded.code, "23502");
        assert_eq!(
            decoded.message,
            "null value in column \"name\" of relation \"people\" violates not-null constraint"
        );
        assert_eq!(decoded.context.as_deref(), Some("COPY people, line 2"));

        let decoded = decode_error(&OpenDbError::InvalidInput(
            "23503: insert or update on table \"orders\" violates foreign key constraint \"orders_org_fk\"\nDETAIL:  Key (org_id)=(99) is not present in table \"orgs\".\nCONTEXT:  COPY orders, line 2".to_owned(),
        ));
        assert_eq!(decoded.code, "23503");
        assert_eq!(
            decoded.detail.as_deref(),
            Some("Key (org_id)=(99) is not present in table \"orgs\".")
        );
    }

    #[test]
    fn copy_limits_default_and_parse_from_the_environment() {
        assert_eq!(CopyLimits::default().max_bytes, 64 * 1024 * 1024);
        assert_eq!(CopyLimits::default().max_rows, 1_000_000);
    }

    /// Review P2: byte-level fragmentation. Every byte travels in its own
    /// CopyData frame, a multi-byte character and a CRLF straddle frames.
    #[tokio::test]
    async fn copy_decodes_a_payload_fragmented_byte_by_byte() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        start_copy(&mut client, "COPY accounts FROM STDIN")
            .await
            .expect("copy start");
        for byte in "1\tÉlan\r\n2\tGrâce\r\n".as_bytes() {
            write_copy_frame(&mut client, b'd', &[*byte])
                .await
                .expect("one byte");
        }
        send_copy_done(&mut client).await.expect("copy done");
        let response = read_response(&mut client).await.expect("response");

        assert_eq!(response.code(), None);
        assert_eq!(response.tags, vec!["COPY 2".to_string()]);
        assert_eq!(
            query_fields(&mut client, "SELECT name FROM accounts WHERE id = 1")
                .await
                .expect("name"),
            vec![Some("Élan".to_string())]
        );
    }

    /// Review P2: invalid UTF-8 is `22021` with the failing line, not a generic
    /// copy error, and nothing is written.
    #[tokio::test]
    async fn copy_rejects_invalid_utf8_with_the_encoding_sqlstate() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        let response = copy_in(
            &mut client,
            "COPY accounts FROM STDIN",
            b"1\tAda\n2\tbad\xffbyte\n",
        )
        .await;

        assert_eq!(response.code().as_deref(), Some("22021"));
        assert!(response.field(b'M').expect("message").contains("0xff"));
        assert_eq!(
            response.field(b'W').as_deref(),
            Some("COPY accounts, line 2")
        );
        assert_eq!(response.status, b'I');
        assert_eq!(count_rows(&mut client, "accounts").await, 0);
    }

    /// Review round 2 (P2): the invalid-UTF-8 line counts CR-only and CRLF
    /// terminators, not only LF.
    #[test]
    fn invalid_utf8_line_counts_cr_only_and_crlf_terminators() {
        for (payload, line) in [
            (b"1\tAda\n2\tbad\xff\n".as_slice(), 2),
            (b"1\tAda\r2\tbad\xff".as_slice(), 2),
            (b"1\tAda\r\n2\tbad\xff".as_slice(), 2),
            (b"1\r2\r3\tbad\xff".as_slice(), 3),
            (b"bad\xff".as_slice(), 1),
        ] {
            let error = String::from_utf8(payload.to_vec()).expect_err("invalid UTF-8");
            let text = invalid_utf8_error("accounts", &error).to_string();
            assert!(text.contains("22021"), "{payload:?}: {text}");
            assert!(
                text.contains(&format!("COPY accounts, line {line}")),
                "{payload:?}: {text}"
            );
        }
    }

    /// Review round 2: a CopyDone with a body is a protocol violation
    /// (`08P01`) and commits nothing.
    #[tokio::test]
    async fn copy_done_with_a_body_is_a_protocol_violation() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        start_copy(&mut client, "COPY accounts FROM STDIN")
            .await
            .expect("copy start");
        send_copy_data(&mut client, "1\tAda\n").await.expect("data");
        write_copy_frame(&mut client, b'c', b"unexpected body")
            .await
            .expect("done with body");
        let response = read_response(&mut client).await.expect("response");

        assert_eq!(response.code().as_deref(), Some("08P01"));
        assert_eq!(response.status, b'I');
        assert_eq!(count_rows(&mut client, "accounts").await, 0);
    }

    /// Review P0/P2: a `\.` outside a record start is malformed data, a quoted
    /// one in CSV is data.
    #[tokio::test]
    async fn copy_end_marker_only_counts_at_a_record_boundary() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        let response = copy_in(
            &mut client,
            "COPY accounts FROM STDIN",
            b"1\tAda\n2\t\\.\n3\tGrace\n",
        )
        .await;
        assert_eq!(response.code().as_deref(), Some("22P04"));
        assert!(
            response
                .field(b'M')
                .expect("message")
                .contains("end-of-copy marker corrupt")
        );
        assert_eq!(count_rows(&mut client, "accounts").await, 0);

        let response = copy_in(
            &mut client,
            "COPY accounts FROM STDIN WITH (FORMAT csv)",
            b"1,\"\\.\"\n2,x\n",
        )
        .await;
        assert_eq!(response.code(), None);
        assert_eq!(response.tags, vec!["COPY 2".to_string()]);
        assert_eq!(
            query_fields(&mut client, "SELECT name FROM accounts WHERE id = 1")
                .await
                .expect("name"),
            vec![Some("\\.".to_string())]
        );
    }

    /// Review P1: the structured CONTEXT (`W`) and DETAIL (`D`) fields.
    #[tokio::test]
    async fn copy_errors_carry_context_and_detail_fields() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        let response = copy_in(
            &mut client,
            "COPY accounts FROM STDIN WITH (FORMAT csv, HEADER)",
            b"id,name\n1,Ada\nabc,Grace\n",
        )
        .await;
        assert_eq!(response.code().as_deref(), Some("22P02"));
        assert_eq!(
            response.field(b'W').as_deref(),
            Some("COPY accounts, line 3, column id: \"abc\"")
        );

        let seeded = copy_in(&mut client, "COPY accounts FROM STDIN", b"1\tAda\n").await;
        assert_eq!(seeded.code(), None);
        let response = copy_in(&mut client, "COPY accounts FROM STDIN", b"2\tx\n1\ty\n").await;
        assert_eq!(response.code().as_deref(), Some("23505"));
        assert_eq!(
            response.field(b'D').as_deref(),
            Some("Key (id)=(1) already exists.")
        );
        assert_eq!(
            response.field(b'W').as_deref(),
            Some("COPY accounts, line 2")
        );
    }

    /// Review P1: a failed COPY aborts the surrounding transaction: status `E`,
    /// later statements get 25P02, and COMMIT rolls back so the earlier write
    /// does not survive.
    #[tokio::test]
    async fn a_failed_copy_aborts_the_transaction() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        assert_eq!(run(&mut client, "BEGIN").await.status, b'T');
        let inserted = run(&mut client, "INSERT INTO accounts VALUES (10, 'kept?')").await;
        assert_eq!((inserted.code(), inserted.status), (None, b'T'));

        let failed = copy_in(&mut client, "COPY accounts FROM STDIN", b"abc\tx\n").await;
        assert_eq!(failed.code().as_deref(), Some("22P02"));
        assert_eq!(failed.status, b'E', "ReadyForQuery reports a failed block");

        let ignored = run(&mut client, "SELECT * FROM accounts").await;
        assert_eq!(ignored.code().as_deref(), Some("25P02"));
        assert_eq!(ignored.status, b'E');
        let refused_copy = run(&mut client, "COPY accounts FROM STDIN").await;
        assert_eq!(refused_copy.code().as_deref(), Some("25P02"));

        let committed = run(&mut client, "COMMIT").await;
        assert_eq!(committed.tags, vec!["ROLLBACK".to_string()]);
        assert_eq!(committed.status, b'I');
        assert_eq!(
            count_rows(&mut client, "accounts").await,
            0,
            "the write before the failed COPY must not be committed"
        );
    }

    #[tokio::test]
    async fn copy_failures_of_every_kind_abort_the_transaction() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        // CopyFail.
        run(&mut client, "BEGIN").await;
        start_copy(&mut client, "COPY accounts FROM STDIN")
            .await
            .expect("copy start");
        send_copy_fail(&mut client, "give up").await.expect("fail");
        let response = read_response(&mut client).await.expect("response");
        assert_eq!(response.code().as_deref(), Some("57014"));
        assert_eq!(response.status, b'E');
        run(&mut client, "ROLLBACK").await;

        // Unknown table at announcement time.
        run(&mut client, "BEGIN").await;
        let response = run(&mut client, "COPY missing FROM STDIN").await;
        assert_eq!(response.code().as_deref(), Some("42P01"));
        assert_eq!(response.status, b'E');
        run(&mut client, "ROLLBACK").await;

        // Any other rejected statement aborts the block too, as in PostgreSQL
        // (PR #76's session state machine): 25P02 until ROLLBACK.
        run(&mut client, "BEGIN").await;
        let response = run(&mut client, "SELEC nope").await;
        assert!(response.error.is_some());
        assert_eq!(response.status, b'E');
        let refused = run(&mut client, "SELECT * FROM accounts").await;
        assert_eq!(refused.code().as_deref(), Some("25P02"));
        assert_eq!(run(&mut client, "ROLLBACK").await.status, b'I');
    }

    /// A successful COPY inside a transaction stays transactional.
    #[tokio::test]
    async fn copy_inside_a_transaction_commits_or_rolls_back_with_it() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        run(&mut client, "BEGIN").await;
        let copied = copy_in(&mut client, "COPY accounts FROM STDIN", b"1\tAda\n").await;
        assert_eq!((copied.code(), copied.status), (None, b'T'));
        assert_eq!(count_rows(&mut client, "accounts").await, 1);
        run(&mut client, "ROLLBACK").await;
        assert_eq!(count_rows(&mut client, "accounts").await, 0);

        run(&mut client, "BEGIN").await;
        copy_in(&mut client, "COPY accounts FROM STDIN", b"1\tAda\n").await;
        assert_eq!(run(&mut client, "COMMIT").await.status, b'I');
        assert_eq!(count_rows(&mut client, "accounts").await, 1);
    }

    /// Review P1: COPY as the first statement after BEGIN must see what a
    /// sibling session committed since BEGIN.
    #[tokio::test]
    async fn copy_as_the_first_statement_of_a_transaction_sees_a_fresh_snapshot() {
        let (addr, _temp_dir) = start_server().await;
        let (mut first, _a) = connect(addr).await;
        let (mut second, _b) = connect(addr).await;

        assert_eq!(run(&mut first, "BEGIN").await.status, b'T');
        let created = run(
            &mut second,
            "CREATE TABLE late (id INT PRIMARY KEY, v TEXT)",
        )
        .await;
        assert_eq!(created.code(), None);

        let copied = copy_in(&mut first, "COPY late FROM STDIN", b"1\tseen\n").await;
        assert_eq!(
            copied.code(),
            None,
            "the table created after BEGIN resolves"
        );
        assert_eq!(copied.tags, vec!["COPY 1".to_string()]);
        assert_eq!(run(&mut first, "COMMIT").await.status, b'I');
        assert_eq!(count_rows(&mut second, "late").await, 1);
    }

    /// Review P1: the layout announced at CopyInResponse is pinned until
    /// CopyDone.
    #[tokio::test]
    async fn copy_fails_when_the_table_changes_between_response_and_done() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;
        let (mut other, _state) = connect(addr).await;

        assert_eq!(
            start_copy(&mut client, "COPY accounts FROM STDIN")
                .await
                .expect("copy start"),
            (0, 2)
        );
        let altered = run(&mut other, "ALTER TABLE accounts ADD COLUMN extra TEXT").await;
        assert_eq!(altered.code(), None);
        send_copy_data(&mut client, "1\tAda\n").await.expect("data");
        send_copy_done(&mut client).await.expect("done");
        let response = read_response(&mut client).await.expect("response");

        assert_eq!(response.code().as_deref(), Some("55000"));
        assert_eq!(count_rows(&mut other, "accounts").await, 0);
    }

    /// Review round 2: a DROP/CREATE reproducing the announced layout is a
    /// different table; the generation pin refuses the copy (`55000`) instead
    /// of redirecting it into the replacement.
    #[tokio::test]
    async fn copy_fails_when_the_table_is_replaced_by_an_identical_one() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;
        let (mut other, _state) = connect(addr).await;

        assert_eq!(
            start_copy(&mut client, "COPY accounts FROM STDIN")
                .await
                .expect("copy start"),
            (0, 2)
        );
        assert_eq!(run(&mut other, "DROP TABLE accounts").await.code(), None);
        let recreated = run(
            &mut other,
            "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
        )
        .await;
        assert_eq!(recreated.code(), None);
        send_copy_data(&mut client, "1\tAda\n").await.expect("data");
        send_copy_done(&mut client).await.expect("done");
        let response = read_response(&mut client).await.expect("response");

        assert_eq!(response.code().as_deref(), Some("55000"));
        assert_eq!(count_rows(&mut other, "accounts").await, 0);
    }

    /// Review P1: a repeated column is refused before CopyInResponse.
    #[tokio::test]
    async fn copy_refuses_a_repeated_column_before_the_copy_response() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        let response = run(&mut client, "COPY accounts (id, id) FROM STDIN").await;

        assert_eq!(response.code().as_deref(), Some("42701"));
        assert_eq!(response.status, b'I');
    }

    /// Review P1: Sync and Flush received while copy data is awaited are
    /// ignored, they do not abort the copy.
    #[tokio::test]
    async fn sync_and_flush_do_not_abort_a_copy_in_progress() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        start_copy(&mut client, "COPY accounts FROM STDIN")
            .await
            .expect("copy start");
        write_copy_frame(&mut client, b'd', b"1\tAda\n")
            .await
            .expect("data");
        write_copy_frame(&mut client, b'S', &[])
            .await
            .expect("sync");
        write_copy_frame(&mut client, b'H', &[])
            .await
            .expect("flush");
        write_copy_frame(&mut client, b'd', b"2\tGrace\n")
            .await
            .expect("data");
        send_copy_done(&mut client).await.expect("done");
        let response = read_response(&mut client).await.expect("response");

        assert_eq!(response.code(), None);
        assert_eq!(response.tags, vec!["COPY 2".to_string()]);
    }

    /// ODB-SQL-22 through PR #76's extended protocol: Parse, Describe and Bind
    /// accept a `COPY ... FROM STDIN`, and Execute enters the copy sub-protocol
    /// like PostgreSQL — CopyInResponse, the data, then `COPY n` — instead of
    /// refusing the statement. ReadyForQuery only answers the closing Sync,
    /// since a client that pipelines Execute is expected to send one.
    #[tokio::test]
    async fn copy_from_stdin_runs_through_the_extended_protocol() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        let mut bytes = parse_msg("", "COPY accounts FROM STDIN", &[]);
        bytes.extend_from_slice(&describe_msg(b'S', ""));
        bytes.extend_from_slice(&bind_msg("", "", &[], &[], &[]));
        bytes.extend_from_slice(&execute_msg("", 0));
        client
            .write_all(&bytes)
            .await
            .expect("parse, describe, bind, execute");

        // ParseComplete, ParameterDescription (no parameters), NoData (a COPY
        // has no result columns), BindComplete, then the copy-in announcement:
        // the statement is served, not refused.
        let mut headers = Vec::new();
        let (format, columns) = loop {
            let (tag, payload) = read_tagged_frame(&mut client)
                .await
                .expect("read")
                .expect("open");
            if tag == b'G' {
                assert!(payload.len() >= 3, "CopyInResponse truncated");
                break (payload[0], u16::from_be_bytes([payload[1], payload[2]]));
            }
            assert_ne!(
                tag,
                b'E',
                "COPY refused through the extended protocol: {}",
                error_message_code(&payload)
            );
            headers.push(tag);
        };
        assert_eq!(headers, vec![b'1', b't', b'n', b'2']);
        assert_eq!((format, columns), (0, 2), "text format, both columns");

        send_copy_data(&mut client, "1\tAda\n2\tGrace\n")
            .await
            .expect("copy data");
        send_copy_done(&mut client).await.expect("copy done");
        let (tag, payload) = read_tagged_frame(&mut client)
            .await
            .expect("read")
            .expect("open");
        assert_eq!(
            tag,
            b'C',
            "expected the COPY tag, got: {}",
            error_message_code(&payload)
        );
        assert_eq!(
            std::str::from_utf8(&payload[..payload.len() - 1]).expect("tag is utf8"),
            "COPY 2"
        );

        // The pipeline's ReadyForQuery answers the Sync, status `I` because the
        // implicit transaction committed.
        client.write_all(&sync_msg()).await.expect("sync");
        let (tag, payload) = read_tagged_frame(&mut client)
            .await
            .expect("read")
            .expect("open");
        assert_eq!(tag, b'Z');
        assert_eq!(payload, vec![b'I']);
        assert_eq!(count_rows(&mut client, "accounts").await, 2);
        let second = query_fields(&mut client, "SELECT name FROM accounts WHERE id = 2")
            .await
            .expect("row 2");
        assert_eq!(second, vec![Some("Grace".to_owned())]);
    }

    /// A COPY reached through Execute in an aborted block is refused with 25P02
    /// before `CopyInResponse`, as PostgreSQL does: the client never starts
    /// sending data the server would have to throw away.
    #[tokio::test]
    async fn an_aborted_block_refuses_copy_through_the_extended_protocol() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;
        assert_eq!(run(&mut client, "BEGIN").await.code(), None);
        assert_eq!(
            run(&mut client, "SELECT * FROM missing")
                .await
                .code()
                .as_deref(),
            Some("42P01")
        );

        let mut bytes = parse_msg("", "COPY accounts FROM STDIN", &[]);
        bytes.extend_from_slice(&bind_msg("", "", &[], &[], &[]));
        bytes.extend_from_slice(&execute_msg("", 0));
        bytes.extend_from_slice(&sync_msg());
        client.write_all(&bytes).await.expect("messages");

        let mut headers = Vec::new();
        let code = loop {
            let (tag, payload) = read_tagged_frame(&mut client)
                .await
                .expect("read")
                .expect("open");
            assert_ne!(tag, b'G', "the aborted block announced a copy");
            match tag {
                b'E' => break error_message_code(&payload),
                b'Z' => panic!("ReadyForQuery before the error: {headers:?}"),
                _ => headers.push(tag),
            }
        };
        assert_eq!(code, "25P02");
        assert_eq!(headers, vec![b'1', b'2']);
        // The ReadyForQuery that closes the pipeline reports the aborted block.
        let (tag, payload) = read_tagged_frame(&mut client)
            .await
            .expect("read")
            .expect("open");
        assert_eq!(tag, b'Z');
        assert_eq!(payload, vec![b'E']);

        assert_eq!(run(&mut client, "ROLLBACK").await.code(), None);
        assert_eq!(count_rows(&mut client, "accounts").await, 0);
    }

    /// Review P0: the cumulative byte bound fails the copy with 54000 and the
    /// frames the client keeps sending are ignored, not answered.
    #[tokio::test]
    async fn copy_beyond_the_byte_limit_fails_and_discards_the_rest_of_the_stream() {
        let (addr, _temp_dir) = start_server_with_limits(CopyLimits {
            max_bytes: 16,
            max_rows: 1_000,
        })
        .await;
        let mut client = accounts_client(addr).await;

        start_copy(&mut client, "COPY accounts FROM STDIN")
            .await
            .expect("copy start");
        // Each frame is under the limit; their sum is not.
        write_copy_frame(&mut client, b'd', b"1\tAda\n2\tG\n")
            .await
            .expect("first");
        write_copy_frame(&mut client, b'd', b"3\tGrace\n4\tH\n")
            .await
            .expect("second");
        let response = read_response(&mut client).await.expect("response");
        assert_eq!(response.code().as_deref(), Some("54000"));
        assert!(
            response
                .field(b'H')
                .expect("hint")
                .contains("OPENDB_COPY_MAX_BYTES")
        );
        assert_eq!(response.status, b'I');

        // Stragglers of the failed copy get no reply: the next answer belongs
        // to the next query.
        write_copy_frame(&mut client, b'd', b"5\tx\n")
            .await
            .expect("straggler");
        send_copy_done(&mut client).await.expect("straggler done");
        let next = run(&mut client, "SELECT * FROM accounts").await;
        assert_eq!(next.code(), None);
        assert_eq!(next.rows, 0, "nothing of the failed copy was applied");
    }

    #[tokio::test]
    async fn copy_beyond_the_row_limit_fails_with_54000() {
        let (addr, _temp_dir) = start_server_with_limits(CopyLimits {
            max_bytes: 1024 * 1024,
            max_rows: 2,
        })
        .await;
        let mut client = accounts_client(addr).await;

        let response = copy_in(
            &mut client,
            "COPY accounts FROM STDIN",
            b"1\ta\n2\tb\n3\tc\n",
        )
        .await;
        assert_eq!(response.code().as_deref(), Some("54000"));
        assert_eq!(count_rows(&mut client, "accounts").await, 0);

        let response = copy_in(&mut client, "COPY accounts FROM STDIN", b"1\ta\n2\tb\n").await;
        assert_eq!(response.tags, vec!["COPY 2".to_string()]);
    }

    // ---- rebase review: aborted-block guard and fatal framing ----

    /// Rebase review P1: the simple protocol refuses a COPY in a block aborted
    /// by another statement with 25P02 before `CopyInResponse`, as the extended
    /// path does. The database transaction buffer is still healthy there, so
    /// the refusal has to come from the session state the wire layer keeps.
    #[tokio::test]
    async fn an_aborted_block_refuses_copy_through_the_simple_protocol() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;
        assert_eq!(run(&mut client, "BEGIN").await.status, b'T');
        let failed = run(&mut client, "SELECT * FROM missing").await;
        assert_eq!(
            (failed.code().as_deref(), failed.status),
            (Some("42P01"), b'E')
        );

        send_simple_query(&mut client, "COPY accounts FROM STDIN")
            .await
            .expect("query");
        let code = loop {
            let (tag, payload) = read_tagged_frame(&mut client)
                .await
                .expect("read")
                .expect("open");
            match tag {
                b'G' => panic!("the aborted block announced a copy"),
                b'E' => break error_message_code(&payload),
                b'Z' => panic!("ReadyForQuery before the error"),
                _ => {}
            }
        };
        assert_eq!(code, "25P02");
        assert_eq!(
            read_response(&mut client).await.expect("ready").status,
            b'E',
            "the block stays aborted"
        );
        assert_eq!(run(&mut client, "ROLLBACK").await.status, b'I');
        assert_eq!(count_rows(&mut client, "accounts").await, 0);
    }

    /// Rebase review P2: a frame length that cannot be trusted mid-COPY is
    /// fatal. The stream lost its boundaries, so PostgreSQL answers one FATAL
    /// and closes, instead of reporting a recoverable statement error and
    /// parsing whatever it finds next as a frame.
    #[tokio::test]
    async fn an_untrusted_frame_length_during_an_extended_copy_is_fatal() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        let mut bytes = parse_msg("", "COPY accounts FROM STDIN", &[]);
        bytes.extend_from_slice(&bind_msg("", "", &[], &[], &[]));
        bytes.extend_from_slice(&execute_msg("", 0));
        client
            .write_all(&bytes)
            .await
            .expect("parse, bind, execute");
        loop {
            let (tag, payload) = read_tagged_frame(&mut client)
                .await
                .expect("read")
                .expect("open");
            if tag == b'G' {
                break;
            }
            assert_ne!(tag, b'E', "COPY refused: {}", error_message_code(&payload));
        }

        // A `CopyData` whose length field announces zero bytes.
        client
            .write_all(&[b'd', 0, 0, 0, 0])
            .await
            .expect("bad frame length");
        let (tag, payload) = read_tagged_frame(&mut client)
            .await
            .expect("read")
            .expect("open");
        assert_eq!(tag, b'E');
        assert_eq!(error_message_code(&payload), "08P01");
        assert_eq!(
            error_field(&payload, b'S').as_deref(),
            Some("FATAL"),
            "a lost frame boundary must not be a recoverable error"
        );
        assert!(
            read_tagged_frame(&mut client)
                .await
                .expect("read")
                .is_none(),
            "the connection must close after the FATAL"
        );
    }

    /// Lot 19 item 1: a framing error after authentication over TLS earns the
    /// one FATAL and then a clean EOF. The shutdown behind the flush sends
    /// `close_notify`, so the raw read after the FATAL returns 0 instead of
    /// the truncation error a bare drop would read as.
    #[tokio::test]
    async fn a_post_auth_framing_error_over_tls_ends_with_a_clean_eof() {
        // Binding on 0.0.0.0 keeps `AuthMode::select` on SCRAM: a loopback
        // pair would take the test-only Trust arm and never run the exchange.
        let (_key_guard, offering) = startup::tests::required_offering();
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        root_range
            .ensure_bootstrapped()
            .await
            .expect("bootstrap root range");
        let shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&root_range))
                .await
                .expect("open shared database"),
        );
        let listener = TcpListener::bind("0.0.0.0:0").await.expect("bind");
        let port = listener.local_addr().expect("listener addr").port();
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                offering,
                startup::tests::scram_verifiers(),
            )
            .await;
        });

        let mut raw = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect");
        let mut probe = 8_i32.to_be_bytes().to_vec();
        probe.extend_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
        raw.write_all(&probe).await.expect("write SSL request");
        let mut answer = [0_u8; 1];
        raw.read_exact(&mut answer)
            .await
            .expect("read probe answer");
        assert_eq!(answer, [b'S']);
        let mut tls = startup::tests::tls_connector()
            .connect(startup::tests::server_name(), raw)
            .await
            .expect("handshake");
        tls.write_all(&startup::startup_message(&[("user", "alice")]))
            .await
            .expect("write startup");
        startup::tests::scram_exchange(&mut tls, "alice", startup::tests::SCRAM_PASSWORD, b"n,,")
            .await
            .expect("the listed login over TLS");
        loop {
            let (tag, _payload) = read_tagged_frame(&mut tls)
                .await
                .expect("read session ready")
                .expect("session ready present");
            if tag == b'Z' {
                break;
            }
        }

        // A frame whose length field announces zero bytes, after ReadyForQuery.
        tls.write_all(&[b'Q', 0, 0, 0, 0])
            .await
            .expect("write bad frame");
        let (tag, payload) = read_tagged_frame(&mut tls)
            .await
            .expect("read FATAL")
            .expect("FATAL present");
        assert_eq!(tag, b'E');
        assert_eq!(error_message_code(&payload), "08P01");
        assert_eq!(
            error_field(&payload, b'S').as_deref(),
            Some("FATAL"),
            "a lost frame boundary after auth must not be a recoverable error"
        );
        let mut byte = [0_u8; 1];
        assert_eq!(
            tls.read(&mut byte)
                .await
                .expect("clean EOF after close_notify"),
            0,
            "the FATAL must be followed by a clean close, not a truncated record"
        );
    }

    /// Rebase review P2: an INSERT followed by an abandoned COPY in one
    /// implicit pipeline leaves nothing behind — Sync rolls both back and
    /// reports `I`, as PostgreSQL does.
    #[tokio::test]
    async fn sync_rolls_back_an_insert_and_a_failed_copy_of_one_pipeline() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        let frames = roundtrip(
            &mut client,
            vec![
                parse_msg("", "INSERT INTO accounts VALUES (7, 'pending')", &[]),
                bind_msg("", "", &[], &[], &[]),
                execute_msg("", 0),
                parse_msg("", "COPY accounts FROM STDIN", &[]),
                bind_msg("", "", &[], &[], &[]),
                execute_msg("", 0),
                frame(b'f', b"give up\0"),
            ],
        )
        .await;

        assert_eq!(tags(&frames), "12C12GEZ");
        assert_eq!(error_code(&frames), "57014");
        assert_eq!(frames.last().expect("ready").1, vec![b'I']);
        assert_eq!(count_rows(&mut client, "accounts").await, 0);
    }

    /// Rebase review P2: a COPY that fails inside an explicit transaction
    /// leaves the block aborted after the pipeline's Sync (`E`), refuses the
    /// next statements with 25P02, and COMMIT rolls the whole block back.
    #[tokio::test]
    async fn a_copy_that_fails_in_an_explicit_block_aborts_it_across_the_sync() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;
        assert_eq!(run(&mut client, "BEGIN").await.status, b'T');
        let inserted = run(&mut client, "INSERT INTO accounts VALUES (7, 'kept?')").await;
        assert_eq!((inserted.code(), inserted.status), (None, b'T'));

        let frames = roundtrip(
            &mut client,
            vec![
                parse_msg("", "COPY accounts FROM STDIN", &[]),
                bind_msg("", "", &[], &[], &[]),
                execute_msg("", 0),
                frame(b'd', b"abc\tx\n"),
                frame(b'c', &[]),
            ],
        )
        .await;

        assert_eq!(tags(&frames), "12GEZ");
        assert_eq!(error_code(&frames), "22P02");
        assert_eq!(
            frames.last().expect("ready").1,
            vec![b'E'],
            "the explicit block stays aborted"
        );

        let ignored = run(&mut client, "SELECT * FROM accounts").await;
        assert_eq!(
            (ignored.code().as_deref(), ignored.status),
            (Some("25P02"), b'E')
        );
        let committed = run(&mut client, "COMMIT").await;
        assert_eq!(committed.tags, vec!["ROLLBACK".to_string()]);
        assert_eq!(committed.status, b'I');
        assert_eq!(
            count_rows(&mut client, "accounts").await,
            0,
            "the INSERT before the failed COPY must not survive"
        );
    }

    /// Rebase review P2: a COPY that succeeded and a later statement that
    /// failed, in one pipeline, leave nothing durable when Sync ends it.
    #[tokio::test]
    async fn a_failing_execute_after_a_copy_rolls_back_the_whole_pipeline() {
        let (addr, _temp_dir) = start_server().await;
        let mut client = accounts_client(addr).await;

        let frames = roundtrip(
            &mut client,
            vec![
                parse_msg("", "COPY accounts FROM STDIN", &[]),
                bind_msg("", "", &[], &[], &[]),
                execute_msg("", 0),
                frame(b'd', b"1\tAda\n"),
                frame(b'c', &[]),
                parse_msg("", "INSERT INTO accounts VALUES (1, 'dup')", &[]),
                bind_msg("", "", &[], &[], &[]),
                execute_msg("", 0),
            ],
        )
        .await;

        assert_eq!(tags(&frames), "12GC12EZ");
        assert_eq!(error_code(&frames), "23505");
        assert_eq!(frames.last().expect("ready").1, vec![b'I']);
        assert_eq!(
            count_rows(&mut client, "accounts").await,
            0,
            "the COPY must roll back with the statement that failed after it"
        );
    }

    // ---- review round (linear replay): extended protocol ------------------

    /// Review (linear replay) P1: `Describe` describes a `generate_series`
    /// read instead of answering `NoData`, so a client receives a
    /// RowDescription and `Bind` checks the result-format count against it.
    #[tokio::test]
    async fn describe_reports_the_generate_series_columns() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", "SELECT * FROM generate_series(1, 3) AS g(n)", &[]),
                describe_msg(b'S', "s"),
                bind_msg("p", "s", &[], &[], &[0]),
                execute_msg("p", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1tT2DDDCZ");
        assert_eq!(row_description_names(&frames), vec!["n".to_owned()]);
        assert_eq!(row_description_oids(&frames), vec![OID_INT8]);
        assert_eq!(
            rows_of(&frames),
            vec![vec![some(b"1")], vec![some(b"2")], vec![some(b"3")]]
        );

        // An alias names the column, and the known arity reaches Bind.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "a",
                    "SELECT g.n AS value FROM generate_series(1, 2) AS g(n)",
                    &[],
                ),
                describe_msg(b'S', "a"),
                bind_msg("q", "a", &[], &[], &[0, 0]),
            ],
        )
        .await;
        assert_eq!(row_description_names(&frames), vec!["value".to_owned()]);
        assert_eq!(row_description_oids(&frames), vec![OID_INT8]);
        assert_eq!(error_code(&frames), "08P01");
    }

    /// Review (linear replay) P1: describing a series never runs it, so a
    /// source the engine would refuse as too large is still described.
    #[tokio::test]
    async fn describe_never_runs_the_series() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "big",
                    "SELECT n FROM generate_series(1, 2000000) AS g(n)",
                    &[],
                ),
                describe_msg(b'S', "big"),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1tTZ");
        assert_eq!(row_description_names(&frames), vec!["n".to_owned()]);
        assert_eq!(row_description_oids(&frames), vec![OID_INT8]);
    }

    /// Review (linear replay) P1: `INSERT ... SELECT ... RETURNING` reports the
    /// RETURNING columns, and their arity is enforced at Bind.
    #[tokio::test]
    async fn describe_reports_insert_select_returning_columns() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(
            &mut stream,
            "CREATE TABLE ins (id INT PRIMARY KEY, label TEXT)",
        )
        .await;
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "s",
                    "INSERT INTO ins (id, label) SELECT 1, 'x' RETURNING id, label",
                    &[],
                ),
                describe_msg(b'S', "s"),
                bind_msg("p", "s", &[], &[], &[0, 0]),
                execute_msg("p", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "1tT2DCZ");
        assert_eq!(
            row_description_names(&frames),
            vec!["id".to_owned(), "label".to_owned()]
        );
        assert_eq!(row_description_oids(&frames), vec![OID_INT8, OID_TEXT]);
        assert_eq!(completes(&frames), vec!["INSERT 0 1".to_owned()]);
        assert_eq!(rows_of(&frames), vec![vec![some(b"1"), some(b"x")]]);

        // One inserted row per series value, with the same RETURNING shape.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "m",
                    "INSERT INTO ins SELECT n, 'v' FROM generate_series(2, 3) AS g(n) RETURNING *",
                    &[],
                ),
                describe_msg(b'S', "m"),
                bind_msg("q", "m", &[], &[], &[]),
                execute_msg("q", 0),
            ],
        )
        .await;
        assert_eq!(
            row_description_names(&frames),
            vec!["id".to_owned(), "label".to_owned()]
        );
        assert_eq!(completes(&frames), vec!["INSERT 0 2".to_owned()]);
        assert_eq!(
            rows_of(&frames),
            vec![vec![some(b"2"), some(b"v")], vec![some(b"3"), some(b"v")]]
        );

        let frames = roundtrip(
            &mut stream,
            vec![bind_msg("bad", "s", &[], &[], &[0, 0, 0])],
        )
        .await;
        assert_eq!(error_code(&frames), "08P01");
    }

    /// Review (linear replay) P1: the INSERT ... SELECT target and its source
    /// are validated at Parse, before the statement can write anything.
    #[tokio::test]
    async fn insert_select_is_validated_at_parse() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(
            &mut stream,
            "CREATE TABLE ins (id INT PRIMARY KEY, label TEXT)",
        )
        .await;
        for (sql, code) in [
            ("INSERT INTO missing SELECT 1", "42P01"),
            ("INSERT INTO ins (nope) SELECT 1", "42703"),
            (
                "INSERT INTO ins (id) SELECT n FROM generate_series(1, 2) AS g(m)",
                "42703",
            ),
            (
                "INSERT INTO ins (id) SELECT wrong.n FROM generate_series(1, 2) AS g(n)",
                "42P01",
            ),
        ] {
            let frames = roundtrip(&mut stream, vec![parse_msg("", sql, &[])]).await;
            assert_eq!(error_code(&frames), code, "{sql}");
        }
    }

    /// Review (linear replay) P2: the remaining session budget bounds a
    /// `generate_series` read before it materializes, so an almost-full session
    /// stops the series at the cap instead of building a million rows and
    /// rejecting them afterwards.
    #[tokio::test]
    async fn generate_series_is_bounded_by_the_remaining_retention_budget() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        table(&mut stream, "CREATE TABLE fat (id INT PRIMARY KEY, v TEXT)").await;
        let filler = "z".repeat(500_000);
        for id in 0..2 {
            query(
                &mut stream,
                &format!("INSERT INTO fat VALUES ({id}, '{filler}')"),
            )
            .await
            .expect("insert");
        }
        // Each portal of two 500 KB rows retains about 1 MB of the 64 MiB
        // quota once Execute suspends it after one row, so 60 of them leave a
        // few MB: far less than the ~48 MB a million buffered rows would need.
        // Everything travels in one pipeline, because Sync closes the portals
        // that retain the bytes.
        let mut messages = vec![parse_msg("sel", "SELECT * FROM fat", &[])];
        for n in 0..60 {
            messages.push(bind_msg(&format!("f{n}"), "sel", &[], &[], &[]));
            messages.push(execute_msg(&format!("f{n}"), 1));
        }
        messages.push(parse_msg(
            "series",
            "SELECT n FROM generate_series(1, 2000000) AS g(n)",
            &[],
        ));
        messages.push(bind_msg("p", "series", &[], &[], &[]));
        messages.push(execute_msg("p", 0));
        let frames = roundtrip(&mut stream, messages).await;
        assert_eq!(
            tags(&frames).matches('s').count(),
            60,
            "60 MB of retained rows must still fit the quota"
        );
        assert_eq!(error_code(&frames), "54000");
        let (_, payload) = frames
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .expect("error response");
        let message = String::from_utf8_lossy(payload);
        assert!(
            message.contains("session retains more than"),
            "the budget must stop the series before its row bound: {message}"
        );
    }

    /// Review (rebase r2) P2-1: a bare parameter in a series projection keeps
    /// its declared type, as `SELECT $1` does, so Describe 'S' and a binary
    /// Bind agree instead of reporting the dummy NULL's text type.
    #[tokio::test]
    async fn series_projection_keeps_a_declared_parameter_type() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let sql = "SELECT $1 FROM generate_series(1, 2) AS g(n)";
        let value = 7_i32.to_be_bytes().to_vec();
        // Describe 'S' describes the dummy parse, where `$1` is a NULL: the
        // declared INT4 must still reach the RowDescription.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("s", sql, &[OID_INT4]),
                describe_msg(b'S', "s"),
                bind_msg("p", "s", &[1], &[Some(value.clone())], &[1]),
                describe_msg(b'P', "p"),
                execute_msg("p", 0),
            ],
        )
        .await;
        // Statement and portal Describe both name the declared type, and each
        // series row is encoded as those int4 bytes.
        assert_eq!(tags(&frames), "1tT2TDDCZ");
        assert_eq!(error_code_or_empty(&frames), "");
        assert_eq!(every_row_description_oid(&frames), vec![OID_INT4; 2]);
        assert_eq!(completes(&frames), vec!["SELECT 2"]);
        assert_eq!(rows_of(&frames), vec![vec![Some(value.clone())]; 2]);

        // Without a Describe 'S', the portal's own parameter columns carry the
        // declared type into Describe 'P' and into the row encoding.
        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg("t", sql, &[OID_INT4]),
                bind_msg("q", "t", &[1], &[Some(value.clone())], &[1]),
                describe_msg(b'P', "q"),
                execute_msg("q", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12TDDCZ");
        assert_eq!(error_code_or_empty(&frames), "");
        assert_eq!(row_description_oids(&frames), vec![OID_INT4]);
        assert_eq!(completes(&frames), vec!["SELECT 2"]);
        assert_eq!(rows_of(&frames), vec![vec![Some(value.clone())]; 2]);
    }

    /// Review P2-1: a comment inside the projection is non-code for the
    /// projection scan, as it is for the parser, so the declared parameter type
    /// still reaches Describe 'S', Describe 'P' and the binary row encoding.
    #[tokio::test]
    async fn series_projection_reads_comments_as_the_parser_does() {
        let (addr, _guard) = start_server().await;
        let (mut stream, _state) = connect(addr).await;
        let value = 7_i32.to_be_bytes().to_vec();
        for (index, sql) in [
            // A line comment holding a `FROM`.
            "SELECT $1 -- from the source\nFROM generate_series(1, 2) AS g(n)",
            // A block comment holding one.
            "SELECT $1 /* FROM x */ FROM generate_series(1, 2) AS g(n)",
            // PostgreSQL nests block comments: the inner `*/` closes nothing.
            "SELECT $1 /* /* note */ still a comment */ FROM generate_series(1, 2) AS g(n)",
            // A comment between `FROM` and the source.
            "SELECT $1 FROM /* the source */ generate_series(1, 2) AS g(n)",
        ]
        .into_iter()
        .enumerate()
        {
            let statement = format!("s{index}");
            let portal = format!("p{index}");
            let frames = roundtrip(
                &mut stream,
                vec![
                    parse_msg(&statement, sql, &[OID_INT4]),
                    describe_msg(b'S', &statement),
                    bind_msg(&portal, &statement, &[1], &[Some(value.clone())], &[1]),
                    describe_msg(b'P', &portal),
                    execute_msg(&portal, 0),
                ],
            )
            .await;
            assert_eq!(tags(&frames), "1tT2TDDCZ", "{sql}");
            assert_eq!(error_code_or_empty(&frames), "", "{sql}");
            assert_eq!(
                every_row_description_oid(&frames),
                vec![OID_INT4; 2],
                "{sql}"
            );
            assert_eq!(completes(&frames), vec!["SELECT 2"], "{sql}");
            assert_eq!(
                rows_of(&frames),
                vec![vec![Some(value.clone())]; 2],
                "{sql}"
            );
        }
    }

    /// Loopback Trust authentication, not SCRAM: `AuthMode::select` trusts a
    /// pair that is loopback at both ends, so the tests below exercise the wire
    /// protocol, not credential verification.
    async fn start_authenticated_plaintext_server() -> (SocketAddr, tempfile::TempDir) {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let root_range = RootRange::new(temp_dir.path());
        root_range
            .ensure_bootstrapped()
            .await
            .expect("bootstrap root range");
        let shared = Arc::new(
            SharedDatabase::open_with_root_range(Arc::clone(&root_range))
                .await
                .expect("open shared database"),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("listener addr");
        tokio::spawn(async move {
            let _ = serve_on_with_copy_limits(
                listener,
                shared,
                CopyLimits::default(),
                startup::TlsOffering::plaintext(),
                test_verifiers(),
            )
            .await;
        });
        (addr, temp_dir)
    }

    /// One `pairs` row as its wire bytes. The whole-table reads below skip
    /// Describe, so no RowDescription announces a wire OID and the server
    /// encodes the engine's own storage types: `a` as eight-byte INT8, `b` and
    /// `v` as their text bytes.
    fn pair_row(a: i64, b: &str, v: &str) -> Vec<Option<Vec<u8>>> {
        vec![
            some(&a.to_be_bytes()),
            some(b.as_bytes()),
            some(v.as_bytes()),
        ]
    }

    /// Reads a named whole-table statement through a fresh unnamed portal with
    /// every column in binary format, then sorts the rows by their wire bytes,
    /// so a full-table assertion never depends on the scan order.
    async fn sorted_rows(stream: &mut TcpStream, statement: &str) -> Vec<Vec<Option<Vec<u8>>>> {
        let frames = roundtrip(
            stream,
            vec![
                bind_msg("", statement, &[], &[], &[1, 1, 1]),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(error_code_or_empty(&frames), "", "reading the whole table");
        let mut rows = rows_of(&frames);
        rows.sort();
        rows
    }

    /// ODB-SQL-30 Gap 2: end-to-end extended-protocol CRUD on a composite
    /// primary key table, including binary-format INT4 and TEXT Bind parameters.
    #[tokio::test]
    async fn composite_primary_key_extended_protocol_crud_and_binary_params() {
        let (addr, _guard) = start_authenticated_plaintext_server().await;
        let (mut stream, _state) = connect(addr).await;
        assert_eq!(
            query(
                &mut stream,
                "CREATE TABLE pairs (a INT, b TEXT, v TEXT, CONSTRAINT pairs_custom_pk PRIMARY KEY (a, b))"
            )
            .await
            .expect("create table"),
            (0, None)
        );

        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "ins_bin",
                    "INSERT INTO pairs VALUES ($1, $2, $3)",
                    &[OID_INT4, OID_TEXT, OID_TEXT],
                ),
                bind_msg(
                    "",
                    "ins_bin",
                    &[1, 1, 1],
                    &[some(&7_i32.to_be_bytes()), some(b"alpha"), some(b"initial")],
                    &[],
                ),
                execute_msg("", 0),
                bind_msg(
                    "",
                    "ins_bin",
                    &[0, 0, 0],
                    &[some(b"8"), some(b"beta"), some(b"second")],
                    &[],
                ),
                execute_msg("", 0),
                // Two more rows so that one shares the first key component
                // (a = 7) and another shares the second (b = 'alpha'): every
                // statement below then has a sibling that a regression dropping
                // either comparison would touch.
                bind_msg(
                    "",
                    "ins_bin",
                    &[0, 0, 0],
                    &[some(b"7"), some(b"gamma"), some(b"shared-a")],
                    &[],
                ),
                execute_msg("", 0),
                bind_msg(
                    "",
                    "ins_bin",
                    &[0, 0, 0],
                    &[some(b"9"), some(b"alpha"), some(b"shared-b")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12C2C2C2CZ");
        assert_eq!(completes(&frames), vec!["INSERT 0 1".to_owned(); 4]);

        let frames = roundtrip(
            &mut stream,
            vec![parse_msg("sel_all", "SELECT a, b, v FROM pairs", &[])],
        )
        .await;
        assert_eq!(tags(&frames), "1Z");
        assert_eq!(
            sorted_rows(&mut stream, "sel_all").await,
            vec![
                pair_row(7, "alpha", "initial"),
                pair_row(7, "gamma", "shared-a"),
                pair_row(8, "beta", "second"),
                pair_row(9, "alpha", "shared-b"),
            ]
        );

        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "sel_key",
                    "SELECT a, b, v FROM pairs WHERE a = $1 AND b = $2",
                    &[OID_INT4, OID_TEXT],
                ),
                bind_msg(
                    "",
                    "sel_key",
                    &[1, 1],
                    &[some(&7_i32.to_be_bytes()), some(b"alpha")],
                    &[1, 1, 0],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        // Exactly its own row: dropping `b =` would also return (7, gamma) and
        // dropping `a =` would also return (9, alpha).
        assert_eq!(tags(&frames), "12DCZ");
        assert_eq!(completes(&frames), vec!["SELECT 1"]);
        assert_eq!(rows_of(&frames), vec![pair_row(7, "alpha", "initial")]);

        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "upd_val",
                    "UPDATE pairs SET v = $1 WHERE a = $2 AND b = $3",
                    &[OID_TEXT, OID_INT4, OID_TEXT],
                ),
                bind_msg(
                    "",
                    "upd_val",
                    &[1, 1, 1],
                    &[some(b"updated"), some(&7_i32.to_be_bytes()), some(b"alpha")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12CZ");
        assert_eq!(completes(&frames), vec!["UPDATE 1"]);
        // One row changed: dropping `a =` would also rewrite (9, alpha) and
        // dropping `b =` would also rewrite (7, gamma), which this set shows.
        assert_eq!(
            sorted_rows(&mut stream, "sel_all").await,
            vec![
                pair_row(7, "alpha", "updated"),
                pair_row(7, "gamma", "shared-a"),
                pair_row(8, "beta", "second"),
                pair_row(9, "alpha", "shared-b"),
            ]
        );

        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "rekey",
                    "UPDATE pairs SET a = $1 WHERE a = $2 AND b = $3",
                    &[OID_INT4, OID_INT4, OID_TEXT],
                ),
                bind_msg(
                    "",
                    "rekey",
                    &[1, 1, 1],
                    &[
                        some(&70_i32.to_be_bytes()),
                        some(&7_i32.to_be_bytes()),
                        some(b"alpha"),
                    ],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12CZ");
        assert_eq!(completes(&frames), vec!["UPDATE 1"]);
        // Only (7, alpha) moved, to (70, alpha): the rows sharing one component
        // keep their key and their value.
        assert_eq!(
            sorted_rows(&mut stream, "sel_all").await,
            vec![
                pair_row(7, "gamma", "shared-a"),
                pair_row(8, "beta", "second"),
                pair_row(9, "alpha", "shared-b"),
                pair_row(70, "alpha", "updated"),
            ]
        );

        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg(
                    "",
                    "sel_key",
                    &[1, 1],
                    &[some(&7_i32.to_be_bytes()), some(b"alpha")],
                    &[],
                ),
                execute_msg("", 0),
                bind_msg(
                    "",
                    "sel_key",
                    &[1, 1],
                    &[some(&70_i32.to_be_bytes()), some(b"alpha")],
                    &[],
                ),
                execute_msg("", 0),
                bind_msg(
                    "",
                    "sel_key",
                    &[1, 1],
                    &[some(&7_i32.to_be_bytes()), some(b"gamma")],
                    &[],
                ),
                execute_msg("", 0),
                bind_msg(
                    "",
                    "sel_key",
                    &[1, 1],
                    &[some(&9_i32.to_be_bytes()), some(b"alpha")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        // The old key returns nothing, the new key returns the row, and each
        // sibling returns only its own row. Text format here, so `a` is digits.
        assert_eq!(tags(&frames), "2C2DC2DC2DCZ");
        assert_eq!(
            completes(&frames),
            vec!["SELECT 0", "SELECT 1", "SELECT 1", "SELECT 1"]
        );
        assert_eq!(
            rows_of(&frames),
            vec![
                vec![some(b"70"), some(b"alpha"), some(b"updated")],
                vec![some(b"7"), some(b"gamma"), some(b"shared-a")],
                vec![some(b"9"), some(b"alpha"), some(b"shared-b")],
            ]
        );

        // (9, gamma) shares `a` with (9, alpha) and `b` with (7, gamma), so the
        // DELETE below is the statement where dropping either comparison also
        // removes a second row: the tag and the surviving set both show it.
        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg(
                    "",
                    "ins_bin",
                    &[0, 0, 0],
                    &[some(b"9"), some(b"gamma"), some(b"both")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "2CZ");
        assert_eq!(completes(&frames), vec!["INSERT 0 1"]);
        assert_eq!(
            sorted_rows(&mut stream, "sel_all").await,
            vec![
                pair_row(7, "gamma", "shared-a"),
                pair_row(8, "beta", "second"),
                pair_row(9, "alpha", "shared-b"),
                pair_row(9, "gamma", "both"),
                pair_row(70, "alpha", "updated"),
            ]
        );

        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "del_key",
                    "DELETE FROM pairs WHERE a = $1 AND b = $2",
                    &[OID_INT4, OID_TEXT],
                ),
                bind_msg(
                    "",
                    "del_key",
                    &[1, 1],
                    &[some(&9_i32.to_be_bytes()), some(b"gamma")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12CZ");
        assert_eq!(completes(&frames), vec!["DELETE 1"]);
        // Only the targeted key is gone: both siblings keep their row and value.
        assert_eq!(
            sorted_rows(&mut stream, "sel_all").await,
            vec![
                pair_row(7, "gamma", "shared-a"),
                pair_row(8, "beta", "second"),
                pair_row(9, "alpha", "shared-b"),
                pair_row(70, "alpha", "updated"),
            ]
        );
        let frames = roundtrip(
            &mut stream,
            vec![
                bind_msg(
                    "",
                    "sel_key",
                    &[1, 1],
                    &[some(&9_i32.to_be_bytes()), some(b"gamma")],
                    &[],
                ),
                execute_msg("", 0),
                bind_msg(
                    "",
                    "sel_key",
                    &[1, 1],
                    &[some(&9_i32.to_be_bytes()), some(b"alpha")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "2C2DCZ");
        assert_eq!(completes(&frames), vec!["SELECT 0", "SELECT 1"]);
        assert_eq!(
            rows_of(&frames),
            vec![vec![some(b"9"), some(b"alpha"), some(b"shared-b")]]
        );
    }

    /// ODB-SQL-30 Gap 2: duplicate composite keys via Bind return 23505 with
    /// the constraint name, and NULL key Bind parameters return 23502.
    #[tokio::test]
    async fn composite_primary_key_extended_protocol_duplicate_and_null_errors() {
        let (addr, _guard) = start_authenticated_plaintext_server().await;
        let (mut stream, _state) = connect(addr).await;
        assert_eq!(
            query(
                &mut stream,
                "CREATE TABLE pairs (a INT, b TEXT, v TEXT, CONSTRAINT pairs_custom_pk PRIMARY KEY (a, b))"
            )
            .await
            .expect("create table"),
            (0, None)
        );

        let frames = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "ins",
                    "INSERT INTO pairs VALUES ($1, $2, $3)",
                    &[OID_INT4, OID_TEXT, OID_TEXT],
                ),
                bind_msg(
                    "",
                    "ins",
                    &[1, 1, 1],
                    &[some(&1_i32.to_be_bytes()), some(b"one"), some(b"v1")],
                    &[],
                ),
                execute_msg("", 0),
                bind_msg(
                    "",
                    "ins",
                    &[1, 1, 1],
                    &[some(&2_i32.to_be_bytes()), some(b"two"), some(b"v2")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&frames), "12C2CZ");

        let dup_insert = roundtrip(
            &mut stream,
            vec![
                bind_msg(
                    "",
                    "ins",
                    &[1, 1, 1],
                    &[some(&1_i32.to_be_bytes()), some(b"one"), some(b"dup")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(error_code(&dup_insert), "23505");
        assert_eq!(
            frame_error_field(&dup_insert, b'M').as_deref(),
            Some("duplicate key value violates unique constraint \"pairs_custom_pk\"")
        );
        assert_eq!(
            frame_error_field(&dup_insert, b'D').as_deref(),
            Some("Key (a, b)=(1, one) already exists.")
        );

        let dup_rekey = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "rekey",
                    "UPDATE pairs SET a = $1, b = $2 WHERE a = $3 AND b = $4",
                    &[OID_INT4, OID_TEXT, OID_INT4, OID_TEXT],
                ),
                bind_msg(
                    "",
                    "rekey",
                    &[1, 1, 1, 1],
                    &[
                        some(&1_i32.to_be_bytes()),
                        some(b"one"),
                        some(&2_i32.to_be_bytes()),
                        some(b"two"),
                    ],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(error_code(&dup_rekey), "23505");
        assert_eq!(
            frame_error_field(&dup_rekey, b'M').as_deref(),
            Some("duplicate key value violates unique constraint \"pairs_custom_pk\"")
        );

        for (label, expected_col, values) in [
            (
                "null first key column",
                "a",
                vec![None, some(b"x"), some(b"v")],
            ),
            (
                "null second key column",
                "b",
                vec![some(&9_i32.to_be_bytes()), None, some(b"v")],
            ),
        ] {
            let frames = roundtrip(
                &mut stream,
                vec![
                    bind_msg("", "ins", &[1, 1, 1], &values, &[]),
                    execute_msg("", 0),
                ],
            )
            .await;
            assert_eq!(error_code(&frames), "23502", "{label}");
            assert_eq!(
                frame_error_field(&frames, b'M').as_deref(),
                Some(
                    format!(
                        "null value in column \"{expected_col}\" of relation \"pairs\" violates NOT NULL constraint"
                    )
                    .as_str()
                ),
                "{label}"
            );
        }

        let null_update = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "null_upd",
                    "UPDATE pairs SET b = $1 WHERE a = $2 AND b = $3",
                    &[OID_TEXT, OID_INT4, OID_TEXT],
                ),
                bind_msg(
                    "",
                    "null_upd",
                    &[1, 1, 1],
                    &[None, some(&1_i32.to_be_bytes()), some(b"one")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(error_code(&null_update), "23502");
        assert_eq!(
            frame_error_field(&null_update, b'M').as_deref(),
            Some("null value in column \"b\" of relation \"pairs\" violates NOT NULL constraint")
        );

        // Omitted PK column in extended-protocol INSERT returns 23502 naming the missing PK column.
        let omitted_insert = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "ins_omit_b",
                    "INSERT INTO pairs (a, v) VALUES ($1, $2)",
                    &[OID_INT4, OID_TEXT],
                ),
                bind_msg(
                    "",
                    "ins_omit_b",
                    &[1, 1],
                    &[some(&9_i32.to_be_bytes()), some(b"v")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(error_code(&omitted_insert), "23502");
        assert_eq!(
            frame_error_field(&omitted_insert, b'M').as_deref(),
            Some("null value in column \"b\" of relation \"pairs\" violates NOT NULL constraint")
        );

        // Tuple-form row-value comparison `WHERE (a, b) = ($1, $2)` over extended protocol:
        // the SQL parser does not yet support row-value LHS expressions and rejects at Parse
        // with SQLSTATE 42601. This is a temporary characterisation, tracked as Track
        // ODB-SQL-32: PostgreSQL supports row-value equality, and 0A000 (feature_not_supported)
        // would be the interim code rather than 42601 (syntax_error).
        let tuple_where = roundtrip(
            &mut stream,
            vec![
                parse_msg(
                    "sel_tuple",
                    "SELECT a, b, v FROM pairs WHERE (a, b) = ($1, $2)",
                    &[OID_INT4, OID_TEXT],
                ),
                bind_msg(
                    "",
                    "sel_tuple",
                    &[1, 1],
                    &[some(&1_i32.to_be_bytes()), some(b"one")],
                    &[],
                ),
                execute_msg("", 0),
            ],
        )
        .await;
        assert_eq!(tags(&tuple_where), "EZ");
        assert_eq!(error_code(&tuple_where), "42601");
        assert_eq!(
            frame_error_field(&tuple_where, b'M').as_deref(),
            Some("sql error: unsupported WHERE predicate LHS expression: (a, b)")
        );

        // Every rejected write above left the table untouched: no partial
        // mutation survives a duplicate, NULL or omitted-key error.
        let frames = roundtrip(
            &mut stream,
            vec![parse_msg("sel_all", "SELECT a, b, v FROM pairs", &[])],
        )
        .await;
        assert_eq!(tags(&frames), "1Z");
        assert_eq!(
            sorted_rows(&mut stream, "sel_all").await,
            vec![pair_row(1, "one", "v1"), pair_row(2, "two", "v2")]
        );
    }
}
