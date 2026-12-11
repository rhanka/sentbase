use crate::database::{Session, SharedDatabase};
use anyhow::{Context, bail};
use opendb_common::OpenDbError;
use opendb_sql::{ast::QueryResult, parser::parse};
use opendb_storage::commit_stream::{ColumnType, Value};
use std::{collections::HashMap, net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[derive(Clone, Debug, Default)]
struct ExtendedSession {
    statements: HashMap<String, PreparedStatement>,
    portals: HashMap<String, BoundPortal>,
    /// Set after an extended-protocol error: every message up to the next
    /// Sync is discarded, as PostgreSQL does.
    failed: bool,
}

#[derive(Clone, Debug)]
struct PreparedStatement {
    sql: String,
    /// Parameter type OIDs declared in Parse (0 = unspecified).
    param_oids: Vec<i32>,
}

#[derive(Clone, Debug)]
struct BoundPortal {
    sql_substituted: String,
    /// Result-column format codes from Bind (0 = text, 1 = binary).
    result_formats: Vec<u16>,
    state: PortalState,
}

/// Execution progress of a portal. The statement runs once, on the first
/// Execute; a row-limited Execute then drains the buffered rows in chunks.
#[derive(Clone, Debug)]
enum PortalState {
    Fresh,
    Active { rows: Vec<Vec<Value>>, next: usize },
    Done,
}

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

/// Serves the pgwire protocol. Each accepted connection owns one `Session`, so
/// BEGIN/COMMIT/ROLLBACK state is per connection and concurrent sessions never
/// share a transaction buffer (B.4). Session creation is not serialised: every
/// connection attaches its own projection over the shared `SharedDatabase`
/// concurrently, and cross-session ordering is handled by the write sequencer
/// inside it, not by a listener lock.
pub async fn serve(addr: SocketAddr, shared: Arc<SharedDatabase>) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind pgwire listener on {addr}"))?;
    tracing::info!(%addr, "pgwire listener ready");
    serve_on(listener, shared).await
}

/// Accepts connections on an already-bound listener. Lets tests drive the wire
/// protocol on an ephemeral port instead of racing a fixed one.
pub async fn serve_on(listener: TcpListener, shared: Arc<SharedDatabase>) -> anyhow::Result<()> {
    let addr = listener.local_addr().context("read pgwire listener addr")?;
    tracing::info!(%addr, "pgwire listener ready");

    loop {
        let (stream, peer) = listener.accept().await.context("accept pgwire client")?;
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            if let Err(error) = handle_connection(stream, shared).await {
                tracing::debug!(%peer, %error, "pgwire connection closed");
            }
        });
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    shared: Arc<SharedDatabase>,
) -> anyhow::Result<()> {
    stream
        .set_nodelay(true)
        .context("disable Nagle on pgwire client socket")?;
    loop {
        let startup = read_untagged_frame(&mut stream).await?;
        let code = read_i32(&startup)?;
        if code == SSL_REQUEST_CODE {
            stream.write_all(b"N").await?;
            continue;
        }
        if code != PROTOCOL_VERSION_3 {
            bail!("unsupported startup protocol version {code}");
        }
        break;
    }

    write_startup_ok(&mut stream).await?;

    // One session per connection: the transaction buffer lives and dies with
    // this connection loop.
    let mut database = Session::open((*shared).clone()).await?;
    let mut session = ExtendedSession::default();

    loop {
        let Some((tag, payload)) = read_tagged_frame(&mut stream).await? else {
            return Ok(());
        };

        if session.failed && matches!(tag, b'P' | b'B' | b'D' | b'E' | b'C' | b'H') {
            // Error recovery: skip everything until Sync.
            continue;
        }

        let outcome = match tag {
            b'Q' => {
                let sql = cstring_payload(&payload)?;
                execute_simple_query(&mut stream, &mut database, sql).await?;
                continue;
            }
            b'P' => handle_parse(&mut stream, &mut session, &payload).await,
            b'B' => handle_bind(&mut stream, &mut session, &payload).await,
            b'D' => handle_describe(&mut stream, &session, &payload).await,
            b'E' => handle_execute(&mut stream, &mut database, &mut session, &payload).await,
            b'C' => handle_close(&mut stream, &mut session, &payload).await,
            b'H' => {
                // Flush is a no-op at this layer; flush happens after every write.
                continue;
            }
            b'S' => {
                session.failed = false;
                write_ready_for_query(&mut stream, database.transaction_status()).await?;
                continue;
            }
            b'X' => return Ok(()),
            _ => {
                write_error_response(&mut stream, &format!("unsupported message tag {tag}"))
                    .await?;
                write_ready_for_query(&mut stream, database.transaction_status()).await?;
                continue;
            }
        };

        match outcome {
            Ok(Flow::Ok) => {}
            Ok(Flow::Failed) => session.failed = true,
            Err(error) => {
                if error.downcast_ref::<std::io::Error>().is_some() {
                    return Err(error);
                }
                let (code, message) = match error.downcast_ref::<ProtocolError>() {
                    Some(protocol) => (protocol.code, protocol.message.clone()),
                    None => ("08P01", format!("{error:#}")),
                };
                let mut buffer = Vec::new();
                push_error_response_with_sqlstate(&mut buffer, code, &message, None)?;
                stream.write_all(&buffer).await?;
                session.failed = true;
            }
        }
    }
}

async fn handle_parse(
    stream: &mut TcpStream,
    session: &mut ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<Flow> {
    let mut cursor = 0usize;
    let statement_name = read_cstring_from(payload, &mut cursor)?;
    let sql = read_cstring_from(payload, &mut cursor)?;
    let param_count = read_u16_at(payload, &mut cursor)?;
    let mut param_oids = Vec::with_capacity(param_count as usize);
    for _ in 0..param_count {
        param_oids.push(read_i32_at(payload, &mut cursor)?);
    }
    if !statement_name.is_empty() && session.statements.contains_key(statement_name) {
        return Err(protocol_error(
            "42P05",
            format!("prepared statement \"{statement_name}\" already exists"),
        ));
    }
    session.statements.insert(
        statement_name.to_owned(),
        PreparedStatement {
            sql: sql.to_owned(),
            param_oids,
        },
    );
    write_message(stream, b'1', &[]).await?;
    Ok(Flow::Ok)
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

async fn handle_bind(
    stream: &mut TcpStream,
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

    // Parameter format codes.
    let format_count = read_u16_at(payload, &mut cursor)?;
    let mut formats: Vec<u16> = Vec::with_capacity(format_count as usize);
    for _ in 0..format_count {
        formats.push(read_u16_at(payload, &mut cursor)?);
    }
    // Parameter values.
    let value_count = read_u16_at(payload, &mut cursor)?;
    if formats.len() > 1 && formats.len() != value_count as usize {
        return Err(protocol_error(
            "08P01",
            format!(
                "bind message has {} parameter formats but {value_count} parameters",
                formats.len()
            ),
        ));
    }
    let mut values: Vec<Option<Vec<u8>>> = Vec::with_capacity(value_count as usize);
    for index in 0..value_count {
        let len = read_i32_at(payload, &mut cursor)?;
        if len < 0 {
            values.push(None);
        } else {
            let len = len as usize;
            if cursor + len > payload.len() {
                bail!("Bind payload truncated at param {index}");
            }
            values.push(Some(payload[cursor..cursor + len].to_vec()));
            cursor += len;
        }
    }
    // Result-column format codes.
    let result_format_count = read_u16_at(payload, &mut cursor)?;
    let mut result_formats = Vec::with_capacity(result_format_count as usize);
    for _ in 0..result_format_count {
        let code = read_u16_at(payload, &mut cursor)?;
        if code > 1 {
            return Err(protocol_error(
                "08P01",
                format!("unsupported result format code {code}"),
            ));
        }
        result_formats.push(code);
    }

    let sql_substituted =
        substitute_parameters(&statement.sql, &values, &formats, &statement.param_oids)?;
    session.portals.insert(
        portal_name,
        BoundPortal {
            sql_substituted,
            result_formats,
            state: PortalState::Fresh,
        },
    );
    write_message(stream, b'2', &[]).await?;
    Ok(Flow::Ok)
}

async fn handle_describe(
    stream: &mut TcpStream,
    _session: &ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<Flow> {
    // We do not infer columns at describe time. Drizzle accepts `NoData`
    // ('n') here; the RowDescription follows the first Execute of the portal.
    if payload.is_empty() {
        bail!("Describe payload too short");
    }
    let _kind = payload[0];
    write_message(stream, b'n', &[]).await?;
    Ok(Flow::Ok)
}

async fn handle_execute(
    stream: &mut TcpStream,
    database: &mut Session,
    session: &mut ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<Flow> {
    let mut cursor = 0usize;
    let portal_name = read_cstring_from(payload, &mut cursor)?.to_owned();
    let max_rows = read_i32_at(payload, &mut cursor)?;
    let max_rows = usize::try_from(max_rows).unwrap_or(0);
    let portal = session.portals.get_mut(&portal_name).ok_or_else(|| {
        protocol_error("34000", format!("portal \"{portal_name}\" does not exist"))
    })?;

    let mut buffer = Vec::new();
    if matches!(portal.state, PortalState::Fresh) {
        let result = match parse(&portal.sql_substituted) {
            Ok(statement) => database.execute(statement).await,
            Err(error) => Err(error),
        };
        match result {
            Err(error) => {
                push_open_db_error_response(&mut buffer, &error)?;
                stream.write_all(&buffer).await?;
                return Ok(Flow::Failed);
            }
            Ok(QueryResult::Command { tag }) => {
                push_command_complete(&mut buffer, &tag)?;
                portal.state = PortalState::Done;
                stream.write_all(&buffer).await?;
                return Ok(Flow::Ok);
            }
            Ok(QueryResult::Rows {
                columns,
                column_types,
                rows,
            }) => {
                let types = resolve_row_description_types(&columns, &column_types, &rows);
                let formats = &portal.result_formats;
                if formats.len() > 1 && formats.len() != columns.len() {
                    return Err(protocol_error(
                        "08P01",
                        format!(
                            "bind message has {} result formats but query has {} columns",
                            formats.len(),
                            columns.len()
                        ),
                    ));
                }
                let described: Vec<u16> = (0..columns.len())
                    .map(|index| format_for(formats, index))
                    .collect();
                push_row_description(&mut buffer, &columns, &types, &described)?;
                portal.state = PortalState::Active { rows, next: 0 };
            }
        }
    }

    match &mut portal.state {
        PortalState::Active { rows, next } => {
            let remaining = rows.len() - *next;
            let take = if max_rows == 0 {
                remaining
            } else {
                remaining.min(max_rows)
            };
            let formats = portal.result_formats.clone();
            for row in &rows[*next..*next + take] {
                push_data_row(&mut buffer, row, &formats)?;
            }
            *next += take;
            if *next < rows.len() {
                push_message(&mut buffer, b's', &[])?;
            } else {
                push_command_complete(&mut buffer, &format!("SELECT {take}"))?;
                portal.state = PortalState::Done;
            }
        }
        PortalState::Done => push_command_complete(&mut buffer, "SELECT 0")?,
        PortalState::Fresh => unreachable!("fresh portal is executed above"),
    }
    stream.write_all(&buffer).await?;
    Ok(Flow::Ok)
}

async fn handle_close(
    stream: &mut TcpStream,
    session: &mut ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<Flow> {
    if payload.len() < 2 {
        bail!("Close payload too short");
    }
    let kind = payload[0];
    let mut cursor = 1usize;
    let name = read_cstring_from(payload, &mut cursor)?.to_owned();
    match kind {
        b'S' => {
            session.statements.remove(&name);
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

/// Substitutes `$1`/`$2`/... placeholders with the parameter values as inline
/// SQL literals. Text-format values keep the historical heuristic (numeric and
/// boolean looking text is emitted bare, anything else is quoted); binary
/// values are decoded according to the declared parameter type OID.
fn substitute_parameters(
    sql: &str,
    values: &[Option<Vec<u8>>],
    formats: &[u16],
    param_oids: &[i32],
) -> anyhow::Result<String> {
    let mut output: Vec<u8> = Vec::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let ch = bytes[i];
        if ch == b'\'' {
            // Copy the entire quoted literal verbatim.
            output.push(b'\'');
            i += 1;
            while i < bytes.len() {
                let c = bytes[i];
                output.push(c);
                i += 1;
                if c == b'\'' {
                    break;
                }
            }
            continue;
        }
        if ch == b'$' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            let number_str = std::str::from_utf8(&bytes[i + 1..j])?;
            let index: usize = number_str.parse().context("invalid $N parameter")?;
            if index == 0 {
                return Err(protocol_error("42P02", "there is no parameter $0"));
            }
            let value = values.get(index - 1).ok_or_else(|| {
                protocol_error(
                    "08P01",
                    format!(
                        "bind message supplies {} parameters, but prepared statement requires at least {index}",
                        values.len()
                    ),
                )
            })?;
            let format = format_for(formats, index - 1);
            let oid = param_oids.get(index - 1).copied().unwrap_or(0);
            output.extend_from_slice(render_bind_value(value.as_deref(), format, oid)?.as_bytes());
            i = j;
            continue;
        }
        output.push(ch);
        i += 1;
    }
    String::from_utf8(output).context("substituted SQL is not valid UTF-8")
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
    std::str::from_utf8(bytes).map_err(|_| invalid_binary(type_name, "invalid UTF-8"))
}

fn render_bind_value(value: Option<&[u8]>, format: u16, oid: i32) -> anyhow::Result<String> {
    let Some(bytes) = value else {
        return Ok("NULL".to_string());
    };
    if format == 0 {
        let text = std::str::from_utf8(bytes)
            .map_err(|_| protocol_error("22021", "invalid byte sequence for encoding UTF8"))?;
        // Text mode: numeric-looking strings are passed unquoted so an
        // `INSERT INTO t (id) VALUES ($1)` against an INT column receives an
        // INT literal, not a TEXT literal.
        return if looks_numeric_or_boolean(text) {
            Ok(text.to_owned())
        } else {
            Ok(quote_literal(text))
        };
    }
    render_binary_value(bytes, oid)
}

/// Decodes one binary-format parameter into a SQL literal. With an
/// unspecified OID (0) the type is inferred: 2/4/8 bytes are big-endian
/// integers, valid UTF-8 is text, 16 other bytes are a uuid, anything else is
/// bytea.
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
            let unix = micros
                .checked_add(PG_EPOCH_OFFSET_MICROS)
                .ok_or_else(|| invalid_binary("timestamp", "out of range"))?;
            Ok(quote_literal(&format_timestamp_micros(unix)))
        }
        OID_JSONB => {
            let Some((&version, body)) = bytes.split_first() else {
                return Err(invalid_binary("jsonb", "empty value"));
            };
            if version != 1 {
                return Err(invalid_binary("jsonb", "unsupported version"));
            }
            Ok(quote_literal(utf8_param(body, "jsonb")?))
        }
        OID_JSON => Ok(quote_literal(utf8_param(bytes, "json")?)),
        0 => match bytes.len() {
            2 => Ok(i16::from_be_bytes(fixed(bytes, "smallint")?).to_string()),
            4 => Ok(i32::from_be_bytes(fixed(bytes, "integer")?).to_string()),
            8 => Ok(i64::from_be_bytes(fixed(bytes, "bigint")?).to_string()),
            _ => match std::str::from_utf8(bytes) {
                Ok(text) => Ok(quote_literal(text)),
                Err(_) if bytes.len() == 16 => {
                    Ok(quote_literal(&format_uuid(&fixed::<16>(bytes, "uuid")?)))
                }
                Err(_) => Ok(quote_literal(&format!("\\x{}", hex(bytes)))),
            },
        },
        other => Err(protocol_error(
            "0A000",
            format!("binary parameters of type OID {other} are not supported"),
        )),
    }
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
    stream: &mut TcpStream,
    database: &mut Session,
    sql: &str,
) -> anyhow::Result<()> {
    let result = match parse(sql) {
        Ok(statement) => database.execute(statement).await,
        Err(error) => Err(error),
    };

    write_query_result(stream, result, Some(database.transaction_status())).await
}

async fn read_untagged_frame(stream: &mut TcpStream) -> anyhow::Result<Vec<u8>> {
    let len = read_len(stream).await?;
    let payload_len = checked_payload_len(len)?;
    let mut payload = vec![0_u8; payload_len];
    stream.read_exact(&mut payload).await?;
    Ok(payload)
}

async fn read_tagged_frame(stream: &mut TcpStream) -> anyhow::Result<Option<(u8, Vec<u8>)>> {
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

async fn read_len(stream: &mut TcpStream) -> anyhow::Result<u32> {
    let mut len = [0_u8; 4];
    stream.read_exact(&mut len).await?;
    Ok(u32::from_be_bytes(len))
}

fn checked_payload_len(len: u32) -> anyhow::Result<usize> {
    let len = usize::try_from(len).context("frame length does not fit usize")?;
    if !(4..=MAX_FRAME_LEN).contains(&len) {
        bail!("invalid pgwire frame length {len}");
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
    std::str::from_utf8(sql).context("simple query payload is not utf8")
}

async fn write_startup_ok(stream: &mut TcpStream) -> anyhow::Result<()> {
    write_authentication_ok(stream).await?;
    write_parameter_status(stream, "server_version", "16.0").await?;
    write_parameter_status(stream, "client_encoding", "UTF8").await?;
    write_parameter_status(stream, "DateStyle", "ISO").await?;
    write_ready_for_query(stream, b'I').await
}

async fn write_authentication_ok(stream: &mut TcpStream) -> anyhow::Result<()> {
    write_message(stream, b'R', &0_i32.to_be_bytes()).await
}

async fn write_parameter_status(
    stream: &mut TcpStream,
    key: &str,
    value: &str,
) -> anyhow::Result<()> {
    let mut payload = Vec::new();
    payload.extend_from_slice(key.as_bytes());
    payload.push(0);
    payload.extend_from_slice(value.as_bytes());
    payload.push(0);
    write_message(stream, b'S', &payload).await
}

async fn write_ready_for_query(stream: &mut TcpStream, status: u8) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    push_ready_for_query(&mut buffer, status)?;
    stream.write_all(&buffer).await?;
    Ok(())
}

fn push_ready_for_query(buffer: &mut Vec<u8>, status: u8) -> anyhow::Result<()> {
    push_message(buffer, b'Z', &[status])
}

fn push_command_complete(buffer: &mut Vec<u8>, tag: &str) -> anyhow::Result<()> {
    let mut payload = Vec::from(tag.as_bytes());
    payload.push(0);
    push_message(buffer, b'C', &payload)
}

fn push_row_description(
    buffer: &mut Vec<u8>,
    columns: &[String],
    column_types: &[ColumnType],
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
        let oid = column_types
            .get(index)
            .map(oid_for_column_type)
            .unwrap_or(25);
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

fn push_data_row(buffer: &mut Vec<u8>, row: &[Value], formats: &[u16]) -> anyhow::Result<()> {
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
            value_to_binary(value)
        } else {
            value_to_text(value).into_bytes()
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

/// Binary (format code 1) encoding of a result value, matching the OID reported
/// in the RowDescription: int8, bool, float8, timestamp (microseconds since
/// 2000-01-01), jsonb (version byte 1 followed by the JSON text), text.
fn value_to_binary(value: &Value) -> Vec<u8> {
    match value {
        Value::Int64(value) => value.to_be_bytes().to_vec(),
        Value::Text(value) => value.as_bytes().to_vec(),
        Value::Bool(value) => vec![u8::from(*value)],
        Value::Float64(value) => value.to_be_bytes().to_vec(),
        Value::Timestamp(value) => (value - PG_EPOCH_OFFSET_MICROS).to_be_bytes().to_vec(),
        Value::Json(value) => {
            let mut out = vec![1_u8];
            out.extend_from_slice(
                serde_json::to_string(value)
                    .unwrap_or_else(|_| "null".to_string())
                    .as_bytes(),
            );
            out
        }
        Value::Null => Vec::new(),
    }
}

fn value_to_text(value: &Value) -> String {
    match value {
        Value::Int64(value) => value.to_string(),
        Value::Text(value) => value.clone(),
        Value::Bool(true) => "t".to_string(),
        Value::Bool(false) => "f".to_string(),
        Value::Float64(value) => format!("{value}"),
        Value::Timestamp(value) => format_timestamp_micros(*value),
        Value::Json(value) => serde_json::to_string(value).unwrap_or_else(|_| "null".to_string()),
        Value::JsonKey { canonical, json } => json.as_ref().unwrap_or(canonical).clone(),
        Value::Null => String::new(),
    }
}

fn format_timestamp_micros(micros: i64) -> String {
    // Microseconds since 1970-01-01 (UTC, no timezone). For Sprint 6 we
    // accept a partial implementation that handles the common case
    // (non-negative). Negative values still render but with seconds
    // offset semantics — refined in a later sprint.
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000) as u32;
    let datetime =
        chrono::DateTime::from_timestamp(secs, frac * 1_000).unwrap_or_else(chrono::Utc::now);
    datetime.format("%Y-%m-%d %H:%M:%S%.6f").to_string()
}

async fn write_error_response(stream: &mut TcpStream, message: &str) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    push_error_response_with_sqlstate(&mut buffer, "XX000", message, None, None)?;
    stream.write_all(&buffer).await?;
    Ok(())
}

fn push_open_db_error_response(buffer: &mut Vec<u8>, error: &OpenDbError) -> anyhow::Result<()> {
    if let OpenDbError::DuplicateKey { detail, .. } = error {
        return push_error_response_with_sqlstate(
            buffer,
            sqlstate(error),
            &error.to_string(),
            Some(detail),
            None,
        );
    }
    let (code, message, hint) = error_code_message_hint(error);
    push_error_response_with_sqlstate(buffer, code, &message, None, hint.as_deref())
}

/// Decode an error into its wire SQLSTATE, message, and optional HINT.
///
/// The SQL layer may prefix a message with `<SQLSTATE>: ` (for codes the
/// coarse variant mapping below cannot express, such as 54001, 22P02,
/// and 42883); the prefix is consumed here and the remainder is sent as
/// the clean PostgreSQL message. A `\nHINT:  ` suffix likewise becomes
/// the protocol HINT field instead of part of the message. Errors
/// without a prefix keep the variant mapping and the rendered text.
fn error_code_message_hint(error: &OpenDbError) -> (&'static str, String, Option<String>) {
    let rendered = error.to_string();
    let inner = [
        "invalid input: ",
        "sql error: ",
        "not found: ",
        "storage error: ",
    ]
    .iter()
    .find_map(|prefix| rendered.strip_prefix(prefix))
    .unwrap_or(&rendered);
    for code in [
        "54001", "22P02", "42883", "22003", "0A000", "42704", "42P07", "40001", "40P01", "25P02",
    ] {
        if let Some(rest) = inner.strip_prefix(&format!("{code}: ")) {
            let (message, hint) = split_hint(rest);
            return (code, message.to_owned(), hint);
        }
    }
    let (message, hint) = split_hint(&rendered);
    (sqlstate(error), message.to_owned(), hint)
}

fn split_hint(message: &str) -> (&str, Option<String>) {
    match message.split_once("\nHINT:  ") {
        Some((head, hint)) => (head, Some(hint.to_owned())),
        None => (message, None),
    }
}

fn sqlstate(error: &OpenDbError) -> &'static str {
    match error {
        OpenDbError::NotLeader { .. } => "57P03",
        OpenDbError::Sql(_) => "42601",
        OpenDbError::NotFound(_) => "42P01",
        OpenDbError::InvalidInput(_) => "22023",
        OpenDbError::DuplicateKey { .. } => "23505",
        OpenDbError::InvalidConflictTarget => "42P10",
        OpenDbError::NotNullViolation { .. } => "23502",
        OpenDbError::Storage(_) => "XX000",
    }
}

fn push_error_response_with_sqlstate(
    buffer: &mut Vec<u8>,
    sqlstate: &str,
    message: &str,
    detail: Option<&str>,
    hint: Option<&str>,
) -> anyhow::Result<()> {
    let mut payload = Vec::new();
    payload.push(b'S');
    payload.extend_from_slice(b"ERROR");
    payload.push(0);
    payload.push(b'C');
    payload.extend_from_slice(sqlstate.as_bytes());
    payload.push(0);
    payload.push(b'M');
    payload.extend_from_slice(message.as_bytes());
    payload.push(0);
    if let Some(detail) = detail {
        payload.push(b'D');
        payload.extend_from_slice(detail.as_bytes());
        payload.push(0);
    }
    if let Some(hint) = hint {
        payload.push(b'H');
        payload.extend_from_slice(hint.as_bytes());
        payload.push(0);
    }
    payload.push(0);
    push_message(buffer, b'E', &payload)
}

async fn write_message(stream: &mut TcpStream, tag: u8, payload: &[u8]) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    push_message(&mut buffer, tag, payload)?;
    stream.write_all(&buffer).await?;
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
    stream: &mut TcpStream,
    result: Result<QueryResult, OpenDbError>,
    ready_for_query: Option<u8>,
) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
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
            push_row_description(&mut buffer, &columns, &resolved_types, &[])?;
            for row in rows {
                push_data_row(&mut buffer, &row, &[])?;
            }
            let tag = command_tag.unwrap_or_else(|| format!("SELECT {row_count}"));
            push_command_complete(&mut buffer, &tag)?;
        }
        Err(error) => push_open_db_error_response(&mut buffer, &error)?,
    }
    if let Some(status) = ready_for_query {
        push_ready_for_query(&mut buffer, status)?;
    }
    stream.write_all(&buffer).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::SharedDatabase;
    use opendb_consensus::root_range::RootRange;

    /// Opens one client connection and completes the startup handshake, the
    /// way the node does before it runs the session loop.
    async fn connect(addr: SocketAddr) -> (TcpStream, ExtendedSession) {
        let mut stream = TcpStream::connect(addr).await.expect("connect pgwire");
        stream.set_nodelay(true).expect("disable Nagle");
        // StartupMessage: length then protocol version, then the terminator.
        let mut startup = PROTOCOL_VERSION_3.to_be_bytes().to_vec();
        startup.extend_from_slice(&0_i32.to_be_bytes());
        let mut frame = ((startup.len() + 4) as i32).to_be_bytes().to_vec();
        frame.extend_from_slice(&startup);
        stream.write_all(&frame).await.expect("write startup");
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
        let (rows, error, _) = query_with_tag(stream, sql).await?;
        Ok((rows, error))
    }

    async fn query_with_tag(
        stream: &mut TcpStream,
        sql: &str,
    ) -> anyhow::Result<(usize, Option<String>, Option<String>)> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&(payload.len() as i32 + 4).to_be_bytes());
        frame.extend_from_slice(&payload);
        stream.write_all(&frame).await?;

        let mut error = None;
        let mut rows = 0usize;
        let mut command = None;
        loop {
            let Some((tag, payload)) = read_tagged_frame(stream).await? else {
                bail!("connection closed while reading {sql}");
            };
            match tag {
                b'E' => error = Some(error_message_code(&payload)),
                b'D' => rows += 1,
                b'C' => command = Some(cstring_payload(&payload)?.to_owned()),
                b'Z' => return Ok((rows, error, command)),
                _ => {}
            }
        }
    }

    /// Extracts SQLSTATE from ErrorResponse fields (one type byte and a C string).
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

        assert_eq!(sqlstate(&error), "57P03");
    }

    #[test]
    fn sql_errors_use_syntax_error_sqlstate() {
        assert_eq!(
            sqlstate(&OpenDbError::Sql("bad query".to_string())),
            "42601"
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
        let server = tokio::spawn(serve_on(listener, shared));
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
        let server = tokio::spawn(serve_on(listener, shared));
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
            let _ = serve_on(listener, shared).await;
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
            let _ = serve_on(listener, shared).await;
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
            let _ = serve_on(listener, shared).await;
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

    async fn start_server() -> (SocketAddr, tempfile::TempDir) {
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
            let _ = serve_on(listener, shared).await;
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

    fn parse_msg(name: &str, sql: &str, oids: &[i32]) -> Vec<u8> {
        let mut p = Vec::new();
        cstr(&mut p, name);
        cstr(&mut p, sql);
        p.extend_from_slice(&(oids.len() as u16).to_be_bytes());
        for oid in oids {
            p.extend_from_slice(&oid.to_be_bytes());
        }
        frame(b'P', &p)
    }

    fn bind_msg(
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

    fn execute_msg(portal: &str, max_rows: i32) -> Vec<u8> {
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

    fn sync_msg() -> Vec<u8> {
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
        assert_eq!(render(&jsonb, OID_JSONB), r#"'{"a":1}'"#);
        // Unspecified OID: inferred from the length.
        assert_eq!(render(&9_i32.to_be_bytes(), 0), "9");
        assert_eq!(render(b"abc", 0), "'abc'");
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

        let (rows, error) = query(&mut stream, "SELECT * FROM m").await.expect("select");
        assert_eq!((rows, error), (2, None));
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
        // Parse x2, Bind x2, then per Execute: [T] D.. (s | C).
        assert_eq!(tags(&frames), "1122TDDsTDsDDsDDCDCZ");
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
        assert_eq!(tags(&frames), "1122 33TDC3Z".replace(' ', ""));

        let frames = roundtrip(&mut stream, vec![execute_msg("p1", 0)]).await;
        assert_eq!(error_code(&frames), "34000");
        let frames = roundtrip(&mut stream, vec![bind_msg("p3", "s1", &[], &[], &[])]).await;
        assert_eq!(error_code(&frames), "26000");
        let frames = roundtrip(&mut stream, vec![bind_msg("p3", "s2", &[], &[], &[])]).await;
        assert_eq!(tags(&frames), "2Z");
        // Duplicate named statements and portals are refused.
        let frames = roundtrip(&mut stream, vec![parse_msg("s2", "SELECT 3", &[])]).await;
        assert_eq!(error_code(&frames), "42P05");
        let frames = roundtrip(&mut stream, vec![bind_msg("p3", "s2", &[], &[], &[])]).await;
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
}
