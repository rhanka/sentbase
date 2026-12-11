use crate::database::{Session, SharedDatabase};
use anyhow::{Context, bail};
use opendb_common::OpenDbError;
use opendb_sql::{
    ast::{QueryResult, Statement},
    parser::parse,
};
use opendb_storage::commit_stream::Value;
use std::{collections::HashMap, net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[derive(Clone, Debug, Default)]
struct ExtendedSession {
    statements: HashMap<String, PreparedStatement>,
    portals: HashMap<String, BoundPortal>,
}

#[derive(Clone, Debug)]
struct PreparedStatement {
    sql: String,
}

#[derive(Clone, Debug)]
struct BoundPortal {
    sql_substituted: String,
}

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

        match tag {
            b'Q' => {
                let sql = cstring_payload(&payload)?;
                execute_simple_query(&mut stream, &mut database, sql).await?;
            }
            b'P' => handle_parse(&mut stream, &mut session, &payload).await?,
            b'B' => handle_bind(&mut stream, &mut session, &payload).await?,
            b'D' => handle_describe(&mut stream, &session, &payload).await?,
            b'E' => handle_execute(&mut stream, &mut database, &session, &payload).await?,
            b'C' => handle_close(&mut stream, &mut session, &payload).await?,
            b'H' => {
                // Flush is a no-op at this layer; flush happens after every write.
            }
            b'S' => write_ready_for_query(&mut stream).await?,
            b'X' => return Ok(()),
            _ => {
                write_error_response(&mut stream, &format!("unsupported message tag {tag}"))
                    .await?;
                write_ready_for_query(&mut stream).await?;
            }
        }
    }
}

async fn handle_parse(
    stream: &mut TcpStream,
    session: &mut ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<()> {
    let mut cursor = 0usize;
    let statement_name = read_cstring_from(payload, &mut cursor)?;
    let sql = read_cstring_from(payload, &mut cursor)?;
    // Skip the parameter-type OID array; Sprint 12 substitutes textually and
    // does not consult declared OIDs.
    if cursor + 2 > payload.len() {
        bail!("Parse payload truncated before param count");
    }
    let _param_count = read_u16_at(payload, &mut cursor)?;
    let _ = cursor;
    session.statements.insert(
        statement_name.to_owned(),
        PreparedStatement {
            sql: sql.to_owned(),
        },
    );
    write_message(stream, b'1', &[]).await
}

async fn handle_bind(
    stream: &mut TcpStream,
    session: &mut ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<()> {
    let mut cursor = 0usize;
    let portal_name = read_cstring_from(payload, &mut cursor)?.to_owned();
    let statement_name = read_cstring_from(payload, &mut cursor)?.to_owned();
    let statement = session
        .statements
        .get(&statement_name)
        .ok_or_else(|| anyhow::anyhow!("unknown statement {statement_name}"))?
        .clone();

    // Parameter format codes.
    let format_count = read_u16_at(payload, &mut cursor)?;
    let mut formats: Vec<u16> = Vec::with_capacity(format_count as usize);
    for _ in 0..format_count {
        formats.push(read_u16_at(payload, &mut cursor)?);
    }
    // Parameter values.
    let value_count = read_u16_at(payload, &mut cursor)?;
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
    // Skip result-format-codes; Sprint 12 always emits text.
    let result_format_count = read_u16_at(payload, &mut cursor)?;
    cursor += result_format_count as usize * 2;
    let _ = cursor;

    let sql_substituted = substitute_parameters(&statement.sql, &values, &formats)?;
    session
        .portals
        .insert(portal_name, BoundPortal { sql_substituted });
    write_message(stream, b'2', &[]).await
}

async fn handle_describe(
    stream: &mut TcpStream,
    _session: &ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<()> {
    // For Sprint 12 we do not infer columns at describe time. Drizzle accepts
    // `NoData` ('n') here and re-discovers the RowDescription during Execute.
    if payload.is_empty() {
        bail!("Describe payload too short");
    }
    let _kind = payload[0];
    write_message(stream, b'n', &[]).await
}

async fn handle_execute(
    stream: &mut TcpStream,
    database: &mut Session,
    session: &ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<()> {
    let mut cursor = 0usize;
    let portal_name = read_cstring_from(payload, &mut cursor)?.to_owned();
    let _max_rows = read_i32_at(payload, &mut cursor)?;
    let portal = session
        .portals
        .get(&portal_name)
        .ok_or_else(|| anyhow::anyhow!("unknown portal {portal_name}"))?
        .clone();
    execute_extended_query(stream, database, &portal.sql_substituted).await
}

async fn handle_close(
    stream: &mut TcpStream,
    session: &mut ExtendedSession,
    payload: &[u8],
) -> anyhow::Result<()> {
    if payload.len() < 2 {
        bail!("Close payload too short");
    }
    let kind = payload[0];
    let mut cursor = 1usize;
    let name = read_cstring_from(payload, &mut cursor)?.to_owned();
    if kind == b'S' {
        session.statements.remove(&name);
    } else if kind == b'P' {
        session.portals.remove(&name);
    }
    write_message(stream, b'3', &[]).await
}

async fn execute_extended_query(
    stream: &mut TcpStream,
    database: &mut Session,
    sql: &str,
) -> anyhow::Result<()> {
    let result = match parse(sql) {
        // The copy payload only exists in the simple-query protocol, so a COPY
        // reached through Parse/Bind/Execute is refused instead of being
        // reported as an empty `COPY 0`.
        Ok(Statement::CopyFromStdin { .. }) => Err(OpenDbError::Sql(
            "COPY ... FROM STDIN is not supported in the extended query protocol".to_owned(),
        )),
        Ok(statement) => database.execute(statement).await,
        Err(error) => Err(error),
    };

    write_query_result(stream, result, false).await
}

/// Sprint 12: substitute `$1`/`$2`/... placeholders with the parameter
/// values as inline SQL literals. Both text-mode and binary-mode bytes
/// are decoded as UTF-8 strings and quoted (text mode is what Drizzle
/// emits by default).
fn substitute_parameters(
    sql: &str,
    values: &[Option<Vec<u8>>],
    formats: &[u16],
) -> anyhow::Result<String> {
    let mut output = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let ch = bytes[i];
        if ch == b'\'' {
            // Copy the entire quoted literal verbatim.
            output.push('\'');
            i += 1;
            while i < bytes.len() {
                let c = bytes[i];
                output.push(c as char);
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
            let value = values
                .get(index - 1)
                .ok_or_else(|| anyhow::anyhow!("bind value {index} missing"))?;
            let format = formats.get(index - 1).copied().unwrap_or(0);
            output.push_str(&render_bind_value(value.as_deref(), format)?);
            i = j;
            continue;
        }
        output.push(ch as char);
        i += 1;
    }
    Ok(output)
}

fn render_bind_value(value: Option<&[u8]>, _format: u16) -> anyhow::Result<String> {
    match value {
        None => Ok("NULL".to_string()),
        Some(bytes) => {
            let text = std::str::from_utf8(bytes)
                .context("bind value is not valid UTF-8 (binary mode not supported)")?;
            // Sprint 12 minimum: always quote with single quotes and escape
            // single-quote inner. The parser distinguishes between integer /
            // float / boolean / NULL literals; if the original SQL gives the
            // column type expectation, the executor coerces appropriately.
            // We still pass numeric-looking strings unquoted so an `INSERT
            // INTO t (id) VALUES ($1)` against an INT column receives an
            // INT literal, not a TEXT literal.
            if looks_numeric_or_boolean(text) {
                Ok(text.to_owned())
            } else {
                Ok(format!("'{}'", text.replace('\'', "''")))
            }
        }
    }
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
        Ok(statement @ Statement::CopyFromStdin { .. }) => {
            return run_copy_from_stdin(stream, database, statement).await;
        }
        Ok(statement) => database.execute(statement).await,
        Err(error) => Err(error),
    };

    write_query_result(stream, result, true).await
}

/// Drives one `COPY ... FROM STDIN` through the copy sub-protocol:
/// `CopyInResponse`, the `CopyData` stream, then `CopyDone`. Nothing reaches
/// the SQL layer before `CopyDone`, so a `CopyFail` (or a client that hangs up)
/// leaves the table untouched.
async fn run_copy_from_stdin(
    stream: &mut TcpStream,
    database: &mut Session,
    statement: Statement,
) -> anyhow::Result<()> {
    // Resolve the target columns first: an unknown table is reported like any
    // other failing statement, before a single byte of data is accepted.
    let columns = match database.copy_target_columns(&statement).await {
        Ok(columns) => columns,
        Err(error) => return write_query_result(stream, Err(error), true).await,
    };
    write_copy_in_response(stream, columns.len()).await?;

    let mut payload: Vec<u8> = Vec::new();
    loop {
        let Some((tag, frame)) = read_tagged_frame(stream).await? else {
            // The client disappeared mid-copy: drop the payload.
            return Ok(());
        };
        match tag {
            b'd' => payload.extend_from_slice(&frame),
            b'c' => break,
            b'f' => {
                let message = cstring_payload(&frame).unwrap_or("COPY from stdin failed");
                // PostgreSQL reports a client CopyFail as a canceled query.
                write_sqlstate_error(stream, "57014", message).await?;
                write_ready_for_query(stream).await?;
                return Ok(());
            }
            // Flush has nothing to flush: responses are written per message.
            b'H' => {}
            b'X' => return Ok(()),
            other => {
                write_sqlstate_error(
                    stream,
                    "08P01",
                    &format!(
                        "unexpected message tag '{}' during COPY from stdin",
                        char::from(other)
                    ),
                )
                .await?;
                write_ready_for_query(stream).await?;
                return Ok(());
            }
        }
    }

    // A multi-byte character may straddle two CopyData frames, so the payload
    // is joined as bytes and validated once.
    let data = match String::from_utf8(payload) {
        Ok(data) => data,
        Err(_) => {
            return write_query_result(
                stream,
                Err(OpenDbError::InvalidInput(
                    "22P04: COPY data is not valid UTF-8".to_owned(),
                )),
                true,
            )
            .await;
        }
    };
    let result = database.execute(statement.with_copy_data(data)).await;
    write_query_result(stream, result, true).await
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
    write_ready_for_query(stream).await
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

async fn write_ready_for_query(stream: &mut TcpStream) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    push_ready_for_query(&mut buffer)?;
    stream.write_all(&buffer).await?;
    Ok(())
}

fn push_ready_for_query(buffer: &mut Vec<u8>) -> anyhow::Result<()> {
    push_message(buffer, b'Z', b"I")
}

fn push_command_complete(buffer: &mut Vec<u8>, tag: &str) -> anyhow::Result<()> {
    let mut payload = Vec::from(tag.as_bytes());
    payload.push(0);
    push_message(buffer, b'C', &payload)
}

fn push_row_description(
    buffer: &mut Vec<u8>,
    columns: &[String],
    column_types: &[opendb_storage::commit_stream::ColumnType],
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
        payload.extend_from_slice(&0_i16.to_be_bytes());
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
                Value::Json(_) => ColumnType::Json,
                Value::Null => ColumnType::Text,
            };
        }
    }
    resolved
}

fn push_data_row(buffer: &mut Vec<u8>, row: &[Value]) -> anyhow::Result<()> {
    let mut payload = Vec::new();
    payload.extend_from_slice(
        &u16::try_from(row.len())
            .context("too many row values")?
            .to_be_bytes(),
    );
    for value in row {
        // Sprint 17.5: pgwire DataRow encodes SQL NULL as a field length of
        // -1 (i32 big-endian) with no payload bytes. Writing length 0 with
        // no payload is treated as an empty string by pg clients, which
        // surfaced as `gateConfig: ""` / `description: ""` on Drizzle.
        if matches!(value, Value::Null) {
            payload.extend_from_slice(&(-1_i32).to_be_bytes());
            continue;
        }
        let text = value_to_text(value);
        payload.extend_from_slice(
            &i32::try_from(text.len())
                .context("field is too large")?
                .to_be_bytes(),
        );
        payload.extend_from_slice(text.as_bytes());
    }
    push_message(buffer, b'D', &payload)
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
    push_error_response_with_sqlstate(&mut buffer, "XX000", message, None)?;
    stream.write_all(&buffer).await?;
    Ok(())
}

/// Writes one ErrorResponse carrying an explicit SQLSTATE and no HINT. Used for
/// protocol-level failures (copy cancel, protocol violation) that do not come
/// from the SQL layer.
async fn write_sqlstate_error(
    stream: &mut TcpStream,
    sqlstate: &str,
    message: &str,
) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    push_error_response_with_sqlstate(&mut buffer, sqlstate, message, None)?;
    stream.write_all(&buffer).await?;
    Ok(())
}

/// `CopyInResponse`: overall format 0 (COPY data is text, whichever copy format
/// decodes it) plus one text format code per target column.
async fn write_copy_in_response(stream: &mut TcpStream, columns: usize) -> anyhow::Result<()> {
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
    let (code, message, hint) = error_code_message_hint(error);
    push_error_response_with_sqlstate(buffer, code, &message, hint.as_deref())
}

/// Decode an error into its wire SQLSTATE, message, and optional HINT.
///
/// The SQL layer may prefix a message with `<SQLSTATE>: ` (for codes the
/// coarse variant mapping below cannot express, such as 54001, 22P02, 22P04,
/// 42883, and 57014); the prefix is consumed here and the remainder is sent as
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
    for code in ["54001", "22P02", "22P04", "42883", "57014"] {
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
        OpenDbError::Storage(_) => "XX000",
    }
}

fn push_error_response_with_sqlstate(
    buffer: &mut Vec<u8>,
    sqlstate: &str,
    message: &str,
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
    ready_for_query: bool,
) -> anyhow::Result<()> {
    let mut buffer = Vec::new();
    match result {
        Ok(QueryResult::Command { tag }) => push_command_complete(&mut buffer, &tag)?,
        Ok(QueryResult::Rows {
            columns,
            column_types,
            rows,
        }) => {
            let row_count = rows.len();
            let resolved_types = resolve_row_description_types(&columns, &column_types, &rows);
            push_row_description(&mut buffer, &columns, &resolved_types)?;
            for row in rows {
                push_data_row(&mut buffer, &row)?;
            }
            push_command_complete(&mut buffer, &format!("SELECT {row_count}"))?;
        }
        Err(error) => push_open_db_error_response(&mut buffer, &error)?,
    }
    if ready_for_query {
        push_ready_for_query(&mut buffer)?;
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
        send_simple_query(stream, sql).await?;
        let (rows, error, _tags) = read_query_results(stream).await?;
        Ok((rows, error))
    }

    /// Writes one simple-query frame without consuming the response.
    async fn send_simple_query(stream: &mut TcpStream, sql: &str) -> anyhow::Result<()> {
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

    /// Decodes the first DataRow of a response into its fields: `None` is SQL
    /// NULL (field length -1).
    fn data_row_fields(payload: &[u8]) -> anyhow::Result<Vec<Option<String>>> {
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
    /// Returns the announced overall format and column count.
    async fn start_copy(stream: &mut TcpStream, sql: &str) -> anyhow::Result<(u8, u16)> {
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

    /// Writes one copy sub-protocol frame: `d` CopyData, `c` CopyDone, `f`
    /// CopyFail.
    async fn write_copy_frame(
        stream: &mut TcpStream,
        tag: u8,
        payload: &[u8],
    ) -> anyhow::Result<()> {
        let mut frame = vec![tag];
        frame.extend_from_slice(&(payload.len() as i32 + 4).to_be_bytes());
        frame.extend_from_slice(payload);
        stream.write_all(&frame).await?;
        Ok(())
    }

    async fn send_copy_data(stream: &mut TcpStream, data: &str) -> anyhow::Result<()> {
        write_copy_frame(stream, b'd', data.as_bytes()).await
    }

    async fn send_copy_done(stream: &mut TcpStream) -> anyhow::Result<()> {
        write_copy_frame(stream, b'c', &[]).await
    }

    async fn send_copy_fail(stream: &mut TcpStream, message: &str) -> anyhow::Result<()> {
        let mut payload = message.as_bytes().to_vec();
        payload.push(0);
        write_copy_frame(stream, b'f', &payload).await
    }

    /// Extracts the SQLSTATE from an ErrorResponse. The payload is a sequence of
    /// `field-type byte + cstring value` pairs terminated by an empty field, so
    /// the type byte comes first and the value right after it.
    fn error_message_code(payload: &[u8]) -> String {
        let mut cursor = 0usize;
        while let Some(&field_type) = payload.get(cursor) {
            if field_type == 0 {
                break;
            }
            cursor += 1;
            let Ok(value) = read_cstring_from(payload, &mut cursor) else {
                break;
            };
            if field_type == b'C' {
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

    /// Boots one ephemeral pgwire server over a fresh root range. The returned
    /// temp dir keeps the durable files alive for the whole test.
    async fn serve_temp_node() -> (SocketAddr, tempfile::TempDir) {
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
                b'D' if first.is_none() => first = Some(data_row_fields(&payload)?),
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
        let (addr, _temp_dir) = serve_temp_node().await;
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
        let (addr, _temp_dir) = serve_temp_node().await;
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
        let (addr, _temp_dir) = serve_temp_node().await;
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
            Some("22023"),
            "a duplicate key fails the copy like it fails an INSERT"
        );
        assert_eq!(
            query(&mut client, "SELECT * FROM accounts")
                .await
                .expect("select all"),
            (0, None),
            "no row of a failed copy may survive"
        );

        // The same rule holds for a field that does not match its column type:
        // 22P04, PostgreSQL's bad-copy-data code.
        start_copy(&mut client, "COPY accounts FROM STDIN")
            .await
            .expect("copy start");
        send_copy_data(&mut client, "1\tAda\nnot-a-number\tGrace\n")
            .await
            .expect("bad field payload");
        send_copy_done(&mut client).await.expect("copy done");

        let (_, error, _) = read_query_results(&mut client).await.expect("copy result");
        assert_eq!(error.as_deref(), Some("22P04"));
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
        let (addr, _temp_dir) = serve_temp_node().await;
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
        let (addr, _temp_dir) = serve_temp_node().await;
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
        let (addr, _temp_dir) = serve_temp_node().await;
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
}
