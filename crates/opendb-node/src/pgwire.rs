use crate::database::{Session, SharedDatabase};
use anyhow::{Context, bail};
use opendb_common::OpenDbError;
use opendb_sql::ast::QueryResult;
#[cfg(test)]
use opendb_sql::parser::parse;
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
                if execute_simple_query(&mut stream, &mut database, sql).await? {
                    // Fatal 08007: the error is already sent; close
                    // before any pipelined statement (design §3.6).
                    return Ok(());
                }
            }
            b'P' => handle_parse(&mut stream, &mut session, &payload).await?,
            b'B' => handle_bind(&mut stream, &mut session, &payload).await?,
            b'D' => handle_describe(&mut stream, &session, &payload).await?,
            b'E' => {
                if handle_execute(&mut stream, &mut database, &session, &payload).await? {
                    return Ok(());
                }
            }
            b'C' => handle_close(&mut stream, &mut session, &payload).await?,
            b'H' => {
                // Flush is a no-op at this layer; flush happens after every write.
            }
            b'S' => write_ready_for_query(&mut stream, database.transaction_status()).await?,
            b'X' => return Ok(()),
            _ => {
                write_error_response(&mut stream, &format!("unsupported message tag {tag}"))
                    .await?;
                write_ready_for_query(&mut stream, database.transaction_status()).await?;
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
) -> anyhow::Result<bool> {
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
) -> anyhow::Result<bool> {
    let result = database.execute_sql(sql).await;
    let fatal = matches!(result, Err(OpenDbError::OutcomeUnknown(_)));
    write_query_result(stream, result, None).await?;
    Ok(fatal)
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
) -> anyhow::Result<bool> {
    let result = database.execute_sql(sql).await;
    let fatal = matches!(result, Err(OpenDbError::OutcomeUnknown(_)));
    // Fatal 08007 gets no ReadyForQuery; the caller closes the session.
    let ready = if fatal {
        None
    } else {
        Some(database.transaction_status())
    };
    write_query_result(stream, result, ready).await?;
    Ok(fatal)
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
                Value::Json(_) | Value::JsonKey { .. } => ColumnType::Json,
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
    // Design §3.6: 08007 is fatal — FATAL severity, then the session
    // closes without ReadyForQuery (handled by the query drivers).
    if matches!(error, OpenDbError::OutcomeUnknown(_)) {
        let (_, message, hint) = error_code_message_hint(error);
        return push_error_response_with_severity(
            buffer,
            "FATAL",
            "08007",
            &message,
            None,
            hint.as_deref(),
        );
    }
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
        return (
            "57P03",
            "the database system is starting up".to_owned(),
            hint,
        );
    }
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
        "54001", "54000", "08007", "57P03", "22P02", "42883", "22003", "0A000", "42704", "42P07",
        "40001", "40P01", "25P01", "25P02", "23505", "23502", "42P10", "42P01", "22023", "42601",
        "XX000",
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
        OpenDbError::NotLeader { .. } | OpenDbError::Busy(_) => "57P03",
        OpenDbError::OutcomeUnknown(_) => "08007",
        OpenDbError::SerializationFailure(_) => "40001",
        OpenDbError::NumericValueOutOfRange(_) => "22003",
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
    push_error_response_with_severity(buffer, "ERROR", sqlstate, message, detail, hint)
}

fn push_error_response_with_severity(
    buffer: &mut Vec<u8>,
    severity: &str,
    sqlstate: &str,
    message: &str,
    detail: Option<&str>,
    hint: Option<&str>,
) -> anyhow::Result<()> {
    let mut payload = Vec::new();
    payload.push(b'S');
    payload.extend_from_slice(severity.as_bytes());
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
            push_row_description(&mut buffer, &columns, &resolved_types)?;
            for row in rows {
                push_data_row(&mut buffer, &row)?;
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
            let _ = serve_on(listener, shared).await;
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
}
