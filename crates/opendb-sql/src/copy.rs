//! Decoders for the `COPY ... FROM STDIN` payload (Phase A.11).
//!
//! The wire layer buffers the `CopyData` stream (bounded, see the node's
//! `OPENDB_COPY_MAX_BYTES`) and hands the whole payload to the engine, so the
//! decoders here work on a complete `&str` and report the first malformed
//! record as PostgreSQL `22P04` (bad copy file format) with a `CONTEXT` line
//! naming the physical input line. Two encodings are supported, matching `COPY`
//! in text and CSV format:
//!
//! - text: tab-delimited by default, `\N` for NULL, backslash escapes,
//!   `\.` alone on a line as the end-of-data marker;
//! - CSV: comma-delimited by default, `"` quoting (a quote may open anywhere in
//!   a field, whitespace around it is data), doubled quotes, an unquoted empty
//!   field as NULL, embedded newlines inside quotes and an optional header.
//!
//! Both formats fix the record terminator (LF, CRLF or CR) at the first
//! unescaped, unquoted line end and reject any later terminator of another
//! style, as PostgreSQL does.
//!
//! Field typing belongs to the executor: a decoder only reports `None` for a
//! NULL field and the field text otherwise.

use crate::ast::{CopyFormat, CopyOptions};
use opendb_common::{OpenDbError, OpenDbResult};

/// One decoded record: its physical input line (the last line of the record
/// when it spans several, header lines included) and its fields, where `None`
/// is SQL NULL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CopyRow {
    pub line: usize,
    pub fields: Vec<Option<String>>,
}

/// Builds an error carrying an explicit SQLSTATE prefix. pgwire decodes the
/// prefix, following the convention already used for `22P02` / `54001` /
/// `42883`; `\nDETAIL:  `, `\nHINT:  ` and `\nCONTEXT:  ` suffixes become the
/// matching protocol fields.
pub(crate) fn copy_error(code: &str, message: impl std::fmt::Display) -> OpenDbError {
    OpenDbError::InvalidInput(format!("{code}: {message}"))
}

/// Reports a malformed payload as PostgreSQL `22P04`
/// (`bad_copy_file_format`).
pub(crate) fn bad_copy_data(message: impl std::fmt::Display) -> OpenDbError {
    copy_error("22P04", message)
}

/// PostgreSQL `22021` (`character_not_in_repertoire`) for a decoded field
/// that is not valid UTF-8, naming the first offending byte.
pub(crate) fn invalid_encoding_error(byte: u8) -> OpenDbError {
    copy_error(
        "22021",
        format!("invalid byte sequence for encoding \"UTF8\": 0x{byte:02x}"),
    )
}

/// The `22021` message for an embedded NUL, NUL being the `0x00` case.
fn nul_message() -> String {
    "invalid byte sequence for encoding \"UTF8\": 0x00".to_owned()
}

/// PostgreSQL's `CONTEXT` text for a COPY input line.
pub(crate) fn copy_context(table: &str, line: usize) -> String {
    format!("COPY {table}, line {line}")
}

/// Appends a `CONTEXT:` suffix to an error message, keeping its variant.
pub(crate) fn append_context(error: OpenDbError, context: &str) -> OpenDbError {
    let suffix = |message: String| format!("{message}\nCONTEXT:  {context}");
    match error {
        OpenDbError::InvalidInput(message) => OpenDbError::InvalidInput(suffix(message)),
        OpenDbError::Sql(message) => OpenDbError::Sql(suffix(message)),
        OpenDbError::NotFound(message) => OpenDbError::NotFound(suffix(message)),
        other => other,
    }
}

/// Per-field overhead charged against the decoded-memory budget: the
/// `Option<String>` slot in the row vector plus allocator rounding.
const FIELD_OVERHEAD_BYTES: usize = 32;
/// Per-record overhead charged against the decoded-memory budget.
const ROW_OVERHEAD_BYTES: usize = 32;

/// Default decoded-memory budget in bytes, mirroring the wire layer's
/// `OPENDB_COPY_MAX_BYTES` default. The wire layer pins its configured value
/// into the copy binding; this is the bound for payloads decoded without one.
pub const DEFAULT_MAX_DECODED_BYTES: usize = 64 * 1024 * 1024;

/// Bounds applied while decoding, so a payload is refused as soon as any
/// bound is crossed instead of after it has been buffered in full.
pub struct CopyDecodeLimits<'a> {
    /// More than this many data records fail with `54000`.
    pub max_rows: usize,
    /// Decoded-memory budget in bytes: field contents plus per-field and
    /// per-row overhead. Crossing it fails with `54000`.
    pub max_decoded_bytes: usize,
    /// Column names in field order when the target is known; a record with
    /// more fields fails during decoding (`22P04`), and a short record
    /// names the first missing column. `None` leaves the count unbounded.
    pub expected_columns: Option<&'a [String]>,
}

/// Decodes a `COPY ... FROM STDIN` payload into records, in wire order.
pub fn parse_records(
    options: &CopyOptions,
    data: &str,
    table: &str,
    limits: CopyDecodeLimits<'_>,
) -> OpenDbResult<Vec<CopyRow>> {
    let mut reader = Reader {
        data,
        bytes: data.as_bytes(),
        table,
        eol: None,
        decoded_bytes: 0,
        max_decoded_bytes: limits.max_decoded_bytes,
        expected_columns: limits.expected_columns,
    };
    match options.format {
        CopyFormat::Text => reader.read_text(options, limits.max_rows),
        CopyFormat::Csv => reader.read_csv(options, limits.max_rows),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Eol {
    Lf,
    CrLf,
    Cr,
}

/// How a field scan stopped.
enum End {
    Delimiter,
    /// A record terminator of the given byte length.
    Terminator(usize),
    Eof,
}

struct Reader<'a> {
    data: &'a str,
    bytes: &'a [u8],
    table: &'a str,
    /// Record terminator style, fixed by the first one met.
    eol: Option<Eol>,
    /// Decoded-memory charge accumulated so far, header fields included.
    decoded_bytes: usize,
    max_decoded_bytes: usize,
    expected_columns: Option<&'a [String]>,
}

/// Physical lines spanned by `bytes`: one per LF, plus one per lone CR.
fn count_newlines(bytes: &[u8]) -> usize {
    let mut count = 0;
    for (index, &byte) in bytes.iter().enumerate() {
        if byte == b'\n' || (byte == b'\r' && bytes.get(index + 1) != Some(&b'\n')) {
            count += 1;
        }
    }
    count
}

impl Reader<'_> {
    fn terminator_at(&self, index: usize) -> Option<(Eol, usize)> {
        match self.bytes.get(index) {
            Some(b'\n') => Some((Eol::Lf, 1)),
            Some(b'\r') if self.bytes.get(index + 1) == Some(&b'\n') => Some((Eol::CrLf, 2)),
            Some(b'\r') => Some((Eol::Cr, 1)),
            _ => None,
        }
    }

    /// Error carrying the physical line `at` falls on, for a record that
    /// started at `record_start` on line `first_line`.
    fn fail(
        &self,
        (record_start, first_line): (usize, usize),
        at: usize,
        code: &str,
        message: &str,
        hint: Option<&str>,
    ) -> OpenDbError {
        let end = at.min(self.bytes.len());
        let line = first_line + count_newlines(&self.bytes[record_start.min(end)..end]);
        let mut text = message.to_owned();
        if let Some(hint) = hint {
            text.push_str("\nHINT:  ");
            text.push_str(hint);
        }
        text.push_str("\nCONTEXT:  ");
        text.push_str(&copy_context(self.table, line));
        copy_error(code, text)
    }

    /// Charges `bytes` of decoded memory; crossing the budget fails with
    /// `54000` before anything further is decoded or retained.
    fn charge(&mut self, bytes: usize) -> OpenDbResult<()> {
        self.decoded_bytes = self.decoded_bytes.saturating_add(bytes);
        if self.decoded_bytes > self.max_decoded_bytes {
            return Err(decoded_limit_error(self.max_decoded_bytes));
        }
        Ok(())
    }

    /// Charges one decoded field of `content_len` bytes.
    fn charge_field(&mut self, content_len: usize) -> OpenDbResult<()> {
        self.charge(content_len.saturating_add(FIELD_OVERHEAD_BYTES))
    }

    /// True when charging `bytes` more would cross the decoded budget.
    fn would_exceed(&self, bytes: usize) -> bool {
        self.decoded_bytes.saturating_add(bytes) > self.max_decoded_bytes
    }

    /// Refuses a field beyond the expected column count before it is scanned,
    /// so an over-wide record is never decoded in full. Header records are
    /// skipped without a count check, as before.
    fn check_next_field(
        &self,
        fields_len: usize,
        is_data: bool,
        record: (usize, usize),
        at: usize,
    ) -> OpenDbResult<()> {
        if is_data
            && let Some(expected) = self.expected_columns
            && fields_len >= expected.len()
        {
            return Err(self.fail(
                record,
                at,
                "22P04",
                "extra data after last expected column",
                None,
            ));
        }
        Ok(())
    }

    /// Refuses a short record at its end, naming the first missing column.
    fn check_record_width(
        &self,
        fields_len: usize,
        is_data: bool,
        record: (usize, usize),
        record_end: usize,
    ) -> OpenDbResult<()> {
        if is_data
            && let Some(expected) = self.expected_columns
            && fields_len < expected.len()
        {
            let name = &expected[fields_len];
            return Err(self.fail(
                record,
                record_end,
                "22P04",
                &format!("missing data for column \"{name}\""),
                None,
            ));
        }
        Ok(())
    }

    /// Fixes the terminator style on first use and rejects a different one
    /// afterwards. `quoted_context` is the CSV wording ("unquoted ...").
    fn check_eol(
        &mut self,
        kind: Eol,
        record: (usize, usize),
        at: usize,
        csv: bool,
    ) -> OpenDbResult<()> {
        match self.eol {
            None => {
                self.eol = Some(kind);
                Ok(())
            }
            Some(style) if style == kind => Ok(()),
            Some(_) => {
                let (what, escape) = if kind == Eol::Lf {
                    ("newline", "\\n")
                } else {
                    ("carriage return", "\\r")
                };
                let (message, hint) = if csv {
                    (
                        format!("unquoted {what} found in data"),
                        format!("Use quoted CSV field to represent {what}."),
                    )
                } else {
                    (
                        format!("literal {what} found in data"),
                        format!("Use \"{escape}\" to represent {what}."),
                    )
                };
                Err(self.fail(record, at, "22P04", &message, Some(&hint)))
            }
        }
    }

    /// `\.` followed by a record terminator or the end of the data.
    fn dot_marker_at(&self, index: usize) -> bool {
        self.bytes.get(index) == Some(&b'\\')
            && self.bytes.get(index + 1) == Some(&b'.')
            && (index + 2 >= self.bytes.len() || self.terminator_at(index + 2).is_some())
    }

    /// The end-of-data marker is only recognised at a record boundary, where it
    /// must stand alone on its line.
    fn at_end_marker(&mut self, record: (usize, usize), csv: bool) -> OpenDbResult<bool> {
        let index = record.0;
        if !self.dot_marker_at(index) {
            return Ok(false);
        }
        if let Some((kind, _)) = self.terminator_at(index + 2) {
            self.check_eol(kind, record, index + 2, csv)?;
        }
        Ok(true)
    }

    fn read_text(&mut self, options: &CopyOptions, max_rows: usize) -> OpenDbResult<Vec<CopyRow>> {
        let delimiter = options.delimiter();
        let null_marker = options.null_marker();
        let len = self.bytes.len();
        let mut rows: Vec<CopyRow> = Vec::new();
        let mut skip_header = options.header;
        let mut index = 0usize;
        let mut line = 1usize;
        while index < len {
            let record = (index, line);
            if self.at_end_marker(record, false)? {
                break;
            }
            let is_data = !skip_header;
            self.charge(ROW_OVERHEAD_BYTES)?;
            let mut fields: Vec<Option<String>> = Vec::new();
            let mut field_start = index;
            let (record_end, next) = loop {
                self.check_next_field(fields.len(), is_data, record, field_start)?;
                let (field_end, end) = self.scan_text_field(field_start, delimiter, record)?;
                let raw = &self.data[field_start..field_end];
                // Decoded text is never longer than its raw field, so the
                // budget can refuse a field before it is allocated.
                if self.would_exceed(raw.len().saturating_add(FIELD_OVERHEAD_BYTES)) {
                    return Err(decoded_limit_error(self.max_decoded_bytes));
                }
                let field = if raw == null_marker {
                    None
                } else {
                    Some(
                        decode_text_field(raw)
                            .map_err(|error| self.relocate(error, record, field_end))?,
                    )
                };
                self.charge_field(field.as_ref().map_or(0, String::len))?;
                fields.push(field);
                match end {
                    End::Delimiter => field_start = field_end + 1,
                    End::Terminator(width) => break (field_end, field_end + width),
                    End::Eof => break (len, len),
                }
            };
            self.check_record_width(fields.len(), is_data, record, record_end)?;
            let last_line = line + count_newlines(&self.bytes[index..record_end]);
            index = next;
            line = last_line + 1;
            if skip_header {
                skip_header = false;
                continue;
            }
            if rows.len() >= max_rows {
                return Err(row_limit_error(max_rows));
            }
            rows.push(CopyRow {
                line: last_line,
                fields,
            });
        }
        Ok(rows)
    }

    /// Adds the CONTEXT line to an escape-decoding error.
    fn relocate(&self, error: OpenDbError, record: (usize, usize), at: usize) -> OpenDbError {
        let end = at.min(self.bytes.len());
        let line = record.1 + count_newlines(&self.bytes[record.0.min(end)..end]);
        append_context(error, &copy_context(self.table, line))
    }

    /// Scans one text-format field and reports what ended it. A backslash
    /// shields the next byte, so an escaped delimiter or newline stays inside
    /// the field; an unescaped `\.` followed by a line end outside a record
    /// start is a corrupt end marker.
    fn scan_text_field(
        &mut self,
        start: usize,
        delimiter: u8,
        record: (usize, usize),
    ) -> OpenDbResult<(usize, End)> {
        let len = self.bytes.len();
        let mut index = start;
        while let Some(&byte) = self.bytes.get(index) {
            if byte == b'\\' {
                if self.dot_marker_at(index) {
                    return Err(self.fail(
                        record,
                        index,
                        "22P04",
                        "end-of-copy marker corrupt",
                        None,
                    ));
                }
                let escaped_crlf = self.bytes.get(index + 1) == Some(&b'\r')
                    && self.bytes.get(index + 2) == Some(&b'\n');
                index = (index + if escaped_crlf { 3 } else { 2 }).min(len);
                continue;
            }
            if byte == delimiter {
                return Ok((index, End::Delimiter));
            }
            if let Some((kind, width)) = self.terminator_at(index) {
                self.check_eol(kind, record, index, false)?;
                return Ok((index, End::Terminator(width)));
            }
            index += 1;
        }
        Ok((len, End::Eof))
    }

    fn read_csv(&mut self, options: &CopyOptions, max_rows: usize) -> OpenDbResult<Vec<CopyRow>> {
        let delimiter = options.delimiter();
        let quote = options.quote();
        let null_marker = options.null_marker();
        let len = self.bytes.len();
        let mut rows: Vec<CopyRow> = Vec::new();
        let mut skip_header = options.header;
        let mut index = 0usize;
        let mut line = 1usize;
        while index < len {
            let record = (index, line);
            if self.at_end_marker(record, true)? {
                break;
            }
            let is_data = !skip_header;
            self.charge(ROW_OVERHEAD_BYTES)?;
            let mut fields: Vec<Option<String>> = Vec::new();
            let mut field_start = index;
            let (record_end, next) = loop {
                self.check_next_field(fields.len(), is_data, record, field_start)?;
                let (value, quoted, field_end, end) =
                    self.scan_csv_field(field_start, delimiter, quote, record)?;
                let field = if !quoted && value == null_marker {
                    None
                } else {
                    Some(value)
                };
                self.charge_field(field.as_ref().map_or(0, String::len))?;
                fields.push(field);
                match end {
                    End::Delimiter => field_start = field_end + 1,
                    End::Terminator(width) => break (field_end, field_end + width),
                    End::Eof => break (len, len),
                }
            };
            self.check_record_width(fields.len(), is_data, record, record_end)?;
            let last_line = line + count_newlines(&self.bytes[index..record_end]);
            index = next;
            line = last_line + 1;
            if skip_header {
                skip_header = false;
                continue;
            }
            if rows.len() >= max_rows {
                return Err(row_limit_error(max_rows));
            }
            rows.push(CopyRow {
                line: last_line,
                fields,
            });
        }
        Ok(rows)
    }

    /// Scans one CSV field. A quote opens or closes a quoted section anywhere in
    /// the field (PostgreSQL keeps the bytes around it, whitespace included), a
    /// doubled quote inside a quoted section is one literal quote, and a line
    /// end inside quotes is data. Returns the value, whether any quote was seen
    /// (a quoted value is never NULL), the offset of the terminator and what
    /// ended the field.
    fn scan_csv_field(
        &mut self,
        start: usize,
        delimiter: u8,
        quote: u8,
        record: (usize, usize),
    ) -> OpenDbResult<(String, bool, usize, End)> {
        let len = self.bytes.len();
        let mut index = start;
        let mut value: Vec<u8> = Vec::new();
        let mut in_quote = false;
        let mut quoted = false;
        let (field_end, end) = loop {
            let Some(&byte) = self.bytes.get(index) else {
                if in_quote {
                    return Err(self.fail(
                        record,
                        len,
                        "22P04",
                        "unterminated CSV quoted field",
                        None,
                    ));
                }
                break (len, End::Eof);
            };
            if in_quote {
                if byte == quote {
                    if self.bytes.get(index + 1) == Some(&quote) {
                        value.push(quote);
                        index += 2;
                    } else {
                        in_quote = false;
                        index += 1;
                    }
                } else {
                    value.push(byte);
                    index += 1;
                }
                continue;
            }
            if byte == quote {
                in_quote = true;
                quoted = true;
                index += 1;
            } else if byte == delimiter {
                break (index, End::Delimiter);
            } else if let Some((kind, width)) = self.terminator_at(index) {
                self.check_eol(kind, record, index, true)?;
                break (index, End::Terminator(width));
            } else {
                value.push(byte);
                index += 1;
            }
        };
        // A field holding an embedded NUL is not storable text, and bytes
        // that are not valid UTF-8 are PostgreSQL `22021`, in both cases with
        // the record's CONTEXT.
        if value.contains(&0) {
            return Err(self.fail(record, field_end, "22021", &nul_message(), None));
        }
        let value = String::from_utf8(value).map_err(|error| {
            let valid = error.utf8_error().valid_up_to();
            let byte = error.as_bytes().get(valid).copied().unwrap_or(0);
            self.fail(
                record,
                field_end,
                "22021",
                &format!("invalid byte sequence for encoding \"UTF8\": 0x{byte:02x}"),
                None,
            )
        })?;
        Ok((value, quoted, field_end, end))
    }
}

fn decoded_limit_error(max_decoded_bytes: usize) -> OpenDbError {
    copy_error(
        "54000",
        format!(
            "COPY decoded data exceeds the {max_decoded_bytes} byte limit\nHINT:  Split the input into several COPY statements or raise OPENDB_COPY_MAX_BYTES."
        ),
    )
}

fn row_limit_error(max_rows: usize) -> OpenDbError {
    copy_error(
        "54000",
        format!(
            "COPY row limit exceeded: more than {max_rows} rows\nHINT:  Split the input or raise OPENDB_COPY_MAX_ROWS."
        ),
    )
}

/// Decodes the backslash escapes of one text-format field: `\b \f \n \r \t
/// \v`, octal (`\NNN`), hexadecimal (`\xHH`), and "any other character stands
/// for itself" (so `\\` is a literal backslash and `\.` a literal dot).
fn decode_text_field(raw: &str) -> OpenDbResult<String> {
    if !raw.contains('\\') {
        // Even an unescaped field must not carry an embedded NUL.
        if raw.contains('\0') {
            return Err(invalid_encoding_error(0));
        }
        return Ok(raw.to_owned());
    }
    let bytes = raw.as_bytes();
    let mut decoded: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut index = 0usize;
    while let Some(&byte) = bytes.get(index) {
        if byte != b'\\' {
            decoded.push(byte);
            index += 1;
            continue;
        }
        index += 1;
        let Some(&escape) = bytes.get(index) else {
            return Err(bad_copy_data(
                "unterminated escape sequence at end of field",
            ));
        };
        index += 1;
        match escape {
            b'b' => decoded.push(0x08),
            b'f' => decoded.push(0x0c),
            b'n' => decoded.push(b'\n'),
            b'r' => decoded.push(b'\r'),
            b't' => decoded.push(b'\t'),
            b'v' => decoded.push(0x0b),
            b'0'..=b'7' => {
                let mut value = u32::from(escape - b'0');
                let mut digits = 1;
                while digits < 3 {
                    let Some(&next) = bytes.get(index) else { break };
                    if !(b'0'..=b'7').contains(&next) {
                        break;
                    }
                    value = value * 8 + u32::from(next - b'0');
                    index += 1;
                    digits += 1;
                }
                decoded.push((value & 0xff) as u8);
            }
            b'x' => {
                let mut value = 0u32;
                let mut digits = 0;
                while digits < 2 {
                    let Some(&next) = bytes.get(index) else { break };
                    let Some(digit) = char::from(next).to_digit(16) else {
                        break;
                    };
                    value = value * 16 + digit;
                    index += 1;
                    digits += 1;
                }
                if digits == 0 {
                    return Err(bad_copy_data("invalid hexadecimal escape sequence"));
                }
                decoded.push((value & 0xff) as u8);
            }
            other => decoded.push(other),
        }
    }
    // Escaped octets form the field's bytes, so non-ASCII characters written as
    // octal or hex escapes (`\303\251` for `é`, the way pg_dump emits them)
    // decode here rather than one byte at a time. Bytes that are not valid
    // UTF-8, and an embedded NUL however it was spelled, are PostgreSQL
    // `22021`, not bad-copy-format `22P04`: the escapes were well formed, the
    // resulting encoding is not.
    let nul_at = decoded.iter().position(|&byte| byte == 0);
    let text = String::from_utf8(decoded).map_err(|error| {
        let valid = error.utf8_error().valid_up_to();
        // Whichever offence comes first in the field is the one reported.
        let byte = if nul_at.is_some_and(|at| at < valid) {
            0
        } else {
            error.as_bytes().get(valid).copied().unwrap_or(0)
        };
        invalid_encoding_error(byte)
    })?;
    if nul_at.is_some() {
        return Err(invalid_encoding_error(0));
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    type CopyRecord = Vec<Option<String>>;

    fn text_options() -> CopyOptions {
        CopyOptions::default()
    }

    fn csv_options() -> CopyOptions {
        let mut options = CopyOptions::default();
        options.format = CopyFormat::Csv;
        options
    }

    fn field(value: &str) -> Option<String> {
        Some(value.to_owned())
    }

    fn limits(max_rows: usize) -> CopyDecodeLimits<'static> {
        CopyDecodeLimits {
            max_rows,
            max_decoded_bytes: usize::MAX,
            expected_columns: None,
        }
    }

    /// Fields only, no row limit: the shape most decoder tests assert on.
    fn parse_records(options: &CopyOptions, data: &str) -> OpenDbResult<Vec<CopyRecord>> {
        super::parse_records(options, data, "t", limits(usize::MAX))
            .map(|rows| rows.into_iter().map(|row| row.fields).collect())
    }

    fn rows(options: &CopyOptions, data: &str) -> Vec<CopyRow> {
        super::parse_records(options, data, "t", limits(usize::MAX)).expect("decode")
    }

    #[test]
    fn text_decoder_splits_tab_delimited_records() {
        let records = parse_records(&text_options(), "1\tAda\n2\tGrace\n").expect("decode");

        assert_eq!(
            records,
            vec![
                vec![field("1"), field("Ada")],
                vec![field("2"), field("Grace")]
            ]
        );
    }

    #[test]
    fn text_decoder_keeps_a_last_record_without_a_trailing_newline() {
        let records = parse_records(&text_options(), "1\tAda").expect("decode");

        assert_eq!(records, vec![vec![field("1"), field("Ada")]]);
    }

    #[test]
    fn text_decoder_keeps_a_final_empty_field_without_a_trailing_newline() {
        let records = parse_records(&text_options(), "1\t").expect("decode");
        assert_eq!(records, vec![vec![field("1"), field("")]]);

        let records = parse_records(&text_options(), "1\t\n2\t").expect("decode");
        assert_eq!(
            records,
            vec![vec![field("1"), field("")], vec![field("2"), field("")]]
        );

        let mut options = text_options();
        options.set_null_marker(String::new());
        let records = parse_records(&options, "1\t").expect("decode");
        assert_eq!(records, vec![vec![field("1"), None]]);
    }

    #[test]
    fn text_decoder_reports_the_null_marker_as_none() {
        let records = parse_records(&text_options(), "1\t\\N\n").expect("decode");

        assert_eq!(records, vec![vec![field("1"), None]]);
    }

    #[test]
    fn text_decoder_decodes_backslash_escapes() {
        let records =
            parse_records(&text_options(), "a\tb\\tc\nd\te\\nf\ng\th\\\\i\n").expect("decode");

        assert_eq!(
            records,
            vec![
                vec![field("a"), field("b\tc")],
                vec![field("d"), field("e\nf")],
                vec![field("g"), field("h\\i")],
            ]
        );
    }

    #[test]
    fn text_decoder_decodes_octal_and_hex_escapes_as_utf8() {
        let records = parse_records(&text_options(), "\\303\\251\t\\x41\\x42\n").expect("decode");

        assert_eq!(records, vec![vec![field("é"), field("AB")]]);
    }

    /// Review round 2: escapes that decode to invalid UTF-8 are `22021`,
    /// not the `22P04` bad-copy-format catch-all.
    #[test]
    fn text_decoder_reports_escape_decoded_invalid_utf8_as_22021() {
        for (payload, byte) in [("\\xFF\tx\n", "0xff"), ("\\303x\tx\n", "0xc3")] {
            let error = parse_records(&text_options(), payload).expect_err(payload);
            let text = error.to_string();
            assert!(text.contains("22021"), "{payload:?}: {text}");
            assert!(text.contains(byte), "{payload:?}: {text}");
            assert!(text.contains("CONTEXT:  COPY t, line 1"), "{text}");
        }
    }

    /// Review round 2: an embedded NUL, however spelled, is never stored.
    #[test]
    fn decoders_reject_an_embedded_nul_as_22021() {
        for (options, payload) in [
            (text_options(), "1\t\\000\n"),
            (text_options(), "1\t\\x00\n"),
            (text_options(), "1\tA\0B\n"),
            (csv_options(), "1,A\0B\n"),
            (csv_options(), "1,\"A\0B\"\n"),
        ] {
            let error = parse_records(&options, payload).expect_err("embedded NUL");
            let text = error.to_string();
            assert!(text.contains("22021"), "{payload:?}: {text}");
            assert!(text.contains("0x00"), "{payload:?}: {text}");
            assert!(text.contains("CONTEXT:  COPY t, line 1"), "{text}");
        }
    }

    #[test]
    fn text_decoder_accepts_crlf_line_endings_and_a_custom_delimiter() {
        let mut options = CopyOptions::default();
        options.set_delimiter(b'|');
        let records = parse_records(&options, "1|Ada\r\n2|Grace\r\n").expect("decode");

        assert_eq!(
            records,
            vec![
                vec![field("1"), field("Ada")],
                vec![field("2"), field("Grace")]
            ]
        );
    }

    #[test]
    fn text_decoder_honours_the_end_of_data_marker() {
        let records = parse_records(&text_options(), "1\tAda\n\\.\n2\tIgnored\n").expect("decode");

        assert_eq!(records, vec![vec![field("1"), field("Ada")]]);
    }

    #[test]
    fn text_decoder_rejects_an_end_marker_outside_a_record_start() {
        // Review P0: `\.` in a later column used to end the import silently.
        for payload in ["1\t\\.\n", "1\t\\.", "1\tx\n2\t\\.\n", "\\.\t1\n\\.\n"] {
            let result = parse_records(&text_options(), payload);
            if payload.starts_with("\\.\t") {
                // `\.` followed by a delimiter at a record start is a literal dot.
                assert_eq!(
                    result.expect("literal dot"),
                    vec![vec![field("."), field("1")]]
                );
                continue;
            }
            let error = result.expect_err("a stray end marker is malformed data");
            let text = error.to_string();
            assert!(text.contains("22P04"), "{text}");
            assert!(text.contains("end-of-copy marker corrupt"), "{text}");
        }
    }

    #[test]
    fn text_decoder_keeps_a_backslash_dot_followed_by_data_as_a_literal_dot() {
        let records = parse_records(&text_options(), "a\\.b\tc\\.\\.d\n").expect("decode");

        assert_eq!(records, vec![vec![field("a.b"), field("c..d")]]);
    }

    #[test]
    fn text_decoder_keeps_an_escaped_newline_inside_the_field() {
        let records = parse_records(&text_options(), "1\tAda\\\nLovelace\n").expect("decode");

        assert_eq!(records, vec![vec![field("1"), field("Ada\nLovelace")]]);
    }

    #[test]
    fn text_decoder_rejects_an_escape_at_the_end_of_the_payload() {
        let error = parse_records(&text_options(), "1\tAda\\").expect_err("dangling escape");

        assert!(error.to_string().contains("22P04"));
        assert!(error.to_string().contains("escape"));
    }

    #[test]
    fn text_decoder_rejects_mixed_line_endings() {
        for (payload, expected) in [
            ("1\t2\n3\t4\r\n", "literal carriage return"),
            ("1\t2\r\n3\t4\n", "literal newline"),
            ("1\t2\n3\t4\r5\t6\n", "literal carriage return"),
            ("1\t2\r3\t4\n", "literal newline"),
        ] {
            let error = parse_records(&text_options(), payload).expect_err(payload);
            let text = error.to_string();
            assert!(text.contains("22P04"), "{text}");
            assert!(text.contains(expected), "{payload:?}: {text}");
            assert!(text.contains("HINT:"), "{text}");
        }
        // A consistent style, whichever it is, is accepted.
        assert_eq!(
            parse_records(&text_options(), "1\r2\r").expect("lone CR"),
            vec![vec![field("1")], vec![field("2")]]
        );
    }

    #[test]
    fn text_decoder_skips_a_header_record_when_asked() {
        let mut options = text_options();
        options.header = true;

        assert_eq!(
            rows(&options, "id\tname\n1\tAda\n"),
            vec![CopyRow {
                line: 2,
                fields: vec![field("1"), field("Ada")]
            }]
        );
    }

    #[test]
    fn decoders_report_the_physical_line_of_each_record() {
        let mut options = csv_options();
        options.header = true;
        let decoded = rows(&options, "id,note\n1,\"a\nb\"\n2,x\n");

        assert_eq!(
            decoded.iter().map(|row| row.line).collect::<Vec<_>>(),
            vec![3, 4],
            "header counts, a multi-line record reports its last line"
        );
    }

    #[test]
    fn decoder_errors_name_the_physical_line() {
        let error = parse_records(&text_options(), "1\tx\n2\ty\\").expect_err("dangling escape");
        assert!(
            error.to_string().contains("CONTEXT:  COPY t, line 2"),
            "{error}"
        );

        let mut options = csv_options();
        options.header = true;
        let error = parse_records(&options, "id,name\n1,\"open\n").expect_err("unterminated");
        assert!(
            error.to_string().contains("CONTEXT:  COPY t, line 3"),
            "{error}"
        );
    }

    #[test]
    fn decoders_enforce_the_row_limit_before_buffering_more_rows() {
        let error = super::parse_records(&text_options(), "1\n2\n3\n", "t", limits(2))
            .expect_err("three rows over a limit of two");
        let text = error.to_string();
        assert!(text.contains("54000"), "{text}");
        assert!(text.contains("OPENDB_COPY_MAX_ROWS"), "{text}");

        assert_eq!(
            super::parse_records(&text_options(), "1\n2\n", "t", limits(2))
                .expect("at the limit")
                .len(),
            2
        );
        let mut options = csv_options();
        options.header = true;
        assert_eq!(
            super::parse_records(&options, "h\n1\n2\n", "t", limits(2))
                .expect("the header does not count")
                .len(),
            2
        );
    }

    /// Review round 2: the decoded-memory budget bounds retained bytes
    /// (contents plus per-field overhead), so many tiny fields exhaust it
    /// long before the raw input does.
    #[test]
    fn decoders_enforce_the_decoded_byte_budget() {
        let columns = vec!["id".to_owned(), "name".to_owned()];
        // Exactly the charge of one `1\ta` row: row overhead plus two
        // one-byte fields with their per-field overhead.
        let one_row = ROW_OVERHEAD_BYTES + 2 * (1 + FIELD_OVERHEAD_BYTES);
        let bounded = |max_decoded_bytes| CopyDecodeLimits {
            max_rows: usize::MAX,
            max_decoded_bytes,
            expected_columns: Some(&columns),
        };

        assert_eq!(
            super::parse_records(&text_options(), "1\ta\n", "t", bounded(one_row))
                .expect("one row fits the budget exactly")
                .len(),
            1
        );

        let error = super::parse_records(&text_options(), "1\ta\n2\tb\n", "t", bounded(one_row))
            .expect_err("the second row crosses the decoded budget");
        let text = error.to_string();
        assert!(text.contains("54000"), "{text}");
        assert!(text.contains("OPENDB_COPY_MAX_BYTES"), "{text}");

        // The CSV decoder charges the same way.
        let error = super::parse_records(&csv_options(), "1,a\n2,b\n", "t", bounded(one_row))
            .expect_err("csv second row crosses the decoded budget");
        assert!(error.to_string().contains("54000"), "{error}");

        // A single field larger than the remaining budget is refused before
        // its decoded copy is allocated (the raw length bounds it).
        let error = super::parse_records(&text_options(), "1\tway-too-long\n", "t", bounded(40))
            .expect_err("oversized field");
        assert!(error.to_string().contains("54000"), "{error}");
    }

    /// Review round 2: the expected column count is enforced during
    /// decoding, so an over-wide or short record fails in the decoder with
    /// PostgreSQL's wording and line, not after the whole payload decoded.
    #[test]
    fn decoders_enforce_the_expected_column_count_during_decoding() {
        let columns = vec!["id".to_owned(), "name".to_owned()];
        let bounded = |options: &CopyOptions, data: &str| {
            super::parse_records(
                options,
                data,
                "t",
                CopyDecodeLimits {
                    max_rows: usize::MAX,
                    max_decoded_bytes: usize::MAX,
                    expected_columns: Some(&columns),
                },
            )
        };

        let extra = bounded(&text_options(), "1\ta\n2\tb\tc\n").expect_err("extra field");
        let text = extra.to_string();
        assert!(text.contains("22P04"), "{text}");
        assert!(
            text.contains("extra data after last expected column"),
            "{text}"
        );
        assert!(text.contains("CONTEXT:  COPY t, line 2"), "{text}");

        let missing = bounded(&csv_options(), "1,a\n2\n").expect_err("missing field");
        let text = missing.to_string();
        assert!(text.contains("22P04"), "{text}");
        assert!(text.contains("missing data for column \"name\""), "{text}");
        assert!(text.contains("CONTEXT:  COPY t, line 2"), "{text}");

        // The header record is skipped without a width check, as before.
        let mut options = csv_options();
        options.header = true;
        assert_eq!(
            bounded(&options, "only-one\n1,a\n")
                .expect("header skipped")
                .len(),
            1
        );
    }

    #[test]
    fn csv_decoder_strips_quotes_and_unescapes_doubled_quotes() {
        let records = parse_records(
            &csv_options(),
            "1,\"Ada, Lovelace\"\n2,\"say \"\"hi\"\"\"\n",
        )
        .expect("decode");

        assert_eq!(
            records,
            vec![
                vec![field("1"), field("Ada, Lovelace")],
                vec![field("2"), field("say \"hi\"")],
            ]
        );
    }

    #[test]
    fn csv_decoder_keeps_newlines_inside_quoted_fields() {
        let records = parse_records(&csv_options(), "1,\"line one\nline two\"\n").expect("decode");

        assert_eq!(records, vec![vec![field("1"), field("line one\nline two")]]);
    }

    #[test]
    fn csv_decoder_distinguishes_null_from_an_empty_string() {
        let records = parse_records(&csv_options(), "1,\n2,\"\"\n").expect("decode");

        assert_eq!(
            records,
            vec![vec![field("1"), None], vec![field("2"), field("")]]
        );
    }

    #[test]
    fn csv_decoder_preserves_whitespace_around_quoted_values() {
        let records = parse_records(&csv_options(), "1, \"Ada\" \n2,  x  \n").expect("decode");

        assert_eq!(
            records,
            vec![
                vec![field("1"), field(" Ada ")],
                vec![field("2"), field("  x  ")]
            ]
        );
    }

    #[test]
    fn csv_decoder_accepts_quotes_in_the_middle_of_a_field() {
        let records = parse_records(&csv_options(), "a\"b,c\"d,\"Ada\"x\n").expect("decode");

        assert_eq!(records, vec![vec![field("ab,cd"), field("Adax")]]);
    }

    #[test]
    fn csv_decoder_never_reads_a_quoted_null_marker_as_null() {
        let mut options = csv_options();
        options.set_null_marker("NULL".to_owned());
        let records = parse_records(&options, "NULL,\"NULL\"\n").expect("decode");

        assert_eq!(records, vec![vec![None, field("NULL")]]);
    }

    #[test]
    fn csv_decoder_treats_a_quoted_end_marker_and_a_mid_record_one_as_data() {
        let records =
            parse_records(&csv_options(), "\"\\.\",x\n1,\\.\n\\.\n9,9\n").expect("decode");

        assert_eq!(
            records,
            vec![
                vec![field("\\."), field("x")],
                vec![field("1"), field("\\.")]
            ]
        );
    }

    #[test]
    fn csv_decoder_rejects_mixed_unquoted_line_endings_only() {
        let error = parse_records(&csv_options(), "a,b\nc,d\r\n").expect_err("mixed");
        let text = error.to_string();
        assert!(text.contains("22P04"), "{text}");
        assert!(text.contains("unquoted carriage return"), "{text}");

        // A quoted CRLF inside an LF file is data, not a terminator.
        let records = parse_records(&csv_options(), "a,\"x\r\ny\"\nc,d\n").expect("decode");
        assert_eq!(
            records,
            vec![
                vec![field("a"), field("x\r\ny")],
                vec![field("c"), field("d")]
            ]
        );
    }

    #[test]
    fn csv_decoder_skips_the_header_record() {
        let mut options = csv_options();
        options.header = true;
        let records = parse_records(&options, "id,name\n1,Ada\n").expect("decode");

        assert_eq!(records, vec![vec![field("1"), field("Ada")]]);
    }

    #[test]
    fn csv_decoder_accepts_custom_delimiter_null_marker_and_quote() {
        let mut options = csv_options();
        options.header = true;
        options.set_delimiter(b';');
        options.set_null_marker("NULL".to_owned());
        options.set_quote(b'\'');
        let records =
            parse_records(&options, "id;name\n1;NULL\n2;'Ada;Lovelace'\n").expect("decode");

        assert_eq!(
            records,
            vec![
                vec![field("1"), None],
                vec![field("2"), field("Ada;Lovelace")]
            ]
        );
    }

    #[test]
    fn csv_decoder_rejects_an_unterminated_quoted_field() {
        let error = parse_records(&csv_options(), "1,\"Ada\n").expect_err("unterminated quote");

        assert!(error.to_string().contains("22P04"));
        assert!(error.to_string().contains("unterminated"));
    }

    #[test]
    fn decoders_agree_on_an_empty_payload() {
        assert!(parse_records(&text_options(), "").expect("text").is_empty());
        assert!(parse_records(&csv_options(), "").expect("csv").is_empty());
    }
}
