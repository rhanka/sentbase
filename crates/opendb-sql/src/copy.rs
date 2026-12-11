//! Decoders for the `COPY ... FROM STDIN` payload (Phase A.11).
//!
//! The wire layer buffers the `CopyData` stream and hands the whole payload to
//! the engine, so the decoders here work on a complete `&str` and report the
//! first malformed record as PostgreSQL `22P04` (bad copy file format). Two
//! encodings are supported, matching `COPY` in text and CSV format:
//!
//! - text: tab-delimited by default, `\N` for NULL, backslash escapes,
//!   `\.` on a line of its own as the end-of-data marker;
//! - CSV: comma-delimited by default, `"` quoting with doubled quotes, an
//!   unquoted empty field as NULL, embedded newlines inside quoted fields and
//!   an optional header record to skip.
//!
//! Field typing belongs to the executor: a decoder only reports `None` for a
//! NULL field and the field text otherwise.

use crate::ast::{CopyFormat, CopyOptions};
use opendb_common::{OpenDbError, OpenDbResult};

/// One decoded record: `None` is SQL NULL, `Some(text)` carries the field text.
pub type CopyRecord = Vec<Option<String>>;

/// Reports a malformed payload as PostgreSQL `22P04`
/// (`bad_copy_file_format`). pgwire decodes the SQLSTATE prefix, following the
/// convention already used for `22P02` / `54001` / `42883`.
pub(crate) fn bad_copy_data(message: impl std::fmt::Display) -> OpenDbError {
    OpenDbError::InvalidInput(format!("22P04: {message}"))
}

/// Decodes a `COPY ... FROM STDIN` payload into records, in wire order.
pub fn parse_records(options: &CopyOptions, data: &str) -> OpenDbResult<Vec<CopyRecord>> {
    match options.format {
        CopyFormat::Text => parse_text_records(options, data),
        CopyFormat::Csv => parse_csv_records(options, data),
    }
}

/// `\.` alone on a line ends the payload. PostgreSQL applies the same marker to
/// both text and CSV input, and a client that also terminates with `CopyDone`
/// simply never reaches it.
fn is_end_marker(data: &str, index: usize) -> bool {
    let Some(rest) = data.get(index..) else {
        return false;
    };
    let Some(after) = rest.strip_prefix("\\.") else {
        return false;
    };
    after.is_empty() || after.starts_with('\n') || after.starts_with('\r')
}

fn parse_text_records(options: &CopyOptions, data: &str) -> OpenDbResult<Vec<CopyRecord>> {
    let delimiter = options.delimiter();
    let null_marker = options.null_marker();
    let mut records: Vec<CopyRecord> = Vec::new();
    let mut record: CopyRecord = Vec::new();
    let mut index = 0usize;
    while index < data.len() {
        if is_end_marker(data, index) {
            return Ok(records);
        }
        let (raw, next, ends_line) = scan_text_field(data, index, delimiter);
        record.push(if raw == null_marker {
            None
        } else {
            Some(decode_text_field(raw)?)
        });
        index = next;
        if ends_line {
            records.push(std::mem::take(&mut record));
        }
    }
    // A payload without a trailing newline still ends its last record.
    if !record.is_empty() {
        records.push(record);
    }
    Ok(records)
}

/// Scans one text-format field: returns the raw (still escaped) slice, the
/// offset just past its terminator, and whether that terminator ended the
/// record. A backslash shields the next byte, so an escaped delimiter or
/// newline stays inside the field.
fn scan_text_field(data: &str, start: usize, delimiter: u8) -> (&str, usize, bool) {
    let bytes = data.as_bytes();
    let mut index = start;
    while let Some(&byte) = bytes.get(index) {
        if byte == b'\\' {
            index += 2;
            continue;
        }
        if byte == delimiter {
            return (&data[start..index], index + 1, false);
        }
        if byte == b'\n' || byte == b'\r' {
            let mut next = index + 1;
            if byte == b'\r' && bytes.get(next) == Some(&b'\n') {
                next += 1;
            }
            return (&data[start..index], next, true);
        }
        index += 1;
    }
    (&data[start..], bytes.len(), false)
}

/// Decodes the backslash escapes of one text-format field: `\b \f \n \r \t
/// \v`, octal (`\NNN`), hexadecimal (`\xHH`), and "any other character stands
/// for itself" (so `\\` is a literal backslash and `\.` a literal dot).
fn decode_text_field(raw: &str) -> OpenDbResult<String> {
    if !raw.contains('\\') {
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
    // decode here rather than one byte at a time.
    String::from_utf8(decoded)
        .map_err(|_| bad_copy_data("field is not valid UTF-8 after unescaping"))
}

fn parse_csv_records(options: &CopyOptions, data: &str) -> OpenDbResult<Vec<CopyRecord>> {
    let delimiter = options.delimiter();
    let quote = options.quote();
    let null_marker = options.null_marker();
    let mut records: Vec<CopyRecord> = Vec::new();
    let mut skip_header = options.header;
    let mut index = 0usize;
    while index < data.len() {
        if is_end_marker(data, index) {
            return Ok(records);
        }
        let (record, next) = scan_csv_record(data, index, delimiter, quote, null_marker)?;
        index = next;
        if skip_header {
            skip_header = false;
            continue;
        }
        records.push(record);
    }
    Ok(records)
}

/// Scans one CSV record. A field is quoted when it starts with the quote
/// character; an unquoted field equal to the NULL marker is NULL, which keeps
/// `""` (an empty string) distinct from an empty unquoted field.
fn scan_csv_record(
    data: &str,
    start: usize,
    delimiter: u8,
    quote: u8,
    null_marker: &str,
) -> OpenDbResult<(CopyRecord, usize)> {
    let bytes = data.as_bytes();
    let mut index = start;
    let mut record: CopyRecord = Vec::new();
    loop {
        if bytes.get(index) == Some(&quote) {
            let (value, next) = scan_csv_quoted_field(data, index, quote)?;
            record.push(Some(value));
            index = next;
        } else {
            let (raw, next) = scan_csv_bare_field(data, index, delimiter);
            record.push(if raw == null_marker {
                None
            } else {
                Some(raw.to_owned())
            });
            index = next;
        }
        match bytes.get(index) {
            None => return Ok((record, index)),
            Some(&byte) if byte == delimiter => index += 1,
            Some(&b'\n') => return Ok((record, index + 1)),
            Some(&b'\r') => {
                index += 1;
                if bytes.get(index) == Some(&b'\n') {
                    index += 1;
                }
                return Ok((record, index));
            }
            Some(&byte) => {
                return Err(bad_copy_data(format!(
                    "unexpected character '{}' after a quoted field",
                    char::from(byte)
                )));
            }
        }
    }
}

fn scan_csv_bare_field(data: &str, start: usize, delimiter: u8) -> (&str, usize) {
    let bytes = data.as_bytes();
    let mut index = start;
    while let Some(&byte) = bytes.get(index) {
        if byte == delimiter || byte == b'\n' || byte == b'\r' {
            break;
        }
        index += 1;
    }
    (&data[start..index], index)
}

/// Scans one quoted CSV field, where a doubled quote stands for one literal
/// quote and a newline inside the quotes is part of the value.
fn scan_csv_quoted_field(data: &str, start: usize, quote: u8) -> OpenDbResult<(String, usize)> {
    let bytes = data.as_bytes();
    let mut index = start + 1;
    let mut value = String::new();
    loop {
        match bytes.get(index) {
            None => return Err(bad_copy_data("unterminated quoted CSV field")),
            Some(&byte) if byte == quote => {
                if bytes.get(index + 1) == Some(&quote) {
                    value.push(char::from(quote));
                    index += 2;
                } else {
                    return Ok((value, index + 1));
                }
            }
            Some(_) => {
                let character = data[index..]
                    .chars()
                    .next()
                    .expect("index always sits on a character boundary");
                value.push(character);
                index += character.len_utf8();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn csv_decoder_rejects_text_after_a_closing_quote() {
        let error = parse_records(&csv_options(), "1,\"Ada\"x\n").expect_err("trailing text");

        assert!(error.to_string().contains("22P04"));
    }

    #[test]
    fn decoders_agree_on_an_empty_payload() {
        assert!(parse_records(&text_options(), "").expect("text").is_empty());
        assert!(parse_records(&csv_options(), "").expect("csv").is_empty());
    }
}
