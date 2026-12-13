use opendb_common::{OpenDbError, OpenDbResult};
use std::collections::BTreeMap;
use std::fmt::{self, Write};
use std::io::BufRead;

const MAX_DEPTH: usize = 128;

/// JSON with decimal tokens retained independently of serde_json's number type.
#[derive(Debug)]
pub enum Jsonb {
    Scalar(serde_json::Value),
    Number(String),
    Array(Vec<Self>),
    Object(BTreeMap<String, Self>),
}

impl From<&serde_json::Value> for Jsonb {
    fn from(value: &serde_json::Value) -> Self {
        use serde_json::Value;
        match value {
            Value::Number(number) => Self::Number(number.to_string()),
            Value::Array(values) => Self::Array(values.iter().map(Self::from).collect()),
            Value::Object(entries) => Self::Object(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), Self::from(value)))
                    .collect(),
            ),
            scalar => Self::Scalar(scalar.clone()),
        }
    }
}

impl Jsonb {
    pub fn parse(text: &str) -> OpenDbResult<Self> {
        let mut parser = Parser { rest: text };
        let value = parse_value(&mut parser, 0, true)?;
        if parser.rest.trim_matches(is_space).is_empty() {
            Ok(value)
        } else {
            Err(invalid_json())
        }
    }

    pub(crate) fn parse_wal(text: &str) -> OpenDbResult<Self> {
        let mut parser = Parser { rest: text };
        let value = parse_value(&mut parser, 0, false)?;
        if parser.rest.trim_matches(is_space).is_empty() {
            Ok(value)
        } else {
            Err(invalid_json())
        }
    }

    pub(crate) fn parse_wal_reader(reader: impl BufRead) -> OpenDbResult<Self> {
        let mut parser = StreamParser { reader };
        let value = parse_value(&mut parser, 0, false)?;
        if parser.peek()?.is_some() {
            return Err(invalid_json());
        }
        Ok(value)
    }

    pub(crate) fn into_native(self) -> serde_json::Result<serde_json::Value> {
        use serde_json::Value;
        match self {
            Self::Scalar(value) => Ok(value),
            Self::Number(number) => serde_json::from_str(&number),
            Self::Array(values) => values
                .into_iter()
                .map(Self::into_native)
                .collect::<Result<_, _>>()
                .map(Value::Array),
            Self::Object(entries) => entries
                .into_iter()
                .map(|(name, value)| Ok((name, value.into_native()?)))
                .collect::<Result<_, _>>()
                .map(Value::Object),
        }
    }

    pub fn canonical_key(&self) -> String {
        let mut key = String::new();
        self.write(&mut key, true).expect("writing to String");
        key
    }

    pub fn into_value(self) -> crate::commit_stream::Value {
        use crate::commit_stream::Value;
        let text = self.to_string();
        let canonical = self.canonical_key();
        if let Ok(native) = serde_json::from_str(&text)
            && crate::row_projection::jsonb_key(&native) == canonical
        {
            return Value::Json(native);
        }
        Value::json_key(canonical, text)
    }

    /// Check constructed JSONB against the same bounds as parsed JSONB.
    pub fn try_into_value(self) -> OpenDbResult<crate::commit_stream::Value> {
        self.validate(0)?;
        Ok(self.into_value())
    }

    fn validate(&self, depth: usize) -> OpenDbResult<()> {
        if depth >= MAX_DEPTH {
            return Err(invalid_json());
        }
        match self {
            Self::Number(number) => check_numeric_range(number),
            Self::Array(values) => values
                .iter()
                .try_for_each(|value| value.validate(depth + 1)),
            Self::Object(entries) => entries
                .values()
                .try_for_each(|value| value.validate(depth + 1)),
            Self::Scalar(_) => Ok(()),
        }
    }

    fn write(&self, output: &mut impl Write, canonical: bool) -> fmt::Result {
        match self {
            Self::Scalar(value) => write!(output, "{value}"),
            Self::Number(number) => {
                if canonical {
                    output
                        .write_str(&canonical_json_number(number).unwrap_or_else(|| number.clone()))
                } else {
                    output.write_str(number)
                }
            }
            Self::Array(values) => {
                output.write_char('[')?;
                for (index, value) in values.iter().enumerate() {
                    if index != 0 {
                        output.write_char(',')?;
                    }
                    value.write(output, canonical)?;
                }
                output.write_char(']')
            }
            Self::Object(entries) => {
                output.write_char('{')?;
                for (index, (name, value)) in entries.iter().enumerate() {
                    if index != 0 {
                        output.write_char(',')?;
                    }
                    write!(output, "{}:", serde_json::Value::String(name.clone()))?;
                    value.write(output, canonical)?;
                }
                output.write_char('}')
            }
        }
    }
}

impl fmt::Display for Jsonb {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write(formatter, false)
    }
}

struct Parser<'a> {
    rest: &'a str,
}

trait JsonInput {
    const REJECT_DUPLICATES: bool = false;

    fn eat(&mut self, token: char) -> OpenDbResult<bool>;
    fn string(&mut self) -> OpenDbResult<String>;
    fn scalar(&mut self, check_range: bool) -> OpenDbResult<Jsonb>;
}

impl JsonInput for Parser<'_> {
    fn eat(&mut self, token: char) -> OpenDbResult<bool> {
        self.rest = self.rest.trim_start_matches(is_space);
        if let Some(rest) = self.rest.strip_prefix(token) {
            self.rest = rest;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn string(&mut self) -> OpenDbResult<String> {
        let text = self.rest.trim_start_matches(is_space);
        let content = text.strip_prefix('"').ok_or_else(invalid_json)?;
        let mut escaped = false;
        for (index, byte) in content.bytes().enumerate() {
            if byte == b'"' && !escaped {
                let (token, rest) = text.split_at(index + 2);
                self.rest = rest;
                return serde_json::from_str(token).map_err(|_| invalid_json());
            }
            escaped = byte == b'\\' && !escaped;
        }
        Err(invalid_json())
    }

    fn scalar(&mut self, check_range: bool) -> OpenDbResult<Jsonb> {
        if self.rest.starts_with('"') {
            return json_string(self);
        }
        let end = self
            .rest
            .find(|ch| is_space(ch) || matches!(ch, ',' | ']' | '}'))
            .unwrap_or(self.rest.len());
        let (token, rest) = self.rest.split_at(end);
        self.rest = rest;
        parse_scalar(token, check_range)
    }
}

struct StreamParser<R> {
    reader: R,
}

impl<R: BufRead> StreamParser<R> {
    fn peek(&mut self) -> OpenDbResult<Option<u8>> {
        loop {
            let bytes = self.reader.fill_buf().map_err(json_read_error)?;
            let space = bytes
                .iter()
                .take_while(|&&byte| is_space(char::from(byte)))
                .count();
            let next = bytes.get(space).copied();
            self.reader.consume(space);
            if space == 0 || next.is_some() {
                return Ok(next);
            }
        }
    }
}

impl<R: BufRead> JsonInput for StreamParser<R> {
    const REJECT_DUPLICATES: bool = true;

    fn eat(&mut self, token: char) -> OpenDbResult<bool> {
        if self.peek()?.map(char::from) == Some(token) {
            self.reader.consume(1);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn string(&mut self) -> OpenDbResult<String> {
        use serde::Deserialize;
        if self.peek()? != Some(b'"') {
            return Err(invalid_json());
        }
        String::deserialize(&mut serde_json::Deserializer::from_reader(&mut self.reader))
            .map_err(json_read_error)
    }

    fn scalar(&mut self, check_range: bool) -> OpenDbResult<Jsonb> {
        if self.peek()? == Some(b'"') {
            return json_string(self);
        }
        let mut token = Vec::new();
        loop {
            let bytes = self.reader.fill_buf().map_err(json_read_error)?;
            let len = bytes
                .iter()
                .position(|&byte| is_space(char::from(byte)) || matches!(byte, b',' | b']' | b'}'));
            let count = len.unwrap_or(bytes.len());
            token.extend_from_slice(&bytes[..count]);
            self.reader.consume(count);
            if len.is_some() || count == 0 {
                return parse_scalar(
                    std::str::from_utf8(&token).map_err(json_read_error)?,
                    check_range,
                );
            }
        }
    }
}

fn parse_value<I: JsonInput>(
    input: &mut I,
    depth: usize,
    check_range: bool,
) -> OpenDbResult<Jsonb> {
    if depth >= MAX_DEPTH {
        return Err(invalid_json());
    }
    if input.eat('{')? {
        let mut entries = BTreeMap::new();
        if !input.eat('}')? {
            loop {
                let key = input.string()?;
                if !input.eat(':')? {
                    return Err(invalid_json());
                }
                let previous = entries.insert(key, parse_value(input, depth + 1, check_range)?);
                if I::REJECT_DUPLICATES && previous.is_some() {
                    return Err(invalid_json());
                }
                if input.eat('}')? {
                    break;
                }
                if !input.eat(',')? {
                    return Err(invalid_json());
                }
            }
        }
        return Ok(Jsonb::Object(entries));
    }
    if input.eat('[')? {
        let mut values = Vec::new();
        if !input.eat(']')? {
            loop {
                values.push(parse_value(input, depth + 1, check_range)?);
                if input.eat(']')? {
                    break;
                }
                if !input.eat(',')? {
                    return Err(invalid_json());
                }
            }
        }
        return Ok(Jsonb::Array(values));
    }
    input.scalar(check_range)
}

fn json_string(input: &mut impl JsonInput) -> OpenDbResult<Jsonb> {
    input
        .string()
        .map(serde_json::Value::String)
        .map(Jsonb::Scalar)
}

fn parse_scalar(token: &str, check_range: bool) -> OpenDbResult<Jsonb> {
    if token.starts_with(|ch: char| ch == '-' || ch.is_ascii_digit()) {
        // IgnoredAny checks JSON number syntax without converting to a float.
        serde_json::from_str::<serde::de::IgnoredAny>(token).map_err(|_| invalid_json())?;
        if check_range {
            check_numeric_range(token)?;
        }
        Ok(Jsonb::Number(token.to_owned()))
    } else {
        serde_json::from_str::<serde_json::Value>(token)
            .map(Jsonb::Scalar)
            .map_err(|_| invalid_json())
    }
}

fn json_read_error(error: impl std::fmt::Display) -> OpenDbError {
    OpenDbError::Storage(format!("read JSON: {error}"))
}

fn is_space(ch: char) -> bool {
    matches!(ch, ' ' | '\t' | '\n' | '\r')
}

fn invalid_json() -> OpenDbError {
    OpenDbError::Sql("22P02: invalid input syntax for type json".to_owned())
}

fn check_numeric_range(text: &str) -> OpenDbResult<()> {
    let overflow = || OpenDbError::Sql("22003: value overflows numeric format".to_owned());
    let (mantissa, exponent) = split_number(text).ok_or_else(overflow)?;
    let unsigned = mantissa.trim_start_matches('-');
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if exponent.unsigned_abs() > (i32::MAX / 2) as u64 {
        return Err(overflow());
    }
    let scale = fraction.len() as i128 - i128::from(exponent);
    let leading_zeros = whole
        .bytes()
        .chain(fraction.bytes())
        .take_while(|digit| *digit == b'0')
        .count();
    let integer_digits = whole.len() as i128 + i128::from(exponent) - leading_zeros as i128;
    // PostgreSQL numeric allows 131072 digits before and 16383 after the
    // decimal point. Display scale includes trailing fractional zeros.
    if scale > 16383 || (leading_zeros < whole.len() + fraction.len() && integer_digits > 131072) {
        return Err(overflow());
    }
    Ok(())
}

fn split_number(text: &str) -> Option<(&str, i64)> {
    match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => Some((mantissa, exponent.parse().ok()?)),
        None => Some((text, 0)),
    }
}

pub(crate) fn canonical_json_number(text: &str) -> Option<String> {
    let (mantissa, exponent) = split_number(text)?;
    let unsigned = mantissa.trim_start_matches('-');
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_matches('0');
    if significant.is_empty() {
        return Some("0".to_owned());
    }
    let trailing_zeros = digits.len() - digits.trim_end_matches('0').len();
    let exponent = exponent as i128 - fraction.len() as i128 + trailing_zeros as i128;
    let sign = if mantissa.starts_with('-') { "-" } else { "" };
    if exponent == 0 {
        Some(format!("{sign}{significant}"))
    } else {
        Some(format!("{sign}{significant}e{exponent}"))
    }
}
