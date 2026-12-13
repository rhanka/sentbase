use crate::archive_manifest::{ArchiveObjectPointer, RecoveryArtifactPointer};
use crate::range_catalog::RangeDescriptor;
use opendb_common::{LogicalTimestamp, RangeId, TransactionId};
use serde::de::{
    self, DeserializeSeed, Deserializer, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub enum Value {
    Int64(i64),
    Text(String),
    Bool(bool),
    Float64(#[serde(serialize_with = "serialize_finite_float")] f64),
    Timestamp(i64),
    Json(serde_json::Value),
    /// Canonical JSON text with exact numbers for equality and replay.
    JsonKey {
        canonical: String,
        /// Keep the displayed JSON separately when its spelling differs.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        json: Option<String>,
    },
    Null,
}

fn serialize_finite_float<S: serde::Serializer>(
    value: &f64,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    if !value.is_finite() {
        return Err(serde::ser::Error::custom(
            "non-finite Float64 cannot be persisted",
        ));
    }
    serializer.serialize_f64(*value)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JsonKeyFields {
    canonical: String,
    #[serde(default)]
    json: Option<String>,
}

/// Number tokens reach `deserialize_any` visitors through the enum
/// channel (`visit_enum`), never through a map key, so a real object
/// key cannot collide with the exact-decimal delivery.
const MAX_LEGACY_FLOAT_TOKEN_LEN: usize = 64;
/// Entry name the float seed uses so the legacy deserializer can enforce
/// the token limit while scanning, before accumulating the token.
const LEGACY_FLOAT_STRUCT_NAME: &str = "opendb-legacy-float64";

/// Streaming seed for a legacy `Json` value: builds the `Jsonb` tree
/// element by element, rejecting excess nesting as it goes. Size is
/// bounded by the historical payload length the caller verified before
/// decoding (see `LegacyDeserializer`): every node and every string
/// byte consumed is charged against that length while scanning, so
/// growth never exceeds the historical encoding.
struct LegacyJsonSeed {
    depth: usize,
}

impl LegacyJsonSeed {
    fn new() -> Self {
        Self { depth: 0 }
    }
}

impl<'de> DeserializeSeed<'de> for LegacyJsonSeed {
    type Value = crate::jsonb::Jsonb;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        if self.depth >= crate::jsonb::MAX_DEPTH {
            return Err(de::Error::custom("legacy Json value exceeds nesting bound"));
        }
        deserializer.deserialize_any(LegacyJsonVisitor { depth: self.depth })
    }
}

struct LegacyJsonVisitor {
    depth: usize,
}

impl LegacyJsonVisitor {
    fn number<E: de::Error>(&self, token: String) -> Result<crate::jsonb::Jsonb, E> {
        Ok(crate::jsonb::Jsonb::Number(token))
    }

    fn child_seed(&self) -> LegacyJsonSeed {
        LegacyJsonSeed {
            depth: self.depth + 1,
        }
    }
}

impl<'de> Visitor<'de> for LegacyJsonVisitor {
    type Value = crate::jsonb::Jsonb;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a legacy Json value")
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Self::Value, E> {
        Ok(crate::jsonb::Jsonb::Scalar(serde_json::Value::Bool(value)))
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
        self.visit_string(value.to_owned())
    }

    fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
        Ok(crate::jsonb::Jsonb::Scalar(serde_json::Value::String(
            value,
        )))
    }

    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
        self.visit_unit()
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(crate::jsonb::Jsonb::Scalar(serde_json::Value::Null))
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
        self.number(value.to_string())
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
        self.number(value.to_string())
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Self::Value, E> {
        let number = serde_json::Number::from_f64(value)
            .ok_or_else(|| de::Error::custom("number out of range"))?;
        self.number(number.to_string())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = seq.next_element_seed(self.child_seed())? {
            values.push(value);
        }
        Ok(crate::jsonb::Jsonb::Array(values))
    }

    fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<Self::Value, A::Error> {
        let (token, variant_access) = data.variant::<String>()?;
        variant_access.unit_variant()?;
        self.number(token)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let Some(key) = map.next_key::<String>()? else {
            return Ok(crate::jsonb::Jsonb::Object(BTreeMap::new()));
        };
        let mut entries = BTreeMap::new();
        let first = map.next_value_seed(self.child_seed())?;
        entries.insert(key, first);
        while let Some(key) = map.next_key::<String>()? {
            let value = map.next_value_seed(self.child_seed())?;
            entries.insert(key, value);
        }
        Ok(crate::jsonb::Jsonb::Object(entries))
    }
}

/// Streaming seed for a legacy `Float64` value: only a number token, or
/// a quoted number token, is accepted. A structured token fails on its
/// opening delimiter, before its contents are read.
struct LegacyFloatSeed;

impl<'de> DeserializeSeed<'de> for LegacyFloatSeed {
    type Value = f64;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_newtype_struct(LEGACY_FLOAT_STRUCT_NAME, LegacyFloatVisitor)
    }
}

struct LegacyFloatVisitor;

fn parse_float_token<E: de::Error>(token: &str) -> Result<f64, E> {
    if token.len() > MAX_LEGACY_FLOAT_TOKEN_LEN {
        return Err(de::Error::custom("Float64 token too long"));
    }
    let value: f64 = token.parse().map_err(de::Error::custom)?;
    if value.is_finite() {
        Ok(value)
    } else {
        Err(de::Error::custom("expected a finite Float64"))
    }
}

impl<'de> Visitor<'de> for LegacyFloatVisitor {
    type Value = f64;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a finite Float64 number")
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<f64, E> {
        Ok(value as f64)
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<f64, E> {
        Ok(value as f64)
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<f64, E> {
        if value.is_finite() {
            Ok(value)
        } else {
            Err(de::Error::custom("expected a finite Float64"))
        }
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<f64, E> {
        parse_float_token(value)
    }

    fn visit_string<E: de::Error>(self, value: String) -> Result<f64, E> {
        parse_float_token(&value)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, _seq: A) -> Result<f64, A::Error> {
        Err(de::Error::custom("expected a Float64 number"))
    }

    fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<f64, A::Error> {
        let (token, variant_access) = data.variant::<String>()?;
        variant_access.unit_variant()?;
        parse_float_token(&token)
    }

    fn visit_map<A: MapAccess<'de>>(self, _map: A) -> Result<f64, A::Error> {
        Err(de::Error::custom("expected a Float64 number"))
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

const VALUE_VARIANTS: &[&str] = &[
    "Int64",
    "Text",
    "Bool",
    "Float64",
    "Timestamp",
    "Json",
    "JsonKey",
    "Null",
];

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ValueVisitor;
        impl<'de> Visitor<'de> for ValueVisitor {
            type Value = Value;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a storage value")
            }

            fn visit_str<E: de::Error>(self, variant: &str) -> Result<Value, E> {
                match variant {
                    "Null" => Ok(Value::Null),
                    other => Err(de::Error::unknown_variant(other, VALUE_VARIANTS)),
                }
            }

            fn visit_enum<A: de::EnumAccess<'de>>(self, data: A) -> Result<Value, A::Error> {
                let (variant, variant_access) = data.variant::<String>()?;
                let value = match variant.as_str() {
                    "Int64" => Value::Int64(variant_access.newtype_variant()?),
                    "Text" => Value::Text(variant_access.newtype_variant()?),
                    "Bool" => Value::Bool(variant_access.newtype_variant()?),
                    "Timestamp" => Value::Timestamp(variant_access.newtype_variant()?),
                    "Float64" => {
                        Value::Float64(variant_access.newtype_variant_seed(LegacyFloatSeed)?)
                    }
                    "Json" => variant_access
                        .newtype_variant_seed(LegacyJsonSeed::new())?
                        .into_value(),
                    "JsonKey" => {
                        let fields: JsonKeyFields = variant_access.newtype_variant()?;
                        Value::JsonKey {
                            canonical: fields.canonical,
                            json: fields.json,
                        }
                    }
                    "Null" => {
                        variant_access.unit_variant()?;
                        Value::Null
                    }
                    other => return Err(de::Error::unknown_variant(other, VALUE_VARIANTS)),
                };
                Ok(value)
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
                let Some(key) = map.next_key::<String>()? else {
                    return Err(de::Error::custom("empty storage value"));
                };
                let value = match key.as_str() {
                    "Int64" => Value::Int64(map.next_value()?),
                    "Text" => Value::Text(map.next_value()?),
                    "Bool" => Value::Bool(map.next_value()?),
                    "Timestamp" => Value::Timestamp(map.next_value()?),
                    "Float64" => Value::Float64(map.next_value_seed(LegacyFloatSeed)?),
                    "Json" => map.next_value_seed(LegacyJsonSeed::new())?.into_value(),
                    "JsonKey" => {
                        let fields: JsonKeyFields = map.next_value()?;
                        Value::JsonKey {
                            canonical: fields.canonical,
                            json: fields.json,
                        }
                    }
                    "Null" => {
                        let _ = map.next_value::<de::IgnoredAny>()?;
                        Value::Null
                    }
                    other => return Err(de::Error::unknown_variant(other, VALUE_VARIANTS)),
                };
                if map.next_key::<de::IgnoredAny>()?.is_some() {
                    return Err(de::Error::custom("storage value has multiple variants"));
                }
                Ok(value)
            }
        }
        deserializer.deserialize_enum("Value", VALUE_VARIANTS, ValueVisitor)
    }
}

impl Value {
    pub fn json_key(canonical: String, json: String) -> Self {
        Self::JsonKey {
            json: (canonical != json).then_some(json),
            canonical,
        }
    }

    pub fn as_jsonb(&self) -> Option<crate::jsonb::Jsonb> {
        use crate::jsonb::Jsonb;
        match self {
            Self::Json(value) => Some(Jsonb::from(value)),
            Self::JsonKey { canonical, json } => {
                Jsonb::parse_wal(json.as_ref().unwrap_or(canonical)).ok()
            }
            _ => None,
        }
    }

    pub fn is_json(&self) -> bool {
        matches!(self, Self::Json(_) | Self::JsonKey { .. })
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
}

/// Streaming JSON deserializer for legacy WAL records. It drives the
/// derived `CommitRecord` shapes directly from the reader buffer and
/// delivers number tokens to `deserialize_any` visitors as exact text
/// through the enum channel, so `Json` exact decimals survive without
/// buffering a whole structured value as raw text first. The caller
/// passes the verified historical payload length: every byte consumed
/// charges against it, strings stop accumulating once the remaining
/// length is spent, and each node therefore costs at most its encoded
/// bytes, so any dense value the historical encoding held still decodes.
pub(crate) struct LegacyDeserializer<R: std::io::BufRead> {
    reader: R,
    remaining: usize,
}

const MAX_LEGACY_NUMBER_TOKEN_LEN: usize = 262144;

impl<R: std::io::BufRead> LegacyDeserializer<R> {
    pub(crate) fn new(reader: R, byte_len: usize) -> Self {
        Self {
            reader,
            remaining: byte_len,
        }
    }

    pub(crate) fn end(&mut self) -> Result<(), serde_json::Error> {
        self.skip_ws()?;
        match self.peek()? {
            None => Ok(()),
            Some(_) => Err(de::Error::custom("trailing characters")),
        }
    }

    fn peek<E: de::Error>(&mut self) -> Result<Option<u8>, E> {
        self.reader
            .fill_buf()
            .map(|buf| buf.first().copied())
            .map_err(|error| E::custom(error.to_string()))
    }

    fn bump<E: de::Error>(&mut self) -> Result<Option<u8>, E> {
        let byte = self.peek::<E>()?;
        if byte.is_some() {
            self.reader.consume(1);
            self.remaining = self.remaining.saturating_sub(1);
        }
        Ok(byte)
    }

    fn skip_ws<E: de::Error>(&mut self) -> Result<(), E> {
        loop {
            match self.peek::<E>()? {
                Some(b' ' | b'\t' | b'\n' | b'\r') => {
                    self.bump::<E>()?;
                }
                _ => return Ok(()),
            }
        }
    }

    fn expect<E: de::Error>(&mut self, expected: u8) -> Result<(), E> {
        self.skip_ws()?;
        if self.bump::<E>()? == Some(expected) {
            Ok(())
        } else {
            Err(E::custom(format!("expected {}", expected as char)))
        }
    }

    fn parse_string<E: de::Error>(&mut self) -> Result<String, E> {
        let limit = self.remaining;
        self.parse_string_limited(limit)
    }

    fn parse_string_limited<E: de::Error>(&mut self, limit: usize) -> Result<String, E> {
        fn push_bounded<E: de::Error>(
            out: &mut Vec<u8>,
            bytes: &[u8],
            limit: usize,
        ) -> Result<(), E> {
            if out
                .len()
                .checked_add(bytes.len())
                .is_none_or(|len| len > limit)
            {
                return Err(E::custom("legacy string exceeds size bound"));
            }
            out.extend_from_slice(bytes);
            Ok(())
        }
        self.skip_ws()?;
        if self.bump::<E>()? != Some(b'"') {
            return Err(E::custom("expected string"));
        }
        let mut out: Vec<u8> = Vec::new();
        loop {
            let byte = self
                .bump::<E>()?
                .ok_or_else(|| E::custom("EOF while parsing string"))?;
            match byte {
                b'"' => break,
                b'\\' => {
                    let escape = self
                        .bump::<E>()?
                        .ok_or_else(|| E::custom("EOF while parsing string escape"))?;
                    match escape {
                        b'"' => push_bounded::<E>(&mut out, b"\"", limit)?,
                        b'\\' => push_bounded::<E>(&mut out, b"\\", limit)?,
                        b'/' => push_bounded::<E>(&mut out, b"/", limit)?,
                        b'b' => push_bounded::<E>(&mut out, &[0x08], limit)?,
                        b'f' => push_bounded::<E>(&mut out, &[0x0C], limit)?,
                        b'n' => push_bounded::<E>(&mut out, b"\n", limit)?,
                        b'r' => push_bounded::<E>(&mut out, b"\r", limit)?,
                        b't' => push_bounded::<E>(&mut out, b"\t", limit)?,
                        b'u' => {
                            let ch = self.parse_unicode_escape::<E>()?;
                            let mut buf = [0_u8; 4];
                            push_bounded::<E>(
                                &mut out,
                                ch.encode_utf8(&mut buf).as_bytes(),
                                limit,
                            )?;
                        }
                        _ => return Err(E::custom("invalid string escape")),
                    }
                }
                0x00..=0x1F => return Err(E::custom("control character in string")),
                _ => push_bounded::<E>(&mut out, &[byte], limit)?,
            }
        }
        String::from_utf8(out).map_err(|error| E::custom(error.to_string()))
    }

    fn parse_hex4<E: de::Error>(&mut self) -> Result<u32, E> {
        let mut value = 0_u32;
        for _ in 0..4 {
            let byte = self
                .bump::<E>()?
                .ok_or_else(|| E::custom("EOF in unicode escape"))?;
            let digit = (byte as char)
                .to_digit(16)
                .ok_or_else(|| E::custom("invalid unicode escape"))?;
            value = value * 16 + digit;
        }
        Ok(value)
    }

    fn parse_unicode_escape<E: de::Error>(&mut self) -> Result<char, E> {
        let first = self.parse_hex4::<E>()?;
        if (0xD800..0xDC00).contains(&first) {
            if self.bump::<E>()? != Some(b'\\') || self.bump::<E>()? != Some(b'u') {
                return Err(E::custom("lone leading surrogate in unicode escape"));
            }
            let second = self.parse_hex4::<E>()?;
            if !(0xDC00..0xE000).contains(&second) {
                return Err(E::custom("lone leading surrogate in unicode escape"));
            }
            let combined = 0x1_0000 + ((first - 0xD800) << 10) + (second - 0xDC00);
            return char::from_u32(combined).ok_or_else(|| E::custom("invalid unicode escape"));
        }
        char::from_u32(first).ok_or_else(|| E::custom("lone trailing surrogate in unicode escape"))
    }

    fn parse_number_token<E: de::Error>(&mut self) -> Result<String, E> {
        self.parse_number_token_limited(MAX_LEGACY_NUMBER_TOKEN_LEN)
    }

    fn parse_number_token_limited<E: de::Error>(&mut self, max_len: usize) -> Result<String, E> {
        self.skip_ws()?;
        let mut token = String::new();
        fn push_byte<E: de::Error>(token: &mut String, byte: u8, max_len: usize) -> Result<(), E> {
            if token.len() >= max_len {
                return Err(E::custom("legacy number token too long"));
            }
            token.push(byte as char);
            Ok(())
        }
        if self.peek::<E>()? == Some(b'-') {
            push_byte::<E>(&mut token, self.bump::<E>()?.unwrap(), max_len)?;
        }
        match self.peek::<E>()? {
            Some(b'0') => {
                push_byte::<E>(&mut token, self.bump::<E>()?.unwrap(), max_len)?;
                if matches!(self.peek::<E>()?, Some(b'0'..=b'9')) {
                    return Err(E::custom("invalid number"));
                }
            }
            Some(b'1'..=b'9') => {
                while matches!(self.peek::<E>()?, Some(b'0'..=b'9')) {
                    let byte = self.bump::<E>()?.unwrap();
                    push_byte::<E>(&mut token, byte, max_len)?;
                }
            }
            _ => return Err(E::custom("invalid number")),
        }
        if self.peek::<E>()? == Some(b'.') {
            push_byte::<E>(&mut token, self.bump::<E>()?.unwrap(), max_len)?;
            if !matches!(self.peek::<E>()?, Some(b'0'..=b'9')) {
                return Err(E::custom("invalid number"));
            }
            while matches!(self.peek::<E>()?, Some(b'0'..=b'9')) {
                let byte = self.bump::<E>()?.unwrap();
                push_byte::<E>(&mut token, byte, max_len)?;
            }
        }
        if matches!(self.peek::<E>()?, Some(b'e' | b'E')) {
            push_byte::<E>(&mut token, self.bump::<E>()?.unwrap(), max_len)?;
            if matches!(self.peek::<E>()?, Some(b'+' | b'-')) {
                push_byte::<E>(&mut token, self.bump::<E>()?.unwrap(), max_len)?;
            }
            if !matches!(self.peek::<E>()?, Some(b'0'..=b'9')) {
                return Err(E::custom("invalid number"));
            }
            while matches!(self.peek::<E>()?, Some(b'0'..=b'9')) {
                let byte = self.bump::<E>()?.unwrap();
                push_byte::<E>(&mut token, byte, max_len)?;
            }
        }
        Ok(token)
    }

    fn parse_literal<E: de::Error>(&mut self, literal: &str) -> Result<(), E> {
        for expected in literal.bytes() {
            if self.bump::<E>()? != Some(expected) {
                return Err(E::custom("invalid literal"));
            }
        }
        Ok(())
    }

    fn skip_value<E: de::Error>(&mut self, depth: usize) -> Result<(), E> {
        if depth > crate::jsonb::MAX_DEPTH {
            return Err(E::custom("legacy value exceeds nesting bound"));
        }
        self.skip_ws()?;
        match self.peek::<E>()? {
            Some(b'"') => {
                self.parse_string::<E>()?;
            }
            Some(b'{') => {
                self.bump::<E>()?;
                self.skip_ws()?;
                if self.peek::<E>()? == Some(b'}') {
                    self.bump::<E>()?;
                    return Ok(());
                }
                loop {
                    self.parse_string::<E>()?;
                    self.expect::<E>(b':')?;
                    self.skip_value::<E>(depth + 1)?;
                    self.skip_ws()?;
                    match self.bump::<E>()? {
                        Some(b',') => {}
                        Some(b'}') => break,
                        _ => return Err(E::custom("expected ',' or '}'")),
                    }
                }
            }
            Some(b'[') => {
                self.bump::<E>()?;
                self.skip_ws()?;
                if self.peek::<E>()? == Some(b']') {
                    self.bump::<E>()?;
                    return Ok(());
                }
                loop {
                    self.skip_value::<E>(depth + 1)?;
                    self.skip_ws()?;
                    match self.bump::<E>()? {
                        Some(b',') => {}
                        Some(b']') => break,
                        _ => return Err(E::custom("expected ',' or ']'")),
                    }
                }
            }
            Some(b't') => self.parse_literal::<E>("true")?,
            Some(b'f') => self.parse_literal::<E>("false")?,
            Some(b'n') => self.parse_literal::<E>("null")?,
            Some(b'-' | b'0'..=b'9') => {
                self.parse_number_token::<E>()?;
            }
            _ => return Err(E::custom("expected value")),
        }
        Ok(())
    }
}

struct LegacySeqAccess<'a, R: std::io::BufRead> {
    de: &'a mut LegacyDeserializer<R>,
    first: bool,
}

impl<'de, R: std::io::BufRead> SeqAccess<'de> for LegacySeqAccess<'_, R> {
    type Error = serde_json::Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Self::Error> {
        self.de.skip_ws()?;
        match self.de.peek()? {
            Some(b']') => {
                self.de.bump()?;
                Ok(None)
            }
            Some(b',') if !self.first => {
                self.de.bump()?;
                seed.deserialize(&mut *self.de).map(Some)
            }
            Some(_) if self.first => {
                self.first = false;
                seed.deserialize(&mut *self.de).map(Some)
            }
            _ => Err(de::Error::custom("expected ',' or ']'")),
        }
    }
}

struct LegacyMapAccess<'a, R: std::io::BufRead> {
    de: &'a mut LegacyDeserializer<R>,
    first: bool,
}

impl<'de, R: std::io::BufRead> MapAccess<'de> for LegacyMapAccess<'_, R> {
    type Error = serde_json::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        self.de.skip_ws()?;
        match self.de.peek()? {
            Some(b'}') => {
                self.de.bump()?;
                Ok(None)
            }
            Some(b'"') if self.first => {
                self.first = false;
                let key = self.de.parse_string()?;
                seed.deserialize(serde::de::value::StringDeserializer::<Self::Error>::new(
                    key,
                ))
                .map(Some)
            }
            Some(b',') if !self.first => {
                self.de.bump()?;
                self.de.skip_ws()?;
                if self.de.peek()? != Some(b'"') {
                    return Err(de::Error::custom("expected object key"));
                }
                let key = self.de.parse_string()?;
                seed.deserialize(serde::de::value::StringDeserializer::<Self::Error>::new(
                    key,
                ))
                .map(Some)
            }
            _ => Err(de::Error::custom("expected object key or '}'")),
        }
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        self.de.expect(b':')?;
        seed.deserialize(&mut *self.de)
    }
}

struct LegacyMapEnumAccess<'a, R: std::io::BufRead> {
    de: &'a mut LegacyDeserializer<R>,
    variant: String,
}

impl<'de, 'a, R: std::io::BufRead> EnumAccess<'de> for LegacyMapEnumAccess<'a, R> {
    type Error = serde_json::Error;
    type Variant = LegacyMapVariantAccess<'a, R>;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), Self::Error> {
        let value = seed.deserialize(serde::de::value::StringDeserializer::<Self::Error>::new(
            self.variant,
        ))?;
        Ok((value, LegacyMapVariantAccess { de: self.de }))
    }
}

struct LegacyMapVariantAccess<'a, R: std::io::BufRead> {
    de: &'a mut LegacyDeserializer<R>,
}

impl<'de, R: std::io::BufRead> VariantAccess<'de> for LegacyMapVariantAccess<'_, R> {
    type Error = serde_json::Error;

    fn unit_variant(self) -> Result<(), Self::Error> {
        self.de.skip_value(0)
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<T::Value, Self::Error> {
        seed.deserialize(self.de)
    }

    fn tuple_variant<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.de.expect(b'[')?;
        visitor.visit_seq(LegacySeqAccess {
            de: self.de,
            first: true,
        })
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.de.expect(b'{')?;
        visitor.visit_map(LegacyMapAccess {
            de: self.de,
            first: true,
        })
    }
}

struct LegacyStringEnumAccess {
    variant: String,
}

impl<'de> EnumAccess<'de> for LegacyStringEnumAccess {
    type Error = serde_json::Error;
    type Variant = LegacyUnitVariantAccess;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), Self::Error> {
        let value = seed.deserialize(serde::de::value::StringDeserializer::<Self::Error>::new(
            self.variant,
        ))?;
        Ok((value, LegacyUnitVariantAccess))
    }
}

struct LegacyUnitVariantAccess;

impl<'de> VariantAccess<'de> for LegacyUnitVariantAccess {
    type Error = serde_json::Error;

    fn unit_variant(self) -> Result<(), Self::Error> {
        Ok(())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(
        self,
        _seed: T,
    ) -> Result<T::Value, Self::Error> {
        Err(de::Error::invalid_type(
            de::Unexpected::UnitVariant,
            &"newtype variant",
        ))
    }

    fn tuple_variant<V: Visitor<'de>>(
        self,
        _len: usize,
        _visitor: V,
    ) -> Result<V::Value, Self::Error> {
        Err(de::Error::invalid_type(
            de::Unexpected::UnitVariant,
            &"tuple variant",
        ))
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, Self::Error> {
        Err(de::Error::invalid_type(
            de::Unexpected::UnitVariant,
            &"struct variant",
        ))
    }
}

macro_rules! legacy_numeric {
    ($name:ident, $visit:ident, $parse:ty) => {
        fn $name<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            let token = self.number_token_for()?;
            let value: $parse = token
                .parse()
                .map_err(|_| de::Error::invalid_value(de::Unexpected::Str(&token), &visitor))?;
            visitor.$visit(value)
        }
    };
}

impl<R: std::io::BufRead> LegacyDeserializer<R> {
    fn number_token_for(&mut self) -> Result<String, serde_json::Error> {
        self.skip_ws()?;
        match self.peek()? {
            Some(b'-' | b'0'..=b'9') => self.parse_number_token(),
            Some(b'"') => {
                let text = self.parse_string()?;
                Err(de::Error::invalid_type(
                    de::Unexpected::Str(&text),
                    &LegacyExpected,
                ))
            }
            Some(b't') => {
                self.parse_literal("true")?;
                Err(de::Error::invalid_type(
                    de::Unexpected::Bool(true),
                    &LegacyExpected,
                ))
            }
            Some(b'f') => {
                self.parse_literal("false")?;
                Err(de::Error::invalid_type(
                    de::Unexpected::Bool(false),
                    &LegacyExpected,
                ))
            }
            Some(b'n') => {
                self.parse_literal("null")?;
                Err(de::Error::invalid_type(
                    de::Unexpected::Unit,
                    &LegacyExpected,
                ))
            }
            _ => Err(de::Error::custom("expected number")),
        }
    }
}

struct LegacyExpected;

impl de::Expected for LegacyExpected {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a number")
    }
}

impl<'de, R: std::io::BufRead> Deserializer<'de> for &mut LegacyDeserializer<R> {
    type Error = serde_json::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.skip_ws()?;
        match self.peek()? {
            Some(b'"') => {
                let text = self.parse_string()?;
                visitor.visit_string(text)
            }
            Some(b'{') => {
                self.bump()?;
                visitor.visit_map(LegacyMapAccess {
                    de: self,
                    first: true,
                })
            }
            Some(b'[') => {
                self.bump()?;
                visitor.visit_seq(LegacySeqAccess {
                    de: self,
                    first: true,
                })
            }
            Some(b't') => {
                self.parse_literal("true")?;
                visitor.visit_bool(true)
            }
            Some(b'f') => {
                self.parse_literal("false")?;
                visitor.visit_bool(false)
            }
            Some(b'n') => {
                self.parse_literal("null")?;
                visitor.visit_unit()
            }
            Some(b'-' | b'0'..=b'9') => {
                let token = self.parse_number_token()?;
                visitor.visit_enum(LegacyStringEnumAccess { variant: token })
            }
            _ => Err(de::Error::custom("expected value")),
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.skip_ws()?;
        match self.peek()? {
            Some(b't') => {
                self.parse_literal("true")?;
                visitor.visit_bool(true)
            }
            Some(b'f') => {
                self.parse_literal("false")?;
                visitor.visit_bool(false)
            }
            _ => Err(de::Error::custom("expected boolean")),
        }
    }

    legacy_numeric!(deserialize_i8, visit_i64, i64);
    legacy_numeric!(deserialize_i16, visit_i64, i64);
    legacy_numeric!(deserialize_i32, visit_i64, i64);
    legacy_numeric!(deserialize_i64, visit_i64, i64);
    legacy_numeric!(deserialize_i128, visit_i128, i128);
    legacy_numeric!(deserialize_u8, visit_u64, u64);
    legacy_numeric!(deserialize_u16, visit_u64, u64);
    legacy_numeric!(deserialize_u32, visit_u64, u64);
    legacy_numeric!(deserialize_u64, visit_u64, u64);
    legacy_numeric!(deserialize_u128, visit_u128, u128);

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_f64(visitor)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        let token = self.number_token_for()?;
        let value: f64 = token
            .parse()
            .map_err(|_| de::Error::invalid_value(de::Unexpected::Str(&token), &visitor))?;
        if value.is_finite() {
            visitor.visit_f64(value)
        } else {
            Err(de::Error::invalid_value(
                de::Unexpected::Float(value),
                &visitor,
            ))
        }
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        let text = self.parse_string()?;
        let mut chars = text.chars();
        match (chars.next(), chars.next()) {
            (Some(ch), None) => visitor.visit_char(ch),
            _ => Err(de::Error::invalid_value(
                de::Unexpected::Str(&text),
                &visitor,
            )),
        }
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        let text = self.parse_string()?;
        visitor.visit_string(text)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        let text = self.parse_string()?;
        visitor.visit_byte_buf(text.into_bytes())
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.skip_ws()?;
        if self.peek()? == Some(b'n') {
            self.parse_literal("null")?;
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.skip_ws()?;
        if self.peek()? == Some(b'n') {
            self.parse_literal("null")?;
            visitor.visit_unit()
        } else {
            Err(de::Error::custom("expected null"))
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        if name == LEGACY_FLOAT_STRUCT_NAME {
            self.skip_ws()?;
            return match self.peek()? {
                Some(b'"') => {
                    let text = self.parse_string_limited(MAX_LEGACY_FLOAT_TOKEN_LEN)?;
                    visitor.visit_enum(LegacyStringEnumAccess { variant: text })
                }
                Some(b'-' | b'0'..=b'9') => {
                    let token = self.parse_number_token_limited(MAX_LEGACY_FLOAT_TOKEN_LEN)?;
                    visitor.visit_enum(LegacyStringEnumAccess { variant: token })
                }
                _ => Err(de::Error::custom("expected a Float64 number")),
            };
        }
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.expect(b'[')?;
        visitor.visit_seq(LegacySeqAccess {
            de: self,
            first: true,
        })
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.expect(b'{')?;
        visitor.visit_map(LegacyMapAccess {
            de: self,
            first: true,
        })
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_map(visitor)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.skip_ws()?;
        match self.peek()? {
            Some(b'"') => {
                let variant = self.parse_string()?;
                visitor.visit_enum(LegacyStringEnumAccess { variant })
            }
            Some(b'{') => {
                self.bump()?;
                self.skip_ws()?;
                if self.peek()? == Some(b'}') {
                    return Err(de::Error::custom("empty enum map"));
                }
                let variant = self.parse_string()?;
                self.expect(b':')?;
                let value = visitor.visit_enum(LegacyMapEnumAccess {
                    de: &mut *self,
                    variant,
                })?;
                self.expect(b'}')?;
                Ok(value)
            }
            _ => Err(de::Error::custom("expected enum variant")),
        }
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        let text = self.parse_string()?;
        visitor.visit_string(text)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.skip_value(0)?;
        visitor.visit_unit()
    }

    fn is_human_readable(&self) -> bool {
        true
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ColumnType {
    Int64,
    Text,
    Bool,
    Float64,
    Timestamp,
    Json,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum DefaultExpr {
    Const(Value),
    Now,
    /// Phase A 2026-05-22: auto-generated monotonic BIGINT for tables
    /// declared without a primary key. The parser injects a synthetic
    /// `__opendb_rowid` column with this default; the executor populates
    /// it from a global atomic counter at INSERT time so PG-style
    /// "heap table without explicit PK" workloads (pgbench_history etc.)
    /// have a row identity.
    AutoRowId,
}

fn default_true() -> bool {
    true
}

fn is_false(value: &bool) -> bool {
    !value
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnDefinition {
    pub name: String,
    pub data_type: ColumnType,
    pub primary_key: bool,
    /// Position in a composite primary key. Legacy single-column keys omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_key_position: Option<usize>,
    /// Explicit name of a table-level primary key, stored on its first column.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_key_name: Option<String>,
    #[serde(default = "default_true")]
    pub nullable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<DefaultExpr>,
}

impl ColumnDefinition {
    pub fn new(name: impl Into<String>, data_type: ColumnType) -> Self {
        Self {
            name: name.into(),
            data_type,
            primary_key: false,
            primary_key_position: None,
            primary_key_name: None,
            nullable: true,
            default: None,
        }
    }

    pub fn primary_key(name: impl Into<String>, data_type: ColumnType) -> Self {
        Self {
            name: name.into(),
            data_type,
            primary_key: true,
            primary_key_position: None,
            primary_key_name: None,
            nullable: false,
            default: None,
        }
    }

    pub fn not_null(mut self) -> Self {
        self.nullable = false;
        self
    }

    pub fn with_default(mut self, expr: DefaultExpr) -> Self {
        self.default = Some(expr);
        self
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnValue {
    pub column: String,
    pub value: Value,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeSplit {
    pub source_range_id: RangeId,
    pub split_key: String,
    pub left: RangeDescriptor,
    pub right: RangeDescriptor,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeMerge {
    pub source_range_ids: Vec<RangeId>,
    pub merged: RangeDescriptor,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Mutation {
    CreateTable {
        table: String,
        columns: Vec<ColumnDefinition>,
    },
    InsertRow {
        table: String,
        key: String,
        values: Vec<ColumnValue>,
    },
    DeleteRow {
        table: String,
        key: String,
    },
    PutRangeDescriptor {
        descriptor: RangeDescriptor,
    },
    SplitRange {
        split: RangeSplit,
    },
    MergeRanges {
        merge: RangeMerge,
    },
    PutArchiveObjectPointer {
        pointer: ArchiveObjectPointer,
    },
    PutRecoveryArtifactPointer {
        artifact: RecoveryArtifactPointer,
    },
    AlterTable {
        table: String,
        op: AlterTableOp,
    },
    UpdateRow {
        table: String,
        key: String,
        assignments: Vec<ColumnValue>,
    },
    /// Phase A 2026-05-22: `DROP TABLE` removes the table from the
    /// projection and the range catalog. `if_exists` is parser-level only
    /// (the parser elides the statement when the table is missing); the
    /// mutation itself is unconditional and errors out on missing tables
    /// so a torn / partially replayed WAL does not silently mask a bug.
    DropTable {
        table: String,
    },
    /// Phase A 2026-05-22: `TRUNCATE TABLE` drops all rows but keeps the
    /// schema. Multi-table `TRUNCATE TABLE t1, t2, ..` is exploded into N
    /// statements by the parser, same shape as DROP TABLE.
    TruncateTable {
        table: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum AlterTableOp {
    AddColumn(ColumnDefinition),
    DropColumn {
        column: String,
    },
    RenameColumn {
        from: String,
        to: String,
    },
    AddConstraint(NamedConstraint),
    AddIndex(IndexDescriptor),
    /// Rename the table while keeping its existing key and index names.
    RenameTable {
        to: String,
        /// Historical records derived unnamed primary keys from the new name.
        #[serde(default, skip_serializing_if = "is_false")]
        preserve_primary_key_name: bool,
        /// Historical records left foreign keys pointing to the old name.
        #[serde(default, skip_serializing_if = "is_false")]
        update_foreign_key_references: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedConstraint {
    pub name: String,
    pub kind: ConstraintKind,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ConstraintKind {
    ForeignKey {
        columns: Vec<String>,
        references_table: String,
        references_columns: Vec<String>,
        on_delete: ReferentialAction,
        on_update: ReferentialAction,
    },
    Unique {
        columns: Vec<String>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ReferentialAction {
    NoAction,
    Cascade,
    SetNull,
    SetDefault,
    Restrict,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexDescriptor {
    pub name: String,
    pub columns: Vec<String>,
    #[serde(default)]
    pub unique: bool,
    #[serde(default)]
    pub if_not_exists: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitRecord {
    pub version: u16,
    pub tx_id: TransactionId,
    pub range_id: RangeId,
    pub ts: LogicalTimestamp,
    pub actor: String,
    /// Unmarked WAL records retain the original constraint comparisons.
    #[serde(default, skip_serializing_if = "is_false")]
    pub semantic_jsonb_keys: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub enforce_relation_namespace: bool,
    pub mutations: Vec<Mutation>,
}

impl CommitRecord {
    pub const VERSION: u16 = 2;
    pub const BOOTSTRAP_ACTOR: &'static str = "system";

    pub fn new(tx_id: TransactionId, ts: LogicalTimestamp, mutations: Vec<Mutation>) -> Self {
        Self::new_with_actor(tx_id, ts, Self::BOOTSTRAP_ACTOR, mutations)
    }

    pub fn new_with_actor(
        tx_id: TransactionId,
        ts: LogicalTimestamp,
        actor: impl Into<String>,
        mutations: Vec<Mutation>,
    ) -> Self {
        Self::new_for_range(RangeId::ROOT, tx_id, ts, actor, mutations)
    }

    pub fn new_for_range(
        range_id: RangeId,
        tx_id: TransactionId,
        ts: LogicalTimestamp,
        actor: impl Into<String>,
        mutations: Vec<Mutation>,
    ) -> Self {
        let semantic_jsonb_keys = mutations.iter().any(|mutation| match mutation {
            Mutation::CreateTable { columns, .. } => columns
                .iter()
                .any(|column| column.primary_key_name.is_some()),
            // INSERT carries every column, so its key comparisons can only
            // involve JSONB when one of the supplied values is JSON.
            Mutation::InsertRow { values, .. } => {
                values.iter().any(|column| column.value.is_json())
            }
            Mutation::UpdateRow { .. }
            | Mutation::DeleteRow { .. }
            | Mutation::AlterTable {
                op: AlterTableOp::AddConstraint(_),
                ..
            } => true,
            _ => false,
        });
        let enforce_relation_namespace = mutations.iter().any(|mutation| {
            matches!(
                mutation,
                Mutation::CreateTable { .. }
                    | Mutation::AlterTable {
                        op: AlterTableOp::AddConstraint(NamedConstraint {
                            kind: ConstraintKind::Unique { .. },
                            ..
                        }) | AlterTableOp::AddIndex(_)
                            | AlterTableOp::RenameTable { .. },
                        ..
                    }
            )
        });
        Self {
            version: Self::VERSION,
            tx_id,
            range_id,
            ts,
            actor: actor.into(),
            semantic_jsonb_keys,
            enforce_relation_namespace,
            mutations,
        }
    }

    pub fn root_bootstrap(replica_node_ids: Vec<u64>) -> Self {
        let mut replica_node_ids = replica_node_ids;
        replica_node_ids.sort_unstable();
        replica_node_ids.dedup();
        Self::new_with_actor(
            TransactionId(0),
            LogicalTimestamp(0),
            Self::BOOTSTRAP_ACTOR,
            vec![Mutation::PutRangeDescriptor {
                descriptor: RangeDescriptor {
                    range_id: RangeId::ROOT,
                    parent_range_id: None,
                    key_start: None,
                    key_end: None,
                    replica_node_ids,
                },
            }],
        )
    }

    pub fn is_root_bootstrap(&self) -> bool {
        self.tx_id == TransactionId(0)
            && self.ts == LogicalTimestamp(0)
            && self.range_id == RangeId::ROOT
            && self.actor == Self::BOOTSTRAP_ACTOR
            && matches!(
                self.mutations.as_slice(),
                [Mutation::PutRangeDescriptor { descriptor }]
                    if descriptor.range_id == RangeId::ROOT
                        && descriptor.parent_range_id.is_none()
                        && descriptor.key_start.is_none()
                        && descriptor.key_end.is_none()
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::archive_manifest::{
        ArchiveBackendKind, ArchiveObjectPointer, CompressionKind, RecoveryArtifactKind,
        RecoveryArtifactPointer,
    };
    use opendb_common::{LogicalTimestamp, RangeId, TransactionId};

    #[test]
    fn alter_table_mutation_round_trips_through_serde() {
        let cases = vec![
            Mutation::AlterTable {
                table: "users".to_owned(),
                op: AlterTableOp::AddColumn(ColumnDefinition::new("email", ColumnType::Text)),
            },
            Mutation::AlterTable {
                table: "users".to_owned(),
                op: AlterTableOp::DropColumn {
                    column: "legacy".to_owned(),
                },
            },
            Mutation::AlterTable {
                table: "users".to_owned(),
                op: AlterTableOp::RenameColumn {
                    from: "old".to_owned(),
                    to: "new".to_owned(),
                },
            },
            Mutation::AlterTable {
                table: "users".to_owned(),
                op: AlterTableOp::AddConstraint(NamedConstraint {
                    name: "users_org_fk".to_owned(),
                    kind: ConstraintKind::ForeignKey {
                        columns: vec!["org_id".to_owned()],
                        references_table: "orgs".to_owned(),
                        references_columns: vec!["id".to_owned()],
                        on_delete: ReferentialAction::Cascade,
                        on_update: ReferentialAction::NoAction,
                    },
                }),
            },
            Mutation::AlterTable {
                table: "users".to_owned(),
                op: AlterTableOp::AddIndex(IndexDescriptor {
                    name: "users_org_idx".to_owned(),
                    columns: vec!["org_id".to_owned()],
                    unique: false,
                    if_not_exists: true,
                }),
            },
        ];
        for value in cases {
            let json = serde_json::to_string(&value).expect("serialize");
            let parsed: Mutation = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(parsed, value);
        }
    }

    #[test]
    fn value_round_trips_through_serde_for_every_variant() {
        for value in [
            Value::Int64(42),
            Value::Text("hello".to_owned()),
            Value::Bool(true),
            Value::Bool(false),
            Value::Float64(3.5),
            Value::Timestamp(1_700_000_000_000_000),
            Value::Json(serde_json::json!({"k": "v", "n": 7, "arr": [1, 2, 3]})),
            Value::Json(serde_json::json!([])),
            Value::Json(serde_json::Value::Null),
            Value::Null,
        ] {
            let json = serde_json::to_string(&value).expect("serialize");
            let parsed: Value = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(parsed, value);
        }
    }

    #[test]
    fn column_definition_serializes_nullable_and_default() {
        let definition = ColumnDefinition::new("created_at", ColumnType::Timestamp)
            .not_null()
            .with_default(DefaultExpr::Now);
        let json = serde_json::to_value(&definition).expect("serialize");

        assert_eq!(json["name"], "created_at");
        assert_eq!(json["data_type"], "Timestamp");
        assert_eq!(json["primary_key"], false);
        assert_eq!(json["nullable"], false);
        assert_eq!(json["default"], "Now");
    }

    #[test]
    fn column_definition_reads_legacy_payload_without_nullable_and_default() {
        let legacy = serde_json::json!({
            "name": "id",
            "data_type": "Int64",
            "primary_key": true,
        });
        let parsed: ColumnDefinition = serde_json::from_value(legacy).expect("legacy parse");
        assert!(parsed.nullable);
        assert!(parsed.default.is_none());
    }

    #[test]
    fn commit_record_has_stable_version_and_root_range() {
        let record = CommitRecord::new(
            TransactionId(42),
            LogicalTimestamp(7),
            vec![Mutation::CreateTable {
                table: "users".to_string(),
                columns: vec![
                    ColumnDefinition::primary_key("id", ColumnType::Int64),
                    ColumnDefinition::new("name", ColumnType::Text),
                ],
            }],
        );

        assert_eq!(CommitRecord::VERSION, 2);
        assert_eq!(record.version, CommitRecord::VERSION);
        assert_eq!(record.tx_id, TransactionId(42));
        assert_eq!(record.range_id, RangeId::ROOT);
        assert_eq!(record.ts, LogicalTimestamp(7));
        assert_eq!(record.actor, "system");
        assert_eq!(record.mutations.len(), 1);
    }

    #[test]
    fn commit_record_serializes_range_descriptor_metadata_mutation() {
        let descriptor = RangeDescriptor {
            range_id: RangeId::ROOT,
            parent_range_id: None,
            key_start: None,
            key_end: None,
            replica_node_ids: vec![0, 1, 2],
        };
        let record = CommitRecord::new(
            TransactionId(43),
            LogicalTimestamp(8),
            vec![Mutation::PutRangeDescriptor {
                descriptor: descriptor.clone(),
            }],
        );
        let encoded = serde_json::to_string(&record).expect("serialize range descriptor record");
        let decoded: CommitRecord =
            serde_json::from_str(&encoded).expect("deserialize range descriptor record");

        assert_eq!(decoded, record);
        assert_eq!(record.version, CommitRecord::VERSION);
        assert_eq!(CommitRecord::VERSION, 2);
        assert_eq!(
            record.mutations,
            vec![Mutation::PutRangeDescriptor { descriptor }]
        );
    }

    #[test]
    fn commit_record_serializes_archive_object_pointer_metadata_mutation() {
        let pointer = ArchiveObjectPointer {
            backend: ArchiveBackendKind::GoogleCloudStorage,
            bucket: "opendb-archives".to_owned(),
            key: "root-range/00000002.wal".to_owned(),
            content_sha256: "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
                .to_owned(),
        };
        let record = CommitRecord::new(
            TransactionId(49),
            LogicalTimestamp(14),
            vec![Mutation::PutArchiveObjectPointer {
                pointer: pointer.clone(),
            }],
        );
        let encoded =
            serde_json::to_string(&record).expect("serialize archive object pointer record");
        let decoded: CommitRecord =
            serde_json::from_str(&encoded).expect("deserialize archive object pointer record");

        assert_eq!(decoded, record);
        assert_eq!(record.version, CommitRecord::VERSION);
        assert_eq!(CommitRecord::VERSION, 2);
        assert_eq!(
            record.mutations,
            vec![Mutation::PutArchiveObjectPointer { pointer }]
        );
    }

    #[test]
    fn commit_record_serializes_recovery_artifact_pointer_metadata_mutation() {
        let artifact = RecoveryArtifactPointer {
            artifact_kind: RecoveryArtifactKind::WalSegment,
            range_id: RangeId::ROOT,
            object: ArchiveObjectPointer {
                backend: ArchiveBackendKind::GoogleCloudStorage,
                bucket: "opendb-archives".to_owned(),
                key: "root-range/00000005.wal".to_owned(),
                content_sha256: "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
                    .to_owned(),
            },
            format_version: 1,
            tx_id_start: TransactionId(0),
            tx_id_end: TransactionId(10),
            ts_start: LogicalTimestamp(0),
            ts_end: LogicalTimestamp(10),
            record_count: 11,
            byte_len: 4096,
            compression: CompressionKind::None,
        };
        let record = CommitRecord::new(
            TransactionId(50),
            LogicalTimestamp(15),
            vec![Mutation::PutRecoveryArtifactPointer {
                artifact: artifact.clone(),
            }],
        );
        let encoded =
            serde_json::to_string(&record).expect("serialize recovery artifact pointer record");
        let decoded: CommitRecord =
            serde_json::from_str(&encoded).expect("deserialize recovery artifact pointer record");

        assert_eq!(decoded, record);
        assert_eq!(record.version, CommitRecord::VERSION);
        assert_eq!(CommitRecord::VERSION, 2);
        assert_eq!(
            encoded,
            r#"{"version":2,"tx_id":50,"range_id":1,"ts":15,"actor":"system","mutations":[{"PutRecoveryArtifactPointer":{"artifact":{"artifact_kind":"wal_segment","range_id":1,"object":{"backend":"google_cloud_storage","bucket":"opendb-archives","key":"root-range/00000005.wal","content_sha256":"abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"},"format_version":1,"tx_id_start":0,"tx_id_end":10,"ts_start":0,"ts_end":10,"record_count":11,"byte_len":4096,"compression":"none"}}}]}"#
        );
        assert_eq!(
            record.mutations,
            vec![Mutation::PutRecoveryArtifactPointer { artifact }]
        );
    }

    #[test]
    fn commit_record_serializes_range_split_metadata_mutation() {
        let split = RangeSplit {
            source_range_id: RangeId::ROOT,
            split_key: "orders/".to_owned(),
            left: RangeDescriptor {
                range_id: RangeId(2),
                parent_range_id: Some(RangeId::ROOT),
                key_start: None,
                key_end: Some("orders/".to_owned()),
                replica_node_ids: vec![0, 1, 2],
            },
            right: RangeDescriptor {
                range_id: RangeId(3),
                parent_range_id: Some(RangeId::ROOT),
                key_start: Some("orders/".to_owned()),
                key_end: None,
                replica_node_ids: vec![0, 1, 2],
            },
        };
        let record = CommitRecord::new(
            TransactionId(51),
            LogicalTimestamp(16),
            vec![Mutation::SplitRange {
                split: split.clone(),
            }],
        );

        let encoded = serde_json::to_string(&record).expect("serialize split record");
        let decoded: CommitRecord = serde_json::from_str(&encoded).expect("decode split record");

        assert_eq!(decoded, record);
        assert_eq!(record.version, CommitRecord::VERSION);
        assert_eq!(CommitRecord::VERSION, 2);
        assert_eq!(record.mutations, vec![Mutation::SplitRange { split }]);
    }

    #[test]
    fn commit_record_serializes_range_merge_metadata_mutation() {
        let merge = RangeMerge {
            source_range_ids: vec![RangeId(2), RangeId(3)],
            merged: RangeDescriptor {
                range_id: RangeId(4),
                parent_range_id: Some(RangeId::ROOT),
                key_start: None,
                key_end: None,
                replica_node_ids: vec![0, 1, 2],
            },
        };
        let record = CommitRecord::new(
            TransactionId(52),
            LogicalTimestamp(17),
            vec![Mutation::MergeRanges {
                merge: merge.clone(),
            }],
        );

        let encoded = serde_json::to_string(&record).expect("serialize merge record");
        let decoded: CommitRecord = serde_json::from_str(&encoded).expect("decode merge record");

        assert_eq!(decoded, record);
        assert_eq!(record.version, CommitRecord::VERSION);
        assert_eq!(CommitRecord::VERSION, 2);
        assert_eq!(record.mutations, vec![Mutation::MergeRanges { merge }]);
    }

    #[test]
    fn commit_record_builds_record_for_logical_range() {
        let record = CommitRecord::new_for_range(
            RangeId(2),
            TransactionId(53),
            LogicalTimestamp(18),
            CommitRecord::BOOTSTRAP_ACTOR,
            vec![Mutation::InsertRow {
                table: "accounts".to_owned(),
                key: "1".to_owned(),
                values: vec![ColumnValue {
                    column: "id".to_owned(),
                    value: Value::Int64(1),
                }],
            }],
        );

        assert_eq!(record.range_id, RangeId(2));
        assert_eq!(record.tx_id, TransactionId(53));
        assert_eq!(record.ts, LogicalTimestamp(18));
    }

    #[test]
    fn commit_record_builds_stable_root_bootstrap_record() {
        let record = CommitRecord::root_bootstrap(vec![2, 0, 1]);

        assert_eq!(record.version, CommitRecord::VERSION);
        assert_eq!(record.tx_id, TransactionId(0));
        assert_eq!(record.ts, LogicalTimestamp(0));
        assert_eq!(record.range_id, RangeId::ROOT);
        assert_eq!(record.actor, "system");
        assert_eq!(
            record.mutations,
            vec![Mutation::PutRangeDescriptor {
                descriptor: RangeDescriptor {
                    range_id: RangeId::ROOT,
                    parent_range_id: None,
                    key_start: None,
                    key_end: None,
                    replica_node_ids: vec![0, 1, 2],
                },
            }]
        );
        assert!(record.is_root_bootstrap());
    }
}
