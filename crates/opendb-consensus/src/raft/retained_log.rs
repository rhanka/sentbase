use super::{
    MAX_RAFT_RPC_FRAME_LEN, PersistedRootRangeRaftStoreState, RAFT_STORE_VERSION_V3,
    RAFT_STORE_VERSION_V4, RootRangeCommand, RootRangeEntry, RootRangeLogId,
};
use opendb_storage::wal::decode_legacy_commit_record;
use openraft::EntryPayload;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::ops::RangeBounds;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

const MAX_LEGACY_RECORD_LEN: u64 = u32::MAX as u64;
const MAX_LEGACY_ENTRY_LEN: u64 = MAX_LEGACY_RECORD_LEN + MAX_RAFT_RPC_FRAME_LEN as u64;

#[derive(Clone, Debug, Default)]
pub(super) struct RetainedLog {
    pub(super) separate_hard_state: bool,
    file: Option<Arc<File>>,
    entries: Arc<BTreeMap<u64, RetainedEntry>>,
    total_bytes: u64,
}

#[derive(Clone, Debug)]
enum RetainedEntry {
    OnDisk {
        offset: u64,
        len: u64,
        log_id: RootRangeLogId,
    },
    Pending {
        entry: Arc<RootRangeEntry>,
        encoded_len: u64,
    },
}

impl RetainedLog {
    pub(super) fn load(file: File) -> io::Result<PersistedRootRangeRaftStoreState<Self>> {
        let file = Arc::new(file);
        let mut metadata = serde_json::Map::new();
        let mut logs = None;
        let mut reader = BufReader::new(file.try_clone()?);
        reader.seek(SeekFrom::Start(0))?;
        read_object(&mut reader, |reader, name| {
            if name == "logs" {
                if logs.is_some() {
                    return Err(invalid("duplicate retained log"));
                }
                let mut entries = BTreeMap::new();
                let mut total_bytes = 0u64;
                read_object(reader, |reader, key| {
                    let index = key.parse::<u64>().map_err(invalid)?;
                    let offset = reader.stream_position()?;
                    let len = skip_value(reader, MAX_LEGACY_ENTRY_LEN)?;
                    if len > MAX_RAFT_RPC_FRAME_LEN as u64 {
                        // The historical single-record command could be committed by
                        // a one-node Raft group without crossing the RPC frame limit.
                        let mut records = legacy_records(&file, offset, len)
                            .map_err(|_| invalid("retained state value exceeds decoding bound"))?;
                        if records.array {
                            return Err(invalid("retained state value exceeds decoding bound"));
                        }
                        let (record_len, _) = records.next_record()?;
                        if len - record_len > MAX_RAFT_RPC_FRAME_LEN as u64 {
                            return Err(invalid("retained state value exceeds decoding bound"));
                        }
                    }
                    let entry = decode_entry(&file, offset, len)?;
                    if entries
                        .insert(
                            index,
                            RetainedEntry::OnDisk {
                                offset,
                                len,
                                log_id: entry.log_id,
                            },
                        )
                        .is_some()
                    {
                        return Err(invalid("duplicate retained log index"));
                    }
                    total_bytes = total_bytes.saturating_add(len);
                    Ok(())
                })?;
                logs = Some(Self {
                    separate_hard_state: false,
                    file: Some(Arc::clone(&file)),
                    entries: Arc::new(entries),
                    total_bytes,
                });
                return Ok(());
            }
            let value = if name == "rejections" && token(reader)? == Some(b'{') {
                let mut reasons = serde_json::Map::new();
                read_object(reader, |reader, key| {
                    let value = read_value(reader, &file)?;
                    if reasons.insert(key, value).is_some() {
                        return Err(invalid("duplicate retained rejection key"));
                    }
                    Ok(())
                })?;
                serde_json::Value::Object(reasons)
            } else {
                read_value(reader, &file)?
            };
            if metadata.insert(name, value).is_some() {
                return Err(invalid("duplicate retained state field"));
            }
            Ok(())
        })?;
        if token(&mut reader)?.is_some() {
            return Err(invalid("trailing data after retained state"));
        }
        metadata.insert("logs".to_owned(), serde_json::Value::Null);
        let mut state: PersistedRootRangeRaftStoreState<()> =
            serde_json::from_value(serde_json::Value::Object(metadata)).map_err(invalid)?;
        let mut logs = logs.ok_or_else(|| invalid("missing retained log"))?;
        if state.version == RAFT_STORE_VERSION_V4 {
            logs.separate_hard_state = true;
            state.version = RAFT_STORE_VERSION_V3;
        }
        Ok(state.with_logs(logs))
    }

    pub(super) fn read(&self, index: u64) -> io::Result<Option<RootRangeEntry>> {
        self.entries
            .get(&index)
            .map(|entry| self.decode(entry))
            .transpose()
    }

    pub(super) fn id(&self, index: u64) -> Option<RootRangeLogId> {
        self.entries.get(&index).map(RetainedEntry::id)
    }

    pub(super) fn last_id(&self) -> Option<RootRangeLogId> {
        self.entries.values().next_back().map(RetainedEntry::id)
    }

    /// Number of retained entries (design §10.3 `/status`
    /// `retainedLogEntries`).
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Sum of retained-entry encoded lengths for indices strictly after
    /// `index` (design §6.1 watchdog byte accounting: retained-log bytes
    /// since `L_s`). Both on-disk and pending entries cache their encoded
    /// length on insert/load, so this never re-serializes entries on apply.
    pub(super) fn bytes_after(&self, index: u64) -> u64 {
        if self.first_index().is_none_or(|first| first > index) {
            return self.total_bytes;
        }
        self.entries
            .range((std::ops::Bound::Excluded(index), std::ops::Bound::Unbounded))
            .fold(0u64, |acc, (_, entry)| {
                acc.saturating_add(entry.encoded_len())
            })
    }

    pub(super) fn read_range(
        &self,
        range: impl RangeBounds<u64>,
    ) -> impl Iterator<Item = (u64, io::Result<RootRangeEntry>)> {
        self.entries
            .range(range)
            .map(|(index, entry)| (*index, self.decode(entry)))
    }

    pub(super) fn legacy_records(&self, index: u64) -> io::Result<LegacyRecords<'_>> {
        let Some(RetainedEntry::OnDisk { offset, len, .. }) = self.entries.get(&index) else {
            return Err(invalid("missing on-disk retained entry"));
        };
        legacy_records(self.file.as_ref().expect("indexed log file"), *offset, *len)
    }

    pub(super) fn insert(&mut self, index: u64, entry: RootRangeEntry) {
        let encoded_len = encoded_entry_len(&entry);
        let replaced = Arc::make_mut(&mut self.entries).insert(
            index,
            RetainedEntry::Pending {
                entry: Arc::new(entry),
                encoded_len,
            },
        );
        if let Some(previous) = replaced {
            self.total_bytes = self.total_bytes.saturating_sub(previous.encoded_len());
        }
        self.total_bytes = self.total_bytes.saturating_add(encoded_len);
    }

    pub(super) fn retain(&mut self, mut retain: impl FnMut(u64) -> bool) {
        let mut total_bytes = 0u64;
        Arc::make_mut(&mut self.entries).retain(|&index, entry| {
            let keep = retain(index);
            if keep {
                total_bytes = total_bytes.saturating_add(entry.encoded_len());
            }
            keep
        });
        self.total_bytes = total_bytes;
    }

    /// Prefix-drop for purge (design section 7.2 P2): remove every
    /// entry at or below `upto_index` and return the dropped full log
    /// IDs in index order, so the caller can prune rejection-map keys
    /// by exact key (the rendered-key map cannot be pruned by string
    /// comparison). The surviving suffix stays contiguous from its
    /// first retained index.
    pub(super) fn drop_prefix(&mut self, upto_index: u64) -> Vec<RootRangeLogId> {
        let entries = Arc::make_mut(&mut self.entries);
        let dropped: Vec<u64> = entries
            .keys()
            .copied()
            .take_while(|index| *index <= upto_index)
            .collect();
        let mut dropped_bytes = 0u64;
        let ids = dropped
            .into_iter()
            .map(|index| {
                let removed = entries
                    .remove(&index)
                    .expect("dropped index was just enumerated");
                dropped_bytes = dropped_bytes.saturating_add(removed.encoded_len());
                removed.id()
            })
            .collect();
        self.total_bytes = self.total_bytes.saturating_sub(dropped_bytes);
        ids
    }

    pub(super) fn first_index(&self) -> Option<u64> {
        self.entries.keys().next().copied()
    }

    fn decode(&self, entry: &RetainedEntry) -> io::Result<RootRangeEntry> {
        match entry {
            RetainedEntry::OnDisk { offset, len, .. } => {
                decode_entry(self.file.as_ref().expect("indexed log file"), *offset, *len)
            }
            RetainedEntry::Pending { entry, .. } => Ok((**entry).clone()),
        }
    }

    pub(super) fn write_state(
        file: Arc<File>,
        mut state: PersistedRootRangeRaftStoreState<Self>,
    ) -> io::Result<Self> {
        let logs = state.logs.clone();
        if logs.separate_hard_state {
            debug_assert_eq!(state.version, RAFT_STORE_VERSION_V3);
            state.version = RAFT_STORE_VERSION_V4;
        }
        let mut metadata = serde_json::to_value(state.with_logs(())).map_err(invalid)?;
        metadata
            .as_object_mut()
            .expect("Raft state is an object")
            .remove("logs");
        let metadata = serde_json::to_vec(&metadata).map_err(invalid)?;
        let mut writer = CountBytes {
            inner: BufWriter::new(file.as_ref()),
            bytes: 0,
        };
        writer.write_all(&metadata[..metadata.len() - 1])?;
        writer.write_all(b",\"logs\":{")?;
        let mut entries = BTreeMap::new();
        let mut total_bytes = 0u64;
        for (index, entry) in logs.entries.iter() {
            if !entries.is_empty() {
                writer.write_all(b",")?;
            }
            write!(writer, "\"{index}\":")?;
            let offset = writer.bytes;
            match entry {
                RetainedEntry::Pending { entry, .. } => {
                    serde_json::to_writer(&mut writer, entry.as_ref()).map_err(invalid)?;
                    if writer.bytes - offset > MAX_RAFT_RPC_FRAME_LEN as u64 {
                        return Err(invalid("retained state value exceeds decoding bound"));
                    }
                }
                RetainedEntry::OnDisk { offset, len, .. } => {
                    let mut bytes = FileSpan {
                        file: logs.file.as_ref().expect("indexed log file"),
                        position: *offset,
                    }
                    .take(*len);
                    if io::copy(&mut bytes, &mut writer)? != *len {
                        return Err(invalid("truncated retained log entry"));
                    }
                }
            }
            let len = writer.bytes - offset;
            total_bytes = total_bytes.saturating_add(len);
            entries.insert(
                *index,
                RetainedEntry::OnDisk {
                    offset,
                    len,
                    log_id: entry.id(),
                },
            );
        }
        writer.write_all(b"}}")?;
        writer.flush()?;
        drop(writer);
        Ok(Self {
            separate_hard_state: logs.separate_hard_state,
            file: Some(file),
            entries: Arc::new(entries),
            total_bytes,
        })
    }
}

pub(super) struct LegacyRecords<'a> {
    reader: BufReader<io::Take<FileSpan<'a>>>,
    array: bool,
}

fn legacy_records(file: &File, offset: u64, len: u64) -> io::Result<LegacyRecords<'_>> {
    let mut reader = BufReader::new(
        FileSpan {
            file,
            position: offset,
        }
        .take(len),
    );
    find_field(&mut reader, &["payload"])?;
    find_field(&mut reader, &["Normal"])?;
    let array = find_field(&mut reader, &["record", "records"])? == "records";
    if array {
        expect(&mut reader, b'[')?;
    }
    Ok(LegacyRecords { reader, array })
}

impl<'a> LegacyRecords<'a> {
    pub(super) fn next_record(&mut self) -> io::Result<(u64, io::Take<FileSpan<'a>>)> {
        expect_token(&mut self.reader, b'{')?;
        let span = self.reader.get_ref().get_ref();
        let record = FileSpan {
            file: span.file,
            position: span.position - self.reader.buffer().len() as u64,
        };
        let len = skip_value(&mut self.reader, MAX_LEGACY_RECORD_LEN)?;
        if self.array {
            if token(&mut self.reader)? == Some(b',') {
                self.reader.consume(1);
            }
        } else {
            expect(&mut self.reader, b'}')?;
        }
        Ok((len, record.take(len)))
    }
}

impl RetainedEntry {
    fn id(&self) -> RootRangeLogId {
        match self {
            Self::OnDisk { log_id, .. } => *log_id,
            Self::Pending { entry, .. } => entry.log_id,
        }
    }

    fn encoded_len(&self) -> u64 {
        match self {
            Self::OnDisk { len, .. } => *len,
            Self::Pending { encoded_len, .. } => *encoded_len,
        }
    }
}

fn encoded_entry_len(entry: &RootRangeEntry) -> u64 {
    let mut counter = CountBytes {
        inner: io::sink(),
        bytes: 0,
    };
    if serde_json::to_writer(&mut counter, entry).is_ok() {
        counter.bytes
    } else {
        0
    }
}

struct CountBytes<W> {
    inner: W,
    bytes: u64,
}

impl<W: Write> Write for CountBytes<W> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let count = self.inner.write(buffer)?;
        self.bytes += count as u64;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn read_object(
    reader: &mut BufReader<File>,
    mut field: impl FnMut(&mut BufReader<File>, String) -> io::Result<()>,
) -> io::Result<()> {
    expect(reader, b'{')?;
    if token(reader)? != Some(b'}') {
        loop {
            if token(reader)? != Some(b'"') {
                return Err(invalid("expected a retained state field name"));
            }
            let name = String::deserialize(&mut serde_json::Deserializer::from_reader(
                (&mut *reader).take(4096),
            ))
            .map_err(invalid)?;
            expect(reader, b':')?;
            field(reader, name)?;
            if token(reader)? == Some(b'}') {
                break;
            }
            expect(reader, b',')?;
        }
    }
    expect(reader, b'}')
}

fn read_value(reader: &mut BufReader<File>, file: &File) -> io::Result<serde_json::Value> {
    let offset = reader.stream_position()?;
    let len = skip_value(reader, MAX_RAFT_RPC_FRAME_LEN as u64)?;
    decode(file, offset, len)
}

fn token(reader: &mut impl BufRead) -> io::Result<Option<u8>> {
    loop {
        let bytes = reader.fill_buf()?;
        if bytes.is_empty() {
            return Ok(None);
        }
        let whitespace = bytes
            .iter()
            .take_while(|byte| byte.is_ascii_whitespace())
            .count();
        let token = bytes.get(whitespace).copied();
        reader.consume(whitespace);
        if token.is_some() {
            return Ok(token);
        }
    }
}

fn expect(reader: &mut impl BufRead, expected: u8) -> io::Result<()> {
    expect_token(reader, expected)?;
    reader.consume(1);
    Ok(())
}

fn expect_token(reader: &mut impl BufRead, expected: u8) -> io::Result<()> {
    if token(reader)? != Some(expected) {
        return Err(invalid(format!(
            "expected {:?} in retained state",
            char::from(expected)
        )));
    }
    Ok(())
}

fn find_field<'a>(reader: &mut impl BufRead, fields: &[&'a str]) -> io::Result<&'a str> {
    expect(reader, b'{')?;
    while token(reader)? == Some(b'"') {
        let name = String::deserialize(&mut serde_json::Deserializer::from_reader(
            (&mut *reader).take(4096),
        ))
        .map_err(invalid)?;
        expect(reader, b':')?;
        if let Some(field) = fields.iter().find(|field| **field == name) {
            return Ok(field);
        }
        skip_value(reader, MAX_RAFT_RPC_FRAME_LEN as u64)?;
        if token(reader)? != Some(b',') {
            break;
        }
        reader.consume(1);
    }
    Err(invalid(format!("missing retained field from {fields:?}")))
}

// Find a JSON value's byte span without buffering its payload. Typed decode
// checks syntax, nesting and field shapes within that span.
fn skip_value(reader: &mut impl BufRead, max: u64) -> io::Result<u64> {
    let mut len = 0;
    let mut depth = 0u64;
    let mut quoted = false;
    let mut escaped = false;
    loop {
        let bytes = reader.fill_buf()?;
        if bytes.is_empty() {
            return Err(invalid("incomplete retained state value"));
        }
        let mut consumed = 0;
        for &byte in bytes {
            if !quoted && depth == 0 && matches!(byte, b',' | b'}' | b']') {
                reader.consume(consumed);
                return Ok(len);
            }
            if quoted {
                if escaped {
                    escaped = false;
                } else if byte == b'\\' {
                    escaped = true;
                } else if byte == b'"' {
                    quoted = false;
                }
            } else {
                match byte {
                    b'"' => quoted = true,
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth = depth
                            .checked_sub(1)
                            .ok_or_else(|| invalid("unmatched JSON delimiter"))?
                    }
                    _ => {}
                }
            }
            consumed += 1;
            len += 1;
            if len > max || depth > 128 {
                return Err(invalid("retained state value exceeds decoding bound"));
            }
        }
        reader.consume(consumed);
    }
}

fn read_field_name(reader: &mut impl BufRead) -> io::Result<String> {
    if token(reader)? != Some(b'"') {
        return Err(invalid("expected a retained state field name"));
    }
    String::deserialize(&mut serde_json::Deserializer::from_reader(
        (&mut *reader).take(4096),
    ))
    .map_err(invalid)
}

// Validate the complete entry envelope before any reconstruction: exactly
// the `log_id` and `payload` fields, exactly one payload variant, and a
// `Normal` command holding `record` xor `records` (with `base_records`
// only beside `records`). Values are skipped in place, so scratch stays
// bounded by the field-name limit regardless of entry size.
fn validate_entry_envelope(file: &File, offset: u64, len: u64) -> io::Result<()> {
    let mut reader = BufReader::new(
        FileSpan {
            file,
            position: offset,
        }
        .take(len),
    );
    expect(&mut reader, b'{')?;
    let mut seen_log_id = false;
    let mut seen_payload = false;
    if token(&mut reader)? != Some(b'}') {
        loop {
            let name = read_field_name(&mut reader)?;
            expect(&mut reader, b':')?;
            match name.as_str() {
                "log_id" => {
                    if seen_log_id {
                        return Err(invalid("duplicate retained log_id"));
                    }
                    seen_log_id = true;
                    skip_value(&mut reader, MAX_LEGACY_ENTRY_LEN)?;
                }
                "payload" => {
                    if seen_payload {
                        return Err(invalid("duplicate retained payload"));
                    }
                    seen_payload = true;
                    validate_payload(&mut reader)?;
                }
                other => return Err(invalid(format!("unknown retained entry field {other}"))),
            }
            if token(&mut reader)? == Some(b'}') {
                break;
            }
            expect(&mut reader, b',')?;
        }
    }
    expect(&mut reader, b'}')?;
    if !seen_log_id || !seen_payload {
        return Err(invalid("retained entry is missing log_id or payload"));
    }
    if token(&mut reader)?.is_some() {
        return Err(invalid("trailing data after retained entry"));
    }
    Ok(())
}

fn validate_payload(reader: &mut impl BufRead) -> io::Result<()> {
    match token(reader)? {
        Some(b'"') => {
            // String form (the unit `Blank` variant); the typed decoder
            // validates the variant name.
            skip_value(reader, MAX_LEGACY_ENTRY_LEN)?;
            Ok(())
        }
        Some(b'{') => {
            expect(reader, b'{')?;
            if token(reader)? == Some(b'}') {
                return Err(invalid("retained payload has no variant"));
            }
            let name = read_field_name(reader)?;
            expect(reader, b':')?;
            match name.as_str() {
                "Normal" => validate_normal(reader)?,
                "Membership" => {
                    skip_value(reader, MAX_LEGACY_ENTRY_LEN)?;
                }
                other => {
                    return Err(invalid(format!("unknown retained payload variant {other}")));
                }
            }
            if token(reader)? == Some(b'}') {
                expect(reader, b'}')?;
                return Ok(());
            }
            Err(invalid("retained payload has multiple variants"))
        }
        _ => Err(invalid("retained payload is not a variant")),
    }
}

fn validate_normal(reader: &mut impl BufRead) -> io::Result<()> {
    expect(reader, b'{')?;
    let (mut seen_record, mut seen_records, mut seen_base) = (false, false, false);
    if token(reader)? != Some(b'}') {
        loop {
            let name = read_field_name(reader)?;
            expect(reader, b':')?;
            let seen = match name.as_str() {
                "record" => &mut seen_record,
                "records" => &mut seen_records,
                "base_records" => &mut seen_base,
                other => return Err(invalid(format!("unknown retained command field {other}"))),
            };
            if *seen {
                return Err(invalid("duplicate retained command field"));
            }
            *seen = true;
            skip_value(reader, MAX_LEGACY_ENTRY_LEN)?;
            if token(reader)? == Some(b'}') {
                break;
            }
            expect(reader, b',')?;
        }
    }
    expect(reader, b'}')?;
    if seen_record && seen_records {
        return Err(invalid("retained command has both record and records"));
    }
    if seen_record && seen_base {
        return Err(invalid(
            "legacy retained record must not carry base_records",
        ));
    }
    if !seen_record && !seen_records {
        return Err(invalid("retained command is missing record or records"));
    }
    Ok(())
}

fn decode_entry(file: &File, offset: u64, len: u64) -> io::Result<RootRangeEntry> {
    validate_entry_envelope(file, offset, len)?;
    let mut records = match legacy_records(file, offset, len) {
        Ok(records) if !records.array => records,
        _ => return decode(file, offset, len),
    };

    // The historical single-record encoder could write JSONB numbers that
    // the current generic JSON reader rounds or rejects. Decode the bounded
    // record with the same exact-decimal rules as its WAL frame.
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Header {
        log_id: RootRangeLogId,
        #[serde(rename = "payload")]
        _payload: serde::de::IgnoredAny,
    }
    let header: Header = decode(file, offset, len)?;
    let (record_len, record) = records.next_record()?;
    let record = decode_legacy_commit_record(record, record_len).map_err(invalid)?;
    Ok(RootRangeEntry {
        log_id: header.log_id,
        payload: EntryPayload::Normal(RootRangeCommand::single(record)),
    })
}

fn decode<T: serde::de::DeserializeOwned>(file: &File, offset: u64, len: u64) -> io::Result<T> {
    serde_json::from_reader(BufReader::new(
        FileSpan {
            file,
            position: offset,
        }
        .take(len),
    ))
    .map_err(invalid)
}

pub(super) struct FileSpan<'a> {
    file: &'a File,
    position: u64,
}

impl Read for FileSpan<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.file.read_at(buffer, self.position)?;
        self.position += count as u64;
        Ok(count)
    }
}

fn invalid(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}
