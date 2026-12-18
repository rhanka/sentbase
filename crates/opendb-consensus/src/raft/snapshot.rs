//! ODS1 snapshot format v1 (ODB-RAFT-09a; design spec section 5.2).
//!
//! A snapshot is the materialized `SemanticReplay` at one applied prefix:
//! a fixed header, one catalog section, one manifest section, then per
//! table one schema section followed by one or more row sections, one
//! end section, and a 12-byte trailer. Integers are little-endian and
//! every CRC is CRC-32 (IEEE, reflected; the same parameters as the WAL
//! `crc32fast` checksums, implemented here so the consensus crate needs
//! no new dependency edge). Payloads reuse the existing serde JSON types.
//!
//! The encoder streams one table at a time with one row-section buffer
//! (at most `MAX_SECTION_LEN` bytes); the decoder streams one section at
//! a time and checks every length and count against the caps and the
//! remaining file length before allocating (Rule S-6). Lot 09b wires the
//! encoder and the cheap header/trailer verifier into the local snapshot
//! builder (design section 6.3, B2-B3); purge, durable selection and
//! transfer stay unwired (later ODB-RAFT-09 lots).

// Full `decode` is reachable from tests in this lot and from the
// install/startup paths of later lots; this allowance covers that gap
// in the library target.
#![allow(dead_code)]

use super::{RAFT_STORE_VERSION, RootRangeLogId};
use crate::root_range::{OpenDbRaftNodeId, SemanticReplay};
use opendb_common::{LogicalTimestamp, RangeId, TransactionId};
use opendb_storage::archive_manifest::{
    ArchiveManifest, ArchiveObjectPointer, RecoveryArtifactPointer,
};
use opendb_storage::commit_stream::{
    ColumnDefinition, CommitRecord, IndexDescriptor, LegacyDeserializer, NamedConstraint,
    RangeMerge, RangeSplit, Value,
};
use opendb_storage::range_catalog::{RangeCatalog, RangeDescriptor};
use opendb_storage::row_projection::{RowProjection, TableSnapshotParts};
use openraft::type_config::alias::StoredMembershipOf;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::Arc;

pub(crate) const SNAPSHOT_FORMAT_VERSION: u16 = 1;
const MAGIC: &[u8; 4] = b"ODS1";
const MAX_HEADER_LEN: u32 = 1024 * 1024;
pub(crate) const MAX_SECTION_LEN: u32 = 16 * 1024 * 1024;
const HEADER_PREFIX_LEN: u64 = 16;
const TRAILER_LEN: u64 = 12;
const SECTION_HEADER_LEN: u64 = 9;
const KIND_CATALOG: u8 = 1;
const KIND_MANIFEST: u8 = 2;
const KIND_TABLE_SCHEMA: u8 = 3;
const KIND_TABLE_ROWS: u8 = 4;
const KIND_END: u8 = 5;

/// CRC-32 (IEEE 802.3, reflected polynomial 0xEDB88320), byte-at-a-time.
/// Identical parameters to `crc32fast::Hasher` as used by the WAL frames.
struct Crc32 {
    state: u32,
}

const fn build_crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut byte = 0usize;
    while byte < 256 {
        let mut crc = byte as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[byte] = crc;
        byte += 1;
    }
    table
}

static CRC_TABLE: [u32; 256] = build_crc_table();

impl Crc32 {
    fn new() -> Self {
        Self { state: 0xFFFF_FFFF }
    }

    fn update(&mut self, data: &[u8]) {
        let mut crc = self.state;
        for &byte in data {
            crc = CRC_TABLE[((crc ^ u32::from(byte)) & 0xFF) as usize] ^ (crc >> 8);
        }
        self.state = crc;
    }

    fn finalize(&self) -> u32 {
        self.state ^ 0xFFFF_FFFF
    }
}

fn crc32(data: &[u8]) -> u32 {
    let mut hasher = Crc32::new();
    hasher.update(data);
    hasher.finalize()
}

#[derive(Debug)]
pub(crate) enum SnapshotError {
    Io(io::Error),
    Invalid(String),
}

fn invalid(message: impl Into<String>) -> SnapshotError {
    SnapshotError::Invalid(message.into())
}

impl fmt::Display for SnapshotError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SnapshotError::Io(error) => write!(formatter, "snapshot io error: {error}"),
            SnapshotError::Invalid(message) => write!(formatter, "invalid snapshot: {message}"),
        }
    }
}

impl std::error::Error for SnapshotError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SnapshotError::Io(error) => Some(error),
            SnapshotError::Invalid(_) => None,
        }
    }
}

impl From<io::Error> for SnapshotError {
    fn from(error: io::Error) -> Self {
        SnapshotError::Io(error)
    }
}

impl From<SnapshotError> for io::Error {
    fn from(error: SnapshotError) -> Self {
        match error {
            SnapshotError::Io(error) => error,
            SnapshotError::Invalid(message) => io::Error::new(io::ErrorKind::InvalidData, message),
        }
    }
}

type SnapshotResult<T> = Result<T, SnapshotError>;

/// The JSON header (spec section 5.2). `builder_node_id` and
/// `built_at_log_index` are diagnostics only and are never trusted;
/// every other field is cross-checked while streaming.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SnapshotHeader {
    pub format_version: u16,
    pub commit_record_version: u16,
    pub raft_store_version: u16,
    pub last_log_id: RootRangeLogId,
    pub last_membership: StoredMembershipOf<super::RootRangeTypeConfig>,
    pub applied_normal_count: u64,
    pub tail_tx_id: Option<u64>,
    pub tail_ts: Option<u64>,
    pub last_split: Option<u64>,
    pub last_merge: Option<u64>,
    pub next_table_generation: u64,
    pub bootstrap_replica_node_ids: Vec<OpenDbRaftNodeId>,
    pub table_count: u64,
    pub row_count: u64,
    pub builder_node_id: u64,
    pub built_at_log_index: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogPayload {
    descriptors: Vec<(RangeId, RangeDescriptor)>,
    active_range_ids: Vec<RangeId>,
    split_history: Vec<RangeSplit>,
    merge_history: Vec<RangeMerge>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestPayload {
    object_pointers: Vec<ArchiveObjectPointer>,
    recovery_artifacts: Vec<RecoveryArtifactPointer>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableSchemaPayload {
    name: String,
    columns: Vec<ColumnDefinition>,
    constraints: Vec<NamedConstraint>,
    indexes: Vec<IndexDescriptor>,
    generation: u64,
    legacy_json_keys: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RowEntryPayload {
    key: String,
    values: BTreeMap<String, Value>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EndPayload {
    table_count: u64,
    row_count: u64,
}

/// What the encoder needs beyond the replay itself: the snapshot meta
/// point `L_s`, its membership, the cluster bootstrap set, and the
/// diagnostics builder id. Count, tail, split/merge markers, and the
/// table generation counter all come from the replay, so they cannot
/// disagree with the encoded state.
pub(crate) struct SnapshotSource<'a> {
    pub last_log_id: RootRangeLogId,
    pub last_membership: StoredMembershipOf<super::RootRangeTypeConfig>,
    pub bootstrap_replica_node_ids: &'a [OpenDbRaftNodeId],
    pub builder_node_id: u64,
    pub replay: &'a SemanticReplay,
}

/// A decoded snapshot: the verified header plus the rebuilt replay.
/// Produced only after the end section and the file CRC verify.
pub(crate) struct DecodedSnapshot {
    pub header: SnapshotHeader,
    pub replay: SemanticReplay,
}

/// Counting writer carrying the running whole-file CRC over every byte
/// written before the final file-CRC field.
struct Encoder<W: Write> {
    writer: W,
    written: u64,
    crc: Crc32,
}

impl<W: Write> Encoder<W> {
    fn write_counted(&mut self, bytes: &[u8]) -> SnapshotResult<()> {
        self.writer.write_all(bytes)?;
        self.crc.update(bytes);
        self.written += bytes.len() as u64;
        Ok(())
    }

    fn write_section(&mut self, kind: u8, payload: &[u8]) -> SnapshotResult<()> {
        let len = u32::try_from(payload.len())
            .map_err(|_| invalid("snapshot section exceeds the u32 length field"))?;
        if len > MAX_SECTION_LEN {
            return Err(invalid(format!(
                "snapshot section of {len} bytes exceeds the {MAX_SECTION_LEN} byte cap"
            )));
        }
        let mut section_header = [kind, 0, 0, 0, 0, 0, 0, 0, 0];
        section_header[1..5].copy_from_slice(&len.to_le_bytes());
        let mut hasher = Crc32::new();
        hasher.update(&section_header[..5]);
        hasher.update(payload);
        section_header[5..9].copy_from_slice(&hasher.finalize().to_le_bytes());
        self.write_counted(&section_header)?;
        self.write_counted(payload)
    }
}

/// Counting writer enforcing a staged-size budget (design section 6.3
/// B2, section 10 `OPENDB_RAFT_SNAPSHOT_MAX_BYTES`): a write that would
/// cross `limit` fails before any of its bytes land, so an encode over
/// the cap stops mid-stream instead of truncating state. `limit == 0`
/// means unlimited (bounded only by disk). The builder wraps its
/// staging file in this writer; in lot 09b the only nonzero limit comes
/// from the test hook that injects a mid-encode failure.
pub(crate) struct CappedWriter<W> {
    inner: W,
    limit: u64,
    written: u64,
}

impl<W> CappedWriter<W> {
    pub(crate) fn new(inner: W, limit: u64) -> Self {
        Self {
            inner,
            limit,
            written: 0,
        }
    }

    pub(crate) fn written(&self) -> u64 {
        self.written
    }

    pub(crate) fn into_inner(self) -> W {
        self.inner
    }
}

impl<W: Write> Write for CappedWriter<W> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.limit > 0 && self.written + buffer.len() as u64 > self.limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "snapshot staging exceeds the {} byte cap after {} bytes",
                    self.limit, self.written
                ),
            ));
        }
        let written = self.inner.write(buffer)?;
        self.written += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn serialize_payload<T: Serialize>(payload: &T, what: &str) -> SnapshotResult<Vec<u8>> {
    serde_json::to_vec(payload).map_err(|error| invalid(format!("encode {what}: {error}")))
}

/// Encode one snapshot (format v1) from `source` to `writer`, returning
/// the total byte count written. Deterministic for a given replay and
/// header inputs: tables in name order, rows in physical-key order,
/// catalog descriptors in range-id order. A failed encode may have
/// written a partial stream; callers discard the staging target.
pub(crate) fn encode<W: Write>(source: &SnapshotSource<'_>, writer: W) -> SnapshotResult<u64> {
    let replay = source.replay;
    let projection = replay.projection();
    let mut table_count: u64 = 0;
    let mut row_count: u64 = 0;
    for (_name, table) in projection.tables_in_name_order() {
        table_count += 1;
        row_count += table.rows.len() as u64;
    }
    let tail = replay.tail();
    let header = SnapshotHeader {
        format_version: SNAPSHOT_FORMAT_VERSION,
        commit_record_version: CommitRecord::VERSION,
        raft_store_version: RAFT_STORE_VERSION,
        last_log_id: source.last_log_id,
        last_membership: source.last_membership.clone(),
        applied_normal_count: replay.count as u64,
        tail_tx_id: tail.map(|(tx_id, _)| tx_id.0),
        tail_ts: tail.map(|(_, ts)| ts.0),
        last_split: replay.last_split(),
        last_merge: replay.last_merge(),
        next_table_generation: projection.last_table_generation(),
        bootstrap_replica_node_ids: source.bootstrap_replica_node_ids.to_vec(),
        table_count,
        row_count,
        builder_node_id: source.builder_node_id,
        built_at_log_index: source.last_log_id.index,
    };
    let header_json = serialize_payload(&header, "snapshot header")?;
    if header_json.len() > MAX_HEADER_LEN as usize {
        return Err(invalid(format!(
            "snapshot header of {} bytes exceeds the {MAX_HEADER_LEN} byte cap",
            header_json.len()
        )));
    }
    let mut encoder = Encoder {
        writer,
        written: 0,
        crc: Crc32::new(),
    };
    let mut prefix = [0u8; 12];
    prefix[..4].copy_from_slice(MAGIC);
    prefix[4..6].copy_from_slice(&SNAPSHOT_FORMAT_VERSION.to_le_bytes());
    prefix[8..12].copy_from_slice(&(header_json.len() as u32).to_le_bytes());
    let mut header_crc = Crc32::new();
    header_crc.update(&prefix);
    header_crc.update(&header_json);
    encoder.write_counted(&prefix)?;
    encoder.write_counted(&header_crc.finalize().to_le_bytes())?;
    encoder.write_counted(&header_json)?;

    let catalog = replay.range_catalog_arc().as_ref();
    let catalog_payload = CatalogPayload {
        descriptors: catalog
            .descriptors()
            .iter()
            .map(|(range_id, descriptor)| (*range_id, descriptor.clone()))
            .collect(),
        active_range_ids: catalog.active_range_ids().iter().copied().collect(),
        split_history: catalog.split_history().to_vec(),
        merge_history: catalog.merge_history().to_vec(),
    };
    encoder.write_section(
        KIND_CATALOG,
        &serialize_payload(&catalog_payload, "catalog section")?,
    )?;

    let manifest = replay.archive_manifest_arc().as_ref();
    let manifest_payload = ManifestPayload {
        object_pointers: manifest.object_pointers().to_vec(),
        recovery_artifacts: manifest.recovery_artifacts().to_vec(),
    };
    encoder.write_section(
        KIND_MANIFEST,
        &serialize_payload(&manifest_payload, "manifest section")?,
    )?;

    for (name, table) in projection.tables_in_name_order() {
        let schema = TableSchemaPayload {
            name: name.clone(),
            columns: table.columns.clone(),
            constraints: table.constraints.clone(),
            indexes: table.indexes.clone(),
            generation: table.generation,
            legacy_json_keys: table.has_legacy_json_keys(),
        };
        encoder.write_section(
            KIND_TABLE_SCHEMA,
            &serialize_payload(&schema, "table schema section")?,
        )?;
        encode_table_rows(&mut encoder, table)?;
    }

    encoder.write_section(
        KIND_END,
        &serialize_payload(
            &EndPayload {
                table_count,
                row_count,
            },
            "end section",
        )?,
    )?;

    let total_len = encoder.written + TRAILER_LEN;
    encoder.write_counted(&total_len.to_le_bytes())?;
    let file_crc = encoder.crc.finalize();
    encoder.writer.write_all(&file_crc.to_le_bytes())?;
    encoder.writer.flush()?;
    Ok(total_len)
}

/// Stream one table's rows in physical-key order, one row-section buffer
/// (at most `MAX_SECTION_LEN`) at a time. A table with no rows emits
/// exactly one empty rows section, so every schema is followed by at
/// least one rows section. A single row that cannot fit in one section
/// fails the encode rather than emitting an undecodable section.
fn encode_table_rows<W: Write>(
    encoder: &mut Encoder<W>,
    table: &opendb_storage::row_projection::Table,
) -> SnapshotResult<()> {
    let mut buffer = String::from("[");
    let mut entries: usize = 0;
    let mut sections_emitted: usize = 0;
    for (key, row) in &table.rows {
        let entry = serde_json::to_string(&RowEntryPayload {
            key: key.clone(),
            values: row.clone(),
        })
        .map_err(|error| invalid(format!("encode snapshot row: {error}")))?;
        let separator = if entries > 0 { 1 } else { 0 };
        // `[` + entries + `]` plus this entry (and its separator) must
        // stay within the section cap.
        if buffer.len() + separator + entry.len() + 1 > MAX_SECTION_LEN as usize {
            if entries == 0 {
                return Err(invalid(
                    "snapshot row does not fit in one maximum-size section",
                ));
            }
            buffer.push(']');
            encoder.write_section(KIND_TABLE_ROWS, buffer.as_bytes())?;
            sections_emitted += 1;
            buffer = String::from("[");
            entries = 0;
            if buffer.len() + entry.len() + 1 > MAX_SECTION_LEN as usize {
                return Err(invalid(
                    "snapshot row does not fit in one maximum-size section",
                ));
            }
        }
        if entries > 0 {
            buffer.push(',');
        }
        buffer.push_str(&entry);
        entries += 1;
    }
    if entries > 0 || sections_emitted == 0 {
        buffer.push(']');
        encoder.write_section(KIND_TABLE_ROWS, buffer.as_bytes())?;
    }
    Ok(())
}

fn read_counted<R: Read>(
    reader: &mut R,
    buffer: &mut [u8],
    crc: &mut Crc32,
    offset: &mut u64,
) -> SnapshotResult<()> {
    reader.read_exact(buffer)?;
    crc.update(buffer);
    *offset += buffer.len() as u64;
    Ok(())
}

fn deserialize_payload<T: serde::de::DeserializeOwned>(
    payload: &[u8],
    what: &str,
) -> SnapshotResult<T> {
    serde_json::from_slice(payload).map_err(|error| invalid(format!("decode {what}: {error}")))
}

/// Decode a payload that carries `Value`s (table schemas via column
/// defaults, and row entries) through the token-exact legacy
/// deserializer the WAL decoder uses: `serde_json` number parsing
/// shifts some `Float64` tokens by 1 ulp and cannot deliver exact
/// decimal tokens at all, while the legacy deserializer hands the
/// token text to `Value`'s exact parsing. The payload slice is already
/// bounded by the section cap, which also bounds this decode.
fn deserialize_value_payload<T: serde::de::DeserializeOwned>(
    payload: &[u8],
    what: &str,
) -> SnapshotResult<T> {
    let mut deserializer = LegacyDeserializer::new(payload, payload.len());
    let value = T::deserialize(&mut deserializer)
        .map_err(|error| invalid(format!("decode {what}: {error}")))?;
    deserializer
        .end()
        .map_err(|error| invalid(format!("decode {what}: trailing bytes: {error}")))?;
    Ok(value)
}

struct CurrentTable {
    name: String,
    parts: TableSnapshotParts,
    rows_section_seen: bool,
    empty_rows_section_seen: bool,
}

/// Cheap structural self-verify (design section 6.3, B3): re-reads the
/// header and trailer, checks the header CRC, the header pins and the
/// whole-file CRC streamed in fixed chunks, and returns the verified
/// header. Section payloads are not decoded; callers cross-check the
/// header counts and meta against the state they encoded. Bounded
/// scratch regardless of snapshot size (Rule S-6).
pub(crate) fn verify<R: Read + Seek>(mut reader: R) -> SnapshotResult<SnapshotHeader> {
    let file_len = reader.seek(SeekFrom::End(0))?;
    reader.seek(SeekFrom::Start(0))?;
    if file_len < HEADER_PREFIX_LEN + TRAILER_LEN {
        return Err(invalid(format!(
            "snapshot of {file_len} bytes is shorter than the header and trailer"
        )));
    }
    let sections_end = file_len - TRAILER_LEN;
    let mut crc = Crc32::new();
    let mut offset: u64 = 0;

    let mut prefix = [0u8; 16];
    read_counted(&mut reader, &mut prefix, &mut crc, &mut offset)?;
    if &prefix[..4] != MAGIC {
        return Err(invalid("snapshot magic mismatch"));
    }
    let format_version = u16::from_le_bytes([prefix[4], prefix[5]]);
    if format_version != SNAPSHOT_FORMAT_VERSION {
        return Err(invalid(format!(
            "unsupported snapshot format version {format_version}"
        )));
    }
    if u16::from_le_bytes([prefix[6], prefix[7]]) != 0 {
        return Err(invalid("snapshot reserved header field must be zero in v1"));
    }
    let header_len = u32::from_le_bytes([prefix[8], prefix[9], prefix[10], prefix[11]]);
    if header_len > MAX_HEADER_LEN {
        return Err(invalid(format!(
            "snapshot header of {header_len} bytes exceeds the {MAX_HEADER_LEN} byte cap"
        )));
    }
    if HEADER_PREFIX_LEN + u64::from(header_len) > sections_end {
        return Err(invalid(
            "snapshot header length exceeds the remaining snapshot bytes",
        ));
    }
    let mut header_json = vec![0u8; header_len as usize];
    read_counted(&mut reader, &mut header_json, &mut crc, &mut offset)?;
    let mut header_crc = Crc32::new();
    header_crc.update(&prefix[..12]);
    header_crc.update(&header_json);
    let stored_header_crc = u32::from_le_bytes([prefix[12], prefix[13], prefix[14], prefix[15]]);
    if header_crc.finalize() != stored_header_crc {
        return Err(invalid("snapshot header checksum mismatch"));
    }
    let header: SnapshotHeader = deserialize_payload(&header_json, "snapshot header")?;
    validate_header(&header, format_version)?;

    let mut chunk = [0u8; 8192];
    while offset < sections_end {
        let wanted = (sections_end - offset).min(chunk.len() as u64) as usize;
        read_counted(&mut reader, &mut chunk[..wanted], &mut crc, &mut offset)?;
    }
    let mut trailer = [0u8; 8];
    read_counted(&mut reader, &mut trailer, &mut crc, &mut offset)?;
    let total_len = u64::from_le_bytes(trailer);
    if total_len != file_len {
        return Err(invalid(format!(
            "snapshot total length {total_len} does not equal the file length {file_len}"
        )));
    }
    let mut file_crc_bytes = [0u8; 4];
    reader.read_exact(&mut file_crc_bytes)?;
    offset += file_crc_bytes.len() as u64;
    if offset != file_len {
        return Err(invalid("snapshot trailer does not end the file"));
    }
    let stored_file_crc = u32::from_le_bytes(file_crc_bytes);
    if crc.finalize() != stored_file_crc {
        return Err(invalid("snapshot file checksum mismatch"));
    }
    Ok(header)
}

/// Streaming decode (format v1) to a `SemanticReplay`. The reader is
/// seeked only to learn its length; sections are then read one at a
/// time with a single bounded buffer per section. Every length is
/// checked against its cap and the remaining section bytes before any
/// allocation sized by it, and counts from the header are cross-checked
/// incrementally, never used to pre-allocate. No `SemanticReplay` is
/// produced until the end section and the file CRC verify.
pub(crate) fn decode<R: Read + Seek>(mut reader: R) -> SnapshotResult<DecodedSnapshot> {
    let file_len = reader.seek(SeekFrom::End(0))?;
    reader.seek(SeekFrom::Start(0))?;
    if file_len < HEADER_PREFIX_LEN + TRAILER_LEN {
        return Err(invalid(format!(
            "snapshot of {file_len} bytes is shorter than the header and trailer"
        )));
    }
    let sections_end = file_len - TRAILER_LEN;
    let mut crc = Crc32::new();
    let mut offset: u64 = 0;

    let mut prefix = [0u8; 16];
    read_counted(&mut reader, &mut prefix, &mut crc, &mut offset)?;
    if &prefix[..4] != MAGIC {
        return Err(invalid("snapshot magic mismatch"));
    }
    let format_version = u16::from_le_bytes([prefix[4], prefix[5]]);
    if format_version != SNAPSHOT_FORMAT_VERSION {
        return Err(invalid(format!(
            "unsupported snapshot format version {format_version}"
        )));
    }
    if u16::from_le_bytes([prefix[6], prefix[7]]) != 0 {
        return Err(invalid("snapshot reserved header field must be zero in v1"));
    }
    let header_len = u32::from_le_bytes([prefix[8], prefix[9], prefix[10], prefix[11]]);
    if header_len > MAX_HEADER_LEN {
        return Err(invalid(format!(
            "snapshot header of {header_len} bytes exceeds the {MAX_HEADER_LEN} byte cap"
        )));
    }
    if HEADER_PREFIX_LEN + u64::from(header_len) > sections_end {
        return Err(invalid(
            "snapshot header length exceeds the remaining snapshot bytes",
        ));
    }
    let mut header_json = vec![0u8; header_len as usize];
    read_counted(&mut reader, &mut header_json, &mut crc, &mut offset)?;
    let mut header_crc = Crc32::new();
    header_crc.update(&prefix[..12]);
    header_crc.update(&header_json);
    let stored_header_crc = u32::from_le_bytes([prefix[12], prefix[13], prefix[14], prefix[15]]);
    if header_crc.finalize() != stored_header_crc {
        return Err(invalid("snapshot header checksum mismatch"));
    }
    let header: SnapshotHeader = deserialize_payload(&header_json, "snapshot header")?;
    validate_header(&header, format_version)?;

    let mut catalog: Option<RangeCatalog> = None;
    let mut manifest: Option<ArchiveManifest> = None;
    let mut tables: Vec<(String, TableSnapshotParts)> = Vec::new();
    let mut current: Option<CurrentTable> = None;
    let mut actual_rows: u64 = 0;

    loop {
        if offset == sections_end {
            return Err(invalid("snapshot ended before its end section"));
        }
        if offset > sections_end || sections_end - offset < SECTION_HEADER_LEN {
            return Err(invalid("truncated snapshot section header"));
        }
        let mut section_header = [0u8; 9];
        read_counted(&mut reader, &mut section_header, &mut crc, &mut offset)?;
        let kind = section_header[0];
        let section_len = u32::from_le_bytes([
            section_header[1],
            section_header[2],
            section_header[3],
            section_header[4],
        ]);
        if section_len > MAX_SECTION_LEN {
            return Err(invalid(format!(
                "snapshot section of {section_len} bytes exceeds the {MAX_SECTION_LEN} byte cap"
            )));
        }
        if u64::from(section_len) > sections_end - offset {
            return Err(invalid(
                "snapshot section length exceeds the remaining snapshot bytes",
            ));
        }
        let mut payload = vec![0u8; section_len as usize];
        read_counted(&mut reader, &mut payload, &mut crc, &mut offset)?;
        let mut section_crc = Crc32::new();
        section_crc.update(&section_header[..5]);
        section_crc.update(&payload);
        let stored_section_crc = u32::from_le_bytes([
            section_header[5],
            section_header[6],
            section_header[7],
            section_header[8],
        ]);
        if section_crc.finalize() != stored_section_crc {
            return Err(invalid(format!(
                "snapshot section kind {kind} checksum mismatch"
            )));
        }
        match kind {
            KIND_CATALOG => {
                if catalog.is_some()
                    || manifest.is_some()
                    || current.is_some()
                    || !tables.is_empty()
                {
                    return Err(invalid("duplicate or out-of-order catalog section"));
                }
                let payload: CatalogPayload = deserialize_payload(&payload, "catalog section")?;
                let mut descriptors: BTreeMap<RangeId, RangeDescriptor> = BTreeMap::new();
                for (range_id, descriptor) in payload.descriptors {
                    if descriptors.insert(range_id, descriptor).is_some() {
                        return Err(invalid(format!(
                            "duplicate range descriptor for {range_id:?} in catalog section"
                        )));
                    }
                }
                let mut active_range_ids: BTreeSet<RangeId> = BTreeSet::new();
                for range_id in payload.active_range_ids {
                    if !active_range_ids.insert(range_id) {
                        return Err(invalid(format!(
                            "duplicate active range id {range_id:?} in catalog section"
                        )));
                    }
                }
                catalog = Some(
                    RangeCatalog::from_snapshot_parts(
                        descriptors,
                        active_range_ids,
                        payload.split_history,
                        payload.merge_history,
                    )
                    .map_err(|error| invalid(format!("invalid catalog section: {error}")))?,
                );
            }
            KIND_MANIFEST => {
                if catalog.is_none()
                    || manifest.is_some()
                    || current.is_some()
                    || !tables.is_empty()
                {
                    return Err(invalid("duplicate or out-of-order manifest section"));
                }
                let payload: ManifestPayload = deserialize_payload(&payload, "manifest section")?;
                manifest = Some(
                    ArchiveManifest::from_snapshot_parts(
                        payload.object_pointers,
                        payload.recovery_artifacts,
                    )
                    .map_err(|error| invalid(format!("invalid manifest section: {error}")))?,
                );
            }
            KIND_TABLE_SCHEMA => {
                if catalog.is_none() || manifest.is_none() {
                    return Err(invalid("table schema section before catalog and manifest"));
                }
                if let Some(finished) = current.take() {
                    if !finished.rows_section_seen {
                        return Err(invalid(format!(
                            "table {} has no rows section before the next schema",
                            finished.name
                        )));
                    }
                    tables.push((finished.name, finished.parts));
                }
                let payload: TableSchemaPayload =
                    deserialize_value_payload(&payload, "table schema section")?;
                if let Some((last_name, _)) = tables.last()
                    && payload.name <= *last_name
                {
                    return Err(invalid(format!(
                        "snapshot table {} is duplicate or out of name order",
                        payload.name
                    )));
                }
                if tables.len() as u64 >= header.table_count {
                    return Err(invalid(
                        "snapshot contains more tables than its header count",
                    ));
                }
                current = Some(CurrentTable {
                    name: payload.name,
                    parts: TableSnapshotParts {
                        columns: payload.columns,
                        rows: BTreeMap::new(),
                        constraints: payload.constraints,
                        indexes: payload.indexes,
                        generation: payload.generation,
                        legacy_json_keys: payload.legacy_json_keys,
                    },
                    rows_section_seen: false,
                    empty_rows_section_seen: false,
                });
            }
            KIND_TABLE_ROWS => {
                let current_table = current
                    .as_mut()
                    .ok_or_else(|| invalid("table rows section without a preceding schema"))?;
                let entries: Vec<RowEntryPayload> =
                    deserialize_value_payload(&payload, "table rows section")?;
                // ODB-RAFT-14: an empty `table_rows` section is legal only as
                // the single rows section of a zero-row table; refuse any
                // redundant trailing empty section (and any section after an
                // empty one).
                if current_table.empty_rows_section_seen
                    || (current_table.rows_section_seen && entries.is_empty())
                {
                    return Err(invalid(format!(
                        "table {} has a redundant empty rows section",
                        current_table.name
                    )));
                }
                if entries.is_empty() {
                    current_table.empty_rows_section_seen = true;
                }
                for entry in entries {
                    if let Some((last_key, _)) = current_table.parts.rows.last_key_value()
                        && entry.key <= *last_key
                    {
                        return Err(invalid(format!(
                            "snapshot row key {} in table {} is duplicate or out of order",
                            entry.key, current_table.name
                        )));
                    }
                    current_table.parts.rows.insert(entry.key, entry.values);
                    actual_rows += 1;
                    if actual_rows > header.row_count {
                        return Err(invalid("snapshot contains more rows than its header count"));
                    }
                }
                current_table.rows_section_seen = true;
            }
            KIND_END => {
                if catalog.is_none() || manifest.is_none() {
                    return Err(invalid("end section before catalog and manifest"));
                }
                if let Some(finished) = current.take() {
                    if !finished.rows_section_seen {
                        return Err(invalid(format!(
                            "table {} has no rows section before the end section",
                            finished.name
                        )));
                    }
                    tables.push((finished.name, finished.parts));
                }
                let payload: EndPayload = deserialize_payload(&payload, "end section")?;
                if offset != sections_end {
                    return Err(invalid("trailing bytes after the snapshot end section"));
                }
                if payload.table_count != header.table_count
                    || payload.row_count != header.row_count
                    || tables.len() as u64 != header.table_count
                    || actual_rows != header.row_count
                {
                    return Err(invalid(format!(
                        "snapshot count mismatch: header {} tables/{} rows, \
                         end {} tables/{} rows, decoded {} tables/{} rows",
                        header.table_count,
                        header.row_count,
                        payload.table_count,
                        payload.row_count,
                        tables.len(),
                        actual_rows
                    )));
                }
                break;
            }
            other => {
                return Err(invalid(format!("unknown snapshot section kind {other}")));
            }
        }
    }

    let mut trailer = [0u8; 8];
    read_counted(&mut reader, &mut trailer, &mut crc, &mut offset)?;
    let total_len = u64::from_le_bytes(trailer);
    if total_len != file_len {
        return Err(invalid(format!(
            "snapshot total length {total_len} does not equal the file length {file_len}"
        )));
    }
    let mut file_crc_bytes = [0u8; 4];
    reader.read_exact(&mut file_crc_bytes)?;
    offset += file_crc_bytes.len() as u64;
    if offset != file_len {
        return Err(invalid("snapshot trailer does not end the file"));
    }
    let stored_file_crc = u32::from_le_bytes(file_crc_bytes);
    if crc.finalize() != stored_file_crc {
        return Err(invalid("snapshot file checksum mismatch"));
    }

    let catalog = catalog.ok_or_else(|| invalid("snapshot has no catalog section"))?;
    let manifest = manifest.ok_or_else(|| invalid("snapshot has no manifest section"))?;
    let projection = RowProjection::from_snapshot_parts(tables, header.next_table_generation)
        .map_err(|error| invalid(format!("invalid snapshot projection: {error}")))?;
    let applied_normal_count = usize::try_from(header.applied_normal_count)
        .map_err(|_| invalid("snapshot applied_normal_count does not fit in memory"))?;
    let tail = match (header.tail_tx_id, header.tail_ts) {
        (Some(tx_id), Some(ts)) => Some((TransactionId(tx_id), LogicalTimestamp(ts))),
        (None, None) => None,
        _ => return Err(invalid("snapshot tail fields are inconsistent")),
    };
    let replay = SemanticReplay::from_snapshot_parts(
        projection,
        Arc::new(catalog),
        Arc::new(manifest),
        applied_normal_count,
        tail,
        header.last_split,
        header.last_merge,
    );
    Ok(DecodedSnapshot { header, replay })
}

/// Header consistency checks that need no section data (Rule S-1 pins and
/// the tail/count pairing). Count and generation cross-checks against
/// the decoded sections happen while streaming and in
/// `RowProjection::from_snapshot_parts`.
fn validate_header(header: &SnapshotHeader, binary_format_version: u16) -> SnapshotResult<()> {
    if header.format_version != binary_format_version {
        return Err(invalid(format!(
            "snapshot header format version {} does not match the binary header {binary_format_version}",
            header.format_version
        )));
    }
    if header.commit_record_version != CommitRecord::VERSION {
        return Err(invalid(format!(
            "snapshot commit record version {} is not supported by this binary ({})",
            header.commit_record_version,
            CommitRecord::VERSION
        )));
    }
    if header.raft_store_version != RAFT_STORE_VERSION {
        return Err(invalid(format!(
            "snapshot raft store version {} is not supported by this binary ({RAFT_STORE_VERSION})",
            header.raft_store_version
        )));
    }
    if header.tail_tx_id.is_some() != header.tail_ts.is_some() {
        return Err(invalid(
            "snapshot tail tx_id and ts must be present together",
        ));
    }
    if (header.applied_normal_count == 0) != header.tail_tx_id.is_none() {
        return Err(invalid(
            "snapshot applied_normal_count and tail disagree on emptiness",
        ));
    }
    let tail_tx_id = header.tail_tx_id;
    for (field, value) in [
        ("last_split", header.last_split),
        ("last_merge", header.last_merge),
    ] {
        if let Some(marker) = value
            && tail_tx_id.is_none_or(|tail| marker > tail)
        {
            return Err(invalid(format!(
                "snapshot {field} {marker} is past the snapshot tail"
            )));
        }
    }
    if let Some(membership_log_id) = header.last_membership.log_id()
        && membership_log_id.index > header.last_log_id.index
    {
        return Err(invalid(
            "snapshot membership log id is past the snapshot log id",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendb_storage::commit_stream::{AlterTableOp, ColumnType, ColumnValue, Mutation};
    use openraft::type_config::alias::LeaderIdOf;
    use openraft::vote::RaftLeaderIdExt;
    use std::io::Cursor;

    // Peak-allocation tracking, following the wal.rs test helper pattern:
    // thread-local counters behind a counting global allocator, enabled
    // only around the decode under test.
    struct PeakAllocator;

    thread_local! {
        static ALLOC_TRACKING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        static ALLOC_LIVE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        static ALLOC_PEAK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[global_allocator]
    static GLOBAL_ALLOCATOR: PeakAllocator = PeakAllocator;

    unsafe impl std::alloc::GlobalAlloc for PeakAllocator {
        unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
            let _ = ALLOC_TRACKING.try_with(|tracking| {
                if tracking.get() {
                    let _ = ALLOC_LIVE.try_with(|live| {
                        let live = live.get() + layout.size();
                        ALLOC_PEAK.with(|peak| peak.set(peak.get().max(live)));
                        live
                    });
                }
            });
            // SAFETY: Forward the allocator caller's layout unchanged.
            unsafe { std::alloc::System.alloc(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
            let _ = ALLOC_TRACKING.try_with(|tracking| {
                if tracking.get() {
                    let _ = ALLOC_LIVE
                        .try_with(|live| live.set(live.get().saturating_sub(layout.size())));
                }
            });
            // SAFETY: The pointer was allocated by System with this layout.
            unsafe { std::alloc::System.dealloc(ptr, layout) }
        }
    }

    fn peak_allocation_during<R>(work: impl FnOnce() -> R) -> (R, usize) {
        ALLOC_TRACKING.with(|tracking| tracking.set(true));
        ALLOC_LIVE.with(|live| live.set(0));
        ALLOC_PEAK.with(|peak| peak.set(0));
        let result = work();
        let peak = ALLOC_PEAK.with(|peak| peak.get());
        ALLOC_TRACKING.with(|tracking| tracking.set(false));
        ALLOC_LIVE.with(|live| live.set(0));
        (result, peak)
    }

    fn record(tx: u64, mutation: Mutation) -> CommitRecord {
        CommitRecord::new(TransactionId(tx), LogicalTimestamp(tx), vec![mutation])
    }

    fn values(pairs: Vec<(&str, Value)>) -> Vec<ColumnValue> {
        pairs
            .into_iter()
            .map(|(column, value)| ColumnValue {
                column: column.to_owned(),
                value,
            })
            .collect()
    }

    fn replay_from_records(records: &[CommitRecord]) -> SemanticReplay {
        let projection = RowProjection::rebuild(records).expect("projection rebuild");
        let catalog = RangeCatalog::rebuild(records).expect("catalog rebuild");
        let manifest = ArchiveManifest::rebuild(records).expect("manifest rebuild");
        let mut last_split = None;
        let mut last_merge = None;
        for record in records {
            for mutation in &record.mutations {
                match mutation {
                    Mutation::SplitRange { .. } => last_split = Some(record.tx_id.0),
                    Mutation::MergeRanges { .. } => last_merge = Some(record.tx_id.0),
                    _ => {}
                }
            }
        }
        SemanticReplay::from_snapshot_parts(
            projection,
            Arc::new(catalog),
            Arc::new(manifest),
            records.len(),
            records.last().map(|record| (record.tx_id, record.ts)),
            last_split,
            last_merge,
        )
    }

    fn log_id(index: u64) -> RootRangeLogId {
        RootRangeLogId::new(
            LeaderIdOf::<crate::raft::RootRangeTypeConfig>::new_committed(1, 1),
            index,
        )
    }

    fn source_for<'a>(
        replay: &'a SemanticReplay,
        index: u64,
        bootstrap: &'a [u64],
    ) -> SnapshotSource<'a> {
        SnapshotSource {
            last_log_id: log_id(index),
            last_membership: StoredMembershipOf::<crate::raft::RootRangeTypeConfig>::default(),
            bootstrap_replica_node_ids: bootstrap,
            builder_node_id: 7,
            replay,
        }
    }

    fn source_for_header<'a>(decoded: &'a DecodedSnapshot) -> SnapshotSource<'a> {
        SnapshotSource {
            last_log_id: decoded.header.last_log_id,
            last_membership: decoded.header.last_membership.clone(),
            bootstrap_replica_node_ids: &decoded.header.bootstrap_replica_node_ids,
            builder_node_id: decoded.header.builder_node_id,
            replay: &decoded.replay,
        }
    }

    fn encode_vec(source: &SnapshotSource<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        encode(source, &mut out).expect("snapshot encode");
        out
    }

    fn decode_vec(bytes: &[u8]) -> SnapshotResult<DecodedSnapshot> {
        decode(Cursor::new(bytes))
    }

    fn assert_replay_eq(actual: &SemanticReplay, expected: &SemanticReplay) {
        assert_eq!(actual.projection(), expected.projection());
        assert_eq!(
            actual.range_catalog_arc().as_ref(),
            expected.range_catalog_arc().as_ref()
        );
        assert_eq!(
            actual.archive_manifest_arc().as_ref(),
            expected.archive_manifest_arc().as_ref()
        );
        assert_eq!(actual.count, expected.count);
        assert_eq!(actual.tail(), expected.tail());
        assert_eq!(actual.last_split(), expected.last_split());
        assert_eq!(actual.last_merge(), expected.last_merge());
    }

    fn golden_records() -> Vec<CommitRecord> {
        vec![
            CommitRecord::root_bootstrap(vec![0, 1]),
            record(
                1,
                Mutation::CreateTable {
                    table: "accounts".to_owned(),
                    columns: vec![
                        ColumnDefinition::primary_key("id", ColumnType::Int64),
                        ColumnDefinition::new("name", ColumnType::Text),
                        ColumnDefinition::new("score", ColumnType::Float64),
                    ],
                },
            ),
            record(
                2,
                Mutation::InsertRow {
                    table: "accounts".to_owned(),
                    key: "1".to_owned(),
                    values: values(vec![
                        ("id", Value::Int64(1)),
                        ("name", Value::Text("Ada".to_owned())),
                        ("score", Value::Float64(1.5)),
                    ]),
                },
            ),
            record(
                3,
                Mutation::InsertRow {
                    table: "accounts".to_owned(),
                    key: "2".to_owned(),
                    values: values(vec![
                        ("id", Value::Int64(2)),
                        ("name", Value::Text("Grace".to_owned())),
                        ("score", Value::Null),
                    ]),
                },
            ),
            record(
                4,
                Mutation::CreateTable {
                    table: "jp".to_owned(),
                    columns: vec![
                        ColumnDefinition::primary_key("id", ColumnType::Json),
                        ColumnDefinition::new("v", ColumnType::Int64),
                    ],
                },
            ),
            record(
                5,
                Mutation::InsertRow {
                    table: "jp".to_owned(),
                    key: "1e-16384".to_owned(),
                    values: values(vec![
                        (
                            "id",
                            Value::JsonKey {
                                canonical: "1e-16384".to_owned(),
                                json: None,
                            },
                        ),
                        ("v", Value::Int64(7)),
                    ]),
                },
            ),
        ]
    }

    fn valid_bytes() -> Vec<u8> {
        let replay = replay_from_records(&golden_records());
        encode_vec(&source_for(&replay, 5, &[0, 1]))
    }

    #[test]
    fn crc32_matches_the_ieee_check_vector() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
        let mut hasher = Crc32::new();
        hasher.update(b"1234");
        hasher.update(b"56789");
        assert_eq!(hasher.finalize(), 0xCBF4_3926);
    }

    #[test]
    fn capped_writer_fails_mid_encode_after_partial_output() {
        // The 09b rework seam (design section 12, failure test (a)): a
        // cap below the encoded size must stop the encode after staging
        // creation with some bytes already written, never silently
        // truncate into a decodable stream.
        let replay = replay_from_records(&golden_records());
        let source = source_for(&replay, 5, &[0, 1]);
        let full_len = encode_vec(&source).len() as u64;
        assert!(full_len > 128, "golden state should exceed the test cap");

        let mut capped = CappedWriter::new(Vec::new(), 128);
        let error = encode(&source, &mut capped).expect_err("capped encode must fail");
        assert!(
            matches!(error, SnapshotError::Io(_)),
            "cap failure is an io error surfaced mid-stream: {error:?}"
        );
        let partial = capped.into_inner();
        assert!(
            !partial.is_empty() && (partial.len() as u64) <= 128,
            "some staging bytes landed before the cap fired: {}",
            partial.len()
        );

        // Unlimited (limit 0) and a cap at the exact size both pass and
        // produce the identical bytes.
        let mut unlimited = CappedWriter::new(Vec::new(), 0);
        assert_eq!(
            encode(&source, &mut unlimited).expect("unlimited encode"),
            full_len
        );
        assert_eq!(unlimited.written(), full_len);
        let mut exact = CappedWriter::new(Vec::new(), full_len);
        assert_eq!(
            encode(&source, &mut exact).expect("exact-cap encode"),
            full_len
        );
        assert_eq!(exact.into_inner().len() as u64, full_len);
    }

    #[test]
    fn golden_fixed_state_encodes_to_pinned_bytes() {
        let replay = replay_from_records(&golden_records());
        let bytes = encode_vec(&source_for(&replay, 5, &[0, 1]));
        assert_eq!(
            bytes.as_slice(),
            include_bytes!("fixtures/snapshot-v1-golden.odsn").as_slice()
        );
        let decoded = decode_vec(&bytes).expect("decode golden bytes");
        assert_replay_eq(&decoded.replay, &replay);
        assert_eq!(decoded.header.table_count, 2);
        assert_eq!(decoded.header.row_count, 3);
        assert_eq!(decoded.header.applied_normal_count, 6);
        assert_eq!(encode_vec(&source_for_header(&decoded)), bytes);
    }

    /// Deterministic xorshift64* PRNG for the property generator (no new
    /// dev-dependency); every seed produces the same stream on every run.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_F1AF_6D5D_844D)
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }

        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[self.below(items.len() as u64) as usize]
        }
    }

    fn random_text(rng: &mut Rng) -> String {
        let word = rng.pick(&["ada", "a:b", "with space", "éclair", "", "x"]);
        format!("{word}#{}", rng.below(1000))
    }

    fn random_float(rng: &mut Rng) -> Value {
        match rng.below(10) {
            0 => Value::Float64(0.0),
            1 => Value::Float64(-0.0),
            2 => Value::Float64(1e300),
            3 => Value::Null,
            _ => Value::Float64((rng.below(200_000) as f64) / 1000.0 - 100.0),
        }
    }

    fn random_json(rng: &mut Rng) -> Value {
        match rng.below(6) {
            0 => Value::Json(serde_json::json!({"k": [1, 2.5, true, null, "s"]})),
            1 => Value::Json(serde_json::json!("plain")),
            2 => Value::json_key("1e-16384".to_owned(), "1e-16384".to_owned()),
            3 => Value::json_key("0.1".to_owned(), "0.100".to_owned()),
            4 => Value::Null,
            _ => Value::Json(serde_json::json!([1, {"nested": false}])),
        }
    }

    fn generator_columns(table: &str) -> Vec<ColumnDefinition> {
        match table {
            "alpha" => vec![
                ColumnDefinition::primary_key("id", ColumnType::Int64),
                ColumnDefinition::new("name", ColumnType::Text),
                ColumnDefinition::new("score", ColumnType::Float64),
                ColumnDefinition::new("flag", ColumnType::Bool),
            ],
            "beta" => vec![
                ColumnDefinition::primary_key("k", ColumnType::Text),
                ColumnDefinition::new("doc", ColumnType::Json),
                ColumnDefinition::new("n", ColumnType::Int64).not_null(),
            ],
            _ => vec![
                ColumnDefinition {
                    primary_key_position: Some(0),
                    ..ColumnDefinition::primary_key("a", ColumnType::Int64)
                },
                ColumnDefinition {
                    primary_key_position: Some(1),
                    ..ColumnDefinition::primary_key("b", ColumnType::Text)
                },
                ColumnDefinition::new("v", ColumnType::Timestamp),
            ],
        }
    }

    fn random_insert(
        rng: &mut Rng,
        table: &str,
        counters: &mut BTreeMap<String, u64>,
    ) -> (String, Vec<ColumnValue>) {
        let next = counters.entry(table.to_owned()).or_insert(0);
        let n = *next;
        *next += 1;
        match table {
            "alpha" => (
                n.to_string(),
                values(vec![
                    ("id", Value::Int64(n as i64)),
                    (
                        "name",
                        if rng.below(10) == 0 {
                            Value::Null
                        } else {
                            Value::Text(random_text(rng))
                        },
                    ),
                    ("score", random_float(rng)),
                    (
                        "flag",
                        if rng.below(10) == 0 {
                            Value::Null
                        } else {
                            Value::Bool(rng.below(2) == 0)
                        },
                    ),
                ]),
            ),
            "beta" => {
                let key = format!("k{n}:{}", rng.pick(&["x", "a:b", "é", ""]));
                (
                    key.clone(),
                    values(vec![
                        ("k", Value::Text(key)),
                        ("doc", random_json(rng)),
                        ("n", Value::Int64(rng.below(1000) as i64)),
                    ]),
                )
            }
            _ => {
                let a = n as i64;
                let b = format!("b{n}");
                let key = format!("{}:{a}{}:{}", a.to_string().len(), b.len(), b);
                (
                    key,
                    values(vec![
                        ("a", Value::Int64(a)),
                        ("b", Value::Text(b)),
                        (
                            "v",
                            if rng.below(10) == 0 {
                                Value::Null
                            } else {
                                Value::Timestamp(rng.below(100_000) as i64)
                            },
                        ),
                    ]),
                )
            }
        }
    }

    fn random_update(rng: &mut Rng, table: &str) -> Vec<ColumnValue> {
        match table {
            "alpha" => values(vec![("name", Value::Text(random_text(rng)))]),
            "beta" => values(vec![
                ("doc", random_json(rng)),
                ("n", Value::Int64(rng.below(1000) as i64)),
            ]),
            _ => values(vec![("v", Value::Timestamp(rng.below(100_000) as i64))]),
        }
    }

    /// A random valid record stream: bootstrap, then create / insert /
    /// update / delete / truncate / drop over three fixed schemas. The
    /// generator tracks live tables and keys itself, so every stream
    /// rebuilds without error; the rebuild is the codec's oracle.
    fn random_record_stream(seed: u64) -> Vec<CommitRecord> {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ seed.wrapping_mul(0xBF58_476D_1CE4_E5B9));
        let tables = ["alpha", "beta", "gamma"];
        let mut records = vec![CommitRecord::root_bootstrap(vec![0, 1])];
        let mut live: BTreeSet<String> = BTreeSet::new();
        let mut live_keys: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut counters: BTreeMap<String, u64> = BTreeMap::new();
        let mut tx = 1u64;
        for _ in 0..50 {
            if live.is_empty() {
                let table = "alpha".to_owned();
                records.push(record(
                    tx,
                    Mutation::CreateTable {
                        table: table.clone(),
                        columns: generator_columns(&table),
                    },
                ));
                live.insert(table);
                tx += 1;
                continue;
            }
            let live_tables: Vec<String> = live.iter().cloned().collect();
            match rng.below(100) {
                0..=14 => {
                    let missing: Vec<&str> = tables
                        .iter()
                        .copied()
                        .filter(|t| !live.contains(*t))
                        .collect();
                    if missing.is_empty() {
                        continue;
                    }
                    let table = rng.pick(&missing).to_string();
                    records.push(record(
                        tx,
                        Mutation::CreateTable {
                            table: table.clone(),
                            columns: generator_columns(&table),
                        },
                    ));
                    live.insert(table);
                }
                15..=54 => {
                    let table = rng.pick(&live_tables).clone();
                    let (key, insert_values) = random_insert(&mut rng, &table, &mut counters);
                    live_keys
                        .entry(table.clone())
                        .or_default()
                        .push(key.clone());
                    records.push(record(
                        tx,
                        Mutation::InsertRow {
                            table,
                            key,
                            values: insert_values,
                        },
                    ));
                }
                55..=69 => {
                    let with_keys: Vec<String> = live_tables
                        .iter()
                        .filter(|t| live_keys.get(*t).is_some_and(|keys| !keys.is_empty()))
                        .cloned()
                        .collect();
                    if with_keys.is_empty() {
                        continue;
                    }
                    let table = rng.pick(&with_keys).clone();
                    let keys = live_keys.get_mut(&table).expect("live keys");
                    let key = keys[rng.below(keys.len() as u64) as usize].clone();
                    let assignments = random_update(&mut rng, &table);
                    records.push(record(
                        tx,
                        Mutation::UpdateRow {
                            table,
                            key,
                            assignments,
                        },
                    ));
                }
                70..=79 => {
                    let with_keys: Vec<String> = live_tables
                        .iter()
                        .filter(|t| live_keys.get(*t).is_some_and(|keys| !keys.is_empty()))
                        .cloned()
                        .collect();
                    if with_keys.is_empty() {
                        continue;
                    }
                    let table = rng.pick(&with_keys).clone();
                    let keys = live_keys.get_mut(&table).expect("live keys");
                    let key = keys.swap_remove(rng.below(keys.len() as u64) as usize);
                    records.push(record(tx, Mutation::DeleteRow { table, key }));
                }
                80..=89 => {
                    let table = rng.pick(&live_tables).clone();
                    live_keys.insert(table.clone(), Vec::new());
                    records.push(record(tx, Mutation::TruncateTable { table }));
                }
                _ => {
                    let table = rng.pick(&live_tables).clone();
                    live.remove(&table);
                    live_keys.remove(&table);
                    records.push(record(tx, Mutation::DropTable { table }));
                }
            }
            tx += 1;
        }
        records
    }

    #[test]
    fn property_round_trip_random_record_streams() {
        for seed in 0..24u64 {
            let records = random_record_stream(seed + 1);
            let replay = replay_from_records(&records);
            let index = records.len() as u64;
            let first = encode_vec(&source_for(&replay, index, &[0, 1]));
            let decoded = decode_vec(&first).unwrap_or_else(|e| panic!("seed {seed}: decode: {e}"));
            assert_replay_eq(&decoded.replay, &replay);
            assert_eq!(
                decoded.header.table_count,
                replay.projection().tables_in_name_order().count() as u64
            );
            let second = encode_vec(&source_for_header(&decoded));
            assert_eq!(first, second, "seed {seed}: re-encode differs");
        }
    }

    fn header_len_of(bytes: &[u8]) -> usize {
        u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize
    }

    /// Split a valid snapshot into its header JSON and sections, for
    /// corruption crafting.
    fn split_snapshot(bytes: &[u8]) -> (Vec<u8>, Vec<(u8, Vec<u8>)>) {
        assert_eq!(&bytes[..4], b"ODS1");
        let header_len = header_len_of(bytes);
        let header = bytes[16..16 + header_len].to_vec();
        let mut sections = Vec::new();
        let mut offset = 16 + header_len;
        let end = bytes.len() - 12;
        while offset < end {
            let kind = bytes[offset];
            let len =
                u32::from_le_bytes(bytes[offset + 1..offset + 5].try_into().unwrap()) as usize;
            sections.push((kind, bytes[offset + 9..offset + 9 + len].to_vec()));
            offset += 9 + len;
        }
        assert_eq!(offset, end);
        (header, sections)
    }

    /// Reassemble a snapshot with freshly computed CRCs and trailer, so
    /// only the semantic corruption under test can reject it.
    fn assemble(header_json: &[u8], sections: &[(u8, Vec<u8>)]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut prefix = [0u8; 12];
        prefix[..4].copy_from_slice(b"ODS1");
        prefix[4..6].copy_from_slice(&SNAPSHOT_FORMAT_VERSION.to_le_bytes());
        prefix[8..12].copy_from_slice(&(header_json.len() as u32).to_le_bytes());
        out.extend(prefix);
        let mut hasher = Crc32::new();
        hasher.update(&prefix);
        hasher.update(header_json);
        out.extend(hasher.finalize().to_le_bytes());
        out.extend(header_json);
        for (kind, payload) in sections {
            let mut section_header = [0u8; 9];
            section_header[0] = *kind;
            section_header[1..5].copy_from_slice(&(payload.len() as u32).to_le_bytes());
            let mut section_crc = Crc32::new();
            section_crc.update(&section_header[..5]);
            section_crc.update(payload);
            section_header[5..9].copy_from_slice(&section_crc.finalize().to_le_bytes());
            out.extend(section_header);
            out.extend(payload);
        }
        let total_len = (out.len() + 12) as u64;
        out.extend(total_len.to_le_bytes());
        let file_crc = crc32(&out);
        out.extend(file_crc.to_le_bytes());
        out
    }

    fn assert_rejected(bytes: &[u8], what: &str) {
        assert!(decode_vec(bytes).is_err(), "expected rejection: {what}");
    }

    #[test]
    fn corruption_every_crc_field_flip_is_rejected() {
        let bytes = valid_bytes();
        let header_len = header_len_of(&bytes);
        let mut crc_offsets = vec![12usize, bytes.len() - 4];
        let mut offset = 16 + header_len;
        let end = bytes.len() - 12;
        while offset < end {
            crc_offsets.push(offset + 5);
            let len =
                u32::from_le_bytes(bytes[offset + 1..offset + 5].try_into().unwrap()) as usize;
            offset += 9 + len;
        }
        for crc_offset in crc_offsets {
            let mut corrupted = bytes.clone();
            corrupted[crc_offset] ^= 0x01;
            assert_rejected(&corrupted, &format!("crc flip at {crc_offset}"));
        }
        for (offset, what) in [(0, "magic"), (4, "format version"), (6, "reserved field")] {
            let mut corrupted = bytes.clone();
            corrupted[offset] ^= 0x01;
            assert_rejected(&corrupted, what);
        }
    }

    #[test]
    fn corruption_truncation_at_every_length_is_rejected() {
        let bytes = valid_bytes();
        for cut in 0..bytes.len() {
            assert!(
                decode_vec(&bytes[..cut]).is_err(),
                "truncation at {cut} bytes was accepted"
            );
        }
    }

    #[test]
    fn corruption_trailing_bytes_are_rejected() {
        let bytes = valid_bytes();
        let mut appended = bytes.clone();
        appended.push(b'x');
        assert_rejected(&appended, "byte appended after the trailer");
        let mut inserted = bytes[..bytes.len() - 12].to_vec();
        inserted.push(b'x');
        let total_len = (inserted.len() + 12) as u64;
        inserted.extend(total_len.to_le_bytes());
        let file_crc = crc32(&inserted);
        inserted.extend(file_crc.to_le_bytes());
        assert_rejected(&inserted, "byte inserted before a reframed trailer");
    }

    #[test]
    fn corruption_oversized_lengths_reject_before_allocation() {
        let bytes = valid_bytes();
        let header_len = header_len_of(&bytes);

        let mut header_overflow = bytes.clone();
        header_overflow[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        let (result, peak) = peak_allocation_during(|| decode_vec(&header_overflow));
        assert!(result.is_err(), "oversized header_len was accepted");
        assert!(peak <= 256 * 1024, "peak allocation {peak} bytes");

        let section_len_offset = 16 + header_len + 1;
        let mut section_overflow = bytes.clone();
        section_overflow[section_len_offset..section_len_offset + 4]
            .copy_from_slice(&u32::MAX.to_le_bytes());
        let (result, peak) = peak_allocation_during(|| decode_vec(&section_overflow));
        assert!(result.is_err(), "oversized section_len was accepted");
        assert!(peak <= 256 * 1024, "peak allocation {peak} bytes");

        let (header_json, mut sections) = split_snapshot(&bytes);
        let mut header: SnapshotHeader =
            serde_json::from_slice(&header_json).expect("valid header");
        header.row_count = u64::MAX;
        header.table_count = u64::MAX;
        let crafted = assemble(&serde_json::to_vec(&header).unwrap(), &sections);
        let (result, peak) = peak_allocation_during(|| decode_vec(&crafted));
        assert!(result.is_err(), "oversized counts were accepted");
        assert!(peak <= 256 * 1024, "peak allocation {peak} bytes");

        sections[0].1 = Vec::new();
        let empty_catalog = assemble(&header_json, &sections);
        assert_rejected(&empty_catalog, "empty catalog payload");
    }

    #[test]
    fn corruption_duplicate_and_out_of_order_sections_are_rejected() {
        let bytes = valid_bytes();
        let (header_json, sections) = split_snapshot(&bytes);
        let assemble_with = |sections: &[(u8, Vec<u8>)]| assemble(&header_json, sections);

        let mut duplicate_catalog = sections.clone();
        duplicate_catalog.insert(1, sections[0].clone());
        assert_rejected(&assemble_with(&duplicate_catalog), "duplicate catalog");

        let mut duplicate_manifest = sections.clone();
        duplicate_manifest.insert(2, sections[1].clone());
        assert_rejected(&assemble_with(&duplicate_manifest), "duplicate manifest");

        let mut swapped = sections.clone();
        swapped.swap(0, 1);
        assert_rejected(&assemble_with(&swapped), "manifest before catalog");

        let mut missing_manifest = sections.clone();
        missing_manifest.remove(1);
        assert_rejected(&assemble_with(&missing_manifest), "missing manifest");

        let mut missing_end = sections.clone();
        missing_end.pop();
        assert_rejected(&assemble_with(&missing_end), "missing end section");

        let mut duplicate_end = sections.clone();
        let end = sections.last().cloned().expect("end section");
        duplicate_end.push(end);
        assert_rejected(&assemble_with(&duplicate_end), "duplicate end section");

        let mut unknown_kind = sections.clone();
        unknown_kind[0].0 = 99;
        assert_rejected(&assemble_with(&unknown_kind), "unknown section kind");

        // Layout: catalog, manifest, schema(accounts), rows, schema(jp), rows, end.
        let mut swap_schema_rows = sections.clone();
        swap_schema_rows.swap(2, 3);
        assert_rejected(&assemble_with(&swap_schema_rows), "rows before schema");

        let mut missing_rows = sections.clone();
        missing_rows.remove(3);
        assert_rejected(&assemble_with(&missing_rows), "schema without rows");

        let mut swapped_tables = sections.clone();
        swapped_tables.swap(2, 4);
        swapped_tables.swap(3, 5);
        assert_rejected(&assemble_with(&swapped_tables), "tables out of name order");
    }

    #[test]
    fn corruption_header_and_count_mismatches_are_rejected() {
        let bytes = valid_bytes();
        let (header_json, sections) = split_snapshot(&bytes);
        let base_header: SnapshotHeader =
            serde_json::from_slice(&header_json).expect("valid header");
        let with_header = |mutate: &dyn Fn(&mut SnapshotHeader)| {
            let mut header = base_header.clone();
            mutate(&mut header);
            assemble(&serde_json::to_vec(&header).unwrap(), &sections)
        };
        assert_rejected(
            &with_header(&|h| h.table_count += 1),
            "table_count too large",
        );
        assert_rejected(&with_header(&|h| h.row_count += 1), "row_count too large");
        assert_rejected(&with_header(&|h| h.row_count -= 1), "row_count too small");
        assert_rejected(&with_header(&|h| h.table_count = 0), "table_count zero");
        assert_rejected(
            &with_header(&|h| h.next_table_generation = 1),
            "next_table_generation below a restored generation",
        );
        assert_rejected(
            &with_header(&|h| h.commit_record_version = 99),
            "commit record version pin",
        );
        assert_rejected(
            &with_header(&|h| h.raft_store_version = 99),
            "raft store version pin",
        );
        assert_rejected(
            &with_header(&|h| h.format_version = 2),
            "header format version",
        );
        assert_rejected(
            &with_header(&|h| h.applied_normal_count = 0),
            "zero count with a tail",
        );
        assert_rejected(&with_header(&|h| h.tail_tx_id = None), "tail pair mismatch");
        assert_rejected(
            &with_header(&|h| h.last_split = Some(u64::MAX)),
            "last_split past the tail",
        );

        let mut end_mismatch = sections.clone();
        let (end_kind, end_payload) = end_mismatch.last_mut().expect("end section");
        let mut end: EndPayload = serde_json::from_slice(end_payload).expect("end payload");
        end.row_count += 1;
        *end_payload = serde_json::to_vec(&end).unwrap();
        assert_eq!(*end_kind, KIND_END);
        assert_rejected(
            &assemble(&header_json, &end_mismatch),
            "end section count mismatch",
        );
    }

    #[test]
    fn corruption_row_level_violations_are_rejected() {
        let bytes = valid_bytes();
        let (header_json, sections) = split_snapshot(&bytes);
        let rows_index = 3;

        let mut duplicate_key = sections.clone();
        let mut entries: Vec<RowEntryPayload> =
            serde_json::from_slice(&duplicate_key[rows_index].1).expect("rows payload");
        let duplicate = entries[0].clone();
        entries.push(duplicate);
        duplicate_key[rows_index].1 = serde_json::to_vec(&entries).unwrap();
        assert_rejected(&assemble(&header_json, &duplicate_key), "duplicate row key");

        let mut wrong_key = sections.clone();
        let mut entries: Vec<RowEntryPayload> =
            serde_json::from_slice(&wrong_key[rows_index].1).expect("rows payload");
        entries[0].key = "not-the-primary-key".to_owned();
        wrong_key[rows_index].1 = serde_json::to_vec(&entries).unwrap();
        assert_rejected(
            &assemble(&header_json, &wrong_key),
            "row key that does not re-encode",
        );

        let mut duplicate_table = sections.clone();
        let mut schema: TableSchemaPayload =
            serde_json::from_slice(&duplicate_table[4].1).expect("schema payload");
        let first_schema: TableSchemaPayload =
            serde_json::from_slice(&duplicate_table[2].1).expect("schema payload");
        schema.name = first_schema.name;
        duplicate_table[4].1 = serde_json::to_vec(&schema).unwrap();
        assert_rejected(
            &assemble(&header_json, &duplicate_table),
            "duplicate table name",
        );
    }

    #[test]
    fn legacy_value_edges_round_trip_exactly() {
        let records = vec![
            CommitRecord::root_bootstrap(vec![0]),
            record(
                1,
                Mutation::CreateTable {
                    table: "vals".to_owned(),
                    columns: vec![
                        ColumnDefinition::primary_key("id", ColumnType::Int64),
                        ColumnDefinition::new("j", ColumnType::Json),
                        ColumnDefinition::new("f", ColumnType::Float64),
                    ],
                },
            ),
            record(
                2,
                Mutation::InsertRow {
                    table: "vals".to_owned(),
                    key: "1".to_owned(),
                    values: values(vec![
                        ("id", Value::Int64(1)),
                        (
                            "j",
                            Value::json_key("1e-16384".to_owned(), "1e-16384".to_owned()),
                        ),
                        ("f", Value::Float64(0.1)),
                    ]),
                },
            ),
            record(
                3,
                Mutation::InsertRow {
                    table: "vals".to_owned(),
                    key: "2".to_owned(),
                    values: values(vec![
                        ("id", Value::Int64(2)),
                        ("j", Value::json_key("0.1".to_owned(), "0.100".to_owned())),
                        ("f", Value::Float64(-0.0)),
                    ]),
                },
            ),
            record(
                4,
                Mutation::InsertRow {
                    table: "vals".to_owned(),
                    key: "3".to_owned(),
                    values: values(vec![
                        ("id", Value::Int64(3)),
                        (
                            "j",
                            Value::json_key(
                                "79228162514264337593543950336".to_owned(),
                                "79228162514264337593543950336".to_owned(),
                            ),
                        ),
                        ("f", Value::Float64(5e-324)),
                    ]),
                },
            ),
            record(
                5,
                Mutation::InsertRow {
                    table: "vals".to_owned(),
                    key: "4".to_owned(),
                    values: values(vec![
                        ("id", Value::Int64(4)),
                        (
                            "j",
                            Value::Json(serde_json::json!({"a:b": [1.0, "é", {"n": null}]})),
                        ),
                        ("f", Value::Float64(1e300)),
                    ]),
                },
            ),
        ];
        let replay = replay_from_records(&records);
        let bytes = encode_vec(&source_for(&replay, 5, &[0]));
        let decoded = decode_vec(&bytes).expect("decode legacy values");
        assert_replay_eq(&decoded.replay, &replay);
        assert_eq!(encode_vec(&source_for_header(&decoded)), bytes);
        let row = decoded
            .replay
            .projection()
            .table("vals")
            .expect("vals table")
            .rows
            .get("3")
            .expect("row 3");
        assert_eq!(
            row.get("j"),
            Some(&Value::JsonKey {
                canonical: "79228162514264337593543950336".to_owned(),
                json: None,
            })
        );
        assert_eq!(
            decoded
                .replay
                .projection()
                .table("vals")
                .expect("vals table")
                .rows
                .get("2")
                .and_then(|row| row.get("j")),
            Some(&Value::json_key("0.1".to_owned(), "0.100".to_owned()))
        );
    }

    #[test]
    fn empty_replay_round_trips() {
        let replay = SemanticReplay::from_snapshot_parts(
            RowProjection::default(),
            Arc::new(RangeCatalog::default()),
            Arc::new(ArchiveManifest::default()),
            0,
            None,
            None,
            None,
        );
        let bytes = encode_vec(&source_for(&replay, 0, &[0]));
        let decoded = decode_vec(&bytes).expect("decode empty snapshot");
        assert_replay_eq(&decoded.replay, &replay);
        assert_eq!(decoded.header.applied_normal_count, 0);
        assert_eq!(decoded.header.tail_tx_id, None);
        assert_eq!(encode_vec(&source_for_header(&decoded)), bytes);
    }

    #[test]
    fn split_and_merge_histories_round_trip() {
        let descriptor =
            |range_id: u64, key_start: Option<&str>, key_end: Option<&str>| RangeDescriptor {
                range_id: RangeId(range_id),
                parent_range_id: Some(RangeId::ROOT),
                key_start: key_start.map(ToOwned::to_owned),
                key_end: key_end.map(ToOwned::to_owned),
                replica_node_ids: vec![0],
            };
        let records = vec![
            CommitRecord::root_bootstrap(vec![0]),
            record(
                1,
                Mutation::SplitRange {
                    split: RangeSplit {
                        source_range_id: RangeId::ROOT,
                        split_key: "orders/".to_owned(),
                        left: descriptor(2, None, Some("orders/")),
                        right: descriptor(3, Some("orders/"), None),
                    },
                },
            ),
            record(
                2,
                Mutation::CreateTable {
                    table: "accounts".to_owned(),
                    columns: vec![ColumnDefinition::primary_key("id", ColumnType::Int64)],
                },
            ),
            record(
                3,
                Mutation::MergeRanges {
                    merge: RangeMerge {
                        source_range_ids: vec![RangeId(2), RangeId(3)],
                        merged: descriptor(4, None, None),
                    },
                },
            ),
        ];
        let replay = replay_from_records(&records);
        let bytes = encode_vec(&source_for(&replay, 3, &[0]));
        let decoded = decode_vec(&bytes).expect("decode split/merge snapshot");
        assert_replay_eq(&decoded.replay, &replay);
        assert_eq!(decoded.header.last_split, Some(1));
        assert_eq!(decoded.header.last_merge, Some(3));
        assert_eq!(encode_vec(&source_for_header(&decoded)), bytes);
    }

    /// UNVERIFIED-1 at the codec level (spec section 6.2): the pinned
    /// replay's encoding is byte-identical before and after a clone
    /// applies inserts, updates, deletes, and DDL.
    #[test]
    fn pinned_replay_encoding_is_stable_while_clone_applies() {
        let replay = replay_from_records(&golden_records());
        let before = encode_vec(&source_for(&replay, 5, &[0, 1]));

        let mut working_projection = replay.projection().clone();
        for mutation in [
            Mutation::InsertRow {
                table: "accounts".to_owned(),
                key: "3".to_owned(),
                values: values(vec![
                    ("id", Value::Int64(3)),
                    ("name", Value::Text("Edsger".to_owned())),
                    ("score", Value::Float64(2.5)),
                ]),
            },
            Mutation::UpdateRow {
                table: "accounts".to_owned(),
                key: "1".to_owned(),
                assignments: values(vec![("name", Value::Text("Augusta".to_owned()))]),
            },
            Mutation::DeleteRow {
                table: "accounts".to_owned(),
                key: "2".to_owned(),
            },
            Mutation::AlterTable {
                table: "accounts".to_owned(),
                op: AlterTableOp::AddColumn(ColumnDefinition::new("tag", ColumnType::Text)),
            },
            Mutation::DropTable {
                table: "jp".to_owned(),
            },
        ] {
            let tx = working_projection.last_table_generation() + 100;
            working_projection
                .apply(&record(tx, mutation))
                .expect("working apply");
        }
        let working = SemanticReplay::from_snapshot_parts(
            working_projection,
            Arc::clone(replay.range_catalog_arc()),
            Arc::clone(replay.archive_manifest_arc()),
            replay.count + 5,
            replay.tail(),
            replay.last_split(),
            replay.last_merge(),
        );
        assert_ne!(encode_vec(&source_for(&working, 5, &[0, 1])), before);
        assert_eq!(encode_vec(&source_for(&replay, 5, &[0, 1])), before);
        assert_replay_eq(&replay, &replay_from_records(&golden_records()));
    }

    #[test]
    fn odb_raft_14_rejects_redundant_empty_table_rows_sections() {
        let bytes = valid_bytes();
        let (header, sections) = split_snapshot(&bytes);

        // Trailing empty rows section after a non-empty rows section.
        let mut trailing_empty = Vec::new();
        let mut injected = false;
        for (kind, payload) in &sections {
            trailing_empty.push((*kind, payload.clone()));
            if !injected && *kind == KIND_TABLE_ROWS && payload != b"[]" {
                trailing_empty.push((KIND_TABLE_ROWS, b"[]".to_vec()));
                injected = true;
            }
        }
        assert!(injected);
        assert_rejected(
            &assemble(&header, &trailing_empty),
            "redundant trailing empty table_rows after non-empty rows",
        );

        // Empty table with a second empty rows section.
        let empty_table_replay = replay_from_records(&[
            CommitRecord::root_bootstrap(vec![0]),
            record(
                1,
                Mutation::CreateTable {
                    table: "empty_t".to_owned(),
                    columns: vec![ColumnDefinition::primary_key("id", ColumnType::Int64)],
                },
            ),
        ]);
        let empty_bytes = encode_vec(&source_for(&empty_table_replay, 1, &[0]));
        let (empty_header, mut empty_sections) = split_snapshot(&empty_bytes);
        let rows_pos = empty_sections
            .iter()
            .position(|(kind, _)| *kind == KIND_TABLE_ROWS)
            .expect("empty table rows section");
        empty_sections.insert(rows_pos + 1, (KIND_TABLE_ROWS, b"[]".to_vec()));
        assert_rejected(
            &assemble(&empty_header, &empty_sections),
            "second empty table_rows section for an empty table",
        );

        // Leading empty rows section followed by a non-empty rows section.
        let mut leading_empty = Vec::new();
        let mut inserted_before = false;
        for (kind, payload) in &sections {
            if !inserted_before && *kind == KIND_TABLE_ROWS && payload != b"[]" {
                leading_empty.push((KIND_TABLE_ROWS, b"[]".to_vec()));
                inserted_before = true;
            }
            leading_empty.push((*kind, payload.clone()));
        }
        assert!(inserted_before);
        assert_rejected(
            &assemble(&header, &leading_empty),
            "empty table_rows section followed by a non-empty rows section",
        );
    }

    #[test]
    fn odb_raft_14_rejects_crafted_manifest_and_row_constraint_violations() {
        use opendb_storage::archive_manifest::{
            ArchiveBackendKind, ArchiveObjectPointer, CompressionKind, RecoveryArtifactKind,
            RecoveryArtifactPointer,
        };
        use opendb_storage::commit_stream::{ConstraintKind, NamedConstraint, ReferentialAction};

        // 1. Crafted snapshot with overlapping recovery artifact coverage.
        let valid = valid_bytes();
        let (header, mut sections) = split_snapshot(&valid);
        let sha = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_owned();
        let make_artifact = |key: &str, start: u64, end: u64| RecoveryArtifactPointer {
            artifact_kind: RecoveryArtifactKind::WalSegment,
            range_id: RangeId::ROOT,
            object: ArchiveObjectPointer {
                backend: ArchiveBackendKind::S3Compatible,
                bucket: "archives".to_owned(),
                key: key.to_owned(),
                content_sha256: sha.clone(),
            },
            format_version: 1,
            tx_id_start: TransactionId(start),
            tx_id_end: TransactionId(end),
            ts_start: LogicalTimestamp(start),
            ts_end: LogicalTimestamp(end),
            record_count: end - start + 1,
            byte_len: 1024,
            compression: CompressionKind::None,
        };
        let manifest_pos = sections
            .iter()
            .position(|(kind, _)| *kind == KIND_MANIFEST)
            .expect("manifest section");
        sections[manifest_pos].1 = serde_json::to_vec(&ManifestPayload {
            object_pointers: Vec::new(),
            recovery_artifacts: vec![
                make_artifact("seg-1.wal", 1, 5),
                make_artifact("seg-2.wal", 5, 10),
            ],
        })
        .unwrap();
        assert_rejected(
            &assemble(&header, &sections),
            "overlapping recovery artifact coverage in manifest section",
        );

        // 2. Crafted snapshot violating non-PK NOT NULL, UNIQUE, and FK.
        let mut non_null_name = ColumnDefinition::new("name", ColumnType::Text);
        non_null_name.nullable = false;
        let base_replay = replay_from_records(&[
            CommitRecord::root_bootstrap(vec![0]),
            record(
                1,
                Mutation::CreateTable {
                    table: "parents".to_owned(),
                    columns: vec![
                        ColumnDefinition::primary_key("id", ColumnType::Int64),
                        non_null_name,
                    ],
                },
            ),
            record(
                2,
                Mutation::AlterTable {
                    table: "parents".to_owned(),
                    op: AlterTableOp::AddConstraint(NamedConstraint {
                        name: "parents_name_key".to_owned(),
                        kind: ConstraintKind::Unique {
                            columns: vec!["name".to_owned()],
                        },
                    }),
                },
            ),
            record(
                3,
                Mutation::CreateTable {
                    table: "children".to_owned(),
                    columns: vec![
                        ColumnDefinition::primary_key("id", ColumnType::Int64),
                        ColumnDefinition::new("parent_id", ColumnType::Int64),
                    ],
                },
            ),
            record(
                4,
                Mutation::AlterTable {
                    table: "children".to_owned(),
                    op: AlterTableOp::AddConstraint(NamedConstraint {
                        name: "children_parent_fk".to_owned(),
                        kind: ConstraintKind::ForeignKey {
                            columns: vec!["parent_id".to_owned()],
                            references_table: "parents".to_owned(),
                            references_columns: vec!["id".to_owned()],
                            on_delete: ReferentialAction::Restrict,
                            on_update: ReferentialAction::Restrict,
                        },
                    }),
                },
            ),
            record(
                5,
                Mutation::InsertRow {
                    table: "parents".to_owned(),
                    key: "1".to_owned(),
                    values: values(vec![
                        ("id", Value::Int64(1)),
                        ("name", Value::Text("one".to_owned())),
                    ]),
                },
            ),
            record(
                6,
                Mutation::InsertRow {
                    table: "parents".to_owned(),
                    key: "2".to_owned(),
                    values: values(vec![
                        ("id", Value::Int64(2)),
                        ("name", Value::Text("two".to_owned())),
                    ]),
                },
            ),
            record(
                7,
                Mutation::InsertRow {
                    table: "children".to_owned(),
                    key: "10".to_owned(),
                    values: values(vec![
                        ("id", Value::Int64(10)),
                        ("parent_id", Value::Int64(1)),
                    ]),
                },
            ),
        ]);
        let constrained_bytes = encode_vec(&source_for(&base_replay, 7, &[0]));
        decode_vec(&constrained_bytes).expect("valid constrained snapshot decodes");
        let (c_header, c_sections) = split_snapshot(&constrained_bytes);
        // Tables in name order: "children" (first table rows), "parents" (second table rows).
        let row_section_indices: Vec<usize> = c_sections
            .iter()
            .enumerate()
            .filter_map(|(i, (kind, _))| (*kind == KIND_TABLE_ROWS).then_some(i))
            .collect();
        assert_eq!(row_section_indices.len(), 2);

        // 2a. Non-PK NOT NULL violation on parents row 2.
        let mut null_sections = c_sections.clone();
        let mut parent_rows: Vec<RowEntryPayload> =
            deserialize_value_payload(&null_sections[row_section_indices[1]].1, "parents rows")
                .unwrap();
        parent_rows[1].values.insert("name".to_owned(), Value::Null);
        null_sections[row_section_indices[1]].1 = serde_json::to_vec(&parent_rows).unwrap();
        assert_rejected(
            &assemble(&c_header, &null_sections),
            "NULL in non-PK NOT NULL column",
        );

        // 2b. UNIQUE violation on parents row 2 duplicating row 1's name.
        let mut unique_sections = c_sections.clone();
        let mut parent_rows: Vec<RowEntryPayload> =
            deserialize_value_payload(&unique_sections[row_section_indices[1]].1, "parents rows")
                .unwrap();
        parent_rows[1]
            .values
            .insert("name".to_owned(), Value::Text("one".to_owned()));
        unique_sections[row_section_indices[1]].1 = serde_json::to_vec(&parent_rows).unwrap();
        assert_rejected(
            &assemble(&c_header, &unique_sections),
            "duplicate value violating UNIQUE constraint",
        );

        // 2c. FK missing parent row on children row 10.
        let mut fk_sections = c_sections.clone();
        let mut child_rows: Vec<RowEntryPayload> =
            deserialize_value_payload(&fk_sections[row_section_indices[0]].1, "children rows")
                .unwrap();
        child_rows[0]
            .values
            .insert("parent_id".to_owned(), Value::Int64(999));
        fk_sections[row_section_indices[0]].1 = serde_json::to_vec(&child_rows).unwrap();
        assert_rejected(
            &assemble(&c_header, &fk_sections),
            "orphan child row violating FOREIGN KEY constraint",
        );
    }
}
