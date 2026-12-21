use crate::root_range::RootRangeLogId;
use opendb_storage::commit_stream::{ColumnType, Value};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum UnitMode {
    DryRun,
    Commit,
}

/// One atomic SQL unit forwarded to the leader (design §3.6). The clock
/// is captured by the origin at BEGIN or autocommit receipt and drives
/// execution and replay identically.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WriteUnit {
    pub clock_micros: i64,
    pub statements: Vec<ForwardStatement>,
    pub mode: UnitMode,
    pub expect: Option<Vec<ForwardResult>>,
    /// True for an extended-protocol implicit pipeline (Parse/Bind/Execute
    /// through Sync). Unlike an explicit `BEGIN` block, an implicit pipeline
    /// may carry DDL or COPY through the leader's checkpoint replay.
    pub implicit: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ForwardStatement {
    Sql(String),
    Copy(ForwardCopy),
}

/// COPY text and the relation metadata pinned before accepting CopyData.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ForwardCopy {
    pub sql: String,
    #[serde(
        serialize_with = "serialize_copy_data",
        deserialize_with = "deserialize_copy_data"
    )]
    pub data: Arc<String>,
    pub table_generation: u64,
    pub columns: Vec<(String, ColumnType)>,
    pub max_rows: usize,
    pub max_decoded_bytes: usize,
}

fn serialize_copy_data<S: serde::Serializer>(
    data: &Arc<String>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(data)
}

fn deserialize_copy_data<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Arc<String>, D::Error> {
    <String as serde::Deserialize>::deserialize(deserializer).map(Arc::new)
}

/// Final layouts of relations changed by the replay prefix. A missing value
/// records a dropped or renamed relation that must stay hidden on the origin.
pub type ForwardCatalog = BTreeMap<String, Option<ForwardTable>>;

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ForwardTable {
    pub generation: u64,
    pub columns: Vec<(String, ColumnType)>,
}

/// One statement result inside a forwarded unit, mirroring the SQL
/// layer's `QueryResult` without depending on it.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ForwardResult {
    Command {
        tag: String,
    },
    Rows {
        columns: Vec<String>,
        column_types: Vec<ColumnType>,
        order_keys: Option<Vec<Value>>,
        rows: Vec<Vec<Value>>,
        command_tag: Option<String>,
    },
}

/// The leader's definite (or explicitly unknown) answer for one unit
/// (design §3.2/§3.7 outcome table).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ForwardOutcome {
    /// Committed, durable and published on the leader; carries the
    /// stamped tx-id range and every statement result.
    Committed {
        log_id: Option<RootRangeLogId>,
        first_tx_id: Option<u64>,
        last_tx_id: Option<u64>,
        record_count: u64,
        results: Vec<ForwardResult>,
    },
    /// Fenced result without a log entry (Rule N path).
    Completed {
        results: Vec<ForwardResult>,
        catalog: ForwardCatalog,
    },
    /// Definite outcome: the unit was not applied. `statement_index`
    /// names the failing statement in a replayed prefix when known.
    ///
    /// `pre_dispatch` is `true` only when the leader proved the rejection
    /// happened before `begin_proposal_until` / dispatch (e.g. gate refusal,
    /// suspend/cutoff before prepare, or `NotLeader`). Callers must fail
    /// closed when `pre_dispatch` is `false` (the serde default for legacy
    /// payloads) and must not retry `57P03` as a pre-write refusal.
    Rejected {
        sqlstate: String,
        message: String,
        hint: Option<String>,
        statement_index: Option<usize>,
        #[serde(default)]
        pre_dispatch: bool,
    },
    /// Possible enqueue with no definitive result: maps to 08007 and
    /// suppresses automatic retry (design §3.2).
    Unknown { message: String },
}
