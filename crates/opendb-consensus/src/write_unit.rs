use crate::root_range::RootRangeLogId;
use opendb_storage::commit_stream::{ColumnType, Value};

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
    pub statements: Vec<String>,
    pub mode: UnitMode,
    pub expect: Option<Vec<ForwardResult>>,
    /// True for an extended-protocol implicit pipeline (Parse/Bind/Execute
    /// through Sync). Unlike an explicit `BEGIN` block, an implicit pipeline
    /// may carry DDL or COPY through the leader's checkpoint replay.
    #[serde(default)]
    pub implicit: bool,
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
    Completed { results: Vec<ForwardResult> },
    /// Definite outcome: the unit was not applied. `statement_index`
    /// names the failing statement in a replayed prefix when known.
    Rejected {
        sqlstate: String,
        message: String,
        hint: Option<String>,
        statement_index: Option<usize>,
    },
    /// Possible enqueue with no definitive result: maps to 08007 and
    /// suppresses automatic retry (design §3.2).
    Unknown { message: String },
}
