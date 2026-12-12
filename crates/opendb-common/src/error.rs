#[derive(Clone, Debug, thiserror::Error)]
pub enum OpenDbError {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("duplicate key value violates unique constraint \"{constraint}\"")]
    DuplicateKey { constraint: String, detail: String },
    #[error("there is no unique or exclusion constraint matching the ON CONFLICT specification")]
    InvalidConflictTarget,
    #[error(
        "null value in column \"{column}\" of relation \"{table}\" violates NOT NULL constraint"
    )]
    NotNullViolation { table: String, column: String },
    #[error("not leader for root range: leader_id={leader_id:?}, leader_addr={leader_addr:?}")]
    NotLeader {
        leader_id: Option<u64>,
        leader_addr: Option<String>,
    },
    /// Definite pre-append rejection because the lane is busy or degraded
    /// (design §3.2/§3.8). Maps to SQLSTATE 57P03 at the pgwire layer.
    #[error("busy: {0}")]
    Busy(String),
    /// The write may have been admitted by RaftCore but no final result was
    /// observed (design §3.2). Maps to SQLSTATE 08007; clients reconcile
    /// before retrying and must not retry automatically.
    #[error("outcome unknown: {0}")]
    OutcomeUnknown(String),
    /// A replayed transaction prefix no longer matches (design §3.6).
    /// Maps to SQLSTATE 40001.
    #[error("serialization failure: {0}")]
    SerializationFailure(String),
    /// Checked ID allocation overflowed (design §3.3). Maps to 22003.
    #[error("numeric value out of range: {0}")]
    NumericValueOutOfRange(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("sql error: {0}")]
    Sql(String),
}

pub type OpenDbResult<T> = Result<T, OpenDbError>;
