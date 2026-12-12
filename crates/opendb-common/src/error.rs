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
    #[error("not found: {0}")]
    NotFound(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("sql error: {0}")]
    Sql(String),
}

pub type OpenDbResult<T> = Result<T, OpenDbError>;
