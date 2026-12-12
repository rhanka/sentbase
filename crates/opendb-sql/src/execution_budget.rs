use opendb_common::{OpenDbError, OpenDbResult};
use opendb_storage::commit_stream::Value;
use opendb_storage::row_projection::{ProjectionAllocation, ProjectionReservation};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

const SQL_UNIT_MEMORY: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct ExecutionBudget(Arc<BudgetState>);

#[derive(Debug)]
struct BudgetState {
    deadline: Instant,
    cancelled: AtomicBool,
    used: AtomicUsize,
}

impl ExecutionBudget {
    pub fn new(deadline: Instant) -> Self {
        Self(Arc::new(BudgetState {
            deadline,
            cancelled: AtomicBool::new(false),
            used: AtomicUsize::new(0),
        }))
    }

    pub fn check(&self) -> OpenDbResult<()> {
        if self.0.cancelled.load(Ordering::Relaxed) || Instant::now() >= self.0.deadline {
            return Err(OpenDbError::Busy(
                "SQL execution expired or was cancelled".to_owned(),
            ));
        }
        Ok(())
    }

    pub fn cancel(&self) {
        self.0.cancelled.store(true, Ordering::Relaxed);
    }

    pub fn memory(&self) -> ExecutionMemory {
        ExecutionMemory {
            budget: Some(self.clone()),
            bytes: 0,
        }
    }

    pub(crate) fn reserve_projection(
        &self,
        allocation: ProjectionAllocation<'_>,
    ) -> OpenDbResult<ProjectionReservation> {
        let mut memory = self.memory();
        memory.projection(allocation)?;
        Ok(Box::new(memory))
    }
}

#[derive(Debug, Default)]
pub struct ExecutionMemory {
    budget: Option<ExecutionBudget>,
    bytes: usize,
}

impl ExecutionMemory {
    pub fn grow(&mut self, bytes: usize) -> OpenDbResult<()> {
        if let Some(budget) = &self.budget {
            budget.check()?;
            budget
                .0
                .used
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                    used.checked_add(bytes)
                        .filter(|next| *next <= SQL_UNIT_MEMORY)
                })
                .map_err(|_| OpenDbError::Sql("54000: SQL execution exceeds 64 MiB".to_owned()))?;
            self.bytes += bytes;
        }
        Ok(())
    }

    pub(crate) fn row<'a>(
        &mut self,
        cells: impl IntoIterator<Item = &'a Value>,
    ) -> OpenDbResult<()> {
        if self.budget.is_some() {
            // A row can be allocated while the vector still owns its original
            // storage, and vectors may reserve spare capacity when growing.
            let mut bytes = 2 * std::mem::size_of::<Vec<Value>>();
            for value in cells {
                bytes = bytes
                    .saturating_add(2 * std::mem::size_of::<Value>())
                    .saturating_add(heap_size(value));
            }
            self.grow(bytes)?;
        }
        Ok(())
    }

    pub(crate) fn value(&mut self, value: &Value) -> OpenDbResult<()> {
        if self.budget.is_some() {
            self.grow(heap_size(value))?;
        }
        Ok(())
    }

    fn projection(&mut self, allocation: ProjectionAllocation<'_>) -> OpenDbResult<()> {
        match allocation {
            ProjectionAllocation::TableIndex(tables) => {
                for name in tables.keys() {
                    self.grow(name.len().saturating_add(96))?;
                }
            }
            ProjectionAllocation::Table(table) => {
                use opendb_storage::wal::bounded_json_len;
                let schema = (&table.columns, &table.indexes, &table.constraints);
                self.grow(bounded_json_len(&schema, SQL_UNIT_MEMORY)?.saturating_mul(4))?;
                for (key, row) in &table.rows {
                    self.grow(key.len().saturating_add(96))?;
                    self.projection(ProjectionAllocation::Row(row))?;
                }
            }
            ProjectionAllocation::Row(row) => {
                for (column, value) in row {
                    self.grow(
                        column
                            .len()
                            .saturating_add(112)
                            .saturating_add(heap_size(value)),
                    )?;
                }
            }
            ProjectionAllocation::Values(columns) => {
                for column in columns {
                    self.grow(
                        column
                            .column
                            .len()
                            .saturating_add(112)
                            .saturating_add(heap_size(&column.value)),
                    )?;
                }
            }
            ProjectionAllocation::ForeignKeyDependent {
                metadata_bytes,
                values,
            } => {
                self.grow(metadata_bytes)?;
                for value in values {
                    self.value(value)?;
                }
            }
        }
        Ok(())
    }
}

impl Drop for ExecutionMemory {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            budget.0.used.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

pub(crate) fn heap_size(value: &Value) -> usize {
    fn json_size(value: &serde_json::Value) -> usize {
        use serde_json::Value;
        let cell = std::mem::size_of::<Value>();
        match value {
            Value::String(value) => value.len(),
            Value::Array(values) => (values.len() * cell).saturating_add(
                values
                    .iter()
                    .map(json_size)
                    .fold(0usize, usize::saturating_add),
            ),
            Value::Object(values) => values.iter().fold(0usize, |size, (key, value)| {
                size.saturating_add(2 * (cell + std::mem::size_of::<String>()))
                    .saturating_add(key.len())
                    .saturating_add(json_size(value))
            }),
            _ => 0,
        }
    }
    match value {
        Value::Text(text) => text.len(),
        Value::JsonKey { canonical, json } => canonical
            .len()
            .saturating_add(json.as_ref().map_or(0, String::len)),
        Value::Json(value) => json_size(value),
        _ => 0,
    }
}
