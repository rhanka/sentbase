use crate::ast::{ConflictTarget, Predicate, QueryResult, Statement};
use crate::copy::{append_context, bad_copy_data, copy_context, copy_error};
use crate::execution_budget::{ExecutionBudget, ExecutionMemory};
use opendb_common::{LogicalTimestamp, OpenDbError, OpenDbResult, TransactionId};
use opendb_storage::commit_stream::{
    AlterTableOp, ColumnDefinition, ColumnType, ColumnValue, CommitRecord, ConstraintKind,
    DefaultExpr, Mutation, Value,
};
use opendb_storage::jsonb::Jsonb;
use opendb_storage::row_projection::{
    ConflictArbiter, ReserveUpdateKeys, RowProjection, Table, WriteKey, compare_jsonb,
    fk_reference_matches, has_unique_conflict, jsonb_key, values_equal, write_json_key,
};
use std::borrow::Cow;
use std::io::{self, Write};

type AggregateGroup = (
    Vec<Value>,
    Vec<AggregateState>,
    Vec<AggregateState>,
    ExecutionMemory,
);
type SelectedRows = (QueryResult, RouteIntent, Option<Vec<Value>>);
type RowsWithOrderKeys = (Vec<Vec<Value>>, Option<Vec<Value>>);

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RouteIntent {
    Root,
    Key { table: String, key: String },
    Scan { table: String },
}

#[derive(Clone, Debug, PartialEq)]
pub enum PreparedQuery {
    Read {
        result: QueryResult,
        route: RouteIntent,
        order_keys: Option<Vec<Value>>,
    },
    SkippedInsert {
        result: QueryResult,
        route: RouteIntent,
    },
    Write {
        record: CommitRecord,
        tag: String,
        route: RouteIntent,
        /// Sprint 16.A: optional RETURNING projection. When `Some`, the
        /// caller emits these `QueryResult::Rows` instead of the
        /// CommandComplete tag — matching Postgres semantics for
        /// `INSERT ... RETURNING ...`.
        returning_result: Option<QueryResult>,
        /// Identity and input-line map of a COPY target, re-checked against
        /// the canonical commit stream under the write sequencer.
        copy_guard: Option<CopyCommitGuard>,
    },
}

/// ODB-SQL-23: default bound on materialized INSERT ... SELECT /series
/// source rows. Exceeding it fails with SQLSTATE 54000 instead of
/// materializing an unbounded result set in memory.
pub const DEFAULT_MAX_SOURCE_ROWS: usize = 1_000_000;

/// What a COPY promised when it was prepared: the identity of its target
/// table and the input line of every mutation of its record. The commit
/// path re-validates it against the canonical stream, so a table renamed,
/// dropped or recreated in between (or a sibling's conflicting row) fails
/// with the PostgreSQL SQLSTATE and the COPY line instead of landing in
/// the wrong place or surfacing as a generic storage error.
#[derive(Clone, Debug, PartialEq)]
pub struct CopyCommitGuard {
    pub table: String,
    pub table_id: u64,
    /// Input line of mutation `i` of the record (parallel to its mutations).
    pub lines: Vec<usize>,
}

#[derive(Clone, Debug)]
pub struct SqlEngine {
    next_tx: u64,
    projection: RowProjection,
    commits: Vec<CommitRecord>,
    max_source_rows: usize,
    /// Captured transaction/unit clock in microseconds (design §3.6).
    /// `None` reads the wall clock. `prepare_at`/`execute_at` set it on a
    /// private clone so replay on the leader reproduces `now()`,
    /// `CURRENT_TIMESTAMP` and `DEFAULT now()` exactly.
    clock_micros: Option<i64>,
    execution_budget: Option<ExecutionBudget>,
}

impl Default for SqlEngine {
    fn default() -> Self {
        Self {
            next_tx: 0,
            projection: RowProjection::default(),
            commits: Vec::new(),
            max_source_rows: DEFAULT_MAX_SOURCE_ROWS,
            clock_micros: None,
            execution_budget: None,
        }
    }
}

impl SqlEngine {
    pub fn from_projection(projection: &RowProjection, next_tx: u64) -> Self {
        Self {
            projection: projection.clone(),
            next_tx,
            ..Self::default()
        }
    }

    pub fn checkpoint(
        projection: &RowProjection,
        next_tx: u64,
        clock_micros: i64,
        budget: ExecutionBudget,
    ) -> Self {
        Self {
            clock_micros: Some(clock_micros),
            execution_budget: Some(budget),
            ..Self::from_projection(projection, next_tx)
        }
    }

    pub fn check_execution(&self) -> OpenDbResult<()> {
        if let Some(budget) = &self.execution_budget {
            budget.check()?;
        }
        Ok(())
    }

    fn memory(&self) -> ExecutionMemory {
        self.execution_budget
            .as_ref()
            .map_or_else(ExecutionMemory::default, ExecutionBudget::memory)
    }

    fn allocate_auto_rowid(&self, table: &Table, column: &str) -> OpenDbResult<i64> {
        if self.execution_budget.is_none() {
            return Ok(next_auto_rowid());
        }
        let mut id = self.clock();
        for row in table.rows.values() {
            self.check_execution()?;
            if let Some(Value::Int64(used)) = row.get(column) {
                id = id.max(used.checked_add(1).ok_or_else(|| {
                    OpenDbError::NumericValueOutOfRange(
                        "synthetic row identifier overflow".to_owned(),
                    )
                })?);
            }
        }
        Ok(id)
    }

    /// Whether `table` carries a synthetic auto-rowid default column.
    /// Replay isolation (design §3.6) rejects inserts into such tables
    /// during transaction replay: the global counter allocation is an
    /// effect outside the checkpoint that replay cannot reproduce.
    pub fn table_uses_auto_rowid(&self, table: &str) -> bool {
        self.projection.table(table).is_some_and(|table| {
            table
                .columns
                .iter()
                .any(|column| column.default == Some(DefaultExpr::AutoRowId))
        })
    }

    pub fn write_keys_since(&self, previous: &Self, records: &[CommitRecord]) -> Vec<WriteKey> {
        self.projection
            .write_keys_since(&previous.projection, records)
    }

    /// ODB-SQL-23: builder form of `set_max_source_rows`.
    pub fn with_max_source_rows(mut self, max_source_rows: usize) -> Self {
        self.max_source_rows = max_source_rows;
        self
    }

    /// ODB-SQL-23: configure the materialized-source row bound applied to
    /// `generate_series` generation and `INSERT ... SELECT` sources.
    /// Sources beyond the bound fail with SQLSTATE 54000.
    pub fn set_max_source_rows(&mut self, max_source_rows: usize) {
        self.max_source_rows = max_source_rows;
    }

    pub fn execute(&mut self, statement: Statement) -> OpenDbResult<QueryResult> {
        if let Statement::InsertBatch(rows) = statement {
            let mut staged = self.clone();
            let results = rows
                .into_iter()
                .map(|row| staged.execute(row))
                .collect::<OpenDbResult<Vec<_>>>()?;
            *self = staged;
            return Ok(merge_insert_results(results));
        }
        if let Statement::DoBlock {
            inner,
            swallow_duplicate,
        } = statement
        {
            let projection = self.projection.clone();
            let next_tx = self.next_tx;
            let commit_count = self.commits.len();
            for inner_statement in inner {
                match self.execute(inner_statement) {
                    Ok(_) => {}
                    Err(error) => {
                        if swallow_duplicate && is_duplicate_object_error(&error) {
                            continue;
                        }
                        self.projection = projection;
                        self.next_tx = next_tx;
                        self.commits.truncate(commit_count);
                        return Err(error);
                    }
                }
            }
            return Ok(QueryResult::Command {
                tag: "DO".to_owned(),
            });
        }
        match self.prepare(statement)? {
            PreparedQuery::Read { result, .. } | PreparedQuery::SkippedInsert { result, .. } => {
                Ok(result)
            }
            PreparedQuery::Write {
                record,
                tag,
                returning_result,
                ..
            } => {
                self.apply_committed(record)?;
                if let Some(rows) = returning_result {
                    Ok(rows)
                } else {
                    Ok(QueryResult::Command { tag })
                }
            }
        }
    }

    pub fn prepare(&self, statement: Statement) -> OpenDbResult<PreparedQuery> {
        self.prepare_with_reservation(statement, |_| Ok(()))
    }

    /// Sets the captured unit clock (design §3.6). `None` restores the
    /// wall clock.
    pub fn set_clock_micros(&mut self, clock_micros: Option<i64>) {
        self.clock_micros = clock_micros;
    }

    pub fn clock_micros(&self) -> Option<i64> {
        self.clock_micros
    }

    /// The effective clock for this execution: the captured unit clock
    /// when present, otherwise wall-clock microseconds.
    fn clock(&self) -> i64 {
        self.clock_micros.unwrap_or_else(wall_clock_microseconds)
    }

    /// Prepare against the captured clock (design §3.1/§3.6): the same
    /// clock the origin captured at BEGIN or autocommit receipt drives
    /// `now()`, `CURRENT_TIMESTAMP` and `DEFAULT now()` throughout
    /// execution and replay.
    pub fn prepare_at(
        &self,
        statement: Statement,
        clock_micros: i64,
    ) -> OpenDbResult<PreparedQuery> {
        let mut engine = self.clone();
        engine.clock_micros = Some(clock_micros);
        engine.prepare(statement)
    }

    /// Execute a statement against the captured clock (design §3.6).
    pub fn execute_at(
        &mut self,
        statement: Statement,
        clock_micros: i64,
    ) -> OpenDbResult<QueryResult> {
        let previous = self.clock_micros;
        self.clock_micros = Some(clock_micros);
        let result = self.execute(statement);
        self.clock_micros = previous;
        result
    }

    pub fn prepare_with_reservation(
        &self,
        statement: Statement,
        reserve: impl FnMut(Vec<WriteKey>) -> OpenDbResult<()>,
    ) -> OpenDbResult<PreparedQuery> {
        self.prepare_statement(statement, reserve, None)
    }

    /// ODB-SQL-23: prepare the query feeding a materialized source, with
    /// the row bound applied while it runs. A plain SELECT passes no bound
    /// and keeps materializing whatever it matches.
    fn prepare_source(
        &self,
        statement: Statement,
        row_bound: usize,
    ) -> OpenDbResult<PreparedQuery> {
        self.prepare_statement(statement, |_| Ok(()), Some(row_bound))
    }

    fn prepare_statement(
        &self,
        statement: Statement,
        mut reserve: impl FnMut(Vec<WriteKey>) -> OpenDbResult<()>,
        row_bound: Option<usize>,
    ) -> OpenDbResult<PreparedQuery> {
        match statement {
            Statement::CreateTable { table, mut columns } => {
                if columns
                    .iter()
                    .all(|column| column.primary_key_name.is_none())
                    && let Some(column) = columns.iter_mut().find(|column| column.primary_key)
                {
                    column.primary_key_name =
                        Some(self.projection.allocate_primary_key_name(&table));
                }
                self.prepare_write(
                    vec![Mutation::CreateTable { table, columns }],
                    "CREATE TABLE",
                    RouteIntent::Root,
                )
            }
            Statement::Insert {
                table,
                columns: named_columns,
                values,
                value_exprs,
                returning,
                on_conflict,
            } => {
                let table_state = self
                    .projection
                    .table(&table)
                    .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
                let arbiters = on_conflict
                    .as_ref()
                    .map(|target| conflict_arbiters(&table, table_state, target))
                    .transpose()?;
                // Deferred VALUES expressions evaluate only after the
                // target table resolves, so a missing table reports
                // 42P01 instead of a jsonb runtime error from parse time.
                let values = values
                    .into_iter()
                    .enumerate()
                    .map(
                        |(index, value)| match value_exprs.get(index).and_then(Option::as_ref) {
                            Some(expr) => eval_select_expr_at(expr, self.clock_micros),
                            None => Ok(value),
                        },
                    )
                    .collect::<OpenDbResult<Vec<Value>>>()?;
                let columns = &table_state.columns;
                let mut memory = self.memory();
                memory.row(&values)?;
                let now_microseconds = self.clock();
                let column_values =
                    materialize_insert_values(&table, columns, &named_columns, values, |column| {
                        if let Some(DefaultExpr::Const(value)) = &column.default {
                            memory.row(std::iter::once(value))?;
                        }
                        default_value_for_column(&table, column, now_microseconds, || {
                            self.allocate_auto_rowid(table_state, &column.name)
                        })
                    })?;

                reserve(table_state.write_keys(&table, |name| {
                    column_values
                        .iter()
                        .find(|column| column.column == name)
                        .map(|column| &column.value)
                }))?;

                let row_key = table_state
                    .row_key(|index, _| {
                        column_values
                            .get(index)
                            .map(|value| &value.value)
                            .filter(|value| !value.is_null())
                    })
                    .ok_or_else(|| {
                        OpenDbError::InvalidInput(format!(
                            "primary key on table {table} must not contain NULL"
                        ))
                    })?;
                let route = RouteIntent::Key {
                    table: table.clone(),
                    key: route_key(&table, &row_key),
                };
                // Sprint 16.A: build the RETURNING projection from the
                // freshly-materialized column values (defaults already
                // applied by `materialize_insert_values`).
                let returning_result = if let Some(spec) = &returning {
                    memory.row(column_values.iter().map(|column| &column.value))?;
                    Some(project_returning(columns, &column_values, spec)?)
                } else {
                    None
                };
                if let Some(arbiters) = arbiters.as_ref()
                    && table_state.has_insert_conflict(&row_key, &column_values, arbiters)
                {
                    let mut result = returning_result.unwrap_or_else(|| QueryResult::Command {
                        tag: "INSERT 0 0".to_owned(),
                    });
                    if let QueryResult::Rows {
                        rows, command_tag, ..
                    } = &mut result
                    {
                        rows.clear();
                        *command_tag = Some("INSERT 0 0".to_owned());
                    }
                    return Ok(PreparedQuery::SkippedInsert { result, route });
                }
                self.prepare_write_with_returning(
                    vec![Mutation::InsertRow {
                        table,
                        key: row_key,
                        values: column_values,
                    }],
                    "INSERT 0 1",
                    route,
                    returning_result,
                    None,
                )
            }
            Statement::CopyFromStdin {
                table,
                columns,
                options,
                data,
                binding,
            } => self.prepare_copy_from_stdin(
                &table,
                columns.as_deref(),
                &options,
                &data,
                binding.as_ref(),
                &mut reserve,
            ),
            Statement::SelectAll {
                table,
                predicate,
                order_by,
                limit,
                offset,
                columns,
                group_by,
                having,
            } => self
                .select_all(
                    &table,
                    &predicate,
                    order_by.as_ref(),
                    limit,
                    offset,
                    &columns,
                    &group_by,
                    &having,
                    row_bound,
                )
                .map(|(result, route, order_keys)| PreparedQuery::Read {
                    result,
                    route,
                    order_keys,
                }),
            Statement::SelectExpr { items } => {
                enforce_row_bound(row_bound, 1)?;
                self.select_expr(items).map(|result| PreparedQuery::Read {
                    result,
                    route: RouteIntent::Root,
                    order_keys: None,
                })
            }
            Statement::SelectSeries {
                source,
                items,
                predicate,
                order_by,
                limit,
                offset,
            } => self
                .select_series(
                    &source,
                    &items,
                    &predicate,
                    order_by.as_ref(),
                    limit,
                    offset,
                )
                .map(|(result, order_keys)| PreparedQuery::Read {
                    result,
                    route: RouteIntent::Root,
                    order_keys,
                }),
            Statement::InsertSelect {
                table,
                columns,
                query,
                returning,
            } => self.prepare_insert_select(table, columns, *query, returning, reserve),
            Statement::AlterTable { table, op } => self.prepare_write(
                vec![Mutation::AlterTable { table, op }],
                "ALTER TABLE",
                RouteIntent::Root,
            ),
            Statement::CreateIndex { table, index } => self.prepare_write(
                vec![Mutation::AlterTable {
                    table,
                    op: AlterTableOp::AddIndex(index),
                }],
                "CREATE INDEX",
                RouteIntent::Root,
            ),
            Statement::DoBlock { .. } | Statement::InsertBatch(_) => Err(OpenDbError::Sql(
                "DO blocks must be executed via SqlEngine::execute".to_owned(),
            )),
            Statement::DeleteRow {
                table,
                key,
                returning: _,
            } => {
                let route_key_value = route_key(&table, &key);
                if let Some(state) = self.projection.table(&table)
                    && let Some(row) = state.rows.get(&key)
                {
                    reserve(state.write_keys(&table, |name| row.get(name)))?;
                }
                self.prepare_write(
                    vec![Mutation::DeleteRow {
                        table: table.clone(),
                        key: key.clone(),
                    }],
                    "DELETE 1",
                    RouteIntent::Key {
                        table,
                        key: route_key_value,
                    },
                )
            }
            Statement::UpdateRow {
                table,
                key,
                assignments,
                returning: _,
            } => {
                let route_key_value = route_key(&table, &key);
                // Coerce each assigned value against the declared column type
                // before persisting, so DEFAULT NOW() / TIMESTAMP literals etc.
                // behave consistently with INSERT.
                let table_state = self
                    .projection
                    .table(&table)
                    .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
                let mut coerced: Vec<ColumnValue> = Vec::with_capacity(assignments.len());
                for (column_name, value) in assignments {
                    let column = table_state
                        .columns
                        .iter()
                        .find(|c| c.name == column_name)
                        .ok_or_else(|| {
                            OpenDbError::InvalidInput(format!(
                                "unknown column {column_name} on table {table}"
                            ))
                        })?;
                    coerced.push(ColumnValue {
                        column: column_name,
                        value: coerce_value(value, &column.data_type)?,
                    });
                }
                self.prepare_write_with_returning(
                    vec![Mutation::UpdateRow {
                        table: table.clone(),
                        key,
                        assignments: coerced,
                    }],
                    "UPDATE 1",
                    RouteIntent::Key {
                        table,
                        key: route_key_value,
                    },
                    None,
                    Some(&mut reserve),
                )
            }
            Statement::Select {
                left,
                joins,
                where_clause,
                order_by,
                limit,
                offset,
                columns,
                group_by,
                having,
            } => self
                .select_joined(
                    left,
                    joins,
                    where_clause,
                    order_by,
                    limit,
                    offset,
                    columns,
                    group_by,
                    having,
                    row_bound,
                )
                .map(|(result, route, order_keys)| PreparedQuery::Read {
                    result,
                    route,
                    order_keys,
                }),
            Statement::Begin => Ok(PreparedQuery::Read {
                result: QueryResult::Command {
                    tag: "BEGIN".to_owned(),
                },
                route: RouteIntent::Root,
                order_keys: None,
            }),
            Statement::Commit => Ok(PreparedQuery::Read {
                result: QueryResult::Command {
                    tag: "COMMIT".to_owned(),
                },
                route: RouteIntent::Root,
                order_keys: None,
            }),
            Statement::Rollback => Ok(PreparedQuery::Read {
                result: QueryResult::Command {
                    tag: "ROLLBACK".to_owned(),
                },
                route: RouteIntent::Root,
                order_keys: None,
            }),
            Statement::DeleteWhere {
                table,
                predicate,
                returning,
            } => self.prepare_delete_where(table, predicate, returning, reserve),
            Statement::UpdateWhere {
                table,
                predicate,
                assignments,
                returning,
            } => self.prepare_update_where(table, predicate, assignments, returning, reserve),
            Statement::DropTable { table, if_exists } => {
                // Phase A 2026-05-22: pgbench -i starts with DROP TABLE IF
                // EXISTS pgbench_accounts, pgbench_branches, ... ; we honor
                // it by emitting a single DropTable mutation per name. The
                // multi-table comma list is split into N statements by the
                // parser (DoBlock), so this prepare path only ever sees
                // one table at a time.
                if !self.projection.has_table(&table) {
                    if if_exists {
                        // No-op: return a Read with the command tag so the
                        // execute path never writes an empty record to the
                        // WAL (which would fail the "at least one mutation"
                        // validation in root_range).
                        return Ok(PreparedQuery::Read {
                            result: QueryResult::Command {
                                tag: "DROP TABLE".to_owned(),
                            },
                            route: RouteIntent::Root,
                            order_keys: None,
                        });
                    }
                    return Err(OpenDbError::NotFound(format!("table not found: {table}")));
                }
                self.prepare_write_with_returning(
                    vec![Mutation::DropTable { table }],
                    "DROP TABLE",
                    RouteIntent::Root,
                    None,
                    None,
                )
            }
            Statement::TruncateTable { table } => {
                if !self.projection.has_table(&table) {
                    return Err(OpenDbError::NotFound(format!("table not found: {table}")));
                }
                self.prepare_write_with_returning(
                    vec![Mutation::TruncateTable { table }],
                    "TRUNCATE TABLE",
                    RouteIntent::Root,
                    None,
                    None,
                )
            }
        }
    }

    /// Sprint 14.D: multi-row DELETE via full-table scan + filter.
    fn prepare_delete_where(
        &self,
        table: String,
        predicates: Vec<Predicate>,
        returning: Option<crate::ast::ReturningClause>,
        reserve: impl FnOnce(Vec<WriteKey>) -> OpenDbResult<()>,
    ) -> OpenDbResult<PreparedQuery> {
        let table_state = self
            .projection
            .table(&table)
            .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
        // Validate column references early.
        validate_where_predicates(&table, &table_state.columns, &predicates, self.clock_micros)?;
        // Sprint 16.B: capture the matching pre-mutation rows so DELETE
        // RETURNING can echo them. We materialize the lookup once and reuse
        // it for both the mutation list and the RETURNING projection.
        let mut matching = Vec::new();
        let mut memory = self.memory();
        for (key, row) in &table_state.rows {
            self.check_execution()?;
            if predicates_match(row, &predicates, self.clock_micros)? {
                memory.grow(
                    key.len()
                        .saturating_add(table.len())
                        .saturating_add(256)
                        .saturating_mul(4),
                )?;
                matching.push((key, row));
            }
        }
        reserve(
            matching
                .iter()
                .flat_map(|(_, row)| table_state.write_keys(&table, |name| row.get(name)))
                .collect(),
        )?;
        let row_count = matching.len();
        let returning_result = if let Some(spec) = &returning {
            Some(project_returning_rows(
                &table_state.columns,
                matching
                    .iter()
                    .map(|(_, row)| move |name: &str| row.get(name)),
                spec,
                &mut memory,
            )?)
        } else {
            None
        };
        // Sprint 16.B: a WHERE that matches zero rows is a valid no-op.
        // Storage rejects empty mutation lists, so short-circuit to a Read.
        if row_count == 0 {
            let result = match returning_result {
                Some(rows) => rows,
                None => QueryResult::Command {
                    tag: format!("DELETE {row_count}"),
                },
            };
            return Ok(PreparedQuery::Read {
                result,
                route: RouteIntent::Scan {
                    table: table.clone(),
                },
                order_keys: None,
            });
        }
        let mutations: Vec<Mutation> = matching
            .into_iter()
            .map(|(key, _)| Mutation::DeleteRow {
                table: table.clone(),
                key: key.clone(),
            })
            .collect();
        self.prepare_write_with_returning(
            mutations,
            &format!("DELETE {row_count}"),
            RouteIntent::Scan {
                table: table.clone(),
            },
            returning_result,
            None,
        )
    }

    /// Sprint 14.D: multi-row UPDATE via full-table scan + filter.
    fn prepare_update_where(
        &self,
        table: String,
        predicates: Vec<Predicate>,
        assignments: Vec<(String, Value)>,
        returning: Option<crate::ast::ReturningClause>,
        mut reserve: impl FnMut(Vec<WriteKey>) -> OpenDbResult<()>,
    ) -> OpenDbResult<PreparedQuery> {
        let table_state = self
            .projection
            .table(&table)
            .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
        validate_where_predicates(&table, &table_state.columns, &predicates, self.clock_micros)?;
        let coerced_assignments: Vec<ColumnValue> = assignments
            .into_iter()
            .map(|(column_name, value)| {
                let column = table_state
                    .columns
                    .iter()
                    .find(|c| c.name == column_name)
                    .ok_or_else(|| {
                        OpenDbError::InvalidInput(format!(
                            "unknown column {column_name} on table {table}"
                        ))
                    })?;
                Ok(ColumnValue {
                    column: column_name,
                    value: coerce_value(value, &column.data_type)?,
                })
            })
            .collect::<OpenDbResult<Vec<_>>>()?;
        let mut matching = Vec::new();
        let mut memory = self.memory();
        for (key, row) in &table_state.rows {
            self.check_execution()?;
            if predicates_match(row, &predicates, self.clock_micros)? {
                memory.grow(
                    key.len()
                        .saturating_add(table.len())
                        .saturating_add(256)
                        .saturating_mul(4),
                )?;
                matching.push((key, row));
            }
        }
        let row_count = matching.len();
        // Sprint 16.B: synthesize the post-update row by overlaying the
        // assignments on top of the captured pre-update row. UPDATE
        // RETURNING in Postgres returns the post-state.
        let returning_result = if let Some(spec) = &returning {
            let assignments = &coerced_assignments;
            Some(project_returning_rows(
                &table_state.columns,
                matching.iter().map(|(_, row)| {
                    move |name: &str| {
                        assignments
                            .iter()
                            .rev()
                            .find(|assignment| assignment.column == name)
                            .map(|assignment| &assignment.value)
                            .or_else(|| row.get(name))
                    }
                }),
                spec,
                &mut memory,
            )?)
        } else {
            None
        };
        // Sprint 16.B: 0-row UPDATE is a valid no-op (same rationale as DELETE).
        if row_count == 0 {
            let result = match returning_result {
                Some(rows) => rows,
                None => QueryResult::Command {
                    tag: format!("UPDATE {row_count}"),
                },
            };
            return Ok(PreparedQuery::Read {
                result,
                route: RouteIntent::Scan {
                    table: table.clone(),
                },
                order_keys: None,
            });
        }
        let mutations: Vec<Mutation> = matching
            .into_iter()
            .map(|(key, _)| {
                memory.row(coerced_assignments.iter().map(|column| &column.value))?;
                Ok(Mutation::UpdateRow {
                    table: table.clone(),
                    key: key.clone(),
                    assignments: coerced_assignments.clone(),
                })
            })
            .collect::<OpenDbResult<_>>()?;
        self.prepare_write_with_returning(
            mutations,
            &format!("UPDATE {row_count}"),
            RouteIntent::Scan {
                table: table.clone(),
            },
            returning_result,
            Some(&mut reserve),
        )
    }

    /// Column names and types of a table, read-only (used by pgwire Describe,
    /// which must never execute a statement).
    pub fn table_columns(&self, table: &str) -> Option<Vec<(String, ColumnType)>> {
        self.projection.table(table).map(|state| {
            state
                .columns
                .iter()
                .map(|column| (column.name.clone(), column.data_type.clone()))
                .collect()
        })
    }

    /// ODB-SQL-23: `INSERT INTO <table> [(columns)] SELECT ...`. The
    /// source query runs against the current projection first
    /// (snapshot semantics, including self-inserts); its rows then bind
    /// positionally to the target columns through the same
    /// materialization as INSERT VALUES. All rows go into one commit
    /// record, so any width, type, or constraint failure writes nothing.
    ///
    /// PostgreSQL resolves the target list and the source types at
    /// analysis time, so every check below runs before the rows are bound
    /// and therefore also fires when the source yields no row at all.
    /// Assignment follows PostgreSQL's rules: an `unknown` literal takes
    /// the target type's input function, a bare decimal constant rounds
    /// like `numeric`, and a typed value only accepts an existing
    /// assignment cast. Every primary and unique key is reserved before
    /// the record is validated, exactly as INSERT VALUES does.
    fn prepare_insert_select(
        &self,
        table: String,
        named_columns: Option<Vec<String>>,
        query: Statement,
        returning: Option<crate::ast::ReturningClause>,
        mut reserve: impl FnMut(Vec<WriteKey>) -> OpenDbResult<()>,
    ) -> OpenDbResult<PreparedQuery> {
        let table_state = self
            .projection
            .table(&table)
            .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
        let schema = &table_state.columns;
        let source_types = self.insert_source_types(&query)?;
        let targets =
            insert_select_targets(&table, schema, named_columns.as_deref(), source_types.len())?;
        for (source_type, target) in source_types.iter().zip(&targets) {
            if !source_type.assignable_to(&target.data_type) {
                return Err(OpenDbError::InvalidInput(format!(
                    "42804: column \"{}\" is of type {} but expression is of type {}",
                    target.name,
                    column_type_name(&target.data_type),
                    source_type.type_name()
                )));
            }
        }
        // PostgreSQL also coerces every `unknown` constant against its
        // target type at analysis time, before the source runs, so a
        // literal the target input function rejects fails even when the
        // source yields no row for the per-row assignment to judge.
        validate_unknown_source_literals(&query, &source_types, &targets, &table)?;
        let PreparedQuery::Read {
            result: QueryResult::Rows {
                rows: source_rows, ..
            },
            ..
        } = self.prepare_source(query, self.max_source_rows)?
        else {
            return Err(insert_select_requires_select());
        };
        enforce_row_bound(Some(self.max_source_rows), source_rows.len())?;
        // Without a column list a shorter source binds the first N table
        // columns and the rest take their defaults, exactly like the
        // explicit list, so both forms share one materialization path.
        let binding: Option<Vec<String>> = match named_columns {
            Some(names) => Some(names),
            None if targets.len() < schema.len() => {
                Some(targets.iter().map(|column| column.name.clone()).collect())
            }
            None => None,
        };
        let now_microseconds = self.clock();
        let mut memory = self.memory();
        let mut mutations: Vec<Mutation> = Vec::with_capacity(source_rows.len());
        let mut returning_maps: Vec<std::collections::BTreeMap<String, Value>> = Vec::new();
        for mut source_row in source_rows {
            self.check_execution()?;
            for (value, (target, source_type)) in
                source_row.iter_mut().zip(targets.iter().zip(&source_types))
            {
                assign_source_value(value, source_type, &target.data_type)?;
            }
            memory.row(&source_row)?;
            let column_values =
                materialize_insert_values(&table, schema, &binding, source_row, |column| {
                    if let Some(DefaultExpr::Const(value)) = &column.default {
                        memory.row(std::iter::once(value))?;
                    }
                    default_value_for_column(&table, column, now_microseconds, || {
                        self.allocate_auto_rowid(table_state, &column.name)
                    })
                })?;
            // Reserve before the record is validated, as INSERT VALUES
            // does: a key another transaction deleted without committing
            // yet makes this statement wait for it instead of failing with
            // 23505.
            reserve(table_state.write_keys(&table, |name| {
                column_values
                    .iter()
                    .find(|column| column.column == name)
                    .map(|column| &column.value)
            }))?;
            let row_key = table_state
                .row_key(|index, _| {
                    column_values
                        .get(index)
                        .map(|value| &value.value)
                        .filter(|value| !value.is_null())
                })
                .ok_or_else(|| {
                    OpenDbError::InvalidInput(format!(
                        "23502: primary key on table {table} must not contain NULL"
                    ))
                })?;
            if returning.is_some() {
                returning_maps.push(
                    column_values
                        .iter()
                        .map(|value| (value.column.clone(), value.value.clone()))
                        .collect(),
                );
            }
            mutations.push(Mutation::InsertRow {
                table: table.clone(),
                key: row_key,
                values: column_values,
            });
        }
        let row_count = mutations.len();
        // A row-bearing RETURNING result keeps the INSERT command tag:
        // PostgreSQL answers `INSERT 0 n` even when rows come back.
        let command = format!("INSERT 0 {row_count}");
        let mut returning_result = match &returning {
            Some(spec) => Some(project_returning_rows(
                schema,
                returning_maps
                    .iter()
                    .map(|row| move |name: &str| row.get(name)),
                spec,
                &mut memory,
            )?),
            None => None,
        };
        if let Some(QueryResult::Rows { command_tag, .. }) = returning_result.as_mut() {
            *command_tag = Some(command.clone());
        }
        // Zero rows: storage rejects empty mutation lists, so mirror the
        // DELETE/UPDATE ... WHERE short-circuit with a read result.
        if row_count == 0 {
            let result = returning_result.unwrap_or(QueryResult::Command { tag: command });
            return Ok(PreparedQuery::Read {
                result,
                route: RouteIntent::Scan { table },
                order_keys: None,
            });
        }
        self.prepare_write_with_returning(
            mutations,
            &command,
            RouteIntent::Scan { table },
            returning_result,
            None,
        )
    }

    fn insert_source_types(&self, query: &Statement) -> OpenDbResult<Vec<InsertSourceType>> {
        use crate::ast::SelectColumns;
        let relation = |table: &str| {
            self.projection
                .table(table)
                .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))
        };
        let (columns, schema, joined) = match query {
            Statement::SelectExpr { items } | Statement::SelectSeries { items, .. } => {
                return Ok(items
                    .iter()
                    .map(|item| InsertSourceType::from_select_expr(&item.expr))
                    .collect());
            }
            Statement::SelectAll { table, columns, .. } => (
                columns,
                relation(table)?
                    .columns
                    .iter()
                    .map(|column| (column.name.clone(), &column.data_type))
                    .collect::<Vec<_>>(),
                false,
            ),
            Statement::Select {
                left,
                joins,
                columns,
                ..
            } => {
                let mut schema = Vec::new();
                for table in std::iter::once(left).chain(joins.iter().map(|join| &join.right)) {
                    schema.extend(
                        relation(table)?
                            .columns
                            .iter()
                            .map(|column| (format!("{table}.{}", column.name), &column.data_type)),
                    );
                }
                (columns, schema, true)
            }
            _ => return Err(insert_select_requires_select()),
        };
        let lookup = |name: &str| {
            schema
                .iter()
                .find(|(column, _)| {
                    column == name
                        || if joined {
                            column_basename(column) == name
                        } else {
                            column == column_basename(name)
                        }
                })
                .map(|(_, ty)| (*ty).clone())
                .ok_or_else(|| OpenDbError::Sql(format!("column {name} not in source projection")))
        };
        match columns {
            SelectColumns::Star => Ok(schema
                .iter()
                .map(|(_, ty)| InsertSourceType::Typed((*ty).clone()))
                .collect()),
            SelectColumns::Explicit(names) => names
                .iter()
                .map(|name| lookup(name).map(InsertSourceType::Typed))
                .collect(),
            SelectColumns::Aggregated(projection) => {
                use crate::ast::{AggregateArg, AggregateFunction, AggregateOrColumn};
                projection
                    .items
                    .iter()
                    .map(|item| {
                        let ty = match &item.expr {
                            AggregateOrColumn::Column(name) => lookup(name)?,
                            AggregateOrColumn::Aggregate(expr) => {
                                let input = match &expr.arg {
                                    AggregateArg::Star => ColumnType::Int64,
                                    AggregateArg::Column(name) => lookup(name)?,
                                };
                                match expr.func {
                                    AggregateFunction::Count => ColumnType::Int64,
                                    AggregateFunction::Avg => ColumnType::Float64,
                                    AggregateFunction::Sum if input != ColumnType::Float64 => {
                                        ColumnType::Int64
                                    }
                                    _ => input,
                                }
                            }
                        };
                        Ok(InsertSourceType::Typed(ty))
                    })
                    .collect()
            }
        }
    }

    pub fn commits(&self) -> &[CommitRecord] {
        &self.commits
    }

    pub fn apply_committed(&mut self, record: CommitRecord) -> OpenDbResult<()> {
        self.apply_buffered_record_inner(&record)?;
        if self.execution_budget.is_none() {
            self.commits.push(record);
        }
        Ok(())
    }

    pub fn apply_buffered_record(&mut self, record: &CommitRecord) -> OpenDbResult<()> {
        if self.execution_budget.is_some() {
            self.apply_buffered_record_inner(record)
        } else {
            self.apply_committed(record.clone())
        }
    }

    fn apply_buffered_record_inner(&mut self, record: &CommitRecord) -> OpenDbResult<()> {
        if let Some(budget) = &self.execution_budget {
            self.projection.apply_with_reservations(
                record,
                None,
                Some(&mut |allocation| budget.reserve_projection(allocation)),
            )?;
        } else {
            self.projection.apply(record)?;
        }
        self.next_tx = self.next_tx.max(record.tx_id.0);
        Ok(())
    }

    /// Stable identity of `table` (0 when the engine has never created it):
    /// the value `CopyBinding` pins at `CopyInResponse` time.
    pub fn table_generation(&self, table: &str) -> u64 {
        self.projection
            .table(table)
            .map_or(0, |state| state.generation)
    }

    pub fn from_commits(records: Vec<CommitRecord>) -> OpenDbResult<Self> {
        let mut engine = Self::default();
        for record in records {
            engine.apply_committed(record)?;
        }
        Ok(engine)
    }

    pub fn build_next_record(&self, mut mutations: Vec<Mutation>) -> CommitRecord {
        for mutation in &mut mutations {
            let (table, values) = match mutation {
                Mutation::InsertRow { table, values, .. } => (table, values),
                Mutation::UpdateRow {
                    table, assignments, ..
                } => (table, assignments),
                _ => continue,
            };
            if let Some(state) = self.projection.table(table) {
                for column in values {
                    if let Value::Json(value) = &column.value
                        && state.is_constraint_column(&column.column)
                    {
                        column.value = Value::json_key(jsonb_key(value), value.to_string());
                    }
                }
            }
        }
        let next_tx = self.next_tx.saturating_add(1);
        CommitRecord::new(TransactionId(next_tx), LogicalTimestamp(next_tx), mutations)
    }

    fn prepare_write(
        &self,
        mutations: Vec<Mutation>,
        tag: &str,
        route: RouteIntent,
    ) -> OpenDbResult<PreparedQuery> {
        self.prepare_write_with_returning(mutations, tag, route, None, None)
    }

    /// Sprint 16.A: prepare a write whose result is the projected RETURNING
    /// rows. `returning_result` is wrapped into the `PreparedQuery::Write`
    /// payload and surfaces in `execute()` as `QueryResult::Rows` instead of
    /// the legacy CommandComplete tag.
    fn prepare_write_with_returning(
        &self,
        mutations: Vec<Mutation>,
        tag: &str,
        route: RouteIntent,
        returning_result: Option<QueryResult>,
        reserve: Option<&mut ReserveUpdateKeys<'_>>,
    ) -> OpenDbResult<PreparedQuery> {
        let record = self.build_next_record(mutations);
        let mut validated_projection = self.projection.clone();
        if let Some(budget) = &self.execution_budget {
            validated_projection.apply_with_reservations(
                &record,
                reserve,
                Some(&mut |allocation| budget.reserve_projection(allocation)),
            )?;
        } else {
            validated_projection.apply_with_update_reservations(&record, reserve)?;
        }
        Ok(PreparedQuery::Write {
            record,
            tag: tag.to_owned(),
            route,
            returning_result,
            copy_guard: None,
        })
    }

    /// Resolves the columns a `COPY ... FROM STDIN` fills, in the order the
    /// incoming fields are laid out. The wire layer calls this before the
    /// payload exists, so an unknown table or column is refused up front
    /// instead of failing mid-stream.
    pub fn copy_target_columns(&self, statement: &Statement) -> OpenDbResult<Vec<String>> {
        self.copy_target_layout(statement)
            .map(|layout| layout.into_iter().map(|(name, _)| name).collect())
    }

    /// Like `copy_target_columns`, with each column's type: the layout the wire
    /// layer announces and pins until `CopyDone`.
    pub fn copy_target_layout(
        &self,
        statement: &Statement,
    ) -> OpenDbResult<Vec<(String, ColumnType)>> {
        match statement {
            Statement::CopyFromStdin { table, columns, .. } => {
                let (table_state, names) = self.copy_layout(table, columns.as_deref())?;
                Ok(names
                    .into_iter()
                    .map(|name| {
                        let data_type = table_state
                            .columns
                            .iter()
                            .find(|column| column.name == name)
                            .map(|column| column.data_type.clone())
                            .expect("copy_layout validated every target column");
                        (name, data_type)
                    })
                    .collect())
            }
            other => Err(OpenDbError::InvalidInput(format!(
                "not a COPY ... FROM STDIN statement: {other:?}"
            ))),
        }
    }

    /// Resolve a COPY layout from the columns visible in a replayed unit.
    pub fn copy_layout_from_catalog(
        table: &str,
        requested: Option<&[String]>,
        columns: Vec<(String, ColumnType)>,
    ) -> OpenDbResult<Vec<(String, ColumnType)>> {
        let Some(requested) = requested else {
            return Ok(columns);
        };
        Self::validate_copy_columns(table, requested, |name| {
            columns.iter().any(|(column, _)| column == name)
        })?;
        Ok(requested
            .iter()
            .map(|name| {
                columns
                    .iter()
                    .find(|(column, _)| column == name)
                    .expect("validated column")
                    .clone()
            })
            .collect())
    }

    fn validate_copy_columns(
        table: &str,
        names: &[String],
        has_column: impl Fn(&str) -> bool,
    ) -> OpenDbResult<()> {
        for (position, name) in names.iter().enumerate() {
            if !has_column(name) {
                return Err(OpenDbError::Sql(format!(
                    "unknown column {name} on table {table}"
                )));
            }
            if names[..position].contains(name) {
                return Err(OpenDbError::Sql(format!(
                    "42701: column \"{name}\" specified more than once"
                )));
            }
        }
        Ok(())
    }

    /// Target table plus the names of the columns the COPY fills, validated
    /// against the schema so `prepare_copy_from_stdin` can index into it. A
    /// column listed twice is refused here, independently of the row count, so
    /// an empty COPY fails exactly like a populated one.
    fn copy_layout(
        &self,
        table: &str,
        columns: Option<&[String]>,
    ) -> OpenDbResult<(&opendb_storage::row_projection::Table, Vec<String>)> {
        let table_state = self
            .projection
            .table(table)
            .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
        let names = match columns {
            Some(names) => {
                Self::validate_copy_columns(table, names, |name| {
                    table_state.columns.iter().any(|column| column.name == name)
                })?;
                names.to_vec()
            }
            None => table_state.column_names(),
        };
        Ok((table_state, names))
    }

    /// `COPY <table> [(columns)] FROM STDIN`: decode the payload, type every
    /// field against its target column and emit one record holding one
    /// `InsertRow` per row. A commit record is this engine's unit of
    /// atomicity, so the copy is all-or-nothing without opening an explicit
    /// transaction: a bad row fails before anything reaches the record.
    fn prepare_copy_from_stdin(
        &self,
        table: &str,
        columns: Option<&[String]>,
        options: &crate::ast::CopyOptions,
        data: &str,
        binding: Option<&crate::ast::CopyBinding>,
        reserve: &mut impl FnMut(Vec<WriteKey>) -> OpenDbResult<()>,
    ) -> OpenDbResult<PreparedQuery> {
        let (table_state, target_columns) = self.copy_layout(table, columns)?;
        let (max_rows, max_decoded_bytes) = match binding {
            Some(binding) => {
                // Identity first: a DROP/CREATE with identical columns has the
                // same layout, so only the generation tells the replacement
                // table apart from the one announced to the client.
                if self.table_generation(table) != binding.table_generation {
                    return Err(copy_error(
                        "55000",
                        format!(
                            "COPY target table {table} was replaced while the copy was in progress"
                        ),
                    ));
                }
                let current: Vec<(String, ColumnType)> = target_columns
                    .iter()
                    .filter_map(|name| {
                        table_state
                            .columns
                            .iter()
                            .find(|column| &column.name == name)
                            .map(|column| (name.clone(), column.data_type.clone()))
                    })
                    .collect();
                if current != binding.columns {
                    return Err(copy_error(
                        "55000",
                        format!(
                            "COPY target table {table} changed while the copy was in progress; \
                             the announced columns no longer match"
                        ),
                    ));
                }
                (binding.max_rows, binding.max_decoded_bytes)
            }
            None => (
                DEFAULT_COPY_MAX_ROWS,
                crate::copy::DEFAULT_MAX_DECODED_BYTES,
            ),
        };
        let records = crate::copy::parse_records(
            options,
            data,
            table,
            crate::copy::CopyDecodeLimits {
                max_rows,
                max_decoded_bytes,
                expected_columns: Some(&target_columns),
            },
        )?;
        let tag = format!("COPY {}", records.len());
        if records.is_empty() {
            // An empty copy writes nothing, so it must not spend a commit
            // record on the WAL.
            return Ok(PreparedQuery::Read {
                result: QueryResult::Command { tag },
                route: RouteIntent::Root,
                order_keys: None,
            });
        }
        let schema = table_state.columns.clone();
        let named_columns = Some(target_columns.clone());
        // Same clock source as INSERT: the captured transaction/unit clock
        // when present, the wall clock otherwise, so `BEGIN; INSERT; COPY`
        // writes one `now()` value and a replayed unit reproduces it.
        let now_microseconds = self.clock();
        let mut mutations = Vec::with_capacity(records.len());
        let mut lines: Vec<usize> = Vec::with_capacity(records.len());
        let mut route: Option<RouteIntent> = None;
        // Materialized-memory budget: every row is charged BEFORE its values
        // (defaults of omitted columns included) are allocated, against the
        // same configured byte limit as the decoded payload.
        let needs_row_map = !table_state.constraints.is_empty();
        let copies = if needs_row_map { 3 } else { 2 };
        let mut materialized_bytes: usize = 0;
        let mut seen_keys: std::collections::HashSet<String> = std::collections::HashSet::new();
        // Materialized rows accepted so far, by row key, for the per-row
        // secondary UNIQUE/FK checks below.
        let mut seen_rows: CopyRows = CopyRows::new();
        for record in &records {
            let line = record.line;
            let row_context = copy_context(table, line);
            if record.fields.len() != target_columns.len() {
                return Err(copy_field_count_error(
                    &target_columns,
                    record.fields.len(),
                    &row_context,
                ));
            }
            let mut values = Vec::with_capacity(record.fields.len());
            for (name, field) in target_columns.iter().zip(&record.fields) {
                let column = schema
                    .iter()
                    .find(|column| &column.name == name)
                    .expect("copy_layout validated every target column");
                values.push(
                    copy_field_value(field.as_deref(), column)
                        .map_err(|error| error.into_error(&row_context, field.as_deref()))?,
                );
            }
            materialized_bytes = materialized_bytes.saturating_add(
                copy_row_charge(&schema, &target_columns, &values).saturating_mul(copies),
            );
            if materialized_bytes > max_decoded_bytes {
                return Err(append_context(
                    copy_error(
                        "54000",
                        format!(
                            "COPY materialized rows exceed the {max_decoded_bytes} byte limit (column defaults and row overhead included)\nHINT:  Split the input into several COPY statements or raise OPENDB_COPY_MAX_BYTES."
                        ),
                    ),
                    &row_context,
                ));
            }
            let column_values =
                materialize_insert_values(table, &schema, &named_columns, values, |column| {
                    default_value_for_column(table, column, now_microseconds, || {
                        self.allocate_auto_rowid(table_state, &column.name)
                    })
                })
                .map_err(|error| append_copy_context(error, &row_context))?;
            let row_key = copy_row_key(table, table_state, &column_values, &row_context)?;
            // Same point as INSERT: the keys this row writes are reserved
            // before any conflict is read. A concurrent uncommitted writer of
            // one of those keys therefore makes the COPY wait and re-prepare
            // against the durable stream, instead of this row reporting a
            // conflict from a projection the writer has already replaced.
            reserve(table_state.write_keys(table, |name| {
                column_values
                    .iter()
                    .find(|column| column.column == name)
                    .map(|column| &column.value)
            }))?;
            if table_state.rows.contains_key(&row_key) || !seen_keys.insert(row_key.clone()) {
                return Err(duplicate_key_error(
                    table,
                    table_state,
                    &column_values,
                    &row_context,
                ));
            }
            // Secondary constraints are checked row by row here, with the
            // input line attached, instead of surfacing from the whole-record
            // projection apply in `prepare_write` with no line and no code.
            if needs_row_map {
                let row_map: std::collections::BTreeMap<String, Value> = column_values
                    .iter()
                    .map(|column_value| (column_value.column.clone(), column_value.value.clone()))
                    .collect();
                check_copy_unique(table_state, &seen_rows, &row_map, &row_context)?;
                check_copy_foreign_keys(
                    &self.projection,
                    table,
                    table_state,
                    &seen_rows,
                    &row_map,
                    &row_context,
                )?;
                seen_rows.insert(row_key.clone(), row_map);
            }
            lines.push(line);
            if route.is_none() {
                route = Some(RouteIntent::Key {
                    table: table.to_owned(),
                    key: route_key(table, &row_key),
                });
            }
            mutations.push(Mutation::InsertRow {
                table: table.to_owned(),
                key: row_key,
                values: column_values,
            });
        }
        // Routed by the first row's key. The record itself is replayed as a
        // whole, so the route is a placement hint and never splits a copy.
        let mut prepared = self.prepare_write(
            mutations,
            &tag,
            route.expect("a non-empty copy always routes by its first row"),
        )?;
        if let PreparedQuery::Write { copy_guard, .. } = &mut prepared {
            *copy_guard = Some(CopyCommitGuard {
                table: table.to_owned(),
                table_id: self.table_generation(table),
                lines,
            });
        }
        Ok(prepared)
    }

    /// Re-validates the COPY records of a commit batch against this engine,
    /// which must hold the canonical durable stream. The caller holds the
    /// write sequencer, so nothing lands between this check and the append.
    /// `guards` pairs a record index of `batch` with the guard its COPY
    /// prepared. For each guarded record: the target must still be the table
    /// the COPY pinned (`55000` otherwise; a table created earlier in the
    /// same batch has no identity outside it and is exempt), then every row
    /// is re-checked against what is now durable, with the PostgreSQL
    /// SQLSTATE and the input line (`23505`, `23503`). Records are applied in
    /// order so a later one sees an earlier one. A record that cannot be
    /// applied stops the check: the real append reports it.
    pub fn validate_copy_commits(
        &mut self,
        batch: &[CommitRecord],
        guards: &[(usize, CopyCommitGuard)],
    ) -> OpenDbResult<()> {
        // Only CREATE advances the counter. A table with a newer identity
        // was created by this batch, even if it has since been renamed.
        let last_durable_table_id = self.projection.last_table_generation();
        for (index, record) in batch.iter().enumerate() {
            if let Some((_, guard)) = guards.iter().find(|(at, _)| *at == index) {
                self.validate_copy_guard(guard, record, last_durable_table_id)?;
            }
            if self.apply_committed(record.clone()).is_err() {
                return Ok(());
            }
        }
        Ok(())
    }

    fn validate_copy_guard(
        &self,
        guard: &CopyCommitGuard,
        record: &CommitRecord,
        last_durable_table_id: u64,
    ) -> OpenDbResult<()> {
        let table = guard.table.as_str();
        let Some(table_state) = self.projection.table(table) else {
            return Err(copy_error(
                "55000",
                format!("COPY target table {table} no longer exists"),
            ));
        };
        let table_id = self.table_generation(table);
        if table_id <= last_durable_table_id && table_id != guard.table_id {
            return Err(copy_error(
                "55000",
                format!("COPY target table {table} was replaced while the copy was in progress"),
            ));
        }
        let mut seen_rows: CopyRows = CopyRows::new();
        for (position, mutation) in record.mutations.iter().enumerate() {
            let Mutation::InsertRow {
                table: target,
                key,
                values,
            } = mutation
            else {
                continue;
            };
            if target != table {
                continue;
            }
            let line = guard.lines.get(position).copied().unwrap_or(0);
            let row_context = copy_context(table, line);
            if table_state.rows.contains_key(key) {
                return Err(duplicate_key_error(
                    table,
                    table_state,
                    values,
                    &row_context,
                ));
            }
            if table_state.constraints.is_empty() {
                continue;
            }
            let row_map: std::collections::BTreeMap<String, Value> = values
                .iter()
                .map(|column_value| (column_value.column.clone(), column_value.value.clone()))
                .collect();
            check_copy_unique(table_state, &seen_rows, &row_map, &row_context)?;
            check_copy_foreign_keys(
                &self.projection,
                table,
                table_state,
                &seen_rows,
                &row_map,
                &row_context,
            )?;
            seen_rows.insert(key.clone(), row_map);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn select_all(
        &self,
        table: &str,
        predicates: &[Predicate],
        order_by: Option<&crate::ast::OrderBy>,
        limit: Option<u64>,
        offset: Option<u64>,
        columns: &crate::ast::SelectColumns,
        group_by: &[String],
        having: &[crate::ast::HavingPredicate],
        row_bound: Option<usize>,
    ) -> OpenDbResult<SelectedRows> {
        let table_state = self
            .projection
            .table(table)
            .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
        let all_columns = table_state.column_names();
        // Sprint 15: aggregated projection takes its own code path because the
        // row shape is determined by the GROUP BY partition, not the table
        // schema.
        if let crate::ast::SelectColumns::Aggregated(projection) = columns {
            return self.select_aggregated(
                table,
                table_state,
                predicates,
                projection,
                group_by,
                having,
                order_by,
                limit,
                offset,
                row_bound,
            );
        }
        if !group_by.is_empty() {
            return Err(OpenDbError::Sql(
                "GROUP BY requires an aggregated projection".to_owned(),
            ));
        }
        if !having.is_empty() {
            return Err(OpenDbError::Sql(
                "HAVING requires an aggregated projection".to_owned(),
            ));
        }
        let mut column_names = match columns {
            crate::ast::SelectColumns::Star => all_columns.clone(),
            crate::ast::SelectColumns::Explicit(requested) => {
                // Sprint 19.A: the parser now keeps `qualifier.col` in the
                // Explicit list so multi-JOIN projections disambiguate. For
                // a non-joined SELECT, strip the qualifier when looking up
                // the bare column on the table.
                let mut resolved = Vec::with_capacity(requested.len());
                for name in requested {
                    let bare = column_basename(name);
                    if !all_columns.iter().any(|c| c == name || c == bare) {
                        return Err(OpenDbError::Sql(format!(
                            "column {name} not in table {table}"
                        )));
                    }
                    resolved.push(bare.to_owned());
                }
                resolved
            }
            crate::ast::SelectColumns::Aggregated(_) => unreachable!("handled above"),
        };
        let visible_width = column_names.len();
        let sort = order_by
            .map(|order| {
                if !all_columns.contains(&order.column) {
                    return Err(OpenDbError::Sql(format!(
                        "ORDER BY column {} not in table {table}",
                        order.column
                    )));
                }
                let position = column_names
                    .iter()
                    .position(|name| name == &order.column)
                    .unwrap_or_else(|| {
                        column_names.push(order.column.clone());
                        visible_width
                    });
                Ok((position, order.direction))
            })
            .transpose()?;
        validate_where_predicates(table, &table_state.columns, predicates, self.clock_micros)?;
        let lookup_key = table_state.row_key(|_, column| {
            predicates
                .iter()
                .find(|p| {
                    p.lhs_expr.is_none()
                        && p.value_expr.is_none()
                        && p.column == column.name
                        && matches!(p.op, crate::ast::WhereOp::Eq)
                })
                .map(|p| &p.value)
        });
        let lookup_key = lookup_key.filter(|_| !table_state.has_legacy_json_keys());
        let route = match &lookup_key {
            Some(key) => RouteIntent::Key {
                table: table.to_owned(),
                key: route_key(table, key),
            },
            None => RouteIntent::Scan {
                table: table.to_owned(),
            },
        };
        use std::ops::Bound::{Included, Unbounded};
        let bounds = match lookup_key.as_ref().filter(|_| table_state.is_composite()) {
            Some(key) => (Included(key), Included(key)),
            None => (Unbounded, Unbounded),
        };
        let mut memory = self.memory();
        let mut offset_count = offset.unwrap_or(0) as usize;
        let limit_count = limit.unwrap_or(u64::MAX) as usize;
        // A bounded unordered source can apply OFFSET and LIMIT while scanning.
        let stream_window = row_bound.is_some() && sort.is_none();
        let mut rows = Vec::new();
        for (_, row) in table_state.rows.range::<String, _>(bounds) {
            self.check_execution()?;
            if stream_window && rows.len() == limit_count {
                break;
            }
            if !predicates_match(row, predicates, self.clock_micros)? {
                continue;
            }
            if stream_window && offset_count > 0 {
                offset_count -= 1;
                continue;
            }
            enforce_row_bound(row_bound, rows.len() + 1)?;
            memory.row(column_names.iter().filter_map(|name| row.get(name)))?;
            rows.push(project_row(table, &column_names, row)?);
        }
        let (window_limit, window_offset) = if stream_window {
            (None, None)
        } else {
            (limit, offset)
        };
        let (mut final_rows, order_keys) =
            self.select_window(rows, sort, window_limit, window_offset, &mut memory)?;
        for row in &mut final_rows {
            row.truncate(visible_width);
        }
        column_names.truncate(visible_width);
        let column_types = if self.execution_budget.is_some() {
            column_names
                .iter()
                .filter_map(|name| {
                    table_state
                        .columns
                        .iter()
                        .find(|column| column.name == *name)
                        .map(|column| column.data_type.clone())
                })
                .collect()
        } else {
            Vec::new()
        };
        Ok((
            QueryResult::Rows {
                columns: column_names,
                column_types,
                command_tag: None,
                rows: final_rows,
            },
            route,
            order_keys,
        ))
    }

    /// Sprint 15: aggregated SELECT. Builds one logical group per distinct
    /// value combination of the `GROUP BY` columns (or a single global group
    /// when `group_by` is empty) and folds each matching row into the
    /// per-group aggregate state.
    #[allow(clippy::too_many_arguments)]
    fn select_aggregated(
        &self,
        table: &str,
        table_state: &opendb_storage::row_projection::Table,
        predicates: &[Predicate],
        projection: &crate::ast::AggregateProjection,
        group_by: &[String],
        having: &[crate::ast::HavingPredicate],
        order_by: Option<&crate::ast::OrderBy>,
        limit: Option<u64>,
        offset: Option<u64>,
        row_bound: Option<usize>,
    ) -> OpenDbResult<SelectedRows> {
        use crate::ast::{AggregateArg, AggregateOrColumn};
        // Sprint 15.C: collect the aggregate expressions referenced by HAVING
        // (deduplicated by structural identity) so we can fold them per group
        // alongside the projection aggregates.
        let having_aggs: Vec<crate::ast::AggregateExpr> = having
            .iter()
            .filter_map(|p| match &p.expr {
                AggregateOrColumn::Aggregate(e) => Some(e.clone()),
                AggregateOrColumn::Column(_) => None,
            })
            .collect();
        // Sprint 15.F: a qualified `qualifier.col` reference is valid as long
        // as `col` exists on the table; the qualifier check is only enforced
        // in the joined aggregator. We compare by basename here.
        let find_column = |name: &str| {
            let basename = column_basename(name);
            table_state
                .columns
                .iter()
                .find(|column| column.name == name || column.name == basename)
        };
        // Validate group_by columns + bare projection columns belong to the table
        // and are listed in GROUP BY.
        for g in group_by {
            if find_column(g).is_none() {
                return Err(OpenDbError::Sql(format!(
                    "GROUP BY column {g} not in table {table}"
                )));
            }
        }
        // Sprint 15.F: a projection column matches a GROUP BY entry by exact
        // name OR by bare-suffix equality (so `status` matches `job_queue.status`
        // and vice versa). Drizzle qualifies the GROUP BY but typically not
        // the projection, or vice versa.
        let in_group_by = |name: &str| -> bool {
            let bare = column_basename(name);
            group_by
                .iter()
                .any(|g| g == name || column_basename(g) == name || g == bare)
        };
        for item in &projection.items {
            if let AggregateOrColumn::Column(name) = &item.expr
                && !in_group_by(name)
            {
                return Err(OpenDbError::Sql(format!(
                    "column {name} must appear in GROUP BY"
                )));
            }
            if let AggregateOrColumn::Aggregate(expr) = &item.expr
                && let AggregateArg::Column(name) = &expr.arg
                && find_column(name).is_none()
            {
                return Err(OpenDbError::Sql(format!(
                    "aggregate column {name} not in table {table}"
                )));
            }
        }
        // Predicate type-check (same gating as scalar SelectAll).
        for predicate in predicates {
            let column = table_state
                .columns
                .iter()
                .find(|c| c.name == predicate.column)
                .ok_or_else(|| {
                    OpenDbError::Sql(format!("column {} not in table {table}", predicate.column))
                })?;
            if !matches!(predicate.value, Value::Null)
                && !value_matches_type(&predicate.value, &column.data_type)
            {
                return Err(OpenDbError::Sql(format!(
                    "WHERE value for column {} does not match {:?}",
                    column.name, column.data_type
                )));
            }
        }

        // Fold matching rows into per-group aggregate state. Empty group_by =>
        // a single global group keyed by an empty string. We key groups by a
        // serialized representation of the GROUP BY value tuple because
        // `Value` does not implement `Ord`. Each group carries two parallel
        // state vectors: one for the projection items, one for the HAVING
        // aggregate expressions (used by Sprint 15.C).
        let mut groups: std::collections::BTreeMap<String, AggregateGroup> =
            std::collections::BTreeMap::new();
        let mut group_memory = self.memory();
        for row in table_state.rows.values() {
            self.check_execution()?;
            group_memory.row(
                group_by
                    .iter()
                    .filter_map(|name| row.get(column_basename(name))),
            )?;
            if !predicates_match(row, predicates, self.clock_micros)? {
                continue;
            }
            let key_values: Vec<Value> = group_by
                .iter()
                .map(|g| row_lookup(row, g).clone())
                .collect();
            let (key_str, key_memory) = group_key_string(&key_values, self.memory())?;
            if !groups.contains_key(&key_str) {
                enforce_row_bound(row_bound, groups.len() + 1)?;
                group_memory.grow(
                    128usize.saturating_add(
                        (projection.items.len() + having_aggs.len())
                            .saturating_mul(std::mem::size_of::<AggregateState>()),
                    ),
                )?;
            }
            let (_, states, having_states, _) = groups.entry(key_str).or_insert_with(|| {
                (
                    key_values,
                    projection
                        .items
                        .iter()
                        .map(|_| AggregateState::new())
                        .collect(),
                    having_aggs.iter().map(|_| AggregateState::new()).collect(),
                    key_memory,
                )
            });
            for (slot, item) in states.iter_mut().zip(projection.items.iter()) {
                if let AggregateOrColumn::Aggregate(expr) = &item.expr {
                    let value = match &expr.arg {
                        AggregateArg::Star => &Value::Int64(1),
                        AggregateArg::Column(name) => row_lookup(row, name),
                    };
                    slot.accumulate(expr.func, value, self)?;
                }
            }
            for (slot, expr) in having_states.iter_mut().zip(having_aggs.iter()) {
                let value = match &expr.arg {
                    AggregateArg::Star => &Value::Int64(1),
                    AggregateArg::Column(name) => row_lookup(row, name),
                };
                slot.accumulate(expr.func, value, self)?;
            }
        }

        // Emit one row per group. If group_by is empty AND no rows match, we
        // still return a single row with the aggregate's empty-set semantics
        // (COUNT(*) = 0, others = NULL) — matches PostgreSQL behaviour.
        let mut output_rows: Vec<Vec<Value>> = Vec::with_capacity(groups.len());
        let column_names: Vec<String> = projection
            .items
            .iter()
            .enumerate()
            .map(|(idx, item)| aggregate_item_default_name(item, idx))
            .collect();
        if groups.is_empty() && group_by.is_empty() {
            let having_states: Vec<_> = having_aggs.iter().map(|_| AggregateState::new()).collect();
            if having_matches(having, &having_aggs, group_by, &[], &having_states) {
                output_rows.push(empty_aggregate_row(projection));
            }
        } else {
            for (key_values, states, having_states, _) in groups.values() {
                self.check_execution()?;
                if having_matches(having, &having_aggs, group_by, key_values, having_states) {
                    output_rows.push(aggregate_output_row(
                        projection,
                        group_by,
                        key_values,
                        states,
                        &mut group_memory,
                    )?);
                }
            }
        }

        // Optional ORDER BY against the aggregated column names.
        let sort = order_by
            .map(|ob| {
                let pos = column_names
                    .iter()
                    .position(|c| c == &ob.column)
                    .ok_or_else(|| {
                        OpenDbError::Sql(format!(
                            "ORDER BY column {} not in aggregated projection",
                            ob.column
                        ))
                    })?;
                Ok((pos, ob.direction))
            })
            .transpose()?;
        let (final_rows, order_keys) =
            self.select_window(output_rows, sort, limit, offset, &mut group_memory)?;
        let column_types = if self.execution_budget.is_some() {
            projection
                .items
                .iter()
                .map(|item| {
                    aggregate_item_type(&item.expr, |name| {
                        find_column(name)
                            .map(|column| column.data_type.clone())
                            .ok_or_else(|| {
                                OpenDbError::Sql(format!("column {name} not in table {table}"))
                            })
                    })
                })
                .collect::<OpenDbResult<_>>()?
        } else {
            Vec::new()
        };
        Ok((
            QueryResult::Rows {
                columns: column_names,
                column_types,
                command_tag: None,
                rows: final_rows,
            },
            RouteIntent::Scan {
                table: table.to_owned(),
            },
            order_keys,
        ))
    }

    fn select_window(
        &self,
        mut rows: Vec<Vec<Value>>,
        sort: Option<(usize, crate::ast::OrderDirection)>,
        limit: Option<u64>,
        offset: Option<u64>,
        memory: &mut ExecutionMemory,
    ) -> OpenDbResult<RowsWithOrderKeys> {
        if let Some((position, direction)) = sort {
            let mut scratch = self.memory();
            scratch.grow(rows.len().saturating_mul(std::mem::size_of::<Vec<Value>>()))?;
            rows.sort_by(|left, right| {
                let order = compare_values(&left[position], &right[position]);
                match direction {
                    crate::ast::OrderDirection::Asc => order,
                    crate::ast::OrderDirection::Desc => order.reverse(),
                }
            });
        }
        self.check_execution()?;
        let rows: Vec<_> = rows
            .into_iter()
            .skip(offset.unwrap_or(0) as usize)
            .take(limit.unwrap_or(u64::MAX) as usize)
            .collect();
        let keys = match sort {
            Some((position, _)) if self.execution_budget.is_some() => {
                let mut keys = Vec::new();
                for row in &rows {
                    self.check_execution()?;
                    memory.row(std::iter::once(&row[position]))?;
                    keys.push(row[position].clone());
                }
                Some(keys)
            }
            _ => None,
        };
        Ok((rows, keys))
    }
}

/// Sprint 15: per-aggregate-slot running state. We keep a small Sum-of-Int /
/// Sum-of-Float / Count / Max / Min view; the right field is picked at
/// `finalize` time based on the aggregate function.
#[derive(Debug, Default)]
struct AggregateState {
    count: i64,
    sum_int: i128,
    sum_float: f64,
    sum_float_seen: bool,
    sum_int_seen: bool,
    extremum: Option<(Value, ExecutionMemory)>,
}

impl AggregateState {
    fn new() -> Self {
        Self::default()
    }

    fn accumulate(
        &mut self,
        func: crate::ast::AggregateFunction,
        value: &Value,
        engine: &SqlEngine,
    ) -> OpenDbResult<()> {
        use crate::ast::AggregateFunction as F;
        match func {
            F::Count => {
                if !matches!(value, Value::Null) {
                    self.count += 1;
                }
            }
            F::Sum | F::Avg => {
                match value {
                    Value::Int64(n) => {
                        self.sum_int += *n as i128;
                        self.sum_int_seen = true;
                        self.count += 1;
                    }
                    Value::Float64(f) => {
                        self.sum_float += *f;
                        self.sum_float_seen = true;
                        self.count += 1;
                    }
                    Value::Null => {}
                    _ => {
                        // Non-numeric: ignore (PG would error; we choose lenient
                        // semantics for now and emit Null at finalize).
                    }
                }
            }
            F::Min | F::Max => {
                if !value.is_null()
                    && self.extremum.as_ref().is_none_or(|(current, _)| {
                        let order = compare_values(value, current);
                        if matches!(func, F::Min) {
                            order.is_lt()
                        } else {
                            order.is_gt()
                        }
                    })
                {
                    let mut memory = engine.memory();
                    memory.value(value)?;
                    self.extremum = Some((value.clone(), memory));
                }
            }
        }
        Ok(())
    }

    fn finalize(&self, func: crate::ast::AggregateFunction) -> Cow<'_, Value> {
        use crate::ast::AggregateFunction as F;
        Cow::Owned(match func {
            F::Count => Value::Int64(self.count),
            F::Sum => {
                if self.sum_float_seen {
                    Value::Float64(self.sum_float + self.sum_int as f64)
                } else if self.sum_int_seen {
                    Value::Int64(self.sum_int as i64)
                } else {
                    Value::Null
                }
            }
            F::Avg => {
                if self.count == 0 {
                    Value::Null
                } else {
                    let total = self.sum_float + self.sum_int as f64;
                    Value::Float64(total / self.count as f64)
                }
            }
            F::Min | F::Max => {
                return Cow::Borrowed(
                    self.extremum
                        .as_ref()
                        .map_or(&Value::Null, |(value, _)| value),
                );
            }
        })
    }
}

/// Sprint 15.F: smart column lookup for non-joined rows. Tries the exact
/// name first, then strips a `qualifier.` prefix and retries. Lets the
/// aggregate fold accept Drizzle-style `"table"."col"` references against
/// bare-keyed row maps.
fn row_lookup<'a>(row: &'a std::collections::BTreeMap<String, Value>, name: &str) -> &'a Value {
    if let Some(v) = row.get(name) {
        return v;
    }
    if let Some(idx) = name.find('.') {
        let bare = &name[idx + 1..];
        if let Some(v) = row.get(bare) {
            return v;
        }
    }
    &Value::Null
}

/// Sprint 15.F: bare column name from a qualified `qualifier.column` form.
/// Returns the input unchanged if there's no `.` separator.
fn column_basename(qualified: &str) -> &str {
    if let Some(idx) = qualified.rfind('.') {
        &qualified[idx + 1..]
    } else {
        qualified
    }
}

/// Sprint 15.F: shared finalization for joined SELECT — applies ORDER BY,
/// LIMIT, OFFSET to a (columns, rows) pair and wraps in a `QueryResult`.
#[allow(clippy::too_many_arguments)]
fn finish_joined(
    engine: &SqlEngine,
    columns: Vec<String>,
    column_types: Vec<ColumnType>,
    rows: Vec<Vec<Value>>,
    order_by: Option<&crate::ast::JoinedOrderBy>,
    limit: Option<u64>,
    offset: Option<u64>,
    left_table: String,
) -> OpenDbResult<SelectedRows> {
    let sort = order_by
        .map(|ob| {
            let pos = columns
                .iter()
                .position(|c| {
                    c == &ob.column
                        || column_basename(c) == ob.column.as_str()
                        || ob
                            .qualifier
                            .as_deref()
                            .map(|q| format!("{}.{}", q, ob.column) == *c)
                            .unwrap_or(false)
                })
                .ok_or_else(|| {
                    OpenDbError::Sql(format!(
                        "ORDER BY column {} not in joined projection",
                        ob.column
                    ))
                })?;
            Ok((pos, ob.direction))
        })
        .transpose()?;
    let (final_rows, order_keys) =
        engine.select_window(rows, sort, limit, offset, &mut engine.memory())?;
    Ok((
        QueryResult::Rows {
            columns,
            column_types: if engine.execution_budget.is_some() {
                column_types
            } else {
                Vec::new()
            },
            command_tag: None,
            rows: final_rows,
        },
        RouteIntent::Scan { table: left_table },
        order_keys,
    ))
}

/// Sprint 15.F: per-group aggregation over already-joined rows. Reuses the
/// same `AggregateState` machinery as the simple-table aggregator. Column
/// references in the projection / GROUP BY / HAVING are resolved against the
/// joined output's qualified column names with bare-name fallback.
#[allow(clippy::too_many_arguments)]
fn aggregate_joined_rows(
    engine: &SqlEngine,
    left_table: &str,
    output_columns: &[String],
    output_types: &[ColumnType],
    joined_rows: &[Vec<Value>],
    projection: &crate::ast::AggregateProjection,
    group_by: &[String],
    having: &[crate::ast::HavingPredicate],
    order_by: Option<&crate::ast::JoinedOrderBy>,
    limit: Option<u64>,
    offset: Option<u64>,
) -> OpenDbResult<SelectedRows> {
    use crate::ast::{AggregateArg, AggregateOrColumn};
    // Resolve a projection / group-by column name against the joined output:
    // try exact qualified match, then bare-suffix match.
    let resolve = |name: &str| -> Option<usize> {
        output_columns
            .iter()
            .position(|c| c == name || column_basename(c) == name)
    };
    // Validate group_by + projection columns exist.
    for g in group_by {
        if resolve(g).is_none() {
            return Err(OpenDbError::Sql(format!(
                "GROUP BY column {g} not found in joined projection"
            )));
        }
    }
    let in_group_by = |name: &str| -> bool {
        let bare = column_basename(name);
        group_by
            .iter()
            .any(|g| g == name || column_basename(g) == name || g == bare)
    };
    for item in &projection.items {
        match &item.expr {
            AggregateOrColumn::Column(name) => {
                if !in_group_by(name) {
                    return Err(OpenDbError::Sql(format!(
                        "column {name} must appear in GROUP BY"
                    )));
                }
                if resolve(name).is_none() {
                    return Err(OpenDbError::Sql(format!(
                        "column {name} not found in joined projection"
                    )));
                }
            }
            AggregateOrColumn::Aggregate(expr) => {
                if let AggregateArg::Column(name) = &expr.arg
                    && resolve(name).is_none()
                {
                    return Err(OpenDbError::Sql(format!(
                        "aggregate column {name} not found in joined projection"
                    )));
                }
            }
        }
    }

    // Pre-resolve indices so the inner loop is O(rows * items).
    let group_by_idx: Vec<usize> = group_by.iter().map(|g| resolve(g).unwrap()).collect();
    let item_arg_idx: Vec<Option<usize>> = projection
        .items
        .iter()
        .map(|item| match &item.expr {
            AggregateOrColumn::Column(name) => resolve(name),
            AggregateOrColumn::Aggregate(expr) => match &expr.arg {
                AggregateArg::Star => None,
                AggregateArg::Column(name) => resolve(name),
            },
        })
        .collect();
    let having_aggs: Vec<crate::ast::AggregateExpr> = having
        .iter()
        .filter_map(|p| match &p.expr {
            AggregateOrColumn::Aggregate(e) => Some(e.clone()),
            AggregateOrColumn::Column(_) => None,
        })
        .collect();
    let having_arg_idx: Vec<Option<usize>> = having_aggs
        .iter()
        .map(|e| match &e.arg {
            AggregateArg::Star => None,
            AggregateArg::Column(name) => resolve(name),
        })
        .collect();

    let mut groups: std::collections::BTreeMap<String, AggregateGroup> =
        std::collections::BTreeMap::new();
    let mut memory = engine.memory();
    for row in joined_rows {
        engine.check_execution()?;
        memory.row(group_by_idx.iter().filter_map(|index| row.get(*index)))?;
        let key_values: Vec<Value> = group_by_idx
            .iter()
            .map(|i| row.get(*i).cloned().unwrap_or(Value::Null))
            .collect();
        let (key_str, key_memory) = group_key_string(&key_values, engine.memory())?;
        if !groups.contains_key(&key_str) {
            memory.grow(
                128usize.saturating_add(
                    (projection.items.len() + having_aggs.len())
                        .saturating_mul(std::mem::size_of::<AggregateState>()),
                ),
            )?;
        }
        let (_, states, having_states, _) = groups.entry(key_str).or_insert_with(|| {
            (
                key_values,
                projection
                    .items
                    .iter()
                    .map(|_| AggregateState::new())
                    .collect(),
                having_aggs.iter().map(|_| AggregateState::new()).collect(),
                key_memory,
            )
        });
        for (slot_idx, item) in projection.items.iter().enumerate() {
            if let AggregateOrColumn::Aggregate(expr) = &item.expr {
                let value = match (&expr.arg, item_arg_idx[slot_idx]) {
                    (AggregateArg::Star, _) => &Value::Int64(1),
                    (AggregateArg::Column(_), Some(idx)) => row.get(idx).unwrap_or(&Value::Null),
                    (AggregateArg::Column(_), None) => &Value::Null,
                };
                states[slot_idx].accumulate(expr.func, value, engine)?;
            }
        }
        for (slot_idx, expr) in having_aggs.iter().enumerate() {
            let value = match (&expr.arg, having_arg_idx[slot_idx]) {
                (AggregateArg::Star, _) => &Value::Int64(1),
                (AggregateArg::Column(_), Some(idx)) => row.get(idx).unwrap_or(&Value::Null),
                (AggregateArg::Column(_), None) => &Value::Null,
            };
            having_states[slot_idx].accumulate(expr.func, value, engine)?;
        }
    }

    // Emit one row per group (or a single empty-set row when no GROUP BY).
    let mut output_rows: Vec<Vec<Value>> = Vec::with_capacity(groups.len());
    let column_names: Vec<String> = projection
        .items
        .iter()
        .enumerate()
        .map(|(idx, item)| aggregate_item_default_name(item, idx))
        .collect();
    if groups.is_empty() && group_by.is_empty() {
        output_rows.push(empty_aggregate_row(projection));
    } else {
        for (key_values, states, having_states, _) in groups.values() {
            engine.check_execution()?;
            if !having_matches(having, &having_aggs, group_by, key_values, having_states) {
                continue;
            }
            output_rows.push(aggregate_output_row(
                projection,
                group_by,
                key_values,
                states,
                &mut memory,
            )?);
        }
    }

    let column_types = if engine.execution_budget.is_some() {
        projection
            .items
            .iter()
            .map(|item| {
                aggregate_item_type(&item.expr, |name| {
                    resolve(name)
                        .map(|index| output_types[index].clone())
                        .ok_or_else(|| {
                            OpenDbError::Sql(format!(
                                "column {name} not found in joined projection"
                            ))
                        })
                })
            })
            .collect::<OpenDbResult<_>>()?
    } else {
        Vec::new()
    };
    finish_joined(
        engine,
        column_names,
        column_types,
        output_rows,
        order_by,
        limit,
        offset,
        left_table.to_owned(),
    )
}

fn empty_aggregate_row(projection: &crate::ast::AggregateProjection) -> Vec<Value> {
    use crate::ast::AggregateOrColumn;
    let state = AggregateState::new();
    projection
        .items
        .iter()
        .map(|item| match &item.expr {
            AggregateOrColumn::Column(_) => Value::Null,
            AggregateOrColumn::Aggregate(expr) => state.finalize(expr.func).into_owned(),
        })
        .collect()
}

fn aggregate_output_row(
    projection: &crate::ast::AggregateProjection,
    group_by: &[String],
    key_values: &[Value],
    states: &[AggregateState],
    memory: &mut ExecutionMemory,
) -> OpenDbResult<Vec<Value>> {
    use crate::ast::AggregateOrColumn;
    memory.grow(
        2 * std::mem::size_of::<Vec<Value>>()
            + projection
                .items
                .len()
                .saturating_mul(std::mem::size_of::<Value>()),
    )?;
    let mut row = Vec::with_capacity(projection.items.len());
    for (item, state) in projection.items.iter().zip(states) {
        let value = match &item.expr {
            AggregateOrColumn::Column(name) => {
                let bare = column_basename(name);
                let pos = group_by
                    .iter()
                    .position(|g| g == name || column_basename(g) == name || g == bare)
                    .expect("validated above");
                Cow::Borrowed(key_values.get(pos).unwrap_or(&Value::Null))
            }
            AggregateOrColumn::Aggregate(expr) => state.finalize(expr.func),
        };
        if let Cow::Borrowed(value) = &value {
            memory.value(value)?;
        }
        row.push(value.into_owned());
    }
    Ok(row)
}

/// Sprint 15.C: evaluate the conjunction of HAVING predicates against a
/// single group. `having_aggs` and `having_states` are aligned: index `i` in
/// `having_aggs` matches state slot `i` (built during the main fold).
fn having_matches(
    having: &[crate::ast::HavingPredicate],
    having_aggs: &[crate::ast::AggregateExpr],
    group_by: &[String],
    key_values: &[Value],
    having_states: &[AggregateState],
) -> bool {
    use crate::ast::AggregateOrColumn;
    let mut agg_cursor = 0usize;
    for pred in having {
        let lhs_value = match &pred.expr {
            AggregateOrColumn::Column(name) => {
                let bare = column_basename(name);
                let Some(pos) = group_by
                    .iter()
                    .position(|g| g == name || column_basename(g) == name || g == bare)
                else {
                    return false;
                };
                Cow::Borrowed(key_values.get(pos).unwrap_or(&Value::Null))
            }
            AggregateOrColumn::Aggregate(_expr) => {
                let slot = having_states
                    .get(agg_cursor)
                    .expect("having_states aligned with having_aggs by construction");
                let func = having_aggs
                    .get(agg_cursor)
                    .expect("having_aggs aligned with predicates")
                    .func;
                agg_cursor += 1;
                slot.finalize(func)
            }
        };
        if !compare_where_op(&lhs_value, pred.op.clone(), &pred.value) {
            return false;
        }
    }
    true
}

/// Sprint 15.C: thin wrapper that maps a `WhereOp` over the (LHS, RHS) value
/// pair. Subset of `evaluate_predicate` re-used for HAVING.
fn compare_where_op(lhs: &Value, op: crate::ast::WhereOp, rhs: &Value) -> bool {
    use crate::ast::WhereOp as W;
    match op {
        W::Eq => values_equal(lhs, rhs),
        W::NotEq => !values_equal(lhs, rhs),
        W::Lt => compare_values(lhs, rhs).is_lt(),
        W::Lte => compare_values(lhs, rhs).is_le(),
        W::Gt => compare_values(lhs, rhs).is_gt(),
        W::Gte => compare_values(lhs, rhs).is_ge(),
        W::In(list) => list.iter().any(|v| values_equal(lhs, v)),
        W::IsNull => matches!(lhs, Value::Null),
        W::IsNotNull => !matches!(lhs, Value::Null),
    }
}

/// Sprint 15: build a deterministic ordering-safe string key for a tuple of
/// GROUP BY values (since `Value` doesn't implement `Ord`).
fn group_key_string(
    values: &[Value],
    mut memory: ExecutionMemory,
) -> OpenDbResult<(String, ExecutionMemory)> {
    let mut length = GroupKeyLength::default();
    let encoding_error = |error| OpenDbError::Sql(format!("54000: encode group key: {error}"));
    write_group_key(values, &mut length).map_err(encoding_error)?;
    memory.grow(length.0)?;
    let mut key = Vec::with_capacity(length.0);
    write_group_key(values, &mut key).map_err(encoding_error)?;
    Ok((String::from_utf8(key).expect("group key is UTF-8"), memory))
}

#[derive(Default)]
struct GroupKeyLength(usize);

impl Write for GroupKeyLength {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("group key length overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_group_key(values: &[Value], out: &mut impl Write) -> io::Result<()> {
    for v in values {
        match v {
            Value::Null => out.write_all(b"N|")?,
            Value::Bool(value) => out.write_all(if *value { b"BT|" } else { b"BF|" })?,
            Value::Int64(value) => write!(out, "I{value}|")?,
            Value::Float64(value) => write!(out, "F{}|", value.to_bits())?,
            Value::Text(value) => write!(out, "S{}:{value}|", value.len())?,
            Value::Timestamp(value) => write!(out, "T{value}|")?,
            Value::Json(value) => {
                let mut length = GroupKeyLength::default();
                write_json_key(value, &mut length)?;
                write!(out, "J{}:", length.0)?;
                write_json_key(value, out)?;
                out.write_all(b"|")?;
            }
            Value::JsonKey { canonical, .. } => {
                write!(out, "J{}:{canonical}|", canonical.len())?;
            }
        }
    }
    Ok(())
}

/// Sprint 15: default column name for an aggregated projection slot.
pub fn aggregate_item_default_name(item: &crate::ast::AggregateSelectItem, index: usize) -> String {
    if let Some(alias) = &item.alias {
        return alias.clone();
    }
    use crate::ast::{AggregateArg, AggregateFunction as F, AggregateOrColumn};
    match &item.expr {
        AggregateOrColumn::Column(name) => name.clone(),
        AggregateOrColumn::Aggregate(expr) => {
            let func = match expr.func {
                F::Count => "count",
                F::Sum => "sum",
                F::Max => "max",
                F::Min => "min",
                F::Avg => "avg",
            };
            let _ = index;
            match &expr.arg {
                AggregateArg::Star => func.to_owned(),
                AggregateArg::Column(_) => func.to_owned(),
            }
        }
    }
}

/// Type of an aggregate projection item, even when it produces only NULLs.
pub fn aggregate_item_type(
    item: &crate::ast::AggregateOrColumn,
    lookup: impl FnOnce(&str) -> OpenDbResult<ColumnType>,
) -> OpenDbResult<ColumnType> {
    use crate::ast::{AggregateArg, AggregateFunction, AggregateOrColumn};
    match item {
        AggregateOrColumn::Column(name) => lookup(name),
        AggregateOrColumn::Aggregate(expr) => {
            let AggregateArg::Column(name) = &expr.arg else {
                return Ok(ColumnType::Int64);
            };
            let input = lookup(name)?;
            Ok(match expr.func {
                AggregateFunction::Count => ColumnType::Int64,
                AggregateFunction::Avg => ColumnType::Float64,
                _ => input,
            })
        }
    }
}

/// PostgreSQL SQLSTATE 54001 (statement too complex). The message carries
/// the code as a `<SQLSTATE>: ` prefix; the pgwire layer decodes it into
/// the wire error code (see `opendb-node` pgwire error mapping).
pub(crate) fn statement_too_complex_error() -> OpenDbError {
    OpenDbError::Sql("54001: statement too complex: stack depth limit exceeded".to_owned())
}

/// ODB-SQL-23: PostgreSQL SQLSTATE 54000 (statement too complex) for a
/// materialized source beyond the configured row bound.
fn materialized_source_too_large_error(limit: usize) -> OpenDbError {
    OpenDbError::Sql(format!(
        "54000: statement too complex: materialized source exceeds maximum of {limit} rows"
    ))
}

/// Number of values `generate_series` yields, computed arithmetically so
/// oversized ranges are rejected before any generation. The caller
/// rejects a zero step first.
fn series_value_count(source: &crate::ast::SeriesSource) -> u128 {
    let step = source.step as i128;
    let diff = if step > 0 {
        source.stop as i128 - source.start as i128
    } else {
        source.start as i128 - source.stop as i128
    };
    if diff < 0 {
        0
    } else {
        (diff / step.abs()) as u128 + 1
    }
}

// A NULL literal can be assigned to any target type.
fn expression_type(expr: &crate::ast::SelectExpr) -> Option<ColumnType> {
    use crate::ast::{SelectExpr, SelectFunction};
    Some(match expr {
        SelectExpr::Column(_) => ColumnType::Int64,
        SelectExpr::Function(SelectFunction::Version) => ColumnType::Text,
        SelectExpr::Function(SelectFunction::Now | SelectFunction::CurrentTimestamp) => {
            ColumnType::Timestamp
        }
        SelectExpr::Literal(value) => match value {
            Value::Int64(_) => ColumnType::Int64,
            Value::Float64(_) => ColumnType::Float64,
            Value::Bool(_) => ColumnType::Bool,
            Value::Timestamp(_) => ColumnType::Timestamp,
            Value::Json(_) | Value::JsonKey { .. } => ColumnType::Json,
            Value::Text(_) => ColumnType::Text,
            Value::Null => return None,
        },
        expr if expr_is_jsonb_typed(expr) => ColumnType::Json,
        _ => ColumnType::Text,
    })
}

/// ODB-SQL-23: resolve one series column reference the way PostgreSQL
/// does. A bare name may be the series column or the table alias (both
/// name the single value); a `qualifier.column` reference must name the
/// table alias (42P01 otherwise) and the series column (42703 otherwise).
fn resolve_series_column(source: &crate::ast::SeriesSource, name: &str) -> OpenDbResult<()> {
    match name.split_once('.') {
        Some((qualifier, column)) => {
            if source.qualifier.as_deref() != Some(qualifier) {
                return Err(OpenDbError::Sql(format!(
                    "42P01: missing FROM-clause entry for table \"{qualifier}\""
                )));
            }
            if column != source.column {
                return Err(OpenDbError::Sql(format!(
                    "42703: column {qualifier}.{column} does not exist"
                )));
            }
            Ok(())
        }
        None => {
            if name == source.column || source.qualifier.as_deref() == Some(name) {
                Ok(())
            } else {
                Err(OpenDbError::Sql(format!(
                    "42703: column {name} does not exist"
                )))
            }
        }
    }
}

/// Output column name for one series projection item. Mirrors the
/// `select_expr` naming: explicit alias first, then the function name,
/// then `?column?_<index>`. A validated column reference resolves to
/// the one series output column.
fn series_item_column_name(
    item: &crate::ast::SelectExprItem,
    index: usize,
    source: &crate::ast::SeriesSource,
) -> String {
    use crate::ast::{SelectExpr, SelectFunction};
    if let Some(alias) = &item.alias {
        return alias.clone();
    }
    match &item.expr {
        SelectExpr::Column(_) => source.column.clone(),
        SelectExpr::Function(SelectFunction::Version) => "version".to_owned(),
        SelectExpr::Function(SelectFunction::Now) => "now".to_owned(),
        SelectExpr::Function(SelectFunction::CurrentTimestamp) => "current_timestamp".to_owned(),
        _ => format!("?column?_{index}"),
    }
}

/// ODB-SQL-23: validate every reference a `generate_series` read makes and
/// derive its output columns (`name`, type) from the AST alone. Unknown names
/// fail even when the series is empty, as PostgreSQL resolves them at analysis
/// time. Shared with the node's Parse/Describe, so a promised shape never
/// needs the series to run.
pub fn series_read_columns(
    source: &crate::ast::SeriesSource,
    items: &[crate::ast::SelectExprItem],
    predicate: &[Predicate],
    order_by: Option<&crate::ast::OrderBy>,
) -> OpenDbResult<Vec<(String, ColumnType)>> {
    let resolve = |expr: &crate::ast::SelectExpr| -> OpenDbResult<()> {
        let mut refs = Vec::new();
        collect_column_refs(expr, &mut refs);
        refs.iter()
            .try_for_each(|name| resolve_series_column(source, name))
    };
    for item in items {
        resolve(&item.expr)?;
    }
    for pred in predicate {
        if let Some(lhs) = &pred.lhs_expr {
            resolve(lhs)?;
        }
        if let Some(rhs) = &pred.value_expr {
            resolve(rhs)?;
        }
        if pred.lhs_expr.is_none() && !pred.column.is_empty() {
            resolve_series_column(source, &pred.column)?;
        }
    }
    let columns: Vec<(String, ColumnType)> = items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            (
                series_item_column_name(item, index, source),
                expression_type(&item.expr).unwrap_or(ColumnType::Text),
            )
        })
        .collect();
    if let Some(order) = order_by
        && !columns.iter().any(|(name, _)| name == &order.column)
    {
        resolve_series_column(source, &order.column)?;
    }
    Ok(columns)
}

/// ODB-SQL-23: fail as soon as a materialized source passes its row
/// bound, so an oversized scan stops at the bound instead of finishing
/// first. SQLSTATE 54000; a plain SELECT passes no bound.
fn enforce_row_bound(row_bound: Option<usize>, materialized: usize) -> OpenDbResult<()> {
    match row_bound {
        Some(bound) if materialized > bound => Err(materialized_source_too_large_error(bound)),
        _ => Ok(()),
    }
}

/// PostgreSQL SQLSTATE 42883 (undefined operator), with the standard hint.
fn operator_does_not_exist_error(left: &Value, right: &Value) -> OpenDbError {
    OpenDbError::Sql(format!(
        "42883: operator does not exist: {} || {}\nHINT:  No operator matches the given name and argument types. You might need to add explicit type casts.",
        pg_type_name(left),
        pg_type_name(right)
    ))
}

fn pg_type_name(value: &Value) -> &'static str {
    match value {
        Value::Int64(_) => "integer",
        Value::Float64(_) => "double precision",
        Value::Bool(_) => "boolean",
        Value::Text(_) => "text",
        Value::Timestamp(_) => "timestamp without time zone",
        Value::Json(_) | Value::JsonKey { .. } => "jsonb",
        Value::Null => "unknown",
    }
}

/// Whether the expression statically produces a jsonb value: a `::jsonb`
/// cast, a `jsonb_build_object` result, a jsonb literal, or a `||` chain
/// containing any jsonb-typed operand.
pub fn expr_is_jsonb_typed(expr: &crate::ast::SelectExpr) -> bool {
    use crate::ast::SelectExpr;
    match expr {
        SelectExpr::CastJson(_) | SelectExpr::JsonbBuildObject(_) => true,
        SelectExpr::Concat(operands) => operands.iter().any(expr_is_jsonb_typed),
        SelectExpr::Literal(value) => value.is_json(),
        SelectExpr::Function(_) | SelectExpr::Column(_) => false,
    }
}

/// Whether the expression statically produces a text value through a
/// typed-text source (column reference or scalar function). Plain text
/// literals are *unknown*-typed in PostgreSQL, so they do not count:
/// they cast to jsonb (SQLSTATE 22P02 on failure) instead of raising
/// 42883 next to a jsonb operand.
fn expr_is_text_typed(expr: &crate::ast::SelectExpr) -> bool {
    use crate::ast::SelectExpr;
    match expr {
        SelectExpr::Function(_) | SelectExpr::Column(_) => true,
        SelectExpr::Concat(operands) => {
            !operands.iter().any(expr_is_jsonb_typed) && operands.iter().any(expr_is_text_typed)
        }
        SelectExpr::Literal(_) | SelectExpr::JsonbBuildObject(_) | SelectExpr::CastJson(_) => false,
    }
}

/// Collect every column name referenced by a predicate expression.
pub(crate) fn collect_column_refs(expr: &crate::ast::SelectExpr, out: &mut Vec<String>) {
    use crate::ast::SelectExpr;
    match expr {
        SelectExpr::Column(name) => out.push(name.clone()),
        SelectExpr::Literal(_) | SelectExpr::Function(_) => {}
        SelectExpr::CastJson(inner) => collect_column_refs(inner, out),
        SelectExpr::Concat(operands) | SelectExpr::JsonbBuildObject(operands) => {
            for operand in operands {
                collect_column_refs(operand, out);
            }
        }
    }
}

/// Evaluate a scalar SELECT expression or fold a parser constant using the
/// captured unit clock for `now()` and `CURRENT_TIMESTAMP`.
pub(crate) fn eval_select_expr_at(
    expr: &crate::ast::SelectExpr,
    clock_micros: Option<i64>,
) -> OpenDbResult<Value> {
    eval_select_expr_with_row_and_clock(expr, None, clock_micros)
}

pub(crate) fn eval_select_expr_with_row_and_clock(
    expr: &crate::ast::SelectExpr,
    row: Option<&std::collections::BTreeMap<String, Value>>,
    clock_micros: Option<i64>,
) -> OpenDbResult<Value> {
    use crate::ast::{SelectExpr, SelectFunction};
    match expr {
        SelectExpr::Literal(value) => Ok(value.clone()),
        SelectExpr::Function(SelectFunction::Version) => Ok(Value::Text(
            "opendb-node 0.1.0 on PostgreSQL 16.0 compatible".to_owned(),
        )),
        SelectExpr::Function(SelectFunction::Now | SelectFunction::CurrentTimestamp) => Ok(
            Value::Timestamp(clock_micros.unwrap_or_else(wall_clock_microseconds)),
        ),
        SelectExpr::Column(name) => row
            .and_then(|row| row.get(name))
            .cloned()
            .ok_or_else(|| OpenDbError::Sql(format!("column {name} does not exist"))),
        SelectExpr::CastJson(inner) => {
            let value = eval_select_expr_with_row_and_clock(inner, row, clock_micros)?;
            let json = match value {
                Value::Null => return Ok(Value::Null),
                Value::Json(_) | Value::JsonKey { .. } => return Ok(value),
                Value::Text(text) => return Jsonb::parse(&text).map(Jsonb::into_value),
                Value::Int64(number) => serde_json::json!(number),
                Value::Float64(number) => serde_json::Number::from_f64(number)
                    .map_or(serde_json::Value::Null, serde_json::Value::Number),
                Value::Bool(flag) => serde_json::json!(flag),
                Value::Timestamp(micros) => {
                    serde_json::json!(format_timestamp_json_micros(micros))
                }
            };
            Ok(Value::Json(json))
        }
        SelectExpr::Concat(operands) => eval_concat(operands, row, clock_micros),
        SelectExpr::JsonbBuildObject(args) => {
            let values = args
                .iter()
                .map(|arg| eval_select_expr_with_row_and_clock(arg, row, clock_micros))
                .collect::<OpenDbResult<Vec<Value>>>()?;
            jsonb_build_object_values(&values)
        }
    }
}

/// Fold a `||` chain left. A step is jsonb concatenation when any operand
/// so far is typed jsonb (cast, `jsonb_build_object` result, or a runtime
/// jsonb value); otherwise it is text concatenation. A typed-text operand
/// (column or function result holding text) next to a jsonb step has no
/// PostgreSQL operator and raises 42883; an untyped text literal instead
/// casts to jsonb inside `jsonb_concat_values`.
fn eval_concat(
    operands: &[crate::ast::SelectExpr],
    row: Option<&std::collections::BTreeMap<String, Value>>,
    clock_micros: Option<i64>,
) -> OpenDbResult<Value> {
    let mut acc: Option<Value> = None;
    let mut acc_jsonb = false;
    let mut acc_text_typed = false;
    for operand in operands {
        let operand_jsonb = expr_is_jsonb_typed(operand);
        let operand_text_typed = expr_is_text_typed(operand);
        let value = eval_select_expr_with_row_and_clock(operand, row, clock_micros)?;
        let Some(previous) = acc else {
            acc = Some(value);
            acc_jsonb = operand_jsonb;
            acc_text_typed = operand_text_typed;
            continue;
        };
        let previous_is_text = acc_text_typed && matches!(previous, Value::Text(_));
        let current_is_text = operand_text_typed && matches!(value, Value::Text(_));
        let step_is_jsonb = acc_jsonb || operand_jsonb || previous.is_json() || value.is_json();
        if step_is_jsonb
            && ((previous_is_text && (operand_jsonb || value.is_json()))
                || (current_is_text && (acc_jsonb || previous.is_json())))
        {
            return Err(operator_does_not_exist_error(&previous, &value));
        }
        let merged = if step_is_jsonb {
            acc_text_typed = false;
            jsonb_concat_values(&previous, &value)?
        } else {
            acc_text_typed = true;
            text_concat_values(&previous, &value)?
        };
        acc_jsonb = acc_jsonb || operand_jsonb;
        acc = Some(merged);
    }
    Ok(acc.unwrap_or(Value::Null))
}

/// A text argument becomes a JSON string unless the caller casts it explicitly.
fn value_to_json(value: &Value) -> OpenDbResult<Jsonb> {
    Ok(Jsonb::Scalar(match value {
        Value::Null => serde_json::Value::Null,
        Value::Text(text) => serde_json::Value::String(text.clone()),
        Value::Int64(number) => return Ok(Jsonb::Number(number.to_string())),
        Value::Float64(number) if number.is_finite() => {
            return Ok(Jsonb::Number(number.to_string()));
        }
        Value::Float64(number) => serde_json::Value::String(match *number {
            f64::INFINITY => "Infinity".to_owned(),
            f64::NEG_INFINITY => "-Infinity".to_owned(),
            _ => "NaN".to_owned(),
        }),
        Value::Bool(flag) => serde_json::Value::Bool(*flag),
        Value::Timestamp(micros) => {
            serde_json::Value::String(format_timestamp_json_micros(*micros))
        }
        Value::Json(json) => return Ok(Jsonb::from(json)),
        Value::JsonKey { canonical, json } => {
            return Jsonb::parse(json.as_ref().unwrap_or(canonical));
        }
    }))
}

fn format_timestamp_micros(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000) as u32;
    let datetime =
        chrono::DateTime::from_timestamp(secs, frac * 1_000).unwrap_or_else(chrono::Utc::now);
    datetime.format("%Y-%m-%d %H:%M:%S%.6f").to_string()
}

/// ISO 8601 rendering used inside JSON values (PostgreSQL emits the `T`
/// separator in jsonb timestamp strings).
fn format_timestamp_json_micros(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000) as u32;
    let datetime =
        chrono::DateTime::from_timestamp(secs, frac * 1_000).unwrap_or_else(chrono::Utc::now);
    datetime.format("%Y-%m-%dT%H:%M:%S%.6f").to_string()
}

/// Convert one operand of a jsonb concatenation to JSON. An untyped text
/// literal casts to jsonb (invalid JSON text is SQLSTATE 22P02, as in
/// `'{...}'::jsonb || 'x'`); other scalars become the matching JSON
/// scalar. Callers handle SQL NULL before calling.
fn concat_operand_to_json(value: &Value) -> OpenDbResult<Jsonb> {
    match value {
        Value::Text(text) => Jsonb::parse(text),
        _ => value_to_json(value),
    }
}

/// PostgreSQL text `||` concatenation, with NULL propagation. When at
/// least one operand is text (or a timestamp, rendered through its output
/// function), the other operand converts to text; two non-text operands
/// have no operator (SQLSTATE 42883, e.g. `1 || 2` in PostgreSQL). A
/// runtime jsonb operand delegates to jsonb concatenation.
fn text_concat_values(left: &Value, right: &Value) -> OpenDbResult<Value> {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Value::Null);
    }
    if left.is_json() || right.is_json() {
        return jsonb_concat_values(left, right);
    }
    if !matches!(left, Value::Text(_) | Value::Timestamp(_))
        && !matches!(right, Value::Text(_) | Value::Timestamp(_))
    {
        return Err(operator_does_not_exist_error(left, right));
    }
    Ok(Value::Text(format!(
        "{}{}",
        value_to_concat_text(left),
        value_to_concat_text(right)
    )))
}

fn value_to_concat_text(value: &Value) -> String {
    match value {
        Value::Text(text) => text.clone(),
        Value::Int64(number) => number.to_string(),
        Value::Float64(number) => number.to_string(),
        Value::Bool(flag) => flag.to_string(),
        Value::Timestamp(micros) => format_timestamp_micros(*micros),
        Value::Json(json) => json.to_string(),
        Value::JsonKey { canonical, json } => json.as_ref().unwrap_or(canonical).clone(),
        Value::Null => String::new(),
    }
}

/// PostgreSQL `jsonb || jsonb` concatenation, with NULL propagation:
/// object||object merges (right-hand keys win), array||array concatenates,
/// array||other appends, other||array prepends, and any remaining pair
/// (object||scalar, scalar||scalar, ...) becomes a two-element array.
fn jsonb_concat_values(left: &Value, right: &Value) -> OpenDbResult<Value> {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Value::Null);
    }
    let left = concat_operand_to_json(left)?;
    let right = concat_operand_to_json(right)?;
    let merged = match (left, right) {
        (Jsonb::Object(mut a), Jsonb::Object(b)) => {
            for (key, value) in b {
                a.insert(key, value);
            }
            Jsonb::Object(a)
        }
        (Jsonb::Array(mut a), Jsonb::Array(b)) => {
            a.extend(b);
            Jsonb::Array(a)
        }
        (Jsonb::Array(mut a), other) => {
            a.push(other);
            Jsonb::Array(a)
        }
        (other, Jsonb::Array(mut b)) => {
            b.insert(0, other);
            Jsonb::Array(b)
        }
        (a, b) => Jsonb::Array(vec![a, b]),
    };
    merged.try_into_value()
}

/// PostgreSQL `jsonb_build_object(...)` over already-evaluated arguments.
/// Errors use the PostgreSQL messages; `InvalidInput` is the variant the
/// pgwire layer reports as SQLSTATE 22023. A NULL value becomes JSON null;
/// a NULL key is an error.
fn jsonb_build_object_values(args: &[Value]) -> OpenDbResult<Value> {
    let (pairs, remainder) = args.as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(OpenDbError::InvalidInput(
            "argument list must have even number of elements\nHINT:  The arguments of jsonb_build_object() must consist of alternating keys and values.".to_owned(),
        ));
    }
    let mut object = std::collections::BTreeMap::new();
    for (index, pair) in pairs.iter().enumerate() {
        let key = match &pair[0] {
            Value::Null => {
                return Err(OpenDbError::InvalidInput(format!(
                    "argument {}: key must not be null",
                    index * 2 + 1
                )));
            }
            Value::Text(text) => text.clone(),
            Value::Json(serde_json::Value::String(text)) => text.clone(),
            Value::Json(json) => json.to_string(),
            value @ Value::JsonKey { .. } => match value_to_json(value)? {
                Jsonb::Scalar(serde_json::Value::String(text)) => text,
                _ => value_to_concat_text(value),
            },
            Value::Int64(number) => number.to_string(),
            Value::Float64(number) => number.to_string(),
            Value::Bool(flag) => flag.to_string(),
            Value::Timestamp(micros) => format_timestamp_micros(*micros),
        };
        let value = value_to_json(&pair[1])?;
        object.insert(key, value);
    }
    Jsonb::Object(object).try_into_value()
}

/// Output column name of a `SELECT <expr>` item (shared with pgwire Describe).
pub fn select_expr_column_name(item: &crate::ast::SelectExprItem, index: usize) -> String {
    use crate::ast::{SelectExpr, SelectFunction};
    if let Some(alias) = &item.alias {
        return alias.clone();
    }
    match &item.expr {
        SelectExpr::Function(SelectFunction::Version) => "version".to_owned(),
        SelectExpr::Function(SelectFunction::Now) => "now".to_owned(),
        SelectExpr::Function(SelectFunction::CurrentTimestamp) => "current_timestamp".to_owned(),
        _ => format!("?column?_{index}"),
    }
}

impl SqlEngine {
    /// ODB-SQL-23: execute a `generate_series` SELECT. Values generate
    /// lazily in step order, pass the WHERE conjunction, project per
    /// row, then apply ORDER BY and LIMIT/OFFSET. Generation is bounded
    /// by `max_source_rows` (SQLSTATE 54000 beyond it); with a LIMIT and
    /// no ORDER BY, generation stops once enough rows pass the filter.
    /// Both bounds are checked before a candidate row is built or
    /// projected, so an oversized source reports 54000 first.
    fn select_series(
        &self,
        source: &crate::ast::SeriesSource,
        items: &[crate::ast::SelectExprItem],
        predicate: &[Predicate],
        order_by: Option<&crate::ast::OrderBy>,
        limit: Option<u64>,
        offset: Option<u64>,
    ) -> OpenDbResult<(QueryResult, Option<Vec<Value>>)> {
        #[derive(Clone, Copy)]
        enum SeriesOrderKey {
            Projection(usize),
            SeriesValue,
        }
        if source.step == 0 {
            return Err(OpenDbError::InvalidInput(
                "step size cannot equal zero".to_owned(),
            ));
        }
        // References are validated and the output columns derived up front,
        // from the AST alone, so an unknown name errors even when the series
        // is empty and the node's Describe can promise the same shape.
        let columns = series_read_columns(source, items, predicate, order_by)?;
        let column_names: Vec<String> = columns.iter().map(|(name, _)| name.clone()).collect();
        let column_types: Vec<ColumnType> = columns.into_iter().map(|(_, ty)| ty).collect();
        let order_key = order_by.map(|order| {
            column_names
                .iter()
                .position(|name| name == &order.column)
                .map_or(SeriesOrderKey::SeriesValue, SeriesOrderKey::Projection)
        });
        let bound = self.max_source_rows;
        let total = series_value_count(source);
        let max = bound as u128;
        let needed: Option<u128> = match (order_by.is_none(), limit) {
            (true, Some(limit)) => Some(offset.unwrap_or(0) as u128 + limit as u128),
            _ => None,
        };
        if needed.is_none() && total > max {
            return Err(materialized_source_too_large_error(bound));
        }
        if needed == Some(0) {
            let order_keys = if order_key.is_some() && self.execution_budget.is_some() {
                Some(Vec::new())
            } else {
                None
            };
            return Ok((
                QueryResult::Rows {
                    columns: column_names,
                    column_types,
                    command_tag: None,
                    rows: Vec::new(),
                },
                order_keys,
            ));
        }
        let mut memory = self.memory();
        let mut passing: Vec<(i64, Vec<Value>)> = Vec::new();
        let mut scanned: u128 = 0;
        let mut current = source.start;
        loop {
            self.check_execution()?;
            if (source.step > 0 && current > source.stop)
                || (source.step < 0 && current < source.stop)
            {
                break;
            }
            // The scan limit applies to the candidate about to be
            // evaluated, so a row beyond the bound is never built.
            if needed.is_some() && scanned >= max {
                return Err(materialized_source_too_large_error(bound));
            }
            scanned += 1;
            let mut row: std::collections::BTreeMap<String, Value> =
                std::collections::BTreeMap::new();
            row.insert(source.column.clone(), Value::Int64(current));
            if let Some(qualifier) = &source.qualifier {
                row.insert(qualifier.clone(), Value::Int64(current));
                // A validated `g.n` reference resolves through the same
                // row, so qualified projection and WHERE references work.
                row.insert(
                    format!("{qualifier}.{}", source.column),
                    Value::Int64(current),
                );
            }
            if predicates_match(&row, predicate, self.clock_micros)? {
                // Bound the materialized source before the excess row is
                // projected, so 54000 wins over any error it would raise.
                if passing.len() as u128 + 1 > max {
                    return Err(materialized_source_too_large_error(bound));
                }
                let mut projected = Vec::with_capacity(items.len());
                for item in items {
                    projected.push(eval_select_expr_with_row_and_clock(
                        &item.expr,
                        Some(&row),
                        self.clock_micros,
                    )?);
                }
                memory.row(&projected)?;
                passing.push((current, projected));
                if needed.is_some_and(|n| passing.len() as u128 >= n) {
                    break;
                }
            }
            match current.checked_add(source.step) {
                Some(next) => current = next,
                None => break,
            }
        }
        if let (Some(order), Some(key)) = (order_by, order_key) {
            memory.grow(
                passing
                    .len()
                    .saturating_mul(std::mem::size_of::<(i64, Vec<Value>)>()),
            )?;
            passing.sort_by(|left, right| {
                let (left_value, right_value) = match key {
                    SeriesOrderKey::Projection(pos) => (
                        left.1.get(pos).cloned().unwrap_or(Value::Null),
                        right.1.get(pos).cloned().unwrap_or(Value::Null),
                    ),
                    SeriesOrderKey::SeriesValue => (Value::Int64(left.0), Value::Int64(right.0)),
                };
                let ordering = compare_values(&left_value, &right_value);
                match order.direction {
                    crate::ast::OrderDirection::Asc => ordering,
                    crate::ast::OrderDirection::Desc => ordering.reverse(),
                }
            });
        }
        self.check_execution()?;
        let offset_count = offset.unwrap_or(0) as usize;
        let limit_count = limit.unwrap_or(u64::MAX) as usize;
        let windowed: Vec<(i64, Vec<Value>)> = passing
            .into_iter()
            .skip(offset_count)
            .take(limit_count)
            .collect();
        let order_keys = match order_key {
            Some(key) if self.execution_budget.is_some() => {
                let mut keys = Vec::with_capacity(windowed.len());
                for (series_value, row) in &windowed {
                    self.check_execution()?;
                    let value = match key {
                        SeriesOrderKey::Projection(pos) => {
                            row.get(pos).cloned().unwrap_or(Value::Null)
                        }
                        SeriesOrderKey::SeriesValue => Value::Int64(*series_value),
                    };
                    memory.row(std::iter::once(&value))?;
                    keys.push(value);
                }
                Some(keys)
            }
            _ => None,
        };
        let rows: Vec<Vec<Value>> = windowed.into_iter().map(|(_, row)| row).collect();
        Ok((
            QueryResult::Rows {
                columns: column_names,
                column_types,
                command_tag: None,
                rows,
            },
            order_keys,
        ))
    }

    fn select_expr(&self, items: Vec<crate::ast::SelectExprItem>) -> OpenDbResult<QueryResult> {
        let mut column_names = Vec::with_capacity(items.len());
        let mut row: Vec<Value> = Vec::with_capacity(items.len());
        for (index, item) in items.into_iter().enumerate() {
            let value = eval_select_expr_at(&item.expr, self.clock_micros)?;
            let name = select_expr_column_name(&item, index);
            column_names.push(name);
            row.push(value);
        }
        Ok(QueryResult::Rows {
            columns: column_names,
            column_types: Vec::new(),
            command_tag: None,
            rows: vec![row],
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn select_joined(
        &self,
        left_table: String,
        joins: Vec<crate::ast::JoinClause>,
        where_clause: Vec<crate::ast::JoinedPredicate>,
        order_by: Option<crate::ast::JoinedOrderBy>,
        limit: Option<u64>,
        offset: Option<u64>,
        columns: crate::ast::SelectColumns,
        group_by: Vec<String>,
        having: Vec<crate::ast::HavingPredicate>,
        row_bound: Option<usize>,
    ) -> OpenDbResult<SelectedRows> {
        if joins.is_empty() {
            return Err(OpenDbError::Sql(
                "Select requires at least one JOIN".to_owned(),
            ));
        }
        let left_state = self
            .projection
            .table(&left_table)
            .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {left_table}")))?;

        // Sprint 18.C.1: build the joined view by walking each JOIN in order.
        // `output_columns` tracks the fully-qualified `table.col` names so
        // WHERE / ORDER BY / aggregate column lookups can resolve by suffix.
        // `joined_rows` is the current cross-product as Vec<Vec<Value>>
        // indexed by `output_columns`.
        let mut output_columns: Vec<String> = left_state
            .columns
            .iter()
            .map(|column| format!("{left_table}.{}", column.name))
            .collect();
        let mut rows_memory = self.memory();
        let left_columns = left_state.column_names();
        let mut output_types: Vec<_> = left_state
            .columns
            .iter()
            .map(|column| column.data_type.clone())
            .collect();
        let mut joined_rows = Vec::new();

        for (join_index, join) in joins.iter().enumerate() {
            let right_state = self
                .projection
                .table(&join.right)
                .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {}", join.right)))?;
            let right_column_names = right_state.column_names();
            // The "left column index" in the current joined view: any
            // qualified name whose basename matches join.left_column.
            // Prefer an exact suffix match; if multiple match (rare), fall
            // back to the first that has any qualifier appearing among
            // tables seen so far.
            let left_idx = output_columns
                .iter()
                .position(|c| column_basename(c) == join.left_column.as_str())
                .ok_or_else(|| {
                    OpenDbError::Sql(format!(
                        "JOIN ON references unknown left column {}",
                        join.left_column
                    ))
                })?;
            let input: Box<dyn Iterator<Item = Vec<Value>>> = if join_index == 0 {
                Box::new(left_state.rows.values().map(|row| {
                    left_columns
                        .iter()
                        .map(|name| row.get(name).cloned().unwrap_or(Value::Null))
                        .collect()
                }))
            } else {
                Box::new(std::mem::take(&mut joined_rows).into_iter())
            };
            let mut next_memory = self.memory();
            let mut next_rows: Vec<Vec<Value>> = Vec::new();
            for row in input {
                let left_value = row.get(left_idx).unwrap_or(&Value::Null);
                let mut matched = false;
                for right_row in right_state.rows.values() {
                    self.check_execution()?;
                    let right_value = right_row.get(&join.right_column).unwrap_or(&Value::Null);
                    if !values_join_match(left_value, right_value) {
                        continue;
                    }
                    if !join.extra.iter().all(|pred| {
                        let target_value = match pred.qualifier.as_deref() {
                            Some(q) if q == join.right => {
                                right_row.get(&pred.column).cloned().unwrap_or(Value::Null)
                            }
                            Some(_q) => {
                                let idx = output_columns
                                    .iter()
                                    .position(|c| {
                                        c == &format!(
                                            "{}.{}",
                                            pred.qualifier.as_deref().unwrap_or(""),
                                            pred.column
                                        )
                                    })
                                    .or_else(|| {
                                        output_columns.iter().position(|c| {
                                            column_basename(c) == pred.column.as_str()
                                        })
                                    });
                                match idx {
                                    Some(i) => row.get(i).cloned().unwrap_or(Value::Null),
                                    None => Value::Null,
                                }
                            }
                            None => right_row.get(&pred.column).cloned().unwrap_or(Value::Null),
                        };
                        values_join_match(&target_value, &pred.value)
                    }) {
                        continue;
                    }
                    matched = true;
                    enforce_row_bound(row_bound, next_rows.len() + 1)?;
                    next_memory.row(
                        row.iter().chain(
                            right_column_names
                                .iter()
                                .filter_map(|name| right_row.get(name)),
                        ),
                    )?;
                    let mut extended = row.clone();
                    for name in &right_column_names {
                        extended.push(right_row.get(name).cloned().unwrap_or(Value::Null));
                    }
                    next_rows.push(extended);
                }
                if !matched && matches!(join.kind, crate::ast::JoinKind::Left) {
                    enforce_row_bound(row_bound, next_rows.len() + 1)?;
                    next_memory.row(
                        row.iter()
                            .chain(right_column_names.iter().map(|_| &Value::Null)),
                    )?;
                    let mut extended = row;
                    for _ in &right_column_names {
                        extended.push(Value::Null);
                    }
                    next_rows.push(extended);
                }
            }
            for name in &right_column_names {
                output_columns.push(format!("{}.{}", join.right, name));
            }
            output_types.extend(
                right_state
                    .columns
                    .iter()
                    .map(|column| column.data_type.clone()),
            );
            joined_rows = next_rows;
            rows_memory = next_memory;
        }

        // WHERE — Sprint 18.C: conjunction of `qualifier.col = literal`
        // predicates. Pre-resolve each predicate's column index once so the
        // retain loop is O(rows × preds) without re-walking output_columns.
        let where_indices: Vec<usize> = where_clause
            .iter()
            .map(|p| {
                find_qualified_column_position(&output_columns, p.qualifier.as_deref(), &p.column)
            })
            .collect::<OpenDbResult<Vec<usize>>>()?;
        if !where_clause.is_empty() {
            let mut kept = Vec::new();
            for row in joined_rows {
                self.check_execution()?;
                if where_clause
                    .iter()
                    .zip(where_indices.iter())
                    .all(|(p, idx)| {
                        row.get(*idx)
                            .map(|value| values_join_match(value, &p.value))
                            .unwrap_or(false)
                    })
                {
                    kept.push(row);
                }
            }
            joined_rows = kept;
        }

        // Sprint 15.F: aggregated projection over the joined rows.
        if let crate::ast::SelectColumns::Aggregated(projection) = &columns {
            return aggregate_joined_rows(
                self,
                &left_table,
                &output_columns,
                &output_types,
                &joined_rows,
                projection,
                &group_by,
                &having,
                order_by.as_ref(),
                limit,
                offset,
            );
        }
        if !group_by.is_empty() || !having.is_empty() {
            return Err(OpenDbError::Sql(
                "GROUP BY / HAVING require an aggregated projection".to_owned(),
            ));
        }

        let projected_indices = match &columns {
            crate::ast::SelectColumns::Explicit(requested) => Some(
                requested
                    .iter()
                    .map(|name| {
                        output_columns
                            .iter()
                            .position(|column| column == name || column_basename(column) == name)
                            .ok_or_else(|| {
                                OpenDbError::Sql(format!(
                                    "column {name} not found in joined projection"
                                ))
                            })
                    })
                    .collect::<OpenDbResult<Vec<_>>>()?,
            ),
            _ => None,
        };
        let sort = order_by
            .as_ref()
            .map(|order_by| {
                if order_by.qualifier.is_none()
                    && let Some(indices) = &projected_indices
                {
                    let mut visible = indices.iter().copied().filter(|&index| {
                        column_basename(&output_columns[index]) == order_by.column
                    });
                    if let (Some(index), None) = (visible.next(), visible.next()) {
                        return Ok((index, order_by.direction));
                    }
                }
                find_qualified_column_position(
                    &output_columns,
                    order_by.qualifier.as_deref(),
                    &order_by.column,
                )
                .map(|index| (index, order_by.direction))
            })
            .transpose()?;
        let (mut final_rows, order_keys) =
            self.select_window(joined_rows, sort, limit, offset, &mut rows_memory)?;

        // Apply the visible projection after sorting and discarding rows
        // outside the requested window, so hidden keys still order the join.
        if let Some(indices) = projected_indices {
            let projected_columns = indices
                .iter()
                .map(|i| column_basename(&output_columns[*i]).to_owned())
                .collect();
            let mut projected_memory = self.memory();
            final_rows = final_rows
                .into_iter()
                .map(|row| {
                    projected_memory.row(indices.iter().filter_map(|index| row.get(*index)))?;
                    Ok(indices
                        .iter()
                        .map(|i| row.get(*i).cloned().unwrap_or(Value::Null))
                        .collect())
                })
                .collect::<OpenDbResult<_>>()?;
            let projected_types = indices
                .iter()
                .map(|index| output_types[*index].clone())
                .collect();
            output_columns = projected_columns;
            output_types = projected_types;
        }

        let route = RouteIntent::Scan { table: left_table };
        Ok((
            QueryResult::Rows {
                columns: output_columns,
                column_types: if self.execution_budget.is_some() {
                    output_types
                } else {
                    Vec::new()
                },
                command_tag: None,
                rows: final_rows,
            },
            route,
            order_keys,
        ))
    }
}

fn values_join_match(left: &Value, right: &Value) -> bool {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return false;
    }
    values_equal(left, right)
}

fn find_qualified_column_position(
    columns: &[String],
    qualifier: Option<&str>,
    column: &str,
) -> OpenDbResult<usize> {
    if let Some(qualifier) = qualifier {
        let target = format!("{qualifier}.{column}");
        return columns
            .iter()
            .position(|name| name == &target)
            .ok_or_else(|| OpenDbError::Sql(format!("column {target} not in projection")));
    }
    // Without qualifier: try suffix match.
    let suffix = format!(".{column}");
    let mut matches: Vec<usize> = columns
        .iter()
        .enumerate()
        .filter(|(_, name)| name.ends_with(&suffix) || *name == &column.to_owned())
        .map(|(i, _)| i)
        .collect();
    if matches.is_empty() {
        return Err(OpenDbError::Sql(format!(
            "column {column} not in projection"
        )));
    }
    if matches.len() > 1 {
        return Err(OpenDbError::Sql(format!(
            "column {column} is ambiguous across joined tables (qualify with table.column)"
        )));
    }
    Ok(matches.remove(0))
}

pub fn compare_values(left: &Value, right: &Value) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (left, right) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        (Value::Int64(a), Value::Int64(b)) => a.cmp(b),
        (Value::Text(a), Value::Text(b)) => a.cmp(b),
        (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
        (Value::Timestamp(a), Value::Timestamp(b)) => a.cmp(b),
        (Value::Float64(a), Value::Float64(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
        (a, b) if a.is_json() && b.is_json() => match (a.as_jsonb(), b.as_jsonb()) {
            (Some(a), Some(b)) => compare_jsonb(&a, &b),
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (None, None) => value_to_concat_text(a).cmp(&value_to_concat_text(b)),
        },
        (a, b) => format!("{a:?}").cmp(&format!("{b:?}")),
    }
}

fn route_key(table: &str, row_key: &str) -> String {
    format!("{table}/{row_key}")
}

/// Sprint 14: evaluate a predicate against a projected row. The LHS is
/// either a plain column or a deferred expression (`lhs_expr`, evaluated
/// against the row, so `data || '{"b":2}'::jsonb` works); the RHS is a
/// plain value or a deferred expression (`value_expr`).
fn evaluate_predicate(
    row: &std::collections::BTreeMap<String, Value>,
    predicate: &Predicate,
    clock: Option<i64>,
) -> OpenDbResult<bool> {
    use crate::ast::WhereOp;
    let lhs = match &predicate.lhs_expr {
        Some(expr) => eval_select_expr_with_row_and_clock(expr, Some(row), clock)?,
        None => row.get(&predicate.column).cloned().unwrap_or(Value::Null),
    };
    let rhs = match &predicate.value_expr {
        Some(expr) => eval_select_expr_with_row_and_clock(expr, Some(row), clock)?,
        None => predicate.value.clone(),
    };
    let ordering = compare_values(&lhs, &rhs);
    Ok(match &predicate.op {
        WhereOp::Eq => values_equal(&lhs, &rhs),
        WhereOp::NotEq => !values_equal(&lhs, &rhs),
        WhereOp::Lt => ordering == std::cmp::Ordering::Less,
        WhereOp::Lte => ordering != std::cmp::Ordering::Greater,
        WhereOp::Gt => ordering == std::cmp::Ordering::Greater,
        WhereOp::Gte => ordering != std::cmp::Ordering::Less,
        WhereOp::In(values) => values.iter().any(|value| values_equal(value, &lhs)),
        WhereOp::IsNull => matches!(lhs, Value::Null),
        WhereOp::IsNotNull => !matches!(lhs, Value::Null),
    })
}

/// Conjunctive predicate check over one row (short-circuits on the first
/// false predicate and propagates expression errors).
fn predicates_match(
    row: &std::collections::BTreeMap<String, Value>,
    predicates: &[Predicate],
    clock: Option<i64>,
) -> OpenDbResult<bool> {
    for predicate in predicates {
        if !evaluate_predicate(row, predicate, clock)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Validate WHERE predicates against a resolved table schema: plain
/// columns must exist, expression column references must exist, and a
/// plain-column comparison against a literal (or a row-free deferred
/// RHS) must type-match. Deferred RHS expressions are evaluated here —
/// after relation resolution — so their runtime errors surface in
/// PostgreSQL order (missing table first, then the jsonb error).
fn validate_where_predicates(
    table: &str,
    columns: &[ColumnDefinition],
    predicates: &[Predicate],
    clock: Option<i64>,
) -> OpenDbResult<()> {
    for predicate in predicates {
        if let Some(lhs_expr) = &predicate.lhs_expr {
            let mut refs = Vec::new();
            collect_column_refs(lhs_expr, &mut refs);
            for name in &refs {
                if !columns.iter().any(|c| &c.name == name) {
                    return Err(OpenDbError::Sql(format!(
                        "column {name} not in table {table}"
                    )));
                }
            }
        }
        if let Some(rhs_expr) = &predicate.value_expr {
            let mut refs = Vec::new();
            collect_column_refs(rhs_expr, &mut refs);
            for name in &refs {
                if !columns.iter().any(|c| &c.name == name) {
                    return Err(OpenDbError::Sql(format!(
                        "column {name} not in table {table}"
                    )));
                }
            }
        }
        if predicate.lhs_expr.is_some() {
            continue;
        }
        let column = columns
            .iter()
            .find(|c| c.name == predicate.column)
            .ok_or_else(|| {
                OpenDbError::Sql(format!("column {} not in table {table}", predicate.column))
            })?;
        let literal = match &predicate.value_expr {
            Some(expr) => {
                let mut refs = Vec::new();
                collect_column_refs(expr, &mut refs);
                if !refs.is_empty() {
                    continue;
                }
                Some(eval_select_expr_at(expr, clock)?)
            }
            None => Some(predicate.value.clone()),
        };
        if let Some(literal) = literal
            && !matches!(literal, Value::Null)
            && !value_matches_type(&literal, &column.data_type)
        {
            return Err(OpenDbError::Sql(format!(
                "WHERE value for column {} does not match {:?}",
                column.name, column.data_type
            )));
        }
    }
    Ok(())
}

fn is_duplicate_object_error(error: &OpenDbError) -> bool {
    is_duplicate_object_error_for_do_block(error)
}

pub fn is_duplicate_object_error_for_do_block(error: &OpenDbError) -> bool {
    let message = match error {
        OpenDbError::DuplicateKey { .. } => return true,
        OpenDbError::InvalidInput(message) => message,
        OpenDbError::Sql(message) => message,
        OpenDbError::NotFound(message) => message,
        _ => return false,
    };
    let lower = message.to_ascii_lowercase();
    // Sprint 18.A.1.2: also swallow "not found" so `DROP COLUMN IF EXISTS`
    // and `DROP CONSTRAINT IF EXISTS` are real no-ops when the target is
    // already missing.
    lower.contains("already exists")
        || lower.contains("duplicate")
        || lower.contains("not found")
        || lower.contains("does not exist")
}

fn project_row(
    table: &str,
    column_names: &[String],
    row: &std::collections::BTreeMap<String, Value>,
) -> OpenDbResult<Vec<Value>> {
    column_names
        .iter()
        .map(|column| {
            row.get(column).cloned().ok_or_else(|| {
                OpenDbError::Storage(format!(
                    "missing projected column {column} on table {table}"
                ))
            })
        })
        .collect::<OpenDbResult<Vec<_>>>()
}

fn coerce_value(value: Value, target: &ColumnType) -> OpenDbResult<Value> {
    Ok(match (value, target) {
        (Value::Int64(v), ColumnType::Float64) => Value::Float64(v as f64),
        (Value::Int64(v), ColumnType::Timestamp) => Value::Timestamp(v),
        (Value::Text(text), ColumnType::Timestamp) => match parse_text_to_timestamp(&text) {
            Some(micros) => Value::Timestamp(micros),
            None => Value::Text(text),
        },
        (Value::Text(text), ColumnType::Json) => return Jsonb::parse(&text).map(Jsonb::into_value),
        (other, _) => other,
    })
}

/// ODB-SQL-23: the PostgreSQL assignment cast of one INSERT ... SELECT
/// source value into its target column. `coerce_value` applies the
/// remaining conversions after this, so only the BIGINT, TEXT and
/// `unknown` cases live here.
fn assign_source_value(
    value: &mut Value,
    source: &InsertSourceType,
    target: &ColumnType,
) -> OpenDbResult<()> {
    let assigned = match (&*value, target, source) {
        // NULL takes no cast.
        (Value::Null, _, _) => return Ok(()),
        // A decimal constant rounds half away from zero like `numeric`; a
        // typed DOUBLE PRECISION value rounds ties to even.
        (Value::Float64(number), ColumnType::Int64, InsertSourceType::Numeric) => {
            Value::Int64(numeric_to_int64(*number)?)
        }
        (Value::Float64(number), ColumnType::Int64, _) => Value::Int64(float_to_int64(*number)?),
        (Value::Text(text), _, InsertSourceType::Unknown) => {
            match resolve_unknown_literal(text, target)? {
                Some(resolved) => resolved,
                // TEXT keeps the literal, and TIMESTAMP / JSONB parse in
                // `coerce_value`.
                None => return Ok(()),
            }
        }
        // PostgreSQL's automatic I/O conversion gives every type an
        // assignment cast to a string target, so an integer or numeric
        // source lands in TEXT as its output text.
        (source_value, ColumnType::Text, _) => Value::Text(value_to_concat_text(source_value)),
        _ => return Ok(()),
    };
    *value = assigned;
    Ok(())
}

/// ODB-SQL-23: validate every `unknown` text literal of an
/// INSERT ... SELECT source against its target column, before the source
/// query runs. PostgreSQL coerces such a constant during analysis, so the
/// check fires even when the source yields no row. Only a bare literal in
/// a SELECT-expression or series projection is `unknown`; every other
/// source shape carries a fixed type and has nothing to resolve here.
fn validate_unknown_source_literals(
    query: &Statement,
    source_types: &[InsertSourceType],
    targets: &[ColumnDefinition],
    table: &str,
) -> OpenDbResult<()> {
    use crate::ast::SelectExpr;
    let items = match query {
        Statement::SelectExpr { items } | Statement::SelectSeries { items, .. } => items,
        _ => return Ok(()),
    };
    for (item, (source_type, target)) in items.iter().zip(source_types.iter().zip(targets)) {
        if *source_type != InsertSourceType::Unknown {
            continue;
        }
        let SelectExpr::Literal(Value::Text(text)) = &item.expr else {
            continue;
        };
        // Judge the literal through the same assignment and coercion the
        // per-row path applies, so an empty source reports the same error
        // a row would: the input function for BIGINT, DOUBLE PRECISION
        // and BOOLEAN, the JSON parser for JSONB, and the materialized
        // type check an unparsable TIMESTAMP text falls through to.
        let mut value = Value::Text(text.clone());
        assign_source_value(&mut value, source_type, &target.data_type)?;
        let value = coerce_value(value, &target.data_type)?;
        if !value.is_null() && !value_matches_type(&value, &target.data_type) {
            return Err(OpenDbError::InvalidInput(format!(
                "42804: value for column {} on table {table} does not match {:?}",
                target.name, target.data_type
            )));
        }
    }
    Ok(())
}

/// ODB-SQL-23: resolve an `unknown` text literal through the input
/// function of the target column type. `None` means the literal passes
/// through unchanged.
fn resolve_unknown_literal(text: &str, target: &ColumnType) -> OpenDbResult<Option<Value>> {
    let invalid = || invalid_input_syntax(column_type_name(target), text);
    Ok(match target {
        ColumnType::Int64 => Some(Value::Int64(parse_int64_literal(
            text,
            column_type_name(target),
        )?)),
        ColumnType::Float64 => Some(Value::Float64(parse_float64_literal(
            text,
            column_type_name(target),
        )?)),
        ColumnType::Bool => Some(Value::Bool(parse_bool_literal(text).ok_or_else(invalid)?)),
        ColumnType::Text | ColumnType::Timestamp | ColumnType::Json => None,
    })
}

/// ODB-SQL-23: the DOUBLE PRECISION input function of an `unknown`
/// literal, following PostgreSQL's `float8in`: a numeric literal that
/// overflows the type, or underflows all the way to zero, is 22003 — ahead
/// of any trailing syntax error — while the intentional `Infinity` and
/// `NaN` spellings stay accepted and a subnormal result is in range.
fn parse_float64_literal(text: &str, type_name: &str) -> OpenDbResult<f64> {
    let invalid = || invalid_input_syntax(type_name, text);
    let trimmed = text.trim();
    let (prefix, trailing) = split_float64_prefix(trimmed).ok_or_else(invalid)?;
    let unsigned = prefix.strip_prefix(['+', '-']).unwrap_or(prefix);
    let value = if unsigned.eq_ignore_ascii_case("nan") {
        f64::NAN
    } else if unsigned.eq_ignore_ascii_case("inf") || unsigned.eq_ignore_ascii_case("infinity") {
        if prefix.starts_with('-') {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        }
    } else {
        prefix.parse::<f64>().map_err(|_| invalid())?
    };
    let intentional_infinity =
        unsigned.eq_ignore_ascii_case("inf") || unsigned.eq_ignore_ascii_case("infinity");
    if (value.is_infinite() && !intentional_infinity)
        || (value == 0.0 && mantissa_has_nonzero_digit(prefix))
    {
        return Err(numeric_value_out_of_range(type_name, text));
    }
    if !trailing.is_empty() {
        return Err(invalid());
    }
    Ok(value)
}

/// Split `text` into the longest prefix `strtod` would consume as a float8
/// token — an optional sign, then an `inf` / `infinity` / `nan` word or a
/// decimal significand with an optional complete exponent — and the rest.
fn split_float64_prefix(text: &str) -> Option<(&str, &str)> {
    let bytes = text.as_bytes();
    let mut index = 0;
    if matches!(bytes.first(), Some(b'+' | b'-')) {
        index = 1;
    }
    for word in ["infinity", "inf", "nan"] {
        let word = word.as_bytes();
        if bytes.len() >= index + word.len()
            && bytes[index..index + word.len()].eq_ignore_ascii_case(word)
        {
            let end = index + word.len();
            return Some((&text[..end], &text[end..]));
        }
    }
    let mut seen_digit = false;
    while index < bytes.len() && bytes[index].is_ascii_digit() {
        index += 1;
        seen_digit = true;
    }
    if index < bytes.len() && bytes[index] == b'.' {
        index += 1;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
            seen_digit = true;
        }
    }
    if !seen_digit {
        return None;
    }
    if index < bytes.len() && matches!(bytes[index], b'e' | b'E') {
        let mut end = index + 1;
        if end < bytes.len() && matches!(bytes[end], b'+' | b'-') {
            end += 1;
        }
        let exponent_start = end;
        while end < bytes.len() && bytes[end].is_ascii_digit() {
            end += 1;
        }
        if end > exponent_start {
            index = end;
        }
    }
    Some((&text[..index], &text[index..]))
}

/// Whether the significand of a scanned float prefix (the part before any
/// exponent) contains a nonzero digit, so a zero result means the literal
/// underflowed rather than naming zero itself.
fn mantissa_has_nonzero_digit(prefix: &str) -> bool {
    prefix
        .bytes()
        .take_while(|byte| !matches!(byte, b'e' | b'E'))
        .any(|byte| matches!(byte, b'1'..=b'9'))
}

/// ODB-SQL-23: the BIGINT input function of an `unknown` literal, following
/// PostgreSQL 16's `pg_strtoint64_safe`: surrounding whitespace, one optional
/// sign, an optional `0x` / `0o` / `0b` base prefix, and single underscores
/// between digits. The scanner checks the accumulator capacity during the
/// scan, but the final signed range only after the whole token is
/// validated, so a trailing syntax error (22P02) wins over the signed
/// range (22003) while the magnitude fits the capacity, and a capacity
/// overflow reached first stays 22003.
fn parse_int64_literal(text: &str, type_name: &str) -> OpenDbResult<i64> {
    let trimmed = text.trim();
    let (negative, unsigned) = match trimmed.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, trimmed.strip_prefix('+').unwrap_or(trimmed)),
    };
    // A base prefix selects the radix. Without one the digits stay decimal,
    // so a leading zero is never octal.
    let (radix, digits) = match unsigned.as_bytes() {
        [b'0', b'x' | b'X', ..] => (16, &unsigned[2..]),
        [b'0', b'o' | b'O', ..] => (8, &unsigned[2..]),
        [b'0', b'b' | b'B', ..] => (2, &unsigned[2..]),
        _ => (10, unsigned),
    };
    // The most negative BIGINT has a magnitude of 2^63, one more than the
    // largest positive value, so the signed limit depends on the sign.
    let limit: u128 = if negative {
        9_223_372_036_854_775_808
    } else {
        i64::MAX as u128
    };
    let magnitude = scan_int64_magnitude(digits, radix, radix != 10, limit, text, type_name)?;
    if negative {
        Ok((-(magnitude as i128)) as i64)
    } else {
        Ok(magnitude as i64)
    }
}

/// ODB-SQL-23: accumulate the magnitude of a BIGINT literal in the given
/// radix, guarding the separator rules of `pg_strtoint64_safe`: one underscore
/// is allowed between two digits, and immediately after a non-decimal base
/// prefix, never before the first digit nor after the last one. The
/// accumulator capacity is checked during the scan, as `pg_strtoint64_safe`
/// does: a digit consumed while the magnitude already exceeds
/// 2^63 / radix is the overflow (22003) at once, ahead of every character
/// after it. The signed `limit` is judged only after the whole token has
/// been validated, so a trailing syntax error (22P02) wins over the signed
/// range. The accumulator therefore stays below 2^63 + radix, and the
/// `u128` arithmetic cannot overflow either.
fn scan_int64_magnitude(
    digits: &str,
    radix: u32,
    prefixed: bool,
    limit: u128,
    text: &str,
    type_name: &str,
) -> OpenDbResult<u128> {
    let capacity = 9_223_372_036_854_775_808_u128 / u128::from(radix);
    let bytes = digits.as_bytes();
    let digit_at = |index: usize| {
        bytes
            .get(index)
            .and_then(|byte| char::from(*byte).to_digit(radix))
    };
    let mut magnitude: u128 = 0;
    let mut seen_digit = false;
    for (index, byte) in bytes.iter().enumerate() {
        match digit_at(index) {
            Some(digit) => {
                if magnitude > capacity {
                    return Err(numeric_value_out_of_range(type_name, text));
                }
                seen_digit = true;
                magnitude = magnitude * u128::from(radix) + u128::from(digit);
            }
            None if *byte == b'_' => {
                let allowed = seen_digit || (prefixed && index == 0);
                if !allowed || digit_at(index + 1).is_none() {
                    return Err(invalid_input_syntax(type_name, text));
                }
            }
            None => return Err(invalid_input_syntax(type_name, text)),
        }
    }
    if !seen_digit {
        return Err(invalid_input_syntax(type_name, text));
    }
    if magnitude > limit {
        return Err(numeric_value_out_of_range(type_name, text));
    }
    Ok(magnitude)
}

/// PostgreSQL SQLSTATE 22P02 for a literal the target type cannot parse.
fn invalid_input_syntax(type_name: &str, text: &str) -> OpenDbError {
    OpenDbError::Sql(format!(
        "22P02: invalid input syntax for type {type_name}: \"{text}\""
    ))
}

/// PostgreSQL SQLSTATE 22003 for a literal outside the range of the target
/// type, worded as `int8in` reports it.
fn numeric_value_out_of_range(type_name: &str, text: &str) -> OpenDbError {
    OpenDbError::Sql(format!(
        "22003: value \"{text}\" is out of range for type {type_name}"
    ))
}

/// PostgreSQL boolean input spellings.
fn parse_bool_literal(text: &str) -> Option<bool> {
    match text.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "y" | "yes" | "on" | "1" => Some(true),
        "f" | "false" | "n" | "no" | "off" | "0" => Some(false),
        _ => None,
    }
}

/// PostgreSQL assignment cast from a decimal constant (`numeric`) to
/// BIGINT: round half away from zero, as `numeric` -> `bigint` does.
fn numeric_to_int64(value: f64) -> OpenDbResult<i64> {
    checked_int64(value.round())
}

/// PostgreSQL assignment cast from DOUBLE PRECISION to BIGINT: round ties
/// to even, as C `rint` does for `float8` -> `int8`.
fn float_to_int64(value: f64) -> OpenDbResult<i64> {
    checked_int64(value.round_ties_even())
}

/// Report SQLSTATE 22003 instead of saturating when a rounded value does
/// not fit in BIGINT.
fn checked_int64(rounded: f64) -> OpenDbResult<i64> {
    // 2^63 is exactly representable as f64, so this half-open bound rejects
    // i64::MAX + 1 and everything above it once rounding is done.
    const UPPER: f64 = 9_223_372_036_854_775_808.0;
    if !(-UPPER..UPPER).contains(&rounded) {
        return Err(OpenDbError::Sql("22003: bigint out of range".to_owned()));
    }
    Ok(rounded as i64)
}

/// Sprint 12.1: accept ISO-8601 (RFC 3339) and PostgreSQL
/// `YYYY-MM-DD HH:MM:SS[.uuuuuu]` text literals as `TIMESTAMP` values.
/// Returns microseconds since the Unix epoch (UTC, no timezone).
fn parse_text_to_timestamp(text: &str) -> Option<i64> {
    let trimmed = text.trim();
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&chrono::Utc).timestamp_micros());
    }
    for format in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(trimmed, format) {
            return Some(naive.and_utc().timestamp_micros());
        }
    }
    None
}

/// Per-row overhead and per-value overhead of the materialized-memory charge.
const COPY_ROW_OVERHEAD_BYTES: usize = 64;
const COPY_VALUE_OVERHEAD_BYTES: usize = 32;

fn json_charge(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::String(text) => text.len() + COPY_VALUE_OVERHEAD_BYTES,
        serde_json::Value::Array(items) => {
            COPY_VALUE_OVERHEAD_BYTES + items.iter().map(json_charge).sum::<usize>()
        }
        serde_json::Value::Object(map) => {
            COPY_VALUE_OVERHEAD_BYTES
                + map
                    .iter()
                    .map(|(key, item)| key.len() + json_charge(item))
                    .sum::<usize>()
        }
        _ => COPY_VALUE_OVERHEAD_BYTES,
    }
}

/// Heap bytes a value occupies, estimated without cloning it.
fn value_charge(value: &Value) -> usize {
    match value {
        Value::Text(text) => text.len(),
        Value::Json(json) => json_charge(json),
        _ => 8,
    }
}

/// Bytes of one materialized COPY row, computed before anything is
/// allocated: the typed fields, the default of every omitted column, the
/// column names stored with each value and the fixed row/value overheads.
fn copy_row_charge(
    schema: &[ColumnDefinition],
    target_columns: &[String],
    values: &[Value],
) -> usize {
    let mut charge = COPY_ROW_OVERHEAD_BYTES;
    for column in schema {
        charge = charge
            .saturating_add(column.name.len())
            .saturating_add(COPY_VALUE_OVERHEAD_BYTES);
        let provided = target_columns
            .iter()
            .position(|name| name == &column.name)
            .and_then(|index| values.get(index));
        charge = charge.saturating_add(match (provided, &column.default) {
            (Some(value), _) => value_charge(value),
            (None, Some(DefaultExpr::Const(value))) => value_charge(value),
            (None, _) => 8,
        });
    }
    charge
}

fn not_null_violation(table: &str, column: &ColumnDefinition) -> OpenDbError {
    OpenDbError::NotNullViolation {
        table: table.to_owned(),
        column: column.name.clone(),
    }
}

/// `append_context` for the COPY path, with PostgreSQL's `23502` wording for a
/// NOT NULL violation: the structured error is rendered into the SQLSTATE
/// prefix and text the wire layer decodes, so a failed COPY row reports the
/// offending input line like every other COPY error.
fn append_copy_context(error: OpenDbError, row_context: &str) -> OpenDbError {
    match error {
        OpenDbError::NotNullViolation { table, column } => copy_error(
            "23502",
            format!(
                "null value in column \"{column}\" of relation \"{table}\" violates not-null constraint\n\
                 CONTEXT:  {row_context}"
            ),
        ),
        other => append_context(other, row_context),
    }
}

fn conflict_arbiters(
    table: &str,
    state: &Table,
    target: &ConflictTarget,
) -> OpenDbResult<Vec<ConflictArbiter>> {
    let primary_name = state.primary_key_name(table);
    let primary_columns = state.primary_key_columns();
    let candidates = std::iter::once((
        ConflictArbiter::PrimaryKey,
        primary_name.as_str(),
        primary_columns
            .iter()
            .map(|(_, column)| column.name.as_str())
            .collect::<Vec<_>>(),
    ))
    .chain(
        state
            .constraints
            .iter()
            .enumerate()
            .filter_map(|(index, constraint)| {
                let ConstraintKind::Unique { columns } = &constraint.kind else {
                    return None;
                };
                Some((
                    ConflictArbiter::Unique(index),
                    constraint.name.as_str(),
                    columns.iter().map(String::as_str).collect(),
                ))
            }),
    );
    let matching = candidates
        .filter(|(_, name, columns)| match target {
            ConflictTarget::Any => true,
            ConflictTarget::Columns(target) => {
                let columns: std::collections::BTreeSet<_> = columns.iter().copied().collect();
                columns == target.iter().map(String::as_str).collect()
            }
            ConflictTarget::Constraint(target) => *name == target,
        })
        .map(|(arbiter, _, _)| arbiter)
        .collect::<Vec<_>>();
    if matching.is_empty() {
        return Err(match target {
            ConflictTarget::Constraint(name) => OpenDbError::Sql(format!(
                "42704: constraint \"{name}\" for table \"{table}\" does not exist or is not unique"
            )),
            _ => OpenDbError::InvalidConflictTarget,
        });
    }
    if matches!(target, ConflictTarget::Constraint(_)) && matching.len() > 1 {
        return Err(OpenDbError::InvalidConflictTarget);
    }
    Ok(matching)
}

/// Combine the per-row results of one VALUES statement.
pub fn merge_insert_results(results: Vec<QueryResult>) -> QueryResult {
    let mut count = 0;
    let mut returning = None;
    for result in results {
        match result {
            QueryResult::Command { tag } => count += usize::from(tag == "INSERT 0 1"),
            QueryResult::Rows {
                columns,
                column_types,
                mut rows,
                ..
            } => {
                count += rows.len();
                let (_, _, collected) =
                    returning.get_or_insert_with(|| (columns, column_types, Vec::new()));
                collected.append(&mut rows);
            }
        }
    }
    let tag = format!("INSERT 0 {count}");
    match returning {
        Some((columns, column_types, rows)) => QueryResult::Rows {
            columns,
            column_types,
            rows,
            command_tag: Some(tag),
        },
        None => QueryResult::Command { tag },
    }
}

/// ODB-SQL-23: the only source an INSERT ... SELECT can bind is a
/// row-bearing SELECT; anything else keeps PostgreSQL's 42601 wording.
fn insert_select_requires_select() -> OpenDbError {
    OpenDbError::Sql("42601: INSERT ... SELECT requires a SELECT query".to_owned())
}

/// ODB-SQL-23: resolve the table columns an INSERT ... SELECT source binds
/// to, the way PostgreSQL resolves the target list at analysis time. With
/// an explicit list every name must exist (42703) and be listed once
/// (42701), and the widths must match (42601). Without a list the first N
/// table columns are filled in order, so a shorter source is legal and the
/// trailing columns take their defaults.
fn insert_select_targets(
    table: &str,
    schema: &[ColumnDefinition],
    named_columns: Option<&[String]>,
    source_count: usize,
) -> OpenDbResult<Vec<ColumnDefinition>> {
    match named_columns {
        Some(names) => {
            if source_count > names.len() {
                return Err(OpenDbError::Sql(format!(
                    "42601: INSERT has more expressions than target columns ({source_count} expressions for {} target columns)",
                    names.len()
                )));
            }
            if source_count < names.len() {
                return Err(OpenDbError::Sql(format!(
                    "42601: INSERT has more target columns than expressions ({} target columns for {source_count} expressions)",
                    names.len()
                )));
            }
            let mut seen = std::collections::BTreeSet::new();
            let mut targets = Vec::with_capacity(names.len());
            for name in names {
                if !seen.insert(name) {
                    return Err(OpenDbError::Sql(format!(
                        "42701: column \"{name}\" specified more than once"
                    )));
                }
                let column = schema
                    .iter()
                    .find(|column| &column.name == name)
                    .ok_or_else(|| {
                        OpenDbError::Sql(format!(
                            "42703: column \"{name}\" of relation \"{table}\" does not exist"
                        ))
                    })?;
                targets.push(column.clone());
            }
            Ok(targets)
        }
        None => {
            if source_count > schema.len() {
                return Err(OpenDbError::Sql(format!(
                    "42601: INSERT has more expressions than target columns ({source_count} expressions for {} target columns)",
                    schema.len()
                )));
            }
            Ok(schema[..source_count].to_vec())
        }
    }
}

/// ODB-SQL-23: PostgreSQL's assignment cast matrix for one source column
/// type, which is wider than explicit conversion: every type gets an
/// automatic I/O assignment cast to a string target (TEXT), while a typed
/// TEXT source cannot be assigned to JSONB, because JSONB is not a string
/// category and no `pg_cast` entry exists. TIMESTAMP is reachable only as
/// an `unknown` literal, which its input function parses: neither an
/// integer nor a TEXT source has an assignment cast to it. Anything else is
/// the PostgreSQL 42804 datatype mismatch.
fn assignment_compatible(source: &ColumnType, target: &ColumnType) -> bool {
    source == target
        || *target == ColumnType::Text
        || matches!(
            (source, target),
            (ColumnType::Int64, ColumnType::Float64) | (ColumnType::Float64, ColumnType::Int64)
        )
}

/// ODB-SQL-23: the type one INSERT ... SELECT source column contributes,
/// in the three shapes PostgreSQL's assignment rules distinguish. The
/// literal forms keep the type the source query would report, because
/// PostgreSQL assigns an `unknown` literal to the target column *type*
/// and keeps a bare decimal constant `numeric` until it is stored.
#[derive(Clone, Debug, PartialEq, Eq)]
enum InsertSourceType {
    /// A text or NULL literal: PostgreSQL types it `unknown`, so the
    /// target column type supplies the input function.
    Unknown,
    /// A bare decimal constant: PostgreSQL types it `numeric`, which
    /// rounds half away from zero when it lands in BIGINT.
    Numeric,
    /// Any other expression: the type is fixed before assignment, so only
    /// an existing assignment cast is accepted.
    Typed(ColumnType),
}

impl InsertSourceType {
    /// The type of one projected source expression. Only a literal keeps
    /// PostgreSQL's pre-assignment typing.
    fn from_select_expr(expr: &crate::ast::SelectExpr) -> Self {
        use crate::ast::SelectExpr;
        match expr {
            SelectExpr::Literal(Value::Text(_) | Value::Null) => InsertSourceType::Unknown,
            SelectExpr::Literal(Value::Float64(_)) => InsertSourceType::Numeric,
            _ => InsertSourceType::Typed(expression_type(expr).unwrap_or(ColumnType::Text)),
        }
    }

    /// Whether `assignment_compatible` accepts this source for `target`.
    fn assignable_to(&self, target: &ColumnType) -> bool {
        match self {
            InsertSourceType::Unknown => true,
            InsertSourceType::Numeric => assignment_compatible(&ColumnType::Float64, target),
            InsertSourceType::Typed(source) => assignment_compatible(source, target),
        }
    }

    /// The source type named by the 42804 message. A decimal constant is
    /// named by its `f64` storage type, the closest the engine has to
    /// PostgreSQL's `numeric`.
    fn type_name(&self) -> &'static str {
        match self {
            InsertSourceType::Unknown => "unknown",
            InsertSourceType::Numeric => column_type_name(&ColumnType::Float64),
            InsertSourceType::Typed(source) => column_type_name(source),
        }
    }
}

/// PostgreSQL spelling of a column type, used by the 42804 message
/// (`column "x" is of type bigint but expression is of type text`).
fn column_type_name(column_type: &ColumnType) -> &'static str {
    match column_type {
        ColumnType::Int64 => "bigint",
        ColumnType::Text => "text",
        ColumnType::Bool => "boolean",
        ColumnType::Float64 => "double precision",
        ColumnType::Timestamp => "timestamp without time zone",
        ColumnType::Json => "jsonb",
    }
}

fn materialize_insert_values(
    table: &str,
    schema: &[ColumnDefinition],
    named_columns: &Option<Vec<String>>,
    values: Vec<Value>,
    mut materialize_default: impl FnMut(&ColumnDefinition) -> OpenDbResult<Value>,
) -> OpenDbResult<Vec<ColumnValue>> {
    match named_columns {
        None => {
            if values.len() != schema.len() {
                return Err(OpenDbError::Sql(format!(
                    "42601: expected {} values, got {}",
                    schema.len(),
                    values.len()
                )));
            }
            let mut result = Vec::with_capacity(schema.len());
            for (column, value) in schema.iter().zip(values) {
                let value = coerce_value(value, &column.data_type)?;
                if value.is_null() && !column.nullable {
                    return Err(not_null_violation(table, column));
                }
                if !value.is_null() && !value_matches_type(&value, &column.data_type) {
                    return Err(OpenDbError::InvalidInput(format!(
                        "42804: value for column {} on table {table} does not match {:?}",
                        column.name, column.data_type
                    )));
                }
                result.push(ColumnValue {
                    column: column.name.clone(),
                    value,
                });
            }
            Ok(result)
        }
        Some(names) => {
            if names.len() != values.len() {
                return Err(OpenDbError::Sql(format!(
                    "42601: INSERT column list ({} columns) does not match values ({} values)",
                    names.len(),
                    values.len()
                )));
            }
            let mut seen = std::collections::BTreeSet::new();
            for name in names {
                if !seen.insert(name.clone()) {
                    return Err(OpenDbError::Sql(format!(
                        "INSERT column {name} listed more than once"
                    )));
                }
                if !schema.iter().any(|column| &column.name == name) {
                    return Err(OpenDbError::Sql(format!(
                        "unknown column {name} on table {table}"
                    )));
                }
            }
            let provided: std::collections::BTreeMap<String, Value> =
                names.iter().cloned().zip(values).collect();

            let mut result = Vec::with_capacity(schema.len());
            for column in schema {
                let value = match provided.get(&column.name) {
                    Some(value) => {
                        let value = coerce_value(value.clone(), &column.data_type)?;
                        if value.is_null() {
                            if !column.nullable {
                                return Err(not_null_violation(table, column));
                            }
                            value
                        } else {
                            if !value_matches_type(&value, &column.data_type) {
                                return Err(OpenDbError::InvalidInput(format!(
                                    "42804: value for column {} on table {table} does not match {:?}",
                                    column.name, column.data_type
                                )));
                            }
                            value
                        }
                    }
                    None => materialize_default(column)?,
                };
                result.push(ColumnValue {
                    column: column.name.clone(),
                    value,
                });
            }
            Ok(result)
        }
    }
}

/// Storage row key of a freshly-materialized COPY row. Composite keys are
/// composed exactly as the projection does, so a COPY and a single-row INSERT
/// of the same values address the same row; a NULL key column reports
/// PostgreSQL `23502` with the offending input line as context.
fn copy_row_key(
    table: &str,
    table_state: &Table,
    column_values: &[ColumnValue],
    row_context: &str,
) -> OpenDbResult<String> {
    table_state
        .row_key(|index, _| {
            column_values
                .get(index)
                .map(|value| &value.value)
                .filter(|value| !value.is_null())
        })
        .ok_or_else(|| {
            let missing = table_state
                .primary_key_columns()
                .into_iter()
                .find(|(index, _)| match column_values.get(*index) {
                    Some(value) => value.value.is_null(),
                    None => true,
                });
            let error = match missing {
                Some((_, column)) => not_null_violation(table, column),
                None => OpenDbError::InvalidInput(format!("table {table} has no primary key")),
            };
            append_copy_context(error, row_context)
        })
}

/// Row bound applied to a COPY executed without a wire-layer binding (the
/// wire layer passes its configurable `OPENDB_COPY_MAX_ROWS`).
pub const DEFAULT_COPY_MAX_ROWS: usize = 1_000_000;

/// Reports a record whose field count does not match the target columns, using
/// PostgreSQL's wording for the two directions.
fn copy_field_count_error(
    target_columns: &[String],
    field_count: usize,
    row_context: &str,
) -> OpenDbError {
    let message = match target_columns.get(field_count) {
        Some(name) => format!("missing data for column \"{name}\""),
        None => "extra data after last expected column".to_owned(),
    };
    bad_copy_data(format!("{message}\nCONTEXT:  {row_context}"))
}

/// PostgreSQL `23505` for a primary key that already exists, or repeats inside
/// the payload. Every key column is listed with its value, so a composite
/// primary key prints the same `DETAIL` a single-row INSERT reports.
fn duplicate_key_error(
    table: &str,
    table_state: &Table,
    column_values: &[ColumnValue],
    row_context: &str,
) -> OpenDbError {
    let key_values: Vec<&Value> = table_state
        .primary_key_columns()
        .into_iter()
        .map(|(index, _)| {
            column_values
                .get(index)
                .map(|value| &value.value)
                .unwrap_or(&Value::Null)
        })
        .collect();
    let key_columns: Vec<String> = table_state
        .primary_key_columns()
        .into_iter()
        .map(|(_, column)| column.name.clone())
        .collect();
    let (columns, values) = constraint_key_text(&key_columns, &key_values);
    copy_error(
        "23505",
        format!(
            "duplicate key value violates unique constraint \"{constraint}\"\n\
             DETAIL:  Key ({columns})=({values}) already exists.\n\
             CONTEXT:  {row_context}",
            constraint = table_state.primary_key_name(table),
        ),
    )
}

/// Formats a value for a constraint `DETAIL:  Key (col)=(value)` clause the
/// way PostgreSQL prints it (booleans as `t`/`f`).
fn constraint_detail_value(value: &Value) -> String {
    match value {
        Value::Bool(true) => "t".to_owned(),
        Value::Bool(false) => "f".to_owned(),
        other => value_to_key(other),
    }
}

fn constraint_key_text(columns: &[String], values: &[&Value]) -> (String, String) {
    (
        columns.join(", "),
        values
            .iter()
            .map(|value| constraint_detail_value(value))
            .collect::<Vec<_>>()
            .join(", "),
    )
}

/// Rows one COPY has accepted so far, by row key, for the per-row secondary
/// constraint checks (name lookup, so schema order is irrelevant).
type CopyRows = std::collections::BTreeMap<String, std::collections::BTreeMap<String, Value>>;

/// Secondary UNIQUE check for one COPY row, through the predicate the INSERT
/// path applies (`has_unique_conflict`: a candidate carrying any NULL never
/// conflicts) but reported as PostgreSQL `23505` with the COPY line context.
/// Stored rows and rows earlier in the same payload both count.
fn check_copy_unique(
    table_state: &opendb_storage::row_projection::Table,
    seen_rows: &CopyRows,
    row: &std::collections::BTreeMap<String, Value>,
    row_context: &str,
) -> OpenDbResult<()> {
    use opendb_storage::commit_stream::ConstraintKind;
    for constraint in &table_state.constraints {
        let ConstraintKind::Unique { columns } = &constraint.kind else {
            continue;
        };
        let candidate: Vec<&Value> = columns
            .iter()
            .map(|column| row.get(column).unwrap_or(&Value::Null))
            .collect();
        if !has_unique_conflict(&table_state.rows, None, columns, &candidate, values_equal)
            && !has_unique_conflict(seen_rows, None, columns, &candidate, values_equal)
        {
            continue;
        }
        let (names, values) = constraint_key_text(columns, &candidate);
        return Err(copy_error(
            "23505",
            format!(
                "duplicate key value violates unique constraint \"{}\"\n\
                 DETAIL:  Key ({names})=({values}) already exists.\n\
                 CONTEXT:  {row_context}",
                constraint.name
            ),
        ));
    }
    Ok(())
}

/// Foreign-key check for one COPY row through the predicate and equality the
/// INSERT path applies (`fk_reference_matches`): any NULL child value skips the
/// check, the row being written satisfies a self-reference, and JSONB key
/// columns compare semantically. Reports PostgreSQL `23503` with the COPY line
/// context; stored rows and rows earlier in the same payload both count.
#[allow(clippy::too_many_arguments)]
fn check_copy_foreign_keys(
    projection: &RowProjection,
    table: &str,
    table_state: &opendb_storage::row_projection::Table,
    seen_rows: &CopyRows,
    row: &std::collections::BTreeMap<String, Value>,
    row_context: &str,
) -> OpenDbResult<()> {
    use opendb_storage::commit_stream::ConstraintKind;
    for constraint in &table_state.constraints {
        let ConstraintKind::ForeignKey {
            columns,
            references_table,
            references_columns,
            ..
        } = &constraint.kind
        else {
            continue;
        };
        let child: Vec<&Value> = columns
            .iter()
            .map(|column| row.get(column).unwrap_or(&Value::Null))
            .collect();
        if child.iter().any(|value| matches!(value, Value::Null)) {
            continue;
        }
        let matches_parent = |parent: &std::collections::BTreeMap<String, Value>| {
            fk_reference_matches(references_columns, &child, parent, values_equal)
        };
        let exists = if references_table == table {
            matches_parent(row)
                || table_state.rows.values().any(&matches_parent)
                || seen_rows.values().any(&matches_parent)
        } else {
            projection
                .table(references_table)
                .is_some_and(|parent| parent.rows.values().any(&matches_parent))
        };
        if !exists {
            let (names, values) = constraint_key_text(columns, &child);
            return Err(copy_error(
                "23503",
                format!(
                    "insert or update on table \"{table}\" violates foreign key constraint \"{}\"\n\
                     DETAIL:  Key ({names})=({values}) is not present in table \"{references_table}\".\n\
                     CONTEXT:  {row_context}",
                    constraint.name
                ),
            ));
        }
    }
    Ok(())
}

/// A COPY field PostgreSQL would reject, with the SQLSTATE it uses.
struct CopyFieldError {
    code: &'static str,
    message: String,
    column: String,
}

impl CopyFieldError {
    /// `CONTEXT:  COPY t, line 2, column id: "abc"`, the value truncated to 20
    /// characters the way PostgreSQL prints it.
    fn into_error(self, row_context: &str, raw: Option<&str>) -> OpenDbError {
        let shown = match raw {
            None => "null input".to_owned(),
            Some(text) if text.chars().count() > 20 => {
                format!("\"{}...\"", text.chars().take(20).collect::<String>())
            }
            Some(text) => format!("\"{text}\""),
        };
        copy_error(
            self.code,
            format!(
                "{}\nCONTEXT:  {row_context}, column {}: {shown}",
                self.message, self.column
            ),
        )
    }
}

/// Types one COPY field against its target column. COPY carries text only, so
/// every non-NULL value is parsed here with PostgreSQL's input rules:
/// surrounding whitespace is ignored by the numeric and boolean types, integer
/// overflow is `22003`, a malformed value `22P02` and a malformed timestamp
/// `22007`.
fn copy_field_value(raw: Option<&str>, column: &ColumnDefinition) -> Result<Value, CopyFieldError> {
    let Some(text) = raw else {
        return Ok(Value::Null);
    };
    let fail = |code: &'static str, message: String| CopyFieldError {
        code,
        message,
        column: column.name.clone(),
    };
    let invalid = |data_type: &str| {
        fail(
            "22P02",
            format!("invalid input syntax for type {data_type}: \"{text}\""),
        )
    };
    let trimmed = text.trim_matches(|c: char| c.is_ascii_whitespace());
    match column.data_type {
        // The decoder already refuses an embedded NUL; this keeps the typed
        // path safe on its own (`22021`, like PostgreSQL's UTF8 validation).
        ColumnType::Text => {
            if text.contains('\0') {
                Err(fail(
                    "22021",
                    "invalid byte sequence for encoding \"UTF8\": 0x00".to_owned(),
                ))
            } else {
                Ok(Value::Text(text.to_owned()))
            }
        }
        ColumnType::Int64 => trimmed.parse::<i64>().map(Value::Int64).map_err(|error| {
            use std::num::IntErrorKind::{NegOverflow, PosOverflow};
            if matches!(error.kind(), PosOverflow | NegOverflow) {
                fail(
                    "22003",
                    format!("value \"{trimmed}\" is out of range for type bigint"),
                )
            } else {
                invalid("bigint")
            }
        }),
        ColumnType::Float64 => trimmed
            .parse::<f64>()
            .map(Value::Float64)
            .map_err(|_| invalid("double precision")),
        ColumnType::Bool => parse_copy_boolean(trimmed)
            .map(Value::Bool)
            .ok_or_else(|| invalid("boolean")),
        ColumnType::Timestamp => parse_text_to_timestamp(text)
            .map(Value::Timestamp)
            .ok_or_else(|| {
                fail(
                    "22007",
                    format!("invalid input syntax for type timestamp: \"{text}\""),
                )
            }),
        ColumnType::Json => serde_json::from_str::<serde_json::Value>(text)
            .map(Value::Json)
            .map_err(|_| invalid("json")),
    }
}

/// PostgreSQL boolean input syntax (`boolin`): case-insensitive, and any unique
/// prefix of `true`, `false`, `yes`, `no` is accepted, plus `on`, `off` (from
/// `of`), `1` and `0`. The caller strips surrounding whitespace.
fn parse_copy_boolean(text: &str) -> Option<bool> {
    let lower = text.to_ascii_lowercase();
    if lower.is_empty() {
        return None;
    }
    if "true".starts_with(&lower) || "yes".starts_with(&lower) || lower == "on" || lower == "1" {
        Some(true)
    } else if "false".starts_with(&lower)
        || "no".starts_with(&lower)
        || lower == "of"
        || lower == "off"
        || lower == "0"
    {
        Some(false)
    } else {
        None
    }
}

/// Sprint 16.A: build a `QueryResult::Rows` for an INSERT-style RETURNING
/// from a single freshly-materialized row (`columns` + `column_values` are
/// aligned). For UPDATE/DELETE, see `project_returning_rows`.
fn project_returning(
    columns: &[ColumnDefinition],
    column_values: &[ColumnValue],
    spec: &crate::ast::ReturningClause,
) -> OpenDbResult<QueryResult> {
    let row: std::collections::BTreeMap<String, Value> = column_values
        .iter()
        .map(|cv| (cv.column.clone(), cv.value.clone()))
        .collect();
    let column_names = column_names_for_returning(columns, spec)?;
    let row_values: Vec<Value> = column_names
        .iter()
        .map(|name| row.get(name).cloned().unwrap_or(Value::Null))
        .collect();
    Ok(QueryResult::Rows {
        column_types: column_names
            .iter()
            .map(|name| {
                columns
                    .iter()
                    .find(|column| &column.name == name)
                    .expect("resolved RETURNING column")
                    .data_type
                    .clone()
            })
            .collect(),
        columns: column_names,
        command_tag: Some("INSERT 0 1".to_owned()),
        rows: vec![row_values],
    })
}

/// Sprint 16.B: build a `QueryResult::Rows` for UPDATE/DELETE RETURNING from
/// a vector of post-/pre-mutation row maps.
fn project_returning_rows<'a>(
    columns: &[ColumnDefinition],
    rows: impl IntoIterator<Item = impl Fn(&str) -> Option<&'a Value>>,
    spec: &crate::ast::ReturningClause,
    memory: &mut ExecutionMemory,
) -> OpenDbResult<QueryResult> {
    let column_names = column_names_for_returning(columns, spec)?;
    // The described types come from the table schema, so an empty
    // RETURNING result still advertises the column types instead of
    // falling back to TEXT.
    let column_types: Vec<ColumnType> = column_names
        .iter()
        .map(|name| {
            columns
                .iter()
                .find(|column| &column.name == name)
                .expect("resolved RETURNING column")
                .data_type
                .clone()
        })
        .collect();
    let materialized: Vec<Vec<Value>> = rows
        .into_iter()
        .map(|row| {
            memory.row(column_names.iter().filter_map(|name| row(name)))?;
            Ok(column_names
                .iter()
                .map(|name| row(name).cloned().unwrap_or(Value::Null))
                .collect())
        })
        .collect::<OpenDbResult<_>>()?;
    Ok(QueryResult::Rows {
        columns: column_names,
        column_types,
        command_tag: None,
        rows: materialized,
    })
}

fn column_names_for_returning(
    columns: &[ColumnDefinition],
    spec: &crate::ast::ReturningClause,
) -> OpenDbResult<Vec<String>> {
    match spec {
        crate::ast::ReturningClause::Star => Ok(columns.iter().map(|c| c.name.clone()).collect()),
        crate::ast::ReturningClause::Columns(names) => {
            // Drizzle qualifies RETURNING entries (`"folders"."id"`); accept
            // bare-name suffix match against the table schema.
            let mut resolved = Vec::with_capacity(names.len());
            for name in names {
                let bare = column_basename(name);
                let column = columns
                    .iter()
                    .find(|c| c.name == name.as_str() || c.name == bare);
                let Some(column) = column else {
                    return Err(OpenDbError::Sql(format!(
                        "RETURNING column {name} not in table"
                    )));
                };
                resolved.push(column.name.clone());
            }
            Ok(resolved)
        }
    }
}

/// Sprint 15.G: real wall-clock microseconds-since-epoch for `DEFAULT NOW()`
/// on omitted INSERT columns. Falls back to 0 if SystemTime panics, which is
/// only theoretical (e.g., a clock running before UNIX_EPOCH).
/// Current wall-clock microseconds since the epoch. Node code captures
/// this at BEGIN / autocommit receipt to build a unit clock (design §3.6).
pub fn now_micros() -> i64 {
    wall_clock_microseconds()
}

fn wall_clock_microseconds() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// Phase A 2026-05-22: monotonic counter for synthetic primary keys on
/// CREATE TABLE statements that declare no explicit PRIMARY KEY. The
/// counter is seeded from wall-clock microseconds on first use so two
/// processes that share a WAL file path (e.g. test + bench) don't
/// collide on the first few records.
fn next_auto_rowid() -> i64 {
    use std::sync::atomic::{AtomicI64, Ordering};
    static AUTO_ROWID: AtomicI64 = AtomicI64::new(0);
    let mut current = AUTO_ROWID.load(Ordering::Relaxed);
    if current == 0 {
        let seeded = wall_clock_microseconds();
        AUTO_ROWID
            .compare_exchange(0, seeded, Ordering::Relaxed, Ordering::Relaxed)
            .ok();
        current = AUTO_ROWID.load(Ordering::Relaxed);
    }
    AUTO_ROWID.fetch_add(1, Ordering::Relaxed);
    current
}

fn default_value_for_column(
    table: &str,
    column: &ColumnDefinition,
    now_microseconds: i64,
    auto_rowid: impl FnOnce() -> OpenDbResult<i64>,
) -> OpenDbResult<Value> {
    match &column.default {
        Some(DefaultExpr::Const(value)) => {
            if value.is_null() && !column.nullable {
                return Err(not_null_violation(table, column));
            }
            let coerced = coerce_value(value.clone(), &column.data_type)?;
            if !coerced.is_null() && !value_matches_type(&coerced, &column.data_type) {
                return Err(OpenDbError::InvalidInput(format!(
                    "42804: DEFAULT for column {} on table {table} does not match {:?}",
                    column.name, column.data_type
                )));
            }
            Ok(coerced)
        }
        Some(DefaultExpr::Now) => {
            if !matches!(column.data_type, ColumnType::Timestamp) {
                return Err(OpenDbError::InvalidInput(format!(
                    "DEFAULT NOW() requires TIMESTAMP column on {}",
                    column.name
                )));
            }
            Ok(Value::Timestamp(now_microseconds))
        }
        Some(DefaultExpr::AutoRowId) => {
            if !matches!(column.data_type, ColumnType::Int64) {
                return Err(OpenDbError::InvalidInput(format!(
                    "DEFAULT auto rowid requires INT64 column on {}",
                    column.name
                )));
            }
            auto_rowid().map(Value::Int64)
        }
        None => {
            if column.nullable {
                Ok(Value::Null)
            } else {
                Err(not_null_violation(table, column))
            }
        }
    }
}

/// Formats a value as key text, the form row keys and constraint `DETAIL`
/// clauses are built from.
fn value_to_key(value: &Value) -> String {
    match value {
        Value::Int64(value) => value.to_string(),
        Value::Text(value) => value.clone(),
        Value::Bool(value) => value.to_string(),
        Value::Float64(value) => value.to_string(),
        Value::Timestamp(value) => value.to_string(),
        Value::Json(value) => value.to_string(),
        Value::JsonKey { canonical, json } => json.as_ref().unwrap_or(canonical).clone(),
        Value::Null => "null".to_string(),
    }
}

fn value_matches_type(value: &Value, data_type: &ColumnType) -> bool {
    matches!(
        (value, data_type),
        (Value::Int64(_), ColumnType::Int64)
            | (Value::Text(_), ColumnType::Text)
            | (Value::Bool(_), ColumnType::Bool)
            | (Value::Float64(_), ColumnType::Float64)
            | (Value::Timestamp(_), ColumnType::Timestamp)
            | (Value::Json(_) | Value::JsonKey { .. }, ColumnType::Json)
            | (Value::Null, _)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse;

    struct TestAllocator;

    thread_local! {
        static LARGEST_ALLOCATION: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    }

    #[global_allocator]
    static TEST_ALLOCATOR: TestAllocator = TestAllocator;

    // The default `GlobalAlloc::realloc` also allocates through this wrapper.
    unsafe impl std::alloc::GlobalAlloc for TestAllocator {
        unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
            let _ = LARGEST_ALLOCATION.try_with(|largest| {
                if let Some(bytes) = largest.get() {
                    largest.set(Some(bytes.max(layout.size())));
                }
            });
            // SAFETY: Forward the allocator caller's layout unchanged.
            unsafe { std::alloc::System.alloc(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
            // SAFETY: The pointer was allocated by System with this layout.
            unsafe { std::alloc::System.dealloc(ptr, layout) }
        }
    }

    #[test]
    fn round5_group_key_exhaustion_precedes_allocation() {
        let mut engine = SqlEngine::default();
        let payload_bytes = 32 * 1024;
        for sql in [
            "CREATE TABLE items (id INT PRIMARY KEY, payload TEXT)".to_owned(),
            format!(
                "INSERT INTO items VALUES (1, '{}')",
                "z".repeat(payload_bytes)
            ),
        ] {
            engine.execute(parse(&sql).unwrap()).unwrap();
        }
        let statement = parse("SELECT count(*) FROM items GROUP BY payload").unwrap();
        let budget =
            ExecutionBudget::new(std::time::Instant::now() + std::time::Duration::from_secs(10));
        let mut held = budget.memory();
        held.grow(64 * 1024 * 1024 - payload_bytes - 16 * 1024)
            .unwrap();
        let mut checkpoint = SqlEngine::checkpoint(&engine.projection, engine.next_tx, 0, budget);

        LARGEST_ALLOCATION.with(|largest| largest.set(Some(0)));
        let result = checkpoint.execute(statement);
        let largest = LARGEST_ALLOCATION.with(|largest| largest.replace(None).unwrap());
        assert!(matches!(result, Err(OpenDbError::Sql(ref text)) if text.starts_with("54000:")));
        assert!(
            largest <= payload_bytes,
            "allocated {largest} bytes before returning 54000"
        );
    }

    #[test]
    fn round5_fk_delete_reserves_each_default_before_cloning() {
        use opendb_storage::row_projection::{ProjectionAllocation, ProjectionReservation};

        let mut engine = SqlEngine::default();
        let default = "x".repeat(32 * 1024);
        for sql in [
            "CREATE TABLE parent (id TEXT PRIMARY KEY)".to_owned(),
            format!("CREATE TABLE child (id INT PRIMARY KEY, parent_id TEXT DEFAULT '{default}')"),
            "ALTER TABLE child ADD CONSTRAINT parent_fk FOREIGN KEY (parent_id) REFERENCES parent (id) ON DELETE SET DEFAULT".to_owned(),
            format!("INSERT INTO parent VALUES ('old'), ('{default}')"),
            "INSERT INTO child VALUES (1, 'old'), (2, 'old')".to_owned(),
        ] {
            engine.execute(parse(&sql).unwrap()).unwrap();
        }
        let record = CommitRecord::new(
            TransactionId(10),
            LogicalTimestamp(10),
            vec![Mutation::DeleteRow {
                table: "parent".to_owned(),
                key: "old".to_owned(),
            }],
        );
        let mut projection = engine.projection.clone();
        let mut reserved_defaults = 0;
        let mut reserve =
            |allocation: ProjectionAllocation<'_>| -> OpenDbResult<ProjectionReservation> {
                if let ProjectionAllocation::ForeignKeyDependent { values, .. } = allocation {
                    for value in values {
                        assert!(matches!(value, Value::Text(text) if text == &default));
                        reserved_defaults += 1;
                        if reserved_defaults == 2 {
                            return Err(OpenDbError::Sql(
                                "54000: test budget exhausted".to_owned(),
                            ));
                        }
                    }
                }
                Ok(Box::new(()))
            };
        let result = projection.apply_with_reservations(&record, None, Some(&mut reserve));
        assert!(
            matches!(result, Err(OpenDbError::Sql(ref text)) if text.starts_with("54000:")),
            "{result:?}"
        );
        assert_eq!(reserved_defaults, 2);
        for table in ["parent", "child"] {
            assert_eq!(projection.table(table), engine.projection.table(table));
        }
    }

    #[test]
    fn round4_grouped_extrema_reserve_before_cloning() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE items (id INT PRIMARY KEY, payload TEXT)".to_owned(),
            format!("INSERT INTO items VALUES (1, '{}')", "z".repeat(32 * 1024)),
        ] {
            engine.execute(parse(&sql).unwrap()).unwrap();
        }
        let budget =
            ExecutionBudget::new(std::time::Instant::now() + std::time::Duration::from_secs(10));
        let mut held = budget.memory();
        held.grow(64 * 1024 * 1024 - 16 * 1024).unwrap();
        let mut checkpoint = SqlEngine::checkpoint(&engine.projection, engine.next_tx, 0, budget);
        for aggregate in ["min", "max"] {
            let sql =
                format!("SELECT count(*) FROM items GROUP BY id HAVING {aggregate}(payload) > 'a'");
            let result = checkpoint.execute(parse(&sql).unwrap());
            assert!(
                matches!(result, Err(OpenDbError::Sql(ref text)) if text.starts_with("54000:")),
                "{sql}: {result:?}"
            );
        }
    }

    #[test]
    fn round4_fk_cascade_reserves_each_dependent_during_collection() {
        use opendb_storage::row_projection::ProjectionAllocation;
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE parent (a INT, b TEXT, PRIMARY KEY (a,b))",
            "CREATE TABLE child (id INT PRIMARY KEY, a INT, b TEXT)",
            "ALTER TABLE child ADD CONSTRAINT parent_fk FOREIGN KEY (a,b) REFERENCES parent (a,b) ON UPDATE CASCADE",
            "INSERT INTO parent VALUES (1, 'old')",
            "INSERT INTO child VALUES (1, 1, 'old'), (2, 1, 'old'), (3, 1, 'old')",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        let key = engine
            .projection
            .table("parent")
            .unwrap()
            .rows
            .keys()
            .next()
            .unwrap();
        let record = CommitRecord::new(
            TransactionId(10),
            LogicalTimestamp(10),
            vec![Mutation::UpdateRow {
                table: "parent".to_owned(),
                key: key.clone(),
                assignments: vec![ColumnValue {
                    column: "b".to_owned(),
                    value: Value::Text("n".repeat(32 * 1024)),
                }],
            }],
        );
        let mut projection = engine.projection.clone();
        let mut dependents = 0;
        let mut reserve = |allocation: ProjectionAllocation<'_>| {
            match allocation {
                ProjectionAllocation::Table(_) | ProjectionAllocation::TableIndex(_) => {
                    panic!("the dependent budget should fail before the table is copied");
                }
                ProjectionAllocation::Row(_) | ProjectionAllocation::Values(_) => {}
                ProjectionAllocation::ForeignKeyDependent {
                    metadata_bytes,
                    values,
                } => {
                    assert!(metadata_bytes > 0);
                    assert!(
                        matches!(values.nth(1), Some(Value::Text(text)) if text.len() == 32 * 1024)
                    );
                    dependents += 1;
                    if dependents == 2 {
                        return Err(OpenDbError::Sql("54000: test budget exhausted".to_owned()));
                    }
                }
            }
            Ok(Box::new(()) as opendb_storage::row_projection::ProjectionReservation)
        };
        let result = projection.apply_with_reservations(&record, None, Some(&mut reserve));
        assert!(matches!(result, Err(OpenDbError::Sql(ref text)) if text.starts_with("54000:")));
        assert_eq!(dependents, 2);
        for table in ["parent", "child"] {
            assert_eq!(projection.table(table), engine.projection.table(table));
        }
    }

    #[test]
    fn bounded_join_rejects_intermediate_rows_with_a_small_aggregate_result() {
        let mut engine = SqlEngine::default();
        for table in ["a", "b"] {
            engine
                .execute(
                    crate::parser::parse(&format!(
                        "CREATE TABLE {table} (id INT PRIMARY KEY, matching INT)"
                    ))
                    .unwrap(),
                )
                .unwrap();
            let table = engine.projection.table(table).unwrap().clone();
            assert_eq!(table.columns.len(), 2);
        }
        for id in 0..900 {
            for table in ["a", "b"] {
                engine
                    .execute(
                        crate::parser::parse(&format!("INSERT INTO {table} VALUES ({id}, 1)"))
                            .unwrap(),
                    )
                    .unwrap();
            }
        }
        let mut checkpoint = SqlEngine::checkpoint(
            &engine.projection,
            engine.next_tx,
            0,
            ExecutionBudget::new(std::time::Instant::now() + std::time::Duration::from_secs(10)),
        );
        let statement =
            crate::parser::parse("SELECT count(*) FROM a JOIN b ON a.matching = b.matching")
                .unwrap();
        assert!(matches!(
            checkpoint.execute(statement),
            Err(OpenDbError::Sql(ref text)) if text.starts_with("54000:")
        ));
    }

    #[test]
    fn executes_create_insert_select_against_row_projection() {
        let mut engine = SqlEngine::default();
        assert_eq!(
            engine
                .execute(
                    parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse")
                )
                .expect("create"),
            QueryResult::Command {
                tag: "CREATE TABLE".to_owned()
            }
        );
        assert_eq!(
            engine
                .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
                .expect("insert"),
            QueryResult::Command {
                tag: "INSERT 0 1".to_owned()
            }
        );
        assert_eq!(
            engine
                .execute(parse("SELECT * FROM accounts").expect("parse"))
                .expect("select"),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]],
            }
        );
        assert_eq!(engine.commits().len(), 2);
    }

    #[test]
    fn select_where_primary_key_returns_matching_row_only() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
            .expect("insert 1");
        engine
            .execute(parse("INSERT INTO accounts VALUES (2, 'Grace')").expect("parse"))
            .expect("insert 2");

        assert_eq!(
            engine
                .execute(parse("SELECT * FROM accounts WHERE id = 2").expect("parse"))
                .expect("select"),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![Value::Int64(2), Value::Text("Grace".to_owned())]],
            }
        );
        assert_eq!(
            engine
                .execute(parse("SELECT * FROM accounts WHERE id = 3").expect("parse"))
                .expect("select missing"),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: Vec::new(),
            }
        );
    }

    #[test]
    fn select_where_non_primary_key_filters_via_scan() {
        // Sprint 14: WHERE on a non-PK column triggers a full-table scan
        // and returns matching rows. The legacy assertion that this should
        // fail was retired with the operator extension.
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
            .expect("insert");
        engine
            .execute(parse("INSERT INTO accounts VALUES (2, 'Grace')").expect("parse"))
            .expect("insert2");

        let result = engine
            .execute(parse("SELECT * FROM accounts WHERE name = 'Ada'").expect("parse"))
            .expect("scan");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][1], Value::Text("Ada".to_owned()));
    }

    #[test]
    fn delete_where_multi_row_filters_via_scan() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score INT)").expect("parse"),
            )
            .expect("create");
        for (id, name, score) in [(1, "a", 10), (2, "a", 20), (3, "b", 30)] {
            engine
                .execute(
                    parse(&format!("INSERT INTO t VALUES ({id}, '{name}', {score})"))
                        .expect("parse"),
                )
                .expect("insert");
        }
        let tag = engine
            .execute(parse("DELETE FROM t WHERE name = 'a'").expect("parse"))
            .expect("delete multi");
        assert_eq!(
            tag,
            QueryResult::Command {
                tag: "DELETE 2".to_owned()
            }
        );
        let rows = engine
            .execute(parse("SELECT * FROM t").expect("parse"))
            .expect("select");
        let QueryResult::Rows { rows, .. } = rows else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][1], Value::Text("b".to_owned()));
    }

    #[test]
    fn update_where_multi_row_filters_via_scan() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, status TEXT)").expect("parse"))
            .expect("create");
        for (id, status) in [(1, "pending"), (2, "pending"), (3, "done")] {
            engine
                .execute(parse(&format!("INSERT INTO t VALUES ({id}, '{status}')")).expect("parse"))
                .expect("insert");
        }
        let tag = engine
            .execute(
                parse("UPDATE t SET status = 'active' WHERE status = 'pending'").expect("parse"),
            )
            .expect("update multi");
        assert_eq!(
            tag,
            QueryResult::Command {
                tag: "UPDATE 2".to_owned()
            }
        );
    }

    #[test]
    fn select_count_star_returns_total_rows() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, label TEXT)").expect("parse"))
            .expect("create");
        for (id, label) in [(1, "a"), (2, "b"), (3, "c")] {
            engine
                .execute(parse(&format!("INSERT INTO t VALUES ({id}, '{label}')")).expect("parse"))
                .expect("insert");
        }
        let result = engine
            .execute(parse("SELECT count(*) FROM t").expect("parse"))
            .expect("count");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(columns, vec!["count".to_owned()]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Int64(3));
    }

    #[test]
    fn select_count_star_with_where_filters_before_counting() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, status TEXT)").expect("parse"))
            .expect("create");
        for (id, status) in [(1, "open"), (2, "open"), (3, "closed")] {
            engine
                .execute(parse(&format!("INSERT INTO t VALUES ({id}, '{status}')")).expect("parse"))
                .expect("insert");
        }
        let result = engine
            .execute(parse("SELECT count(*) FROM t WHERE status = 'open'").expect("parse"))
            .expect("count");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows[0][0], Value::Int64(2));
    }

    #[test]
    fn select_count_star_group_by_partitions() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, status TEXT)").expect("parse"))
            .expect("create");
        for (id, status) in [
            (1, "open"),
            (2, "open"),
            (3, "closed"),
            (4, "closed"),
            (5, "open"),
        ] {
            engine
                .execute(parse(&format!("INSERT INTO t VALUES ({id}, '{status}')")).expect("parse"))
                .expect("insert");
        }
        let result = engine
            .execute(parse("SELECT status, count(*) FROM t GROUP BY status").expect("parse"))
            .expect("count by status");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(columns, vec!["status".to_owned(), "count".to_owned()]);
        assert_eq!(rows.len(), 2);
        // Sorted by group_key_string("S{n}:open" < "S{n}:closed" lexicographic).
        // Just verify the values regardless of order.
        let mut counts = std::collections::HashMap::new();
        for row in &rows {
            let Value::Text(status) = &row[0] else {
                panic!("expected text status");
            };
            let Value::Int64(c) = &row[1] else {
                panic!("expected int count");
            };
            counts.insert(status.clone(), *c);
        }
        assert_eq!(counts.get("open"), Some(&3));
        assert_eq!(counts.get("closed"), Some(&2));
    }

    #[test]
    fn select_group_by_multi_column() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE t (id INT PRIMARY KEY, region TEXT, status TEXT)")
                    .expect("parse"),
            )
            .expect("create");
        for (id, region, status) in [
            (1, "EU", "open"),
            (2, "EU", "open"),
            (3, "EU", "closed"),
            (4, "US", "open"),
            (5, "US", "closed"),
            (6, "US", "closed"),
        ] {
            engine
                .execute(
                    parse(&format!(
                        "INSERT INTO t VALUES ({id}, '{region}', '{status}')"
                    ))
                    .expect("parse"),
                )
                .expect("insert");
        }
        let result = engine
            .execute(
                parse("SELECT region, status, count(*) FROM t GROUP BY region, status")
                    .expect("parse"),
            )
            .expect("agg");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 4);
        let mut by_key: std::collections::HashMap<(String, String), i64> =
            std::collections::HashMap::new();
        for row in &rows {
            let Value::Text(region) = &row[0] else {
                panic!()
            };
            let Value::Text(status) = &row[1] else {
                panic!()
            };
            let Value::Int64(c) = &row[2] else { panic!() };
            by_key.insert((region.clone(), status.clone()), *c);
        }
        assert_eq!(by_key.get(&("EU".to_owned(), "open".to_owned())), Some(&2));
        assert_eq!(
            by_key.get(&("EU".to_owned(), "closed".to_owned())),
            Some(&1)
        );
        assert_eq!(by_key.get(&("US".to_owned(), "open".to_owned())), Some(&1));
        assert_eq!(
            by_key.get(&("US".to_owned(), "closed".to_owned())),
            Some(&2)
        );
    }

    #[test]
    fn select_having_filters_groups_post_aggregation() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, status TEXT)").expect("parse"))
            .expect("create");
        for (id, status) in [(1, "open"), (2, "open"), (3, "open"), (4, "closed")] {
            engine
                .execute(parse(&format!("INSERT INTO t VALUES ({id}, '{status}')")).expect("parse"))
                .expect("insert");
        }
        let result = engine
            .execute(
                parse("SELECT status, count(*) FROM t GROUP BY status HAVING count(*) > 1")
                    .expect("parse"),
            )
            .expect("having");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Text("open".to_owned()));
        assert_eq!(rows[0][1], Value::Int64(3));
    }

    #[test]
    fn select_sum_max_min_avg_global() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE orders (id INT PRIMARY KEY, amount INT)").expect("parse"))
            .expect("create");
        for (id, amount) in [(1, 10), (2, 20), (3, 30), (4, 40)] {
            engine
                .execute(
                    parse(&format!("INSERT INTO orders VALUES ({id}, {amount})")).expect("parse"),
                )
                .expect("insert");
        }
        let result = engine
            .execute(
                parse("SELECT sum(amount), max(amount), min(amount), avg(amount) FROM orders")
                    .expect("parse"),
            )
            .expect("agg");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(
            columns,
            vec![
                "sum".to_owned(),
                "max".to_owned(),
                "min".to_owned(),
                "avg".to_owned()
            ]
        );
        assert_eq!(rows[0][0], Value::Int64(100));
        assert_eq!(rows[0][1], Value::Int64(40));
        assert_eq!(rows[0][2], Value::Int64(10));
        assert_eq!(rows[0][3], Value::Float64(25.0));
    }

    #[test]
    fn select_sum_group_by_with_alias() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, amount INT)")
                    .expect("parse"),
            )
            .expect("create");
        for (id, uid, amount) in [(1, 1, 10), (2, 1, 5), (3, 2, 100)] {
            engine
                .execute(
                    parse(&format!(
                        "INSERT INTO orders VALUES ({id}, {uid}, {amount})"
                    ))
                    .expect("parse"),
                )
                .expect("insert");
        }
        let result = engine
            .execute(
                parse("SELECT user_id, sum(amount) AS total FROM orders GROUP BY user_id")
                    .expect("parse"),
            )
            .expect("agg");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(columns, vec!["user_id".to_owned(), "total".to_owned()]);
        assert_eq!(rows.len(), 2);
        let mut by_uid = std::collections::HashMap::new();
        for row in &rows {
            let Value::Int64(uid) = row[0] else { panic!() };
            let Value::Int64(t) = row[1] else { panic!() };
            by_uid.insert(uid, t);
        }
        assert_eq!(by_uid.get(&1), Some(&15));
        assert_eq!(by_uid.get(&2), Some(&100));
    }

    #[test]
    fn select_count_star_on_empty_returns_zero() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY)").expect("parse"))
            .expect("create");
        let result = engine
            .execute(parse("SELECT count(*) FROM t").expect("parse"))
            .expect("count");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows, vec![vec![Value::Int64(0)]]);
    }

    #[test]
    fn select_where_in_and_is_null() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, label TEXT)").expect("parse"))
            .expect("create");
        for (id, label) in [(1, "a"), (2, "b"), (3, "c")] {
            engine
                .execute(parse(&format!("INSERT INTO t VALUES ({id}, '{label}')")).expect("parse"))
                .expect("insert");
        }
        engine
            .execute(parse("INSERT INTO t (id, label) VALUES (4, NULL)").expect("parse"))
            .expect("insert null");
        let result = engine
            .execute(parse("SELECT * FROM t WHERE id IN (1, 3)").expect("parse"))
            .expect("in");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 2);
        let null_result = engine
            .execute(parse("SELECT * FROM t WHERE label IS NULL").expect("parse"))
            .expect("is null");
        let QueryResult::Rows { rows, .. } = null_result else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Int64(4));
    }

    #[test]
    fn select_where_and_composes_predicates() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score INT)").expect("parse"),
            )
            .expect("create");
        for (id, name, score) in [(1, "a", 10), (2, "a", 20), (3, "b", 30)] {
            engine
                .execute(
                    parse(&format!("INSERT INTO t VALUES ({id}, '{name}', {score})"))
                        .expect("parse"),
                )
                .expect("insert");
        }
        let result = engine
            .execute(parse("SELECT * FROM t WHERE name = 'a' AND score > 10").expect("parse"))
            .expect("composite where");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Int64(2));
    }

    #[test]
    fn select_where_comparison_operators_filter_correctly() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, score INT)").expect("parse"))
            .expect("create");
        for (id, score) in [(1, 10), (2, 20), (3, 30), (4, 40)] {
            engine
                .execute(parse(&format!("INSERT INTO t VALUES ({id}, {score})")).expect("parse"))
                .expect("insert");
        }
        let gt = engine
            .execute(parse("SELECT * FROM t WHERE score > 20").expect("parse"))
            .expect("gt");
        let QueryResult::Rows { rows, .. } = gt else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 2);
        let neq = engine
            .execute(parse("SELECT * FROM t WHERE score != 20").expect("parse"))
            .expect("neq");
        let QueryResult::Rows { rows, .. } = neq else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 3);
    }

    #[test]
    fn select_where_text_primary_key_supports_equals_inside_literal() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE sessions (token TEXT PRIMARY KEY, name TEXT)").expect("parse"),
            )
            .expect("create");
        engine
            .execute(parse("INSERT INTO sessions VALUES ('a=b', 'Ada')").expect("parse"))
            .expect("insert");

        assert_eq!(
            engine
                .execute(parse("SELECT * FROM sessions WHERE token = 'a=b'").expect("parse"))
                .expect("select"),
            QueryResult::Rows {
                columns: vec!["token".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![
                    Value::Text("a=b".to_owned()),
                    Value::Text("Ada".to_owned())
                ]],
            }
        );
    }

    #[test]
    fn quoted_string_with_comma_executes() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO accounts VALUES (1, 'Ada, Lovelace')").expect("parse"))
            .expect("insert");

        assert_eq!(
            engine
                .execute(parse("SELECT * FROM accounts").expect("parse"))
                .expect("select"),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![
                    Value::Int64(1),
                    Value::Text("Ada, Lovelace".to_owned())
                ]],
            }
        );
    }

    #[test]
    fn failed_duplicate_key_insert_does_not_commit_or_consume_tx_id() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
            .expect("insert");

        let before_commits = engine.commits().len();
        let duplicate =
            engine.execute(parse("INSERT INTO accounts VALUES (1, 'Grace')").expect("parse"));

        assert!(duplicate.is_err());
        assert_eq!(engine.commits().len(), before_commits);

        engine
            .execute(parse("INSERT INTO accounts VALUES (2, 'Grace')").expect("parse"))
            .expect("second insert");
        let last = engine.commits().last().expect("last commit");
        assert_eq!(last.tx_id, TransactionId(3));
        assert_eq!(last.ts, LogicalTimestamp(3));
    }

    #[test]
    fn multi_row_select_order_is_deterministic() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO accounts VALUES (2, 'Grace')").expect("parse"))
            .expect("insert 2");
        engine
            .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
            .expect("insert 1");

        assert_eq!(
            engine
                .execute(parse("SELECT * FROM accounts").expect("parse"))
                .expect("select"),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![
                    vec![Value::Int64(1), Value::Text("Ada".to_owned())],
                    vec![Value::Int64(2), Value::Text("Grace".to_owned())],
                ],
            }
        );
    }

    #[test]
    fn prepared_invalid_write_does_not_mutate_or_consume_tx_id() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
            .expect("insert");

        let before_commits = engine.commits().len();
        let duplicate =
            engine.prepare(parse("INSERT INTO accounts VALUES (1, 'Grace')").expect("parse"));

        assert!(duplicate.is_err());
        assert_eq!(engine.commits().len(), before_commits);
        assert_eq!(
            engine
                .execute(parse("SELECT * FROM accounts").expect("parse"))
                .expect("select"),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]],
            }
        );

        engine
            .execute(parse("INSERT INTO accounts VALUES (2, 'Grace')").expect("parse"))
            .expect("second insert");
        let last = engine.commits().last().expect("last commit");
        assert_eq!(last.tx_id, TransactionId(3));
        assert_eq!(last.ts, LogicalTimestamp(3));
    }

    #[test]
    fn prepared_write_does_not_mutate_until_applied() {
        let mut engine = SqlEngine::default();
        let prepared_create = engine
            .prepare(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("prepare create");

        assert_eq!(engine.commits().len(), 0);
        assert!(
            engine
                .execute(parse("SELECT * FROM accounts").expect("parse"))
                .is_err()
        );

        let PreparedQuery::Write {
            record, tag, route, ..
        } = prepared_create
        else {
            panic!("create should prepare as write");
        };
        assert_eq!(tag, "CREATE TABLE");
        assert_eq!(route, RouteIntent::Root);
        engine.apply_committed(record).expect("apply create");

        assert_eq!(
            engine
                .execute(parse("SELECT * FROM accounts").expect("parse"))
                .expect("select"),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: Vec::new(),
            }
        );
    }

    #[test]
    fn from_commits_rebuilds_rows_and_next_tx() {
        let mut source = SqlEngine::default();
        source
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        source
            .execute(parse("INSERT INTO accounts VALUES (1, 'Ada')").expect("parse"))
            .expect("insert");

        let mut rebuilt = SqlEngine::from_commits(source.commits().to_vec()).expect("rebuild");

        assert_eq!(
            rebuilt
                .execute(parse("SELECT * FROM accounts").expect("parse"))
                .expect("select"),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]],
            }
        );

        rebuilt
            .execute(parse("INSERT INTO accounts VALUES (2, 'Grace')").expect("parse"))
            .expect("second insert");
        let last = rebuilt.commits().last().expect("last commit");
        assert_eq!(last.tx_id, TransactionId(3));
        assert_eq!(last.ts, LogicalTimestamp(3));
    }

    #[test]
    fn create_table_without_explicit_primary_key_auto_injects_rowid() {
        // Phase A 2026-05-22: PG accepts CREATE TABLE without PRIMARY KEY
        // (heap tables with internal ctid). The parser injects a synthetic
        // `__opendb_rowid BIGINT NOT NULL PRIMARY KEY DEFAULT auto` column
        // so the projection layer's "exactly one primary key" invariant
        // still holds, and INSERTs that omit the column get a monotonic
        // counter value from `next_auto_rowid()`.
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT, name TEXT)").expect("parse"))
            .expect("create");
        let table = engine.projection.table("accounts").expect("table created");
        assert_eq!(
            table.columns.last().expect("last col").name,
            "__opendb_rowid"
        );
        assert!(table.columns.last().expect("last col").primary_key);

        // INSERT without specifying the synthetic column succeeds; the
        // default populates __opendb_rowid.
        engine
            .execute(parse("INSERT INTO accounts (id, name) VALUES (1, 'Ada')").expect("parse"))
            .expect("insert");
        assert_eq!(engine.commits().len(), 2);
    }

    #[test]
    fn primary_key_column_drives_row_identity_even_when_not_first() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (name TEXT, id INT PRIMARY KEY)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO accounts VALUES ('Ada', 1)").expect("parse"))
            .expect("insert first");

        let duplicate =
            engine.execute(parse("INSERT INTO accounts VALUES ('Grace', 1)").expect("parse"));

        assert!(matches!(duplicate, Err(OpenDbError::DuplicateKey { .. })));
        assert_eq!(engine.commits().len(), 2);
    }

    #[test]
    fn insert_prepare_returns_primary_key_route_intent() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");

        let prepared = engine
            .prepare(parse("INSERT INTO accounts VALUES (7, 'Ada')").expect("parse"))
            .expect("prepare insert");

        assert!(matches!(
            prepared,
            PreparedQuery::Write {
                route: RouteIntent::Key { ref table, ref key },
                ..
            } if table == "accounts" && key == "accounts/7"
        ));
    }

    #[test]
    fn select_where_prepare_returns_primary_key_route_intent() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");

        let prepared = engine
            .prepare(parse("SELECT * FROM accounts WHERE id = 7").expect("parse"))
            .expect("prepare select");

        assert!(matches!(
            prepared,
            PreparedQuery::Read {
                route: RouteIntent::Key { ref table, ref key },
                ..
            } if table == "accounts" && key == "accounts/7"
        ));
    }

    #[test]
    fn composite_primary_key_selects_and_routes_by_the_full_tuple() {
        let mut engine = SqlEngine::default();
        let execute = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).expect("parse SQL"));
        execute(
            &mut engine,
            "CREATE TABLE pairs (a TEXT, b TEXT, PRIMARY KEY (b, a))",
        )
        .unwrap();
        execute(
            &mut engine,
            "INSERT INTO pairs VALUES ('x:y', 'z'), ('y', 'z:x'), ('x', 'y:z'), ('x', 'z')",
        )
        .unwrap();
        let PreparedQuery::Read { route, result, .. } = engine
            .prepare(parse("SELECT * FROM pairs WHERE a = 'x' AND b = 'y:z'").unwrap())
            .unwrap()
        else {
            panic!("expected read");
        };
        assert_eq!(
            route,
            RouteIntent::Key {
                table: "pairs".to_owned(),
                key: "pairs/3:y:z1:x".to_owned()
            }
        );
        assert!(matches!(result, QueryResult::Rows { rows, .. }
            if rows == [vec![Value::Text("x".to_owned()), Value::Text("y:z".to_owned())]]));
        let partial = engine
            .prepare(parse("SELECT * FROM pairs WHERE a = 'x'").unwrap())
            .unwrap();
        assert!(
            matches!(partial, PreparedQuery::Read { route: RouteIntent::Scan { .. },
            result: QueryResult::Rows { rows, .. }, .. } if rows.len() == 2)
        );
        let extra = execute(
            &mut engine,
            "SELECT * FROM pairs WHERE a = 'x' AND b = 'z' AND a = 'other'",
        )
        .unwrap();
        assert!(matches!(extra, QueryResult::Rows { rows, .. } if rows.is_empty()));
    }

    #[test]
    fn composite_primary_key_inserts_require_each_column_and_only_conflict_on_the_tuple() {
        let mut engine = SqlEngine::default();
        let execute = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).expect("parse SQL"));
        execute(
            &mut engine,
            "CREATE TABLE pairs (a INT, b INT, PRIMARY KEY (b, a))",
        )
        .unwrap();
        execute(&mut engine, "INSERT INTO pairs (b, a) VALUES (2, 1)").unwrap();
        let duplicate = execute(&mut engine, "INSERT INTO pairs VALUES (1, 2)").unwrap_err();
        assert!(
            matches!(duplicate, OpenDbError::DuplicateKey { constraint, detail }
            if constraint == "pairs_pkey" && detail == "Key (b, a)=(2, 1) already exists.")
        );
        assert!(matches!(
            execute(&mut engine, "INSERT INTO pairs VALUES (9, 9), (1, 2)"),
            Err(OpenDbError::DuplicateKey { .. })
        ));
        for sql in [
            "INSERT INTO pairs VALUES (NULL, 2)",
            "INSERT INTO pairs VALUES (1, NULL)",
            "INSERT INTO pairs (a) VALUES (1)",
            "INSERT INTO pairs (b) VALUES (2)",
        ] {
            assert!(
                execute(&mut engine, sql)
                    .unwrap_err()
                    .to_string()
                    .contains("NOT NULL")
            );
        }
        execute(
            &mut engine,
            "INSERT INTO pairs VALUES (1, 2), (1, 3), (2, 2) ON CONFLICT (b, a) DO NOTHING",
        )
        .unwrap();
        let result = execute(&mut engine, "SELECT * FROM pairs").unwrap();
        assert!(matches!(result, QueryResult::Rows { rows, .. } if rows.len() == 3));
    }

    #[test]
    fn composite_primary_key_updates_and_deletes_keep_the_row_index_consistent() {
        let mut engine = SqlEngine::default();
        let execute = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).expect("parse SQL"));
        execute(
            &mut engine,
            "CREATE TABLE pairs (a INT, b INT, PRIMARY KEY (a, b))",
        )
        .unwrap();
        execute(&mut engine, "INSERT INTO pairs VALUES (1, 2), (1, 3)").unwrap();
        assert!(matches!(
            execute(&mut engine, "UPDATE pairs SET b = 3 WHERE a = 1 AND b = 2"),
            Err(OpenDbError::DuplicateKey { .. })
        ));
        assert!(
            execute(
                &mut engine,
                "UPDATE pairs SET a = NULL WHERE a = 1 AND b = 2"
            )
            .is_err()
        );
        let updated = execute(
            &mut engine,
            "UPDATE pairs SET a = 4, b = 5 WHERE a = 1 AND b = 2 RETURNING *",
        )
        .unwrap();
        assert!(matches!(&updated, QueryResult::Rows { rows, .. }
            if rows.as_slice() == [vec![Value::Int64(4), Value::Int64(5)]]));
        let old = execute(&mut engine, "SELECT * FROM pairs WHERE a = 1 AND b = 2").unwrap();
        assert!(matches!(old, QueryResult::Rows { rows, .. } if rows.is_empty()));
        let deleted = execute(
            &mut engine,
            "DELETE FROM pairs WHERE b = 5 AND a = 4 RETURNING *",
        )
        .unwrap();
        assert_eq!(deleted, updated);
        execute(&mut engine, "INSERT INTO pairs VALUES (4, 5)").unwrap();
        let result = execute(&mut engine, "SELECT * FROM pairs WHERE a = 1").unwrap();
        assert!(matches!(result, QueryResult::Rows { rows, .. }
            if rows == [vec![Value::Int64(1), Value::Int64(3)]]));
    }

    #[test]
    fn composite_jsonb_keys_use_exact_numeric_equality_through_replay() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        exec(
            &mut engine,
            "CREATE TABLE documents (data JSONB, id INT, PRIMARY KEY (data, id))",
        )
        .unwrap();
        exec(
            &mut engine,
            "INSERT INTO documents VALUES ('1.00'::jsonb, 1)",
        )
        .unwrap();
        exec(
            &mut engine,
            r#"INSERT INTO documents VALUES ('{"b":[-0.0,1e1],"a":9007199254740993}'::jsonb, 1)"#,
        )
        .unwrap();

        let mut commits = engine.commits().to_vec();
        let Mutation::InsertRow { key, .. } = &mut commits[1].mutations[0] else {
            panic!("expected an INSERT");
        };
        // WAL records written before canonicalization used the JSON spelling.
        *key = "4:1.001:1".to_owned();
        commits[1].semantic_jsonb_keys = false;
        let persisted = serde_json::to_vec(&commits).unwrap();
        let mut reopened =
            SqlEngine::from_commits(serde_json::from_slice(&persisted).unwrap()).unwrap();
        for sql in [
            "INSERT INTO documents VALUES ('1.0'::jsonb, 1)",
            r#"INSERT INTO documents VALUES ('{"a":9007199254740993,"b":[0,10.0]}'::jsonb, 1)"#,
        ] {
            assert!(
                matches!(
                    exec(&mut reopened, sql),
                    Err(OpenDbError::DuplicateKey { .. })
                ),
                "{sql}"
            );
        }
        exec(
            &mut reopened,
            r#"INSERT INTO documents VALUES ('{"a":9007199254740994,"b":[0,10]}'::jsonb, 1)"#,
        )
        .unwrap();
        let found = exec(
            &mut reopened,
            "SELECT * FROM documents WHERE data = '1.00'::jsonb AND id = 1",
        )
        .unwrap();
        assert!(matches!(found, QueryResult::Rows { rows, .. } if rows.len() == 1));
    }

    #[test]
    fn composite_jsonb_primary_key_preserves_fractional_precision_on_replay() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        for sql in [
            "CREATE TABLE docs (id INT, data JSONB, PRIMARY KEY (id, data))",
            "INSERT INTO docs VALUES (1, '{\"n\":[9007199254740992.0]}'::jsonb)",
            "INSERT INTO docs VALUES (1, '{\"n\":[9007199254740993.0]}')",
        ] {
            exec(&mut engine, sql).unwrap();
        }
        let wal = serde_json::to_vec(engine.commits()).unwrap();
        let mut replayed = SqlEngine::from_commits(serde_json::from_slice(&wal).unwrap()).unwrap();
        let rows = exec(&mut replayed, "SELECT data FROM docs ORDER BY data").unwrap();
        assert!(matches!(rows, QueryResult::Rows { rows, .. }
            if rows.iter().map(|row| match &row[0] {
                Value::JsonKey { canonical, .. } => canonical.clone(),
                other => panic!("expected JSONB, got {other:?}"),
            }).collect::<Vec<_>>()
                == [r#"{"n":[9007199254740992]}"#, r#"{"n":[9007199254740993]}"#]));
        assert!(matches!(
            exec(
                &mut replayed,
                "INSERT INTO docs VALUES (1, '{\"n\":[90071992547409930e-1]}')"
            ),
            Err(OpenDbError::DuplicateKey { .. }),
        ));
    }

    #[test]
    fn jsonb_keeps_object_keys_that_match_serde_number_tokens() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE docs (id JSONB PRIMARY KEY)",
            r#"INSERT INTO docs VALUES ('{"$serde_json::private::Number":"1.0"}'::jsonb)"#,
            "INSERT INTO docs VALUES ('1.0'::jsonb)",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        let wal = serde_json::to_vec(engine.commits()).unwrap();
        let mut replayed = SqlEngine::from_commits(serde_json::from_slice(&wal).unwrap()).unwrap();
        let select = parse(
            r#"SELECT * FROM docs WHERE id = '{"$serde_json::private::Number":"1.0"}'::jsonb"#,
        )
        .unwrap();
        assert!(matches!(replayed.execute(select).unwrap(),
            QueryResult::Rows { rows, .. } if matches!(rows.as_slice(), [row]
                if matches!(row[0].as_jsonb(), Some(Jsonb::Object(_))))));
    }

    #[test]
    fn explicit_primary_key_names_share_the_relation_namespace() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        exec(
            &mut engine,
            "CREATE TABLE first (a INT, b INT, CONSTRAINT shared_key PRIMARY KEY (a,b))",
        )
        .unwrap();
        let mut replayed = SqlEngine::from_commits(engine.commits().to_vec()).unwrap();
        let create = "CREATE TABLE second (a INT, b INT, CONSTRAINT shared_key PRIMARY KEY (a,b))";
        for sql in [
            create,
            "CREATE TABLE shared_key (id INT PRIMARY KEY)",
            "CREATE INDEX shared_key ON first (b)",
            "ALTER TABLE first ADD CONSTRAINT shared_key UNIQUE (b)",
            "ALTER TABLE first RENAME TO shared_key",
        ] {
            assert!(
                matches!(exec(&mut replayed, sql), Err(OpenDbError::Sql(message))
                if message == "42P07: relation \"shared_key\" already exists"),
                "{sql}"
            );
        }
        exec(
            &mut replayed,
            "CREATE INDEX IF NOT EXISTS shared_key ON first (b)",
        )
        .unwrap();
        assert!(
            replayed
                .projection
                .table("first")
                .unwrap()
                .indexes
                .is_empty()
        );
        exec(&mut replayed, "DROP TABLE first").unwrap();
        exec(&mut replayed, create).unwrap();
    }

    #[test]
    fn table_rename_preserves_implicit_key_and_index_names_on_replay() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        for sql in [
            "CREATE TABLE a (id INT PRIMARY KEY, token INT)",
            "CREATE INDEX a_token ON a (token)",
            "CREATE TABLE b_pkey (id INT PRIMARY KEY)",
            "ALTER TABLE a RENAME TO b",
            "INSERT INTO b VALUES (1, 2)",
        ] {
            exec(&mut engine, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let mut replayed = SqlEngine::from_commits(engine.commits().to_vec()).unwrap();
        assert!(matches!(
            exec(&mut replayed, "INSERT INTO b VALUES (1, 3)"),
            Err(OpenDbError::DuplicateKey { constraint, .. }) if constraint == "a_pkey"
        ));
        assert!(matches!(
            exec(&mut replayed, "INSERT INTO b VALUES (1, 3) ON CONFLICT ON CONSTRAINT a_pkey DO NOTHING"),
            Ok(QueryResult::Command { tag }) if tag == "INSERT 0 0"
        ));
        assert!(matches!(
            exec(&mut replayed, "CREATE TABLE a_token (id INT PRIMARY KEY)"),
            Err(OpenDbError::Sql(message)) if message.starts_with("42P07:")
        ));
    }

    #[test]
    fn table_rename_preserves_the_key_name_from_a_legacy_catalog() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE original (id INT PRIMARY KEY)").unwrap())
            .unwrap();
        let mut records = engine.commits().to_vec();
        let Mutation::CreateTable { columns, .. } = &mut records[0].mutations[0] else {
            panic!("expected CREATE TABLE");
        };
        columns[0].primary_key_name = None;
        let mut replayed = SqlEngine::from_commits(records).unwrap();
        replayed
            .execute(parse("ALTER TABLE original RENAME TO renamed").unwrap())
            .unwrap();
        let replayed = SqlEngine::from_commits(replayed.commits().to_vec()).unwrap();
        let renamed = replayed.projection.table("renamed").unwrap();
        assert_eq!(renamed.primary_key_name("renamed"), "original_pkey");
    }

    #[test]
    fn implicit_primary_key_uses_the_first_available_relation_name() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        for sql in [
            "CREATE TABLE items_pkey (id INT PRIMARY KEY)",
            "CREATE INDEX items_pkey1 ON items_pkey (id)",
            "CREATE TABLE items (a INT, b INT, PRIMARY KEY (a,b))",
            "INSERT INTO items VALUES (1, 2)",
            "DROP TABLE items_pkey",
        ] {
            exec(&mut engine, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let mut replayed = SqlEngine::from_commits(engine.commits().to_vec()).unwrap();
        assert!(matches!(
            exec(&mut replayed, "INSERT INTO items VALUES (1, 2)"),
            Err(OpenDbError::DuplicateKey { constraint, .. }) if constraint == "items_pkey2"
        ));
    }

    #[test]
    fn composite_self_reference_checks_the_new_row_during_rekey() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        for sql in [
            "CREATE TABLE tree (a INT, b INT, parent_a INT, parent_b INT, PRIMARY KEY (a,b))",
            "ALTER TABLE tree ADD CONSTRAINT tree_fk FOREIGN KEY (parent_a,parent_b) REFERENCES tree (a,b) ON UPDATE NO ACTION",
            "INSERT INTO tree VALUES (1,2,1,2)",
            "UPDATE tree SET a = 3, b = 4, parent_a = 3, parent_b = 4 WHERE a = 1 AND b = 2",
        ] {
            exec(&mut engine, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let mut replayed = SqlEngine::from_commits(engine.commits().to_vec()).unwrap();
        assert!(exec(&mut replayed, "UPDATE tree SET a = 5 WHERE a = 3 AND b = 4").is_err());
        assert!(matches!(
            exec(&mut replayed, "SELECT * FROM tree WHERE a = 3 AND b = 4").unwrap(),
            QueryResult::Rows { rows, .. }
                if rows == [vec![Value::Int64(3), Value::Int64(4), Value::Int64(3), Value::Int64(4)]]
        ));
    }

    #[test]
    fn composite_parent_rekey_cascades_atomically_and_survives_replay() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        for sql in [
            "CREATE TABLE parent (a INT, b INT, PRIMARY KEY (a,b))",
            "CREATE TABLE child (a INT, b INT, PRIMARY KEY (a,b))",
            "CREATE TABLE guard_child (id INT PRIMARY KEY, a INT, b INT)",
            "ALTER TABLE child ADD CONSTRAINT parent_fk FOREIGN KEY (a,b) REFERENCES parent (a,b) ON UPDATE CASCADE",
            "ALTER TABLE guard_child ADD CONSTRAINT guard_fk FOREIGN KEY (a,b) REFERENCES child (a,b) ON UPDATE RESTRICT",
            "INSERT INTO parent VALUES (1, 2)",
            "INSERT INTO child VALUES (1, 2)",
            "INSERT INTO guard_child VALUES (1, 1, 2)",
        ] {
            exec(&mut engine, sql).unwrap();
        }
        let update = "UPDATE parent SET a = 3, b = 4 WHERE a = 1 AND b = 2";
        assert!(
            matches!(exec(&mut engine, update), Err(OpenDbError::InvalidInput(message)) if message.contains("guard_fk"))
        );
        assert!(
            matches!(exec(&mut engine, "SELECT * FROM parent").unwrap(), QueryResult::Rows { rows, .. }
            if rows == [vec![Value::Int64(1), Value::Int64(2)]])
        );
        exec(&mut engine, "DELETE FROM guard_child WHERE id = 1").unwrap();
        exec(&mut engine, update).unwrap();
        let mut replayed = SqlEngine::from_commits(engine.commits().to_vec()).unwrap();
        assert!(
            matches!(exec(&mut replayed, "SELECT * FROM child WHERE a = 3 AND b = 4").unwrap(),
            QueryResult::Rows { rows, .. } if rows == [vec![Value::Int64(3), Value::Int64(4)]])
        );
    }

    #[test]
    fn three_column_primary_key_lifecycle_constraints_fk_and_replay() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        // The whole table as sorted tuples, so the assertions below hold every
        // stored value without depending on the scan order.
        let triple_rows = |engine: &mut SqlEngine| {
            let mut rows: Vec<(i64, String, i64, String)> =
                select_rows(engine, "SELECT a, b, c, v FROM triple")
                    .into_iter()
                    .map(|row| match row.as_slice() {
                        [
                            Value::Int64(a),
                            Value::Text(b),
                            Value::Int64(c),
                            Value::Text(v),
                        ] => (*a, b.clone(), *c, v.clone()),
                        other => panic!("unexpected triple row: {other:?}"),
                    })
                    .collect();
            rows.sort();
            rows
        };
        exec(
            &mut engine,
            "CREATE TABLE triple (a INT, b TEXT, c INT, v TEXT, CONSTRAINT triple_pk PRIMARY KEY (b, a, c))",
        )
        .unwrap();
        exec(
            &mut engine,
            "INSERT INTO triple (a, b, c, v) VALUES (1, 'x', 1, 'r1'), (1, 'x', 2, 'r2'), (2, 'x', 1, 'r3')",
        )
        .unwrap();
        exec(
            &mut engine,
            "INSERT INTO triple (c, b, a, v) VALUES (4, 'y', 1, 'r4')",
        )
        .unwrap();

        let duplicate =
            exec(&mut engine, "INSERT INTO triple VALUES (1, 'x', 1, 'dup')").unwrap_err();
        assert!(
            matches!(duplicate, OpenDbError::DuplicateKey { constraint, detail }
                if constraint == "triple_pk" && detail == "Key (b, a, c)=(x, 1, 1) already exists.")
        );

        for (sql, expected_column) in [
            ("INSERT INTO triple VALUES (NULL, 'x', 1, 'bad')", "a"),
            ("INSERT INTO triple VALUES (1, NULL, 1, 'bad')", "b"),
            ("INSERT INTO triple VALUES (1, 'x', NULL, 'bad')", "c"),
            (
                "INSERT INTO triple (a, b, v) VALUES (1, 'x', 'omitted-c')",
                "c",
            ),
            ("INSERT INTO triple (a, c) VALUES (1, 1)", "b"),
            ("INSERT INTO triple (b, c) VALUES ('x', 1)", "a"),
        ] {
            let err = exec(&mut engine, sql).unwrap_err();
            assert!(
                matches!(
                    err,
                    OpenDbError::NotNullViolation { ref table, ref column }
                        if table == "triple" && column == expected_column
                ),
                "{sql}: got {err:?}"
            );
        }

        let PreparedQuery::Read { route, result, .. } = engine
            .prepare(parse("SELECT * FROM triple WHERE a = 1 AND b = 'x' AND c = 2").unwrap())
            .unwrap()
        else {
            panic!("expected read");
        };
        assert_eq!(
            route,
            RouteIntent::Key {
                table: "triple".to_owned(),
                key: "triple/1:x1:11:2".to_owned(),
            }
        );
        assert!(matches!(result, QueryResult::Rows { rows, .. }
        if rows == [vec![
            Value::Int64(1),
            Value::Text("x".to_owned()),
            Value::Int64(2),
            Value::Text("r2".to_owned()),
        ]]));
        assert!(matches!(
            engine
                .prepare(parse("SELECT * FROM triple WHERE a = 1 AND b = 'x'").unwrap())
                .unwrap(),
            PreparedQuery::Read { route: RouteIntent::Scan { .. }, result: QueryResult::Rows { rows, .. }, .. }
                if rows.len() == 2
        ));

        exec(
            &mut engine,
            "UPDATE triple SET v = 'r2-v2' WHERE a = 1 AND b = 'x' AND c = 2",
        )
        .unwrap();
        assert!(matches!(
            exec(
                &mut engine,
                "UPDATE triple SET c = 1 WHERE a = 1 AND b = 'x' AND c = 2"
            ),
            Err(OpenDbError::DuplicateKey { constraint, .. }) if constraint == "triple_pk"
        ));
        exec(
            &mut engine,
            "UPDATE triple SET c = 9 WHERE a = 1 AND b = 'x' AND c = 2",
        )
        .unwrap();
        assert!(matches!(
            exec(
                &mut engine,
                "SELECT * FROM triple WHERE a = 1 AND b = 'x' AND c = 2"
            )
            .unwrap(),
            QueryResult::Rows { rows, .. } if rows.is_empty()
        ));

        assert!(matches!(
            exec(
                &mut engine,
                "INSERT INTO triple VALUES (1, 'x', 1, 'skip'), (1, 'x', 3, 'added') ON CONFLICT (b, a, c) DO NOTHING"
            )
            .unwrap(),
            QueryResult::Command { tag } if tag == "INSERT 0 1"
        ));
        assert!(matches!(
            exec(
                &mut engine,
                "INSERT INTO triple VALUES (1, 'x', 3, 'skip') ON CONFLICT ON CONSTRAINT triple_pk DO NOTHING"
            )
            .unwrap(),
            QueryResult::Command { tag } if tag == "INSERT 0 0"
        ));
        assert!(matches!(
            exec(
                &mut engine,
                "INSERT INTO triple VALUES (1, 'x', 1, 'bad') ON CONFLICT (a, b) DO NOTHING"
            ),
            Err(OpenDbError::InvalidConflictTarget)
        ));

        exec(
            &mut engine,
            "CREATE TABLE triple_child (id INT PRIMARY KEY, ca INT, cb TEXT, cc INT)",
        )
        .unwrap();
        exec(
            &mut engine,
            "ALTER TABLE triple_child ADD CONSTRAINT child_triple_fk FOREIGN KEY (cb, ca, cc) REFERENCES triple (b, a, c) ON UPDATE CASCADE",
        )
        .unwrap();
        let fk_err = exec(
            &mut engine,
            "INSERT INTO triple_child VALUES (1, 1, 'x', 99)",
        )
        .unwrap_err();
        assert!(
            matches!(
                fk_err,
                OpenDbError::InvalidInput(ref message)
                    if message.starts_with("23503:") && message.contains("child_triple_fk")
            ),
            "got {fk_err:?}"
        );
        exec(
            &mut engine,
            "INSERT INTO triple_child VALUES (1, 1, 'x', 9)",
        )
        .unwrap();
        exec(
            &mut engine,
            "UPDATE triple SET c = 10 WHERE a = 1 AND b = 'x' AND c = 9",
        )
        .unwrap();
        assert!(matches!(
            exec(&mut engine, "SELECT ca, cb, cc FROM triple_child WHERE id = 1").unwrap(),
            QueryResult::Rows { rows, .. }
                if rows == [vec![Value::Int64(1), Value::Text("x".to_owned()), Value::Int64(10)]]
        ));
        exec(&mut engine, "DELETE FROM triple_child WHERE id = 1").unwrap();
        assert!(matches!(
            exec(
                &mut engine,
                "DELETE FROM triple WHERE a = 1 AND b = 'x' AND c = 10 RETURNING v"
            )
            .unwrap(),
            QueryResult::Rows { rows, .. } if rows == [vec![Value::Text("r2-v2".to_owned())]]
        ));

        let persisted = serde_json::to_vec(engine.commits()).unwrap();
        // Everything the records carried, including the reordered-column insert
        // (c, b, a) = (4, 'y', 1) that wrote 'r4' (a and c differ, so a swap shows)
        // and the row ON CONFLICT added:
        // a replay dropping either insertion changes the set below.
        let expected = vec![
            (1, "x".to_owned(), 1, "r1".to_owned()),
            (1, "x".to_owned(), 3, "added".to_owned()),
            (1, "y".to_owned(), 4, "r4".to_owned()),
            (2, "x".to_owned(), 1, "r3".to_owned()),
        ];
        assert_eq!(triple_rows(&mut engine), expected);
        let mut replayed =
            SqlEngine::from_commits(serde_json::from_slice(&persisted).unwrap()).unwrap();
        // The replay carries the same four rows: the reordered-column insert is
        // read back by value, not only counted.
        assert_eq!(triple_rows(&mut replayed), expected);
        assert!(matches!(
            exec(
                &mut replayed,
                "SELECT * FROM triple WHERE a = 1 AND b = 'x' AND c = 3"
            )
            .unwrap(),
            QueryResult::Rows { rows, .. }
                if rows == [vec![
                    Value::Int64(1),
                    Value::Text("x".to_owned()),
                    Value::Int64(3),
                    Value::Text("added".to_owned()),
                ]]
        ));
        assert!(matches!(
            exec(&mut replayed, "INSERT INTO triple VALUES (1, 'x', 3, 'dup')"),
            Err(OpenDbError::DuplicateKey { constraint, .. }) if constraint == "triple_pk"
        ));
        let replayed_fk_err = exec(
            &mut replayed,
            "INSERT INTO triple_child VALUES (2, 1, 'x', 10)",
        )
        .unwrap_err();
        assert!(
            matches!(
                replayed_fk_err,
                OpenDbError::InvalidInput(ref message)
                    if message.starts_with("23503:") && message.contains("child_triple_fk")
            ),
            "got {replayed_fk_err:?}"
        );
        exec(
            &mut replayed,
            "INSERT INTO triple_child VALUES (2, 1, 'x', 3)",
        )
        .unwrap();
    }

    #[test]
    fn four_column_primary_key_lifecycle_constraints_and_replay() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        // The whole table as sorted tuples: the reused four-column key is read
        // back with its values, not only counted.
        let quad_rows = |engine: &mut SqlEngine| {
            let mut rows: Vec<(i64, String, i64, bool, String)> =
                select_rows(engine, "SELECT k1, k2, k3, k4, v FROM quad")
                    .into_iter()
                    .map(|row| match row.as_slice() {
                        [
                            Value::Int64(k1),
                            Value::Text(k2),
                            Value::Int64(k3),
                            Value::Bool(k4),
                            Value::Text(v),
                        ] => (*k1, k2.clone(), *k3, *k4, v.clone()),
                        other => panic!("unexpected quad row: {other:?}"),
                    })
                    .collect();
            rows.sort();
            rows
        };
        exec(
            &mut engine,
            "CREATE TABLE quad (k1 INT, k2 TEXT, k3 INT, k4 BOOL, v TEXT, PRIMARY KEY (k1, k2, k3, k4))",
        )
        .unwrap();
        exec(
            &mut engine,
            "INSERT INTO quad VALUES (1, 'a', 10, true, 'row1'), (1, 'a', 10, false, 'row2'), (1, 'a', 11, true, 'row3')",
        )
        .unwrap();

        let duplicate = exec(
            &mut engine,
            "INSERT INTO quad VALUES (1, 'a', 10, true, 'dup')",
        )
        .unwrap_err();
        assert!(
            matches!(duplicate, OpenDbError::DuplicateKey { constraint, detail }
                if constraint == "quad_pkey" && detail == "Key (k1, k2, k3, k4)=(1, a, 10, true) already exists.")
        );

        for (sql, expected_column) in [
            ("INSERT INTO quad VALUES (NULL, 'a', 10, true, 'bad')", "k1"),
            ("INSERT INTO quad VALUES (1, NULL, 10, true, 'bad')", "k2"),
            ("INSERT INTO quad VALUES (1, 'a', NULL, true, 'bad')", "k3"),
            ("INSERT INTO quad VALUES (1, 'a', 10, NULL, 'bad')", "k4"),
            (
                "INSERT INTO quad (k1, k2, k3, v) VALUES (1, 'a', 10, 'omitted-k4')",
                "k4",
            ),
        ] {
            let err = exec(&mut engine, sql).unwrap_err();
            assert!(
                matches!(
                    err,
                    OpenDbError::NotNullViolation { ref table, ref column }
                        if table == "quad" && column == expected_column
                ),
                "{sql}: got {err:?}"
            );
        }

        let PreparedQuery::Read { route, result, .. } = engine
            .prepare(
                parse("SELECT v FROM quad WHERE k1 = 1 AND k2 = 'a' AND k3 = 10 AND k4 = false")
                    .unwrap(),
            )
            .unwrap()
        else {
            panic!("expected read");
        };
        assert_eq!(
            route,
            RouteIntent::Key {
                table: "quad".to_owned(),
                key: "quad/1:11:a2:105:false".to_owned(),
            }
        );
        assert!(matches!(result, QueryResult::Rows { rows, .. }
            if rows == [vec![Value::Text("row2".to_owned())]]));
        assert!(matches!(
            engine
                .prepare(parse("SELECT v FROM quad WHERE k1 = 1 AND k2 = 'a' AND k3 = 10").unwrap())
                .unwrap(),
            PreparedQuery::Read { route: RouteIntent::Scan { .. }, result: QueryResult::Rows { rows, .. }, .. }
                if rows.len() == 2
        ));

        exec(
            &mut engine,
            "UPDATE quad SET v = 'row2-updated' WHERE k1 = 1 AND k2 = 'a' AND k3 = 10 AND k4 = false",
        )
        .unwrap();
        assert!(matches!(
            exec(
                &mut engine,
                "UPDATE quad SET k4 = true WHERE k1 = 1 AND k2 = 'a' AND k3 = 10 AND k4 = false"
            ),
            Err(OpenDbError::DuplicateKey { constraint, .. }) if constraint == "quad_pkey"
        ));
        exec(
            &mut engine,
            "UPDATE quad SET k3 = 99 WHERE k1 = 1 AND k2 = 'a' AND k3 = 10 AND k4 = false",
        )
        .unwrap();
        assert!(matches!(
            exec(
                &mut engine,
                "INSERT INTO quad VALUES (1, 'a', 99, false, 'skip'), (1, 'a', 10, false, 'reused') ON CONFLICT (k1, k2, k3, k4) DO NOTHING"
            )
            .unwrap(),
            QueryResult::Command { tag } if tag == "INSERT 0 1"
        ));
        assert!(matches!(
            exec(
                &mut engine,
                "INSERT INTO quad VALUES (1, 'a', 99, false, 'bad') ON CONFLICT (k1, k2, k3) DO NOTHING"
            ),
            Err(OpenDbError::InvalidConflictTarget)
        ));
        assert!(matches!(
            exec(
                &mut engine,
                "DELETE FROM quad WHERE k1 = 1 AND k2 = 'a' AND k3 = 11 AND k4 = true RETURNING v"
            )
            .unwrap(),
            QueryResult::Rows { rows, .. } if rows == [vec![Value::Text("row3".to_owned())]]
        ));

        let persisted = serde_json::to_vec(engine.commits()).unwrap();
        // Every row the records carried: (1, 'a', 10, false) is the key the
        // rekey freed and the ON CONFLICT insert then filled with 'reused', so
        // a replay losing that insert changes the set below.
        let expected = vec![
            (1, "a".to_owned(), 10, false, "reused".to_owned()),
            (1, "a".to_owned(), 10, true, "row1".to_owned()),
            (1, "a".to_owned(), 99, false, "row2-updated".to_owned()),
        ];
        assert_eq!(quad_rows(&mut engine), expected);
        let mut replayed =
            SqlEngine::from_commits(serde_json::from_slice(&persisted).unwrap()).unwrap();
        // The reused four-column key survives the replay with its value.
        assert_eq!(quad_rows(&mut replayed), expected);
        assert!(matches!(
            exec(
                &mut replayed,
                "SELECT v FROM quad WHERE k1 = 1 AND k2 = 'a' AND k3 = 99 AND k4 = false"
            )
            .unwrap(),
            QueryResult::Rows { rows, .. } if rows == [vec![Value::Text("row2-updated".to_owned())]]
        ));
        assert!(matches!(
            exec(
                &mut replayed,
                "SELECT v FROM quad WHERE k1 = 1 AND k2 = 'a' AND k3 = 11 AND k4 = true"
            )
            .unwrap(),
            QueryResult::Rows { rows, .. } if rows.is_empty()
        ));
        assert!(matches!(
            exec(
                &mut replayed,
                "INSERT INTO quad VALUES (1, 'a', 99, false, 'dup')"
            ),
            Err(OpenDbError::DuplicateKey { constraint, .. }) if constraint == "quad_pkey"
        ));
    }

    #[test]
    fn single_jsonb_primary_key_and_conflict_use_numeric_equality() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        exec(&mut engine, "CREATE TABLE documents (id JSONB PRIMARY KEY)").unwrap();
        exec(&mut engine, "INSERT INTO documents VALUES ('1.0'::jsonb)").unwrap();
        assert!(matches!(
            exec(&mut engine, "INSERT INTO documents VALUES ('1.00'::jsonb)"),
            Err(OpenDbError::DuplicateKey { .. })
        ));
        assert!(matches!(
            exec(&mut engine, "INSERT INTO documents VALUES ('1'::jsonb) ON CONFLICT (id) DO NOTHING"),
            Ok(QueryResult::Command { tag }) if tag == "INSERT 0 0"
        ));
        exec(&mut engine, "INSERT INTO documents VALUES ('2'::jsonb)").unwrap();
    }

    #[test]
    fn legacy_jsonb_primary_keys_remain_addressable_after_replay() {
        let mut legacy = SqlEngine::default();
        legacy
            .execute(parse("CREATE TABLE documents (id JSONB PRIMARY KEY)").unwrap())
            .unwrap();
        let mut records = legacy.commits().to_vec();
        for (index, key) in ["1", "1.0"].into_iter().enumerate() {
            let tx = index as u64 + 2;
            let mut record = CommitRecord::new(
                TransactionId(tx),
                LogicalTimestamp(tx),
                vec![Mutation::InsertRow {
                    table: "documents".to_owned(),
                    key: key.to_owned(),
                    values: vec![ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Json(serde_json::from_str(key).unwrap()),
                    }],
                }],
            );
            record.semantic_jsonb_keys = false;
            records.push(record);
        }
        let mut reopened = SqlEngine::from_commits(records).unwrap();
        let select = parse("SELECT * FROM documents WHERE id = '1.00'::jsonb").unwrap();
        assert!(matches!(
            reopened.execute(select.clone()),
            Ok(QueryResult::Rows { rows, .. }) if rows.len() == 2
        ));
        let insert =
            parse("INSERT INTO documents VALUES ('1.00'::jsonb) ON CONFLICT DO NOTHING").unwrap();
        assert!(matches!(
            reopened.execute(insert),
            Ok(QueryResult::Command { tag }) if tag == "INSERT 0 0"
        ));
        reopened
            .execute(parse("DELETE FROM documents WHERE id = '1.00'::jsonb").unwrap())
            .unwrap();
        let mut reopened = SqlEngine::from_commits(reopened.commits().to_vec()).unwrap();
        assert!(matches!(
            reopened.execute(select),
            Ok(QueryResult::Rows { rows, .. }) if rows.is_empty()
        ));
    }

    #[test]
    fn jsonb_foreign_keys_use_numeric_equality_in_both_directions() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        for sql in [
            "CREATE TABLE parent (id JSONB PRIMARY KEY)",
            "CREATE TABLE child (id INT PRIMARY KEY, parent_id JSONB)",
            "ALTER TABLE child ADD CONSTRAINT parent_fk FOREIGN KEY (parent_id) REFERENCES parent (id) ON DELETE CASCADE",
            "INSERT INTO parent VALUES ('1.0'::jsonb)",
            "INSERT INTO child VALUES (1, '1.00'::jsonb), (2, '1'::jsonb)",
        ] {
            exec(&mut engine, sql).unwrap();
        }
        let mut reopened = SqlEngine::from_commits(engine.commits().to_vec()).unwrap();
        exec(&mut reopened, "DELETE FROM parent WHERE id = '1'::jsonb").unwrap();
        assert!(matches!(
            exec(&mut reopened, "SELECT * FROM child"),
            Ok(QueryResult::Rows { rows, .. }) if rows.is_empty()
        ));
    }

    #[test]
    fn jsonb_groups_equal_numeric_spellings_and_orders_by_numeric_value() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        exec(
            &mut engine,
            "CREATE TABLE documents (id INT PRIMARY KEY, data JSONB)",
        )
        .unwrap();
        exec(&mut engine, "INSERT INTO documents VALUES (1, '10'::jsonb), (2, '2'::jsonb), (3, '2.00'::jsonb), (4, '2.0'::jsonb)").unwrap();
        assert!(matches!(
            exec(&mut engine, "SELECT COUNT(*) FROM documents GROUP BY data"),
            Ok(QueryResult::Rows { rows, .. }) if rows.len() == 2
                && rows.contains(&vec![Value::Int64(3)]) && rows.contains(&vec![Value::Int64(1)])
        ));
        assert!(matches!(
            exec(&mut engine, "SELECT id, data FROM documents ORDER BY data"),
            Ok(QueryResult::Rows { rows, .. }) if rows.len() == 4 && rows[3][0] == Value::Int64(1)
        ));
    }

    #[test]
    fn targeted_conflict_skips_only_a_matching_unique_constraint() {
        let mut engine = SqlEngine::default();
        let exec = |engine: &mut SqlEngine, sql| engine.execute(parse(sql).unwrap());
        for sql in [
            "CREATE TABLE pairs (a INT, b INT, label TEXT, PRIMARY KEY (a,b))",
            "ALTER TABLE pairs ADD CONSTRAINT unique_label UNIQUE (label)",
            "INSERT INTO pairs VALUES (1, 2, 'kept')",
        ] {
            exec(&mut engine, sql).unwrap();
        }
        let wrong = exec(
            &mut engine,
            "INSERT INTO pairs VALUES (2, 3, 'kept') ON CONFLICT (a,b) DO NOTHING",
        );
        assert!(
            matches!(wrong, Err(OpenDbError::DuplicateKey { constraint, .. }) if constraint == "unique_label")
        );
        let matched = exec(
            &mut engine,
            "INSERT INTO pairs VALUES (1, 2, 'kept') ON CONFLICT (label) DO NOTHING",
        )
        .unwrap();
        assert!(matches!(matched, QueryResult::Command { tag } if tag == "INSERT 0 0"));
    }

    #[test]
    fn create_table_prepare_returns_root_route_intent() {
        let engine = SqlEngine::default();

        let prepared = engine
            .prepare(parse("CREATE TABLE accounts (id INT PRIMARY KEY)").expect("parse"))
            .expect("prepare create");

        assert!(matches!(
            prepared,
            PreparedQuery::Write {
                route: RouteIntent::Root,
                ..
            }
        ));
    }

    #[test]
    fn select_scan_prepare_returns_scan_route_intent() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");

        let prepared = engine
            .prepare(parse("SELECT * FROM accounts").expect("parse"))
            .expect("prepare scan");

        assert!(matches!(
            prepared,
            PreparedQuery::Read {
                route: RouteIntent::Scan { ref table },
                ..
            } if table == "accounts"
        ));
    }

    #[test]
    fn insert_values_must_match_declared_column_types() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");

        let invalid_id =
            engine.execute(parse("INSERT INTO accounts VALUES ('one', 'Ada')").expect("parse"));
        let invalid_name =
            engine.execute(parse("INSERT INTO accounts VALUES (1, 42)").expect("parse"));

        assert!(matches!(invalid_id, Err(OpenDbError::InvalidInput(_))));
        assert!(matches!(invalid_name, Err(OpenDbError::InvalidInput(_))));
        assert_eq!(engine.commits().len(), 1);
    }

    #[test]
    fn named_insert_applies_const_default_for_missing_column() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE t (id INT PRIMARY KEY, status TEXT DEFAULT 'completed')")
                    .expect("parse"),
            )
            .expect("create");
        engine
            .execute(parse("INSERT INTO t (id) VALUES (1)").expect("parse"))
            .expect("insert");

        let result = engine
            .execute(parse("SELECT * FROM t").expect("parse"))
            .expect("select");
        assert_eq!(
            result,
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "status".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![Value::Int64(1), Value::Text("completed".to_owned())]],
            }
        );
    }

    #[test]
    fn named_insert_applies_default_now_as_wall_clock_timestamp() {
        // Sprint 15.G: DEFAULT NOW() now resolves to a real wall-clock
        // microseconds-since-epoch (was previously the tx counter, which
        // showed up as 1970-01-01 in client outputs). Assert the value is
        // within a reasonable window of "right now".
        let before_micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(0);
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse(
                    "CREATE TABLE t (id INT PRIMARY KEY, created_at TIMESTAMP NOT NULL DEFAULT NOW())",
                )
                .expect("parse"),
            )
            .expect("create");
        engine
            .execute(parse("INSERT INTO t (id) VALUES (1)").expect("parse"))
            .expect("insert");
        let after_micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(0);

        let last = engine.commits().last().expect("commit");
        let Mutation::InsertRow { values, .. } = &last.mutations[0] else {
            panic!("expected InsertRow");
        };
        let created_at = values
            .iter()
            .find(|cv| cv.column == "created_at")
            .expect("created_at column");
        let Value::Timestamp(t) = created_at.value else {
            panic!("expected Timestamp value, got {:?}", created_at.value);
        };
        assert!(
            t >= before_micros && t <= after_micros,
            "DEFAULT NOW() value {t} not in [{before_micros}, {after_micros}]"
        );
    }

    #[test]
    fn captured_clock_drives_now_and_default_now_deterministically() {
        // Design §3.6: the clock captured at BEGIN / autocommit receipt is
        // used throughout execution and replay.
        let clock = 1_700_000_000_000_000i64;
        let mut engine = SqlEngine::default();
        engine
            .execute_at(
                parse("CREATE TABLE t (id INT PRIMARY KEY, created_at TIMESTAMP NOT NULL DEFAULT NOW())")
                    .expect("parse"),
                clock,
            )
            .expect("create");
        engine
            .execute_at(
                parse("INSERT INTO t (id) VALUES (1)").expect("parse"),
                clock,
            )
            .expect("insert");

        let last = engine.commits().last().expect("commit");
        let Mutation::InsertRow { values, .. } = &last.mutations[0] else {
            panic!("expected InsertRow");
        };
        let created_at = values
            .iter()
            .find(|cv| cv.column == "created_at")
            .expect("created_at column");
        assert_eq!(created_at.value, Value::Timestamp(clock));

        let result = engine
            .execute_at(parse("SELECT now()").expect("parse"), clock)
            .expect("select now");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected rows, got {result:?}");
        };
        assert_eq!(rows, vec![vec![Value::Timestamp(clock)]]);

        // Replay on a fresh engine against the same captured clock
        // reproduces the identical timestamp (the follower COMMIT path).
        let mut replayed = SqlEngine::from_commits(engine.commits().to_vec()).expect("replay");
        let replay_result = replayed
            .execute_at(parse("SELECT CURRENT_TIMESTAMP").expect("parse"), clock)
            .expect("replay current_timestamp");
        let QueryResult::Rows { rows, .. } = replay_result else {
            panic!("expected rows");
        };
        assert_eq!(rows, vec![vec![Value::Timestamp(clock)]]);
    }

    #[test]
    fn captured_clock_drives_generate_series_and_insert_select_deterministically() {
        // Design §3.6 + ODB-SQL-23: generate_series projections/predicates
        // and INSERT ... SELECT defaults/expressions must all use the captured
        // transaction/unit clock rather than the wall clock.
        let clock = 1_700_000_000_000_000i64;
        let mut engine = SqlEngine::default();
        engine
            .execute_at(
                parse(
                    "CREATE TABLE t (id INT PRIMARY KEY, created_at TIMESTAMP NOT NULL DEFAULT NOW())",
                )
                .expect("parse"),
                clock,
            )
            .expect("create");

        let series = engine
            .execute_at(
                crate::parser::parse_at(
                    "SELECT g, now(), CURRENT_TIMESTAMP FROM generate_series(1, 2) AS g WHERE g = 1",
                    clock,
                )
                .expect("parse series"),
                clock,
            )
            .expect("select series");
        let QueryResult::Rows { rows, .. } = series else {
            panic!("expected rows, got {series:?}");
        };
        assert_eq!(
            rows,
            vec![vec![
                Value::Int64(1),
                Value::Timestamp(clock),
                Value::Timestamp(clock),
            ]]
        );

        // Omitted DEFAULT NOW() in INSERT ... SELECT uses the captured clock.
        engine
            .execute_at(
                crate::parser::parse_at(
                    "INSERT INTO t (id) SELECT g FROM generate_series(1, 2) AS g",
                    clock,
                )
                .expect("parse insert select default"),
                clock,
            )
            .expect("insert select default");

        // Explicit now() in INSERT ... SELECT projection uses the captured clock.
        engine
            .execute_at(
                crate::parser::parse_at(
                    "INSERT INTO t (id, created_at) SELECT g, now() FROM generate_series(3, 4) AS g",
                    clock,
                )
                .expect("parse insert select now"),
                clock,
            )
            .expect("insert select now");

        let selected = engine
            .execute_at(
                parse("SELECT id, created_at FROM t ORDER BY id").expect("parse"),
                clock,
            )
            .expect("select rows");
        let QueryResult::Rows { rows, .. } = selected else {
            panic!("expected rows");
        };
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1), Value::Timestamp(clock)],
                vec![Value::Int64(2), Value::Timestamp(clock)],
                vec![Value::Int64(3), Value::Timestamp(clock)],
                vec![Value::Int64(4), Value::Timestamp(clock)],
            ]
        );
    }

    #[test]
    fn named_insert_rejects_missing_not_null_column_without_default() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT NOT NULL)").expect("parse"),
            )
            .expect("create");

        let result = engine.execute(parse("INSERT INTO t (id) VALUES (1)").expect("parse"));
        assert!(matches!(result, Err(OpenDbError::NotNullViolation { .. })));
    }

    #[test]
    fn named_insert_rejects_unknown_column() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY)").expect("parse"))
            .expect("create");

        let result =
            engine.execute(parse("INSERT INTO t (id, surprise) VALUES (1, 'x')").expect("parse"));
        assert!(matches!(result, Err(OpenDbError::Sql(_))));
    }

    #[test]
    fn positional_insert_rejects_null_into_not_null_column() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT NOT NULL)").expect("parse"),
            )
            .expect("create");

        let result = engine.execute(parse("INSERT INTO t VALUES (1, NULL)").expect("parse"));
        assert!(matches!(result, Err(OpenDbError::NotNullViolation { .. })));
    }

    #[test]
    fn named_insert_coerces_text_literal_into_jsonb_value() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse(
                    "CREATE TABLE t (id INT PRIMARY KEY, data JSONB NOT NULL DEFAULT '{}'::jsonb)",
                )
                .expect("parse"),
            )
            .expect("create");
        engine
            .execute(
                parse("INSERT INTO t (id, data) VALUES (1, '{\"k\":\"v\"}'::jsonb)")
                    .expect("parse"),
            )
            .expect("insert");
        engine
            .execute(parse("INSERT INTO t (id) VALUES (2)").expect("parse"))
            .expect("insert default");

        let last_two = &engine.commits()[engine.commits().len() - 2..];
        let first_insert = &last_two[0];
        let second_insert = &last_two[1];
        let Mutation::InsertRow { values, .. } = &first_insert.mutations[0] else {
            panic!("expected InsertRow");
        };
        let data = values.iter().find(|cv| cv.column == "data").expect("data");
        match &data.value {
            Value::Json(value) => assert_eq!(value, &serde_json::json!({"k":"v"})),
            other => panic!("expected Json, got {other:?}"),
        }
        let Mutation::InsertRow { values: vals2, .. } = &second_insert.mutations[0] else {
            panic!("expected InsertRow");
        };
        let data2 = vals2.iter().find(|cv| cv.column == "data").expect("data");
        match &data2.value {
            Value::Json(value) => assert_eq!(value, &serde_json::json!({})),
            other => panic!("expected Json default, got {other:?}"),
        }
    }

    #[test]
    fn named_insert_rejects_invalid_jsonb_literal() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, data JSONB)").expect("parse"))
            .expect("create");

        let result = engine.execute(
            parse("INSERT INTO t (id, data) VALUES (1, '{not json}'::jsonb)").expect("parse"),
        );
        match result {
            Err(OpenDbError::Sql(message)) => {
                assert!(
                    message.starts_with("22P02:"),
                    "unexpected message: {message}"
                )
            }
            other => panic!("expected 22P02 Sql error, got {other:?}"),
        }
    }

    #[test]
    fn jsonb_concat_merges_objects_with_right_hand_keys_winning() {
        let result = jsonb_concat_values(
            &Value::Json(serde_json::json!({"a": 1, "b": 1})),
            &Value::Json(serde_json::json!({"b": 2, "c": 3})),
        )
        .expect("concat");
        assert_eq!(
            result,
            Value::Json(serde_json::json!({"a": 1, "b": 2, "c": 3}))
        );
    }

    #[test]
    fn jsonb_concat_concatenates_arrays_and_appends_or_prepends_scalars() {
        let concat = |left: serde_json::Value, right: Value| {
            jsonb_concat_values(&Value::Json(left), &right).expect("concat")
        };
        assert_eq!(
            concat(
                serde_json::json!([1, 2]),
                Value::Json(serde_json::json!([3]))
            ),
            Value::Json(serde_json::json!([1, 2, 3]))
        );
        assert_eq!(
            concat(serde_json::json!([1, 2]), Value::Json(serde_json::json!(3))),
            Value::Json(serde_json::json!([1, 2, 3]))
        );
        assert_eq!(
            concat(serde_json::json!(3), Value::Json(serde_json::json!([1, 2]))),
            Value::Json(serde_json::json!([3, 1, 2]))
        );
    }

    #[test]
    fn jsonb_concat_wraps_remaining_pairs_into_an_array() {
        let concat = |left: serde_json::Value, right: serde_json::Value| {
            jsonb_concat_values(&Value::Json(left), &Value::Json(right)).expect("concat")
        };
        // object || scalar wraps both operands, in order.
        assert_eq!(
            concat(serde_json::json!({"a": 1}), serde_json::json!(2)),
            Value::Json(serde_json::json!([{"a": 1}, 2]))
        );
        assert_eq!(
            concat(serde_json::json!(2), serde_json::json!({"a": 1})),
            Value::Json(serde_json::json!([2, {"a": 1}]))
        );
        // scalar || scalar also wraps.
        assert_eq!(
            concat(serde_json::json!(1), serde_json::json!(2)),
            Value::Json(serde_json::json!([1, 2]))
        );
        // object || array prepends the object as one element; array ||
        // object appends it as one element.
        assert_eq!(
            concat(serde_json::json!({"a": 1}), serde_json::json!([1, 2])),
            Value::Json(serde_json::json!([{"a": 1}, 1, 2]))
        );
        assert_eq!(
            concat(serde_json::json!([1, 2]), serde_json::json!({"a": 1})),
            Value::Json(serde_json::json!([1, 2, {"a": 1}]))
        );
    }

    #[test]
    fn jsonb_concat_propagates_null() {
        let object = Value::Json(serde_json::json!({"a": 1}));
        assert_eq!(
            jsonb_concat_values(&Value::Null, &object).expect("concat"),
            Value::Null
        );
        assert_eq!(
            jsonb_concat_values(&object, &Value::Null).expect("concat"),
            Value::Null
        );
        assert_eq!(
            jsonb_concat_values(&Value::Null, &Value::Null).expect("concat"),
            Value::Null
        );
    }

    #[test]
    fn jsonb_build_object_builds_pairs_of_mixed_types() {
        let result = jsonb_build_object_values(&[
            Value::Text("int".to_owned()),
            Value::Int64(1),
            Value::Text("text".to_owned()),
            Value::Text("x".to_owned()),
            Value::Text("flag".to_owned()),
            Value::Bool(true),
            Value::Text("ratio".to_owned()),
            Value::Float64(1.5),
            Value::Text("nothing".to_owned()),
            Value::Null,
            Value::Text("nested".to_owned()),
            Value::Text("{\"k\":1}".to_owned()),
            Value::Text("list".to_owned()),
            Value::Json(serde_json::json!([1, 2])),
        ])
        .expect("build_object");
        assert_eq!(
            result,
            Value::Json(serde_json::json!({
                "int": 1,
                "text": "x",
                "flag": true,
                "ratio": 1.5,
                "nothing": null,
                // A text value is a JSON string, never re-parsed as JSON.
                "nested": "{\"k\":1}",
                "list": [1, 2],
            }))
        );
    }

    #[test]
    fn jsonb_build_object_empty_and_duplicate_keys() {
        assert_eq!(
            jsonb_build_object_values(&[]).expect("build_object"),
            Value::Json(serde_json::json!({}))
        );
        // Later duplicate keys win, as in PostgreSQL.
        assert_eq!(
            jsonb_build_object_values(&[
                Value::Text("a".to_owned()),
                Value::Int64(1),
                Value::Text("a".to_owned()),
                Value::Int64(2),
            ])
            .expect("build_object"),
            Value::Json(serde_json::json!({"a": 2}))
        );
        // Non-text keys are converted to their text form.
        assert_eq!(
            jsonb_build_object_values(&[Value::Int64(1), Value::Text("x".to_owned())])
                .expect("build_object"),
            Value::Json(serde_json::json!({"1": "x"}))
        );
    }

    #[test]
    fn jsonb_build_object_rejects_odd_argument_count() {
        let result = jsonb_build_object_values(&[
            Value::Text("a".to_owned()),
            Value::Int64(1),
            Value::Text("b".to_owned()),
        ]);
        match result {
            Err(OpenDbError::InvalidInput(message)) => {
                assert_eq!(
                    message,
                    "argument list must have even number of elements\nHINT:  The arguments of jsonb_build_object() must consist of alternating keys and values."
                )
            }
            other => panic!("expected InvalidInput, got {other:?}"),
        }
    }

    #[test]
    fn jsonb_build_object_rejects_null_key() {
        let result = jsonb_build_object_values(&[Value::Null, Value::Int64(1)]);
        match result {
            Err(OpenDbError::InvalidInput(message)) => {
                assert_eq!(message, "argument 1: key must not be null")
            }
            other => panic!("expected InvalidInput, got {other:?}"),
        }
        let result = jsonb_build_object_values(&[
            Value::Text("a".to_owned()),
            Value::Int64(1),
            Value::Null,
            Value::Int64(2),
        ]);
        match result {
            Err(OpenDbError::InvalidInput(message)) => {
                assert_eq!(message, "argument 3: key must not be null")
            }
            other => panic!("expected InvalidInput, got {other:?}"),
        }
    }

    #[test]
    fn jsonb_concat_and_build_object_end_to_end_sql() {
        let mut engine = SqlEngine::default();
        let select_one = |engine: &mut SqlEngine, sql: &str| {
            let result = engine.execute(parse(sql).expect("parse")).expect("execute");
            let QueryResult::Rows { rows, .. } = result else {
                panic!("expected Rows for {sql}");
            };
            rows[0][0].clone()
        };
        // Object merge through SQL, right-hand keys winning.
        assert_eq!(
            select_one(
                &mut engine,
                r#"SELECT '{"a": 1, "b": 1}'::jsonb || '{"b": 2, "c": 3}'::jsonb"#,
            ),
            Value::Json(serde_json::json!({"a": 1, "b": 2, "c": 3}))
        );
        // Chained concatenation folds left: ([1,2] || [3]) || 4.
        assert_eq!(
            select_one(
                &mut engine,
                r#"SELECT '[1, 2]'::jsonb || '[3]'::jsonb || 4"#
            ),
            Value::Json(serde_json::json!([1, 2, 3, 4]))
        );
        // jsonb_build_object through SQL; a NULL value becomes JSON null.
        assert_eq!(
            select_one(
                &mut engine,
                "SELECT jsonb_build_object('a', 1, 'b', 'x', 'c', NULL)",
            ),
            Value::Json(serde_json::json!({"a": 1, "b": "x", "c": null}))
        );
        // NULL propagation through SQL.
        assert_eq!(
            select_one(&mut engine, r#"SELECT NULL::jsonb || '{"a": 1}'::jsonb"#),
            Value::Null
        );
        // PostgreSQL error messages surface through SQL execution.
        let odd = engine.execute(parse("SELECT jsonb_build_object('a')").expect("parse"));
        match odd {
            Err(OpenDbError::InvalidInput(message)) => {
                assert_eq!(
                    message,
                    "argument list must have even number of elements\nHINT:  The arguments of jsonb_build_object() must consist of alternating keys and values."
                )
            }
            other => panic!("expected InvalidInput, got {other:?}"),
        }
        let null_key = engine.execute(parse("SELECT jsonb_build_object(NULL, 1)").expect("parse"));
        match null_key {
            Err(OpenDbError::InvalidInput(message)) => {
                assert_eq!(message, "argument 1: key must not be null")
            }
            other => panic!("expected InvalidInput, got {other:?}"),
        }
        // End to end through a JSONB column: build_object || object in INSERT.
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, data JSONB)").expect("parse"))
            .expect("create");
        engine
            .execute(
                parse(
                    r#"INSERT INTO t (id, data) VALUES (1, jsonb_build_object('a', 1) || '{"b": 2}'::jsonb)"#,
                )
                .expect("parse"),
            )
            .expect("insert");
        let result = engine
            .execute(parse("SELECT * FROM t").expect("parse"))
            .expect("select");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        let data_index = columns
            .iter()
            .position(|name| name == "data")
            .expect("data column");
        assert_eq!(
            rows[0][data_index],
            Value::Json(serde_json::json!({"a": 1, "b": 2}))
        );
    }

    #[test]
    fn concat_type_gate_text_number_and_mixed_sql() {
        let mut engine = SqlEngine::default();
        let select_one = |engine: &mut SqlEngine, sql: &str| {
            let result = engine.execute(parse(sql).expect("parse")).expect("execute");
            let QueryResult::Rows { rows, .. } = result else {
                panic!("expected Rows for {sql}");
            };
            rows[0][0].clone()
        };
        let select_err = |engine: &mut SqlEngine, sql: &str| {
            engine
                .execute(parse(sql).expect("parse"))
                .err()
                .unwrap_or_else(|| panic!("expected error for {sql}"))
        };
        // Text concatenation keeps PostgreSQL text semantics.
        assert_eq!(
            select_one(&mut engine, "SELECT 'a' || 'b'"),
            Value::Text("ab".to_owned())
        );
        assert_eq!(
            select_one(&mut engine, "SELECT 'a' || 1"),
            Value::Text("a1".to_owned())
        );
        assert_eq!(
            select_one(&mut engine, "SELECT 1 || 'a'"),
            Value::Text("1a".to_owned())
        );
        // Two integers have no `||` operator in PostgreSQL (42883).
        match select_err(&mut engine, "SELECT 1 || 2") {
            OpenDbError::Sql(message) => {
                assert!(message.starts_with("42883:"), "unexpected: {message}");
                assert!(message.contains("operator does not exist: integer || integer"));
            }
            other => panic!("expected 42883 Sql error, got {other:?}"),
        }
        // jsonb || text casts the text literal to jsonb: invalid JSON
        // text is 22P02, valid JSON text appends as that JSON value.
        match select_err(&mut engine, r#"SELECT '{"a": 1}'::jsonb || 'x'"#) {
            OpenDbError::Sql(message) => assert!(message.starts_with("22P02:")),
            other => panic!("expected 22P02 Sql error, got {other:?}"),
        }
        assert_eq!(
            select_one(&mut engine, r#"SELECT '{"a": 1}'::jsonb || 'true'"#),
            Value::Json(serde_json::json!([{"a": 1}, true]))
        );
        // An untyped text literal next to a typed jsonb operand casts.
        assert_eq!(
            select_one(&mut engine, r#"SELECT '{"a": 1}' || '{"b": 2}'::jsonb"#),
            Value::Json(serde_json::json!({"a": 1, "b": 2}))
        );
        // Plain text is a JSON string in build_object, never re-parsed.
        assert_eq!(
            select_one(&mut engine, "SELECT jsonb_build_object('k', 'true')"),
            Value::Json(serde_json::json!({"k": "true"}))
        );
        // Invalid jsonb cast input is 22P02.
        match select_err(&mut engine, "SELECT 'x'::jsonb") {
            OpenDbError::Sql(message) => assert!(message.starts_with("22P02:")),
            other => panic!("expected 22P02 Sql error, got {other:?}"),
        }
        // Cast suffix after a parenthesized concatenation.
        assert_eq!(
            select_one(
                &mut engine,
                r#"SELECT ('{"a": 1}'::jsonb || '{"b": 2}'::jsonb)::jsonb"#
            ),
            Value::Json(serde_json::json!({"a": 1, "b": 2}))
        );
        // Function names are case-insensitive.
        assert_eq!(
            select_one(&mut engine, "SELECT Jsonb_Build_Object('a', 1)"),
            Value::Json(serde_json::json!({"a": 1}))
        );
    }

    #[test]
    fn jsonb_concat_rejects_invalid_json_text_operand() {
        let object = Value::Json(serde_json::json!({"a": 1}));
        match jsonb_concat_values(&object, &Value::Text("x".to_owned())) {
            Err(OpenDbError::Sql(message)) => assert!(message.starts_with("22P02:")),
            other => panic!("expected 22P02 Sql error, got {other:?}"),
        }
        assert_eq!(
            jsonb_concat_values(&object, &Value::Text("true".to_owned())).expect("concat"),
            Value::Json(serde_json::json!([{"a": 1}, true]))
        );
    }

    #[test]
    fn jsonb_construction_rejects_depth_overflow_in_objects_and_arrays() {
        let mut engine = SqlEngine::default();
        let nested = format!("{}0{}", "[".repeat(127), "]".repeat(127));
        let wrapped = format!("SELECT jsonb_build_object('k', '{nested}'::jsonb)");
        let shallower = format!("{}0{}", "[".repeat(126), "]".repeat(126));
        let object = format!(r#"{{"k":{shallower}}}"#);
        for sql in [
            wrapped,
            format!("SELECT '{object}'::jsonb || '0'::jsonb"),
            format!("SELECT jsonb_build_object('k', jsonb_build_object('k', '{nested}'::jsonb))"),
        ] {
            assert!(
                matches!(
                    engine.execute(parse(&sql).unwrap()),
                    Err(OpenDbError::Sql(message)) if message.starts_with("22P02:")
                ),
                "{sql}"
            );
        }
        let valid = format!("SELECT jsonb_build_object('k', '{shallower}'::jsonb)");
        assert!(matches!(
            engine.execute(parse(&valid).unwrap()).unwrap(),
            QueryResult::Rows { rows, .. } if rows[0][0].as_jsonb().is_some()
        ));
    }

    #[test]
    fn jsonb_construction_rechecks_numeric_bounds_on_stored_values() {
        let number = Value::json_key("1e-16384".to_owned(), "1e-16384".to_owned());
        assert!(matches!(
            jsonb_build_object_values(&[Value::Text("k".to_owned()), number]),
            Err(OpenDbError::Sql(message)) if message.starts_with("22003:")
        ));
    }

    #[test]
    fn timestamp_json_rendering_uses_iso_t_separator() {
        let micros = chrono::NaiveDateTime::parse_from_str(
            "2024-05-06 07:08:09.123456",
            "%Y-%m-%d %H:%M:%S%.f",
        )
        .expect("timestamp parse")
        .and_utc()
        .timestamp_micros();
        assert_eq!(
            value_to_json(&Value::Timestamp(micros))
                .unwrap()
                .into_value(),
            Value::Json(serde_json::json!("2024-05-06T07:08:09.123456"))
        );
        assert_eq!(
            jsonb_build_object_values(&[Value::Text("t".to_owned()), Value::Timestamp(micros),])
                .expect("build_object"),
            Value::Json(serde_json::json!({"t": "2024-05-06T07:08:09.123456"}))
        );
    }

    #[test]
    fn where_text_concat_rhs_matches_text_column() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, note TEXT)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO t (id, note) VALUES (1, 'ab')").expect("parse"))
            .expect("insert");
        let result = engine
            .execute(parse("SELECT * FROM t WHERE note = 'a' || 'b'").expect("parse"))
            .expect("select");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn where_concat_lhs_expression_matches_jsonb_and_text_columns() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE t (id INT PRIMARY KEY, data JSONB, note TEXT)").expect("parse"),
            )
            .expect("create");
        engine
            .execute(
                parse(r#"INSERT INTO t (id, data, note) VALUES (1, '{"a": 1}', 'ab')"#)
                    .expect("parse"),
            )
            .expect("insert");
        let count = |engine: &mut SqlEngine, sql: &str| {
            let result = engine.execute(parse(sql).expect("parse")).expect("execute");
            let QueryResult::Rows { rows, .. } = result else {
                panic!("expected Rows for {sql}");
            };
            rows.len()
        };
        // jsonb column operand on the LHS of `||`.
        assert_eq!(
            count(
                &mut engine,
                r#"SELECT * FROM t WHERE data || '{"b": 2}'::jsonb = '{"a": 1, "b": 2}'::jsonb"#
            ),
            1
        );
        // Text column operand on the LHS of `||`.
        assert_eq!(
            count(&mut engine, "SELECT * FROM t WHERE note || 'c' = 'abc'"),
            1
        );
        assert_eq!(
            count(&mut engine, "SELECT * FROM t WHERE note || 'c' = 'abd'"),
            0
        );
    }

    #[test]
    fn where_unsupported_lhs_expression_is_a_clear_error() {
        let result = parse("SELECT * FROM t WHERE data || = 1");
        match result {
            Err(OpenDbError::Sql(message)) => {
                assert!(message.contains("unsupported WHERE predicate LHS expression"))
            }
            other => panic!("expected unsupported-LHS Sql error, got {other:?}"),
        }
    }

    #[test]
    fn insert_into_missing_table_reports_not_found_before_jsonb_errors() {
        // Parsing succeeds (evaluation is deferred); execution resolves
        // the table first, so the missing table wins over the odd
        // jsonb_build_object argument count.
        let stmt = parse("INSERT INTO missing VALUES (1, jsonb_build_object('a'))")
            .expect("parse defers jsonb evaluation");
        let mut engine = SqlEngine::default();
        match engine.execute(stmt) {
            Err(OpenDbError::NotFound(message)) => {
                assert!(message.contains("missing"), "unexpected: {message}")
            }
            other => panic!("expected NotFound, got {other:?}"),
        }
    }

    #[test]
    fn deep_expression_nesting_is_bounded_with_54001() {
        // Parentheses in a SELECT expression.
        let parens = format!("SELECT {}1{}", "(".repeat(500), ")".repeat(500));
        match parse(&parens) {
            Err(OpenDbError::Sql(message)) => assert!(message.starts_with("54001:")),
            other => panic!("expected 54001 for deep parens, got {other:?}"),
        }
        // Nested function calls.
        let nested = format!(
            "SELECT {}1{}",
            "jsonb_build_object('k', ".repeat(150),
            ")".repeat(150)
        );
        match parse(&nested) {
            Err(OpenDbError::Sql(message)) => assert!(message.starts_with("54001:")),
            other => panic!("expected 54001 for nested calls, got {other:?}"),
        }
        // Parentheses in an INSERT VALUES slot.
        let values = format!(
            "INSERT INTO t VALUES ({}1{})",
            "(".repeat(500),
            ")".repeat(500)
        );
        match parse(&values) {
            Err(OpenDbError::Sql(message)) => assert!(message.starts_with("54001:")),
            other => panic!("expected 54001 for deep VALUES parens, got {other:?}"),
        }
    }

    #[test]
    fn select_literal_returns_single_row() {
        let mut engine = SqlEngine::default();
        let result = engine
            .execute(parse("SELECT 1").expect("parse"))
            .expect("select");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Int64(1));
        assert_eq!(columns.len(), 1);
    }

    #[test]
    fn select_version_returns_canonical_string() {
        let mut engine = SqlEngine::default();
        let result = engine
            .execute(parse("SELECT version() AS v").expect("parse"))
            .expect("select version");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(columns, vec!["v"]);
        let Value::Text(text) = &rows[0][0] else {
            panic!("expected Text");
        };
        assert!(text.contains("opendb-node"));
    }

    #[test]
    fn select_current_timestamp_returns_timestamp() {
        let mut engine = SqlEngine::default();
        let result = engine
            .execute(parse("SELECT current_timestamp").expect("parse"))
            .expect("select");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert!(matches!(rows[0][0], Value::Timestamp(_)));
    }

    #[test]
    fn select_explicit_projection_returns_only_listed_columns() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT, label TEXT)")
                    .expect("parse"),
            )
            .expect("create");
        engine
            .execute(
                parse("INSERT INTO accounts (id, name, label) VALUES (1, 'Ada', 'L')")
                    .expect("parse"),
            )
            .expect("insert");
        let result = engine
            .execute(parse("SELECT id, name FROM accounts").expect("parse"))
            .expect("select");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(columns, vec!["id", "name"]);
        assert_eq!(rows[0].len(), 2);
    }

    #[test]
    fn insert_coerces_iso_8601_timestamp_literal() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP)").expect("parse"))
            .expect("create");
        engine
            .execute(
                parse("INSERT INTO t (id, ts) VALUES (1, '2026-05-13T00:00:00Z')").expect("parse"),
            )
            .expect("insert iso");
        let last = engine.commits().last().expect("commit");
        let Mutation::InsertRow { values, .. } = &last.mutations[0] else {
            panic!("expected InsertRow");
        };
        let ts = values.iter().find(|cv| cv.column == "ts").expect("ts");
        assert!(matches!(ts.value, Value::Timestamp(_)));
    }

    #[test]
    fn insert_coerces_postgres_timestamp_literal() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP)").expect("parse"))
            .expect("create");
        engine
            .execute(
                parse("INSERT INTO t (id, ts) VALUES (1, '2026-05-13 00:00:00')").expect("parse"),
            )
            .expect("insert pg");
        let last = engine.commits().last().expect("commit");
        let Mutation::InsertRow { values, .. } = &last.mutations[0] else {
            panic!("expected InsertRow");
        };
        let ts = values.iter().find(|cv| cv.column == "ts").expect("ts");
        assert!(matches!(ts.value, Value::Timestamp(_)));
    }

    #[test]
    fn begin_insert_commit_emits_tags_and_applies_insert() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY)").expect("parse"))
            .expect("create");

        let begin = engine
            .execute(parse("BEGIN").expect("parse"))
            .expect("begin");
        assert_eq!(
            begin,
            QueryResult::Command {
                tag: "BEGIN".to_owned()
            }
        );
        engine
            .execute(parse("INSERT INTO t (id) VALUES (1)").expect("parse"))
            .expect("insert");
        let commit = engine
            .execute(parse("COMMIT").expect("parse"))
            .expect("commit");
        assert_eq!(
            commit,
            QueryResult::Command {
                tag: "COMMIT".to_owned()
            }
        );
        let rows = engine
            .execute(parse("SELECT * FROM t").expect("parse"))
            .expect("select");
        let QueryResult::Rows { rows, .. } = rows else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn select_inner_join_returns_matching_rows() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE a (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create a");
        engine
            .execute(parse("CREATE TABLE b (id INT PRIMARY KEY, a_id INT)").expect("parse"))
            .expect("create b");
        engine
            .execute(parse("INSERT INTO a (id, name) VALUES (1, 'one')").expect("parse"))
            .expect("insert a1");
        engine
            .execute(parse("INSERT INTO a (id, name) VALUES (2, 'two')").expect("parse"))
            .expect("insert a2");
        engine
            .execute(parse("INSERT INTO b (id, a_id) VALUES (10, 1)").expect("parse"))
            .expect("insert b");
        let result = engine
            .execute(parse("SELECT * FROM a INNER JOIN b ON a.id = b.a_id").expect("parse"))
            .expect("join");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(columns, vec!["a.id", "a.name", "b.id", "b.a_id"]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Int64(1));
        assert_eq!(rows[0][2], Value::Int64(10));
    }

    #[test]
    fn select_left_join_pads_null_for_missing_right() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE a (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create a");
        engine
            .execute(parse("CREATE TABLE b (id INT PRIMARY KEY, a_id INT)").expect("parse"))
            .expect("create b");
        engine
            .execute(parse("INSERT INTO a (id, name) VALUES (1, 'one')").expect("parse"))
            .expect("insert a1");
        engine
            .execute(parse("INSERT INTO a (id, name) VALUES (2, 'two')").expect("parse"))
            .expect("insert a2");
        engine
            .execute(parse("INSERT INTO b (id, a_id) VALUES (10, 1)").expect("parse"))
            .expect("insert b");
        let result = engine
            .execute(
                parse("SELECT * FROM a LEFT JOIN b ON a.id = b.a_id ORDER BY a.id ASC")
                    .expect("parse"),
            )
            .expect("left join");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Value::Int64(1));
        assert_eq!(rows[0][2], Value::Int64(10));
        assert_eq!(rows[1][0], Value::Int64(2));
        assert_eq!(rows[1][2], Value::Null);
    }

    #[test]
    fn select_with_order_by_limit_offset_returns_sorted_slice() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        for i in 1..=5 {
            engine
                .execute(
                    parse(&format!("INSERT INTO t (id, name) VALUES ({i}, 'r{i}')"))
                        .expect("parse"),
                )
                .expect("insert");
        }
        let result = engine
            .execute(parse("SELECT * FROM t ORDER BY id DESC LIMIT 2 OFFSET 1").expect("parse"))
            .expect("select");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 2);
        // ORDER BY id DESC → 5, 4, 3, 2, 1; OFFSET 1 → 4, 3, 2, 1; LIMIT 2 → 4, 3
        let first_id = match rows[0][0] {
            Value::Int64(v) => v,
            _ => panic!("expected Int64 id"),
        };
        let second_id = match rows[1][0] {
            Value::Int64(v) => v,
            _ => panic!("expected Int64 id"),
        };
        assert_eq!(first_id, 4);
        assert_eq!(second_id, 3);
    }

    #[test]
    fn update_row_changes_assigned_columns() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT, status TEXT)")
                    .expect("parse"),
            )
            .expect("create");
        engine
            .execute(
                parse("INSERT INTO accounts (id, name, status) VALUES (1, 'Ada', 'pending')")
                    .expect("parse"),
            )
            .expect("insert");
        let tag = engine
            .execute(
                parse("UPDATE accounts SET name = 'Bob', status = 'active' WHERE id = 1")
                    .expect("parse"),
            )
            .expect("update");
        assert_eq!(
            tag,
            QueryResult::Command {
                tag: "UPDATE 1".to_owned()
            }
        );
        let result = engine
            .execute(parse("SELECT * FROM accounts WHERE id = 1").expect("parse"))
            .expect("select");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows[0][1], Value::Text("Bob".to_owned()));
        assert_eq!(rows[0][2], Value::Text("active".to_owned()));
    }

    #[test]
    fn update_rejects_change_to_primary_key() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO t (id, name) VALUES (1, 'a')").expect("parse"))
            .expect("insert");
        let result = engine.execute(parse("UPDATE t SET id = 2 WHERE id = 1").expect("parse"));
        assert!(matches!(result, Err(OpenDbError::InvalidInput(_))));
    }

    #[test]
    fn update_rejects_missing_row() {
        // Sprint 14.D: UPDATE WHERE pk = lit follows the scan + filter path,
        // which silently affects zero rows when none match (Postgres semantics).
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        let tag = engine
            .execute(parse("UPDATE t SET name = 'b' WHERE id = 99").expect("parse"))
            .expect("update");
        assert_eq!(
            tag,
            QueryResult::Command {
                tag: "UPDATE 0".to_owned()
            }
        );
    }

    #[test]
    fn delete_row_executes_end_to_end() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO t (id, name) VALUES (1, 'Ada')").expect("parse"))
            .expect("insert");
        let result = engine
            .execute(parse("DELETE FROM t WHERE id = 1").expect("parse"))
            .expect("delete");
        assert_eq!(
            result,
            QueryResult::Command {
                tag: "DELETE 1".to_owned()
            }
        );
        let select = engine
            .execute(parse("SELECT * FROM t").expect("parse"))
            .expect("select");
        let QueryResult::Rows { rows, .. } = select else {
            panic!("expected Rows");
        };
        assert!(rows.is_empty());
    }

    #[test]
    fn alter_table_add_column_then_named_insert_uses_default() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("INSERT INTO t (id, name) VALUES (1, 'Ada')").expect("parse"))
            .expect("insert");
        engine
            .execute(
                parse("ALTER TABLE t ADD COLUMN status TEXT NOT NULL DEFAULT 'active'")
                    .expect("parse"),
            )
            .expect("alter");
        engine
            .execute(parse("INSERT INTO t (id, name) VALUES (2, 'Grace')").expect("parse"))
            .expect("insert grace");

        let last = engine.commits().last().expect("commit");
        let Mutation::InsertRow { values, .. } = &last.mutations[0] else {
            panic!("expected InsertRow");
        };
        let status = values
            .iter()
            .find(|cv| cv.column == "status")
            .expect("status column");
        assert_eq!(status.value, Value::Text("active".to_owned()));
    }

    #[test]
    fn create_index_records_metadata_without_acceleration() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        let result = engine
            .execute(
                parse("CREATE INDEX IF NOT EXISTS t_name_idx ON t USING btree (name)")
                    .expect("parse"),
            )
            .expect("create index");
        assert_eq!(
            result,
            QueryResult::Command {
                tag: "CREATE INDEX".to_owned()
            }
        );
    }

    #[test]
    fn do_block_swallows_duplicate_object_errors() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY)").expect("parse"))
            .expect("create");
        engine
            .execute(parse("ALTER TABLE t ADD COLUMN tag TEXT DEFAULT 'x'").expect("parse"))
            .expect("alter");
        // Second ALTER would fail with "already exists", but the DO block
        // marked WHEN duplicate_object swallows the error.
        let result = engine.execute(
            parse(
                "DO $$ BEGIN ALTER TABLE t ADD COLUMN tag TEXT DEFAULT 'x'; EXCEPTION WHEN duplicate_object THEN null; END $$",
            )
            .expect("parse"),
        );
        assert!(matches!(
            result,
            Ok(QueryResult::Command { ref tag }) if tag == "DO"
        ));
    }

    #[test]
    fn named_insert_supports_bool_float_timestamp_values() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE t (id INT PRIMARY KEY, done BOOL, ratio FLOAT8, at TIMESTAMP)")
                    .expect("parse"),
            )
            .expect("create");
        engine
            .execute(
                parse("INSERT INTO t (id, done, ratio, at) VALUES (1, TRUE, 0.5, 42)")
                    .expect("parse"),
            )
            .expect("insert");

        let last = engine.commits().last().expect("commit");
        let Mutation::InsertRow { values, .. } = &last.mutations[0] else {
            panic!("expected InsertRow");
        };
        let mut by_name = std::collections::BTreeMap::new();
        for cv in values {
            by_name.insert(cv.column.clone(), cv.value.clone());
        }
        assert_eq!(by_name["done"], Value::Bool(true));
        assert_eq!(by_name["ratio"], Value::Float64(0.5));
        assert_eq!(by_name["at"], Value::Timestamp(42));
    }

    fn engine_with_accounts() -> SqlEngine {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        engine
    }

    fn select_rows(engine: &mut SqlEngine, sql: &str) -> Vec<Vec<Value>> {
        match engine.execute(parse(sql).expect("parse")).expect("select") {
            QueryResult::Rows { rows, .. } => rows,
            other => panic!("expected Rows, got {other:?}"),
        }
    }

    /// ODB-SQL-22: a text-format copy lands as one record with one InsertRow
    /// per row, and reports PostgreSQL's `COPY n` tag.
    #[test]
    fn executes_copy_from_stdin_as_a_single_record() {
        let mut engine = engine_with_accounts();
        let statement = parse("COPY accounts FROM STDIN").expect("parse");

        let result = engine
            .execute(statement.with_copy_data("1\tAda\n2\t\\N\n".to_owned()))
            .expect("copy");

        assert_eq!(
            result,
            QueryResult::Command {
                tag: "COPY 2".to_owned()
            }
        );
        let last = engine.commits().last().expect("commit");
        assert_eq!(
            last.mutations.len(),
            2,
            "both rows must share one commit record"
        );
        assert_eq!(
            select_rows(&mut engine, "SELECT * FROM accounts"),
            vec![
                vec![Value::Int64(1), Value::Text("Ada".to_owned())],
                vec![Value::Int64(2), Value::Null],
            ]
        );
    }

    /// ODB-SQL-22: a field is typed from its target column, so COPY reaches the
    /// same stored values an INSERT with matching literals would.
    #[test]
    fn copy_types_fields_against_the_target_columns() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse(
                    "CREATE TABLE metrics (id INT PRIMARY KEY, ratio FLOAT8, active BOOL, payload JSONB)",
                )
                .expect("parse"),
            )
            .expect("create");

        engine
            .execute(
                parse("COPY metrics FROM STDIN")
                    .expect("parse")
                    .with_copy_data("1\t1.5\tt\t{\"a\":1}\n".to_owned()),
            )
            .expect("copy");

        assert_eq!(
            select_rows(&mut engine, "SELECT * FROM metrics"),
            vec![vec![
                Value::Int64(1),
                Value::Float64(1.5),
                Value::Bool(true),
                Value::Json(serde_json::json!({"a": 1})),
            ]]
        );
    }

    /// ODB-SQL-22: a rejected row fails the whole copy, and the rows decoded
    /// before it never reach the projection.
    #[test]
    fn copy_applies_nothing_when_a_row_fails() {
        let mut engine = engine_with_accounts();

        let duplicate = engine.execute(
            parse("COPY accounts FROM STDIN")
                .expect("parse")
                .with_copy_data("1\tAda\n1\tDuplicate\n".to_owned()),
        );
        let duplicate = duplicate.expect_err("a duplicate primary key fails the copy");
        assert!(duplicate.to_string().contains("23505"), "{duplicate}");

        let bad_field = engine.execute(
            parse("COPY accounts FROM STDIN")
                .expect("parse")
                .with_copy_data("1\tAda\nnot-a-number\tGrace\n".to_owned()),
        );
        let error = bad_field.expect_err("a mistyped field fails the copy");
        assert!(
            error.to_string().contains("22P02"),
            "a malformed integer is invalid_text_representation: {error}"
        );

        assert!(
            select_rows(&mut engine, "SELECT * FROM accounts").is_empty(),
            "no row of a failed copy may be applied"
        );
    }

    /// ODB-SQL-22: the wire layer asks for the target columns before the
    /// payload, so an unknown table or column must fail here.
    #[test]
    fn copy_target_columns_resolves_the_table_and_the_column_list() {
        let engine = engine_with_accounts();

        assert_eq!(
            engine
                .copy_target_columns(&parse("COPY accounts FROM STDIN").expect("parse"))
                .expect("all columns"),
            vec!["id".to_owned(), "name".to_owned()]
        );
        assert_eq!(
            engine
                .copy_target_columns(&parse("COPY accounts (name, id) FROM STDIN").expect("parse"))
                .expect("listed columns"),
            vec!["name".to_owned(), "id".to_owned()]
        );
        assert!(matches!(
            engine.copy_target_columns(&parse("COPY missing FROM STDIN").expect("parse")),
            Err(OpenDbError::NotFound(_))
        ));
        assert!(
            engine
                .copy_target_columns(&parse("COPY accounts (nope) FROM STDIN").expect("parse"))
                .is_err(),
            "an unknown column is refused before any data arrives"
        );
    }

    fn copy_into(engine: &mut SqlEngine, sql: &str, data: &str) -> OpenDbResult<QueryResult> {
        engine.execute(parse(sql).expect("parse").with_copy_data(data.to_owned()))
    }

    /// Review P1: PostgreSQL SQLSTATEs, not the 22P04 catch-all, and a CONTEXT
    /// line naming the physical input line and the column.
    #[test]
    fn copy_reports_postgresql_sqlstates_with_line_and_column_context() {
        let mut engine = engine_with_accounts();

        let bad_int = copy_into(&mut engine, "COPY accounts FROM STDIN", "1\tAda\nabc\tx\n")
            .expect_err("malformed integer");
        let text = bad_int.to_string();
        assert!(text.contains("22P02"), "{text}");
        assert!(text.contains("invalid input syntax for type bigint: \"abc\""));
        assert!(text.contains("CONTEXT:  COPY accounts, line 2, column id: \"abc\""));

        let overflow = copy_into(
            &mut engine,
            "COPY accounts FROM STDIN",
            "99999999999999999999\tx\n",
        )
        .expect_err("overflow");
        assert!(overflow.to_string().contains("22003"), "{overflow}");

        let null_key = copy_into(&mut engine, "COPY accounts FROM STDIN", "1\tAda\n\\N\tx\n")
            .expect_err("null primary key");
        assert!(
            null_key
                .to_string()
                .contains("CONTEXT:  COPY accounts, line 2"),
            "constraint failures carry the line: {null_key}"
        );

        let extra =
            copy_into(&mut engine, "COPY accounts FROM STDIN", "1\ta\tb\n").expect_err("extra");
        let text = extra.to_string();
        assert!(text.contains("22P04"), "{text}");
        assert!(
            text.contains("extra data after last expected column"),
            "{text}"
        );
        assert!(text.contains("CONTEXT:  COPY accounts, line 1"), "{text}");

        let missing =
            copy_into(&mut engine, "COPY accounts FROM STDIN", "1\n").expect_err("missing column");
        assert!(
            missing
                .to_string()
                .contains("missing data for column \"name\"")
        );
        assert!(missing.to_string().contains("COPY accounts, line 1"));
    }

    #[test]
    fn copy_line_numbers_count_the_header_and_multi_line_records() {
        let mut engine = engine_with_accounts();

        let error = copy_into(
            &mut engine,
            "COPY accounts FROM STDIN WITH (FORMAT csv, HEADER)",
            "id,name\n1,\"two\nlines\"\nbad,x\n",
        )
        .expect_err("bad id on line 4");

        assert!(
            error
                .to_string()
                .contains("COPY accounts, line 4, column id"),
            "{error}"
        );
    }

    #[test]
    fn copy_truncates_long_values_in_the_context_like_postgresql() {
        let mut engine = engine_with_accounts();
        let long = "9".repeat(10) + "x" + &"y".repeat(30);

        let error = copy_into(
            &mut engine,
            "COPY accounts FROM STDIN",
            &format!("{long}\tn\n"),
        )
        .expect_err("malformed");

        assert!(
            error
                .to_string()
                .contains(&format!("column id: \"{}...\"", &long[..20])),
            "{error}"
        );
    }

    /// Review P1: duplicate keys are `23505`, whether the key is already stored
    /// or repeats inside the payload.
    #[test]
    fn copy_reports_duplicate_keys_as_unique_violations() {
        let mut engine = engine_with_accounts();
        copy_into(&mut engine, "COPY accounts FROM STDIN", "1\tAda\n").expect("seed");

        let stored = copy_into(&mut engine, "COPY accounts FROM STDIN", "2\tx\n1\ty\n")
            .expect_err("stored key");
        let text = stored.to_string();
        assert!(text.contains("23505"), "{text}");
        assert!(text.contains("duplicate key value violates unique constraint \"accounts_pkey\""));
        assert!(text.contains("DETAIL:  Key (id)=(1) already exists."));
        assert!(text.contains("CONTEXT:  COPY accounts, line 2"));

        let repeated = copy_into(&mut engine, "COPY accounts FROM STDIN", "5\ta\n5\tb\n")
            .expect_err("repeated key");
        assert!(repeated.to_string().contains("23505"), "{repeated}");
        assert_eq!(
            select_rows(&mut engine, "SELECT * FROM accounts").len(),
            1,
            "a failed copy applies nothing"
        );
    }

    /// Review round 2: invalid UTF-8 from escape decoding is `22021` with
    /// COPY context, and an embedded NUL is refused instead of stored.
    #[test]
    fn copy_reports_invalid_encoding_from_escapes_as_22021() {
        let mut engine = engine_with_accounts();

        let invalid = copy_into(&mut engine, "COPY accounts FROM STDIN", "\\xFF\tx\n")
            .expect_err("invalid UTF-8 from a hex escape");
        let text = invalid.to_string();
        assert!(text.contains("22021"), "{text}");
        assert!(text.contains("0xff"), "{text}");
        assert!(text.contains("CONTEXT:  COPY accounts, line 1"), "{text}");

        let nul = copy_into(&mut engine, "COPY accounts FROM STDIN", "1\tA\\000B\n")
            .expect_err("embedded NUL");
        let text = nul.to_string();
        assert!(text.contains("22021"), "{text}");
        assert!(text.contains("0x00"), "{text}");

        assert!(select_rows(&mut engine, "SELECT * FROM accounts").is_empty());
    }

    /// Review P1: the column list is validated whatever the payload holds.
    #[test]
    fn copy_refuses_a_repeated_column_even_for_an_empty_payload() {
        let mut engine = engine_with_accounts();
        let statement = parse("COPY accounts (id, id) FROM STDIN").expect("parse");

        let announced = engine
            .copy_target_columns(&statement)
            .expect_err("announce time");
        assert!(announced.to_string().contains("42701"), "{announced}");

        let executed = engine
            .execute(statement.with_copy_data(String::new()))
            .expect_err("empty payload");
        assert!(executed.to_string().contains("42701"), "{executed}");
    }

    /// Review P2: PostgreSQL boolean input accepts unique prefixes and ignores
    /// surrounding whitespace.
    #[test]
    fn copy_accepts_postgresql_boolean_spellings() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE flags (id INT PRIMARY KEY, on_off BOOL)").expect("parse"))
            .expect("create");
        let spellings = [
            ("tr", true),
            (" TRUE ", true),
            ("y", true),
            ("ye", true),
            ("on", true),
            ("1", true),
            ("f", false),
            ("fal", false),
            ("n", false),
            ("no", false),
            ("of", false),
            ("OFF", false),
            ("0", false),
        ];
        let payload: String = spellings
            .iter()
            .enumerate()
            .map(|(index, (text, _))| format!("{index}\t{text}\n"))
            .collect();

        copy_into(&mut engine, "COPY flags FROM STDIN", &payload).expect("copy");

        let rows = select_rows(&mut engine, "SELECT * FROM flags");
        assert_eq!(rows.len(), spellings.len());
        for row in &rows {
            let Value::Int64(index) = row[0] else {
                panic!("integer key");
            };
            let (text, expected) = spellings[usize::try_from(index).expect("index")];
            assert_eq!(row[1], Value::Bool(expected), "spelling {text:?}");
        }
        for invalid in ["o", "x", "", "truee", "tx"] {
            let error = copy_into(
                &mut engine,
                "COPY flags FROM STDIN",
                &format!("100\t{invalid}\n"),
            )
            .expect_err(invalid);
            assert!(error.to_string().contains("22P02"), "{invalid}: {error}");
        }
    }

    /// Review P1: the layout announced at CopyInResponse is pinned, so a schema
    /// change before CopyDone fails the copy instead of reinterpreting the data.
    #[test]
    fn copy_refuses_a_table_that_changed_after_the_announcement() {
        let mut engine = engine_with_accounts();
        let statement = parse("COPY accounts FROM STDIN").expect("parse");
        let layout = engine.copy_target_layout(&statement).expect("layout");
        let pinned = crate::ast::CopyBinding {
            columns: layout,
            table_generation: engine.table_generation("accounts"),
            max_rows: 10,
            max_decoded_bytes: usize::MAX,
        };
        engine
            .execute(parse("ALTER TABLE accounts ADD COLUMN extra TEXT").expect("parse"))
            .expect("alter");

        let error = engine
            .execute(
                statement
                    .with_copy_binding(pinned)
                    .with_copy_data("1\tAda\n".to_owned()),
            )
            .expect_err("layout changed");

        assert!(error.to_string().contains("55000"), "{error}");
        assert!(select_rows(&mut engine, "SELECT * FROM accounts").is_empty());
    }

    /// Review P0: the row bound travels with the binding and fails with 54000.
    #[test]
    fn copy_enforces_the_row_bound_of_its_binding() {
        let mut engine = engine_with_accounts();
        let statement = parse("COPY accounts FROM STDIN").expect("parse");
        let layout = engine.copy_target_layout(&statement).expect("layout");
        let generation = engine.table_generation("accounts");
        let bound = |max_rows| crate::ast::CopyBinding {
            columns: layout.clone(),
            table_generation: generation,
            max_rows,
            max_decoded_bytes: usize::MAX,
        };

        let error = engine
            .execute(
                statement
                    .clone()
                    .with_copy_binding(bound(2))
                    .with_copy_data("1\ta\n2\tb\n3\tc\n".to_owned()),
            )
            .expect_err("three rows over a bound of two");
        assert!(error.to_string().contains("54000"), "{error}");

        engine
            .execute(
                statement
                    .with_copy_binding(bound(2))
                    .with_copy_data("1\ta\n2\tb\n".to_owned()),
            )
            .expect("at the bound");
    }

    /// Review round 2: a DROP/CREATE with identical columns is a different
    /// table. The layout pin alone passes it; the generation pin refuses the
    /// copy with `55000` and nothing reaches the replacement.
    #[test]
    fn copy_refuses_a_table_replaced_by_identical_drop_create() {
        let mut engine = engine_with_accounts();
        let statement = parse("COPY accounts FROM STDIN").expect("parse");
        let layout = engine.copy_target_layout(&statement).expect("layout");
        let pinned = crate::ast::CopyBinding {
            columns: layout,
            table_generation: engine.table_generation("accounts"),
            max_rows: 10,
            max_decoded_bytes: usize::MAX,
        };

        engine
            .execute(parse("DROP TABLE accounts").expect("parse"))
            .expect("drop");
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("recreate identical");

        let error = engine
            .execute(
                statement
                    .with_copy_binding(pinned)
                    .with_copy_data("1\tAda\n".to_owned()),
            )
            .expect_err("replaced target");

        assert!(error.to_string().contains("55000"), "{error}");
        assert!(
            select_rows(&mut engine, "SELECT * FROM accounts").is_empty(),
            "the copy must not be redirected into the replacement table"
        );
    }

    /// Review round 2: the decoded-byte budget travels with the binding the
    /// wire layer pin, distinct from the row bound.
    #[test]
    fn copy_enforces_the_decoded_byte_bound_of_its_binding() {
        let mut engine = engine_with_accounts();
        let statement = parse("COPY accounts FROM STDIN").expect("parse");
        let layout = engine.copy_target_layout(&statement).expect("layout");
        let pinned = crate::ast::CopyBinding {
            columns: layout,
            table_generation: engine.table_generation("accounts"),
            max_rows: 1_000,
            // One tiny row is charged twice (mutation + validation copy) at
            // 64 (row) + (2 + 32 + 8) (id) + (4 + 32 + 1) (name) = 143 each
            // once materialized: 286. The decoded charge (98 per row) is
            // lower, so this budget is the binding one here; the decoded
            // bound has its own tests in `copy.rs`.
            max_decoded_bytes: 286,
        };

        let error = engine
            .execute(
                statement
                    .clone()
                    .with_copy_binding(pinned.clone())
                    .with_copy_data("1\ta\n2\tb\n".to_owned()),
            )
            .expect_err("two rows cross the decoded budget under the row bound");
        let text = error.to_string();
        assert!(text.contains("54000"), "{text}");
        assert!(text.contains("OPENDB_COPY_MAX_BYTES"), "{text}");
        assert!(select_rows(&mut engine, "SELECT * FROM accounts").is_empty());

        engine
            .execute(
                statement
                    .with_copy_binding(pinned)
                    .with_copy_data("1\ta\n".to_owned()),
            )
            .expect("one row fits the decoded budget exactly");
    }

    /// Review round 2: NOT NULL violations are `23502` (not `22023`), with
    /// PostgreSQL's wording and the COPY line as context.
    #[test]
    fn copy_reports_not_null_violations_as_23502() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE people (id INT PRIMARY KEY, name TEXT NOT NULL)")
                    .expect("parse"),
            )
            .expect("create");

        let error = copy_into(&mut engine, "COPY people FROM STDIN", "1\tAda\n2\t\\N\n")
            .expect_err("null into a NOT NULL column");
        let text = error.to_string();
        assert!(text.contains("23502"), "{text}");
        assert!(
            text.contains(
                "null value in column \"name\" of relation \"people\" violates not-null constraint"
            ),
            "{text}"
        );
        assert!(text.contains("CONTEXT:  COPY people, line 2"), "{text}");
        assert!(
            select_rows(&mut engine, "SELECT * FROM people").is_empty(),
            "a failed copy applies nothing"
        );

        // A NOT NULL column left out of the column list fails the same way.
        let omitted = copy_into(&mut engine, "COPY people (id) FROM STDIN", "1\n")
            .expect_err("omitted NOT NULL column");
        assert!(omitted.to_string().contains("23502"), "{omitted}");
    }

    /// Review round 2: a secondary UNIQUE failure inside a COPY is `23505`
    /// naming the constraint, with the failing input line — against stored
    /// rows and against earlier rows of the same payload alike.
    #[test]
    fn copy_reports_secondary_unique_violations_with_line_context() {
        let mut engine = engine_with_accounts();
        engine
            .execute(
                parse("ALTER TABLE accounts ADD CONSTRAINT accounts_name_unique UNIQUE (name)")
                    .expect("parse"),
            )
            .expect("add unique");
        copy_into(&mut engine, "COPY accounts FROM STDIN", "1\tAda\n").expect("seed");

        let stored = copy_into(
            &mut engine,
            "COPY accounts FROM STDIN",
            "2\tGrace\n3\tAda\n",
        )
        .expect_err("name already stored");
        let text = stored.to_string();
        assert!(text.contains("23505"), "{text}");
        assert!(
            text.contains(
                "duplicate key value violates unique constraint \"accounts_name_unique\""
            ),
            "{text}"
        );
        assert!(
            text.contains("DETAIL:  Key (name)=(Ada) already exists."),
            "{text}"
        );
        assert!(text.contains("CONTEXT:  COPY accounts, line 2"), "{text}");

        let repeated = copy_into(&mut engine, "COPY accounts FROM STDIN", "4\tX\n5\tX\n")
            .expect_err("name repeated inside the payload");
        let text = repeated.to_string();
        assert!(text.contains("23505"), "{text}");
        assert!(text.contains("CONTEXT:  COPY accounts, line 2"), "{text}");

        assert_eq!(
            select_rows(&mut engine, "SELECT * FROM accounts").len(),
            1,
            "only the seed row survives"
        );
    }

    /// Review round 2: a foreign-key failure inside a COPY is `23503` naming
    /// the constraint, with the failing input line.
    #[test]
    fn copy_reports_foreign_key_violations_with_line_context() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE orgs (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create orgs");
        engine
            .execute(parse("CREATE TABLE orders (id INT PRIMARY KEY, org_id INT)").expect("parse"))
            .expect("create orders");
        engine
            .execute(
                parse(
                    "ALTER TABLE orders ADD CONSTRAINT orders_org_fk FOREIGN KEY (org_id) REFERENCES orgs (id)",
                )
                .expect("parse"),
            )
            .expect("add fk");
        copy_into(&mut engine, "COPY orgs FROM STDIN", "7\tAcme\n").expect("seed parent");

        copy_into(&mut engine, "COPY orders FROM STDIN", "1\t7\n").expect("valid parent");

        let error = copy_into(&mut engine, "COPY orders FROM STDIN", "2\t7\n3\t99\n")
            .expect_err("missing parent");
        let text = error.to_string();
        assert!(text.contains("23503"), "{text}");
        assert!(
            text.contains(
                "insert or update on table \"orders\" violates foreign key constraint \"orders_org_fk\""
            ),
            "{text}"
        );
        assert!(
            text.contains("DETAIL:  Key (org_id)=(99) is not present in table \"orgs\"."),
            "{text}"
        );
        assert!(text.contains("CONTEXT:  COPY orders, line 2"), "{text}");
        assert_eq!(
            select_rows(&mut engine, "SELECT * FROM orders").len(),
            1,
            "only the valid order survives"
        );
    }

    /// Merge review P1: a composite UNIQUE candidate carrying any NULL never
    /// conflicts, exactly as on the INSERT path, so a payload may repeat it.
    #[test]
    fn copy_lets_a_composite_unique_candidate_holding_a_null_repeat() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE slots (id INT PRIMARY KEY, a INT, b INT)").expect("parse"))
            .expect("create");
        engine
            .execute(
                parse("ALTER TABLE slots ADD CONSTRAINT slots_pair_unique UNIQUE (a,b)")
                    .expect("parse"),
            )
            .expect("add unique");

        copy_into(
            &mut engine,
            "COPY slots FROM STDIN",
            "1\t1\t\\N\n2\t1\t\\N\n",
        )
        .expect("a candidate holding a NULL never conflicts");
        engine
            .execute(parse("INSERT INTO slots VALUES (3, 1, NULL)").expect("parse"))
            .expect("the INSERT path accepts the same candidate");

        let duplicate = copy_into(&mut engine, "COPY slots FROM STDIN", "4\t5\t6\n5\t5\t6\n")
            .expect_err("a fully populated pair still conflicts");
        let text = duplicate.to_string();
        assert!(text.contains("23505"), "{text}");
        assert!(text.contains("CONTEXT:  COPY slots, line 2"), "{text}");
        assert_eq!(select_rows(&mut engine, "SELECT * FROM slots").len(), 3);
    }

    /// Merge review P1: the foreign-key check includes the row being written
    /// and main's semantic equality, so the composite self-reference an INSERT
    /// accepts is accepted by COPY, while a missing parent is still 23503.
    #[test]
    fn copy_accepts_the_composite_self_reference_insert_accepts() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE pairs (a INT, b INT, parent_a INT, parent_b INT, PRIMARY KEY (a,b))",
            "ALTER TABLE pairs ADD CONSTRAINT pairs_self_fk FOREIGN KEY (parent_a,parent_b) REFERENCES pairs (a,b)",
        ] {
            engine.execute(parse(sql).expect("parse")).expect(sql);
        }

        engine
            .execute(parse("INSERT INTO pairs VALUES (1, 1, 1, 1)").expect("parse"))
            .expect("INSERT accepts a row that is its own parent");
        copy_into(&mut engine, "COPY pairs FROM STDIN", "2\t2\t2\t2\n")
            .expect("COPY accepts the self-reference too");

        let missing = copy_into(&mut engine, "COPY pairs FROM STDIN", "3\t3\t4\t4\n")
            .expect_err("no parent row");
        let text = missing.to_string();
        assert!(text.contains("23503"), "{text}");
        assert!(text.contains("CONTEXT:  COPY pairs, line 1"), "{text}");
        assert_eq!(
            select_rows(&mut engine, "SELECT a, b FROM pairs ORDER BY a"),
            vec![
                vec![Value::Int64(1), Value::Int64(1)],
                vec![Value::Int64(2), Value::Int64(2)],
            ]
        );
    }

    /// Review round 3 P1: a table renamed away and recreated under the old
    /// name is a different table, so the identity is never reused.
    #[test]
    fn table_identity_survives_rename_then_recreate() {
        let mut engine = engine_with_accounts();
        let original = engine.table_generation("accounts");
        engine
            .execute(parse("ALTER TABLE accounts RENAME TO old_accounts").expect("parse"))
            .expect("rename");
        assert_eq!(engine.table_generation("old_accounts"), original);
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("recreate");
        let replacement = engine.table_generation("accounts");
        assert_ne!(replacement, original, "identity must not be reused");

        let statement = parse("COPY accounts FROM STDIN").expect("parse");
        let layout = engine.copy_target_layout(&statement).expect("layout");
        let pinned = crate::ast::CopyBinding {
            columns: layout,
            table_generation: original,
            max_rows: 10,
            max_decoded_bytes: usize::MAX,
        };
        let error = engine
            .execute(
                statement
                    .with_copy_binding(pinned)
                    .with_copy_data("1\tAda\n".to_owned()),
            )
            .expect_err("replacement table");
        assert!(error.to_string().contains("55000"), "{error}");

        // Replaying the same stream yields the same identities.
        let replayed = SqlEngine::from_commits(engine.commits().to_vec()).expect("replay");
        assert_eq!(replayed.table_generation("accounts"), replacement);
        assert_eq!(replayed.table_generation("old_accounts"), original);
    }

    /// Review round 3 P1: the omitted-column default of every row is charged
    /// against the configured byte budget before it is allocated.
    #[test]
    fn copy_charges_omitted_column_defaults_against_the_byte_budget() {
        let mut engine = SqlEngine::default();
        let blob = "x".repeat(64 * 1024);
        engine
            .execute(
                parse(&format!(
                    "CREATE TABLE big (id INT PRIMARY KEY, blob TEXT DEFAULT '{blob}')"
                ))
                .expect("parse"),
            )
            .expect("create");
        let statement = parse("COPY big (id) FROM STDIN").expect("parse");
        let layout = engine.copy_target_layout(&statement).expect("layout");
        let data: String = (1..=100_000).map(|id| format!("{id}\n")).collect();
        let pinned = crate::ast::CopyBinding {
            columns: layout,
            table_generation: engine.table_generation("big"),
            max_rows: 1_000_000,
            max_decoded_bytes: 64 * 1024 * 1024,
        };
        let error = engine
            .execute(statement.with_copy_binding(pinned).with_copy_data(data))
            .expect_err("defaults exceed the budget");
        let text = error.to_string();
        assert!(text.contains("54000"), "{text}");
        assert!(text.contains("CONTEXT:  COPY big, line"), "{text}");
        assert!(select_rows(&mut engine, "SELECT * FROM big").is_empty());

        // Within the budget the same defaults are accepted.
        let small = copy_into(&mut engine, "COPY big (id) FROM STDIN", "1\n2\n3\n");
        assert!(small.is_ok(), "{small:?}");
    }

    /// Review round 3 P1: commit-time validation reports a sibling's
    /// conflicting row with the COPY line, and a replaced target with 55000.
    #[test]
    fn commit_validation_reports_conflicts_with_copy_context() {
        let engine = engine_with_accounts();
        let prepared = engine
            .prepare(
                parse("COPY accounts FROM STDIN")
                    .expect("parse")
                    .with_copy_data("1\tAda\n2\tBob\n".to_owned()),
            )
            .expect("prepare");
        let PreparedQuery::Write {
            record,
            copy_guard: Some(guard),
            ..
        } = prepared
        else {
            panic!("copy prepares a guarded write");
        };
        assert_eq!(guard.lines, vec![1, 2]);

        // A sibling lands id 2 first.
        let mut canonical = engine.clone();
        canonical
            .execute(parse("INSERT INTO accounts VALUES (2, 'Zed')").expect("parse"))
            .expect("sibling");
        let error = canonical
            .validate_copy_commits(std::slice::from_ref(&record), &[(0, guard.clone())])
            .expect_err("loser");
        let text = error.to_string();
        assert!(text.contains("23505"), "{text}");
        assert!(text.contains("CONTEXT:  COPY accounts, line 2"), "{text}");

        // A sibling replaced the table.
        let mut replaced = engine.clone();
        replaced
            .execute(parse("ALTER TABLE accounts RENAME TO old_accounts").expect("parse"))
            .expect("rename");
        replaced
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("recreate");
        let error = replaced
            .validate_copy_commits(&[record], &[(0, guard)])
            .expect_err("replaced");
        assert!(error.to_string().contains("55000"), "{error}");
    }

    #[test]
    fn generate_series_select_star_with_column_alias() {
        let mut engine = SqlEngine::default();
        let result = engine
            .execute(parse("SELECT * FROM generate_series(1, 3) AS g(n)").expect("parse"))
            .expect("execute");
        assert_eq!(
            result,
            QueryResult::Rows {
                columns: vec!["n".to_owned()],
                column_types: vec![ColumnType::Int64],
                command_tag: None,
                rows: vec![
                    vec![Value::Int64(1)],
                    vec![Value::Int64(2)],
                    vec![Value::Int64(3)]
                ],
            }
        );
    }

    #[test]
    fn generate_series_default_column_name_and_bare_alias() {
        let mut engine = SqlEngine::default();
        let result = engine
            .execute(parse("SELECT * FROM generate_series(2, 4)").expect("parse"))
            .expect("execute");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(columns, vec!["generate_series".to_owned()]);
        assert_eq!(rows.len(), 3);

        let result = engine
            .execute(parse("SELECT g FROM generate_series(5, 1, -2) g").expect("parse"))
            .expect("execute");
        let QueryResult::Rows { columns, rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(columns, vec!["g".to_owned()]);
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(5)],
                vec![Value::Int64(3)],
                vec![Value::Int64(1)]
            ]
        );
    }

    #[test]
    fn generate_series_step_empty_range_and_expression_projection() {
        let mut engine = SqlEngine::default();
        let result = engine
            .execute(parse("SELECT * FROM generate_series(1, 10, 3) AS g(n)").expect("parse"))
            .expect("execute");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(4)],
                vec![Value::Int64(7)],
                vec![Value::Int64(10)]
            ]
        );

        let result = engine
            .execute(parse("SELECT * FROM generate_series(10, 1) AS g(n)").expect("parse"))
            .expect("execute");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert!(rows.is_empty());

        let result = engine
            .execute(parse("SELECT 'fixture-' || g FROM generate_series(1, 2) g").expect("parse"))
            .expect("execute");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(
            rows,
            vec![
                vec![Value::Text("fixture-1".to_owned())],
                vec![Value::Text("fixture-2".to_owned())]
            ]
        );
    }

    #[test]
    fn generate_series_where_order_limit_offset() {
        let mut engine = SqlEngine::default();
        let result = engine
            .execute(
                parse(
                    "SELECT * FROM generate_series(1, 10) AS g(n) WHERE n > 3 ORDER BY n DESC LIMIT 2 OFFSET 1",
                )
                .expect("parse"),
            )
            .expect("execute");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(rows, vec![vec![Value::Int64(9)], vec![Value::Int64(8)]]);
    }

    #[test]
    fn generate_series_rejects_zero_step_and_unknown_column() {
        let mut engine = SqlEngine::default();
        let zero = engine.execute(parse("SELECT * FROM generate_series(1, 3, 0)").expect("parse"));
        assert!(
            matches!(zero, Err(OpenDbError::InvalidInput(ref message)) if message.contains("step size")),
            "got {zero:?}"
        );
        let unknown =
            engine.execute(parse("SELECT nope FROM generate_series(1, 3) AS g(n)").expect("parse"));
        assert!(
            matches!(unknown, Err(OpenDbError::Sql(ref message)) if message.contains("nope")),
            "got {unknown:?}"
        );
    }

    #[test]
    fn generate_series_bound_is_configurable_and_yields_54000() {
        let mut engine = SqlEngine::default().with_max_source_rows(3);
        let too_big = engine.execute(parse("SELECT * FROM generate_series(1, 10)").expect("parse"));
        assert!(
            matches!(too_big, Err(OpenDbError::Sql(ref message)) if message.starts_with("54000:")),
            "got {too_big:?}"
        );
        // A LIMIT that stops generation early stays within the bound.
        let limited = engine
            .execute(parse("SELECT * FROM generate_series(1, 1000000) LIMIT 3").expect("parse"))
            .expect("execute");
        let QueryResult::Rows { rows, .. } = limited else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 3);
        engine.set_max_source_rows(100);
        let grown = engine
            .execute(parse("SELECT * FROM generate_series(1, 10)").expect("parse"))
            .expect("execute");
        let QueryResult::Rows { rows, .. } = grown else {
            panic!("expected Rows");
        };
        assert_eq!(rows.len(), 10);
    }

    #[test]
    fn insert_select_from_table_with_where_order_limit() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE staging (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create staging");
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create accounts");
        for id in 1..=3 {
            engine
                .execute(
                    parse(&format!("INSERT INTO staging VALUES ({id}, 'n{id}')")).expect("parse"),
                )
                .expect("seed staging");
        }
        let result = engine
            .execute(
                parse(
                    "INSERT INTO accounts SELECT * FROM staging WHERE id > 1 ORDER BY id DESC LIMIT 1",
                )
                .expect("parse"),
            )
            .expect("insert select");
        assert_eq!(
            result,
            QueryResult::Command {
                tag: "INSERT 0 1".to_owned()
            }
        );
        let result = engine
            .execute(parse("SELECT * FROM accounts").expect("parse"))
            .expect("select accounts");
        assert_eq!(
            result,
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![Value::Int64(3), Value::Text("n3".to_owned())]],
            }
        );

        // A no-FROM expression SELECT is a one-row source.
        let result = engine
            .execute(parse("INSERT INTO accounts SELECT 7, 'Solo'").expect("parse"))
            .expect("insert select expr");
        assert_eq!(
            result,
            QueryResult::Command {
                tag: "INSERT 0 1".to_owned()
            }
        );
    }

    #[test]
    fn insert_select_from_generate_series() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (bid INT PRIMARY KEY, aid INT)").expect("parse"))
            .expect("create");
        let result = engine
            .execute(
                parse("INSERT INTO t (bid, aid) SELECT bid, 0 FROM generate_series(1, 3) AS bid")
                    .expect("parse"),
            )
            .expect("insert select");
        assert_eq!(
            result,
            QueryResult::Command {
                tag: "INSERT 0 3".to_owned()
            }
        );
        let result = engine
            .execute(parse("SELECT * FROM t ORDER BY bid").expect("parse"))
            .expect("select");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1), Value::Int64(0)],
                vec![Value::Int64(2), Value::Int64(0)],
                vec![Value::Int64(3), Value::Int64(0)]
            ]
        );
    }

    #[test]
    fn insert_select_from_joined_query() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE orgs (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create orgs");
        engine
            .execute(parse("CREATE TABLE users (id INT PRIMARY KEY, org_id INT)").expect("parse"))
            .expect("create users");
        engine
            .execute(
                parse("CREATE TABLE summary (id INT PRIMARY KEY, org_name TEXT)").expect("parse"),
            )
            .expect("create summary");
        engine
            .execute(parse("INSERT INTO orgs VALUES (10, 'Acme')").expect("parse"))
            .expect("seed org");
        engine
            .execute(parse("INSERT INTO users VALUES (1, 10)").expect("parse"))
            .expect("seed user");
        let result = engine
            .execute(
                parse(
                    "INSERT INTO summary SELECT users.id, orgs.name FROM users INNER JOIN orgs ON users.org_id = orgs.id",
                )
                .expect("parse"),
            )
            .expect("insert select");
        assert_eq!(
            result,
            QueryResult::Command {
                tag: "INSERT 0 1".to_owned()
            }
        );
        let result = engine
            .execute(parse("SELECT * FROM summary").expect("parse"))
            .expect("select");
        assert_eq!(
            result,
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "org_name".to_owned()],
                column_types: vec![],
                command_tag: None,
                rows: vec![vec![Value::Int64(1), Value::Text("Acme".to_owned())]],
            }
        );
    }

    #[test]
    fn insert_select_column_count_mismatch_is_42601_even_when_empty() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE staging (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create staging");
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create accounts");
        let commits_before = engine.commits().len();
        let result = engine.execute(
            parse("INSERT INTO accounts (id, name) SELECT id FROM staging").expect("parse"),
        );
        assert!(
            matches!(result, Err(OpenDbError::Sql(ref message)) if message.starts_with("42601:")),
            "got {result:?}"
        );
        assert_eq!(engine.commits().len(), commits_before);
    }

    #[test]
    fn insert_select_type_mismatch_is_42804_and_atomic() {
        let mut engine = SqlEngine::default();
        engine
            .execute(
                parse("CREATE TABLE staging (id INT PRIMARY KEY, flag BOOLEAN)").expect("parse"),
            )
            .expect("create staging");
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, flag INT)").expect("parse"))
            .expect("create accounts");
        engine
            .execute(parse("INSERT INTO staging VALUES (1, TRUE)").expect("parse"))
            .expect("seed");
        let commits_before = engine.commits().len();
        let result =
            engine.execute(parse("INSERT INTO accounts SELECT * FROM staging").expect("parse"));
        assert!(
            matches!(result, Err(OpenDbError::InvalidInput(ref message)) if message.starts_with("42804:")),
            "got {result:?}"
        );
        assert_eq!(engine.commits().len(), commits_before);
    }

    #[test]
    fn insert_select_not_null_violation_is_23502_and_atomic() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE staging (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create staging");
        engine
            .execute(
                parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT NOT NULL)")
                    .expect("parse"),
            )
            .expect("create accounts");
        engine
            .execute(parse("INSERT INTO staging VALUES (1, NULL)").expect("parse"))
            .expect("seed");
        let commits_before = engine.commits().len();
        let result =
            engine.execute(parse("INSERT INTO accounts SELECT * FROM staging").expect("parse"));
        assert!(
            matches!(
                result,
                Err(OpenDbError::NotNullViolation { ref column, .. }) if column == "name"
            ),
            "got {result:?}"
        );
        assert_eq!(engine.commits().len(), commits_before);
    }

    #[test]
    fn insert_select_duplicate_pk_is_23505_and_atomic() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE staging (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create staging");
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create accounts");
        engine
            .execute(parse("INSERT INTO accounts VALUES (2, 'existing')").expect("parse"))
            .expect("seed target");
        for (id, name) in [(1, "a"), (2, "b"), (3, "c")] {
            engine
                .execute(
                    parse(&format!("INSERT INTO staging VALUES ({id}, '{name}')")).expect("parse"),
                )
                .expect("seed staging");
        }
        let commits_before = engine.commits().len();
        let result =
            engine.execute(parse("INSERT INTO accounts SELECT * FROM staging").expect("parse"));
        assert!(
            matches!(
                result,
                Err(OpenDbError::DuplicateKey { ref constraint, .. }) if constraint == "accounts_pkey"
            ),
            "got {result:?}"
        );
        assert_eq!(engine.commits().len(), commits_before);
        let result = engine
            .execute(parse("SELECT * FROM accounts").expect("parse"))
            .expect("select");
        let QueryResult::Rows { rows, .. } = result else {
            panic!("expected Rows");
        };
        assert_eq!(
            rows,
            vec![vec![Value::Int64(2), Value::Text("existing".to_owned())]]
        );

        // A self-insert duplicates every key and also writes nothing.
        let result =
            engine.execute(parse("INSERT INTO accounts SELECT * FROM accounts").expect("parse"));
        assert!(
            matches!(
                result,
                Err(OpenDbError::DuplicateKey { ref constraint, .. }) if constraint == "accounts_pkey"
            ),
            "got {result:?}"
        );
    }

    #[test]
    fn insert_select_fk_violation_is_23503_and_atomic() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE orgs (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create orgs");
        engine
            .execute(parse("CREATE TABLE users (id INT PRIMARY KEY, org_id INT)").expect("parse"))
            .expect("create users");
        engine
            .execute(
                parse(
                    "ALTER TABLE users ADD CONSTRAINT users_org_fk FOREIGN KEY (org_id) REFERENCES orgs (id)",
                )
                .expect("parse"),
            )
            .expect("add fk");
        engine
            .execute(parse("CREATE TABLE staging (id INT PRIMARY KEY, org_id INT)").expect("parse"))
            .expect("create staging");
        engine
            .execute(parse("INSERT INTO staging VALUES (1, 99)").expect("parse"))
            .expect("seed");
        let commits_before = engine.commits().len();
        let result =
            engine.execute(parse("INSERT INTO users SELECT * FROM staging").expect("parse"));
        assert!(
            matches!(result, Err(OpenDbError::InvalidInput(ref message)) if message.starts_with("23503:")),
            "got {result:?}"
        );
        assert_eq!(engine.commits().len(), commits_before);
    }

    #[test]
    fn insert_select_returning_and_empty_source() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create");
        let result = engine
            .execute(
                parse(
                    "INSERT INTO t (id) SELECT * FROM generate_series(1, 2) AS g(n) RETURNING id",
                )
                .expect("parse"),
            )
            .expect("insert select");
        assert!(matches!(
            &result,
            QueryResult::Rows { command_tag: Some(tag), .. } if tag == "INSERT 0 2"
        ));
        assert_eq!(
            result,
            QueryResult::Rows {
                columns: vec!["id".to_owned()],
                column_types: vec![ColumnType::Int64],
                command_tag: Some("INSERT 0 2".to_owned()),
                rows: vec![vec![Value::Int64(1)], vec![Value::Int64(2)]],
            }
        );

        let result = engine
            .execute(
                parse(
                    "INSERT INTO t (id) SELECT * FROM generate_series(1, 2) AS g(n) WHERE n > 10",
                )
                .expect("parse"),
            )
            .expect("empty insert select");
        assert_eq!(
            result,
            QueryResult::Command {
                tag: "INSERT 0 0".to_owned()
            }
        );

        let result = engine
            .execute(
                parse("INSERT INTO t (id) SELECT * FROM generate_series(1, 2) AS g(n) WHERE n > 10 RETURNING id")
                    .expect("parse"),
            )
            .expect("empty returning");
        assert_eq!(
            result,
            QueryResult::Rows {
                columns: vec!["id".to_owned()],
                column_types: vec![ColumnType::Int64],
                command_tag: Some("INSERT 0 0".to_owned()),
                rows: vec![],
            }
        );
    }

    #[test]
    fn review_sql23_implicit_targets_use_defaults_and_nulls() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT DEFAULT 'default', note TEXT)",
            "INSERT INTO t SELECT 1",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        let QueryResult::Rows { rows, .. } =
            engine.execute(parse("SELECT * FROM t").unwrap()).unwrap()
        else {
            panic!("expected rows");
        };
        assert_eq!(
            rows,
            vec![vec![
                Value::Int64(1),
                Value::Text("default".into()),
                Value::Null
            ]]
        );
    }

    #[test]
    fn review_sql23_empty_source_checks_types_and_targets() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE src (id BIGINT PRIMARY KEY, label TEXT)",
            "CREATE TABLE dst (id BIGINT PRIMARY KEY)",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        let before = engine.commits().len();
        for (sql, code) in [
            ("INSERT INTO dst SELECT label FROM src", "42804"),
            ("INSERT INTO dst (missing) SELECT id FROM src", "42703"),
            ("INSERT INTO dst (id, id) SELECT id, id FROM src", "42701"),
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(
                error.to_string().contains(&format!("{code}:")),
                "{sql}: {error}"
            );
        }
        assert_eq!(engine.commits().len(), before);
    }

    #[test]
    fn review_sql23_numeric_assignment_rounds_and_checks_range() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id BIGINT PRIMARY KEY)").unwrap())
            .unwrap();
        for (source, expected) in [("1.0", 1), ("-2.5", -3)] {
            let sql = format!("INSERT INTO t SELECT {source} RETURNING id");
            let QueryResult::Rows { rows, .. } = engine.execute(parse(&sql).unwrap()).unwrap()
            else {
                panic!("expected rows");
            };
            assert_eq!(rows, vec![vec![Value::Int64(expected)]]);
        }
        let before = engine.commits().len();
        let error = engine
            .execute(parse("INSERT INTO t SELECT 9223372036854775808").unwrap())
            .unwrap_err();
        assert!(error.to_string().contains("22003:"), "{error}");
        assert_eq!(engine.commits().len(), before);
    }

    #[test]
    fn review_sql23_table_source_stops_at_the_bound() {
        let mut engine = SqlEngine::default().with_max_source_rows(2);
        for sql in [
            "CREATE TABLE src (id BIGINT PRIMARY KEY, label TEXT)",
            "CREATE TABLE dst (id BIGINT PRIMARY KEY)",
            "INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, NULL)",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        let sql =
            "INSERT INTO dst SELECT id FROM src WHERE jsonb_build_object(label, id) IS NOT NULL";
        let error = engine.execute(parse(sql).unwrap()).unwrap_err();
        assert!(error.to_string().contains("54000:"), "{error}");
        let sql = "INSERT INTO dst SELECT id FROM src LIMIT 2 OFFSET 1";
        assert_eq!(
            engine.execute(parse(sql).unwrap()).unwrap(),
            QueryResult::Command {
                tag: "INSERT 0 2".into()
            }
        );
    }

    #[test]
    fn review_sql23_series_validates_qualified_references() {
        let mut engine = SqlEngine::default();
        for sql in [
            "SELECT wrong.n FROM generate_series(1, 3) AS g(n)",
            "SELECT (wrong.n) FROM generate_series(3, 1) AS g(n)",
            "SELECT n FROM generate_series(1, 3) AS g(n) WHERE wrong.n > 1",
            "SELECT n FROM generate_series(1, 3) AS g(n) ORDER BY wrong.n",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("42P01:"), "{sql}: {error}");
        }
        let QueryResult::Rows { columns, rows, .. } = engine
            .execute(parse("SELECT g.n FROM generate_series(1, 3) AS g(n) WHERE g.n > 2").unwrap())
            .unwrap()
        else {
            panic!("expected rows");
        };
        assert_eq!(columns, vec!["n"]);
        assert_eq!(rows, vec![vec![Value::Int64(3)]]);
    }

    #[test]
    fn review_sql23_empty_results_keep_bigint_metadata() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE t (id BIGINT PRIMARY KEY)").unwrap())
            .unwrap();
        for sql in [
            "SELECT * FROM generate_series(3, 1)",
            "INSERT INTO t SELECT * FROM generate_series(3, 1) RETURNING id",
        ] {
            let QueryResult::Rows {
                column_types, rows, ..
            } = engine.execute(parse(sql).unwrap()).unwrap()
            else {
                panic!("expected rows");
            };
            assert!(rows.is_empty());
            assert_eq!(column_types, vec![ColumnType::Int64], "{sql}");
        }
    }

    #[test]
    fn insert_select_source_bound_is_54000() {
        let mut engine = SqlEngine::default().with_max_source_rows(2);
        engine
            .execute(parse("CREATE TABLE staging (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create staging");
        engine
            .execute(parse("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)").expect("parse"))
            .expect("create accounts");
        for id in 1..=3 {
            engine
                .execute(
                    parse(&format!("INSERT INTO staging VALUES ({id}, 'n{id}')")).expect("parse"),
                )
                .expect("seed staging");
        }
        let commits_before = engine.commits().len();
        let result =
            engine.execute(parse("INSERT INTO accounts SELECT * FROM staging").expect("parse"));
        assert!(
            matches!(result, Err(OpenDbError::Sql(ref message)) if message.starts_with("54000:")),
            "got {result:?}"
        );
        assert_eq!(engine.commits().len(), commits_before);
    }

    #[test]
    fn review_r2_unknown_literal_takes_the_target_type() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE whole (id BIGINT PRIMARY KEY)",
            "CREATE TABLE labels (id BIGINT PRIMARY KEY, label TEXT)",
            "CREATE TABLE measured (id BIGINT PRIMARY KEY, ratio DOUBLE PRECISION, enabled BOOLEAN)",
            "INSERT INTO labels VALUES (1, '42')",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        // A bare text literal is `unknown` in PostgreSQL, so the target
        // column type supplies the input function instead of a 42804.
        let QueryResult::Rows { rows, .. } = engine
            .execute(parse("INSERT INTO whole SELECT '42' RETURNING id").unwrap())
            .unwrap()
        else {
            panic!("expected rows");
        };
        assert_eq!(rows, vec![vec![Value::Int64(42)]]);
        let QueryResult::Rows { rows, .. } = engine
            .execute(parse("INSERT INTO measured SELECT 1, '2.5', 't' RETURNING *").unwrap())
            .unwrap()
        else {
            panic!("expected rows");
        };
        assert_eq!(
            rows,
            vec![vec![
                Value::Int64(1),
                Value::Float64(2.5),
                Value::Bool(true)
            ]]
        );
        // A typed text column keeps PostgreSQL's 42804 rejection, and an
        // input the target cannot parse reports its input-function error.
        let error = engine
            .execute(parse("INSERT INTO whole SELECT label FROM labels").unwrap())
            .unwrap_err();
        assert!(error.to_string().contains("42804:"), "{error}");
        let commits_before = engine.commits().len();
        let error = engine
            .execute(parse("INSERT INTO whole SELECT 'forty-two'").unwrap())
            .unwrap_err();
        assert!(error.to_string().contains("22P02:"), "{error}");
        assert_eq!(engine.commits().len(), commits_before);
    }

    #[test]
    fn review_r2_float_column_rounds_ties_to_even() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE readings (id BIGINT PRIMARY KEY, ratio DOUBLE PRECISION)",
            "CREATE TABLE whole (id BIGINT PRIMARY KEY)",
            "INSERT INTO readings VALUES (1, 2.5), (2, 3.5), (3, -2.5), (4, 0.5)",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        // A typed DOUBLE PRECISION value rounds ties to even, as float8 ->
        // int8 does in PostgreSQL.
        let QueryResult::Rows { rows, .. } = engine
            .execute(parse("INSERT INTO whole SELECT ratio FROM readings RETURNING id").unwrap())
            .unwrap()
        else {
            panic!("expected rows");
        };
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(2)],
                vec![Value::Int64(4)],
                vec![Value::Int64(-2)],
                vec![Value::Int64(0)],
            ]
        );
        // A bare decimal constant is `numeric`, which rounds half away from
        // zero on assignment.
        let QueryResult::Rows { rows, .. } = engine
            .execute(parse("INSERT INTO whole SELECT 2.5 RETURNING id").unwrap())
            .unwrap()
        else {
            panic!("expected rows");
        };
        assert_eq!(rows, vec![vec![Value::Int64(3)]]);
    }

    #[test]
    fn review_r2_insert_select_reserves_keys_before_validation() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE staging (id BIGINT PRIMARY KEY, label TEXT)",
            "CREATE TABLE accounts (id BIGINT PRIMARY KEY, label TEXT)",
            "ALTER TABLE accounts ADD CONSTRAINT accounts_label_unique UNIQUE (label)",
            "INSERT INTO accounts VALUES (2, 'existing')",
            "INSERT INTO staging VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        let mut requested: Vec<(String, String, String)> = Vec::new();
        let result = engine.prepare_with_reservation(
            parse("INSERT INTO accounts SELECT * FROM staging").unwrap(),
            |keys| {
                requested.extend(keys);
                Ok(())
            },
        );
        assert!(
            matches!(
                result,
                Err(OpenDbError::DuplicateKey { ref constraint, .. })
                    if constraint == "accounts_pkey"
            ),
            "got {result:?}"
        );
        // Every row reserves its primary and unique keys before the record
        // is validated, so the duplicate surfaces only afterwards. A unique
        // key length-prefixes each part, hence `1:a` for the label `a`.
        let key = |constraint: &str, value: &str| {
            (
                "accounts".to_owned(),
                constraint.to_owned(),
                value.to_owned(),
            )
        };
        assert_eq!(
            requested,
            vec![
                key("accounts_pkey", "1"),
                key("accounts_label_unique", "1:a"),
                key("accounts_pkey", "2"),
                key("accounts_label_unique", "1:b"),
                key("accounts_pkey", "3"),
                key("accounts_label_unique", "1:c"),
            ]
        );
        // A reservation that has to wait stops the statement before the
        // duplicate check, exactly like INSERT VALUES.
        let error = engine
            .prepare_with_reservation(
                parse("INSERT INTO accounts SELECT * FROM staging").unwrap(),
                |_| Err(OpenDbError::Sql("waiting for key reservation".to_owned())),
            )
            .unwrap_err();
        assert!(
            error.to_string().contains("waiting for key reservation"),
            "{error}"
        );
    }

    #[test]
    fn review_r2_series_bound_precedes_the_candidate_row() {
        // A zero bound makes every candidate excess, so both the scan limit
        // and the materialization check have to run before the candidate is
        // projected or filtered: 54000 wins over their errors.
        let mut engine = SqlEngine::default().with_max_source_rows(0);
        for sql in [
            "SELECT n || n FROM generate_series(1, 3) AS g(n) LIMIT 1",
            "SELECT n FROM generate_series(1, 3) AS g(n) WHERE jsonb_build_object(n) IS NOT NULL LIMIT 1",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("54000:"), "{sql}: {error}");
        }
    }

    #[test]
    fn review_r3_bigint_literal_overflow_is_22003() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE whole (id BIGINT PRIMARY KEY)").unwrap())
            .unwrap();
        let commits_before = engine.commits().len();
        // `int8in` reports a digit string that does not fit as an overflow,
        // so the assignment must not fall back to the 22P02 syntax error.
        for sql in [
            "INSERT INTO whole SELECT '9223372036854775808'",
            "INSERT INTO whole SELECT '-9223372036854775809'",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("22003:"), "{sql}: {error}");
        }
        // A malformed literal that still fits before the bad character
        // keeps the input-function syntax error.
        let error = engine
            .execute(parse("INSERT INTO whole SELECT '9223372036854775807x'").unwrap())
            .unwrap_err();
        assert!(error.to_string().contains("22P02:"), "{error}");
        assert_eq!(engine.commits().len(), commits_before);
    }

    #[test]
    fn review_r3_integer_and_numeric_sources_assign_to_text() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE staging (id BIGINT PRIMARY KEY, whole BIGINT, ratio DOUBLE PRECISION, flag BOOLEAN)",
            "CREATE TABLE labels (id BIGINT PRIMARY KEY, whole TEXT, ratio TEXT, flag TEXT)",
            "INSERT INTO staging VALUES (1, 42, 2.5, TRUE)",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        // PostgreSQL gives every type an automatic I/O assignment cast to a
        // string target, so an integer, numeric or boolean source lands in
        // TEXT as its output text instead of reporting 42804.
        let QueryResult::Rows { rows, .. } = engine
            .execute(parse("INSERT INTO labels SELECT * FROM staging RETURNING *").unwrap())
            .unwrap()
        else {
            panic!("expected rows");
        };
        assert_eq!(
            rows,
            vec![vec![
                Value::Int64(1),
                Value::Text("42".to_owned()),
                Value::Text("2.5".to_owned()),
                Value::Text("true".to_owned()),
            ]]
        );
        // A bare decimal constant is `numeric` and reaches TEXT the same way.
        let QueryResult::Rows { rows, .. } = engine
            .execute(parse("INSERT INTO labels (id, ratio) SELECT 2, 2.5 RETURNING *").unwrap())
            .unwrap()
        else {
            panic!("expected rows");
        };
        assert_eq!(
            rows,
            vec![vec![
                Value::Int64(2),
                Value::Null,
                Value::Text("2.5".to_owned()),
                Value::Null,
            ]]
        );
    }

    #[test]
    fn review_r3_typed_text_source_is_refused_by_jsonb() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE staging (id BIGINT PRIMARY KEY, payload TEXT)",
            r#"CREATE TABLE documents (id BIGINT PRIMARY KEY, payload JSONB)"#,
            r#"INSERT INTO staging VALUES (1, '{"a": 1}')"#,
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        let commits_before = engine.commits().len();
        // JSONB is not a string target and has no `pg_cast` entry from TEXT,
        // so a typed TEXT source is refused at analysis time.
        let error = engine
            .execute(parse("INSERT INTO documents SELECT * FROM staging").unwrap())
            .unwrap_err();
        assert!(error.to_string().contains("42804:"), "{error}");
        assert_eq!(engine.commits().len(), commits_before);
        // An unknown literal is not typed TEXT: JSONB parses it.
        let QueryResult::Rows { rows, .. } = engine
            .execute(parse(r#"INSERT INTO documents SELECT 2, '{"b": 2}' RETURNING *"#).unwrap())
            .unwrap()
        else {
            panic!("expected rows");
        };
        assert_eq!(
            rows,
            vec![vec![
                Value::Int64(2),
                Jsonb::parse(r#"{"b": 2}"#).unwrap().into_value(),
            ]]
        );
    }

    #[test]
    fn review_r4_integer_and_text_sources_do_not_assign_to_timestamp() {
        let mut engine = SqlEngine::default();
        for sql in [
            "CREATE TABLE dst (id BIGINT PRIMARY KEY, at TIMESTAMP)",
            "CREATE TABLE staging (id BIGINT PRIMARY KEY, at TEXT, epoch BIGINT)",
            "INSERT INTO staging VALUES (1, '2024-01-02 03:04:05', 42)",
        ] {
            engine.execute(parse(sql).unwrap()).unwrap();
        }
        let commits_before = engine.commits().len();
        // PostgreSQL has no assignment cast from an integer or from a typed
        // TEXT source to TIMESTAMP, so both are refused at analysis time,
        // before the source query is even read.
        for sql in [
            "INSERT INTO dst SELECT 1, 0",
            "INSERT INTO dst SELECT id, epoch FROM staging",
            "INSERT INTO dst (id, at) SELECT id, at FROM staging",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("42804:"), "{sql}: {error}");
        }
        assert_eq!(engine.commits().len(), commits_before);
        // An `unknown` literal carries no type of its own, so it is still
        // parsed by the target column's TIMESTAMP input function.
        let QueryResult::Rows { rows, .. } = engine
            .execute(parse("INSERT INTO dst SELECT 2, '2024-01-02 03:04:05' RETURNING at").unwrap())
            .unwrap()
        else {
            panic!("expected rows");
        };
        assert!(matches!(rows[0][0], Value::Timestamp(_)), "{rows:?}");
    }

    #[test]
    fn review_r4_bigint_literal_follows_the_postgresql_input_syntax() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE whole (id BIGINT)").unwrap())
            .unwrap();
        // PostgreSQL 16's `int8in` accepts surrounding whitespace, one
        // optional sign, single digit separators, and the `0x`, `0o` and
        // `0b` base prefixes, so every form below assigns a value.
        for (sql, expected) in [
            ("INSERT INTO whole SELECT '1_000' RETURNING id", 1_000),
            ("INSERT INTO whole SELECT '  +42  ' RETURNING id", 42),
            ("INSERT INTO whole SELECT '0x2A' RETURNING id", 42),
            ("INSERT INTO whole SELECT '0o_52' RETURNING id", 42),
            ("INSERT INTO whole SELECT '-0b101010' RETURNING id", -42),
            (
                "INSERT INTO whole SELECT '9_223_372_036_854_775_807' RETURNING id",
                i64::MAX,
            ),
            (
                "INSERT INTO whole SELECT '-9_223_372_036_854_775_808' RETURNING id",
                i64::MIN,
            ),
        ] {
            let QueryResult::Rows { rows, .. } = engine.execute(parse(sql).unwrap()).unwrap()
            else {
                panic!("expected rows for {sql}");
            };
            assert_eq!(rows, vec![vec![Value::Int64(expected)]], "{sql}");
        }
        let commits_before = engine.commits().len();
        // A malformed literal stays the input-function syntax error, and a
        // well-formed one that does not fit is the overflow.
        for sql in [
            "INSERT INTO whole SELECT ''",
            "INSERT INTO whole SELECT '1_'",
            "INSERT INTO whole SELECT '_1'",
            "INSERT INTO whole SELECT '1__0'",
            "INSERT INTO whole SELECT '0x'",
            "INSERT INTO whole SELECT '0x_1_2_'",
            "INSERT INTO whole SELECT '0b102'",
            "INSERT INTO whole SELECT '1 000'",
            "INSERT INTO whole SELECT '+'",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("22P02:"), "{sql}: {error}");
        }
        for sql in [
            "INSERT INTO whole SELECT '9_223_372_036_854_775_808'",
            "INSERT INTO whole SELECT '0x8000_0000_0000_0000'",
            "INSERT INTO whole SELECT '0o1_000_000_000_000_000_000_000'",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("22003:"), "{sql}: {error}");
        }
        assert_eq!(engine.commits().len(), commits_before);
    }

    #[test]
    fn review_r5_unknown_literal_is_checked_when_the_source_is_empty() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse(
                "CREATE TABLE dst (id BIGINT, payload JSONB, at TIMESTAMP, flag BOOLEAN, ratio DOUBLE PRECISION)",
            )
            .unwrap())
            .unwrap();
        let commits_before = engine.commits().len();
        // PostgreSQL coerces an `unknown` constant while it analyses the
        // statement, independently of source cardinality, so a literal the
        // target input function rejects fails even though
        // `generate_series(2, 1)` yields no row to assign. Each case keeps
        // the other literals valid, so the named target is the one judged.
        for (sql, code) in [
            (
                "INSERT INTO dst SELECT '9223372036854775808', '{}', '2024-01-02 03:04:05', 'true', '1.5' FROM generate_series(2, 1)",
                "22003:",
            ),
            (
                "INSERT INTO dst SELECT 'abc', '{}', '2024-01-02 03:04:05', 'true', '1.5' FROM generate_series(2, 1)",
                "22P02:",
            ),
            (
                "INSERT INTO dst SELECT '1', 'not json', '2024-01-02 03:04:05', 'true', '1.5' FROM generate_series(2, 1)",
                "22P02:",
            ),
            (
                "INSERT INTO dst SELECT '1', '{}', 'not-a-time', 'true', '1.5' FROM generate_series(2, 1)",
                "42804:",
            ),
            (
                "INSERT INTO dst SELECT '1', '{}', '2024-01-02 03:04:05', 'maybe', '1.5' FROM generate_series(2, 1)",
                "22P02:",
            ),
            (
                "INSERT INTO dst SELECT '1', '{}', '2024-01-02 03:04:05', 'true', 'abc' FROM generate_series(2, 1)",
                "22P02:",
            ),
            (
                "INSERT INTO dst (id) SELECT '12x' FROM generate_series(2, 1)",
                "22P02:",
            ),
            (
                "INSERT INTO dst (id) SELECT 'abc' FROM generate_series(1, 3) AS g(n) WHERE n > 10",
                "22P02:",
            ),
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains(code), "{sql}: {error}");
        }
        assert_eq!(engine.commits().len(), commits_before);
        // Literals every target input function accepts still insert the
        // zero rows the empty source produces.
        let result = engine
            .execute(parse(
                "INSERT INTO dst SELECT '42', '{}', '2024-01-02 03:04:05', 'true', '1.5' FROM generate_series(2, 1)",
            )
            .unwrap())
            .unwrap();
        assert!(matches!(result, QueryResult::Command { tag } if tag == "INSERT 0 0"));
        assert_eq!(engine.commits().len(), commits_before);
    }

    #[test]
    fn review_r6_bigint_trailing_syntax_error_precedes_the_signed_range_check() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE whole (id BIGINT)").unwrap())
            .unwrap();
        let commits_before = engine.commits().len();
        // PostgreSQL 16's `pg_strtoint64_safe` (numutils.c) checks the
        // accumulator capacity during the scan — a magnitude already past
        // 2^63 / radix before a digit is 22003 at once — but validates the
        // final signed range only after the whole token is validated, so
        // trailing syntax errors win over the signed range while the
        // magnitude still fits the accumulator capacity.
        for sql in [
            "INSERT INTO whole SELECT '9223372036854775808x'",
            "INSERT INTO whole SELECT '9223372036854775809x'",
            "INSERT INTO whole SELECT '-9223372036854775809x'",
            "INSERT INTO whole SELECT '9223372036854775808_'",
            "INSERT INTO whole SELECT '922337203685477581_x'",
            "INSERT INTO whole SELECT '0x8000000000000000x'",
            "INSERT INTO whole SELECT '0x800000000000000fx'",
            "INSERT INTO whole SELECT '9223372036854775807x'",
            "INSERT INTO whole SELECT '-9223372036854775808x'",
            "INSERT INTO whole SELECT '12x999999999999999999999'",
            "INSERT INTO whole SELECT '0x7fffffffffffffffx'",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("22P02:"), "{sql}: {error}");
        }
        // The capacity overflow fires during the scan, ahead of every
        // character after the digit that crosses it.
        for sql in [
            "INSERT INTO whole SELECT '9223372036854775810x'",
            "INSERT INTO whole SELECT '92233720368547758080x'",
            "INSERT INTO whole SELECT '10000000000000000000x'",
            "INSERT INTO whole SELECT '9223372036854775810__1'",
            "INSERT INTO whole SELECT '18446744073709551615__1'",
            "INSERT INTO whole SELECT '999999999999999999999999999999x'",
            "INSERT INTO whole SELECT '0x8000000000000010x'",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("22003:"), "{sql}: {error}");
        }
        // A syntactically clean token is judged by the signed range.
        for sql in [
            "INSERT INTO whole SELECT '9223372036854775808'",
            "INSERT INTO whole SELECT '-9223372036854775809'",
            "INSERT INTO whole SELECT '92233720368547758080'",
            "INSERT INTO whole SELECT '0x8000000000000000'",
            "INSERT INTO whole SELECT '999999999999999999999999999999'",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("22003:"), "{sql}: {error}");
        }
        assert_eq!(engine.commits().len(), commits_before);
    }

    #[test]
    fn review_r6_float_literal_overflow_and_underflow_are_22003() {
        let mut engine = SqlEngine::default();
        engine
            .execute(parse("CREATE TABLE measured (ratio DOUBLE PRECISION)").unwrap())
            .unwrap();
        let commits_before = engine.commits().len();
        // PostgreSQL's `float8in` reports a numeric literal that overflows
        // DOUBLE PRECISION, or underflows all the way to zero, as 22003;
        // the intentional Infinity and NaN spellings stay accepted.
        for sql in [
            "INSERT INTO measured SELECT '1e999'",
            "INSERT INTO measured SELECT '-1e999'",
            "INSERT INTO measured SELECT '1.7976931348623159e308'",
            "INSERT INTO measured SELECT '1e-999'",
            "INSERT INTO measured SELECT '-1e-999'",
            "INSERT INTO measured SELECT '2e-324'",
            "INSERT INTO measured SELECT '1e999x'",
            "INSERT INTO measured SELECT '1e999' FROM generate_series(2, 1)",
            "INSERT INTO measured SELECT '1e-999' FROM generate_series(2, 1)",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("22003:"), "{sql}: {error}");
        }
        for sql in [
            "INSERT INTO measured SELECT 'abc'",
            "INSERT INTO measured SELECT 'nanx'",
            "INSERT INTO measured SELECT '1.5x'",
        ] {
            let error = engine.execute(parse(sql).unwrap()).unwrap_err();
            assert!(error.to_string().contains("22P02:"), "{sql}: {error}");
        }
        assert_eq!(engine.commits().len(), commits_before);
        for (sql, expected) in [
            (
                "INSERT INTO measured SELECT 'Infinity' RETURNING ratio",
                Value::Float64(f64::INFINITY),
            ),
            (
                "INSERT INTO measured SELECT '-Infinity' RETURNING ratio",
                Value::Float64(f64::NEG_INFINITY),
            ),
            (
                "INSERT INTO measured SELECT '+Infinity' RETURNING ratio",
                Value::Float64(f64::INFINITY),
            ),
            (
                "INSERT INTO measured SELECT 'inf' RETURNING ratio",
                Value::Float64(f64::INFINITY),
            ),
            (
                "INSERT INTO measured SELECT '1.7976931348623157e308' RETURNING ratio",
                Value::Float64(f64::MAX),
            ),
            (
                "INSERT INTO measured SELECT '0e999' RETURNING ratio",
                Value::Float64(0.0),
            ),
            (
                "INSERT INTO measured SELECT '0e-999' RETURNING ratio",
                Value::Float64(0.0),
            ),
        ] {
            let QueryResult::Rows { rows, .. } = engine.execute(parse(sql).unwrap()).unwrap()
            else {
                panic!("expected rows for {sql}");
            };
            assert_eq!(rows, vec![vec![expected]], "{sql}");
        }
        // A subnormal result is in range: only underflow to zero errors.
        for sql in [
            "INSERT INTO measured SELECT '1e-320' RETURNING ratio",
            "INSERT INTO measured SELECT '2.5e-324' RETURNING ratio",
        ] {
            let QueryResult::Rows { rows, .. } = engine.execute(parse(sql).unwrap()).unwrap()
            else {
                panic!("expected rows for {sql}");
            };
            let [row] = rows.as_slice() else {
                panic!("expected one row for {sql}: {rows:?}");
            };
            let [Value::Float64(v)] = row.as_slice() else {
                panic!("expected one float for {sql}: {row:?}");
            };
            assert!(*v != 0.0 && v.is_subnormal(), "{sql}: {v}");
        }
        let QueryResult::Rows { rows, .. } = engine
            .execute(parse("INSERT INTO measured SELECT 'NaN' RETURNING ratio").unwrap())
            .unwrap()
        else {
            panic!("expected rows");
        };
        let [row] = rows.as_slice() else {
            panic!("expected one row: {rows:?}");
        };
        let [Value::Float64(v)] = row.as_slice() else {
            panic!("expected one float: {row:?}");
        };
        assert!(v.is_nan(), "{v}");
    }
}
