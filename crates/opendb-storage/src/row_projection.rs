use crate::commit_stream::{
    AlterTableOp, ColumnDefinition, ColumnType, ColumnValue, CommitRecord, ConstraintKind,
    IndexDescriptor, Mutation, NamedConstraint, ReferentialAction, Value,
};
use std::sync::Arc;

struct FkDependent {
    table: String,
    key: String,
    columns: Vec<String>,
    update_values: Vec<Value>,
    constraint_name: String,
    action: ReferentialAction,
    reservation: Option<ProjectionReservation>,
}
use crate::jsonb::{Jsonb, canonical_json_number};
use opendb_common::{OpenDbError, OpenDbResult};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write;

type RowUpdate = ((String, String), PendingFkUpdate);

#[derive(Default)]
struct PendingFkUpdate {
    assignments: Vec<ColumnValue>,
    reservations: ProjectionReservations,
}
pub type ReserveUpdateKeys<'a> = dyn FnMut(Vec<WriteKey>) -> OpenDbResult<()> + 'a;
pub type ProjectionReservation = Box<dyn std::fmt::Debug + Send + Sync>;
pub type ReserveProjection<'a> =
    dyn FnMut(ProjectionAllocation<'_>) -> OpenDbResult<ProjectionReservation> + 'a;

// A clone receives its own reservation when the executor copies data.
#[derive(Debug, Default)]
struct ProjectionReservations(Vec<ProjectionReservation>);

impl Clone for ProjectionReservations {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for ProjectionReservations {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

pub enum ProjectionAllocation<'a> {
    TableIndex(&'a BTreeMap<String, Arc<Table>>),
    Table(&'a Table),
    Row(&'a BTreeMap<String, Value>),
    Values(&'a [ColumnValue]),
    ForeignKeyDependent {
        metadata_bytes: usize,
        values: &'a mut dyn Iterator<Item = &'a Value>,
    },
}

#[derive(Default)]
struct CascadingUpdate<'a, 'reserve, 'budget> {
    changed: Vec<(String, String)>,
    pending: VecDeque<RowUpdate>,
    reserve: Option<&'a mut ReserveUpdateKeys<'reserve>>,
    budget: Option<&'a mut ReserveProjection<'budget>>,
}

// Snapshot field classification (ODB-RAFT-09a, spec UNVERIFIED-2).
// Persisted in an ODS1 snapshot (see `RowProjection::from_snapshot_parts`):
//   `Table.columns`, `Table.rows`, `Table.constraints`, `Table.indexes`,
//   `Table.generation`, `Table.legacy_json_keys`,
//   `ProjectedTables.entries` (the table map itself), and
//   `RowProjection.next_table_generation`.
// Runtime-only, decoded empty:
//   `Table.reservations` and `ProjectedTables.reservations` hold
//   `ProjectionReservation` budget tokens for executor work already in
//   flight; cloning a projection drops them and equality ignores them,
//   so a restored projection starts with none, exactly like a clone.
// `legacy_json_keys` is persisted rather than runtime-only because it
// changes primary-key conflict checks for rows stored under
// pre-canonical JSON key spellings.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Table {
    pub columns: Vec<ColumnDefinition>,
    pub rows: BTreeMap<String, BTreeMap<String, Value>>,
    pub constraints: Vec<NamedConstraint>,
    pub indexes: Vec<IndexDescriptor>,
    /// Assigned at creation and carried through RENAME and checkpoints.
    pub generation: u64,
    legacy_json_keys: bool,
    reservations: ProjectionReservations,
}

/// Decoded parts of one table: every persisted `Table` field (see the
/// classification comment on `Table`). `RowProjection::from_snapshot_parts`
/// turns these back into a `Table` with empty runtime reservations,
/// re-running the invariants `apply` maintains instead of trusting the
/// stored bytes.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableSnapshotParts {
    pub columns: Vec<ColumnDefinition>,
    pub rows: BTreeMap<String, BTreeMap<String, Value>>,
    pub constraints: Vec<NamedConstraint>,
    pub indexes: Vec<IndexDescriptor>,
    pub generation: u64,
    pub legacy_json_keys: bool,
}

pub enum ConflictArbiter {
    PrimaryKey,
    Unique(usize),
}

/// A primary or unique key in a table's constraint namespace.
pub type WriteKey = (String, String, String);

impl Table {
    pub fn column_names(&self) -> Vec<String> {
        self.columns
            .iter()
            .map(|column| column.name.clone())
            .collect()
    }

    pub fn column_types(&self) -> Vec<ColumnType> {
        self.columns
            .iter()
            .map(|column| column.data_type.clone())
            .collect()
    }

    pub fn primary_key_columns(&self) -> Vec<(usize, &ColumnDefinition)> {
        let mut columns: Vec<_> = self
            .columns
            .iter()
            .enumerate()
            .filter(|(_, column)| column.primary_key)
            .collect();
        columns.sort_unstable_by_key(|(_, column)| column.primary_key_position);
        columns
    }

    pub fn primary_key_index(&self) -> Option<usize> {
        self.columns.iter().position(|column| column.primary_key)
    }

    pub fn primary_key_column(&self) -> Option<&ColumnDefinition> {
        self.primary_key_index().map(|index| &self.columns[index])
    }

    pub fn is_composite(&self) -> bool {
        self.columns
            .iter()
            .any(|column| column.primary_key_position.is_some())
    }

    pub fn row_key<'a>(
        &self,
        mut value_for: impl FnMut(usize, &ColumnDefinition) -> Option<&'a Value>,
    ) -> Option<String> {
        if !self.is_composite() {
            let index = self.primary_key_index()?;
            return Some(constraint_key(value_for(index, &self.columns[index])?));
        }
        let mut key = String::new();
        for (index, column) in self.primary_key_columns() {
            let value = value_for(index, column)?;
            if value.is_null() {
                return None;
            }
            let part = match value {
                Value::Float64(value) if *value == 0.0 => "0".to_owned(),
                value => constraint_key(value),
            };
            // Length-prefix each value so separators inside text cannot collide.
            write!(&mut key, "{}:{part}", part.len()).expect("writing to String");
        }
        Some(key)
    }

    pub fn primary_key_name(&self, table: &str) -> String {
        self.columns
            .iter()
            .find_map(|column| column.primary_key_name.clone())
            .unwrap_or_else(|| format!("{table}_pkey"))
    }

    pub fn write_keys<'a>(
        &self,
        table: &str,
        value_for: impl Fn(&str) -> Option<&'a Value>,
    ) -> Vec<WriteKey> {
        let mut keys = Vec::new();
        if let Some(key) = self.row_key(|_, column| value_for(&column.name)) {
            keys.push((table.to_owned(), self.primary_key_name(table), key));
        }
        for constraint in &self.constraints {
            let ConstraintKind::Unique { columns } = &constraint.kind else {
                continue;
            };
            let mut key = String::new();
            for column in columns {
                let value = value_for(column).unwrap_or(&Value::Null);
                if value.is_null() {
                    key.clear();
                    break;
                }
                let part = match value {
                    Value::Float64(value) if *value == 0.0 => "0".to_owned(),
                    value => constraint_key(value),
                };
                write!(&mut key, "{}:{part}", part.len()).expect("writing to String");
            }
            if !key.is_empty() {
                keys.push((table.to_owned(), constraint.name.clone(), key));
            }
        }
        keys
    }

    pub fn is_constraint_column(&self, name: &str) -> bool {
        self.columns
            .iter()
            .any(|column| column.primary_key && column.name == name)
            || self
                .constraints
                .iter()
                .any(|constraint| match &constraint.kind {
                    ConstraintKind::Unique { columns }
                    | ConstraintKind::ForeignKey { columns, .. } => {
                        columns.iter().any(|column| column == name)
                    }
                })
    }

    pub fn has_legacy_json_keys(&self) -> bool {
        self.legacy_json_keys
    }

    fn has_primary_key_conflict(&self, key: &str, excluded: Option<&str>) -> bool {
        (Some(key) != excluded && self.rows.contains_key(key))
            || (self.legacy_json_keys
                && self.rows.iter().any(|(stored, row)| {
                    Some(stored.as_str()) != excluded
                        && self.row_key(|_, column| row.get(&column.name)).as_deref() == Some(key)
                }))
    }

    pub fn has_insert_conflict(
        &self,
        key: &str,
        values: &[crate::commit_stream::ColumnValue],
        arbiters: &[ConflictArbiter],
    ) -> bool {
        arbiters.iter().any(|arbiter| match *arbiter {
            ConflictArbiter::PrimaryKey => self.has_primary_key_conflict(key, None),
            ConflictArbiter::Unique(index) => {
                let Some(NamedConstraint {
                    kind: ConstraintKind::Unique { columns },
                    ..
                }) = self.constraints.get(index)
                else {
                    return false;
                };
                let candidate = columns
                    .iter()
                    .map(|name| {
                        values
                            .iter()
                            .find(|cv| &cv.column == name)
                            .map_or(&Value::Null, |cv| &cv.value)
                    })
                    .collect::<Vec<_>>();
                has_unique_conflict(&self.rows, None, columns, &candidate, values_equal)
            }
        })
    }

    /// Translate physical keys written before JSON numbers were canonicalized.
    fn normalize_stored_key(&self, mut stored: &str) -> Option<String> {
        if !self.is_composite() {
            if self.primary_key_column()?.data_type != ColumnType::Json {
                return None;
            }
            return Jsonb::parse_wal(stored)
                .ok()
                .map(|value| value.canonical_key());
        }
        if !self
            .columns
            .iter()
            .any(|column| column.primary_key && column.data_type == ColumnType::Json)
        {
            return None;
        }
        let mut key = String::new();
        for (_, column) in self.primary_key_columns() {
            let (len, rest) = stored.split_once(':')?;
            let (part, tail) = rest.split_at_checked(len.parse().ok()?)?;
            stored = tail;
            if column.data_type == ColumnType::Json {
                let canonical = Jsonb::parse_wal(part).ok()?.canonical_key();
                write!(&mut key, "{}:{canonical}", canonical.len()).expect("writing to String");
            } else {
                write!(&mut key, "{}:{part}", part.len()).expect("writing to String");
            }
        }
        stored.is_empty().then_some(key)
    }

    fn duplicate_key(&self, table: &str, row: &BTreeMap<String, Value>) -> OpenDbError {
        let (names, values): (Vec<_>, Vec<_>) = self
            .primary_key_columns()
            .into_iter()
            .map(|(_, column)| (column.name.as_str(), value_to_key(&row[&column.name])))
            .unzip();
        OpenDbError::DuplicateKey {
            constraint: self.primary_key_name(table),
            detail: format!(
                "Key ({})=({}) already exists.",
                names.join(", "),
                values.join(", ")
            ),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RowProjection {
    tables: Arc<ProjectedTables>,
    next_table_generation: u64,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct ProjectedTables {
    entries: BTreeMap<String, Arc<Table>>,
    reservations: ProjectionReservations,
}

impl std::ops::Deref for ProjectedTables {
    type Target = BTreeMap<String, Arc<Table>>;

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

impl RowProjection {
    pub fn last_table_generation(&self) -> u64 {
        self.next_table_generation
    }

    pub fn write_keys_since(&self, previous: &Self, records: &[CommitRecord]) -> Vec<WriteKey> {
        let mut keys = Vec::new();
        let mut check_row_changes = false;
        for mutation in records.iter().flat_map(|record| &record.mutations) {
            if let Mutation::InsertRow { table, values, .. } = mutation
                && let Some(state) = self
                    .tables
                    .get(table)
                    .or_else(|| previous.tables.get(table))
            {
                keys.extend(state.write_keys(table, |column| {
                    values
                        .iter()
                        .find(|value| value.column == column)
                        .map(|value| &value.value)
                }));
            } else {
                check_row_changes = true;
            }
        }
        if !check_row_changes {
            return keys;
        }
        // Updates and deletes may also change rows through referential actions.
        for (from, to) in [(previous, self), (self, previous)] {
            for (name, table) in from.tables.iter() {
                let other = to.tables.get(name);
                for (physical_key, row) in &table.rows {
                    if other.and_then(|table| table.rows.get(physical_key)) == Some(row) {
                        continue;
                    }
                    keys.extend(table.write_keys(name, |column| row.get(column)));
                }
            }
        }
        keys
    }

    fn replay_key<'a>(
        &self,
        table: &str,
        key: &'a str,
        semantic_keys: bool,
    ) -> std::borrow::Cow<'a, str> {
        if semantic_keys {
            return key.into();
        }
        if let Some(table) = self.table(table)
            && table.is_composite()
            && !table.rows.contains_key(key)
            && let Some(normalized) = table.normalize_stored_key(key)
        {
            return normalized.into();
        }
        key.into()
    }

    pub fn apply(&mut self, record: &CommitRecord) -> OpenDbResult<()> {
        self.apply_with_update_reservations(record, None)
    }

    pub fn apply_with_update_reservations(
        &mut self,
        record: &CommitRecord,
        reserve: Option<&mut ReserveUpdateKeys<'_>>,
    ) -> OpenDbResult<()> {
        self.apply_with_reservations(record, reserve, None)
    }

    pub fn apply_with_reservations(
        &mut self,
        record: &CommitRecord,
        mut reserve: Option<&mut ReserveUpdateKeys<'_>>,
        mut budget: Option<&mut ReserveProjection<'_>>,
    ) -> OpenDbResult<()> {
        let mut next = self.clone();
        next.apply_inner(record, &mut reserve, &mut budget)?;
        *self = next;
        Ok(())
    }

    fn apply_inner(
        &mut self,
        record: &CommitRecord,
        reserve: &mut Option<&mut ReserveUpdateKeys<'_>>,
        budget: &mut Option<&mut ReserveProjection<'_>>,
    ) -> OpenDbResult<()> {
        let semantic_keys = record.semantic_jsonb_keys;
        let equal: KeyEquality = if semantic_keys {
            values_equal
        } else {
            Value::eq
        };
        for mutation in &record.mutations {
            if record.enforce_relation_namespace && !self.check_relation_namespace(mutation)? {
                continue;
            }
            match mutation {
                Mutation::CreateTable { table, columns } => {
                    if self.tables.contains_key(table) {
                        return Err(OpenDbError::InvalidInput(format!(
                            "table already exists: {table}"
                        )));
                    }
                    if columns.is_empty() {
                        return Err(OpenDbError::InvalidInput(format!(
                            "table {table} requires at least one column"
                        )));
                    }
                    let mut seen_columns = BTreeMap::new();
                    let mut positions = Vec::new();
                    for column in columns {
                        if column.name.trim().is_empty() {
                            return Err(OpenDbError::InvalidInput(format!(
                                "table {table} has an empty column name"
                            )));
                        }
                        if seen_columns.insert(&column.name, ()).is_some() {
                            return Err(OpenDbError::InvalidInput(format!(
                                "duplicate column {} on table {table}",
                                column.name
                            )));
                        }
                        if column.primary_key {
                            if column.primary_key_position.is_some() && column.nullable {
                                return Err(OpenDbError::InvalidInput(format!(
                                    "primary key column {} on table {table} must be NOT NULL",
                                    column.name
                                )));
                            }
                            positions.push(column.primary_key_position);
                        } else if column.primary_key_position.is_some() {
                            return Err(OpenDbError::InvalidInput(format!(
                                "non-key column {} on table {table} has a primary key position",
                                column.name
                            )));
                        }
                    }
                    positions.sort_unstable();
                    if positions != [None]
                        && (positions.len() < 2
                            || positions.iter().copied().ne((0..positions.len()).map(Some)))
                    {
                        return Err(OpenDbError::InvalidInput(format!(
                            "table {table} requires a valid primary key"
                        )));
                    }
                    if !record.enforce_relation_namespace
                        && semantic_keys
                        && let Some(name) =
                            columns.iter().find_map(|c| c.primary_key_name.as_deref())
                    {
                        self.ensure_relation_name_available(name)?;
                        if name == table {
                            return Err(relation_exists(name));
                        }
                    }
                    let generation =
                        self.next_table_generation.checked_add(1).ok_or_else(|| {
                            OpenDbError::NumericValueOutOfRange(
                                "table generation overflow".to_owned(),
                            )
                        })?;
                    self.next_table_generation = generation;
                    self.table_index_mut(budget)?.insert(
                        table.clone(),
                        Arc::new(Table {
                            columns: columns.clone(),
                            generation,
                            ..Table::default()
                        }),
                    );
                }
                Mutation::InsertRow { table, key, values } => {
                    let table_state = self.table(table).ok_or_else(|| {
                        OpenDbError::NotFound(format!("table not found: {table}"))
                    })?;
                    if values.len() != table_state.columns.len() {
                        return Err(OpenDbError::InvalidInput(format!(
                            "column set does not match table {table}"
                        )));
                    }
                    let row_reservation = charge(budget, ProjectionAllocation::Values(values))?;
                    let mut row = BTreeMap::new();
                    for column_value in values {
                        let column_definition = table_state
                            .columns
                            .iter()
                            .find(|column| column.name == column_value.column)
                            .ok_or_else(|| {
                                OpenDbError::InvalidInput(format!(
                                    "unknown column {} on table {}",
                                    column_value.column, table
                                ))
                            })?;
                        if !value_matches_type(&column_value.value, &column_definition.data_type) {
                            return Err(OpenDbError::InvalidInput(format!(
                                "value for column {} on table {} does not match {:?}",
                                column_value.column, table, column_definition.data_type
                            )));
                        }
                        if row
                            .insert(column_value.column.clone(), column_value.value.clone())
                            .is_some()
                        {
                            return Err(OpenDbError::InvalidInput(format!(
                                "duplicate column {} on table {}",
                                column_value.column, table
                            )));
                        }
                    }
                    for column in &table_state.columns {
                        match row.get(&column.name) {
                            None => {
                                return Err(OpenDbError::InvalidInput(format!(
                                    "missing column {} on table {table}",
                                    column.name
                                )));
                            }
                            Some(Value::Null) if column.primary_key || !column.nullable => {
                                return Err(OpenDbError::NotNullViolation {
                                    table: table.clone(),
                                    column: column.name.clone(),
                                });
                            }
                            _ => {}
                        }
                    }
                    let projected_key = table_state
                        .row_key(|_, column| row.get(&column.name))
                        .ok_or_else(|| {
                            OpenDbError::InvalidInput(format!(
                                "primary key on table {table} must not contain NULL"
                            ))
                        })?;
                    if projected_key != *key
                        && (semantic_keys
                            || table_state.normalize_stored_key(key).as_deref()
                                != Some(&projected_key))
                    {
                        return Err(OpenDbError::InvalidInput(format!(
                            "row key {key} does not match primary key on table {table}"
                        )));
                    }
                    let physical_key = if semantic_keys { &projected_key } else { key };
                    let duplicate = if semantic_keys {
                        table_state.has_primary_key_conflict(&projected_key, None)
                    } else {
                        table_state.rows.contains_key(physical_key)
                    };
                    if duplicate {
                        return Err(table_state.duplicate_key(table, &row));
                    }
                    // Enforce UNIQUE / FK constraints before insertion.
                    {
                        let table_ref = self.tables.get(table).ok_or_else(|| {
                            OpenDbError::NotFound(format!("table not found: {table}"))
                        })?;
                        self.enforce_unique_constraints(table_ref, physical_key, &row, equal)?;
                        self.enforce_fk_constraints(table, table_ref, &row, equal)?;
                    }
                    let table_state = self.table_mut(table, budget)?.expect("table existed above");
                    table_state.legacy_json_keys |= physical_key != &projected_key;
                    table_state.rows.insert(physical_key.clone(), row);
                    table_state.reservations.0.extend(row_reservation);
                }
                Mutation::PutRangeDescriptor { .. }
                | Mutation::SplitRange { .. }
                | Mutation::MergeRanges { .. }
                | Mutation::PutArchiveObjectPointer { .. }
                | Mutation::PutRecoveryArtifactPointer { .. } => {}
                Mutation::AlterTable { table, op } => {
                    self.apply_alter_table(table, op, semantic_keys, budget)?;
                }
                Mutation::DeleteRow { table, key } => {
                    let key = self.replay_key(table, key, semantic_keys);
                    self.apply_delete_row(table, &key, equal, budget)?;
                }
                Mutation::UpdateRow {
                    table,
                    key,
                    assignments,
                } => {
                    let key = self.replay_key(table, key, semantic_keys);
                    let cascade = CascadingUpdate {
                        reserve: reserve.as_deref_mut(),
                        budget: budget.as_deref_mut(),
                        ..CascadingUpdate::default()
                    };
                    self.apply_update_row(table, &key, assignments, semantic_keys, equal, cascade)?;
                }
                Mutation::DropTable { table } => {
                    if self.table_index_mut(budget)?.remove(table).is_none() {
                        return Err(OpenDbError::NotFound(format!("table not found: {table}")));
                    }
                }
                Mutation::TruncateTable { table } => {
                    let table_state = self.table_mut(table, budget)?.ok_or_else(|| {
                        OpenDbError::NotFound(format!("table not found: {table}"))
                    })?;
                    table_state.rows.clear();
                    table_state.legacy_json_keys = false;
                }
            }
        }
        Ok(())
    }

    fn apply_update_row(
        &mut self,
        table: &str,
        key: &str,
        assignments: &[crate::commit_stream::ColumnValue],
        semantic_keys: bool,
        equal: KeyEquality,
        mut cascade: CascadingUpdate<'_, '_, '_>,
    ) -> OpenDbResult<()> {
        self.stage_row_update(table, key, assignments, semantic_keys, equal, &mut cascade)?;
        while let Some(((table, key), update)) = cascade.pending.pop_front() {
            self.stage_row_update(
                &table,
                &key,
                &update.assignments,
                semantic_keys,
                equal,
                &mut cascade,
            )?;
        }
        for (table_name, key) in cascade.changed {
            let table = &self.tables[&table_name];
            if let Some(row) = table.rows.get(&key) {
                self.enforce_fk_constraints(&table_name, table, row, equal)?;
            }
        }
        Ok(())
    }

    fn stage_row_update(
        &mut self,
        table: &str,
        key: &str,
        assignments: &[ColumnValue],
        semantic_keys: bool,
        equal: KeyEquality,
        cascade: &mut CascadingUpdate<'_, '_, '_>,
    ) -> OpenDbResult<()> {
        let cascading = !cascade.changed.is_empty();
        let values_reservation = charge(
            &mut cascade.budget,
            ProjectionAllocation::Values(assignments),
        )?;
        let (updated_row, row_reservation) = {
            let table_state = self
                .tables
                .get(table)
                .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
            let existing = table_state
                .rows
                .get(key)
                .ok_or_else(|| OpenDbError::NotFound(format!("row not found: {table}/{key}")))?;
            let reservation = charge(&mut cascade.budget, ProjectionAllocation::Row(existing))?;
            let mut next = existing.clone();
            for assignment in assignments {
                let column = table_state
                    .columns
                    .iter()
                    .find(|c| c.name == assignment.column)
                    .ok_or_else(|| {
                        OpenDbError::InvalidInput(format!(
                            "unknown column {} on table {table}",
                            assignment.column
                        ))
                    })?;
                if column.primary_key && column.primary_key_position.is_none() && !cascading {
                    return Err(OpenDbError::InvalidInput(format!(
                        "UPDATE cannot change primary key column {}",
                        column.name
                    )));
                }
                if (column.primary_key || !column.nullable) && assignment.value.is_null() {
                    return Err(OpenDbError::NotNullViolation {
                        table: table.to_owned(),
                        column: column.name.clone(),
                    });
                }
                if !matches!(assignment.value, Value::Null)
                    && !value_matches_type(&assignment.value, &column.data_type)
                {
                    return Err(OpenDbError::InvalidInput(format!(
                        "value for column {} on table {table} does not match {:?}",
                        column.name, column.data_type
                    )));
                }
                next.insert(column.name.clone(), assignment.value.clone());
            }
            (next, reservation)
        };
        // Reserve the keys of the updated row, including cascades, before checking
        // for a conflict. A reservation wait discards this staged projection.
        let table_ref = self
            .tables
            .get(table)
            .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
        if let Some(reserve) = &mut cascade.reserve {
            let mut keys = table_ref.write_keys(table, |column| table_ref.rows[key].get(column));
            keys.extend(table_ref.write_keys(table, |column| updated_row.get(column)));
            reserve(keys)?;
        }
        let next_key = if table_ref.is_composite() || cascading {
            let next_key = table_ref
                .row_key(|_, column| updated_row.get(&column.name))
                .ok_or_else(|| {
                    OpenDbError::InvalidInput(format!(
                        "primary key on table {table} must not contain NULL"
                    ))
                })?;
            let previous_key = table_ref.row_key(|_, column| table_ref.rows[key].get(&column.name));
            let duplicate = if semantic_keys {
                table_ref.has_primary_key_conflict(&next_key, Some(key))
            } else {
                next_key != key && table_ref.rows.contains_key(&next_key)
            };
            if previous_key.as_deref() == Some(&next_key) {
                key.to_owned()
            } else if duplicate {
                return Err(table_ref.duplicate_key(table, &updated_row));
            } else {
                next_key
            }
        } else {
            key.to_owned()
        };
        self.enforce_unique_constraints(table_ref, key, &updated_row, equal)?;
        let dependents = if next_key != key || cascading {
            self.collect_fk_dependents(
                table,
                key,
                &table_ref.rows[key],
                Some((&updated_row, &next_key)),
                equal,
                &mut cascade.budget,
            )?
        } else {
            Vec::new()
        };
        let mut updates = BTreeMap::<_, PendingFkUpdate>::new();
        for dependent in dependents {
            if !semantic_keys
                || matches!(
                    dependent.action,
                    ReferentialAction::NoAction | ReferentialAction::Restrict
                )
            {
                return Err(OpenDbError::InvalidInput(format!(
                    "UPDATE on {table}/{key} violates FK {} on table {}",
                    dependent.constraint_name, dependent.table
                )));
            }
            let update = updates.entry((dependent.table, dependent.key)).or_default();
            update.reservations.0.extend(dependent.reservation);
            update.assignments.extend(
                dependent
                    .columns
                    .into_iter()
                    .zip(dependent.update_values)
                    .map(|(column, value)| ColumnValue { column, value }),
            );
        }
        // The outer apply stages the entire record. Validate the final FK
        // state after cascading, so self-references can follow the new key.
        let table_state = self
            .table_mut(table, &mut cascade.budget)?
            .expect("table existed above");
        if next_key != key {
            table_state.rows.remove(key);
            for ((pending_table, pending_key), _) in &mut cascade.pending {
                if pending_table == table && pending_key == key {
                    pending_key.clone_from(&next_key);
                }
            }
        }
        table_state.rows.insert(next_key.clone(), updated_row);
        table_state.reservations.0.extend(row_reservation);
        table_state.reservations.0.extend(values_reservation);
        cascade.changed.push((table.to_owned(), next_key));
        cascade.pending.extend(updates);
        Ok(())
    }

    fn apply_delete_row(
        &mut self,
        table: &str,
        key: &str,
        equal: KeyEquality,
        budget: &mut Option<&mut ReserveProjection<'_>>,
    ) -> OpenDbResult<()> {
        let dependents = {
            let table_state = self
                .tables
                .get(table)
                .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
            let target_row = table_state
                .rows
                .get(key)
                .ok_or_else(|| OpenDbError::NotFound(format!("row not found: {table}/{key}")))?;
            self.collect_fk_dependents(table, key, target_row, None, equal, budget)?
        };
        // Walk every other table looking for FKs that point at this table.
        // Sprint 9 restricts cascades to one hop and references that map onto
        // the parent's primary key column.
        for dependent in dependents {
            match dependent.action {
                ReferentialAction::Cascade => {
                    self.apply_delete_row(&dependent.table, &dependent.key, equal, budget)?;
                }
                ReferentialAction::NoAction | ReferentialAction::Restrict => {
                    return Err(OpenDbError::InvalidInput(format!(
                        "23503: DELETE on {table}/{key} violates FK {} on table {}",
                        dependent.constraint_name, dependent.table
                    )));
                }
                ReferentialAction::SetNull => {
                    self.apply_set_null(&dependent, budget)?;
                }
                ReferentialAction::SetDefault => {
                    self.apply_set_default(&dependent, equal, budget)?;
                }
            }
        }
        let table_state = self
            .table_mut(table, budget)?
            .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
        table_state.rows.remove(key);
        Ok(())
    }

    fn collect_fk_dependents(
        &self,
        parent_table: &str,
        parent_key: &str,
        parent_row: &BTreeMap<String, Value>,
        update: Option<(&BTreeMap<String, Value>, &str)>,
        equal: KeyEquality,
        budget: &mut Option<&mut ReserveProjection<'_>>,
    ) -> OpenDbResult<Vec<FkDependent>> {
        let mut dependents = Vec::new();
        let updated_row = update.map(|(row, _)| row);
        for (child_table_name, child_table) in self.tables.iter() {
            for constraint in &child_table.constraints {
                let ConstraintKind::ForeignKey {
                    columns,
                    references_table,
                    references_columns,
                    on_delete,
                    on_update,
                } = &constraint.kind
                else {
                    continue;
                };
                if references_table != parent_table
                    || updated_row.is_some_and(|row| {
                        references_columns.iter().all(|column| {
                            equal(
                                row.get(column).unwrap_or(&Value::Null),
                                parent_row.get(column).unwrap_or(&Value::Null),
                            )
                        })
                    })
                {
                    continue;
                }
                if columns.len() != references_columns.len() {
                    return Err(OpenDbError::InvalidInput(format!(
                        "FK {} on {child_table_name} has unbalanced column count",
                        constraint.name
                    )));
                }
                let action = if update.is_some() {
                    *on_update
                } else {
                    *on_delete
                };
                for (child_key, child_row) in &child_table.rows {
                    let (child_key, child_row) =
                        if child_table_name == parent_table && child_key == parent_key {
                            let Some((updated_row, next_key)) = update else {
                                continue;
                            };
                            (next_key, updated_row)
                        } else {
                            (child_key.as_str(), child_row)
                        };
                    let matches =
                        columns
                            .iter()
                            .zip(references_columns)
                            .all(|(column, reference)| {
                                let parent_value =
                                    parent_row.get(reference).unwrap_or(&Value::Null);
                                let child_value = child_row.get(column).unwrap_or(&Value::Null);
                                !child_value.is_null() && equal(child_value, parent_value)
                            });
                    if matches {
                        let values = columns.iter().zip(references_columns).filter_map(
                            |(column, reference)| {
                                let row = updated_row?;
                                Some(match action {
                                    ReferentialAction::Cascade => {
                                        row.get(reference).unwrap_or(&Value::Null)
                                    }
                                    ReferentialAction::SetDefault => child_table
                                        .columns
                                        .iter()
                                        .find(|definition| definition.name == *column)
                                        .and_then(|definition| match &definition.default {
                                            Some(crate::commit_stream::DefaultExpr::Const(
                                                value,
                                            )) => Some(value),
                                            _ => None,
                                        })
                                        .unwrap_or(&Value::Null),
                                    _ => &Value::Null,
                                })
                            },
                        );
                        let mut values_to_charge = values.clone();
                        let reservation = if budget.is_some() {
                            // Account for the dependent and pending queue entry while both
                            // containers are live, including spare vector capacity.
                            let metadata_bytes = columns
                                .iter()
                                .fold(
                                    128 + 2 * std::mem::size_of::<FkDependent>()
                                        + 2 * std::mem::size_of::<RowUpdate>(),
                                    |bytes, column| {
                                        bytes.saturating_add(column.len()).saturating_add(
                                            std::mem::size_of::<String>()
                                                + 2 * std::mem::size_of::<Value>()
                                                + 2 * std::mem::size_of::<ColumnValue>(),
                                        )
                                    },
                                )
                                .saturating_add(child_table_name.len())
                                .saturating_add(child_key.len())
                                .saturating_add(constraint.name.len());
                            charge(
                                budget,
                                ProjectionAllocation::ForeignKeyDependent {
                                    metadata_bytes,
                                    values: &mut values_to_charge,
                                },
                            )?
                        } else {
                            None
                        };
                        dependents.push(FkDependent {
                            table: child_table_name.clone(),
                            key: child_key.to_owned(),
                            columns: columns.clone(),
                            update_values: values.cloned().collect(),
                            constraint_name: constraint.name.clone(),
                            action,
                            reservation,
                        });
                    }
                }
            }
        }
        Ok(dependents)
    }

    fn apply_set_null(
        &mut self,
        dependent: &FkDependent,
        budget: &mut Option<&mut ReserveProjection<'_>>,
    ) -> OpenDbResult<()> {
        let table_state = self.table_mut(&dependent.table, budget)?.ok_or_else(|| {
            OpenDbError::NotFound(format!("table not found: {}", dependent.table))
        })?;
        for column_name in &dependent.columns {
            let column_def = table_state
                .columns
                .iter()
                .find(|c| &c.name == column_name)
                .ok_or_else(|| {
                    OpenDbError::InvalidInput(format!(
                        "FK column {} missing on {}",
                        column_name, dependent.table
                    ))
                })?;
            if !column_def.nullable {
                return Err(OpenDbError::InvalidInput(format!(
                    "SET NULL on {} violates NOT NULL on {}",
                    dependent.table, column_name
                )));
            }
        }
        if let Some(row) = table_state.rows.get_mut(&dependent.key) {
            for column_name in &dependent.columns {
                row.insert(column_name.clone(), Value::Null);
            }
        }
        Ok(())
    }

    fn apply_set_default(
        &mut self,
        dependent: &FkDependent,
        equal: KeyEquality,
        budget: &mut Option<&mut ReserveProjection<'_>>,
    ) -> OpenDbResult<()> {
        let table_state = self.table_mut(&dependent.table, budget)?.ok_or_else(|| {
            OpenDbError::NotFound(format!("table not found: {}", dependent.table))
        })?;
        for column_name in &dependent.columns {
            let column_def = table_state
                .columns
                .iter()
                .find(|c| &c.name == column_name)
                .ok_or_else(|| {
                    OpenDbError::InvalidInput(format!(
                        "FK column {} missing on {}",
                        column_name, dependent.table
                    ))
                })?;
            let value = match &column_def.default {
                Some(crate::commit_stream::DefaultExpr::Const(value)) => value,
                _ if column_def.nullable => &Value::Null,
                _ => {
                    return Err(OpenDbError::InvalidInput(format!(
                        "SET DEFAULT on {} has no DEFAULT for column {}",
                        dependent.table, column_name
                    )));
                }
            };
            if column_def.primary_key_position.is_some()
                && table_state
                    .rows
                    .get(&dependent.key)
                    .is_some_and(|row| !equal(row.get(column_name).unwrap_or(&Value::Null), value))
            {
                return Err(OpenDbError::InvalidInput(format!(
                    "SET DEFAULT cannot change primary key column {} on {}",
                    column_name, dependent.table
                )));
            }
            if let Some(row) = table_state.rows.get_mut(&dependent.key) {
                let reservation = charge(
                    budget,
                    ProjectionAllocation::ForeignKeyDependent {
                        metadata_bytes: 0,
                        values: &mut std::iter::once(value),
                    },
                )?;
                row.insert(column_name.clone(), value.clone());
                table_state.reservations.0.extend(reservation);
            }
        }
        Ok(())
    }

    fn enforce_unique_constraints(
        &self,
        table_state: &Table,
        key: &str,
        row: &BTreeMap<String, Value>,
        equal: KeyEquality,
    ) -> OpenDbResult<()> {
        for constraint in &table_state.constraints {
            let ConstraintKind::Unique { columns } = &constraint.kind else {
                continue;
            };
            let candidate: Vec<&Value> = columns
                .iter()
                .map(|column| row.get(column).unwrap_or(&Value::Null))
                .collect();
            if has_unique_conflict(&table_state.rows, Some(key), columns, &candidate, equal) {
                return Err(OpenDbError::DuplicateKey {
                    constraint: constraint.name.clone(),
                    detail: format!(
                        "Key ({})=({}) already exists.",
                        columns.join(", "),
                        candidate
                            .into_iter()
                            .map(value_to_key)
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                });
            }
        }
        Ok(())
    }

    fn enforce_fk_constraints(
        &self,
        table_name: &str,
        table_state: &Table,
        row: &BTreeMap<String, Value>,
        equal: KeyEquality,
    ) -> OpenDbResult<()> {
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
            let child_values: Vec<&Value> = columns
                .iter()
                .map(|column| row.get(column).unwrap_or(&Value::Null))
                .collect();
            if child_values
                .iter()
                .any(|value| matches!(value, Value::Null))
            {
                continue;
            }
            let Some(parent_table) = self.tables.get(references_table) else {
                return Err(OpenDbError::InvalidInput(format!(
                    "FK {} on table references unknown table {references_table}",
                    constraint.name
                )));
            };
            let references = |parent_row: &BTreeMap<String, Value>| {
                fk_reference_matches(references_columns, &child_values, parent_row, equal)
            };
            let exists = (table_name == references_table && references(row))
                || parent_table.rows.values().any(references);
            if !exists {
                return Err(OpenDbError::InvalidInput(format!(
                    "23503: FK {} on table not satisfied: parent row missing in {references_table}",
                    constraint.name
                )));
            }
        }
        Ok(())
    }

    fn apply_alter_table(
        &mut self,
        table: &str,
        op: &AlterTableOp,
        semantic_keys: bool,
        budget: &mut Option<&mut ReserveProjection<'_>>,
    ) -> OpenDbResult<()> {
        // Sprint 18.A.1.6: RenameTable mutates the tables map itself, so it
        // can't be handled inside the per-table mutable borrow below.
        if let AlterTableOp::RenameTable {
            to,
            preserve_primary_key_name,
            update_foreign_key_references,
        } = op
        {
            if to.trim().is_empty() {
                return Err(OpenDbError::InvalidInput(
                    "ALTER TABLE RENAME TO requires a target name".to_owned(),
                ));
            }
            if self.tables.contains_key(to) {
                return Err(OpenDbError::InvalidInput(format!(
                    "table {to} already exists; cannot RENAME TO it"
                )));
            }
            let tables = self.table_index_mut(budget)?;
            let mut state = tables
                .remove(table)
                .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
            if *preserve_primary_key_name
                && state
                    .columns
                    .iter()
                    .all(|column| column.primary_key_name.is_none())
                && let Some(index) = state.columns.iter().position(|column| column.primary_key)
            {
                copy_table(&mut state, budget)?.columns[index].primary_key_name =
                    Some(format!("{table}_pkey"));
            }
            tables.insert(to.clone(), state);
            if *update_foreign_key_references {
                for state in tables.values_mut() {
                    if state
                        .constraints
                        .iter()
                        .any(|constraint| references_table(&constraint.kind, table))
                    {
                        for constraint in &mut copy_table(state, budget)?.constraints {
                            if let ConstraintKind::ForeignKey {
                                references_table, ..
                            } = &mut constraint.kind
                                && references_table == table
                            {
                                references_table.clone_from(to);
                            }
                        }
                    }
                }
            }
            return Ok(());
        }
        let table_state = self
            .table_mut(table, budget)?
            .ok_or_else(|| OpenDbError::NotFound(format!("table not found: {table}")))?;
        match op {
            AlterTableOp::AddColumn(column) => {
                if column.name.trim().is_empty() {
                    return Err(OpenDbError::InvalidInput(format!(
                        "ALTER TABLE {table} ADD COLUMN requires a name"
                    )));
                }
                if table_state
                    .columns
                    .iter()
                    .any(|existing| existing.name == column.name)
                {
                    return Err(OpenDbError::InvalidInput(format!(
                        "column {} already exists on table {table}",
                        column.name
                    )));
                }
                if column.primary_key || column.primary_key_position.is_some() {
                    return Err(OpenDbError::InvalidInput(format!(
                        "ALTER TABLE {table} cannot add a new primary key column"
                    )));
                }
                let backfill = match &column.default {
                    Some(crate::commit_stream::DefaultExpr::Const(value)) => value.clone(),
                    _ if column.nullable => Value::Null,
                    _ => {
                        return Err(OpenDbError::InvalidInput(format!(
                            "ALTER TABLE {table} ADD COLUMN {} requires DEFAULT or NULL allowance",
                            column.name
                        )));
                    }
                };
                table_state.columns.push(column.clone());
                for row in table_state.rows.values_mut() {
                    row.entry(column.name.clone())
                        .or_insert_with(|| backfill.clone());
                }
            }
            AlterTableOp::DropColumn { column } => {
                let position = table_state
                    .columns
                    .iter()
                    .position(|c| &c.name == column)
                    .ok_or_else(|| {
                        OpenDbError::NotFound(format!("column {column} not found on table {table}"))
                    })?;
                if table_state
                    .columns
                    .get(position)
                    .is_some_and(|c| c.primary_key)
                {
                    return Err(OpenDbError::InvalidInput(format!(
                        "cannot drop primary key column {column} on table {table}"
                    )));
                }
                table_state.columns.remove(position);
                for row in table_state.rows.values_mut() {
                    row.remove(column);
                }
            }
            AlterTableOp::RenameColumn { from, to } => {
                if table_state.columns.iter().any(|c| &c.name == to) {
                    return Err(OpenDbError::InvalidInput(format!(
                        "rename target {to} already exists on table {table}"
                    )));
                }
                let column = table_state
                    .columns
                    .iter_mut()
                    .find(|c| &c.name == from)
                    .ok_or_else(|| {
                        OpenDbError::NotFound(format!("column {from} not found on table {table}"))
                    })?;
                column.name = to.clone();
                for row in table_state.rows.values_mut() {
                    if let Some(value) = row.remove(from) {
                        row.insert(to.clone(), value);
                    }
                }
            }
            AlterTableOp::AddConstraint(constraint) => {
                if semantic_keys
                    && matches!(constraint.kind, ConstraintKind::Unique { .. })
                    && constraint.name == table_state.primary_key_name(table)
                {
                    return Err(relation_exists(&constraint.name));
                }
                if table_state
                    .constraints
                    .iter()
                    .any(|existing| existing.name == constraint.name)
                {
                    return Err(OpenDbError::InvalidInput(format!(
                        "constraint {} already exists on table {table}",
                        constraint.name
                    )));
                }
                table_state.constraints.push(constraint.clone());
            }
            AlterTableOp::AddIndex(index) => {
                if let Some(existing) = table_state.indexes.iter().find(|i| i.name == index.name) {
                    if index.if_not_exists {
                        return Ok(());
                    }
                    return Err(OpenDbError::InvalidInput(format!(
                        "index {} already exists on table {table} (current columns: {:?})",
                        index.name, existing.columns
                    )));
                }
                for column in &index.columns {
                    if !table_state.columns.iter().any(|c| &c.name == column) {
                        return Err(OpenDbError::InvalidInput(format!(
                            "index {} references unknown column {column} on table {table}",
                            index.name
                        )));
                    }
                }
                table_state.indexes.push(index.clone());
            }
            AlterTableOp::RenameTable { .. } => {
                // Handled before the per-table mutable borrow above.
                unreachable!("RenameTable short-circuited at the top of apply_alter_table")
            }
        }
        Ok(())
    }

    /// Returns false for CREATE INDEX IF NOT EXISTS when the name is taken.
    fn check_relation_namespace(&self, mutation: &Mutation) -> OpenDbResult<bool> {
        match mutation {
            Mutation::CreateTable { table, columns } => {
                if self.tables.contains_key(table) {
                    return Ok(true);
                }
                self.ensure_relation_name_available(table)?;
                let name = columns
                    .iter()
                    .find_map(|column| column.primary_key_name.clone())
                    .unwrap_or_else(|| format!("{table}_pkey"));
                if name == *table {
                    return Err(relation_exists(&name));
                }
                self.ensure_relation_name_available(&name)?;
            }
            Mutation::AlterTable { table, op } => match op {
                AlterTableOp::AddIndex(index) => {
                    if index.if_not_exists && self.relation_name_exists(&index.name) {
                        return Ok(false);
                    }
                    self.ensure_relation_name_available(&index.name)?;
                }
                AlterTableOp::AddConstraint(NamedConstraint {
                    name,
                    kind: ConstraintKind::Unique { .. },
                }) => self.ensure_relation_name_available(name)?,
                AlterTableOp::RenameTable {
                    to,
                    preserve_primary_key_name,
                    ..
                } => {
                    self.ensure_relation_name_available(to)?;
                    if !preserve_primary_key_name
                        && let Some(state) = self.tables.get(table)
                        && state
                            .columns
                            .iter()
                            .all(|column| column.primary_key_name.is_none())
                    {
                        self.ensure_relation_name_available(&format!("{to}_pkey"))?;
                    }
                }
                _ => {}
            },
            _ => {}
        }
        Ok(true)
    }

    fn ensure_relation_name_available(&self, name: &str) -> OpenDbResult<()> {
        if self.relation_name_exists(name) {
            return Err(relation_exists(name));
        }
        Ok(())
    }

    pub fn allocate_primary_key_name(&self, table: &str) -> String {
        const MAX_IDENTIFIER_BYTES: usize = 63;
        let mut suffix = "_pkey".to_owned();
        let mut counter = 1;
        loop {
            let end = table.floor_char_boundary(MAX_IDENTIFIER_BYTES - suffix.len());
            let name = format!("{}{suffix}", &table[..end]);
            if name != table && !self.relation_name_exists(&name) {
                return name;
            }
            suffix = format!("_pkey{counter}");
            counter += 1;
        }
    }

    fn relation_name_exists(&self, name: &str) -> bool {
        // OpenDB has one implicit schema, so these relations share a namespace.
        self.tables.contains_key(name)
            || self.tables.iter().any(|(table, state)| {
                state.primary_key_name(table) == name
                    || state.indexes.iter().any(|index| index.name == name)
                    || state.constraints.iter().any(|constraint| {
                        constraint.name == name
                            && matches!(constraint.kind, ConstraintKind::Unique { .. })
                    })
            })
    }

    pub fn rebuild(records: &[CommitRecord]) -> OpenDbResult<Self> {
        let mut projection = Self::default();
        for record in records {
            projection.apply(record)?;
        }
        Ok(projection)
    }

    pub fn table(&self, name: &str) -> Option<&Table> {
        self.tables.get(name).map(Arc::as_ref)
    }

    /// Every table in name order (the backing map is a `BTreeMap`, so the
    /// order is deterministic). Rows live in `Table::rows`, already in
    /// physical-key order. This is the read-only iteration surface the
    /// snapshot encoder streams; it never exposes a mutable borrow.
    pub fn tables_in_name_order(&self) -> impl Iterator<Item = (&String, &Table)> {
        self.tables
            .entries
            .iter()
            .map(|(name, table)| (name, table.as_ref()))
    }

    /// Build a projection from decoded snapshot parts, restoring table
    /// generations verbatim (generation assignment is not re-run) and
    /// rejecting anything `apply` would not have produced: duplicate or
    /// empty table/column names, an invalid primary-key shape, unknown
    /// constraint/index columns, duplicate constraint/index names, a
    /// zero or duplicate generation, a row whose columns or value types
    /// do not match the schema, a NULL primary-key value, a stored row
    /// key that does not re-encode from the row's primary-key values
    /// (a legacy JSON spelling is accepted only when the table carries
    /// `legacy_json_keys` and the stored key normalizes to the projected
    /// key), and a `next_table_generation` below any restored
    /// generation. (The counter holds the last assigned generation:
    /// creation increments it before assigning, so equality with the
    /// newest live table is the normal shape and the next creation
    /// still lands strictly above every restored generation.)
    pub fn from_snapshot_parts(
        tables: impl IntoIterator<Item = (String, TableSnapshotParts)>,
        next_table_generation: u64,
    ) -> OpenDbResult<Self> {
        let mut entries: BTreeMap<String, Arc<Table>> = BTreeMap::new();
        let mut generations: BTreeSet<u64> = BTreeSet::new();
        for (name, parts) in tables {
            if name.trim().is_empty() {
                return Err(OpenDbError::InvalidInput(
                    "snapshot table name must not be empty".to_owned(),
                ));
            }
            if entries.contains_key(&name) {
                return Err(OpenDbError::InvalidInput(format!(
                    "duplicate snapshot table {name}"
                )));
            }
            if parts.generation == 0 {
                return Err(OpenDbError::InvalidInput(format!(
                    "snapshot table {name} has generation zero"
                )));
            }
            if !generations.insert(parts.generation) {
                return Err(OpenDbError::InvalidInput(format!(
                    "duplicate snapshot table generation {}",
                    parts.generation
                )));
            }
            validate_snapshot_table_parts(&name, &parts)?;
            let table = Table {
                columns: parts.columns,
                rows: parts.rows,
                constraints: parts.constraints,
                indexes: parts.indexes,
                generation: parts.generation,
                legacy_json_keys: parts.legacy_json_keys,
                reservations: ProjectionReservations::default(),
            };
            validate_snapshot_table_rows(&name, &table)?;
            entries.insert(name, Arc::new(table));
        }
        if let Some(max_generation) = generations.last()
            && next_table_generation < *max_generation
        {
            return Err(OpenDbError::InvalidInput(format!(
                "snapshot next_table_generation {next_table_generation} is below \
                 restored generation {max_generation}"
            )));
        }
        validate_snapshot_foreign_keys(&entries)?;
        Ok(Self {
            tables: Arc::new(ProjectedTables {
                entries,
                reservations: ProjectionReservations::default(),
            }),
            next_table_generation,
        })
    }

    fn table_index_mut(
        &mut self,
        budget: &mut Option<&mut ReserveProjection<'_>>,
    ) -> OpenDbResult<&mut BTreeMap<String, Arc<Table>>> {
        let reservation = if Arc::strong_count(&self.tables) > 1 {
            charge(budget, ProjectionAllocation::TableIndex(&self.tables))?
        } else {
            None
        };
        let tables = Arc::make_mut(&mut self.tables);
        tables.reservations.0.extend(reservation);
        Ok(&mut tables.entries)
    }

    fn table_mut(
        &mut self,
        name: &str,
        budget: &mut Option<&mut ReserveProjection<'_>>,
    ) -> OpenDbResult<Option<&mut Table>> {
        self.table_index_mut(budget)?
            .get_mut(name)
            .map(|table| copy_table(table, budget))
            .transpose()
    }

    pub fn has_table(&self, name: &str) -> bool {
        self.tables.contains_key(name)
    }
}

fn references_table(kind: &ConstraintKind, table: &str) -> bool {
    matches!(kind, ConstraintKind::ForeignKey { references_table, .. } if references_table == table)
}

fn charge(
    budget: &mut Option<&mut ReserveProjection<'_>>,
    allocation: ProjectionAllocation<'_>,
) -> OpenDbResult<Option<ProjectionReservation>> {
    budget
        .as_deref_mut()
        .map(|reserve| reserve(allocation))
        .transpose()
}

fn copy_table<'table>(
    table: &'table mut Arc<Table>,
    budget: &mut Option<&mut ReserveProjection<'_>>,
) -> OpenDbResult<&'table mut Table> {
    let reservation = if Arc::strong_count(table) > 1 {
        charge(budget, ProjectionAllocation::Table(table))?
    } else {
        None
    };
    let table = Arc::make_mut(table);
    table.reservations.0.extend(reservation);
    Ok(table)
}

/// Schema invariants `apply` maintains for a created table, re-checked
/// for decoded snapshot parts (see `RowProjection::from_snapshot_parts`).
fn validate_snapshot_table_parts(name: &str, parts: &TableSnapshotParts) -> OpenDbResult<()> {
    let invalid =
        |detail: String| OpenDbError::InvalidInput(format!("snapshot table {name}: {detail}"));
    if parts.columns.is_empty() {
        return Err(invalid("requires at least one column".to_owned()));
    }
    let mut column_names: BTreeSet<&str> = BTreeSet::new();
    let mut positions: Vec<Option<usize>> = Vec::new();
    for column in &parts.columns {
        if column.name.trim().is_empty() || !column_names.insert(column.name.as_str()) {
            return Err(invalid(format!(
                "empty or duplicate column {}",
                column.name
            )));
        }
        if column.primary_key {
            if column.primary_key_position.is_some() && column.nullable {
                return Err(invalid(format!(
                    "primary key column {} must be NOT NULL",
                    column.name
                )));
            }
            positions.push(column.primary_key_position);
        } else if column.primary_key_position.is_some() {
            return Err(invalid(format!(
                "non-key column {} has a primary key position",
                column.name
            )));
        }
    }
    positions.sort_unstable();
    if positions != [None]
        && (positions.len() < 2 || positions.iter().copied().ne((0..positions.len()).map(Some)))
    {
        return Err(invalid("requires a valid primary key".to_owned()));
    }
    let mut constraint_names: BTreeSet<&str> = BTreeSet::new();
    for constraint in &parts.constraints {
        if !constraint_names.insert(constraint.name.as_str()) {
            return Err(invalid(format!("duplicate constraint {}", constraint.name)));
        }
        let columns = match &constraint.kind {
            ConstraintKind::Unique { columns } => columns,
            ConstraintKind::ForeignKey {
                columns,
                references_columns,
                ..
            } => {
                if columns.len() != references_columns.len() {
                    return Err(invalid(format!(
                        "constraint {} column count ({}) does not match referenced column count ({})",
                        constraint.name,
                        columns.len(),
                        references_columns.len()
                    )));
                }
                columns
            }
        };
        for column in columns {
            if !column_names.contains(column.as_str()) {
                return Err(invalid(format!(
                    "constraint {} references unknown column {column}",
                    constraint.name
                )));
            }
        }
    }
    let mut index_names: BTreeSet<&str> = BTreeSet::new();
    for index in &parts.indexes {
        if !index_names.insert(index.name.as_str()) {
            return Err(invalid(format!("duplicate index {}", index.name)));
        }
        for column in &index.columns {
            if !column_names.contains(column.as_str()) {
                return Err(invalid(format!(
                    "index {} references unknown column {column}",
                    index.name
                )));
            }
        }
    }
    Ok(())
}

/// Comparable key component for snapshot constraint validation (ODB-RAFT-14):
/// - `from_unique_value` matches the weakest equality `apply` ever enforced
///   (exact `serde_json::Value` equality for legacy `Value::Json`, canonical
///   equality for `Value::JsonKey`, IEEE `-0.0 == 0.0` for floats), so a
///   migrated cluster carrying legacy `Json(1)` and `Json(1.0)` rows under a
///   `UNIQUE` constraint still decodes while duplicates are rejected.
/// - `from_fk_value` matches `values_equal` (`constraint_key` for JSON),
///   which is a superset of `Value::eq` and accepts both legacy and modern FK
///   parents while rejecting missing parents.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum SnapshotKeyPart {
    Int64(i64),
    Text(String),
    Bool(bool),
    Float64Bits(u64),
    Timestamp(i64),
    JsonExact(String),
    JsonCanonical(String),
}

impl SnapshotKeyPart {
    fn from_unique_value(value: &Value) -> Option<Self> {
        match value {
            Value::Int64(v) => Some(Self::Int64(*v)),
            Value::Text(v) => Some(Self::Text(v.clone())),
            Value::Bool(v) => Some(Self::Bool(*v)),
            Value::Float64(v) => {
                if v.is_nan() {
                    None
                } else {
                    let normalized = if *v == 0.0 { 0.0 } else { *v };
                    Some(Self::Float64Bits(normalized.to_bits()))
                }
            }
            Value::Timestamp(v) => Some(Self::Timestamp(*v)),
            Value::Json(v) => serde_json::to_string(v).ok().map(Self::JsonExact),
            Value::JsonKey { canonical, .. } => Some(Self::JsonCanonical(canonical.clone())),
            Value::Null => None,
        }
    }

    fn from_fk_value(value: &Value) -> Option<Self> {
        match value {
            Value::Int64(v) => Some(Self::Int64(*v)),
            Value::Text(v) => Some(Self::Text(v.clone())),
            Value::Bool(v) => Some(Self::Bool(*v)),
            Value::Float64(v) => {
                if v.is_nan() {
                    None
                } else {
                    let normalized = if *v == 0.0 { 0.0 } else { *v };
                    Some(Self::Float64Bits(normalized.to_bits()))
                }
            }
            Value::Timestamp(v) => Some(Self::Timestamp(*v)),
            Value::Json(_) | Value::JsonKey { .. } => {
                Some(Self::JsonCanonical(constraint_key(value)))
            }
            Value::Null => None,
        }
    }
}

/// Row invariants `apply` maintains for inserted rows, re-checked for
/// decoded snapshot parts (see `RowProjection::from_snapshot_parts`),
/// including non-PK `NOT NULL`, legacy projected-key uniqueness, and
/// `UNIQUE` constraints (ODB-RAFT-14).
fn validate_snapshot_table_rows(name: &str, table: &Table) -> OpenDbResult<()> {
    let invalid =
        |detail: String| OpenDbError::InvalidInput(format!("snapshot table {name}: {detail}"));
    let mut seen_projected_keys: BTreeSet<String> = BTreeSet::new();
    for (key, row) in &table.rows {
        if row.len() != table.columns.len() {
            return Err(invalid(format!(
                "row {key} column set does not match the table schema"
            )));
        }
        for column in &table.columns {
            let value = row
                .get(&column.name)
                .ok_or_else(|| invalid(format!("row {key} is missing column {}", column.name)))?;
            if column.primary_key && value.is_null() {
                return Err(invalid(format!(
                    "row {key} has NULL primary key column {}",
                    column.name
                )));
            }
            if !column.nullable && value.is_null() {
                return Err(invalid(format!(
                    "row {key} violates NOT NULL on column {}",
                    column.name
                )));
            }
            if !value_matches_type(value, &column.data_type) {
                return Err(invalid(format!(
                    "row {key} value for column {} does not match {:?}",
                    column.name, column.data_type
                )));
            }
        }
        let projected = table
            .row_key(|_, column| row.get(&column.name))
            .ok_or_else(|| invalid(format!("row {key} primary key must not contain NULL")))?;
        if projected != *key
            && !(table.legacy_json_keys
                && table.normalize_stored_key(key).as_deref() == Some(projected.as_str()))
        {
            return Err(invalid(format!(
                "stored row key {key} does not re-encode to the primary key {projected}"
            )));
        }
        if table.legacy_json_keys && !seen_projected_keys.insert(projected.clone()) {
            return Err(invalid(format!(
                "duplicate projected primary key {projected} under legacy_json_keys"
            )));
        }
    }
    for constraint in &table.constraints {
        let ConstraintKind::Unique { columns } = &constraint.kind else {
            continue;
        };
        let mut seen: BTreeSet<Vec<SnapshotKeyPart>> = BTreeSet::new();
        for (key, row) in &table.rows {
            let mut tuple = Vec::with_capacity(columns.len());
            let mut has_null_or_nan = false;
            for column in columns {
                let value = row.get(column).unwrap_or(&Value::Null);
                let Some(part) = SnapshotKeyPart::from_unique_value(value) else {
                    has_null_or_nan = true;
                    break;
                };
                tuple.push(part);
            }
            if has_null_or_nan {
                continue;
            }
            if !seen.insert(tuple) {
                return Err(invalid(format!(
                    "row {key} violates UNIQUE constraint {}",
                    constraint.name
                )));
            }
        }
    }
    Ok(())
}

/// Cross-table `FOREIGN KEY` parent-row existence checks once all tables
/// are decoded (ODB-RAFT-14), matching `enforce_fk_constraints`: rows
/// carrying any NULL in the FK columns are exempt; every other row must
/// match a parent row in `references_table` on `references_columns` under
/// `values_equal` (including self-references).
fn validate_snapshot_foreign_keys(entries: &BTreeMap<String, Arc<Table>>) -> OpenDbResult<()> {
    for (table_name, table) in entries {
        for constraint in &table.constraints {
            let ConstraintKind::ForeignKey {
                columns,
                references_table,
                references_columns,
                ..
            } = &constraint.kind
            else {
                continue;
            };
            let mut non_null_children: Vec<(&String, Vec<Option<SnapshotKeyPart>>)> = Vec::new();
            for (key, row) in &table.rows {
                let child_values: Vec<&Value> = columns
                    .iter()
                    .map(|column| row.get(column).unwrap_or(&Value::Null))
                    .collect();
                if child_values.iter().any(|value| value.is_null()) {
                    continue;
                }
                let parts = child_values
                    .iter()
                    .map(|value| SnapshotKeyPart::from_fk_value(value))
                    .collect();
                non_null_children.push((key, parts));
            }
            if non_null_children.is_empty() {
                continue;
            }
            let Some(parent_table) = entries.get(references_table) else {
                return Err(OpenDbError::InvalidInput(format!(
                    "snapshot table {table_name}: FK {} references unknown table {references_table}",
                    constraint.name
                )));
            };
            let mut parent_keys: BTreeSet<Vec<SnapshotKeyPart>> = BTreeSet::new();
            for parent_row in parent_table.rows.values() {
                let mut tuple = Vec::with_capacity(references_columns.len());
                let mut valid = true;
                for column in references_columns {
                    let Some(part) = parent_row
                        .get(column)
                        .and_then(SnapshotKeyPart::from_fk_value)
                    else {
                        valid = false;
                        break;
                    };
                    tuple.push(part);
                }
                if valid {
                    parent_keys.insert(tuple);
                }
            }
            for (key, child_parts) in non_null_children {
                let child_tuple: Option<Vec<SnapshotKeyPart>> = child_parts.into_iter().collect();
                if !child_tuple.is_some_and(|tuple| parent_keys.contains(&tuple)) {
                    return Err(OpenDbError::InvalidInput(format!(
                        "snapshot table {table_name}: row {key} violates FK {}: parent row missing in {references_table}",
                        constraint.name
                    )));
                }
            }
        }
    }
    Ok(())
}

fn relation_exists(name: &str) -> OpenDbError {
    OpenDbError::Sql(format!("42P07: relation \"{name}\" already exists"))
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

fn constraint_key(value: &Value) -> String {
    match value {
        Value::Json(value) => jsonb_key(value),
        Value::JsonKey { canonical, .. } => canonical.clone(),
        value => value_to_key(value),
    }
}

/// Row-value comparison a record's constraint checks use: the record's
/// `semantic_jsonb_keys` picks `values_equal` (JSONB keys compare semantically)
/// or `Value::eq`.
pub type KeyEquality = fn(&Value, &Value) -> bool;

/// Whether `candidate` collides with a row of `rows` on `columns`, which is the
/// semantic every write path shares: a candidate carrying any NULL never
/// conflicts, because PostgreSQL treats NULLs as distinct in a UNIQUE key.
pub fn has_unique_conflict(
    rows: &BTreeMap<String, BTreeMap<String, Value>>,
    excluded_key: Option<&str>,
    columns: &[String],
    candidate: &[&Value],
    equal: KeyEquality,
) -> bool {
    !candidate.iter().any(|value| value.is_null())
        && rows.iter().any(|(key, row)| {
            Some(key.as_str()) != excluded_key
                && columns
                    .iter()
                    .zip(candidate)
                    .all(|(column, value)| equal(row.get(column).unwrap_or(&Value::Null), value))
        })
}

pub fn values_equal(left: &Value, right: &Value) -> bool {
    if left.is_json() && right.is_json() {
        constraint_key(left) == constraint_key(right)
    } else {
        left == right
    }
}

/// Whether `parent_row` carries, at the referenced columns, the values
/// `child_values` point to, compared with the record's key equality. A caller
/// looks for a parent among the referenced table's rows and, for a
/// self-referencing constraint, also among the row being written — the
/// composite self-reference PostgreSQL accepts.
pub fn fk_reference_matches(
    references_columns: &[String],
    child_values: &[&Value],
    parent_row: &BTreeMap<String, Value>,
    equal: KeyEquality,
) -> bool {
    references_columns
        .iter()
        .enumerate()
        .all(|(index, column)| {
            let parent_value = parent_row.get(column).unwrap_or(&Value::Null);
            equal(child_values[index], parent_value)
        })
}

pub fn jsonb_key(value: &serde_json::Value) -> String {
    let mut key = Vec::new();
    write_json_key(value, &mut key).expect("writing JSON to Vec");
    String::from_utf8(key).expect("JSON key is UTF-8")
}

pub fn write_json_key(
    value: &serde_json::Value,
    key: &mut impl std::io::Write,
) -> std::io::Result<()> {
    use serde_json::Value as Json;

    match value {
        Json::Number(number) => {
            let text = number.to_string();
            key.write_all(canonical_json_number(&text).unwrap_or(text).as_bytes())
        }
        Json::Array(values) => {
            key.write_all(b"[")?;
            for (index, value) in values.iter().enumerate() {
                if index != 0 {
                    key.write_all(b",")?;
                }
                write_json_key(value, key)?;
            }
            key.write_all(b"]")
        }
        Json::Object(entries) => {
            key.write_all(b"{")?;
            for (index, (name, value)) in entries.iter().enumerate() {
                if index != 0 {
                    key.write_all(b",")?;
                }
                serde_json::to_writer(&mut *key, name)?;
                key.write_all(b":")?;
                write_json_key(value, key)?;
            }
            key.write_all(b"}")
        }
        _ => serde_json::to_writer(key, value).map_err(Into::into),
    }
}

pub fn compare_jsonb(left: &Jsonb, right: &Jsonb) -> Ordering {
    // PostgreSQL represents a top-level scalar as a one-element array.
    match (left, right) {
        (Jsonb::Array(array), Jsonb::Scalar(_) | Jsonb::Number(_)) if array.is_empty() => {
            Ordering::Less
        }
        (Jsonb::Scalar(_) | Jsonb::Number(_), Jsonb::Array(array)) if array.is_empty() => {
            Ordering::Greater
        }
        _ => compare_jsonb_values(left, right),
    }
}

fn compare_jsonb_values(left: &Jsonb, right: &Jsonb) -> Ordering {
    match (left, right) {
        (Jsonb::Number(a), Jsonb::Number(b)) => compare_json_numbers(a, b),
        (Jsonb::Array(a), Jsonb::Array(b)) => a.len().cmp(&b.len()).then_with(|| {
            a.iter()
                .zip(b)
                .map(|(a, b)| compare_jsonb_values(a, b))
                .find(|ordering| !ordering.is_eq())
                .unwrap_or(Ordering::Equal)
        }),
        (Jsonb::Object(a), Jsonb::Object(b)) => a.len().cmp(&b.len()).then_with(|| {
            let storage_order = |object: &BTreeMap<String, Jsonb>| {
                let mut keys: Vec<_> = object.keys().cloned().collect();
                keys.sort_unstable_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
                keys
            };
            storage_order(a)
                .into_iter()
                .zip(storage_order(b))
                .map(|(a_key, b_key)| {
                    a_key
                        .cmp(&b_key)
                        .then_with(|| compare_jsonb_values(&a[&a_key], &b[&b_key]))
                })
                .find(|ordering| !ordering.is_eq())
                .unwrap_or(Ordering::Equal)
        }),
        (
            Jsonb::Scalar(serde_json::Value::String(a)),
            Jsonb::Scalar(serde_json::Value::String(b)),
        ) => a.cmp(b),
        (Jsonb::Scalar(serde_json::Value::Bool(a)), Jsonb::Scalar(serde_json::Value::Bool(b))) => {
            a.cmp(b)
        }
        (a, b) => jsonb_type_rank(a).cmp(&jsonb_type_rank(b)),
    }
}

fn jsonb_type_rank(value: &Jsonb) -> u8 {
    match value {
        Jsonb::Scalar(serde_json::Value::String(_)) => 1,
        Jsonb::Number(_) => 2,
        Jsonb::Scalar(serde_json::Value::Bool(_)) => 3,
        Jsonb::Array(_) => 4,
        Jsonb::Object(_) => 5,
        Jsonb::Scalar(_) => 0,
    }
}

fn compare_json_numbers(left: &str, right: &str) -> Ordering {
    let (left, right) = match (canonical_json_number(left), canonical_json_number(right)) {
        (Some(left), Some(right)) => (left, right),
        (None, Some(_)) => return Ordering::Greater,
        (Some(_), None) => return Ordering::Less,
        (None, None) => return left.cmp(right),
    };
    let parts = |text: &str| {
        if text == "0" {
            0
        } else if text.starts_with('-') {
            -1
        } else {
            1
        }
    };
    let left_sign = parts(&left);
    let right_sign = parts(&right);
    left_sign.cmp(&right_sign).then_with(|| {
        let (left_exponent, left_digits) = json_number_magnitude(&left);
        let (right_exponent, right_digits) = json_number_magnitude(&right);
        let magnitude = (left_exponent, left_digits).cmp(&(right_exponent, right_digits));
        if left_sign < 0 {
            magnitude.reverse()
        } else {
            magnitude
        }
    })
}

fn json_number_magnitude(canonical: &str) -> (i128, &str) {
    let unsigned = canonical.trim_start_matches('-');
    let (digits, exponent) = unsigned.split_once('e').unwrap_or((unsigned, "0"));
    (
        digits.len() as i128 + exponent.parse::<i128>().expect("canonical exponent"),
        digits,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::archive_manifest::{
        ArchiveBackendKind, ArchiveObjectPointer, CompressionKind, RecoveryArtifactKind,
        RecoveryArtifactPointer,
    };
    use crate::commit_stream::{
        ColumnDefinition, ColumnType, ColumnValue, CommitRecord, Mutation, RangeMerge, RangeSplit,
        Value,
    };
    use crate::range_catalog::RangeDescriptor;
    use opendb_common::{LogicalTimestamp, RangeId, TransactionId};

    #[test]
    fn jsonb_numeric_fallback_keeps_exact_order_and_equality() {
        assert_eq!(
            canonical_json_number("79228162514264337593543950336.00"),
            Some("79228162514264337593543950336".to_owned())
        );
        assert_eq!(compare_json_numbers("1e100", "10e99"), Ordering::Equal);
        assert_eq!(compare_json_numbers("-1e100", "-9e99"), Ordering::Less);
        assert_eq!(compare_json_numbers("1e-100", "2e-100"), Ordering::Less);
        assert_eq!(compare_json_numbers("0", "1e-100"), Ordering::Less);
    }

    #[test]
    fn jsonb_order_follows_postgres_container_comparison() {
        let json = |text| Jsonb::parse(text).unwrap();
        assert_eq!(compare_jsonb(&json("[]"), &json("null")), Ordering::Less);
        assert_eq!(
            compare_jsonb(&json("[[]]"), &json("[null]")),
            Ordering::Greater
        );
        assert_eq!(
            compare_jsonb(&json(r#"{"aa":1,"c":1}"#), &json(r#"{"b":1,"d":1}"#)),
            Ordering::Greater,
        );
    }

    fn create_accounts_record(tx_id: u64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(tx_id),
            vec![Mutation::CreateTable {
                table: "accounts".to_owned(),
                columns: accounts_columns(),
            }],
        )
    }

    fn insert_account_record(tx_id: u64, key: &str) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(tx_id),
            vec![Mutation::InsertRow {
                table: "accounts".to_owned(),
                key: key.to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(key.parse().expect("integer key")),
                    },
                    ColumnValue {
                        column: "name".to_owned(),
                        value: Value::Text("Ada".to_owned()),
                    },
                ],
            }],
        )
    }

    fn rebuilt_accounts_projection() -> RowProjection {
        RowProjection::rebuild(&[create_accounts_record(1)]).expect("rebuild")
    }

    fn accounts_columns() -> Vec<ColumnDefinition> {
        vec![
            ColumnDefinition::primary_key("id", ColumnType::Int64),
            ColumnDefinition::new("name", ColumnType::Text),
        ]
    }

    fn id_only_columns() -> Vec<ColumnDefinition> {
        vec![ColumnDefinition::primary_key("id", ColumnType::Int64)]
    }

    fn recovery_artifact_record(tx_id: u64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(tx_id),
            vec![Mutation::PutRecoveryArtifactPointer {
                artifact: RecoveryArtifactPointer {
                    artifact_kind: RecoveryArtifactKind::WalSegment,
                    range_id: RangeId::ROOT,
                    object: ArchiveObjectPointer {
                        backend: ArchiveBackendKind::S3Compatible,
                        bucket: "opendb-archives".to_owned(),
                        key: "root-range/00000005.wal".to_owned(),
                        content_sha256: "not-validated-by-row-projection".to_owned(),
                    },
                    format_version: 0,
                    tx_id_start: TransactionId(0),
                    tx_id_end: TransactionId(10),
                    ts_start: LogicalTimestamp(0),
                    ts_end: LogicalTimestamp(10),
                    record_count: 0,
                    byte_len: 0,
                    compression: CompressionKind::None,
                },
            }],
        )
    }

    fn split_range_record(tx_id: u64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(tx_id),
            vec![Mutation::SplitRange {
                split: RangeSplit {
                    source_range_id: RangeId::ROOT,
                    split_key: "orders/".to_owned(),
                    left: RangeDescriptor {
                        range_id: RangeId(2),
                        parent_range_id: Some(RangeId::ROOT),
                        key_start: None,
                        key_end: Some("orders/".to_owned()),
                        replica_node_ids: vec![0],
                    },
                    right: RangeDescriptor {
                        range_id: RangeId(3),
                        parent_range_id: Some(RangeId::ROOT),
                        key_start: Some("orders/".to_owned()),
                        key_end: None,
                        replica_node_ids: vec![0],
                    },
                },
            }],
        )
    }

    fn merge_ranges_record(tx_id: u64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(tx_id),
            vec![Mutation::MergeRanges {
                merge: RangeMerge {
                    source_range_ids: vec![RangeId(2), RangeId(3)],
                    merged: RangeDescriptor {
                        range_id: RangeId(4),
                        parent_range_id: Some(RangeId::ROOT),
                        key_start: None,
                        key_end: None,
                        replica_node_ids: vec![0],
                    },
                },
            }],
        )
    }

    #[test]
    fn row_projection_rebuilds_from_commit_stream() {
        let records = vec![
            CommitRecord::new(
                TransactionId(1),
                LogicalTimestamp(1),
                vec![Mutation::CreateTable {
                    table: "accounts".to_owned(),
                    columns: accounts_columns(),
                }],
            ),
            CommitRecord::new(
                TransactionId(2),
                LogicalTimestamp(2),
                vec![Mutation::InsertRow {
                    table: "accounts".to_owned(),
                    key: "1".to_owned(),
                    values: vec![
                        ColumnValue {
                            column: "id".to_owned(),
                            value: Value::Int64(1),
                        },
                        ColumnValue {
                            column: "name".to_owned(),
                            value: Value::Text("Ada".to_owned()),
                        },
                    ],
                }],
            ),
        ];

        let projection = RowProjection::rebuild(&records).expect("rebuild");
        let accounts = projection.table("accounts").expect("accounts table");
        assert_eq!(accounts.rows.len(), 1);
        assert_eq!(
            accounts.rows.get("1").and_then(|row| row.get("name")),
            Some(&Value::Text("Ada".to_owned()))
        );
    }

    #[test]
    fn duplicate_table_errors() {
        let mut projection = rebuilt_accounts_projection();

        assert!(projection.apply(&create_accounts_record(2)).is_err());
    }

    #[test]
    fn unknown_table_insert_errors() {
        let mut projection = RowProjection::default();

        assert!(projection.apply(&insert_account_record(1, "1")).is_err());
    }

    #[test]
    fn unknown_column_insert_errors() {
        let mut projection = rebuilt_accounts_projection();
        let record = CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            vec![Mutation::InsertRow {
                table: "accounts".to_owned(),
                key: "1".to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(1),
                    },
                    ColumnValue {
                        column: "email".to_owned(),
                        value: Value::Text("ada@example.test".to_owned()),
                    },
                ],
            }],
        );

        assert!(projection.apply(&record).is_err());
    }

    #[test]
    fn duplicate_row_key_errors() {
        let mut projection = rebuilt_accounts_projection();
        projection
            .apply(&insert_account_record(2, "1"))
            .expect("first insert");

        assert!(projection.apply(&insert_account_record(3, "1")).is_err());
    }

    #[test]
    fn omitted_column_errors() {
        let mut projection = rebuilt_accounts_projection();
        let record = CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            vec![Mutation::InsertRow {
                table: "accounts".to_owned(),
                key: "1".to_owned(),
                values: vec![ColumnValue {
                    column: "id".to_owned(),
                    value: Value::Int64(1),
                }],
            }],
        );

        assert!(projection.apply(&record).is_err());
    }

    #[test]
    fn duplicate_column_value_errors() {
        let mut projection = rebuilt_accounts_projection();
        let record = CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            vec![Mutation::InsertRow {
                table: "accounts".to_owned(),
                key: "1".to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(1),
                    },
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(1),
                    },
                ],
            }],
        );

        assert!(projection.apply(&record).is_err());
    }

    #[test]
    fn duplicate_create_table_column_errors() {
        let record = CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::CreateTable {
                table: "accounts".to_owned(),
                columns: vec![
                    ColumnDefinition::primary_key("id", ColumnType::Int64),
                    ColumnDefinition::new("id", ColumnType::Text),
                ],
            }],
        );

        assert!(RowProjection::rebuild(&[record]).is_err());
    }

    #[test]
    fn create_table_requires_one_declared_primary_key() {
        let missing_key = CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::CreateTable {
                table: "accounts".to_owned(),
                columns: vec![
                    ColumnDefinition::new("id", ColumnType::Int64),
                    ColumnDefinition::new("name", ColumnType::Text),
                ],
            }],
        );
        let duplicate_key = CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::CreateTable {
                table: "accounts".to_owned(),
                columns: vec![
                    ColumnDefinition::primary_key("id", ColumnType::Int64),
                    ColumnDefinition::primary_key("name", ColumnType::Text),
                ],
            }],
        );

        assert!(RowProjection::rebuild(&[missing_key]).is_err());
        assert!(RowProjection::rebuild(&[duplicate_key]).is_err());
    }

    #[test]
    fn composite_primary_key_constraints_hold_during_projection_and_rebuild() {
        let mut columns = vec![
            ColumnDefinition::primary_key("a", ColumnType::Int64),
            ColumnDefinition::primary_key("b", ColumnType::Int64),
        ];
        columns[0].primary_key_position = Some(1);
        columns[1].primary_key_position = Some(0);
        let make_record =
            |mutations| CommitRecord::new(TransactionId(1), LogicalTimestamp(1), mutations);
        let create = make_record(vec![Mutation::CreateTable {
            table: "pairs".to_owned(),
            columns,
        }]);
        let insert = |key: &str, a, b| Mutation::InsertRow {
            table: "pairs".to_owned(),
            key: key.to_owned(),
            values: vec![
                ColumnValue {
                    column: "a".to_owned(),
                    value: a,
                },
                ColumnValue {
                    column: "b".to_owned(),
                    value: b,
                },
            ],
        };
        let first = insert("1:21:1", Value::Int64(1), Value::Int64(2));
        let mut applied = vec![create, make_record(vec![first.clone()])];
        let mut projection = RowProjection::rebuild(&applied).unwrap();
        for bad_insert in [
            insert("1:31:1", Value::Null, Value::Int64(3)),
            insert("1:21:1", Value::Int64(1), Value::Null),
            insert("1:21:3", Value::Int64(3), Value::Int64(3)),
        ] {
            assert!(projection.apply(&make_record(vec![bad_insert])).is_err());
        }
        let second = insert("1:31:1", Value::Int64(1), Value::Int64(3));
        assert!(matches!(
            projection.apply(&make_record(vec![second.clone(), first])),
            Err(OpenDbError::DuplicateKey { .. })
        ));
        assert_eq!(projection.table("pairs").unwrap().rows.len(), 1);
        let update = Mutation::UpdateRow {
            table: "pairs".to_owned(),
            key: "1:21:1".to_owned(),
            assignments: vec![ColumnValue {
                column: "a".to_owned(),
                value: Value::Int64(4),
            }],
        };
        let delete = Mutation::DeleteRow {
            table: "pairs".to_owned(),
            key: "1:21:4".to_owned(),
        };
        let change = make_record(vec![second, update, delete]);
        projection.apply(&change).unwrap();
        applied.push(change);
        assert_eq!(projection, RowProjection::rebuild(&applied).unwrap());
        assert_eq!(
            projection
                .table("pairs")
                .unwrap()
                .rows
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["1:31:1"]
        );
    }

    #[test]
    fn three_and_four_column_composite_primary_keys_hold_during_projection_and_rebuild() {
        let make_record =
            |tx, mutations| CommitRecord::new(TransactionId(tx), LogicalTimestamp(tx), mutations);
        let mut triple_columns = vec![
            ColumnDefinition::primary_key("a", ColumnType::Int64),
            ColumnDefinition::primary_key("b", ColumnType::Text),
            ColumnDefinition::primary_key("c", ColumnType::Int64),
        ];
        triple_columns[0].primary_key_position = Some(1);
        triple_columns[1].primary_key_position = Some(0);
        triple_columns[2].primary_key_position = Some(2);

        let mut quad_columns = vec![
            ColumnDefinition::primary_key("k1", ColumnType::Int64),
            ColumnDefinition::primary_key("k2", ColumnType::Text),
            ColumnDefinition::primary_key("k3", ColumnType::Int64),
            ColumnDefinition::primary_key("k4", ColumnType::Bool),
        ];
        for (pos, column) in quad_columns.iter_mut().enumerate() {
            column.primary_key_position = Some(pos);
        }

        let create = make_record(
            1,
            vec![
                Mutation::CreateTable {
                    table: "triple".to_owned(),
                    columns: triple_columns,
                },
                Mutation::CreateTable {
                    table: "quad".to_owned(),
                    columns: quad_columns,
                },
            ],
        );
        let insert_triple = |key: &str, a, b, c| Mutation::InsertRow {
            table: "triple".to_owned(),
            key: key.to_owned(),
            values: vec![
                ColumnValue {
                    column: "a".to_owned(),
                    value: a,
                },
                ColumnValue {
                    column: "b".to_owned(),
                    value: b,
                },
                ColumnValue {
                    column: "c".to_owned(),
                    value: c,
                },
            ],
        };
        let insert_quad = |key: &str, k1, k2, k3, k4| Mutation::InsertRow {
            table: "quad".to_owned(),
            key: key.to_owned(),
            values: vec![
                ColumnValue {
                    column: "k1".to_owned(),
                    value: k1,
                },
                ColumnValue {
                    column: "k2".to_owned(),
                    value: k2,
                },
                ColumnValue {
                    column: "k3".to_owned(),
                    value: k3,
                },
                ColumnValue {
                    column: "k4".to_owned(),
                    value: k4,
                },
            ],
        };

        let mut applied = vec![
            create,
            make_record(
                2,
                vec![
                    insert_triple(
                        "1:x1:11:2",
                        Value::Int64(1),
                        Value::Text("x".to_owned()),
                        Value::Int64(2),
                    ),
                    insert_quad(
                        "1:11:a2:104:true",
                        Value::Int64(1),
                        Value::Text("a".to_owned()),
                        Value::Int64(10),
                        Value::Bool(true),
                    ),
                ],
            ),
        ];
        let mut projection = RowProjection::rebuild(&applied).unwrap();

        // NULL PK component (using fresh non-colliding keys so storage NULL
        // rejection is isolated from duplicate-key or key/value-mismatch).
        let triple_null = projection
            .apply(&make_record(
                3,
                vec![insert_triple(
                    "1:x1:11:9",
                    Value::Int64(1),
                    Value::Text("x".to_owned()),
                    Value::Null,
                )],
            ))
            .unwrap_err();
        assert!(
            matches!(
                triple_null,
                OpenDbError::NotNullViolation { ref table, ref column }
                    if table == "triple" && column == "c"
            ),
            "got {triple_null:?}"
        );
        let quad_null = projection
            .apply(&make_record(
                3,
                vec![insert_quad(
                    "1:11:a2:105:false",
                    Value::Int64(1),
                    Value::Text("a".to_owned()),
                    Value::Int64(10),
                    Value::Null,
                )],
            ))
            .unwrap_err();
        assert!(
            matches!(
                quad_null,
                OpenDbError::NotNullViolation { ref table, ref column }
                    if table == "quad" && column == "k4"
            ),
            "got {quad_null:?}"
        );

        // Omitted PK component in InsertRow values.
        let triple_omitted = projection
            .apply(&make_record(
                3,
                vec![Mutation::InsertRow {
                    table: "triple".to_owned(),
                    key: "1:x1:1".to_owned(),
                    values: vec![
                        ColumnValue {
                            column: "a".to_owned(),
                            value: Value::Int64(1),
                        },
                        ColumnValue {
                            column: "b".to_owned(),
                            value: Value::Text("x".to_owned()),
                        },
                    ],
                }],
            ))
            .unwrap_err();
        assert!(
            matches!(
                triple_omitted,
                OpenDbError::InvalidInput(ref msg)
                    if msg == "column set does not match table triple"
            ),
            "got {triple_omitted:?}"
        );
        let quad_omitted = projection
            .apply(&make_record(
                3,
                vec![Mutation::InsertRow {
                    table: "quad".to_owned(),
                    key: "1:11:a2:10".to_owned(),
                    values: vec![
                        ColumnValue {
                            column: "k1".to_owned(),
                            value: Value::Int64(1),
                        },
                        ColumnValue {
                            column: "k2".to_owned(),
                            value: Value::Text("a".to_owned()),
                        },
                        ColumnValue {
                            column: "k3".to_owned(),
                            value: Value::Int64(10),
                        },
                    ],
                }],
            ))
            .unwrap_err();
        assert!(
            matches!(
                quad_omitted,
                OpenDbError::InvalidInput(ref msg)
                    if msg == "column set does not match table quad"
            ),
            "got {quad_omitted:?}"
        );

        // Key/value mismatch on InsertRow.
        let triple_mismatch = projection
            .apply(&make_record(
                3,
                vec![insert_triple(
                    "1:x1:11:9",
                    Value::Int64(1),
                    Value::Text("x".to_owned()),
                    Value::Int64(2),
                )],
            ))
            .unwrap_err();
        assert!(
            matches!(
                triple_mismatch,
                OpenDbError::InvalidInput(ref msg)
                    if msg == "row key 1:x1:11:9 does not match primary key on table triple"
            ),
            "got {triple_mismatch:?}"
        );
        let quad_mismatch = projection
            .apply(&make_record(
                3,
                vec![insert_quad(
                    "1:11:a2:105:false",
                    Value::Int64(1),
                    Value::Text("a".to_owned()),
                    Value::Int64(10),
                    Value::Bool(true),
                )],
            ))
            .unwrap_err();
        assert!(
            matches!(
                quad_mismatch,
                OpenDbError::InvalidInput(ref msg)
                    if msg == "row key 1:11:a2:105:false does not match primary key on table quad"
            ),
            "got {quad_mismatch:?}"
        );

        // Duplicate key error pins constraint name and detail.
        let quad_dup = projection
            .apply(&make_record(
                3,
                vec![insert_quad(
                    "1:11:a2:104:true",
                    Value::Int64(1),
                    Value::Text("a".to_owned()),
                    Value::Int64(10),
                    Value::Bool(true),
                )],
            ))
            .unwrap_err();
        assert!(
            matches!(
                quad_dup,
                OpenDbError::DuplicateKey { ref constraint, ref detail }
                    if constraint == "quad_pkey"
                        && detail == "Key (k1, k2, k3, k4)=(1, a, 10, true) already exists."
            ),
            "got {quad_dup:?}"
        );

        let mutations = make_record(
            4,
            vec![
                insert_triple(
                    "1:x1:11:3",
                    Value::Int64(1),
                    Value::Text("x".to_owned()),
                    Value::Int64(3),
                ),
                Mutation::UpdateRow {
                    table: "triple".to_owned(),
                    key: "1:x1:11:2".to_owned(),
                    assignments: vec![ColumnValue {
                        column: "c".to_owned(),
                        value: Value::Int64(9),
                    }],
                },
                Mutation::UpdateRow {
                    table: "quad".to_owned(),
                    key: "1:11:a2:104:true".to_owned(),
                    assignments: vec![ColumnValue {
                        column: "k4".to_owned(),
                        value: Value::Bool(false),
                    }],
                },
                Mutation::DeleteRow {
                    table: "triple".to_owned(),
                    key: "1:x1:11:3".to_owned(),
                },
            ],
        );
        projection.apply(&mutations).unwrap();
        applied.push(mutations);
        let rebuilt = RowProjection::rebuild(&applied).unwrap();
        assert_eq!(projection, rebuilt);
        // The expected rows carry their stored column values, and the
        // incremental projection and the rebuild are each compared to them:
        // comparing the two only to each other would let a rekey that moves the
        // key while leaving the stale values under it pass.
        let expected_triple = BTreeMap::from([(
            "1:x1:11:9".to_owned(),
            BTreeMap::from([
                ("a".to_owned(), Value::Int64(1)),
                ("b".to_owned(), Value::Text("x".to_owned())),
                ("c".to_owned(), Value::Int64(9)),
            ]),
        )]);
        let expected_quad = BTreeMap::from([(
            "1:11:a2:105:false".to_owned(),
            BTreeMap::from([
                ("k1".to_owned(), Value::Int64(1)),
                ("k2".to_owned(), Value::Text("a".to_owned())),
                ("k3".to_owned(), Value::Int64(10)),
                ("k4".to_owned(), Value::Bool(false)),
            ]),
        )]);
        assert_eq!(projection.table("triple").unwrap().rows, expected_triple);
        assert_eq!(rebuilt.table("triple").unwrap().rows, expected_triple);
        assert_eq!(projection.table("quad").unwrap().rows, expected_quad);
        assert_eq!(rebuilt.table("quad").unwrap().rows, expected_quad);
    }

    #[test]
    fn insert_row_values_must_match_schema_types() {
        let mut projection = rebuilt_accounts_projection();
        let invalid_id = CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            vec![Mutation::InsertRow {
                table: "accounts".to_owned(),
                key: "one".to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Text("one".to_owned()),
                    },
                    ColumnValue {
                        column: "name".to_owned(),
                        value: Value::Text("Ada".to_owned()),
                    },
                ],
            }],
        );

        assert!(projection.apply(&invalid_id).is_err());
    }

    #[test]
    fn insert_row_key_must_match_primary_key_value() {
        let mut projection = rebuilt_accounts_projection();
        let mismatched_key = CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            vec![Mutation::InsertRow {
                table: "accounts".to_owned(),
                key: "2".to_owned(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(1),
                    },
                    ColumnValue {
                        column: "name".to_owned(),
                        value: Value::Text("Ada".to_owned()),
                    },
                ],
            }],
        );

        assert!(projection.apply(&mismatched_key).is_err());
        assert!(
            projection
                .table("accounts")
                .expect("accounts")
                .rows
                .is_empty()
        );
    }

    #[test]
    fn multi_mutation_record_failure_leaves_projection_unchanged() {
        let mut projection = rebuilt_accounts_projection();
        let before = projection.clone();
        let record = CommitRecord::new(
            TransactionId(2),
            LogicalTimestamp(2),
            vec![
                Mutation::CreateTable {
                    table: "orders".to_owned(),
                    columns: id_only_columns(),
                },
                Mutation::InsertRow {
                    table: "accounts".to_owned(),
                    key: "1".to_owned(),
                    values: vec![ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(1),
                    }],
                },
            ],
        );

        assert!(projection.apply(&record).is_err());
        assert_eq!(projection, before);
        assert!(projection.table("orders").is_none());
    }

    #[test]
    fn row_projection_ignores_recovery_artifact_metadata() {
        let projection = RowProjection::rebuild(&[
            create_accounts_record(1),
            recovery_artifact_record(2),
            insert_account_record(3, "1"),
        ])
        .expect("rebuild projection");
        let accounts = projection.table("accounts").expect("accounts table");

        assert_eq!(accounts.rows.len(), 1);
        assert_eq!(
            accounts.rows.get("1").and_then(|row| row.get("name")),
            Some(&Value::Text("Ada".to_owned()))
        );
    }

    #[test]
    fn row_projection_ignores_range_split_merge_metadata() {
        let projection = RowProjection::rebuild(&[
            create_accounts_record(1),
            split_range_record(2),
            merge_ranges_record(3),
            insert_account_record(4, "1"),
        ])
        .expect("rebuild projection");
        let accounts = projection.table("accounts").expect("accounts table");

        assert_eq!(accounts.rows.len(), 1);
        assert_eq!(
            accounts.rows.get("1").and_then(|row| row.get("name")),
            Some(&Value::Text("Ada".to_owned()))
        );
    }

    fn alter_record(tx_id: u64, op: AlterTableOp) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(tx_id),
            vec![Mutation::AlterTable {
                table: "accounts".to_owned(),
                op,
            }],
        )
    }

    #[test]
    fn alter_table_add_column_backfills_existing_rows_with_default() {
        let projection = RowProjection::rebuild(&[
            create_accounts_record(1),
            insert_account_record(2, "1"),
            alter_record(
                3,
                AlterTableOp::AddColumn(
                    ColumnDefinition::new("status", ColumnType::Text).with_default(
                        crate::commit_stream::DefaultExpr::Const(Value::Text("active".to_owned())),
                    ),
                ),
            ),
        ])
        .expect("rebuild");
        let accounts = projection.table("accounts").expect("accounts");
        assert_eq!(accounts.columns.last().unwrap().name, "status");
        assert_eq!(
            accounts.rows.get("1").and_then(|row| row.get("status")),
            Some(&Value::Text("active".to_owned()))
        );
    }

    #[test]
    fn alter_table_drop_column_removes_values() {
        let projection = RowProjection::rebuild(&[
            create_accounts_record(1),
            insert_account_record(2, "1"),
            alter_record(
                3,
                AlterTableOp::DropColumn {
                    column: "name".to_owned(),
                },
            ),
        ])
        .expect("rebuild");
        let accounts = projection.table("accounts").expect("accounts");
        assert!(accounts.columns.iter().all(|c| c.name != "name"));
        assert!(
            accounts
                .rows
                .get("1")
                .map(|row| !row.contains_key("name"))
                .unwrap_or(false)
        );
    }

    #[test]
    fn alter_table_drop_column_rejects_primary_key() {
        let result = RowProjection::rebuild(&[
            create_accounts_record(1),
            alter_record(
                2,
                AlterTableOp::DropColumn {
                    column: "id".to_owned(),
                },
            ),
        ]);
        assert!(matches!(result, Err(OpenDbError::InvalidInput(_))));
    }

    #[test]
    fn alter_table_rename_column_updates_schema_and_rows() {
        let projection = RowProjection::rebuild(&[
            create_accounts_record(1),
            insert_account_record(2, "1"),
            alter_record(
                3,
                AlterTableOp::RenameColumn {
                    from: "name".to_owned(),
                    to: "display_name".to_owned(),
                },
            ),
        ])
        .expect("rebuild");
        let accounts = projection.table("accounts").expect("accounts");
        assert!(accounts.columns.iter().any(|c| c.name == "display_name"));
        assert!(accounts.columns.iter().all(|c| c.name != "name"));
        assert_eq!(
            accounts
                .rows
                .get("1")
                .and_then(|row| row.get("display_name")),
            Some(&Value::Text("Ada".to_owned()))
        );
    }

    #[test]
    fn unique_constraint_rejects_duplicate_insert() {
        let projection_result = RowProjection::rebuild(&[
            create_accounts_record(1),
            alter_record(
                2,
                AlterTableOp::AddConstraint(NamedConstraint {
                    name: "accounts_name_unique".to_owned(),
                    kind: crate::commit_stream::ConstraintKind::Unique {
                        columns: vec!["name".to_owned()],
                    },
                }),
            ),
            insert_account_record(3, "1"),
            insert_account_record(4, "2"),
        ]);
        assert!(matches!(
            projection_result,
            Err(OpenDbError::DuplicateKey { constraint, .. }) if constraint == "accounts_name_unique"
        ));
    }

    fn create_orders_record(tx_id: u64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(tx_id),
            vec![Mutation::CreateTable {
                table: "orders".to_owned(),
                columns: vec![
                    ColumnDefinition::primary_key("id", ColumnType::Int64),
                    ColumnDefinition::new("account_id", ColumnType::Int64),
                ],
            }],
        )
    }

    fn alter_orders_record(tx_id: u64, op: AlterTableOp) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(tx_id),
            vec![Mutation::AlterTable {
                table: "orders".to_owned(),
                op,
            }],
        )
    }

    fn insert_order_record(tx_id: u64, id: i64, account_id: i64) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(tx_id),
            vec![Mutation::InsertRow {
                table: "orders".to_owned(),
                key: id.to_string(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(id),
                    },
                    ColumnValue {
                        column: "account_id".to_owned(),
                        value: Value::Int64(account_id),
                    },
                ],
            }],
        )
    }

    fn fk_constraint(name: &str, action: ReferentialAction) -> NamedConstraint {
        NamedConstraint {
            name: name.to_owned(),
            kind: crate::commit_stream::ConstraintKind::ForeignKey {
                columns: vec!["account_id".to_owned()],
                references_table: "accounts".to_owned(),
                references_columns: vec!["id".to_owned()],
                on_delete: action,
                on_update: ReferentialAction::NoAction,
            },
        }
    }

    #[test]
    fn fk_constraint_rejects_insert_without_parent() {
        let result = RowProjection::rebuild(&[
            create_accounts_record(1),
            create_orders_record(2),
            alter_orders_record(
                3,
                AlterTableOp::AddConstraint(fk_constraint(
                    "orders_account_fk",
                    ReferentialAction::NoAction,
                )),
            ),
            insert_order_record(4, 1, 99),
        ]);
        assert!(matches!(result, Err(OpenDbError::InvalidInput(_))));
    }

    fn delete_record(tx_id: u64, table: &str, key: &str) -> CommitRecord {
        CommitRecord::new(
            TransactionId(tx_id),
            LogicalTimestamp(tx_id),
            vec![Mutation::DeleteRow {
                table: table.to_owned(),
                key: key.to_owned(),
            }],
        )
    }

    #[test]
    fn delete_with_cascade_removes_children() {
        let projection = RowProjection::rebuild(&[
            create_accounts_record(1),
            create_orders_record(2),
            alter_orders_record(
                3,
                AlterTableOp::AddConstraint(fk_constraint(
                    "orders_account_fk",
                    ReferentialAction::Cascade,
                )),
            ),
            insert_account_record(4, "1"),
            insert_order_record(5, 10, 1),
            delete_record(6, "accounts", "1"),
        ])
        .expect("cascade delete");
        assert!(projection.table("accounts").unwrap().rows.is_empty());
        assert!(projection.table("orders").unwrap().rows.is_empty());
    }

    #[test]
    fn delete_with_no_action_rejects_when_children_exist() {
        let result = RowProjection::rebuild(&[
            create_accounts_record(1),
            create_orders_record(2),
            alter_orders_record(
                3,
                AlterTableOp::AddConstraint(fk_constraint(
                    "orders_account_fk",
                    ReferentialAction::NoAction,
                )),
            ),
            insert_account_record(4, "1"),
            insert_order_record(5, 10, 1),
            delete_record(6, "accounts", "1"),
        ]);
        assert!(matches!(result, Err(OpenDbError::InvalidInput(_))));
    }

    #[test]
    fn alter_table_add_constraint_and_index_record_metadata() {
        let projection = RowProjection::rebuild(&[
            create_accounts_record(1),
            alter_record(
                2,
                AlterTableOp::AddConstraint(NamedConstraint {
                    name: "accounts_unique_name".to_owned(),
                    kind: crate::commit_stream::ConstraintKind::Unique {
                        columns: vec!["name".to_owned()],
                    },
                }),
            ),
            alter_record(
                3,
                AlterTableOp::AddIndex(IndexDescriptor {
                    name: "accounts_name_idx".to_owned(),
                    columns: vec!["name".to_owned()],
                    unique: false,
                    if_not_exists: true,
                }),
            ),
        ])
        .expect("rebuild");
        let accounts = projection.table("accounts").expect("accounts");
        assert_eq!(accounts.constraints.len(), 1);
        assert_eq!(accounts.indexes.len(), 1);
        assert_eq!(accounts.indexes[0].name, "accounts_name_idx");
    }

    /// UNVERIFIED-1 pin (ODB-RAFT-09a): the snapshot builder reads a
    /// pinned projection while apply works on a clone, so every mutation
    /// kind must be copy-on-write at table granularity. The pinned value
    /// is compared both to its pre-clone clone and to concrete facts, so
    /// an in-place mutation that also rewrote the clone comparison could
    /// not pass unnoticed.
    #[test]
    fn pinned_projection_survives_clone_apply_of_every_mutation_kind() {
        let record = |tx_id: u64, mutation: Mutation| {
            CommitRecord::new(
                TransactionId(tx_id),
                LogicalTimestamp(tx_id),
                vec![mutation],
            )
        };
        let json_insert = |tx_id: u64, stored_key: &str, number: f64| {
            // Records built today are marked semantic; a legacy-spelled
            // stored key only replays unmarked, as in the WAL fixtures.
            let mut record = record(
                tx_id,
                Mutation::InsertRow {
                    table: "jp".to_owned(),
                    key: stored_key.to_owned(),
                    values: vec![
                        ColumnValue {
                            column: "id".to_owned(),
                            value: Value::Json(serde_json::json!(number)),
                        },
                        ColumnValue {
                            column: "v".to_owned(),
                            value: Value::Int64(7),
                        },
                    ],
                },
            );
            record.semantic_jsonb_keys = false;
            record
        };
        let pinned = RowProjection::rebuild(&[
            create_accounts_record(1),
            create_orders_record(2),
            alter_orders_record(
                3,
                AlterTableOp::AddConstraint(fk_constraint(
                    "orders_account_fk",
                    ReferentialAction::Cascade,
                )),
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
            insert_account_record(5, "1"),
            insert_account_record(6, "2"),
            insert_order_record(7, 10, 1),
            json_insert(8, "1.0", 1.0),
        ])
        .expect("rebuild pinned");
        let pinned_before = pinned.clone();

        let mut working = pinned.clone();
        working
            .apply(&insert_account_record(9, "3"))
            .expect("insert");
        working
            .apply(&record(
                10,
                Mutation::UpdateRow {
                    table: "accounts".to_owned(),
                    key: "1".to_owned(),
                    assignments: vec![ColumnValue {
                        column: "name".to_owned(),
                        value: Value::Text("Grace".to_owned()),
                    }],
                },
            ))
            .expect("update");
        working
            .apply(&json_insert(11, "2.00", 2.0))
            .expect("legacy-key insert");
        working
            .apply(&delete_record(12, "accounts", "1"))
            .expect("cascade delete");
        working
            .apply(&record(
                13,
                Mutation::CreateTable {
                    table: "temp".to_owned(),
                    columns: vec![
                        ColumnDefinition::primary_key("id", ColumnType::Int64),
                        ColumnDefinition::new("v", ColumnType::Text),
                    ],
                },
            ))
            .expect("create temp");
        working
            .apply(&record(
                14,
                Mutation::InsertRow {
                    table: "temp".to_owned(),
                    key: "1".to_owned(),
                    values: vec![
                        ColumnValue {
                            column: "id".to_owned(),
                            value: Value::Int64(1),
                        },
                        ColumnValue {
                            column: "v".to_owned(),
                            value: Value::Text("x".to_owned()),
                        },
                    ],
                },
            ))
            .expect("insert temp");
        working
            .apply(&record(
                15,
                Mutation::TruncateTable {
                    table: "temp".to_owned(),
                },
            ))
            .expect("truncate temp");
        let alter_temp = |tx_id: u64, op: AlterTableOp| {
            record(
                tx_id,
                Mutation::AlterTable {
                    table: "temp".to_owned(),
                    op,
                },
            )
        };
        working
            .apply(&alter_temp(
                16,
                AlterTableOp::AddColumn(ColumnDefinition::new("extra", ColumnType::Int64)),
            ))
            .expect("add column");
        working
            .apply(&alter_temp(
                17,
                AlterTableOp::RenameColumn {
                    from: "v".to_owned(),
                    to: "w".to_owned(),
                },
            ))
            .expect("rename column");
        working
            .apply(&alter_temp(
                18,
                AlterTableOp::AddIndex(IndexDescriptor {
                    name: "temp_w_idx".to_owned(),
                    columns: vec!["w".to_owned()],
                    unique: false,
                    if_not_exists: false,
                }),
            ))
            .expect("add index");
        working
            .apply(&alter_temp(
                19,
                AlterTableOp::RenameTable {
                    to: "temp2".to_owned(),
                    preserve_primary_key_name: false,
                    update_foreign_key_references: false,
                },
            ))
            .expect("rename table");
        working
            .apply(&record(
                20,
                Mutation::DropTable {
                    table: "temp2".to_owned(),
                },
            ))
            .expect("drop table");
        working
            .apply(&record(
                21,
                Mutation::AlterTable {
                    table: "accounts".to_owned(),
                    op: AlterTableOp::RenameTable {
                        to: "people".to_owned(),
                        preserve_primary_key_name: false,
                        update_foreign_key_references: true,
                    },
                },
            ))
            .expect("rename accounts");

        assert_eq!(pinned, pinned_before);
        assert_ne!(working, pinned);
        assert_eq!(pinned.last_table_generation(), 3);
        let accounts = pinned.table("accounts").expect("pinned accounts");
        assert_eq!(accounts.rows.len(), 2);
        assert_eq!(
            accounts.rows.get("1").and_then(|row| row.get("name")),
            Some(&Value::Text("Ada".to_owned()))
        );
        assert_eq!(accounts.columns.len(), 2);
        let orders = pinned.table("orders").expect("pinned orders");
        assert_eq!(orders.rows.len(), 1);
        assert_eq!(
            orders.rows.get("10").and_then(|row| row.get("account_id")),
            Some(&Value::Int64(1))
        );
        assert_eq!(orders.constraints.len(), 1);
        let jp = pinned.table("jp").expect("pinned jp");
        assert_eq!(jp.rows.len(), 1);
        assert!(jp.has_legacy_json_keys());
        assert!(pinned.table("temp").is_none());
        assert!(pinned.table("people").is_none());

        let people = working.table("people").expect("working people");
        assert_eq!(people.rows.len(), 2);
        assert!(working.table("orders").unwrap().rows.is_empty());
        assert!(working.table("temp2").is_none());
    }

    #[test]
    fn from_snapshot_parts_enforces_not_null_unique_fk_and_legacy_key_uniqueness() {
        use crate::commit_stream::{ConstraintKind, NamedConstraint, ReferentialAction};

        let make_row = |pairs: Vec<(&str, Value)>| -> BTreeMap<String, Value> {
            pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()
        };

        // 1. Non-PK NOT NULL violation is rejected.
        let mut not_null_col = ColumnDefinition::new("name", ColumnType::Text);
        not_null_col.nullable = false;
        let parts = TableSnapshotParts {
            columns: vec![
                ColumnDefinition::primary_key("id", ColumnType::Int64),
                not_null_col.clone(),
            ],
            rows: BTreeMap::from([(
                "1".to_owned(),
                make_row(vec![("id", Value::Int64(1)), ("name", Value::Null)]),
            )]),
            constraints: Vec::new(),
            indexes: Vec::new(),
            generation: 1,
            legacy_json_keys: false,
        };
        let err = RowProjection::from_snapshot_parts([("users".to_owned(), parts)], 1)
            .expect_err("reject NULL in non-PK NOT NULL column");
        assert!(
            err.to_string().contains("NOT NULL"),
            "unexpected error: {err}"
        );

        // 2. UNIQUE violation (including semantic JSONB collision) is rejected, while multiple NULLs pass.
        let unique_parts = |rows: BTreeMap<String, BTreeMap<String, Value>>| TableSnapshotParts {
            columns: vec![
                ColumnDefinition::primary_key("id", ColumnType::Int64),
                ColumnDefinition::new("email", ColumnType::Text),
                ColumnDefinition::new("meta", ColumnType::Json),
            ],
            rows,
            constraints: vec![
                NamedConstraint {
                    name: "users_email_key".to_owned(),
                    kind: ConstraintKind::Unique {
                        columns: vec!["email".to_owned()],
                    },
                },
                NamedConstraint {
                    name: "users_meta_key".to_owned(),
                    kind: ConstraintKind::Unique {
                        columns: vec!["meta".to_owned()],
                    },
                },
            ],
            indexes: Vec::new(),
            generation: 1,
            legacy_json_keys: false,
        };
        let err = RowProjection::from_snapshot_parts(
            [(
                "users".to_owned(),
                unique_parts(BTreeMap::from([
                    (
                        "1".to_owned(),
                        make_row(vec![
                            ("id", Value::Int64(1)),
                            ("email", Value::Text("a@b.c".to_owned())),
                            ("meta", Value::Null),
                        ]),
                    ),
                    (
                        "2".to_owned(),
                        make_row(vec![
                            ("id", Value::Int64(2)),
                            ("email", Value::Text("a@b.c".to_owned())),
                            ("meta", Value::Null),
                        ]),
                    ),
                ])),
            )],
            1,
        )
        .expect_err("reject duplicate UNIQUE text values");
        assert!(
            err.to_string().contains("UNIQUE"),
            "unexpected error: {err}"
        );

        let err = RowProjection::from_snapshot_parts(
            [(
                "users".to_owned(),
                unique_parts(BTreeMap::from([
                    (
                        "1".to_owned(),
                        make_row(vec![
                            ("id", Value::Int64(1)),
                            ("email", Value::Null),
                            (
                                "meta",
                                Value::JsonKey {
                                    canonical: "{\"a\":1}".to_owned(),
                                    json: Some("{\"a\": 1.0}".to_owned()),
                                },
                            ),
                        ]),
                    ),
                    (
                        "2".to_owned(),
                        make_row(vec![
                            ("id", Value::Int64(2)),
                            ("email", Value::Null),
                            (
                                "meta",
                                Value::JsonKey {
                                    canonical: "{\"a\":1}".to_owned(),
                                    json: None,
                                },
                            ),
                        ]),
                    ),
                ])),
            )],
            1,
        )
        .expect_err("reject colliding canonical JsonKey values under UNIQUE");
        assert!(
            err.to_string().contains("UNIQUE"),
            "unexpected error: {err}"
        );

        // Legacy migrated cluster with distinct JSON number tokens (1 vs 1.0) under UNIQUE passes.
        RowProjection::from_snapshot_parts(
            [(
                "users".to_owned(),
                unique_parts(BTreeMap::from([
                    (
                        "1".to_owned(),
                        make_row(vec![
                            ("id", Value::Int64(1)),
                            ("email", Value::Null),
                            ("meta", Value::Json(serde_json::json!(1))),
                        ]),
                    ),
                    (
                        "2".to_owned(),
                        make_row(vec![
                            ("id", Value::Int64(2)),
                            ("email", Value::Null),
                            ("meta", Value::Json(serde_json::json!(1.0))),
                        ]),
                    ),
                ])),
            )],
            1,
        )
        .expect("legacy distinct Json tokens under UNIQUE remain decodable");

        RowProjection::from_snapshot_parts(
            [(
                "users".to_owned(),
                unique_parts(BTreeMap::from([
                    (
                        "1".to_owned(),
                        make_row(vec![
                            ("id", Value::Int64(1)),
                            ("email", Value::Null),
                            ("meta", Value::Null),
                        ]),
                    ),
                    (
                        "2".to_owned(),
                        make_row(vec![
                            ("id", Value::Int64(2)),
                            ("email", Value::Null),
                            ("meta", Value::Null),
                        ]),
                    ),
                ])),
            )],
            1,
        )
        .expect("multiple NULLs in UNIQUE columns are distinct");

        // 3. FOREIGN KEY parent existence checked once all tables are loaded
        // (including child table sorting alphabetically before parent table).
        let parent_parts = |rows: BTreeMap<String, BTreeMap<String, Value>>| TableSnapshotParts {
            columns: vec![ColumnDefinition::primary_key("id", ColumnType::Int64)],
            rows,
            constraints: Vec::new(),
            indexes: Vec::new(),
            generation: 1,
            legacy_json_keys: false,
        };
        let child_parts = |rows: BTreeMap<String, BTreeMap<String, Value>>| TableSnapshotParts {
            columns: vec![
                ColumnDefinition::primary_key("id", ColumnType::Int64),
                ColumnDefinition::new("parent_id", ColumnType::Int64),
            ],
            rows,
            constraints: vec![NamedConstraint {
                name: "children_parent_fk".to_owned(),
                kind: ConstraintKind::ForeignKey {
                    columns: vec!["parent_id".to_owned()],
                    references_table: "parents".to_owned(),
                    references_columns: vec!["id".to_owned()],
                    on_delete: ReferentialAction::Restrict,
                    on_update: ReferentialAction::Restrict,
                },
            }],
            indexes: Vec::new(),
            generation: 2,
            legacy_json_keys: false,
        };
        let err = RowProjection::from_snapshot_parts(
            [
                (
                    "children".to_owned(),
                    child_parts(BTreeMap::from([(
                        "10".to_owned(),
                        make_row(vec![
                            ("id", Value::Int64(10)),
                            ("parent_id", Value::Int64(99)),
                        ]),
                    )])),
                ),
                (
                    "parents".to_owned(),
                    parent_parts(BTreeMap::from([(
                        "1".to_owned(),
                        make_row(vec![("id", Value::Int64(1))]),
                    )])),
                ),
            ],
            2,
        )
        .expect_err("reject missing FK parent row");
        assert!(err.to_string().contains("FK"), "unexpected error: {err}");

        // Unknown parent table with non-null child row fails.
        let err = RowProjection::from_snapshot_parts(
            [(
                "children".to_owned(),
                child_parts(BTreeMap::from([(
                    "10".to_owned(),
                    make_row(vec![
                        ("id", Value::Int64(10)),
                        ("parent_id", Value::Int64(1)),
                    ]),
                )])),
            )],
            2,
        )
        .expect_err("reject FK referencing unknown table");
        assert!(
            err.to_string().contains("unknown table"),
            "unexpected error: {err}"
        );

        // Valid FK (and NULL child value) passes even when child precedes parent in name order.
        RowProjection::from_snapshot_parts(
            [
                (
                    "children".to_owned(),
                    child_parts(BTreeMap::from([
                        (
                            "10".to_owned(),
                            make_row(vec![
                                ("id", Value::Int64(10)),
                                ("parent_id", Value::Int64(1)),
                            ]),
                        ),
                        (
                            "11".to_owned(),
                            make_row(vec![("id", Value::Int64(11)), ("parent_id", Value::Null)]),
                        ),
                    ])),
                ),
                (
                    "parents".to_owned(),
                    parent_parts(BTreeMap::from([(
                        "1".to_owned(),
                        make_row(vec![("id", Value::Int64(1))]),
                    )])),
                ),
            ],
            2,
        )
        .expect("valid FK and NULL FK child pass");

        // Self-referencing FK passes when row references itself.
        let self_ref = TableSnapshotParts {
            columns: vec![
                ColumnDefinition::primary_key("id", ColumnType::Int64),
                ColumnDefinition::new("parent_id", ColumnType::Int64),
            ],
            rows: BTreeMap::from([(
                "1".to_owned(),
                make_row(vec![
                    ("id", Value::Int64(1)),
                    ("parent_id", Value::Int64(1)),
                ]),
            )]),
            constraints: vec![NamedConstraint {
                name: "nodes_self_fk".to_owned(),
                kind: ConstraintKind::ForeignKey {
                    columns: vec!["parent_id".to_owned()],
                    references_table: "nodes".to_owned(),
                    references_columns: vec!["id".to_owned()],
                    on_delete: ReferentialAction::Restrict,
                    on_update: ReferentialAction::Restrict,
                },
            }],
            indexes: Vec::new(),
            generation: 1,
            legacy_json_keys: false,
        };
        RowProjection::from_snapshot_parts([("nodes".to_owned(), self_ref)], 1)
            .expect("self-referencing FK passes");

        // 4. Legacy JSON keys colliding on projected canonical key are rejected.
        let colliding_legacy = TableSnapshotParts {
            columns: vec![ColumnDefinition::primary_key("id", ColumnType::Json)],
            rows: BTreeMap::from([
                (
                    "1.0".to_owned(),
                    make_row(vec![("id", Value::Json(serde_json::json!(1.0)))]),
                ),
                (
                    "1.00".to_owned(),
                    make_row(vec![("id", Value::Json(serde_json::json!(1.0)))]),
                ),
            ]),
            constraints: Vec::new(),
            indexes: Vec::new(),
            generation: 1,
            legacy_json_keys: true,
        };
        let err = RowProjection::from_snapshot_parts([("jp".to_owned(), colliding_legacy)], 1)
            .expect_err("reject colliding projected primary keys under legacy_json_keys");
        assert!(
            err.to_string().contains("duplicate projected primary key"),
            "unexpected error: {err}"
        );
    }
}
