use crate::archive_manifest::{ArchiveObjectPointer, RecoveryArtifactPointer};
use crate::range_catalog::RangeDescriptor;
use opendb_common::{LogicalTimestamp, RangeId, TransactionId};
use serde::de::{self, Deserializer, MapAccess, VariantAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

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

/// Legacy `Json` payloads keep exact decimal tokens that the generic JSON
/// reader rounds or rejects. Capture the raw token text for this one
/// value, then apply the exact-decimal normalization to it alone.
fn legacy_json_value<E: de::Error>(raw: &RawValue) -> Result<Value, E> {
    let json = crate::jsonb::Jsonb::parse_wal(raw.get()).map_err(de::Error::custom)?;
    let canonical = json.canonical_key();
    let text = json.to_string();
    Ok(match json.into_native() {
        Ok(native) if crate::row_projection::jsonb_key(&native) == canonical => Value::Json(native),
        _ => Value::JsonKey {
            canonical,
            json: Some(text),
        },
    })
}

fn legacy_float_value<E: de::Error>(raw: &RawValue) -> Result<f64, E> {
    let text = raw.get();
    let token: String = if text.starts_with('"') {
        serde_json::from_str(text).map_err(de::Error::custom)?
    } else {
        text.to_owned()
    };
    let value: f64 = token.parse().map_err(de::Error::custom)?;
    if value.is_finite() {
        Ok(value)
    } else {
        Err(de::Error::custom("expected a finite Float64"))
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
                    "Float64" => Value::Float64(legacy_float_value(
                        &variant_access.newtype_variant::<Box<RawValue>>()?,
                    )?),
                    "Json" => {
                        legacy_json_value(&variant_access.newtype_variant::<Box<RawValue>>()?)?
                    }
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
                    "Float64" => {
                        Value::Float64(legacy_float_value(&map.next_value::<Box<RawValue>>()?)?)
                    }
                    "Json" => legacy_json_value(&map.next_value::<Box<RawValue>>()?)?,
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
