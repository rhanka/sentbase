use opendb_common::{LogicalTimestamp, TransactionId};
use opendb_storage::{
    commit_stream::{CommitRecord, Mutation},
    wal::Wal,
};

const FRAME_HEADER_LEN: usize = 16;
const FRAME_VERSION: u16 = 1;
const FRAME_RESERVED: u16 = 0;

fn decode_hex(input: &str) -> Vec<u8> {
    let hex = input
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .collect::<String>();
    assert_eq!(hex.len() % 2, 0, "hex fixture must have even length");
    hex.as_bytes()
        .chunks(2)
        .map(|chunk| {
            let value = std::str::from_utf8(chunk).expect("hex utf8");
            u8::from_str_radix(value, 16).expect("hex byte")
        })
        .collect()
}

fn frame_checksum(version_reserved: &[u8], payload_len: &[u8], payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(version_reserved);
    hasher.update(payload_len);
    hasher.update(payload);
    hasher.finalize()
}

fn assert_frame(bytes: &[u8]) {
    assert_eq!(&bytes[0..4], b"ODW1");
    assert_eq!(u16::from_le_bytes([bytes[4], bytes[5]]), FRAME_VERSION);
    assert_eq!(u16::from_le_bytes([bytes[6], bytes[7]]), FRAME_RESERVED);
    let payload_len = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
    assert_eq!(FRAME_HEADER_LEN + payload_len, bytes.len());
    let expected_checksum = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
    assert_eq!(
        expected_checksum,
        frame_checksum(&bytes[4..8], &bytes[8..12], &bytes[FRAME_HEADER_LEN..])
    );
}

#[tokio::test]
async fn wal_reads_frame_v1_record_v2_bootstrap_fixture() {
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let path = temp_dir.path().join("commit.wal");
    let bytes = decode_hex(include_str!(
        "fixtures/wal/frame-v1-record-v2-bootstrap.hex"
    ));
    assert_frame(&bytes);

    tokio::fs::write(&path, bytes)
        .await
        .expect("write wal fixture");

    let records = Wal::new(&path).read_all().await.expect("read fixture");

    assert_eq!(records, vec![CommitRecord::root_bootstrap(vec![0, 1, 2])]);
}

#[tokio::test]
async fn wal_reads_frame_v1_record_v2_range_split_fixture() {
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let path = temp_dir.path().join("commit.wal");
    let bytes = decode_hex(include_str!(
        "fixtures/wal/frame-v1-record-v2-range-split.hex"
    ));
    assert_frame(&bytes);

    tokio::fs::write(&path, bytes)
        .await
        .expect("write wal fixture");

    let records = Wal::new(&path).read_all().await.expect("read fixture");

    assert_eq!(records.len(), 1);
    assert!(matches!(
        records[0].mutations.as_slice(),
        [Mutation::SplitRange { .. }]
    ));
}

#[tokio::test]
async fn wal_reads_frame_v1_record_v2_alter_table_fixture() {
    use opendb_storage::commit_stream::AlterTableOp;
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let path = temp_dir.path().join("commit.wal");
    let bytes = decode_hex(include_str!(
        "fixtures/wal/frame-v1-record-v2-alter-table.hex"
    ));
    assert_frame(&bytes);

    tokio::fs::write(&path, bytes)
        .await
        .expect("write wal fixture");

    let records = Wal::new(&path).read_all().await.expect("read fixture");
    assert_eq!(records.len(), 1);
    let Mutation::AlterTable { table, op } = &records[0].mutations[0] else {
        panic!("expected AlterTable");
    };
    assert_eq!(table, "accounts");
    let AlterTableOp::AddColumn(column) = op else {
        panic!("expected AddColumn op");
    };
    assert_eq!(column.name, "status");
}

#[tokio::test]
async fn wal_reads_frame_v1_record_v2_jsonb_insert_fixture() {
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let path = temp_dir.path().join("commit.wal");
    let bytes = decode_hex(include_str!(
        "fixtures/wal/frame-v1-record-v2-jsonb-insert.hex"
    ));
    assert_frame(&bytes);

    tokio::fs::write(&path, bytes)
        .await
        .expect("write wal fixture");

    let records = Wal::new(&path).read_all().await.expect("read fixture");

    assert_eq!(records.len(), 1);
    let Mutation::InsertRow { table, values, .. } = &records[0].mutations[0] else {
        panic!("expected InsertRow mutation");
    };
    assert_eq!(table, "documents");
    let data = values
        .iter()
        .find(|cv| cv.column == "data")
        .expect("data column");
    match &data.value {
        opendb_storage::commit_stream::Value::Json(value) => {
            assert_eq!(value["k"], "v");
            assert_eq!(value["arr"], serde_json::json!([1, 2, 3]));
        }
        other => panic!("expected Json value, got {other:?}"),
    }
}

#[tokio::test]
async fn wal_reads_frame_v1_record_v2_typed_defaults_fixture() {
    use opendb_storage::commit_stream::{ColumnType, DefaultExpr};

    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let path = temp_dir.path().join("commit.wal");
    let bytes = decode_hex(include_str!(
        "fixtures/wal/frame-v1-record-v2-typed-defaults.hex"
    ));
    assert_frame(&bytes);

    tokio::fs::write(&path, bytes)
        .await
        .expect("write wal fixture");

    let records = Wal::new(&path).read_all().await.expect("read fixture");

    assert_eq!(records.len(), 1);
    let Mutation::CreateTable { table, columns } = &records[0].mutations[0] else {
        panic!("expected CreateTable mutation");
    };
    assert_eq!(table, "typed_events");
    assert_eq!(columns.len(), 4);
    assert_eq!(columns[3].name, "created_at");
    assert!(matches!(columns[3].data_type, ColumnType::Timestamp));
    assert!(!columns[3].nullable);
    assert!(matches!(columns[3].default, Some(DefaultExpr::Now)));
    assert!(matches!(columns[1].data_type, ColumnType::Bool));
    assert!(matches!(columns[2].data_type, ColumnType::Float64));
}

#[tokio::test]
async fn wal_replays_legacy_single_column_primary_key_and_row() {
    use opendb_storage::{commit_stream::Value, row_projection::RowProjection};

    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let path = temp_dir.path().join("commit.wal");
    let mut bytes = decode_hex(include_str!(
        "fixtures/wal/frame-v1-record-v2-typed-defaults.hex"
    ));
    // Encode a second frame using the legacy record and scalar row key.
    let payload = br#"{"version":2,"tx_id":8,"range_id":1,"ts":17,"actor":"system","mutations":[{"InsertRow":{"table":"typed_events","key":"1","values":[{"column":"id","value":{"Int64":1}},{"column":"completed","value":{"Bool":true}},{"column":"ratio","value":{"Float64":0.5}},{"column":"created_at","value":{"Timestamp":1700000000000000}}]}}]}"#;
    let version_reserved = [1, 0, 0, 0];
    let len = (payload.len() as u32).to_le_bytes();
    let checksum = frame_checksum(&version_reserved, &len, payload).to_le_bytes();
    bytes.extend(b"ODW1");
    bytes.extend(version_reserved);
    bytes.extend(len);
    bytes.extend(checksum);
    bytes.extend(payload);
    tokio::fs::write(&path, bytes)
        .await
        .expect("write legacy WAL");

    let records = Wal::new(&path).read_all().await.expect("open legacy WAL");
    let projection = RowProjection::rebuild(&records).expect("replay legacy WAL");
    let table = projection.table("typed_events").expect("legacy table");
    assert_eq!(table.rows["1"]["id"], Value::Int64(1));
    let id = Value::Int64(1);
    assert_eq!(table.row_key(|_, _| Some(&id)).as_deref(), Some("1"));
}

#[tokio::test]
async fn wal_keeps_legacy_jsonb_unique_rows_and_checks_new_writes_semantically() {
    use opendb_common::OpenDbError;
    use opendb_storage::{
        commit_stream::{
            AlterTableOp, ColumnDefinition, ColumnType, ColumnValue, ConstraintKind,
            NamedConstraint, Value,
        },
        row_projection::RowProjection,
    };

    let directory = tempfile::tempdir().unwrap();
    let wal = Wal::new(directory.path().join("commit.wal"));
    let record =
        |tx, mutation| CommitRecord::new(TransactionId(tx), LogicalTimestamp(tx), vec![mutation]);
    let create = record(
        1,
        Mutation::CreateTable {
            table: "documents".to_owned(),
            columns: vec![
                ColumnDefinition::primary_key("id", ColumnType::Int64),
                ColumnDefinition::new("data", ColumnType::Json),
            ],
        },
    );
    let unique = record(
        2,
        Mutation::AlterTable {
            table: "documents".to_owned(),
            op: AlterTableOp::AddConstraint(NamedConstraint {
                name: "documents_data_key".to_owned(),
                kind: ConstraintKind::Unique {
                    columns: vec!["data".to_owned()],
                },
            }),
        },
    );
    let insert = |tx, id: i64, json| {
        record(
            tx,
            Mutation::InsertRow {
                table: "documents".to_owned(),
                key: id.to_string(),
                values: vec![
                    ColumnValue {
                        column: "id".to_owned(),
                        value: Value::Int64(id),
                    },
                    ColumnValue {
                        column: "data".to_owned(),
                        value: Value::Json(serde_json::from_str(json).unwrap()),
                    },
                ],
            },
        )
    };
    let mut legacy = [create, unique, insert(3, 1, "1"), insert(4, 2, "1.0")];
    for record in &mut legacy {
        // Omitting the marker produces the original record-v2 JSON.
        record.semantic_jsonb_keys = false;
    }
    wal.append_many_with_len(&legacy).await.unwrap();
    let records = wal.read_all().await.unwrap();
    assert_eq!(records, legacy);
    let mut projection = RowProjection::rebuild(&records).unwrap();
    assert_eq!(projection.table("documents").unwrap().rows.len(), 2);
    assert!(matches!(
        projection.apply(&insert(5, 3, "1.00")),
        Err(OpenDbError::DuplicateKey { constraint, .. }) if constraint == "documents_data_key"
    ));
    // This decimal exercises the native float representation across a WAL round trip.
    let current = insert(5, 3, "0.8455124082255701");
    projection.apply(&current).unwrap();
    wal.append(&current).await.unwrap();
    let records = wal.read_all().await.unwrap();
    assert_eq!(records.last(), Some(&current));
    assert_eq!(RowProjection::rebuild(&records).unwrap(), projection);
}

#[tokio::test]
async fn wal_recovers_composite_rekey_before_a_torn_frame() {
    use opendb_storage::{
        commit_stream::{ColumnDefinition, ColumnType, ColumnValue, Value},
        row_projection::RowProjection,
    };
    use tokio::io::AsyncWriteExt;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("commit.wal");
    let record =
        |tx, mutation| CommitRecord::new(TransactionId(tx), LogicalTimestamp(tx), vec![mutation]);
    let mut a = ColumnDefinition::primary_key("a", ColumnType::Int64);
    a.primary_key_position = Some(1);
    let mut b = ColumnDefinition::primary_key("b", ColumnType::Int64);
    b.primary_key_position = Some(0);
    let table = "pairs".to_owned();
    let column = |name: &str, value| ColumnValue {
        column: name.to_owned(),
        value: Value::Int64(value),
    };
    let insert = |tx| {
        record(
            tx,
            Mutation::InsertRow {
                table: table.clone(),
                key: "1:21:1".to_owned(),
                values: vec![column("a", 1), column("b", 2)],
            },
        )
    };
    let rekey = |tx, key: &str, a| {
        record(
            tx,
            Mutation::UpdateRow {
                table: table.clone(),
                key: key.to_owned(),
                assignments: vec![column("a", a)],
            },
        )
    };
    let wal = Wal::new(&path);
    wal.append_many_with_len(&[
        record(
            1,
            Mutation::CreateTable {
                table: table.clone(),
                columns: vec![a, b],
            },
        ),
        insert(2),
        rekey(3, "1:21:1", 3),
    ])
    .await
    .unwrap();
    drop(wal);

    let torn_path = directory.path().join("torn.wal");
    Wal::new(&torn_path)
        .append(&rekey(4, "1:21:3", 4))
        .await
        .unwrap();
    let mut torn = tokio::fs::read(torn_path).await.unwrap();
    torn.truncate(torn.len() - 5);
    let mut file = tokio::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .await
        .unwrap();
    file.write_all(&torn).await.unwrap();
    file.sync_data().await.unwrap();
    drop(file);

    let reopened = Wal::new(&path);
    let records = reopened.read_all().await.unwrap();
    assert_eq!(records.len(), 3);
    let projection = RowProjection::rebuild(&records).unwrap();
    let rows = &projection.table(&table).unwrap().rows;
    assert_eq!(
        rows.keys().map(String::as_str).collect::<Vec<_>>(),
        ["1:21:3"]
    );
    assert_eq!(rows["1:21:3"]["a"], Value::Int64(3));

    reopened.append(&insert(4)).await.unwrap();
    drop(reopened);
    let records = Wal::new(&path).read_all().await.unwrap();
    assert_eq!(records.len(), 4);
    let projection = RowProjection::rebuild(&records).unwrap();
    let rows = &projection.table(&table).unwrap().rows;
    assert_eq!(
        rows.keys().map(String::as_str).collect::<Vec<_>>(),
        ["1:21:1", "1:21:3"]
    );
}

#[tokio::test]
async fn wal_round_trips_binary_float_bits_with_exact_jsonb_parsing() {
    use opendb_storage::commit_stream::{ColumnValue, Value};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("floats.wal");
    let numbers = [
        -0.0,
        0.8455124082255701,
        f64::MAX,
        f64::MIN_POSITIVE,
        f64::from_bits(1),
    ];
    let record = CommitRecord::new(
        TransactionId(1),
        LogicalTimestamp(1),
        vec![Mutation::InsertRow {
            table: "floats".to_owned(),
            key: "1".to_owned(),
            values: numbers
                .iter()
                .enumerate()
                .map(|(index, value)| ColumnValue {
                    column: format!("value_{index}"),
                    value: Value::Float64(*value),
                })
                .collect(),
        }],
    );
    Wal::new(&path).append(&record).await.unwrap();
    let replayed = Wal::new(&path).read_all().await.unwrap();
    let Mutation::InsertRow { values, .. } = &replayed[0].mutations[0] else {
        panic!("expected INSERT");
    };
    for (column, expected) in values.iter().zip(numbers) {
        let Value::Float64(actual) = column.value else {
            panic!("expected Float64");
        };
        assert_eq!(actual.to_bits(), expected.to_bits());
    }
}

#[tokio::test]
async fn wal_rejects_non_finite_values_without_changing_the_durable_prefix() {
    use opendb_storage::commit_stream::{ColumnValue, Value};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("commit.wal");
    let wal = Wal::new(&path);
    let bootstrap = CommitRecord::root_bootstrap(vec![0]);
    let prefix_len = wal.append_with_len(&bootstrap).await.unwrap();
    for value in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
        let bad = CommitRecord::new(
            TransactionId(1),
            LogicalTimestamp(1),
            vec![Mutation::InsertRow {
                table: "pairs".to_owned(),
                key: "3:inf1:1".to_owned(),
                values: vec![ColumnValue {
                    column: "a".to_owned(),
                    value: Value::Float64(value),
                }],
            }],
        );
        assert!(
            wal.append(&bad)
                .await
                .unwrap_err()
                .to_string()
                .contains("non-finite Float64")
        );
        assert_eq!(wal.byte_len().await.unwrap(), prefix_len);
    }
    drop(wal);
    assert_eq!(Wal::new(&path).read_all().await.unwrap(), vec![bootstrap]);
}
