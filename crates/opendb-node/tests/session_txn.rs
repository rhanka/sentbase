//! B.4 (ODB-TXN-03) — per-session transaction buffer.
//!
//! Top risk recorded in `docs/roadmap/phase-b-sequencing-2026.md`: the pgwire
//! connection-task refactor leaks transaction state or breaks BEGIN/COMMIT
//! semantics under concurrent sessions. These tests pin the behaviour first.
//!
//! A pgwire connection is modelled by one `Session`: it owns the open
//! transaction buffer for the lifetime of the connection.

use opendb_common::OpenDbError;
use opendb_consensus::root_range::RootRange;
use opendb_node::database::Session;
use opendb_sql::{
    ast::{QueryResult, Statement},
    parser::parse,
};
use opendb_storage::commit_stream::Value;
use std::sync::Arc;

fn statement(sql: &str) -> Statement {
    parse(sql).expect("parse")
}

async fn open_session(root_range: &Arc<RootRange>) -> Session {
    Session::open(Arc::clone(root_range))
        .await
        .expect("open session")
}

fn command(tag: &str) -> QueryResult {
    QueryResult::Command {
        tag: tag.to_owned(),
    }
}

fn rows_of(result: QueryResult) -> Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[tokio::test]
async fn concurrent_sessions_keep_independent_transaction_state() {
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let root_range = RootRange::new(temp_dir.path());
    let mut first = open_session(&root_range).await;
    let mut second = open_session(&root_range).await;

    first
        .execute(statement("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"))
        .await
        .expect("create table");

    assert_eq!(
        first.execute(statement("BEGIN")).await.expect("first begin"),
        command("BEGIN")
    );
    // The second session must be able to open its own transaction while the
    // first one is still open. Today this fails with "a transaction is
    // already open" because the buffer is shared at the Database level.
    assert_eq!(
        second
            .execute(statement("BEGIN"))
            .await
            .expect("second begin while first transaction is open"),
        command("BEGIN")
    );

    first
        .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
        .await
        .expect("first insert");
    second
        .execute(statement("INSERT INTO accounts VALUES (2, 'Grace')"))
        .await
        .expect("second insert");

    // Uncommitted rows stay invisible to the other session.
    assert_eq!(
        rows_of(
            second
                .execute(statement("SELECT * FROM accounts WHERE id = 1"))
                .await
                .expect("second read of first's uncommitted row")
        ),
        Vec::<Vec<Value>>::new()
    );

    assert_eq!(
        second.execute(statement("ROLLBACK")).await.expect("rollback"),
        command("ROLLBACK")
    );
    assert_eq!(
        first.execute(statement("COMMIT")).await.expect("commit"),
        command("COMMIT")
    );

    let mut observer = open_session(&root_range).await;
    assert_eq!(
        rows_of(
            observer
                .execute(statement("SELECT * FROM accounts WHERE id = 1"))
                .await
                .expect("read committed row")
        ),
        vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]]
    );
    assert_eq!(
        rows_of(
            observer
                .execute(statement("SELECT * FROM accounts WHERE id = 2"))
                .await
                .expect("read rolled back row")
        ),
        Vec::<Vec<Value>>::new(),
        "ROLLBACK in the second session must not persist its row"
    );
}

#[tokio::test]
async fn overlapping_transactions_commit_and_rollback_independently() {
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let root_range = RootRange::new(temp_dir.path());
    let mut first = open_session(&root_range).await;
    let mut second = open_session(&root_range).await;
    first
        .execute(statement("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"))
        .await
        .expect("create table");

    first.execute(statement("BEGIN")).await.expect("first begin");
    second.execute(statement("BEGIN")).await.expect("second begin");
    first
        .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
        .await
        .expect("first insert");
    second
        .execute(statement("INSERT INTO accounts VALUES (2, 'Grace')"))
        .await
        .expect("second insert");

    first.execute(statement("COMMIT")).await.expect("first commit");
    second
        .execute(statement("ROLLBACK"))
        .await
        .expect("second rollback");

    // Each session is back to autocommit once its transaction ended.
    second
        .execute(statement("INSERT INTO accounts VALUES (3, 'Linus')"))
        .await
        .expect("autocommit insert after rollback");

    let mut observer = open_session(&root_range).await;
    assert_eq!(
        rows_of(
            observer
                .execute(statement("SELECT * FROM accounts"))
                .await
                .expect("read all rows")
        ),
        vec![
            vec![Value::Int64(1), Value::Text("Ada".to_owned())],
            vec![Value::Int64(3), Value::Text("Linus".to_owned())],
        ]
    );
}

#[tokio::test]
async fn dropping_a_session_mid_transaction_discards_its_buffer() {
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let root_range = RootRange::new(temp_dir.path());
    let mut setup = open_session(&root_range).await;
    setup
        .execute(statement("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"))
        .await
        .expect("create table");

    let mut abandoned = open_session(&root_range).await;
    abandoned.execute(statement("BEGIN")).await.expect("begin");
    abandoned
        .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
        .await
        .expect("insert");
    drop(abandoned);

    // A fresh session sees no row and can open a transaction of its own.
    let mut observer = open_session(&root_range).await;
    assert_eq!(
        rows_of(
            observer
                .execute(statement("SELECT * FROM accounts"))
                .await
                .expect("read after abandoned transaction")
        ),
        Vec::<Vec<Value>>::new()
    );
    observer.execute(statement("BEGIN")).await.expect("begin");
    observer
        .execute(statement("INSERT INTO accounts VALUES (2, 'Grace')"))
        .await
        .expect("insert");
    observer.execute(statement("COMMIT")).await.expect("commit");

    let mut reopened = open_session(&root_range).await;
    assert_eq!(
        rows_of(
            reopened
                .execute(statement("SELECT * FROM accounts"))
                .await
                .expect("read committed rows")
        ),
        vec![vec![Value::Int64(2), Value::Text("Grace".to_owned())]]
    );
}

#[tokio::test]
async fn error_inside_a_transaction_keeps_the_session_usable() {
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let root_range = RootRange::new(temp_dir.path());
    let mut session = open_session(&root_range).await;
    session
        .execute(statement("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"))
        .await
        .expect("create table");
    session.execute(statement("BEGIN")).await.expect("begin");
    session
        .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
        .await
        .expect("insert");

    let duplicated = session
        .execute(statement("INSERT INTO accounts VALUES (1, 'Ada again')"))
        .await;
    assert!(
        matches!(duplicated, Err(OpenDbError::InvalidInput(_))),
        "conflicting primary key must be rejected, got {duplicated:?}"
    );

    // The rejected statement did not cost the open transaction.
    session
        .execute(statement("INSERT INTO accounts VALUES (2, 'Grace')"))
        .await
        .expect("insert after rejected statement");
    assert_eq!(
        session.execute(statement("COMMIT")).await.expect("commit"),
        command("COMMIT")
    );

    let mut observer = open_session(&root_range).await;
    assert_eq!(
        rows_of(
            observer
                .execute(statement("SELECT * FROM accounts"))
                .await
                .expect("read committed rows")
        ),
        vec![
            vec![Value::Int64(1), Value::Text("Ada".to_owned())],
            vec![Value::Int64(2), Value::Text("Grace".to_owned())],
        ]
    );
}

#[tokio::test]
async fn uncommitted_rows_are_invisible_to_other_sessions() {
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let root_range = RootRange::new(temp_dir.path());
    let mut writer = open_session(&root_range).await;
    let mut reader = open_session(&root_range).await;
    writer
        .execute(statement("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)"))
        .await
        .expect("create table");

    writer.execute(statement("BEGIN")).await.expect("begin");
    writer
        .execute(statement("INSERT INTO accounts VALUES (1, 'Ada')"))
        .await
        .expect("insert");

    // The writer sees its own uncommitted row (current isolation semantics).
    assert_eq!(
        rows_of(
            writer
                .execute(statement("SELECT * FROM accounts WHERE id = 1"))
                .await
                .expect("writer read")
        ),
        vec![vec![Value::Int64(1), Value::Text("Ada".to_owned())]]
    );
    // The reader does not, and neither does it inherit the writer's buffer.
    assert_eq!(
        rows_of(
            reader
                .execute(statement("SELECT * FROM accounts WHERE id = 1"))
                .await
                .expect("reader read")
        ),
        Vec::<Vec<Value>>::new()
    );
    assert_eq!(
        reader.execute(statement("COMMIT")).await.expect("noop commit"),
        command("COMMIT"),
        "COMMIT outside a transaction stays a successful no-op"
    );

    writer.execute(statement("ROLLBACK")).await.expect("rollback");
}
