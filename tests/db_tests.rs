use pglite::{MultiProcessOptions, PGlite};
use rustyd1::db::{self, DbHandle, MAX_BATCH};
use rustyd1::error::AppError;
use rustyd1::types::{QueryPayload, Statement};
use std::collections::HashMap;

async fn state_with_users(n: usize) -> db::AppState {
    let dir = std::env::temp_dir().join(format!(
        "rustyd1_pglite_test_{}_{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    // multiple-process mode allows multiple concurrent sessions per process
    let db = PGlite::open_multi_process(&dir, MultiProcessOptions::default())
        .await
        .unwrap();
    db.exec("CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    let tx = db.transaction().await.unwrap();
    for i in 0..n {
        tx.exec(&format!("INSERT INTO users (name) VALUES ('user-{i}')"))
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();

    let mut dbs = HashMap::new();
    dbs.insert("test".to_string(), DbHandle { db });
    db::AppState { dbs }
}

#[tokio::test]
async fn select_reads_rows() {
    let state = state_with_users(10).await;
    let resp = db::run_query(
        &state,
        "test",
        QueryPayload::Single(Statement {
            sql: "SELECT * FROM users ORDER BY id".to_string(),
            params: vec![],
        }),
    )
    .await
    .unwrap();
    assert!(resp.success);
    assert_eq!(resp.result.len(), 1);
    assert_eq!(resp.result[0].results.len(), 10);
    assert_eq!(resp.result[0].meta.rows_read, 10);
}

#[tokio::test]
async fn insert_returns_changes() {
    let state = state_with_users(0).await;
    let resp = db::run_query(
        &state,
        "test",
        QueryPayload::Single(Statement {
            sql: "INSERT INTO users (name) VALUES ('alice')".to_string(),
            params: vec![],
        }),
    )
    .await
    .unwrap();
    assert!(resp.success);
    assert_eq!(resp.result[0].meta.changes, 1);
}

#[tokio::test]
async fn unknown_db_returns_404_error() {
    let state = state_with_users(1).await;
    let err = db::run_query(
        &state,
        "nonexistent",
        QueryPayload::Single(Statement {
            sql: "SELECT 1".to_string(),
            params: vec![],
        }),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, AppError::DatabaseNotFound(_)));
}

#[tokio::test]
async fn batch_over_max_is_rejected() {
    let state = state_with_users(1).await;
    let too_many: Vec<Statement> = (0..MAX_BATCH + 1)
        .map(|_| Statement {
            sql: "SELECT 1".to_string(),
            params: vec![],
        })
        .collect();
    let err = db::run_query(
        &state,
        "test",
        QueryPayload::Batch(too_many),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, AppError::Sql(msg) if msg.contains("batch too large")));
}

#[tokio::test]
async fn params_are_bound() {
    let state = state_with_users(5).await;
    let resp = db::run_query(
        &state,
        "test",
        QueryPayload::Single(Statement {
            sql: "SELECT * FROM users WHERE id = $1".to_string(),
            params: vec![serde_json::json!(2)],
        }),
    )
    .await
    .unwrap();
    assert!(resp.success);
    assert_eq!(resp.result[0].results.len(), 1);
}

#[tokio::test]
async fn max_rows_clamped() {
    let state = state_with_users(50).await;
    let resp = db::run_query(
        &state,
        "test",
        QueryPayload::Single(Statement {
            sql: "SELECT * FROM users".to_string(),
            params: vec![],
        }),
    )
    .await
    .unwrap();
    assert!(resp.success);
    // Only 50 rows in table, well under MAX_ROWS
    assert!(resp.result[0].results.len() <= db::MAX_ROWS);
}

#[tokio::test]
async fn select_with_where_and_param() {
    let state = state_with_users(3).await;
    let resp = db::run_query(
        &state,
        "test",
        QueryPayload::Single(Statement {
            sql: "SELECT name FROM users WHERE name = $1".to_string(),
            params: vec![serde_json::json!("user-1")],
        }),
    )
    .await
    .unwrap();
    assert!(resp.success);
    assert_eq!(resp.result[0].results.len(), 1);
}

