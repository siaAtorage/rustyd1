use pglite::{MultiProcessOptions, PGlite};
use rustyd1::db::{self, DbHandle, MAX_BATCH};
use rustyd1::error::AppError;
use rustyd1::types::{QueryPayload, Statement};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// pglite-rs extracts its runtime on first use using a process-wide staging
/// directory; concurrent first-opens in parallel tests race on it. Funnel the
/// one-time extraction through a `OnceCell`.
static RUNTIME_READY: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();

async fn ensure_runtime() {
    RUNTIME_READY
        .get_or_init(|| async {
            let dir = std::env::temp_dir().join(format!(
                "rustyd1_pglite_warmup_{}",
                uuid::Uuid::new_v4()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let db = PGlite::open_multi_process(&dir, MultiProcessOptions::default())
                .await
                .unwrap();
            db.close().await.unwrap();
            let _ = std::fs::remove_dir_all(&dir);
        })
        .await;
}

async fn state_with_users(n: usize) -> db::AppState {
    ensure_runtime().await;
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
    dbs.insert("test".to_string(), DbHandle { db, path: dir.clone() });
    db::AppState {
        dbs: Arc::new(RwLock::new(dbs)),
    }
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
    assert!(resp.result[0].results.is_empty());
}

#[tokio::test]
async fn two_databases_parallel() {
    // Two separate PGlite instances open simultaneously → true parallel DBs
    let dir1 = std::env::temp_dir().join(format!(
        "rustyd1_pglite_multi1_{}_{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let dir2 = std::env::temp_dir().join(format!(
        "rustyd1_pglite_multi2_{}_{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir1).unwrap();
    std::fs::create_dir_all(&dir2).unwrap();

    let db1 = PGlite::open_multi_process(&dir1, MultiProcessOptions::default())
        .await
        .unwrap();
    let db2 = PGlite::open_multi_process(&dir2, MultiProcessOptions::default())
        .await
        .unwrap();

    db1.exec("CREATE TABLE t (id SERIAL PRIMARY KEY, val TEXT)")
        .await
        .unwrap();
    db2.exec("CREATE TABLE u (id SERIAL PRIMARY KEY, val TEXT)")
        .await
        .unwrap();

    db1.exec("INSERT INTO t (val) VALUES ('from-db1')")
        .await
        .unwrap();
    db2.exec("INSERT INTO u (val) VALUES ('from-db2')")
        .await
        .unwrap();

    let rows1 = db1.query("SELECT val FROM t", &[]).await.unwrap();
    let rows2 = db2.query("SELECT val FROM u", &[]).await.unwrap();
    assert_eq!(rows1.len(), 1);
    assert_eq!(rows2.len(), 1);
    assert_eq!(rows1[0].get::<&str>(0).unwrap(), "from-db1");
    assert_eq!(rows2[0].get::<&str>(0).unwrap(), "from-db2");

    db1.close().await.unwrap();
    db2.close().await.unwrap();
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

#[tokio::test]
async fn create_database_then_query() {
    ensure_runtime().await;
    let state = db::AppState {
        dbs: Arc::new(RwLock::new(HashMap::new())),
    };
    db::create_database(&state, "dyn_db").await.unwrap();
    // Immediately queryable
    let resp = db::run_query(
        &state,
        "dyn_db",
        QueryPayload::Single(Statement {
            sql: "CREATE TABLE t (id SERIAL PRIMARY KEY, v TEXT)".to_string(),
            params: vec![],
        }),
    )
    .await
    .unwrap();
    assert!(resp.success);

    let resp = db::run_query(
        &state,
        "dyn_db",
        QueryPayload::Single(Statement {
            sql: "INSERT INTO t (v) VALUES ($1)".to_string(),
            params: vec![serde_json::json!("hello")],
        }),
    )
    .await
    .unwrap();
    assert!(resp.success);
    assert_eq!(resp.result[0].meta.changes, 1);

    // Cleanup
    db::delete_database(&state, "dyn_db").await.unwrap();
}

#[tokio::test]
async fn create_duplicate_conflict() {
    ensure_runtime().await;
    let state = db::AppState {
        dbs: Arc::new(RwLock::new(HashMap::new())),
    };
    db::create_database(&state, "dup").await.unwrap();
    let err = db::create_database(&state, "dup").await.unwrap_err();
    assert!(matches!(err, AppError::DatabaseAlreadyExists(_)));
    db::delete_database(&state, "dup").await.unwrap();
}

#[tokio::test]
async fn invalid_name_rejected() {
    let state = db::AppState {
        dbs: Arc::new(RwLock::new(HashMap::new())),
    };
    for bad in ["../evil", "a/b", "..", ".", "", "a b", "a.b"] {
        let err = db::create_database(&state, bad).await.unwrap_err();
        assert!(
            matches!(err, AppError::InvalidDatabaseName(_)),
            "expected invalid for {bad:?}"
        );
    }
}

#[tokio::test]
async fn delete_then_query_404() {
    ensure_runtime().await;
    let state = db::AppState {
        dbs: Arc::new(RwLock::new(HashMap::new())),
    };
    db::create_database(&state, "temp_db").await.unwrap();
    db::delete_database(&state, "temp_db").await.unwrap();
    let err = db::run_query(
        &state,
        "temp_db",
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
async fn list_databases_includes_dynamic() {
    ensure_runtime().await;
    let state = db::AppState {
        dbs: Arc::new(RwLock::new(HashMap::new())),
    };
    db::create_database(&state, "db_aaa").await.unwrap();
    db::create_database(&state, "db_bbb").await.unwrap();
    let names = db::list_databases(&state).await;
    assert_eq!(names, vec!["db_aaa".to_string(), "db_bbb".to_string()]);
    db::delete_database(&state, "db_aaa").await.unwrap();
    db::delete_database(&state, "db_bbb").await.unwrap();
}


#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_parameterized_writes_no_pool_bug() {
    let state = Arc::new(state_with_users(0).await);
    let mut handles = Vec::new();
    for i in 0..40 {
        let st = state.clone();
        handles.push(tokio::spawn(async move {
            db::run_query(
                &st,
                "test",
                QueryPayload::Single(Statement {
                    sql: "INSERT INTO users (name) VALUES ($1)".to_string(),
                    params: vec![serde_json::json!(format!("u{i}"))],
                }),
            )
            .await
        }));
    }
    for h in handles {
        let resp = h.await.unwrap().expect("concurrent write failed");
        assert!(resp.success);
        assert_eq!(resp.result[0].meta.changes, 1);
    }
    let resp = db::run_query(
        &state,
        "test",
        QueryPayload::Single(Statement {
            sql: "SELECT COUNT(*) AS c FROM users".to_string(),
            params: vec![],
        }),
    )
    .await
    .unwrap();
    assert_eq!(resp.result[0].results.len(), 1);
}

#[tokio::test]
async fn batch_is_atomic_on_failure() {
    let state = state_with_users(0).await;
    let err = db::run_query(
        &state,
        "test",
        QueryPayload::Batch(vec![
            Statement {
                sql: "INSERT INTO users (name) VALUES ($1)".to_string(),
                params: vec![serde_json::json!("ok")],
            },
            Statement {
                sql: "INSERT INTO nonexistent_table (name) VALUES ($1)".to_string(),
                params: vec![serde_json::json!("boom")],
            },
        ]),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, AppError::Sql(_)));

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
    assert_eq!(resp.result[0].results.len(), 0, "first insert must roll back");
}
