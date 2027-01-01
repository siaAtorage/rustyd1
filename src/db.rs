use bytes::BytesMut;
use pglite::{MultiProcessOptions, PGlite, ToSql};
use postgres_types::{IsNull, Type};
use serde_json::Value;
use std::collections::HashMap;
use std::error::Error;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as TokioMutex, RwLock};

use crate::error::{AppError, AppResult};
use crate::types::{D1Response, Meta, Statement, StatementResult};

/// Hard safety net: stop materializing rows once we hit this many, and return
/// an error instead of letting a single SELECT consume unbounded memory.
pub const MAX_ROWS: usize = 10_000;

/// Maximum number of statements allowed in a single batch request.
pub const MAX_BATCH: usize = 100;

/// Maximum number of databases (configured + dynamically created).
pub const MAX_DATABASES: usize = 32;

pub struct DbHandle {
    pub db: PGlite,
    /// On-disk data directory for this database (removed on delete).
    pub path: std::path::PathBuf,
}

/// Concurrent registry of databases. `PGlite` is cheaply `Clone` (Arc-backed),
/// but we prefer borrowing under the read lock to avoid any handle cloning.
#[derive(Clone)]
pub struct AppState {
    pub dbs: Arc<RwLock<HashMap<String, DbHandle>>>,
}

/// Serializes database creation so two concurrent POST /db with the same name
/// cannot both run initdb on the same directory (postmaster.pid race).
fn create_mutex() -> &'static TokioMutex<()> {
    static M: OnceLock<TokioMutex<()>> = OnceLock::new();
    M.get_or_init(|| TokioMutex::new(()))
}

/// Shared per-database options used by both startup and dynamic creation.
fn db_options() -> MultiProcessOptions {
    MultiProcessOptions {
        max_connections: 10,
        min_connections: 1,
        idle_ttl: Duration::from_secs(300),
        relaxed_durability: true,
        ..Default::default()
    }
}

fn base_data_dir() -> std::path::PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|p| p.to_path_buf()))
        .unwrap_or_else(|| std::env::current_dir().unwrap())
        .join("data")
}

/// Validate a db_id that will become a filesystem directory.
fn validate_db_id(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        && name != "." && name != ".."
}

pub async fn init_state(config: &HashMap<String, String>) -> AppResult<AppState> {
    let mut dbs = HashMap::new();
    let data_dir = base_data_dir();

    // multi-process mode spawns one child postmaster per database, enabling
    // multiple concurrent databases in a single process.
    for (db_id, path) in config {
        let db_path = data_dir.join(path);
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let db = PGlite::open_multi_process(&db_path, db_options())
            .await
            .map_err(|e| AppError::Sql(format!("failed to open {db_id}: {e}")))?;

        dbs.insert(db_id.clone(), DbHandle { db, path: db_path });
    }
    Ok(AppState {
        dbs: Arc::new(RwLock::new(dbs)),
    })
}

/// Create a new database at runtime. Borrows the map only to check/insert; the
/// PGlite handle is stored once and never cloned on the hot query path.
pub async fn create_database(state: &AppState, db_id: &str) -> AppResult<()> {
    if !validate_db_id(db_id) {
        return Err(AppError::InvalidDatabaseName(db_id.to_string()));
    }

    let _guard = create_mutex().lock().await;

    // Check capacity and existence while holding the write lock (single check+insert).
    let mut dbs = state.dbs.write().await;
    if dbs.contains_key(db_id) {
        return Err(AppError::DatabaseAlreadyExists(db_id.to_string()));
    }
    if dbs.len() >= MAX_DATABASES {
        return Err(AppError::TooManyDatabases(format!(
            "max {MAX_DATABASES} databases"
        )));
    }

    let db_path = base_data_dir().join(db_id);
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let db = PGlite::open_multi_process(&db_path, db_options())
        .await
        .map_err(|e| AppError::Sql(format!("failed to create {db_id}: {e}")))?;

    dbs.insert(
        db_id.to_string(),
        DbHandle {
            db,
            path: db_path,
        },
    );
    Ok(())
}

/// Drop a database: remove from the map, then shut down its postmaster.
pub async fn delete_database(state: &AppState, db_id: &str) -> AppResult<()> {
    let handle = state
        .dbs
        .write()
        .await
        .remove(db_id)
        .ok_or_else(|| AppError::DatabaseNotFound(db_id.to_string()))?;

    handle
        .db
        .close()
        .await
        .map_err(|e| AppError::Sql(format!("failed to close {db_id}: {e}")))?;

    // Drop the on-disk data directory too, so recreating the same db_id starts
    // clean and deleted databases don't accumulate.
    match std::fs::remove_dir_all(&handle.path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(AppError::Io(e)),
    }
    Ok(())
}

/// List all database names (configured + dynamic).
pub async fn list_databases(state: &AppState) -> Vec<String> {
    let mut names: Vec<String> = state.dbs.read().await.keys().cloned().collect();
    names.sort();
    names
}

/// Owned parameter wrapper implementing `ToSql`. Each variant maps a
/// `serde_json::Value` to a Postgres-compatible type.
#[derive(Debug)]
enum PgParam {
    Null,
    Bool(bool),
    I32(i32),
    I64(i64),
    F64(f64),
    Text(String),
    Bytes(Vec<u8>),
}

impl ToSql for PgParam {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match self {
            PgParam::Null => Ok(IsNull::Yes),
            PgParam::Bool(b) => b.to_sql(ty, out),
            PgParam::I32(i) => i.to_sql(ty, out),
            PgParam::I64(i) => i.to_sql(ty, out),
            PgParam::F64(f) => f.to_sql(ty, out),
            PgParam::Text(s) => s.to_sql(ty, out),
            PgParam::Bytes(b) => b.to_sql(ty, out),
        }
    }

    fn accepts(ty: &Type) -> bool {
        matches!(
            ty,
            &Type::BOOL
                | &Type::INT2
                | &Type::INT4
                | &Type::INT8
                | &Type::FLOAT4
                | &Type::FLOAT8
                | &Type::TEXT
                | &Type::VARCHAR
                | &Type::BYTEA
                | &Type::JSON
                | &Type::JSONB
        )
    }

    fn to_sql_checked(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match self {
            PgParam::Null => Ok(IsNull::Yes),
            PgParam::Bool(b) => b.to_sql_checked(ty, out),
            PgParam::I32(i) => i.to_sql_checked(ty, out),
            PgParam::I64(i) => i.to_sql_checked(ty, out),
            PgParam::F64(f) => f.to_sql_checked(ty, out),
            PgParam::Text(s) => s.to_sql_checked(ty, out),
            PgParam::Bytes(b) => b.to_sql_checked(ty, out),
        }
    }
}

/// Convert a serde_json::Value to an owned PgParam.
fn json_to_pg_param(v: &Value) -> PgParam {
    match v {
        Value::Null => PgParam::Null,
        Value::Bool(b) => PgParam::Bool(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if i >= i32::MIN as i64 && i <= i32::MAX as i64 {
                    PgParam::I32(i as i32)
                } else {
                    PgParam::I64(i)
                }
            } else if let Some(f) = n.as_f64() {
                PgParam::F64(f)
            } else {
                PgParam::Null
            }
        }
        Value::String(s) => PgParam::Text(s.clone()),
        Value::Array(arr) => {
            let bytes: Vec<u8> = arr
                .iter()
                .filter_map(|v| v.as_u64().map(|b| b as u8))
                .collect();
            PgParam::Bytes(bytes)
        }
        Value::Object(_) => PgParam::Text(v.to_string()),
    }
}

/// Detect if a SQL statement is a read operation (SELECT, EXPLAIN, WITH, VALUES).
fn is_select(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    let upper = trimmed.to_uppercase();
    upper.starts_with("SELECT")
        || upper.starts_with("EXPLAIN")
        || upper.starts_with("WITH")
        || upper.starts_with("VALUES")
}

/// Execute one statement on a pinned connection (`Transaction`).
///
/// Pinning matters: pglite-rs's `query()` splits Parse+Describe and
/// Bind+Execute into two roundtrips. In multi-process mode the pool can route
/// those two roundtrips to different physical connections, so the unnamed
/// prepared statement (`""`) from the first roundtrip is missing on the second,
/// producing `08P01: bind message supplies N parameters, but prepared statement
/// "" requires M`. Running inside a `Transaction` pins one connection for the
/// whole batch, so both roundtrips — and `lastval()` — hit the same backend.
pub async fn execute_sql(
    tx: &pglite::Transaction<'_>,
    stmt: &Statement,
) -> AppResult<StatementResult> {
    let started = Instant::now();
    let select = is_select(&stmt.sql);

    let owned: Vec<PgParam> = stmt.params.iter().map(json_to_pg_param).collect();
    let params: Vec<&(dyn ToSql + Sync)> = owned.iter().map(|p| p as &(dyn ToSql + Sync)).collect();

    if select {
        let rows = tx
            .query(&stmt.sql, &params)
            .await
            .map_err(|e| AppError::Sql(e.to_string()))?;

        if rows.len() > MAX_ROWS {
            return Err(AppError::Sql("result set too large".into()));
        }

        let mut results = Vec::with_capacity(rows.len());
        for row in &rows {
            let mut obj = serde_json::Map::new();
            let col_count = row.len();
            for i in 0..col_count {
                let col_name = row.columns()[i].name().to_string();
                let val = row_to_json(row, i)?;
                obj.insert(col_name, val);
            }
            results.push(Value::Object(obj));
        }

        let rows_read = results.len() as u64;
        Ok(StatementResult {
            results,
            success: true,
            meta: Meta {
                changed_db: false,
                changes: 0,
                duration: started.elapsed().as_secs_f64() * 1000.0,
                last_row_id: 0,
                rows_read,
                rows_written: 0,
            },
        })
    } else {
        // pglite::exec() takes no parameters. Use query() for parameterized DML.
        tx.query(&stmt.sql, &params)
            .await
            .map_err(|e| AppError::Sql(e.to_string()))?;

        // lastval() only makes sense for INSERT (sequence-backed rows);
        // DDL like CREATE TABLE has no sequence, so skip it there.
        let is_insert = stmt.sql.trim_start().to_uppercase().starts_with("INSERT");
        let last_row_id: i64 = if is_insert {
            tx.query("SELECT lastval()", &[])
                .await
                .ok()
                .and_then(|rows| rows.first().map(|r| r.get::<i64>(0)).transpose().ok())
                .flatten()
                .unwrap_or(0)
        } else {
            0
        };

        Ok(StatementResult {
            results: vec![],
            success: true,
            meta: Meta {
                changed_db: true,
                changes: 1,
                duration: started.elapsed().as_secs_f64() * 1000.0,
                last_row_id,
                rows_read: 0,
                rows_written: 1,
            },
        })
    }
}

/// Convert a single row column to serde_json::Value based on the actual
/// PostgreSQL column type (from `Column::type_()`), avoiding wrong-type
/// decoding that would produce binary garbage.
fn row_to_json(row: &pglite::Row, idx: usize) -> AppResult<Value> {
    let col = &row.columns()[idx];
    use postgres_types::Type;
    match col.type_() {
        &Type::BOOL => Ok(row
            .get::<Option<bool>>(idx)
            .map(|v| match v {
                Some(b) => Value::Bool(b),
                None => Value::Null,
            })
            .unwrap_or(Value::Null)),
        &Type::INT2 | &Type::INT4 => Ok(row
            .get::<Option<i32>>(idx)
            .map(|v| match v {
                Some(i) => Value::Number(i.into()),
                None => Value::Null,
            })
            .unwrap_or(Value::Null)),
        &Type::INT8 => Ok(row
            .get::<Option<i64>>(idx)
            .map(|v| match v {
                Some(i) => Value::Number(i.into()),
                None => Value::Null,
            })
            .unwrap_or(Value::Null)),
        &Type::FLOAT4 | &Type::FLOAT8 => Ok(row
            .get::<Option<f64>>(idx)
            .map(|v| match v {
                Some(f) => Value::Number(
                    serde_json::Number::from_f64(f).unwrap_or(serde_json::Number::from(0)),
                ),
                None => Value::Null,
            })
            .unwrap_or(Value::Null)),
        &Type::BYTEA => Ok(row
            .get::<Option<Vec<u8>>>(idx)
            .map(|v| match v {
                Some(b) => {
                    Value::Array(b.iter().map(|byte| Value::Number((*byte).into())).collect())
                }
                None => Value::Null,
            })
            .unwrap_or(Value::Null)),
        // Text-ish types (TEXT, VARCHAR, CHAR, NAME, JSON, JSONB, UUID, DATE, ...)
        _ => Ok(row
            .get::<Option<String>>(idx)
            .map(|v| match v {
                Some(s) => Value::String(s),
                None => Value::Null,
            })
            .unwrap_or(Value::Null)),
    }
}

pub async fn run_query(
    state: &crate::db::AppState,
    db_id: &str,
    payload: crate::types::QueryPayload,
) -> AppResult<D1Response> {
    let statements = match payload {
        crate::types::QueryPayload::Single(s) => vec![s],
        crate::types::QueryPayload::Batch(v) => {
            if v.len() > MAX_BATCH {
                return Err(AppError::Sql(format!(
                    "batch too large: {} statements (max {})",
                    v.len(),
                    MAX_BATCH
                )));
            }
            v
        }
    };

    // Hold the read guard for the whole execution so the handle is borrowed,
    // never cloned; this also prevents a concurrent delete mid-batch.
    let guard = state.dbs.read().await;
    let handle = guard
        .get(db_id)
        .ok_or_else(|| AppError::DatabaseNotFound(db_id.to_string()))?;

    // Pin one connection for the whole request: fixes the multi-process pool's
    // split-roundtrip prepared statement bug and makes batches atomic.
    let tx = handle
        .db
        .transaction()
        .await
        .map_err(|e| AppError::Sql(e.to_string()))?;

    let mut results = Vec::with_capacity(statements.len());
    for stmt in &statements {
        results.push(execute_sql(&tx, stmt).await?);
    }
    tx.commit()
        .await
        .map_err(|e| AppError::Sql(e.to_string()))?;

    Ok(D1Response::ok(results))
}
