use bytes::BytesMut;
use pglite::{MultiProcessOptions, PGlite, ToSql};
use postgres_types::{IsNull, Type};
use serde_json::Value;
use std::collections::HashMap;
use std::error::Error;
use std::time::{Duration, Instant};

use crate::error::{AppError, AppResult};
use crate::types::{D1Response, Meta, Statement, StatementResult};

/// Hard safety net: stop materializing rows once we hit this many, and return
/// an error instead of letting a single SELECT consume unbounded memory.
pub const MAX_ROWS: usize = 10_000;

/// Maximum number of statements allowed in a single batch request.
pub const MAX_BATCH: usize = 100;

pub struct DbHandle {
    pub db: PGlite,
}

pub struct AppState {
    pub dbs: HashMap<String, DbHandle>,
}

pub async fn init_state(config: &HashMap<String, String>) -> AppResult<AppState> {
    let mut dbs = HashMap::new();
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|p| p.to_path_buf()))
        .unwrap_or_else(|| std::env::current_dir().unwrap());
    let data_dir = exe_dir.join("data");

    // multi-process mode spawns one child postmaster per database, enabling
    // multiple concurrent databases in a single process.
    for (db_id, path) in config {
        let db_path = data_dir.join(path);
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let options = MultiProcessOptions {
            max_connections: 10,
            min_connections: 1,
            idle_ttl: Duration::from_secs(300),
            relaxed_durability: true,
            ..Default::default()
        };

        let db = PGlite::open_multi_process(&db_path, options)
            .await
            .map_err(|e| AppError::Sql(format!("failed to open {db_id}: {e}")))?;

        dbs.insert(db_id.clone(), DbHandle { db });
    }
    Ok(AppState { dbs })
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

pub async fn execute_sql(db: &PGlite, stmt: &Statement) -> AppResult<StatementResult> {
    let started = Instant::now();
    let select = is_select(&stmt.sql);

    let owned: Vec<PgParam> = stmt.params.iter().map(json_to_pg_param).collect();
    let params: Vec<&(dyn ToSql + Sync)> = owned.iter().map(|p| p as &(dyn ToSql + Sync)).collect();

    if select {
        let rows = db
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
        db.query(&stmt.sql, &params)
            .await
            .map_err(|e| AppError::Sql(e.to_string()))?;

        // lastval() only makes sense for INSERT (sequence-backed rows);
        // DDL like CREATE TABLE has no sequence, so skip it there.
        let is_insert = stmt.sql.trim_start().to_uppercase().starts_with("INSERT");
        let last_row_id: i64 = if is_insert {
            db.query("SELECT lastval()", &[])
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
    let handle = state
        .dbs
        .get(db_id)
        .ok_or_else(|| AppError::DatabaseNotFound(db_id.to_string()))?;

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

    let mut results = Vec::with_capacity(statements.len());
    for stmt in &statements {
        results.push(execute_sql(&handle.db, stmt).await?);
    }

    Ok(D1Response::ok(results))
}
