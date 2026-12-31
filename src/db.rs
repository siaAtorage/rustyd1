use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use rusqlite::{params_from_iter, ToSql};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::Write;
use std::time::Instant;

use crate::error::{AppError, AppResult};
use crate::types::{D1Response, Meta, Statement, StatementResult};

/// Hard safety net: stop materializing rows once we hit this many, and return
/// an error instead of letting a single SELECT consume unbounded memory.
pub const MAX_ROWS: usize = 10_000;

/// Maximum number of statements allowed in a single batch request.
pub const MAX_BATCH: usize = 100;

pub struct DbHandle {
    pub write_pool: Pool<SqliteConnectionManager>,
    pub read_pool: Pool<SqliteConnectionManager>,
}

pub struct AppState {
    pub dbs: HashMap<String, DbHandle>,
}

fn make_write_pool(path: &str) -> Pool<SqliteConnectionManager> {
    let manager = SqliteConnectionManager::file(path).with_init(|c| {
        c.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA busy_timeout=5000;
             PRAGMA foreign_keys=ON;
             PRAGMA cache_size=-32768;",
        )
    });
    Pool::builder()
        .max_size(1)
        .min_idle(None)
        .build(manager)
        .expect("write pool")
}

fn make_read_pool(path: &str) -> Pool<SqliteConnectionManager> {
    let manager = SqliteConnectionManager::file(path).with_init(|c| {
        c.execute_batch(
            "PRAGMA busy_timeout=5000;
             PRAGMA foreign_keys=ON;
             PRAGMA cache_size=-16384;",
        )
    });
    Pool::builder()
        .max_size(4)
        .min_idle(Some(1))
        .build(manager)
        .expect("read pool")
}

pub fn init_state(config: &HashMap<String, String>) -> AppState {
    let mut dbs = HashMap::new();
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|p| p.to_path_buf()))
        .unwrap_or_else(|| std::env::current_dir().unwrap());
    let data_dir = exe_dir.join("data");

    for (db_id, path) in config {
        let db_path = data_dir.join(path);
        if let Some(parent) = db_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let _ = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&db_path);

        let handle = DbHandle {
            write_pool: make_write_pool(db_path.to_str().unwrap()),
            read_pool: make_read_pool(db_path.to_str().unwrap()),
        };
        dbs.insert(db_id.clone(), handle);
    }
    AppState { dbs }
}

fn starts_with_ci(s: &str, prefix: &str) -> bool {
    let s = s.trim_start();
    s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix)
}

fn is_select(sql: &str) -> bool {
    starts_with_ci(sql, "SELECT")
        || starts_with_ci(sql, "PRAGMA")
        || starts_with_ci(sql, "EXPLAIN")
        || starts_with_ci(sql, "WITH")
        || starts_with_ci(sql, "VALUES")
}

fn json_to_sql(v: &Value) -> Box<dyn ToSql> {
    match v {
        Value::Null => Box::new(Option::<String>::None),
        Value::Bool(b) => Box::new(*b as i64),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Box::new(i)
            } else if let Some(f) = n.as_f64() {
                Box::new(f)
            } else {
                Box::new(Option::<String>::None)
            }
        }
        Value::String(s) => Box::new(s.clone()),
        _ => Box::new(v.to_string()),
    }
}

pub fn execute_sql(handle: &DbHandle, stmt: &Statement) -> AppResult<StatementResult> {
    let started = Instant::now();
    let select = is_select(&stmt.sql);

    let params: Vec<Box<dyn ToSql>> =
        stmt.params.iter().map(json_to_sql).collect();

    if select {
        let conn = handle.read_pool.get().map_err(|e| AppError::Sql(e.to_string()))?;
        let mut prepared = conn
            .prepare_cached(&stmt.sql)
            .map_err(|e| AppError::Sql(e.to_string()))?;
        let cols: Vec<String> = prepared
            .column_names()
            .iter()
            .map(|s| s.to_string())
            .collect();

        let mut rows_out = Vec::new();
        let mut row_iter = prepared
            .query(params_from_iter(params.iter().map(|b| b.as_ref())))
            .map_err(|e| AppError::Sql(e.to_string()))?;

        while let Some(row) = row_iter.next().map_err(|e| AppError::Sql(e.to_string()))? {
            if rows_out.len() >= MAX_ROWS {
                return Err(AppError::Sql("result set too large".into()));
            }
            let mut obj = serde_json::Map::new();
            for (i, name) in cols.iter().enumerate() {
                let val: rusqlite::types::Value =
                    row.get(i).map_err(|e| AppError::Sql(e.to_string()))?;
                let jv = match val {
                    rusqlite::types::Value::Null => Value::Null,
                    rusqlite::types::Value::Integer(i) => json!(i),
                    rusqlite::types::Value::Real(f) => json!(f),
                    rusqlite::types::Value::Text(s) => json!(s),
                    rusqlite::types::Value::Blob(b) => json!(b),
                };
                obj.insert(name.clone(), jv);
            }
            rows_out.push(Value::Object(obj));
        }

        let rows_read = rows_out.len() as u64;
        Ok(StatementResult {
            results: rows_out,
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
        let conn = handle.write_pool.get().map_err(|e| AppError::Sql(e.to_string()))?;
        conn.execute(&stmt.sql, params_from_iter(params.iter().map(|b| b.as_ref())))
            .map_err(|e| AppError::Sql(e.to_string()))?;
        let changes = conn.changes();
        let last_row_id = conn.last_insert_rowid();

        Ok(StatementResult {
            results: vec![],
            success: true,
            meta: Meta {
                changed_db: changes > 0,
                changes,
                duration: started.elapsed().as_secs_f64() * 1000.0,
                last_row_id,
                rows_read: 0,
                rows_written: changes,
            },
        })
    }
}

/// Stream rows from a SELECT query directly to a `Write` sink as a JSON array
/// of objects, without allocating a `serde_json::Map` per row. Each cell is
/// converted to a `serde_json::Value` (a small enum — no map allocation) and
/// written immediately via `serde_json::to_writer`, which handles string
/// escaping. Returns the number of rows streamed.
#[allow(dead_code)]
pub fn stream_rows_to_writer<W: Write>(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[&dyn ToSql],
    mut writer: W,
) -> AppResult<u64> {
    let mut prepared = conn
        .prepare_cached(sql)
        .map_err(|e| AppError::Sql(e.to_string()))?;
    let cols: Vec<String> = prepared
        .column_names()
        .iter()
        .map(|s| s.to_string())
        .collect();

    let mut row_iter = prepared
        .query(params_from_iter(params))
        .map_err(|e| AppError::Sql(e.to_string()))?;

    macro_rules! w {
        ($expr:expr) => {
            $expr.map_err(|e: std::io::Error| AppError::Sql(e.to_string()))?
        };
    }

    w!(writer.write_all(b"["));
    let mut count: u64 = 0;
    let mut first_row = true;

    while let Some(row) = row_iter.next().map_err(|e| AppError::Sql(e.to_string()))? {
        if !first_row {
            w!(writer.write_all(b","));
        }
        first_row = false;
        w!(writer.write_all(b"{"));

        for (i, name) in cols.iter().enumerate() {
            if i > 0 {
                w!(writer.write_all(b","));
            }
            // Column key (JSON-escaped)
            serde_json::to_writer(&mut writer, name)
                .map_err(|e| AppError::Sql(e.to_string()))?;
            w!(writer.write_all(b":"));

            // Cell value
            let val: rusqlite::types::Value =
                row.get(i).map_err(|e| AppError::Sql(e.to_string()))?;
            w!(write_sql_value_to_writer(&mut writer, &val));
        }

        w!(writer.write_all(b"}"));
        count += 1;
    }

    w!(writer.write_all(b"]"));
    Ok(count)
}

/// Write a single `rusqlite::types::Value` as JSON to a `Write` sink.
#[allow(dead_code)]
fn write_sql_value_to_writer<W: Write>(
    writer: &mut W,
    val: &rusqlite::types::Value,
) -> std::io::Result<()> {
    match val {
        rusqlite::types::Value::Null => writer.write_all(b"null"),
        rusqlite::types::Value::Integer(i) => write!(writer, "{}", i),
        rusqlite::types::Value::Real(f) => serde_json::to_writer(writer, f)
            .map_err(std::io::Error::other),
        rusqlite::types::Value::Text(s) => serde_json::to_writer(writer, s)
            .map_err(std::io::Error::other),
        rusqlite::types::Value::Blob(b) => {
            writer.write_all(b"[")?;
            for (j, byte) in b.iter().enumerate() {
                if j > 0 {
                    writer.write_all(b",")?;
                }
                write!(writer, "{}", byte)?;
            }
            writer.write_all(b"]")
        }
    }
}

pub fn run_query(
    state: &AppState,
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
        results.push(execute_sql(handle, stmt)?);
    }

    Ok(D1Response::ok(results))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use std::env;
    use std::path::{Path, PathBuf};

    use crate::types::QueryPayload;
    use crate::types::Statement;

    fn temp_path(name: &str) -> PathBuf {
        env::temp_dir().join(format!("rustyd1_test_{}_{}.sqlite", std::process::id(), name))
    }

    fn insert_rows(path: &PathBuf, n: usize) {
        let mut conn = Connection::open(path).unwrap();
        conn.execute_batch("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        let tx = conn.transaction().unwrap();
        for i in 0..n {
            tx.execute("INSERT INTO users (name) VALUES (?1)", [&format!("user-{i}")])
                .unwrap();
        }
        tx.commit().unwrap();
        drop(conn);
    }

    fn state_for(path: &Path) -> AppState {
        let mut cfg = HashMap::new();
        cfg.insert("test".to_string(), path.to_string_lossy().to_string());
        init_state(&cfg)
    }

    fn select_all(state: &AppState) -> AppResult<crate::types::D1Response> {
        run_query(
            state,
            "test",
            QueryPayload::Single(Statement {
                sql: "SELECT * FROM users".to_string(),
                params: vec![],
            }),
        )
    }

    #[test]
    fn select_over_limit_returns_error() {
        let path = temp_path("over_limit");
        let _ = std::fs::remove_file(&path);
        insert_rows(&path, 10_001);
        let state = state_for(&path);
        let err = select_all(&state).unwrap_err();
        assert!(matches!(err, AppError::Sql(msg) if msg == "result set too large"));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn select_at_limit_succeeds() {
        let path = temp_path("at_limit");
        let _ = std::fs::remove_file(&path);
        insert_rows(&path, 10_000);
        let state = state_for(&path);
        let resp = select_all(&state).unwrap();
        assert!(resp.success);
        assert_eq!(resp.result[0].results.len(), 10_000);
        assert_eq!(resp.result[0].meta.rows_read, 10_000);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn select_with_explicit_limit_not_rejected() {
        let path = temp_path("explicit_limit");
        let _ = std::fs::remove_file(&path);
        insert_rows(&path, 10_001);
        let state = state_for(&path);
        let resp = run_query(
            &state,
            "test",
            QueryPayload::Single(Statement {
                sql: "SELECT * FROM users LIMIT 500".to_string(),
                params: vec![],
            }),
        )
        .unwrap();
        assert!(resp.success);
        assert_eq!(resp.result[0].results.len(), 500);
        assert_eq!(resp.result[0].meta.rows_read, 500);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn batch_over_max_is_rejected() {
        let path = temp_path("batch_over_max");
        let _ = std::fs::remove_file(&path);
        insert_rows(&path, 10);
        let state = state_for(&path);

        let too_many: Vec<Statement> = (0..MAX_BATCH + 1)
            .map(|_| Statement {
                sql: "SELECT 1".to_string(),
                params: vec![],
            })
            .collect();
        let err = run_query(
            &state,
            "test",
            QueryPayload::Batch(too_many),
        )
        .unwrap_err();
        assert!(matches!(err, AppError::Sql(msg) if msg.contains("batch too large")));

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn batch_at_max_succeeds() {
        let path = temp_path("batch_at_max");
        let _ = std::fs::remove_file(&path);
        insert_rows(&path, 10);
        let state = state_for(&path);

        let exactly_max: Vec<Statement> = (0..MAX_BATCH)
            .map(|_| Statement {
                sql: "SELECT 1".to_string(),
                params: vec![],
            })
            .collect();
        let resp = run_query(
            &state,
            "test",
            QueryPayload::Batch(exactly_max),
        )
        .unwrap();
        assert!(resp.success);
        assert_eq!(resp.result.len(), MAX_BATCH);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn starts_with_ci_guard_and_match() {
        assert!(super::starts_with_ci("  select 1", "SELECT"));
        assert!(!super::starts_with_ci("SEL", "SELECT"));
        assert!(!super::starts_with_ci("INSERT", "SELECT"));
        assert!(super::starts_with_ci("SELECT", "SELECT"));
        assert!(super::starts_with_ci("  pragma table_info(users)", "PRAGMA"));
        assert!(!super::starts_with_ci("  explain ", "SELECT"));
    }

    #[test]
    fn is_select_detects_read_statements() {
        assert!(super::is_select("  select 1"));
        assert!(super::is_select("PRAGMA table_info(users)"));
        assert!(super::is_select("EXPLAIN QUERY PLAN SELECT 1"));
        assert!(super::is_select("WITH x AS (SELECT 1) SELECT * FROM x"));
        assert!(super::is_select("VALUES (1),(2)"));
        assert!(!super::is_select("INSERT INTO users (name) VALUES (?)"));
        assert!(!super::is_select("UPDATE users SET name = 'a'"));
        assert!(!super::is_select("DELETE FROM users"));
        assert!(!super::is_select("DROP TABLE users"));
        assert!(!super::is_select("SEL")); // length guard: prefix of SELECT
    }

    #[test]
    fn stream_rows_matches_value_based_byte_for_byte() {
        let path = temp_path("stream_compare");
        let _ = std::fs::remove_file(&path);
        insert_rows(&path, 100);
        let state = state_for(&path);

        // Value-based: run_query returns D1Response with Vec<Value>
        let value_resp = run_query(
            &state,
            "test",
            QueryPayload::Single(Statement {
                sql: "SELECT id, name FROM users ORDER BY id".to_string(),
                params: vec![],
            }),
        )
        .unwrap();
        let value_json = serde_json::to_vec(&value_resp.result[0].results).unwrap();

        // Streaming: write rows directly to a Vec<u8>
        let mut stream_buf = Vec::new();
        let conn = rusqlite::Connection::open(&path).unwrap();
        let count = stream_rows_to_writer(
            &conn,
            "SELECT id, name FROM users ORDER BY id",
            &[],
            &mut stream_buf,
        )
        .unwrap();

        // Streaming output must be byte-identical to Value-based output
        assert_eq!(value_json, stream_buf);
        assert_eq!(count, 100);

        // Streaming output must be valid JSON
        let parsed: Value = serde_json::from_slice(&stream_buf).unwrap();
        assert!(parsed.is_array());
        assert_eq!(parsed.as_array().unwrap().len(), 100);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn stream_rows_handles_null_and_text() {
        let path = temp_path("stream_null_text");
        let _ = std::fs::remove_file(&path);
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, note TEXT)",
        )
        .unwrap();
        conn.execute("INSERT INTO t (name, note) VALUES (?1, NULL)", ["a"]).unwrap();
        conn.execute("INSERT INTO t (name, note) VALUES (?1, ?2)", ["b", "hello \"world\""]).unwrap();
        drop(conn);

        let state = state_for(&path);
        let value_resp = run_query(
            &state,
            "test",
            QueryPayload::Single(Statement {
                sql: "SELECT id, name, note FROM t ORDER BY id".to_string(),
                params: vec![],
            }),
        )
        .unwrap();
        let value_json = serde_json::to_vec(&value_resp.result[0].results).unwrap();

        let mut stream_buf = Vec::new();
        let conn = rusqlite::Connection::open(&path).unwrap();
        stream_rows_to_writer(&conn, "SELECT id, name, note FROM t ORDER BY id", &[], &mut stream_buf)
            .unwrap();

        assert_eq!(value_json, stream_buf);
        let _ = std::fs::remove_file(&path);
    }
}
