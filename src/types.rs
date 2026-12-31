use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum QueryPayload {
    Single(Statement),
    Batch(Vec<Statement>),
}

#[derive(Debug, Deserialize)]
pub struct Statement {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<Value>,
}

#[derive(Debug, Serialize)]
pub struct D1Response {
    pub errors: Vec<D1Error>,
    pub messages: Vec<String>,
    pub success: bool,
    pub result: Vec<StatementResult>,
}

#[derive(Debug, Serialize)]
pub struct StatementResult {
    pub results: Vec<Value>,
    pub success: bool,
    pub meta: Meta,
}

#[derive(Debug, Serialize)]
pub struct Meta {
    pub changed_db: bool,
    pub changes: u64,
    pub duration: f64,
    pub last_row_id: i64,
    pub rows_read: u64,
    pub rows_written: u64,
}

#[derive(Debug, Serialize)]
pub struct D1Error {
    pub code: u32,
    pub message: String,
}

impl D1Response {
    pub fn ok(result: Vec<StatementResult>) -> Self {
        Self {
            errors: vec![],
            messages: vec![],
            success: true,
            result,
        }
    }

    pub fn err(code: u32, message: impl Into<String>) -> Self {
        Self {
            errors: vec![D1Error {
                code,
                message: message.into(),
            }],
            messages: vec![],
            success: false,
            result: vec![],
        }
    }
}
