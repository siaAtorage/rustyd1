use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use pglite::Error as PgError;
use std::io;
use thiserror::Error;
use tracing::error;

use crate::types::D1Response;

/// One error type for the whole service. Every failure a handler can produce
/// lives here; it is mapped to exactly one HTTP response in `IntoResponse`.
#[derive(Debug, Error)]
pub enum AppError {
    #[error("database not found: {0}")]
    DatabaseNotFound(String),

    #[error("database already exists: {0}")]
    DatabaseAlreadyExists(String),

    #[error("invalid database name: {0}")]
    InvalidDatabaseName(String),

    #[error("too many databases: {0}")]
    TooManyDatabases(String),

    #[error("sql error: {0}")]
    Sql(String),

    #[error("pglite error: {0}")]
    Pg(#[from] PgError),

    #[error("io error: {0}")]
    Io(#[from] io::Error),

    #[error("internal error")]
    Internal(#[from] anyhow::Error),
}

pub type AppResult<T> = std::result::Result<T, AppError>;

impl AppError {
    fn status_and_d1(&self) -> (StatusCode, u32, String) {
        match self {
            AppError::DatabaseNotFound(db_id) => (
                StatusCode::NOT_FOUND,
                4040,
                format!("database not found: {db_id}"),
            ),
            AppError::DatabaseAlreadyExists(db_id) => (
                StatusCode::CONFLICT,
                4090,
                format!("database already exists: {db_id}"),
            ),
            AppError::InvalidDatabaseName(name) => (
                StatusCode::BAD_REQUEST,
                4000,
                format!("invalid database name: {name}"),
            ),
            AppError::TooManyDatabases(msg) => (
                StatusCode::SERVICE_UNAVAILABLE,
                5030,
                msg.clone(),
            ),
            AppError::Sql(msg) => (StatusCode::BAD_REQUEST, 1000, msg.clone()),
            AppError::Pg(err) => {
                error!(error = ?err, "pglite error");
                (
                    StatusCode::BAD_REQUEST,
                    1000,
                    format!("pglite error: {err}"),
                )
            }
            AppError::Io(err) => {
                error!(error = ?err, "io error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    5000,
                    format!("io error: {err}"),
                )
            }
            AppError::Internal(_) => {
                error!(error = ?self, "internal server error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    5000,
                    "internal error".to_string(),
                )
            }
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code, message) = self.status_and_d1();
        let body = D1Response::err(code, message);
        (status, Json(body)).into_response()
    }
}
