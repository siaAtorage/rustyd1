use axum::{
    extract::{Path, State},
    http::{HeaderName, Method, StatusCode, header},
    routing::{delete, get, post},
    Json, Router,
};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;
use tower_http::{
    catch_panic::CatchPanicLayer,
    compression::CompressionLayer,
    cors::CorsLayer,
    limit::RequestBodyLimitLayer,
    request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer},
    sensitive_headers::SetSensitiveRequestHeadersLayer,
    timeout::TimeoutLayer,
    trace::TraceLayer,
};
use tracing::info;

use rustyd1::config::Config;
use rustyd1::db::AppState;
use rustyd1::error::AppResult;
use rustyd1::types::{D1Response, QueryPayload};

async fn health() -> &'static str {
    "ok"
}

#[derive(Debug, Deserialize)]
struct CreateDbRequest {
    name: String,
}

#[axum::debug_handler]
async fn query_handler(
    State(state): State<Arc<AppState>>,
    Path(db_id): Path<String>,
    Json(payload): Json<QueryPayload>,
) -> AppResult<Json<D1Response>> {
    let resp = rustyd1::db::run_query(&state, &db_id, payload).await?;
    Ok(Json(resp))
}

#[axum::debug_handler]
async fn create_db_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateDbRequest>,
) -> AppResult<(StatusCode, Json<D1Response>)> {
    rustyd1::db::create_database(&state, &req.name).await?;
    Ok((
        StatusCode::CREATED,
        Json(D1Response::ok(vec![rustyd1::types::StatementResult {
            results: vec![serde_json::json!({ "db_id": req.name })],
            success: true,
            meta: rustyd1::types::Meta {
                changed_db: true,
                changes: 0,
                duration: 0.0,
                last_row_id: 0,
                rows_read: 0,
                rows_written: 0,
            },
        }])),
    ))
}

#[axum::debug_handler]
async fn delete_db_handler(
    State(state): State<Arc<AppState>>,
    Path(db_id): Path<String>,
) -> AppResult<(StatusCode, Json<D1Response>)> {
    rustyd1::db::delete_database(&state, &db_id).await?;
    Ok((
        StatusCode::OK,
        Json(D1Response::ok(vec![rustyd1::types::StatementResult {
            results: vec![],
            success: true,
            meta: rustyd1::types::Meta {
                changed_db: true,
                changes: 1,
                duration: 0.0,
                last_row_id: 0,
                rows_read: 0,
                rows_written: 0,
            },
        }])),
    ))
}

#[axum::debug_handler]
async fn list_dbs_handler(
    State(state): State<Arc<AppState>>,
) -> AppResult<Json<D1Response>> {
    let names = rustyd1::db::list_databases(&state).await;
    Ok(Json(D1Response::ok(vec![
        rustyd1::types::StatementResult {
            results: vec![serde_json::json!({ "databases": names })],
            success: true,
            meta: rustyd1::types::Meta {
                changed_db: false,
                changes: 0,
                duration: 0.0,
                last_row_id: 0,
                rows_read: 0,
                rows_written: 0,
            },
        },
    ])))
}

fn build_app(state: Arc<AppState>) -> Router {
    let request_id = HeaderName::from_static("x-request-id");

    Router::new()
        .route("/health", get(health))
        .route("/db", post(create_db_handler))
        .route("/db", get(list_dbs_handler))
        .route("/db/{db_id}", delete(delete_db_handler))
        .route("/db/{db_id}/query", post(query_handler))
        .with_state(state)
        .layer(CatchPanicLayer::new())
        .layer(RequestBodyLimitLayer::new(4 * 1024 * 1024)) // 4 MiB max body
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_secs(10),
        ))
        .layer(TraceLayer::new_for_http())
        .layer(PropagateRequestIdLayer::new(request_id.clone()))
        .layer(SetRequestIdLayer::new(request_id.clone(), MakeRequestUuid))
        .layer(SetSensitiveRequestHeadersLayer::new([
            header::AUTHORIZATION,
            header::COOKIE,
        ]))
        .layer(CompressionLayer::new())
        .layer(
            CorsLayer::new()
                .allow_origin(tower_http::cors::Any)
                .allow_methods([Method::GET, Method::POST])
                .allow_headers([header::CONTENT_TYPE, header::AUTHORIZATION])
                .max_age(Duration::from_secs(600)),
        )
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let config = Config::load("config.json").unwrap_or_else(|e| {
        eprintln!("failed to load config: {e}");
        std::process::exit(1);
    });

    let state = Arc::new(
        rustyd1::db::init_state(&config.databases)
            .await
            .unwrap_or_else(|e| {
                eprintln!("failed to init state: {e}");
                std::process::exit(1);
            }),
    );

    let app = build_app(state);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000")
        .await
        .expect("failed to bind");
    info!("listening on {}", listener.local_addr().unwrap());
    axum::serve(listener, app).await.expect("server error");
}
