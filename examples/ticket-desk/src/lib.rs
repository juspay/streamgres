//! A support desk whose reads go through an embedded Streamgres, and whose writes reach it through Postgres's change feed.

pub mod db;
pub mod reads;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use streamgres::diesel::LoadAndSync;
use streamgres::{Config, Streamgres, Ttl};

use crate::db::{Pool, Status};
use crate::reads::{Failure, Read};

/// Everything a request needs: Streamgres for reads, the app's pool for writes, and the background writer's switch.
#[derive(Clone)]
pub struct App {
    pub sg: Streamgres,
    pool: Pool,
    writer: Arc<Writer>,
}

#[derive(Default)]
struct Writer {
    on: AtomicBool,
    writes: AtomicU64,
}

/// Streamgres for the desk, with every setting spelled out.
fn config(database_url: &str) -> Config {
    Config::new(database_url)
        .schemas(["public"])
        .max_connections(4)
        .max_memory(64 << 20)
        .default_ttl(Duration::from_secs(300))
        .start_timeout(Duration::from_secs(20))
}

impl App {
    /// Installs the tables, starts Streamgres and warms the organizations from synchronous code.
    pub async fn start(database_url: &str) -> Result<App, String> {
        let pool = db::pool(database_url).await?;
        db::install(&pool).await?;
        let sg = Streamgres::start(config(database_url))
            .await
            .map_err(|error| format!("Streamgres: {error}"))?;
        let warm = sg.clone();
        // A blocking caller ends the same read with `.wait()` instead of `.await`.
        let orgs = tokio::task::spawn_blocking(move || {
            reads::orgs_query().load_and_sync::<db::Org>(&warm).ttl(Ttl::Forever).wait()
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| format!("warming the organizations: {error}"))?;
        println!("Streamgres started; {} organizations warmed", orgs.len());
        let app = App { sg, pool, writer: Arc::default() };
        tokio::spawn(app.clone().write_in_background());
        Ok(app)
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/", get(|| async { Html(include_str!("index.html")) }))
            .route("/api/orgs", get(orgs))
            .route("/api/orgs/{org}/queue", get(queue))
            .route("/api/orgs/{org}/counts", get(counts))
            .route("/api/orgs/{org}/agents", get(agents))
            .route("/api/tickets", post(create_ticket))
            .route("/api/tickets/{id}", get(ticket))
            .route("/api/tickets/{id}/status", post(set_status))
            .route("/api/tickets/{id}/comments", get(comments).post(add_comment))
            .route("/api/sql", post(sql))
            .route("/api/status", get(status))
            .route("/api/writer", post(writer))
            .with_state(self)
    }

    /// Stops Streamgres, dropping its replication slot.
    pub async fn shutdown(&self) {
        self.writer.on.store(false, Ordering::Relaxed);
        self.sg.shutdown().await;
    }

    /// While switched on, one write every 300 ms, so the page shows memory following Postgres.
    async fn write_in_background(self) {
        let mut ticker = tokio::time::interval(Duration::from_millis(300));
        loop {
            ticker.tick().await;
            if self.writer.on.load(Ordering::Relaxed) {
                let step = self.writer.writes.fetch_add(1, Ordering::Relaxed);
                if let Err(error) = db::random_write(&self.pool, step).await {
                    eprintln!("the writer: {error}");
                }
            }
        }
    }
}

/// Serves the desk on `listener` until Ctrl-C, then shuts Streamgres down.
pub async fn serve(database_url: &str, listener: tokio::net::TcpListener) -> Result<(), String> {
    let app = App::start(database_url).await?;
    println!("the desk is on http://{}", listener.local_addr().map_err(|error| error.to_string())?);
    axum::serve(listener, app.clone().router())
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|error| error.to_string())?;
    app.shutdown().await;
    Ok(())
}

fn respond<T: serde::Serialize>(read: Read<T>) -> Response {
    match read {
        Ok(answer) => Json(answer).into_response(),
        Err(failure) => failed(failure),
    }
}

fn failed(failure: Failure) -> Response {
    let code = match failure.kind {
        "unsupported" | "params" => StatusCode::UNPROCESSABLE_ENTITY,
        "busy" | "not_ready" | "stopped" => StatusCode::SERVICE_UNAVAILABLE,
        "postgres" => StatusCode::BAD_GATEWAY,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (code, Json(failure)).into_response()
}

fn write_failed(error: impl std::fmt::Display) -> Response {
    failed(Failure { kind: "write", message: error.to_string(), trace: None })
}

async fn orgs(State(app): State<App>) -> Response {
    respond(reads::orgs(&app.sg).await)
}

#[derive(Deserialize)]
struct QueueParams {
    status: Option<Status>,
}

async fn queue(State(app): State<App>, Path(org): Path<i64>, Query(params): Query<QueueParams>) -> Response {
    respond(reads::queue(&app.sg, org, params.status.unwrap_or(Status::Open)).await)
}

async fn counts(State(app): State<App>, Path(org): Path<i64>) -> Response {
    respond(reads::counts(&app.sg, org).await)
}

async fn agents(State(app): State<App>, Path(org): Path<i64>) -> Response {
    respond(reads::agents(&app.sg, org).await)
}

async fn ticket(State(app): State<App>, Path(id): Path<i64>) -> Response {
    respond(reads::ticket(&app.sg, id).await)
}

async fn comments(State(app): State<App>, Path(id): Path<i64>) -> Response {
    respond(reads::comments(&app.sg, id).await)
}

#[derive(Deserialize)]
struct NewTicket {
    org: i64,
    title: String,
    priority: Option<i32>,
}

async fn create_ticket(State(app): State<App>, Json(new): Json<NewTicket>) -> Response {
    match db::create_ticket(&app.pool, new.org, &new.title, new.priority.unwrap_or(2)).await {
        Ok(id) => Json(json!({"id": id})).into_response(),
        Err(error) => write_failed(error),
    }
}

#[derive(Deserialize)]
struct NewStatus {
    status: Status,
}

/// Writes the status to Postgres, then reports how long it took to show in memory.
async fn set_status(State(app): State<App>, Path(id): Path<i64>, Json(new): Json<NewStatus>) -> Response {
    if let Err(error) = db::set_status(&app.pool, id, new.status).await {
        return write_failed(error);
    }
    let visible = reads::until_memory_shows(&app.sg, id, new.status).await;
    Json(json!({"visible_in_memory_ms": visible.map(|took| took.as_secs_f64() * 1000.0)})).into_response()
}

#[derive(Deserialize)]
struct NewComment {
    body: String,
}

async fn add_comment(State(app): State<App>, Path(id): Path<i64>, Json(new): Json<NewComment>) -> Response {
    match db::add_comment(&app.pool, id, &new.body).await {
        Ok(id) => Json(json!({"id": id})).into_response(),
        Err(error) => write_failed(error),
    }
}

#[derive(Deserialize)]
struct RawSql {
    sql: String,
    #[serde(default)]
    params: Vec<Value>,
}

async fn sql(State(app): State<App>, Json(raw): Json<RawSql>) -> Response {
    respond(reads::raw(&app.sg, &raw.sql, &raw.params).await)
}

/// Streamgres's own health, and the background writer's.
async fn status(State(app): State<App>) -> Json<Value> {
    let status = app.sg.status();
    Json(json!({
        "running": status.running,
        "slot": status.slot,
        "lag_ms": status.lag.map(|lag| lag.as_secs_f64() * 1000.0),
        "queries": status.queries,
        "memory_bytes": status.memory_bytes,
        "memory_hits": status.memory_hits,
        "fallbacks": status.fallbacks,
        "fallback_errors": status.fallback_errors,
        "unsupported": status.unsupported,
        "evicted": status.evicted,
        "restarts": status.restarts,
        "writer": {"on": app.writer.on.load(Ordering::Relaxed), "writes": app.writer.writes.load(Ordering::Relaxed)},
    }))
}

#[derive(Deserialize)]
struct WriterSwitch {
    on: bool,
}

async fn writer(State(app): State<App>, Json(switch): Json<WriterSwitch>) -> Json<Value> {
    app.writer.on.store(switch.on, Ordering::Relaxed);
    Json(json!({"on": switch.on}))
}
