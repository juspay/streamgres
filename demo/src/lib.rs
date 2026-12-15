//! A support desk whose reads go through an embedded Streamgres, and whose writes reach it through Postgres's change feed.

pub mod db;
pub mod live;
pub mod reads;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use axum::extract::{Json, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use streamgres::diesel::LoadLive;
use streamgres::{Config, Streamgres, Ttl};

use crate::db::{Pool, Status};
use crate::live::Urgent;
use crate::reads::{Failure, Read};

/// Everything a request needs: Streamgres for reads, the app's pool for writes, the urgent tickets a listener keeps, and the background writer's switch.
#[derive(Clone)]
pub struct App {
    pub sg: Streamgres,
    pool: Pool,
    urgent: Urgent,
    writer: Arc<(AtomicBool, AtomicU64)>,
}

impl App {
    /// Installs the tables, starts Streamgres with every setting spelled out, and warms the organizations.
    pub async fn start(database_url: &str) -> Result<App, String> {
        let pool = db::pool(database_url).await?;
        db::install(&pool).await?;
        let config = Config::new(database_url)
            .schemas(["public"])
            .max_connections(4)
            .max_memory(64 << 20)
            .default_ttl(Duration::from_secs(300))
            .start_timeout(Duration::from_secs(20));
        let sg = Streamgres::start(config)
            .await
            .map_err(|e| format!("Streamgres: {e}"))?;
        let warm = sg.clone();
        // A blocking caller ends the same read with `.wait()` instead of `.await`.
        let orgs = tokio::task::spawn_blocking(move || {
            reads::orgs_query()
                .load_live::<db::Org>(&warm)
                .ttl(Ttl::Forever)
                .wait()
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| format!("warming the organizations: {e}"))?;
        println!("Streamgres started; {} organizations warmed", orgs.len());
        // The listener outlives this call and runs until shutdown, so its handle is not kept.
        let urgent = Urgent::default();
        live::watch_urgent(&sg, urgent.clone()).await?;
        let app = App {
            sg,
            pool,
            urgent,
            writer: Arc::default(),
        };
        tokio::spawn(app.clone().write_in_background());
        Ok(app)
    }

    pub fn router(self) -> axum::Router {
        axum::Router::new()
            .route("/", get(|| async { Html(include_str!("index.html")) }))
            .route("/api/orgs", get(|State(a): State<App>| async move { respond(reads::orgs(&a.sg).await) }))
            .route("/api/orgs/{org}/queue", get(|State(a): State<App>, Path(org): Path<i64>, Query(q): Query<QueueParams>| async move {
                respond(reads::queue(&a.sg, org, q.status.unwrap_or(Status::Open)).await)
            }))
            .route("/api/orgs/{org}/queue/changes", get(|State(a): State<App>, Path(org): Path<i64>| async move {
                match live::queue_changes(&a.sg, org).await {
                    Ok(changes) => live::sse(changes).into_response(),
                    Err(message) => failed(Failure { kind: "watch", message, trace: None }),
                }
            }))
            .route("/api/urgent", get(|State(a): State<App>| async move { Json(a.urgent.tickets()) }))
            .route("/api/orgs/{org}/counts", get(|State(a): State<App>, Path(org): Path<i64>| async move { respond(reads::counts(&a.sg, org).await) }))
            .route("/api/orgs/{org}/agents", get(|State(a): State<App>, Path(org): Path<i64>| async move { respond(reads::agents(&a.sg, org).await) }))
            .route("/api/tickets", post(|State(a): State<App>, Json(n): Json<NewTicket>| async move {
                written(db::create_ticket(&a.pool, n.org, &n.title, n.priority.unwrap_or(2)).await.map(|id| json!({"id": id})))
            }))
            .route("/api/tickets/{id}", get(|State(a): State<App>, Path(id): Path<i64>| async move { respond(reads::ticket(&a.sg, id).await) }))
            .route("/api/tickets/{id}/status", post(set_status))
            .route("/api/tickets/{id}/comments", get(|State(a): State<App>, Path(id): Path<i64>| async move { respond(reads::comments(&a.sg, id).await) })
                .post(|State(a): State<App>, Path(id): Path<i64>, Json(n): Json<NewComment>| async move {
                    written(db::add_comment(&a.pool, id, &n.body).await.map(|id| json!({"id": id})))
                }))
            .route("/api/sql", post(|State(a): State<App>, Json(r): Json<RawSql>| async move { respond(reads::raw(&a.sg, &r.sql, &r.params).await) }))
            .route("/api/status", get(status))
            .route("/api/writer", post(|State(a): State<App>, Json(s): Json<WriterSwitch>| async move {
                a.writer.0.store(s.on, Relaxed);
                Json(json!({"on": s.on}))
            }))
            .with_state(self)
    }

    /// Stops the writer and Streamgres, which drops its replication slot.
    pub async fn shutdown(&self) {
        self.writer.0.store(false, Relaxed);
        self.sg.shutdown().await;
    }

    /// While switched on, one write every 300 ms, so the page shows memory following Postgres.
    async fn write_in_background(self) {
        let mut ticker = tokio::time::interval(Duration::from_millis(300));
        loop {
            ticker.tick().await;
            if self.writer.0.load(Relaxed)
                && let Err(e) =
                    db::random_write(&self.pool, self.writer.1.fetch_add(1, Relaxed)).await
            {
                eprintln!("the writer: {e}");
            }
        }
    }
}

/// Serves the desk on `listener` until Ctrl-C, then shuts Streamgres down.
pub async fn serve(database_url: &str, listener: tokio::net::TcpListener) -> Result<(), String> {
    let app = App::start(database_url).await?;
    println!(
        "the desk is on http://{}",
        listener.local_addr().map_err(|e| e.to_string())?
    );
    let stop = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    axum::serve(listener, app.clone().router())
        .with_graceful_shutdown(stop)
        .await
        .map_err(|e| e.to_string())?;
    app.shutdown().await;
    Ok(())
}

#[derive(Deserialize)]
struct QueueParams {
    status: Option<Status>,
}
#[derive(Deserialize)]
struct NewTicket {
    org: i64,
    title: String,
    priority: Option<i32>,
}
#[derive(Deserialize)]
struct NewStatus {
    status: Status,
}
#[derive(Deserialize)]
struct NewComment {
    body: String,
}
#[derive(Deserialize)]
struct RawSql {
    sql: String,
    #[serde(default)]
    params: Vec<Value>,
}
#[derive(Deserialize)]
struct WriterSwitch {
    on: bool,
}

fn respond<T: Serialize>(read: Read<T>) -> Response {
    read.map_or_else(failed, |answer| Json(answer).into_response())
}

fn failed(f: Failure) -> Response {
    let code = match f.kind {
        "unsupported" | "params" => StatusCode::UNPROCESSABLE_ENTITY,
        "busy" | "not_ready" | "stopped" => StatusCode::SERVICE_UNAVAILABLE,
        "postgres" => StatusCode::BAD_GATEWAY,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (code, Json(f)).into_response()
}

fn written(result: diesel::QueryResult<Value>) -> Response {
    result.map_or_else(
        |e| {
            failed(Failure {
                kind: "write",
                message: e.to_string(),
                trace: None,
            })
        },
        |v| Json(v).into_response(),
    )
}

/// Writes the status to Postgres, then reports how long it took to show in memory.
async fn set_status(
    State(a): State<App>,
    Path(id): Path<i64>,
    Json(n): Json<NewStatus>,
) -> Response {
    if let Err(e) = db::set_status(&a.pool, id, n.status).await {
        return written(Err(e));
    }
    let visible = reads::until_memory_shows(&a.sg, id, n.status).await;
    Json(json!({"visible_in_memory_ms": visible.map(|t| t.as_secs_f64() * 1000.0)})).into_response()
}

/// Streamgres's own health, and the background writer's.
async fn status(State(a): State<App>) -> Json<Value> {
    let s = a.sg.status();
    Json(json!({
        "running": s.running, "slot": s.slot, "lag_ms": s.lag.map(|l| l.as_secs_f64() * 1000.0), "queries": s.queries,
        "memory_bytes": s.memory_bytes, "memory_hits": s.memory_hits, "fallbacks": s.fallbacks, "fallback_errors": s.fallback_errors,
        "unsupported": s.unsupported, "evicted": s.evicted, "restarts": s.restarts,
        "watches": s.watches.iter().map(|w| json!({
            "sql": w.sql, "rows": w.rows, "position": w.position.to_string(), "memory_bytes": w.memory_bytes,
            "subscriptions": w.subscriptions.iter().map(|s| json!({
                "name": s.name, "pending": s.pending_changes, "merged_events": s.merged_events, "errors": s.errors,
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "writer": {"on": a.writer.0.load(Relaxed), "writes": a.writer.1.load(Relaxed)},
    }))
}
