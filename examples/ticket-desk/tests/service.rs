//! The desk over real HTTP against a live Postgres; set `TICKETDESK_TEST_DSN` to a disposable database with `wal_level = logical`.

use std::time::{Duration, Instant};

use serde_json::{Value, json};

struct Desk {
    base: String,
    http: reqwest::Client,
}

impl Desk {
    async fn call(&self, path: &str, body: Option<Value>) -> (u16, Value) {
        let url = format!("{}{path}", self.base);
        let request = match body {
            Some(body) => self.http.post(url).json(&body),
            None => self.http.get(url),
        };
        let response = request.send().await.expect("the desk answers");
        (
            response.status().as_u16(),
            response.json().await.expect("a JSON body"),
        )
    }

    async fn ok(&self, path: &str, body: Option<Value>) -> Value {
        let (status, answer) = self.call(path, body).await;
        assert_eq!(status, 200, "{path}: {answer}");
        answer
    }

    /// Reads `path` until `done` holds of the answer; a query's first reads go to Postgres while it loads.
    async fn until(&self, path: &str, done: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let answer = self.ok(path, None).await;
            if done(&answer) {
                return answer;
            }
            assert!(
                Instant::now() < deadline,
                "{path} never got there: {answer}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn memory(&self, path: &str) -> Value {
        self.until(path, |a| a["trace"]["served"] == "memory").await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_desk_over_http() {
    let Ok(dsn) = std::env::var("TICKETDESK_TEST_DSN") else {
        return eprintln!("TICKETDESK_TEST_DSN not set: skipped");
    };
    let (admin, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    admin.batch_execute("DROP TABLE IF EXISTS comments, tickets, agents, organizations CASCADE; DROP SEQUENCE IF EXISTS tickets_id_seq, comments_id_seq;
        DO $$ BEGIN CREATE PUBLICATION streamgres FOR TABLES IN SCHEMA public; EXCEPTION WHEN duplicate_object THEN NULL; END $$;").await.expect("reset");

    let app = ticket_desk::App::start(&dsn)
        .await
        .expect("the desk starts");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let desk = Desk {
        base: format!("http://{}", listener.local_addr().unwrap()),
        http: reqwest::Client::new(),
    };
    tokio::spawn(axum::serve(listener, app.clone().router()).into_future());
    assert!(
        desk.http
            .get(&desk.base)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
            .contains("Ticket desk")
    );

    // The organizations were warmed with `.wait()` at start, so memory answers at once.
    let orgs = desk.ok("/api/orgs", None).await;
    assert_eq!(
        (
            orgs["trace"]["served"].as_str(),
            orgs["data"].as_array().unwrap().len()
        ),
        (Some("memory"), 3),
        "{orgs}"
    );
    let queue = desk.memory("/api/orgs/1/queue?status=open").await;
    assert_eq!(queue["data"][0]["status"], "open");
    assert_eq!(
        desk.memory("/api/orgs/1/counts").await["data"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        desk.memory("/api/orgs/1/agents").await["data"]
            .as_array()
            .unwrap()
            .len(),
        4
    );

    // A status change is written to Postgres and then shows in memory.
    let id = queue["data"][0]["id"].as_i64().unwrap();
    desk.memory(&format!("/api/tickets/{id}")).await;
    let changed = desk
        .ok(
            &format!("/api/tickets/{id}/status"),
            Some(json!({"status": "closed"})),
        )
        .await;
    assert!(changed["visible_in_memory_ms"].is_number(), "{changed}");
    assert_eq!(
        desk.ok(&format!("/api/tickets/{id}"), None).await["data"][0]["status"],
        "closed"
    );

    // A comment and a new ticket reach memory through the change feed.
    desk.memory(&format!("/api/tickets/{id}/comments")).await;
    desk.ok(
        &format!("/api/tickets/{id}/comments"),
        Some(json!({"body": "Fixed."})),
    )
    .await;
    desk.until(&format!("/api/tickets/{id}/comments"), |a| {
        a["data"].to_string().contains("Fixed.")
    })
    .await;
    assert!(
        desk.ok(
            "/api/tickets",
            Some(json!({"org": 2, "title": "From the test"}))
        )
        .await["id"]
            .as_i64()
            .unwrap()
            >= 100000
    );

    // Raw SQL with binds, and an unsupported statement as an error.
    let raw = desk.ok("/api/sql", Some(json!({"sql": "SELECT id, title FROM tickets WHERE org_id = $1 ORDER BY id LIMIT 3", "params": [3]}))).await;
    assert_eq!(
        (
            raw["data"]["count"].as_u64(),
            raw["data"]["columns"][0]["name"].as_str()
        ),
        (Some(3), Some("id"))
    );
    let (status, refused) = desk
        .call(
            "/api/sql",
            Some(json!({"sql": "SELECT count(*) FROM tickets GROUP BY org_id"})),
        )
        .await;
    assert_eq!(
        (status, refused["kind"].as_str()),
        (422, Some("unsupported")),
        "{refused}"
    );

    // The writer runs, and the status reports it.
    desk.ok("/api/writer", Some(json!({"on": true}))).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    desk.ok("/api/writer", Some(json!({"on": false}))).await;
    let status = desk.ok("/api/status", None).await;
    assert_eq!(status["running"], true, "{status}");
    assert!(
        status["writer"]["writes"].as_u64().unwrap() > 0
            && status["memory_hits"].as_u64().unwrap() > 0,
        "{status}"
    );

    app.shutdown().await;
    assert_eq!(desk.ok("/api/status", None).await["running"], false);
}
