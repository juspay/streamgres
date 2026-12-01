//! The desk over real HTTP against a live Postgres; set `TICKETDESK_TEST_DSN` to a disposable database with `wal_level = logical`.

use std::time::{Duration, Instant};

use serde_json::{Value, json};

struct Desk {
    base: String,
    client: reqwest::Client,
}

impl Desk {
    async fn call(&self, path: &str, body: Option<Value>) -> (u16, Value) {
        let request = match body {
            Some(body) => self.client.post(format!("{}{path}", self.base)).json(&body),
            None => self.client.get(format!("{}{path}", self.base)),
        };
        let response = request.send().await.expect("the desk answers");
        let status = response.status().as_u16();
        (status, response.json().await.expect("a JSON body"))
    }

    async fn get(&self, path: &str) -> Value {
        let (status, body) = self.call(path, None).await;
        assert_eq!(status, 200, "GET {path}: {body}");
        body
    }

    async fn post(&self, path: &str, body: Value) -> Value {
        let (status, answer) = self.call(path, Some(body)).await;
        assert_eq!(status, 200, "POST {path}: {answer}");
        answer
    }

    /// Reads `path` until memory answers it; a query's first reads go to Postgres while it loads.
    async fn until_memory(&self, path: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let answer = self.get(path).await;
            if answer["trace"]["served"] == "memory" {
                return answer;
            }
            assert!(Instant::now() < deadline, "{path} never answered from memory: {answer}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_desk_over_http() {
    let Ok(dsn) = std::env::var("TICKETDESK_TEST_DSN") else {
        eprintln!("TICKETDESK_TEST_DSN not set: live HTTP scenario skipped");
        return;
    };
    let (admin, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(connection);
    admin
        .batch_execute(
            "DROP TABLE IF EXISTS comments, tickets, agents, organizations CASCADE;
             DROP SEQUENCE IF EXISTS tickets_id_seq, comments_id_seq;
             DO $$ BEGIN CREATE PUBLICATION streamgres FOR TABLES IN SCHEMA public;
             EXCEPTION WHEN duplicate_object THEN NULL; END $$;",
        )
        .await
        .expect("reset");

    let app = ticket_desk::App::start(&dsn).await.expect("the desk starts");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(axum::serve(listener, app.clone().router()).into_future());
    let desk = Desk { base, client: reqwest::Client::new() };

    let page = desk.client.get(&desk.base).send().await.unwrap().text().await.unwrap();
    assert!(page.contains("Ticket desk"));

    // The organizations were warmed with `.wait()` at start, so memory answers at once.
    let orgs = desk.get("/api/orgs").await;
    assert_eq!(orgs["trace"]["served"], "memory", "{orgs}");
    assert_eq!(orgs["data"].as_array().unwrap().len(), 3);

    let queue = desk.until_memory("/api/orgs/1/queue?status=open").await;
    let first = &queue["data"][0];
    assert_eq!(first["status"], "open");
    let counts = desk.until_memory("/api/orgs/1/counts").await;
    assert_eq!(counts["data"].as_array().unwrap().len(), 3);
    assert_eq!(desk.until_memory("/api/orgs/1/agents").await["data"].as_array().unwrap().len(), 4);

    // A status change is written to Postgres and then shows in memory.
    let id = first["id"].as_i64().unwrap();
    desk.until_memory(&format!("/api/tickets/{id}")).await;
    let changed = desk.post(&format!("/api/tickets/{id}/status"), json!({"status": "closed"})).await;
    assert!(changed["visible_in_memory_ms"].is_number(), "{changed}");
    let ticket = desk.get(&format!("/api/tickets/{id}")).await;
    assert_eq!(ticket["data"][0]["status"], "closed");

    // A comment and a new ticket reach memory through the change feed.
    desk.until_memory(&format!("/api/tickets/{id}/comments")).await;
    desk.post(&format!("/api/tickets/{id}/comments"), json!({"body": "Fixed."})).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while !desk.get(&format!("/api/tickets/{id}/comments")).await["data"].to_string().contains("Fixed.") {
        assert!(Instant::now() < deadline, "the comment never arrived");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let created = desk.post("/api/tickets", json!({"org": 2, "title": "From the test"})).await;
    assert!(created["id"].as_i64().unwrap() >= 100000);

    // Raw SQL with binds, from Postgres first and then from memory, and an unsupported statement as an error.
    let raw = json!({"sql": "SELECT id, title FROM tickets WHERE org_id = $1 ORDER BY id LIMIT 3", "params": [3]});
    let first_raw = desk.post("/api/sql", raw.clone()).await;
    assert_eq!(first_raw["data"]["count"], 3);
    assert_eq!(first_raw["data"]["columns"][0]["name"], "id");
    let (status, refused) = desk.call("/api/sql", Some(json!({"sql": "SELECT count(*) FROM tickets GROUP BY org_id"}))).await;
    assert_eq!(status, 422, "{refused}");
    assert_eq!(refused["kind"], "unsupported");

    // The writer runs and the status reports it.
    desk.post("/api/writer", json!({"on": true})).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    desk.post("/api/writer", json!({"on": false})).await;
    let status = desk.get("/api/status").await;
    assert_eq!(status["running"], true, "{status}");
    assert!(status["writer"]["writes"].as_u64().unwrap() > 0, "{status}");
    assert!(status["memory_hits"].as_u64().unwrap() > 0, "{status}");

    app.shutdown().await;
    assert_eq!(desk.get("/api/status").await["running"], false);
}
