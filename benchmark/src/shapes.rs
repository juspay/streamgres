//! The hydrate and update tests, on the `items` table: how long a client waits
//! for a query's first result, and for one change when nothing else is queued.

use crate::analyze::{ms, stats};
use crate::client::{self, Fault, State};
use crate::{Args, Res, db, now, sample};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_postgres::Client;

/// Channel sizes, smallest first, with `PER_SIZE` channels of each.
pub const SIZES: [i64; 3] = [50, 500, 5000];
pub const PER_SIZE: i64 = 10;
pub const ITEMS: i64 = (50 + 500 + 5000) * PER_SIZE;

/// The first id of `channel` and its size. Channels go size by size.
pub fn channel_span(channel: i64) -> (i64, i64) {
    let mut first = 0;
    for (i, size) in SIZES.iter().enumerate() {
        let start = i as i64 * PER_SIZE;
        if channel < start + PER_SIZE {
            return (first + (channel - start) * size, *size);
        }
        first += PER_SIZE * size;
    }
    panic!("there is no channel {channel}")
}

pub fn channel_of(id: i64) -> i64 {
    let mut first = 0;
    for (i, size) in SIZES.iter().enumerate() {
        if id < first + PER_SIZE * size {
            return i as i64 * PER_SIZE + (id - first) / size;
        }
        first += PER_SIZE * size;
    }
    panic!("there is no item {id}")
}

/// The queries, all newest edit first.
#[derive(Clone, Copy, Debug)]
enum Query {
    /// Every item in a channel.
    Filter(i64),
    /// A channel's `n` newest items.
    Page(i64, i64),
    /// The `n` newest items of all.
    Top(i64),
}

impl Query {
    fn args(self) -> (&'static str, Value) {
        match self {
            Query::Filter(c) => ("items", json!({"channel": c})),
            Query::Page(c, n) => ("items", json!({"channel": c, "limit": n})),
            Query::Top(n) => ("items", json!({"limit": n})),
        }
    }

    fn state(self, fault: Fault) -> State {
        match self {
            Query::Filter(c) => State::items(Some(c), false, fault),
            Query::Page(c, _) => State::items(Some(c), true, fault),
            Query::Top(_) => State::items(None, true, fault),
        }
    }

    /// What PostgreSQL says the result is now: id to version.
    async fn truth(self, db: &Client) -> Res<HashMap<i64, i64>> {
        let rows = match self {
            Query::Filter(c) => db.query("SELECT id, version FROM items WHERE channel = $1", &[&c]).await?,
            Query::Page(c, n) => {
                db.query("SELECT id, version FROM items WHERE channel = $1 ORDER BY edited DESC, id LIMIT $2", &[&c, &n])
                    .await?
            }
            Query::Top(n) => db.query("SELECT id, version FROM items ORDER BY edited DESC, id LIMIT $1", &[&n]).await?,
        };
        Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
    }
}

/// How the client's copy differs from `truth`, at most three lines. Edits
/// never add or remove items, so the result a client called complete must
/// already have had as many rows as the truth.
fn differences(state: &State, truth: &HashMap<i64, i64>) -> Vec<String> {
    let mut out = state.problems.clone();
    if state.ready_at > 0 && state.ready_rows != truth.len() {
        out.push(format!("it had {} of {} rows when it said it was ready", state.ready_rows, truth.len()));
    }
    for (id, version) in truth {
        match state.rows.get(id) {
            None => out.push(format!("item {id} is missing")),
            Some(row) if row.version != *version => out.push(format!("item {id} is at {}, not {version}", row.version)),
            _ => {}
        }
    }
    if let Some(extra) = state.rows.keys().find(|id| !truth.contains_key(id)) {
        out.push(format!("item {extra} should not be there"));
    }
    out.truncate(3);
    out
}

type Shared = Arc<Mutex<State>>;

/// Connect, then wait for the first complete result. Returns the client and
/// the wait in nanoseconds, from just before the socket opens.
async fn hydrate_one(gateway: &str, n: usize, query: Query, fault: Fault, limit: Duration) -> Res<(Shared, i64)> {
    let start = now();
    let client = client::open(gateway, n, query.args(), query.state(fault)).await?;
    loop {
        {
            let state = client.lock().unwrap();
            if state.ready_at > 0 {
                let took = state.ready_at - start;
                drop(state);
                return Ok((client, took));
            }
            if !state.problems.is_empty() {
                return Err(format!("client {n}: {}", state.problems[0]).into());
            }
        }
        if now() - start > limit.as_nanos() as i64 {
            return Err(format!("client {n} had no result after {limit:?}").into());
        }
        tokio::time::sleep(Duration::from_micros(200)).await;
    }
}

fn fault(args: &Args) -> Res<Fault> {
    Ok(match args.get("fault", "none").as_str() {
        "none" => Fault::None,
        "drop" => Fault::Drop,
        other => Fault::Delay(other.strip_prefix("delay:").ok_or("--fault none|drop|delay:MS")?.parse()?),
    })
}

/// Streamgres's own timing of each stage, from `/stats`.
async fn engine(args: &Args) -> Value {
    match sample::streamgres(&args.get("stats", "127.0.0.1:4848")).await {
        Ok(all) => all["stages"].clone(),
        Err(error) => json!({"error": error.to_string()}),
    }
}

/// One client at a time. `--case` picks the queries: ten that Streamgres
/// has not seen (cold), then `--warm` more of the first one (warm).
pub async fn hydrate(args: &Args) -> Res<()> {
    let gateway = args.get("gateway", "ws://127.0.0.1:4848/sync");
    let db = db::connect(&args.get("dsn", "postgres://postgres@127.0.0.1:5432/bench")).await?;
    let warm = args.num("warm", 30.0)? as usize;
    let fault = fault(args)?;
    let case = args.get("case", "filter-500");
    let cold: Vec<Query> = match case.as_str() {
        "filter-50" => (0..10).map(Query::Filter).collect(),
        "filter-500" => (10..20).map(Query::Filter).collect(),
        "filter-5000" => (20..30).map(Query::Filter).collect(),
        "page" => (20..30).map(|c| Query::Page(c, 100)).collect(),
        // Different limits make different queries, so each is new to Streamgres.
        "top" => (50..60).map(Query::Top).collect(),
        other => return Err(format!("no case {other}").into()),
    };
    let limit = Duration::from_secs(60);
    let mut clients = Vec::new();
    let mut samples = Vec::new();
    let mut problems = Vec::new();
    let queries = cold.iter().map(|q| ("cold", *q)).chain((0..warm).map(|_| ("warm", cold[0])));
    for (n, (kind, query)) in queries.enumerate() {
        let (client, took) = hydrate_one(&gateway, n, query, fault, limit).await?;
        let truth = query.truth(&db).await?;
        let state = client.lock().unwrap();
        let wrong = differences(&state, &truth);
        problems.extend(wrong.iter().map(|p| format!("client {n}: {p}")));
        samples.push(json!({"kind": kind, "ms": ms(took), "rows": state.rows.len(), "pokes": state.pokes, "right": wrong.is_empty()}));
        drop(state);
        clients.push(client);
    }
    let pick = |kind: &str| -> Vec<i64> {
        samples.iter().filter(|s| s["kind"] == kind).map(|s| (s["ms"].as_f64().unwrap() * 1e6) as i64).collect()
    };
    problems.truncate(20);
    let out = json!({"test": "hydrate", "case": case, "cold": stats(pick("cold")), "warm": stats(pick("warm")),
        "rows": samples[0]["rows"], "samples": samples, "problems": problems, "engine": engine(args).await});
    println!("{out}");
    Ok(())
}

/// `--clients` connect at the same moment, to one query (`--spread same`)
/// or to ten (`--spread ten`), all channels of 500 items.
pub async fn storm(args: &Args) -> Res<()> {
    let gateway = args.get("gateway", "ws://127.0.0.1:4848/sync");
    let db = db::connect(&args.get("dsn", "postgres://postgres@127.0.0.1:5432/bench")).await?;
    let count = args.num("clients", 200.0)? as usize;
    let spread = args.get("spread", "same");
    let ten = spread == "ten";
    let query = move |n: usize| Query::Filter(10 + if ten { n as i64 % 10 } else { 0 });
    let start = now();
    let tasks: Vec<_> = (0..count)
        .map(|n| {
            let gateway = gateway.clone();
            tokio::spawn(async move { hydrate_one(&gateway, n, query(n), Fault::None, Duration::from_secs(300)).await })
        })
        .collect();
    let mut waits = Vec::new();
    let mut clients = Vec::new();
    let mut failed = Vec::new();
    for task in tasks {
        match task.await? {
            Ok((client, took)) => {
                waits.push(took);
                clients.push(client);
            }
            Err(error) => failed.push(error.to_string()),
        }
    }
    let all_ready = clients.iter().map(|c| c.lock().unwrap().ready_at).max().unwrap_or(start) - start;
    let mut truths = HashMap::new();
    for c in 10..if ten { 20 } else { 11 } {
        truths.insert(c, Query::Filter(c).truth(&db).await?);
    }
    let mut problems = Vec::new();
    let mut wrong_clients = 0;
    for (n, client) in clients.iter().enumerate() {
        let state = client.lock().unwrap();
        let wrong = differences(&state, &truths[&state.channel]);
        wrong_clients += usize::from(!wrong.is_empty());
        problems.extend(wrong.into_iter().map(|p| format!("client {n}: {p}")));
    }
    failed.truncate(5);
    problems.truncate(20);
    let out = json!({"test": "storm", "clients": count, "spread": spread, "wait": stats(waits),
        "all_ready_ms": ms(all_ready), "failed": failed, "wrong_clients": wrong_clients, "problems": problems,
        "engine": engine(args).await});
    println!("{out}");
    Ok(())
}

/// One write at a time, each waited for, so nothing queues: the time to
/// deliver a single change for each query shape.
pub async fn update(args: &Args) -> Res<()> {
    let gateway = args.get("gateway", "ws://127.0.0.1:4848/sync");
    let db = db::connect(&args.get("dsn", "postgres://postgres@127.0.0.1:5432/bench")).await?;
    let count = args.num("clients", 1.0)? as usize;
    let writes = args.num("writes", 300.0)? as usize;
    let gap = Duration::from_millis(args.num("gap-ms", 20.0)? as u64);
    let fault = fault(args)?;
    let shape = args.get("shape", "filter");
    // The query, and the items a write may edit: all of them move to the top.
    let (query, (first, size)) = match shape.as_str() {
        "filter" => (Query::Filter(10), channel_span(10)),
        "page" => (Query::Page(20, 100), channel_span(20)),
        "top" => (Query::Top(50), (0, ITEMS)),
        other => return Err(format!("no shape {other}").into()),
    };
    let mut clients = Vec::new();
    for n in 0..count {
        // Only client 0 carries a planted drop, as in the other tests.
        let fault = if fault == Fault::Drop && n > 0 { Fault::None } else { fault };
        clients.push(hydrate_one(&gateway, n, query, fault, Duration::from_secs(60)).await?.0);
    }
    let mut x: u64 = 0x2545_F491_4F6C_DD1D;
    let (mut from_ack, mut from_sent, mut commit) = (Vec::new(), Vec::new(), Vec::new());
    let mut missing = 0;
    let mut early = 0;
    for w in 0..writes {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let id = first + (x % size as u64) as i64;
        let body = db::body(ITEMS as u64 + w as u64);
        let sent = now();
        let version: i64 = db.query_one(db::EDIT_ITEM, &[&id, &body]).await?.get(0);
        let acked = now();
        commit.push(acked - sent);
        let deadline = acked + 5_000_000_000;
        for client in &clients {
            let seen = loop {
                let found = client.lock().unwrap().log.iter().rev().take(64).find(|s| s.id as i64 == id && s.version as i64 >= version).map(|s| s.at);
                if found.is_some() || now() > deadline {
                    break found;
                }
                tokio::time::sleep(Duration::from_micros(100)).await;
            };
            match seen {
                Some(at) => {
                    early += usize::from(at < acked);
                    from_ack.push((at - acked).max(0));
                    from_sent.push(at - sent);
                }
                None => missing += 1,
            }
        }
        tokio::time::sleep(gap).await;
    }
    let truth = query.truth(&db).await?;
    let mut problems = Vec::new();
    let mut wrong_clients = 0;
    for (n, client) in clients.iter().enumerate() {
        let wrong = differences(&client.lock().unwrap(), &truth);
        wrong_clients += usize::from(!wrong.is_empty());
        problems.extend(wrong.into_iter().map(|p| format!("client {n}: {p}")));
    }
    problems.truncate(20);
    let out = json!({"test": "update", "shape": shape, "clients": count, "writes": writes, "rows": truth.len(),
        "latency_ms": stats(from_ack), "from_sent_ms": stats(from_sent), "commit_ms": stats(commit),
        "seen_before_ack": early, "missing": missing, "wrong_clients": wrong_clients, "problems": problems,
        "engine": engine(args).await});
    println!("{out}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_and_ids_agree() {
        let mut total = 0;
        for channel in 0..30 {
            let (first, size) = channel_span(channel);
            assert_eq!(first, total);
            assert_eq!(channel_of(first), channel);
            assert_eq!(channel_of(first + size - 1), channel);
            total += size;
        }
        assert_eq!(total, ITEMS);
        assert_eq!(channel_span(10), (500, 500));
    }
}
