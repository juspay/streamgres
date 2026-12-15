//! Every read the desk makes, through Streamgres: Diesel queries and raw SQL, each returned with its trace.

use std::time::{Duration, Instant};

use diesel::prelude::*;
use serde::Serialize;
use serde_json::{Value, json};
use streamgres::diesel::LoadLive;
use streamgres::{Error, Rows, Served, Sql, Streamgres, Trace, Ttl};

use crate::db::{Agent, Comment, Org, Status, Ticket, agents, comments, organizations, tickets};

/// A read's answer and who gave it.
#[derive(Serialize)]
pub struct Answer<T> {
    pub data: T,
    pub trace: Value,
}

/// Why a read failed, named by the Streamgres error behind it.
#[derive(Serialize)]
pub struct Failure {
    pub kind: &'static str,
    pub message: String,
    pub trace: Option<Value>,
}

pub type Read<T> = Result<Answer<T>, Failure>;

/// The trace as the page shows it.
pub fn trace_json(t: &Trace) -> Value {
    let lag = t.lag.map(|lag| lag.as_millis() as u64);
    json!({"served": t.served.to_string(), "reason": t.reason, "rows": t.rows, "took_us": t.took.as_micros() as u64, "lag_ms": lag, "summary": t.to_string()})
}

fn kind(error: &Error) -> &'static str {
    match error {
        Error::Unsupported(_) => "unsupported",
        Error::Busy => "busy",
        Error::Origin(_) => "postgres",
        Error::NotReady(_) => "not_ready",
        Error::Setup(_) => "setup",
        Error::Stopped(_) => "stopped",
        _ => "other",
    }
}

/// A Diesel read's error, named by the Streamgres error inside it when there is one.
fn diesel_failure(error: diesel::result::Error, trace: Option<Value>) -> Failure {
    let inner = match &error {
        diesel::result::Error::QueryBuilderError(e) => e.downcast_ref::<Error>().map(kind),
        _ => None,
    };
    Failure {
        kind: inner.unwrap_or("diesel"),
        message: error.to_string(),
        trace,
    }
}

/// One Diesel read through Streamgres, kept for `$ttl` after its last read, with its trace.
macro_rules! traced {
    ($query:expr, $sg:expr, $ttl:expr) => {{
        let (rows, trace) = $query.load_live($sg).ttl($ttl).with_trace().await;
        let trace = trace.as_ref().map(trace_json);
        rows.map(|data| Answer {
            data,
            trace: trace.clone().unwrap_or(Value::Null),
        })
        .map_err(|e| diesel_failure(e, trace))
    }};
}

/// The organizations; the desk warms this query at start, from synchronous code.
pub fn orgs_query() -> diesel::dsl::Select<
    diesel::dsl::Order<organizations::table, organizations::id>,
    diesel::dsl::AsSelect<Org, diesel::pg::Pg>,
> {
    organizations::table
        .order(organizations::id)
        .select(Org::as_select())
}

pub async fn orgs(sg: &Streamgres) -> Read<Vec<Org>> {
    traced!(orgs_query(), sg, Ttl::Forever)
}

/// One organization's queue for a status, most urgent first.
pub async fn queue(sg: &Streamgres, org: i64, status: Status) -> Read<Vec<Ticket>> {
    let query = tickets::table
        .filter(tickets::org_id.eq(org))
        .filter(tickets::status.eq(status));
    traced!(
        query
            .order((tickets::priority.desc(), tickets::id))
            .limit(50)
            .select(Ticket::as_select()),
        sg,
        Duration::from_secs(600)
    )
}

/// How many tickets an organization has in each status, one `COUNT(*)` each.
pub async fn counts(sg: &Streamgres, org: i64) -> Read<Vec<(Status, i64)>> {
    let (mut counts, mut trace) = (Vec::new(), Value::Null);
    for status in Status::ALL {
        let query = tickets::table
            .filter(tickets::org_id.eq(org))
            .filter(tickets::status.eq(status))
            .count();
        let answer: Answer<Vec<i64>> = traced!(query, sg, Duration::from_secs(600))?;
        counts.push((status, answer.data.first().copied().unwrap_or(0)));
        trace = answer.trace;
    }
    Ok(Answer {
        data: counts,
        trace,
    })
}

/// A ticket with the name of its agent, if it has one.
pub async fn ticket(sg: &Streamgres, id: i64) -> Read<Option<(Ticket, Option<String>)>> {
    let query = tickets::table
        .left_join(agents::table)
        .filter(tickets::id.eq(id))
        .select((Ticket::as_select(), agents::name.nullable()));
    let answer: Answer<Vec<_>> = traced!(query, sg, Duration::from_secs(120))?;
    Ok(Answer {
        data: answer.data.into_iter().next(),
        trace: answer.trace,
    })
}

/// A ticket's comments in order, with their authors' names.
pub async fn comments(sg: &Streamgres, ticket: i64) -> Read<Vec<(Comment, Option<String>)>> {
    let query = comments::table
        .left_join(agents::table)
        .filter(comments::ticket_id.eq(ticket));
    traced!(
        query
            .order(comments::id)
            .select((Comment::as_select(), agents::name.nullable())),
        sg,
        Duration::from_secs(120)
    )
}

pub async fn agents(sg: &Streamgres, org: i64) -> Read<Vec<Agent>> {
    traced!(
        agents::table
            .filter(agents::org_id.eq(org))
            .order(agents::id)
            .select(Agent::as_select()),
        sg,
        Ttl::Forever
    )
}

/// Any SQL the page sends, its JSON parameters bound in order, kept only until the next sweep.
pub async fn raw(sg: &Streamgres, text: &str, params: &[Value]) -> Read<Value> {
    let mut sql = Sql::new(text);
    for param in params {
        sql = match param {
            Value::Bool(v) => sql.bind(*v),
            Value::Number(n) if n.is_i64() => sql.bind(n.as_i64().unwrap_or_default()),
            Value::Number(n) => sql.bind(n.as_f64().unwrap_or_default()),
            Value::String(v) => sql.bind(v.as_str()),
            other => {
                return Err(Failure {
                    kind: "params",
                    message: format!("cannot bind {other}"),
                    trace: None,
                });
            }
        };
    }
    let (rows, trace) = sg.load_live(sql).ttl(Ttl::Immediate).with_trace().await;
    let trace = trace_json(&trace);
    match rows {
        Ok(rows) => Ok(Answer {
            data: table(&rows),
            trace,
        }),
        Err(e) => Err(Failure {
            kind: kind(&e),
            message: e.to_string(),
            trace: Some(trace),
        }),
    }
}

/// The rows as columns and cells, each cell decoded from Postgres's binary format by its column's type.
fn table(rows: &Rows) -> Value {
    let columns: Vec<_> = rows
        .columns()
        .iter()
        .map(|c| json!({"name": c.name(), "type_oid": c.type_oid()}))
        .collect();
    let cells: Vec<Vec<Value>> = rows
        .iter()
        .map(|row| {
            rows.columns()
                .iter()
                .enumerate()
                .map(|(i, c)| row.bytes(i).map_or(Value::Null, |b| cell(c.type_oid(), b)))
                .collect()
        })
        .collect();
    json!({"columns": columns, "rows": cells, "count": rows.len(), "empty": rows.is_empty()})
}

fn cell(type_oid: u32, b: &[u8]) -> Value {
    // Big-endian integers of any width; floats by their bit patterns.
    let int = || b.iter().fold(0i64, |v, byte| (v << 8) | i64::from(*byte));
    match (type_oid, b.len()) {
        (16, 1) => json!(b[0] != 0),
        (20, 8) => json!(int()),
        (23, 4) => json!(int() as i32),
        (21, 2) => json!(int() as i16),
        (701, 8) => json!(f64::from_bits(int() as u64)),
        (700, 4) => json!(f32::from_bits(int() as u32)),
        (3802, _) if b.first() == Some(&1) => json!(String::from_utf8_lossy(&b[1..])),
        _ => std::str::from_utf8(b).map_or_else(
            |_| json!(b.iter().map(|x| format!("{x:02x}")).collect::<String>()),
            |t| json!(t),
        ),
    }
}

/// Reads the ticket back until memory shows `status`, and how long that took; `None` past five seconds.
pub async fn until_memory_shows(sg: &Streamgres, id: i64, status: Status) -> Option<Duration> {
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(5) {
        if let Ok(a) = ticket(sg, id).await
            && a.trace["served"] == Served::Memory.to_string()
            && a.data.is_some_and(|(t, _)| t.status == status)
        {
            return Some(started.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    None
}
