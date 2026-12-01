//! Every read the desk makes, through Streamgres: Diesel queries and raw SQL, each returned with its trace.

use std::time::Duration;

use diesel::prelude::*;
use serde::Serialize;
use serde_json::{Value, json};
use streamgres::diesel::LoadAndSync;
use streamgres::{Error, Rows, Served, Sql, Streamgres, Trace, Ttl};

use crate::db::{Agent, Comment, Org, Status, Ticket, agents, comments, organizations, tickets};

/// A read's answer and who gave it.
#[derive(Debug, Serialize)]
pub struct Answer<T> {
    pub data: T,
    pub trace: Value,
}

/// Why a read failed, named by the Streamgres error behind it.
#[derive(Debug, Serialize)]
pub struct Failure {
    pub kind: &'static str,
    pub message: String,
    pub trace: Option<Value>,
}

pub type Read<T> = Result<Answer<T>, Failure>;

/// The trace as the page shows it.
pub fn trace_json(trace: &Trace) -> Value {
    json!({
        "served": trace.served.to_string(),
        "reason": trace.reason,
        "rows": trace.rows,
        "took_us": trace.took.as_micros() as u64,
        "lag_ms": trace.lag.map(|lag| lag.as_millis() as u64),
        "summary": trace.to_string(),
    })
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

/// A Diesel read's error, with the Streamgres error inside it when there is one.
fn diesel_failure(error: diesel::result::Error, trace: Option<Value>) -> Failure {
    let streamgres = match &error {
        diesel::result::Error::QueryBuilderError(inner) => inner.downcast_ref::<Error>().map(kind),
        _ => None,
    };
    Failure { kind: streamgres.unwrap_or("diesel"), message: error.to_string(), trace }
}

/// Runs one Diesel read through Streamgres with its trace.
macro_rules! traced {
    ($query:expr, $sg:expr, $ttl:expr) => {{
        let (rows, trace) = $query.load_and_sync($sg).ttl($ttl).with_trace().await;
        let trace = trace.as_ref().map(trace_json);
        match rows {
            Ok(data) => Ok(Answer { data, trace: trace.unwrap_or(Value::Null) }),
            Err(error) => Err(diesel_failure(error, trace)),
        }
    }};
}

pub type OrgsQuery = diesel::dsl::Select<
    diesel::dsl::Order<organizations::table, organizations::id>,
    diesel::dsl::AsSelect<Org, diesel::pg::Pg>,
>;

/// The organizations, kept for good since every page needs them.
pub fn orgs_query() -> OrgsQuery {
    organizations::table.order(organizations::id).select(Org::as_select())
}

pub async fn orgs(sg: &Streamgres) -> Read<Vec<Org>> {
    traced!(orgs_query(), sg, Ttl::Forever)
}

/// One organization's queue for a status, most urgent first.
pub async fn queue(sg: &Streamgres, org: i64, status: Status) -> Read<Vec<Ticket>> {
    let query = tickets::table
        .filter(tickets::org_id.eq(org))
        .filter(tickets::status.eq(status))
        .order((tickets::priority.desc(), tickets::id))
        .limit(50)
        .select(Ticket::as_select());
    traced!(query, sg, Duration::from_secs(600))
}

/// How many tickets an organization has in each status.
pub async fn counts(sg: &Streamgres, org: i64) -> Read<Vec<(Status, i64)>> {
    let mut counts = Vec::new();
    let mut last = Value::Null;
    for status in Status::ALL {
        let query = tickets::table
            .filter(tickets::org_id.eq(org))
            .filter(tickets::status.eq(status))
            .count();
        let answer: Answer<Vec<i64>> = traced!(query, sg, Duration::from_secs(600))?;
        counts.push((status, answer.data.first().copied().unwrap_or(0)));
        last = answer.trace;
    }
    Ok(Answer { data: counts, trace: last })
}

/// A ticket with the name of its agent, if it has one.
pub async fn ticket(sg: &Streamgres, id: i64) -> Read<Option<(Ticket, Option<String>)>> {
    let query = tickets::table
        .left_join(agents::table)
        .filter(tickets::id.eq(id))
        .select((Ticket::as_select(), agents::name.nullable()));
    let answer: Answer<Vec<(Ticket, Option<String>)>> = traced!(query, sg, Duration::from_secs(120))?;
    Ok(Answer { data: answer.data.into_iter().next(), trace: answer.trace })
}

/// A ticket's comments in order, with their authors' names.
pub async fn comments(sg: &Streamgres, ticket: i64) -> Read<Vec<(Comment, Option<String>)>> {
    let query = comments::table
        .left_join(agents::table)
        .filter(comments::ticket_id.eq(ticket))
        .order(comments::id)
        .select((Comment::as_select(), agents::name.nullable()));
    traced!(query, sg, Duration::from_secs(120))
}

pub async fn agents(sg: &Streamgres, org: i64) -> Read<Vec<Agent>> {
    let query = agents::table.filter(agents::org_id.eq(org)).order(agents::id).select(Agent::as_select());
    traced!(query, sg, Ttl::Forever)
}

/// Any SQL the page sends, with its parameters, kept only until the next sweep.
pub async fn raw(sg: &Streamgres, text: &str, params: &[Value]) -> Read<Value> {
    let mut sql = Sql::new(text);
    for param in params {
        sql = match param {
            Value::Bool(value) => sql.bind(*value),
            Value::Number(number) if number.is_i64() => sql.bind(number.as_i64().unwrap_or_default()),
            Value::Number(number) => sql.bind(number.as_f64().unwrap_or_default()),
            Value::String(value) => sql.bind(value.as_str()),
            other => {
                return Err(Failure { kind: "params", message: format!("cannot bind {other}"), trace: None });
            }
        };
    }
    let (rows, trace) = sg.load_and_sync(sql).ttl(Ttl::Immediate).with_trace().await;
    let trace = trace_json(&trace);
    match rows {
        Ok(rows) => Ok(Answer { data: table(&rows), trace }),
        Err(error) => Err(Failure { kind: kind(&error), message: error.to_string(), trace: Some(trace) }),
    }
}

/// The rows as columns and text cells, each cell decoded from Postgres's binary format by its column's type.
fn table(rows: &Rows) -> Value {
    let columns: Vec<Value> = rows
        .columns()
        .iter()
        .map(|column| json!({"name": column.name(), "type_oid": column.type_oid()}))
        .collect();
    let cells: Vec<Vec<Value>> = rows
        .iter()
        .map(|row| {
            rows.columns()
                .iter()
                .enumerate()
                .map(|(index, column)| row.bytes(index).map_or(Value::Null, |bytes| cell(column.type_oid(), bytes)))
                .collect()
        })
        .collect();
    json!({"columns": columns, "rows": cells, "count": rows.len(), "empty": rows.is_empty()})
}

fn cell(type_oid: u32, bytes: &[u8]) -> Value {
    let int = |bytes: &[u8]| bytes.iter().fold(0i64, |value, byte| (value << 8) | i64::from(*byte));
    match (type_oid, bytes.len()) {
        (16, 1) => json!(bytes[0] != 0),
        (20, 8) => json!(i64::from_be_bytes(bytes.try_into().unwrap_or_default())),
        (23, 4) => json!(i32::from_be_bytes(bytes.try_into().unwrap_or_default())),
        (21, 2) => json!(int(bytes) as i16),
        (701, 8) => json!(f64::from_be_bytes(bytes.try_into().unwrap_or_default())),
        (700, 4) => json!(f32::from_be_bytes(bytes.try_into().unwrap_or_default())),
        (3802, _) if bytes.first() == Some(&1) => json!(String::from_utf8_lossy(&bytes[1..])),
        _ => match std::str::from_utf8(bytes) {
            Ok(text) => json!(text),
            Err(_) => json!(bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>()),
        },
    }
}

/// Reads the ticket back until memory shows `status`, and how long that took; `None` past five seconds.
pub async fn until_memory_shows(sg: &Streamgres, id: i64, status: Status) -> Option<Duration> {
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(5) {
        if let Ok(answer) = ticket(sg, id).await
            && answer.trace["served"] == Served::Memory.to_string()
            && answer.data.is_some_and(|(ticket, _)| ticket.status == status)
        {
            return Some(started.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    None
}
