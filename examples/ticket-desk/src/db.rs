//! The desk's tables, its seed data, and every write, which go to Postgres through the app's own pool.

use diesel::deserialize::{FromSql, FromSqlRow};
use diesel::expression::AsExpression;
use diesel::pg::{Pg, PgValue};
use diesel::prelude::*;
use diesel::serialize::{IsNull, Output, ToSql};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::bb8;
use diesel_async::{AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use serde::{Deserialize, Serialize};

pub type Pool = bb8::Pool<AsyncPgConnection>;

pub mod sql_types {
    #[derive(diesel::sql_types::SqlType, diesel::query_builder::QueryId)]
    #[diesel(postgres_type(name = "ticket_status"))]
    pub struct TicketStatus;
}

diesel::table! {
    organizations (id) {
        id -> Int8,
        name -> Text,
    }
}

diesel::table! {
    agents (id) {
        id -> Int8,
        org_id -> Int8,
        name -> Text,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::TicketStatus;

    tickets (id) {
        id -> Int8,
        org_id -> Int8,
        agent_id -> Nullable<Int8>,
        title -> Text,
        status -> TicketStatus,
        priority -> Int4,
    }
}

diesel::table! {
    comments (id) {
        id -> Int8,
        ticket_id -> Int8,
        agent_id -> Nullable<Int8>,
        body -> Text,
    }
}

diesel::joinable!(tickets -> agents (agent_id));
diesel::joinable!(comments -> agents (agent_id));
diesel::allow_tables_to_appear_in_same_query!(organizations, agents, tickets, comments);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, FromSqlRow, AsExpression)]
#[diesel(sql_type = sql_types::TicketStatus)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Open,
    Pending,
    Closed,
}

impl Status {
    pub const ALL: [Status; 3] = [Status::Open, Status::Pending, Status::Closed];

    fn label(self) -> &'static [u8] {
        match self {
            Status::Open => b"open",
            Status::Pending => b"pending",
            Status::Closed => b"closed",
        }
    }
}

impl ToSql<sql_types::TicketStatus, Pg> for Status {
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Pg>) -> diesel::serialize::Result {
        std::io::Write::write_all(out, self.label())?;
        Ok(IsNull::No)
    }
}

impl FromSql<sql_types::TicketStatus, Pg> for Status {
    fn from_sql(bytes: PgValue<'_>) -> diesel::deserialize::Result<Self> {
        Status::ALL
            .into_iter()
            .find(|status| status.label() == bytes.as_bytes())
            .ok_or_else(|| "an unknown ticket status".into())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Queryable, Selectable)]
#[diesel(table_name = organizations)]
pub struct Org {
    pub id: i64,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Queryable, Selectable)]
#[diesel(table_name = agents)]
pub struct Agent {
    pub id: i64,
    pub org_id: i64,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Queryable, Selectable)]
#[diesel(table_name = tickets)]
pub struct Ticket {
    pub id: i64,
    pub org_id: i64,
    pub agent_id: Option<i64>,
    pub title: String,
    pub status: Status,
    pub priority: i32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Queryable, Selectable)]
#[diesel(table_name = comments)]
pub struct Comment {
    pub id: i64,
    pub ticket_id: i64,
    pub agent_id: Option<i64>,
    pub body: String,
}

/// The tables, created when missing; new rows take ids from the sequences, above the seed's.
const SCHEMA: &str = "
DO $$ BEGIN CREATE TYPE ticket_status AS ENUM ('open', 'pending', 'closed');
EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
CREATE TABLE IF NOT EXISTS organizations (id bigint PRIMARY KEY, name text NOT NULL);
CREATE TABLE IF NOT EXISTS agents (id bigint PRIMARY KEY, org_id bigint NOT NULL REFERENCES organizations, name text NOT NULL);
CREATE TABLE IF NOT EXISTS tickets (
    id bigint PRIMARY KEY,
    org_id bigint NOT NULL REFERENCES organizations,
    agent_id bigint REFERENCES agents,
    title text NOT NULL,
    status ticket_status NOT NULL DEFAULT 'open',
    priority int NOT NULL DEFAULT 2
);
CREATE TABLE IF NOT EXISTS comments (
    id bigint PRIMARY KEY,
    ticket_id bigint NOT NULL REFERENCES tickets ON DELETE CASCADE,
    agent_id bigint REFERENCES agents,
    body text NOT NULL
);
CREATE SEQUENCE IF NOT EXISTS tickets_id_seq START 100000;
CREATE SEQUENCE IF NOT EXISTS comments_id_seq START 100000;
";

/// Three organizations, four agents and forty tickets each, and two comments on every third ticket.
const SEED: &str = "
INSERT INTO organizations VALUES (1, 'Acme'), (2, 'Globex'), (3, 'Initech');
INSERT INTO agents SELECT (org - 1) * 4 + n, org, (ARRAY['Ada', 'Grace', 'Linus', 'Margaret'])[n]
FROM generate_series(1, 3) org, generate_series(1, 4) n;
INSERT INTO tickets
SELECT (org - 1) * 40 + n, org,
       CASE WHEN n % 5 = 0 THEN NULL ELSE (org - 1) * 4 + 1 + n % 4 END,
       (ARRAY['Cannot log in after a password reset', 'Invoice total is wrong', 'Export returns a 500',
              'SSO redirect loops', 'Refund not received', 'Blank page on Safari'])[1 + n % 6] || ' #' || n,
       (ARRAY['open', 'pending', 'closed'])[1 + n % 3]::ticket_status,
       1 + n % 3
FROM generate_series(1, 3) org, generate_series(1, 40) n;
INSERT INTO comments
SELECT t * 10 + c, t, CASE WHEN c = 1 THEN (t - 1) / 40 * 4 + 1 ELSE NULL END,
       CASE WHEN c = 1 THEN 'Looking into it.' ELSE 'Any update?' END
FROM generate_series(1, 120, 3) t, generate_series(1, 2) c;
";

/// A pool of the app's own connections, for writes.
pub async fn pool(database_url: &str) -> Result<Pool, String> {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(database_url);
    bb8::Pool::builder()
        .max_size(4)
        .build(manager)
        .await
        .map_err(|error| format!("the desk's pool: {error}"))
}

/// Creates the tables and, when they are empty, the seed data.
pub async fn install(pool: &Pool) -> Result<(), String> {
    let mut conn = pool.get().await.map_err(|error| error.to_string())?;
    conn.batch_execute(SCHEMA).await.map_err(|error| error.to_string())?;
    let seeded: i64 = organizations::table
        .count()
        .get_result(&mut conn)
        .await
        .map_err(|error| error.to_string())?;
    if seeded == 0 {
        conn.batch_execute(SEED).await.map_err(|error| error.to_string())?;
    }
    Ok(())
}

pub async fn create_ticket(pool: &Pool, org: i64, title: &str, priority: i32) -> QueryResult<i64> {
    let mut conn = pool.get().await.map_err(pool_error)?;
    diesel::insert_into(tickets::table)
        .values((
            tickets::id.eq(diesel::dsl::sql::<diesel::sql_types::Int8>("nextval('tickets_id_seq')")),
            tickets::org_id.eq(org),
            tickets::title.eq(title),
            tickets::priority.eq(priority),
        ))
        .returning(tickets::id)
        .get_result(&mut conn)
        .await
}

pub async fn set_status(pool: &Pool, ticket: i64, status: Status) -> QueryResult<usize> {
    let mut conn = pool.get().await.map_err(pool_error)?;
    diesel::update(tickets::table.find(ticket))
        .set(tickets::status.eq(status))
        .execute(&mut conn)
        .await
}

pub async fn add_comment(pool: &Pool, ticket: i64, body: &str) -> QueryResult<i64> {
    let mut conn = pool.get().await.map_err(pool_error)?;
    diesel::insert_into(comments::table)
        .values((
            comments::id.eq(diesel::dsl::sql::<diesel::sql_types::Int8>("nextval('comments_id_seq')")),
            comments::ticket_id.eq(ticket),
            comments::body.eq(body),
        ))
        .returning(comments::id)
        .get_result(&mut conn)
        .await
}

/// One write the background writer makes: a status change, or a comment on the same ticket.
pub async fn random_write(pool: &Pool, step: u64) -> QueryResult<()> {
    let ticket = 1 + (step * 7919 % 120) as i64;
    if step.is_multiple_of(3) {
        add_comment(pool, ticket, "Following up from the writer.").await?;
    } else {
        set_status(pool, ticket, Status::ALL[(step / 3 % 3) as usize]).await?;
    }
    Ok(())
}

fn pool_error(error: bb8::RunError) -> diesel::result::Error {
    diesel::result::Error::QueryBuilderError(error.to_string().into())
}
