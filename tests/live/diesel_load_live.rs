//! Diesel queries through Streamgres against a live Postgres: the SQL
//! Diesel renders is answered from memory, follows writes, and decodes
//! through Diesel's own `FromSql`, enums included.
//!
//! Set `STREAMGRES_PG_DSN` (a database with `wal_level = logical`); without
//! it the test is skipped.

// A test or a benchmark reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

#[path = "../support/mod.rs"]
mod support;

use std::time::{Duration, Instant};

use diesel::prelude::*;
use streamgres::diesel::LoadLive;
use streamgres::{Config, Error as StreamgresError, Served, Streamgres, Ttl};

#[derive(diesel::sql_types::SqlType, diesel::query_builder::QueryId)]
#[diesel(postgres_type(name = "fresh_state", schema = "desk_live"))]
struct FreshStateType;

#[derive(Debug, diesel::AsExpression)]
#[diesel(sql_type = FreshStateType)]
struct FreshState;

impl diesel::serialize::ToSql<FreshStateType, diesel::pg::Pg> for FreshState {
    fn to_sql<'b>(
        &'b self,
        out: &mut diesel::serialize::Output<'b, '_, diesel::pg::Pg>,
    ) -> diesel::serialize::Result {
        use std::io::Write;
        out.write_all(b"open")?;
        Ok(diesel::serialize::IsNull::No)
    }
}

mod schema {
    pub mod sql_types {
        #[derive(diesel::sql_types::SqlType, diesel::query_builder::QueryId)]
        #[diesel(postgres_type(name = "ticket_state", schema = "desk_live"))]
        pub struct TicketState;
    }

    diesel::table! {
        use diesel::sql_types::*;
        use super::sql_types::TicketState;

        desk_live.tickets (id) {
            id -> Int8,
            team_id -> Int8,
            title -> Text,
            state -> TicketState,
            priority -> Int4,
        }
    }

    diesel::table! {
        desk_live.teams (id) {
            id -> Int8,
            name -> Text,
        }
    }

    diesel::joinable!(tickets -> teams (team_id));
    diesel::allow_tables_to_appear_in_same_query!(tickets, teams);
}

use schema::{teams, tickets};

#[derive(Debug, Clone, Copy, PartialEq, Eq, diesel::FromSqlRow, diesel::AsExpression)]
#[diesel(sql_type = schema::sql_types::TicketState)]
enum State {
    Open,
    Closed,
}

impl diesel::serialize::ToSql<schema::sql_types::TicketState, diesel::pg::Pg> for State {
    fn to_sql<'b>(
        &'b self,
        out: &mut diesel::serialize::Output<'b, '_, diesel::pg::Pg>,
    ) -> diesel::serialize::Result {
        use std::io::Write;
        out.write_all(match self {
            State::Open => b"open",
            State::Closed => b"closed",
        })?;
        Ok(diesel::serialize::IsNull::No)
    }
}

impl diesel::deserialize::FromSql<schema::sql_types::TicketState, diesel::pg::Pg> for State {
    fn from_sql(bytes: diesel::pg::PgValue<'_>) -> diesel::deserialize::Result<Self> {
        match bytes.as_bytes() {
            b"open" => Ok(State::Open),
            b"closed" => Ok(State::Closed),
            _ => Err("an unknown ticket state".into()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Queryable, Selectable)]
#[diesel(table_name = tickets)]
struct Ticket {
    id: i64,
    team_id: i64,
    title: String,
    state: State,
    priority: i32,
}

fn dsn() -> Option<String> {
    support::pg_dsn("live Diesel scenario")
}

async fn admin(dsn: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
}

#[tokio::test(flavor = "multi_thread")]
async fn diesel_queries_are_answered_from_memory_and_follow_writes() {
    let Some(dsn) = dsn() else { return };
    let client = admin(&dsn).await;
    // `teams.name` is ordered from memory, which needs a byte-order collation.
    client
        .batch_execute(
            "DROP SCHEMA IF EXISTS desk_live CASCADE;
             CREATE SCHEMA desk_live;
             CREATE TYPE desk_live.ticket_state AS ENUM ('open', 'closed');
             CREATE TABLE desk_live.teams (id int8 PRIMARY KEY, name text COLLATE \"C\" NOT NULL);
             CREATE TABLE desk_live.tickets (id int8 PRIMARY KEY, team_id int8 NOT NULL,
                 title text NOT NULL, state desk_live.ticket_state NOT NULL, priority int4 NOT NULL);
             INSERT INTO desk_live.teams VALUES (1, 'billing'), (2, 'support');
             INSERT INTO desk_live.tickets VALUES
                 (1, 1, 'refund stuck', 'open', 2), (2, 1, 'invoice typo', 'closed', 1),
                 (3, 2, 'login loop', 'open', 3), (4, 1, 'card declined', 'open', 1);
             DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
             ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA desk_live;",
        )
        .await
        .expect("prepare");
    let lib = Streamgres::start(Config::new(&dsn).schemas(["desk_live"]))
        .await
        .expect("start");

    client
        .batch_execute("CREATE TYPE desk_live.fresh_state AS ENUM ('open')")
        .await
        .expect("create a type after startup");
    let fresh = || {
        diesel::select(
            diesel::dsl::sql::<diesel::sql_types::Text>("CAST(")
                .bind::<FreshStateType, _>(FreshState)
                .sql(" AS text)"),
        )
    };
    // A type created after start is looked up again and the statement renders, so the error is Streamgres refusing a SELECT with no FROM, not a failed type lookup.
    for read in [
        fresh().load_live::<String>(&lib).await,
        fresh().load_live::<String>(&lib).with_trace().await.0,
    ] {
        let Err(diesel::result::Error::QueryBuilderError(error)) = read else {
            panic!("expected Streamgres's refusal: {read:?}");
        };
        assert!(
            matches!(
                error.downcast_ref::<StreamgresError>(),
                Some(StreamgresError::Unsupported(_))
            ),
            "{error}"
        );
    }

    let open_for_team = |team: i64| {
        tickets::table
            .filter(tickets::team_id.eq(team))
            .filter(tickets::state.eq(State::Open))
            .order(tickets::id)
            .limit(10)
            .select(Ticket::as_select())
    };
    let open: Vec<Ticket> = open_for_team(1).load_live(&lib).await.expect("first read");
    assert_eq!(
        open.iter().map(|ticket| ticket.id).collect::<Vec<_>>(),
        vec![1, 4],
        "the first read, from Postgres while the query loads"
    );
    let open = until_memory(|| open_for_team(1).load_live(&lib).with_trace()).await;
    assert_eq!(
        open.iter().map(|ticket| ticket.id).collect::<Vec<_>>(),
        vec![1, 4]
    );
    assert_eq!(open[0].state, State::Open, "an enum decoded from memory");
    assert_eq!(open[0].title, "refund stuck");

    client
        .batch_execute("UPDATE desk_live.tickets SET state = 'open' WHERE id = 2")
        .await
        .expect("write");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let open: Vec<Ticket> = open_for_team(1).load_live(&lib).await.expect("read");
        if open.len() == 3 {
            break;
        }
        assert!(Instant::now() < deadline, "the update never arrived");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let titled: Vec<(String, String)> = until_memory(|| {
        tickets::table
            .inner_join(teams::table)
            .filter(teams::name.eq("support"))
            .order(tickets::id)
            .select((tickets::title, teams::name))
            .load_live(&lib)
            .ttl(Ttl::Forever)
            .with_trace()
    })
    .await;
    assert_eq!(
        titled,
        vec![("login loop".to_owned(), "support".to_owned())]
    );

    let (a, b) = diesel::alias!(schema::tickets as a, schema::tickets as b);
    let pairs: Vec<(i64, i64)> = until_memory(|| {
        a.inner_join(b.on(a.field(tickets::team_id).eq(b.field(tickets::team_id))))
            .filter(a.field(tickets::id).eq(1i64))
            .filter(b.field(tickets::id).eq(4i64))
            .select((a.field(tickets::id), b.field(tickets::id)))
            .load_live(&lib)
            .with_trace()
    })
    .await;
    assert_eq!(pairs, vec![(1, 4)]);
    let page: Vec<i64> = until_memory(|| {
        tickets::table
            .inner_join(teams::table)
            .order((teams::name, tickets::id))
            .limit(2)
            .offset(1)
            .select(tickets::id)
            .load_live(&lib)
            .with_trace()
    })
    .await;
    assert_eq!(page, vec![2, 4]);

    let urgent: Vec<i64> = until_memory(|| {
        tickets::table
            .filter(tickets::priority.ge(2))
            .order(tickets::priority.desc())
            .select(tickets::id)
            .load_live(&lib)
            .with_trace()
    })
    .await;
    assert_eq!(urgent, vec![3, 1]);

    let (rows, trace) = open_for_team(1).load_live(&lib).with_trace().await;
    let trace = trace.expect("a rendered read has a trace");
    assert_eq!(rows.expect("read").len(), 3);
    assert_eq!(trace.served, Served::Memory, "{trace}");
    assert_eq!(trace.rows, 3);

    lib.shutdown().await;
    client
        .batch_execute("DROP SCHEMA desk_live CASCADE;")
        .await
        .expect("clean up");
}

/// Reads until memory answers, for at most ten seconds: a new query's
/// reads go to Postgres while it loads.
async fn until_memory<U, F>(read: impl Fn() -> F) -> Vec<U>
where
    F: std::future::IntoFuture<Output = (diesel::QueryResult<Vec<U>>, Option<streamgres::Trace>)>,
{
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (rows, trace) = read().await;
        if trace.is_some_and(|trace| trace.served == Served::Memory) {
            return rows.expect("a read from memory");
        }
        assert!(Instant::now() < deadline, "never answered from memory");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_diesel_query_is_watched_with_typed_rows() {
    use streamgres::{Change, Flow};
    let Some(dsn) = dsn() else { return };
    let client = admin(&dsn).await;
    client
        .batch_execute(
            "DROP SCHEMA IF EXISTS desk_watch CASCADE;
             CREATE SCHEMA desk_watch;
             CREATE TABLE desk_watch.teams (id int8 PRIMARY KEY, name text NOT NULL);
             INSERT INTO desk_watch.teams VALUES (1, 'billing'), (2, 'support');
             DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
             ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA desk_watch;",
        )
        .await
        .expect("prepare");
    let lib = Streamgres::start(Config::new(&dsn).schemas(["desk_watch"]))
        .await
        .expect("start");
    diesel::table! {
        desk_watch.teams (id) {
            id -> Int8,
            name -> Text,
        }
    }

    let mut changes = teams::table
        .filter(teams::id.le(5))
        .select((teams::id, teams::name))
        .on_change::<(i64, String)>(&lib)
        .await
        .expect("watch");
    let snapshot = changes.next().await.expect("open").expect("snapshot");
    let rows: Vec<(i64, String)> = snapshot
        .into_iter()
        .map(|change| match change {
            Change::Entered { row, .. } => row,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(rows, vec![(1, "billing".into()), (2, "support".into())]);

    let (sent, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let listener = teams::table
        .select((teams::id, teams::name))
        .on_change::<(i64, String)>(&lib)
        .name("teams")
        .spawn(move |event| {
            let sent = sent.clone();
            async move {
                for change in event {
                    if let Change::Changed { old, new, .. } = change {
                        sent.send((old, new)).expect("the test listens");
                        return Ok::<_, String>(Flow::Stop);
                    }
                }
                Ok(Flow::Continue)
            }
        })
        .await
        .expect("spawn");
    client
        .batch_execute("UPDATE desk_watch.teams SET name = 'money' WHERE id = 1")
        .await
        .expect("update");
    let event = changes.next().await.expect("open").expect("change");
    match event.changes() {
        [Change::Changed { old, new, .. }] => {
            assert_eq!((old, new), (&(1, "billing".into()), &(1, "money".into())));
        }
        other => panic!("{other:?}"),
    }
    let (old, new) = seen.recv().await.expect("the listener's change");
    assert_eq!((old.1.as_str(), new.1.as_str()), ("billing", "money"));
    listener.stopped().await.expect("stopped by its handler");

    lib.shutdown().await;
    assert!(
        changes.next().await.is_none(),
        "shutdown ends a typed stream too"
    );
    client
        .batch_execute("DROP SCHEMA desk_watch CASCADE;")
        .await
        .expect("clean up");
}
