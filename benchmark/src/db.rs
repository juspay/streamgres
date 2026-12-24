//! The database: a fresh copy for every run, and the writers' statement.

use crate::{Args, BODY_BYTES, MESSAGES, PER_CHANNEL, Res};
use tokio_postgres::{Client, NoTls};

pub async fn connect(dsn: &str) -> Res<Client> {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

/// About 1 KB of text that differs for every `n`.
pub fn body(n: u64) -> String {
    let mut x = n.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut out = format!("{n:016x}");
    while out.len() < BODY_BYTES {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push((b'a' + (x % 26) as u8) as char);
    }
    out
}

/// Drop the database and make it again. Streamgres must be stopped.
pub async fn seed(args: &Args) -> Res<()> {
    let host = args.get("server", "postgres://postgres@127.0.0.1:5432");
    let admin = connect(&format!("{host}/postgres")).await?;
    admin
        .execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE NOT active", &[])
        .await?;
    admin.batch_execute("DROP DATABASE IF EXISTS bench WITH (FORCE)").await?;
    admin.batch_execute("CREATE DATABASE bench").await?;
    let db = connect(&format!("{host}/bench")).await?;
    if args.get("data", "messages") == "items" {
        return seed_items(&db).await;
    }
    // Spare room on each page lets PostgreSQL edit rows without index work.
    db.batch_execute(
        "CREATE TABLE messages (id int8 PRIMARY KEY, channel int8 NOT NULL, version int8 NOT NULL, body text NOT NULL) WITH (fillfactor = 50);
         CREATE INDEX messages_channel ON messages (channel);",
    )
    .await?;
    let ids: Vec<i64> = (0..MESSAGES).collect();
    let channels: Vec<i64> = ids.iter().map(|id| id / PER_CHANNEL).collect();
    let bodies: Vec<String> = ids.iter().map(|id| body(*id as u64)).collect();
    db.execute(
        "INSERT INTO messages SELECT i, c, 1, b FROM unnest($1::int8[], $2::int8[], $3::text[]) AS t(i, c, b)",
        &[&ids, &channels, &bodies],
    )
    .await?;
    db.batch_execute("VACUUM ANALYZE messages").await?;
    // Start every run from the same point: nothing left to flush.
    db.batch_execute("CHECKPOINT").await?;
    Ok(())
}

/// PostgreSQL assigns the version under the row lock, so versions are always
/// in commit order. The call returns after the commit is confirmed.
pub const EDIT: &str = "UPDATE messages SET version = version + 1, body = $2 WHERE id = $1 RETURNING version";
/// Several edits in one transaction.
pub const EDIT_MANY: &str = "UPDATE messages m SET version = m.version + 1, body = u.body \
     FROM unnest($1::bigint[], $2::text[]) AS u(id, body) WHERE m.id = u.id RETURNING m.id, m.version";

/// The data for the hydrate and update tests: channels of three sizes, and an
/// `edited` order for the sorted queries. Ids are numbered channel by channel.
async fn seed_items(db: &Client) -> Res<()> {
    db.batch_execute(
        "CREATE TABLE items (id int8 PRIMARY KEY, channel int8 NOT NULL, edited int8 NOT NULL, version int8 NOT NULL, body text NOT NULL) WITH (fillfactor = 50);
         CREATE INDEX items_channel ON items (channel, edited DESC, id);
         CREATE INDEX items_edited ON items (edited DESC, id);
         CREATE SEQUENCE edits START 100000000;",
    )
    .await?;
    let ids: Vec<i64> = (0..crate::shapes::ITEMS).collect();
    let channels: Vec<i64> = ids.iter().map(|id| crate::shapes::channel_of(*id)).collect();
    let bodies: Vec<String> = ids.iter().map(|id| body(*id as u64)).collect();
    db.execute(
        "INSERT INTO items SELECT i, c, i, 1, b FROM unnest($1::int8[], $2::int8[], $3::text[]) AS t(i, c, b)",
        &[&ids, &channels, &bodies],
    )
    .await?;
    db.batch_execute("VACUUM ANALYZE items").await?;
    db.batch_execute("CHECKPOINT").await?;
    Ok(())
}

/// An edit that also moves the item to the top of every sorted query.
pub const EDIT_ITEM: &str =
    "UPDATE items SET version = version + 1, edited = nextval('edits'), body = $2 WHERE id = $1 RETURNING version";
