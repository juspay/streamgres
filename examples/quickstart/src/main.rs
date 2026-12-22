use std::time::Duration;

use streamgres::{Config, Sql, Streamgres};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The database from compose.yaml, unless DATABASE_URL names another.
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://app:app@localhost:5432/app".into());
    let sg = Streamgres::start(Config::new(url)).await?;

    // Read the same query every two seconds for a minute.
    for _ in 0..30 {
        let (rows, trace) = sg
            .load_live(Sql::new("SELECT id, status FROM tickets WHERE org_id = $1").bind(7i64))
            .with_trace()
            .await;

        let mut line = Vec::new();
        for row in rows?.iter() {
            // Cells come in PostgreSQL's binary format.
            let id = i64::from_be_bytes(row.bytes(0).ok_or("id is NULL")?.try_into()?);
            let status = std::str::from_utf8(row.bytes(1).ok_or("status is NULL")?)?;
            line.push(format!("#{id} {status}"));
        }
        println!("{} (served from {:?})", line.join(", "), trace.served);

        tokio::time::sleep(Duration::from_secs(2)).await;
    }

    sg.shutdown().await;
    Ok(())
}
