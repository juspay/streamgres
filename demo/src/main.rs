//! Runs the desk: `DATABASE_URL` names the Postgres to follow, `DESK_LISTEN` where to serve the page.

/// The database `nix run .#postgres` starts.
const LOCAL_DATABASE: &str = "postgresql://postgres@127.0.0.1:54329/ticketdesk";

#[tokio::main]
async fn main() {
    let database_url = std::env::var("DATABASE_URL").unwrap_or_else(|_| LOCAL_DATABASE.to_owned());
    let listen = std::env::var("DESK_LISTEN").unwrap_or_else(|_| "127.0.0.1:8080".to_owned());
    let served = match tokio::net::TcpListener::bind(&listen).await {
        Ok(listener) => ticket_desk::serve(&database_url, listener).await,
        Err(error) => Err(format!("listening on {listen}: {error}")),
    };
    if let Err(error) = served {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
