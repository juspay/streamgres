//! What the desk does with `on_change`: a listener started with the desk that keeps the urgent tickets, and a stream per page that pushes a queue's changes.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use axum::response::sse::{Event as Sse, KeepAlive};
use diesel::prelude::*;
use serde_json::{Value, json};
use streamgres::diesel::LoadLive;
use streamgres::{Change, Changes, Event, Flow, Listener, Streamgres};

use crate::db::{Status, Ticket, tickets};

/// The open tickets at the top priority, by key; the listener sets them, so a merged or repeated event leaves the same state.
#[derive(Clone, Default)]
pub struct Urgent {
    by_key: Arc<Mutex<BTreeMap<Vec<u8>, Ticket>>>,
}

impl Urgent {
    /// The urgent tickets now, oldest first.
    pub fn tickets(&self) -> Vec<Ticket> {
        let mut tickets: Vec<Ticket> = self
            .by_key
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .cloned()
            .collect();
        tickets.sort_by_key(|ticket| ticket.id);
        tickets
    }

    /// Applies one event: a row that entered or changed is set under its key, one that left is removed.
    fn apply(&self, event: Event<Ticket>) {
        let mut by_key = self
            .by_key
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for change in event {
            match change {
                Change::Entered { key, row, .. } => {
                    by_key.insert(key.as_bytes().to_vec(), row);
                }
                Change::Changed { key, new, .. } => {
                    by_key.insert(key.as_bytes().to_vec(), new);
                }
                Change::Left { key, .. } => {
                    by_key.remove(key.as_bytes());
                }
            }
        }
    }
}

/// Starts the listener that keeps `urgent`; it runs until the desk shuts down.
pub async fn watch_urgent(sg: &Streamgres, urgent: Urgent) -> Result<Listener, String> {
    tickets::table
        .filter(tickets::status.eq(Status::Open))
        .filter(tickets::priority.ge(3))
        .select(Ticket::as_select())
        .on_change::<Ticket>(sg)
        .name("urgent tickets")
        .spawn(move |event| {
            let urgent = urgent.clone();
            async move {
                urgent.apply(event);
                Ok::<_, Infallible>(Flow::Continue)
            }
        })
        .await
        .map_err(|e| format!("watching the urgent tickets: {e}"))
}

/// One organization's open queue as a stream of page events: the tickets once, then each change; the subscription ends when the page goes.
pub async fn queue_changes(sg: &Streamgres, org: i64) -> Result<Changes<Ticket>, String> {
    tickets::table
        .filter(tickets::org_id.eq(org))
        .filter(tickets::status.eq(Status::Open))
        .select(Ticket::as_select())
        .on_change::<Ticket>(sg)
        .name(format!("queue page for org {org}"))
        .await
        .map_err(|e| e.to_string())
}

/// The server-sent events for `changes`, one per Streamgres event, ending with the stream.
pub fn sse(
    changes: Changes<Ticket>,
) -> axum::response::Sse<impl futures_util::Stream<Item = Result<Sse, Infallible>>> {
    let stream = futures_util::stream::unfold(Some(changes), |changes| async move {
        let mut changes = changes?;
        let event = match changes.next().await? {
            Ok(event) => page_event(&event),
            // An error ends the stream; the page reconnects and starts from a fresh snapshot.
            Err(error) => {
                let failed = Sse::default().event("error").data(error.to_string());
                return Some((Ok(failed), None));
            }
        };
        Some((Ok(event), Some(changes)))
    });
    axum::response::Sse::new(stream).keep_alive(KeepAlive::default())
}

/// One Streamgres event as the page reads it.
fn page_event(event: &Event<Ticket>) -> Sse {
    let changes: Vec<Value> = event
        .changes()
        .iter()
        .map(|change| match change {
            Change::Entered { row, .. } => json!({"entered": row}),
            Change::Changed { new, .. } => json!({"changed": new}),
            Change::Left { old, .. } => json!({"left": old.id}),
        })
        .collect();
    let body = json!({
        "snapshot": event.is_snapshot(),
        "to": event.to().to_string(),
        "commits": event.txns(),
        "changes": changes,
    });
    Sse::default().event("changes").data(body.to_string())
}
