//! One simulated client: connects, keeps a local copy, notes every change.

use crate::{PER_CHANNEL, Res, now};
use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};

#[derive(Debug, Clone, Deserialize)]
pub struct Row {
    pub id: i64,
    pub channel: i64,
    pub version: i64,
    pub body: String,
}

#[derive(Deserialize)]
struct Key {
    id: i64,
}

#[derive(Deserialize)]
struct RowOp {
    op: String,
    #[serde(rename = "tableName", default)]
    table: String,
    value: Option<Row>,
    id: Option<Key>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct Part {
    #[serde(rename = "rowsPatch")]
    rows: Vec<RowOp>,
    #[serde(rename = "gotQueriesPatch")]
    got: Vec<Value>,
}

/// A row version became visible in the local copy at `at`.
#[derive(Debug, Clone, Copy)]
pub struct Seen {
    // i32 keeps the record at 16 bytes; there are at most a few thousand
    // messages, and far fewer than 2^31 edits of one message in a run.
    pub id: i32,
    pub version: i32,
    pub at: i64,
}

/// Faults the self-tests plant to prove that the checks catch them.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub enum Fault {
    #[default]
    None,
    /// Ignore every change to one message.
    Drop,
    /// Apply everything this many milliseconds late.
    Delay(u64),
}

#[derive(Default)]
pub struct State {
    pub channel: i64,
    /// The table the query reads, and whether every row must be in `channel`.
    table: &'static str,
    one_channel: bool,
    /// A sorted page: rows leave it when others move in.
    windowed: bool,
    /// When the first complete result was applied, and how many rows it had.
    pub ready_at: i64,
    pub ready_rows: usize,
    pub rows: HashMap<i64, Row>,
    pub log: Vec<Seen>,
    pub ready: bool,
    pub pokes: u64,
    pub problems: Vec<String>,
    pending: Vec<RowOp>,
    fault: Fault,
}

impl State {
    pub fn new(channel: i64, fault: Fault) -> State {
        State { channel, fault, table: "messages", one_channel: true, ..State::default() }
    }

    /// A query on `items`: one channel or all of them, sorted page or not.
    pub fn items(channel: Option<i64>, windowed: bool, fault: Fault) -> State {
        State { channel: channel.unwrap_or(-1), one_channel: channel.is_some(), table: "items", windowed, fault,
            ..State::default() }
    }

    fn problem(&mut self, text: String) {
        if self.problems.len() < 20 {
            self.problems.push(text);
        }
    }

    /// Handle one message from the server. Rows show up only at `pokeEnd`,
    /// because a client applies a poke as a whole.
    fn on_text(&mut self, text: &str) {
        let tag = text.strip_prefix("[\"").and_then(|r| r.split('"').next()).unwrap_or("");
        match tag {
            "pokePart" => match serde_json::from_str::<(String, Part)>(text) {
                Ok((_, part)) => {
                    self.pending.extend(part.rows);
                    self.ready |= part.got.iter().any(|q| q["op"] == "put" && q["hash"] == "q");
                }
                Err(error) => self.problem(format!("unreadable poke: {error}")),
            },
            "pokeEnd" => {
                self.pokes += 1;
                let rows = std::mem::take(&mut self.pending);
                let first = self.log.len();
                for op in rows {
                    self.apply(op);
                }
                let at = now();
                for seen in &mut self.log[first..] {
                    seen.at = at;
                }
                if self.ready && self.ready_at == 0 {
                    self.ready_at = at;
                    self.ready_rows = self.rows.len();
                }
            }
            "connected" | "pokeStart" | "pong" => {}
            _ => self.problem(format!("unexpected message: {}", text.chars().take(200).collect::<String>())),
        }
    }

    fn apply(&mut self, op: RowOp) {
        if op.table != self.table {
            return self.problem(format!("unexpected {} on table '{}'", op.op, op.table));
        }
        match (op.op.as_str(), op.value, op.id) {
            ("put", Some(row), _) => {
                if self.fault == Fault::Drop && row.id % PER_CHANNEL == 0 && row.version > 1 {
                    return;
                }
                if self.one_channel && row.channel != self.channel {
                    self.problem(format!("message {} belongs to channel {}", row.id, row.channel));
                }
                let held = self.rows.get(&row.id).map_or(0, |r| r.version);
                if row.version < held {
                    self.problem(format!("message {} went back from {held} to {}", row.id, row.version));
                }
                if row.version > held {
                    self.log.push(Seen { id: row.id as i32, version: row.version as i32, at: 0 });
                }
                self.rows.insert(row.id, row);
            }
            // Nothing is ever deleted, but a sorted page drops rows that fall off it.
            ("del", _, Some(key)) => {
                self.rows.remove(&key.id);
                if !self.windowed {
                    self.problem(format!("message {} was deleted", key.id));
                }
            }
            (other, _, _) => self.problem(format!("unexpected row operation '{other}'")),
        }
    }
}

/// The query of the write-rate and busy-channel tests.
pub fn channel_messages(channel: i64) -> (&'static str, Value) {
    ("channelMessages", json!({"channel": channel}))
}

/// The same rows as `channel_messages`, as a query of its own for client `n`.
pub fn own_channel_messages(channel: i64, n: i64) -> (&'static str, Value) {
    ("channelMessages", json!({"channel": channel, "floor": -1 - n}))
}

/// Connect client `n` with one query, and keep reading in the background.
pub async fn open(base: &str, n: usize, query: (&str, Value), state: State) -> Res<Arc<Mutex<State>>> {
    let user = format!("user-{n}");
    let fault = state.fault;
    let init = json!(["initConnection", {
        "desiredQueriesPatch": [{"op": "put", "hash": "q", "name": query.0,
            "args": [query.1], "ttl": 300000}],
        "activeClients": [format!("client-{n}")]
    }]);
    let handshake = json!({"initConnectionMessage": init, "authToken": user}).to_string();
    let encoded = base64::engine::general_purpose::STANDARD.encode(handshake);
    let header = percent_encoding::utf8_percent_encode(&encoded, percent_encoding::NON_ALPHANUMERIC).to_string();
    let mut request = format!(
        "{base}/sync/v51/connect?clientID=client-{n}&clientGroupID=group-{n}&userID={user}&baseCookie=&ts=1&lmid=0&wsid=ws-{n}&profileID=bench"
    )
    .into_client_request()?;
    request.headers_mut().insert("Sec-WebSocket-Protocol", header.parse()?);
    request.headers_mut().insert("Origin", "http://localhost".parse()?);
    let (socket, _) = tokio_tungstenite::connect_async(request).await?;
    let state = Arc::new(Mutex::new(state));
    let shared = state.clone();
    tokio::spawn(async move {
        let (mut sink, mut stream) = socket.split();
        let end = loop {
            match tokio::time::timeout(Duration::from_secs(10), stream.next()).await {
                // Quiet for a while: say hello, as a real client does.
                Err(_) => {
                    let _ = sink.send(Message::text("[\"ping\",{}]")).await;
                }
                Ok(Some(Ok(Message::Text(text)))) => {
                    // Once per poke, not once per frame.
                    if let Fault::Delay(ms) = fault && text.starts_with("[\"pokeEnd") {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                    }
                    shared.lock().unwrap().on_text(&text);
                }
                Ok(Some(Ok(Message::Close(frame)))) => break format!("closed: {frame:?}"),
                Ok(Some(Ok(_))) => {}
                Ok(Some(Err(error))) => break format!("socket error: {error}"),
                Ok(None) => break "socket ended".into(),
            }
        };
        shared.lock().unwrap().problem(end);
    });
    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(id: i64, channel: i64, version: i64) -> String {
        format!(r#"["pokePart",{{"pokeID":"1","rowsPatch":[{{"op":"put","tableName":"messages","value":{{"id":{id},"channel":{channel},"version":{version},"body":"b"}}}}]}}]"#)
    }
    const END: &str = r#"["pokeEnd",{"pokeID":"1","cookie":"2"}]"#;

    #[test]
    fn rows_are_visible_only_when_the_poke_ends() {
        let mut state = State::new(0, Fault::None);
        state.on_text(&put(1, 0, 2));
        assert!(state.rows.is_empty() && state.log.is_empty());
        state.on_text(END);
        assert_eq!(state.log[0].version, 2);
        assert!(state.log[0].at > 0 && state.problems.is_empty());
    }

    #[test]
    fn going_backwards_is_a_problem() {
        let mut state = State::new(0, Fault::None);
        for version in [3, 2] {
            state.on_text(&put(1, 0, version));
            state.on_text(END);
        }
        assert!(state.problems[0].contains("went back"));
    }

    #[test]
    fn a_row_from_another_channel_is_a_problem() {
        let mut state = State::new(0, Fault::None);
        state.on_text(&put(99, 1, 2));
        state.on_text(END);
        assert!(state.problems[0].contains("belongs to channel"));
    }

    #[test]
    fn ready_is_stamped_when_the_poke_that_completes_the_query_ends() {
        let mut state = State::new(0, Fault::None);
        state.on_text(r#"["pokePart",{"pokeID":"1","gotQueriesPatch":[{"op":"put","hash":"q"}]}]"#);
        state.on_text(&put(1, 0, 1));
        assert_eq!(state.ready_at, 0);
        state.on_text(END);
        assert!(state.ready_at > 0);
        assert_eq!(state.ready_rows, 1);
    }

    #[test]
    fn server_errors_are_not_ignored() {
        let mut state = State::new(0, Fault::None);
        state.on_text(r#"["error",{"kind":"Internal"}]"#);
        assert_eq!(state.problems.len(), 1);
    }
}
