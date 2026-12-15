//! What the asynchronous driver promises its consumer, over an in-memory
//! store: a subscription is named before anything is said about it, a
//! registration served from a tree the engine already holds needs no
//! storage read and still reports itself complete, and one committed
//! transaction reaches the consumer as one event carrying every delta of
//! it whatever else is happening. These are the properties the client side
//! builds its pokes on; each was a live defect before it was pinned here.

use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

use streamgres::ivm::MultiTableIVM;
use streamgres::model::*;
use streamgres::sync::{
    Command, MemoryStorage, Notice, Position, Service, Storage, StorageError, SubId, Transaction,
};
use tokio::sync::mpsc;
use tokio::task::{LocalSet, spawn_local};

/// Run `body` on a current-thread runtime with a local task set (the
/// driver and its storage are single-threaded).
fn block_on<F: std::future::Future>(body: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    LocalSet::new().block_on(&runtime, body)
}

/// The primary key of `id`.
fn pkey(id: i64) -> HashMap<ColumnName, Value> {
    HashMap::from([("id".into(), Value::Int(id))])
}

/// One full ticket row: every column the table declares.
fn ticket(id: i64, status: &str) -> DataFrameRow {
    DataFrameRow::from(HashMap::from([
        ("id".into(), Value::Int(id)),
        ("status".into(), Value::String(status.to_owned())),
    ]))
}

/// An insert of `ticket(id, status)`.
fn insert(id: i64, status: &str) -> WriteQuery {
    WriteQuery::Insert(InsertQuery {
        table: TableName::from("tickets"),
        pkey_value: DataFrameKey::new(pkey(id)),
        record: ticket(id, status),
    })
}

/// The one query these scenarios subscribe to: the open tickets.
fn open_tickets() -> MultiTableReadQuery {
    MultiTableReadQuery::single(SingleTableReadQuery::new(
        "tickets",
        Where::condition("status", ComparisonOperator::Eq, "OPEN"),
        OrderBy::new("id", Order::Asc),
        u32::MAX,
    ))
}

/// A driver over `storage`, with the events it sends and the commands it
/// takes; the driver runs as a task of the caller's local set.
fn start(
    storage: Rc<MemoryStorage>,
) -> (
    mpsc::Sender<Command<MultiTableReadQuery>>,
    mpsc::UnboundedReceiver<Notice>,
) {
    let (events_tx, events) = mpsc::unbounded_channel();
    let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
    spawn_local(service.run());
    (commands, events)
}

/// Every event the driver sends within a short window, in order.
async fn drain(events: &mut mpsc::UnboundedReceiver<Notice>) -> Vec<Notice> {
    let mut seen = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(200), events.recv()).await
    {
        seen.push(event);
    }
    seen
}

/// The names of the events, for readable assertions.
fn shapes(events: &[Notice]) -> Vec<&'static str> {
    events
        .iter()
        .map(|event| match event {
            Notice::Registered { .. } => "registered",
            Notice::Hydrated(_) => "hydrated",
            Notice::Unsettled(_) => "unsettled",
            Notice::Landed { .. } => "landed",
            Notice::Refused { .. } => "refused",
            Notice::Unplanned { .. } => "unplanned",
            Notice::Committed { .. } => "committed",
            Notice::Capped { .. } => "capped",
        })
        .collect()
}

/// The deltas an event carries.
fn updates_of(event: &Notice) -> &[streamgres::ivm::Delta] {
    match event {
        Notice::Registered { updates, .. }
        | Notice::Landed { updates }
        | Notice::Committed { updates, .. } => updates,
        Notice::Hydrated(_)
        | Notice::Unsettled(_)
        | Notice::Refused { .. }
        | Notice::Unplanned { .. }
        | Notice::Capped { .. } => &[],
    }
}

/// The rows added by every event, as ids.
fn ids(events: &[Notice]) -> Vec<i64> {
    let mut out = Vec::new();
    for event in events {
        for update in updates_of(event) {
            if let DataFrameOperation::Add(key, _) = &update.op
                && let Some(Value::Int(id)) = key.pkey_value.get(&ColumnName::from("id"))
            {
                out.push(*id);
            }
        }
    }
    out.sort_unstable();
    out
}

/// The subscription a registration became, and the token it answers.
fn registered(events: &[Notice]) -> Option<(u64, SubId)> {
    events.iter().find_map(|event| match event {
        Notice::Registered { token, sub, .. } => Some((*token, *sub)),
        _ => None,
    })
}

/// A registration is announced before anything is said about it: the
/// first event is the subscription's id, carrying the token the command
/// was sent with, and only then do its rows and its completion follow.
/// Without that order a consumer meets a `SubId` it cannot place and
/// drops the rows and the completion on the floor.
#[test]
fn a_registration_is_named_before_its_rows() {
    block_on(async {
        let storage = Rc::new(MemoryStorage::new());
        storage.apply(&insert(1, "OPEN"));
        storage.apply(&insert(2, "DONE"));
        let (commands, mut events) = start(storage);

        commands
            .send(Command::Register {
                query: open_tickets(),
                token: 7,
            })
            .await
            .expect("send");
        let seen = drain(&mut events).await;

        assert_eq!(
            shapes(&seen).first(),
            Some(&"registered"),
            "the subscription is named first, got {:?}",
            shapes(&seen)
        );
        let (token, sub) = registered(&seen).expect("the registration is answered");
        assert_eq!(token, 7, "the token comes back unchanged");
        assert_eq!(ids(&seen), vec![1], "only the open ticket is delivered");
        assert!(
            seen.iter().any(|event| matches!(
                event,
                Notice::Hydrated(subs) if subs.contains(&sub)
            )),
            "the subscription reports itself complete, got {:?}",
            shapes(&seen)
        );
    });
}

/// A second subscription to a query the engine already holds is served
/// from that tree: it is named, given its rows and reported complete
/// without a storage read, so a consumer that waits for a landing before
/// telling the client would wait for something that never comes.
#[test]
fn a_twin_registration_completes_without_a_read() {
    block_on(async {
        let storage = Rc::new(MemoryStorage::new());
        storage.apply(&insert(1, "OPEN"));
        let (commands, mut events) = start(storage);

        commands
            .send(Command::Register {
                query: open_tickets(),
                token: 1,
            })
            .await
            .expect("send");
        let first = drain(&mut events).await;
        assert!(
            first
                .iter()
                .any(|event| matches!(event, Notice::Landed { .. })),
            "the first registration reads storage, got {:?}",
            shapes(&first)
        );

        commands
            .send(Command::Register {
                query: open_tickets(),
                token: 2,
            })
            .await
            .expect("send");
        let twin = drain(&mut events).await;

        let (token, sub) = registered(&twin).expect("the twin is answered");
        assert_eq!(token, 2, "the twin's own token comes back");
        assert_eq!(ids(&twin), vec![1], "the twin is given the held row");
        assert!(
            twin.iter().any(|event| matches!(
                event,
                Notice::Hydrated(subs) if subs.contains(&sub)
            )),
            "the twin reports itself complete, got {:?}",
            shapes(&twin)
        );
        assert!(
            !twin
                .iter()
                .any(|event| matches!(event, Notice::Landed { .. })),
            "the twin needs no storage read, got {:?}",
            shapes(&twin)
        );
    });
}

/// One committed transaction reaches the consumer as one event carrying
/// every delta of it: the driver routes every write of a commit in a
/// single synchronous step, so nothing a client is told can be cut in the
/// middle of a commit, and the rows of that commit travel together with
/// its position.
#[test]
fn a_commit_arrives_as_one_batch() {
    block_on(async {
        let storage = Rc::new(MemoryStorage::new());
        let (commands, mut events) = start(storage);

        commands
            .send(Command::Register {
                query: open_tickets(),
                token: 1,
            })
            .await
            .expect("send");
        drain(&mut events).await;

        commands
            .send(Command::Transaction(Transaction::new(
                vec![insert(10, "OPEN"), insert(11, "OPEN"), insert(12, "DONE")],
                Position(100),
            )))
            .await
            .expect("send");
        let seen = drain(&mut events).await;

        assert_eq!(
            seen.iter()
                .filter(|event| !updates_of(event).is_empty())
                .count(),
            1,
            "the commit's rows travel in one event, got {:?}",
            shapes(&seen)
        );
        assert!(
            matches!(seen.last(), Some(Notice::Committed { updates, .. }) if updates.len() == 2),
            "and that event is the commit itself, got {:?}",
            shapes(&seen)
        );
        assert_eq!(
            ids(&seen),
            vec![10, 11],
            "both open tickets of the commit are delivered together"
        );
    });
}

/// A committed transaction reports where the engine now is: the feed's progress mark.
#[test]
fn a_commit_reports_the_position() {
    block_on(async {
        let storage = Rc::new(MemoryStorage::new());
        let (commands, mut events) = start(storage);

        commands
            .send(Command::Transaction(Transaction {
                writes: vec![insert(1, "OPEN")],
                at: Position(42),
                progress: Position(50),
                received: std::time::Instant::now(),
                committed_at_micros: 0,
            }))
            .await
            .expect("send");
        let seen = drain(&mut events).await;

        let committed = seen.iter().find_map(|event| match event {
            Notice::Committed { position, .. } => Some(*position),
            _ => None,
        });
        assert_eq!(
            committed,
            Some(Position(50)),
            "the progress mark is reported, got {:?}",
            shapes(&seen)
        );
        assert!(
            matches!(seen.as_slice(), [Notice::Committed { updates, .. }] if updates.is_empty()),
            "the commit is the one event; nobody subscribed, so it carries no delta, got {:?}",
            shapes(&seen)
        );
    });
}

/// Storage that refuses every read, the way a read past the row budget is.
struct Refusing(MemoryStorage);

impl Storage for Refusing {
    /// Refused, whatever is asked.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Fetched, StorageError> {
        Err(StorageError::refused(format!(
            "a read on `{}` returned more than 1 rows",
            query.table
        )))
    }

    /// [`MemoryStorage::advance`].
    fn advance(&self, feed: Position) {
        self.0.advance(feed)
    }

    /// [`MemoryStorage::floor`].
    fn floor(&self) -> Position {
        self.0.floor()
    }

    /// [`MemoryStorage::absorb`].
    fn absorb(&self, write: &WriteQuery, at: Position) {
        self.0.absorb(write, at)
    }
}

/// A refused read is not parked and retried: the subscription that was
/// waiting on it is unregistered, its client is told why, and it is never
/// reported complete.
#[test]
fn a_refused_read_unregisters_the_subscription_and_says_why() {
    block_on(async {
        let storage = Rc::new(Refusing(MemoryStorage::new()));
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
        spawn_local(service.run());
        commands
            .send(Command::Register {
                query: open_tickets(),
                token: 3,
            })
            .await
            .expect("send");
        let seen = drain(&mut events).await;
        let (_, sub) = registered(&seen).expect("the registration is named first");
        assert_eq!(
            shapes(&seen),
            vec!["registered", "refused"],
            "named, then refused, and never hydrated"
        );
        assert!(
            seen.iter().any(|event| matches!(
                event,
                Notice::Refused { sub: refused, reason } if *refused == sub && reason.contains("tickets")
            )),
            "the refusal names the subscription and the table, got {seen:?}"
        );
    });
}

/// Storage whose reads wait until the gate opens, so a read can be in
/// flight while another registration arrives.
struct Gated {
    inner: MemoryStorage,
    open: Rc<std::cell::Cell<bool>>,
}

impl Storage for Gated {
    /// The inner read, once the gate is open.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Fetched, StorageError> {
        while !self.open.get() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.inner.select(query).await
    }

    /// [`MemoryStorage::advance`].
    fn advance(&self, feed: Position) {
        self.inner.advance(feed)
    }

    /// [`MemoryStorage::floor`].
    fn floor(&self) -> Position {
        self.inner.floor()
    }

    /// [`MemoryStorage::absorb`].
    fn absorb(&self, write: &WriteQuery, at: Position) {
        self.inner.absorb(write, at)
    }
}

/// A twin that registers while the first subscription's read is still
/// out joins that read, and both are reported complete when it lands:
/// the landing names every subscription waiting on it, not only the one
/// that asked.
#[test]
fn a_twin_joining_a_read_in_flight_completes_when_it_lands() {
    block_on(async {
        let inner = MemoryStorage::new();
        inner.apply(&insert(1, "OPEN"));
        let open = Rc::new(std::cell::Cell::new(false));
        let storage = Rc::new(Gated {
            inner,
            open: open.clone(),
        });
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
        spawn_local(service.run());
        for token in [1u64, 2] {
            commands
                .send(Command::Register {
                    query: open_tickets(),
                    token,
                })
                .await
                .expect("send");
        }
        let before = drain(&mut events).await;
        assert_eq!(
            shapes(&before),
            vec!["registered", "registered"],
            "both are named and neither is complete while the read is out"
        );
        let subs: Vec<SubId> = before
            .iter()
            .filter_map(|event| match event {
                Notice::Registered { sub, .. } => Some(*sub),
                _ => None,
            })
            .collect();
        open.set(true);
        let after = drain(&mut events).await;
        let hydrated: Vec<SubId> = after
            .iter()
            .flat_map(|event| match event {
                Notice::Hydrated(subs) => subs.clone(),
                _ => Vec::new(),
            })
            .collect();
        assert!(
            subs.iter().all(|sub| hydrated.contains(sub)),
            "both subscriptions complete on the one landing, got {:?} for {subs:?}",
            shapes(&after)
        );
        assert!(
            ids(&after).contains(&1),
            "the row lands, got {:?}",
            ids(&after)
        );
    });
}

/// A feed that reopens its slot is sent again the transactions the server
/// had not seen confirmed. The driver applies each transaction once: one
/// that committed at or below where the engine already is goes by
/// without a second event, a position mark is a step with nothing in it,
/// and the transactions after the repeat are applied as ever.
#[test]
fn a_transaction_the_feed_repeats_is_applied_once() {
    block_on(async {
        let storage = Rc::new(MemoryStorage::new());
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (feed, transactions) = mpsc::channel(16);
        let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
        spawn_local(service.with_feed(transactions).run());
        commands
            .send(Command::Register {
                query: open_tickets(),
                token: 1,
            })
            .await
            .expect("send");
        drain(&mut events).await;

        let committed = |id: i64, at: u64| {
            let mut transaction =
                Transaction::new(vec![insert(id, "OPEN")], Position(u128::from(at)));
            transaction.committed_at_micros = 1;
            transaction
        };
        assert!(Transaction::mark(Position(5)).is_mark());
        assert!(!committed(1, 10).is_mark());
        assert!(committed(1, 10).repeats(Position(10)));
        assert!(!committed(1, 10).repeats(Position(9)));
        assert!(!Transaction::mark(Position(5)).repeats(Position(10)));

        feed.send(committed(1, 10)).await.expect("feed");
        feed.send(committed(2, 20)).await.expect("feed");
        feed.send(Transaction::mark(Position(25)))
            .await
            .expect("feed");
        feed.send(committed(2, 20)).await.expect("feed");
        feed.send(committed(1, 10)).await.expect("feed");
        feed.send(committed(3, 30)).await.expect("feed");
        let seen = drain(&mut events).await;
        assert_eq!(
            shapes(&seen),
            vec!["committed", "committed", "committed", "committed"],
            "two transactions, the mark, and the one after the repeats"
        );
        assert_eq!(ids(&seen), vec![1, 2, 3], "each row added once");
        let positions: Vec<Position> = seen
            .iter()
            .filter_map(|event| match event {
                Notice::Committed { position, .. } => Some(*position),
                _ => None,
            })
            .collect();
        assert_eq!(
            positions,
            vec![Position(10), Position(20), Position(25), Position(30)]
        );
    });
}
