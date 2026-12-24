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

use tokio::sync::mpsc;
use tokio::task::{LocalSet, spawn_local};
use streamgres::ivm::MultiTableIVM;
use streamgres::model::*;
use streamgres::sync::{
    Command, Event, Lsn, MemoryStorage, Opened, Service, Storage, StorageError, SubId, Transaction,
};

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
    WriteQuery::INSERT(InsertQuery {
        table: TableName::from("tickets"),
        pkey_value: DataFrameKey::new(pkey(id)),
        record: ticket(id, status),
    })
}

/// The one query these scenarios subscribe to: the open tickets.
fn open_tickets() -> MultiTableReadQuery {
    MultiTableReadQuery::single(SingleTableReadQuery::new(
        "tickets",
        Where::condition("status", ComparisonOperator::EQ, "OPEN"),
        OrderBy::new("id", Order::ASC),
        u32::MAX,
    ))
}

/// A driver over `storage`, with the events it sends and the commands it
/// takes; the driver runs as a task of the caller's local set.
fn start<S: Storage + 'static>(
    storage: Rc<S>,
) -> (
    mpsc::Sender<Command<MultiTableReadQuery>>,
    mpsc::UnboundedReceiver<Event>,
) {
    let (events_tx, events) = mpsc::unbounded_channel();
    let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
    spawn_local(service.run());
    (commands, events)
}

/// Every event the driver sends within a short window, in order.
async fn drain(events: &mut mpsc::UnboundedReceiver<Event>) -> Vec<Event> {
    let mut seen = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(200), events.recv()).await
    {
        seen.push(event);
    }
    seen
}

/// The names of the events, for readable assertions.
fn shapes(events: &[Event]) -> Vec<&'static str> {
    events
        .iter()
        .map(|event| match event {
            Event::Registered { .. } => "registered",
            Event::Hydrated(_) => "hydrated",
            Event::Landed { .. } => "landed",
            Event::Refused { .. } => "refused",
            Event::Committed { .. } => "committed",
            Event::Capped { .. } => "capped",
            Event::Failing(_) => "failing",
            Event::Heavy { .. } => "heavy",
        })
        .collect()
}

/// The deltas an event carries.
fn updates_of(event: &Event) -> &[streamgres::ivm::Delta] {
    match event {
        Event::Registered { updates, .. }
        | Event::Landed { updates, .. }
        | Event::Committed { updates, .. } => updates,
        Event::Hydrated(_)
        | Event::Refused { .. }
        | Event::Capped { .. }
        | Event::Failing(_)
        | Event::Heavy { .. } => &[],
    }
}

/// The rows added by every event, as ids.
fn ids(events: &[Event]) -> Vec<i64> {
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
fn registered(events: &[Event]) -> Option<(u64, SubId)> {
    events.iter().find_map(|event| match event {
        Event::Registered { token, sub, .. } => Some((*token, *sub)),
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
                sink: 0,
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
                Event::Hydrated(subs) if subs.contains(&sub)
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
                sink: 0,
                query: open_tickets(),
                token: 1,
            })
            .await
            .expect("send");
        let first = drain(&mut events).await;
        assert!(
            first
                .iter()
                .any(|event| matches!(event, Event::Landed { .. })),
            "the first registration reads storage, got {:?}",
            shapes(&first)
        );

        commands
            .send(Command::Register {
                sink: 0,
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
                Event::Hydrated(subs) if subs.contains(&sub)
            )),
            "the twin reports itself complete, got {:?}",
            shapes(&twin)
        );
        assert!(
            !twin
                .iter()
                .any(|event| matches!(event, Event::Landed { .. })),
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
                sink: 0,
                query: open_tickets(),
                token: 1,
            })
            .await
            .expect("send");
        drain(&mut events).await;

        commands
            .send(Command::Transaction(Transaction::new(
                vec![insert(10, "OPEN"), insert(11, "OPEN"), insert(12, "DONE")],
                Lsn(100),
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
            matches!(seen.last(), Some(Event::Committed { updates, .. }) if updates.len() == 2),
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

/// A committed transaction reports where the engine now is (the feed's
/// progress mark) and carries the watched writes it held, which is what a
/// consumer batching per transaction flushes on.
#[test]
fn a_commit_reports_the_position_and_the_watched_writes() {
    block_on(async {
        let storage = Rc::new(MemoryStorage::new());
        let (commands, mut events) = start(storage);

        commands
            .send(Command::Transaction(Transaction {
                writes: vec![insert(1, "OPEN")],
                at: Lsn(42),
                progress: Lsn(50),
                watched: vec![insert(1, "OPEN")],
                schema: Vec::new(),
                catalog: None,
                received: std::time::Instant::now(),
                committed_at_micros: 0,
                decode: std::time::Duration::ZERO,
            }))
            .await
            .expect("send");
        let seen = drain(&mut events).await;

        let committed = seen.iter().find_map(|event| match event {
            Event::Committed {
                position, watched, ..
            } => Some((*position, watched.len())),
            _ => None,
        });
        assert_eq!(
            committed,
            Some((Lsn(50), 1)),
            "the progress mark and the watched write are reported, got {:?}",
            shapes(&seen)
        );
        assert!(
            matches!(seen.as_slice(), [Event::Committed { updates, .. }] if updates.is_empty()),
            "the commit is the one event; nobody subscribed, so it carries no delta, got {:?}",
            shapes(&seen)
        );
    });
}

/// Storage that refuses every read, the way a read past the row budget is.
struct Refusing(MemoryStorage);

impl Storage for Refusing {
    /// Refused, whatever is asked.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Snapshot, StorageError> {
        Err(StorageError::refused(format!(
            "a read on `{}` returned more than 1 rows",
            query.table
        )))
    }

    /// [`MemoryStorage::advance`].
    fn advance(&self, feed: Lsn) {
        self.0.advance(feed)
    }

    /// [`MemoryStorage::floor`].
    fn floor(&self) -> Lsn {
        self.0.floor()
    }

    /// [`MemoryStorage::absorb`].
    fn absorb(&self, write: &WriteQuery, at: Lsn) {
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
                sink: 0,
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
                Event::Refused { sub: refused, reason } if *refused == sub && reason.contains("tickets")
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
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Snapshot, StorageError> {
        while !self.open.get() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.inner.select(query).await
    }

    /// [`MemoryStorage::advance`].
    fn advance(&self, feed: Lsn) {
        self.inner.advance(feed)
    }

    /// [`MemoryStorage::floor`].
    fn floor(&self) -> Lsn {
        self.inner.floor()
    }

    /// [`MemoryStorage::absorb`].
    fn absorb(&self, write: &WriteQuery, at: Lsn) {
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
                    sink: 0,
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
                Event::Registered { sub, .. } => Some(*sub),
                _ => None,
            })
            .collect();
        open.set(true);
        let after = drain(&mut events).await;
        let hydrated: Vec<SubId> = after
            .iter()
            .flat_map(|event| match event {
                Event::Hydrated(subs) => subs.clone(),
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

/// Two consumers, one tree: subscriptions of one query registered from two
/// sinks share the engine's tree, and each sink hears of its own alone.
/// A registration is answered to the sink that asked; a write's delta
/// reaches both, each copy naming only that sink's subscriptions (three
/// of them on the first sink, as one shared list); a subscription let go
/// hears nothing more; and a group of subscriptions released together
/// leaves its sink silent while the other still hears.
#[test]
fn deltas_reach_the_sink_that_owns_each_subscription() {
    block_on(async {
        let storage = Rc::new(MemoryStorage::new());
        storage.apply(&insert(1, "OPEN"));
        let (first_tx, mut first) = mpsc::unbounded_channel();
        let (second_tx, mut second) = mpsc::unbounded_channel();
        let (service, commands) =
            Service::new(MultiTableIVM::new(), storage.clone(), first_tx.clone());
        spawn_local(service.with_sinks(vec![first_tx, second_tx]).run());

        let mut owned: Vec<Vec<SubId>> = vec![Vec::new(), Vec::new()];
        for (token, sink) in [(1u64, 0usize), (2, 0), (3, 0), (4, 1)] {
            commands
                .send(Command::Register {
                    sink,
                    query: open_tickets(),
                    token,
                })
                .await
                .expect("send");
            let (mine, other) = if sink == 0 {
                (&mut first, &mut second)
            } else {
                (&mut second, &mut first)
            };
            let seen = drain(mine).await;
            let (answered, sub) = registered(&seen).expect("answered to the sink that asked");
            assert_eq!(answered, token);
            assert_eq!(ids(&seen), vec![1], "with its row");
            assert!(
                registered(&drain(other).await).is_none(),
                "the other sink hears nothing of it"
            );
            owned[sink].push(sub);
        }

        storage.apply(&insert(2, "OPEN"));
        commands
            .send(Command::Transaction(Transaction::new(
                vec![insert(2, "OPEN")],
                Lsn(1),
            )))
            .await
            .expect("send");
        for (sink, events) in [(0usize, &mut first), (1, &mut second)] {
            let seen = drain(events).await;
            let deltas: Vec<_> = seen.iter().flat_map(updates_of).collect();
            assert_eq!(deltas.len(), 1, "one delta for the one row, sink {sink}");
            let mut named: Vec<SubId> = deltas[0].targets().map(|target| target.sub).collect();
            named.sort();
            assert_eq!(named, owned[sink], "naming that sink's subscriptions alone");
        }

        commands
            .send(Command::UnregisterAll(owned[0].clone()))
            .await
            .expect("send");
        storage.apply(&insert(3, "OPEN"));
        commands
            .send(Command::Transaction(Transaction::new(
                vec![insert(3, "OPEN")],
                Lsn(2),
            )))
            .await
            .expect("send");
        let quiet = drain(&mut first).await;
        assert!(
            quiet.iter().flat_map(updates_of).next().is_none(),
            "the released sink has nothing left to hear"
        );
        let heard = drain(&mut second).await;
        assert_eq!(ids(&heard), vec![3], "the other still hears");
    });
}

/// A read that comes back with at least half the row limit is told, once,
/// to the owner of a subscription waiting on it, with the table and the
/// row count, so the transport can name the query; a small read is not.
#[test]
fn a_heavy_read_is_told_to_the_subscriptions_owner() {
    block_on(async {
        let storage = Rc::new(MemoryStorage::new());
        for id in 1..=6 {
            storage.apply(&insert(id, "OPEN"));
        }
        storage.apply(&insert(7, "DONE"));
        let stats = streamgres::stats::Stats::shared();
        stats
            .read_row_limit
            .store(10, std::sync::atomic::Ordering::Relaxed);
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
        spawn_local(service.with_stats(stats.clone()).run());

        commands
            .send(Command::Register {
                sink: 0,
                query: open_tickets(),
                token: 1,
            })
            .await
            .expect("send");
        let seen = drain(&mut events).await;
        let (_, sub) = registered(&seen).expect("registered");
        let heavy: Vec<_> = seen
            .iter()
            .filter_map(|event| match event {
                Event::Heavy { sub, table, rows } => Some((*sub, table.as_str().to_owned(), *rows)),
                _ => None,
            })
            .collect();
        assert_eq!(
            heavy,
            vec![(sub, "tickets".to_owned(), 6)],
            "{:?}",
            shapes(&seen)
        );

        let done = MultiTableReadQuery::single(SingleTableReadQuery::new(
            "tickets",
            Where::condition("status", ComparisonOperator::EQ, "DONE"),
            OrderBy::new("id", Order::ASC),
            u32::MAX,
        ));
        commands
            .send(Command::Register {
                sink: 0,
                query: done,
                token: 2,
            })
            .await
            .expect("send");
        let seen = drain(&mut events).await;
        assert!(
            !shapes(&seen).contains(&"heavy"),
            "one row of a limit of ten is no heavy read, got {:?}",
            shapes(&seen)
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
                sink: 0,
                query: open_tickets(),
                token: 1,
            })
            .await
            .expect("send");
        drain(&mut events).await;

        let committed = |id: i64, at: u64| {
            let mut transaction = Transaction::new(vec![insert(id, "OPEN")], Lsn(at));
            transaction.committed_at_micros = 1;
            transaction
        };
        assert!(Transaction::mark(Lsn(5)).is_mark());
        assert!(!committed(1, 10).is_mark());
        assert!(committed(1, 10).repeats(Lsn(10)));
        assert!(!committed(1, 10).repeats(Lsn(9)));
        assert!(!Transaction::mark(Lsn(5)).repeats(Lsn(10)));

        feed.send(committed(1, 10)).await.expect("feed");
        feed.send(committed(2, 20)).await.expect("feed");
        feed.send(Transaction::mark(Lsn(25))).await.expect("feed");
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
        let positions: Vec<Lsn> = seen
            .iter()
            .filter_map(|event| match event {
                Event::Committed { position, .. } => Some(*position),
                _ => None,
            })
            .collect();
        assert_eq!(positions, vec![Lsn(10), Lsn(20), Lsn(25), Lsn(30)]);
    });
}

/// With several consumers, a commit wakes only those with something to
/// hear once they are serving: the first commit reaches every consumer (it
/// is the one they start serving on), a later one with deltas for one
/// consumer reaches that one alone, and a watched write reaches them all.
#[test]
fn a_serving_consumer_is_not_woken_for_nothing() {
    block_on(async {
        let storage = Rc::new(MemoryStorage::new());
        let (owner_tx, mut owner) = mpsc::unbounded_channel();
        let (other_tx, mut other) = mpsc::unbounded_channel();
        let (service, commands) =
            Service::new(MultiTableIVM::new(), storage, owner_tx.clone());
        let service = service.with_sinks(vec![owner_tx, other_tx]);
        spawn_local(service.run());

        let transaction = |id: i64, at: u64, watched: bool| {
            let write = insert(id, "OPEN");
            Transaction {
                watched: if watched { vec![write.clone()] } else { Vec::new() },
                writes: vec![write],
                at: Lsn(at),
                progress: Lsn(at),
                schema: Vec::new(),
                catalog: None,
                received: std::time::Instant::now(),
                committed_at_micros: 0,
                decode: Duration::ZERO,
            }
        };

        commands
            .send(Command::Transaction(transaction(1, 10, false)))
            .await
            .expect("send");
        let (first_owner, first_other) = (drain(&mut owner).await, drain(&mut other).await);
        assert_eq!(shapes(&first_owner), vec!["committed"]);
        assert_eq!(shapes(&first_other), vec!["committed"], "every consumer starts serving");

        commands
            .send(Command::Register {
                sink: 0,
                query: open_tickets(),
                token: 1,
            })
            .await
            .expect("send");
        drain(&mut owner).await;
        commands
            .send(Command::Transaction(transaction(2, 20, false)))
            .await
            .expect("send");
        let (owner_seen, other_seen) = (drain(&mut owner).await, drain(&mut other).await);
        assert_eq!(shapes(&owner_seen), vec!["committed"]);
        assert_eq!(ids(&owner_seen), vec![2]);
        assert!(other_seen.is_empty(), "nothing for it: {:?}", shapes(&other_seen));

        commands
            .send(Command::Transaction(transaction(3, 30, true)))
            .await
            .expect("send");
        let other_seen = drain(&mut other).await;
        assert!(
            matches!(other_seen.as_slice(), [Event::Committed { updates, watched, .. }]
                if updates.is_empty() && watched.len() == 1),
            "a watched write reaches every consumer: {:?}",
            shapes(&other_seen)
        );
        assert_eq!(ids(&drain(&mut owner).await), vec![3]);
    });
}

/// A row of `table` with key `id` and the given cells.
fn row_of(table: &str, id: i64, cells: &[(&str, Value)]) -> WriteQuery {
    let mut data: HashMap<ColumnName, Value> = cells
        .iter()
        .map(|(column, value)| ((*column).into(), value.clone()))
        .collect();
    data.insert("id".into(), Value::Int(id));
    WriteQuery::INSERT(InsertQuery {
        table: TableName::from(table),
        pkey_value: DataFrameKey::new(pkey(id)),
        record: DataFrameRow::from(data),
    })
}

/// My memberships, each with its conversation.
fn my_conversations() -> MultiTableReadQuery {
    let members = SingleTableReadQuery::new(
        "members",
        Where::condition("user", ComparisonOperator::EQ, "me"),
        OrderBy::new("id", Order::ASC),
        u32::MAX,
    );
    let convs = SingleTableReadQuery::new(
        "convs",
        Where::AND(Vec::new()),
        OrderBy::new("id", Order::ASC),
        u32::MAX,
    );
    MultiTableReadQuery::new(
        members,
        vec![Join::left(MultiTableReadQuery::single(convs), "conv", "id")],
    )
}

/// A commit whose rows need a storage read names that read as opened for the
/// waiting subscription, and the landing that brings the rows closes it; a
/// registration's own reads are never announced.
#[test]
fn a_commit_names_the_reads_its_rows_wait_on() {
    block_on(async {
        let storage = Rc::new(MemoryStorage::new());
        storage.apply(&row_of("convs", 7, &[("title", Value::from("seven"))]));
        let (commands, mut events) = start(storage);

        commands
            .send(Command::Register {
                sink: 0,
                query: my_conversations(),
                token: 1,
            })
            .await
            .expect("send");
        let hydration = drain(&mut events).await;
        let (_, sub) = registered(&hydration).expect("registered");
        for event in &hydration {
            if let Event::Landed { closed, opened, .. } = event {
                assert!(
                    closed.is_none() && opened.is_empty(),
                    "a registration's reads are not announced"
                );
            }
        }

        commands
            .send(Command::Transaction(Transaction::new(
                vec![row_of(
                    "members",
                    1,
                    &[("conv", Value::Int(7)), ("user", Value::from("me"))],
                )],
                Lsn(100),
            )))
            .await
            .expect("send");
        let seen = drain(&mut events).await;

        let opened = seen
            .iter()
            .find_map(|event| match event {
                Event::Committed { opened, .. } => Some(opened.clone()),
                _ => None,
            })
            .expect("the commit");
        assert_eq!(opened.len(), 1, "the commit opens one read, got {seen:?}");
        let (read, waiting) = &opened[0];
        assert_eq!(
            waiting,
            &vec![sub],
            "the read is announced to the subscription waiting on it"
        );
        assert!(
            seen.iter().any(|event| matches!(
                event,
                Event::Landed { closed: Some(closed), updates, .. } if closed == read && !updates.is_empty()
            )),
            "the landing that brings the conversation closes the read, got {seen:?}"
        );
    });
}

/// Every ticket whose `column` equals `value`.
fn tickets_where(column: &str, value: &str) -> MultiTableReadQuery {
    MultiTableReadQuery::single(SingleTableReadQuery::new(
        "tickets",
        Where::condition(column, ComparisonOperator::EQ, value),
        OrderBy::new("id", Order::ASC),
        u32::MAX,
    ))
}

/// An update of ticket 5 whose image lacks the large `body`, as the feed sends it.
fn partial_ticket(status: &str, owner: &str) -> WriteQuery {
    WriteQuery::UPDATE(UpdateQuery {
        table: TableName::from("tickets"),
        pkey_value: DataFrameKey::new(pkey(5)),
        record: DataFrameRow::partial([
            ("id", Value::Int(5)),
            ("status", Value::from(status)),
            ("owner", Value::from(owner)),
        ]),
    })
}

/// The reads the commits among `events` say their rows wait on.
fn reads_named(events: &[Event]) -> Vec<Opened> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::Committed { opened, .. } => Some(opened.clone()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// A commit whose row is already being read for another subscription names that read for the subscriptions that joined, on their own sink, and the landing closes it on both sinks.
#[test]
fn a_commit_names_the_open_read_it_joins() {
    block_on(async {
        let inner = MemoryStorage::new();
        inner.apply(&row_of(
            "tickets",
            5,
            &[
                ("status", Value::from("OPEN")),
                ("owner", Value::from("bob")),
                ("body", Value::from("big")),
            ],
        ));
        let open = Rc::new(std::cell::Cell::new(true));
        let storage = Rc::new(Gated {
            inner,
            open: open.clone(),
        });
        let (first_tx, mut first) = mpsc::unbounded_channel();
        let (second_tx, mut second) = mpsc::unbounded_channel();
        let (service, commands) =
            Service::new(MultiTableIVM::new(), storage, first_tx.clone());
        spawn_local(service.with_sinks(vec![first_tx, second_tx]).run());
        for (sink, query) in [
            (0, tickets_where("status", "ACTIVE")),
            (1, tickets_where("owner", "alice")),
        ] {
            commands
                .send(Command::Register {
                    sink,
                    query,
                    token: sink as u64,
                })
                .await
                .expect("send");
        }
        let (_, active) = registered(&drain(&mut first).await).expect("registered");
        let (_, alices) = registered(&drain(&mut second).await).expect("registered");

        open.set(false);
        for (at, owner) in [(100, "bob"), (101, "alice")] {
            commands
                .send(Command::Transaction(Transaction::new(
                    vec![partial_ticket("ACTIVE", owner)],
                    Lsn(at),
                )))
                .await
                .expect("send");
        }
        let on_first = reads_named(&drain(&mut first).await);
        let on_second = reads_named(&drain(&mut second).await);
        assert_eq!(on_first.len(), 1, "named once to the sink that asked");
        let read = on_first[0].0;
        assert_eq!(on_first, vec![(read, vec![active])]);
        assert_eq!(on_second, vec![(read, vec![alices])], "named to the joiner");

        open.set(true);
        for events in [&mut first, &mut second] {
            let landed = drain(events).await;
            assert!(
                landed.iter().any(|event| matches!(
                    event,
                    Event::Landed { closed: Some(closed), updates, .. }
                        if *closed == read && !updates.is_empty()
                )),
                "the row and the close arrive together, got {landed:?}"
            );
        }
    });
}

/// A store whose list reads come back empty from before every write, and whose reads by key wait for the gate.
struct Behind {
    rows: Gated,
}

impl Storage for Behind {
    /// The gated row for a read by key; an empty snapshot at location zero for any other.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Snapshot, StorageError> {
        if query.order_by.is_empty() {
            return self.rows.select(query).await;
        }
        Ok(Snapshot {
            at: Lsn(0),
            rows: Vec::new(),
        })
    }

    /// Nothing to advance: the store stays behind.
    fn advance(&self, _feed: Lsn) {}

    /// Always zero, so every write is kept for the reads.
    fn floor(&self) -> Lsn {
        Lsn(0)
    }

    /// [`MemoryStorage::absorb`].
    fn absorb(&self, write: &WriteQuery, at: Lsn) {
        self.rows.absorb(write, at)
    }
}

/// A commit that joins a read a first load started names it for the joiner alone, and its landing is then reported as a close.
#[test]
fn a_commit_that_joins_a_first_loads_read_hears_it_close() {
    block_on(async {
        let inner = MemoryStorage::new();
        inner.apply(&row_of(
            "tickets",
            5,
            &[
                ("status", Value::from("OPEN")),
                ("owner", Value::from("bob")),
                ("body", Value::from("big")),
            ],
        ));
        let open = Rc::new(std::cell::Cell::new(false));
        let storage = Rc::new(Behind {
            rows: Gated {
                inner,
                open: open.clone(),
            },
        });
        let (commands, mut events) = start(storage);
        let register = |token, query| Command::Register {
            sink: 0,
            query,
            token,
        };
        let commit = |at, owner| {
            Command::Transaction(Transaction::new(
                vec![partial_ticket("ACTIVE", owner)],
                Lsn(at),
            ))
        };

        let alices_query = tickets_where("owner", "alice");
        commands.send(register(1, alices_query)).await.expect("send");
        let (_, alices) = registered(&drain(&mut events).await).expect("registered");
        commands.send(commit(100, "bob")).await.expect("send");
        assert!(reads_named(&drain(&mut events).await).is_empty());

        // Its first load finds the partial write and reads the row again.
        let active = tickets_where("status", "ACTIVE");
        commands.send(register(2, active)).await.expect("send");
        let loading = drain(&mut events).await;
        assert_eq!(shapes(&loading), vec!["registered"], "still loading");

        commands.send(commit(101, "alice")).await.expect("send");
        let named = reads_named(&drain(&mut events).await);
        assert_eq!(named.len(), 1, "got {named:?}");
        assert_eq!(named[0].1, vec![alices], "only the joiner is named");

        open.set(true);
        let landed = drain(&mut events).await;
        assert!(
            landed.iter().any(|event| matches!(
                event,
                Event::Landed { closed: Some(closed), updates, .. }
                    if *closed == named[0].0 && !updates.is_empty()
            )),
            "got {landed:?}"
        );
    });
}

/// The members whose `column` equals `value`, each with the first two messages of its conversation.
fn members_with_messages(column: &str, value: &str) -> MultiTableReadQuery {
    let members = SingleTableReadQuery::new(
        "members",
        Where::condition(column, ComparisonOperator::EQ, value),
        OrderBy::new("id", Order::ASC),
        u32::MAX,
    );
    let messages = SingleTableReadQuery::new(
        "messages",
        Where::AND(Vec::new()),
        OrderBy::new("id", Order::ASC),
        2,
    );
    MultiTableReadQuery::new(
        members,
        vec![Join::left(
            MultiTableReadQuery::single(messages),
            "conv",
            "conv",
        )],
    )
}

/// A commit whose child window is the twin of another query's, still being read, names that read for its own subscription.
#[test]
fn a_commit_names_the_read_its_window_shares() {
    block_on(async {
        let inner = MemoryStorage::new();
        inner.apply(&row_of("messages", 70, &[("conv", Value::Int(7))]));
        let open = Rc::new(std::cell::Cell::new(true));
        let storage = Rc::new(Gated {
            inner,
            open: open.clone(),
        });
        let (commands, mut events) = start(storage);
        let mut subs = Vec::new();
        for (token, query) in [
            (1, members_with_messages("user", "me")),
            (2, members_with_messages("role", "admin")),
        ] {
            commands
                .send(Command::Register {
                    sink: 0,
                    query,
                    token,
                })
                .await
                .expect("send");
            subs.push(registered(&drain(&mut events).await).expect("registered").1);
        }

        open.set(false);
        for (id, user, role) in [(1, "me", "guest"), (2, "you", "admin")] {
            let member = row_of(
                "members",
                id,
                &[
                    ("conv", Value::Int(7)),
                    ("user", Value::from(user)),
                    ("role", Value::from(role)),
                ],
            );
            let at = Lsn(100 + id as u64);
            commands
                .send(Command::Transaction(Transaction::new(vec![member], at)))
                .await
                .expect("send");
        }
        let named = reads_named(&drain(&mut events).await);
        assert_eq!(named.len(), 2, "each commit names the read, got {named:?}");
        assert_eq!(named[0].0, named[1].0, "one read serves both windows");
        assert_eq!(named[0].1, vec![subs[0]]);
        assert_eq!(named[1].1, vec![subs[1]]);

        open.set(true);
        let landed = drain(&mut events).await;
        assert!(
            landed.iter().any(|event| matches!(
                event,
                Event::Landed { closed: Some(closed), updates, .. }
                    if *closed == named[1].0 && !updates.is_empty()
            )),
            "got {landed:?}"
        );
    });
}

/// Tells each read apart, so a test lands them in the order it wants.
struct Stepped {
    inner: MemoryStorage,
    gates: std::cell::RefCell<Vec<Rc<tokio::sync::Notify>>>,
    held: std::cell::Cell<bool>,
}

impl Storage for Stepped {
    /// The inner read, once its own gate is opened.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Snapshot, StorageError> {
        if self.held.get() {
            let gate = Rc::new(tokio::sync::Notify::new());
            self.gates.borrow_mut().push(gate.clone());
            gate.notified().await;
        }
        self.inner.select(query).await
    }

    /// [`MemoryStorage::advance`].
    fn advance(&self, feed: Lsn) {
        self.inner.advance(feed)
    }

    /// [`MemoryStorage::floor`].
    fn floor(&self) -> Lsn {
        self.inner.floor()
    }

    /// [`MemoryStorage::absorb`].
    fn absorb(&self, write: &WriteQuery, at: Lsn) {
        self.inner.absorb(write, at)
    }
}

/// A window drained while two reads are out asks for its refill only once both land: the first landing names the second read, so what waited on the first waits for the refill too.
#[test]
fn a_landing_names_the_read_a_due_refill_waits_for() {
    block_on(async {
        let ticket = |id: i64, status: &str| {
            row_of(
                "tickets",
                id,
                &[
                    ("status", Value::from(status)),
                    ("body", Value::from("big")),
                ],
            )
        };
        let partial = |id: i64| {
            WriteQuery::UPDATE(UpdateQuery {
                table: TableName::from("tickets"),
                pkey_value: DataFrameKey::new(pkey(id)),
                record: DataFrameRow::partial([
                    ("id", Value::Int(id)),
                    ("status", Value::from("OPEN")),
                ]),
            })
        };
        let inner = MemoryStorage::new();
        for id in 10..30 {
            inner.apply(&ticket(id, "OPEN"));
        }
        for id in [1, 2] {
            inner.apply(&ticket(id, "DONE"));
        }
        let storage = Rc::new(Stepped {
            inner,
            gates: Default::default(),
            held: std::cell::Cell::new(false),
        });
        let (commands, mut events) = start(storage.clone());
        let query = MultiTableReadQuery::single(SingleTableReadQuery::new(
            "tickets",
            Where::condition("status", ComparisonOperator::EQ, "OPEN"),
            OrderBy::new("id", Order::ASC),
            3,
        ));
        commands
            .send(Command::Register {
                sink: 0,
                query,
                token: 1,
            })
            .await
            .expect("send");
        drain(&mut events).await;

        storage.held.set(true);
        let mut writes = vec![partial(1), partial(2)];
        writes.extend((10..16).map(|id| {
            WriteQuery::DELETE(DeleteQuery {
                table: TableName::from("tickets"),
                pkey_value: DataFrameKey::new(pkey(id)),
            })
        }));
        for (at, write) in writes.into_iter().enumerate() {
            commands
                .send(Command::Transaction(Transaction::new(
                    vec![write],
                    Lsn(100 + at as u64),
                )))
                .await
                .expect("send");
        }
        let named = reads_named(&drain(&mut events).await);
        assert_eq!(named.len(), 2, "two row reads and no refill, got {named:?}");

        let mut chain = Vec::new();
        for gate in 0..2 {
            let gate = storage.gates.borrow()[gate].clone();
            gate.notify_one();
            for event in drain(&mut events).await {
                if let Event::Landed { closed, opened, .. } = event {
                    chain.push((closed, opened));
                }
            }
        }
        assert_eq!(chain[0].0, Some(named[0].0));
        assert_eq!(
            chain[0].1,
            vec![named[1].clone()],
            "it goes on to the second"
        );
        assert_eq!(chain[1].0, Some(named[1].0));
        assert_eq!(
            chain[1].1.len(),
            1,
            "which starts the refill, got {chain:?}"
        );
    });
}

/// Storage whose reads end in `error` while there is one.
struct Failing {
    inner: MemoryStorage,
    error: Rc<std::cell::RefCell<Option<StorageError>>>,
}

impl Storage for Failing {
    /// The inner read, or the error.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Snapshot, StorageError> {
        if let Some(error) = self.error.borrow().clone() {
            return Err(error);
        }
        self.inner.select(query).await
    }

    /// [`MemoryStorage::advance`].
    fn advance(&self, feed: Lsn) {
        self.inner.advance(feed)
    }

    /// [`MemoryStorage::floor`].
    fn floor(&self) -> Lsn {
        self.inner.floor()
    }
}

#[test]
fn failing_reads_are_told_once_and_their_end_before_a_landing() {
    block_on(async {
        let gone = StorageError::unavailable("the connection is gone");
        let error = Rc::new(std::cell::RefCell::new(Some(gone)));
        let storage = Rc::new(Failing {
            inner: MemoryStorage::new(),
            error: error.clone(),
        });
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
        spawn_local(service.run());
        let query = MultiTableReadQuery::single(SingleTableReadQuery::new(
            "tickets",
            Where::condition("id", ComparisonOperator::EQ, Value::Int(5)),
            OrderBy::new("id", Order::ASC),
            u32::MAX,
        ));
        commands
            .send(Command::Register {
                sink: 0,
                query,
                token: 1,
            })
            .await
            .expect("send");
        let mut heard = drain(&mut events).await;
        for at in 100..103 {
            // Each commit has the parked read tried again.
            if at == 102 {
                error.take();
            }
            let row = row_of("tickets", 9, &[]);
            commands
                .send(Command::Transaction(Transaction::new(vec![row], Lsn(at))))
                .await
                .expect("send");
            heard.extend(drain(&mut events).await);
        }
        let told: Vec<&str> = heard
            .iter()
            .filter_map(|event| match event {
                Event::Failing(true) => Some("failing"),
                Event::Failing(false) => Some("over"),
                Event::Landed { .. } => Some("landed"),
                Event::Hydrated(_) => Some("hydrated"),
                _ => None,
            })
            .collect();
        assert_eq!(told.first(), Some(&"failing"), "{told:?}");
        assert_eq!(told.get(1), Some(&"over"), "{told:?}");
        assert_eq!(told.last(), Some(&"hydrated"), "{told:?}");
        assert_eq!(
            told.iter()
                .filter(|name| ["failing", "over"].contains(name))
                .count(),
            2
        );
    });
}

#[test]
fn a_failed_read_is_tried_again_while_the_feed_is_silent() {
    block_on(async {
        for (answer, end) in [
            (None, "hydrated"),
            (Some(StorageError::refused("too many rows")), "refused"),
            // One read's own error: the storage answers again.
            (Some(StorageError("permission denied".to_owned())), "failing"),
        ] {
            let gone = StorageError::unavailable("the connection is gone");
            let error = Rc::new(std::cell::RefCell::new(Some(gone)));
            let storage = Rc::new(Failing {
                inner: MemoryStorage::new(),
                error: error.clone(),
            });
            let (events_tx, mut events) = mpsc::unbounded_channel();
            let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
            spawn_local(service.run());
            let query = MultiTableReadQuery::single(SingleTableReadQuery::new(
                "tickets",
                Where::condition("id", ComparisonOperator::EQ, Value::Int(5)),
                OrderBy::new("id", Order::ASC),
                u32::MAX,
            ));
            commands
                .send(Command::Register {
                    sink: 0,
                    query,
                    token: 1,
                })
                .await
                .expect("send");
            assert_eq!(
                shapes(&drain(&mut events).await),
                vec!["registered", "failing"]
            );
            *error.borrow_mut() = answer;
            tokio::time::sleep(Duration::from_millis(1100)).await;
            let told = drain(&mut events).await;
            assert!(matches!(told.first(), Some(Event::Failing(false))));
            let heard = shapes(&told);
            assert_eq!(heard.last(), Some(&end), "{heard:?}");
        }
    });
}

/// Storage where reads of `people` always fail on their own.
struct OneTableFails(MemoryStorage, Rc<std::cell::Cell<u32>>);

impl Storage for OneTableFails {
    /// The inner read, or the table's error, counted.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Snapshot, StorageError> {
        if query.table == "people" {
            self.1.set(self.1.get() + 1);
            return Err(StorageError("permission denied".to_owned()));
        }
        self.0.select(query).await
    }

    /// [`MemoryStorage::advance`].
    fn advance(&self, feed: Lsn) {
        self.0.advance(feed)
    }

    /// [`MemoryStorage::floor`].
    fn floor(&self) -> Lsn {
        self.0.floor()
    }
}

#[test]
fn one_read_failing_is_no_outage_and_is_still_tried_again() {
    block_on(async {
        let tries = Rc::new(std::cell::Cell::new(0));
        let storage = Rc::new(OneTableFails(MemoryStorage::new(), tries.clone()));
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
        spawn_local(service.run());
        for (token, table) in [(1, "people"), (2, "tickets")] {
            let query = MultiTableReadQuery::single(SingleTableReadQuery::new(
                table,
                Where::condition("id", ComparisonOperator::EQ, Value::Int(5)),
                OrderBy::new("id", Order::ASC),
                u32::MAX,
            ));
            commands
                .send(Command::Register {
                    sink: 0,
                    query,
                    token,
                })
                .await
                .expect("send");
        }
        let mut heard = drain(&mut events).await;
        tokio::time::sleep(Duration::from_millis(2100)).await;
        heard.extend(drain(&mut events).await);
        assert!(!shapes(&heard).contains(&"failing"), "{:?}", shapes(&heard));
        assert!(
            (3..=4).contains(&tries.get()),
            "tried once a second though another read succeeded: {}",
            tries.get()
        );
    });
}

/// Storage whose snapshot is gone; the next, once minted, serves from the next `advance`.
struct Reminted {
    inner: MemoryStorage,
    minted: Rc<std::cell::Cell<bool>>,
    current: std::cell::Cell<bool>,
}

impl Storage for Reminted {
    /// The inner read, once there is a snapshot.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Snapshot, StorageError> {
        match self.current.get() {
            true => self.inner.select(query).await,
            false => Err(StorageError::unavailable("the snapshot is gone")),
        }
    }

    /// Takes up a minted snapshot.
    fn advance(&self, feed: Lsn) {
        self.current.set(self.minted.get());
        self.inner.advance(feed)
    }

    /// [`MemoryStorage::floor`].
    fn floor(&self) -> Lsn {
        self.inner.floor()
    }
}

#[test]
fn a_retry_while_the_feed_is_silent_takes_up_a_new_snapshot() {
    block_on(async {
        let minted = Rc::new(std::cell::Cell::new(false));
        let storage = Rc::new(Reminted {
            inner: MemoryStorage::new(),
            minted: minted.clone(),
            current: std::cell::Cell::new(false),
        });
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
        spawn_local(service.run());
        let query = MultiTableReadQuery::single(SingleTableReadQuery::new(
            "tickets",
            Where::condition("id", ComparisonOperator::EQ, Value::Int(5)),
            OrderBy::new("id", Order::ASC),
            u32::MAX,
        ));
        commands
            .send(Command::Register {
                sink: 0,
                query,
                token: 1,
            })
            .await
            .expect("send");
        drain(&mut events).await;
        minted.set(true);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let heard = shapes(&drain(&mut events).await);
        assert_eq!(heard.last(), Some(&"hydrated"), "{heard:?}");
    });
}

#[test]
fn a_refusal_is_told_before_the_read_it_ends() {
    block_on(async {
        let error = Rc::new(std::cell::RefCell::new(None));
        let storage = Rc::new(Failing {
            inner: MemoryStorage::new(),
            error: error.clone(),
        });
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (service, commands) = Service::new(MultiTableIVM::new(), storage, events_tx);
        spawn_local(service.run());
        let query = MultiTableReadQuery::single(SingleTableReadQuery::new(
            "tickets",
            Where::condition("status", ComparisonOperator::EQ, Value::from("ACTIVE")),
            OrderBy::new("id", Order::ASC),
            u32::MAX,
        ));
        commands
            .send(Command::Register {
                sink: 0,
                query,
                token: 1,
            })
            .await
            .expect("send");
        drain(&mut events).await;

        // The image leaves a column out, so the row is read, and the read refused.
        *error.borrow_mut() = Some(StorageError::refused("too many rows"));
        let partial = WriteQuery::UPDATE(UpdateQuery {
            table: TableName::from("tickets"),
            pkey_value: DataFrameKey::new(pkey(5)),
            record: DataFrameRow::partial([
                ("id", Value::Int(5)),
                ("status", Value::from("ACTIVE")),
            ]),
        });
        commands
            .send(Command::Transaction(Transaction::new(vec![partial], Lsn(100))))
            .await
            .expect("send");
        let heard = drain(&mut events).await;
        assert_eq!(shapes(&heard), vec!["committed", "refused", "landed"]);
        assert!(matches!(&heard[2], Event::Landed { closed: Some(_), .. }));
    });
}
