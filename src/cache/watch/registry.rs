//! The Watches the cache keeps, one per statement and binds, each with its last exact view and its subscribers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use super::event::{self, Delivery, Event};
use super::key::KeyRule;
use super::merge::Pending;
use super::view::View;
use crate::cache::rows::{self, CachedColumn};
use crate::cache::state::{Fill, Shared};
use crate::cache::{Bind, CatalogVersion, Error, Refusal};
use crate::compose::{self, Tables};
use crate::model::{DbTable, Position};
use crate::parser::{Projection, Select};

/// The most Watches kept at once, each a statement with its binds; one past it is refused.
pub(crate) const WATCHES_MAX: usize = 10_000;

/// The most subscribers one Watch serves; one past it is refused.
pub(crate) const SUBSCRIBERS_MAX: usize = 10_000;

/// A statement and its binds, which name one Watch.
type Name = (Arc<str>, Arc<[Bind]>);

/// Every Watch of one cache.
#[derive(Default)]
pub(crate) struct Registry {
    watches: HashMap<Name, Watch>,
    /// Set when the cache stops, so no subscriber is added after its streams ended.
    closed: bool,
}

/// A query kept current for its subscribers, with the last view they were all sent.
struct Watch {
    select: Arc<Select>,
    version: CatalogVersion,
    rule: KeyRule,
    view: Arc<View>,
    /// The entry the view was taken from and its generation then; the entry is unknown after a restart.
    entry: Option<(u64, u64)>,
    position: Position,
    /// Set by an engine restart, so the next view is sent as a re-sync.
    resync: bool,
    subscribers: Vec<Weak<Subscriber>>,
}

/// One subscriber's changes not taken yet, shared between the engine thread and its stream.
pub(crate) struct Subscriber {
    state: Mutex<Inbox>,
    pub(crate) wake: tokio::sync::Notify,
}

/// What a subscriber has not taken yet.
struct Inbox {
    snapshot: Option<(Arc<View>, Position)>,
    pending: Pending,
    columns: Arc<[CachedColumn]>,
    /// The position of the last event taken, which the next continues from.
    from: Position,
    to: Position,
    txns: u64,
    resync: bool,
    /// Why the subscription ended, `Some(None)` for a clean end such as a shutdown.
    ended: Option<Option<Error>>,
}

/// What a subscriber's stream takes next.
pub(crate) enum Taken {
    Event(Result<Event, String>),
    Ended(Option<Error>),
    Nothing,
}

impl Subscriber {
    fn new(view: Arc<View>, at: Position) -> Arc<Subscriber> {
        Arc::new(Subscriber {
            state: Mutex::new(Inbox {
                columns: view.columns.clone(),
                snapshot: Some((view, at)),
                pending: Pending::default(),
                from: at,
                to: at,
                txns: 0,
                resync: false,
                ended: None,
            }),
            wake: tokio::sync::Notify::new(),
        })
    }

    fn inbox(&self) -> MutexGuard<'_, Inbox> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The next thing the stream yields, encoding its rows on the caller's thread.
    pub(crate) fn take(&self) -> Taken {
        let delivery = {
            let mut inbox = self.inbox();
            if let Some((view, at)) = inbox.snapshot.take() {
                drop(inbox);
                return Taken::Event(event::snapshot(&view, at));
            }
            if inbox.pending.is_empty() {
                return match inbox.ended.take() {
                    Some(ended) => Taken::Ended(ended),
                    None => Taken::Nothing,
                };
            }
            let delivery = Delivery {
                from: inbox.from,
                to: inbox.to,
                txns: inbox.txns,
                resync: inbox.resync,
                columns: inbox.columns.clone(),
                changes: inbox.pending.take(),
            };
            inbox.from = inbox.to;
            inbox.txns = 0;
            inbox.resync = false;
            delivery
        };
        Taken::Event(event::changes(delivery))
    }

    /// Ends the subscription after what it has pending, with `error` if it failed.
    fn end(&self, error: Option<Error>) {
        self.inbox().ended.get_or_insert(error);
        self.wake.notify_one();
    }
}

impl Registry {
    /// Ends every subscription, as the cache stops.
    pub(crate) fn close(&mut self) {
        self.closed = true;
        for watch in self.watches.values() {
            for subscriber in watch.subscribers.iter().filter_map(Weak::upgrade) {
                subscriber.end(None);
            }
        }
        self.watches.clear();
    }

    /// Marks every Watch to be loaded again on the engine that just started.
    pub(crate) fn restarted(&mut self) {
        for watch in self.watches.values_mut() {
            watch.entry = None;
            watch.resync = true;
        }
    }
}

/// Publishes every Watch whose query changed and is exact again, on the engine thread after each step.
pub(crate) fn advance(shared: &Shared) {
    let mut registry = shared.watches();
    if registry.watches.is_empty() {
        return;
    }
    let mut gone = Vec::new();
    let mut renewed = Vec::new();
    for (name, watch) in &mut registry.watches {
        watch
            .subscribers
            .retain(|subscriber| subscriber.strong_count() > 0);
        if watch.subscribers.is_empty() {
            gone.push(name.clone());
            continue;
        }
        match next_view(shared, name, watch) {
            Ok(None) => {}
            Ok(Some(next)) => {
                // A new entry, as after a restart, must be kept for the Watch like the one before.
                if watch.entry.map(|(id, _)| id) != Some(next.entry.0) {
                    renewed.push(watch.select.query.clone());
                }
                publish(watch, next);
            }
            Err(error) => {
                for subscriber in watch.subscribers.iter().filter_map(Weak::upgrade) {
                    subscriber.end(Some(error.clone()));
                }
                gone.push(name.clone());
            }
        }
    }
    let ended: Vec<Watch> = gone
        .iter()
        .filter_map(|name| registry.watches.remove(name))
        .collect();
    drop(registry);
    if ended.is_empty() && renewed.is_empty() {
        return;
    }
    let now = shared.now();
    let mut state = shared.write();
    for watch in ended {
        state.unwatch(&watch.select.query, now);
    }
    for query in &renewed {
        state.watch(query);
    }
}

/// A view newer than the Watch's, with the entry, generation and position it was taken at.
struct Next {
    view: View,
    entry: (u64, u64),
    position: Position,
}

/// The Watch's next view, `None` while its query is unchanged or not exact, or why the Watch must end.
fn next_view(shared: &Shared, name: &Name, watch: &mut Watch) -> Result<Option<Next>, Error> {
    refresh_select(shared, name, watch)?;
    let (tables, entry, position) = {
        let state = shared.read();
        // A watched entry neither expires nor is evicted, and a restart loads it again before serving, so a missing one was refused or stuck.
        let Some((id, entry)) = state
            .entry_of(&watch.select.query)
            .and_then(|id| Some((id, state.entries.get(&id)?)))
        else {
            let reason = state
                .refused(&watch.select.query, shared.config.refusal_ttl)
                .map_or_else(
                    || "memory no longer keeps the query".to_owned(),
                    |r| r.to_string(),
                );
            return Err(Error::Unavailable(reason));
        };
        let current = (id, entry.generation);
        if !matches!(entry.fill, Fill::Ready) || watch.entry == Some(current) {
            return Ok(None);
        }
        (
            state.tables_of(entry, &watch.select),
            current,
            state.position,
        )
    };
    // Between engines there is no catalog; the Watch waits for the next one.
    let Some(catalog) = shared.catalog() else {
        return Ok(None);
    };
    let tables_of = table_list(&watch.select, &catalog)?;
    let view = build(shared, &watch.select, &watch.rule, &tables_of, tables)
        .map_err(Error::Unavailable)?;
    if view.columns != watch.view.columns {
        return Err(Error::SchemaChanged(format!(
            "the columns of `{}` changed",
            name.0
        )));
    }
    Ok(Some(Next {
        view,
        entry,
        position,
    }))
}

/// Parses the Watch's statement again when the engine serves a new catalog, ending the Watch if it no longer parses.
fn refresh_select(shared: &Shared, name: &Name, watch: &mut Watch) -> Result<(), Error> {
    let Some(catalog) = shared.catalog() else {
        return Ok(());
    };
    let version = CatalogVersion::of(&catalog);
    if version == watch.version {
        return Ok(());
    }
    let select = shared
        .parsed
        .get_or_parse(&name.0, &name.1, &version, &catalog)
        .map_err(|reason| Error::SchemaChanged(reason.to_string()))?;
    let tables = table_list(&select, &catalog)?;
    watch.rule = KeyRule::of(&select, &tables);
    watch.select = select;
    watch.version = version;
    Ok(())
}

/// Sends the changes from the Watch's view to `next` to every subscriber.
fn publish(watch: &mut Watch, next: Next) {
    assert!(
        next.position >= watch.position || watch.resync,
        "views move forward"
    );
    let changes = watch.view.diff(&next.view, next.position);
    if !changes.is_empty() {
        for subscriber in watch.subscribers.iter().filter_map(Weak::upgrade) {
            let mut inbox = subscriber.inbox();
            for (key, net) in &changes {
                inbox.pending.add(key.clone(), net.clone());
            }
            inbox.to = next.position.max(inbox.to);
            inbox.txns += 1;
            inbox.resync |= watch.resync;
            drop(inbox);
            subscriber.wake.notify_one();
        }
    }
    watch.view = Arc::new(next.view);
    watch.entry = Some(next.entry);
    watch.position = next.position;
    watch.resync = false;
}

/// The tables of `select`'s `FROM`, in its order, from `catalog`.
fn table_list<'c>(
    select: &Select,
    catalog: &'c crate::model::Catalog,
) -> Result<Vec<&'c DbTable>, Error> {
    select
        .nodes
        .iter()
        .map(|node| {
            catalog
                .table(node.table.as_str())
                .ok_or_else(|| Error::SchemaChanged(format!("the table {} is gone", node.table)))
        })
        .collect()
}

/// The view of `select` over the held rows `tables`, as a read of it would answer.
fn build(
    shared: &Shared,
    select: &Select,
    rule: &KeyRule,
    table_list: &[&DbTable],
    tables: Tables,
) -> Result<View, String> {
    let config = &shared.config;
    let max_bytes = config.max_entry_bytes.min(config.max_bytes);
    let ordered = compose::compose(
        tables,
        select,
        table_list,
        max_bytes,
        config.max_rows_per_query,
    )
    .map_err(|error| error.to_string())?;
    if select.projection == Projection::CountStar {
        let count = i64::try_from(ordered.len()).map_err(|_| "the count is out of range")?;
        let projected = rows::project_count(count);
        let (columns, all) = projected.parts();
        return View::new(columns, all, 0..1, vec![super::key::Key::constant()]);
    }
    let projected =
        rows::project(&ordered, select, table_list, max_bytes).map_err(|r| r.to_string())?;
    let (columns, all) = projected.parts();
    let window = compose::window(all.len(), select);
    let keys = ordered
        .get(window.clone())
        .unwrap_or_default()
        .iter()
        .map(|joined| rule.key_of(joined, table_list))
        .collect::<Result<Vec<_>, _>>()?;
    View::new(columns, all, window, keys)
}

/// Subscribes to the Watch of `sql` with `binds`, making it from the query's exact rows when there is none; `Filling` while they are not exact.
pub(crate) fn subscribe(
    shared: &Shared,
    sql: &str,
    binds: &[Bind],
    select: &Arc<Select>,
    version: &CatalogVersion,
    table_list: &[&DbTable],
) -> Result<Arc<Subscriber>, Refusal> {
    let name: Name = (sql.into(), binds.into());
    if let Some(subscriber) = join(shared, &name)? {
        return Ok(subscriber);
    }
    let (tables, entry) = {
        let state = shared.read();
        let id = state.entry_of(&select.query).ok_or(Refusal::Filling)?;
        let entry = state.entries.get(&id).ok_or(Refusal::Filling)?;
        if !matches!(entry.fill, Fill::Ready) {
            return Err(Refusal::Filling);
        }
        (state.tables_of(entry, select), (id, entry.generation))
    };
    let rule = KeyRule::of(select, table_list);
    let view =
        Arc::new(build(shared, select, &rule, table_list, tables).map_err(Refusal::Unavailable)?);
    let mut registry = shared.watches();
    if registry.closed {
        return Err(Refusal::NotReady("Streamgres has stopped".into()));
    }
    if registry.watches.len() >= WATCHES_MAX && !registry.watches.contains_key(&name) {
        return Err(Refusal::Unavailable(format!(
            "more than {WATCHES_MAX} queries are watched"
        )));
    }
    if registry.watches.contains_key(&name) {
        drop(registry);
        return join(shared, &name)?.ok_or(Refusal::Filling);
    }
    let position = {
        let mut state = shared.write();
        let id = state.entry_of(&select.query);
        // The view is exact at the current position only while its rows are unchanged and not held back.
        let unchanged = id == Some(entry.0)
            && state.entries.get(&entry.0).is_some_and(|current| {
                current.generation == entry.1 && matches!(current.fill, Fill::Ready)
            });
        if !unchanged {
            return Err(Refusal::Filling);
        }
        state.watch(&select.query);
        state.position
    };
    let subscriber = Subscriber::new(view.clone(), position);
    registry.watches.insert(
        name,
        Watch {
            select: select.clone(),
            version: version.clone(),
            rule,
            view,
            entry: Some(entry),
            position,
            resync: false,
            subscribers: vec![Arc::downgrade(&subscriber)],
        },
    );
    drop(registry);
    Ok(subscriber)
}

/// A new subscriber of the Watch `name` when it exists, starting from the Watch's view.
fn join(shared: &Shared, name: &Name) -> Result<Option<Arc<Subscriber>>, Refusal> {
    let mut registry = shared.watches();
    if registry.closed {
        return Err(Refusal::NotReady("Streamgres has stopped".into()));
    }
    let Some(watch) = registry.watches.get_mut(name) else {
        return Ok(None);
    };
    watch
        .subscribers
        .retain(|subscriber| subscriber.strong_count() > 0);
    if watch.subscribers.len() >= SUBSCRIBERS_MAX {
        return Err(Refusal::Unavailable(format!(
            "the query has more than {SUBSCRIBERS_MAX} subscribers"
        )));
    }
    let subscriber = Subscriber::new(watch.view.clone(), watch.position);
    watch.subscribers.push(Arc::downgrade(&subscriber));
    Ok(Some(subscriber))
}
