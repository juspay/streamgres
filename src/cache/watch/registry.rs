//! The Watches the cache keeps, one per statement and binds, each with its last exact view and its subscribers.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use super::event::{self, Delivery, Event};
use super::key::{Key, KeyRule};
use super::merge::{Net, Pending};
use super::status::{SubscriptionKind, SubscriptionState, SubscriptionStatus, WatchStatus};
use super::view::{Shape, View};
use crate::cache::rows::{self, CachedColumn};
use crate::cache::state::{Fill, Shared};
use crate::cache::{Bind, CatalogVersion, Error, Refusal, Ttl};
use crate::compose::{self, Tables};
use crate::model::{DbTable, MultiTableReadQuery, Position};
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
    /// Since when, and when last, the Watch registered its query again after the engine dropped it without a lasting refusal.
    renewing: Option<(Instant, Instant)>,
    subscribers: Vec<Weak<Subscriber>>,
}

/// The least time between two registrations of a dropped query, so a passing failure is not retried at every step.
const RENEW_EVERY: Duration = Duration::from_millis(100);

/// One subscriber's changes not taken yet, shared between the engine thread and its stream.
pub(crate) struct Subscriber {
    state: Mutex<Inbox>,
    pub(crate) wake: tokio::sync::Notify,
}

/// What a subscriber has not taken yet, and what it has done for `status()`.
struct Inbox {
    snapshot: Option<(Arc<View>, Position)>,
    pending: Pending,
    columns: Arc<[CachedColumn]>,
    /// The position of the last event taken, which the next continues from.
    from: Position,
    to: Position,
    txns: u64,
    resync: bool,
    /// When the oldest pending change arrived.
    oldest: Option<Instant>,
    /// Why the subscription ended, `Some(None)` for a clean end such as a shutdown.
    ended: Option<Option<Error>>,
    name: Arc<str>,
    kind: SubscriptionKind,
    merged_events: u64,
    errors: u64,
    handler_time: Duration,
}

/// What a subscriber's stream takes next.
pub(crate) enum Taken {
    Event(Result<Event, String>),
    Ended(Option<Error>),
    Nothing,
}

impl Subscriber {
    fn new(view: Arc<View>, at: Position, name: Arc<str>) -> Arc<Subscriber> {
        Arc::new(Subscriber {
            state: Mutex::new(Inbox {
                columns: view.columns.clone(),
                snapshot: Some((view, at)),
                pending: Pending::default(),
                from: at,
                to: at,
                txns: 0,
                resync: false,
                oldest: None,
                ended: None,
                name,
                kind: SubscriptionKind::Stream,
                merged_events: 0,
                errors: 0,
                handler_time: Duration::ZERO,
            }),
            wake: tokio::sync::Notify::new(),
        })
    }

    /// The label given with `name()`, or the call site.
    pub(crate) fn label(&self) -> Arc<str> {
        self.inbox().name.clone()
    }

    /// Marks the subscription as run by a listener rather than owned as a stream.
    pub(crate) fn run_by_listener(&self) {
        self.inbox().kind = SubscriptionKind::Listener;
    }

    /// Counts one event a listener's handler took `spent` on, and whether it returned `Err`.
    pub(crate) fn handled(&self, spent: Duration, failed: bool) {
        let mut inbox = self.inbox();
        inbox.handler_time = inbox.handler_time.saturating_add(spent);
        inbox.errors += u64::from(failed);
    }

    /// What the subscription has done and holds, in `state`.
    pub(crate) fn status(&self, state: SubscriptionState) -> SubscriptionStatus {
        let inbox = self.inbox();
        SubscriptionStatus {
            name: inbox.name.to_string(),
            kind: inbox.kind,
            state,
            position: super::Position::of(inbox.from),
            pending_changes: inbox.pending.len(),
            pending_commits: inbox.txns,
            oldest_pending: inbox.oldest.map(|since| since.elapsed()),
            merged_events: inbox.merged_events,
            errors: inbox.errors,
            handler_time: inbox.handler_time,
        }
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
            assert!(
                inbox.txns > 0,
                "pending changes come from at least one commit"
            );
            let delivery = Delivery {
                from: inbox.from,
                to: inbox.to,
                txns: inbox.txns,
                resync: inbox.resync,
                columns: inbox.columns.clone(),
                changes: inbox.pending.take(),
            };
            inbox.merged_events += u64::from(inbox.txns > 1);
            inbox.from = inbox.to;
            inbox.txns = 0;
            inbox.resync = false;
            inbox.oldest = None;
            delivery
        };
        Taken::Event(event::changes(delivery))
    }

    /// Ends the subscription after what it has pending, with `error` if it failed.
    fn end(&self, error: Option<Error>) {
        self.inbox().ended.get_or_insert(error);
        self.wake.notify_one();
    }

    /// Ends the subscription now, dropping what it has pending: Streamgres stops, or its stream failed.
    pub(crate) fn close(&self) {
        let mut inbox = self.inbox();
        inbox.snapshot = None;
        let _ = inbox.pending.take();
        inbox.txns = 0;
        inbox.ended.get_or_insert(None);
        drop(inbox);
        self.wake.notify_one();
    }
}

impl Registry {
    /// Ends every subscription, as the cache stops.
    pub(crate) fn close(&mut self) {
        self.closed = true;
        for watch in self.watches.values() {
            for subscriber in watch.subscribers.iter().filter_map(Weak::upgrade) {
                subscriber.close();
            }
        }
        self.watches.clear();
    }

    /// What the Watches weigh together.
    fn bytes(&self) -> usize {
        self.watches
            .values()
            .map(|watch| watch.view.bytes())
            .fold(0, usize::saturating_add)
    }

    /// Each Watch and its live subscriptions.
    pub(crate) fn status(&self) -> Vec<WatchStatus> {
        self.watches
            .iter()
            .map(|(name, watch)| WatchStatus {
                sql: name.0.to_string(),
                position: super::Position::of(watch.position),
                rows: watch.view.len(),
                memory_bytes: watch.view.bytes(),
                subscriptions: watch
                    .subscribers
                    .iter()
                    .filter_map(Weak::upgrade)
                    .map(|subscriber| subscriber.status(SubscriptionState::Running))
                    .collect(),
            })
            .collect()
    }

    /// Marks every Watch to be loaded again on the engine that just started.
    pub(crate) fn restarted(&mut self) {
        for watch in self.watches.values_mut() {
            watch.entry = None;
            watch.resync = true;
            // A drop on the engine before says nothing about how long this one has failed to keep the query.
            watch.renewing = None;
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
    let mut published = false;
    for (name, watch) in &mut registry.watches {
        watch.subscribers.retain(live);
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
                published = true;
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
    if ended.is_empty() && renewed.is_empty() && !published {
        return;
    }
    // The registry stays locked, so no Watch of an ended one's query is added between the look and the release.
    release(shared, &registry, &ended, &renewed);
    drop(registry);
}

/// Lets go of the queries of `ended` Watches that no other Watch reads, and holds on to the `renewed` ones.
fn release(shared: &Shared, registry: &Registry, ended: &[Watch], renewed: &[MultiTableReadQuery]) {
    // Statements that differ only in what they return share one query, so an ended Watch may leave others on it.
    let still: HashSet<&MultiTableReadQuery> = if ended.is_empty() {
        HashSet::new()
    } else {
        let watches = registry.watches.values();
        watches.map(|watch| &watch.select.query).collect()
    };
    let now = shared.now();
    let mut state = shared.write();
    state.set_watched_bytes(registry.bytes());
    for watch in ended {
        if !still.contains(&watch.select.query) {
            state.unwatch(&watch.select.query, now);
        }
    }
    for query in renewed {
        state.watch(query);
    }
}

/// Whether a subscriber still takes events: its stream is held and has not ended.
fn live(subscriber: &Weak<Subscriber>) -> bool {
    subscriber
        .upgrade()
        .is_some_and(|subscriber| subscriber.inbox().ended.is_none())
}

/// A view newer than the Watch's, with the entry, generation and position it was taken at.
struct Next {
    view: View,
    changes: Vec<(Key, Net)>,
    entry: (u64, u64),
    position: Position,
}

/// The Watch's next view, `None` while its query is unchanged or not exact, or why the Watch must end.
fn next_view(shared: &Shared, name: &Name, watch: &mut Watch) -> Result<Option<Next>, Error> {
    refresh_select(shared, name, watch)?;
    let (tables, entry, position) = {
        let state = shared.read();
        // A watched entry neither expires nor is evicted, so a missing one was refused, stuck, or dropped for a passing reason.
        let Some((id, entry)) = state
            .entry_of(&watch.select.query)
            .and_then(|id| Some((id, state.entries.get(&id)?)))
        else {
            let refused = state.refused(&watch.select.query, shared.config.refusal_ttl);
            drop(state);
            return renew(shared, name, watch, refused).map(|()| None);
        };
        let current = (id, entry.generation);
        // A restarted engine starts behind the last view until its feed passes it, and no event may go back.
        if !matches!(entry.fill, Fill::Ready)
            || watch.entry == Some(current)
            || state.position < watch.position
        {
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
    let (view, changes) =
        build(shared, watch, &tables_of, tables, position).map_err(|error| match error {
            Built::Columns => Error::SchemaChanged(format!("the columns of `{}` changed", name.0)),
            Built::Failed(reason) => Error::Unavailable(reason),
        })?;
    Ok(Some(Next {
        view,
        changes,
        entry,
        position,
    }))
}

/// Registers the Watch's query again after the engine dropped it without a lasting refusal, as a read would on its next try; ends the Watch on a lasting refusal, or once it has tried for as long as a load may be stuck.
fn renew(
    shared: &Shared,
    name: &Name,
    watch: &mut Watch,
    refused: Option<Arc<str>>,
) -> Result<(), Error> {
    if let Some(reason) = refused {
        return Err(Error::Unavailable(reason.to_string()));
    }
    let now = Instant::now();
    let (since, last) = *watch.renewing.get_or_insert((now, now - RENEW_EVERY));
    if now.duration_since(since) > shared.config.stuck_after {
        return Err(Error::Unavailable(format!(
            "memory could not keep the query for {:?}",
            shared.config.stuck_after
        )));
    }
    if now.duration_since(last) < RENEW_EVERY {
        return Ok(());
    }
    watch.renewing = Some((since, now));
    match crate::cache::keep(
        shared,
        &watch.select,
        Ttl::Immediate,
        &name.0,
        &name.1,
        true,
    ) {
        // A busy or restarting engine is tried again later, like any passing failure.
        Ok(()) | Err(Refusal::NotReady(_) | Refusal::Filling) => Ok(()),
        Err(refusal) => Err(Error::Unavailable(refusal.to_string())),
    }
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
    assert!(next.position >= watch.position, "views move forward");
    let changes = next.changes;
    if !changes.is_empty() {
        for subscriber in watch.subscribers.iter().filter_map(Weak::upgrade) {
            let mut inbox = subscriber.inbox();
            if inbox.ended.is_some() {
                continue;
            }
            assert!(
                inbox.to <= next.position,
                "a subscriber is never ahead of its Watch"
            );
            for (key, net) in &changes {
                inbox.pending.add(key.clone(), net.clone());
            }
            inbox.to = next.position;
            inbox.txns += 1;
            inbox.resync |= watch.resync;
            // Changes that cancelled out leave nothing pending, so nothing is waiting.
            inbox.oldest = match inbox.pending.is_empty() {
                true => None,
                false => inbox.oldest.or_else(|| Some(Instant::now())),
            };
            drop(inbox);
            subscriber.wake.notify_one();
        }
    }
    watch.view = Arc::new(next.view);
    watch.entry = Some(next.entry);
    watch.position = next.position;
    watch.resync = false;
    watch.renewing = None;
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

/// Why a Watch's next view could not be built.
enum Built {
    /// The statement now returns other columns, which no change from the last view describes.
    Columns,
    Failed(String),
}

/// The view of `watch`'s statement over the held rows `tables` at `at`, as a read of it would answer, and the changes from the Watch's view to it.
fn build(
    shared: &Shared,
    watch: &Watch,
    table_list: &[&DbTable],
    tables: Tables,
    at: Position,
) -> Result<(View, Vec<(Key, Net)>), Built> {
    let select = &watch.select;
    let config = &shared.config;
    let max_bytes = config.max_entry_bytes.min(config.max_bytes);
    let joined = compose::join(
        tables,
        select,
        table_list.len(),
        max_bytes,
        config.max_rows_per_query,
    )
    .map_err(|error| Built::Failed(error.to_string()))?;
    if select.projection == Projection::CountStar {
        let count = i64::try_from(joined.len())
            .map_err(|_| Built::Failed("the count is out of range".to_owned()))?;
        let (columns, all) = rows::project_count(count).parts();
        same_columns(watch, &columns)?;
        let values = all.first().cloned().expect("a count has one row");
        return watch
            .view
            .counted(columns, values, compose::window(1, select), at)
            .map_err(Built::Failed);
    }
    let (projected, columns) = rows::projected_columns(select, table_list)
        .map_err(|refusal| Built::Failed(refusal.to_string()))?;
    let columns: Arc<[CachedColumn]> = columns.into();
    same_columns(watch, &columns)?;
    let shape = Shape {
        columns,
        select,
        projected: &projected,
        rule: &watch.rule,
        tables: table_list,
        max_bytes,
    };
    watch.view.next(&shape, joined, at).map_err(Built::Failed)
}

/// Refuses `columns` when the Watch's view, if it has any rows or columns, returned others.
fn same_columns(watch: &Watch, columns: &Arc<[CachedColumn]>) -> Result<(), Built> {
    if watch.view.columns.is_empty() || watch.view.columns == *columns {
        Ok(())
    } else {
        Err(Built::Columns)
    }
}

/// Subscribes to the Watch of `sql` with `binds` under `label`, making it from the query's exact rows when there is none; `Filling` while they are not exact.
pub(crate) fn subscribe(
    shared: &Shared,
    sql: &str,
    binds: &[Bind],
    select: &Arc<Select>,
    version: &CatalogVersion,
    table_list: &[&DbTable],
    label: &Arc<str>,
) -> Result<Arc<Subscriber>, Refusal> {
    let name: Name = (sql.into(), binds.into());
    if let Some(subscriber) = join(shared, &name, label)? {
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
    let mut watch = Watch {
        select: select.clone(),
        version: version.clone(),
        rule: KeyRule::of(select, table_list),
        view: Arc::new(View::empty()),
        entry: Some(entry),
        position: crate::model::Position(0),
        resync: false,
        renewing: None,
        subscribers: Vec::new(),
    };
    let (view, _) = build(
        shared,
        &watch,
        table_list,
        tables,
        crate::model::Position(0),
    )
    .map_err(|error| match error {
        Built::Columns => Refusal::Filling,
        Built::Failed(reason) => Refusal::Unavailable(reason),
    })?;
    watch.view = Arc::new(view);
    install(shared, name, watch, label)
}

/// Adds `watch` with its first subscriber, while its view is still exact; another caller may have added the same Watch first.
fn install(
    shared: &Shared,
    name: Name,
    mut watch: Watch,
    label: &Arc<str>,
) -> Result<Arc<Subscriber>, Refusal> {
    assert!(
        watch.subscribers.is_empty(),
        "a new Watch has no subscribers"
    );
    let (id, generation) = watch.entry.expect("a new Watch was taken from an entry");
    let mut registry = shared.watches();
    if registry.closed {
        return Err(Refusal::NotReady("Streamgres has stopped".into()));
    }
    if registry.watches.contains_key(&name) {
        drop(registry);
        return join(shared, &name, label)?.ok_or(Refusal::Filling);
    }
    if registry.watches.len() >= WATCHES_MAX {
        return Err(Refusal::Unavailable(format!(
            "more than {WATCHES_MAX} queries are watched"
        )));
    }
    let mut state = shared.write();
    // The view is exact at the current position only while its rows are unchanged and not held back.
    let unchanged = state.entry_of(&watch.select.query) == Some(id)
        && state.entries.get(&id).is_some_and(|current| {
            current.generation == generation && matches!(current.fill, Fill::Ready)
        });
    if !unchanged {
        return Err(Refusal::Filling);
    }
    state.watch(&watch.select.query);
    watch.position = state.position;
    let subscriber = Subscriber::new(watch.view.clone(), watch.position, label.clone());
    watch.subscribers.push(Arc::downgrade(&subscriber));
    registry.watches.insert(name, watch);
    state.set_watched_bytes(registry.bytes());
    assert!(registry.watches.len() <= WATCHES_MAX);
    Ok(subscriber)
}

/// A new subscriber of the Watch `name` under `label` when it exists, starting from the Watch's view.
fn join(
    shared: &Shared,
    name: &Name,
    label: &Arc<str>,
) -> Result<Option<Arc<Subscriber>>, Refusal> {
    let mut registry = shared.watches();
    if registry.closed {
        return Err(Refusal::NotReady("Streamgres has stopped".into()));
    }
    let Some(watch) = registry.watches.get_mut(name) else {
        return Ok(None);
    };
    watch.subscribers.retain(live);
    if watch.subscribers.len() >= SUBSCRIBERS_MAX {
        return Err(Refusal::Unavailable(format!(
            "the query has more than {SUBSCRIBERS_MAX} subscribers"
        )));
    }
    let subscriber = Subscriber::new(watch.view.clone(), watch.position, label.clone());
    watch.subscribers.push(Arc::downgrade(&subscriber));
    assert!(watch.subscribers.len() <= SUBSCRIBERS_MAX);
    Ok(Some(subscriber))
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
