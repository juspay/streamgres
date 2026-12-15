//! Decides which side of every inner join edge drives it, from row sizes, before the query registers.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::task::spawn_local;

use super::service::{Command, Notice};
use super::storage::{Storage, StorageError};
use crate::model::{
    ColumnName, ComparisonOperator, Condition, Driver, Join, MultiTableReadQuery,
    SingleTableReadQuery, Value,
};

/// How long a plan is remembered before its tables are sized again.
pub const PLAN_TTL: Duration = Duration::from_secs(600);

/// How many plans are remembered at most.
pub const PLAN_CAPACITY: usize = 10_000;

/// One node of the tree being planned, with its sizes once they are answered.
struct PlanNode {
    /// The join positions from the root to this node.
    path: Vec<usize>,
    query: SingleTableReadQuery,
    /// Whether an outer edge drives this node, so it is never sized or compared.
    driven: bool,
    /// Rows of its own filter, with its `EXISTS` leaves taken as true.
    alone: Option<u64>,
    /// Rows left once its inner subs answer its `EXISTS` leaves.
    narrowed: Option<u64>,
}

/// One edge of the tree being planned.
struct PlanEdge {
    parent: usize,
    child: usize,
    /// The position of this edge among its parent's joins.
    position: usize,
    column: ColumnName,
    driver: Driver,
    is_inner: bool,
    /// Its index among the parent's inner edges, which an `EXISTS` leaf names it by.
    inner_index: Option<usize>,
}

/// One size the planner wants: of node `node`, alone or narrowed, counted no further than `cap`.
pub struct Count {
    pub node: usize,
    pub narrowed: bool,
    pub query: MultiTableReadQuery,
    pub cap: u64,
}

/// A node's best plan: the inner edges whose subs drive it, and the rows its subtree then holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Plan {
    drivers: Vec<usize>,
    hold: Option<u64>,
}

/// Whether a node is compared with its inner subs or is already narrowed from above.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Compare,
    Driven,
}

/// The planner for one query: it asks for sizes, takes the answers and decides, doing no I/O itself.
pub struct Planner {
    query: MultiTableReadQuery,
    limit: u64,
    nodes: Vec<PlanNode>,
    edges: Vec<PlanEdge>,
    counted: Vec<usize>,
}

impl Planner {
    /// A planner for `query` where no node read whole may hold more than `limit` rows.
    pub fn new(query: MultiTableReadQuery, limit: u64) -> Self {
        let mut nodes = Vec::new();
        let mut edges = Vec::new();
        flatten(&query, Vec::new(), None, &mut nodes, &mut edges);
        let mut planner = Planner {
            query,
            limit,
            nodes,
            edges,
            counted: Vec::new(),
        };
        if !planner.query.joins.is_empty() {
            let mut counted = Vec::new();
            planner.count_below(0, Mode::Compare, &mut counted);
            planner.counted = counted;
        }
        planner
    }

    /// The edges under node `index`, in join order.
    fn edges_of(&self, index: usize) -> impl Iterator<Item = (usize, &PlanEdge)> + '_ {
        self.edges
            .iter()
            .enumerate()
            .filter(move |(_, edge)| edge.parent == index)
    }

    /// The inner edges under node `index`, in join order.
    fn inner_of(&self, index: usize) -> Vec<usize> {
        self.edges_of(index)
            .filter(|(_, edge)| edge.is_inner)
            .map(|(edge, _)| edge)
            .collect()
    }

    /// The mode of node `index` given its parent's, since a node an outer edge drives is always narrowed.
    fn mode_of(&self, index: usize, handed: Mode) -> Mode {
        if self.nodes[index].driven {
            Mode::Driven
        } else {
            handed
        }
    }

    /// The mode of the child of `edge`, where a driving sub and a RIGHT child are compared and the rest driven.
    fn mode_below(&self, edge: usize, drivers: &[usize]) -> Mode {
        let e = &self.edges[edge];
        if drivers.contains(&edge) || (!e.is_inner && e.driver == Driver::Sub) {
            Mode::Compare
        } else {
            Mode::Driven
        }
    }

    /// Collects into `out` every node under `index` that a comparison may need sized.
    fn count_below(&self, index: usize, mode: Mode, out: &mut Vec<usize>) {
        let mode = self.mode_of(index, mode);
        if mode == Mode::Compare {
            out.push(index);
        }
        let children: Vec<usize> = self.edges_of(index).map(|(edge, _)| edge).collect();
        for edge in children {
            let below = match mode {
                Mode::Compare if self.edges[edge].is_inner => Mode::Compare,
                _ => self.mode_below(edge, &[]),
            };
            self.count_below(self.edges[edge].child, below, out);
        }
    }

    /// Every size the planner wants, each capped at the limit plus one and taken without a `LIMIT`.
    pub fn counts(&self) -> Vec<Count> {
        let cap = self.limit + 1;
        let mut out = Vec::new();
        for &index in &self.counted {
            let node = &self.nodes[index];
            let main = SingleTableReadQuery {
                limit: u32::MAX,
                ..node.query.clone()
            };
            let alone = main.filter.assuming_true(&|leaf| {
                leaf.comparison_operator == ComparisonOperator::Exists
            });
            out.push(Count {
                node: index,
                narrowed: false,
                query: MultiTableReadQuery::single(SingleTableReadQuery {
                    filter: alone,
                    ..main.clone()
                }),
                cap,
            });
            if let Some(subtree) = self.query.node_at(&node.path)
                && subtree.joins.iter().any(|join| join.is_inner)
            {
                out.push(Count {
                    node: index,
                    narrowed: true,
                    query: MultiTableReadQuery::new(main, subtree.joins.clone()),
                    cap,
                });
            }
        }
        out
    }

    /// The table of node `index`.
    pub fn table_of(&self, index: usize) -> &str {
        self.nodes[index].query.table.as_str()
    }

    /// Takes the answer to one size: `rows` of node `index`, narrowed or alone.
    pub fn answer(&mut self, index: usize, narrowed: bool, rows: u64) {
        assert!(index < self.nodes.len(), "an answer for a node the tree lacks");
        let node = &mut self.nodes[index];
        if narrowed {
            node.narrowed = Some(rows);
        } else {
            node.alone = Some(rows);
        }
    }

    /// The sizes as answered, one `table alone/narrowed` per node, for the log.
    pub fn report(&self) -> String {
        let limit = self.limit;
        let shown = |count: Option<u64>| match count {
            Some(count) if count > limit => format!(">{limit}"),
            Some(count) => count.to_string(),
            None => "?".to_owned(),
        };
        self.counted
            .iter()
            .map(|&index| {
                let node = &self.nodes[index];
                match node.narrowed {
                    Some(_) => format!(
                        "{} {}/{}",
                        node.query.table,
                        shown(node.alone),
                        shown(node.narrowed)
                    ),
                    None => format!("{} {}", node.query.table, shown(node.alone)),
                }
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// The query with every inner edge's driver decided, or why no plan stays within the limit.
    pub fn decide(mut self) -> Result<MultiTableReadQuery, String> {
        if self.counted.is_empty() {
            return Ok(self.query);
        }
        let plans = self.plans();
        let mut drivers: Vec<Option<Driver>> = vec![None; self.edges.len()];
        let mut over: Vec<usize> = Vec::new();
        self.decide_node(0, Mode::Compare, &plans, &mut drivers, &mut over);
        if !over.is_empty() {
            return Err(self.refusal(&over));
        }
        let decisions: Vec<(Vec<usize>, usize, Driver)> = self
            .edges
            .iter()
            .enumerate()
            .filter_map(|(index, edge)| {
                drivers[index]
                    .map(|driver| (self.nodes[edge.parent].path.clone(), edge.position, driver))
            })
            .collect();
        for (path, position, driver) in decisions {
            let join = join_at(&mut self.query, &path, position);
            join.expect("a decided edge is in the tree").driver = driver;
        }
        Ok(self.query)
    }

    /// Every sized node's plan, subs before parents since a sub's index is past its parent's.
    fn plans(&self) -> Vec<Plan> {
        let mut plans = vec![Plan::default(); self.nodes.len()];
        for index in (0..self.nodes.len()).rev() {
            if self.counted.contains(&index) {
                plans[index] = self.plan_of(index, &plans);
            }
        }
        plans
    }

    /// The plan of node `index`: read whole or driven by its subs, whichever holds fewer rows.
    fn plan_of(&self, index: usize, plans: &[Plan]) -> Plan {
        let node = &self.nodes[index];
        let paged = node.query.limit != u32::MAX;
        let alone = node.alone.filter(|&count| count <= self.limit);
        let whole = Plan {
            drivers: Vec::new(),
            hold: alone,
        };
        let inner = self.inner_of(index);
        if inner.is_empty() {
            return whole;
        }
        // A page holds its window at most, so its narrowed size counts no higher than its limit.
        let narrowed = if paged {
            Some(
                node.narrowed
                    .unwrap_or(u64::MAX)
                    .min(u64::from(node.query.limit)),
            )
        } else {
            node.narrowed.filter(|&count| count <= self.limit)
        };
        let Some(narrowed) = narrowed else {
            return whole;
        };
        let Some(driven) = self.drivers_of(&inner, paged, narrowed, plans) else {
            return whole;
        };
        match alone.map(|alone| driven.hold.cmp(&Some(alone))) {
            None | Some(Ordering::Less) => driven,
            // A tie reads the node whole, except a page, which is never read whole.
            Some(Ordering::Equal) if paged => driven,
            Some(_) => whole,
        }
    }

    /// The subs of a node's `inner` edges that drive it once narrowed to `narrowed`, if any can.
    fn drivers_of(
        &self,
        inner: &[usize],
        paged: bool,
        narrowed: u64,
        plans: &[Plan],
    ) -> Option<Plan> {
        let mut hold = narrowed;
        let mut drivers = Vec::new();
        let mut required: Vec<(u64, usize)> = Vec::new();
        for &edge in inner {
            let bounded = plans[self.edges[edge].child].hold;
            match (self.requires(edge), bounded) {
                // A sub under an `OR` narrows the node only if it drives, so an unbounded one leaves it whole.
                (false, None) => return None,
                (false, Some(cost)) => {
                    drivers.push(edge);
                    hold += cost;
                }
                (true, Some(cost)) if paged => {
                    drivers.push(edge);
                    hold += cost;
                }
                (true, Some(cost)) => required.push((cost, edge)),
                (true, None) => {}
            }
        }
        required.sort_unstable();
        for &(cost, edge) in &required {
            if cost <= hold {
                drivers.push(edge);
                hold += cost;
            }
        }
        if drivers.is_empty() {
            let &(cost, edge) = required.first()?;
            drivers.push(edge);
            hold += cost;
        }
        Some(Plan {
            drivers,
            hold: Some(hold),
        })
    }

    /// Whether the parent's filter requires inner `edge`, which an edge named only under an `OR` is not.
    fn requires(&self, edge: usize) -> bool {
        let e = &self.edges[edge];
        let filter = &self.nodes[e.parent].query.filter;
        let Some(index) = e.inner_index else {
            return true;
        };
        let index = i64::try_from(index).expect("an inner index fits an i64");
        let leaf = Condition::new(
            e.column.clone(),
            ComparisonOperator::Exists,
            Value::Int(index),
        );
        !filter.contains(&leaf) || filter.requires(&leaf)
    }

    /// Decides node `index` and every node below it, putting unbounded nodes into `over`.
    fn decide_node(
        &self,
        index: usize,
        mode: Mode,
        plans: &[Plan],
        drivers: &mut [Option<Driver>],
        over: &mut Vec<usize>,
    ) {
        let mode = self.mode_of(index, mode);
        let inner = self.inner_of(index);
        let chosen: &[usize] = match mode {
            Mode::Driven => &[],
            Mode::Compare => &plans[index].drivers,
        };
        // A node with no bounded plan is refused unless a page bounds it.
        if mode == Mode::Compare
            && plans[index].hold.is_none()
            && self.nodes[index].query.limit == u32::MAX
        {
            over.push(index);
            over.extend(
                inner
                    .iter()
                    .map(|&edge| self.edges[edge].child)
                    .filter(|&child| plans[child].hold.is_none()),
            );
        }
        for &edge in &inner {
            drivers[edge] = Some(if chosen.contains(&edge) {
                Driver::Sub
            } else {
                Driver::Main
            });
        }
        let children: Vec<usize> = self.edges_of(index).map(|(edge, _)| edge).collect();
        for edge in children {
            let below = self.mode_below(edge, chosen);
            self.decide_node(self.edges[edge].child, below, plans, drivers, over);
        }
    }

    /// The refusal naming every node that came out over the limit.
    fn refusal(&self, over: &[usize]) -> String {
        let limit = self.limit;
        let named: Vec<String> = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(index, node)| {
                over.contains(index) && node.alone.is_some_and(|count| count > limit)
            })
            .map(|(_, node)| format!("{} holds more than {limit}", node.query.table))
            .collect();
        format!(
            "the query would read more than {limit} rows into memory ({})",
            named.join(", ")
        )
    }
}

/// Whether some page of `query` drives an inner edge, so the engine keeps it to the rows the edge admits.
pub fn page_drives(query: &MultiTableReadQuery) -> bool {
    let paged = query.main_table.limit != u32::MAX;
    query.joins.iter().any(|join| {
        (paged && join.is_inner && join.driver == Driver::Main) || page_drives(&join.sub)
    })
}

/// Flattens the subtree `query` at `path` into `nodes` and `edges`, returning its node's index.
fn flatten(
    query: &MultiTableReadQuery,
    path: Vec<usize>,
    above: Option<(Driver, bool)>,
    nodes: &mut Vec<PlanNode>,
    edges: &mut Vec<PlanEdge>,
) -> usize {
    let index = nodes.len();
    nodes.push(PlanNode {
        path: path.clone(),
        query: query.main_table.clone(),
        driven: matches!(above, Some((Driver::Main, false))),
        alone: None,
        narrowed: None,
    });
    let mut inner_seen = 0;
    for (position, join) in query.joins.iter().enumerate() {
        let mut child_path = path.clone();
        child_path.push(position);
        let child = flatten(
            &join.sub,
            child_path,
            Some((join.driver, join.is_inner)),
            nodes,
            edges,
        );
        // The parent of a RIGHT child is driven by it.
        if join.driver == Driver::Sub && !join.is_inner {
            nodes[index].driven = true;
        }
        let inner_index = join.is_inner.then_some(inner_seen);
        if join.is_inner {
            inner_seen += 1;
        }
        edges.push(PlanEdge {
            parent: index,
            child,
            position,
            column: join.main_table_column.clone(),
            driver: join.driver,
            is_inner: join.is_inner,
            inner_index,
        });
    }
    index
}

/// The join at `position` under the node at `path`.
fn join_at<'a>(
    query: &'a mut MultiTableReadQuery,
    path: &[usize],
    position: usize,
) -> Option<&'a mut Join> {
    let mut node = query;
    for &step in path {
        node = &mut node.joins.get_mut(step)?.sub;
    }
    node.joins.get_mut(position)
}

/// One remembered outcome.
struct Entry {
    outcome: Result<MultiTableReadQuery, String>,
    at: Instant,
    tick: u64,
}

/// The remembered outcomes and their order of last use.
#[derive(Default)]
struct CacheState {
    entries: HashMap<MultiTableReadQuery, Entry>,
    order: BTreeMap<u64, MultiTableReadQuery>,
    tick: u64,
}

/// Outcomes remembered by the query as parsed, refusals included, the least recently used leaving first.
pub struct PlanCache {
    state: RefCell<CacheState>,
    ttl: Duration,
    capacity: usize,
}

impl PlanCache {
    /// A cache keeping each outcome for `ttl`, at most `capacity` of them.
    pub fn new(ttl: Duration, capacity: usize) -> Self {
        PlanCache {
            state: RefCell::new(CacheState::default()),
            ttl,
            capacity: capacity.max(1),
        }
    }

    /// The outcome remembered for `query`, unless it has expired.
    pub fn get(&self, query: &MultiTableReadQuery) -> Option<Result<MultiTableReadQuery, String>> {
        let mut state = self.state.borrow_mut();
        state.tick += 1;
        let tick = state.tick;
        let entry = state.entries.get_mut(query)?;
        if entry.at.elapsed() > self.ttl {
            return None;
        }
        let old = std::mem::replace(&mut entry.tick, tick);
        let outcome = entry.outcome.clone();
        state.order.remove(&old);
        state.order.insert(tick, query.clone());
        Some(outcome)
    }

    /// Remembers `outcome` for `query`.
    pub fn put(&self, query: MultiTableReadQuery, outcome: Result<MultiTableReadQuery, String>) {
        let mut state = self.state.borrow_mut();
        state.tick += 1;
        let tick = state.tick;
        if let Some(previous) = state.entries.remove(&query) {
            state.order.remove(&previous.tick);
        }
        while state.entries.len() >= self.capacity {
            let Some((_, oldest)) = state.order.pop_first() else {
                break;
            };
            state.entries.remove(&oldest);
        }
        state.order.insert(tick, query.clone());
        let at = Instant::now();
        state.entries.insert(query, Entry { outcome, at, tick });
        assert_eq!(state.entries.len(), state.order.len());
    }

    /// How many outcomes are remembered.
    #[cfg(feature = "internals")]
    pub fn len(&self) -> usize {
        self.state.borrow().entries.len()
    }

    /// Whether nothing is remembered.
    #[cfg(feature = "internals")]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Why a query was not planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unplanned {
    /// Every plan reads more rows than a read may, which holds until the tables change.
    Refused(String),
    /// Sizing the tables failed, which says nothing about the query.
    Failed(String),
}

/// `query` with its drivers decided: remembered from `cache`, or sized on `storage` and then remembered.
pub async fn plan<S: Storage + 'static>(
    query: MultiTableReadQuery,
    limit: u64,
    cache: &PlanCache,
    storage: &Rc<S>,
) -> Result<MultiTableReadQuery, Unplanned> {
    if let Some(outcome) = cache.get(&query) {
        return outcome.map_err(Unplanned::Refused);
    }
    let mut planner = Planner::new(query.clone(), limit);
    let wanted = planner.counts();
    if wanted.is_empty() {
        return Ok(query);
    }
    for (count, size) in wanted.iter().zip(sizes(storage, &wanted).await) {
        match size {
            Ok(rows) => planner.answer(count.node, count.narrowed, rows),
            Err(error) => {
                let table = planner.table_of(count.node);
                return Err(Unplanned::Failed(match error.refusal() {
                    Some(reason) => reason.to_owned(),
                    None => format!("sizing the rows of {table} failed: {error}"),
                }));
            }
        }
    }
    let (table, report) = (query.main_table.table.clone(), planner.report());
    let outcome = planner.decide();
    let paged = outcome.as_ref().is_ok_and(page_drives);
    log::debug!("planned a join on {table}, sized {report}, a page driving: {paged}");
    cache.put(query, outcome.clone());
    outcome.map_err(Unplanned::Refused)
}

/// Every size of `wanted`, estimated concurrently on `storage` and counted where it cannot be estimated.
async fn sizes<S: Storage + 'static>(
    storage: &Rc<S>,
    wanted: &[Count],
) -> Vec<Result<u64, StorageError>> {
    let tasks: Vec<_> = wanted
        .iter()
        .map(|count| {
            let storage = storage.clone();
            let (query, cap) = (count.query.clone(), count.cap);
            spawn_local(async move {
                match storage.estimate(&query, cap).await {
                    Ok(rows) => Ok(rows),
                    Err(error) => {
                        let table = &query.main_table.table;
                        log::debug!("estimating the rows of {table} failed, so they are counted: {error}");
                        storage.count(&query, cap).await
                    }
                }
            })
        })
        .collect();
    let mut out = Vec::with_capacity(tasks.len());
    for task in tasks {
        let size = task.await.unwrap_or_else(|error| {
            Err(StorageError(format!("sizing a table stopped: {error}")))
        });
        out.push(size);
    }
    out
}

/// Plans every registered query on `storage` before the service sees it, passing every other command through.
pub async fn serve<S: Storage + 'static>(
    mut commands: mpsc::Receiver<Command<MultiTableReadQuery>>,
    service: mpsc::Sender<Command<MultiTableReadQuery>>,
    events: mpsc::UnboundedSender<Notice>,
    storage: Rc<S>,
    limit: u64,
) {
    let cache = Rc::new(PlanCache::new(PLAN_TTL, PLAN_CAPACITY));
    while let Some(command) = commands.recv().await {
        let Command::Register { query, token } = command else {
            if service.send(command).await.is_err() {
                return;
            }
            continue;
        };
        // A query without inner joins has nothing to decide, so it keeps its place in line.
        if !query.joins.iter().any(|join| join.is_inner) {
            if service.send(Command::Register { query, token }).await.is_err() {
                return;
            }
            continue;
        }
        let (service, events) = (service.clone(), events.clone());
        let (storage, cache) = (storage.clone(), cache.clone());
        spawn_local(async move {
            match plan(query, limit, &cache, &storage).await {
                Ok(query) => {
                    let _ = service.send(Command::Register { query, token }).await;
                }
                Err(Unplanned::Refused(reason)) => {
                    let _ = events.send(Notice::Unplanned {
                        token,
                        reason,
                        lasting: true,
                    });
                }
                Err(Unplanned::Failed(reason)) => {
                    log::warn!("a join was not planned: {reason}");
                    let _ = events.send(Notice::Unplanned {
                        token,
                        reason,
                        lasting: false,
                    });
                }
            }
        });
    }
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
