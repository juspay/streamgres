//! Which side of every inner edge drives it, decided before a query
//! registers, and the cache that makes deciding the exception.
//!
//! A node nothing drives is read **whole**: every row it matches sits in
//! memory. A driven node holds only the rows matching its driver's
//! values, and a node with a page (`LIMIT`) holds its window. The planner
//! counts every node it may have to decide, all in one batch and no
//! further than the configured limit plus one, twice: **alone** — its own
//! filter with its `EXISTS` leaves taken as true, what it holds when it
//! drives — and **narrowed** — the join result at the node, its `EXISTS`
//! leaves answered by its subs all the way down, what it holds when its
//! subs drive it (a node without inner subs is the same either way and is
//! counted once). The tree is then sized from the leaves up and decided
//! from the root down by one rule: **a node's subs drive it when they cut
//! it down by more than they cost**. Every node is given the rows its
//! subtree holds at best, its *hold*: read whole, its alone count; driven
//! by its subs, its narrowed count plus the hold of every sub that drives
//! it — the smaller of the two is its plan and its hold. Only a bounded
//! sub (one with a hold) can drive. A sub whose `EXISTS` sits under an
//! `OR` must drive for the narrowing to mean anything (the filter is only
//! cut down once every branch is), so with one of those unbounded the
//! node is read whole; a sub the filter requires (an `AND` conjunct, or
//! an edge no leaf names) drives when it costs no more than what the node
//! keeps with the drivers before it, smallest first, or when nothing else
//! drives; and under a page every bounded sub drives, so the window is
//! restricted exactly and gates nothing. A tie goes to the preferred
//! side, except that a page never wins one. A node driven from above — a
//! LEFT child, the parent of a RIGHT child, the driven side of an inner
//! edge — is narrowed already and drives every inner sub below it without
//! a comparison: its rows are the few its driver's values reach, whatever
//! the table holds, so nothing below it is counted. A node with no
//! bounded plan refuses the query, naming the tables, unless it has a
//! page: the page drives, reading its window and keeping it to the rows
//! its subs admit (see the `window` module). The root never changes: the
//! decision is a `driver` per edge ([`Join::driver`]), so part paths,
//! hidden parts and `EXISTS` leaves all stay where the translation put
//! them, and an inner edge at any depth is planned the same way as one at
//! the root. Two `EXISTS` on one to-one relationship were made one node
//! before any of this (`ast::merge_exists`), so they are counted and
//! compared as one.
//!
//! For example, the canvases a reader may see — `createdBy = me OR EXISTS
//! participants(userId = me OR EXISTS group(EXISTS member = me) OR EXISTS
//! channel(EXISTS member = me))`, twenty thousand canvases, a page of
//! twenty — are read from the leaves: the reader's few memberships drive
//! their groups and channels, those and the reader's own participations
//! drive the few hundred participations, and those drive the page,
//! `canvases WHERE createdBy = me OR id IN (…) ORDER BY … LIMIT 20`, one
//! read; a page counted alone against a participants table counted whole
//! would have walked the table. A page of one canvas by id still drives
//! everything from the row outwards: alone it is one row, and no sub
//! costs less than that.
//!
//! **A main with a page** is sized like any other node, on its own
//! filter with its `LIMIT` ignored and without its cursor (see below).
//! Driven by its
//! subs it holds its window at most, so its narrowed count is taken no
//! higher than its `LIMIT`, and a page whose counts are both over the
//! limit is still served: driven by its bounded subs, else driving them
//! all, reading its window in batches and keeping it to the rows they
//! admit.
//!
//! **How a page that drives is read** is not the planner's to decide: a
//! page is always read in **batches** ([`MultiTableReadQuery::page`], as
//! translated) — the first ten times its `LIMIT`, doubling from one round
//! to the next, the rows its edge rejects dropped and the driven side
//! routing on its own filter (see the `multi` module). A page is never
//! read whole, whatever its count, so no page holds more than its rounds
//! read for it.
//!
//! The planner does no I/O: it hands out the counts it wants and takes
//! the answers back, so the caller runs them wherever it can and the
//! decision stays a pure function that tests drive with numbers. [`plan`]
//! is that caller for the server, and it sizes every tree on its own
//! where clauses and literals from PostgreSQL's estimates: an `EXPLAIN`
//! the first time a statement is asked and a lookup after (the storage
//! remembers each for a day, see `sync::pg::estimate_cache`), so no
//! argument is planned on another's numbers, and a side that cannot be
//! estimated is counted. The tree's outcome, a plan or a refusal, is
//! remembered for that tree (keyed as translated, the identity the
//! engine's twin sharing uses, for `STREAMGRES_PLAN_TTL_MS`). A page is
//! estimated without its cursor ([`Translated::uncursored`]) — the rows
//! its filter holds from the first page on, no fewer than past the
//! cursor — so a page turn asks nothing the first page did not.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use futures_util::future::join_all;

use super::ast::Translated;
use crate::log::{Level, log_event};
use crate::model::{
    ColumnName, ComparisonOperator, Condition, Driver, Join, MultiTableReadQuery,
    SingleTableReadQuery, Value,
};
use crate::sync::{Storage, StorageError};

/// Which side of an inner edge drives when reading a node whole and
/// having its subs drive it hold the same.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Child,
    Parent,
}

/// The planner's settings: the most rows a whole node may hold (the same
/// number a storage read may return) and the side that breaks a tie.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    pub limit: u64,
    pub preferred: Side,
}

/// One node of the tree being planned.
///
/// - `path`: the join positions from the root to the node.
/// - `query`: the node's own query.
/// - `driven`: whether an outer edge drives the node (a LEFT child, a
///   RIGHT parent): narrowed by construction, it drives everything below
///   it and is never counted or compared.
/// - `alone`: its count on its own filter, the `EXISTS` leaves taken as
///   true, once answered; `None` when not asked.
/// - `narrowed`: its count with its subs answering its `EXISTS` leaves,
///   once answered; `None` when not asked (a node without inner subs).
struct PlanNode {
    path: Vec<usize>,
    query: SingleTableReadQuery,
    driven: bool,
    alone: Option<u64>,
    narrowed: Option<u64>,
}

/// One edge of the tree being planned: its ends as node indices, the
/// position of its join under the parent, the parent's join column, its
/// driver as translated, whether it is inner and, when it is, its index
/// among the parent's inner edges (what an `EXISTS` leaf names it by).
struct PlanEdge {
    parent: usize,
    child: usize,
    position: usize,
    column: ColumnName,
    driver: Driver,
    is_inner: bool,
    inner_index: Option<usize>,
}

/// One count the planner wants: of the node `node`, `narrowed` by its
/// subs (the node's subtree, its `EXISTS` leaves answered by the subs)
/// or alone (the node by itself, its `EXISTS` leaves taken as true), no
/// further than `cap`.
pub struct Count {
    pub node: usize,
    pub narrowed: bool,
    pub query: MultiTableReadQuery,
    pub cap: u64,
}

/// A node's plan from its counts: the inner edges whose subs drive it
/// (none when it drives them all) and the rows its subtree holds at
/// best, `None` when no plan of it is bounded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Plan {
    drivers: Vec<usize>,
    hold: Option<u64>,
}

/// How a node is decided: compared with its inner subs, or narrowed from
/// above already and driving them all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Compare,
    Driven,
}

/// The planner for one translated query.
pub struct Planner {
    query: MultiTableReadQuery,
    policy: Policy,
    nodes: Vec<PlanNode>,
    edges: Vec<PlanEdge>,
    counted: Vec<usize>,
}

impl Planner {
    /// A planner for `query` under `policy`; [`Planner::counts`] says
    /// what it wants to know.
    pub fn new(query: MultiTableReadQuery, policy: Policy) -> Self {
        let mut nodes = Vec::new();
        let mut edges = Vec::new();
        flatten(&query, Vec::new(), None, &mut nodes, &mut edges);
        let mut planner = Planner {
            query,
            policy,
            nodes,
            edges,
            counted: Vec::new(),
        };
        if planner.query.has_joins() {
            let mut counted = Vec::new();
            planner.count_below(0, Mode::Compare, &mut counted);
            planner.counted = counted;
        }
        planner
    }

    /// The edges under the node `index`, in join order.
    fn edges_of(&self, index: usize) -> impl Iterator<Item = (usize, &PlanEdge)> + '_ {
        self.edges
            .iter()
            .enumerate()
            .filter(move |(_, edge)| edge.parent == index)
    }

    /// The inner edges under the node `index`, in join order.
    fn inner_of(&self, index: usize) -> Vec<usize> {
        self.edges_of(index)
            .filter(|(_, edge)| edge.is_inner)
            .map(|(edge, _)| edge)
            .collect()
    }

    /// The mode the node `index` is decided in, given the mode its parent
    /// hands down: a node an outer edge drives is narrowed whatever the
    /// parent says.
    fn mode_of(&self, index: usize, handed: Mode) -> Mode {
        if self.nodes[index].driven {
            Mode::Driven
        } else {
            handed
        }
    }

    /// The mode the child of `edge` is decided in when `drivers` are the
    /// edges whose subs drive the parent: a driving sub, and a RIGHT
    /// child (read whole, driving its parent), are compared with their
    /// own subs; every other child is driven.
    fn mode_below(&self, edge: usize, drivers: &[usize]) -> Mode {
        let e = &self.edges[edge];
        if drivers.contains(&edge) || (!e.is_inner && e.driver == Driver::Sub) {
            Mode::Compare
        } else {
            Mode::Driven
        }
    }

    /// Collect into `out` the nodes to count under `index`, decided in
    /// `mode`: a compared node and every node its comparison may reach
    /// through inner edges; nothing under a driven node but the RIGHT
    /// children that drive it.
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

    /// The counts the planner wants, all at once: for each node it may
    /// compare, the node alone (its own filter, cursor included, with its
    /// `EXISTS` leaves taken as true and no `LIMIT`) and, when it has
    /// inner subs, the node narrowed (its subtree, the `LIMIT` off the
    /// node), each capped at the limit plus one.
    pub fn counts(&self) -> Vec<Count> {
        let cap = self.policy.limit + 1;
        let mut out = Vec::new();
        for &index in &self.counted {
            let node = &self.nodes[index];
            let main = SingleTableReadQuery {
                limit: u32::MAX,
                ..node.query.clone()
            };
            out.push(Count {
                node: index,
                narrowed: false,
                query: MultiTableReadQuery::single(SingleTableReadQuery {
                    filter: main.filter.assuming_true(&|leaf| {
                        leaf.comparison_operator == ComparisonOperator::EXISTS
                    }),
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

    /// The table of the node `index`, for messages and logs.
    pub fn table_of(&self, index: usize) -> &str {
        self.nodes[index].query.table.as_str()
    }

    /// The answer to one of the counts: `rows` of the node `index`,
    /// `narrowed` or alone.
    pub fn answer(&mut self, index: usize, narrowed: bool, rows: u64) {
        if let Some(node) = self.nodes.get_mut(index) {
            if narrowed {
                node.narrowed = Some(rows);
            } else {
                node.alone = Some(rows);
            }
        }
    }

    /// The counts as answered, one entry per counted node, `table
    /// alone/narrowed` (`alone` only for a node counted once), for the
    /// log.
    pub fn report(&self) -> String {
        let limit = self.policy.limit;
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

    /// Decide every inner edge's driver from the counts in, or refuse:
    /// every node's plan from the leaves up ([`Planner::plans`]), then
    /// the tree from the root down, a compared node by its plan and a
    /// node narrowed from above driving everything below it. A page's
    /// read stays as translated: in batches, driving or driven.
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
            if let Some(join) = join_at(&mut self.query, &path, position) {
                join.driver = driver;
            }
        }
        Ok(self.query)
    }

    /// The rows `planned` holds on this planner's counts: `planned` is
    /// this planner's tree with every inner edge's driver decided, by this
    /// planner or by another on other numbers (a plan made on estimates,
    /// measured on counts). Each node compared under it holds what
    /// [`Planner::plan_of`] gives that choice of drivers — its alone count
    /// when it drives every inner sub, else its narrowed count (a page's no
    /// higher than its `LIMIT`) — plus the hold of every node compared
    /// below it (the subs driving it, a RIGHT child); a node driven from
    /// above holds nothing of its own. `None` when a node it reads is over
    /// the limit or was not answered.
    pub fn hold_of(&self, planned: &MultiTableReadQuery) -> Option<u64> {
        self.hold_at(0, Mode::Compare, planned)
    }

    /// [`Planner::hold_of`] from the node `index`, decided in `mode`.
    fn hold_at(&self, index: usize, mode: Mode, planned: &MultiTableReadQuery) -> Option<u64> {
        let mode = self.mode_of(index, mode);
        let node = &self.nodes[index];
        let limit = self.policy.limit;
        let drivers: Vec<usize> = match mode {
            Mode::Driven => Vec::new(),
            Mode::Compare => self
                .inner_of(index)
                .into_iter()
                .filter(|&edge| {
                    planned
                        .node_at(&node.path)
                        .and_then(|at| at.joins.get(self.edges[edge].position))
                        .is_some_and(|join| join.driver == Driver::Sub)
                })
                .collect(),
        };
        let mut hold = match mode {
            Mode::Driven => 0,
            Mode::Compare if drivers.is_empty() => node.alone.filter(|&count| count <= limit)?,
            Mode::Compare if node.query.limit != u32::MAX => node
                .narrowed?
                .min(u64::from(node.query.limit)),
            Mode::Compare => node.narrowed.filter(|&count| count <= limit)?,
        };
        let children: Vec<usize> = self.edges_of(index).map(|(edge, _)| edge).collect();
        for edge in children {
            let below = self.mode_below(edge, &drivers);
            if self.mode_of(self.edges[edge].child, below) == Mode::Compare {
                hold += self.hold_at(self.edges[edge].child, below, planned)?;
            }
        }
        Some(hold)
    }

    /// Every counted node's plan, subs before their parents (a sub's
    /// index is always past its parent's), by [`Planner::plan_of`]; a
    /// node not counted has the empty plan.
    fn plans(&self) -> Vec<Plan> {
        let mut plans = vec![Plan::default(); self.nodes.len()];
        for index in (0..self.nodes.len()).rev() {
            if self.counted.contains(&index) {
                plans[index] = self.plan_of(index, &plans);
            }
        }
        plans
    }

    /// The plan of the node `index` from its counts and its subs' plans
    /// (`plans`, decided already): read whole it holds its alone count;
    /// driven by its subs it holds its narrowed count (a page, its window
    /// at most) plus the hold of each driver, the drivers being every
    /// bounded sub under an `OR` (with one of those unbounded there is no
    /// such plan), every bounded sub under a page, and otherwise each
    /// required bounded sub, smallest first, that costs no more than what
    /// the node keeps with the drivers before it — or the smallest of
    /// them when none does. The smaller hold is the plan; a tie goes to
    /// the subs under a page or when the child is preferred.
    fn plan_of(&self, index: usize, plans: &[Plan]) -> Plan {
        let node = &self.nodes[index];
        let limit = self.policy.limit;
        let paged = node.query.limit != u32::MAX;
        let alone = node.alone.filter(|&count| count <= limit);
        let whole = Plan {
            drivers: Vec::new(),
            hold: alone,
        };
        let inner = self.inner_of(index);
        if inner.is_empty() {
            return whole;
        }
        let Some(mut hold) = (if paged {
            Some(
                node.narrowed
                    .unwrap_or(u64::MAX)
                    .min(u64::from(node.query.limit)),
            )
        } else {
            node.narrowed.filter(|&count| count <= limit)
        }) else {
            return whole;
        };
        let mut drivers = Vec::new();
        let mut required: Vec<(u64, usize)> = Vec::new();
        for &edge in &inner {
            let bounded = plans[self.edges[edge].child].hold;
            match (self.requires(edge), bounded) {
                (false, None) => return whole,
                (false, Some(cost)) | (true, Some(cost)) if paged => {
                    drivers.push(edge);
                    hold += cost;
                }
                (false, Some(cost)) => {
                    drivers.push(edge);
                    hold += cost;
                }
                (true, Some(cost)) => required.push((cost, edge)),
                (true, None) => {}
            }
        }
        required.sort();
        for &(cost, edge) in &required {
            if cost <= hold {
                drivers.push(edge);
                hold += cost;
            }
        }
        if drivers.is_empty()
            && let Some(&(cost, edge)) = required.first()
        {
            drivers.push(edge);
            hold += cost;
        }
        if drivers.is_empty() {
            return whole;
        }
        let narrowed = Plan {
            drivers,
            hold: Some(hold),
        };
        match alone {
            None => narrowed,
            Some(alone) => match hold.cmp(&alone) {
                std::cmp::Ordering::Less => narrowed,
                std::cmp::Ordering::Greater => whole,
                std::cmp::Ordering::Equal if paged || self.policy.preferred == Side::Child => {
                    narrowed
                }
                std::cmp::Ordering::Equal => whole,
            },
        }
    }

    /// Whether the parent's filter requires the inner edge `edge`: its
    /// `EXISTS` leaf stands on a path of `AND`s from the root, or no leaf
    /// names it (an unnamed inner edge is conjoined). An edge only named
    /// under an `OR` is not required: the filter is cut down by it only
    /// when its other branches are too.
    fn requires(&self, edge: usize) -> bool {
        let e = &self.edges[edge];
        let filter = &self.nodes[e.parent].query.filter;
        let Some(index) = e.inner_index else {
            return true;
        };
        let leaf = Condition::new(
            e.column.clone(),
            ComparisonOperator::EXISTS,
            Value::Int(index as i64),
        );
        !filter.contains(&leaf) || filter.requires(&leaf)
    }

    /// Decide the node `index` in `mode` and every node below it: the
    /// driver of each inner edge under it into `drivers`, the nodes no
    /// plan bounds (and no page saves) into `over`.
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

    /// The reason for refusing: every node that came out over the limit.
    fn refusal(&self, over: &[usize]) -> String {
        let limit = self.policy.limit;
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

/// Whether some node of `query` with a page drives an inner edge: the
/// plan whose page the engine keeps to the rows the edge admits.
pub fn page_drives(query: &MultiTableReadQuery) -> bool {
    let paged = query.main_table.limit != u32::MAX;
    query.joins.iter().any(|join| {
        (paged && join.is_inner && join.driver == Driver::Main) || page_drives(&join.sub)
    })
}

/// Flatten `query`'s subtree at `path` into `nodes` and `edges`; `above`
/// is the edge the node hangs from, which says whether an outer edge
/// drives it.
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

/// One remembered decision.
struct Entry {
    outcome: Result<MultiTableReadQuery, String>,
    at: Instant,
    tick: u64,
}

/// The cache's state: the decisions by the tree they were made for, and
/// the least recently used order.
#[derive(Default)]
struct CacheState {
    entries: HashMap<MultiTableReadQuery, Entry>,
    order: BTreeMap<u64, MultiTableReadQuery>,
    tick: u64,
}

/// Remembered outcomes, by the tree as translated, refusals included,
/// for `ttl` (a table that grew past the limit is sized again
/// eventually), at most `capacity` of them: the least recently used tree
/// leaves.
pub struct PlanCache {
    state: Mutex<CacheState>,
    ttl: Duration,
    capacity: usize,
}

impl PlanCache {
    /// A cache keeping each tree's outcome for `ttl`, at most `capacity`.
    pub fn new(ttl: Duration, capacity: usize) -> Self {
        PlanCache {
            state: Mutex::new(CacheState::default()),
            ttl,
            capacity: capacity.max(1),
        }
    }

    /// The remembered decision for `query`, if it has one that has not
    /// expired.
    pub fn get(&self, query: &MultiTableReadQuery) -> Option<Result<MultiTableReadQuery, String>> {
        let mut state = self.lock();
        let tick = state.tick + 1;
        state.tick = tick;
        let (outcome, old_tick) = {
            let entry = state.entries.get_mut(query)?;
            if entry.at.elapsed() > self.ttl {
                None
            } else {
                let old = entry.tick;
                entry.tick = tick;
                Some((entry.outcome.clone(), old))
            }?
        };
        state.order.remove(&old_tick);
        state.order.insert(tick, query.clone());
        Some(outcome)
    }

    /// Remember `outcome` for `query`.
    pub fn put(&self, query: MultiTableReadQuery, outcome: Result<MultiTableReadQuery, String>) {
        let mut state = self.lock();
        let tick = state.tick + 1;
        state.tick = tick;
        if let Some(previous) = state.entries.remove(&query) {
            state.order.remove(&previous.tick);
        }
        while state.entries.len() >= self.capacity {
            let Some((&oldest, _)) = state.order.iter().next() else {
                break;
            };
            if let Some(evicted) = state.order.remove(&oldest) {
                state.entries.remove(&evicted);
            }
        }
        state.order.insert(tick, query.clone());
        state.entries.insert(
            query,
            Entry {
                outcome,
                at: Instant::now(),
                tick,
            },
        );
    }

    /// How many decisions are remembered.
    pub fn len(&self) -> usize {
        self.lock().entries.len()
    }

    /// Whether nothing is remembered.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The state, read through a poisoned lock.
    fn lock(&self) -> std::sync::MutexGuard<'_, CacheState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Plan `translated`, the query `name`, under `policy`: the outcome
/// remembered for this very tree, else the sizes estimated on `storage`
/// (concurrently, a page without its cursor, a size that cannot be
/// estimated counted) and the planner's decision, remembered for the
/// tree. A size that fails (the database was unreachable, the count ran
/// past the read timeout) refuses the query, saying so, and is not
/// remembered: it says nothing about the query, and the next asking sizes
/// it again. The sizes are logged at debug level (`query counted`: the
/// name and `table alone/narrowed` per node).
pub async fn plan<S: Storage + ?Sized>(
    name: &str,
    translated: Translated,
    policy: Policy,
    cache: &PlanCache,
    storage: &S,
) -> Result<Translated, String> {
    let Translated {
        query,
        hidden,
        uncursored,
    } = translated;
    if let Some(outcome) = cache.get(&query) {
        return outcome.map(|query| Translated {
            query,
            hidden,
            uncursored,
        });
    }
    let mut planner = Planner::new(query.clone(), policy);
    let wanted = planner.counts();
    let sized = uncursored
        .as_ref()
        .map(|plain| Planner::new(plain.clone(), policy).counts())
        .filter(|plain| {
            plain.len() == wanted.len()
                && plain
                    .iter()
                    .zip(&wanted)
                    .all(|(a, b)| a.node == b.node && a.narrowed == b.narrowed)
        });
    let to_estimate = sized.as_deref().unwrap_or(&wanted);
    let answers = estimated_else_counted(storage, &wanted, to_estimate).await;
    let mut failed = None;
    for (count, answer) in wanted.iter().zip(answers) {
        match answer {
            Ok(rows) => planner.answer(count.node, count.narrowed, rows),
            Err(error) => {
                failed = Some(match error.refusal() {
                    Some(reason) => reason.to_owned(),
                    None => format!(
                        "counting the rows of {} failed: {error}",
                        planner.table_of(count.node)
                    ),
                });
                break;
            }
        }
    }
    if !wanted.is_empty() {
        log_event!(
            Level::Debug,
            "query counted",
            name = name,
            table = query.main_table.table,
            counts = planner.report()
        );
    }
    let outcome = match failed {
        Some(reason) => return Err(reason),
        None => planner.decide(),
    };
    cache.put(query, outcome.clone());
    outcome.map(|query| Translated {
        query,
        hidden,
        uncursored,
    })
}

/// One count on `storage`, timed as `count_io`.
async fn count_one<S: Storage + ?Sized>(
    storage: &S,
    count: &Count,
) -> Result<u64, StorageError> {
    let started = Instant::now();
    let answer = storage.count(&count.query, count.cap).await;
    if let Some(stats) = crate::stats::Stats::global() {
        stats.count_io.record(started.elapsed());
    }
    answer
}

/// One estimate on `storage`, timed as `estimate_io`.
async fn estimate_one<S: Storage + ?Sized>(
    storage: &S,
    count: &Count,
) -> Result<u64, StorageError> {
    let started = Instant::now();
    let answer = storage.estimate(&count.query, count.cap).await;
    if let Some(stats) = crate::stats::Stats::global() {
        stats.estimate_io.record(started.elapsed());
    }
    answer
}

/// Every count of `wanted` estimated on `storage` as its counterpart in
/// `estimating` (the same count, a page's cursor perhaps left out),
/// concurrently, and counted instead where it cannot be estimated (logged
/// at debug).
async fn estimated_else_counted<S: Storage + ?Sized>(
    storage: &S,
    wanted: &[Count],
    estimating: &[Count],
) -> Vec<Result<u64, StorageError>> {
    join_all(wanted.iter().zip(estimating).map(|(count, estimate)| async move {
        match estimate_one(storage, estimate).await {
            Ok(rows) => Ok(rows),
            Err(error) => {
                log_event!(
                    Level::Debug,
                    "query not estimated",
                    table = count.query.main_table.table,
                    error = error
                );
                count_one(storage, count).await
            }
        }
    }))
    .await
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
