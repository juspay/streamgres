//! Join trees over the single-table engine, one tree shared by every subscription with the same spec; how they are kept is in docs/design.md under Joins.

use std::cell::OnceCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use super::predicate::{evaluate, evaluate_with};
#[cfg(feature = "internals")]
use super::stats::IvmStats;
use super::update::{Audience, Raw, Subs, fold};
use super::window::PageSpec;
use super::{
    Delta, Engine, Fetch, FetchId, FetchKind, QueryPart, SingleTableIVM,
    SingleTableUpdate,
};
use crate::model::frame::SharedRow;
use crate::model::{
    ColumnName, ComparisonOperator, Condition, DataFrameKey, DataFrameOperation, DataFrameRow,
    Driver, IdMap, IdSet, Join, MultiTableReadQuery, PageRead, SharedSet, SingleTableReadQuery,
    SubId, TableName, Value, Where, WriteQuery,
};

/// One operation for one part of a tree, for the tree's shared subscriber list or the one subscription a snapshot serves.
#[derive(Debug, Clone, PartialEq)]
pub struct MultiTableUpdate {
    pub subs: Subs,
    pub table: TableName,
    pub part: QueryPart,
    pub op: DataFrameOperation,
}

/// Which shared set an edge restricts its driven part through: its own, or one intersected with other unnamed edges on the same column.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum LeafKey {
    Shared(QueryPart, ColumnName),
    Own(usize),
}

/// Per-edge counts by join value: `left` for driver rows, `shown` for shown parent rows, `matched` for held child rows; zero entries are removed.
#[derive(Default)]
struct JoinKeyCounts {
    left: HashMap<Value, u64>,
    shown: HashMap<Value, u64>,
    matched: HashMap<Value, u64>,
}

/// One join edge of a tree: its set, the `EXISTS` leaf it binds or gates, whether its restriction is loose or kept, and the values a batched page dropped.
struct Edge {
    driver: Driver,
    is_inner: bool,
    parent: QueryPart,
    child: QueryPart,
    parent_column: ColumnName,
    child_column: ColumnName,
    leaf: LeafKey,
    bound: Option<Condition>,
    gate: Option<Condition>,
    loose: bool,
    kept: bool,
    counts: JoinKeyCounts,
    dropped: HashSet<Value>,
}

impl Edge {
    /// The part whose filter carries this edge's leaf.
    fn driven(&self) -> &QueryPart {
        match self.driver {
            Driver::Main => &self.child,
            Driver::Sub => &self.parent,
        }
    }

    /// The column the leaf is on.
    fn driven_column(&self) -> &ColumnName {
        match self.driver {
            Driver::Main => &self.child_column,
            Driver::Sub => &self.parent_column,
        }
    }

    /// The join column of `part`, which must be one end of the edge.
    fn column_of(&self, part: &QueryPart) -> &ColumnName {
        if *part == self.parent {
            &self.parent_column
        } else {
            &self.child_column
        }
    }

    /// Whether the child's rows are shown only under a shown parent, true for every edge but a RIGHT one.
    fn gates_child(&self) -> bool {
        self.driver != Driver::Sub || self.is_inner
    }

    /// Whether the parent's rows are shown only while a child row matches them, an inner edge the main drives.
    fn gates_parent(&self) -> bool {
        self.driver == Driver::Main && self.is_inner
    }

    /// How many held child rows carry `value`, which is what an `EXISTS` leaf reads.
    fn child_count(&self, value: &Value) -> u64 {
        let counts = match self.driver {
            Driver::Sub => &self.counts.left,
            Driver::Main => &self.counts.matched,
        };
        counts.get(value).copied().unwrap_or(0)
    }

    /// [`Edge::child_count`] for `row`'s value in `column`.
    fn child_count_of(&self, row: &DataFrameRow, column: &ColumnName) -> u64 {
        match column.of(&row.data) {
            Some(value) => self.child_count(&value),
            None => 0,
        }
    }
}

/// The inner parts behind a node: none yet, one, or one per referenced value for a driven window.
enum Parts {
    Unregistered,
    One(SubId),
    Fan(HashMap<Value, SubId>),
}

/// One node of a tree: its parts, whether it is fanned or live, its edges and gates, its page spec, and its rows that have risen.
struct Node {
    parts: Parts,
    fanned: bool,
    live: bool,
    query: SingleTableReadQuery,
    parent: Option<usize>,
    children: Vec<usize>,
    gates: Vec<usize>,
    page: Option<PageRead>,
    risen: HashSet<DataFrameKey>,
}

impl Node {
    /// Whether registration has reached this node.
    fn is_registered(&self) -> bool {
        !matches!(self.parts, Parts::Unregistered)
    }

    /// Every inner part currently behind the node.
    fn inner_parts(&self) -> Vec<SubId> {
        match &self.parts {
            Parts::Unregistered => Vec::new(),
            Parts::One(inner) => vec![*inner],
            Parts::Fan(fan) => fan.values().copied().collect(),
        }
    }
}

/// One registered spec with its subscribers, nodes, edges, sets, forwarding and registration orders, and pages.
struct Tree {
    spec: Rc<MultiTableReadQuery>,
    subscribers: Vec<SubId>,
    audience: OnceCell<Subs>,
    nodes: IdMap<QueryPart, Node>,
    edges: Vec<Edge>,
    leaves: HashMap<LeafKey, SharedSet>,
    rank: IdMap<QueryPart, usize>,
    post_order: Vec<QueryPart>,
    pages: Vec<QueryPart>,
    capped: bool,
}

/// How many settle rounds one step may run for a tree before the rest waits.
const SETTLE_ROUNDS: usize = 64;

/// The join layer's handle for one shared tree, never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct TreeId(u64);

/// The join layer, owning its single-table engine so part ids never collide, with its trees, page views, and the reads and values a step gathers.
pub struct MultiTableIVM {
    single: SingleTableIVM,
    trees: IdMap<TreeId, Tree>,
    by_spec: HashMap<Rc<MultiTableReadQuery>, TreeId>,
    next_tree: u64,
    by_sub: IdMap<SubId, TreeId>,
    next_sub: u64,
    parts: IdMap<SubId, (TreeId, QueryPart)>,
    dirty: Vec<TreeId>,
    queued: IdSet<TreeId>,
    views: IdMap<SubId, HashMap<DataFrameKey, ViewRow>>,
    synced: IdMap<SubId, u64>,
    in_flight: HashSet<(SubId, DataFrameKey)>,
    wanted: Vec<(SubId, ColumnName, Vec<Value>)>,
    capped: Vec<SubId>,
    cause: Cause,
    landing: Option<SubId>,
    write_reads: HashSet<FetchId>,
    /// Lookups across a node's per-parent windows, by node, so they land into the other windows even after the asking one is gone.
    lookups: HashMap<FetchId, (TreeId, QueryPart)>,
}

/// What a step's operations come from, a write meaning a gate that opens may need its dropped driver rows recalled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cause {
    Page,
    Write,
}

/// One row of a page's view: the image last sent, and whether it is sent under a shown parent.
struct ViewRow {
    row: DataFrameRow,
    shown: bool,
}

/// A lookup's rows sorted into the per-parent windows of its node.
type Sorted = Vec<(SubId, Vec<(DataFrameKey, DataFrameRow)>)>;

/// Whether a held row of `part` has a shown parent.
fn under_shown_parent(tree: &Tree, part: &QueryPart, row: &DataFrameRow) -> bool {
    let node = &tree.nodes[part];
    let Some(edge) = node.parent.map(|edge| &tree.edges[edge]) else {
        return true;
    };
    if !edge.gates_child() {
        return true;
    }
    let value = join_value(row, &edge.child_column);
    edge.counts
        .shown
        .get(&value)
        .is_some_and(|count| *count > 0)
}

/// Whether `part` is a page under a gate.
fn is_page(tree: &Tree, part: &QueryPart) -> bool {
    tree.nodes[part].page.is_some()
}

/// The inner part of `part` holding `row`.
fn part_inner(tree: &Tree, part: &QueryPart, row: &DataFrameRow) -> Option<SubId> {
    let node = &tree.nodes[part];
    match &node.parts {
        Parts::Unregistered => None,
        Parts::One(inner) => Some(*inner),
        Parts::Fan(fan) => {
            let edge = &tree.edges[node.parent?];
            fan.get(&join_value(row, &edge.child_column)).copied()
        }
    }
}

/// Whether `node`'s gates let `row` through, its `WHERE` evaluated with each `EXISTS` leaf read from the edge's child count.
fn gate_open(tree: &Tree, node: &Node, row: &DataFrameRow) -> bool {
    if node.gates.is_empty() {
        return true;
    }
    let exists = |leaf: &Condition| -> bool {
        let Value::Int(index) = leaf.value else {
            return false;
        };
        let Some(edge) = usize::try_from(index).ok().and_then(|index| {
            node.children
                .iter()
                .map(|edge| &tree.edges[*edge])
                .filter(|edge| edge.is_inner)
                .nth(index)
        }) else {
            return false;
        };
        edge.child_count_of(row, &edge.parent_column) > 0
    };
    if !evaluate_with(&node.query.filter, &row.data, &mut 0, &exists) {
        return false;
    }
    node.gates.iter().all(|edge| {
        let edge = &tree.edges[*edge];
        edge.gate.is_some() || edge.child_count_of(row, &edge.parent_column) > 0
    })
}

/// The row's join value in `column`, joining nothing when missing or holding a `NULL`.
fn join_value(row: &DataFrameRow, column: &ColumnName) -> Value {
    column
        .of(&row.data)
        .map(std::borrow::Cow::into_owned)
        .unwrap_or(Value::Null)
}

/// The leaf restricting a driven part to a shared set's members.
fn leaf_condition(column: &ColumnName, set: &SharedSet) -> Condition {
    Condition::new(
        column.clone(),
        ComparisonOperator::In,
        Value::Set(set.clone()),
    )
}

/// Build the node, edge and leaf tables of a spec.
fn build_tree(spec: Rc<MultiTableReadQuery>) -> Tree {
    let mut tree = Tree {
        spec: spec.clone(),
        subscribers: Vec::new(),
        audience: OnceCell::new(),
        nodes: IdMap::default(),
        edges: Vec::new(),
        leaves: HashMap::new(),
        rank: IdMap::default(),
        post_order: Vec::new(),
        pages: Vec::new(),
        capped: false,
    };
    add_node(&mut tree, &spec, QueryPart::main(), None);

    let mut loose = vec![false; tree.edges.len()];
    let mut kept = vec![false; tree.edges.len()];
    for index in 0..tree.edges.len() {
        let edge = &tree.edges[index];
        let parent = &tree.nodes[&edge.parent];
        let below = edge.gates_parent() && !tree.nodes[&edge.child].fanned;
        loose[index] = below
            && (parent.page == Some(PageRead::Batched)
                || parent.parent.is_some_and(|above| loose[above]));
        kept[index] = below
            && (parent.page == Some(PageRead::Whole)
                || parent.parent.is_some_and(|above| kept[above]));
    }
    let leaves_of = |flags: &[bool]| -> HashSet<LeafKey> {
        tree.edges
            .iter()
            .zip(flags)
            .filter(|(_, flag)| **flag)
            .map(|(edge, _)| edge.leaf.clone())
            .collect()
    };
    let (loose_leaves, kept_leaves) = (leaves_of(&loose), leaves_of(&kept));
    for edge in &mut tree.edges {
        edge.loose = loose_leaves.contains(&edge.leaf);
        edge.kept = !edge.loose && kept_leaves.contains(&edge.leaf);
    }
    for edge in &tree.edges {
        tree.leaves.entry(edge.leaf.clone()).or_default();
    }
    let mut forward = Vec::new();
    forwarding_order(&tree, &QueryPart::main(), &mut forward);
    tree.rank = forward
        .into_iter()
        .enumerate()
        .map(|(rank, part)| (part, rank))
        .collect();
    let mut post = Vec::new();
    registration_order(&tree, &QueryPart::main(), &mut post);
    tree.pages = post
        .iter()
        .filter(|part| {
            let node = &tree.nodes[*part];
            !node.gates.is_empty() && windowed_limit(node.query.limit)
        })
        .copied()
        .collect();
    tree.post_order = post;
    tree
}

/// Adds `spec`'s node and its children, binding or gating each inner edge the filter names by driver.
fn add_node(tree: &mut Tree, spec: &MultiTableReadQuery, part: QueryPart, parent: Option<usize>) {
    let mut node = Node {
        parts: Parts::Unregistered,
        fanned: parent.is_some_and(|edge| {
            tree.edges[edge].driver == Driver::Main && spec.main_table.limit != u32::MAX
        }),
        live: false,
        query: spec.main_table.clone(),
        parent,
        children: Vec::new(),
        gates: Vec::new(),
        page: None,
        risen: HashSet::new(),
    };
    let mut inner_index = 0usize;
    for (index, join) in spec.joins.iter().enumerate() {
        let child = part.child(index);
        let edge = tree.edges.len();
        let named = if join.is_inner {
            let leaf = Condition::new(
                join.main_table_column.clone(),
                ComparisonOperator::Exists,
                Value::Int(inner_index as i64),
            );
            inner_index += 1;
            spec.main_table.filter.contains(&leaf).then_some(leaf)
        } else {
            None
        };
        let (bound, gate) = match join.driver {
            Driver::Sub => (named, None),
            Driver::Main => (None, named),
        };
        let leaf = match (&bound, join.driver) {
            (Some(_), _) => LeafKey::Own(edge),
            (None, Driver::Main) if fanned_child(join) => LeafKey::Own(edge),
            (None, Driver::Main) => LeafKey::Shared(child, join.sub_table_column.clone()),
            (None, Driver::Sub) => LeafKey::Shared(part, join.main_table_column.clone()),
        };
        tree.edges.push(Edge {
            driver: join.driver,
            is_inner: join.is_inner,
            parent: part,
            child,
            parent_column: join.main_table_column.clone(),
            child_column: join.sub_table_column.clone(),
            leaf,
            bound,
            gate,
            loose: false,
            kept: false,
            counts: JoinKeyCounts::default(),
            dropped: HashSet::new(),
        });
        node.children.push(edge);
        if join.driver == Driver::Main && join.is_inner {
            node.gates.push(edge);
        }
        add_node(tree, &join.sub, child, Some(edge));
    }
    if !node.gates.is_empty() && windowed_limit(node.query.limit) {
        node.page = Some(spec.page);
    }
    tree.nodes.insert(part, node);
}

/// Whether `limit` is a page: finite and positive.
fn windowed_limit(limit: u32) -> bool {
    limit > 0 && limit < u32::MAX
}

/// Whether `join`'s sub is a driven window, driven by the main with a finite limit.
fn fanned_child(join: &Join) -> bool {
    join.driver == Driver::Main && join.sub.main_table.limit != u32::MAX
}

/// Appends the subtree at `part` in forwarding order, driven subtrees first.
fn forwarding_order(tree: &Tree, part: &QueryPart, out: &mut Vec<QueryPart>) {
    let node = &tree.nodes[part];
    for &edge in &node.children {
        if tree.edges[edge].driver == Driver::Main {
            forwarding_order(tree, &tree.edges[edge].child, out);
        }
    }
    out.push(*part);
    for &edge in &node.children {
        if tree.edges[edge].driver == Driver::Sub {
            forwarding_order(tree, &tree.edges[edge].child, out);
        }
    }
}

/// Appends the subtree at `part` in registration order, driving subtrees first.
fn registration_order(tree: &Tree, part: &QueryPart, out: &mut Vec<QueryPart>) {
    let node = &tree.nodes[part];
    for &edge in &node.children {
        if tree.edges[edge].driver == Driver::Sub {
            registration_order(tree, &tree.edges[edge].child, out);
        }
    }
    out.push(*part);
    for &edge in &node.children {
        if tree.edges[edge].driver == Driver::Main {
            registration_order(tree, &tree.edges[edge].child, out);
        }
    }
}

/// Whether every edge reading `edge`'s set references `value`.
fn referenced_by_all(tree: &Tree, edge: usize, value: &Value) -> bool {
    match &tree.edges[edge].leaf {
        LeafKey::Own(_) => true,
        key => tree
            .edges
            .iter()
            .filter(|other| other.leaf == *key)
            .all(|other| other.counts.left.contains_key(value)),
    }
}

/// What `part` does on each edge it touches: whether it drives it, and its join column there.
fn edge_steps(tree: &Tree, part: &QueryPart) -> Vec<(usize, bool, ColumnName)> {
    let node = &tree.nodes[part];
    node.children
        .iter()
        .chain(node.parent.iter())
        .map(|&edge| {
            let e = &tree.edges[edge];
            (edge, e.driven() != part, e.column_of(part).clone())
        })
        .collect()
}

/// Whether `part` and every node gating it have all their rows, so its parent can register once with the whole set.
fn settled(tree: &Tree, part: &QueryPart) -> bool {
    let node = &tree.nodes[part];
    node.live
        && node
            .gates
            .iter()
            .all(|edge| settled(tree, &tree.edges[*edge].child))
}

/// The waiting parent that `part` going live may release.
fn waiting_above(tree: &Tree, part: &QueryPart) -> Option<QueryPart> {
    let mut current = *part;
    loop {
        let edge = &tree.edges[tree.nodes[&current].parent?];
        if edge.driver == Driver::Sub {
            return (!tree.nodes[&edge.parent].is_registered() && settled(tree, &current))
                .then_some(edge.parent);
        }
        if !edge.is_inner {
            return None;
        }
        current = edge.parent;
    }
}

/// The edges `part` drives below it, with its own join column on each.
fn downward_edges(tree: &Tree, part: &QueryPart) -> Vec<(usize, ColumnName)> {
    tree.nodes[part]
        .children
        .iter()
        .map(|&edge| (edge, &tree.edges[edge]))
        .filter(|(_, edge)| edge.driver == Driver::Main)
        .map(|(index, edge)| (index, edge.parent_column.clone()))
        .collect()
}

/// Whether the rows of `part` act on the edge above it at all.
fn acts_above(tree: &Tree, part: &QueryPart) -> bool {
    tree.nodes[part].parent.is_some_and(|index| {
        let edge = &tree.edges[index];
        edge.driver == Driver::Sub || edge.gates_parent()
    })
}

/// The edge above `part` that its rows act on, with its column and whether it drives or gates that edge.
fn upward_edge(tree: &Tree, part: &QueryPart) -> Option<(usize, ColumnName, bool)> {
    let index = tree.nodes[part].parent?;
    let edge = &tree.edges[index];
    if edge.driver == Driver::Sub {
        Some((index, edge.child_column.clone(), true))
    } else if edge.gates_parent() {
        Some((index, edge.child_column.clone(), false))
    } else {
        None
    }
}

/// The columns `part` joins on, which the single engine indexes by value.
fn join_columns(tree: &Tree, part: &QueryPart) -> Vec<ColumnName> {
    let mut columns: Vec<ColumnName> = Vec::new();
    for (_, _, column) in edge_steps(tree, part) {
        if !columns.contains(&column) {
            columns.push(column);
        }
    }
    columns
}

/// `filter` with every `EXISTS` leaf this node cannot honor made false.
fn unbound_exists_false(filter: Where) -> Where {
    leaves_false(filter, &|condition| {
        condition.comparison_operator == ComparisonOperator::Exists
    })
}

/// `filter` with every leaf `is_false` accepts made false.
fn leaves_false(filter: Where, is_false: &dyn Fn(&Condition) -> bool) -> Where {
    match filter {
        Where::Condition(condition) if is_false(&condition) => Where::Or(Vec::new()),
        Where::Condition(condition) => Where::Condition(condition),
        Where::And(children) => Where::And(
            children
                .into_iter()
                .map(|child| leaves_false(child, is_false))
                .collect(),
        ),
        Where::Or(children) => Where::Or(
            children
                .into_iter()
                .map(|child| leaves_false(child, is_false))
                .collect(),
        ),
    }
}

/// Moves an `Add` right behind the `Delete` of the same row from another per-value part, so a move is one replacement.
fn pair_moves(tagged: &mut Vec<(TreeId, usize, QueryPart, SingleTableUpdate)>) {
    let mut index = 0;
    while index < tagged.len() {
        let (tree_id, _, part, update) = &tagged[index];
        if let DataFrameOperation::Delete(key, _) = &update.op {
            let partner =
                tagged[index + 1..]
                    .iter()
                    .position(|(other_tree, _, other_part, other)| {
                        other_tree == tree_id && other_part == part && other.op.key() == key
                    });
            if let Some(offset) = partner
                && offset > 0
                && matches!(
                    tagged[index + 1 + offset].3.op,
                    DataFrameOperation::Add(_, _)
                )
            {
                let add = tagged.remove(index + 1 + offset);
                tagged.insert(index + 1, add);
            }
        }
        index += 1;
    }
}

impl Default for MultiTableIVM {
    /// [`MultiTableIVM::new`].
    fn default() -> Self {
        Self::new()
    }
}

impl MultiTableIVM {
    /// An empty join layer.
    pub fn new() -> Self {
        MultiTableIVM {
            single: SingleTableIVM::new(),
            trees: IdMap::default(),
            by_spec: HashMap::new(),
            next_tree: 0,
            by_sub: IdMap::default(),
            next_sub: 0,
            parts: IdMap::default(),
            dirty: Vec::new(),
            queued: IdSet::default(),
            views: IdMap::default(),
            synced: IdMap::default(),
            in_flight: HashSet::new(),
            wanted: Vec::new(),
            capped: Vec::new(),
            cause: Cause::Page,
            landing: None,
            write_reads: HashSet::new(),
            lookups: HashMap::new(),
        }
    }

    /// Whether a gate opening on `edge` needs the driver recalled, only under a write.
    fn recalls(&self, tree_id: TreeId, edge: usize) -> bool {
        if self.cause != Cause::Write {
            return false;
        }
        let Some(landing) = self.landing else {
            return true;
        };
        let tree = &self.trees[&tree_id];
        !tree.nodes[&tree.edges[edge].child]
            .inner_parts()
            .contains(&landing)
    }

    /// The layer with `limit` as the most rows one batch of a page reads.
    #[cfg(feature = "internals")]
    pub fn with_row_limit(mut self, limit: usize) -> Self {
        self.single = self.single.with_row_limit(limit);
        self
    }

    /// Whether a held row of `part` is shown to clients.
    fn shown_in(
        &self,
        tree_id: TreeId,
        part: &QueryPart,
        key: &DataFrameKey,
        row: &DataFrameRow,
    ) -> bool {
        let tree = &self.trees[&tree_id];
        if !under_shown_parent(tree, part, row) {
            return false;
        }
        self.visible(tree_id, part, key, row)
    }

    /// Whether a held row of `part` would be shown under a shown parent.
    fn visible(
        &self,
        tree_id: TreeId,
        part: &QueryPart,
        key: &DataFrameKey,
        row: &DataFrameRow,
    ) -> bool {
        let tree = &self.trees[&tree_id];
        let node = &tree.nodes[part];
        if node.page.is_some() {
            return part_inner(tree, part, row)
                .and_then(|inner| self.views.get(&inner))
                .and_then(|view| view.get(key))
                .is_some_and(|entry| entry.shown);
        }
        gate_open(tree, node, row)
    }

    /// The rows of a page's views on `value`, sent or not as `shown` says, with the part holding each.
    fn view_rows(
        &self,
        tree_id: TreeId,
        part: &QueryPart,
        column: &ColumnName,
        value: &Value,
        shown: bool,
    ) -> Vec<(SubId, DataFrameKey, DataFrameRow)> {
        let tree = &self.trees[&tree_id];
        let node = &tree.nodes[part];
        let inners: Vec<SubId> = match &node.parts {
            Parts::Unregistered => Vec::new(),
            Parts::One(inner) => vec![*inner],
            Parts::Fan(fan) => {
                let fanning = node
                    .parent
                    .map(|edge| &tree.edges[edge].child_column)
                    .is_some_and(|fanning| fanning == column);
                if fanning {
                    fan.get(value).copied().into_iter().collect()
                } else {
                    fan.values().copied().collect()
                }
            }
        };
        let mut rows = Vec::new();
        for inner in inners {
            let Some(view) = self.views.get(&inner) else {
                continue;
            };
            for (key, entry) in view {
                if entry.shown == shown && join_value(&entry.row, column) == *value {
                    rows.push((inner, key.clone(), entry.row.clone()));
                }
            }
        }
        rows
    }

    /// Record that the page row `key` of `inner` is sent or not.
    fn mark_sent(&mut self, inner: SubId, key: &DataFrameKey, shown: bool) {
        if let Some(entry) = self
            .views
            .get_mut(&inner)
            .and_then(|view| view.get_mut(key))
        {
            entry.shown = shown;
        }
    }

    /// Registers a join subscription, sharing an identical tree's rows at once or registering a new tree's parts as their reads land.
    pub fn register_query(&mut self, query: MultiTableReadQuery) -> (SubId, Vec<MultiTableUpdate>) {
        let sub = SubId(self.next_sub);
        self.next_sub += 1;
        let mut out = Vec::new();
        if let Some(&tree_id) = self.by_spec.get(&query) {
            self.by_sub.insert(sub, tree_id);
            let served: Vec<(QueryPart, TableName, Vec<SubId>)> = {
                let tree = self.trees.get_mut(&tree_id).expect("indexed by spec");
                tree.subscribers.push(sub);
                tree.audience = OnceCell::new();
                tree.post_order
                    .iter()
                    .map(|part| {
                        let node = &tree.nodes[part];
                        (*part, node.query.table.clone(), node.inner_parts())
                    })
                    .collect()
            };
            for (part, table, inners) in &served {
                for inner in inners {
                    let Some(rows) = self.single.rows_for(*inner) else {
                        continue;
                    };
                    for (key, row) in rows {
                        if !self.shown_in(tree_id, part, &key, &row) {
                            continue;
                        }
                        out.push(MultiTableUpdate {
                            subs: Subs::One(sub),
                            table: table.clone(),
                            part: *part,
                            op: DataFrameOperation::Add(key, row),
                        });
                    }
                }
            }
            self.single.note_shared_snapshots(served.len() as u64);
            return (sub, out);
        }
        let tree_id = TreeId(self.next_tree);
        self.next_tree += 1;
        let spec = Rc::new(query);
        let mut tree = build_tree(spec.clone());
        tree.subscribers.push(sub);
        self.trees.insert(tree_id, tree);
        self.by_spec.insert(spec, tree_id);
        self.by_sub.insert(sub, tree_id);
        self.cause = Cause::Page;
        self.landing = None;
        self.register_part(tree_id, QueryPart::main(), &mut out);
        self.mark_dirty(tree_id);
        self.fetch_wanted();
        self.settle_pages(&mut out);
        (sub, out)
    }

    /// Registers the subtree at `part` once the children driving it are live, as a page or reading nothing when a loose edge drives it.
    #[allow(clippy::too_many_lines)]
    fn register_part(&mut self, tree_id: TreeId, part: QueryPart, out: &mut Vec<MultiTableUpdate>) {
        let (waiting, own, fanned, page, columns, loose) = {
            let tree = &self.trees[&tree_id];
            let node = &tree.nodes[&part];
            if node.is_registered() {
                return;
            }
            let waiting: Vec<QueryPart> = node
                .children
                .iter()
                .map(|&edge| &tree.edges[edge])
                .filter(|edge| edge.driver == Driver::Sub && !settled(tree, &edge.child))
                .map(|edge| edge.child)
                .collect();
            let loose: Vec<(ColumnName, Vec<Value>)> = tree
                .edges
                .iter()
                .filter(|edge| edge.loose && *edge.driven() == part)
                .map(|edge| {
                    (
                        edge.driven_column().clone(),
                        edge.counts.left.keys().cloned().collect(),
                    )
                })
                .collect();
            (
                waiting,
                node.query.clone(),
                node.fanned,
                node.page,
                join_columns(tree, &part),
                loose,
            )
        };
        if !waiting.is_empty() {
            for child in waiting {
                self.register_part(tree_id, child, out);
            }
            return;
        }
        for column in &columns {
            self.single.index_column(&own.table, column);
        }
        if fanned {
            let values = {
                let tree = &self.trees[&tree_id];
                let edge = tree.nodes[&part]
                    .parent
                    .expect("a fanned node has a parent");
                tree.leaves[&tree.edges[edge].leaf].members()
            };
            if let Some(node) = self
                .trees
                .get_mut(&tree_id)
                .and_then(|tree| tree.nodes.get_mut(&part))
            {
                node.parts = Parts::Fan(HashMap::new());
            }
            for value in values {
                self.register_value(tree_id, &part, value, out);
            }
        } else {
            let query = SingleTableReadQuery {
                filter: self.restricted_filter(tree_id, &part, None),
                ..own.clone()
            };
            let (inner, ops) = if !loose.is_empty() {
                (self.single.register_driven(query), Vec::new())
            } else {
                self.register_inner(query, page)
            };
            if let Some(node) = self
                .trees
                .get_mut(&tree_id)
                .and_then(|tree| tree.nodes.get_mut(&part))
            {
                node.parts = Parts::One(inner);
            }
            self.parts.insert(inner, (tree_id, part));
            for (column, values) in loose {
                if !values.is_empty() {
                    self.wanted.push((inner, column, values));
                }
            }
            for op in ops {
                self.emit(tree_id, &part, &own.table, op.clone(), out);
                if let DataFrameOperation::Add(key, row) = &op {
                    self.arrived(tree_id, &part, key, row, out);
                }
            }
        }
        if !self.part_pending(tree_id, &part) {
            self.landed(tree_id, &part, out);
        }
    }

    /// Registers one inner part, as a page or an ordinary subscription.
    fn register_inner(
        &mut self,
        query: SingleTableReadQuery,
        page: Option<PageRead>,
    ) -> (SubId, Vec<DataFrameOperation>) {
        match page {
            Some(read) => {
                let spec = PageSpec::new(read == PageRead::Whole, query.limit);
                self.single.register_page(query, spec)
            }
            None => self.single.register_query(query),
        }
    }

    /// Registers a fanned node's part for `value`, its filter narrowed to `column = value`.
    fn register_value(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        value: Value,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let (query, table, page) = {
            let tree = &self.trees[&tree_id];
            let node = &tree.nodes[part];
            let edge = node.parent.expect("a fanned node has a parent");
            let column = tree.edges[edge].child_column.clone();
            let narrowed = Where::And(vec![
                self.restricted_filter(tree_id, part, Some(edge)),
                Where::condition(column, ComparisonOperator::Eq, value.clone()),
            ]);
            (
                SingleTableReadQuery {
                    filter: narrowed,
                    ..node.query.clone()
                },
                node.query.table.clone(),
                node.page,
            )
        };
        let (inner, ops) = self.register_inner(query, page);
        if let Some(Parts::Fan(fan)) = self
            .trees
            .get_mut(&tree_id)
            .and_then(|tree| tree.nodes.get_mut(part))
            .map(|node| &mut node.parts)
        {
            fan.insert(value, inner);
        }
        self.parts.insert(inner, (tree_id, *part));
        for op in ops {
            self.emit(tree_id, part, &table, op.clone(), out);
            if let DataFrameOperation::Add(key, row) = &op {
                self.arrived(tree_id, part, key, row, out);
            }
        }
    }

    /// Unregisters a fanned node's part for `value`, marking the node live if that part's read was the last it waited for.
    fn unregister_value(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        value: &Value,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let Some(inner) = self
            .trees
            .get_mut(&tree_id)
            .and_then(|tree| tree.nodes.get_mut(part))
            .and_then(|node| match &mut node.parts {
                Parts::Fan(fan) => fan.remove(value),
                _ => None,
            })
        else {
            return;
        };
        let view = self.views.remove(&inner).unwrap_or_default();
        self.synced.remove(&inner);
        let table = self.trees[&tree_id].nodes[part].query.table.clone();
        for (key, entry) in view {
            if entry.shown {
                self.emit_raw(
                    tree_id,
                    part,
                    &table,
                    DataFrameOperation::Delete(key, entry.row.clone()),
                    out,
                );
                self.vanish(tree_id, part, &entry.row, out);
            }
        }
        let rows = self.single.rows_for(inner).unwrap_or_default();
        self.single.unregister_query(inner);
        self.parts.remove(&inner);
        for (key, row) in rows {
            self.departed(tree_id, part, &key, &row, out);
        }
        let waiting = self
            .trees
            .get(&tree_id)
            .and_then(|tree| tree.nodes.get(part))
            .is_some_and(|node| !node.live);
        if waiting && !self.part_pending(tree_id, part) {
            self.landed(tree_id, part, out);
        }
    }

    /// Whether any inner part of `part` still has a read out.
    fn part_pending(&self, tree_id: TreeId, part: &QueryPart) -> bool {
        self.trees
            .get(&tree_id)
            .and_then(|tree| tree.nodes.get(part))
            .is_some_and(|node| {
                node.inner_parts()
                    .into_iter()
                    .any(|inner| self.single.is_pending(inner))
            })
    }

    /// Marks `part` live, registers the children it drives, and releases a parent waiting on it.
    fn landed(&mut self, tree_id: TreeId, part: &QueryPart, out: &mut Vec<MultiTableUpdate>) {
        let (driven_children, waiting_parent) = {
            let Some(tree) = self.trees.get_mut(&tree_id) else {
                return;
            };
            let Some(node) = tree.nodes.get_mut(part) else {
                return;
            };
            if node.live {
                return;
            }
            node.live = true;
            let node = &tree.nodes[part];
            let driven_children: Vec<QueryPart> = node
                .children
                .iter()
                .map(|&edge| &tree.edges[edge])
                .filter(|edge| edge.driver == Driver::Main)
                .map(|edge| edge.child)
                .collect();
            let waiting_parent = waiting_above(tree, part);
            (driven_children, waiting_parent)
        };
        for child in driven_children {
            self.register_part(tree_id, child, out);
        }
        if let Some(parent) = waiting_parent {
            self.register_part(tree_id, parent, out);
        }
    }

    /// Lands a part's read through the inner engine, forwarding and cascading its arrivals like a write's and continuing registration.
    #[cfg(feature = "internals")]
    pub fn land_fetch(
        &mut self,
        fetch: &Fetch,
        rows: &[(DataFrameKey, DataFrameRow)],
    ) -> Vec<MultiTableUpdate> {
        let worst = super::frames::worst_of_full(fetch, rows);
        self.land_read(fetch, rows, worst.as_ref())
    }

    /// [`MultiTableIVM::land_fetch`] with the read's own coverage.
    pub fn land_read(
        &mut self,
        fetch: &Fetch,
        rows: &[(DataFrameKey, DataFrameRow)],
        worst_read: Option<&DataFrameRow>,
    ) -> Vec<MultiTableUpdate> {
        let readers = self.single.readers_of(fetch);
        let applied = match self.fanned_lookup(fetch, rows) {
            Some(sorted) => {
                let mut applied = self.single.land_read(fetch, &[], None);
                for (inner, rows) in sorted {
                    applied.extend(self.single.land_lookup(inner, &rows));
                }
                applied
            }
            None => self.single.land_read(fetch, rows, worst_read),
        };
        // A row read stands in for the write whose image was partial, recalls included.
        self.cause = match fetch.kind {
            FetchKind::Lookup | FetchKind::Row => Cause::Write,
            FetchKind::Narrowed if self.write_reads.remove(&fetch.id) => Cause::Write,
            _ => Cause::Page,
        };
        self.landing = (fetch.kind != FetchKind::Row).then_some(fetch.sub);
        let mut out = self.forward(applied);
        self.landing = None;
        self.lookups.remove(&fetch.id);
        if fetch.kind == FetchKind::Lookup {
            self.recall_above(fetch.sub, rows, &mut out);
        }
        for sub in &readers {
            if let Some((tree_id, _)) = self.parts.get(sub).cloned() {
                self.mark_dirty(tree_id);
            }
        }
        for sub in readers {
            let Some((tree_id, part)) = self.parts.get(&sub).cloned() else {
                continue;
            };
            let live = self
                .trees
                .get(&tree_id)
                .and_then(|tree| tree.nodes.get(&part))
                .is_some_and(|node| node.live);
            if !live && !self.part_pending(tree_id, &part) {
                self.landed(tree_id, &part, &mut out);
            }
        }
        self.fetch_wanted();
        self.settle_pages(&mut out);
        out
    }

    /// The rows of a lookup across a node's per-parent windows, sorted into them.
    fn fanned_lookup(
        &self,
        fetch: &Fetch,
        rows: &[(DataFrameKey, DataFrameRow)],
    ) -> Option<Sorted> {
        if fetch.kind != FetchKind::Lookup {
            return None;
        }
        let (tree_id, part) = self
            .lookups
            .get(&fetch.id)
            .or_else(|| self.parts.get(&fetch.sub))?;
        let tree = self.trees.get(tree_id)?;
        let node = &tree.nodes[part];
        let Parts::Fan(fan) = &node.parts else {
            return None;
        };
        let fanning = &tree.edges[node.parent?].child_column;
        let mut sorted: Sorted = Vec::new();
        for (key, row) in rows {
            let Some(&inner) = fan.get(&join_value(row, fanning)) else {
                continue;
            };
            match sorted.iter_mut().find(|(sub, _)| *sub == inner) {
                Some((_, rows)) => rows.push((key.clone(), row.clone())),
                None => sorted.push((inner, vec![(key.clone(), row.clone())])),
            }
        }
        Some(sorted)
    }

    /// How `edge`'s driven part is restricted, as `(loose, kept)`.
    fn restriction_of(&self, tree_id: TreeId, edge: usize) -> (bool, bool) {
        let e = &self.trees[&tree_id].edges[edge];
        (e.loose, e.kept)
    }

    /// The trees with a part reading `fetch`, each once.
    fn trees_reading(&self, fetch: &Fetch) -> Vec<TreeId> {
        let mut trees: Vec<TreeId> = Vec::new();
        for inner in self.single.readers_of(fetch) {
            if let Some((tree_id, _)) = self.parts.get(&inner)
                && !trees.contains(tree_id)
            {
                trees.push(*tree_id);
            }
        }
        trees
    }

    /// Takes the storage reads the inner parts asked for.
    pub fn take_requests(&mut self) -> Vec<Fetch> {
        self.single.take_requests()
    }

    /// A part's registered filter, gate leaves true, bound leaves replaced by their sets, and unnamed sets conjoined.
    fn restricted_filter(&self, tree_id: TreeId, part: &QueryPart, skip: Option<usize>) -> Where {
        self.filter_of(tree_id, part, skip, None)
    }

    /// A part's filter with `edge`'s restriction read as false, what a row must still satisfy once the edge stops admitting its value.
    fn filter_without(&self, tree_id: TreeId, part: &QueryPart, edge: usize) -> Where {
        self.filter_of(tree_id, part, None, Some(edge))
    }

    /// [`Self::restricted_filter`] with one edge's restriction optionally read as false.
    fn filter_of(
        &self,
        tree_id: TreeId,
        part: &QueryPart,
        skip: Option<usize>,
        without: Option<usize>,
    ) -> Where {
        let tree = &self.trees[&tree_id];
        let node = &tree.nodes[part];
        let mut filter = node.query.filter.clone();
        let mut true_leaves: Vec<&Condition> = node
            .gates
            .iter()
            .filter_map(|edge| tree.edges[*edge].gate.as_ref())
            .collect();
        let mut false_leaves: Vec<&Condition> = Vec::new();
        let mut conjoined: Vec<LeafKey> = Vec::new();
        let mut parts = Vec::new();
        for (index, edge) in tree
            .edges
            .iter()
            .enumerate()
            .filter(|(index, edge)| edge.driven() == part && Some(*index) != skip)
        {
            let absent = Some(index) == without;
            match (&edge.bound, edge.loose || absent) {
                (Some(leaf), true) if absent => false_leaves.push(leaf),
                (Some(leaf), true) => true_leaves.push(leaf),
                (Some(unbound), false) => {
                    let bound = leaf_condition(edge.driven_column(), &tree.leaves[&edge.leaf]);
                    filter.replace_condition(unbound, &bound);
                }
                (None, true) if absent => parts.push(Where::Or(Vec::new())),
                (None, true) => {}
                (None, false) if conjoined.contains(&edge.leaf) => {}
                (None, false) => {
                    conjoined.push(edge.leaf.clone());
                    parts.push(Where::Condition(leaf_condition(
                        edge.driven_column(),
                        &tree.leaves[&edge.leaf],
                    )));
                }
            }
        }
        if !true_leaves.is_empty() {
            filter = filter.assuming_true(&|leaf| true_leaves.contains(&leaf));
        }
        if !false_leaves.is_empty() {
            filter = leaves_false(filter, &|leaf| false_leaves.contains(&leaf));
        }
        parts.insert(0, unbound_exists_false(filter));
        Where::And(parts)
    }

    /// Removes a subscription, dropping its tree with the last subscriber.
    pub fn unregister_query(&mut self, sub: SubId) {
        let Some(tree_id) = self.by_sub.remove(&sub) else {
            return;
        };
        let Some(tree) = self.trees.get_mut(&tree_id) else {
            return;
        };
        tree.subscribers.retain(|subscriber| *subscriber != sub);
        tree.audience = OnceCell::new();
        if !tree.subscribers.is_empty() {
            return;
        }
        let Some(tree) = self.trees.remove(&tree_id) else {
            return;
        };
        self.lookups.retain(|_, (tree, _)| *tree != tree_id);
        self.by_spec.remove(&tree.spec);
        for node in tree.nodes.values() {
            for inner in node.inner_parts() {
                self.single.unregister_query(inner);
                self.parts.remove(&inner);
                self.views.remove(&inner);
                self.synced.remove(&inner);
            }
        }
    }

    /// Routes one write through the inner engine and forwards the operations to every subscriber of their trees.
    pub fn incremental_update(&mut self, write: &WriteQuery) -> Vec<MultiTableUpdate> {
        let applied = self.single.incremental_update(write);
        self.cause = Cause::Write;
        self.landing = None;
        let mut out = self.forward(applied);
        self.fetch_wanted();
        self.settle_pages(&mut out);
        out
    }

    /// Forwards the inner engine's operations, driven parts before drivers, diffing replace pairs and cascading arrivals and departures.
    #[allow(clippy::too_many_lines)]
    fn forward(&mut self, applied: Vec<SingleTableUpdate>) -> Vec<MultiTableUpdate> {
        let mut tagged: Vec<(TreeId, usize, QueryPart, SingleTableUpdate)> = Vec::new();
        for update in applied {
            let Some((tree_id, part)) = self.parts.get(&update.query).cloned() else {
                continue;
            };
            let Some(rank) = self
                .trees
                .get(&tree_id)
                .and_then(|tree| tree.rank.get(&part).copied())
            else {
                continue;
            };
            tagged.push((tree_id, rank, part, update));
        }
        tagged.sort_by_key(|(tree_id, rank, _, _)| (*tree_id, *rank));
        pair_moves(&mut tagged);
        let arriving: Vec<(SubId, DataFrameKey)> = tagged
            .iter()
            .filter(|(tree_id, _, _, update)| {
                matches!(update.op, DataFrameOperation::Add(_, _))
                    && self
                        .trees
                        .get(tree_id)
                        .is_some_and(|tree| tree.edges.iter().any(|edge| edge.is_inner))
            })
            .map(|(_, _, _, update)| (update.query, update.op.key().clone()))
            .collect();
        self.in_flight.extend(arriving);

        let mut out = Vec::new();
        let mut updates = tagged.into_iter().peekable();
        while let Some((tree_id, _, part, update)) = updates.next() {
            let paired_add = match (&update.op, updates.peek()) {
                (DataFrameOperation::Delete(key, _), Some((next_tree, _, next_part, next)))
                    if *next_tree == tree_id
                        && *next_part == part
                        && matches!(&next.op, DataFrameOperation::Add(next_key, _) if next_key == key) =>
                {
                    let (_, _, _, next) = updates.next().expect("peeked just above");
                    self.landed_in_flight(next.query, next.op.key());
                    Some(next.op)
                }
                _ => None,
            };
            if let DataFrameOperation::Add(key, _) = &update.op {
                self.landed_in_flight(update.query, key);
            }
            let table = update.table.clone();
            match (update.op, paired_add) {
                (DataFrameOperation::Delete(key, old), Some(add)) => {
                    let new = add.row().clone();
                    self.emit(
                        tree_id,
                        &part,
                        &table,
                        DataFrameOperation::Delete(key.clone(), old.clone()),
                        &mut out,
                    );
                    self.emit(tree_id, &part, &table, add, &mut out);
                    self.replaced(tree_id, &part, &key, &old, &new, &mut out);
                }
                (op @ DataFrameOperation::Add(_, _), _) => {
                    let (key, row) = (op.key().clone(), op.row().clone());
                    self.emit(tree_id, &part, &table, op, &mut out);
                    self.arrived(tree_id, &part, &key, &row, &mut out);
                }
                (op @ DataFrameOperation::Delete(_, _), None) => {
                    let (key, row) = (op.key().clone(), op.row().clone());
                    self.emit(tree_id, &part, &table, op, &mut out);
                    self.departed(tree_id, &part, &key, &row, &mut out);
                }
            }
        }
        out
    }

    /// The rows currently shown for one part of a subscription, for tests and debugging.
    #[cfg(feature = "internals")]
    pub fn rows_for(
        &self,
        sub: SubId,
        part: QueryPart,
    ) -> Option<HashMap<DataFrameKey, DataFrameRow>> {
        let tree_id = *self.by_sub.get(&sub)?;
        let tree = self.trees.get(&tree_id)?;
        let node = tree.nodes.get(&part)?;
        if !node.is_registered() {
            return None;
        }
        let mut shown = HashMap::new();
        for inner in node.inner_parts() {
            for (key, row) in self.single.rows_for(inner).unwrap_or_default() {
                if self.shown_in(tree_id, &part, &key, &row) {
                    shown.insert(key, row);
                }
            }
        }
        Some(shown)
    }

    /// The inner engine's routing counters.
    #[cfg(feature = "internals")]
    pub fn stats(&self) -> &IvmStats {
        self.single.stats()
    }

    /// A subscription's tree in words, one line per part, for tests and debugging.
    #[cfg(feature = "internals")]
    pub fn describe(&self, sub: SubId) -> Vec<String> {
        let Some(tree) = self.by_sub.get(&sub).and_then(|id| self.trees.get(id)) else {
            return Vec::new();
        };
        tree.post_order
            .iter()
            .map(|part| {
                let node = &tree.nodes[part];
                let parts: Vec<String> = match &node.parts {
                    Parts::Unregistered => vec!["unregistered".to_owned()],
                    Parts::One(inner) => vec![self.describe_inner(*inner, None)],
                    Parts::Fan(fan) => fan
                        .iter()
                        .map(|(value, inner)| self.describe_inner(*inner, Some(value)))
                        .collect(),
                };
                let above = node.parent.map(|edge| {
                    let counts = &tree.edges[edge].counts;
                    format!(
                        " left {:?} matched {:?} shown {:?}",
                        counts.left, counts.matched, counts.shown
                    )
                });
                format!(
                    "{part:?} {} live={} [{}]{}",
                    node.query.table,
                    node.live,
                    parts.join("; "),
                    above.unwrap_or_default()
                )
            })
            .collect()
    }

    /// One inner part in words, for [`Self::describe`].
    #[cfg(feature = "internals")]
    fn describe_inner(&self, inner: SubId, value: Option<&Value>) -> String {
        let rows = self.single.rows_for(inner).map_or(0, |rows| rows.len());
        let page = self
            .single
            .page_state(inner)
            .map(|(page, state)| {
                format!(
                    ", page {} candidates {} admitted {} rejected, round {} batch {}{}, {state}",
                    page.candidates.len(),
                    page.admitted.len(),
                    page.rejected.len(),
                    page.rounds,
                    page.batch,
                    if page.capped { " capped" } else { "" }
                )
            })
            .unwrap_or_default();
        format!(
            "{inner:?}{} shows {rows}, read out {}{page}",
            value
                .map(|value| format!(" for {value:?}"))
                .unwrap_or_default(),
            self.single.is_pending(inner)
        )
    }

    /// Checks every tree's counts and pages against the rows held, one line per disagreement; a test seam only.
    #[cfg(feature = "internals")]
    #[allow(clippy::too_many_lines)]
    pub fn audit(&self) -> Vec<String> {
        let mut problems = Vec::new();
        for (&tree_id, tree) in self.trees.iter() {
            let held = |part: &QueryPart| -> Vec<(DataFrameKey, DataFrameRow)> {
                tree.nodes[part]
                    .inner_parts()
                    .into_iter()
                    .flat_map(|inner| self.single.rows_for(inner).unwrap_or_default())
                    .collect()
            };
            for (part, node) in tree.nodes.iter() {
                if node.gates.is_empty() || upward_edge(tree, part).is_none() {
                    continue;
                }
                let open: HashSet<DataFrameKey> = held(part)
                    .into_iter()
                    .filter(|(_, row)| gate_open(tree, node, row))
                    .map(|(key, _)| key)
                    .collect();
                if open != node.risen {
                    problems.push(format!(
                        "tree {tree_id:?} part {part:?}: risen {:?}, open {:?}",
                        node.risen, open
                    ));
                }
            }
            let reading = tree.nodes.values().any(|node| {
                !node.is_registered()
                    || node
                        .inner_parts()
                        .into_iter()
                        .any(|inner| self.single.is_pending(inner))
            });
            for part in tree.pages.iter().filter(|_| !reading) {
                let node = &tree.nodes[part];
                for inner in node.inner_parts() {
                    let Some((page, state)) = self.single.page_state(inner) else {
                        continue;
                    };
                    let open = |key: &DataFrameKey| -> bool {
                        self.single
                            .row_image(inner, key)
                            .is_some_and(|row| gate_open(tree, node, &row))
                    };
                    if !page.candidates.is_empty() {
                        problems.push(format!(
                            "tree {tree_id:?} part {part:?} {inner:?}: candidates left {:?} ({state})",
                            page.candidates
                        ));
                    }
                    let closed: Vec<&DataFrameKey> =
                        page.admitted.iter().filter(|key| !open(key)).collect();
                    if !closed.is_empty() {
                        problems.push(format!(
                            "tree {tree_id:?} part {part:?} {inner:?}: admitted with the gate closed {closed:?} ({state})"
                        ));
                    }
                    let opened: Vec<&DataFrameKey> =
                        page.rejected.iter().filter(|key| open(key)).collect();
                    if !opened.is_empty() {
                        problems.push(format!(
                            "tree {tree_id:?} part {part:?} {inner:?}: kept apart with the gate open {opened:?} ({state})"
                        ));
                    }
                    let prefix: HashSet<DataFrameKey> =
                        self.single.client_prefix(inner).into_iter().collect();
                    let view: HashSet<DataFrameKey> = self
                        .views
                        .get(&inner)
                        .map(|view| view.keys().cloned().collect())
                        .unwrap_or_default();
                    if prefix != view {
                        problems.push(format!(
                            "tree {tree_id:?} part {part:?} {inner:?}: view {view:?}, the page shows {prefix:?} ({state})"
                        ));
                    }
                }
            }
            for (index, edge) in tree.edges.iter().enumerate() {
                let tally = |rows: Vec<(DataFrameKey, DataFrameRow)>, column: &ColumnName| {
                    let mut counts: HashMap<Value, u64> = HashMap::new();
                    for (_, row) in rows {
                        *counts.entry(join_value(&row, column)).or_insert(0) += 1;
                    }
                    counts
                };
                let risen_rows = |part: &QueryPart| -> Vec<(DataFrameKey, DataFrameRow)> {
                    let node = &tree.nodes[part];
                    held(part)
                        .into_iter()
                        .filter(|(key, _)| node.gates.is_empty() || node.risen.contains(key))
                        .collect()
                };
                let left = match edge.driver {
                    Driver::Main => tally(held(&edge.parent), &edge.parent_column),
                    Driver::Sub => tally(risen_rows(&edge.child), &edge.child_column),
                };
                if left != edge.counts.left {
                    problems.push(format!(
                        "tree {tree_id:?} edge {index}: left {:?}, rows give {:?}",
                        edge.counts.left, left
                    ));
                }
                if edge.gates_parent() {
                    let matched = tally(risen_rows(&edge.child), &edge.child_column);
                    if matched != edge.counts.matched {
                        problems.push(format!(
                            "tree {tree_id:?} edge {index}: matched {:?}, rows give {:?}",
                            edge.counts.matched, matched
                        ));
                    }
                }
                let shown_rows = held(&edge.parent)
                    .into_iter()
                    .filter(|(key, row)| self.shown_in(tree_id, &edge.parent, key, row))
                    .collect();
                let shown = tally(shown_rows, &edge.parent_column);
                if shown != edge.counts.shown {
                    problems.push(format!(
                        "tree {tree_id:?} edge {index}: shown {:?}, rows give {:?}",
                        edge.counts.shown, shown
                    ));
                }
            }
        }
        problems
    }

    /// Forwards one part operation to every subscriber unless the row is not shown, page rows going through the view instead.
    fn emit(
        &self,
        tree_id: TreeId,
        part: &QueryPart,
        table: &TableName,
        op: DataFrameOperation,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let Some(tree) = self.trees.get(&tree_id) else {
            return;
        };
        if is_page(tree, part) || !self.shown_in(tree_id, part, op.key(), op.row()) {
            return;
        }
        self.emit_raw(tree_id, part, table, op, out);
    }

    /// Forwards one operation to the tree's whole subscriber list at once.
    fn emit_raw(
        &self,
        tree_id: TreeId,
        part: &QueryPart,
        table: &TableName,
        op: DataFrameOperation,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let Some(tree) = self.trees.get(&tree_id) else {
            return;
        };
        out.push(MultiTableUpdate {
            subs: tree
                .audience
                .get_or_init(|| Subs::of(&tree.subscribers))
                .clone(),
            table: table.clone(),
            part: *part,
            op,
        });
    }

    /// A row now held by `part`: it references its values below, rises above when its gate is open, and counts below when shown.
    fn arrived(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        key: &DataFrameKey,
        row: &DataFrameRow,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        if let Some((edge, inner)) = self.page_child(tree_id, part, row)
            && !self.referenced(tree_id, part, edge, row)
        {
            if self.cause == Cause::Write {
                let value = join_value(row, &self.trees[&tree_id].edges[edge].child_column);
                self.recall(tree_id, edge, &value, out);
            }
            self.single.remove_row(inner, key);
            return;
        }
        let (page, rises) = {
            let tree = &self.trees[&tree_id];
            (
                is_page(tree, part),
                acts_above(tree, part) && gate_open(tree, &tree.nodes[part], row),
            )
        };
        let shown = !page && self.shown_in(tree_id, part, key, row);
        self.touch_page(tree_id, part);
        if page {
            self.sync_row(tree_id, part, key, row);
        }
        if rises {
            self.rise(tree_id, part, key, row, out);
        }
        for (edge, column) in downward_edges(&self.trees[&tree_id], part) {
            self.reference(tree_id, edge, join_value(row, &column), out);
        }
        if shown {
            self.appear(tree_id, part, row, out);
        }
    }

    /// A row no longer held by `part`, the mirror of [`Self::arrived`].
    fn departed(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        key: &DataFrameKey,
        row: &DataFrameRow,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        self.touch_page(tree_id, part);
        if !is_page(&self.trees[&tree_id], part) && self.shown_in(tree_id, part, key, row) {
            self.vanish(tree_id, part, row, out);
        }
        self.sink(tree_id, part, key, row, out);
        for (edge, column) in downward_edges(&self.trees[&tree_id], part) {
            self.release(tree_id, edge, &join_value(row, &column), out);
        }
    }

    /// A row of `part` replaced in place, moving references only where a join value changed, new before old.
    #[allow(clippy::too_many_lines)]
    fn replaced(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        key: &DataFrameKey,
        old: &DataFrameRow,
        new: &DataFrameRow,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        if let Some((edge, inner)) = self.page_child(tree_id, part, new)
            && !self.referenced(tree_id, part, edge, new)
        {
            self.departed(tree_id, part, key, old, out);
            if self.cause == Cause::Write {
                let value = join_value(new, &self.trees[&tree_id].edges[edge].child_column);
                self.recall(tree_id, edge, &value, out);
            }
            self.single.remove_row(inner, key);
            return;
        }
        let page = is_page(&self.trees[&tree_id], part);
        let (was, is) = if page {
            let tree = &self.trees[&tree_id];
            let entry = part_inner(tree, part, new)
                .and_then(|inner| self.views.get(&inner))
                .and_then(|view| view.get(key));
            (
                entry.is_some_and(|entry| entry.shown),
                entry.is_some() && under_shown_parent(tree, part, new),
            )
        } else {
            (
                self.shown_in(tree_id, part, key, old),
                self.shown_in(tree_id, part, key, new),
            )
        };
        if page {
            let table = self.trees[&tree_id].nodes[part].query.table.clone();
            if was {
                self.emit_raw(
                    tree_id,
                    part,
                    &table,
                    DataFrameOperation::Delete(key.clone(), old.clone()),
                    out,
                );
            }
            if is {
                self.emit_raw(
                    tree_id,
                    part,
                    &table,
                    DataFrameOperation::Add(key.clone(), new.clone()),
                    out,
                );
            }
            if let Some(entry) = part_inner(&self.trees[&tree_id], part, new)
                .and_then(|inner| self.views.get_mut(&inner))
                .and_then(|view| view.get_mut(key))
            {
                entry.row = new.clone();
                entry.shown = is;
            }
        }
        self.touch_page(tree_id, part);
        for (edge, column) in downward_edges(&self.trees[&tree_id], part) {
            let old_value = join_value(old, &column);
            let new_value = join_value(new, &column);
            if old_value != new_value {
                self.reference(tree_id, edge, new_value, out);
                self.release(tree_id, edge, &old_value, out);
            }
        }
        if let Some((_, column, _)) = upward_edge(&self.trees[&tree_id], part) {
            let had = self.has_risen(tree_id, part, key);
            let open = {
                let tree = &self.trees[&tree_id];
                gate_open(tree, &tree.nodes[part], new)
            };
            let moved = join_value(old, &column) != join_value(new, &column);
            match (had, open) {
                (true, true) if moved => {
                    self.rise_value(tree_id, part, new, out);
                    self.sink_value(tree_id, part, old, out);
                }
                (true, false) => self.sink(tree_id, part, key, old, out),
                (false, true) => self.rise(tree_id, part, key, new, out),
                _ => {}
            }
        }
        for edge in self.trees[&tree_id].nodes[part].children.clone() {
            let column = self.trees[&tree_id].edges[edge].parent_column.clone();
            let old_value = join_value(old, &column);
            let new_value = join_value(new, &column);
            if was && is && old_value == new_value {
                continue;
            }
            if is {
                self.show(tree_id, edge, new_value, out);
            }
            if was {
                self.hide(tree_id, edge, &old_value, out);
            }
        }
        if page {
            self.sync_row(tree_id, part, key, new);
        }
    }

    /// The edge and inner part when `part` is the driven side of an inner edge a page decides.
    fn page_child(
        &self,
        tree_id: TreeId,
        part: &QueryPart,
        row: &DataFrameRow,
    ) -> Option<(usize, SubId)> {
        let tree = &self.trees[&tree_id];
        let node = &tree.nodes[part];
        let index = node.parent?;
        let edge = &tree.edges[index];
        if node.fanned || !(edge.loose || edge.kept) {
            return None;
        }
        Some((index, part_inner(tree, part, row)?))
    }

    /// Recalls the driver for each join value a lookup brought below a page, so its effect climbs to the page.
    fn recall_above(
        &mut self,
        sub: SubId,
        rows: &[(DataFrameKey, DataFrameRow)],
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let Some((tree_id, part)) = self.parts.get(&sub).cloned() else {
            return;
        };
        let (edge, column) = {
            let tree = &self.trees[&tree_id];
            let node = &tree.nodes[&part];
            let Some(index) = node.parent else {
                return;
            };
            let edge = &tree.edges[index];
            if node.fanned || !(edge.loose || edge.kept) {
                return;
            }
            (index, edge.child_column.clone())
        };
        let mut values: Vec<Value> = Vec::new();
        for (_, row) in rows {
            let value = join_value(row, &column);
            if !values.contains(&value) {
                values.push(value);
            }
        }
        for value in values {
            self.recall(tree_id, edge, &value, out);
        }
    }

    /// Whether `row` is to be held: a held driver row carries its value, or another branch of the filter admits it.
    fn referenced(
        &self,
        tree_id: TreeId,
        part: &QueryPart,
        edge: usize,
        row: &DataFrameRow,
    ) -> bool {
        let e = &self.trees[&tree_id].edges[edge];
        let value = join_value(row, &e.child_column);
        if e.counts.left.contains_key(&value) {
            return true;
        }
        e.bound.is_some() && evaluate(&self.filter_without(tree_id, part, edge), &row.data, &mut 0)
    }

    /// Has the driver decide its rows with `value` again after a write on the driven side, from memory for a page read whole and by lookup for one read in batches.
    fn recall(
        &mut self,
        tree_id: TreeId,
        edge: usize,
        value: &Value,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let (column, driver, read, driver_parts) = {
            let tree = &self.trees[&tree_id];
            let e = &tree.edges[edge];
            let driver = &tree.nodes[&e.parent];
            (
                e.parent_column.clone(),
                e.parent,
                driver.page,
                driver.inner_parts(),
            )
        };
        let held_by = |this: &Self, inner: SubId| -> Vec<DataFrameKey> {
            this.single
                .rows_matching(inner, column.as_str(), value)
                .into_iter()
                .map(|(key, _)| key)
                .collect()
        };
        match read {
            Some(PageRead::Whole) => {
                for inner in driver_parts {
                    let held = held_by(self, inner);
                    if held.is_empty() {
                        continue;
                    }
                    let ops = self.single.enroll_rows(inner, &held);
                    let forwarded = self.forward(ops);
                    out.extend(forwarded);
                }
            }
            Some(PageRead::Batched) => {
                if self.trees[&tree_id].edges[edge].dropped.contains(value) {
                    self.lookup(tree_id, &driver, &column, value);
                }
            }
            None => {
                for inner in driver_parts {
                    if held_by(self, inner).is_empty() {
                        self.single
                            .lookup(inner, column.as_str(), std::slice::from_ref(value));
                    }
                }
            }
        }
    }

    /// Asks storage once for the rows of page `part` on `value`, landing them as candidates.
    fn lookup(&mut self, tree_id: TreeId, part: &QueryPart, column: &ColumnName, value: &Value) {
        let (issuer, query) = {
            let tree = &self.trees[&tree_id];
            let node = &tree.nodes[part];
            let issuer = node.inner_parts().first().copied();
            let skip = if node.fanned { node.parent } else { None };
            let filter = Where::And(vec![
                self.restricted_filter(tree_id, part, skip),
                Where::condition(
                    column.clone(),
                    ComparisonOperator::In,
                    Value::List(vec![value.clone()]),
                ),
            ]);
            (
                issuer,
                SingleTableReadQuery {
                    filter,
                    limit: self.single.row_limit() as u32,
                    ..node.query.clone()
                },
            )
        };
        if let Some(id) = issuer.and_then(|issuer| self.single.lookup_query(issuer, query)) {
            self.lookups.insert(id, (tree_id, *part));
        }
    }

    /// Brings a page's verdict on one row in line with its gate, and queues the tree for a view sync.
    fn sync_row(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        key: &DataFrameKey,
        row: &DataFrameRow,
    ) {
        let (inner, open) = {
            let tree = &self.trees[&tree_id];
            (
                part_inner(tree, part, row),
                gate_open(tree, &tree.nodes[part], row),
            )
        };
        let Some(inner) = inner else {
            return;
        };
        let changed = if open {
            self.single.admit(inner, key)
        } else {
            self.single.unadmit(inner, key)
        };
        if changed {
            self.mark_dirty(tree_id);
        }
    }

    /// Ships the changes of every page view of `tree_id`, every departure before any arrival.
    #[allow(clippy::too_many_lines)]
    fn sync_views(&mut self, tree_id: TreeId, out: &mut Vec<MultiTableUpdate>) {
        let pages: Vec<(QueryPart, TableName, Vec<SubId>)> = match self.trees.get(&tree_id) {
            Some(tree) => tree
                .pages
                .iter()
                .map(|part| {
                    let node = &tree.nodes[part];
                    (*part, node.query.table.clone(), node.inner_parts())
                })
                .collect(),
            None => return,
        };
        for (part, table, inners) in pages {
            let mut left: Vec<(DataFrameKey, DataFrameRow)> = Vec::new();
            let mut entered: Vec<(DataFrameKey, DataFrameRow)> = Vec::new();
            for inner in inners {
                let version = self.single.window_version(inner);
                if version.is_some() && version == self.synced.get(&inner).copied() {
                    continue;
                }
                let now = self.single.client_prefix(inner);
                let kept: HashSet<&DataFrameKey> = now.iter().collect();
                if let Some(view) = self.views.get_mut(&inner) {
                    view.retain(|key, entry| {
                        let stays = kept.contains(key);
                        if !stays && entry.shown {
                            left.push((key.clone(), entry.row.clone()));
                        }
                        stays
                    });
                }
                if let Some(version) = version {
                    self.synced.insert(inner, version);
                }
                for key in now {
                    if self
                        .views
                        .get(&inner)
                        .is_some_and(|view| view.contains_key(&key))
                    {
                        continue;
                    }
                    let Some(row) = self.single.row_image(inner, &key) else {
                        continue;
                    };
                    let shown = under_shown_parent(&self.trees[&tree_id], &part, &row);
                    self.views.entry(inner).or_default().insert(
                        key.clone(),
                        ViewRow {
                            row: row.clone(),
                            shown,
                        },
                    );
                    if shown {
                        entered.push((key, row));
                    }
                }
            }
            for (key, row) in left {
                self.emit_raw(
                    tree_id,
                    &part,
                    &table,
                    DataFrameOperation::Delete(key, row.clone()),
                    out,
                );
                self.vanish(tree_id, &part, &row, out);
            }
            for (key, row) in entered {
                self.emit_raw(
                    tree_id,
                    &part,
                    &table,
                    DataFrameOperation::Add(key, row.clone()),
                    out,
                );
                self.appear(tree_id, &part, &row, out);
            }
        }
    }

    /// Marks the row's `Add` as reached, so it is no longer in flight.
    fn landed_in_flight(&mut self, inner: SubId, key: &DataFrameKey) {
        if !self.in_flight.is_empty() {
            self.in_flight.remove(&(inner, key.clone()));
        }
    }

    /// Notes that a tree's page rows moved, so its pages settle before the step returns.
    fn touch_page(&mut self, tree_id: TreeId, _part: &QueryPart) {
        self.mark_dirty(tree_id);
    }

    /// Queues `tree_id` for settling if it has a page.
    fn mark_dirty(&mut self, tree_id: TreeId) {
        let paged = self
            .trees
            .get(&tree_id)
            .is_some_and(|tree| !tree.pages.is_empty());
        if paged && self.queued.insert(tree_id) {
            self.dirty.push(tree_id);
        }
    }

    /// Settles every queued tree's pages, in rounds up to [`SETTLE_ROUNDS`] per pass.
    fn settle_pages(&mut self, out: &mut Vec<MultiTableUpdate>) {
        self.cause = Cause::Page;
        self.landing = None;
        let mut passes = 0usize;
        while passes < SETTLE_ROUNDS
            && let Some(tree_id) = self.dirty.pop()
        {
            self.queued.remove(&tree_id);
            passes += 1;
            for _ in 0..SETTLE_ROUNDS {
                self.sync_views(tree_id, out);
                if !self.settle_tree(tree_id, out) {
                    break;
                }
            }
        }
    }

    /// One settle round for a tree's pages once none of its reads is out; reports whether anything moved.
    #[allow(clippy::too_many_lines)]
    fn settle_tree(&mut self, tree_id: TreeId, out: &mut Vec<MultiTableUpdate>) -> bool {
        let Some(tree) = self.trees.get(&tree_id) else {
            return false;
        };
        let reading = tree.nodes.values().any(|node| {
            !node.is_registered()
                || node
                    .inner_parts()
                    .into_iter()
                    .any(|inner| self.single.is_pending(inner))
        });
        if reading {
            return false;
        }
        let mut verdicts: Vec<(SubId, HashSet<DataFrameKey>)> = Vec::new();
        let mut open: Vec<(SubId, DataFrameKey)> = Vec::new();
        let mut dropped: Vec<(usize, Value)> = Vec::new();
        for part in &tree.pages {
            let node = &tree.nodes[part];
            let recalled: Vec<usize> = if node.page == Some(PageRead::Batched) {
                node.children
                    .iter()
                    .copied()
                    .filter(|edge| tree.edges[*edge].loose)
                    .collect()
            } else {
                Vec::new()
            };
            for inner in node.inner_parts() {
                if self.single.page_round_idle(inner) {
                    continue;
                }
                let mut rejected = HashSet::new();
                for key in self.single.page_candidates(inner) {
                    let Some(row) = self.single.row_image(inner, &key) else {
                        continue;
                    };
                    if gate_open(tree, node, &row) {
                        open.push((inner, key));
                    } else {
                        for &edge in &recalled {
                            dropped.push((edge, join_value(&row, &tree.edges[edge].parent_column)));
                        }
                        rejected.insert(key);
                    }
                }
                verdicts.push((inner, rejected));
            }
        }
        if let Some(tree) = self.trees.get_mut(&tree_id) {
            for (edge, value) in dropped {
                tree.edges[edge].dropped.insert(value);
            }
        }
        for (inner, key) in open {
            self.single.admit(inner, &key);
        }
        let mut moved = false;
        for (inner, rejected) in verdicts {
            let ops = self.single.finish_round(inner, rejected);
            if ops.is_empty() {
                continue;
            }
            moved = true;
            let forwarded = self.forward(ops);
            out.extend(forwarded);
            self.fetch_wanted();
        }
        let capped = self.trees[&tree_id]
            .pages
            .iter()
            .flat_map(|part| self.trees[&tree_id].nodes[part].inner_parts())
            .any(|inner| self.single.page_capped(inner));
        if let Some(tree) = self.trees.get_mut(&tree_id) {
            if capped && !tree.capped {
                tree.capped = true;
                self.capped.extend(tree.subscribers.iter().copied());
            } else if !capped {
                tree.capped = false;
            }
        }
        self.sync_views(tree_id, out);
        moved
    }

    /// Whether `key` of `part` is counted on the edge above it.
    fn has_risen(&self, tree_id: TreeId, part: &QueryPart, key: &DataFrameKey) -> bool {
        let node = &self.trees[&tree_id].nodes[part];
        node.gates.is_empty() || node.risen.contains(key)
    }

    /// A row whose gate opened starts acting on the edge above, recorded so it leaves exactly what it entered.
    fn rise(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        key: &DataFrameKey,
        row: &DataFrameRow,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        if !acts_above(&self.trees[&tree_id], part) {
            return;
        }
        let recorded = self
            .trees
            .get_mut(&tree_id)
            .and_then(|tree| tree.nodes.get_mut(part))
            .is_some_and(|node| node.gates.is_empty() || node.risen.insert(key.clone()));
        if recorded {
            self.rise_value(tree_id, part, row, out);
        }
    }

    /// A row stops acting on the edge above, the mirror of [`Self::rise`].
    fn sink(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        key: &DataFrameKey,
        row: &DataFrameRow,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        if !acts_above(&self.trees[&tree_id], part) {
            return;
        }
        let recorded = self
            .trees
            .get_mut(&tree_id)
            .and_then(|tree| tree.nodes.get_mut(part))
            .is_some_and(|node| node.gates.is_empty() || node.risen.remove(key));
        if recorded {
            self.sink_value(tree_id, part, row, out);
        }
    }

    /// Count `row`'s join value on the edge above `part`.
    fn rise_value(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        row: &DataFrameRow,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let Some((edge, column, drives)) = upward_edge(&self.trees[&tree_id], part) else {
            return;
        };
        let value = join_value(row, &column);
        if drives {
            self.reference(tree_id, edge, value, out);
        } else {
            self.matched_in(tree_id, edge, value, out);
        }
    }

    /// Stop counting `row`'s join value on the edge above `part`.
    fn sink_value(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        row: &DataFrameRow,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let Some((edge, column, drives)) = upward_edge(&self.trees[&tree_id], part) else {
            return;
        };
        let value = join_value(row, &column);
        if drives {
            self.release(tree_id, edge, &value, out);
        } else {
            self.matched_out(tree_id, edge, &value, out);
        }
    }

    /// A shown row counts on every edge below, admitting the children it uncovers.
    fn appear(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        row: &DataFrameRow,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        for edge in self.trees[&tree_id].nodes[part].children.clone() {
            let column = self.trees[&tree_id].edges[edge].parent_column.clone();
            self.show(tree_id, edge, join_value(row, &column), out);
        }
    }

    /// A shown row of `part` is going: the mirror of [`Self::appear`].
    fn vanish(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        row: &DataFrameRow,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        for edge in self.trees[&tree_id].nodes[part].children.clone() {
            let column = self.trees[&tree_id].edges[edge].parent_column.clone();
            self.hide(tree_id, edge, &join_value(row, &column), out);
        }
    }

    /// One more shown parent row carries `value`; on the crossing from zero, admits the child rows held for it.
    fn show(
        &mut self,
        tree_id: TreeId,
        edge: usize,
        value: Value,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let Some(counts) = self.counts_mut(tree_id, edge) else {
            return;
        };
        let count = counts.shown.entry(value.clone()).or_insert(0);
        *count += 1;
        if *count != 1 || !self.trees[&tree_id].edges[edge].gates_child() {
            return;
        }
        let (child, column) = {
            let edge = &self.trees[&tree_id].edges[edge];
            (edge.child, edge.child_column.clone())
        };
        let table = self.trees[&tree_id].nodes[&child].query.table.clone();
        if is_page(&self.trees[&tree_id], &child) {
            for (inner, key, row) in self.view_rows(tree_id, &child, &column, &value, false) {
                self.mark_sent(inner, &key, true);
                self.emit_raw(
                    tree_id,
                    &child,
                    &table,
                    DataFrameOperation::Add(key, row.clone()),
                    out,
                );
                self.appear(tree_id, &child, &row, out);
            }
            return;
        }
        for (key, row) in self.rows_of_value(tree_id, &child, &column, &value) {
            if !self.visible(tree_id, &child, &key, &row) {
                continue;
            }
            self.emit_raw(
                tree_id,
                &child,
                &table,
                DataFrameOperation::Add(key, row.clone()),
                out,
            );
            self.appear(tree_id, &child, &row, out);
        }
    }

    /// One fewer shown parent row carries `value`; on the crossing to zero, retracts the child rows before the count drops.
    fn hide(
        &mut self,
        tree_id: TreeId,
        edge: usize,
        value: &Value,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let crossing = self
            .trees
            .get(&tree_id)
            .and_then(|tree| tree.edges.get(edge))
            .is_some_and(|e| e.gates_child() && e.counts.shown.get(value).copied() == Some(1));
        if crossing {
            let (child, column) = {
                let edge = &self.trees[&tree_id].edges[edge];
                (edge.child, edge.child_column.clone())
            };
            let table = self.trees[&tree_id].nodes[&child].query.table.clone();
            if is_page(&self.trees[&tree_id], &child) {
                for (inner, key, row) in self.view_rows(tree_id, &child, &column, value, true) {
                    self.mark_sent(inner, &key, false);
                    self.emit_raw(
                        tree_id,
                        &child,
                        &table,
                        DataFrameOperation::Delete(key, row.clone()),
                        out,
                    );
                    self.vanish(tree_id, &child, &row, out);
                }
            } else {
                for (key, row) in self.rows_of_value(tree_id, &child, &column, value) {
                    if !self.visible(tree_id, &child, &key, &row) {
                        continue;
                    }
                    self.emit_raw(
                        tree_id,
                        &child,
                        &table,
                        DataFrameOperation::Delete(key, row.clone()),
                        out,
                    );
                    self.vanish(tree_id, &child, &row, out);
                }
            }
        }
        Self::drop_in(
            self.counts_mut(tree_id, edge)
                .map(|counts| &mut counts.shown),
            value,
        );
    }

    /// One more held child row carries `value` on a main-driven inner edge; on the crossing from zero, opens the parent rows' gates and recalls under a write.
    fn matched_in(
        &mut self,
        tree_id: TreeId,
        edge: usize,
        value: Value,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let crossing = self
            .trees
            .get(&tree_id)
            .and_then(|tree| tree.edges.get(edge))
            .is_none_or(|e| !e.counts.matched.contains_key(&value));
        let bump = |this: &mut Self| {
            if let Some(counts) = this.counts_mut(tree_id, edge) {
                *counts.matched.entry(value.clone()).or_insert(0) += 1;
            }
        };
        if crossing {
            let (parent, column) = {
                let e = &self.trees[&tree_id].edges[edge];
                (e.parent, e.parent_column.clone())
            };
            self.regate(tree_id, &parent, &column, &value, out, bump);
            if self.recalls(tree_id, edge) {
                self.recall(tree_id, edge, &value, out);
            }
        } else {
            bump(self);
        }
    }

    /// One fewer held child row carries `value`, the mirror of [`Self::matched_in`].
    fn matched_out(
        &mut self,
        tree_id: TreeId,
        edge: usize,
        value: &Value,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let crossing = self
            .trees
            .get(&tree_id)
            .and_then(|tree| tree.edges.get(edge))
            .is_some_and(|e| e.counts.matched.get(value).copied() == Some(1));
        let drop = |this: &mut Self| {
            Self::drop_in(
                this.counts_mut(tree_id, edge)
                    .map(|counts| &mut counts.matched),
                value,
            );
        };
        if crossing {
            let (parent, column) = {
                let e = &self.trees[&tree_id].edges[edge];
                (e.parent, e.parent_column.clone())
            };
            self.regate(tree_id, &parent, &column, value, out, drop);
        } else {
            drop(self);
        }
    }

    /// Applies a zero crossing and re-gates the rows on `value`, first what the client sees, then what the rows count for above.
    fn regate(
        &mut self,
        tree_id: TreeId,
        part: &QueryPart,
        column: &ColumnName,
        value: &Value,
        out: &mut Vec<MultiTableUpdate>,
        change: impl FnOnce(&mut Self),
    ) {
        let page = is_page(&self.trees[&tree_id], part);
        let rows = self.rows_of_value(tree_id, part, column, value);
        let was: Vec<bool> = rows
            .iter()
            .map(|(key, row)| !page && self.shown_in(tree_id, part, key, row))
            .collect();
        change(self);
        if rows.is_empty() {
            return;
        }
        self.touch_page(tree_id, part);
        let table = self.trees[&tree_id].nodes[part].query.table.clone();
        for ((key, row), was) in rows.iter().zip(was) {
            if page {
                self.sync_row(tree_id, part, key, row);
                continue;
            }
            let is = self.shown_in(tree_id, part, key, row);
            if !was && is {
                self.emit_raw(
                    tree_id,
                    part,
                    &table,
                    DataFrameOperation::Add(key.clone(), row.clone()),
                    out,
                );
                self.appear(tree_id, part, row, out);
            } else if was && !is {
                self.emit_raw(
                    tree_id,
                    part,
                    &table,
                    DataFrameOperation::Delete(key.clone(), row.clone()),
                    out,
                );
                self.vanish(tree_id, part, row, out);
            }
        }
        if upward_edge(&self.trees[&tree_id], part).is_none() {
            return;
        }
        for (key, row) in &rows {
            let open = {
                let tree = &self.trees[&tree_id];
                gate_open(tree, &tree.nodes[part], row)
            };
            if open {
                self.rise(tree_id, part, key, row, out);
            } else {
                self.sink(tree_id, part, key, row, out);
            }
        }
    }

    /// A driver row now carries `value`; on the crossing from zero, adds it to the set and gathers it for the step's narrowed read.
    fn reference(
        &mut self,
        tree_id: TreeId,
        edge: usize,
        value: Value,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let crossing = self.left_count(tree_id, edge, &value) == 0;
        let bump = |this: &mut Self| this.left_bump(tree_id, edge, value.clone());
        match self.gated_driven_parent(tree_id, edge).filter(|_| crossing) {
            Some((parent, column)) => self.regate(tree_id, &parent, &column, &value, out, bump),
            None => bump(self),
        }
        if !crossing {
            return;
        }
        if !referenced_by_all(&self.trees[&tree_id], edge, &value) {
            return;
        }
        let (driven, column, key) = self.leaf_of(tree_id, edge);
        let (loose, kept) = self.restriction_of(tree_id, edge);
        let set = self.trees[&tree_id].leaves[&key].clone();
        let node = &self.trees[&tree_id].nodes[&driven];
        if !node.is_registered() {
            if !loose {
                set.insert(&value);
            }
            return;
        }
        if node.fanned && node.parent == Some(edge) {
            if set.insert(&value) {
                self.register_value(tree_id, &driven, value, out);
            }
            return;
        }
        let inners = node.inner_parts();
        let Some(first) = inners.first().copied() else {
            if !loose {
                set.insert(&value);
            }
            return;
        };
        let filed = self
            .single
            .set_insert(first, &leaf_condition(&column, &set), &value);
        if !filed && !loose && !kept {
            return;
        }
        for inner in inners {
            match self
                .wanted
                .iter_mut()
                .find(|(sub, wanted, _)| *sub == inner && *wanted == column)
            {
                Some((_, _, values)) => values.push(value.clone()),
                None => self
                    .wanted
                    .push((inner, column.clone(), vec![value.clone()])),
            }
        }
    }

    /// Asks for every value referenced since the last call, one narrowed read per driven part and column.
    fn fetch_wanted(&mut self) {
        for (inner, column, values) in std::mem::take(&mut self.wanted) {
            if let Some(id) = self.single.fetch(inner, column.as_str(), &values)
                && self.cause == Cause::Write
            {
                self.write_reads.insert(id);
            }
        }
    }

    /// A driver row no longer carries `value`; on the crossing to zero, removes it from the set and prunes the driven rows the filter no longer admits.
    #[allow(clippy::too_many_lines)]
    fn release(
        &mut self,
        tree_id: TreeId,
        edge: usize,
        value: &Value,
        out: &mut Vec<MultiTableUpdate>,
    ) {
        let crossing = self.left_count(tree_id, edge, value) == 1;
        let drop = |this: &mut Self| this.left_drop(tree_id, edge, value);
        match self.gated_driven_parent(tree_id, edge).filter(|_| crossing) {
            Some((parent, column)) => self.regate(tree_id, &parent, &column, value, out, drop),
            None => drop(self),
        }
        if !crossing {
            return;
        }
        let (driven, column, key) = self.leaf_of(tree_id, edge);
        let unfiled = {
            let (loose, kept) = self.restriction_of(tree_id, edge);
            !loose && !kept
        };
        let set = self.trees[&tree_id].leaves[&key].clone();
        if unfiled && !set.contains(value) {
            return;
        }
        let node = &self.trees[&tree_id].nodes[&driven];
        if !node.is_registered() {
            if unfiled {
                set.remove(value);
            }
            return;
        }
        if node.fanned && node.parent == Some(edge) {
            set.remove(value);
            self.unregister_value(tree_id, &driven, value, out);
            return;
        }
        let inners = node.inner_parts();
        let table = node.query.table.clone();
        let Some(first) = inners.first().copied() else {
            if unfiled {
                set.remove(value);
            }
            return;
        };
        let keeps = if unfiled {
            if !self
                .single
                .set_remove(first, &leaf_condition(&column, &set), value)
            {
                return;
            }
            None
        } else {
            Some(self.filter_without(tree_id, &driven, edge))
        };
        for inner in inners {
            let ops = match &keeps {
                Some(keeps) => self.single.prune_rows_unless(
                    inner,
                    column.as_str(),
                    std::slice::from_ref(value),
                    keeps,
                ),
                None => self
                    .single
                    .prune_rows(inner, column.as_str(), std::slice::from_ref(value)),
            };
            let pruned: Vec<SingleTableUpdate> = ops
                .into_iter()
                .map(|op| SingleTableUpdate {
                    query: inner,
                    table: table.clone(),
                    op,
                })
                .collect();
            let forwarded = self.forward(pruned);
            out.extend(forwarded);
        }
    }

    /// The parent and its column when `edge` is driven by the sub into a parent that gates its own rows.
    fn gated_driven_parent(&self, tree_id: TreeId, edge: usize) -> Option<(QueryPart, ColumnName)> {
        let tree = &self.trees[&tree_id];
        let e = &tree.edges[edge];
        (e.driver == Driver::Sub && e.is_inner && !tree.nodes[&e.parent].gates.is_empty())
            .then(|| (e.parent, e.parent_column.clone()))
    }

    /// The driven part of `edge`, its leaf's column, and its set.
    fn leaf_of(&self, tree_id: TreeId, edge: usize) -> (QueryPart, ColumnName, LeafKey) {
        let edge = &self.trees[&tree_id].edges[edge];
        (
            *edge.driven(),
            edge.driven_column().clone(),
            edge.leaf.clone(),
        )
    }

    /// The rows `part` holds on `value`, across a fanned node's parts.
    fn rows_of_value(
        &self,
        tree_id: TreeId,
        part: &QueryPart,
        column: &ColumnName,
        value: &Value,
    ) -> Vec<(DataFrameKey, DataFrameRow)> {
        let Some(tree) = self.trees.get(&tree_id) else {
            return Vec::new();
        };
        let Some(node) = tree.nodes.get(part) else {
            return Vec::new();
        };
        let arrived = |inner: SubId| -> Vec<(DataFrameKey, DataFrameRow)> {
            let mut rows = self
                .single
                .visible_rows_matching(inner, column.as_str(), value);
            if !self.in_flight.is_empty() {
                rows.retain(|(key, _)| !self.in_flight.contains(&(inner, key.clone())));
            }
            rows
        };
        match &node.parts {
            Parts::Unregistered => Vec::new(),
            Parts::One(inner) => arrived(*inner),
            Parts::Fan(fan) => {
                let fanning = node
                    .parent
                    .map(|edge| &tree.edges[edge].child_column)
                    .is_some_and(|fanning| fanning == column);
                if fanning {
                    fan.get(value)
                        .map(|inner| arrived(*inner))
                        .unwrap_or_default()
                } else {
                    fan.values().flat_map(|inner| arrived(*inner)).collect()
                }
            }
        }
    }

    /// `value`'s current `left` count on `edge` (zero when absent).
    fn left_count(&self, tree_id: TreeId, edge: usize, value: &Value) -> u64 {
        self.trees
            .get(&tree_id)
            .and_then(|tree| tree.edges.get(edge))
            .and_then(|edge| edge.counts.left.get(value).copied())
            .unwrap_or(0)
    }

    /// Mutable access to one edge's counts.
    fn counts_mut(&mut self, tree_id: TreeId, edge: usize) -> Option<&mut JoinKeyCounts> {
        self.trees
            .get_mut(&tree_id)
            .and_then(|tree| tree.edges.get_mut(edge))
            .map(|edge| &mut edge.counts)
    }

    /// Increment `value`'s `left` count on `edge`.
    fn left_bump(&mut self, tree_id: TreeId, edge: usize, value: Value) {
        if let Some(counts) = self.counts_mut(tree_id, edge) {
            *counts.left.entry(value).or_insert(0) += 1;
        }
    }

    /// Decrements `value`'s `left` count on `edge`.
    fn left_drop(&mut self, tree_id: TreeId, edge: usize, value: &Value) {
        Self::drop_in(
            self.counts_mut(tree_id, edge)
                .map(|counts| &mut counts.left),
            value,
        );
    }

    /// Decrements `value` in one count map, removing it at zero.
    fn drop_in(counts: Option<&mut HashMap<Value, u64>>, value: &Value) {
        let Some(counts) = counts else {
            return;
        };
        let Some(count) = counts.get_mut(value) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            counts.remove(value);
        }
    }
}

impl MultiTableIVM {
    /// One step's per-part operations folded per row.
    fn folded(&self, updates: Vec<MultiTableUpdate>) -> Vec<Delta> {
        fold(
            updates
                .into_iter()
                .map(|update| Raw {
                    table: update.table,
                    audience: Audience {
                        part: update.part,
                        subs: update.subs,
                    },
                    op: update.op,
                })
                .collect(),
        )
    }
}

impl Engine for MultiTableIVM {
    type Query = MultiTableReadQuery;

    /// [`MultiTableIVM::register_query`], its snapshot as deltas.
    fn subscribe(&mut self, query: MultiTableReadQuery) -> (SubId, Vec<Delta>) {
        let (sub, updates) = self.register_query(query);
        (sub, self.folded(updates))
    }

    /// [`MultiTableIVM::unregister_query`].
    fn unsubscribe(&mut self, sub: SubId) {
        self.unregister_query(sub);
    }

    /// [`SingleTableIVM::take_dead`] of the inner engine.
    fn take_dead(&mut self) -> Vec<SharedRow> {
        self.single.take_dead()
    }

    /// The subscriptions whose tree has a page that got capped since the last call.
    fn take_capped(&mut self) -> Vec<SubId> {
        std::mem::take(&mut self.capped)
    }

    /// Every subscription of every tree with a part reading the fetch.
    fn waiting_on(&self, fetch: &Fetch) -> Vec<SubId> {
        let mut subs = Vec::new();
        for tree_id in self.trees_reading(fetch) {
            if let Some(tree) = self.trees.get(&tree_id) {
                subs.extend(tree.subscribers.iter().copied());
            }
        }
        subs
    }

    /// Unsubscribes every tree reading the refused fetch, naming its subscriptions.
    fn refuse(&mut self, fetch: &Fetch) -> Vec<SubId> {
        self.single.forget_read(fetch);
        let mut gone = Vec::new();
        for tree_id in self.trees_reading(fetch) {
            let subs = self
                .trees
                .get(&tree_id)
                .map(|tree| tree.subscribers.clone())
                .unwrap_or_default();
            for sub in subs {
                self.unregister_query(sub);
                gone.push(sub);
            }
        }
        gone
    }

    /// [`MultiTableIVM::incremental_update`], folded per row.
    fn route(&mut self, write: &WriteQuery) -> Vec<Delta> {
        let updates = self.incremental_update(write);
        self.folded(updates)
    }

    /// [`MultiTableIVM::land_read`], folded per row.
    fn land(
        &mut self,
        fetch: &Fetch,
        rows: &[(DataFrameKey, DataFrameRow)],
        worst_read: Option<&DataFrameRow>,
    ) -> Vec<Delta> {
        let updates = self.land_read(fetch, rows, worst_read);
        self.folded(updates)
    }

    /// [`MultiTableIVM::take_requests`].
    fn requests(&mut self) -> Vec<Fetch> {
        self.take_requests()
    }

    /// Every part of the subscription's tree is live, with no read out.
    fn hydrated(&self, sub: SubId) -> bool {
        let Some(tree) = self
            .by_sub
            .get(&sub)
            .and_then(|tree_id| self.trees.get(tree_id))
        else {
            return false;
        };
        tree.nodes.values().all(|node| {
            node.live
                && node.is_registered()
                && node
                    .inner_parts()
                    .into_iter()
                    .all(|inner| !self.single.is_pending(inner))
        })
    }

    /// The inner engine's routing counters.
    #[cfg(feature = "internals")]
    fn stats(&self) -> &IvmStats {
        self.single.stats()
    }
}
