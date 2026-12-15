//! The engine's own query model, inspectable and comparable so writes can be indexed and routed, which SQL text cannot be.

use super::frame::{DataFrameKey, DataFrameRow};
use super::schema::{ColumnName, TableName};
use super::value::Value;

/// One table's query, compared structurally so identical queries share their rows; its order and limit are part of that identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SingleTableReadQuery {
    pub table: TableName,
    pub filter: Where,
    pub order_by: Vec<OrderBy>,
    pub limit: u32,
}

/// The handle for one registered subscription, unique and never reused for the life of the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SubId(pub u64);

impl std::fmt::Display for SubId {
    /// The bare number.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Which side of a join edge picks the join values, the other side holding only rows that match one of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Driver {
    Main,
    Sub,
}

/// One join edge, its driver and whether it is inner deciding which rows are shown; the four combinations are described in docs/design.md.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Join {
    pub sub: MultiTableReadQuery,
    pub main_table_column: ColumnName,
    pub sub_table_column: ColumnName,
    pub driver: Driver,
    pub is_inner: bool,
}

impl Join {
    /// An edge attaching `sub` where its column equals the enclosing node's, with the given driver and kind.
    pub fn new(
        sub: MultiTableReadQuery,
        main_table_column: impl Into<ColumnName>,
        sub_table_column: impl Into<ColumnName>,
        driver: Driver,
        is_inner: bool,
    ) -> Self {
        Join {
            sub,
            main_table_column: main_table_column.into(),
            sub_table_column: sub_table_column.into(),
            driver,
            is_inner,
        }
    }

    /// A LEFT edge: the main rows drive and stand on their own.
    pub fn left(
        sub: MultiTableReadQuery,
        main_table_column: impl Into<ColumnName>,
        sub_table_column: impl Into<ColumnName>,
    ) -> Self {
        Join::new(
            sub,
            main_table_column,
            sub_table_column,
            Driver::Main,
            false,
        )
    }

    /// A RIGHT edge: the sub rows drive and stand on their own.
    #[cfg(feature = "internals")]
    pub fn right(
        sub: MultiTableReadQuery,
        main_table_column: impl Into<ColumnName>,
        sub_table_column: impl Into<ColumnName>,
    ) -> Self {
        Join::new(sub, main_table_column, sub_table_column, Driver::Sub, false)
    }

    /// An inner edge whose sub rows drive, shown only under a shown main row.
    #[cfg(feature = "internals")]
    pub fn inner(
        sub: MultiTableReadQuery,
        main_table_column: impl Into<ColumnName>,
        sub_table_column: impl Into<ColumnName>,
    ) -> Self {
        Join::new(sub, main_table_column, sub_table_column, Driver::Sub, true)
    }

    /// An inner edge whose main rows drive, shown only while a sub row matches them.
    pub fn inner_from_main(
        sub: MultiTableReadQuery,
        main_table_column: impl Into<ColumnName>,
        sub_table_column: impl Into<ColumnName>,
    ) -> Self {
        Join::new(sub, main_table_column, sub_table_column, Driver::Main, true)
    }

    /// Whether the main rows drive the edge (the sub is the driven side).
    #[cfg(feature = "internals")]
    pub fn main_drives(&self) -> bool {
        self.driver == Driver::Main
    }
}

/// How a page that drives an inner edge is read: whole, or in doubling batches that drop the rows the edge rejects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum PageRead {
    Whole,
    #[default]
    Batched,
}

/// A tree of single-table queries joined by edges, where trees differing in any driver or page are different trees.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MultiTableReadQuery {
    pub main_table: SingleTableReadQuery,
    pub joins: Vec<Join>,
    pub page: PageRead,
}

impl MultiTableReadQuery {
    /// A tree of one node: `main_table` with no joins.
    pub fn single(main_table: SingleTableReadQuery) -> Self {
        MultiTableReadQuery {
            main_table,
            joins: Vec::new(),
            page: PageRead::default(),
        }
    }

    /// A tree of `main_table` with `joins` under it.
    pub fn new(main_table: SingleTableReadQuery, joins: Vec<Join>) -> Self {
        MultiTableReadQuery {
            main_table,
            joins,
            page: PageRead::default(),
        }
    }

    /// The node at `path` (the join positions from the root).
    pub fn node_at(&self, path: &[usize]) -> Option<&MultiTableReadQuery> {
        let mut node = self;
        for &step in path {
            node = &node.joins.get(step)?.sub;
        }
        Some(node)
    }

    /// The positions of the node's inner edges, which an `EXISTS` leaf's index counts through.
    pub fn inner_positions(&self) -> impl Iterator<Item = usize> + '_ {
        self.joins
            .iter()
            .enumerate()
            .filter(|(_, join)| join.is_inner)
            .map(|(position, _)| position)
    }

    /// The node's `index`-th inner edge, the one an `EXISTS` leaf with that index names.
    pub fn inner_join(&self, index: usize) -> Option<&Join> {
        self.joins.iter().filter(|join| join.is_inner).nth(index)
    }

    /// Every table of the tree, depth first, a table used twice listed twice.
    pub fn tables(&self) -> Vec<&TableName> {
        let mut out = vec![&self.main_table.table];
        for join in &self.joins {
            out.extend(join.sub.tables());
        }
        out
    }
}

/// A write to one table, identified by key with its new image, in the same vocabulary as the changes the engine emits.
#[derive(Debug, Clone, PartialEq)]
pub enum WriteQuery {
    Update(UpdateQuery),
    Delete(DeleteQuery),
    Insert(InsertQuery),
}

/// An update carrying the whole new image, except columns the feed left out as unchanged, which the engine fills from what it holds.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateQuery {
    pub table: TableName,
    pub pkey_value: DataFrameKey,
    pub record: DataFrameRow,
}

/// A delete carrying only identity, so it can only move a row out of a result.
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteQuery {
    pub table: TableName,
    pub pkey_value: DataFrameKey,
}

/// An insert carrying the whole row, replacing any row with the same key.
#[derive(Debug, Clone, PartialEq)]
pub struct InsertQuery {
    pub table: TableName,
    pub pkey_value: DataFrameKey,
    pub record: DataFrameRow,
}

/// A leaf predicate `column <op> value`, the key of the routing index.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Condition {
    pub column: ColumnName,
    pub comparison_operator: ComparisonOperator,
    pub value: Value,
}

impl PartialOrd for Condition {
    /// Delegates to [`Ord`].
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Condition {
    /// The canonical order of conditions in a disjunct, consistent with equality.
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.column
            .cmp(&other.column)
            .then_with(|| self.comparison_operator.cmp(&other.comparison_operator))
            .then_with(|| self.value.canonical_cmp(&other.value))
    }
}

/// A predicate tree as the query states it, where an empty `AND` is true and an empty `OR` is false; the engine routes on its DNF.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Where {
    Condition(Condition),
    And(Vec<Where>),
    Or(Vec<Where>),
}

/// One `AND` clause of a filter in disjunctive normal form, matching a row when every condition does.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Disjunct {
    pub conditions: Vec<Condition>,
}

impl Disjunct {
    /// A disjunct in canonical form, deduplicated and sorted, so the same conditions in any order share one routing counter.
    pub fn new(mut conditions: Vec<Condition>) -> Self {
        conditions.sort();
        conditions.dedup();
        Disjunct { conditions }
    }
}

/// A leaf's operator, negations included, so the tree needs no `NOT`; `EXISTS` names the node's inner edge by its index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ComparisonOperator {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
    In,
    NotIn,
    Is,
    IsNot,
    Exists,
}

/// One column and direction of an `ORDER BY`, later ones breaking earlier ties.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OrderBy {
    pub column: ColumnName,
    pub direction: Order,
}

impl From<OrderBy> for Vec<OrderBy> {
    /// A one-column clause.
    fn from(order_by: OrderBy) -> Self {
        vec![order_by]
    }
}

/// Sort direction of an [`OrderBy`] clause: ascending or descending.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Order {
    Asc,
    Desc,
}

impl Condition {
    /// Builds a `column <op> value` leaf condition.
    pub fn new(
        column: impl Into<ColumnName>,
        comparison_operator: ComparisonOperator,
        value: impl Into<Value>,
    ) -> Self {
        Condition {
            column: column.into(),
            comparison_operator,
            value: value.into(),
        }
    }
}

impl Where {
    /// Convenience for a single-condition filter.
    pub fn condition(
        column: impl Into<ColumnName>,
        op: ComparisonOperator,
        value: impl Into<Value>,
    ) -> Self {
        Where::Condition(Condition::new(column, op, value))
    }

    /// `column IS NULL`.
    #[cfg(feature = "internals")]
    pub fn is_null(column: impl Into<ColumnName>) -> Self {
        Where::condition(column, ComparisonOperator::Is, Value::Null)
    }

    /// `column IS NOT NULL`.
    #[cfg(feature = "internals")]
    pub fn is_not_null(column: impl Into<ColumnName>) -> Self {
        Where::condition(column, ComparisonOperator::IsNot, Value::Null)
    }

    /// The existence test of the node's `index`-th inner edge on its join column.
    #[cfg(feature = "internals")]
    pub fn exists(column: impl Into<ColumnName>, index: usize) -> Self {
        Where::condition(column, ComparisonOperator::Exists, Value::Int(index as i64))
    }

    /// Whether `condition` is one of the tree's leaves.
    pub fn contains(&self, condition: &Condition) -> bool {
        self.leaf_conditions()
            .into_iter()
            .any(|leaf| leaf == condition)
    }

    /// Whether `condition` stands on a path of `AND`s from the root, so no row satisfies the tree without it.
    pub fn requires(&self, condition: &Condition) -> bool {
        match self {
            Where::Condition(leaf) => leaf == condition,
            Where::And(children) => children.iter().any(|child| child.requires(condition)),
            Where::Or(_) => false,
        }
    }

    /// Every leaf as written, depth first, duplicates and dead branches included, unlike the DNF the engine routes on.
    pub fn leaf_conditions(&self) -> Vec<&Condition> {
        let mut out = Vec::new();
        self.collect_leaves(&mut out);
        out
    }

    /// Pushes every leaf of this subtree onto `out` in depth-first order.
    fn collect_leaves<'a>(&'a self, out: &mut Vec<&'a Condition>) {
        match self {
            Where::Condition(c) => out.push(c),
            Where::And(children) | Where::Or(children) => {
                for child in children {
                    child.collect_leaves(out);
                }
            }
        }
    }

    /// Replaces every leaf equal to `old` with `new` in place, to edit a join's `IN` list without rebuilding the tree.
    pub fn replace_condition(&mut self, old: &Condition, new: &Condition) {
        match self {
            Where::Condition(condition) => {
                if condition == old {
                    *condition = new.clone();
                }
            }
            Where::And(children) | Where::Or(children) => {
                for child in children {
                    child.replace_condition(old, new);
                }
            }
        }
    }

    /// The tree with every leaf `is_true` accepts taken as true, simplified.
    pub fn assuming_true(&self, is_true: &dyn Fn(&Condition) -> bool) -> Where {
        self.assume(is_true)
            .unwrap_or_else(|| Where::And(Vec::new()))
    }

    /// [`Where::assuming_true`]'s recursion; `None` is "true".
    fn assume(&self, is_true: &dyn Fn(&Condition) -> bool) -> Option<Where> {
        match self {
            Where::Condition(condition) => {
                (!is_true(condition)).then(|| Where::Condition(condition.clone()))
            }
            Where::And(children) => {
                let kept: Vec<Where> = children
                    .iter()
                    .filter_map(|child| child.assume(is_true))
                    .collect();
                (!kept.is_empty()).then_some(Where::And(kept))
            }
            Where::Or(children) => {
                let mut kept = Vec::with_capacity(children.len());
                for child in children {
                    kept.push(child.assume(is_true)?);
                }
                Some(Where::Or(kept))
            }
        }
    }

    /// The tree in disjunctive normal form, which can grow exponentially with nested `OR`s but stays tiny for real filters.
    pub fn to_dnf(&self) -> Vec<Disjunct> {
        match self {
            Where::Condition(condition) => vec![Disjunct::new(vec![condition.clone()])],
            Where::Or(children) => children.iter().flat_map(Where::to_dnf).collect(),
            Where::And(children) => {
                let mut accumulated = vec![Disjunct::new(Vec::new())];
                for child in children {
                    let child_dnf = child.to_dnf();
                    let mut next = Vec::with_capacity(accumulated.len() * child_dnf.len());
                    for left in &accumulated {
                        for right in &child_dnf {
                            let mut conditions = left.conditions.clone();
                            conditions.extend(right.conditions.iter().cloned());
                            next.push(Disjunct::new(conditions));
                        }
                    }
                    accumulated = next;
                }
                accumulated
            }
        }
    }
}

impl OrderBy {
    /// Builds an `ORDER BY column direction` clause.
    pub fn new(column: impl Into<ColumnName>, direction: Order) -> Self {
        OrderBy {
            column: column.into(),
            direction,
        }
    }
}

impl SingleTableReadQuery {
    /// A query from its four clauses, `order_by` taking one [`OrderBy`] or a list.
    pub fn new(
        table: impl Into<TableName>,
        filter: Where,
        order_by: impl Into<Vec<OrderBy>>,
        limit: u32,
    ) -> Self {
        SingleTableReadQuery {
            table: table.into(),
            filter,
            order_by: order_by.into(),
            limit,
        }
    }
}

impl WriteQuery {
    /// The name of the table this write targets.
    pub fn table(&self) -> &TableName {
        match self {
            WriteQuery::Update(q) => &q.table,
            WriteQuery::Delete(q) => &q.table,
            WriteQuery::Insert(q) => &q.table,
        }
    }

    /// The identity of the affected row.
    pub fn pkey_value(&self) -> &DataFrameKey {
        match self {
            WriteQuery::Update(q) => &q.pkey_value,
            WriteQuery::Delete(q) => &q.pkey_value,
            WriteQuery::Insert(q) => &q.pkey_value,
        }
    }

    /// The whole image after this write, which predicates are evaluated against, and `None` for a delete.
    pub fn new_row_image(&self) -> Option<&DataFrameRow> {
        match self {
            WriteQuery::Update(q) => Some(&q.record),
            WriteQuery::Insert(q) => Some(&q.record),
            WriteQuery::Delete(_) => None,
        }
    }
}
