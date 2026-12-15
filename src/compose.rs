//! Joins, orders and windows a query's held rows into the statement's answer, with the engine's value comparisons.
use crate::ivm::order_cmp;
use crate::model::{ColumnName, DataFrameRow, DbTable, RowData, Value};
use crate::parser::Select;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) enum Error {
    JoinBudget,
    ProjectionBudget,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::JoinBudget => "the joined result exceeds its row or byte budget",
            Self::ProjectionBudget => "the projection exceeds its byte budget",
        })
    }
}
impl std::error::Error for Error {}

/// One row of the join, one table row per table of the `FROM`, with `None` where a `LEFT` join found none.
pub(crate) type Joined = Box<[Option<Arc<DataFrameRow>>]>;

/// The held rows of each table of the `FROM`, in its order.
pub(crate) type Tables = Vec<Vec<Arc<DataFrameRow>>>;

/// The statement's joined rows in its order, ties broken by primary key so a repeated read returns them the same way.
pub(crate) fn compose(
    kept: Tables,
    select: &Select,
    tables: &[&DbTable],
    max_bytes: usize,
    max_rows: usize,
) -> Result<Arc<[Joined]>, Error> {
    let mut joined = join(kept, select, tables.len(), max_bytes, max_rows)?;
    let order = Order::of(select, tables);
    let mut places: Vec<usize> = (0..joined.len()).collect();
    order.sort(&joined, &mut places);
    let mut slots: Vec<Option<Joined>> = joined.drain(..).map(Some).collect();
    Ok(places
        .into_iter()
        .map(|place| slots[place].take().expect("each row is placed once"))
        .collect())
}

/// The statement's joined rows in no particular order, refused past `max_rows` or `max_bytes`.
pub(crate) fn join(
    kept: Tables,
    select: &Select,
    count: usize,
    max_bytes: usize,
    max_rows: usize,
) -> Result<Vec<Joined>, Error> {
    assert_eq!(count, select.nodes.len(), "one table per node");
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); count];
    for (index, node) in select.nodes.iter().enumerate() {
        if let Some(edge) = &node.edge {
            children[edge.parent].push(index);
        }
    }
    let roots = kept.get(select.root).cloned().unwrap_or_default();
    let by_value: Vec<HashMap<Value, Vec<Arc<DataFrameRow>>>> = kept
        .into_iter()
        .zip(&select.nodes)
        .map(|(rows, node)| {
            let mut index: HashMap<Value, Vec<Arc<DataFrameRow>>> = HashMap::new();
            if let Some(edge) = &node.edge {
                for row in rows {
                    if let Some(key) = edge
                        .column
                        .of(&row.data)
                        .and_then(|value| value.equality_key())
                    {
                        index.entry(key).or_default().push(row);
                    }
                }
            }
            index
        })
        .collect();

    let row_bytes = std::mem::size_of::<Joined>()
        .saturating_add(count.saturating_mul(std::mem::size_of::<Option<Arc<DataFrameRow>>>()));
    let limit = max_rows.min(max_bytes / row_bytes.max(1));
    let mut joined = Vec::with_capacity(roots.len().min(limit));
    let empty = RowData::from(HashMap::new());
    let mut visited = 0usize;
    for root in roots {
        let mut start: Vec<Option<Arc<DataFrameRow>>> = vec![None; count];
        start[select.root] = Some(root);
        expand(
            select.root,
            start,
            select,
            &children,
            &by_value,
            &mut |row| {
                if visited >= limit {
                    return Err(Error::JoinBudget);
                }
                visited += 1;
                if select.post_filters.iter().all(|(node, filter)| {
                    let data = row
                        .get(*node)
                        .and_then(Option::as_ref)
                        .map_or(&empty, |row| &row.data);
                    crate::ivm::evaluate(filter, data, &mut 0)
                }) {
                    joined.push(row.into_boxed_slice());
                }
                Ok(())
            },
        )?;
    }
    Ok(joined)
}

/// The statement's order over joined rows: its `ORDER BY`, then every table's primary key, so no two rows tie.
pub(crate) struct Order<'a> {
    columns: Vec<(usize, &'a ColumnName, crate::model::Order)>,
}

impl<'a> Order<'a> {
    pub(crate) fn of(select: &'a Select, tables: &[&'a DbTable]) -> Order<'a> {
        let columns = select
            .order
            .iter()
            .map(|clause| (clause.node, &clause.column, clause.direction))
            .chain(tables.iter().enumerate().flat_map(|(node, table)| {
                table
                    .pkey
                    .iter()
                    .map(move |column| (node, column, Order::ASC))
            }))
            .collect();
        Order { columns }
    }

    /// How `a` and `b` compare in the statement's order.
    pub(crate) fn cmp(&self, a: &Joined, b: &Joined) -> std::cmp::Ordering {
        self.columns
            .iter()
            .map(|&(node, column, direction)| {
                directed(
                    order_cmp(value(a, node, column), value(b, node, column)),
                    direction,
                )
            })
            .find(|ordering| ordering.is_ne())
            .unwrap_or(std::cmp::Ordering::Equal)
    }

    /// Sorts `places`, indexes into `rows`, in the statement's order; each row's sort values are read once, not at every comparison.
    pub(crate) fn sort(&self, rows: &[Joined], places: &mut [usize]) {
        let width = self.columns.len();
        if width == 0 || places.len() < 2 {
            return;
        }
        let mut values: Vec<&Value> = Vec::with_capacity(places.len().saturating_mul(width));
        for &place in places.iter() {
            let row = &rows[place];
            values.extend(
                self.columns
                    .iter()
                    .map(|&(node, column, _)| value(row, node, column)),
            );
        }
        assert_eq!(values.len(), places.len() * width);
        let mut order: Vec<usize> = (0..places.len()).collect();
        order.sort_unstable_by(|&a, &b| {
            let (a, b) = (&values[a * width..][..width], &values[b * width..][..width]);
            a.iter()
                .zip(b)
                .zip(&self.columns)
                .map(|((a, b), &(_, _, direction))| directed(order_cmp(a, b), direction))
                .find(|ordering| ordering.is_ne())
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        let sorted: Vec<usize> = order.into_iter().map(|at| places[at]).collect();
        places.copy_from_slice(&sorted);
    }

    const ASC: crate::model::Order = crate::model::Order::Asc;
}

/// `ordering` in `direction`.
fn directed(ordering: std::cmp::Ordering, direction: crate::model::Order) -> std::cmp::Ordering {
    match direction {
        crate::model::Order::Asc => ordering,
        crate::model::Order::Desc => ordering.reverse(),
    }
}

/// The value of `column` of `node`'s row in `row`, `NULL` where the row or the column is missing.
fn value<'r>(row: &'r Joined, node: usize, column: &ColumnName) -> &'r Value {
    row.get(node)
        .and_then(Option::as_ref)
        .and_then(|row| row.data.get(column))
        .unwrap_or(&NULL)
}

/// The value of a column a row lacks, as SQL reads it.
static NULL: Value = Value::Null;

/// Extends `partial` with every combination of rows `node`'s children join, as SQL's `INNER` and `LEFT` joins would.
fn expand(
    node: usize,
    partial: Vec<Option<Arc<DataFrameRow>>>,
    select: &Select,
    children: &[Vec<usize>],
    by_value: &[HashMap<Value, Vec<Arc<DataFrameRow>>>],
    emit: &mut dyn FnMut(Vec<Option<Arc<DataFrameRow>>>) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut visit = |row| expand_children(node, 0, row, select, children, by_value, emit);
    visit(partial)
}

/// Builds one combination at a time, so a fan-out join is checked against the budget before it grows.
fn expand_children(
    node: usize,
    at: usize,
    row: Vec<Option<Arc<DataFrameRow>>>,
    select: &Select,
    children: &[Vec<usize>],
    by_value: &[HashMap<Value, Vec<Arc<DataFrameRow>>>],
    emit: &mut dyn FnMut(Vec<Option<Arc<DataFrameRow>>>) -> Result<(), Error>,
) -> Result<(), Error> {
    let Some(&child) = children[node].get(at) else {
        return emit(row);
    };
    let Some(edge) = select.nodes[child].edge.as_ref() else {
        return Ok(());
    };
    let matches = row[node]
        .as_ref()
        .and_then(|parent| edge.parent_column.of(&parent.data))
        .and_then(|value| value.equality_key())
        .and_then(|key| by_value[child].get(&key));
    let mut child_exists = false;
    for matched in matches.into_iter().flatten() {
        let mut with = row.clone();
        with[child] = Some(matched.clone());
        expand(child, with, select, children, by_value, &mut |branch| {
            child_exists = true;
            expand_children(node, at + 1, branch, select, children, by_value, emit)
        })?;
    }
    if !child_exists && !edge.inner {
        expand_children(node, at + 1, row, select, children, by_value, emit)?;
    }
    Ok(())
}

/// The heap a composed join keeps beyond its row images, which the entry's parts already count.
pub(crate) fn ordered_bytes(rows: &[Joined]) -> usize {
    rows.iter().fold(std::mem::size_of_val(rows), |total, row| {
        total.saturating_add(std::mem::size_of_val(row.as_ref()))
    })
}

/// The window of `len` rows `select`'s offset and limit leave.
pub(crate) fn window(len: usize, select: &Select) -> Range<usize> {
    let start = usize::try_from(select.offset)
        .unwrap_or(usize::MAX)
        .min(len);
    let take = usize::try_from(select.limit).unwrap_or(usize::MAX);
    start..start.saturating_add(take).min(len)
}

pub(crate) type Values = Arc<[Box<[Value]>]>;

/// Project values, including caller-owned column metadata in the budget.
pub(crate) fn project(
    joined: &[Joined],
    projected: &[(usize, ColumnName)],
    mut bytes: usize,
    max_bytes: usize,
) -> Result<(Values, usize), Error> {
    let rows = joined
        .iter()
        .map(|row| {
            let weight = projected.iter().fold(
                std::mem::size_of::<Box<[Value]>>(),
                |weight, (node, name)| {
                    weight.saturating_add(
                        row.get(*node)
                            .and_then(Option::as_ref)
                            .and_then(|row| row.data.get(name))
                            .map_or(std::mem::size_of::<Value>(), value_bytes),
                    )
                },
            );
            bytes = bytes.saturating_add(weight);
            if bytes > max_bytes {
                return Err(Error::ProjectionBudget);
            }
            projected
                .iter()
                .map(|(node, name)| {
                    match row
                        .get(*node)
                        .and_then(Option::as_ref)
                        .and_then(|row| row.data.get(name))
                    {
                        Some(value) => Ok(value.clone()),
                        None => Ok(Value::Null),
                    }
                })
                .collect::<Result<Box<[Value]>, _>>()
        })
        .collect::<Result<Arc<[Box<[Value]>]>, _>>()?;
    Ok((rows, bytes))
}

/// What a value weighs: its inline size and what it points at.
pub(crate) fn value_bytes(value: &Value) -> usize {
    let inline = std::mem::size_of::<Value>();
    inline
        + match value {
            Value::String(text) => text.len(),
            Value::List(items) => items.iter().map(value_bytes).sum(),
            _ => 0,
        }
}

#[cfg(test)]
#[path = "compose_tests.rs"]
mod tests;
