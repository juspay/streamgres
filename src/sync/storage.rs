//! Where rows the engine does not hold yet are read from, each read reporting the position its snapshot reflects and never ahead of the feed.

use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::ivm::evaluate_with;
use crate::model::{
    ComparisonOperator, Condition, DataFrameKey, DataFrameRow, MultiTableReadQuery, Position,
    SingleTableReadQuery, Snapshot, Value, WriteQuery,
};

/// A failed storage read, retried when the stream moves unless it begins with [`REFUSED`] and will never succeed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageError(pub String);

/// The prefix of a refusal's message.
pub const REFUSED: &str = "refused: ";

impl StorageError {
    /// A read that will never succeed, with the reason a client can be told.
    pub fn refused(reason: impl Into<String>) -> Self {
        StorageError(format!("{REFUSED}{}", reason.into()))
    }

    /// The reason, when the read was refused rather than merely failed.
    pub fn refusal(&self) -> Option<&str> {
        self.0.strip_prefix(REFUSED)
    }
}

impl fmt::Display for StorageError {
    /// The message.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StorageError {}

/// Read-only access to the source of truth, whose futures need not be `Send` since the engine is single-threaded.
#[allow(async_fn_in_trait)]
pub trait Storage {
    /// The rows of `query` from one consistent snapshot no later than the last [`Storage::advance`], best first when the limit is finite.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Snapshot, StorageError>;

    /// [`Storage::select`] taking a shared handle, for a source that runs the read as a task of its own.
    async fn select_shared(
        &self,
        query: Arc<SingleTableReadQuery>,
    ) -> Result<Snapshot, StorageError> {
        self.select(&query).await
    }

    /// How many rows of `query`'s main table satisfy its filter with its inner edges, counted no further than `cap`, which the planner uses to size a join.
    async fn count(&self, query: &MultiTableReadQuery, cap: u64) -> Result<u64, StorageError> {
        count_by_select(self, query, cap).await
    }

    /// The rows [`Storage::count`] would count, estimated and capped at `cap`, an error meaning the caller must count.
    async fn estimate(&self, query: &MultiTableReadQuery, cap: u64) -> Result<u64, StorageError> {
        self.count(query, cap).await
    }

    /// The engine has applied the stream up to `feed`, so a snapshot at or below it may serve reads.
    fn advance(&self, feed: Position);

    /// The lowest position a read issued from now on can be at, above which the runtime keeps every delivered write.
    fn floor(&self) -> Position;

    /// A write the stream delivered at `at`, before it is routed, for a source that mirrors tables in memory.
    fn absorb(&self, write: &WriteQuery, at: Position) {
        let _ = (write, at);
    }

}

/// [`Storage::count`] by reading every node of the tree whole, which suits a source holding its rows in memory.
pub async fn count_by_select<S: Storage + ?Sized>(
    storage: &S,
    query: &MultiTableReadQuery,
    cap: u64,
) -> Result<u64, StorageError> {
    let rows = matching_rows(storage, query).await?;
    Ok((rows.len() as u64).min(cap))
}

/// The rows a node contributes to a count, still being read.
type Matching<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<(DataFrameKey, DataFrameRow)>, StorageError>> + 'a>>;

/// The rows of `node` that [`count_by_select`] counts, each inner sub's rows giving the join values a row must carry.
fn matching_rows<'a, S: Storage + ?Sized>(
    storage: &'a S,
    node: &'a MultiTableReadQuery,
) -> Matching<'a> {
    Box::pin(async move {
        let unlimited = SingleTableReadQuery {
            limit: u32::MAX,
            ..node.main_table.clone()
        };
        let snapshot = storage.select(&unlimited).await?;
        let mut values: Vec<HashSet<Value>> = Vec::with_capacity(node.joins.len());
        for join in &node.joins {
            let mut carried = HashSet::new();
            if join.is_inner {
                for (_, row) in matching_rows(storage, &join.sub).await? {
                    if let Some(value) = join.sub_table_column.of(&row.data)
                        && !value.is_null()
                    {
                        carried.insert(value.into_owned());
                    }
                }
            }
            values.push(carried);
        }
        let inner: Vec<usize> = node.inner_positions().collect();
        let named: Vec<usize> = node
            .main_table
            .filter
            .leaf_conditions()
            .into_iter()
            .filter(|leaf| leaf.comparison_operator == ComparisonOperator::Exists)
            .filter_map(|leaf| exists_position(&inner, &leaf.value))
            .collect();
        let rows = snapshot
            .rows
            .into_iter()
            .filter(|(_, row)| {
                let carries = |position: usize| {
                    let join = &node.joins[position];
                    join.main_table_column
                        .of(&row.data)
                        .is_some_and(|value| values[position].contains(&*value))
                };
                let exists =
                    |leaf: &Condition| exists_position(&inner, &leaf.value).is_some_and(carries);
                evaluate_with(&node.main_table.filter, &row.data, &mut 0, &exists)
                    && inner
                        .iter()
                        .filter(|position| !named.contains(position))
                        .all(|&position| carries(position))
            })
            .collect();
        Ok(rows)
    })
}

/// The position in `joins` of the inner edge an `EXISTS` leaf names, or `None`.
fn exists_position(inner: &[usize], operand: &Value) -> Option<usize> {
    match operand {
        Value::Int(index) => usize::try_from(*index)
            .ok()
            .and_then(|index| inner.get(index).copied()),
        _ => None,
    }
}
