//! What Streamgres can say about one read ([`super::LoadAndSync::with_trace`]).

use std::hash::{Hash, Hasher};
use std::time::Duration;

use crate::parser::Bind;

/// A statement and its bind values as one number, for log lines: the same text with the same values is the same query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct QueryId(u64);

impl QueryId {
    pub(crate) fn of(sql: &str, binds: &[Bind]) -> Self {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        sql.hash(&mut hasher);
        binds.hash(&mut hasher);
        QueryId(hasher.finish())
    }
}

impl std::fmt::Display for QueryId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// Who answered a read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Served {
    /// Memory: the query was kept and its rows ready.
    Memory,
    /// Postgres: memory could not answer, or the query was still loading (the first read of a query always is).
    Postgres,
    /// Nobody: Streamgres can never answer the statement, and it is an error.
    Unsupported,
    /// Nobody: the read failed.
    Failed,
}

impl std::fmt::Display for Served {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Served::Memory => "memory",
            Served::Postgres => "postgres",
            Served::Unsupported => "unsupported",
            Served::Failed => "failed",
        })
    }
}

/// How one read went.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Trace {
    /// Who answered it.
    pub served: Served,
    /// Why memory did not answer, when it did not.
    pub reason: Option<String>,
    /// How many rows came back.
    pub rows: usize,
    /// From the call to the rows or the error.
    pub took: Duration,
    /// How stale an answer from memory may have been at the time of the read.
    pub lag: Option<Duration>,
}

impl std::fmt::Display for Trace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} in {:?}, {} rows", self.served, self.took, self.rows)?;
        if let Some(reason) = &self.reason {
            write!(f, " ({reason})")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A trace prints who answered, how long it took, its rows and why memory did not answer.
    #[test]
    fn a_trace_prints_who_answered_and_why() {
        let trace = Trace {
            served: Served::Postgres,
            reason: Some("the query is loading into memory".to_owned()),
            rows: 3,
            took: Duration::from_millis(2),
            lag: None,
        };
        assert_eq!(
            trace.to_string(),
            "postgres in 2ms, 3 rows (the query is loading into memory)"
        );
    }
}
