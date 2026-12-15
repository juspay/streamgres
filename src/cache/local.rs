//! Each thread's last answer, kept on the thread and reused until any change to the state bumps its revision or freshness lapses.

use super::state::Usage;
use super::{CachedRows, Reader, Ttl};
use crate::parser::Bind;
use std::cell::RefCell;
use std::sync::Arc;
use std::time::Instant;
/// The most one thread's answer may weigh, its key included.
const MAX_BYTES: usize = 64 << 10;

/// A kept answer and what it answers.
struct Answer {
    identity: Arc<()>,
    revision: u64,
    expires: Instant,
    sql: Box<str>,
    binds: Vec<Bind>,
    reader: Reader,
    rows: CachedRows,
    usage: Arc<Usage>,
    default_ttl: Ttl,
}
thread_local! { static ANSWER: RefCell<Option<Answer>> = const { RefCell::new(None) }; }

/// What an answer answers: the cache, the state's revision, the statement, its binds and the reader.
pub(super) struct AnswerKey<'a> {
    pub identity: &'a Arc<()>,
    pub revision: u64,
    pub sql: &'a str,
    pub binds: &'a [Bind],
    pub reader: &'a Reader,
}
/// This thread's answer to `key`, if it kept one and it still stands.
pub(super) fn get(key: &AnswerKey<'_>, now: u64, ttl: Option<Ttl>) -> Option<CachedRows> {
    ANSWER.with(|answer| {
        let answer = answer.borrow();
        let answer = answer.as_ref()?;
        (Arc::ptr_eq(&answer.identity, key.identity)
            && answer.revision == key.revision
            && Instant::now() < answer.expires
            && &*answer.sql == key.sql
            && answer.binds == key.binds
            && answer.reader == *key.reader)
            .then(|| {
                answer.usage.touch(now, ttl.unwrap_or(answer.default_ttl));
                answer.rows.clone()
            })
    })
}
/// Keeps `rows` as this thread's answer to `key` until `expires`, when they weigh at most `budget`.
pub(super) fn keep(
    key: AnswerKey<'_>,
    expires: Instant,
    rows: &CachedRows,
    budget: usize,
    usage: Arc<Usage>,
    default_ttl: Ttl,
) {
    let AnswerKey {
        identity,
        revision,
        sql,
        binds,
        reader,
    } = key;
    let keys = sql.len().saturating_add(
        binds
            .iter()
            .map(|bind| 32 + bind.bytes.as_ref().map_or(0, Vec::len))
            .sum::<usize>(),
    );
    let Some(budget) = budget.min(MAX_BYTES).checked_sub(keys) else {
        return;
    };
    let Some(rows) = rows.local_copy(budget) else {
        return;
    };
    ANSWER.with(|answer| {
        *answer.borrow_mut() = Some(Answer {
            identity: identity.clone(),
            revision,
            expires,
            sql: sql.into(),
            binds: binds.to_vec(),
            reader: reader.clone(),
            rows,
            usage,
            default_ttl,
        })
    });
}

#[cfg(test)]
#[path = "local_tests.rs"]
mod tests;
