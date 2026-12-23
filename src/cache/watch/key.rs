//! A row's identity in a watched view, taken from the query's shape and the rows' primary keys, in an encoding that never changes once shipped.

use std::fmt;
use std::sync::Arc;

use crate::compose::Joined;
use crate::model::{DbTable, Value};
use crate::parser::{Projection, Select};

/// The first byte of every key, so a later encoding can be told apart from this one.
const VERSION: u8 = 1;

/// The most bytes one key may take; a longer one is refused, since keys are stored and compared on every change.
pub(crate) const KEY_BYTES_MAX: usize = 4096;

/// The deepest list a key encodes, since a key's values come from primary keys and never nest deeply.
const DEPTH_MAX: usize = 8;

const NULL: u8 = 0;
const BOOL: u8 = 1;
const INT: u8 = 2;
const FLOAT: u8 = 3;
const STRING: u8 = 4;
const NUMERIC: u8 = 5;
const TIMESTAMP: u8 = 6;
const DAY: u8 = 7;
const TIME: u8 = 8;
const LIST: u8 = 9;

/// A row's identity in a watched view: the same on every replica, after a re-sync and across versions, so it can be stored.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key(Arc<[u8]>);

impl Key {
    /// The key's bytes, a versioned encoding of its values that is safe to store.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// A key read back from [`Key::as_bytes`], or `None` when the bytes are not a key.
    pub fn from_bytes(bytes: &[u8]) -> Option<Key> {
        decode(bytes)?;
        Some(Key(bytes.into()))
    }

    /// The key of the one row a count returns.
    pub(crate) fn constant() -> Key {
        Key(Arc::from([VERSION, 0, 0].as_slice()))
    }
}

impl fmt::Display for Key {
    /// The key's values in parentheses, as SQL writes a row.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(values) = decode(&self.0) else {
            return write!(f, "(invalid key)");
        };
        write!(f, "(")?;
        for (index, value) in values.iter().enumerate() {
            if index > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{value}")?;
        }
        write!(f, ")")
    }
}

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Key{self}")
    }
}

/// Which tables of the `FROM` a key is made of: those whose row is not fixed by a row of their parent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyRule {
    nodes: Vec<usize>,
}

impl KeyRule {
    /// The rule for `select`: none for a count, else every table except one joined on its whole primary key.
    pub(crate) fn of(select: &Select, tables: &[&DbTable]) -> KeyRule {
        assert_eq!(select.nodes.len(), tables.len(), "one table per node");
        // The catalog leaves out a table with no primary key, so every row here can be told apart.
        assert!(tables.iter().all(|table| !table.pkey.is_empty()));
        if select.projection == Projection::CountStar {
            return KeyRule { nodes: Vec::new() };
        }
        let nodes = select
            .nodes
            .iter()
            .zip(tables)
            .enumerate()
            .filter(|(_, (node, table))| {
                node.edge
                    .as_ref()
                    .is_none_or(|edge| !covers_key(edge.column.parts(), table))
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        assert!(!nodes.is_empty(), "the root is always part of the key");
        KeyRule { nodes }
    }

    /// The key of one joined row, or why it has none.
    pub(crate) fn key_of(&self, joined: &Joined, tables: &[&DbTable]) -> Result<Key, String> {
        if self.nodes.is_empty() {
            return Ok(Key::constant());
        }
        let mut values = Vec::new();
        for &node in &self.nodes {
            let table = tables
                .get(node)
                .ok_or("a key names a table the query lacks")?;
            let row = joined.get(node).and_then(Option::as_ref);
            for column in &table.pkey {
                let value = row.and_then(|row| row.data.get(column));
                values.push(value.cloned().unwrap_or(Value::Null));
            }
        }
        encode(&values)
    }
}

/// Whether `parts` name exactly the primary key of `table`, so each parent row joins at most one of its rows.
fn covers_key<'a>(parts: impl Iterator<Item = &'a str>, table: &DbTable) -> bool {
    let mut parts: Vec<&str> = parts.collect();
    let mut pkey: Vec<&str> = table.pkey.iter().map(|column| column.as_str()).collect();
    parts.sort_unstable();
    pkey.sort_unstable();
    !pkey.is_empty() && parts == pkey
}

/// The key of `values`, refused past [`KEY_BYTES_MAX`].
pub(crate) fn encode(values: &[Value]) -> Result<Key, String> {
    let count = u16::try_from(values.len()).map_err(|_| "a key has too many values")?;
    let mut out = vec![VERSION];
    out.extend_from_slice(&count.to_be_bytes());
    for value in values {
        encode_value(value, 0, &mut out)?;
    }
    if out.len() > KEY_BYTES_MAX {
        return Err(format!("a row's key is longer than {KEY_BYTES_MAX} bytes"));
    }
    Ok(Key(out.into()))
}

fn encode_value(value: &Value, depth: usize, out: &mut Vec<u8>) -> Result<(), String> {
    if depth > DEPTH_MAX {
        return Err("a key's value nests too deeply".to_owned());
    }
    match value {
        Value::Null => out.push(NULL),
        Value::Bool(flag) => out.extend_from_slice(&[BOOL, u8::from(*flag)]),
        Value::Int(int) => tagged(out, INT, &int.to_be_bytes()),
        Value::Float(float) => tagged(out, FLOAT, &canonical(*float).to_bits().to_be_bytes()),
        Value::String(text) => sized(out, STRING, text.as_bytes())?,
        Value::Numeric(numeric) => sized(out, NUMERIC, plain(&numeric.to_string()).as_bytes())?,
        Value::Timestamp(at) => tagged(out, TIMESTAMP, &at.0.to_be_bytes()),
        Value::Day(day) => tagged(out, DAY, &day.0.to_be_bytes()),
        Value::Time(time) => tagged(out, TIME, &time.0.to_be_bytes()),
        Value::List(items) => list(out, items, depth)?,
        Value::Set(set) => list(out, &set.members(), depth)?,
    }
    Ok(())
}

/// One encoding for floats Postgres holds equal: both zeros, and every `NaN`.
fn canonical(float: f64) -> f64 {
    if float == 0.0 {
        0.0
    } else if float.is_nan() {
        f64::NAN
    } else {
        float
    }
}

/// One encoding for numerics Postgres holds equal, which may be written with more zeros after the point.
fn plain(numeric: &str) -> &str {
    if numeric.contains('.') {
        numeric.trim_end_matches('0').trim_end_matches('.')
    } else {
        numeric
    }
}

fn tagged(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    out.push(tag);
    out.extend_from_slice(payload);
}

fn sized(out: &mut Vec<u8>, tag: u8, payload: &[u8]) -> Result<(), String> {
    let length = u32::try_from(payload.len()).map_err(|_| "a key's value is too long")?;
    out.push(tag);
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(payload);
    Ok(())
}

fn list(out: &mut Vec<u8>, items: &[Value], depth: usize) -> Result<(), String> {
    let count = u32::try_from(items.len()).map_err(|_| "a key's list is too long")?;
    out.push(LIST);
    out.extend_from_slice(&count.to_be_bytes());
    for item in items {
        encode_value(item, depth + 1, out)?;
    }
    Ok(())
}

/// One value read back from a key, for display.
enum Decoded {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    Number(String),
    Timestamp(i64),
    Day(i32),
    Time(i64),
    List(Vec<Decoded>),
}

impl fmt::Display for Decoded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Decoded::Null => write!(f, "NULL"),
            Decoded::Bool(flag) => write!(f, "{flag}"),
            Decoded::Int(int) => write!(f, "{int}"),
            Decoded::Float(float) => write!(f, "{float}"),
            Decoded::Text(text) => write!(f, "'{}'", text.replace('\'', "''")),
            Decoded::Number(text) => write!(f, "{text}"),
            Decoded::Timestamp(micros) => write!(f, "timestamp {micros}"),
            Decoded::Day(days) => write!(f, "date {days}"),
            Decoded::Time(micros) => write!(f, "time {micros}"),
            Decoded::List(items) => {
                write!(f, "(")?;
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, ")")
            }
        }
    }
}

/// The values of a key's bytes, or `None` when they are not a key of this version.
fn decode(bytes: &[u8]) -> Option<Vec<Decoded>> {
    let (&version, rest) = bytes.split_first()?;
    if version != VERSION || bytes.len() > KEY_BYTES_MAX {
        return None;
    }
    let (count, mut rest) = take::<2>(rest)?;
    let count = u16::from_be_bytes(count);
    let mut values = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let (value, after) = decode_value(rest, 0)?;
        values.push(value);
        rest = after;
    }
    rest.is_empty().then_some(values)
}

fn decode_value(bytes: &[u8], depth: usize) -> Option<(Decoded, &[u8])> {
    if depth > DEPTH_MAX {
        return None;
    }
    let (&tag, rest) = bytes.split_first()?;
    Some(match tag {
        NULL => (Decoded::Null, rest),
        BOOL => {
            let ([flag], rest) = take::<1>(rest)?;
            (Decoded::Bool(flag != 0), rest)
        }
        INT => take::<8>(rest).map(|(b, r)| (Decoded::Int(i64::from_be_bytes(b)), r))?,
        FLOAT => take::<8>(rest)
            .map(|(b, r)| (Decoded::Float(f64::from_bits(u64::from_be_bytes(b))), r))?,
        STRING => text(rest).map(|(t, r)| (Decoded::Text(t), r))?,
        NUMERIC => text(rest).map(|(t, r)| (Decoded::Number(t), r))?,
        TIMESTAMP => {
            take::<8>(rest).map(|(b, r)| (Decoded::Timestamp(i64::from_be_bytes(b)), r))?
        }
        DAY => take::<4>(rest).map(|(b, r)| (Decoded::Day(i32::from_be_bytes(b)), r))?,
        TIME => take::<8>(rest).map(|(b, r)| (Decoded::Time(i64::from_be_bytes(b)), r))?,
        LIST => decode_list(rest, depth)?,
        _ => return None,
    })
}

fn decode_list(bytes: &[u8], depth: usize) -> Option<(Decoded, &[u8])> {
    let (count, mut rest) = take::<4>(bytes)?;
    let count = usize::try_from(u32::from_be_bytes(count)).ok()?;
    // Every item takes at least one byte, so a count past the bytes left is a lie.
    if count > rest.len() {
        return None;
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        let (item, after) = decode_value(rest, depth + 1)?;
        items.push(item);
        rest = after;
    }
    Some((Decoded::List(items), rest))
}

fn text(bytes: &[u8]) -> Option<(String, &[u8])> {
    let (length, rest) = take::<4>(bytes)?;
    let length = usize::try_from(u32::from_be_bytes(length)).ok()?;
    let (payload, rest) = (rest.get(..length)?, rest.get(length..)?);
    Some((String::from_utf8(payload.to_vec()).ok()?, rest))
}

fn take<const N: usize>(bytes: &[u8]) -> Option<([u8; N], &[u8])> {
    let head = bytes.get(..N)?.try_into().ok()?;
    Some((head, bytes.get(N..)?))
}

#[cfg(test)]
#[path = "key_tests.rs"]
mod tests;
