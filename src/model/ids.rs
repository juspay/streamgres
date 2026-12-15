//! Maps and sets keyed by the engine's own small integers, hashed with one multiply instead of SipHash on every write's path.

use std::collections::{HashMap, HashSet};
use std::hash::BuildHasherDefault;

use rustc_hash::FxHasher;

/// A map keyed by one of the engine's own ids.
pub type IdMap<K, V> = HashMap<K, V, BuildHasherDefault<FxHasher>>;

/// A set of the engine's own ids.
pub type IdSet<K> = HashSet<K, BuildHasherDefault<FxHasher>>;
