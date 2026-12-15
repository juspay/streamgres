//! Unit tests that need only the crate's public API, one file per `src` module, at the same path.
//! Tests that need private items stay beside their module in `src` as `<module>_tests.rs`.

// A test or a benchmark reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

mod model {
    mod query;
    mod row;
    mod schema;
    mod value;
}
mod shutdown;
mod sync {
    mod pg {
        mod binary;
        mod catalog;
        mod connections;
        mod lsn;
        mod sql;
    }
}
