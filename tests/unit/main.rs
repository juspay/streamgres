//! Unit tests that need only the crate's public API, one file per `src` module, at the same path.
//! Tests that need private items stay beside their module in `src` as `<module>_tests.rs`.

#[cfg(feature = "server")]
mod client {
    mod config;
    mod protocol;
    mod schema;
    mod transform;
}
mod metric;
mod model {
    mod query;
    mod row;
    mod schema;
    mod value;
}
mod parser;
mod shutdown;
mod sync {
    mod catalog;
    mod pg {
        mod binary;
        mod catalog;
        mod connections;
        mod lsn;
        mod sql;
    }
}
