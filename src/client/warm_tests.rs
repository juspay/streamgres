use super::*;
use crate::model::{DbColumn, DbTable, ValueType};
use crate::sync::MemoryStorage;
use serde_json::json;

/// A file of its own for one test.
fn scratch(name: &str) -> PathBuf {
    let mut path = std::env::temp_dir();
    path.push(format!(
        "streamgres-warm-{name}-{}.json",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    path
}

/// The AST of a thread's messages.
fn thread(id: &str) -> Json {
    json!({
        "table": "messages",
        "where": { "type": "simple", "op": "=", "left": { "type": "column", "name": "conversationId" }, "right": { "type": "literal", "value": id } }
    })
}

#[test]
fn shapes_round_trip_through_the_file_most_recent_first() {
    let path = scratch("round-trip");
    let warm = WarmStart::new(Some(path.clone()), 2);
    warm.record("conversationMessages", &thread("a"));
    warm.record("conversationMessages", &thread("a"));
    assert_eq!(warm.len(), 1, "the same shape twice is one shape");
    {
        let mut seen = warm.lock();
        seen.values_mut().next().unwrap().last -= 10;
    }
    warm.record("conversationMessages", &thread("b"));
    warm.record("conversationMessages", &thread("c"));
    assert_eq!(warm.len(), 2, "the capacity drops the oldest");
    warm.save();
    warm.save();
    let again = WarmStart::new(Some(path.clone()), 10);
    let loaded = again.load();
    let ids: Vec<String> = loaded
        .iter()
        .map(|shape| {
            let ast: Json = serde_json::from_str(shape.ast.get()).unwrap();
            ast["where"]["right"]["value"].as_str().unwrap().to_owned()
        })
        .collect();
    assert!(
        ids.contains(&"b".to_owned()) && ids.contains(&"c".to_owned()),
        "{ids:?}"
    );
    assert!(!ids.contains(&"a".to_owned()));
    assert!(loaded[0].last >= loaded[1].last, "most recent first");
    assert_eq!(again.len(), 2, "the loaded shapes are the starting set");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn nothing_is_kept_without_a_file() {
    let warm = WarmStart::new(None, 10);
    warm.record("conversationMessages", &thread("a"));
    assert!(warm.is_empty());
    assert!(warm.load().is_empty());
    warm.save();
}

#[tokio::test]
async fn a_replay_fills_the_plan_cache_within_its_budget() {
    let catalog = Catalog::new(vec![DbTable::new(
        "messages",
        ["messageId"],
        vec![
            DbColumn::new("messageId", ValueType::String),
            DbColumn::new("conversationId", ValueType::String),
        ],
    )]);
    let cache = PlanCache::new(Duration::from_secs(60), 100);
    let storage = MemoryStorage::new();
    let policy = Policy {
        limit: 1000,
        preferred: super::super::plan::Side::Parent,
    };
    let raw = |ast: Json| RawValue::from_string(ast.to_string()).unwrap();
    let shapes = vec![
        Shape {
            name: "conversationMessages".into(),
            ast: raw(thread("a")),
            last: 2,
        },
        Shape {
            name: "conversationMessages".into(),
            ast: raw(thread("b")),
            last: 1,
        },
        Shape {
            name: "broken".into(),
            ast: raw(json!({ "table": "nowhere" })),
            last: 0,
        },
    ];
    let replayed = WarmStart::replay(
        shapes.clone(),
        &catalog,
        policy,
        &cache,
        &storage,
        Duration::from_secs(10),
        4,
    )
    .await;
    assert_eq!(
        replayed,
        Replayed {
            planned: 2,
            failed: 1,
            skipped: 0
        }
    );
    assert_eq!(cache.len(), 2, "each thread is planned on its own");
    let none = WarmStart::replay(
        shapes,
        &catalog,
        policy,
        &PlanCache::new(Duration::from_secs(60), 100),
        &storage,
        Duration::ZERO,
        4,
    )
    .await;
    assert_eq!(none.skipped, 3, "a spent budget plans nothing");
}
