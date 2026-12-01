use serde_json::json;
use std::time::Duration;
use streamgres::client::backend::Identity;
use streamgres::client::transform::*;

/// An identity with `token`.
fn identity(token: &str) -> Identity {
    Identity {
        token: Some(token.to_owned()),
        ..Identity::default()
    }
}

#[test]
fn a_transform_is_found_for_its_identity_name_and_arguments_only() {
    let cache = TransformCache::new(Duration::from_secs(60), 10);
    let alice = identity("alice");
    let args = json!([{"channelId": "c1", "limit": 25}]);
    assert!(cache.lookup(&alice, "channelMessages", &args).is_none());
    cache.store(
        &alice,
        "channelMessages",
        &args,
        json!({"table": "messages"}),
    );
    assert_eq!(
        cache.lookup(&alice, "channelMessages", &args),
        Some(json!({"table": "messages"}))
    );
    assert!(
        cache
            .lookup(&identity("bob"), "channelMessages", &args)
            .is_none()
    );
    assert!(cache.lookup(&alice, "channelMembers", &args).is_none());
    assert!(
        cache
            .lookup(
                &alice,
                "channelMessages",
                &json!([{"channelId": "c2", "limit": 25}])
            )
            .is_none()
    );
    let reordered = json!([{"limit": 25, "channelId": "c1"}]);
    assert!(
        cache
            .lookup(&alice, "channelMessages", &reordered)
            .is_some(),
        "the same arguments in another order are the same key"
    );
    assert_eq!(cache.hits_and_misses(), (2, 4));
}

#[test]
fn an_entry_expires_and_the_least_recently_used_leaves_first() {
    let cache = TransformCache::new(Duration::from_millis(20), 2);
    let alice = identity("alice");
    cache.store(&alice, "a", &json!([]), json!(1));
    cache.store(&alice, "b", &json!([]), json!(2));
    assert!(cache.lookup(&alice, "a", &json!([])).is_some());
    cache.store(&alice, "c", &json!([]), json!(3));
    assert_eq!(cache.len(), 2);
    assert!(
        cache.lookup(&alice, "b", &json!([])).is_none(),
        "b was the least recently used"
    );
    assert!(cache.lookup(&alice, "a", &json!([])).is_some());
    std::thread::sleep(Duration::from_millis(30));
    assert!(cache.lookup(&alice, "a", &json!([])).is_none(), "expired");
    assert!(cache.lookup(&alice, "c", &json!([])).is_none(), "expired");
}

#[test]
fn a_zero_ttl_keeps_nothing() {
    let cache = TransformCache::new(Duration::ZERO, 10);
    let alice = identity("alice");
    cache.store(&alice, "a", &json!([]), json!(1));
    assert!(cache.is_empty());
    assert!(cache.lookup(&alice, "a", &json!([])).is_none());
    assert_eq!(
        cache.hits_and_misses(),
        (0, 0),
        "an unused cache counts nothing"
    );
}
