use super::*;

fn cache() -> EstimateCache {
    EstimateCache::new(Duration::from_secs(60), 100)
}

/// The one lookup of `key` on `table`.
fn one(cache: &EstimateCache, table: &str, key: EstimateKey) -> Lookup {
    cache.lookup(&[(table, key)]).pop().expect("one lookup")
}

fn asking(lookup: Lookup) -> Asking {
    match lookup {
        Lookup::Ask(asking) => asking,
        _ => panic!("expected to ask"),
    }
}

/// A statement is asked once, then answered from the cache; another
/// literal is another statement.
#[test]
fn an_answer_is_kept_by_its_statement() {
    let cache = cache();
    let key = EstimateKey::statement("EXPLAIN SELECT 1 FROM t WHERE a = 'me'");
    cache.answer(asking(one(&cache, "t", key)), Ok(Answer::Rows(7.0)));
    assert!(matches!(one(&cache, "t", key), Lookup::Known(Answer::Rows(rows)) if rows == 7.0));
    let other = EstimateKey::statement("EXPLAIN SELECT 1 FROM t WHERE a = 'you'");
    assert!(matches!(one(&cache, "t", other), Lookup::Ask(_)));
    assert_ne!(
        EstimateKey::statement("t.a"),
        EstimateKey::column("t", "a"),
        "a statement is not a column"
    );
    assert_eq!(cache.len(), 1);
}

/// A statement asked while another batch asks it waits for that
/// answer; a failure reaches those waiting and is not kept.
#[test]
fn an_ask_under_way_is_shared() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let cache = cache();
        let key = EstimateKey::statement("x");
        let first = asking(one(&cache, "t", key));
        let Lookup::Wait(mut waiting) = one(&cache, "t", key) else {
            panic!("expected to wait");
        };
        cache.answer(first, Ok(Answer::Rows(3.0)));
        let seen = waiting
            .wait_for(Option::is_some)
            .await
            .expect("answered")
            .clone();
        assert_eq!(seen, Some(Ok(Answer::Rows(3.0))));

        let failing = EstimateKey::statement("y");
        let first = asking(one(&cache, "t", failing));
        let Lookup::Wait(mut waiting) = one(&cache, "t", failing) else {
            panic!("expected to wait");
        };
        cache.answer(first, Err("down".to_owned()));
        let seen = waiting
            .wait_for(Option::is_some)
            .await
            .expect("answered")
            .clone();
        assert_eq!(seen, Some(Err("down".to_owned())));
        assert!(
            matches!(one(&cache, "t", failing), Lookup::Ask(_)),
            "not kept"
        );
    });
}

/// An asker that went away leaves the statement to the next to ask.
#[test]
fn an_abandoned_ask_is_asked_again() {
    let cache = cache();
    let key = EstimateKey::statement("x");
    drop(asking(one(&cache, "t", key)));
    assert!(matches!(one(&cache, "t", key), Lookup::Ask(_)));
}

/// An answer past its TTL is asked again.
#[test]
fn an_answer_lasts_its_ttl() {
    let cache = EstimateCache {
        born: Instant::now() - Duration::from_secs(120),
        ..EstimateCache::new(Duration::from_secs(60), 100)
    };
    let key = EstimateKey::statement("x");
    let asked = asking(one(&cache, "t", key));
    {
        let mut state = cache.lock();
        let table = state.table("t");
        state.tables[table as usize].insert(
            key,
            Slot::Known {
                answer: Answer::Rows(1.0),
                at: 0,
            },
        );
        state.known += 1;
    }
    drop(asked);
    assert!(
        matches!(one(&cache, "t", key), Lookup::Ask(_)),
        "120 s old, TTL 60 s"
    );
}

/// A table whose size moved, or that is gone, loses its answers; the
/// others keep theirs. The first read only learns the sizes.
#[test]
fn a_table_whose_size_moved_is_forgotten() {
    let cache = cache();
    let size = |name: &str, tuples: &str| (name.to_owned(), tuples.to_owned(), "10".to_owned());
    cache.sizes([size("a", "100"), size("b", "100"), size("c", "5")]);
    for table in ["a", "b", "c"] {
        let key = EstimateKey::statement(table);
        cache.answer(asking(one(&cache, table, key)), Ok(Answer::Rows(1.0)));
    }
    assert_eq!(cache.len(), 3);
    cache.sizes([size("a", "100"), size("b", "250")]);
    assert!(matches!(
        one(&cache, "a", EstimateKey::statement("a")),
        Lookup::Known(_)
    ));
    assert!(
        matches!(one(&cache, "b", EstimateKey::statement("b")), Lookup::Ask(_)),
        "grew"
    );
    assert!(
        matches!(one(&cache, "c", EstimateKey::statement("c")), Lookup::Ask(_)),
        "gone"
    );
    assert_eq!(cache.len(), 1);
}

/// Past its capacity the oldest answers leave first.
#[test]
fn the_oldest_answers_leave_first() {
    let cache = EstimateCache::new(Duration::from_secs(60), 2);
    for name in ["one", "two", "three"] {
        let key = EstimateKey::statement(name);
        cache.answer(asking(one(&cache, "t", key)), Ok(Answer::Rows(1.0)));
    }
    assert_eq!(cache.len(), 2);
    assert!(matches!(
        one(&cache, "t", EstimateKey::statement("one")),
        Lookup::Ask(_)
    ));
    assert!(matches!(
        one(&cache, "t", EstimateKey::statement("three")),
        Lookup::Known(_)
    ));
}

/// The sizes are read once per turn.
#[test]
fn the_sizes_are_due_once_per_turn() {
    let cache = cache();
    assert!(cache.sizes_due());
    assert!(!cache.sizes_due(), "read a moment ago");
}
