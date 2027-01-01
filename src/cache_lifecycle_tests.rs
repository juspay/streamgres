use super::*;
use std::sync::mpsc;
use std::time::Duration;

#[test]
fn an_unrepresentable_wait_produces_a_future_deadline() {
    let now = tokio::time::Instant::now();
    assert!(super::api::deadline(Duration::MAX) > now);
}

#[test]
fn loading_and_settling_reads_extend_retention() {
    use crate::model::{Catalog, DbColumn, DbTable, ValueType};
    let engine = Arc::new(engine::tests::Scripted(|_: &crate::shutdown::Shutdown| {
        Err("unused".to_owned())
    }));
    let shared = Arc::new(Shared::new(CacheConfig::default(), engine));
    let cache = Cache {
        shared,
        supervisor: Mutex::new(None),
        failures: Mutex::new(Vec::new()),
    };
    let catalog = Arc::new(Catalog::new(vec![DbTable::new(
        "t",
        ["id"],
        vec![DbColumn::new("id", ValueType::Int)],
    )]));
    let version = CatalogVersion::of(&catalog);
    let select = cache
        .shared
        .parsed
        .get_or_parse("SELECT id FROM t", &[], &version, &catalog)
        .unwrap();
    let mut state = cache.shared.write();
    let (id, _) = state.add_entry(
        select.query.clone(),
        10,
        0,
        Ttl::Immediate,
        "SELECT id FROM t".into(),
        Arc::from([]),
    );
    assert!(matches!(
        cache
            .look(&state, &select, &version, Ttl::Forever, None)
            .unwrap(),
        Found::Filling
    ));
    assert_eq!(state.entries[&id].ttl(), Ttl::Forever);
    state.entries.get_mut(&id).unwrap().usage = Arc::new(state::Usage::new(0, Ttl::Immediate));
    state.entries.get_mut(&id).unwrap().fill = Fill::Settling(Instant::now(), Some(Vec::new()));
    assert!(
        !matches!(
            cache.look(&state, &select, &version, Ttl::Forever, None),
            Ok(Found::Filling)
        ),
        "a query settling for less than max_lag answers with its rows as they last were exact"
    );
    assert_eq!(state.entries[&id].ttl(), Ttl::Forever);
    state.entries.get_mut(&id).unwrap().fill = Fill::Settling(Instant::now(), None);
    assert!(matches!(
        cache.look(&state, &select, &version, Ttl::Forever, None),
        Ok(Found::Filling)
    ));
}

#[test]
fn concurrent_stop_waits_for_the_same_cleanup() {
    let (started, running) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    let engine = Arc::new(engine::tests::Scripted(move |_| {
        started.send(()).unwrap();
        wait.lock().unwrap().recv().unwrap();
        Err("test stopped".to_owned())
    }));
    let cache = Arc::new(Cache::start(CacheConfig::default(), engine));
    running.recv_timeout(Duration::from_secs(5)).unwrap();
    let first = cache.clone();
    let first = std::thread::spawn(move || first.stop());
    let deadline = Instant::now() + Duration::from_secs(5);
    while cache.supervisor.try_lock().is_ok() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    let second = cache.clone();
    let (done, observed) = mpsc::channel();
    let second = std::thread::spawn(move || {
        second.stop();
        done.send(()).unwrap();
    });
    let premature = observed.recv_timeout(Duration::from_millis(100));
    release.send(()).unwrap();
    first.join().unwrap();
    second.join().unwrap();
    assert!(
        premature.is_err(),
        "a concurrent stop returned before cleanup"
    );
}

#[test]
fn dropping_cache_does_not_wait_for_supervisor_cleanup() {
    let (started, running) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    let engine = Arc::new(engine::tests::Scripted(move |_| {
        started.send(()).unwrap();
        wait.lock().unwrap().recv().unwrap();
        Err("test stopped".to_owned())
    }));
    let cache = Cache::start(CacheConfig::default(), engine);
    running.recv_timeout(Duration::from_secs(5)).unwrap();
    let shared = cache.shared.clone();
    let (dropped, observed) = mpsc::channel();
    let dropper = std::thread::spawn(move || {
        drop(cache);
        dropped.send(()).unwrap();
    });
    let returned = observed.recv_timeout(Duration::from_secs(1));
    // Release even on failure so the regression cannot strand a thread.
    release.send(()).unwrap();
    dropper.join().unwrap();
    assert!(returned.is_ok(), "Drop waited for the blocked supervisor");
    assert!(shared.stopping.requested());
}
