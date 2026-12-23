use super::*;
use crate::cache::CacheConfig;
use crate::cache::config::Ttl;
use crate::cache::state::Usage;
use crate::model::{DbColumn, DbTable, ValueType};

/// An engine that runs nothing: each instance is handed to the test.
pub(crate) struct Scripted<F: Fn(&Shutdown) -> Result<Instance, String> + Send + Sync + 'static>(
    pub F,
);

impl<F: Fn(&Shutdown) -> Result<Instance, String> + Send + Sync + 'static> Engine for Scripted<F> {
    fn run(
        &self,
        stopping: &Shutdown,
        _start_timeout: Duration,
        serve: Serve<'_>,
    ) -> Result<(), EngineError> {
        let instance = (self.0)(stopping)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        runtime.block_on(serve(instance)).map_err(EngineError::from)
    }

    fn read_origin<'a>(
        &'a self,
        _sql: Arc<Sql>,
        _timeout: Duration,
        _reuse_session: bool,
        _permit: tokio::sync::OwnedSemaphorePermit,
    ) -> SendFuture<'a, Result<Rows, SessionError>> {
        Box::pin(async { Err(SessionError::Other("no origin".to_owned())) })
    }

    fn check_origin<'a>(
        &'a self,
        _sql: &'a str,
        _params: [Vec<String>; 3],
    ) -> SendFuture<'a, Result<Vec<String>, String>> {
        Box::pin(async { Err("no origin".to_owned()) })
    }

    fn origin_types(&self, _timeout: Duration) -> SendFuture<'_, Result<Vec<TypeOid>, String>> {
        Box::pin(async { Err("no origin".to_owned()) })
    }
}

fn idle(stopping: &Shutdown) -> Result<Instance, String> {
    let _ = stopping;
    Err("no instance".to_owned())
}

#[test]
fn a_panicking_engine_is_marked_down_and_restarted() {
    let shared = Shared::new(CacheConfig::default(), Arc::new(Scripted(idle)));
    let mut attempts = 0;
    let mut recovered = false;
    supervise_with(&shared, |shared| {
        attempts += 1;
        if attempts == 1 {
            let (commands, _) = mpsc::channel(1);
            let (unsubscribe, _) = mpsc::unbounded_channel();
            shared.write().started(Running {
                commands,
                unsubscribe,
                catalog: Arc::new(crate::model::Catalog::new(vec![])),
                name: "injected".into(),
            });
            panic!("injected engine panic");
        }
        recovered = matches!(&shared.read().phase, Phase::Down(error) if error.reason().contains("injected engine panic"));
        shared.stop();
        Ok(())
    });
    assert_eq!(attempts, 2);
    assert!(recovered);
    assert_eq!(shared.counters.restarts.load(Ordering::Relaxed), 1);
    assert!(matches!(shared.read().phase, Phase::Stopped));
}

/// A table `t (id, n)`.
pub(crate) fn catalog() -> Arc<Catalog> {
    let column = |name| DbColumn::new(name, ValueType::Int).with_type_oid(20);
    let table = DbTable::new("t", ["id"], vec![column("id"), column("n")]);
    Arc::new(Catalog::new(vec![table]))
}

/// Loads two kept queries again on `shared`, on an engine that is already gone unless `running`; the outcome and the entries registered.
async fn rehydrated(
    shared: &Shared,
    watched: bool,
    running: bool,
) -> (Result<(), String>, Vec<u64>) {
    let (commands, mut receive) = mpsc::channel(2);
    if !running {
        receive.close();
    }
    let (unsubscribe, _) = mpsc::unbounded_channel();
    let carried = ["SELECT id FROM t", "SELECT id FROM t WHERE id = 1"].map(|sql| Carried {
        sql: sql.into(),
        binds: Arc::from([]),
        usage: Arc::new(Usage::new(0, Ttl::Forever)),
        watched,
    });
    let outcome = rehydrate(shared, carried.into(), &catalog(), &commands, &unsubscribe).await;
    let mut registered = Vec::new();
    while let Ok(Command::Register { token, .. }) = receive.try_recv() {
        registered.push(token);
    }
    (outcome, registered)
}

#[tokio::test]
async fn a_failed_rehydration_keeps_every_entry_for_the_next_engine() {
    let shared = Shared::new(CacheConfig::default(), Arc::new(Scripted(idle)));
    assert!(rehydrated(&shared, false, false).await.0.is_err());
    assert_eq!(shared.read().entries.len(), 2);
}

#[tokio::test]
async fn rehydration_registers_only_the_entries_it_could_keep() {
    let config = CacheConfig {
        max_entries: 1,
        ..CacheConfig::default()
    };
    let shared = Shared::new(config, Arc::new(Scripted(idle)));
    let (outcome, registered) = rehydrated(&shared, false, true).await;
    assert!(outcome.is_ok());
    let kept: Vec<u64> = shared.read().entries.keys().copied().collect();
    assert_eq!(registered, kept);
}

#[tokio::test]
async fn rehydration_keeps_the_watch_and_ttl_of_a_query_a_read_already_restored() {
    let shared = Shared::new(CacheConfig::default(), Arc::new(Scripted(idle)));
    let select = crate::parser::parse_select("SELECT id FROM t", &[], &catalog()).unwrap();
    let mut state = shared.write();
    let (id, _) = state.add_entry(select.query, 8, 0, Ttl::Immediate, "".into(), Arc::from([]));
    drop(state);
    assert!(rehydrated(&shared, true, true).await.0.is_ok());
    let state = shared.read();
    assert!(state.entries[&id].watched);
    assert_eq!(state.entries[&id].ttl(), Ttl::Forever);
}
