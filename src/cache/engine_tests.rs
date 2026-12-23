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

fn catalog() -> Arc<Catalog> {
    Arc::new(Catalog::new(vec![DbTable::new(
        "t",
        ["id"],
        vec![DbColumn::new("id", ValueType::Int).with_type_oid(20)],
    )]))
}

fn carried(sql: &str, ttl: Ttl, watched: bool) -> Carried {
    Carried {
        sql: sql.into(),
        binds: Arc::from([]),
        usage: Arc::new(Usage::new(0, ttl)),
        watched,
    }
}

#[tokio::test]
async fn a_failed_rehydration_keeps_every_entry_for_the_next_engine() {
    let shared = Shared::new(CacheConfig::default(), Arc::new(Scripted(idle)));
    let sql = [
        "SELECT id FROM t WHERE id = 1",
        "SELECT id FROM t WHERE id = 2",
    ];
    let carried = Vec::from(sql.map(|sql| carried(sql, Ttl::Forever, false)));
    let (commands, receive) = mpsc::channel(1);
    drop(receive);
    let (unsubscribe, _) = mpsc::unbounded_channel();
    assert!(
        rehydrate(&shared, carried, &catalog(), &commands, &unsubscribe)
            .await
            .is_err()
    );
    let state = shared.read();
    let mut kept: Vec<_> = state
        .entries
        .values()
        .map(|entry| entry.sql.as_ref())
        .collect();
    kept.sort_unstable();
    assert_eq!(kept, sql);
}

#[tokio::test]
async fn rehydration_skips_a_register_for_an_entry_evicted_while_restoring() {
    let config = CacheConfig {
        max_entries: 1,
        ..CacheConfig::default()
    };
    let shared = Shared::new(config, Arc::new(Scripted(idle)));
    let carried = Vec::from(
        [
            "SELECT id FROM t WHERE id = 1",
            "SELECT id FROM t WHERE id = 2",
        ]
        .map(|sql| carried(sql, Ttl::Forever, false)),
    );
    let (commands, mut receive) = mpsc::channel(2);
    let (unsubscribe, _) = mpsc::unbounded_channel();
    rehydrate(&shared, carried, &catalog(), &commands, &unsubscribe)
        .await
        .unwrap();
    let Command::Register { token, .. } = receive.try_recv().unwrap() else {
        panic!("a register command")
    };
    assert!(shared.read().entries.contains_key(&token));
    assert!(receive.try_recv().is_err());
}

#[tokio::test]
async fn rehydration_retains_a_query_a_read_already_restored() {
    let shared = Shared::new(CacheConfig::default(), Arc::new(Scripted(idle)));
    let catalog = catalog();
    let sql = "SELECT id FROM t";
    let select = crate::parser::parse_select(sql, &[], &catalog).unwrap();
    let (id, _) =
        shared
            .write()
            .add_entry(select.query, 8, 0, Ttl::Immediate, "".into(), Arc::from([]));
    let (commands, _) = mpsc::channel(1);
    let (unsubscribe, _) = mpsc::unbounded_channel();
    let kept = carried(sql, Ttl::Forever, true);
    rehydrate(&shared, vec![kept], &catalog, &commands, &unsubscribe)
        .await
        .unwrap();
    let state = shared.read();
    assert!(state.entries[&id].watched);
    assert_eq!(state.entries[&id].ttl(), Ttl::Forever);
}
