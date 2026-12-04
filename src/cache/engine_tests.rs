use super::*;
use crate::cache::CacheConfig;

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
                catalog: Arc::new(CatalogHandle::new(crate::model::Catalog::new(vec![]))),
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
