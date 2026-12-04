#[test]
fn fallback_classifies_read_and_control_statements() {
    for sql in [
        "SELECT 1",
        "/* outer /* nested */ tail */ SELECT 1",
        "-- note\rVALUES (1)",
    ] {
        assert!(super::is_read_statement(sql));
    }
    for sql in [
        "BEGIN",
        "SET search_path = public",
        "ROLLBACK",
        "/* unfinished",
    ] {
        assert!(!super::is_read_statement(sql));
    }
    let shown = format!(
        "{:?}",
        crate::cache::Sql::new("SELECT 'private_literal'").bind("private_bind")
    );
    assert!(!shown.contains("private_literal") && !shown.contains("private_bind"));
}

/// No password survives in what `Debug` prints.
#[test]
fn the_dsn_is_redacted() {
    use super::redacted;
    for dsn in [
        "postgres://app:s3cret@db:5432/x",
        "postgres://app:s3%40cret@db/x",
        "postgres://db/x?password=s3cret&sslmode=require",
        "host=db password='s3cret' user=app",
        "host=db PASSWORD=s3cret user=app",
        "host=db password = s3cret user=app",
        r"host=db password='s3\'cret' user=app",
        "not a dsn s3cret",
    ] {
        let shown = redacted(dsn);
        assert!(!shown.contains("s3"), "{dsn} → {shown}");
    }
    assert_eq!(
        redacted("postgres://app:s3cret@db:5432/x"),
        "user=app host=db port=5432 dbname=x password=***"
    );
    let debug = format!("{:?}", super::PgConfig::new("postgres://app:s3cret@db/x"));
    assert!(!debug.contains("s3cret"), "{debug}");
}

use super::*;

#[tokio::test]
async fn source_sampling_retries_after_a_stalled_checkout() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let attempts = Arc::new(AtomicUsize::new(0));
    let checked = attempts.clone();
    let connections = Arc::new(move || {
        let checked = checked.clone();
        async move {
            checked.fetch_add(1, Ordering::Relaxed);
            std::future::pending::<Result<connections::Lease, String>>().await
        }
    });
    let (sender, receiver) = mpsc::unbounded_channel();
    let sampling = sample_source(connections, sender);
    tokio::pin!(sampling);
    tokio::select! {
        () = &mut sampling => panic!("sampling ended before its receiver closed"),
        () = tokio::time::sleep(SAMPLE_TIMEOUT + Duration::from_millis(500)) => {}
    }
    assert!(
        attempts.load(Ordering::Relaxed) >= 2,
        "a stalled checkout permanently stopped sampling"
    );
    drop(receiver);
}

/// The feed watches table shapes instead of a DDL trigger, and slot cleanup is left to the engine's start.
#[test]
fn settings_follow_the_config() {
    let config = PgConfig::new("postgresql://localhost/app");
    let settings = config.settings("slot_x".to_owned(), Arc::new(Shapes::new()));
    assert!(settings.shapes.is_some());
    assert!(settings.ddl_trigger.is_empty());
    assert_eq!(settings.slot_cleanup_age, Duration::ZERO);
    assert_eq!(config.slot_cleanup_age, SLOT_CLEANUP_AGE);
    assert_eq!(super::sql_name("lib_ready"), "lib_ready");
    assert_eq!(super::sql_name("Billing"), "\"Billing\"");
    assert!(settings.settle_reports);
    assert_eq!(settings.read_dsn, "postgresql://localhost/app");
}
