use std::time::Duration;
use streamgres::client::config::*;
use streamgres::sync::pg::Keepalive;

/// The configuration `vars` describe, over the three variables that
/// have no default.
fn config(vars: &[(&str, &str)]) -> Result<Config, String> {
    Config::from_lookup(|name| match name {
        "STREAMGRES_PG_DSN" => Some("postgresql://u:p@db/app".to_owned()),
        "STREAMGRES_MASTER_PG_DSN" => Some("postgresql://admin:p@db/app".to_owned()),
        "STREAMGRES_QUERY_URL" => Some("http://app/query".to_owned()),
        "STREAMGRES_MUTATE_URL" => Some("http://app/push".to_owned()),
        _ => vars
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned()),
    })
}

#[test]
fn primary_database_is_required() {
    let error = Config::from_lookup(|name| match name {
        "STREAMGRES_PG_DSN" => Some("postgresql://db/app".to_owned()),
        "STREAMGRES_QUERY_URL" => Some("http://app/query".to_owned()),
        "STREAMGRES_MUTATE_URL" => Some("http://app/push".to_owned()),
        _ => None,
    })
    .unwrap_err();
    assert!(error.contains("STREAMGRES_MASTER_PG_DSN"));
}

/// The DDL trigger and its message prefix follow zero-cache's naming
/// from the app id and the shard unless named outright.
#[test]
fn each_config_names_a_slot_of_its_own() {
    let first = config(&[("STREAMGRES_SLOT", "ignored")]).unwrap();
    let second = config(&[]).unwrap();
    for slot in [&first.slot, &second.slot] {
        let id = slot.strip_prefix("streamgres_slot_").expect("the prefix");
        assert_eq!(id.len(), 32);
        assert!(
            id.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
        assert!(slot.len() <= 63, "PostgreSQL caps slot names at 63 bytes");
    }
    assert_ne!(first.slot, second.slot);
    assert_eq!(first.engine_settings().slot, first.slot);
}

#[test]
fn read_dsn_defaults_to_direct_dsn_and_can_be_overridden() {
    let direct = config(&[]).unwrap();
    assert_eq!(direct.read_dsn, direct.dsn);
    assert_eq!(direct.engine_settings().read_dsn, direct.dsn);

    let pooled = config(&[("STREAMGRES_READ_PG_DSN", "postgresql://u:p@pooler/app")]).unwrap();
    assert_eq!(pooled.dsn, "postgresql://u:p@db/app");
    assert_eq!(pooled.read_dsn, "postgresql://u:p@pooler/app");
    assert_eq!(pooled.engine_settings().read_dsn, pooled.read_dsn);
}

#[test]
fn read_idle_connection_limit_defaults_and_allows_zero() {
    let defaults = config(&[]).unwrap();
    assert_eq!(defaults.read_idle_connections, 16);
    assert_eq!(defaults.engine_settings().read_idle_connections, 16);

    let no_idle = config(&[("STREAMGRES_READ_IDLE_CONNECTIONS", "0")]).unwrap();
    assert_eq!(no_idle.read_idle_connections, 0);
    assert_eq!(no_idle.engine_settings().read_idle_connections, 0);

    let invalid = config(&[("STREAMGRES_READ_IDLE_CONNECTIONS", "many")]).unwrap_err();
    assert!(invalid.contains("STREAMGRES_READ_IDLE_CONNECTIONS"));
}

#[test]
fn the_publication_is_read_not_derived() {
    assert_eq!(config(&[]).unwrap().publication, "streamgres");
    let config = config_with(&[("STREAMGRES_PUBLICATION", "sdlc_feed")]);
    assert_eq!(config.publication, "sdlc_feed");
    assert_eq!(config.engine_settings().publication, "sdlc_feed");
}

#[test]
fn streamgres_names_take_precedence_and_xyne_names_remain_compatible() {
    let legacy = config_with(&[("XYNE_SYNC_ADDR", "127.0.0.1:4848")]);
    assert_eq!(legacy.bind, "127.0.0.1:4848");

    let transitional = config_with(&[("STREAMGRES_SYNC_ADDR", "127.0.0.1:5000")]);
    assert_eq!(transitional.bind, "127.0.0.1:5000");

    let preferred = config_with(&[
        ("STREAMGRES_ADDR", "0.0.0.0:5000"),
        ("STREAMGRES_SYNC_ADDR", "127.0.0.1:5000"),
        ("XYNE_SYNC_ADDR", "127.0.0.1:4848"),
    ]);
    assert_eq!(preferred.bind, "0.0.0.0:5000");
}

#[test]
fn metrics_prefix_is_configurable_and_validated() {
    assert_eq!(config(&[]).unwrap().metrics_prefix, "streamgres");
    assert_eq!(
        config_with(&[("STREAMGRES_METRICS_PREFIX", "streamgres")]).metrics_prefix,
        "streamgres"
    );
    let error = config(&[("STREAMGRES_METRICS_PREFIX", "bad-prefix")]).unwrap_err();
    assert!(error.contains("STREAMGRES_METRICS_PREFIX"), "{error}");
}

#[test]
fn inactive_slot_cleanup_is_off_unless_an_age_is_set() {
    assert_eq!(config(&[]).unwrap().slot_cleanup_age, Duration::ZERO);
    let config = config_with(&[("STREAMGRES_SLOT_CLEANUP_AGE_MS", "3600000")]);
    assert_eq!(config.slot_cleanup_age, Duration::from_secs(3600));
    assert_eq!(
        config.engine_settings().slot_cleanup_age,
        Duration::from_secs(3600)
    );
}

#[test]
fn ddl_trigger_and_prefix_follow_the_app_and_shard() {
    let config = config(&[]).unwrap();
    assert_eq!(config.ddl_trigger, "zero_ddl_end_0");
    assert_eq!(config.ddl_prefix, "zero/0/ddl");
    let config = config_with(&[("STREAMGRES_APP_ID", "zero02"), ("STREAMGRES_SHARD", "3")]);
    assert_eq!(config.ddl_trigger, "zero02_ddl_end_3");
    assert_eq!(config.ddl_prefix, "zero02/3/ddl");
    assert_eq!(config.engine_settings().ddl_trigger, "zero02_ddl_end_3");
}

/// [`config`], expected to parse.
fn config_with(vars: &[(&str, &str)]) -> Config {
    config(vars).unwrap()
}

/// Left alone, the database connections are probed after 30 s of
/// silence, every 10 s while unanswered, three times.
#[test]
fn the_keepalive_has_its_defaults() {
    let keepalive = config(&[]).unwrap().engine_settings().keepalive;
    assert_eq!(
        keepalive,
        Keepalive {
            idle: Duration::from_secs(30),
            interval: Duration::from_secs(10),
            retries: 3,
        }
    );
}

/// The three variables set the probing and reach the engine's settings.
#[test]
fn the_keepalive_is_read_from_the_environment() {
    let keepalive = config(&[
        ("STREAMGRES_PG_KEEPALIVE_IDLE_MS", "5000"),
        ("STREAMGRES_PG_KEEPALIVE_INTERVAL_MS", "2000"),
        ("STREAMGRES_PG_KEEPALIVE_RETRIES", "5"),
    ])
    .unwrap()
    .engine_settings()
    .keepalive;
    assert_eq!(
        keepalive,
        Keepalive {
            idle: Duration::from_secs(5),
            interval: Duration::from_secs(2),
            retries: 5,
        }
    );
}

/// Zero disables the message size cap, so it is refused.
#[test]
fn zero_max_message_bytes_is_refused() {
    let error = config(&[("STREAMGRES_MAX_MESSAGE_BYTES", "0")]).unwrap_err();
    assert!(error.contains("STREAMGRES_MAX_MESSAGE_BYTES"), "{error}");
}

/// A value that is not a number is refused by the variable's name.
#[test]
fn a_malformed_keepalive_is_refused_by_name() {
    let error = config(&[("STREAMGRES_PG_KEEPALIVE_RETRIES", "three")]).unwrap_err();
    assert!(error.contains("STREAMGRES_PG_KEEPALIVE_RETRIES"), "{error}");
    let error = config(&[("STREAMGRES_PG_KEEPALIVE_IDLE_MS", "soon")]).unwrap_err();
    assert!(error.contains("STREAMGRES_PG_KEEPALIVE_IDLE_MS"), "{error}");
}
