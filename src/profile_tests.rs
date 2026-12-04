use super::*;
use std::collections::HashMap;

/// A configuration from `vars`.
fn config(vars: &[(&str, &str)]) -> Result<Option<Config>, String> {
    let vars: HashMap<String, String> = vars
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    Config::from_lookup(|key| vars.get(key).cloned())
}

/// Nothing set, or the URL blank, is off: no profiler, nothing
/// installed.
#[test]
fn without_a_url_profiling_is_off() {
    assert_eq!(config(&[]), Ok(None));
    assert_eq!(config(&[("STREAMGRES_PYROSCOPE_URL", "  ")]), Ok(None));
    assert_eq!(
        config(&[("STREAMGRES_PYROSCOPE_SAMPLE_RATE", "50")]),
        Ok(None)
    );
    assert!(matches!(start(None), Ok(None)));
}

#[test]
fn streamgres_profile_names_precede_legacy_xyne_names() {
    let legacy = config(&[("XYNE_SYNC_PYROSCOPE_URL", "http://legacy:4040")])
        .unwrap()
        .unwrap();
    assert_eq!(legacy.url, "http://legacy:4040");

    let transitional = config(&[("STREAMGRES_SYNC_PYROSCOPE_URL", "http://old:4040")])
        .unwrap()
        .unwrap();
    assert_eq!(transitional.url, "http://old:4040");

    let preferred = config(&[
        ("STREAMGRES_PYROSCOPE_URL", "http://new:4040"),
        ("STREAMGRES_SYNC_PYROSCOPE_URL", "http://old:4040"),
        ("XYNE_SYNC_PYROSCOPE_URL", "http://legacy:4040"),
    ])
    .unwrap()
    .unwrap();
    assert_eq!(preferred.url, "http://new:4040");
}

/// A URL alone takes every default; the image's commit and the pod's
/// name become labels, the image's placeholder commit does not.
#[test]
fn a_url_alone_takes_the_defaults() {
    let on = config(&[
        ("STREAMGRES_PYROSCOPE_URL", "http://pyroscope:4040/"),
        ("SOURCE_COMMIT", "a12bb82"),
        ("HOSTNAME", "streamgres-0"),
    ])
    .unwrap()
    .unwrap();
    let version = format!("{}+a12bb82", env!("CARGO_PKG_VERSION"));
    assert_eq!(
        on,
        Config {
            url: "http://pyroscope:4040".to_owned(),
            application: "streamgres".to_owned(),
            sample_rate: 100,
            basic_auth: None,
            tenant: None,
            tags: vec![
                ("version".to_owned(), version),
                ("service_git_ref".to_owned(), "a12bb82".to_owned()),
                ("instance".to_owned(), "streamgres-0".to_owned()),
            ],
            heap: true,
        }
    );
    let placeholder = config(&[
        ("STREAMGRES_PYROSCOPE_URL", "http://pyroscope:4040"),
        ("SOURCE_COMMIT", "unknown"),
    ])
    .unwrap()
    .unwrap();
    assert_eq!(
        placeholder.tags,
        vec![("version".to_owned(), env!("CARGO_PKG_VERSION").to_owned())]
    );
}

/// Grafana Cloud's settings: https, basic authentication, a tenant,
/// a lower rate and tags of the deployment's own, one overriding the
/// version.
#[test]
fn every_setting_is_read() {
    let on = config(&[
        (
            "STREAMGRES_PYROSCOPE_URL",
            "https://profiles-prod-001.grafana.net",
        ),
        ("STREAMGRES_PYROSCOPE_APPLICATION", "streamgres-sandbox"),
        ("STREAMGRES_PYROSCOPE_SAMPLE_RATE", "49"),
        ("STREAMGRES_PYROSCOPE_USER", "123456"),
        ("STREAMGRES_PYROSCOPE_PASSWORD", "glc_token"),
        ("STREAMGRES_PYROSCOPE_TENANT", "team-a"),
        (
            "STREAMGRES_PYROSCOPE_TAGS",
            "env=sandbox, region = asia_south1 ,version=canary,",
        ),
    ])
    .unwrap()
    .unwrap();
    assert_eq!(on.url, "https://profiles-prod-001.grafana.net");
    assert_eq!(on.application, "streamgres-sandbox");
    assert_eq!(on.sample_rate, 49);
    assert_eq!(
        on.basic_auth,
        Some(("123456".to_owned(), "glc_token".to_owned()))
    );
    assert_eq!(on.tenant.as_deref(), Some("team-a"));
    assert!(on.heap);
    for (text, heap) in [("false", false), ("0", false), ("true", true), ("1", true)] {
        let set = config(&[
            ("STREAMGRES_PYROSCOPE_URL", "http://pyroscope:4040"),
            ("STREAMGRES_PYROSCOPE_HEAP", text),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(set.heap, heap, "{text}");
    }
    assert_eq!(
        on.tags,
        vec![
            ("version".to_owned(), "canary".to_owned()),
            ("env".to_owned(), "sandbox".to_owned()),
            ("region".to_owned(), "asia_south1".to_owned()),
        ]
    );
}

/// A malformed setting stops the server at startup with its name,
/// rather than profiling with something else than was asked.
#[test]
fn a_malformed_setting_is_refused() {
    let url = ("STREAMGRES_PYROSCOPE_URL", "http://pyroscope:4040");
    let refused = |vars: &[(&str, &str)], names: &str| {
        let error = config(vars).unwrap_err();
        assert!(error.contains(names), "{error}");
    };
    for bad in [
        "pyroscope:4040",
        "localhost:4040",
        "ftp://pyroscope",
        "http://",
        "http://pyroscope:4040/?a=b",
        "http://pyroscope:4040/#top",
    ] {
        refused(
            &[("STREAMGRES_PYROSCOPE_URL", bad)],
            "STREAMGRES_PYROSCOPE_URL",
        );
    }
    for bad in ["0", "1001", "-5", "fast", "1.5"] {
        refused(
            &[url, ("STREAMGRES_PYROSCOPE_SAMPLE_RATE", bad)],
            "STREAMGRES_PYROSCOPE_SAMPLE_RATE",
        );
    }
    refused(
        &[url, ("STREAMGRES_PYROSCOPE_USER", "123456")],
        "STREAMGRES_PYROSCOPE_PASSWORD",
    );
    refused(
        &[url, ("STREAMGRES_PYROSCOPE_PASSWORD", "glc_token")],
        "STREAMGRES_PYROSCOPE_USER",
    );
    for bad in [
        "env",
        "env=",
        "=sandbox",
        "9env=x",
        "env.name=x",
        "a-b=c",
        "__name__=x",
    ] {
        refused(
            &[url, ("STREAMGRES_PYROSCOPE_TAGS", bad)],
            "STREAMGRES_PYROSCOPE_TAGS",
        );
    }
    for bad in ["yes", "off", "TRUE"] {
        refused(
            &[url, ("STREAMGRES_PYROSCOPE_HEAP", bad)],
            "STREAMGRES_PYROSCOPE_HEAP",
        );
    }
    refused(
        &[url, ("STREAMGRES_PYROSCOPE_TAGS", "thread_name=x")],
        "`thread_name`",
    );
}

/// The agent appends `push.v1.PusherService/Push` as path segments to
/// the URL it is given: the base kept by the configuration yields the
/// push endpoint under any path prefix, with no empty segment.
#[test]
fn the_push_path_lands_under_the_base() {
    let pushed = |text: &str| {
        let mut url = reqwest::Url::parse(&base_url(text).unwrap()).unwrap();
        url.path_segments_mut()
            .unwrap()
            .push("push.v1.PusherService")
            .push("Push");
        url.to_string()
    };
    assert_eq!(
        pushed("http://pyroscope:4040"),
        "http://pyroscope:4040/push.v1.PusherService/Push"
    );
    assert_eq!(
        pushed("http://pyroscope:4040/"),
        "http://pyroscope:4040/push.v1.PusherService/Push"
    );
    assert_eq!(
        pushed("https://gateway/pyroscope/"),
        "https://gateway/pyroscope/push.v1.PusherService/Push"
    );
}

/// Only the agent's records are carried into the server's log.
#[test]
fn the_bridge_takes_the_agents_records_only() {
    assert!(from_agent("pyroscope::session"));
    assert!(from_agent("Pyroscope::Session"));
    assert!(from_agent("pyroscope"));
    assert!(!from_agent("tokio_postgres::connection"));
    assert!(!from_agent("rustls::client"));
    assert!(!from_agent("pyro"));
}
