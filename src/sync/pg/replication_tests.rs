use super::*;

/// The session is opened with its idle-in-transaction timeout off and
/// PostgreSQL's end probing at the config's keepalive, in whole
/// seconds, after whatever options the DSN already carries.
#[test]
fn the_session_options_keep_the_session_silent() {
    let mut config = Config::new();
    config
        .keepalives_idle(Duration::from_secs(30))
        .keepalives_interval(Duration::from_millis(10_500))
        .keepalives_retries(3);
    assert_eq!(
        session_options(&config),
        "-c idle_in_transaction_session_timeout=0 -c tcp_keepalives_idle=30 \
             -c tcp_keepalives_interval=10 -c tcp_keepalives_count=3"
    );

    config.options("-c search_path=app");
    assert!(session_options(&config).starts_with("-c search_path=app -c idle_in"));

    let mut config = Config::new();
    config.keepalives(false);
    assert_eq!(
        session_options(&config),
        "-c idle_in_transaction_session_timeout=0"
    );

    let mut config = Config::new();
    config.keepalives_idle(Duration::from_millis(500));
    assert_eq!(
        session_options(&config),
        "-c idle_in_transaction_session_timeout=0 -c tcp_keepalives_idle=1"
    );
}

/// A connected socket of this process's own, with `config` applied.
async fn probed(config: &Config) -> TcpStream {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    keep_alive(&stream, config).unwrap();
    stream
}

/// The kernel probes the socket after the idle time the config names,
/// then at its interval, as many times as it allows.
#[tokio::test]
async fn the_socket_is_probed_as_the_config_asks() {
    let mut config = Config::new();
    config
        .keepalives_idle(Duration::from_secs(30))
        .keepalives_interval(Duration::from_secs(10))
        .keepalives_retries(3);
    let stream = probed(&config).await;
    let socket = SockRef::from(&stream);
    assert!(socket.keepalive().unwrap());
    assert_eq!(
        socket.tcp_keepalive_time().unwrap(),
        Duration::from_secs(30)
    );
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        assert_eq!(
            socket.tcp_keepalive_interval().unwrap(),
            Duration::from_secs(10)
        );
        assert_eq!(socket.tcp_keepalive_retries().unwrap(), 3);
    }
}

/// With the probing turned off the socket is left as the kernel made it.
#[tokio::test]
async fn probing_turned_off_leaves_the_socket_alone() {
    let mut config = Config::new();
    config.keepalives(false);
    let stream = probed(&config).await;
    assert!(!SockRef::from(&stream).keepalive().unwrap());
}
