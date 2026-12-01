use streamgres::shutdown::Shutdown;

#[tokio::test]
async fn a_failure_requests_shutdown_and_keeps_its_first_cause() {
    let shutdown = Shutdown::new();
    shutdown.fail("feed failed");
    shutdown.fail("engine failed");

    shutdown.wait().await;
    assert!(shutdown.requested());
    assert_eq!(shutdown.failure().as_deref(), Some("feed failed"));
}
