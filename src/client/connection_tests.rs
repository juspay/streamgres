use super::*;

/// The health check refuses until the feed is past the first snapshot
/// and answers `ok` after it, so a process manager waits for the feed,
/// not the socket.
#[test]
fn health_follows_readiness() {
    assert_eq!(readiness(false).0, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(readiness(true), (StatusCode::OK, "ok"));
}

/// A group's mutation ids and waiting results are read in one
/// statement, each table by its primary key, the group quoted; with no
/// results table, the ids alone.
#[test]
fn a_groups_mutations_are_read_in_one_statement() {
    assert_eq!(
        mutation_state_sql("zero02_0", "g'1", true),
        "SELECT 'l', \"clientID\", \"lastMutationID\"::text, NULL::text FROM \"zero02_0\".\"clients\" WHERE \"clientGroupID\" = 'g''1' \
             UNION ALL SELECT 'r', \"clientID\", \"mutationID\"::text, \"result\"::text FROM \"zero02_0\".\"mutations\" WHERE \"clientGroupID\" = 'g''1'"
    );
    assert_eq!(
        mutation_state_sql("zero_0", "g", false),
        "SELECT 'l', \"clientID\", \"lastMutationID\"::text, NULL::text FROM \"zero_0\".\"clients\" WHERE \"clientGroupID\" = 'g'"
    );
}

/// The statement's rows split into ids and results, the results' JSON
/// parsed; a row with no client, no number or a result that is not
/// JSON is passed over.
#[test]
fn a_groups_mutation_rows_are_read_into_ids_and_results() {
    let rows = [
        [Some("l"), Some("c1"), Some("21"), None],
        [
            Some("r"),
            Some("c1"),
            Some("22"),
            Some(r#"{"error":"app","message":"no"}"#),
        ],
        [Some("l"), Some("c2"), Some("3"), None],
        [Some("r"), Some("c2"), Some("4"), Some("not json")],
        [Some("l"), None, Some("5"), None],
        [Some("l"), Some("c3"), Some("five"), None],
        [Some("x"), Some("c4"), Some("6"), None],
    ];
    let (lmids, results) = mutation_state(rows.into_iter());
    assert_eq!(lmids, vec![("c1".to_owned(), 21), ("c2".to_owned(), 3)]);
    assert_eq!(
        results,
        vec![MutationResult {
            client: "c1".to_owned(),
            id: 22,
            result: json!({"error": "app", "message": "no"}),
        }]
    );
}

/// Ordinary mutate responses have no direct WebSocket answer: success,
/// application failure and a retry's alreadyProcessed result all wait for
/// the authoritative poke. Whole-push and out-of-order failures remain
/// immediate errors.
#[test]
fn only_fatal_push_results_receive_a_direct_reply() {
    let ids = vec![protocol::MutationId {
        client_id: "client-a".to_owned(),
        id: 7,
    }];
    for response in [
        json!({"kind": "MutateResponse", "mutations": [{"id": {"clientID": "client-a", "id": 7}, "result": {}}]}),
        json!({"kind": "MutateResponse", "mutations": [{"id": {"clientID": "client-a", "id": 7}, "result": {"error": "app", "message": "denied"}}]}),
        json!({"kind": "MutateResponse", "mutations": [{"id": {"clientID": "client-a", "id": 7}, "result": {"error": "alreadyProcessed"}}]}),
    ] {
        assert!(direct_push_reply(&response, &ids).is_none(), "{response}");
    }

    for response in [
        json!({"kind": "PushFailed", "origin": "server", "reason": "database", "mutationIDs": []}),
        json!({"kind": "MutateResponse", "mutations": [{"id": {"clientID": "client-a", "id": 7}, "result": {"error": "oooMutation"}}]}),
        json!({"error": "unsupportedPushVersion"}),
        json!({"unexpected": true}),
    ] {
        let reply: Json = serde_json::from_str(
            &direct_push_reply(&response, &ids).expect("fatal response has a reply"),
        )
        .unwrap();
        assert_eq!(reply[0], "error", "{response}");
        assert_eq!(reply[1]["kind"], "PushFailed", "{response}");
    }
}
