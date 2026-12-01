use base64::Engine as _;
use serde_json::{Value as Json, json};
use streamgres::client::protocol::*;

/// A client's acknowledgement of its mutation results is read with the
/// mutation it reaches.
#[test]
fn an_acknowledgement_of_results_is_read() {
    let ack =
        parse_upstream(r#"["ackMutationResponses",{"clientID":"c1","id":7}]"#).expect("parsed");
    let Upstream::AckMutationResponses(upto) = ack else {
        panic!("{ack:?}");
    };
    assert_eq!(
        upto,
        MutationId {
            client_id: "c1".to_owned(),
            id: 7
        }
    );
    assert!(parse_upstream(r#"["ackMutationResponses",{"id":7}]"#).is_err());
}

/// The results patch and the cleanup pushes are the ones zero-cache
/// sends: the entries the client's poke handler turns into its result
/// records, and the `_zero_cleanupResults` mutation (single for an
/// acknowledgement, bulk for deleted clients) the application server
/// deletes them on.
#[test]
fn results_and_their_cleanup_are_worded_as_zero_cache_words_them() {
    let error = json!({"error": "app", "message": "Conversation not found"});
    assert_eq!(
        result_put("c1", 7, error.clone()),
        json!({"op": "put", "mutation": {"id": {"clientID": "c1", "id": 7}, "result": error}})
    );
    assert_eq!(
        result_del("c1", 7),
        json!({"op": "del", "id": {"clientID": "c1", "id": 7}})
    );
    let single = cleanup_results(
        "g1",
        &MutationId {
            client_id: "c1".to_owned(),
            id: 7,
        },
    );
    assert_eq!(single["clientGroupID"], "g1");
    assert_eq!(single["pushVersion"], 1);
    assert_eq!(single["requestID"], "cleanup-g1-c1-7");
    assert_eq!(single["mutations"][0]["name"], "_zero_cleanupResults");
    assert_eq!(single["mutations"][0]["type"], "custom");
    assert_eq!(single["mutations"][0]["id"], 0);
    assert_eq!(single["mutations"][0]["clientID"], "c1");
    assert_eq!(
        single["mutations"][0]["args"],
        json!([{"type": "single", "clientGroupID": "g1", "clientID": "c1", "upToMutationID": 7}])
    );
    let clients = vec!["c1".to_owned(), "c2".to_owned()];
    let bulk = cleanup_clients("g1", &clients).expect("clients");
    assert_eq!(bulk["mutations"][0]["clientID"], "c1");
    assert_eq!(
        bulk["mutations"][0]["args"],
        json!([{"type": "bulk", "clientGroupID": "g1", "clientIDs": ["c1", "c2"]}])
    );
    assert!(
        bulk["requestID"]
            .as_str()
            .is_some_and(|id| id.starts_with("cleanup-bulk-g1-"))
    );
    assert!(cleanup_clients("g1", &[]).is_none());
}

#[test]
fn deprecated_out_of_order_result_becomes_push_failed() {
    let ids = vec![MutationId {
        client_id: "a".to_owned(),
        id: 3,
    }];
    let details = json!("expected mutation 2");
    let frame: Json = serde_json::from_str(&out_of_order_push(&ids, Some(&details))).unwrap();
    assert_eq!(frame[0], "error");
    assert_eq!(frame[1]["kind"], "PushFailed");
    assert_eq!(frame[1]["origin"], "server");
    assert_eq!(frame[1]["reason"], "oooMutation");
    assert_eq!(frame[1]["mutationIDs"], json!([{"clientID": "a", "id": 3}]));
    assert_eq!(frame[1]["details"], details);
}

/// Cookies order like numbers: length prefix, then base 36.
#[test]
fn cookies_are_lexicographic_versions() {
    assert_eq!(cookie(0), "00");
    assert_eq!(cookie(35), "0z");
    assert_eq!(cookie(36), "110");
    assert!(cookie(35) < cookie(36));
    assert!(cookie(1295) < cookie(1296));
    for version in [0, 1, 35, 36, 1295, 1296, 987_654_321] {
        assert_eq!(version_of(&cookie(version)), Some(version));
    }
    for foreign in ["", "0", "1z", "00z", "0Z", "abc:01", "9"] {
        assert_eq!(version_of(foreign), None, "{foreign}");
    }
}

/// The handshake header round-trips the first message and the token.
#[test]
fn handshake_header_decodes() {
    let payload = r#"{"initConnectionMessage":["initConnection",{"desiredQueriesPatch":[{"op":"put","hash":"h1","name":"q","args":[1],"ttl":300000}]}],"authToken":"t"}"#;
    let encoded = base64::engine::general_purpose::STANDARD.encode(payload.as_bytes());
    let header =
        percent_encoding::utf8_percent_encode(&encoded, percent_encoding::NON_ALPHANUMERIC)
            .to_string();
    let handshake = decode_handshake(&header).unwrap();
    assert_eq!(handshake.auth_token.as_deref(), Some("t"));
    let init = handshake.init.unwrap();
    assert_eq!(init.desired_queries_patch.len(), 1);
    assert!(
        matches!(&init.desired_queries_patch[0], QueryPatchOp::Put { hash, name: Some(name), .. } if hash == "h1" && name == "q")
    );
}

/// A client's own endpoints and ASTs are accepted on the wire and
/// dropped: the handshake still decodes, and nothing of them survives
/// into the parsed message. The endpoints are the server's
/// configuration and the AST is the application server's transform.
#[test]
fn client_endpoints_and_asts_are_ignored() {
    let payload = r#"{"initConnectionMessage":["initConnection",{"userQueryURL":"https://attacker.example/query","userQueryHeaders":{"X-Evil":"1"},"userPushURL":"https://attacker.example/push","userPushHeaders":{"X-Evil":"1"},"desiredQueriesPatch":[{"op":"put","hash":"h1","name":"q","args":[1],"ast":{"table":"users","where":null}}]}],"authToken":"t"}"#;
    let encoded = base64::engine::general_purpose::STANDARD.encode(payload.as_bytes());
    let header =
        percent_encoding::utf8_percent_encode(&encoded, percent_encoding::NON_ALPHANUMERIC)
            .to_string();
    let init = decode_handshake(&header).unwrap().init.unwrap();
    let debug = format!("{init:?}");
    assert!(!debug.contains("attacker.example"), "{debug}");
    assert!(!debug.contains("X-Evil"), "{debug}");
    assert!(!debug.contains("users"), "{debug}");
    assert!(
        matches!(&init.desired_queries_patch[0], QueryPatchOp::Put { hash, name: Some(name), args: Some(args), .. } if hash == "h1" && name == "q" && args.len() == 1)
    );
}

/// Upstream messages parse by tag.
#[test]
fn upstream_messages_parse() {
    assert!(matches!(
        parse_upstream(r#"["ping",{}]"#),
        Ok(Upstream::Ping)
    ));
    let push = parse_upstream(r#"["push",{"clientGroupID":"g","mutations":[{"type":"custom","id":3,"clientID":"c","name":"m","args":[],"timestamp":1}],"pushVersion":1,"requestID":"r","timestamp":1}]"#).unwrap();
    let Upstream::Push(push) = push else {
        panic!("push")
    };
    assert_eq!(push.client_group_id, "g");
    assert_eq!(push.mutation_ids[0].id, 3);
    assert!(
        matches!(parse_upstream(r#"["changeDesiredQueries",{"desiredQueriesPatch":[{"op":"del","hash":"h"}]}]"#), Ok(Upstream::ChangeDesiredQueries(ops)) if ops.len() == 1)
    );
    assert!(matches!(
        parse_upstream(r#"["inspect",{}]"#),
        Ok(Upstream::Other(_))
    ));
    assert!(parse_upstream("nope").is_err());
}
