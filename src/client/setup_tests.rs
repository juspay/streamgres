use super::*;

#[test]
fn schema_snapshot_comparison_ignores_object_and_collection_order() {
    let stored = r#"{"indexes":[{"schema":"public","tableName":"b","name":"b_idx","unique":false,"columns":{"id":"ASC"}},{"columns":{"id":"ASC"},"name":"a_idx","tableName":"a","schema":"public","unique":false}],"tables":[{"schema":"public","name":"b","primaryKey":["id"],"columns":{"id":{"pos":1,"dataType":"int8"}}},{"columns":{"id":{"dataType":"int8","pos":1}},"primaryKey":["id"],"name":"a","schema":"public"}]}"#;
    let actual = r#"{"tables":[{"name":"a","schema":"public","columns":{"id":{"pos":1,"dataType":"int8"}},"primaryKey":["id"]},{"columns":{"id":{"dataType":"int8","pos":1}},"name":"b","primaryKey":["id"],"schema":"public"}],"indexes":[{"unique":false,"name":"a_idx","columns":{"id":"ASC"},"tableName":"a","schema":"public"},{"name":"b_idx","schema":"public","columns":{"id":"ASC"},"unique":false,"tableName":"b"}]}"#;
    assert!(schema_snapshots_match(stored, actual).unwrap());
}

#[test]
fn schema_snapshot_comparison_preserves_key_and_index_column_order() {
    let stored = r#"{"tables":[{"schema":"public","name":"items","primaryKey":["tenantId","id"],"columns":{}}],"indexes":[{"schema":"public","tableName":"items","name":"items_idx","columns":{"tenantId":"ASC","id":"DESC"}}]}"#;
    let reordered_primary_key = r#"{"tables":[{"schema":"public","name":"items","primaryKey":["id","tenantId"],"columns":{}}],"indexes":[{"schema":"public","tableName":"items","name":"items_idx","columns":{"tenantId":"ASC","id":"DESC"}}]}"#;
    let reordered_index_columns = r#"{"tables":[{"schema":"public","name":"items","primaryKey":["tenantId","id"],"columns":{}}],"indexes":[{"schema":"public","tableName":"items","name":"items_idx","columns":{"id":"DESC","tenantId":"ASC"}}]}"#;
    assert!(!schema_snapshots_match(stored, reordered_primary_key).unwrap());
    assert!(!schema_snapshots_match(stored, reordered_index_columns).unwrap());
}

#[tokio::test]
async fn fresh_setup_is_repeatable_and_existing_tables_are_validated() {
    let Ok(dsn) = std::env::var("STREAMGRES_SETUP_TEST_DSN") else {
        return;
    };
    let app = format!("sgtest{}", uuid::Uuid::new_v4().simple());
    let schema = format!("{app}_0");
    let publication = format!("{app}_pub");
    let schemas = format!("public,{schema}");
    let config = Config::from_lookup(|name| match name {
        "STREAMGRES_PG_DSN" | "STREAMGRES_MASTER_PG_DSN" => Some(dsn.clone()),
        "STREAMGRES_QUERY_URL" => Some("http://localhost/query".to_owned()),
        "STREAMGRES_MUTATE_URL" => Some("http://localhost/push".to_owned()),
        "STREAMGRES_APP_ID" => Some(app.clone()),
        "STREAMGRES_SCHEMAS" => Some(schemas.clone()),
        "STREAMGRES_PUBLICATION" => Some(publication.clone()),
        _ => None,
    })
    .unwrap();
    let (first, second) = tokio::join!(ensure(&dsn, &config), ensure(&dsn, &config));
    first.unwrap();
    second.unwrap();
    ensure(&dsn, &config).await.unwrap();

    let (client, connection) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    let connection = tokio::spawn(connection);
    client
        .batch_execute(&format!(
            "UPDATE {}.\"publishedSchema\" SET current = json_build_object(
                   'indexes', (SELECT COALESCE(json_agg(item ORDER BY item->>'schema' DESC, item->>'tableName' DESC, item->>'name' DESC), '[]'::json)
                              FROM json_array_elements(current->'indexes') AS i(item)),
                   'tables', (SELECT COALESCE(json_agg(item ORDER BY item->>'schema' DESC, item->>'name' DESC), '[]'::json)
                              FROM json_array_elements(current->'tables') AS t(item))
                 )",
            quote_ident(&schema)
        ))
        .await
        .unwrap();
    ensure(&dsn, &config).await.unwrap();

    let probe = format!("{}.ddl_probe", quote_ident(&schema));
    client
        .batch_execute(&format!(
            "CREATE TABLE {probe} (id bigint PRIMARY KEY, value text);
                 ALTER TABLE {probe} ADD COLUMN probe_added text DEFAULT 'ok';"
        ))
        .await
        .unwrap();
    let added: bool = client
        .query_one(
            &format!(
                "SELECT EXISTS (
                       SELECT 1 FROM {}.\"publishedSchema\",
                            LATERAL jsonb_array_elements(current::jsonb->'tables') AS t(item)
                       WHERE item->>'schema' = $1 AND item->>'name' = 'ddl_probe'
                         AND item->'columns' ? 'probe_added'
                     )",
                quote_ident(&schema)
            ),
            &[&schema],
        )
        .await
        .unwrap()
        .get(0);
    assert!(added);
    let index = format!("{}.ddl_probe_idx", quote_ident(&schema));
    client
        .batch_execute(&format!(
            "CREATE INDEX ddl_probe_idx ON {probe} (probe_added)"
        ))
        .await
        .unwrap();
    let index_added: bool = client
        .query_one(
            &format!(
                "SELECT EXISTS (
                       SELECT 1 FROM {}.\"publishedSchema\",
                            LATERAL jsonb_array_elements(current::jsonb->'indexes') AS i(item)
                       WHERE item->>'schema' = $1 AND item->>'name' = 'ddl_probe_idx'
                     )",
                quote_ident(&schema)
            ),
            &[&schema],
        )
        .await
        .unwrap()
        .get(0);
    assert!(index_added);
    client
        .batch_execute(&format!("DROP INDEX {index}; DROP TABLE {probe}"))
        .await
        .unwrap();

    client
        .batch_execute(&format!(
            "ALTER PUBLICATION {} SET (publish = 'insert')",
            quote_ident(&publication)
        ))
        .await
        .unwrap();
    assert!(
        ensure(&dsn, &config)
            .await
            .unwrap_err()
            .contains("publication")
    );
    client
        .batch_execute(&format!(
            "ALTER PUBLICATION {} SET (publish = 'insert, update, delete, truncate')",
            quote_ident(&publication)
        ))
        .await
        .unwrap();
    let mut conflicting = config.clone();
    conflicting.app_id.push('x');
    let other_schema = conflicting.upstream_schema();
    conflicting.schemas = vec!["public".to_owned(), other_schema.clone()];
    assert!(
        ensure(&dsn, &conflicting)
            .await
            .unwrap_err()
            .contains("publication")
    );
    assert!(
        client
            .query_opt(
                "SELECT 1 FROM pg_namespace WHERE nspname = $1",
                &[&other_schema]
            )
            .await
            .unwrap()
            .is_none()
    );
    client
        .batch_execute(&format!(
            "ALTER TABLE {}.\"clients\" ADD COLUMN extra text",
            quote_ident(&schema)
        ))
        .await
        .unwrap();
    assert!(
        ensure(&dsn, &config)
            .await
            .unwrap_err()
            .contains("incompatible columns")
    );
    client
        .batch_execute(&format!(
            "DROP PUBLICATION {}; DROP SCHEMA {} CASCADE",
            quote_ident(&publication),
            quote_ident(&schema)
        ))
        .await
        .unwrap();
    drop(client);
    connection.await.unwrap().unwrap();
}
